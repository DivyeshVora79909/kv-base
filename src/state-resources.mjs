import { createFrequencyMonoid, createStateMachineMonoid, standardMonoids } from './monoids.mjs';
import { defineWindow } from './constraints.mjs';
import { rootKey } from './keys.mjs';
import { fail, fingerprint, freezeDeep } from './values.mjs';

const invalid = msg => fail('INVALID_STATE_MACHINE', msg);
const integerField = { type: 'string', pattern: '^(0|-?[1-9][0-9]*)$' };
const idField = { type: 'string', minLength: 1 };

export function stateHistoryIndex(targetModel, timeField = 'at') {
  return [targetModel, ['targetId'], [timeField]];
}

/** Declaratively compile server-controlled chronological state-machine resources
 * (either one shared state-event model or separate per-state participant models)
 * onto a shared chronological AVL index with O(1) root transition validation,
 * frequency-vector analytics, durable monotonic `lastAt`, optional attempt caps
 * and rolling rate limits.
 */
export function defineStateMachine({
  targetModel,
  states,
  initial,
  allow,
  mode = 'single',
  stateModels,
  timeField = 'at',
  attemptStates = [],
  maxAttempts,
  rateLimit,
  version = '1',
} = {}) {
  if (typeof targetModel !== 'string' || !targetModel.length) invalid('targetModel is required');
  if (['targetId', 'state', 'detail'].includes(timeField)) invalid('Reserved history timestamp field');
  if (!['single', 'per-state'].includes(mode)) invalid('mode must be "single" or "per-state"');
  if (!Array.isArray(states) || !states.length) invalid('states must be a nonempty array');
  if (maxAttempts !== undefined && (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1))
    invalid('maxAttempts must be a positive integer');
  if (!Array.isArray(attemptStates) || new Set(attemptStates).size !== attemptStates.length ||
      attemptStates.some(s => !states.includes(s)) || (maxAttempts !== undefined && !attemptStates.length))
    invalid('Attempt limits require distinct declared attempt states');

  if (rateLimit !== undefined) {
    const integer = v => Number.isSafeInteger(v) || typeof v === 'string' && /^(0|[1-9][0-9]*)$/.test(v);
    if (!integer(rateLimit?.windowMs) || !integer(rateLimit?.max) ||
        BigInt(rateLimit.windowMs) <= 0n || BigInt(rateLimit.max) < 0n)
      invalid('State rate limit requires a positive duration and nonnegative maximum');
  }

  const sm = createStateMachineMonoid({ states, initial, allow, version });
  const freq = createFrequencyMonoid(states, { version });
  const smMonoidName = `${targetModel}_sm_${version}`;
  const freqMonoidName = `${targetModel}_freq_${version}`;
  const validatorName = `${targetModel}_sm_valid_${version}`;

  const historyValidator = freezeDeep({
    version: attemptStates.some(s => s.includes(','))
      ? fingerprint(['attempts', sm.validator.version, maxAttempts ?? null, [...attemptStates].sort()])
      : `${sm.validator.version}:max=${maxAttempts ?? 'none'}:${attemptStates.join(',')}`,
    validate(aggregates) {
      if (!sm.validator.validate(aggregates, { aggregate: 'history' })) return false;
      if (maxAttempts !== undefined && attemptStates.length && aggregates.counts) {
        let attempts = 0n;
        for (const s of attemptStates) attempts += aggregates.counts[s] ?? 0n;
        if (attempts > BigInt(maxAttempts)) return false;
      }
      return true;
    },
  });

  const targetField = 'targetId';
  const index = stateHistoryIndex(targetModel, timeField);
  const historyIndexDecl = {
    version,
    origin: true,
    partitionFields: [targetField],
    orderFields: [timeField],
    roles: { [targetField]: 'id', [timeField]: 'integer' },
    inputs: { state: 'string', one: 'integer', at: 'integer' },
    aggregates: {
      history: { monoid: smMonoidName, input: 'state' },
      counts: { monoid: freqMonoidName, input: 'state' },
      total: { monoid: 'sum', input: 'one' },
      lastAt: { monoid: 'max', input: 'at' },
    },
    validators: [{ scope: 'root', use: validatorName }],
  };

  const models = Object.create(null);
  const participantNames = [];
  const windowDecl = rateLimit && defineWindow({
    model: targetModel,
    slot: 'stateRate',
    partition: [{ header: 'owner' }],
    // Logical history ticks can advance a million units per millisecond.
    // Charge by server creation time, including events with equal timestamps.
    time: { header: 'createdAt' },
    duration: { constant: String(rateLimit.windowMs) },
    max: { constant: String(rateLimit.max) },
  });

  function finish(eventModel, stateModelNames) {
    historyIndexDecl.participants = [...participantNames].sort();
    const targetIndexes = [historyIndexDecl];
    if (windowDecl) {
      const [windowIndex] = windowDecl.declaration.indexes;
      targetIndexes.push(mode === 'single' ? windowIndex : {
        ...windowIndex, participants: historyIndexDecl.participants,
      });
      for (const model of Object.values(models))
        model.memberships.push(...windowDecl.declaration.memberships);
    }
    return freezeDeep({
      index,
      eventModel,
      ...(stateModelNames ? { stateModelNames } : {}),
      rateIndex: windowDecl?.index ?? null,
      targetIndexes,
      models,
      monoids: { ...standardMonoids, [smMonoidName]: sm.monoid, [freqMonoidName]: freq },
      validators: { [validatorName]: historyValidator },
      deriveStatus: aggregates => ({
        ...sm.monoid.finalize(aggregates.history),
        ...freq.finalize(aggregates.counts),
      }),
    });
  }

  if (mode === 'single') {
    const eventModel = `${targetModel}StateEvent`;
    participantNames.push(eventModel);
    const props = {
      [targetField]: idField,
      [timeField]: integerField,
      state: { type: 'string', enum: [...states] },
      detail: { type: 'string' },
    };
    const memberships = [
      {
        slot: 'stateHistory',
        index,
        partition: [{ field: targetField }],
        order: [{ field: timeField }],
        inputs: { state: { field: 'state' }, one: { constant: '1' }, at: { field: timeField } },
        onMissing: 'reject',
      },
    ];
    models[eventModel] = {
      schema: {
        type: 'object',
        properties: props,
        required: [targetField, timeField, 'state'],
        additionalProperties: false,
      },
      references: [{ slot: 'target', field: targetField, targets: [targetModel], many: false, onDelete: 'reject' }],
      memberships,
    };
    return finish(eventModel);
  }

  // mode === 'per-state': separate typed resource model per state, sharing the chronological index
  const stateModelNames = Object.create(null);
  for (const state of states) {
    const modelName = stateModels?.[state]?.name ?? `${targetModel}_${state}`;
    if (Object.hasOwn(models, modelName)) invalid('Duplicate state event model');
    stateModelNames[state] = modelName;
    participantNames.push(modelName);
    const extraProps = stateModels?.[state]?.properties ?? {};
    if (Object.hasOwn(extraProps, targetField) || Object.hasOwn(extraProps, timeField)) invalid('Reserved history event property');
    const extraRequired = stateModels?.[state]?.required ?? [];
    models[modelName] = {
      schema: {
        type: 'object',
        properties: {
          [targetField]: idField,
          [timeField]: integerField,
          ...extraProps,
        },
        required: [targetField, timeField, ...extraRequired],
        additionalProperties: false,
      },
      references: [{ slot: 'target', field: targetField, targets: [targetModel], many: false, onDelete: 'reject' }],
      memberships: [
        {
          slot: 'stateHistory',
          index,
          partition: [{ field: targetField }],
          order: [{ field: timeField }],
          inputs: { state: { constant: state }, one: { constant: '1' }, at: { field: timeField } },
          onMissing: 'reject',
        },
      ],
    };
  }
  return finish(null, stateModelNames);
}

/** O(1) root read of authoritative chronological state history for a target record. */
export async function readStateHistory(tx, catalog, tenant, targetModel, targetId, { timeField = 'at' } = {}) {
  const index = catalog.stateMachines?.[targetModel]?.index ?? stateHistoryIndex(targetModel, timeField);
  const header = await tx.get(rootKey(catalog, { tenant, index, partition: [targetId] }));
  if (!header) {
    return {
      exists: false,
      size: 0,
      valid: false,
      first: null,
      last: null,
      total: 0n,
      lastAt: null,
      counts: null,
    };
  }
  const agg = header.aggregates;
  return {
    exists: true,
    size: header.size,
    valid: Boolean(agg.history?.valid),
    first: agg.history?.first ?? null,
    last: agg.history?.last ?? null,
    total: agg.total ?? 0n,
    lastAt: agg.lastAt ?? null,
    counts: agg.counts ?? null,
  };
}

/** Assert that the authoritative chronological state history agrees with the
 * target record's current status field. Throws CORRUPT_STATE on mismatch,
 * missing history, or invalid transition history so dispatch is blocked.
 */
export async function assertAuthoritativeState(
  tx,
  catalog,
  tenant,
  record,
  { stateField = catalog.models[record.model]?.transitions?.field ?? 'state', timeField = 'at' } = {},
) {
  const sm = catalog.stateMachines?.[record.model];
  const hasSingleEvent = Boolean(catalog.models?.[`${record.model}StateEvent`]);
  if (!sm && !hasSingleEvent) return null;
  const history = await readStateHistory(tx, catalog, tenant, record.model, record.id, { timeField });
  const currentState = record.data?.[stateField];
  if (!history.exists || !history.valid || history.last !== currentState) {
    throw Object.assign(
      new Error(
        `Authoritative ${record.model} state history (${history.exists ? `${history.last}, valid=${history.valid}` : 'missing'}) disagrees with current status (${currentState})`,
      ),
      { code: 'CORRUPT_STATE', historyMismatch: true },
    );
  }
  return history;
}

/** Build a new chronological StateEvent record (supporting both `single` and
 * `per-state` stateHistory modes) whose `at` timestamp is derived durably from
 * the committed AVL root's `lastAt` aggregate (surviving process restarts and
 * backward clock jumps with zero process-local sequence counters).
 */
export async function buildStateEventInTransaction(
  tx,
  catalog,
  tenant,
  record,
  { now, stateField = catalog.models[record.model]?.transitions?.field ?? 'state', timeField = 'at', detail, extraData, batchLastAt } = {},
) {
  const sm = catalog.stateMachines?.[record.model];
  timeField = sm?.index[2][0] ?? timeField;
  const state = record.data[stateField];
  let eventModel = `${record.model}StateEvent`;
  let isPerState = false;
  if (sm) {
    if (sm.eventModel) {
      eventModel = sm.eventModel;
    } else {
      isPerState = true;
      eventModel = sm.stateModelNames?.[state] ?? `${record.model}_${state}`;
    }
  }
  if (!catalog.models?.[eventModel]) return null;
  const nowBig = typeof now === 'bigint' ? now : BigInt(now);
  let prevLastAt = batchLastAt?.get(record.id) ?? null;
  if (prevLastAt === null) {
    const history = await readStateHistory(tx, catalog, tenant, record.model, record.id, { timeField });
    if (history.exists && history.lastAt !== null) prevLastAt = history.lastAt;
  }
  const scaled = nowBig * 1000000n;
  const nextAt = prevLastAt !== null && prevLastAt >= scaled ? prevLastAt + 1n : scaled;
  if (batchLastAt) batchLastAt.set(record.id, nextAt);
  const at = String(nextAt);
  const id = `@system/state-event/${fingerprint([record.model, record.id, at, state])}`;
  return {
    id,
    tenant,
    owner: record.owner,
    model: eventModel,
    createdAt: String(nowBig),
    data: isPerState
      ? { ...(extraData ?? {}), targetId: record.id, [timeField]: at }
      : { targetId: record.id, [timeField]: at, state, ...(detail !== undefined ? { detail } : {}) },
  };
}
