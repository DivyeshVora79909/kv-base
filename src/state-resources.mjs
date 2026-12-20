import { createFrequencyMonoid, createStateMachineMonoid, standardMonoids } from './monoids.mjs';
import { defineWindow } from './constraints.mjs';
import { fail, freezeDeep } from './values.mjs';

const invalid = msg => fail('INVALID_STATE_MACHINE', msg);
const integerField = { type: 'string', pattern: '^(0|-?[1-9][0-9]*)$' };
const idField = { type: 'string', minLength: 1 };

/** Declaratively compile server-controlled chronological state-machine resources
 * (either one shared state-event model or separate per-state participant models)
 * onto a shared chronological AVL index with O(1) root transition validation,
 * frequency-vector analytics, optional attempt caps and rolling rate limits.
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
  if (!['single', 'per-state'].includes(mode)) invalid('mode must be "single" or "per-state"');
  if (!Array.isArray(states) || !states.length) invalid('states must be a nonempty array');
  if (maxAttempts !== undefined && (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1))
    invalid('maxAttempts must be a positive integer');
  if (attemptStates.some(s => !states.includes(s))) invalid('attemptStates must be declared states');

  const sm = createStateMachineMonoid({ states, initial, allow, version });
  const freq = createFrequencyMonoid(states, { version });
  const smMonoidName = `${targetModel}_sm_${version}`;
  const freqMonoidName = `${targetModel}_freq_${version}`;
  const validatorName = `${targetModel}_sm_valid_${version}`;

  const historyValidator = freezeDeep({
    version: `${sm.validator.version}:max=${maxAttempts ?? 'none'}:${attemptStates.join(',')}`,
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
  const index = [targetModel, [targetField], [timeField]];
  const historyIndexDecl = {
    version,
    origin: true,
    partitionFields: [targetField],
    orderFields: [timeField],
    roles: { [targetField]: 'id', [timeField]: 'integer' },
    inputs: { state: 'string', one: 'integer' },
    aggregates: {
      history: { monoid: smMonoidName, input: 'state' },
      counts: { monoid: freqMonoidName, input: 'state' },
      total: { monoid: 'sum', input: 'one' },
    },
    validators: [{ scope: 'root', use: validatorName }],
  };

  const models = Object.create(null);
  const participantNames = [];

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
        inputs: { state: { field: 'state' }, one: { constant: '1' } },
        onMissing: 'reject',
      },
    ];
    let windowDecl;
    if (rateLimit) {
      windowDecl = defineWindow({
        model: targetModel,
        slot: 'stateRate',
        partition: [{ header: 'owner' }],
        time: { field: timeField },
        duration: { constant: String(rateLimit.windowMs) },
        max: { constant: String(rateLimit.max) },
      });
      memberships.push(...windowDecl.declaration.memberships);
    }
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
    historyIndexDecl.participants = participantNames;
    return freezeDeep({
      index,
      rateIndex: windowDecl?.index ?? null,
      targetIndexes: windowDecl ? [historyIndexDecl, ...windowDecl.declaration.indexes] : [historyIndexDecl],
      models,
      monoids: { ...standardMonoids, [smMonoidName]: sm.monoid, [freqMonoidName]: freq },
      validators: { [validatorName]: historyValidator },
      deriveStatus: aggregates => ({
        ...sm.monoid.finalize(aggregates.history),
        ...freq.finalize(aggregates.counts),
      }),
    });
  }

  // mode === 'per-state': separate typed resource model per state, sharing the chronological index
  for (const state of states) {
    const modelName = stateModels?.[state]?.name ?? `${targetModel}_${state}`;
    participantNames.push(modelName);
    const extraProps = stateModels?.[state]?.properties ?? {};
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
          inputs: { state: { constant: state }, one: { constant: '1' } },
          onMissing: 'reject',
        },
      ],
    };
  }
  historyIndexDecl.participants = [...participantNames].sort();

  return freezeDeep({
    index,
    rateIndex: null,
    targetIndexes: [historyIndexDecl],
    models,
    monoids: { ...standardMonoids, [smMonoidName]: sm.monoid, [freqMonoidName]: freq },
    validators: { [validatorName]: historyValidator },
    deriveStatus: aggregates => ({
      ...sm.monoid.finalize(aggregates.history),
      ...freq.finalize(aggregates.counts),
    }),
  });
}
