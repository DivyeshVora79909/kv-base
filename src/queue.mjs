import { indexId } from './index-declaration.mjs';
import { mutateInTransaction } from './mutate.mjs';
import { validateRecord } from './catalog.mjs';
import { sourceKey } from './keys.mjs';
import { blocked } from './queue-retry.mjs';
import { treeReadWindow } from './read-window.mjs';
import { assertAuthoritativeState, buildStateEventInTransaction } from './state-resources.mjs';
import { canonical, compareDomain, decodeDomain, fail, freezeDeep } from './values.mjs';

const defaults = { maxNodes: 1000, maxBatches: 1000, maxBytes: 4194304, maxOutput: 32, batchKeys: 32 };
const invalid = () => fail('INVALID_QUEUE', 'Invalid queue declaration or worker budget');

// A queue is an ordinary sparse membership. Only the named states occupy
// nodes. The application owns the transactional check and the work itself.
export function defineQueue({
  model,
  group,
  states,
  priority,
  due = 'dueAt',
  state = 'state',
  slot = 'queue',
  ...unknown
}) {
  if (Object.keys(unknown).length) invalid();
  const order = priority === undefined ? [due] : [due, priority];
  const fields = [group, state, ...order];
  if (
    ![model, slot, ...fields].every(name => typeof name === 'string' && name.length) ||
    new Set(fields).size !== fields.length ||
    !Array.isArray(states) ||
    !states.length ||
    states.some(name => typeof name !== 'string' || !name.length) ||
    new Set(states).size !== states.length
  )
    invalid();
  const active = [...states],
    index = [model, [group, state], order];
  const field = field => ({ field });
  const declaration = {
    indexes: [
      {
        version: '1',
        partitionFields: index[1],
        orderFields: order,
        roles: {
          [group]: 'string',
          [state]: 'string',
          ...Object.fromEntries(order.map(name => [name, 'integer'])),
        },
        inputs: { one: 'integer', due: 'integer' },
        aggregates: { count: { monoid: 'sum', input: 'one' }, nextDue: { monoid: 'min', input: 'due' } },
      },
    ],
    memberships: [
      {
        slot,
        index,
        partition: index[1].map(field),
        order: order.map(field),
        inputs: { one: { constant: '1' }, due: field(due) },
        onMissing: 'reject',
        when: { field: state, in: active },
      },
    ],
  };
  const verified = new WeakSet();
  function checkBinding(catalog) {
    if (verified.has(catalog)) return;
    const view = indexId(index);
    const binding = catalog.models[model]?.memberships.find(m => m.slot === slot);
    const { index: signature, ...expected } = declaration.memberships[0];
    if (!binding || canonical(binding) !== canonical({ ...expected, view })) invalid();
    for (const spec of Object.values(catalog.models))
      if (spec.memberships.some(m => m.view === view && m !== binding)) invalid();
    verified.add(catalog);
  }
  const partitions = groups =>
    groups.flatMap(value => active.map(status => [decodeDomain('id', value), status]));
  function subscriptions(engine, groups, run, resource = value => value) {
    checkBinding(engine.catalog);
    return partitions(groups).map(partition => ({
      engine,
      index,
      partition,
      resource: resource(partition[0]),
      run: ({ maxJobs, workerIndex = 0, offset = workerIndex * maxJobs }) => run({ partition, maxJobs, offset }),
    }));
  }
  async function drain(engine, selected, handle, { clock = Date.now, maxJobs = 32, limits = defaults, offset = 0 } = {}) {
    if (
      !Number.isSafeInteger(maxJobs) ||
      maxJobs < 0 ||
      !Number.isSafeInteger(offset) ||
      offset < 0 ||
      !Number.isSafeInteger(limits.maxOutput) ||
      limits.maxOutput < 1 ||
      !Array.isArray(selected) ||
      !selected.length
    )
      invalid();
    const { tenant, catalog } = engine,
      outcomes = [];
    checkBinding(catalog);
    const choices = structuredClone(selected);
    for (const tuple of choices)
      if (!Array.isArray(tuple) || tuple.length !== 2 || !active.includes(tuple[1])) invalid();
    if (new Set(choices.map(p => canonical(p))).size !== choices.length) invalid();
    let skip = offset;
    while (outcomes.length < maxJobs) {
      const now = decodeDomain('integer', String(clock()));
      const count = choices.length === 1 ? Math.min(limits.maxOutput, maxJobs - outcomes.length) : 1;
      const startRank = choices.length === 1 ? skip : 0;
      const endRank = startRank + count;
      const candidates = await engine.read(async tx => {
        const pages = await Promise.all(
          choices.map(async partition => {
            if (await blocked(tx,engine,index,partition,now)) return [];
            const page = await treeReadWindow(
              tx,
              catalog,
              { tenant, index, partition },
              {
                ranks: { start: startRank, end: endRank },
                ...(priority === undefined ? { range: { upper: { value: [now] } } } : {}),
                limits,
              },
            );
            return page.occurrences.filter(row => row.order[0] <= now).map(row => ({ ...row, partition }));
          }),
        );
        if (pages.length === 1) return pages[0];
        const domains = order.map(() => 'integer');
        return pages
          .flat()
          .sort(
            (a, b) => compareDomain(domains, a.order, b.order) || compareDomain('id', a.sourceId, b.sourceId),
          )
          .slice(0, 1);
      });
      if (!candidates.length) {
        if (skip > 0) {
          skip = 0;
          continue;
        }
        break;
      }
      skip = 0;
      for (const candidate of candidates) {
        const res = await handle(candidate);
        if (res !== undefined) outcomes.push(res);
      }
    }
    return { outcomes };
  }
  // Local jobs only. The new job data and all domain changes publish in
  // one transaction. External I/O requires the leased effect protocol.
  function worker({ engine, groups, process, resource, clock = Date.now, checkFence, isolate }) {
    if (typeof process !== 'function' || !Array.isArray(groups) || new Set(groups).size !== groups.length)
      invalid();
    const { tenant, catalog } = engine,
      allowed = [...groups];
    checkBinding(catalog);
    if (
      !allowed.length ||
      typeof clock !== 'function' ||
      (checkFence !== undefined && typeof checkFence !== 'function')
    )
      invalid();
    for (const group of allowed) decodeDomain('id', group);
    async function apply(candidate, callback) {
      const { sourceId, partition } = candidate;
      return engine.transact(
        async tx => {
          if (await blocked(tx,engine,index,partition,BigInt(clock()))) return;
          const current = await tx.get(sourceKey(tenant, sourceId));
          if (!current) return;
          const record = validateRecord(catalog, current);
          if (record.tenant !== tenant || record.model !== model || record.id !== sourceId)
            fail('CORRUPT_STATE', 'Queue source mismatch');
          const data = record.data;
          if (
            data[group] !== partition[0] ||
            data[state] !== partition[1] ||
            BigInt(data[due]) > BigInt(clock()) ||
            order.some((name, i) => BigInt(data[name]) !== candidate.order[i])
          )
            return;
          await assertAuthoritativeState(tx, catalog, tenant, record, { stateField: state });
          const result = await callback(structuredClone(record), tx);
          if (!result?.data || !Array.isArray(result.changes ?? [])) invalid();
          if (active.includes(result.data[state]) && BigInt(result.data[due]) <= BigInt(clock()))
            fail('INVALID_TRANSITION', 'Local work must leave the ready queue or be rescheduled');
          const next = { ...record, data: result.data };
          const stateEv =
            next.data[state] !== record.data[state]
              ? await buildStateEventInTransaction(tx, catalog, tenant, next, { now: clock(), stateField: state })
              : null;
          await mutateInTransaction(tx, catalog, tenant, [
            ...(result.changes ?? []),
            { type: 'put', record: next },
            ...(stateEv ? [{ type: 'put', record: stateEv }] : []),
          ]);
          return result.outcome ?? result.data[state];
        },
        checkFence ? { beforeCommit: checkFence } : {},
      );
    }
    async function run({ partition, maxJobs, limits, offset = 0 } = {}) {
      if (partition !== undefined && (!Array.isArray(partition) || !allowed.includes(partition[0]))) invalid();
      if (checkFence) await checkFence();
      return drain(
        engine,
        partition ? [partition] : partitions(allowed),
        async candidate => {
          try {
            return await apply(candidate, process);
          } catch (error) {
            if (error?.historyMismatch) throw error;
            const handle = isolate?.(error);
            if (!handle) throw error;
            return apply(candidate, handle);
          }
        },
        { clock, maxJobs, limits, offset },
      );
    }
    return Object.freeze({ drain: run, subscriptions: () => subscriptions(engine, allowed, run, resource) });
  }
  return freezeDeep({ index, declaration, partitions, subscriptions, drain, worker });
}
