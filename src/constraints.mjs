import { canonical, cloneData, decodeDomain, fail, freezeDeep, selectValue } from './values.mjs';
import { treeAggregate } from './tree.mjs';

// Expand a count or weighted budget to the same index and binding that
// prepareCatalog accepts. The target model may differ from the contributor.
export function defineWindow({
  model,
  slot,
  partition,
  time = { header: 'createdAt' },
  aggregate = 'count',
  weight = { constant: '1' },
  duration,
  max,
  optional = false,
  ...unknown
}) {
  const invalid = () => fail('INVALID_CATALOG', 'Invalid window declaration');
  if (!Array.isArray(partition) || Object.keys(unknown).length) invalid();
  const name = selector => selector?.field ?? selector?.header;
  const names = partition.map(name),
    timestamp = name(time);
  if (
    ![model, slot, aggregate, ...names, timestamp].every(s => typeof s === 'string' && s.length) ||
    new Set([...names, timestamp]).size !== names.length + 1
  )
    invalid();
  const roles = Object.fromEntries(partition.map((item, i) => [names[i], item.domain ?? 'id']));
  const index = [model, names, [timestamp]];
  const declaration = {
    indexes: [
      {
        version: '1',
        partitionFields: names,
        orderFields: [timestamp],
        roles: { ...roles, [timestamp]: 'integer' },
        inputs: { weight: 'integer' },
        aggregates: { [aggregate]: { monoid: 'sum', input: 'weight' } },
      },
    ],
    memberships: [
      {
        slot,
        index,
        partition: partition.map(({ domain, ...selector }) => selector),
        order: [time],
        inputs: { weight },
        onMissing: 'reject',
        window: { aggregate, duration, max, optional },
      },
    ],
  };
  return freezeDeep(cloneData({ index, declaration }));
}

// Rebuilding derives new indexes from an existing snapshot. Replaying each
// record as a new state transition would reject valid completed work.
export const rebuilding = Symbol('rebuilding');

export function checkTransition(model, previous, next) {
  const rule = model.transitions;
  if (!rule || !next) return;
  const to = next.data[rule.field],
    from = previous?.data[rule.field];
  if (from === to) return;
  const allowed = previous ? Object.hasOwn(rule.allow, from) && rule.allow[from] : rule.initial;
  if (!allowed || !allowed.includes(to)) fail('INVALID_TRANSITION', 'State transition rejected');
}

function policy(record, rule) {
  const maximum = selectValue(record, rule.max);
  if (!maximum.present && rule.optional) return null;
  const max = decodeDomain('integer', maximum.value);
  const duration = decodeDomain('integer', selectValue(record, rule.duration).value);
  if (duration <= 0n || max < 0n) fail('INVALID_RECORD', 'Invalid admission window');
  return { max, duration };
}

// Each charge has a positive weight and a single timestamp. It may change
// unrelated metadata later, but cannot undo a committed charge. Validate the
// complete batch at every distinct endpoint, including simultaneous charges.
export async function checkWindows(tx, catalog, entries) {
  const scopes = new Map();
  for (const entry of entries) {
    const model = catalog.models[(entry.next ?? entry.old)?.model];
    if (!entry.changed || !model?.windows.length) continue;
    for (const { slot, window } of model.windows) {
      const before = entry.oldOccurrences.find(row => row.slot === slot);
      const after = entry.nextOccurrences.find(row => row.slot === slot);
      if (before) {
        if (
          !after ||
          canonical(before) !== canonical(after) ||
          canonical(policy(entry.old, window)) !== canonical(policy(entry.next, window))
        )
          fail('INVALID_TRANSITION', 'A charge cannot be removed or rewritten');
        continue;
      }
      if (!after) continue;
      const { tenant, view, partition, order, contributions } = after;
      const weight = contributions[window.aggregate];
      if (typeof weight !== 'bigint' || weight <= 0n) fail('INVALID_RECORD', 'Expected a positive charge');
      const target = { tenant, view, partition },
        key = canonical(target);
      if (!scopes.has(key))
        scopes.set(key, { target, times: new Map(), total: 0n, aggregate: window.aggregate });
      const group = scopes.get(key),
        at = order[0],
        limit = policy(entry.next, window);
      group.total += weight;
      if (!group.times.has(at)) group.times.set(at, { caps: new Map(), weight: 0n });
      const bucket = group.times.get(at),
        { caps } = bucket;
      bucket.weight += weight;
      if (limit && (!caps.has(limit.duration) || limit.max < caps.get(limit.duration)))
        caps.set(limit.duration, limit.max);
    }
  }
  for (const { target, times, total, aggregate } of scopes.values()) {
    const sorted = [...times.keys()].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    // A strict suffix after the earliest new time must consist exclusively
    // of this batch. An older insertion could invalidate a later admission.
    const first = sorted[0];
    const later = await treeAggregate(tx, catalog, target, { lower: { value: [first], inclusive: false } });
    if (later[aggregate] !== total - times.get(first).weight)
      fail('INVALID_TRANSITION', 'Cannot backdate a charge');
    for (const at of sorted)
      for (const [duration, max] of times.get(at).caps) {
        const range = { lower: { value: [at - duration], inclusive: false }, upper: { value: [at] } };
        const result = await treeAggregate(tx, catalog, target, range);
        if (result[aggregate] > max) {
          const error = Object.assign(Error('Window limit exceeded'), { code: 'RATE_LIMIT' });
          if (duration <= BigInt(Number.MAX_SAFE_INTEGER)) error.retryMs = Number(duration);
          throw error;
        }
      }
  }
}
