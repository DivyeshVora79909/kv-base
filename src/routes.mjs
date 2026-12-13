import { canonical, fingerprint, decodeDomain, compareDomain, fail } from './values.mjs';
import { readBatches } from './kv-data.mjs';
import { normalizeRange, belowRange, aboveRange, compareKey } from './range.mjs';
import { rootKey, nodeKey, occurrenceToken } from './keys.mjs';
import { partitionEdits } from './tree.mjs';
import { normalizeScope } from './index-declaration.mjs';

const own = (o, k) => Object.hasOwn(o, k);
function fields(o, allowed) {
  canonical(o);
  if (!o || typeof o !== 'object' || Array.isArray(o) || Reflect.ownKeys(o).some((k) => !allowed.includes(k)))
    fail('INVALID_ROUTE', 'Invalid route fields');
}
function selector(catalog, s) {
  fields(s, ['field', 'header']);
  if (Object.keys(s).length !== 1) fail('INVALID_ROUTE', 'Expected one selector');
  if (own(s, 'field')) {
    decodeDomain('id', s.field);
    if (!Object.values(catalog.models).some((m) => own(m.schema.properties, s.field)))
      fail('INVALID_ROUTE', 'Unknown field');
  } else if (!['owner', 'id', 'tenant', 'model', 'createdAt'].includes(s.header))
    fail('INVALID_ROUTE', 'Unknown header');
  return { ...s };
}
function scope(catalog, r) {
  const v = own(catalog.views, r.view) && catalog.views[r.view];
  if (!v || !own(v.contract.aggregates, r.aggregate)) fail('INVALID_ROUTE', 'Unknown view or aggregate');
  if (!Array.isArray(r.partition) || r.partition.length !== v.contract.partition.length)
    fail('INVALID_ROUTE', 'Wrong partition');
  return {
    view: r.view,
    partition: r.partition.map((x, i) => decodeDomain(v.contract.partition[i], x)),
    aggregate: r.aggregate,
  };
}
function registration(catalog, r) {
  r = normalizeScope(catalog, r);
  fields(
    r,
    r?.kind === 'field'
      ? ['slot', 'kind', 'sourceId', 'selector']
      : ['slot', 'kind', 'view', 'partition', 'aggregate', 'lower', 'upper'],
  );
  const slot = decodeDomain('string', r.slot);
  if (r.kind === 'field')
    return {
      slot,
      kind: r.kind,
      sourceId: decodeDomain('id', r.sourceId),
      selector: selector(catalog, r.selector),
    };
  if (r.kind !== 'range') fail('INVALID_ROUTE', 'Unknown route kind');
  const s = scope(catalog, r),
    range = {};
  for (const k of ['lower', 'upper']) if (own(r, k)) range[k] = r[k];
  return { slot, kind: r.kind, ...s, ...normalizeRange(catalog.views[s.view].contract.order, range) };
}
const base = (c, t) => `routes/v1/${canonical(t)}/${c.storageId ?? c.identity}/`;
const listKey = (c, t, s) => `${base(c, t)}list/${canonical(s)}`;
const rowKey = (c, t, s, slot) => `${base(c, t)}row/${canonical([s, slot])}`;
const directPrefix = (c, t, r) => `${base(c, t)}direct/${canonical([r.sourceId, r.selector])}/`;
const directKey = (c, t, s, r) => `${directPrefix(c, t, r)}${canonical([s, r.slot])}`;
const equal = (a, b) => (a === undefined || b === undefined ? a === b : canonical(a) === canonical(b));
function check(ok) {
  if (!ok) fail('CORRUPT_STATE', 'Missing or mismatched route entry');
}
function forest(catalog) {
  const views = Object.create(null);
  for (const [name, v] of Object.entries(catalog.views))
    for (const bounded of [false, true]) {
      const domain = v.contract.order;
      const combine = (a, b) =>
        a === null
          ? b
          : b === null
            ? a
            : a.unbounded
              ? a
              : b.unbounded
                ? b
                : compareDomain(domain, a.order, b.order) >= 0
                  ? a
                  : b;
      views[canonical([name, bounded])] = {
        contract: {
          order: domain,
          partition: [...v.contract.partition, 'string'],
          aggregates: { upper: { implementation: { identity: () => null, combine } } },
        },
      };
    }
  return {
    identity: fingerprint(['internal-route-interval-avl-v1', catalog.storageId ?? catalog.identity]),
    views,
  };
}
function occurrence(catalog, tenant, subscriber, r) {
  const domain = catalog.views[r.view].contract.order;
  // Unbounded lower intervals occupy a separate forest. Their placeholder key
  // only needs the correct domain shape; it carries no business lower bound.
  const placeholder = (type) =>
    Array.isArray(type) ? type.map(placeholder) : { integer: 0n, string: '', id: '_', boolean: false }[type];
  const sentinel = placeholder(domain);
  return {
    tenant,
    view: canonical([r.view, r.lower !== undefined]),
    partition: [...r.partition, r.aggregate],
    sourceId: subscriber,
    slot: r.slot,
    order: r.lower?.value ?? sentinel,
    contributions: { upper: r.upper ? { order: r.upper.value } : { unbounded: true } },
  };
}
function decodeList(catalog, stored) {
  if (stored === undefined) return [];
  check(Array.isArray(stored));
  const result = stored.map((r) => registration(catalog, r));
  check(new Set(result.map((r) => r.slot)).size === result.length && equal(stored, result));
  return result;
}
export async function readRouteLists(tx, catalog, tenant, subscribers) {
  decodeDomain('id', tenant);
  const keys = subscribers.map((id) => listKey(catalog, tenant, decodeDomain('id', id)));
  return (await readBatches(tx, keys)).map((value) => decodeList(catalog, value));
}
export async function readRoutes(tx, catalog, tenant, subscriber) {
  return (await readRouteLists(tx, catalog, tenant, [subscriber]))[0];
}
export function replaceRoutes(tx, catalog, tenant, subscriber, registrations) {
  return replaceRouteBatch(tx, catalog, tenant, [{ subscriber, registrations }]);
}

// One edit per interval partition, even when hundreds of producers move.
// A supplied previous list has already been read and checked in this transaction.
export async function replaceRouteBatch(tx, catalog, tenant, updates) {
  if (!updates.length) return;
  const edits = partitionEdits(forest(catalog)),
    guards = [],
    writes = new Map();
  const missing = updates.filter((u) => u.previous === undefined);
  const stored = await readRouteLists(
    tx,
    catalog,
    tenant,
    missing.map((u) => u.subscriber),
  );
  let offset = 0;
  const seen = new Set();
  for (const { subscriber, registrations, previous = stored[offset++] } of updates) {
    decodeDomain('id', subscriber);
    canonical(registrations);
    check(!seen.has(subscriber));
    seen.add(subscriber);
    if (!Array.isArray(registrations)) fail('INVALID_ROUTE', 'Expected registrations');
    const next = registrations.map((r) => registration(catalog, r));
    const before = new Map(previous.map((r) => [r.slot, r])),
      after = new Map(next.map((r) => [r.slot, r]));
    if (after.size !== next.length) fail('INVALID_ROUTE', 'Duplicate slot');
    const ranges = (rows) =>
      rows.filter((r) => r.kind === 'range').map((r) => occurrence(catalog, tenant, subscriber, r));
    edits.add(ranges(previous), ranges(next));
    for (const r of previous) {
      const row = rowKey(catalog, tenant, subscriber, r.slot);
      guards.push([row, r]);
      if (r.kind === 'field')
        guards.push([directKey(catalog, tenant, subscriber, r), { subscriber, slot: r.slot }]);
      if (equal(r, after.get(r.slot))) continue;
      if (r.kind === 'field') writes.set(directKey(catalog, tenant, subscriber, r), undefined);
      writes.set(row, undefined);
    }
    for (const r of next) {
      if (equal(r, before.get(r.slot))) continue;
      const row = rowKey(catalog, tenant, subscriber, r.slot);
      if (!before.has(r.slot)) guards.push([row, undefined]);
      writes.set(row, r);
      if (r.kind === 'field')
        writes.set(directKey(catalog, tenant, subscriber, r), { subscriber, slot: r.slot });
    }
    if (!equal(previous, next))
      writes.set(listKey(catalog, tenant, subscriber), next.length ? next : undefined);
  }
  const values = await readBatches(
    tx,
    guards.map(([key]) => key),
  );
  guards.forEach(([, expected], i) => check(equal(values[i], expected)));
  await edits.apply(tx);
  for (const [key, value] of writes)
    if (value === undefined) await tx.delete(key);
    else await tx.set(key, value);
}

// Find the first point that survives a lower cut. A complete cut includes
// source ID and slot. Subtree bounds use just the order, keeping ties safe.
function lowerBound(points, start, below) {
  let end = points.length;
  while (start < end) {
    const mid = start + Math.floor((end - start) / 2);
    if (below(points[mid])) start = mid + 1;
    else end = mid;
  }
  return start;
}

/** Report changes {fields:[{sourceId,selector}], points:[{view,partition,aggregate,order,sourceId,slot}]}.
 * Callers supply both old and new occurrence positions when a membership moves.
 * Return {subscribers, matches:[{subscriber,slot}], metrics:{intervalNodes,directEntries,matches}}.
 * Logical visits are budgeted; memory-adapter prefix scans still enumerate physical keys.
 * Max-upper pruning is conservative. Worst-case interval reporting is O(R).
 */
export async function affectedSubscribers(tx, catalog, tenant, changes, { maxVisits = Infinity } = {}) {
  decodeDomain('id', tenant);
  fields(changes, ['fields', 'points']);
  if (maxVisits !== Infinity && (!Number.isSafeInteger(maxVisits) || maxVisits < 0))
    fail('INVALID_ROUTE', 'Invalid visit budget');
  const { fields: rawFields = [], points: rawPoints = [] } = changes;
  if (!Array.isArray(rawFields) || !Array.isArray(rawPoints)) fail('INVALID_ROUTE', 'Expected change arrays');
  const fieldsNormalized = rawFields.map((r) => {
    fields(r, ['sourceId', 'selector']);
    return { sourceId: decodeDomain('id', r.sourceId), selector: selector(catalog, r.selector) };
  });
  const points = rawPoints.map((raw) => {
    const r = normalizeScope(catalog, raw);
    fields(r, ['view', 'partition', 'aggregate', 'order', 'sourceId', 'slot']);
    const s = scope(catalog, r);
    return {
      ...s,
      order: decodeDomain(catalog.views[s.view].contract.order, r.order),
      sourceId: decodeDomain('id', r.sourceId),
      slot: decodeDomain('string', r.slot),
    };
  });
  const metrics = { intervalNodes: 0, directEntries: 0, matches: 0 },
    matches = new Map(),
    internal = forest(catalog);
  const visit = (kind) => {
    if (metrics.intervalNodes + metrics.directEntries >= maxVisits)
      fail('ROUTE_BUDGET', 'Route visit budget exhausted');
    metrics[kind]++;
  };
  const add = (subscriber, slot) => {
    matches.set(canonical([subscriber, slot]), { subscriber, slot });
  };
  const direct = [];
  for (const r of new Map(fieldsNormalized.map((r) => [canonical(r), r])).values()) {
    const remaining = maxVisits - metrics.directEntries;
    const limit = remaining === Infinity ? Infinity : Math.min(Number.MAX_SAFE_INTEGER, remaining + 1);
    for (const { key, value } of await tx.scan({ prefix: directPrefix(catalog, tenant, r), limit })) {
      visit('directEntries');
      check(value && typeof value.subscriber === 'string' && typeof value.slot === 'string');
      direct.push({ key, value, r });
    }
  }
  const rows = await readBatches(
    tx,
    direct.map(({ value }) => rowKey(catalog, tenant, value.subscriber, value.slot)),
  );
  direct.forEach(({ key, value, r }, i) => {
    const descriptor = rows[i];
    check(
      descriptor?.kind === 'field' &&
        descriptor.slot === value.slot &&
        equal(descriptor.selector, r.selector) &&
        descriptor.sourceId === r.sourceId &&
        key === directKey(catalog, tenant, value.subscriber, descriptor),
    );
    add(value.subscriber, value.slot);
  });

  // Each partition sees one sorted point set. A right subtree cannot
  // contain a lower bound smaller than its parent. Its inherited first
  // point and the subtree maximum upper bound reject gaps between edits.
  const groups = new Map(),
    forests = [];
  for (const p of points) {
    const key = canonical([p.view, p.partition, p.aggregate]);
    if (!groups.has(key)) groups.set(key, new Map());
    groups.get(key).set(canonical([p.order, p.sourceId, p.slot]), p);
  }
  for (const group of groups.values()) {
    const sorted = [...group.values()],
      p = sorted[0],
      domain = catalog.views[p.view].contract.order;
    sorted.sort((a, b) => compareKey(domain, a, b));
    for (const bounded of [false, true]) {
      const s = { tenant, view: canonical([p.view, bounded]), partition: [...p.partition, p.aggregate] };
      forests.push({ s, bounded, domain, sorted, seen: new Set() });
    }
  }
  const headers = await readBatches(
    tx,
    forests.map(({ s }) => rootKey(internal, s)),
  );
  let level = [];
  function enqueue(tree, token, first) {
    if (token === null || first === tree.sorted.length) return;
    visit('intervalNodes');
    check(typeof token === 'string' && !tree.seen.has(token));
    tree.seen.add(token);
    level.push({ tree, token, first });
  }
  headers.forEach((header, i) => {
    if (header === undefined) return;
    check(typeof header?.head === 'string');
    enqueue(forests[i], header.head, 0);
  });
  while (level.length) {
    const current = level,
      candidates = [];
    level = [];
    const nodes = await readBatches(
      tx,
      current.map(({ tree, token }) => nodeKey(internal, tree.s, token)),
    );
    current.forEach(({ tree, token, first }, i) => {
      const n = nodes[i],
        { domain, bounded, sorted } = tree;
      check(
        n &&
          occurrenceToken(n) === token &&
          Number.isSafeInteger(n.height) &&
          n.height > 0 &&
          Number.isSafeInteger(n.size) &&
          n.size > 0 &&
          [n.left, n.right].every((x) => x === null || typeof x === 'string'),
      );
      const upper = n.aggregates?.upper;
      check(upper && (upper.unbounded === true || own(upper, 'order')));
      if (!upper.unbounded && compareDomain(domain, upper.order, sorted[first].order) < 0) return;
      const at = bounded
        ? lowerBound(sorted, first, (p) => compareDomain(domain, p.order, n.order) < 0)
        : first;
      enqueue(tree, n.left, first);
      enqueue(tree, n.right, at);
      if (at < sorted.length) candidates.push({ tree, n, at });
    });
    const descriptors = await readBatches(
      tx,
      candidates.map(({ n }) => rowKey(catalog, tenant, n.sourceId, n.slot)),
    );
    candidates.forEach(({ tree, n, at }, i) => {
      const r = descriptors[i],
        { s, domain, sorted } = tree;
      check(r?.kind === 'range' && equal(scope(catalog, r), scope(catalog, sorted[0])));
      const expected = occurrence(catalog, tenant, n.sourceId, r);
      check(
        expected.slot === n.slot &&
          equal(expected.order, n.order) &&
          expected.view === s.view &&
          equal(expected.contributions, n.contributions),
      );
      const pos = lowerBound(sorted, at, (p) => belowRange(domain, p, r));
      if (pos < sorted.length && !aboveRange(domain, sorted[pos], r)) add(n.sourceId, n.slot);
    });
  }
  const result = [...matches.values()].sort(
    (a, b) => compareDomain('id', a.subscriber, b.subscriber) || compareDomain('string', a.slot, b.slot),
  );
  metrics.matches = result.length;
  return { subscribers: [...new Set(result.map((r) => r.subscriber))], matches: result, metrics };
}
