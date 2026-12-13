import { readBatches } from './kv-data.mjs';
import { canonical, fingerprint, decodeDomain, compareDomain, fail } from './values.mjs';
import { projectRecord } from './catalog.mjs';
import { rootKey, nodeKey, occurrenceToken, potentialOwnerKey } from './keys.mjs';
import { partitionEdits } from './tree.mjs';
import { normalizeRange, belowRange, aboveRange } from './range.mjs';
import { normalizeScope } from './index-declaration.mjs';
import { loadPathSources } from './reference-path.mjs';

const check = (ok) => {
  if (!ok) fail('CORRUPT_STATE', 'Missing or mismatched potential entry');
};
const equal = (a, b) => (a === undefined || b === undefined ? a === b : canonical(a) === canonical(b));
export function potentialCatalog(catalog) {
  return {
    identity: fingerprint(['internal-potential-avl-v1', catalog.storageId ?? catalog.identity]),
    views: Object.fromEntries(
      Object.entries(catalog.views).map(([name, v]) => [
        name,
        { contract: { partition: v.contract.partition, order: v.contract.order, aggregates: {} } },
      ]),
    ),
  };
}
function owner(value) {
  check(
    value &&
      typeof value === 'object' &&
      !Array.isArray(value) &&
      Object.keys(value).length === 1 &&
      Object.hasOwn(value, 'producer') &&
      typeof value.producer === 'string',
  );
  decodeDomain('id', value.producer);
  return value.producer;
}
function inventory(catalog, tenant, outputs, sources) {
  if (!Array.isArray(outputs)) fail('INVALID_CALCULATION', 'Expected potential outputs');
  const roles = new Set(),
    ids = new Set(),
    occurrences = new Map();
  for (const output of outputs) {
    decodeDomain('string', output.role);
    if (roles.has(output.role) || ids.has(output.record?.id))
      fail('INVALID_CALCULATION', 'Duplicate potential role or output');
    roles.add(output.role);
    ids.add(output.record.id);
    if (output.record.tenant !== tenant || !catalog.models[output.record.model]?.managed)
      fail('INVALID_CALCULATION', 'Potential output must be managed in this tenant');
    for (const projected of projectRecord(catalog, output.record, sources)) {
      const { inputs, contributions, ...o } = projected;
      o.contributions = {};
      const key = canonical([o.view, o.partition, o.sourceId, o.slot]);
      check(!occurrences.has(key));
      occurrences.set(key, o);
    }
  }
  return { ids, occurrences };
}
export async function outputPathSources(tx, catalog, tenant, outputs, overrides = new Map()) {
  return loadPathSources(
    tx,
    catalog,
    tenant,
    outputs.map((output) => output.record),
    {},
    overrides,
  );
}
export function replacePotential(tx, catalog, tenant, producerId, oldOutputs, newOutputs, options) {
  return replacePotentialBatch(tx, catalog, tenant, [{ producerId, oldOutputs, newOutputs }], options);
}

// Project both sides against their own authored path context. Only an
// occurrence changing position or existence can change the potential DAG.
export async function replacePotentialBatch(tx, catalog, tenant, updates, { oldSources } = {}) {
  decodeDomain('id', tenant);
  const edits = partitionEdits(potentialCatalog(catalog)),
    owners = new Map(),
    positions = [],
    withdraw = new Set(),
    deleted = new Set(),
    scopes = new Map();
  const previous = await outputPathSources(
    tx,
    catalog,
    tenant,
    updates.flatMap((u) => u.oldOutputs),
    oldSources,
  );
  const current = await outputPathSources(
    tx,
    catalog,
    tenant,
    updates.flatMap((u) => u.newOutputs),
  );
  for (const { producerId, oldOutputs, newOutputs } of updates) {
    decodeDomain('id', producerId);
    const before = inventory(catalog, tenant, oldOutputs, previous);
    const after = inventory(catalog, tenant, newOutputs, current);
    for (const id of new Set([...before.ids, ...after.ids])) {
      check(!owners.has(id));
      owners.set(id, { producerId, had: before.ids.has(id), has: after.ids.has(id) });
      if (!after.ids.has(id)) {
        withdraw.add(id);
        deleted.add(id);
      }
    }
    edits.add(before.occurrences.values(), after.occurrences.values());
    for (const [key, row] of before.occurrences)
      if (!equal(row, after.occurrences.get(key))) positions.push(row);
    for (const [key, row] of after.occurrences) {
      if (!equal(row, before.occurrences.get(key))) positions.push(row);
      const scope = { tenant, view: row.view, partition: row.partition };
      scopes.set(canonical(scope), scope);
    }
    // Authored path edits have already reprojected actual rows. Only
    // remove an old row early if it can still occupy a non-final position.
    if (oldOutputs.length && newOutputs.length) {
      const prior = catalog.hasReferencePaths
        ? inventory(catalog, tenant, oldOutputs, await outputPathSources(tx, catalog, tenant, oldOutputs))
        : before;
      for (const [key, row] of prior.occurrences)
        if (!equal(row, after.occurrences.get(key))) withdraw.add(row.sourceId);
    }
  }
  const keys = [...owners.keys()].map((id) => potentialOwnerKey(catalog, tenant, id));
  const values = await readBatches(tx, keys);
  const fields = [];
  let i = 0;
  for (const [sourceId, { producerId, had, has }] of owners) {
    check(had ? owner(values[i]) === producerId : values[i] === undefined);
    if (had !== has) {
      fields.push({ sourceId, selector: { header: 'id' } });
      if (has) await tx.set(keys[i], { producer: producerId });
      else await tx.delete(keys[i]);
    }
    i++;
  }
  await edits.apply(tx);
  return { fields, positions, scopes, withdraw, deleted };
}

// Traverse the union of all requested ranges once per partition. Identical
// bounds share one result set, even across slots and different aggregates.
export async function potentialPredecessors(tx, catalog, tenant, reads, { maxVisits = Infinity } = {}) {
  decodeDomain('id', tenant);
  if (!Array.isArray(reads)) fail('INVALID_CALCULATION', 'Expected reads');
  if (maxVisits !== Infinity && (!Number.isSafeInteger(maxVisits) || maxVisits < 0))
    fail('INVALID_CALCULATION', 'Invalid potential visit budget');
  let visits = 0;
  const visit = () => {
    if (visits >= maxVisits) fail('POTENTIAL_BUDGET', 'Potential visit budget exhausted');
    visits++;
  };
  const fetch = (keys) => (tx.getMany ? readBatches(tx, keys) : Promise.all(keys.map((key) => tx.get(key))));
  const internal = potentialCatalog(catalog),
    groups = new Map(),
    owners = new Map();
  function target(id) {
    if (!owners.has(id)) {
      visit();
      owners.set(id, { required: false, targets: new Set() });
    }
    return owners.get(id);
  }
  const slots = reads.map((input) => {
    const read = input?.kind === 'range' ? normalizeScope(catalog, input) : input;
    const slot = decodeDomain('string', read.slot);
    if (read.kind === 'field') {
      const producers = new Set();
      target(decodeDomain('id', read.sourceId)).targets.add(producers);
      return { slot, producers };
    }
    if (read.kind !== 'range') fail('INVALID_CALCULATION', 'Invalid potential read');
    const view = Object.hasOwn(catalog.views, read.view) && catalog.views[read.view];
    if (!view || !Object.hasOwn(view.contract.aggregates, read.aggregate))
      fail('INVALID_CALCULATION', 'Unknown view or aggregate');
    const scope = { tenant, view: read.view, partition: read.partition };
    const key = rootKey(internal, scope),
      options = {};
    for (const side of ['lower', 'upper']) if (Object.hasOwn(read, side)) options[side] = read[side];
    const domain = view.contract.order,
      range = normalizeRange(domain, options),
      signature = canonical(range);
    if (!groups.has(key)) groups.set(key, { scope, domain, ranges: new Map(), seen: new Set() });
    const { ranges } = groups.get(key);
    if (!ranges.has(signature)) ranges.set(signature, { range, producers: new Set() });
    return { slot, producers: ranges.get(signature).producers };
  });
  let level = [];
  function schedule(group, token, queries) {
    if (token === null || !queries.length) return;
    check(typeof token === 'string' && !group.seen.has(token));
    group.seen.add(token);
    visit();
    level.push({ group, token, queries });
  }
  const headers = await fetch([...groups.keys()]);
  [...groups.values()].forEach((group, i) => {
    const header = headers[i];
    if (header === undefined) return;
    check(typeof header?.head === 'string');
    schedule(group, header.head, [...group.ranges.values()]);
  });
  while (level.length) {
    const current = level;
    level = [];
    const nodes = await fetch(current.map(({ group, token }) => nodeKey(internal, group.scope, token)));
    current.forEach(({ group, token, queries }, i) => {
      const n = nodes[i],
        { domain } = group;
      check(
        n &&
          occurrenceToken(n) === token &&
          Number.isSafeInteger(n.height) &&
          n.height > 0 &&
          Number.isSafeInteger(n.size) &&
          n.size > 0 &&
          [n.left, n.right].every((x) => x === null || typeof x === 'string') &&
          equal(n.contributions, {}) &&
          equal(n.aggregates, {}),
      );
      decodeDomain(domain, n.order);
      decodeDomain('id', n.sourceId);
      decodeDomain('string', n.slot);
      const left = [],
        right = [];
      for (const q of queries) {
        const below = belowRange(domain, n, q.range),
          above = aboveRange(domain, n, q.range);
        if (!below && !above) {
          const entry = target(n.sourceId);
          entry.required = true;
          entry.targets.add(q.producers);
        }
        if (!below && n.left !== null) left.push(q);
        if (!above && n.right !== null) right.push(q);
      }
      schedule(group, n.left, left);
      schedule(group, n.right, right);
    });
  }
  const values = await fetch([...owners.keys()].map((id) => potentialOwnerKey(catalog, tenant, id)));
  [...owners.values()].forEach(({ required, targets }, i) => {
    if (values[i] === undefined) {
      check(!required);
      return;
    }
    const id = owner(values[i]);
    for (const set of targets) set.add(id);
  });
  const sorted = new Map();
  const bySlot = slots.map(({ slot, producers }) => {
    if (!sorted.has(producers))
      sorted.set(
        producers,
        [...producers].sort((a, b) => compareDomain('id', a, b)),
      );
    return { slot, producers: sorted.get(producers) };
  });
  return { bySlot, visits };
}
