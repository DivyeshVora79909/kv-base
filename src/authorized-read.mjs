import { intersectPrefixes } from './read-window.mjs';
import { forBatches } from './kv-data.mjs';
import { minHeap } from './min-heap.mjs';
import { ownerScan, resolveRequestAuthority, permits, permitsRecord } from './authority.mjs';
import { discloseSource } from './disclosure.mjs';
import { createOrderedStream } from './ordered-stream.mjs';
import { catalogKey, ownerRootsPrefix, rootKey, physicalRootKey, readPhysicalHeader, incomingPrefix, incomingKey, sourceKey } from './keys.mjs';
import { loadPathSources } from './reference-path.mjs';
import { validateRecord, projectRecord } from './catalog.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { treeAggregate, treeGet } from './tree.mjs';
import { normalizeRange, compareKey } from './range.mjs';
import { assertJson, canonical, compareDomain, decodeDomain, fail } from './values.mjs';

const invalid = () => fail('INVALID_READ', 'Invalid authorized read options');
const forbidden = () => fail('FORBIDDEN', 'Operation is not permitted');
const corrupt = () => fail('CORRUPT_STATE', 'Invalid discovery metadata');
const own = (value, key) => Object.hasOwn(value, key);
const natural = value => Number.isSafeInteger(value) && value >= 0;
export const ownerQueryFields = Object.freeze(['model','index','partition','where','orderBy','bounds','range','limit']);
const defaults = {
  maxDiscovery: 10000, maxStreams: 256, maxCandidates: 10000, maxRefills: 10000,
  maxNodeVisits: 100000, maxBatchCalls: 10000, maxReadBytes: 16 * 1024 * 1024,
  maxOutputBytes: 4 * 1024 * 1024, maxScannedKeys: 1000000, batchSize: 32,
};
function fields(value, allowed) {
  if (!value || typeof value !== 'object' || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) invalid();
  for (const key of Reflect.ownKeys(value)) {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (!allowed.includes(key) || !descriptor.enumerable || !own(descriptor, 'value')) invalid();
  }
}
function prepare(context, query, options, allowed) {
  fields(options, [...Object.keys(defaults), 'getAuthority', 'onMetrics']);
  if (typeof options.getAuthority !== 'function' || (options.onMetrics !== undefined && typeof options.onMetrics !== 'function')) invalid();
  const limits = { ...defaults, ...options };
  for (const key of Object.keys(defaults)) if (!natural(limits[key])) invalid();
  if (limits.batchSize === 0) invalid();
  fields(query, allowed);
  if (allowed.includes('limit') && !natural(query.limit)) invalid();
  // Validate ordinary data before detaching, without executing user accessors.
  assertJson(context); canonical(query);
  return { context: structuredClone(context), query: structuredClone(query), limits };
}
function work(tx, limits) {
  const metrics = { discovery: 0, streams: 0, candidates: 0, refills: 0, nodes: 0,
    batches: 0, readBytes: 0, outputBytes: 0, outputs: 0, scans: 0, scannedKeys: 0 };
  const caps = { discovery: 'maxDiscovery', streams: 'maxStreams', candidates: 'maxCandidates',
    refills: 'maxRefills', nodes: 'maxNodeVisits', batches: 'maxBatchCalls',
    readBytes: 'maxReadBytes', outputBytes: 'maxOutputBytes', scannedKeys: 'maxScannedKeys' };
  function charge(name, amount = 1) {
    metrics[name] += amount;
    if (!Number.isSafeInteger(metrics[name]) || metrics[name] > limits[caps[name]]) fail('WORK_LIMIT', 'Authorized read budget exceeded');
  }
  function readBytes(key, value) {
    let count = Buffer.byteLength(key);
    if (value !== undefined) { try { count += Buffer.byteLength(canonical(value)); } catch { corrupt(); } }
    charge('readBytes', count);
  }
  async function fetch(keys, nodes = false) {
    const result = [];
    for (let start = 0; start < keys.length; start += limits.batchSize) {
      const part = keys.slice(start, start + limits.batchSize);
      charge('batches'); if (nodes) charge('nodes', part.length);
      const values = await tx.getMany(part);
      if (!Array.isArray(values) || values.length !== part.length) corrupt();
      values.forEach((value, index) => { readBytes(part[index], value); result.push(value); });
    }
    return result;
  }
  function output(record) { charge('outputBytes', Buffer.byteLength(canonical(record))); metrics.outputs++; }
  return { metrics, charge, fetch, readBytes, output };
}
async function authority(tx, catalog, context, limits, meter) {
  const scope = await resolveRequestAuthority(tx, catalog, context, limits.getAuthority, amount => meter.charge('discovery', amount));
  const [identity] = await meter.fetch([catalogKey(scope.tenant)]);
  if (identity !== undefined && identity !== catalog.identity) fail('CATALOG_MISMATCH', 'Store catalog identity differs');
  return scope;
}
function resource(catalog, scope, model) {
  if (typeof model !== 'string' || !own(catalog.models, model)
    || !permits(scope, { tenant: scope.tenant, model, owner: scope.actor }, 'read')) forbidden();
  return catalog.models[model];
}
async function result(records, meter, limits) {
  // Diagnostics are privileged host callbacks, separate from the disclosed page.
  if (limits.onMetrics) await limits.onMetrics(structuredClone(meter.metrics));
  return { records };
}

/** Point lookup uses the same tenant, source validation and record policy as
 * indexed and reverse reads. Absent and unreadable points return an empty page. */
export async function readPointAuthorized(store, catalog, context, query, options = {}) {
  const fixed = prepare(context, query, options, ['id']);
  decodeDomain('id', fixed.query.id);
  return store.read(async tx => {
    const { context, query, limits } = fixed, meter = work(tx, limits);
    const scope = await authority(tx, catalog, context, limits, meter);
    meter.charge('candidates');
    const record = await discloseSource(catalog, scope, query.id, meter.fetch);
    const records = record ? [record] : [];
    records.forEach(meter.output);
    return result(records, meter, limits);
  });
}

/** Explicit publication reads the complete anchor partition. Only declared
 * aggregate fields are returned; membership counts and identities stay internal. */
export async function readAnchorSummaryAuthorized(store, catalog, context, query, options = {}) {
  const fixed = prepare(context, query, options, ['index', 'partition', 'anchorId', 'memberId']);
  return store.read(tx => readAnchorSummaryAuthorizedInTransaction(tx, catalog, fixed.context, fixed.query, fixed.limits));
}

export async function readAnchorSummaryAuthorizedInTransaction(tx, catalog, requestContext, requestQuery, options = {}) {
  const fixed = prepare(requestContext, requestQuery, options, ['index', 'partition', 'anchorId', 'memberId']);
  const index = resolveIndex(catalog, fixed.query.index), publication = index.publication;
  if (!publication || !Array.isArray(fixed.query.partition) || fixed.query.partition.length !== index.contract.partition.length) invalid();
  const partition = fixed.query.partition.map((value, position) => decodeDomain(index.contract.partition[position], value));
  const { context, limits, query } = fixed, meter = work(tx, limits);
  const scope = await authority(tx, catalog, context, limits, meter);
  const readTx = { getMany: keys => meter.fetch(keys), get: async key => (await meter.fetch([key], key.startsWith('node/')))[0] };
  const target = { tenant: scope.tenant, index: index.signature, partition };
  if (publication.memberModel) {
    if (query.anchorId !== undefined || typeof query.memberId !== 'string') invalid();
    resource(catalog, scope, index.signature[0]);
    meter.charge('candidates');
    const id = decodeDomain('id', query.memberId);
    const stored = await readTx.get(sourceKey(scope.tenant, id));
    if (!stored || stored.model !== publication.memberModel || !await permitsRecord(scope, stored, 'read')) forbidden();
    const record = validateRecord(catalog, stored);
    if (record.id !== id) corrupt();
    const sources = await loadPathSources(readTx, catalog, scope.tenant, [record]);
    const proof = projectRecord(catalog, record, sources).find(row =>
      row.view === index.view && canonical(row.partition) === canonical(partition));
    if (!proof) forbidden();
    const node = await treeGet(readTx, catalog, target, proof);
    if (!node || canonical(node.contributions) !== canonical(proof.contributions)) corrupt();
  } else if (publication.tenantResource) {
    if (query.anchorId !== undefined || query.memberId !== undefined) invalid();
    resource(catalog, scope, index.signature[0]);
  } else {
    const anchorId = partition[publication.anchorPartition];
    if (query.memberId !== undefined || query.anchorId !== undefined && query.anchorId !== anchorId) invalid();
    meter.charge('candidates');
    const anchor = await discloseSource(catalog, scope, anchorId, meter.fetch, { model: index.signature[0] });
    if (!anchor) forbidden();
  }
  const full = await treeAggregate(readTx, catalog, target);
  const summary = Object.fromEntries(publication.aggregates.map(name => [name, full[name]]));
  meter.output(summary);
  if (limits.onMetrics) await limits.onMetrics(structuredClone(meter.metrics));
  return { summary };
}

// Intersect two ordered inventories in the same snapshot. First finish
// small permission sets cheaply. For a wider scope, advance both prefixes
// in bounded pages until one is exhausted. A partial list is never a result.
function ownerDirectory(tx, catalog, scope, model, limits, meter) {
  const directLimit = 8,
    pageSize = 256;
  const { tenant } = scope,
    next = ownerScan(scope);
  const owners = next ? [...scope.accessible] : scope.accessible,
    headers = new Map();
  let more = !!next,
    after;
  async function scan(read, width) {
    const limit = Math.min(width, limits.maxDiscovery - meter.metrics.discovery + 1);
    const before = tx.inspect().metrics.scannedKeys;
    const rows = await read(limit);
    meter.metrics.scans++;
    meter.charge('scannedKeys', tx.inspect().metrics.scannedKeys - before);
    meter.charge('discovery', rows.length);
    for (const { key, value } of rows) meter.readBytes(key, value);
    return { rows, full: rows.length === limit };
  }
  async function extend(width) {
    const { rows, full } = await scan(limit => next(limit, after), width);
    for (const row of rows) owners.push(row.value.id);
    more = full;
    after = rows.at(-1)?.key;
  }
  async function fetch(keys, nodes) {
    if (nodes) return meter.fetch(keys, true);
    const missing = keys.filter(key => !headers.has(key));
    if (missing.length) {
      const rows = await meter.fetch(missing);
      missing.forEach((key, i) => headers.set(key, rows[i]));
    }
    return keys.map(key => headers.get(key));
  }
  async function targets(plan, base) {
    const { view, ownerPartition: position } = plan;
    const prefix = ownerRootsPrefix(catalog, tenant, view, base, position);
    const target = owner => {
      const partition = [...base];
      partition[position] = owner;
      return { tenant, view, partition };
    };
    if (more && !after) await extend(directLimit);
    const populated = [];
    if (prefix && (more || owners.length > directLimit)) {
      let gt;
      for (;;) {
        const width = Math.min(pageSize, owners.length - populated.length);
        const { rows, full } = await scan(limit => tx.scan({ prefix, gt, limit }), width);
        for (const { key, value } of rows) {
          const owner = value?.partition?.[position];
          if (
            typeof owner !== 'string' ||
            !owner ||
            typeof value.head !== 'string' ||
            typeof value.revision !== 'string' ||
            !Number.isSafeInteger(value.size) ||
            value.size < 1
          )
            corrupt();
          const entry = target(owner);
          if (key !== rootKey(catalog, entry) || canonical(entry.partition) !== canonical(value.partition))
            corrupt();
          headers.set(key, value);
          populated.push(entry);
        }
        if (!full) {
          const allowed = [];
          await forBatches(populated, limits.batchSize, async ({ partition }, i) => {
            allowed[i] = await permitsRecord(scope, { tenant, model, owner: partition[position] }, 'read');
          });
          return populated.filter((_, i) => allowed[i]);
        }
        gt = rows.at(-1).key;
        if (populated.length === owners.length) {
          if (!more) break;
          await extend(Math.min(pageSize, owners.length));
          if (populated.length === owners.length) break;
        }
      }
    }
    while (more) await extend(pageSize);
    meter.charge('discovery', owners.length);
    const result = owners.map(target);
    // When direct probes are cheaper, count only populated streams against
    // the open-stream budget for a wide permission set.
    if (result.length <= directLimit) return result;
    const roots = await fetch(result.map(t => physicalRootKey(catalog, t)));
    return result.filter((t, i) => readPhysicalHeader(catalog, t.view, roots[i]) !== undefined);
  }
  return { targets, fetch };
}

// Restrict automatic selection to equivalent one-row-per-record projections.
// Every partition field besides the trusted owner must be bound. Remaining
// equalities are checked on the disclosed source before applying the limit.
async function chooseIndex(catalog, directory, model, query, meter, pinned) {
  const { where = {}, orderBy, bounds = {} } = query;
  // A complete occurrence cut names a slot owned by one particular index.
  if (query.range?.lower?.sourceId !== undefined || query.range?.upper?.sourceId !== undefined) invalid();
  if (
    own(query, 'partition') ||
    !Array.isArray(orderBy) ||
    !orderBy.length ||
    !where ||
    Array.isArray(where) ||
    typeof where !== 'object'
  )
    invalid();
  for (const [field, value] of Object.entries(where)) {
    if (
      field === 'redacted' ||
      !own(model.schema.properties, field) ||
      !['boolean', 'string'].includes(typeof value)
    )
      invalid();
  }
  fields(bounds, orderBy);
  for (const field of Object.keys(bounds)) {
    if (field === 'redacted' || own(where, field) || orderBy.indexOf(field) !== orderBy.lastIndexOf(field))
      invalid();
  }
  const choices = [];
  let ordering, components;
  for (const binding of model.memberships) {
    const { view } = binding,
      plan = model.ownerPlans[view];
    if (
      (pinned && pinned !== view) ||
      !plan ||
      binding.when ||
      binding.onMissing !== 'reject' ||
      Object.keys(plan.slots).length !== 1 ||
      !own(plan.slots, binding.slot)
    )
      continue;
    const { contract, signature } = catalog.indexes[view];
    if (
      binding.order.length !== orderBy.length ||
      !binding.order.every((sel, i) => !sel.path && (sel.field ?? sel.header) === orderBy[i])
    )
      continue;
    if (
      binding.partition.some(
        (sel, i) => i !== plan.ownerPartition && (sel.path || !sel.field || !own(where, sel.field)),
      )
    )
      continue;
    // A wire string can represent either text or an exact integer. The
    // chosen access path must never change how two records compare.
    const semantics = canonical([binding.order, contract.order]);
    if (ordering && semantics !== ordering) invalid();
    if (!ordering) {
      const cuts = binding.order.map(({ field }, i) => {
        const name = orderBy[i];
        let range;
        if (own(bounds, name)) {
          if (!field) invalid();
          range = normalizeRange(contract.order[i], bounds[name]);
          if (
            (!range.lower && !range.upper) ||
            range.lower?.sourceId !== undefined ||
            range.upper?.sourceId !== undefined
          )
            invalid();
        } else if (field && own(where, field)) {
          const cut = { value: decodeDomain(contract.order[i], where[field]) };
          range = { lower: cut, upper: cut };
        }
        return range;
      });
      if (cuts.some(Boolean)) components = cuts;
      ordering = semantics;
    }
    const values = binding.partition.map((sel, i) =>
      i === plan.ownerPartition ? null : decodeDomain(contract.partition[i], where[sel.field]),
    );
    choices.push({ signature, values, plan });
  }
  if (!choices.length) invalid();
  // A single compatible path needs no estimates or extra reads.
  if (choices.length === 1 || query.limit === 0) {
    const { signature, values, plan } = choices[0];
    meter.metrics.index = signature;
    return { index: signature, components, partition: values.filter((_, i) => i !== plan.ownerPartition) };
  }
  for (const choice of choices) {
    choice.targets = await directory.targets(choice.plan, choice.values);
    const headers = await directory.fetch(choice.targets.map(target => physicalRootKey(catalog, target)));
    choice.size = 0n;
    for (let i = 0; i < headers.length; i++) {
      const header = readPhysicalHeader(catalog, choice.targets[i].view, headers[i]);
      if (header === undefined) continue;
      if (typeof header?.head !== 'string' || !Number.isSafeInteger(header.size) || header.size < 1)
        corrupt();
      choice.size += BigInt(header.size);
    }
  }
  choices.sort((a, b) => (a.size < b.size ? -1 : a.size > b.size ? 1 : b.values.length - a.values.length));
  const { signature, values, plan, targets } = choices[0];
  meter.metrics.index = signature;
  return {
    index: signature,
    components,
    partition: values.filter((_, i) => i !== plan.ownerPartition),
    targets,
  };
}

async function allowedOccurrence(catalog, scope, query, plan, partition, node, meter) {
  meter.charge('candidates');
  let validatedSource;
  const fetchSource = async keys => {
    const values = await meter.fetch(keys, false);
    const sourcePosition = keys.indexOf(sourceKey(scope.tenant, node.sourceId));
    if (sourcePosition !== -1) validatedSource = values[sourcePosition];
    return values;
  };
  const record = await discloseSource(catalog, scope, node.sourceId, fetchSource, {
    occurrence: { ...node, view: plan.view, partition },
  });
  // Every candidate is validated against complete source facts before model,
  // membership and permission filters. Other contributors share this stream.
  if (validatedSource.model !== query.model || !own(plan.slots, node.slot)) return;
  if (validatedSource.owner !== partition[plan.ownerPartition]) corrupt();
  if (!record) corrupt();
  if (
    query.where &&
    Object.entries(query.where).some(
      ([field, value]) => !own(record.data, field) || record.data[field] !== value,
    )
  )
    return;
  return record;
}

/** Distinct visible order prefixes for one model in one or more partitions. */
export async function readDistinctAuthorized(store, catalog, requestContext, requestQuery, options = {}) {
  const { context, query, limits } = prepare(requestContext, requestQuery, options, [
    'model',
    'index',
    'partitions',
    'prefixLength',
    'range',
    'limit',
  ]);
  const { partitions, prefixLength, limit } = query;
  if (!Array.isArray(partitions) || !partitions.length || !natural(prefixLength) || !prefixLength) invalid();
  return store.read(async tx => {
    const meter = work(tx, limits);
    const scope = await authority(tx, catalog, context, limits, meter);
    const model = resource(catalog, scope, query.model);
    const { view, contract } = resolveIndex(catalog, query.index);
    const plan = model.ownerPlans[view];
    if (!plan || prefixLength > contract.order.length) invalid();
    // A readable child never grants visibility into a parent's order fields.
    for (const binding of model.memberships) {
      if (binding.view !== view || !own(plan.slots, binding.slot)) continue;
      if (
        [...binding.partition, ...binding.order.slice(0, prefixLength)].some(
          s => s.path || s.field === 'redacted',
        )
      )
        invalid();
    }
    const domain = contract.order.slice(0, prefixLength);
    const range = normalizeRange(domain, query.range);
    if (range.lower?.sourceId !== undefined || range.upper?.sourceId !== undefined) invalid();
    const directory = ownerDirectory(tx, catalog, scope, query.model, limits, meter);
    const groups = [];
    for (const values of partitions) {
      if (!Array.isArray(values) || values.length !== contract.partition.length - 1) invalid();
      let offset = 0;
      const base = contract.partition.map((type, i) =>
        i === plan.ownerPartition ? null : decodeDomain(type, values[offset++]),
      );
      if (!limit) continue;
      const targets = await directory.targets(plan, base);
      meter.charge('streams', targets.length);
      groups.push(
        targets.map(({ partition }) => {
          let stream;
          return {
            async next(before) {
              if (stream) meter.charge('refills');
              stream ??= await createOrderedStream(
                catalog,
                { tenant: scope.tenant, view, partition },
                {},
                directory.fetch,
              );
              for (;;) {
                const node = await stream.next(before);
                if (!node) return;
                if (await allowedOccurrence(catalog, scope, query, plan, partition, node, meter)) return node;
              }
            },
          };
        }),
      );
    }
    const values = [];
    await intersectPrefixes(groups, domain, range, limit, limits.batchSize, value => {
      meter.output(value);
      values.push(value);
    });
    if (limits.onMetrics) await limits.onMetrics(structuredClone(meter.metrics));
    return { values };
  });
}

/** Same-snapshot owner merge. Heads and iterator paths survive each heap pop;
 * no cross-request continuation or visible rank is implied. */
export async function readAuthorized(store, catalog, context, query, options = {}) {
  const fixed = prepare(context, query, options, ownerQueryFields);
  return store.read(tx => readAuthorizedInTransaction(tx, catalog, fixed.context, fixed.query, fixed.limits));
}

export async function readAuthorizedInTransaction(tx, catalog, context, query, options = {}) {
  return mergeAuthorized(tx,catalog,context,query,options);
}

export async function mergeAuthorized(tx, catalog, requestContext, requestQuery, options, page) {
  const fixed = prepare(requestContext, requestQuery, options, ownerQueryFields);
  const { context, query, limits } = fixed,
    meter = work(tx, limits);
  const scope = await authority(tx, catalog, context, limits, meter);
  const last = page && (await page.start(scope));
  const model = resource(catalog, scope, query.model);
  if (own(query, 'index') && (own(query, 'where') || own(query, 'orderBy') || own(query, 'bounds')))
    invalid();
  const directory = ownerDirectory(tx, catalog, scope, query.model, limits, meter);
  const chosen = own(query, 'index')
    ? query
    : await chooseIndex(catalog, directory, model, query, meter, page?.pinned);
  const { view, contract } = resolveIndex(catalog, chosen.index);
  const plan = model.ownerPlans[view];
  if (!plan) invalid();
  if (!Array.isArray(chosen.partition) || chosen.partition.length !== contract.partition.length - 1)
    invalid();
  const partition = [];
  let position = 0;
  contract.partition.forEach((domain, index) => {
    partition.push(index === plan.ownerPartition ? null : decodeDomain(domain, chosen.partition[position++]));
  });
  if (own(query, 'range') && query.range === undefined) invalid();
  const range = own(query, 'range') ? normalizeRange(contract.order, query.range) : {};
  if (last) range.lower = { value: last.order, sourceId: last.sourceId, slot: last.slot, inclusive: false };
  const records = [];
  if (page) {
    page.view = view;
    page.revisions = [];
  }
  const compare = (a, b) => compareKey(contract.order, a.head, b.head);
  const heap = minHeap(compare),
    { push, pop } = heap;
  async function advance(item, refill) {
    if (refill) meter.charge('refills');
    for (;;) {
      const node = await item.stream.next();
      if (!node) return;
      const record = await allowedOccurrence(catalog, scope, query, plan, item.partition, node, meter);
      if (!record) continue;
      push({ ...item, head: node, record });
      return;
    }
  }
  if (query.limit > 0) {
    // Independent heads may descend concurrently in the same snapshot. Drain
    // every outstanding read before returning an error to the transaction owner.
    const targets = chosen.targets ?? (await directory.targets(plan, partition));
    meter.charge('streams', targets.length);
    await forBatches(targets, limits.batchSize, async target => {
      const stream = await createOrderedStream(catalog, target, range, directory.fetch, chosen.components);
      if (page && !page.live && stream.revision !== null)
        page.revisions.push([target.partition[plan.ownerPartition], stream.revision]);
      await advance({ stream, partition: target.partition }, false);
    });
    // Both discovery directions must fence exactly the same populated roots,
    // regardless of page size, asynchronous completion order or hidden owners.
    if (page && !page.live) page.revisions.sort(([a], [b]) => compareDomain('id', a, b));
    while (heap.length && records.length < query.limit) {
      const item = pop();
      meter.output(item.record);
      records.push(item.record);
      if (records.length < query.limit) await advance(item, true);
      else if (page) {
        if (!heap.length) await advance(item, true);
        if (heap.length)
          page.position = { order: item.head.order, sourceId: item.head.sourceId, slot: item.head.slot };
      }
    }
  }
  return result(records, meter, limits);
}

/** Reverse-reference discovery composes existing metadata and source disclosure.
 * Scan accounting is post-fetch; the memory adapter physically enumerates its Map. */
export async function readIncomingAuthorized(store, catalog, context, query, options = {}) {
  const fixed = prepare(context, query, options, ['targetId', 'model', 'slot', 'limit']);
  decodeDomain('id', fixed.query.targetId); decodeDomain('string', fixed.query.slot);
  return store.read(async tx => {
    const { context, query, limits } = fixed, meter = work(tx, limits);
    const scope = await authority(tx, catalog, context, limits, meter);
    const model = resource(catalog, scope, query.model);
    const spec = model.references.find(item => item.slot === query.slot);
    if (!spec) invalid();
    const [storedTarget] = await meter.fetch([sourceKey(scope.tenant, query.targetId)]);
    if (storedTarget === undefined) forbidden();
    let target;
    try {
      target = validateRecord(catalog, storedTarget);
      if (target.tenant !== scope.tenant || target.id !== query.targetId) corrupt();
    } catch { corrupt(); }
    if (!spec.targets.includes(target.model)) invalid();
    const records = new Map();
    const reverseSlot = spec.resolvedReverseSlot ?? spec.reverseSlot;
    if (query.limit > 0 && reverseSlot) {
      const view = model.memberships.find(m => m.slot === reverseSlot).view, partition = [target.id];
      meter.charge('streams');
      const stream = await createOrderedStream(catalog, { tenant:scope.tenant, view, partition }, {}, meter.fetch);
      for (let node; (node = await stream.next());) {
        meter.charge('discovery'); meter.charge('candidates');
        if (node.slot !== reverseSlot) corrupt();
        const reference = { tenant:scope.tenant, sourceId:node.sourceId, slot:spec.slot, targetId:target.id, targets:spec.targets, position:0 };
        const record = await discloseSource(catalog, scope, node.sourceId, meter.fetch,
          { model:query.model, occurrence:{ ...node, view, partition }, reference });
        if (record) records.set(record.id, record);
      }
    } else if (query.limit > 0) {
      // Read one beyond the remaining discovery budget to detect truncation.
      const before = tx.inspect().metrics.scannedKeys;
      const entries = await tx.scan({ prefix: incomingPrefix(catalog, scope.tenant, target.id), limit: limits.maxDiscovery - meter.metrics.discovery + 1 });
      meter.metrics.scans++;
      meter.charge('scannedKeys', tx.inspect().metrics.scannedKeys - before);
      for (const { key, value: ref } of entries) {
        meter.charge('discovery'); meter.charge('candidates'); meter.readBytes(key, ref);
        try {
          decodeDomain('id', ref?.sourceId);
          if (!ref || ref.targetId !== target.id || !ref.targets.includes(target.model)
            || key !== incomingKey(catalog, scope.tenant, target.id, ref)) corrupt();
        } catch { corrupt(); }
        const record = await discloseSource(catalog, scope, ref.sourceId, meter.fetch, { reference: ref });
        if (record?.model === query.model && ref.slot === query.slot) records.set(record.id, record);
      }
    }
    const page = [...records.values()].sort((a, b) => compareDomain('id', a.id, b.id)).slice(0, query.limit);
    page.forEach(meter.output);
    return result(page, meter, limits);
  });
}
