import { joinedKey, projectJoined } from './projection-join.mjs';
import { readBatches } from './kv-data.mjs';
import { readManifest, checkSharedProjection } from './catalog-storage.mjs';
import { sourceOracle, summarizeTree } from './oracle.mjs';
import { checkReactive } from './check-reactive.mjs';
import { canonical, decodeDomain, fail } from './values.mjs';
import { indexRootsPrefix, indexNodesPrefix, definitionsKey, ownerKey, ownersPrefix, catalogKey, sourcePrefix, sourceKey, rootKey, nodeKey, packedRootKey, packedNodeKey, occurrenceToken, allRootsPrefix, allNodesPrefix, allIncomingPrefix, allClaimsPrefix, incomingKey, claimKey } from './keys.mjs';

const ensure = (condition, message) => { if (!condition) fail('INTEGRITY', message); };
const same = (a, b) => canonical(a) === canonical(b);
function inventory(actual, expected, label) {
  ensure(actual.size === expected.size, `${label} inventory size`);
  for (const [key, value] of expected) ensure(actual.has(key) && same(actual.get(key), value), `${label} entry ${key}`);
}

// Verify budgets from the flat, sorted source inventory. Committed rows
// do not encode the order of separate admissions at one timestamp. The
// tightest remaining allowance must be satisfiable first, then the next.
function checkCharges(members, sources, {aggregate, max, duration, optional}) {
  const prefix = [0n];
  for (let start = 0; start < members.length;) {
    const now = members[start].order[0], capped = [];
    let end = start;
    while (end < members.length && members[end].order[0] === now) {
      const {sourceId, contributions} = members[end++];
      const data = sources.get(sourceId).data, weight = contributions[aggregate];
      ensure(weight > 0n, 'Invalid charge');
      prefix.push(prefix.at(-1) + weight);
      const bound = max.constant ?? data[max.field];
      if (optional && bound === undefined) continue;
      const span = decodeDomain('integer', duration.constant ?? data[duration.field]);
      ensure(span > 0n, 'Invalid charge duration');
      let lo = 0, hi = start;
      while (lo < hi) {
        const mid = Math.floor((lo + hi) / 2);
        if (members[mid].order[0] <= now - span) lo = mid + 1;
        else hi = mid;
      }
      const remaining = decodeDomain('integer', bound) - (prefix[start] - prefix[lo]);
      capped.push({remaining, weight});
    }
    let total = 0n;
    capped.sort((a,b) => a.remaining < b.remaining ? -1 : a.remaining > b.remaining ? 1 : 0);
    for (const {remaining, weight} of capped) {
      total += weight;
      ensure(total <= remaining, 'Window limit exceeded');
    }
    start = end;
  }
}

/** Complete source inventory, including independent sorting of each index. */
export async function checkStore(store, catalog, tenant, runtime, projectionTenants) {
  decodeDomain('id', tenant);
  return store.read(async tx => {
    const identity = await tx.get(catalogKey(tenant));
    const sources = await tx.scan({ prefix: sourcePrefix(tenant) });
    ensure(identity === catalog.identity || (identity === undefined && sources.length === 0), 'Catalog identity');
    for (const { key, value } of sources) ensure(value.tenant === tenant && key === sourceKey(tenant, value.id), 'Source storage identity');
    const first = await tx.get(definitionsKey(tenant));
    const manifest = await readManifest(tx,tenant,first,catalog.manifest.pages.length);
    ensure(identity === undefined ? first === undefined : manifest && same(manifest,catalog.manifest),'Catalog definitions');
    const expected = sourceOracle(catalog, sources.map(row => row.value));
    if (Object.keys(catalog.stateMachines ?? {}).length) {
      const histories = new Map(expected.trees.map(tree => [rootKey(catalog, tree), tree.aggregates.history]));
      for (const { value: record } of sources) {
        const sm = catalog.stateMachines[record.model];
        if (!sm) continue;
        const field = catalog.models[record.model].transitions?.field ?? 'state';
        if (!Object.hasOwn(record.data, field)) continue;
        const history = histories.get(rootKey(catalog, { tenant, index: sm.index, partition: [record.id] }));
        ensure(history?.valid && history.last === record.data[field], 'State-history mismatch for ' + record.id);
      }
    }
    const load = async prefix => new Map((await tx.scan({ prefix })).map(row => [row.key, row.value]));
    inventory(await load(ownersPrefix(catalog, tenant)),
      new Map(sources.map(({ value }) => [ownerKey(catalog, value), value.model])), 'Owner');
    const roots = await load(allRootsPrefix(catalog, tenant));
    const nodes = await load(allNodesPrefix(catalog, tenant));
    const incoming = await load(allIncomingPrefix(catalog, tenant));
    const claims = await load(allClaimsPrefix(catalog, tenant));
    const sourceModels = new Map(sources.map(({value}) => [value.id, catalog.models[value.model]]));
    const physical = expected.references.filter(ref => {
      const spec = sourceModels.get(ref.sourceId).references.find(spec => spec.slot === ref.slot);
      return !(spec.resolvedReverseSlot ?? spec.reverseSlot);
    });
    inventory(incoming, new Map(physical.map(ref => [incomingKey(catalog, tenant, ref.targetId, ref), ref])), 'Incoming');
    inventory(claims, new Map(expected.claims.map(claim => [claimKey(catalog, tenant, claim.model, claim.slot, claim.values), claim])), 'Unique');
    checkTrees(catalog, sources, expected.trees, roots, nodes);
    await checkReactive(tx, catalog, tenant, sources.map(row => row.value));
    const report = { sources: sources.length, trees: roots.size, occurrences: nodes.size, references: expected.references.length, claims: claims.size };
    if (runtime) {
      const result = await checkProjections(tx, catalog, tenant, sources, expected.trees, runtime, projectionTenants, load);
      if (projectionTenants) report.projections = result;
    }
    return report;
  });
}

// Reconstruct inputs from original records, independently of stored source
// headers, contribution records, dirty routing and the incremental writer.
async function checkProjections(tx, catalog, tenant, sources, trees, runtime, projectionTenants, load) {
  const { derivedCatalog, specs, topoOrder, namespace } = runtime;
  const complete = projectionTenants !== undefined;
  const selected = topoOrder.map(id => specs[id])
    .filter(spec => complete || (spec.consistency === 'transactional' && !spec.shared));
  if (complete && (await tx.scan({ prefix: namespace + '/dirty/', limit: 1 })).length)
    fail('PENDING_WORK', 'Drain the projection graph before a shared audit');
  if (!selected.length) return;

  const inputs = new Map(), byProjection = new Map(), outputs = new Map(), contributions = new Map();
  function add(t) {
    if (!inputs.has(t.view)) inputs.set(t.view, []);
    inputs.get(t.view).push(t);
  }
  const records = new Map();
  function collect(rows) {
    if (!runtime.topoOrder.some(id => runtime.specs[id].join)) return;
    for (const {value} of rows) {
      if (!records.has(value.model)) records.set(value.model, []);
      records.get(value.model).push(value);
    }
  }
  collect(sources);
  for (const t of trees) add(t);
  for (const other of projectionTenants ?? []) {
    if (other === tenant) continue;
    if (await tx.get(catalogKey(other)) !== catalog.identity)
      fail('CATALOG_MISMATCH', 'Shared audit requires the same catalog on every supplied tenant');
    const rows = await tx.scan({ prefix: sourcePrefix(other) });
    for (const { key, value } of rows)
      ensure(value.tenant === other && key === sourceKey(other, value.id), 'Projection source identity');
    collect(rows);
    for (const t of sourceOracle(catalog, rows.map(row => row.value)).trees) add(t);
  }

  function joinedRows({join}) {
    const result = new Map();
    for (const [i, input] of join.inputs.entries()) {
      const record = input.kind === 'record';
      const rows = record ? records.get(input.model) : input.kind === 'index'
        ? inputs.get(input.view) : byProjection.get(input.derivedId);
      for (const t of rows ?? []) {
        const partition = record ? [t.id] : t.partition, tenant = t.tenant;
        const key = canonical([tenant, partition]);
        if (!result.has(key)) result.set(key, { tenant, partition, values: Array(join.inputs.length).fill(undefined) });
        result.get(key).values[i] = record ? t : { size: t.count, aggregates: t.aggregates };
      }
    }
    return result.values();
  }

  let count = 0;
  for (const spec of selected) {
    const parent = spec.source.kind === 'derived' && specs[spec.source.derivedId];
    const shared = spec.consistency === 'eventual' || spec.shared;
    if (shared) await checkSharedProjection(tx, catalog, spec.id);
    const groups = new Map();
    const upstream = spec.join ? joinedRows(spec) : parent ? byProjection.get(parent.id) : inputs.get(spec.sourceView);
    for (const t of upstream ?? []) {
      const sourceId = spec.join ? joinedKey(t) : parent ? parent.id + ':' + canonical([t.tenant, t.partition]) : rootKey(catalog, t);
      const result = spec.join ? projectJoined(spec, t, sourceId, t.values) : spec.project(structuredClone({
        tenant: t.tenant, partition: t.partition, sourceKey: sourceId, size: t.count, aggregates: t.aggregates,
      }));
      if (!result) continue;
      const owner = shared ? '__derived__' : t.tenant;
      const partition = decodeDomain(spec.contract.partition, result.partition ?? []);
      const order = decodeDomain(spec.contract.order, result.order);
      const values = Object.create(null);
      for (const [key, agg] of Object.entries(spec.contract.aggregates)) {
        const value = decodeDomain(spec.contract.inputs[agg.input], result.inputs[agg.input]);
        if (agg.implementation.requiresInputOrder) ensure(value === order[0], 'Projection mode ordering');
        values[key] = agg.implementation.lift(value);
      }
      const member = { sourceId, slot: spec.id, order, contributions: values };
      const scope = { tenant: owner, view: spec.view, partition };
      const id = canonical([owner, partition]);
      if (!groups.has(id)) groups.set(id, { ...scope, members: [] });
      groups.get(id).members.push(member);
      contributions.set(namespace + '/contrib/' + spec.id + '/' + sourceId, { ...scope, ...member });
    }
    byProjection.set(spec.id, [...groups.values()]);
    for (const t of groups.values()) {
      summarizeTree(derivedCatalog, t);
      if (!outputs.has(t.tenant)) outputs.set(t.tenant, []);
      outputs.get(t.tenant).push(t);
      count++;
    }
  }
  if (complete) {
    inventory(await load(namespace + '/contrib/'), contributions, 'Projection contribution');
    for (const owner of new Set([...projectionTenants, '__derived__'])) {
      checkTrees(derivedCatalog, [], outputs.get(owner) ?? [], await load(allRootsPrefix(derivedCatalog, owner)),
        await load(allNodesPrefix(derivedCatalog, owner)));
    }
  } else {
    // A local audit must never enumerate the other tenants or shared trees.
    const saved = await readBatches(tx, [...contributions.keys()]);
    let i = 0;
    for (const value of contributions.values()) {
      const actual = saved[i++];
      ensure(actual && same(actual, value), 'Projection contribution');
    }
    for (const { id, view } of selected) {
      checkTrees(derivedCatalog, [], byProjection.get(id), await load(indexRootsPrefix(derivedCatalog, tenant, view)),
        await load(indexNodesPrefix(derivedCatalog, tenant, view)));
    }
  }
  return { tenants: projectionTenants?.length ?? 1, trees: count, occurrences: contributions.size };
}

export function checkTrees(catalog,sources,trees,roots,nodes){
  // Tuple fields and record IDs can contain arbitrary path text.
  const tenant = trees[0]?.tenant;
  const rootPack = tenant && allRootsPrefix(catalog, tenant) + 'pack/';
  const nodePack = tenant && allNodesPrefix(catalog, tenant) + 'pack/';
  const unpackedRoots = new Map(), unpackedNodes = new Map();
  let logicalRootsCount = 0, logicalNodesCount = 0;
  for (const [k, v] of roots) {
    if (rootPack && k.startsWith(rootPack)) {
      ensure(v && typeof v === 'object' && !Array.isArray(v), 'Packed root container');
      for (const [view, header] of Object.entries(v)) {
        ensure(catalog.indexes?.[view]?.packKey !== undefined, 'Unexpected packed root view');
        unpackedRoots.set(canonical([k, view]), header);
        logicalRootsCount++;
      }
    } else {
      unpackedRoots.set(k, v);
      logicalRootsCount++;
    }
  }
  for (const [k, v] of nodes) {
    if (nodePack && k.startsWith(nodePack)) {
      ensure(v && typeof v === 'object' && !Array.isArray(v), 'Packed node container');
      for (const [view, node] of Object.entries(v)) {
        ensure(catalog.indexes?.[view]?.packKey !== undefined, 'Unexpected packed node view');
        unpackedNodes.set(canonical([k, view]), node);
        logicalNodesCount++;
      }
    } else {
      unpackedNodes.set(k, v);
      logicalNodesCount++;
    }
  }
  ensure(logicalRootsCount===trees.length, "Root inventory size");
  const budgets = new Map();
  for (const model of Object.values(catalog.models))
    for (const binding of model.windows) budgets.set(binding.view, binding.window);
  const records = budgets.size && new Map(sources.map(({value}) => [value.id,value]));
  const visited = new Set();
  for (const tree of trees) {
    if (budgets.has(tree.view)) checkCharges(tree.members, records, budgets.get(tree.view));
    const packKey = catalog.indexes?.[tree.view]?.packKey;
    const header = packKey !== undefined
      ? unpackedRoots.get(canonical([packedRootKey(catalog, tree.tenant, packKey, tree.partition), tree.view]))
      : unpackedRoots.get(rootKey(catalog, tree));
    ensure(header && typeof header.head === 'string' && Object.keys(header).length === 5 &&
      typeof header.revision === 'string' && /^[a-f0-9]{32}$/.test(header.revision) &&
      same(header.partition,tree.partition) && header.size===tree.count && same(header.aggregates,tree.aggregates),
      'Root summary');
    const contract = catalog.views[tree.view].contract;
    const byToken = new Map(tree.members.map(member => [occurrenceToken(member), member]));
    const ordered = [];
    const empty = () => Object.fromEntries(Object.entries(contract.aggregates).map(([name, agg]) => [name, agg.implementation.identity()]));
    function walk(token) {
      if (token === null) return { height: 0, size: 0, aggregates: empty() };
      ensure(typeof token === 'string', 'Child token');
      const key = packKey !== undefined
        ? canonical([packedNodeKey(catalog, tree.tenant, packKey, tree.partition, token), tree.view])
        : nodeKey(catalog, tree, token);
      const node = unpackedNodes.get(key), member = byToken.get(token);
      ensure(!visited.has(key), 'Cycle or shared child'); visited.add(key);
      ensure(node && member, 'Missing or extraneous membership');
      const names = ['sourceId', 'slot', 'order', 'contributions', 'left', 'right', 'height', 'size', 'aggregates'];
      ensure(Object.keys(node).length === names.length && names.every(name => Object.hasOwn(node, name)), 'Node shape');
      ensure(node.sourceId === member.sourceId && node.slot === member.slot && same(node.order, member.order) && same(node.contributions, member.contributions), 'Node contribution/source binding');
      const left = walk(node.left); ordered.push(token); const right = walk(node.right);
      const height = 1 + Math.max(left.height, right.height), size = left.size + 1 + right.size;
      ensure(Math.abs(left.height - right.height) <= 1 && node.height === height && node.size === size, 'Balance, height or count');
      const aggregates = Object.create(null);
      for (const [name, aggregate] of Object.entries(contract.aggregates)) {
        const combine = aggregate.implementation.combine;
        aggregates[name] = combine(combine(left.aggregates[name], member.contributions[name]), right.aggregates[name]);
      }
      ensure(same(aggregates, node.aggregates), 'Subtree summary');
      return { height, size, aggregates };
    }
    const full = walk(header.head);
    ensure(same(ordered, tree.members.map(occurrenceToken)), 'Inorder member sequence');
    ensure(full.size === tree.count && same(full.aggregates, tree.aggregates), 'Root summary');
    checkValidators(contract,tree,full.aggregates);
  }
  ensure(visited.size === logicalNodesCount, 'Orphan node inventory');
}

export function checkValidators(contract,tree,aggregates){
  for (const validator of contract.validators) {
    const scope = { tenant: tree.tenant, view: tree.view, partition: tree.partition };
    const result = validator.implementation.validate(structuredClone(aggregates), { scope: structuredClone(scope) });
    if (result && typeof result.then === 'function') Promise.resolve(result).catch(() => {});
    ensure(result === true, 'Business invariant');
  }
}
