import { indexId } from './index-declaration.mjs';
import { randomUUID } from 'node:crypto';
import { setImmediate as yieldTurn } from 'node:timers/promises';
import { backfillGeneration, metadataOnly, writeCatalog } from './catalog-storage.mjs';
import { projectRecord } from './catalog.mjs';
import { checkTrees, checkValidators } from './check.mjs';
import { catalogKey, indexNodesPrefix, indexRootsPrefix, packedRootsPrefix, packedNodesPrefix, packedRootKey, rootKey, sourceKey, sourcePrefix } from './keys.mjs';
import { projectionSources } from './catalog-storage.mjs';
import { readBatches } from './kv-data.mjs';
import { oracleMembers, sourceOracle } from './oracle.mjs';
import { readWindow } from './read-window.mjs';
import { loadPathSources } from './reference-path.mjs';
import { partitionEdits } from './tree.mjs';
import { canonical, fail } from './values.mjs';

const ensure = (ok, what) => {
  if (!ok) fail('INTEGRITY', what);
};
const same = (a, b) => canonical(a) === canonical(b);
const bytes = value => Buffer.byteLength(canonical(value));
const limited = () => fail('WORK_LIMIT', 'Index backfill budget exceeded');

// An added slot on an existing contributor can leave its index identity
// unchanged. Compare bindings as well as the contract and contributor IDs.
export function indexPlan(previous, catalog) {
  const prevDerived = new Map((previous.derivedDescriptors ?? []).map(d => [d.id, d]));
  const newDerivedIds = [];
  for (const d of catalog.derivedDescriptors ?? []) {
    const old = prevDerived.get(d.id);
    if (!old || !same(old, d)) newDerivedIds.push(d.id);
  }
  if (metadataOnly(previous, catalog)) return { mode: 'install', views: [], derivedIds: newDerivedIds };
  const views = new Set();
  for (const [id, spec] of Object.entries(catalog.indexes))
    if (spec.identity !== previous.indexes[id]?.identity) views.add(id);
  for (const [name, model] of Object.entries(catalog.models)) {
    const before = new Map(previous.models[name]?.memberships.map(binding => [binding.slot, binding]));
    for (const binding of model.memberships)
      if (!before.has(binding.slot) || !same(before.get(binding.slot), binding)) views.add(binding.view);
  }
  if (!views.size) return { mode: 'install', views: [], derivedIds: newDerivedIds };
  // Retirement clears physical containers. Rebuild every ordering sharing
  // those keys, while leaving unrelated classes untouched.
  for (const view of views) {
    for (const sibling of catalog.indexes[view].packViews ?? []) views.add(sibling);
  }
  // Existing projections also consume new membership slots on old indexes.
  // Re-evaluate only projections whose input ordering was rebuilt.
  for (const d of catalog.derivedDescriptors ?? []) {
    if (projectionSources(d.source).some(s => s.kind === 'index' && views.has(indexId(s.index))) &&
        !newDerivedIds.includes(d.id))
      newDerivedIds.push(d.id);
  }
  const replaces = [...views].some(view => previous.indexes[view]);
  // A changed existing range may have generated dependants. Their output
  // and subscriptions must still agree with a complete replay.
  if (replaces && Object.values(previous.models).some(model => model.calculations.length))
    return { mode: 'generation' };
  const pick = map =>
    Object.fromEntries(
      Object.entries(map).map(([name, model]) => {
        const memberships = (model.memberships ?? []).filter(binding => views.has(binding.view));
        return [name, { ...model, memberships }];
      }),
    );
  const models = pick(catalog.models);
  let window = false,
    hasReferencePaths = false;
  for (const model of Object.values(models)) {
    model.windows = model.memberships.filter(binding => binding.window);
    model.paths = model.memberships
      .flatMap(b => [...b.partition, ...b.order, ...Object.values(b.inputs)])
      .filter(s => s.path);
    if (model.windows.length) window = true;
    if (model.paths.length) hasReferencePaths = true;
  }
  return {
    mode: replaces || window ? 'atomic' : 'paged',
    views: [...views],
    derivedIds: newDerivedIds,
    selected: {
      ...catalog,
      models,
      hasReferencePaths,
      compiled: { ...catalog.compiled, models: pick(catalog.compiled.models) },
    },
  };
}

function prefixes(catalog, tenant, view) {
  const packKey = catalog.indexes?.[view]?.packKey;
  if (packKey !== undefined) {
    return [packedRootsPrefix(catalog, tenant, packKey), packedNodesPrefix(catalog, tenant, packKey)];
  }
  return [indexRootsPrefix(catalog, tenant, view), indexNodesPrefix(catalog, tenant, view)];
}

function uniquePrefixes(catalog, tenant, views) {
  return [...new Set(views.flatMap(view => prefixes(catalog, tenant, view)))];
}

const oracleSources = (paths, tenant) =>
  new Map(Array.from(paths, ([id, value]) => [canonical([tenant, id]), value]));
async function addRecords(tx, catalog, tenant, rows, independent = false) {
  const records = [];
  for (const { key, value } of rows) {
    ensure(
      value.tenant === tenant &&
        key === sourceKey(tenant, value.id) &&
        Object.hasOwn(catalog.models, value.model),
      'Source identity',
    );
    if (catalog.models[value.model].memberships.length) records.push(value);
  }
  const context = await loadPathSources(tx, catalog, tenant, records);
  const edits = partitionEdits(catalog, new Map());
  const sources = independent && oracleSources(context, tenant);
  let count = 0;
  for (const record of records) {
    const occurrences = projectRecord(catalog, record, context);
    edits.add([], occurrences);
    // The final walk independently checks each stored member. Count from
    // original facts here as well so even a completely missing tree fails.
    if (independent) for (const _ of oracleMembers(catalog, record, sources)) count++;
  }
  await edits.apply(tx);
  return count;
}

// For overwriting a live signature, let the adapter supply rollback.
// Windows need a complete historical witness, including equal timestamps.
export async function replaceIndexes({
  store,
  transaction,
  tenant,
  catalog,
  previous,
  plan,
  sources,
  caps,
  beforeCommit,
  derived,
}) {
  return store.transact(
    async raw => {
      const current = await backfillGeneration(raw, tenant, previous, catalog);
      if (plan.mode === 'install') {
        if (derived && plan.derivedIds?.length) {
          await derived.seedTenantInTransaction(transaction(raw, current.generation), tenant, plan.derivedIds, caps);
        }
        await writeCatalog(raw, catalog, tenant, current);
        return { mode: plan.mode, indexes: 0, generation: current.generation, retirement: { removed: 0 } };
      }
      const tx = transaction(raw, current.generation);
      const witness = await sources(tx);
      const rows = witness.records.map(value => ({ key: sourceKey(tenant, value.id), value }));
      for (const view of plan.views) {
        if (!previous.indexes[view]) continue;
        for (const prefix of prefixes(previous, tenant, view)) {
          const old = await tx.scan({ prefix, limit: caps.maxCandidateKeys + 1 });
          if (old.length > caps.maxCandidateKeys) limited();
          for (const row of old) await tx.delete(row.key);
        }
      }
      await addRecords(tx, plan.selected, tenant, rows);
      const roots = new Map(),
        nodes = new Map();
      let candidateBytes = 0;
      const seenRootPrefixes = new Set(),
        seenNodePrefixes = new Set();
      for (const view of plan.views) {
        for (const [i, prefix] of prefixes(catalog, tenant, view).entries()) {
          const seen = i === 0 ? seenRootPrefixes : seenNodePrefixes;
          if (seen.has(prefix)) continue;
          seen.add(prefix);
          const remaining = caps.maxCandidateKeys - roots.size - nodes.size;
          const page = await tx.scan({ prefix, limit: remaining + 1 });
          if (page.length > remaining) limited();
          for (const { key, value } of page) {
            candidateBytes += Buffer.byteLength(key) + bytes(value);
            if (candidateBytes > caps.maxCandidateBytes) limited();
            (i === 0 ? roots : nodes).set(key, value);
          }
        }
      }
      const { trees } = sourceOracle(plan.selected, witness.records);
      checkTrees(plan.selected, rows, trees, roots, nodes);
      if (derived && plan.derivedIds?.length) {
        await derived.seedTenantInTransaction(tx, tenant, plan.derivedIds, caps);
      }
      await writeCatalog(raw, catalog, tenant, current);
      const publicationCheck = { sources: rows.length, trees: roots.size, occurrences: nodes.size };
      return {
        mode: plan.mode,
        indexes: plan.views.length,
        generation: current.generation,
        publicationCheck,
        sources: rows.length,
        sourceBytes: witness.sourceBytes,
        candidateKeys: roots.size + nodes.size,
        candidateBytes,
        retirement: { removed: 0 },
        activation: raw.inspect(),
      };
    },
    { beforeCommit },
  );
}

// Verify the final ordered tree against source facts, independently of the
// writer. Each rank window carries the full ancestor bounds. Across pages,
// strict order plus exact occurrence counts excludes duplicates and gaps.
async function checkPage(tx, selected, scope, header, start, limit, caps) {
  const contract = selected.views[scope.view].contract;
  const end = Math.min(header.size, start + limit);
  const nodes = [];
  function inspect(node, left, right, rank, root) {
    if (root) ensure(same(header.aggregates, node.aggregates), 'Header summary');
    const expected = Object.create(null);
    for (const [name, { implementation: m }] of Object.entries(contract.aggregates)) {
      const l = left ? left.aggregates[name] : m.identity(),
        r = right ? right.aggregates[name] : m.identity();
      try {
        expected[name] = m.combine(m.combine(l, node.contributions[name]), r);
      } catch {
        fail('INTEGRITY', 'Invalid subtree contribution');
      }
    }
    ensure(same(expected, node.aggregates), 'Subtree summary');
    nodes[rank - start] = node;
  }
  const limits = {
    maxNodes: caps.maxCandidateKeys,
    maxBytes: caps.maxCandidateBytes,
    maxBatches: caps.maxCandidateKeys + 1,
    maxOutput: limit,
    batchKeys: 128,
  };
  const result = await readWindow(tx, selected, scope, { ranks: { start, end }, limits }, undefined, inspect);
  ensure(result.total === header.size && result.occurrences.length === end - start, 'Missing ranks');
  const ids = [...new Set(nodes.map(n => n.sourceId))];
  const records = await readBatches(
    tx,
    ids.map(id => sourceKey(scope.tenant, id)),
  );
  for (const [i, record] of records.entries())
    ensure(record?.tenant === scope.tenant && record.id === ids[i], 'Missing source');
  const paths = await loadPathSources(tx, selected, scope.tenant, records);
  const sources = oracleSources(paths, scope.tenant);
  const expected = new Map();
  for (const record of records) {
    const slots = new Map();
    for (const row of oracleMembers(selected, record, sources))
      if (row.view === scope.view) slots.set(row.slot, row);
    expected.set(record.id, slots);
  }
  for (const node of nodes) {
    const row = expected.get(node.sourceId)?.get(node.slot);
    ensure(
      row &&
        same(row.partition, scope.partition) &&
        same(row.order, node.order) &&
        same(row.contributions, node.contributions),
      'Index entry disagrees with source',
    );
  }
}

// Only brand new signatures use this protocol. Their namespaces are empty
// before the maintenance fence. A crash leaves a recoverable cursor in the
// catalog key. Neither catalog can serve a partially populated tree.
export async function populateIndexes({
  store,
  transaction,
  tenant,
  catalog,
  previous,
  plan,
  caps,
  beforeCommit,
  batchSize = 128,
  onProgress,
  recovery,
  derived,
}) {
  const limit = Math.min(batchSize, caps.maxSources);
  if (!limit) limited();
  const key = catalogKey(tenant),
    owner = randomUUID();
  const spaces = uniquePrefixes(catalog, tenant, plan.views);
  const { current, initial } = await store.transact(async raw => {
    const lock = await raw.get(key);
    const pending =
      lock?.kind === 'index-backfill' && lock.from === previous.identity && lock.to === catalog.identity;
    if (recovery && !pending) fail('NO_BACKFILL', 'No matching maintenance operation');
    if (pending && !recovery) fail('BACKFILL_PENDING', 'Resume or cancel the interrupted index build');
    if (pending && lock.discard && recovery !== 'cancel')
      fail('BACKFILL_PENDING', 'Finish cancelling the index build');
    const current = await backfillGeneration(raw, tenant, previous, catalog, pending ? lock.owner : undefined);
    const tx = transaction(raw, current.generation);
    if (!pending)
      for (const prefix of spaces)
        ensure(!(await tx.scan({ prefix, limit: 1 })).length, 'New index namespace is occupied');
    const initial = pending
      ? { ...lock, owner }
      : {
          kind: 'index-backfill',
          from: previous.identity,
          to: catalog.identity,
          owner,
          sources: 0,
          occurrences: 0,
          sourceBytes: 0,
          batches: 0,
        };
    await raw.set(key, initial);
    return { current, initial };
  });
  async function guarded(raw) {
    const marker = await raw.get(key);
    if (marker?.owner !== owner) fail('BACKFILL_FENCED', 'Index build is no longer current');
    return transaction(raw, current.generation);
  }
  async function discard() {
    await store.transact(async raw => {
      await guarded(raw);
      await raw.set(key, { ...initial, discard: true });
    });
    for (const prefix of spaces) {
      while (
        await store.transact(async raw => {
          const tx = await guarded(raw);
          const page = await tx.scan({ prefix, limit });
          for (const row of page) await tx.delete(row.key);
          return page.length === limit;
        })
      )
        await yieldTurn();
    }
    await store.transact(async raw => {
      await guarded(raw);
      await raw.set(key, previous.identity);
    });
    return { cancelled: true };
  }
  if (recovery === 'cancel') return discard();
  let state = initial;
  try {
    while (!state.done) {
      state = await store.transact(async raw => {
        const tx = await guarded(raw);
        const rows = await tx.scan({
          prefix: sourcePrefix(tenant),
          limit,
          ...(state.after ? { gt: state.after } : {}),
        });
        const sourceBytes = rows.reduce((n, row) => n + Buffer.byteLength(row.key) + bytes(row.value), 0);
        if (sourceBytes > caps.maxSourceBytes || raw.inspect().metrics.scannedKeys > caps.maxSourceScannedKeys)
          limited();
        const count = await addRecords(tx, plan.selected, tenant, rows, true);
        if (count > caps.maxCandidateKeys || raw.inspect().metrics.stagedWrites > caps.maxCandidateKeys)
          limited();
        const next = {
          ...state,
          sources: state.sources + rows.length,
          occurrences: state.occurrences + count,
          sourceBytes: state.sourceBytes + sourceBytes,
          batches: state.batches + 1,
          done: rows.length < limit,
        };
        if (rows.length) next.after = rows.at(-1).key;
        await raw.set(key, next);
        return next;
      });
      await onProgress?.({ batches: state.batches, sources: state.sources, occurrences: state.occurrences });
      await yieldTurn();
    }
    const read = fn => store.read(async raw => fn(await guarded(raw)));
    async function* pages(prefix) {
      let gt;
      for (;;) {
        const rows = await read(tx => tx.scan({ prefix, limit, ...(gt ? { gt } : {}) }));
        yield rows;
        if (rows.length < limit) return;
        gt = rows.at(-1).key;
      }
    }
    let trees = 0,
      nodes = 0,
      occurrences = 0;
    for (const view of plan.views) {
      const packKey = catalog.indexes?.[view]?.packKey;
      const [roots, entries] = prefixes(catalog, tenant, view);
      for await (const page of pages(roots)) {
        // Pack small partitions together. Large trees advance by rank.
        let checks = [],
          size = 0;
        async function verify() {
          await read(async tx => {
            const results = await Promise.allSettled(
              checks.map(({ scope, header, start }) =>
                checkPage(tx, plan.selected, scope, header, start, limit, caps),
              ),
            );
            const failed = results.find(r => r.status === 'rejected');
            if (failed) throw failed.reason;
          });
          checks = [];
          size = 0;
        }
        for (const { key: physical, value: raw } of page) {
          const header = packKey !== undefined ? raw?.[view] : raw;
          if (packKey !== undefined && header === undefined) continue;
          const scope = { tenant, view, partition: header.partition };
          const expectedKey =
            packKey !== undefined
              ? packedRootKey(catalog, tenant, packKey, header.partition)
              : rootKey(catalog, scope);
          ensure(
            expectedKey === physical &&
              Number.isSafeInteger(header.size) &&
              header.size > 0 &&
              typeof header.revision === 'string' &&
              /^[a-f0-9]{32}$/.test(header.revision),
            'Invalid root header',
          );
          checkValidators(catalog.views[view].contract, scope, header.aggregates);
          for (let start = 0; start < header.size; start += limit) {
            const n = Math.min(header.size - start, limit);
            if (size && (size + n > limit || checks.length >= 32)) await verify();
            size += n;
            checks.push({ scope, header, start });
          }
          trees++;
          occurrences += header.size;
        }
        if (size) await verify();
      }
      for await (const page of pages(entries)) {
        if (packKey !== undefined) {
          for (const { value: container } of page) {
            if (container && typeof container === 'object' && Object.hasOwn(container, view)) nodes++;
          }
        } else {
          nodes += page.length;
        }
      }
    }
    ensure(nodes === occurrences && occurrences === state.occurrences, 'Index inventory size');
    const activation = await store.transact(
      async raw => {
        const tx = await guarded(raw);
        if (derived && plan.derivedIds?.length) {
          await derived.seedTenantInTransaction(tx, tenant, plan.derivedIds, caps);
        }
        await writeCatalog(raw, catalog, tenant, current);
        return raw.inspect();
      },
      { beforeCommit },
    );
    const { sources, sourceBytes, batches } = state;
    return {
      mode: plan.mode,
      indexes: plan.views.length,
      batches,
      sources,
      sourceBytes,
      candidateKeys: nodes + trees,
      generation: current.generation,
      publicationCheck: { sources, trees, occurrences },
      activation,
      retirement: { removed: 0 },
    };
  } catch (error) {
    // An unknown publication may have succeeded. Never delete keys without
    // the exact owner fence, including after a concurrent recovery takeover.
    const lock = await store.read(tx => tx.get(key));
    if (lock?.owner === owner) await discard();
    throw error;
  }
}
