import { joinedKey, addJoin, addRecordJoins, readJoined, projectJoined } from './projection-join.mjs';
import { createHash } from 'node:crypto';
import { forBatches, readBatches } from './kv-data.mjs';
import { prepareCatalog } from './catalog.mjs';
import { projectionSources, checkProjectionSource, checkSharedProjection, derivedManifestDescriptor, validGeneration } from './catalog-storage.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { standardMonoids } from './monoids.mjs';
import { generationKey, sourcePrefix, rootKey, physicalRootKey, readPhysicalHeader, activeGenerationKey, catalogKey, indexRootsPrefix, packedRootsPrefix } from './keys.mjs';
import { partitionEdits, readTreeSummary, treeAggregate, treeSelect } from './tree.mjs';
import { treeReadWindow } from './read-window.mjs';
import { compileDerivedGraph } from './derived-graph.mjs';
import { canonical, decodeDomain, fail, fingerprint, freezeDeep } from './values.mjs';
import { checkHostBudget, createReconciliationController } from './feedback-controller.mjs';
import { createRamEstimator } from './ram-estimator.mjs';

export { derivedManifestDescriptor };
export { compileDeclarativeProjection } from './derived-graph.mjs';

const invalid = msg => fail('INVALID_DERIVED', msg);
// A writer may share an actual runtime across tenants. It cannot replace the
// catalog's required graph with a partial or unrelated callback.
const bindings = new WeakMap();
export function assertDerivedRuntime(runtime, catalog, store) {
  const binding = bindings.get(runtime);
  if (binding?.catalog !== catalog || binding.store !== store)
    fail('INVALID_ENGINE', 'Declared projections require a matching derived runtime');
}
// Hosts reuse the compiled graph, reconciler and bounded caches across tenants.
// Only the four privileged read methods need the calling engine's tenant.
export function tenantDerived(runtime, tenant) {
  const binding = bindings.get(runtime);
  if (!binding || !binding.local) return runtime;
  function scope(id, options) {
    const spec = runtime.specs[id];
    if (!spec || spec.shared || spec.consistency !== 'transactional') return options;
    if (options?.tenant !== undefined && options.tenant !== tenant)
      fail('INVALID_SCOPE', 'Private projection belongs to another tenant');
    return { tenant };
  }
  const scoped = Object.freeze({
    ...runtime,
    readSummary: (id, partition, options) => binding.runtime.readSummary(id, partition, scope(id, options)),
    readRange: (id, partition, range, options) => binding.runtime.readRange(id, partition, range, scope(id, options)),
    selectRank: (id, partition, rank, options) => binding.runtime.selectRank(id, partition, rank, scope(id, options)),
    readWindow: (id, partition, page, options) => binding.runtime.readWindow(id, partition, page, scope(id, options)),
  });
  bindings.set(scoped, binding);
  return scoped;
}

const padTime = ms => String(BigInt(ms)).padStart(20, '0');
const own = (o, k) => Object.hasOwn(o, k);

function shardOf(key, shards) {
  if (shards <= 1) return '0000';
  const digest = createHash('sha256').update(key).digest();
  const n = digest.readUInt32BE(0) % shards;
  return String(n).padStart(4, '0');
}

export function computeChangedMask(before, after, fieldBits) {
  let mask = 0n;
  if ((before === undefined) !== (after === undefined)) {
    mask |= fieldBits.__exists | fieldBits.__size;
    for (const [key, bit] of Object.entries(fieldBits)) {
      if (key !== '__exists' && key !== '__size') mask |= bit;
    }
    return mask;
  }
  if (before === undefined) return 0n;
  if (before.size !== after.size) mask |= fieldBits.__size;
  for (const [key, bit] of Object.entries(fieldBits)) {
    if (!key.startsWith('agg:')) continue;
    const name = key.slice(4);
    if (canonical(before.aggregates?.[name]) !== canonical(after.aggregates?.[name])) mask |= bit;
  }
  return mask;
}

async function sourceGeneration(tx, catalog, tenant, projectionId) {
  const [gen, identity] = await tx.getMany([activeGenerationKey(catalog, tenant), catalogKey(tenant)]);
  if (projectionId === undefined && gen === undefined && identity === undefined) return 0;
  if (typeof identity !== 'string' || !validGeneration(gen, identity))
    fail('CATALOG_MISMATCH', 'Projection source catalog changed');
  if (identity !== catalog.identity)
    await checkProjectionSource(tx, catalog, tenant, identity, projectionId);
  return gen.generation;
}

async function sourceGenerations(tx, catalog, scopes, projectionId) {
  const generations = new Map();
  await forBatches(new Set(scopes.map(s => s.tenant)), 8, async tenant => {
    generations.set(tenant, await sourceGeneration(tx, catalog, tenant, projectionId));
  });
  return generations;
}

async function sourceHeaders(tx, catalog, scopes, projectionId) {
  const generations = await sourceGenerations(tx, catalog, scopes, projectionId);
  const keys = scopes.map(scope => generationKey(catalog, scope.tenant, generations.get(scope.tenant),
    physicalRootKey(catalog, scope)));
  const rows = await readBatches(tx, keys);
  return rows.map((raw, i) => readPhysicalHeader(catalog, scopes[i].view, raw));
}

/** Compile declarative derived indexes (indexes over index summaries) with
 * deterministic field-level bitset subscriptions, acyclic graph enforcement,
 * hydrated LRU-bounded per-partition RAM estimators, fair starvation-free
 * shard discovery, durable coalesced dirty markers, and single-pass bulk AVL
 * reconciliation.
 */
export function createDerivedRuntime({
  store,
  catalog,
  definitions = catalog?.derivedDefinitions,
  monoids = catalog?.derivedMonoids ?? standardMonoids,
  validators = catalog?.derivedValidators ?? {},
  clock = Date.now,
  namespace = `derived/v1/${catalog?.storageId ?? 'default'}`,
  tenant: defaultTenant,
  maxEstimatorPartitions = 1024,
  maxPendingPerPartition = 1024,
  onChange,
}) {
  if (!store || typeof store.read !== 'function' || typeof store.transact !== 'function')
    invalid('Store with read/transact is required');
  if (!catalog?.indexes) invalid('Prepared source catalog is required');
  if (!Array.isArray(definitions) || !definitions.length) invalid('Expected nonempty derived index definitions');
  if (catalog.derivedDefinitions?.length) {
    if (namespace !== 'derived/v1/' + catalog.storageId)
      invalid('Catalog projections require the installed durable namespace');
    if (definitions !== catalog.derivedDefinitions &&
        canonical(definitions.map(derivedManifestDescriptor)) !== canonical(catalog.derivedDescriptors))
      invalid('Runtime definitions differ from the prepared catalog');
    definitions = catalog.derivedDefinitions;
    monoids = catalog.derivedMonoids;
    validators = catalog.derivedValidators;
  }
  if (!Number.isSafeInteger(maxEstimatorPartitions) || maxEstimatorPartitions < 1)
    invalid('maxEstimatorPartitions must be a positive integer');
  if (!Number.isSafeInteger(maxPendingPerPartition) || maxPendingPerPartition < 1)
    invalid('maxPendingPerPartition must be a positive integer');

  const { derivedCatalog, specs, topoOrder, sourceSubscribers, derivedSubscribers, sourceFieldBits, recordSubscribers } =
    catalog.derivedGraph ?? compileDerivedGraph(prepareCatalog, catalog, definitions, monoids, validators);

  // Key helpers for durable coalesced dirty markers & stored contributions
  const pendingKey = (derivedId, shard, srcKey) => `${namespace}/dirty/pending/${derivedId}/${shard}/${srcKey}`;
  const readyBase = id => namespace + '/dirty/ready/' + id + '/';
  const readyPrefix = (id, shard) => readyBase(id) + shard + '/';
  const readyKey = (derivedId, shard, firstDirtyAt, srcKey) =>
    `${readyPrefix(derivedId, shard)}${padTime(firstDirtyAt)}/${srcKey}`;
  const contribKey = (derivedId, srcKey) => `${namespace}/contrib/${derivedId}/${srcKey}`;

function headerDigest(header) {
  return header ? fingerprint({ size: header.size, aggregates: header.aggregates }) : null;
}

  function projectSingle(spec, srcKey, sourceScope, header) {
    if (!header) return null;
    // When explicit subscribeFields are declared on a JS `project` function,
    // expose ONLY those declared summary fields so undeclared field reads fail
    // fast instead of silently drifting out of sync.
    const allowedAggs = Object.create(null);
    const hasSize = spec.subscribeFields.includes('size');
    for (const field of spec.subscribeFields) {
      if (own(header.aggregates, field)) allowedAggs[field] = header.aggregates[field];
    }
    const guardedAggs = spec.strictFieldAccess
      ? new Proxy(allowedAggs, {
          get(target, prop, receiver) {
            if (typeof prop === 'string' && !own(target, prop) && own(spec.upstreamBits, `agg:${prop}`)) {
              invalid(
                `Derived index ${spec.id} project() read undeclared aggregate "${prop}" (subscribeFields: [${spec.subscribeFields.join(', ')}])`,
              );
            }
            return Reflect.get(target, prop, receiver);
          },
        })
      : header.aggregates;
    const input = spec.strictFieldAccess
      ? {
          tenant: sourceScope.tenant,
          partition: sourceScope.partition,
          get size() {
            if (!hasSize) {
              invalid(
                `Derived index ${spec.id} project() read undeclared field "size" (subscribeFields: [${spec.subscribeFields.join(', ')}])`,
              );
            }
            return header.size;
          },
          aggregates: guardedAggs,
          sourceKey: srcKey,
        }
      : {
          tenant: sourceScope.tenant,
          partition: sourceScope.partition,
          size: header.size,
          aggregates: header.aggregates,
          sourceKey: srcKey,
        };
    return spec.project(input);
  }

  function projectToOccurrence(spec, srcKey, sourceScope, header) {
    const projected = spec.join ? projectJoined(spec, sourceScope, srcKey, header)
      : projectSingle(spec, srcKey, sourceScope, header);
    if (!projected) return null;
    const partition = decodeDomain(spec.contract.partition, projected.partition ?? []);
    const order = decodeDomain(spec.contract.order, projected.order);
    const contributions = Object.create(null);
    for (const [name, agg] of Object.entries(spec.contract.aggregates)) {
      const inputVal = decodeDomain(spec.contract.inputs[agg.input], projected.inputs[agg.input]);
      if (agg.implementation.requiresInputOrder && order[0] !== inputVal)
        invalid(`Projection ${spec.id} must order by the input of ${name}`);
      contributions[name] = agg.implementation.lift(inputVal);
    }
    // Transactional derived indexes are tenant-scoped by default unless the
    // declaration explicitly sets `shared: true` (for intentional cross-tenant
    // analytics or shared-account quotas). Eventual global summaries keep the
    // shared `__derived__` namespace.
    const derivedTenant =
      spec.consistency === 'transactional' && !spec.shared ? sourceScope.tenant : '__derived__';
    return {
      tenant: derivedTenant,
      sourceId: srcKey,
      view: spec.view,
      slot: spec.id,
      partition,
      order,
      contributions,
    };
  }

  function checkMarker(spec, marker, srcKey, shard) {
    const scope = marker?.sourceScope;
    const parent = spec.source.kind === 'derived' && specs[spec.source.derivedId];
    if (spec.join && scope) {
      try {
        decodeDomain('id', scope.tenant);
        decodeDomain(spec.join.partition, scope.partition);
      } catch {
        fail('CORRUPT_STATE', 'Invalid joined source scope');
      }
    }
    if (!scope || (spec.join?.shared && scope.tenant !== '__derived__') ||
        scope.view !== (spec.join ? spec.view : parent ? parent.view : spec.sourceView) ||
        !Number.isSafeInteger(marker.firstDirtyAt) || marker.firstDirtyAt < 0 ||
        marker.srcKey !== srcKey || marker.shard !== shard ||
        (spec.join ? joinedKey(scope) : parent ? parent.id + ':' + canonical([scope.tenant, scope.partition]) : rootKey(catalog, scope)) !== srcKey)
      fail('CORRUPT_STATE', 'Dirty marker identity mismatch');
  }

  // Each source contributes once per projection. Protect both the absence
  // and the presence of its marker before issuing independent writes.
  async function markDirtyBatch(tx, items) {
    if (!items.length) return;
    const shards = items.map(({ spec, srcKey }) => shardOf(srcKey, spec.shards));
    const keys = items.map(({ spec, srcKey }, i) => pendingKey(spec.id, shards[i], srcKey));
    if (new Set(keys).size !== keys.length) invalid('Repeated dirty source in one batch');
    const previous = await readBatches(tx, keys);
    await forBatches(items, 8, async ({ spec, srcKey, sourceScope, mask, observation }, i) => {
      const existing = previous[i], shard = shards[i];
      // Estimators must treat an extended mask as pre-existing debt too.
      if (observation) observation.wrote = existing === undefined;
      if (existing !== undefined) {
        checkMarker(spec, existing, srcKey, shard);
        const merged = BigInt(existing.changedMask) | mask;
        if (merged !== BigInt(existing.changedMask))
          await tx.set(keys[i], { ...existing, changedMask: merged.toString() });
        return;
      }
      const firstDirtyAt = Number(clock());
      if (!Number.isSafeInteger(firstDirtyAt) || firstDirtyAt < 0) invalid('Invalid dirty marker clock');
      await tx.set(keys[i], { firstDirtyAt, changedMask: mask.toString(), sourceScope, srcKey, shard });
      await tx.set(readyKey(spec.id, shard, firstDirtyAt, srcKey), 1);
    });
  }

  // A single-parent chain can run immediately. A join waits until every
  // upstream branch has finished, including other joins in the same batch.
  async function settleJoin(tx, spec, joins, seeding, marked) {
    const rows = joins.get(spec.id);
    if (!rows) return;
    joins.delete(spec.id);
    const items = [...rows.values()];
    if (spec.consistency === 'eventual') {
      await markDirtyBatch(tx, items);
      marked?.push({ derivedId: spec.id, joined: true });
      return;
    }
    const headers = await readJoined(tx, catalog, derivedCatalog, spec, items.map(i => i.sourceScope));
    for (const [i, row] of items.entries()) row.header = headers[i];
    await applyDerivedBatchInTx(tx, spec, items, joins, seeding);
  }

  async function settleJoins(tx, joins, marked) {
    if (!joins.size) return;
    for (const id of topoOrder) {
      if (joins.has(id)) await settleJoin(tx, specs[id], joins, false, marked);
      if (!joins.size) return;
    }
    invalid('Unresolved joined projection');
  }

  async function applyDerivedBatchInTx(tx, spec, items, joins, seeding = false) {
    if (spec.consistency === 'eventual' || spec.shared)
      await checkSharedProjection(tx, catalog, spec.id, seeding);
    // items: [{ srcKey, sourceScope, header }]
    const touchedPartitions = new Map();
    const edits = partitionEdits(derivedCatalog, new Map(), (_, scope, before, after) => {
      touchedPartitions.set(canonical([scope.tenant, scope.partition]), { scope, before, after });
    });
    const persistedByPartition = new Map(); // pKey -> Map<srcKey, { contributions, sourceDigest }>

    const recordPersisted = (pKey, srcKey, contributions, sourceDigest) => {
      let map = persistedByPartition.get(pKey);
      if (!map) {
        map = new Map();
        persistedByPartition.set(pKey, map);
      }
      map.set(srcKey, { contributions, sourceDigest });
    };

    const keys = items.map(({ srcKey }) => contribKey(spec.id, srcKey));
    const previous = await readBatches(tx, keys);
    for (const [i, { srcKey, sourceScope, header }] of items.entries()) {
      const cKey = keys[i], oldOcc = previous[i];
      const newOcc = projectToOccurrence(spec, srcKey, sourceScope, header);
      const digest = spec.join ? null : headerDigest(header);
      if (oldOcc && (!newOcc || canonical([oldOcc.tenant, oldOcc.partition]) !== canonical([newOcc.tenant, newOcc.partition]))) {
        recordPersisted(canonical(oldOcc.partition), srcKey, null, digest);
      }
      if (newOcc) {
        recordPersisted(canonical(newOcc.partition), srcKey, newOcc.contributions, digest);
      }
      if (canonical(oldOcc ?? null) === canonical(newOcc ?? null)) continue;

      for (const occ of [oldOcc, newOcc]) {
        if (!occ) continue;
        const pKey = canonical([occ.tenant, occ.partition]);
        // Reserve the slot in source order. Storage completions may arrive
        // out of order, but validators and child projections must not.
        touchedPartitions.set(pKey, undefined);
      }
      edits.add(oldOcc ? [oldOcc] : [], newOcc ? [newOcc] : []);
      if (newOcc) await tx.set(cKey, newOcc);
      else await tx.delete(cKey);
    }

    if (!touchedPartitions.size) return { changes: [], persistedByPartition };
    await edits.apply(tx);

    // Enforce declared derived validators on every touched final root before
    // committing so a rejecting validator aborts the entire transaction.
    if (spec.contract.validators?.length) {
      for (const { scope, after } of touchedPartitions.values()) {
        const { aggregates } = summaryFromHeader(spec, after);
        for (const rule of spec.contract.validators) {
          const ok = rule.implementation.validate(structuredClone(aggregates), { scope: structuredClone(scope) });
          if (ok && typeof ok.then === 'function') Promise.resolve(ok).catch(() => {});
          if (ok !== true) fail('VALIDATION_FAILED', `Derived validator ${rule.use} rejected ${spec.id}`);
        }
      }
    }

    // Propagate to downstream derived indexes (multi-level acyclic propagation)
    const downstream = derivedSubscribers[spec.id] ?? [];
    const changedResults = [];
    const downstreamByChild = new Map(); // childId -> { child, items: [] }
    const dirty = [];
    for (const [pKey, { scope, before, after }] of touchedPartitions) {
      const dSrcKey = `${spec.id}:${pKey}`;
      changedResults.push({ derivedId: spec.id, partition: scope.partition, before, after });
      if (!downstream.length) continue;
      const mask = computeChangedMask(before, after, spec.fieldBits);
      if (mask === 0n) continue;
      for (const child of downstream) {
        if (child.join) {
          if (mask & child.join.masks['derived:' + scope.view]) addJoin(joins, child, scope);
          continue;
        }
        if ((mask & child.subscribedMask) === 0n) continue;
        if (child.consistency === 'transactional') {
          let bucket = downstreamByChild.get(child.id);
          if (!bucket) {
            bucket = { child, items: [] };
            downstreamByChild.set(child.id, bucket);
          }
          bucket.items.push({ srcKey: dSrcKey, sourceScope: scope, header: after });
        } else {
          dirty.push({ spec: child, srcKey: dSrcKey, sourceScope: scope, mask });
        }
      }
    }
    await markDirtyBatch(tx, dirty);
    for (const { child, items } of downstreamByChild.values()) {
      await applyDerivedBatchInTx(tx, child, items, joins, seeding);
    }
    return { changes: changedResults, persistedByPartition };
  }

  // Auto-compiled bounded RAM estimators per (derivedId, partitionKey) for all
  // eventual derived indexes — strictly capped by maxEstimatorPartitions (LRU),
  // hydrated from persisted summaries and tracking uncertainty on dirty evictions.
  const autoEstimators = new Map(); // derivedId -> Map<partitionKey, estimator>
  const dirtyEvictedByDerived = new Map(); // derivedId -> number of evicted pending entries
  const coldStartChecked = new Set(); // derivedId checked for pre-existing durable dirty markers on startup
  const shardCursors = new Map(); // derivedId -> next rotating shard index
  for (const id of topoOrder) {
    const spec = specs[id];
    if (spec.consistency === 'eventual') {
      autoEstimators.set(id, new Map());
      dirtyEvictedByDerived.set(id, 0);
      shardCursors.set(id, 0);
    }
  }

  function isKeyBuffered(derivedId, srcKey) {
    const byPart = autoEstimators.get(derivedId);
    if (!byPart) return false;
    for (const est of byPart.values()) {
      if (est.hasKey(srcKey)) return true;
    }
    return false;
  }

  function getPartitionEstimator(derivedId, partition = [], create = true) {
    const byPart = autoEstimators.get(derivedId);
    if (!byPart) return undefined;
    const pKey = canonical(decodeDomain(specs[derivedId].contract.partition, partition));
    let est = byPart.get(pKey);
    if (est) {
      // Refresh LRU position
      byPart.delete(pKey);
      byPart.set(pKey, est);
      return est;
    }
    if (!create) return undefined;
    if (byPart.size >= maxEstimatorPartitions) {
      // Evict oldest clean partition first; otherwise evict oldest entry and record dirty eviction
      let evictedKey = null;
      for (const [k, candidate] of byPart) {
        if (candidate.status().clean) {
          evictedKey = k;
          break;
        }
      }
      const victimKey = evictedKey ?? byPart.keys().next().value;
      const victim = byPart.get(victimKey);
      if (victim) {
        const victimPending = victim.status().buffered;
        if (victimPending > 0) {
          dirtyEvictedByDerived.set(
            derivedId,
            Math.min(Number.MAX_SAFE_INTEGER, (dirtyEvictedByDerived.get(derivedId) ?? 0) + victimPending),
          );
        }
      }
      byPart.delete(victimKey);
    }
    const spec = specs[derivedId];
    est = createRamEstimator({
      aggregates: spec.contract.aggregates,
      monoids,
      maxPendingEntries: maxPendingPerPartition,
      hydrated: false,
      externalDirtyBaseline: dirtyEvictedByDerived.get(derivedId) ?? 0,
    });
    byPart.set(pKey, est);
    return est;
  }

  function summaryFromHeader(spec, header) {
    if (header) return { size: header.size, aggregates: header.aggregates };
    return {
      size: 0,
      aggregates: Object.fromEntries(
        Object.entries(spec.contract.aggregates).map(([k, agg]) => [k, agg.implementation.identity()]),
      ),
    };
  }

  async function hydrateEstimatorsBatch(items) {
    if (!items.length) return;
    const keys = items.map(({ derivedId, partition }) => {
      const spec = specs[derivedId];
      return rootKey(derivedCatalog, { tenant: '__derived__', view: spec.view, partition });
    });
    const epochs = items.map(({ est }) => est.epoch());
    const headers = await store.read(tx => readBatches(tx, keys));

    // On first local notification account for pre-existing durable work.
    // Explicit refreshes below also check upstream work in the same snapshot.
    const unbufferedByDerived = new Map();
    for (const { derivedId } of items) {
      if (unbufferedByDerived.has(derivedId)) continue;
      const evictedDirty = dirtyEvictedByDerived.get(derivedId) ?? 0;
      if (evictedDirty > 0) {
        unbufferedByDerived.set(derivedId, { count: evictedDirty, unbounded: true });
        continue;
      }
      if (coldStartChecked.has(derivedId)) {
        unbufferedByDerived.set(derivedId, { count: evictedDirty, unbounded: evictedDirty > 0 });
        continue;
      }
      coldStartChecked.add(derivedId);
      const sampleLimit = Math.min(64, maxPendingPerPartition) + 1;
      const dirtySample = await discoverDirty(derivedId, { limit: sampleLimit, advanceCursor: false });
      const truncated = dirtySample.length >= sampleLimit;
      let unbuffered = 0;
      let anyUnreconciledPreexisting = false;
      for (const d of dirtySample) {
        if (!isKeyBuffered(derivedId, d.srcKey)) unbuffered++;
        else anyUnreconciledPreexisting = true;
      }
      // If durable dirty markers already existed on disk when a fresh/recreated
      // runtime first hydrated (even for a key currently in activeBuffer), its
      // baseline before the new write may differ from the persisted summary.
      const unbounded = truncated || evictedDirty > 0 || anyUnreconciledPreexisting;
      unbufferedByDerived.set(derivedId, {
        count: Math.max(unbuffered, evictedDirty, anyUnreconciledPreexisting ? 1 : 0),
        unbounded,
      });
    }

    for (let i = 0; i < items.length; i++) {
      const { derivedId, est } = items[i];
      const spec = specs[derivedId];
      const info = unbufferedByDerived.get(derivedId) ?? { count: 0, unbounded: false };
      est.hydrate(summaryFromHeader(spec, headers[i]), {
        externalDirtyCount: info.count,
        unboundedUnknown: info.unbounded,
        expectedEpoch: epochs[i],
      });
    }
  }

  function estimatorStats(derivedId) {
    const byPart = autoEstimators.get(derivedId);
    if (!byPart) return null;
    return {
      trackedPartitions: byPart.size,
      maxEstimatorPartitions,
      dirtyEvictions: dirtyEvictedByDerived.get(derivedId) ?? 0,
    };
  }

  async function observeForAutoEstimators(observed) {
    const toHydrate = new Map(); // `${derivedId}:${pKey}` -> { derivedId, partition, est }
    for (const item of observed) {
      const spec = specs[item.derivedId];
      if (!spec || spec.consistency !== 'eventual') continue;
      if (item.joined) {
        // The output partition may depend on another branch. Avoid a
        // speculative join in the foreground and refresh on demand.
        autoEstimators.get(spec.id).clear();
        coldStartChecked.delete(spec.id);
        continue;
      }
      const oldOcc = projectToOccurrence(spec, item.srcKey, item.sourceScope, item.beforeHeader);
      const newOcc = projectToOccurrence(spec, item.srcKey, item.sourceScope, item.afterHeader);
      const oldPartKey = oldOcc ? canonical(oldOcc.partition) : null;
      const newPartKey = newOcc ? canonical(newOcc.partition) : null;
      const at = Number(clock());
      const digest = headerDigest(item.afterHeader);
      // If `item.wrote === false`, a durable dirty marker for this srcKey already
      // existed on disk (e.g. from a previous runtime before restart). An estimator
      // that was not already buffering this key cannot trust `beforeHeader` as its
      // persisted baseline, so mark it conservatively uncertain until reconciled.
      const preexistingDirty = item.wrote === false;
      if (oldOcc && oldPartKey !== newPartKey) {
        const est = getPartitionEstimator(spec.id, oldOcc.partition);
        const alreadyBuffered = est.hasKey(item.srcKey);
        est.observe(item.srcKey, {
          oldContrib: oldOcc.contributions,
          newContrib: null,
          at,
          sourceDigest: digest,
          unbounded: preexistingDirty && !alreadyBuffered,
        });
        if (!est.isHydrated()) {
          toHydrate.set(`${spec.id}:${oldPartKey}`, { derivedId: spec.id, partition: oldOcc.partition, est });
        }
      }
      if (newOcc) {
        const est = getPartitionEstimator(spec.id, newOcc.partition);
        const alreadyBuffered = est.hasKey(item.srcKey);
        est.observe(item.srcKey, {
          oldContrib: oldPartKey === newPartKey && oldOcc ? oldOcc.contributions : null,
          newContrib: newOcc.contributions,
          at,
          sourceDigest: digest,
          unbounded: preexistingDirty && !alreadyBuffered,
        });
        if (!est.isHydrated()) {
          toHydrate.set(`${spec.id}:${newPartKey}`, { derivedId: spec.id, partition: newOcc.partition, est });
        }
      }
    }
    if (toHydrate.size) {
      await hydrateEstimatorsBatch([...toHydrate.values()]);
    }
  }

  /** Synchronous view of the partition RAM estimator. Reports `hydrated: false`
   * and `uncertain: true` if the partition has not yet been hydrated from
   * persisted storage (e.g. cold start or post-eviction before observation).
   */
  function estimate(derivedId, partition = []) {
    const est = getPartitionEstimator(derivedId, partition, false);
    if (!est) {
      const spec = specs[derivedId];
      if (!spec || spec.consistency !== 'eventual') return null;
      return createRamEstimator({
        aggregates: spec.contract.aggregates,
        monoids,
        maxPendingEntries: maxPendingPerPartition,
        hydrated: false,
        externalDirtyBaseline: dirtyEvictedByDerived.get(derivedId) ?? 0,
      }).estimate();
    }
    return est.estimate();
  }

  // Explicit refresh is one consistent read even after a remote worker ran.
  // A nonempty ancestor can create or remove multiple destination partitions,
  // so a bound based on the local queue alone would be unsound.
  async function readEstimate(derivedId, partition = []) {
    const est = getPartitionEstimator(derivedId, partition, true);
    if (!est) return null;
    const spec = specs[derivedId];
    const epoch = est.epoch();
    const key = rootKey(derivedCatalog, derivedScope(spec, partition));
    const limit = Math.min(64, maxPendingPerPartition) + 1;
    const { header, count, upstream } = await store.read(async tx => {
      const pending = (id, limit) => tx.scan({ prefix: namespace + '/dirty/pending/' + id + '/', limit });
      const [header, markers] = await Promise.all([tx.get(key), pending(derivedId, limit)]);
      const parents = new Set([spec]);
      for (const current of parents) {
        for (const input of projectionSources(current.source)) {
          if (input.kind !== 'derived') continue;
          const parent = specs[input.derivedId];
          if (parent.consistency !== 'eventual' || parents.has(parent)) continue;
          if ((await pending(parent.id, 1)).length)
            return { header, count: markers.length, upstream: true };
          parents.add(parent);
        }
      }
      return { header, count: markers.length, upstream: false };
    });
    const previous = est.estimate();
    if (epoch !== est.epoch() || previous.processingCount)
      return est.estimate({ unverified: true });
    const summary = summaryFromHeader(spec, header);
    if (count && previous.bufferedCount && canonical(previous.persisted) === canonical(summary)) {
      // A local prediction is useful, but the same key could have been
      // updated elsewhere. Never certify that overlay as an exact bound.
      est.hydrate(summary, { externalDirtyCount: count, unboundedUnknown: true });
    } else {
      // An empty queue or changed baseline invalidates local arithmetic.
      // In particular, never add buffered inputs to an already repaired root.
      est.reset(summary, { externalDirtyCount: count, unboundedUnknown: upstream || count === limit });
    }
    return est.estimate();
  }

  /** Record committed source-root transitions inside the same foreground transaction.
   * `transitions`: [{ tenant, view, partition, beforeHeader, afterHeader }]
   */
  async function recordSourceTransitions(tx, transitions, records = []) {
    const joins = new Map();
    if (catalog.derivedGraph?.hasRecordInputs) addRecordJoins(joins, recordSubscribers, records);
    const marked = [], dirty = [];
    const txBySpec = new Map(); // derivedId -> { spec, items: [] }
    for (const { tenant, view, partition, beforeHeader, afterHeader } of transitions) {
      const subs = sourceSubscribers[view];
      if (!subs?.length) continue;
      const fieldBits = sourceFieldBits[view];
      const mask = computeChangedMask(beforeHeader, afterHeader, fieldBits);
      if (mask === 0n) continue;
      const scope = { tenant, view, partition };
      const srcKey = rootKey(catalog, scope);
      for (const spec of subs) {
        if (spec.join) {
          if (mask & spec.join.masks['index:' + view]) addJoin(joins, spec, scope);
          continue;
        }
        if ((mask & spec.subscribedMask) === 0n) continue;
        if (spec.consistency === 'transactional') {
          let bucket = txBySpec.get(spec.id);
          if (!bucket) {
            bucket = { spec, items: [] };
            txBySpec.set(spec.id, bucket);
          }
          bucket.items.push({ srcKey, sourceScope: scope, header: afterHeader });
        } else {
          const observation = { derivedId: spec.id, srcKey, sourceScope: scope, beforeHeader, afterHeader };
          marked.push(observation);
          dirty.push({ spec, srcKey, sourceScope: scope, mask, observation });
        }
      }
    }
    await markDirtyBatch(tx, dirty);
    for (const { spec, items } of txBySpec.values()) {
      await applyDerivedBatchInTx(tx, spec, items, joins);
    }
    await settleJoins(tx, joins, marked);
    return marked;
  }

  /** Helper: capture before/after root headers around a source mutation callback
   * inside one serializable transaction, automatically marking dirty or updating
   * transactional derived indexes atomically.
   */
  async function transactWithDerived(scopesToWatch, mutationFn) {
    if (topoOrder.some(id => specs[id].join)) invalid('Joins require the engine mutation pipeline');
    let observed = [];
    const result = await store.transact(async tx => {
      const distinct = new Map();
      for (const s of scopesToWatch) {
        const idx = resolveIndex(catalog, s.index);
        const scope = { tenant: s.tenant, view: idx.view, partition: decodeDomain(idx.contract.partition, s.partition) };
        distinct.set(rootKey(catalog, scope), scope);
      }
      const normalized = [...distinct.values()];
      const before = await sourceHeaders(tx, catalog, normalized);
      const res = await mutationFn(tx);
      const after = await sourceHeaders(tx, catalog, normalized);
      const transitions = normalized.map((s, i) => ({
        ...s,
        beforeHeader: before[i],
        afterHeader: after[i],
      }));
      observed = await recordSourceTransitions(tx, transitions);
      return res;
    });
    if (observed.length) await notifyCommitted(observed);
    return result;
  }

  /** Fair, starvation-free discovery of up to `limit` dirty markers across all
   * shards in a single read-only transaction. Uses rotating round-robin
   * water-filling so a hot shard (e.g. shard 0) can never starve later shards,
   * and returns the merged fair selection sorted oldest-first.
   */
  async function discoverDirty(derivedId, { limit = 64, advanceCursor = true } = {}) {
    const spec = specs[derivedId];
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    if (!Number.isSafeInteger(limit) || limit < 1) invalid('discoverDirty limit must be a positive integer');
    const startShard = shardCursors.get(derivedId) ?? 0;
    const candidates = [];
    const base = readyBase(derivedId);
    const boundary = n => readyPrefix(derivedId, String(n).padStart(4, '0'));
    let nextCursor = startShard;

    function collect(rows) {
      for (const { key } of rows) {
        const shard = key.slice(base.length, base.length + 4);
        const stamp = base.length + 5;
        const slash = key.indexOf('/', stamp);
        const firstDirtyAt = Number(key.slice(stamp, slash));
        const srcKey = key.slice(slash + 1);
        if (!/^\d{4}$/.test(shard) || Number(shard) >= spec.shards || slash < stamp ||
            !Number.isSafeInteger(firstDirtyAt) || !srcKey.length)
          fail('CORRUPT_STATE', 'Invalid dirty discovery key');
        candidates.push({ shard, firstDirtyAt, srcKey, readyKey: key, pendingKey: pendingKey(derivedId, shard, srcKey) });
      }
      const last = candidates.at(-1);
      nextCursor = (Number(last.shard) + 1) % spec.shards;
      return last;
    }

    await store.read(async tx => {
      // The shard component is fixed-width. Seek over holes in at most two
      // ordered ranges (before and after wrap), with no array of empty shards.
      // A page can cross shard boundaries. Only its final shard can have more.
      let active = [];
      for (const [start, end, wrap] of [[startShard, spec.shards, startShard], [0, startShard, 0]]) {
        let from = start;
        while (from < end && candidates.length < limit) {
          const quota = Math.ceil((limit - candidates.length) / (end - from + wrap));
          const rows = await tx.scan({ gte: boundary(from), lt: boundary(end), limit: quota });
          if (!rows.length) break;
          const last = collect(rows);
          if (rows.length < quota) break;
          active.push(last);
          from = Number(last.shard) + 1;
        }
      }

      // Redistribute unused capacity among the occupied shards only.
      while (candidates.length < limit && active.length) {
        const next = [];
        for (let i = 0; i < active.length && candidates.length < limit; i++) {
          const { shard, readyKey } = active[i];
          const quota = Math.ceil((limit - candidates.length) / (active.length - i));
          const rows = await tx.scan({ prefix: readyPrefix(derivedId, shard), gt: readyKey, limit: quota });
          if (!rows.length) continue;
          const last = collect(rows);
          if (rows.length === quota) next.push(last);
        }
        active = next;
      }
    });

    if (advanceCursor && candidates.length) shardCursors.set(derivedId, nextCursor);
    candidates.sort(
      (a, b) => a.firstDirtyAt - b.firstDirtyAt || (a.srcKey < b.srcKey ? -1 : a.srcKey > b.srcKey ? 1 : 0),
    );
    return candidates;
  }

  /** Reconcile a bounded batch of dirty markers for one derived index in a single
   * serializable transaction: verifies markers, reads current source headers,
   * bulk-updates the derived AVL, deletes processed markers, propagates downstream,
   * and synchronizes auto-compiled per-partition RAM estimators.
   */
  async function reconcileBatch(derivedId, { limit = 64, candidates: preselected } = {}) {
    const spec = specs[derivedId];
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    if (spec.consistency !== 'eventual') invalid('Only eventual projections have repair work');
    if (!Number.isSafeInteger(limit) || limit < 1) invalid('reconcileBatch limit must be a positive integer');
    if (preselected !== undefined && !Array.isArray(preselected)) invalid('Expected a candidate list');
    const candidates = preselected === undefined
      ? await discoverDirty(derivedId, { limit })
      : preselected.slice(0, limit).map(c => ({ srcKey: c?.srcKey, shard: c?.shard, pendingKey: c?.pendingKey }));
    if (preselected !== undefined) {
      const keys = new Set();
      for (const c of candidates) {
        if (typeof c?.srcKey !== 'string' || c.shard !== shardOf(c.srcKey, spec.shards) ||
            c.pendingKey !== pendingKey(derivedId, c.shard, c.srcKey) || keys.has(c.srcKey))
          invalid('Expected distinct dirty candidates from this projection');
        keys.add(c.srcKey);
      }
    }
    if (!candidates.length) return { processed: 0, remaining: false, changes: [], persistedByPartition: new Map() };

    const pickedKeys = candidates.map(c => c.srcKey);
    const partMap = autoEstimators.get(derivedId);
    const started = [];
    let outcome;
    try {
      for (const est of partMap.values()) {
        if (!est.status().buffered) continue;
        est.beginReconcile(pickedKeys);
        started.push(est);
      }
      outcome = await store.transact(async tx => {
        const markers = await readBatches(tx, candidates.map(c => c.pendingKey));
        const active = [];
        for (let i = 0; i < candidates.length; i++) {
          const marker = markers[i], candidate = candidates[i];
          if (marker === undefined) continue;
          checkMarker(spec, marker, candidate.srcKey, candidate.shard);
          active.push({ candidate, marker });
        }
        if (!active.length) return { processed: 0, changes: [], persistedByPartition: new Map() };

        const scopes = active.map(({ marker }) => marker.sourceScope);
        let headers;
        if (spec.join) {
          const generations = spec.join.shared ? undefined : await sourceGenerations(tx, catalog, scopes, spec.id);
          headers = await readJoined(tx, catalog, derivedCatalog, spec, scopes, generations);
        } else {
          headers = spec.source.kind === 'index'
            ? await sourceHeaders(tx, catalog, scopes, spec.id)
            : await readBatches(tx, scopes.map(scope => rootKey(derivedCatalog, scope)));
        }
        const items = active.map(({ marker }, i) => ({
          srcKey: marker.srcKey, sourceScope: scopes[i], header: headers[i],
        }));
        const joins = new Map();
        const { changes, persistedByPartition } = await applyDerivedBatchInTx(tx, spec, items, joins);
        await settleJoins(tx, joins);
        await forBatches(active, 8, async ({ candidate, marker }) => {
          await tx.delete(candidate.pendingKey);
          await tx.delete(readyKey(derivedId, candidate.shard, marker.firstDirtyAt, marker.srcKey));
        });
        return { processed: active.length, changes, persistedByPartition };
      });
    } catch (error) {
      if (error?.code === 'COMMIT_UNKNOWN') {
        partMap.clear();
        coldStartChecked.delete(derivedId);
      }
      else for (const est of started) est.abortReconcile();
      throw error;
    }

    // Both manual and scheduled repair use this path. Failure after the
    // durable commit invalidates advisory state instead of restoring inputs
    // that the transaction may already have consumed.
    try {
      const more = await discoverDirty(derivedId, { limit: 1, advanceCursor: false });
      const remaining = more.length > 0;
      if (!remaining) dirtyEvictedByDerived.set(derivedId, 0);
      const touched = new Set();
      const finish = (est, key, summary) => est.commitReconcile(summary, {
        clearedExternalDirty: remaining ? outcome.processed : Number.MAX_SAFE_INTEGER,
        clearUnbounded: !remaining,
        reconciledKeys: outcome.persistedByPartition.get(key) ?? new Map(),
      });
      for (const change of outcome.changes) {
        const key = canonical(change.partition);
        touched.add(key);
        const est = getPartitionEstimator(derivedId, change.partition);
        finish(est, key, summaryFromHeader(spec, change.after));
      }
      for (const [key, est] of partMap) {
        if (touched.has(key)) continue;
        const state = est.status();
        if (state.processing || (!remaining && !state.clean)) finish(est, key, est.estimate().persisted);
      }
      return { ...outcome, remaining };
    } catch (error) {
      partMap.clear();
      coldStartChecked.delete(derivedId);
      throw error;
    }
  }

  /** Seed derived projections from already-populated source roots for a tenant
   * (used during additive catalog backfill/rebuild when new derived definitions
   * are installed over existing data).
   */
  async function seedTenantInTransaction(tx, tenant, derivedIds, caps = {}) {
    const targetIds = derivedIds ? new Set(derivedIds) : null;
    let remaining = caps.maxCandidateKeys ?? Infinity;
    let bytes = caps.maxCandidateBytes ?? Infinity;
    const joins = new Map();
    for (const id of topoOrder) {
      const seed = !targetIds || targetIds.has(id);
      if (!seed && !joins.has(id)) continue;
      const spec = specs[id], items = [];
      // A newly installed subscriber can consume already settled roots. Collect
      // the union of source keys, scanning each physical pack only once.
      const scans = new Map();
      if (seed) for (const input of spec.join?.inputs ?? [spec.source]) {
        const record = input.kind === 'record';
        const parent = input.kind === 'derived' && specs[input.derivedId];
        const source = parent ? derivedCatalog : catalog;
        const owner = parent && (parent.consistency === 'eventual' || parent.shared) ? '__derived__' : tenant;
        const view = parent ? parent.view : input.view ?? spec.sourceView;
        const idx = source.indexes[view];
        const prefix = record ? sourcePrefix(tenant) : idx.packKey !== undefined
          ? packedRootsPrefix(source, owner, idx.packKey)
          : indexRootsPrefix(source, owner, view);
        if (!scans.has(prefix)) scans.set(prefix, []);
        scans.get(prefix).push({ record, model: input.model, parent, source, owner, view });
      }
      for (const [prefix, slots] of scans) {
        const rows = await tx.scan({ prefix, limit: remaining + 1 });
        remaining -= rows.length;
        if (remaining < 0) fail('WORK_LIMIT', 'Projection seed root budget exceeded');
        for (const { key, value: raw } of rows) {
          bytes -= Buffer.byteLength(key) + Buffer.byteLength(canonical(raw));
          if (bytes < 0) fail('WORK_LIMIT', 'Projection seed byte budget exceeded');
          for (const { record, model, parent, source, owner, view } of slots) {
            if (record) {
              if (raw.model === model) addJoin(joins, spec, { tenant, partition: [raw.id] });
              continue;
            }
            const header = readPhysicalHeader(source, view, raw);
            if (!header) continue;
            const scope = { tenant: owner, view, partition: header.partition };
            if (spec.join) {
              addJoin(joins, spec, scope);
              continue;
            }
            const srcKey = parent ? parent.id + ':' + canonical([owner, scope.partition]) : rootKey(source, scope);
            items.push({ spec, srcKey, sourceScope: scope, header, mask: spec.subscribedMask });
          }
        }
      }
      if (spec.join) await settleJoin(tx, spec, joins, true);
      else if (items.length) {
        if (spec.consistency === 'transactional') await applyDerivedBatchInTx(tx, spec, items, joins, true);
        else await markDirtyBatch(tx, items);
      }
    }
  }

  /** Reconcile all levels in topological order until no dirty markers remain. */
  async function reconcileAll({ batchSize = 64, maxRounds = 1000 } = {}) {
    let totalProcessed = 0,
      rounds = 0;
    for (const id of topoOrder) {
      const spec = specs[id];
      if (spec.consistency !== 'eventual') continue;
      for (;;) {
        if (++rounds > maxRounds) fail('WORK_LIMIT', 'Reconciliation round budget exceeded');
        const res = await reconcileBatch(id, { limit: batchSize });
        totalProcessed += res.processed;
        if (!res.remaining) break;
      }
    }
    return { processed: totalProcessed, rounds };
  }

  function derivedScope(spec, partition = [], tenant) {
    const local = spec.consistency === 'transactional' && !spec.shared;
    if (!local && tenant !== undefined && tenant !== '__derived__')
      fail('INVALID_SCOPE', 'Shared projections have no tenant-specific tree');
    const scopeTenant = local ? (tenant === undefined ? defaultTenant : tenant) : '__derived__';
    if (typeof scopeTenant !== 'string' || !scopeTenant)
      fail('INVALID_SCOPE', 'Private projection reads require a tenant');
    return { tenant: scopeTenant, view: spec.view, partition };
  }

  async function readSummary(derivedId, partition = [], { tenant } = {}) {
    const spec = specs[derivedId];
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => readTreeSummary(tx, derivedCatalog, derivedScope(spec, partition, tenant)));
  }

  async function readRange(derivedId, partition = [], range = {}, { tenant } = {}) {
    const spec = specs[derivedId];
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => treeAggregate(tx, derivedCatalog, derivedScope(spec, partition, tenant), range));
  }

  async function selectRank(derivedId, partition = [], rank = 0, { tenant } = {}) {
    const spec = specs[derivedId];
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => treeSelect(tx, derivedCatalog, derivedScope(spec, partition, tenant), rank));
  }

  async function readWindow(derivedId, partition = [], options = {}, { tenant } = {}) {
    const spec = specs[derivedId];
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => treeReadWindow(tx, derivedCatalog, derivedScope(spec, partition, tenant), options));
  }

  let reconcilerTimer,
    reconcilerRunning = false,
    reconcilerActive = false,
    wakeRequested = false,
    reconcilerInFlight = null,
    reconcilerConfig = null;
  const derivedBackoffUntil = new Map(); // derivedId -> timestamp ms until retry
  const derivedErrors = new Map(); // derivedId -> { code, message, at, failures }

  function reportFailure(onError, event) {
    try { Promise.resolve(onError?.(event)).catch(() => {}); } catch {}
  }

  /** Execute one adaptive reconciliation step using the feedback controller:
   * discovers candidate dirty keys ONCE per derived index (with fair shard traversal),
   * scores by urgency/age/backlog, reconciles the exact selected batch in one
   * serializable transaction, and synchronizes per-partition RAM estimators.
   * When `isolateOnError` is true (default in `startReconciler`), a failing
   * derived projection is reported via `onError` and backed off so it cannot
   * obstruct unrelated derived indexes.
   */
  async function reconcileStep(options = {}) {
    const { hostBudget = reconcilerConfig?.hostBudget } = options;
    checkHostBudget(hostBudget);
    const release = hostBudget?.tryAcquire('repair');
    if (hostBudget && !release) return { reconciled: false, processed: 0, deferred: true };
    try {
      return await runStep(options);
    } finally {
      release?.();
    }
  }

  async function runStep({
    controller = reconcilerConfig?.controller ?? createReconciliationController(),
    estimators = reconcilerConfig?.estimators ?? {},
    sampleSystem = reconcilerConfig?.sampleSystem,
    policies = reconcilerConfig?.policies ?? {},
    isolateOnError = false,
    onError = reconcilerConfig?.onError,
    errorBackoffMs = 5000,
  } = {}) {
    const sys = sampleSystem ? sampleSystem() : {};
    controller.observeSystem(sys);

    const candidates = [];
    const discoveredById = new Map();
    const nowMs = Number(clock());
    function isolate(id, error) {
      if (!isolateOnError) throw error;
      const failures = (derivedErrors.get(id)?.failures ?? 0) + 1;
      const code = error?.code ?? 'DERIVED_ERROR';
      derivedErrors.set(id, { code, message: error?.message ?? String(error), at: nowMs, failures });
      derivedBackoffUntil.set(id, nowMs + Math.min(60000, errorBackoffMs * failures));
      reportFailure(onError, { derivedId: id, code, error });
    }
    for (const id of topoOrder) {
      const spec = specs[id];
      if (spec.consistency !== 'eventual') continue;
      if (isolateOnError && (derivedBackoffUntil.get(id) ?? 0) > nowMs) continue;
      const policy = own(policies, id) ? policies[id] ?? {} : {};
      const maxBatch = policy.maxBatch ?? 64;
      if (!Number.isSafeInteger(maxBatch) || maxBatch < 1 || !Number.isSafeInteger(maxBatch + 1))
        invalid('maxBatch must be a positive integer with room for lookahead');
      let sample;
      try {
        sample = await discoverDirty(id, { limit: maxBatch + 1 });
      } catch (error) {
        isolate(id, error);
        continue;
      }
      if (!sample.length) {
        // Another host may have drained a previously failing queue.
        derivedBackoffUntil.delete(id);
        derivedErrors.delete(id);
      } else {
        // The extra row signals backlog. Keep it outside the transaction,
        // even when the caller supplies a custom ranking controller.
        discoveredById.set(id, sample.slice(0, maxBatch));
        candidates.push({
          ...policy,
          id,
          maxBatch,
          pending: sample.length,
          oldestPendingAt: sample[0].firstDirtyAt,
        });
      }
    }

    const ranked = controller.selectNext(candidates, nowMs);
    if (!ranked.length) return { reconciled: false, processed: 0 };

    for (const top of ranked) {
      if (!discoveredById.has(top.id) || !Number.isSafeInteger(top.batchSize) || top.batchSize < 1)
        invalid('Controller must select a discovered projection and a positive batch size');
      const batch = discoveredById.get(top.id).slice(0, top.batchSize);
      const pickedKeys = batch.map(c => c.srcKey);
      const extEst = own(estimators, top.id) ? estimators[top.id] : undefined;
      if (extEst && pickedKeys.length) extEst.beginReconcile(pickedKeys);
      const t0 = performance.now();
      try {
        const res = await reconcileBatch(top.id, { candidates: batch, limit: batch.length });
        const durationMs = performance.now() - t0;
        controller.recordBatch({ itemsProcessed: res.processed, durationMs });
        derivedBackoffUntil.delete(top.id);
        derivedErrors.delete(top.id);
        if (extEst && pickedKeys.length) {
          const targetPart = res.changes.length === 1 ? res.changes[0].partition : [];
          const persisted = await readSummary(top.id, targetPart);
          extEst.commitReconcile(persisted, {
            clearedExternalDirty: res.remaining ? res.processed : Number.MAX_SAFE_INTEGER,
            clearUnbounded: !res.remaining,
            reconciledKeys: res.persistedByPartition?.get(canonical(targetPart)) ?? new Map(),
          });
        }
        // "remaining" describes this projection only. Repair can enqueue
        // children which were empty when this step first inspected them.
        const followUp = res.remaining || ranked.length > 1 ||
          Boolean(res.changes.length && derivedSubscribers[top.id]?.length);
        return { reconciled: true, derivedId: top.id, ...res, followUp, durationMs, controllerState: controller.state() };
      } catch (error) {
        if (extEst && pickedKeys.length) extEst.abortReconcile();
        isolate(top.id, error);
        // Continue to next healthy derived index so one broken projection never blocks others.
      }
    }
    return { reconciled: false, processed: 0, isolated: Object.fromEntries(derivedErrors) };
  }

  function scheduleReconciler(delayMs) {
    if (!reconcilerActive) return;
    clearTimeout(reconcilerTimer);
    reconcilerTimer = setTimeout(() => {
      if (!reconcilerActive || reconcilerRunning) return;
      reconcilerRunning = true;
      wakeRequested = false;
      const config = reconcilerConfig;
      reconcilerInFlight = reconcileStep({ isolateOnError: true, ...config })
        .catch(error => reportFailure(config.onError, error))
        .then(res => {
          reconcilerRunning = false;
          let nextDelay = config.intervalMs;
          if (res?.followUp) nextDelay = Math.min(nextDelay, 10);
          if (wakeRequested) nextDelay = 1;
          scheduleReconciler(nextDelay);
        });
    }, Math.max(1, delayMs));
    reconcilerTimer.unref();
  }

  function startReconciler({
    hostBudget,
    controller = createReconciliationController(),
    estimators = {},
    policies = {},
    intervalMs = 250,
    sampleSystem,
    onError = () => {},
  } = {}) {
    if (reconcilerActive) return stopReconciler;
    if (!Number.isSafeInteger(intervalMs) || intervalMs < 1 || intervalMs > 2147483647)
      invalid('Reconciliation interval must be a positive timer delay');
    checkHostBudget(hostBudget);
    reconcilerConfig = { hostBudget, controller, estimators, policies, intervalMs, sampleSystem, onError };
    if (hostBudget && !hostBudget.supports('repair')) return stopReconciler;
    reconcilerActive = true;
    scheduleReconciler(intervalMs);
    return stopReconciler;
  }

  async function stopReconciler() {
    reconcilerActive = false;
    wakeRequested = false;
    clearTimeout(reconcilerTimer);
    if (reconcilerInFlight) {
      await reconcilerInFlight.catch(() => {});
      reconcilerInFlight = null;
    }
  }

  async function notifyCommitted(observed) {
    // Coalesce wakeups. New commits cannot keep moving an already armed
    // timer into the future or get lost while discovery is in flight.
    if (reconcilerActive && observed?.length && !wakeRequested) {
      wakeRequested = true;
      if (!reconcilerRunning) scheduleReconciler(1);
    }
    if (observed?.length) await observeForAutoEstimators(observed);
    if (onChange && observed?.length) await onChange(observed);
  }

  const runtime = freezeDeep({
    derivedCatalog,
    namespace,
    topoOrder,
    specs,
    recordSourceTransitions,
    seedTenantInTransaction,
    notifyCommitted,
    transactWithDerived,
    discoverDirty,
    reconcileBatch,
    reconcileAll,
    reconcileStep,
    startReconciler,
    stopReconciler,
    estimate,
    readEstimate,
    estimatorStats,
    reconcilerErrors: () => Object.fromEntries(derivedErrors),
    readSummary,
    readRange,
    selectRank,
    readWindow,
  });
  const local = definitions.some(d => d.consistency === 'transactional' && !d.shared);
  bindings.set(runtime, { store, catalog, runtime, local });
  return runtime;
}
