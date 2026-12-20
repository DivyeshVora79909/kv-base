import { createHash } from 'node:crypto';
import { prepareCatalog } from './catalog.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { standardMonoids } from './monoids.mjs';
import { rootKey, packedRootKey } from './keys.mjs';
import { partitionEdits, treeAggregate, treeSelect } from './tree.mjs';
import { treeReadWindow } from './read-window.mjs';
import { canonical, decodeDomain, fail, freezeDeep } from './values.mjs';
import { createReconciliationController } from './feedback-controller.mjs';

const invalid = msg => fail('INVALID_DERIVED', msg);
const padTime = ms => String(BigInt(ms)).padStart(20, '0');

function shardOf(key, shards) {
  if (shards <= 1) return '0000';
  const digest = createHash('sha256').update(key).digest();
  const n = digest.readUInt32BE(0) % shards;
  return String(n).padStart(4, '0');
}

function buildFieldBits(aggregateNames) {
  const bits = Object.create(null);
  bits.size = 1n << 0n;
  const sorted = [...aggregateNames].sort();
  sorted.forEach((name, i) => {
    bits[name] = 1n << BigInt(i + 1);
  });
  bits.__exists = 1n << BigInt(sorted.length + 1);
  return bits;
}

export function computeChangedMask(before, after, fieldBits) {
  let mask = 0n;
  if ((before === undefined) !== (after === undefined)) {
    mask |= fieldBits.__exists | fieldBits.size;
    for (const [name, bit] of Object.entries(fieldBits)) {
      if (name !== '__exists' && name !== 'size') mask |= bit;
    }
    return mask;
  }
  if (before === undefined) return 0n;
  if (before.size !== after.size) mask |= fieldBits.size;
  for (const [name, bit] of Object.entries(fieldBits)) {
    if (name === '__exists' || name === 'size') continue;
    if (canonical(before.aggregates?.[name]) !== canonical(after.aggregates?.[name])) mask |= bit;
  }
  return mask;
}

function readSourceHeader(tx, catalog, scope) {
  const idx = catalog.indexes?.[scope.view];
  if (idx?.packKey !== undefined) {
    return tx.get(packedRootKey(catalog, scope.tenant, idx.packKey, scope.partition)).then(c => c?.[scope.view]);
  }
  return tx.get(rootKey(catalog, scope));
}

/** Compile declarative derived indexes (indexes over index summaries) with
 * automatic field-level bitset subscriptions, acyclic graph enforcement,
 * durable coalesced dirty markers, and bulk AVL reconciliation.
 */
export function createDerivedRuntime({
  store,
  catalog,
  definitions,
  monoids = standardMonoids,
  validators = {},
  clock = Date.now,
  namespace = 'derived/v1',
  onChange,
}) {
  if (!store || typeof store.read !== 'function' || typeof store.transact !== 'function')
    invalid('Store with read/transact is required');
  if (!catalog?.indexes) invalid('Prepared source catalog is required');
  if (!Array.isArray(definitions) || !definitions.length) invalid('Expected nonempty derived index definitions');

  const byId = new Map();
  const models = Object.create(null);
  const rawDefs = new Map();

  for (const def of definitions) {
    if (!def || typeof def !== 'object' || typeof def.id !== 'string' || !def.id.length)
      invalid('Derived index requires a nonempty string id');
    if (byId.has(def.id)) invalid(`Duplicate derived index ${def.id}`);
    const consistency = def.consistency ?? 'eventual';
    if (!['eventual', 'transactional'].includes(consistency))
      invalid(`Unsupported consistency mode ${consistency}`);
    const shards = def.shards ?? 4;
    if (!Number.isSafeInteger(shards) || shards < 1 || shards > 4096) invalid('Invalid shard count');
    if (!def.source || !['index', 'derived'].includes(def.source.kind))
      invalid(`Derived index ${def.id} requires source.kind "index" or "derived"`);
    if (typeof def.project !== 'function') invalid(`Derived index ${def.id} requires a pure project function`);
    if (!Array.isArray(def.subscribeFields) || !def.subscribeFields.length)
      invalid(`Derived index ${def.id} requires nonempty subscribeFields`);

    const modelName = `Derived_${def.id}`;
    const partitionFields = def.partitionFields ?? [];
    const orderFields = def.orderFields;
    if (!Array.isArray(orderFields) || !orderFields.length) invalid(`Derived index ${def.id} requires orderFields`);
    models[modelName] = {
      schema: { type: 'object', properties: {}, additionalProperties: false },
      indexes: [
        {
          version: def.version ?? '1',
          partitionFields,
          orderFields,
          roles: def.roles,
          inputs: def.inputs,
          aggregates: def.aggregates,
          ...(def.validators ? { validators: def.validators } : {}),
        },
      ],
    };
    rawDefs.set(def.id, { ...def, consistency, shards, modelName, partitionFields, orderFields });
    byId.set(def.id, null);
  }

  const derivedCatalog = prepareCatalog(
    { name: `${catalog.definition.name}:derived`, version: '1', models },
    { monoids, validators },
  );

  // Resolve sources, field bitsets, subscription masks, and verify acyclicity
  const sourceSubscribers = new Map(); // sourceKey -> [derivedSpec]
  const derivedSubscribers = new Map(); // parentDerivedId -> [childDerivedSpec]
  const sourceFieldBits = new Map(); // sourceView -> fieldBits

  for (const [id, def] of rawDefs) {
    const signature = [def.modelName, def.partitionFields, def.orderFields];
    const index = resolveIndex(derivedCatalog, signature);
    const fieldBits = buildFieldBits(Object.keys(index.contract.aggregates));

    let upstreamBits, sourceView;
    if (def.source.kind === 'index') {
      const srcIdx = resolveIndex(catalog, def.source.index);
      sourceView = srcIdx.view;
      if (!sourceFieldBits.has(sourceView)) {
        sourceFieldBits.set(sourceView, buildFieldBits(Object.keys(srcIdx.contract.aggregates)));
      }
      upstreamBits = sourceFieldBits.get(sourceView);
    } else {
      if (!rawDefs.has(def.source.derivedId)) invalid(`Unknown upstream derived index ${def.source.derivedId}`);
      const parentDef = rawDefs.get(def.source.derivedId);
      const parentIdx = resolveIndex(derivedCatalog, [parentDef.modelName, parentDef.partitionFields, parentDef.orderFields]);
      upstreamBits = buildFieldBits(Object.keys(parentIdx.contract.aggregates));
    }

    let subscribedMask = upstreamBits.__exists;
    for (const field of def.subscribeFields) {
      if (!Object.hasOwn(upstreamBits, field))
        invalid(`Derived index ${id} subscribes to unknown field ${field}`);
      subscribedMask |= upstreamBits[field];
    }

    const spec = freezeDeep({
      id,
      consistency: def.consistency,
      shards: def.shards,
      source: def.source,
      sourceView,
      signature,
      view: index.view,
      contract: index.contract,
      fieldBits,
      upstreamBits,
      subscribedMask,
      project: def.project,
    });
    byId.set(id, spec);
    if (def.source.kind === 'index') {
      if (!sourceSubscribers.has(sourceView)) sourceSubscribers.set(sourceView, []);
      sourceSubscribers.get(sourceView).push(spec);
    } else {
      if (!derivedSubscribers.has(def.source.derivedId)) derivedSubscribers.set(def.source.derivedId, []);
      derivedSubscribers.get(def.source.derivedId).push(spec);
    }
  }

  // Enforce acyclic derived dependency graph (Kahn's topological sort)
  const inDegree = new Map();
  for (const id of byId.keys()) inDegree.set(id, 0);
  for (const [parentId, children] of derivedSubscribers) {
    for (const child of children) inDegree.set(child.id, inDegree.get(child.id) + 1);
  }
  const queue = [...inDegree.entries()].filter(([, d]) => d === 0).map(([id]) => id);
  const topoOrder = [];
  while (queue.length) {
    const id = queue.shift();
    topoOrder.push(id);
    for (const child of derivedSubscribers.get(id) ?? []) {
      const next = inDegree.get(child.id) - 1;
      inDegree.set(child.id, next);
      if (next === 0) queue.push(child.id);
    }
  }
  if (topoOrder.length !== byId.size) invalid('Cyclic derived index dependency detected');

  // Key helpers for durable coalesced dirty markers & stored contributions
  const pendingKey = (derivedId, shard, srcKey) => `${namespace}/dirty/pending/${derivedId}/${shard}/${srcKey}`;
  const readyPrefix = (derivedId, shard) => `${namespace}/dirty/ready/${derivedId}/${shard}/`;
  const readyKey = (derivedId, shard, firstDirtyAt, srcKey) =>
    `${readyPrefix(derivedId, shard)}${padTime(firstDirtyAt)}/${srcKey}`;
  const contribKey = (derivedId, srcKey) => `${namespace}/contrib/${derivedId}/${srcKey}`;

  function projectToOccurrence(spec, srcKey, sourceScope, header) {
    if (!header) return null;
    const projected = spec.project({
      tenant: sourceScope.tenant,
      partition: sourceScope.partition,
      size: header.size,
      aggregates: header.aggregates,
      sourceKey: srcKey,
    });
    if (!projected) return null;
    const partition = decodeDomain(spec.contract.partition, projected.partition ?? []);
    const order = decodeDomain(spec.contract.order, projected.order);
    const contributions = Object.create(null);
    for (const [name, agg] of Object.entries(spec.contract.aggregates)) {
      const inputVal = decodeDomain(spec.contract.inputs[agg.input], projected.inputs[agg.input]);
      contributions[name] = agg.implementation.lift(inputVal);
    }
    return {
      tenant: '__derived__',
      sourceId: srcKey,
      view: spec.view,
      slot: spec.id,
      partition,
      order,
      contributions,
    };
  }

  async function markDirty(tx, spec, srcKey, sourceScope, changedMask) {
    const shard = shardOf(srcKey, spec.shards);
    const pKey = pendingKey(spec.id, shard, srcKey);
    const existing = await tx.get(pKey);
    if (existing) {
      const mergedMask = BigInt(existing.changedMask) | changedMask;
      if (mergedMask === BigInt(existing.changedMask)) return false; // Coalesced no-op
      await tx.set(pKey, {
        ...existing,
        changedMask: mergedMask.toString(),
      });
      return true;
    }
    const now = Number(clock());
    await tx.set(pKey, {
      firstDirtyAt: now,
      changedMask: changedMask.toString(),
      sourceScope,
      srcKey,
      shard,
    });
    await tx.set(readyKey(spec.id, shard, now, srcKey), 1);
    return true;
  }

  async function applyDerivedBatchInTx(tx, spec, items) {
    // items: [{ srcKey, sourceScope, header }]
    const edits = partitionEdits(derivedCatalog, new Map());
    const touchedPartitions = new Map();
    const beforeHeaders = new Map();

    for (const { srcKey, sourceScope, header } of items) {
      const cKey = contribKey(spec.id, srcKey);
      const oldOcc = await tx.get(cKey);
      const newOcc = projectToOccurrence(spec, srcKey, sourceScope, header);
      if (canonical(oldOcc ?? null) === canonical(newOcc ?? null)) continue;

      for (const occ of [oldOcc, newOcc]) {
        if (!occ) continue;
        const pKey = canonical(occ.partition);
        if (!touchedPartitions.has(pKey)) {
          const scope = { tenant: '__derived__', view: spec.view, partition: occ.partition };
          touchedPartitions.set(pKey, scope);
          beforeHeaders.set(pKey, await tx.get(rootKey(derivedCatalog, scope)));
        }
      }
      edits.add(oldOcc ? [oldOcc] : [], newOcc ? [newOcc] : []);
      if (newOcc) await tx.set(cKey, newOcc);
      else await tx.delete(cKey);
    }

    if (!touchedPartitions.size) return [];
    await edits.apply(tx);

    // Propagate to downstream derived indexes (multi-level acyclic propagation)
    const downstream = derivedSubscribers.get(spec.id) ?? [];
    const changedResults = [];
    for (const [pKey, scope] of touchedPartitions) {
      const before = beforeHeaders.get(pKey);
      const after = await tx.get(rootKey(derivedCatalog, scope));
      const dSrcKey = `${spec.id}:${pKey}`;
      changedResults.push({ derivedId: spec.id, partition: scope.partition, before, after });
      if (!downstream.length) continue;
      const mask = computeChangedMask(before, after, spec.fieldBits);
      if (mask === 0n) continue;
      for (const child of downstream) {
        if ((mask & child.subscribedMask) === 0n) continue;
        if (child.consistency === 'transactional') {
          await applyDerivedBatchInTx(tx, child, [{ srcKey: dSrcKey, sourceScope: scope, header: after }]);
        } else {
          await markDirty(tx, child, dSrcKey, scope, mask);
        }
      }
    }
    return changedResults;
  }

  /** Record committed source-root transitions inside the same foreground transaction.
   * `transitions`: [{ tenant, view, partition, beforeHeader, afterHeader }]
   */
  async function recordSourceTransitions(tx, transitions) {
    const marked = [];
    for (const { tenant, view, partition, beforeHeader, afterHeader } of transitions) {
      const subs = sourceSubscribers.get(view);
      if (!subs?.length) continue;
      const fieldBits = sourceFieldBits.get(view);
      const mask = computeChangedMask(beforeHeader, afterHeader, fieldBits);
      if (mask === 0n) continue;
      const scope = { tenant, view, partition };
      const srcKey = rootKey(catalog, scope);
      for (const spec of subs) {
        if ((mask & spec.subscribedMask) === 0n) continue;
        if (spec.consistency === 'transactional') {
          await applyDerivedBatchInTx(tx, spec, [{ srcKey, sourceScope: scope, header: afterHeader }]);
        } else {
          const wrote = await markDirty(tx, spec, srcKey, scope, mask);
          marked.push({ derivedId: spec.id, srcKey, wrote, beforeHeader, afterHeader });
        }
      }
    }
    return marked;
  }

  /** Helper: capture before/after root headers around a source mutation callback
   * inside one serializable transaction, automatically marking dirty or updating
   * transactional derived indexes atomically.
   */
  async function transactWithDerived(scopesToWatch, mutationFn) {
    let observed = [];
    const result = await store.transact(async tx => {
      const normalized = scopesToWatch.map(s => {
        const idx = resolveIndex(catalog, s.index);
        return { tenant: s.tenant, view: idx.view, partition: s.partition };
      });
      const before = await Promise.all(normalized.map(s => readSourceHeader(tx, catalog, s)));
      const res = await mutationFn(tx);
      const after = await Promise.all(normalized.map(s => readSourceHeader(tx, catalog, s)));
      const transitions = normalized.map((s, i) => ({
        ...s,
        beforeHeader: before[i],
        afterHeader: after[i],
      }));
      observed = await recordSourceTransitions(tx, transitions);
      return res;
    });
    if (onChange && observed.length) await onChange(observed);
    return result;
  }

  /** Discover up to `limit` oldest dirty markers for a derived index in a
   * read-only transaction (preventing broad scan conflict ranges in write txns).
   */
  async function discoverDirty(derivedId, { limit = 64 } = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    const candidates = [];
    await store.read(async tx => {
      for (let s = 0; s < spec.shards && candidates.length < limit; s++) {
        const shard = String(s).padStart(4, '0');
        const prefix = readyPrefix(derivedId, shard);
        const rows = await tx.scan({ prefix, limit: limit - candidates.length });
        for (const row of rows) {
          const rest = row.key.slice(prefix.length);
          const slash = rest.indexOf('/');
          const firstDirtyAt = Number(rest.slice(0, slash));
          const srcKey = rest.slice(slash + 1);
          candidates.push({ shard, firstDirtyAt, srcKey, readyKey: row.key, pendingKey: pendingKey(derivedId, shard, srcKey) });
        }
      }
    });
    candidates.sort((a, b) => a.firstDirtyAt - b.firstDirtyAt);
    return candidates.slice(0, limit);
  }

  /** Reconcile a bounded batch of dirty markers for one derived index in a single
   * serializable transaction: verifies markers, reads current source headers,
   * bulk-updates the derived AVL, deletes processed markers, and propagates downstream.
   */
  async function reconcileBatch(derivedId, { limit = 64 } = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    const candidates = await discoverDirty(derivedId, { limit });
    if (!candidates.length) return { processed: 0, remaining: false, changes: [] };

    const outcome = await store.transact(async tx => {
      const markers = await tx.getMany(candidates.map(c => c.pendingKey));
      const active = [];
      for (let i = 0; i < candidates.length; i++) {
        if (markers[i] !== undefined) active.push({ candidate: candidates[i], marker: markers[i] });
      }
      if (!active.length) return { processed: 0, changes: [] };

      const items = [];
      for (const { marker } of active) {
        let header;
        if (spec.source.kind === 'index') {
          header = await readSourceHeader(tx, catalog, marker.sourceScope);
        } else {
          header = await tx.get(rootKey(derivedCatalog, marker.sourceScope));
        }
        items.push({ srcKey: marker.srcKey, sourceScope: marker.sourceScope, header });
      }
      const changes = await applyDerivedBatchInTx(tx, spec, items);
      for (const { candidate, marker } of active) {
        await tx.delete(candidate.pendingKey);
        await tx.delete(readyKey(derivedId, candidate.shard, marker.firstDirtyAt, marker.srcKey));
      }
      return { processed: active.length, changes };
    });

    const more = await discoverDirty(derivedId, { limit: 1 });
    return { ...outcome, remaining: more.length > 0 };
  }

  /** Reconcile all levels in topological order until no dirty markers remain. */
  async function reconcileAll({ batchSize = 64, maxRounds = 1000 } = {}) {
    let totalProcessed = 0,
      rounds = 0;
    for (const id of topoOrder) {
      const spec = byId.get(id);
      if (spec.consistency !== 'eventual') continue;
      for (;;) {
        if (++rounds > maxRounds) fail('WORK_LIMIT', 'Reconciliation round budget exceeded');
        const res = await reconcileBatch(id, { limit: batchSize });
        totalProcessed += res.processed;
        if (!res.remaining || res.processed === 0) break;
      }
    }
    return { processed: totalProcessed, rounds };
  }

  async function readSummary(derivedId, partition = []) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(async tx => {
      const scope = { tenant: '__derived__', view: spec.view, partition };
      const header = await tx.get(rootKey(derivedCatalog, scope));
      const aggregates = await treeAggregate(tx, derivedCatalog, scope);
      return { size: header?.size ?? 0, aggregates };
    });
  }

  async function readRange(derivedId, partition = [], range = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => treeAggregate(tx, derivedCatalog, { tenant: '__derived__', view: spec.view, partition }, range));
  }

  async function selectRank(derivedId, partition = [], rank = 0) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => treeSelect(tx, derivedCatalog, { tenant: '__derived__', view: spec.view, partition }, rank));
  }

  async function readWindow(derivedId, partition = [], options = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => treeReadWindow(tx, derivedCatalog, { tenant: '__derived__', view: spec.view, partition }, options));
  }

  let reconcilerTimer,
    reconcilerRunning = false,
    reconcilerActive = false,
    reconcilerInFlight = null,
    reconcilerConfig = null;

  /** Execute one adaptive reconciliation step using the feedback controller:
   * observes system metrics, scores candidate eventual derived indexes by
   * urgency/age/backlog, reconciles the top candidate with its adaptive batch
   * size, records duration EMA, and synchronizes any attached RAM estimator.
   */
  async function reconcileStep({
    controller = reconcilerConfig?.controller ?? createReconciliationController(),
    estimators = reconcilerConfig?.estimators ?? {},
    sampleSystem = reconcilerConfig?.sampleSystem,
    policies = reconcilerConfig?.policies ?? {},
  } = {}) {
    const sys = sampleSystem ? sampleSystem() : {};
    controller.observeSystem(sys);

    const candidates = [];
    const nowMs = Number(clock());
    for (const id of topoOrder) {
      const spec = byId.get(id);
      if (spec.consistency !== 'eventual') continue;
      const policy = policies[id] ?? {};
      const est = estimators[id];
      if (est) {
        const snap = est.estimate();
        if (snap.pendingCount > 0) {
          candidates.push({
            id,
            pending: snap.pendingCount,
            oldestPendingAt: snap.oldestPendingAt ?? nowMs,
            ...policy,
          });
          continue;
        }
      }
      // Durable fallback check when RAM estimator is absent or empty
      const sample = await discoverDirty(id, { limit: (policy.maxBatch ?? 64) + 1 });
      if (sample.length > 0) {
        candidates.push({
          id,
          pending: sample.length,
          oldestPendingAt: sample[0].firstDirtyAt,
          ...policy,
        });
      }
    }

    const ranked = controller.selectNext(candidates, nowMs);
    if (!ranked.length) return { reconciled: false, processed: 0 };

    const top = ranked[0];
    const est = estimators[top.id];
    const pickedKeys = est ? (await discoverDirty(top.id, { limit: top.batchSize })).map(c => c.srcKey) : null;
    if (est && pickedKeys?.length) est.beginReconcile(pickedKeys);

    const t0 = performance.now();
    try {
      const res = await reconcileBatch(top.id, { limit: top.batchSize });
      const durationMs = performance.now() - t0;
      controller.recordBatch({ itemsProcessed: res.processed, durationMs });
      if (est && pickedKeys?.length) {
        const persisted = await readSummary(top.id);
        est.commitReconcile(persisted);
      }
      return { reconciled: true, derivedId: top.id, ...res, durationMs, controllerState: controller.state() };
    } catch (error) {
      if (est && pickedKeys?.length) est.abortReconcile();
      throw error;
    }
  }

  function scheduleReconciler(delayMs) {
    if (!reconcilerActive) return;
    clearTimeout(reconcilerTimer);
    reconcilerTimer = setTimeout(() => {
      if (!reconcilerActive || reconcilerRunning) return;
      reconcilerRunning = true;
      reconcilerInFlight = reconcileStep(reconcilerConfig)
        .then(res => {
          const nextDelay = res.reconciled && res.remaining ? 10 : reconcilerConfig.intervalMs;
          reconcilerRunning = false;
          scheduleReconciler(nextDelay);
        })
        .catch(error => {
          reconcilerRunning = false;
          try {
            reconcilerConfig.onError?.(error);
          } catch {}
          scheduleReconciler(reconcilerConfig.intervalMs);
        });
    }, Math.max(1, delayMs));
    reconcilerTimer.unref();
  }

  function startReconciler({
    controller = createReconciliationController(),
    estimators = {},
    policies = {},
    intervalMs = 250,
    sampleSystem,
    onError = () => {},
  } = {}) {
    if (reconcilerActive) return stopReconciler;
    reconcilerConfig = { controller, estimators, policies, intervalMs, sampleSystem, onError };
    reconcilerActive = true;
    scheduleReconciler(intervalMs);
    return stopReconciler;
  }

  async function stopReconciler() {
    reconcilerActive = false;
    clearTimeout(reconcilerTimer);
    if (reconcilerInFlight) {
      await reconcilerInFlight.catch(() => {});
      reconcilerInFlight = null;
    }
  }

  async function notifyCommitted(observed) {
    if (onChange && observed?.length) await onChange(observed);
    if (reconcilerActive && observed?.length && !reconcilerRunning) scheduleReconciler(1);
  }

  return freezeDeep({
    derivedCatalog,
    topoOrder,
    specs: Object.fromEntries(byId),
    recordSourceTransitions,
    notifyCommitted,
    transactWithDerived,
    discoverDirty,
    reconcileBatch,
    reconcileAll,
    reconcileStep,
    startReconciler,
    stopReconciler,
    readSummary,
    readRange,
    selectRank,
    readWindow,
  });
}
