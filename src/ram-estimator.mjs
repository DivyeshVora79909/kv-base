import { standardMonoids } from './monoids.mjs';
import { fail } from './values.mjs';

const invalid = msg => fail('INVALID_ESTIMATOR', msg);

/** Bounded, disposable RAM summary estimator for a derived index.
 * Separates pending changes into `activeBuffer` (new commits) and
 * `processingBuffer` (currently reconciling batch) so partial reconciliation
 * never discards concurrent updates. Tracks explicit hydration and uncertainty
 * state so unhydrated or post-eviction estimators never masquerade as exact.
 */
export function createRamEstimator({
  aggregates = {},
  monoids = standardMonoids,
  maxPendingEntries = 1024,
  initialPersisted,
  hydrated = initialPersisted !== undefined,
  externalDirtyBaseline = 0,
} = {}) {
  if (!Number.isSafeInteger(maxPendingEntries) || maxPendingEntries < 1)
    invalid('maxPendingEntries must be a positive integer');
  if (typeof hydrated !== 'boolean') invalid('hydrated must be a boolean');
  if (!Number.isSafeInteger(externalDirtyBaseline) || externalDirtyBaseline < 0)
    invalid('externalDirtyBaseline must be a nonnegative integer');

  const compiled = Object.create(null);
  for (const [name, spec] of Object.entries(aggregates)) {
    const m = typeof spec === 'string' ? monoids[spec] : monoids[spec?.monoid];
    if (!m || typeof m.identity !== 'function' || typeof m.combine !== 'function')
      invalid(`Unknown monoid for estimator aggregate ${name}`);
    compiled[name] = m;
  }

  const emptySummary = () => ({
    size: 0,
    aggregates: Object.fromEntries(Object.entries(compiled).map(([k, m]) => [k, m.identity()])),
  });

  let persisted = initialPersisted ? structuredClone(initialPersisted) : emptySummary();
  let isHydrated = hydrated;
  let baselineExternalDirty = externalDirtyBaseline;
  let reconcileEpoch = 0;
  const activeBuffer = new Map(); // sourceKey -> { oldContrib, newContrib, firstAt, existedBefore, existsAfter }
  let processingBuffer = new Map();
  let overflowCount = 0;

  function observe(sourceKey, { oldContrib = null, newContrib = null, at = Date.now() } = {}) {
    if (typeof sourceKey !== 'string' || !sourceKey.length) invalid('sourceKey must be a nonempty string');
    const existing = activeBuffer.get(sourceKey);
    if (existing) {
      existing.newContrib = newContrib ? structuredClone(newContrib) : null;
      existing.existsAfter = newContrib !== null;
      return { buffered: true, overflowed: false };
    }
    if (activeBuffer.size >= maxPendingEntries) {
      overflowCount++;
      return { buffered: false, overflowed: true };
    }
    activeBuffer.set(sourceKey, {
      oldContrib: oldContrib ? structuredClone(oldContrib) : null,
      newContrib: newContrib ? structuredClone(newContrib) : null,
      existedBefore: oldContrib !== null,
      existsAfter: newContrib !== null,
      firstAt: Number(at),
    });
    return { buffered: true, overflowed: false };
  }

  /** Hydrate the persisted baseline from durable storage (e.g. on creation or
   * after LRU eviction) without discarding concurrent `activeBuffer` or
   * `processingBuffer` entries. Ignores stale reads if `commitReconcile` ran.
   */
  function hydrate(persistedSummary, { externalDirtyCount = 0, expectedEpoch } = {}) {
    if (!persistedSummary || !Number.isSafeInteger(persistedSummary.size) || persistedSummary.size < 0)
      invalid('Invalid persisted summary');
    if (!Number.isSafeInteger(externalDirtyCount) || externalDirtyCount < 0)
      invalid('externalDirtyCount must be a nonnegative integer');
    if (expectedEpoch !== undefined && expectedEpoch !== reconcileEpoch) return false;
    persisted = structuredClone(persistedSummary);
    isHydrated = true;
    baselineExternalDirty = Math.max(baselineExternalDirty, externalDirtyCount);
    return true;
  }

  /** Move selected keys from activeBuffer to processingBuffer for partial reconciliation. */
  function beginReconcile(keys) {
    if (processingBuffer.size > 0) invalid('A reconciliation batch is already in progress');
    const selected = keys ?? [...activeBuffer.keys()];
    for (const key of selected) {
      const entry = activeBuffer.get(key);
      if (!entry) continue;
      processingBuffer.set(key, entry);
      activeBuffer.delete(key);
    }
    return processingBuffer.size;
  }

  /** Commit a partial or full reconciliation batch: update persisted summary and
   * discard only processingBuffer, keeping all newer activeBuffer changes intact.
   */
  function commitReconcile(newPersisted, { clearedOverflow = 0, clearedExternalDirty = 0 } = {}) {
    if (!newPersisted || !Number.isSafeInteger(newPersisted.size) || newPersisted.size < 0)
      invalid('Invalid persisted summary');
    persisted = structuredClone(newPersisted);
    isHydrated = true;
    reconcileEpoch++;
    processingBuffer.clear();
    overflowCount = Math.max(0, overflowCount - clearedOverflow);
    baselineExternalDirty = Math.max(0, baselineExternalDirty - clearedExternalDirty);
  }

  /** Roll back a failed reconciliation batch without losing newer active changes. */
  function abortReconcile() {
    for (const [key, entry] of processingBuffer) {
      if (activeBuffer.has(key)) {
        // Preserve the older baseline (oldContrib) and earliest timestamp
        const newer = activeBuffer.get(key);
        newer.oldContrib = entry.oldContrib;
        newer.existedBefore = entry.existedBefore;
        newer.firstAt = Math.min(newer.firstAt, entry.firstAt);
      } else if (activeBuffer.size < maxPendingEntries) {
        activeBuffer.set(key, entry);
      } else {
        overflowCount++;
      }
    }
    processingBuffer.clear();
  }

  /** Disposable reset from durable persisted root summary after crash/restart. */
  function reset(newPersisted, { externalDirtyCount = 0 } = {}) {
    persisted = newPersisted ? structuredClone(newPersisted) : emptySummary();
    isHydrated = newPersisted !== undefined;
    baselineExternalDirty = externalDirtyCount;
    reconcileEpoch++;
    activeBuffer.clear();
    processingBuffer.clear();
    overflowCount = 0;
  }

  function hasKey(sourceKey) {
    return activeBuffer.has(sourceKey) || processingBuffer.has(sourceKey);
  }

  function clearExternalDirty() {
    baselineExternalDirty = 0;
  }

  function estimate({ externalDirtyCount = 0 } = {}) {
    let sizeDelta = 0;
    let oldestPendingAt = null;
    const allPending = [...processingBuffer.values(), ...activeBuffer.values()];
    for (const entry of allPending) {
      if (!entry.existedBefore && entry.existsAfter) sizeDelta += 1;
      else if (entry.existedBefore && !entry.existsAfter) sizeDelta -= 1;
      if (oldestPendingAt === null || entry.firstAt < oldestPendingAt) oldestPendingAt = entry.firstAt;
    }

    const totalExternalDirty = Math.max(externalDirtyCount, baselineExternalDirty);
    const unknownDirty = overflowCount + Math.max(0, totalExternalDirty - allPending.length);
    const estimatedSize = Math.max(0, persisted.size + sizeDelta);
    const uncertain = !isHydrated || unknownDirty > 0;
    const sizeBounds = isHydrated
      ? {
          lower: Math.max(0, estimatedSize - unknownDirty),
          upper: estimatedSize + unknownDirty,
        }
      : {
          lower: 0,
          upper: null,
        };

    const estimatedAggregates = Object.create(null);
    const aggregateBounds = Object.create(null);
    for (const [name, m] of Object.entries(compiled)) {
      const base = persisted.aggregates[name] ?? m.identity();
      if (typeof m.estimate === 'function') {
        let added = m.identity();
        let removed = m.identity();
        for (const entry of allPending) {
          if (entry.newContrib && Object.hasOwn(entry.newContrib, name)) {
            added = m.combine(added, entry.newContrib[name]);
          }
          if (entry.oldContrib && Object.hasOwn(entry.oldContrib, name)) {
            removed = m.combine(removed, entry.oldContrib[name]);
          }
        }
        estimatedAggregates[name] = m.estimate(base, added, removed);
      } else {
        estimatedAggregates[name] = base;
      }
      if (typeof m.bounds === 'function') {
        aggregateBounds[name] = isHydrated
          ? m.bounds(estimatedAggregates[name], unknownDirty)
          : { exact: false, lower: null, upper: null };
      }
    }

    return {
      hydrated: isHydrated,
      uncertain,
      persisted: structuredClone(persisted),
      estimated: { size: estimatedSize, aggregates: estimatedAggregates },
      bounds: { size: sizeBounds, aggregates: aggregateBounds },
      pendingCount: allPending.length + unknownDirty,
      bufferedCount: allPending.length,
      processingCount: processingBuffer.size,
      activeCount: activeBuffer.size,
      overflowCount,
      unknownDirty,
      oldestPendingAt,
    };
  }

  return {
    observe,
    hydrate,
    beginReconcile,
    commitReconcile,
    abortReconcile,
    reset,
    hasKey,
    clearExternalDirty,
    epoch: () => reconcileEpoch,
    isHydrated: () => isHydrated,
    estimate,
  };
}
