import { standardMonoids } from './monoids.mjs';
import { canonical, fail } from './values.mjs';

const invalid = msg => fail('INVALID_ESTIMATOR', msg);

/** Bounded, disposable RAM summary estimator for a derived index.
 * Separates pending changes into `activeBuffer` (new commits) and
 * `processingBuffer` (currently reconciling batch) so partial reconciliation
 * never discards concurrent updates. Supports revision/contribution-aware
 * rebasing on `commitReconcile` to prevent double-counting concurrent writes,
 * and tracks explicit hydration and boundedness flags so incomplete samples or
 * unverified overlaps never advertise false certainty or tight bounds.
 */
export function createRamEstimator({
  aggregates = {},
  monoids = standardMonoids,
  maxPendingEntries = 1024,
  initialPersisted,
  hydrated = initialPersisted !== undefined,
  externalDirtyBaseline = 0,
  unboundedUnknown = false,
} = {}) {
  if (!Number.isSafeInteger(maxPendingEntries) || maxPendingEntries < 1)
    invalid('maxPendingEntries must be a positive integer');
  if (typeof hydrated !== 'boolean') invalid('hydrated must be a boolean');
  if (!Number.isSafeInteger(externalDirtyBaseline) || externalDirtyBaseline < 0)
    invalid('externalDirtyBaseline must be a nonnegative integer');
  if (typeof unboundedUnknown !== 'boolean') invalid('unboundedUnknown must be a boolean');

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
  let isUnboundedUnknown = unboundedUnknown;
  let reconcileEpoch = 0;
  const activeBuffer = new Map(); // sourceKey -> { oldContrib, newContrib, firstAt, existedBefore, existsAfter, sourceDigest }
  let processingBuffer = new Map();
  let overflowCount = 0, processingOverflow = 0;

  // Build a pending fold only on demand. It can survive a single edit
  // when every aggregate supports exact, order-independent removal.
  const definitions = Object.entries(compiled);
  const reversible = definitions.every(([, m]) => m.commutative === true && typeof m.remove === 'function');
  let warm;
  function accumulate(state, entry, replaced) {
    const update = replaced !== undefined;
    const before = update ? replaced : entry.oldContrib, after = entry.newContrib;
    state.sizeDelta += Number(after !== null) - Number(before !== null);
    if (!update) {
      state.count++;
      state.removing ||= entry.existedBefore;
      if (state.oldest === null || entry.firstAt < state.oldest) state.oldest = entry.firstAt;
    }
    for (const part of state.parts) {
      const { name, m } = part;
      if (typeof m.estimate !== 'function') continue;
      if (before && Object.hasOwn(before, name)) {
        if (update) part.added = m.remove(part.added, before[name]);
        else part.removed = m.combine(part.removed, before[name]);
      }
      if (after && Object.hasOwn(after, name)) part.added = m.combine(part.added, after[name]);
    }
  }
  function adjust(entry, replaced) {
    if (!warm) return;
    const state = warm;
    warm = undefined;
    accumulate(state, entry, replaced);
    warm = state;
  }

  function observe(sourceKey, { oldContrib = null, newContrib = null, at = Date.now(), sourceDigest = null, unbounded = false } = {}) {
    if (typeof sourceKey !== 'string' || !sourceKey.length) invalid('sourceKey must be a nonempty string');
    reconcileEpoch++;
    if (unbounded) isUnboundedUnknown = true;
    const existing = activeBuffer.get(sourceKey);
    if (existing) {
      const replaced = existing.newContrib;
      existing.newContrib = newContrib ? structuredClone(newContrib) : null;
      existing.existsAfter = newContrib !== null;
      existing.sourceDigest = sourceDigest;
      adjust(existing, replaced);
      return { buffered: true, overflowed: false };
    }
    if (activeBuffer.size >= maxPendingEntries) {
      overflowCount++;
      return { buffered: false, overflowed: true };
    }
    const entry = {
      oldContrib: oldContrib ? structuredClone(oldContrib) : null,
      newContrib: newContrib ? structuredClone(newContrib) : null,
      existedBefore: oldContrib !== null,
      existsAfter: newContrib !== null,
      firstAt: Number(at),
      sourceDigest,
    };
    activeBuffer.set(sourceKey, entry);
    adjust(entry);
    return { buffered: true, overflowed: false };
  }

  /** Hydrate the persisted baseline from durable storage (e.g. on creation or
   * after LRU eviction) without discarding concurrent `activeBuffer` or
   * `processingBuffer` entries. Ignores stale reads if `commitReconcile` ran.
   * When `unboundedUnknown` is true (e.g. a dirty-marker sample hit its scan
   * limit), bounds are reported as unbounded instead of advertising a fake cap.
   */
  function hydrate(
    persistedSummary,
    { externalDirtyCount = 0, unboundedUnknown: unknownUnbounded = false, expectedEpoch } = {},
  ) {
    if (!persistedSummary || !Number.isSafeInteger(persistedSummary.size) || persistedSummary.size < 0)
      invalid('Invalid persisted summary');
    if (!Number.isSafeInteger(externalDirtyCount) || externalDirtyCount < 0)
      invalid('externalDirtyCount must be a nonnegative integer');
    if (typeof unknownUnbounded !== 'boolean') invalid('unboundedUnknown must be a boolean');
    if (expectedEpoch !== undefined && expectedEpoch !== reconcileEpoch) return false;
    reconcileEpoch++;
    persisted = structuredClone(persistedSummary);
    isHydrated = true;
    baselineExternalDirty = Math.max(baselineExternalDirty, externalDirtyCount);
    if (unknownUnbounded) isUnboundedUnknown = true;
    return true;
  }

  /** Move selected keys from activeBuffer to processingBuffer for partial reconciliation. */
  function beginReconcile(keys) {
    if (processingBuffer.size > 0) invalid('A reconciliation batch is already in progress');
    reconcileEpoch++;
    processingOverflow = overflowCount;
    warm = undefined;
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
   * discard `processingBuffer`. If `reconciledKeys` (`Map<key, { contributions,
   * sourceDigest }>`) is provided, concurrent `activeBuffer` entries for
   * reconciled keys are either dropped (if already absorbed into the committed
   * reconciliation) or rebased onto the actually persisted contribution (if a
   * later write superseded reconciliation) so changes are never double-counted.
   * If overlapping keys exist without `reconciledKeys` proof, marks the
   * estimator explicitly uncertain rather than advertising guaranteed bounds.
   */
  function commitReconcile(
    newPersisted,
    { clearedOverflow = 0, clearedExternalDirty = 0, clearUnbounded = false, reconciledKeys } = {},
  ) {
    if (!newPersisted || !Number.isSafeInteger(newPersisted.size) || newPersisted.size < 0)
      invalid('Invalid persisted summary');
    persisted = structuredClone(newPersisted);
    isHydrated = true;
    reconcileEpoch++;
    if (clearUnbounded) isUnboundedUnknown = false;
    warm = undefined;

    if (reconciledKeys instanceof Map) {
      for (const [key, persistedEntry] of reconciledKeys) {
        const active = activeBuffer.get(key);
        if (!active) continue;
        const sameDigest =
          persistedEntry.sourceDigest !== undefined &&
          active.sourceDigest !== null &&
          persistedEntry.sourceDigest === active.sourceDigest;
        const sameContrib =
          canonical(active.newContrib ?? null) === canonical(persistedEntry.contributions ?? null);
        if (sameDigest || (persistedEntry.sourceDigest === undefined && sameContrib)) {
          // Reconciliation already persisted this exact concurrent update -> drop from activeBuffer.
          activeBuffer.delete(key);
        } else {
          // A newer write landed after reconciliation read -> rebase oldContrib to what was persisted.
          active.oldContrib = persistedEntry.contributions
            ? structuredClone(persistedEntry.contributions)
            : null;
          active.existedBefore = persistedEntry.contributions !== null;
        }
      }
    }
    // A proof can cover only some partitions or keys. Never infer that
    // reconciliation included (or excluded) an unproven concurrent edit.
    for (const key of processingBuffer.keys()) {
      if (activeBuffer.has(key) && !(reconciledKeys instanceof Map && reconciledKeys.has(key))) {
        isUnboundedUnknown = true;
        break;
      }
    }

    processingBuffer.clear();
    // Only a drained scan can retire old overflow without knowing its keys.
    // Keep overflow recorded while this repair was in flight.
    overflowCount = Math.max(0, overflowCount - Math.max(clearedOverflow, clearUnbounded ? processingOverflow : 0));
    processingOverflow = 0;
    baselineExternalDirty = Math.max(0, baselineExternalDirty - clearedExternalDirty);
  }

  /** Roll back a failed reconciliation batch without losing newer active changes. */
  function abortReconcile() {
    warm = undefined;
    reconcileEpoch++;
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
    processingOverflow = 0;
  }

  /** Disposable reset from durable persisted root summary after crash/restart. */
  function reset(newPersisted, { externalDirtyCount = 0, unboundedUnknown: unknownUnbounded = false } = {}) {
    warm = last = undefined;
    persisted = newPersisted ? structuredClone(newPersisted) : emptySummary();
    isHydrated = newPersisted !== undefined;
    baselineExternalDirty = externalDirtyCount;
    isUnboundedUnknown = unknownUnbounded;
    reconcileEpoch++;
    activeBuffer.clear();
    processingBuffer.clear();
    overflowCount = processingOverflow = 0;
  }

  function hasKey(sourceKey) {
    return activeBuffer.has(sourceKey) || processingBuffer.has(sourceKey);
  }

  function clearExternalDirty() {
    reconcileEpoch++;
    baselineExternalDirty = 0;
    isUnboundedUnknown = false;
  }

  // Cache management needs counts only. Never fold user monoids just to
  // choose a victim or to skip an untouched partition during repair.
  function status() {
    return {
      clean: isHydrated && !isUnboundedUnknown && !baselineExternalDirty && !overflowCount &&
        !processingBuffer.size && !activeBuffer.size,
      buffered: activeBuffer.size + processingBuffer.size + overflowCount,
      processing: processingBuffer.size,
    };
  }

  // Processing and active versions of the same key form one transition.
  // Fold from the earliest baseline directly to the latest contribution.
  function pendingEntries() {
    if (!processingBuffer.size) return activeBuffer.values();
    const entries = [];
    for (const [key, before] of processingBuffer) {
      const after = activeBuffer.get(key);
      entries.push(after ? {
        ...after,
        oldContrib: before.oldContrib,
        existedBefore: before.existedBefore,
        firstAt: Math.min(before.firstAt, after.firstAt),
      } : before);
    }
    for (const [key, entry] of activeBuffer) if (!processingBuffer.has(key)) entries.push(entry);
    return entries;
  }

  // The epoch covers every change to either buffer and the baseline.
  // Keep only the latest fold. Callers always own their returned snapshot.
  let last;
  function estimate({ externalDirtyCount = 0, unverified = false } = {}) {
    if (!Number.isSafeInteger(externalDirtyCount) || externalDirtyCount < 0 || typeof unverified !== 'boolean')
      invalid('Invalid estimate coverage');
    if (last?.epoch !== reconcileEpoch || last.externalDirtyCount !== externalDirtyCount || last.unverified !== unverified) {
      const result = fold(externalDirtyCount, unverified);
      last = { epoch: reconcileEpoch, externalDirtyCount, unverified, result };
    }
    return structuredClone(last.result);
  }

  function fold(externalDirtyCount, unverified) {
    const state = warm ?? { count: 0, sizeDelta: 0, oldest: null, removing: false, parts: [] };
    if (!warm) {
      for (const [name, m] of definitions) {
        state.parts.push(typeof m.estimate === 'function'
          ? { name, m, added: m.identity(), removed: m.identity() }
          : { name, m });
      }
      for (const entry of pendingEntries()) accumulate(state, entry);
      if (reversible && !processingBuffer.size) warm = state;
    }
    const { count, sizeDelta, oldest: oldestPendingAt } = state;
    const totalExternalDirty = Math.max(externalDirtyCount, baselineExternalDirty);
    const unknownDirty = overflowCount + Math.max(0, totalExternalDirty - count);
    const estimatedSize = Math.max(0, persisted.size + sizeDelta);
    const unknownDirtyBounded = isHydrated && !isUnboundedUnknown && !unverified;
    let uncertain = !unknownDirtyBounded || unknownDirty > 0;
    const sizeBounds = unknownDirtyBounded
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
    for (const { name, m, added, removed } of state.parts) {
      const base = persisted.aggregates[name] ?? m.identity();
      if (typeof m.estimate === 'function') {
        // Min/max can incorporate additions, but removing a current
        // extremum loses information that only the ordered index retains.
        if (typeof m.remove !== 'function' && state.removing)
          uncertain = true;
        estimatedAggregates[name] = m.estimate(base, added, removed);
      } else {
        if (count) uncertain = true;
        estimatedAggregates[name] = base;
      }
      if (typeof m.bounds === 'function') {
        aggregateBounds[name] = unknownDirtyBounded
          ? m.bounds(estimatedAggregates[name], unknownDirty)
          : { exact: false, lower: null, upper: null };
      }
    }

    return {
      hydrated: isHydrated,
      uncertain,
      unknownDirtyBounded,
      persisted,
      estimated: { size: estimatedSize, aggregates: estimatedAggregates },
      bounds: { size: sizeBounds, aggregates: aggregateBounds },
      pendingCount: count + unknownDirty,
      bufferedCount: count,
      processingCount: processingBuffer.size,
      activeCount: activeBuffer.size,
      overflowCount,
      unknownDirty,
      oldestPendingAt,
    };
  }

  return {
    observe,
    status,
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
