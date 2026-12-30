import { fail } from './values.mjs';

const clamp = (v, lo, hi) => (v < lo ? lo : v > hi ? hi : v);
const urgency = (value, min, max) => value >= max ? 1 : value <= min ? 0 : (value - min) / (max - min);
const invalid = msg => fail('INVALID_CONTROLLER', msg);
const nonnegative = v => Number.isFinite(v) && v >= 0;
const positive = v => Number.isFinite(v) && v > 0;
const fraction = v => nonnegative(v) && v <= 1;

// All consumers of a budget run on the same JS event loop. A synchronous
// acquisition after the final await closes the gap between checking local
// capacity and launching work. This is independent of a durable job lease.
const hostBudgets = new WeakSet();
export function checkHostBudget(budget) {
  if (budget !== undefined && !hostBudgets.has(budget)) invalid('Expected a shared host budget');
}

export function createHostBudget({ slots, repairReserve, executionReserve, lanes, ...unknown } = {}) {
  const split = lanes !== undefined;
  if (Reflect.ownKeys(unknown).length || !Number.isSafeInteger(slots) || slots < 1)
    invalid('Invalid host slot count or option');
  if (split) {
    if (repairReserve !== undefined || executionReserve !== undefined || !lanes ||
        typeof lanes !== 'object' || ![Object.prototype, null].includes(Object.getPrototypeOf(lanes)))
      invalid('Expected lane reservations without separate reserve options');
    for (const key of Reflect.ownKeys(lanes)) {
      const d = Object.getOwnPropertyDescriptor(lanes, key);
      if (!['execution', 'webhook', 'repair'].includes(key) || !d.enumerable || !Object.hasOwn(d, 'value'))
        invalid('Invalid host lane');
    }
  }
  const reserve = split
    ? { execution: 0, webhook: 0, repair: 0, ...lanes }
    : {
        execution: executionReserve === undefined ? 0 : executionReserve,
        repair: repairReserve === undefined ? 0 : repairReserve,
      };
  let free = slots;
  for (const n of Object.values(reserve)) {
    if (!Number.isSafeInteger(n) || n < 0 || n > free || (!split && n === slots))
      invalid('Invalid host slot count or reservations');
    free -= n;
  }
  const active = split ? { repair: 0, execution: 0, webhook: 0 } : { repair: 0, execution: 0 };
  const kinds = Object.keys(active);
  // The two-lane API treats webhook calls as ordinary execution.
  function lane(kind) {
    if (kind === 'webhook' && !split) return 'execution';
    if (!kinds.includes(kind)) invalid('Unknown host budget operation');
    return kind;
  }
  function supports(kind) {
    return reserve[lane(kind)] + free > 0;
  }
  function capacity(kind) {
    let remaining = slots - active[kind];
    for (const other of kinds)
      if (other !== kind) remaining -= Math.max(reserve[other], active[other]);
    return remaining;
  }
  const available = kind => capacity(lane(kind));
  // Free slots can be used by either worker lane. Never add the two
  // individual ceilings when sizing a simultaneous wave.
  function workerLimits() {
    const total = slots - Math.max(reserve.repair, active.repair) - active.execution - (active.webhook ?? 0);
    return { total, execution: available('execution'), webhook: available('webhook') };
  }
  function tryAcquire(kind) {
    kind = lane(kind);
    if (capacity(kind) <= 0) return;
    active[kind]++;
    let held = true;
    return () => {
      if (held) active[kind]--;
      held = false;
    };
  }
  const budget = Object.freeze({ supports, available, workerLimits, tryAcquire, state: () => ({ slots, ...active }) });
  hostBudgets.add(budget);
  return budget;
}

/** AIMD + urgency-priority mathematical feedback controller for background
 * reconciliation of eventually consistent derived indexes.
 */
export function createReconciliationController({
  initialBudgetMs = 40,
  minBudgetMs = 5,
  maxBudgetMs = 250,
  additiveStepMs = 5,
  decreaseFactor = 0.5,
  targetForegroundLatencyMs = 20,
  maxConflictRate = 0.1,
  minCpuAvailable = 0.2,
  minMemoryAvailable = 0.15,
  emaAlpha = 0.2,
  ageWeight = 0.6,
  sizeWeight = 0.4,
  minReservedBudgetMs = minBudgetMs,
} = {}) {
  const floor = Math.max(minBudgetMs, minReservedBudgetMs);
  if (![initialBudgetMs, minBudgetMs, maxBudgetMs, additiveStepMs].every(positive) ||
      ![minReservedBudgetMs, targetForegroundLatencyMs, ageWeight, sizeWeight].every(nonnegative) ||
      ![decreaseFactor, maxConflictRate, minCpuAvailable, minMemoryAvailable, emaAlpha].every(fraction) ||
      initialBudgetMs < floor || maxBudgetMs < initialBudgetMs || !decreaseFactor || decreaseFactor === 1 || !emaAlpha)
    invalid('Invalid reconciliation controller parameters');

  let budgetMs = initialBudgetMs;
  let averageCostPerItemMs = 0.2;
  let foregroundLatencyEmaMs = 0;
  let conflictRateEma = 0;

  function observeSystem({
    foregroundLatencyMs = 0,
    conflictRate = 0,
    cpuAvailable = 1,
    memoryAvailable = 1,
  } = {}) {
    foregroundLatencyEmaMs =
      foregroundLatencyEmaMs === 0
        ? foregroundLatencyMs
        : (1 - emaAlpha) * foregroundLatencyEmaMs + emaAlpha * foregroundLatencyMs;
    conflictRateEma =
      conflictRateEma === 0 ? conflictRate : (1 - emaAlpha) * conflictRateEma + emaAlpha * conflictRate;

    const overloaded =
      foregroundLatencyEmaMs > targetForegroundLatencyMs ||
      conflictRateEma > maxConflictRate ||
      cpuAvailable < minCpuAvailable ||
      memoryAvailable < minMemoryAvailable;

    if (overloaded) {
      budgetMs = Math.max(floor, Math.floor(budgetMs * decreaseFactor));
    } else {
      budgetMs = Math.min(maxBudgetMs, budgetMs + additiveStepMs);
    }
    return { budgetMs, overloaded, foregroundLatencyEmaMs, conflictRateEma };
  }

  function recordBatch({ itemsProcessed, durationMs }) {
    if (positive(itemsProcessed) && nonnegative(durationMs)) {
      const cost = Math.max(0.01, durationMs / itemsProcessed);
      averageCostPerItemMs = (1 - emaAlpha) * averageCostPerItemMs + emaAlpha * cost;
    }
    return { averageCostPerItemMs };
  }

  /** Score and rank candidate derived indexes, giving overdue work strict precedence. */
  function selectNext(candidates, now = Date.now()) {
    const scored = [];
    for (const c of candidates) {
      const pending = c.pending ?? 0;
      if (pending <= 0) continue;
      const maxAgeMs = c.maxAgeMs ?? 60000;
      const maxBatch = c.maxBatch ?? 500;
      const minAgeMs = Math.min(c.minAgeMs ?? 1000, maxAgeMs);
      const minBatch = Math.min(c.minBatch ?? 10, maxBatch);
      if (!Number.isSafeInteger(maxBatch) || maxBatch < 1 || !Number.isSafeInteger(minBatch) || minBatch < 0 ||
          !Number.isFinite(maxAgeMs) || maxAgeMs < 0 || !Number.isFinite(minAgeMs) || minAgeMs < 0)
        invalid('Invalid reconciliation policy bounds');
      const ageMs = c.oldestPendingAt !== null && c.oldestPendingAt !== undefined ? Math.max(0, now - c.oldestPendingAt) : 0;

      const overdue = ageMs >= maxAgeMs;
      const ageScore = urgency(ageMs, minAgeMs, maxAgeMs);
      const sizeScore = urgency(pending, minBatch, maxBatch);
      const priority = (overdue ? 2 : 0) + ageWeight * ageScore + sizeWeight * sizeScore;
      const rawBatch = Math.floor(budgetMs / Math.max(0.01, averageCostPerItemMs));
      const batchSize = clamp(rawBatch, Math.min(pending, minBatch), Math.min(pending, maxBatch));
      scored.push({ id: c.id, overdue, overdueMs: Math.max(0, ageMs - maxAgeMs), ageMs, pending, priority, batchSize: Math.max(1, batchSize) });
    }
    // A busy projection cannot buy priority over a missed deadline.
    scored.sort((a, b) => Number(b.overdue) - Number(a.overdue) || b.overdueMs - a.overdueMs ||
      b.priority - a.priority || b.ageMs - a.ageMs || b.pending - a.pending);
    return scored;
  }

  function state() {
    return { budgetMs, averageCostPerItemMs, foregroundLatencyEmaMs, conflictRateEma };
  }

  return { observeSystem, recordBatch, selectNext, state };
}

/** Adaptive worker concurrency controller for asynchronous task execution:
 * C = ceil(((arrivalRate + backlog / clearanceHorizonSec) * avgDurationSec) / targetUtilization)
 * bounded by host CPU/memory and configured worker limits.
 */
export function createExecutionController({
  minWorkers = 1,
  maxWorkers = 32,
  clearanceHorizonSec = 30,
  targetUtilization = 0.8,
  initialDurationSec = 1,
  emaAlpha = 0.2,
  minCpuAvailable = 0.15,
  minMemoryAvailable = 0.15,
} = {}) {
  if (
    !Number.isSafeInteger(minWorkers) ||
    !Number.isSafeInteger(maxWorkers) ||
    minWorkers < 0 ||
    maxWorkers < minWorkers ||
    !positive(clearanceHorizonSec) || !positive(initialDurationSec) ||
    ![targetUtilization, emaAlpha, minCpuAvailable, minMemoryAvailable].every(fraction) ||
    !targetUtilization || !emaAlpha
  )
    invalid('Invalid execution controller parameters');

  let avgDurationSec = initialDurationSec;
  let arrivalRatePerSec = 0;
  let failureRateEma = 0;

  function recordOutcome({ durationMs, failed = false }) {
    if (nonnegative(durationMs)) {
      const sec = Math.max(0.001, durationMs / 1000);
      avgDurationSec = (1 - emaAlpha) * avgDurationSec + emaAlpha * sec;
    }
    failureRateEma = (1 - emaAlpha) * failureRateEma + emaAlpha * (failed ? 1 : 0);
    return { avgDurationSec, failureRateEma };
  }

  function observeArrivalRate(ratePerSec) {
    if (nonnegative(ratePerSec)) {
      arrivalRatePerSec =
        arrivalRatePerSec === 0 ? ratePerSec : (1 - emaAlpha) * arrivalRatePerSec + emaAlpha * ratePerSec;
    }
    return { arrivalRatePerSec };
  }

  function targetWorkers({
    backlog = 0,
    arrivalRate = arrivalRatePerSec,
    activeWorkers = 0,
    cpuAvailable = 1,
    memoryAvailable = 1,
  } = {}) {
    if (backlog <= 0 && arrivalRate <= 0) return { desired: 0, admit: 0 };
    const raw = Math.ceil(((arrivalRate + backlog / clearanceHorizonSec) * avgDurationSec) / targetUtilization);
    let cap = maxWorkers;
    if (cpuAvailable < minCpuAvailable || memoryAvailable < minMemoryAvailable) {
      cap = Math.min(cap, Math.max(minWorkers, 1));
    } else if (cpuAvailable < 0.5 || memoryAvailable < 0.3) {
      cap = Math.min(cap, Math.max(minWorkers, Math.floor(maxWorkers * 0.5)));
    }
    // Back off slightly if external provider failure rate is high
    if (failureRateEma > 0.5) {
      cap = Math.min(cap, Math.max(minWorkers, Math.floor(cap * 0.5)));
    }
    const desired = clamp(raw, minWorkers, cap);
    const admit = Math.max(0, desired - activeWorkers);
    return { desired, admit, cap, avgDurationSec, failureRateEma };
  }

  return { recordOutcome, observeArrivalRate, targetWorkers };
}

const numeric = value => typeof value === 'bigint' || Number.isFinite(value);

function compareMetric(actual, expected) {
  const comparable = numeric(actual) && numeric(expected) ||
    (typeof actual === 'string' || typeof actual === 'boolean') && typeof actual === typeof expected;
  if (!comparable) return null;
  // Native relational comparison preserves fractional thresholds and exact
  // BigInt millisecond values, including equality at a mixed-type boundary.
  return actual < expected ? -1 : actual > expected ? 1 : 0;
}

export function matchesCondition(actual, cond, now) {
  if (actual === null || actual === undefined) return false;
  if (cond === null || typeof cond !== 'object') {
    const target = cond === 'now' ? now : cond;
    return compareMetric(actual, target) === 0;
  }
  const comparisons = Object.entries(cond);
  if (!comparisons.length || Array.isArray(cond)) return false;
  for (const [op, raw] of comparisons) {
    const target = raw === 'now' ? now : raw;
    const cmp = compareMetric(actual, target);
    if (cmp === null) return false;
    if (op === 'gt' && !(cmp > 0)) return false;
    else if (op === 'gte' && !(cmp >= 0)) return false;
    else if (op === 'lt' && !(cmp < 0)) return false;
    else if (op === 'lte' && !(cmp <= 0)) return false;
    else if (op === 'eq' && !(cmp === 0)) return false;
    else if (op === 'neq' && !(cmp !== 0)) return false;
    else if (!['gt', 'gte', 'lt', 'lte', 'eq', 'neq'].includes(op))
      invalid(`Unsupported trigger operator ${op}`);
  }
  return true;
}

/** Condition-based reactive trigger registry.
 * Evaluates declarative `when` clauses against RAM summary metrics and system
 * observations (time, CPU, memory) without spawning per-subscription threads.
 */
export function createReactiveTriggers({ triggers = [], clock = Date.now, sampleSystem = () => ({}) } = {}) {
  const registered = triggers.map((t, i) => {
    if (!t || typeof t !== 'object' || !t.when || typeof t.when !== 'object' || typeof t.handler !== 'function')
      invalid('Trigger requires when object and handler function');
    const cooldownMs = t.cooldownMs ?? 0;
    if (!Number.isSafeInteger(cooldownMs) || cooldownMs < 0) invalid('Invalid trigger cooldown');
    return { id: t.id ?? 'trigger-' + i, when: t.when, handler: t.handler, cooldownMs: BigInt(cooldownMs), lastFiredAt: null };
  });

  async function evaluate(metrics = {}, { now = clock(), system } = {}) {
    if (typeof now !== 'bigint' && !Number.isSafeInteger(now)) invalid('Expected an integer millisecond clock');
    const timestamp = BigInt(now);
    const sys = system ?? sampleSystem() ?? {};
    const context = { ...sys, ...metrics, now };
    const fired = [];
    for (const trigger of registered) {
      if (trigger.cooldownMs && trigger.lastFiredAt !== null && timestamp - trigger.lastFiredAt < trigger.cooldownMs) continue;
      let ok = true;
      for (const [field, cond] of Object.entries(trigger.when)) {
        const value = context[field];
        const fraction = field === 'cpuAvailable' || field === 'memoryAvailable';
        if (!Object.hasOwn(context, field) || (fraction && (!Number.isFinite(value) || value < 0 || value > 1)) ||
            !matchesCondition(value, cond, now)) {
          ok = false;
          break;
        }
      }
      if (ok) {
        trigger.lastFiredAt = timestamp;
        const result = await trigger.handler({ triggerId: trigger.id, now, context });
        fired.push({ id: trigger.id, result });
      }
    }
    return fired;
  }

  return { evaluate, triggers: registered.map(t => t.id) };
}
