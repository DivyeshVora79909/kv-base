import test from 'node:test';
import assert from 'node:assert/strict';
import {
  createHostBudget, createRamEstimator,
  createReconciliationController,
  createExecutionController,
  createReactiveTriggers,
  standardMonoids,
} from '../src/index.mjs';

test('Phase 4: RAM estimator tracks incremental sums/counts, partial reconciliation buffers and overflow bounds', () => {
  const est = createRamEstimator({
    aggregates: { total: 'sum', stats: 'variance' },
    monoids: standardMonoids,
    maxPendingEntries: 3,
    initialPersisted: {
      size: 10,
      aggregates: {
        total: 1000n,
        stats: { n: 10n, sum: 1000n, sumSquares: 100000n },
      },
    },
  });

  // Observe 3 changes (2 inserts, 1 update)
  est.observe('k1', { oldContrib: null, newContrib: { total: 50n, stats: standardMonoids.variance.lift(50n) }, at: 100 });
  est.observe('k2', { oldContrib: null, newContrib: { total: 150n, stats: standardMonoids.variance.lift(150n) }, at: 200 });
  est.observe('k3', {
    oldContrib: { total: 100n, stats: standardMonoids.variance.lift(100n) },
    newContrib: { total: 200n, stats: standardMonoids.variance.lift(200n) },
    at: 300,
  });

  // 4th distinct key overflows bounded RAM buffer -> tracked in overflowCount & guaranteed bounds
  const ov = est.observe('k4', { oldContrib: null, newContrib: { total: 99n }, at: 400 });
  assert.equal(ov.overflowed, true);

  const snap1 = est.estimate();
  assert.equal(snap1.estimated.size, 12); // 10 + 2 inserts
  assert.equal(snap1.estimated.aggregates.total, 1300n); // 1000 + 50 + 150 + (200 - 100)
  assert.deepEqual(snap1.bounds.size, { lower: 11, upper: 13 }); // +-1 overflow
  assert.equal(snap1.oldestPendingAt, 100);

  // Partial reconciliation of k1 and k2 while k3 stays in activeBuffer and a new k5 arrives concurrently!
  assert.equal(est.beginReconcile(['k1', 'k2']), 2);
  est.observe('k5', { oldContrib: null, newContrib: { total: 25n, stats: standardMonoids.variance.lift(25n) }, at: 500 });

  // Commit partial batch (persisted now includes k1 and k2 -> size 12, total 1200)
  est.commitReconcile({
    size: 12,
    aggregates: {
      total: 1200n,
      stats: { n: 12n, sum: 1200n, sumSquares: 125000n },
    },
  }, { clearedOverflow: 1 });

  const snap2 = est.estimate();
  // Persisted 12 + active k3 (update: +0 size, +100 sum) + active k5 (insert: +1 size, +25 sum)
  assert.equal(snap2.estimated.size, 13);
  assert.equal(snap2.estimated.aggregates.total, 1325n);
  assert.equal(snap2.activeCount, 2);
  assert.equal(snap2.processingCount, 0);
  assert.equal(snap2.overflowCount, 0);

  // Aborting a reconciliation batch preserves newer concurrent updates to the same key
  est.beginReconcile(['k5']);
  est.observe('k5', { oldContrib: null, newContrib: { total: 40n, stats: standardMonoids.variance.lift(40n) }, at: 600 });
  est.abortReconcile();
  const snap3 = est.estimate();
  assert.equal(snap3.estimated.aggregates.total, 1340n);
  assert.equal(snap3.oldestPendingAt, 300);

  // Disposable crash reset
  est.reset({ size: 20, aggregates: { total: 2000n, stats: { n: 20n, sum: 2000n, sumSquares: 200000n } } });
  const snap4 = est.estimate();
  assert.equal(snap4.pendingCount, 0);
  assert.equal(snap4.estimated.size, 20);
  assert.equal(snap4.estimated.aggregates.total, 2000n);
});

test('Phase 4: reconciliation AIMD controller adapts budget, ranks urgency and protects overdue work', () => {
  const ctrl = createReconciliationController({
    initialBudgetMs: 40,
    minBudgetMs: 5,
    maxBudgetMs: 200,
    additiveStepMs: 10,
    decreaseFactor: 0.5,
    targetForegroundLatencyMs: 20,
    minReservedBudgetMs: 5,
  });

  // Healthy system increases budget additively
  assert.equal(ctrl.observeSystem({ foregroundLatencyMs: 5, conflictRate: 0, cpuAvailable: 0.9 }).budgetMs, 50);
  assert.equal(ctrl.observeSystem({ foregroundLatencyMs: 6, conflictRate: 0, cpuAvailable: 0.9 }).budgetMs, 60);

  // Sudden overload cuts budget multiplicatively
  const over = ctrl.observeSystem({ foregroundLatencyMs: 150, conflictRate: 0.3, cpuAvailable: 0.1 });
  assert.equal(over.overloaded, true);
  assert.equal(over.budgetMs, 30);

  // Cost EMA updates batch sizing
  ctrl.recordBatch({ itemsProcessed: 100, durationMs: 50 }); // 0.5ms/item

  const now = 20000;
  const ranked = ctrl.selectNext(
    [
      { id: 'fresh-small', pending: 20, oldestPendingAt: now - 2000, minAgeMs: 1000, maxAgeMs: 15000, minBatch: 10, maxBatch: 500 },
      { id: 'large-warm', pending: 400, oldestPendingAt: now - 10000, minAgeMs: 1000, maxAgeMs: 15000, minBatch: 10, maxBatch: 500 },
      { id: 'overdue', pending: 15, oldestPendingAt: now - 16000, minAgeMs: 1000, maxAgeMs: 15000, minBatch: 10, maxBatch: 500 },
    ],
    now,
  );
  assert.equal(ranked[0].id, 'overdue');
  assert.equal(ranked[0].overdue, true);
  assert.equal(ranked[1].id, 'large-warm');
  assert.equal(ranked[2].id, 'fresh-small');
});

test('Phase 4: execution controller sizes worker concurrency and reactive triggers evaluate time/CPU/memory conditions', async () => {
  const exec = createExecutionController({
    minWorkers: 1,
    maxWorkers: 16,
    clearanceHorizonSec: 10,
    targetUtilization: 0.8,
    initialDurationSec: 2,
  });

  // 40 backlog / 10s = 4/s; * 2s / 0.8 = 10 workers
  const d1 = exec.targetWorkers({ backlog: 40, arrivalRate: 0, activeWorkers: 2, cpuAvailable: 0.9, memoryAvailable: 0.8 });
  assert.equal(d1.desired, 10);
  assert.equal(d1.admit, 8);

  // Low CPU caps concurrency
  const d2 = exec.targetWorkers({ backlog: 40, arrivalRate: 0, activeWorkers: 0, cpuAvailable: 0.1, memoryAvailable: 0.8 });
  assert.equal(d2.desired, 1);

  // Condition-based reactive triggers
  let now = 5000;
  let sys = { cpuAvailable: 0.5, memoryAvailable: 0.8 };
  const calls = [];
  const triggers = createReactiveTriggers({
    clock: () => now,
    sampleSystem: () => sys,
    triggers: [
      {
        id: 'email-dispatch',
        when: { pending: { gt: 0 }, nextDue: { lte: 'now' }, cpuAvailable: { gte: 0.7 } },
        handler: ctx => {
          calls.push(ctx.triggerId);
          return 'dispatched';
        },
      },
      {
        id: 'urgent-drain',
        when: { pending: { gte: 100 }, memoryAvailable: { gte: 0.2 } },
        handler: ctx => {
          calls.push(ctx.triggerId);
          return 'drained';
        },
      },
    ],
  });

  // CPU is 0.5 < 0.7 and pending is 10 < 100 -> neither fires
  assert.deepEqual(await triggers.evaluate({ pending: 10, nextDue: 4000 }), []);
  // CPU rises to 0.8 -> email-dispatch fires
  sys = { cpuAvailable: 0.8, memoryAvailable: 0.8 };
  const fired = await triggers.evaluate({ pending: 10, nextDue: 4000 });
  assert.deepEqual(fired, [{ id: 'email-dispatch', result: 'dispatched' }]);
  assert.deepEqual(calls, ['email-dispatch']);
});

test('reconciliation policy respects small maxima and equal thresholds', () => {
  const controller = createReconciliationController();
  const [top] = controller.selectNext([{ id: 'fast', pending: 11, oldestPendingAt: 100, maxAgeMs: 5, maxBatch: 1 }], 105);
  assert.equal(top.batchSize, 1);
  assert.equal(top.overdue, true);
  assert.ok(Number.isFinite(top.priority));
  for (const maxBatch of [0, -1, 1.5, NaN]) {
    assert.throws(() => controller.selectNext([{ pending: 1, maxBatch }]), { code: 'INVALID_CONTROLLER' });
  }
});

test('reconciliation priorities give the earliest missed deadline precedence even over a growing backlog', () => {
  const controller = createReconciliationController({ sizeWeight: 100 });
  const ranked = controller.selectNext([
    { id: 'growing', pending: 500, oldestPendingAt: 100, maxAgeMs: 1300 },
    { id: 'small', pending: 1, oldestPendingAt: 110, maxAgeMs: 1001 },
    { id: 'fresh', pending: 999, oldestPendingAt: 120, maxAgeMs: 3000 },
  ], 1500);
  assert.deepEqual(ranked.map(x => x.id), ['small', 'growing', 'fresh']);
});

test('trigger conditions reject absent, incomparable and non-finite observations', async () => {
  const triggers = createReactiveTriggers({ triggers: [
    { when: { cpuAvailable: { gte: 0.8 } }, handler: () => true },
    { when: { nextDue: { lte: 'now' } }, handler: () => true },
  ] });
  for (const value of [undefined, 'unavailable', NaN, Infinity, {}, null]) {
    assert.deepEqual(await triggers.evaluate({ cpuAvailable: value, nextDue: value }), []);
  }
  assert.deepEqual(await triggers.evaluate({}), []);
});

test('trigger comparisons and cooldowns preserve the last millisecond of large timestamps', async () => {
  let now = 2n ** 54n;
  const triggers = createReactiveTriggers({
    clock: () => now,
    triggers: [{ when: { nextDue: { lte: 'now' } }, cooldownMs: 1, handler: () => 'ok' }],
  });
  assert.equal((await triggers.evaluate({ nextDue: now })).length, 1);
  assert.equal((await triggers.evaluate({ nextDue: now })).length, 0);
  now++;
  assert.equal((await triggers.evaluate({ nextDue: now })).length, 1);
  now++;
  assert.equal((await triggers.evaluate({ nextDue: now + 1n })).length, 0);
});

test('feedback respects its minimum and maximum through repeated overload and recovery', () => {
  const c = createReconciliationController({ minBudgetMs: 20, initialBudgetMs: 30, maxBudgetMs: 40 });
  for (let i = 0; i < 10; i++) assert.equal(c.observeSystem({ cpuAvailable: 0 }).budgetMs, 20);
  for (let i = 0; i < 10; i++) c.observeSystem({ cpuAvailable: 1 });
  assert.equal(c.state().budgetMs, 40);
  for (const options of [{ additiveStepMs: -5 }, { minReservedBudgetMs: 251 }, { maxBudgetMs: NaN },
    { emaAlpha: 1.1 }, { minCpuAvailable: -1 }, { sizeWeight: Infinity }])
    assert.throws(() => createReconciliationController(options), { code: 'INVALID_CONTROLLER' });
  for (const options of [{ initialDurationSec: -1 }, { targetUtilization: NaN }, { minMemoryAvailable: 1.1 }, { emaAlpha: 0 }])
    assert.throws(() => createExecutionController(options), { code: 'INVALID_CONTROLLER' });
});

test('host slots protect both reservations and tolerate duplicate release', () => {
  for (const config of [{ slots: 0 }, { slots: 1, repairReserve: 1 }, { slots: 3, repairReserve: 2, executionReserve: 2 }])
    assert.throws(() => createHostBudget(config), { code: 'INVALID_CONTROLLER' });
  const budget = createHostBudget({ slots: 3, executionReserve: 1, repairReserve: 1 });
  const a = budget.tryAcquire('repair'), b = budget.tryAcquire('repair');
  assert.equal(budget.tryAcquire('repair'), undefined);
  const c = budget.tryAcquire('execution');
  assert.equal(budget.available('execution'), 0);
  a(); a();
  const d = budget.tryAcquire('execution');
  assert.equal(budget.tryAcquire('execution'), undefined);
  assert.deepEqual(budget.state(), { slots: 3, repair: 1, execution: 2 });
  b(); c(); d();
  assert.deepEqual(budget.state(), { slots: 3, repair: 0, execution: 0 });
});

test('one dirty source in two buffers counts once and cannot hide another key', () => {
  const e = createRamEstimator({ aggregates: { total: 'sum' }, initialPersisted: { size: 0, aggregates: { total: 0n } } });
  e.observe('a', { newContrib: { total: 5n }, at: 1 });
  e.beginReconcile(['a']);
  e.observe('a', { newContrib: { total: 8n }, at: 2 });
  const local = e.estimate();
  assert.equal(local.bufferedCount, 1);
  assert.equal(local.estimated.size, 1);
  assert.equal(local.estimated.aggregates.total, 8n);
  assert.equal(local.oldestPendingAt, 1);
  const snapshot = e.estimate({ externalDirtyCount: 2 });
  assert.equal(snapshot.unknownDirty, 1);
  assert.equal(snapshot.uncertain, true);
  assert.deepEqual(snapshot.bounds.size, { lower: 0, upper: 2 });
  e.abortReconcile();
  assert.equal(e.estimate().estimated.aggregates.total, 8n);
});

test('partial key proofs cannot certify a concurrent replacement', () => {
  const e = createRamEstimator({ aggregates: { total: 'sum' }, initialPersisted: { size: 0, aggregates: { total: 0n } } });
  e.observe('a', { newContrib: { total: 5n } });
  e.beginReconcile(['a']);
  e.observe('a', { oldContrib: { total: 5n }, newContrib: { total: 8n } });
  e.commitReconcile({ size: 1, aggregates: { total: 8n } }, { reconciledKeys: new Map() });
  assert.equal(e.estimate().uncertain, true);
  assert.equal(e.estimate().bounds.size.upper, null);
});

test('returned predictions cannot edit a persisted non-invertible aggregate', () => {
  const e = createRamEstimator({
    aggregates: { balance: 'prefix' },
    initialPersisted: { size: 1, aggregates: { balance: { sum: 4n, minPrefix: 0n } } },
  });
  const row = e.estimate();
  row.estimated.aggregates.balance.sum = 37n;
  row.persisted.aggregates.balance.sum = 52n;
  assert.equal(e.estimate().persisted.aggregates.balance.sum, 4n);
  assert.equal(e.estimate().estimated.aggregates.balance.sum, 4n);
});

test('estimates reuse the last fold only until evidence or buffer state changes', () => {
  let calls = 0;
  const sum = { ...standardMonoids.sum, combine(a, b) { calls++; return a + b; } };
  const e = createRamEstimator({ aggregates: { total: 'sum' }, monoids: { sum },
    initialPersisted: { size: 0, aggregates: { total: 0n } } });
  e.observe('one', { newContrib: { total: 1n } });
  e.estimate().estimated.aggregates.total = 0n;
  assert.equal(e.estimate().estimated.aggregates.total, 1n);
  assert.equal(calls, 1);
  assert.equal(e.estimate({ unverified: true }).uncertain, true);
  assert.equal(e.estimate().uncertain, false);
  e.observe('one', { newContrib: { total: 2n } });
  assert.equal(e.estimate().estimated.aggregates.total, 2n);
  e.reset({ size: 1, aggregates: { total: 3n } });
  assert.equal(e.estimate().estimated.aggregates.total, 3n);
});

test('warm invertible estimates replace one contribution without folding its neighbors', () => {
  let adds = 0, removals = 0;
  const sum = { ...standardMonoids.sum,
    combine(a,b) { adds++; return a + b; },
    remove(a,b) { removals++; return a - b; },
  };
  const e = createRamEstimator({ aggregates: { total: 'sum' }, monoids: { sum },
    initialPersisted: { size: 0, aggregates: { total: 0n } } });
  for (let i = 0; i < 100; i++) e.observe(String(i), { newContrib: { total: 2n }, at: i });
  assert.equal(e.estimate().estimated.aggregates.total, 200n);
  adds = 0;
  e.observe('10', { oldContrib: { total: 2n }, newContrib: { total: 8n } });
  assert.equal(e.estimate().estimated.aggregates.total, 206n);
  e.observe('12', { oldContrib: { total: 2n } });
  const row = e.estimate();
  assert.equal(row.estimated.size, 99);
  assert.equal(row.estimated.aggregates.total, 204n);
  assert.equal(row.oldestPendingAt, 0);
  assert.deepEqual({ adds, removals }, { adds: 1, removals: 2 });
  e.reset();
  assert.equal(e.estimate().estimated.aggregates.total, 0n);
});

test('explicit lanes allow a dedicated host and share only unreserved capacity', () => {
  for (const lanes of [{ bogus: 0 }, { repair: -1 }, { execution: 0.1 }, { webhook: 4, execution: 1 }, null, []])
    assert.throws(() => createHostBudget({ slots: 4, lanes }), { code: 'INVALID_CONTROLLER' });
  assert.throws(() => createHostBudget({ slots: 4, lanes: {}, repairReserve: 1 }), { code: 'INVALID_CONTROLLER' });
  for (const lane of ['repair', 'execution', 'webhook']) {
    const budget = createHostBudget({ slots: 2, lanes: { [lane]: 2 } });
    for (const other of ['repair', 'execution', 'webhook'])
      if (other !== lane) assert.equal(budget.tryAcquire(other), undefined);
    const a = budget.tryAcquire(lane), b = budget.tryAcquire(lane);
    assert.equal(budget.tryAcquire(lane), undefined);
    a(); a(); b();
    assert.equal(budget.available(lane), 2);
  }
  const lanes = { execution: 1, repair: 1, webhook: 1 };
  const pool = createHostBudget({ slots: 4, lanes });
  lanes.webhook = 0;
  const a = pool.tryAcquire('execution'), b = pool.tryAcquire('execution');
  assert.equal(pool.available('execution'), 0);
  assert.equal(pool.available('webhook'), 1);
  const c = pool.tryAcquire('repair'), d = pool.tryAcquire('webhook');
  assert.deepEqual(pool.state(), { slots: 4, execution: 2, repair: 1, webhook: 1 });
  assert.equal(pool.tryAcquire('repair'), undefined);
  c(); b(); a(); d();
  assert.equal(pool.available('webhook'), 2);
});
