import test from 'node:test';
import assert from 'node:assert/strict';
import { createEngine, createHostBudget, createMemoryStore, createReactiveTriggers, createRootScheduler, defineQueue, prepareCatalog } from '../src/index.mjs';

async function queues(rows) {
  const queue = defineQueue({ model: 'Task', group: 'group', states: ['pending'] });
  const required = ['group', 'state', 'dueAt'];
  const schema = {
    type: 'object', additionalProperties: false, required,
    properties: Object.fromEntries(required.map(key => [key, { type: 'string' }])),
  };
  const catalog = prepareCatalog({
    name: 'admission', version: '1', models: { Task: { schema, ...queue.declaration } },
  });
  const store = createMemoryStore(), tenant = 'one', engine = createEngine({ store, catalog, tenant });
  await engine.mutate(rows.map(([id, group, dueAt = '1']) => ({
    type: 'put',
    record: { id, owner: 'u', tenant, model: 'Task', createdAt: '0', data: { group, state: 'pending', dueAt } },
  })));
  return { queue, engine };
}

test('uneven workers receive disjoint initial rank windows', async t => {
  const { queue, engine } = await queues(['a', 'b', 'c', 'd', 'e'].map(id => [id, 'group']));
  const ranges = [];
  const subscriptions = queue.subscriptions(engine, ['group'], async ({ offset, maxJobs }) => {
    ranges.push([offset, offset + maxJobs]);
    return { outcomes: [true] };
  });
  const scheduler = createRootScheduler({ clock: () => 5, subscriptions, maxWorkersPerGroup: 3, concurrency: 3 });
  t.after(scheduler.stop);
  await scheduler.dispatch({ maxJobs: 5 });
  assert.deepEqual(ranges, [[0, 2], [2, 4], [4, 5]]);
});

test('a blocked priority group gives the worker slot to eligible work', async t => {
  const { queue, engine } = await queues([['a', 'high'], ['b', 'low']]);
  const calls = [];
  let now = 100, cpuAvailable = 0.3, reads = 0;
  const worker = queue.worker({
    engine, groups: ['high', 'low'], clock: () => now,
    process: record => ({ data: { ...record.data, state: 'done' }, outcome: record.id }),
  });
  const subscriptions = worker.subscriptions().map(entry => entry.resource === 'high'
    ? { ...entry, priority: -10, admitWhen: { cpuAvailable: { gte: 0.7 }, now: { gte: 101 } } }
    : entry);
  const scheduler = createRootScheduler({
    subscriptions, clock: () => now, concurrency: 1, retryMs: 10,
    admitWhen: { memoryAvailable: { gte: 0.25 } },
    sampleSystem: () => { reads++; return { cpuAvailable, memoryAvailable: 0.5 }; },
    executionController: { targetWorkers: x => { calls.push(x); return { admit: 1 }; } },
  });
  t.after(scheduler.stop);
  const work = async () => (await scheduler.dispatch({ maxJobs: 1 })).flatMap(x => x.result.outcomes);
  assert.deepEqual(await work(), ['b']);
  assert.equal(reads, 1);
  assert.equal(calls[0].backlog, 1);
  now = 111;
  assert.deepEqual(await work(), []);
  cpuAvailable = 0.7;
  now = 122;
  assert.deepEqual(await work(), ['a']);
  assert.equal(reads, 3);
  await engine.check();
});

test('host and queue requirements intersect and missing or invalid evidence fails closed', async t => {
  const { queue, engine } = await queues([['a', 'high']]);
  const calls = [];
  let now = 5, sample;
  const subscriptions = queue.subscriptions(engine, ['high'], async () => { calls.push(now); return { outcomes: [1] }; })
    .map(entry => ({ ...entry, admitWhen: { memoryAvailable: { gt: 0.2 } } }));
  const scheduler = createRootScheduler({
    subscriptions, clock: () => now, retryMs: 5, concurrency: 1,
    admitWhen: { cpuAvailable: { gte: 0.5 } }, sampleSystem: () => sample,
  });
  t.after(scheduler.stop);
  for (const sys of [{}, { cpuAvailable: 0.4, memoryAvailable: 1 }, { cpuAvailable: 0.9 },
    { cpuAvailable: 0.9, memoryAvailable: NaN }, { cpuAvailable: 0.9, memoryAvailable: 2 },
    { cpuAvailable: 0.9, memoryAvailable: 0.2 }]) {
    sample = sys;
    assert.deepEqual(await scheduler.dispatch(), []);
    now += 10;
  }
  assert.deepEqual(calls, []);
  sample = { cpuAvailable: 0.5, memoryAvailable: 0.21 };
  await scheduler.dispatch();
  assert.deepEqual(calls, [now]);
});

test('invalid admission declarations fail before registration', async () => {
  const { queue, engine } = await queues([['a', 'group']]);
  const entries = queue.subscriptions(engine, ['group'], () => {});
  for (const admitWhen of [{ wrong: 1 }, { cpuAvailable: { gte: 1.2 } }, { memoryAvailable: { less: 0.2 } },
    { now: { gt: 0.5 } }, { cpuAvailable: {} }, { cpuAvailable: { eq: NaN } }]) {
    assert.throws(() => createRootScheduler({ admitWhen }), { code: 'INVALID_SCHEDULE' });
    assert.throws(() => createRootScheduler({ subscriptions: [{ ...entries[0], admitWhen }] }), { code: 'INVALID_SCHEDULE' });
  }
});

test('bounded inspection defers a full page of blocked heads and reaches later work', async t => {
  const groups = Array.from({ length: 70 }, (_, i) => 'high-' + i).concat('low');
  const { queue, engine } = await queues(groups.map(group => [group, group]));
  const calls = [];
  const subscriptions = queue.subscriptions(engine, groups, async ({ partition }) => {
    calls.push(partition[0]);
    return { outcomes: [true] };
  }).map(entry => entry.resource === 'low' ? entry :
    { ...entry, priority: -1, admitWhen: { cpuAvailable: { gte: 0.7 } } });
  const scheduler = createRootScheduler({
    subscriptions, clock: () => 1, concurrency: 1, retryMs: 100,
    sampleSystem: () => ({ cpuAvailable: 0.4 }),
  });
  t.after(scheduler.stop);
  assert.deepEqual(await scheduler.dispatch(), []);
  await scheduler.dispatch();
  assert.deepEqual(calls, ['low']);
});

test('each admission uses a single system snapshot for all gates and the controller', async t => {
  const { queue, engine } = await queues([['x', 'a'], ['y', 'b']]);
  let reads = 0;
  const subscriptions = queue.subscriptions(engine, ['a', 'b'], () => ({ outcomes: [true] }))
    .map(entry => ({ ...entry, admitWhen: { cpuAvailable: { gte: 0.5 } } }));
  const scheduler = createRootScheduler({
    subscriptions, clock: () => 1, concurrency: 2, admitWhen: { cpuAvailable: { gte: 0.5 } },
    sampleSystem: () => ({ get cpuAvailable() { return ++reads === 1 ? 1 : 0; } }),
    executionController: { targetWorkers: x => ({ admit: x.cpuAvailable ? 2 : 0 }) },
  });
  t.after(scheduler.stop);
  assert.equal((await scheduler.dispatch()).length, 2);
  assert.equal(reads, 1);
});

test('overlapping dispatches skip in-flight ranks and release the remaining slots to other queues', { timeout: 5000 }, async t => {
  const { queue, engine } = await queues([['a', 'high'], ['b', 'high'], ['c', 'low']]);
  const calls = [], started = Promise.withResolvers(), release = Promise.withResolvers();
  const subscriptions = queue.subscriptions(engine, ['high', 'low'], async ({ partition, offset, maxJobs }) => {
    calls.push([partition[0], offset, maxJobs]);
    if (calls.length === 1) {
      started.resolve();
      await release.promise;
    }
    return { outcomes: [1] };
  }).map(e => ({ ...e, priority: e.resource === 'high' ? -1 : 0 }));
  const scheduler = createRootScheduler({
    subscriptions, clock: () => 2, maxWorkersPerGroup: 3, concurrency: 3, jobsPerWorker: 1,
  });
  t.after(scheduler.stop);
  const first = scheduler.dispatch({ maxJobs: 1 });
  try {
    await started.promise;
    await scheduler.dispatch({ maxJobs: 3 });
    assert.deepEqual(calls, [['high', 0, 1], ['high', 1, 1], ['low', 0, 1]]);
  } finally {
    release.resolve();
    await first;
  }
});

test('future ranks in a busy group cannot hide another eligible queue', { timeout: 5000 }, async t => {
  const { queue, engine } = await queues([['a', 'high'], ['b', 'high', '10'], ['c', 'low']]);
  const calls = [], started = Promise.withResolvers(), release = Promise.withResolvers();
  let now = 1;
  const subscriptions = queue.subscriptions(engine, ['high', 'low'], async ({ partition, offset, maxJobs }) => {
    calls.push([partition[0], offset, maxJobs]);
    if (calls.length === 1) {
      started.resolve();
      await release.promise;
    }
    return { outcomes: [1] };
  }).map(e => ({ ...e, priority: e.resource === 'high' ? -1 : 0 }));
  const scheduler = createRootScheduler({
    subscriptions, clock: () => now, maxWorkersPerGroup: 2, concurrency: 2, jobsPerWorker: 1,
  });
  t.after(scheduler.stop);
  const first = scheduler.dispatch({ maxJobs: 1 });
  try {
    await started.promise;
    await scheduler.dispatch({ maxJobs: 2 });
    assert.deepEqual(calls, [['high', 0, 1], ['low', 0, 1]]);
    now = 10;
    await scheduler.dispatch({ maxJobs: 2 });
    assert.deepEqual(calls[2], ['high', 1, 1]);
  } finally {
    release.resolve();
    await first;
  }
});

test('invalid controller decisions cannot bypass worker limits', async t => {
  const { queue, engine } = await queues([['a', 'a'], ['b', 'b']]);
  const calls = [];
  const subscriptions = queue.subscriptions(engine, ['a', 'b'], () => { calls.push(1); });
  let admit;
  const scheduler = createRootScheduler({
    subscriptions, clock: () => 1, concurrency: 2,
    executionController: { targetWorkers: () => ({ admit }) },
  });
  t.after(scheduler.stop);
  for (const value of [1.5, -1, NaN, '2', undefined]) {
    admit = value;
    await assert.rejects(scheduler.dispatch(), { code: 'INVALID_SCHEDULE' });
  }
  assert.deepEqual(calls, []);
});

test('advisory callbacks can await their own scheduler without blocking workers', { timeout: 5000 }, async t => {
  const { queue, engine } = await queues([['a', 'mail']]);
  const started = Promise.withResolvers();
  const subscriptions = queue.subscriptions(engine, ['mail'], async () => {
    started.resolve('running');
    return { outcomes: [1] };
  });
  let seen, expired;
  // Release a broken implementation as well so its shutdown can complete.
  const timeout = new Promise(resolve => { expired = setTimeout(() => resolve('blocked'), 1500); });
  t.after(() => clearTimeout(expired));
  const scheduler = createRootScheduler({
    subscriptions, clock: () => 5,
    reactiveTriggers: {
      async evaluate(metrics) {
        const observed = await Promise.race([
          Promise.all([started.promise, scheduler.summary('mail')]).then(([status, summary]) => [status, summary.count]),
          timeout,
        ]);
        seen = { observed, pending: metrics.pending };
      },
    },
  });
  t.after(scheduler.stop);
  await scheduler.dispatch({ maxJobs: 1 });
  assert.deepEqual(seen, { observed: ['running', 1n], pending: 1 });
});

test('a slow automatic observer cannot consume the next worker slot', { timeout: 5000 }, async t => {
  const { queue, engine } = await queues([['a', 'mail'], ['b', 'mail'], ['c', 'mail']]);
  const done = Promise.withResolvers(), release = Promise.withResolvers();
  let fired = 0, processed = 0;
  const worker = queue.worker({
    engine, groups: ['mail'], clock: () => 10,
    process: record => {
      if (++processed === 3) done.resolve('drained');
      return { data: { ...record.data, state: 'done' } };
    },
  });
  const scheduler = createRootScheduler({
    clock: () => 10, concurrency: 1, retryMs: 10, subscriptions: worker.subscriptions(),
    reactiveTriggers: { async evaluate() { fired++; await release.promise; } },
  });
  let timer;
  try {
    scheduler.start({ maxJobs: 1, reconcileMs: 1000 });
    const timeout = new Promise(resolve => { timer = setTimeout(() => resolve('blocked'), 1500); });
    assert.equal(await Promise.race([done.promise, timeout]), 'drained');
    assert.equal(fired, 1);
  } finally {
    release.resolve();
    clearTimeout(timer);
    await scheduler.stop();
  }
  await engine.check();
});

test('integrated triggers use the exact admission clock and host readings once', async t => {
  const { queue, engine } = await queues([['a', 'mail']]);
  const subscriptions = queue.subscriptions(engine, ['mail'], async () => ({ outcomes: [1] }));
  const now = (2n ** 54n) + 1n;
  let samples = 0, fired = 0, observed;
  const sampleSystem = () => { samples++; return { cpuAvailable: 0.8 }; };
  const scheduler = createRootScheduler({
    subscriptions, clock: () => now,
    sampleSystem, admitWhen: { cpuAvailable: { gte: 0.7 } },
    reactiveTriggers: createReactiveTriggers({
      sampleSystem, clock: () => 10,
      triggers: [{
        when: { cpuAvailable: { gte: 0.8 }, now: { eq: now } },
        handler({ context }) { observed = context.now; fired++; },
      }],
    }),
  });
  t.after(scheduler.stop);
  await scheduler.dispatch();
  assert.deepEqual({ samples, fired, observed }, { samples: 1, fired: 1, observed: now });
});

test('webhook capacity stays available behind higher-ranked jobs and parallel waves', async t => {
  const { queue, engine } = await queues([['a','a'], ['aa','a'], ['b','b'], ['c','c'], ['cc','c']]);
  const calls = [];
  const hostBudget = createHostBudget({ slots: 3, lanes: { webhook: 1, execution: 1, repair: 1 } });
  const subscriptions = queue.subscriptions(engine, ['a', 'b', 'c'], async ({ partition }) => {
    calls.push([partition[0], hostBudget.state()]);
    return { outcomes: [1] };
  }).map(e => ({ ...e, priority: e.resource.charCodeAt(0), lane: e.resource === 'c' ? 'webhook' : 'execution' }));
  assert.throws(() => createRootScheduler({ subscriptions: [{ ...subscriptions[0], lane: 'repair' }] }),
    { code: 'INVALID_SCHEDULE' });
  const scheduler = createRootScheduler({
    clock: () => 1, subscriptions, hostBudget, maxWorkersPerGroup: 2, concurrency: 2, jobsPerWorker: 1,
  });
  t.after(scheduler.stop);
  await scheduler.dispatch({ maxJobs: 2 });
  assert.deepEqual(calls.map(([name]) => name), ['a', 'c']);
  for (const [, state] of calls) assert.deepEqual(state, { slots: 3, repair: 0, execution: 1, webhook: 1 });
  const hold = hostBudget.tryAcquire('execution');
  calls.length = 0;
  await scheduler.dispatch({ maxJobs: 2 });
  assert.deepEqual(calls.map(([name]) => name), ['c']);
  hold();
  assert.deepEqual(hostBudget.state(), { slots: 3, repair: 0, execution: 0, webhook: 0 });
});

test('a dedicated webhook host skips unrelated priority heads within the bounded page', async t => {
  const { queue, engine } = await queues([['a','a'], ['b','b'], ['c','c']]);
  const calls = [];
  const hostBudget = createHostBudget({ slots: 1, lanes: { webhook: 1 } });
  const subscriptions = queue.subscriptions(engine, ['a', 'b', 'c'], async ({ partition }) => {
    calls.push(partition[0]);
    return { outcomes: [true] };
  }).map(e => ({ ...e, priority: e.resource.charCodeAt(0), lane: e.resource === 'c' ? 'webhook' : 'execution' }));
  const scheduler = createRootScheduler({
    clock: () => 1, subscriptions, hostBudget, concurrency: 1, reconcileBatchSize: 1,
  });
  t.after(scheduler.stop);
  for (let i = 0; i < 2 && !calls.length; i++) await scheduler.dispatch();
  assert.deepEqual(calls, ['c']);
});

test('dedicated hosts do not subscribe to disabled roots or scan for impossible work', async t => {
  const { queue, engine } = await queues([['a','high'], ['b','low']]);
  let watches = 0, reads = 0, scans = 0;
  const tracked = {
    ...engine,
    read: fn => { reads++; return engine.read(fn); },
    subscribeIndex(...args) { watches++; return engine.subscribeIndex(...args); },
  };
  const subscriptions = queue.subscriptions(tracked, ['high','low'], async () => ({ outcomes: [] }))
    .map(entry => ({ ...entry, lane: entry.resource === 'high' ? 'execution' : 'webhook' }));
  const repair = createRootScheduler({
    subscriptions, hostBudget: createHostBudget({ slots: 3, lanes: { repair: 3 } }),
    discover() { scans++; return []; },
  });
  t.after(repair.stop);
  await repair.reconcile();
  assert.deepEqual({ watches, reads, scans }, { watches: 0, reads: 0, scans: 0 });
  const hooks = createRootScheduler({ subscriptions, hostBudget: createHostBudget({ slots: 1, lanes: { webhook: 1 } }) });
  t.after(hooks.stop);
  assert.deepEqual(await hooks.reconcile(), { roots: 1, failed: 0 });
  assert.equal((await hooks.summary('high')).count, 0n);
  assert.equal((await hooks.summary('low')).count, 1n);
  assert.equal(watches, 1);
});
