import test from 'node:test';
import assert from 'node:assert/strict';
import {
  createEngine,
  createMemoryStore,
  prepareCatalog,
  defineStateMachine,
  createFrequencyMonoid, createStateMachineMonoid,
  treeAggregate,
} from '../src/index.mjs';

const tenant = 'T';
const put = record => ({ type: 'put', record });

test('Phase 5: single state-event resource enforces transitions, attempt cap and rolling rate limit', async () => {
  const sm = defineStateMachine({
    targetModel: 'Job',
    states: ['initiated', 'leased', 'tried', 'succeeded', 'dead'],
    initial: ['initiated'],
    allow: {
      initiated: ['leased', 'dead'],
      leased: ['tried', 'succeeded', 'dead'],
      tried: ['leased', 'succeeded', 'dead'],
      succeeded: [],
      dead: [],
    },
    attemptStates: ['tried'],
    maxAttempts: 2,
    rateLimit: { windowMs: 1000, max: 5 },
  });

  const catalog = prepareCatalog(
    {
      name: 'phase5-single',
      version: '1',
      models: {
        Job: {
          schema: { type: 'object', properties: {}, additionalProperties: false },
          indexes: sm.targetIndexes,
        },
        ...sm.models,
      },
    },
    { monoids: sm.monoids, validators: sm.validators },
  );

  const engine = createEngine({ store: createMemoryStore(), catalog, tenant });
  const ev = (id, at, state) =>
    put({ id, tenant, owner: 'u1', model: 'JobStateEvent', createdAt: at, data: { targetId: 'j1', at, state } });

  await engine.mutate([
    put({ id: 'j1', tenant, owner: 'u1', model: 'Job', createdAt: '1', data: {} }),
    ev('e1', '100', 'initiated'),
    ev('e2', '200', 'leased'),
    ev('e3', '300', 'tried'),
    ev('e4', '400', 'leased'),
    ev('e5', '500', 'tried'),
  ]);

  // 3rd attempt exceeds maxAttempts: 2 (and also rolling window of 5 within 1000ms)
  await assert.rejects(engine.mutate([ev('e6', '2000', 'leased'), ev('e7', '2100', 'tried')]), {
    code: 'VALIDATION_FAILED',
  });

  // Transitioning to succeeded at t=2000 (outside 1000ms window) succeeds
  await engine.mutate([ev('e_ok', '2000', 'succeeded')]);

  // Terminal state 'succeeded' cannot transition further
  await assert.rejects(engine.mutate([ev('e_bad', '2100', 'dead')]), { code: 'VALIDATION_FAILED' });

  await engine.read(async tx => {
    const agg = await treeAggregate(tx, catalog, { tenant, index: sm.index, partition: ['j1'] });
    const status = sm.deriveStatus(agg);
    assert.equal(status.valid, true);
    assert.equal(status.first, 'initiated');
    assert.equal(status.last, 'succeeded');
    assert.equal(status.counts.tried, 2n);
    assert.equal(status.counts.succeeded, 1n);
  });
  await engine.check();
});

test('Phase 5: per-state participant resources share one chronological state index with distinct schemas', async () => {
  const sm = defineStateMachine({
    targetModel: 'Email',
    mode: 'per-state',
    states: ['initiated', 'leased', 'succeeded', 'failed'],
    initial: ['initiated'],
    allow: {
      initiated: ['leased'],
      leased: ['succeeded', 'failed'],
      failed: ['leased'],
      succeeded: [],
    },
    stateModels: {
      leased: { properties: { workerId: { type: 'string' } }, required: ['workerId'] },
      failed: { properties: { reason: { type: 'string' } }, required: ['reason'] },
    },
  });

  const catalog = prepareCatalog(
    {
      name: 'phase5-per-state',
      version: '1',
      models: {
        Email: {
          schema: { type: 'object', properties: {}, additionalProperties: false },
          indexes: sm.targetIndexes,
        },
        ...sm.models,
      },
    },
    { monoids: sm.monoids, validators: sm.validators },
  );

  const engine = createEngine({ store: createMemoryStore(), catalog, tenant });
  await engine.mutate([
    put({ id: 'em1', tenant, owner: 'u1', model: 'Email', createdAt: '1', data: {} }),
    put({ id: 's1', tenant, owner: 'u1', model: 'Email_initiated', createdAt: '10', data: { targetId: 'em1', at: '10' } }),
    put({ id: 's2', tenant, owner: 'u1', model: 'Email_leased', createdAt: '20', data: { targetId: 'em1', at: '20', workerId: 'w1' } }),
    put({ id: 's3', tenant, owner: 'u1', model: 'Email_failed', createdAt: '30', data: { targetId: 'em1', at: '30', reason: 'timeout' } }),
    put({ id: 's4', tenant, owner: 'u1', model: 'Email_leased', createdAt: '40', data: { targetId: 'em1', at: '40', workerId: 'w2' } }),
    put({ id: 's5', tenant, owner: 'u1', model: 'Email_succeeded', createdAt: '50', data: { targetId: 'em1', at: '50' } }),
  ]);

  // Missing required per-state field rejects at schema validation
  await assert.rejects(
    engine.mutate([put({ id: 'bad', tenant, owner: 'u1', model: 'Email_leased', createdAt: '60', data: { targetId: 'em1', at: '60' } })]),
    { code: 'INVALID_RECORD' },
  );
  // Transition after succeeded rejects at monoid root validator
  await assert.rejects(
    engine.mutate([put({ id: 'bad2', tenant, owner: 'u1', model: 'Email_failed', createdAt: '60', data: { targetId: 'em1', at: '60', reason: 'late' } })]),
    { code: 'VALIDATION_FAILED' },
  );

  await engine.read(async tx => {
    const agg = await treeAggregate(tx, catalog, { tenant, index: sm.index, partition: ['em1'] });
    const status = sm.deriveStatus(agg);
    assert.equal(status.last, 'succeeded');
    assert.equal(status.counts.leased, 2n);
    assert.equal(status.counts.failed, 1n);
  });
  await engine.check();
});

test('state declarations distinguish delimiter-bearing names, edges and attempt sets', () => {
  const left = createFrequencyMonoid(['a,b', 'c']), right = createFrequencyMonoid(['a', 'b,c']);
  assert.notEqual(left.version, right.version);
  assert.equal(left.version, createFrequencyMonoid(['c','a,b']).version);
  const config = { targetModel: 'Session', states: ['start', 'a', 'b', 'a,b'], initial: ['start'], allow: { start: ['a','b'] } };
  const a = createStateMachineMonoid(config);
  const b = createStateMachineMonoid({ ...config, allow: { start: ['a,b'] } });
  assert.notEqual(a.monoid.version, b.monoid.version);
  assert.notEqual(a.validator.version, b.validator.version);
  const attempts = states => Object.values(defineStateMachine({ ...config, attemptStates: states, maxAttempts: 1 }).validators)[0];
  assert.notEqual(attempts(['a','b']).version, attempts(['a,b']).version);
});

test('state declarations reject missing attempt fields, duplicate charges and incompatible shared policies', () => {
  const cfg = { targetModel: 'Job', mode: 'per-state', states: ['ready','done'], initial: ['ready'], allow: { ready: ['done'] } };
  for (const attemptStates of [[], ['done','done']])
    assert.throws(() => defineStateMachine({ ...cfg, attemptStates, maxAttempts: 1 }), { code: 'INVALID_STATE_MACHINE' });
  for (const windowMs of [0, Number.MAX_SAFE_INTEGER + 1, '1.5'])
    assert.throws(() => defineStateMachine({ ...cfg, rateLimit: { windowMs, max: 1 } }), { code: 'INVALID_STATE_MACHINE' });
  const sm = defineStateMachine({ ...cfg, rateLimit: { windowMs: 1000, max: 1 } });
  for (const mixed of [true, false]) {
    const events = structuredClone(sm.models);
    const charges = events.Job_done.memberships;
    const slot = charges.findIndex(m => m.slot === 'stateRate');
    const binding = structuredClone(charges[slot]);
    charges[slot] = binding;
    if (mixed) binding.window.max.constant = '2';
    else delete binding.window;
    assert.throws(() => prepareCatalog({
      name: 'windows', version: '1',
      models: { Job: { schema: { type: 'object', properties: {}, additionalProperties: false }, indexes: sm.targetIndexes }, ...events },
    }, { monoids: sm.monoids, validators: sm.validators }), { code: 'INVALID_CATALOG' });
  }
});

test('automatic state validation cannot be shadowed by a registry entry', async () => {
  const input = {
    name: 'state-collision', version: '1', models: { Job: {
      schema: { type: 'object', properties: { state: { type: 'string' } }, additionalProperties: false },
      stateHistory: { states: ['ready','done'], initial: ['ready'], allow: { ready: ['done'] } },
    } },
  };
  const replacement = createFrequencyMonoid(['ready','denied']);
  for (const registry of [
    { validators: { Job_sm_valid_1: { version: '1', validate: () => true } } },
    { monoids: { Job_freq_1: replacement } },
    { monoids: { Job_sm_1: replacement } },
  ]) assert.throws(() => prepareCatalog(input, registry), { code: 'INVALID_CATALOG' });

  const matching = defineStateMachine({ targetModel: 'Job', ...input.models.Job.stateHistory });
  const { version } = matching.validators.Job_sm_valid_1;
  const catalog = prepareCatalog(input, {
    monoids: matching.monoids, validators: { Job_sm_valid_1: { version, validate: () => true } },
  });
  const engine = createEngine({ store: createMemoryStore(), catalog, tenant });
  await assert.rejects(engine.mutate([
    put({ tenant, model: 'Job', id: 'one', owner: 'u', createdAt: '1', data: { state: 'done' } }),
    put({ tenant, model: 'JobStateEvent', id: 'two', owner: 'u', createdAt: '1', data: { targetId: 'one', state: 'done', at: '1' } }),
  ]), { code: 'VALIDATION_FAILED' });
});
