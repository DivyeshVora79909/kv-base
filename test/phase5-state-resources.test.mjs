import test from 'node:test';
import assert from 'node:assert/strict';
import {
  createEngine,
  createMemoryStore,
  prepareCatalog,
  defineStateMachine,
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
