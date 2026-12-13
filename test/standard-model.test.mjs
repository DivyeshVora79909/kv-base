import test from 'node:test';
import assert from 'node:assert/strict';
import {
  createEngine,
  createMemoryStore,
  defineQueue,
  defineWindow,
  prepareCatalog,
  readRoot,
} from '../src/index.mjs';
import { sourceKey } from '../src/keys.mjs';
import { reportCatalog } from '../examples/reports.mjs';

const tenant = 't';
const put = record => ({ type: 'put', record });
const charge = (id, at, amount, max = '10', owner = 'buyer') => ({
  tenant,
  model: 'Charge',
  id,
  owner,
  createdAt: String(at),
  data: { amount: String(amount), max: String(max), status: 'posted' },
});
const config = {
  model: 'Charge',
  slot: 'spent',
  aggregate: 'spent',
  partition: [{ header: 'owner' }],
  weight: { field: 'amount' },
  duration: { constant: '10' },
  max: { field: 'max' },
};
const definition = () => ({
  name: 'budget',
  version: '1',
  models: {
    Charge: {
      schema: {
        type: 'object',
        additionalProperties: false,
        required: ['amount', 'max', 'status'],
        properties: {
          amount: { type: 'string' },
          max: { type: 'string' },
          status: { enum: ['posted', 'settled'] },
        },
      },
      transitions: { field: 'status', initial: ['posted'], allow: { posted: ['settled'] } },
      ...structuredClone(defineWindow(config).declaration),
    },
  },
});
const catalog = prepareCatalog(definition());
const open = (use = catalog) => createEngine({ store: createMemoryStore(), catalog: use, tenant });

test('weighted budgets check each distinct endpoint over the final batch and roll back all partitions', async () => {
  const engine = open(),
    first = charge('a', 0, 6);
  await engine.mutate([put(first)]);
  const rejected = [
    charge('later', 100, 2),
    charge('b', 9, 3),
    charge('unrelated', 9, 4, 10, 'other'),
    charge('c', 9, 2),
  ];
  await assert.rejects(engine.mutate(rejected.map(put)), { code: 'RATE_LIMIT' });
  assert.equal((await engine.check()).sources, 1);
  await engine.mutate([charge('d', 10, 6), charge('c', 9, 2), charge('b', 9, 2)].map(put));
  assert.equal((await engine.check()).sources, 4);
  await assert.rejects(engine.mutate([put(charge('past', 8, 1))]), { code: 'INVALID_TRANSITION' });
  await assert.rejects(engine.mutate([put(charge('zero', 11, 0))]), { code: 'INVALID_RECORD' });
  for (const edit of [
    put(charge('a', 0, 5)),
    put(charge('a', 0, 6, 11)),
    put(charge('a', 0, 6, 10, 'other')),
    { type: 'delete', id: 'a' },
  ]) {
    await assert.rejects(engine.mutate([edit]), { code: 'INVALID_TRANSITION' });
  }
  await engine.mutate([put({ ...first, data: { ...first.data, status: 'settled' } })]);
  await assert.rejects(engine.mutate([put(first)]), { code: 'INVALID_TRANSITION' });
  await engine.rebuild();
  assert.equal((await engine.check()).occurrences, 4);
});

test('exact limits, equal-time admissions under distinct caps and an independent source audit', async () => {
  const engine = open(),
    at = '9007199254740993',
    amount = 9007199254740993n;
  await engine.mutate([put(charge('z', at, amount, amount))]);
  const second = charge('a', at, 1, amount + 1n);
  await engine.mutate([put(second)]);
  await assert.rejects(engine.mutate([put(charge('over', at, 1, amount + 1n))]), { code: 'RATE_LIMIT' });
  await engine.check();
  // Limits are source policy fields, so changing a limit alone leaves every AVL aggregate intact.
  await engine.transact(tx => tx.set(sourceKey(tenant, 'a'), charge('a', at, 1, amount)));
  await assert.rejects(engine.check(), { code: 'INTEGRITY' });
  await assert.rejects(engine.rebuild(), { code: 'INTEGRITY' });
  await engine.transact(tx => tx.set(sourceKey(tenant, 'a'), second));
  await engine.check();
});

test('local queue workers check their binding, stop on future jobs and roll back failed domain edits', async () => {
  const engine = open(reportCatalog),
    model = 'Report';
  const config = { model, group: 'format', states: ['queued'] },
    work = defineQueue(config);
  let now = 10;
  const data = { format: 'summary', values: [2], state: 'queued', dueAt: '11' };
  const record = { model, tenant, id: 'job', owner: 'buyer', createdAt: '1', data };
  await engine.mutate([put(record)]);
  const scope = { tenant, index: work.index, partition: ['summary', 'queued'] };
  const ready = () => engine.read(tx => readRoot(tx, reportCatalog, scope));
  const options = {
    engine,
    groups: ['summary'],
    clock: () => now,
    process: () => ({ data: { ...data, state: 'ready', total: '2' } }),
  };
  assert.throws(() => defineQueue({ ...config, states: ['ready'] }).worker(options), { code: 'INVALID_QUEUE' });
  const worker = work.worker(options);
  assert.deepEqual((await worker.drain()).outcomes, []);
  now++;
  const broken = work.worker({
    ...options,
    process: () => ({ ...options.process(), changes: [put({ ...record, id: 'second', data: {} })] }),
  });
  await assert.rejects(broken.drain(), { code: 'INVALID_RECORD' });
  assert.ok(await ready());
  await assert.rejects(worker.drain({ partition: ['another', 'queued'] }), { code: 'INVALID_QUEUE' });
  assert.deepEqual((await worker.drain()).outcomes, ['ready']);
  assert.ok(!(await ready()));
  assert.deepEqual((await worker.drain()).outcomes, []);
  assert.equal((await engine.check()).occurrences, 1);
});

test('catalog rejects incomplete charge indexes, bad state rules and unsafe HTTP exposure', () => {
  for (const edit of [
    m => {
      m.http = 'write';
    },
    m => {
      m.transitions.allow.posted = ['invented'];
    },
    m => {
      m.transitions.initial = [];
    },
    m => {
      m.memberships[0].when = { field: 'status', in: ['posted'] };
    },
    m => {
      m.memberships[0].window.duration.constant = '0';
    },
    m => {
      m.memberships[0].window.aggregate = 'missing';
    },
    m => {
      m.memberships[0].onMissing = 'skip';
    },
    m => {
      m.memberships.push({ ...m.memberships[0], slot: 'other' });
    },
  ]) {
    const raw = definition();
    edit(raw.models.Charge);
    assert.throws(() => prepareCatalog(raw), { code: 'INVALID_CATALOG' });
  }
});

test('an added rolling constraint checks historical charges before publishing the new catalog', async () => {
  const raw = definition();
  delete raw.models.Charge.indexes;
  delete raw.models.Charge.memberships;
  const previous = prepareCatalog(raw),
    store = createMemoryStore();
  const initial = createEngine({ store, tenant, catalog: previous });
  const next = createEngine({ store, tenant, catalog });
  await initial.mutate([charge('first', 1, 6), charge('second', 4, 5)].map(put));
  const before = await store.read(tx => tx.scan());
  await assert.rejects(next.rebuild({ fromCatalog: previous }), { code: 'INTEGRITY' });
  assert.deepEqual(await store.read(tx => tx.scan()), before);
  await initial.mutate([put(charge('second', 4, 4))]);
  await next.rebuild({ fromCatalog: previous });
  await assert.rejects(next.mutate([put(charge('later', 10, 1))]), { code: 'RATE_LIMIT' });
  assert.equal((await next.check()).sources, 2);
});

test('account, tenant and owner windows all constrain one transaction across credentials', async () => {
  const { chargeSharedQuota, checkSharedQuotas } = await import('../src/shared-quota.mjs');
  const store = createMemoryStore();
  const rules = ({ credentialId }) => [
    { id: credentialId, limit: 2, windowMs: 30 },
    { scope: 'tenant', limit: 2, windowMs: 20 },
    { scope: 'owner', limit: 1, windowMs: 10 },
  ];
  let sequence = 0;
  const start = (tenant, owner, credentialId, now, policy = rules) =>
    store.transact(async tx => {
      await tx.set('attempt', ++sequence);
      await chargeSharedQuota(
        tx,
        policy,
        { tenant, owner, data: { provider: 'mail', credentialId } },
        String(sequence),
        now,
      );
    });
  const rejected = async (args, retryMs) => {
    const before = await store.read(tx => tx.scan());
    await assert.rejects(start(...args), { code: 'RATE_LIMIT', retryMs });
    assert.deepEqual(await store.read(tx => tx.scan()), before);
  };
  await start('a', 'u', 'provider1', 1);
  await rejected(['a', 'u', 'provider2', 1], 10);
  await start('a', 'v', 'provider2', 1);
  await rejected(['a', 'w', 'provider3', 1], 20);
  await start('b', 'u', 'provider1', 1);
  await rejected(['c', 'u', 'provider1', 1], 30);
  await start('a', 'u', 'provider2', 21);
  await start('c', 'u', 'provider1', 31);
  await assert.rejects(
    start('a', 'u', 'p', 40, () => [
      ...rules({ credentialId: 'p' }),
      { scope: 'tenant', limit: 4, windowMs: 30 },
    ]),
    { code: 'INVALID_QUOTA' },
  );
  assert.equal((await checkSharedQuotas(store)).occurrences, 15);
});
