import test from 'node:test';
import assert from 'node:assert/strict';
import {
  createMemoryStore,
  prepareCatalog,
  createDerivedRuntime,
  mutate,
  standardMonoids,
} from '../src/index.mjs';
import { createMutation } from '../src/stage.mjs';

const put = record => ({ type: 'put', record });

function businessCatalog() {
  return prepareCatalog({
    name: 'phase3-biz',
    version: '1',
    models: {
      Invoice: {
        schema: {
          type: 'object',
          properties: {
            group: { type: 'string' },
            due: { type: 'string' },
            amount: { type: 'string' },
          },
          required: ['group', 'due', 'amount'],
          additionalProperties: false,
        },
        indexes: [
          {
            version: '1',
            partitionFields: ['group'],
            orderFields: ['due'],
            roles: { group: 'id', due: 'integer' },
            inputs: { amount: 'integer', due: 'integer' },
            aggregates: {
              balance: { monoid: 'sum', input: 'amount' },
              nextDue: { monoid: 'min', input: 'due' },
            },
          },
        ],
        memberships: [
          {
            slot: 'main',
            index: ['Invoice', ['group'], ['due']],
            partition: [{ field: 'group' }],
            order: [{ field: 'due' }],
            inputs: { amount: { field: 'amount' }, due: { field: 'due' } },
            onMissing: 'reject',
          },
        ],
      },
    },
  });
}

const invoiceIdx = ['Invoice', ['group'], ['due']];

test('Phase 3: rejects cyclic derived index dependencies at preparation', () => {
  const catalog = businessCatalog();
  const store = createMemoryStore();
  assert.throws(
    () =>
      createDerivedRuntime({
        store,
        catalog,
        definitions: [
          {
            id: 'a',
            source: { kind: 'derived', derivedId: 'b' },
            subscribeFields: ['total'],
            partitionFields: [],
            orderFields: ['val'],
            roles: { val: 'integer' },
            inputs: { val: 'integer' },
            aggregates: { total: { monoid: 'sum', input: 'val' } },
            project: () => null,
          },
          {
            id: 'b',
            source: { kind: 'derived', derivedId: 'a' },
            subscribeFields: ['total'],
            partitionFields: [],
            orderFields: ['val'],
            roles: { val: 'integer' },
            inputs: { val: 'integer' },
            aggregates: { total: { monoid: 'sum', input: 'val' } },
            project: () => null,
          },
        ],
      }),
    { code: 'INVALID_DERIVED' },
  );
});

test('Phase 3: bitset subscriptions skip unrelated field changes, coalesce repeated updates and preserve firstDirtyAt', async () => {
  const catalog = businessCatalog();
  const store = createMemoryStore();
  let now = 1000;
  const derived = createDerivedRuntime({
    store,
    catalog,
    clock: () => now,
    definitions: [
      {
        id: 'financial',
        consistency: 'eventual',
        source: { kind: 'index', index: invoiceIdx },
        subscribeFields: ['balance'],
        partitionFields: ['tenant'],
        orderFields: ['balance'],
        roles: { tenant: 'id', balance: 'integer' },
        inputs: { balance: 'integer' },
        aggregates: { totalBalance: { monoid: 'sum', input: 'balance' } },
        project: ({ tenant, aggregates }) => ({
          partition: [tenant],
          order: [aggregates.balance],
          inputs: { balance: aggregates.balance },
        }),
      },
      {
        id: 'scheduler',
        consistency: 'eventual',
        source: { kind: 'index', index: invoiceIdx },
        subscribeFields: ['nextDue'],
        partitionFields: [],
        orderFields: ['due'],
        roles: { due: 'integer' },
        inputs: { due: 'integer' },
        aggregates: { earliest: { monoid: 'min', input: 'due' } },
        project: ({ aggregates }) => ({
          partition: [],
          order: [aggregates.nextDue],
          inputs: { due: aggregates.nextDue },
        }),
      },
    ],
  });

  async function writeInvoice(tenant, record) {
    return derived.transactWithDerived([{ tenant, index: invoiceIdx, partition: [record.data.group] }], async tx => {
      const m = await createMutation(tx, catalog, tenant);
      await m.stage([put(record)]);
      return m.finish();
    });
  }

  // Initial insert: both balance and nextDue change -> both derived indexes marked dirty
  await writeInvoice('T1', {
    id: 'i1',
    tenant: 'T1',
    owner: 'u1',
    model: 'Invoice',
    createdAt: '1',
    data: { group: 'g1', due: '50', amount: '100' },
  });
  assert.equal((await derived.discoverDirty('financial')).length, 1);
  assert.equal((await derived.discoverDirty('scheduler')).length, 1);

  await derived.reconcileAll();
  assert.equal((await derived.readSummary('financial', ['T1'])).aggregates.totalBalance, 100n);
  assert.equal((await derived.readSummary('scheduler', [])).aggregates.earliest, 50n);

  // Now update ONLY amount (not due): financial MUST be dirty, scheduler MUST NOT be dirty!
  now = 2000;
  await writeInvoice('T1', {
    id: 'i1',
    tenant: 'T1',
    owner: 'u1',
    model: 'Invoice',
    createdAt: '1',
    data: { group: 'g1', due: '50', amount: '250' },
  });
  const finDirty1 = await derived.discoverDirty('financial');
  assert.equal(finDirty1.length, 1);
  assert.equal(finDirty1[0].firstDirtyAt, 2000);
  assert.equal((await derived.discoverDirty('scheduler')).length, 0);

  // 20 more rapid updates to same group at later times -> still 1 coalesced dirty marker with firstDirtyAt = 2000
  for (let k = 1; k <= 20; k++) {
    now = 2000 + k * 100;
    await writeInvoice('T1', {
      id: 'i1',
      tenant: 'T1',
      owner: 'u1',
      model: 'Invoice',
      createdAt: '1',
      data: { group: 'g1', due: '50', amount: String(250 + k * 10) },
    });
  }
  const finDirty2 = await derived.discoverDirty('financial');
  assert.equal(finDirty2.length, 1);
  assert.equal(finDirty2[0].firstDirtyAt, 2000);

  await derived.reconcileAll();
  assert.equal((await derived.readSummary('financial', ['T1'])).aggregates.totalBalance, 450n);
  assert.equal((await derived.discoverDirty('financial')).length, 0);
});

test('Phase 3: multi-level acyclic propagation, oldest-first partial reconciliation, deletions and transactional mode', async () => {
  const catalog = businessCatalog();
  const store = createMemoryStore();
  let now = 100;

  const derived = createDerivedRuntime({
    store,
    catalog,
    clock: () => now,
    definitions: [
      {
        id: 'tenant_totals',
        consistency: 'eventual',
        source: { kind: 'index', index: invoiceIdx },
        subscribeFields: ['balance', 'size'],
        partitionFields: ['tenant'],
        orderFields: ['balance'],
        roles: { tenant: 'id', balance: 'integer' },
        inputs: { balance: 'integer', groups: 'integer' },
        aggregates: {
          totalBalance: { monoid: 'sum', input: 'balance' },
          totalGroups: { monoid: 'sum', input: 'groups' },
        },
        project: ({ tenant, aggregates }) => ({
          partition: [tenant],
          order: [aggregates.balance],
          inputs: { balance: aggregates.balance, groups: 1n },
        }),
      },
      {
        id: 'global_totals',
        consistency: 'eventual',
        source: { kind: 'derived', derivedId: 'tenant_totals' },
        subscribeFields: ['totalBalance'],
        partitionFields: [],
        orderFields: ['totalBalance'],
        roles: { totalBalance: 'integer' },
        inputs: { totalBalance: 'integer' },
        aggregates: { grandTotal: { monoid: 'sum', input: 'totalBalance' } },
        project: ({ aggregates }) => ({
          partition: [],
          order: [aggregates.totalBalance],
          inputs: { totalBalance: aggregates.totalBalance },
        }),
      },
      {
        id: 'tx_live_sum',
        consistency: 'transactional',
        shared: true,
        source: { kind: 'index', index: invoiceIdx },
        subscribeFields: ['balance'],
        partitionFields: [],
        orderFields: ['balance'],
        roles: { balance: 'integer' },
        inputs: { balance: 'integer' },
        aggregates: { liveTotal: { monoid: 'sum', input: 'balance' } },
        project: ({ aggregates }) => ({
          partition: [],
          order: [aggregates.balance],
          inputs: { balance: aggregates.balance },
        }),
      },
    ],
  });

  const rows = [
    ['T1', 'g1', 'i1', '10', '100'],
    ['T1', 'g2', 'i2', '20', '200'],
    ['T2', 'g3', 'i3', '30', '350'],
  ];
  for (const [t, g, id, due, amount] of rows) {
    now += 50;
    await derived.transactWithDerived([{ tenant: t, index: invoiceIdx, partition: [g] }], async tx => {
      const m = await createMutation(tx, catalog, t);
      await m.stage([put({ id, tenant: t, owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: g, due, amount } })]);
      return m.finish();
    });
  }

  // Transactional derived index is ALREADY up-to-date before reconciliation
  assert.equal((await derived.readSummary('tx_live_sum')).aggregates.liveTotal, 650n);

  // Eventual level-1 has 3 dirty markers ordered oldest-first
  const dirty = await derived.discoverDirty('tenant_totals', { limit: 10 });
  assert.equal(dirty.length, 3);
  assert.ok(dirty[0].firstDirtyAt < dirty[1].firstDirtyAt && dirty[1].firstDirtyAt < dirty[2].firstDirtyAt);

  // Partial reconciliation of batch size 2 leaves 1 remaining
  const partial = await derived.reconcileBatch('tenant_totals', { limit: 2 });
  assert.equal(partial.processed, 2);
  assert.equal(partial.remaining, true);

  // Reconcile remaining + propagate to level-2 global_totals
  await derived.reconcileAll();
  assert.equal((await derived.readSummary('tenant_totals', ['T1'])).aggregates.totalBalance, 300n);
  assert.equal((await derived.readSummary('tenant_totals', ['T2'])).aggregates.totalBalance, 350n);
  assert.equal((await derived.readSummary('global_totals', [])).aggregates.grandTotal, 650n);

  // Delete source record -> source root vanishes -> derived level 1 and level 2 both update cleanly!
  await derived.transactWithDerived([{ tenant: 'T2', index: invoiceIdx, partition: ['g3'] }], async tx => {
    const m = await createMutation(tx, catalog, 'T2');
    await m.stage([{ type: 'delete', id: 'i3' }]);
    return m.finish();
  });
  assert.equal((await derived.readSummary('tx_live_sum')).aggregates.liveTotal, 300n);

  await derived.reconcileAll();
  assert.equal((await derived.readSummary('tenant_totals', ['T2'])).size, 0);
  assert.equal((await derived.readSummary('tenant_totals', ['T2'])).aggregates.totalBalance, 0n);
  assert.equal((await derived.readSummary('global_totals', [])).aggregates.grandTotal, 300n);
});
