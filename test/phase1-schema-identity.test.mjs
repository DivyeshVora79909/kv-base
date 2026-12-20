import test from 'node:test';
import assert from 'node:assert/strict';
import {
  createEngine,
  createMemoryStore,
  prepareCatalog,
  prepareAuthority,
  readIncomingAuthorized,
  treeAggregate,
} from '../src/index.mjs';
import { rootKey, nodeKey, occurrenceToken } from '../src/keys.mjs';

const tenant = 'T';
const put = record => ({ type: 'put', record });

function baseSchema() {
  return {
    name: 'phase1-test',
    version: '1',
    autoReverse: true,
    models: {
      Invoice: {
        access: true,
        schema: { type: 'object', properties: {}, additionalProperties: false },
        indexes: [
          {
            version: '1',
            origin: true,
            partitionFields: ['invoice'],
            orderFields: ['posted'],
            qualifier: 'tax-only',
            participants: ['Tax'],
            roles: { invoice: 'id', posted: 'integer' },
            inputs: { amount: 'integer' },
            aggregates: { total: { monoid: 'sum', input: 'amount' } },
          },
          {
            version: '1',
            origin: true,
            partitionFields: ['invoice'],
            orderFields: ['posted'],
            qualifier: 'all-charges',
            participants: ['Tax', 'Fee'],
            roles: { invoice: 'id', posted: 'integer' },
            inputs: { amount: 'integer' },
            aggregates: { total: { monoid: 'sum', input: 'amount' } },
          },
        ],
      },
      Warehouse: {
        schema: { type: 'object', properties: {}, additionalProperties: false },
        indexes: [
          {
            version: '1',
            origin: false,
            partitionFields: ['warehouse', 'product'],
            orderFields: ['at'],
            roles: { warehouse: 'id', product: 'id', at: 'integer' },
            inputs: { qty: 'integer' },
            aggregates: { balance: { monoid: 'sum', input: 'qty' } },
          },
        ],
      },
      Product: {
        schema: { type: 'object', properties: {}, additionalProperties: false },
      },
      Tax: {
        access: true,
        schema: {
          type: 'object',
          properties: { invoiceId: { type: 'string' }, posted: { type: 'string' }, amount: { type: 'string' } },
          required: ['invoiceId', 'posted', 'amount'],
          additionalProperties: false,
        },
        references: [{ slot: 'inv', field: 'invoiceId', targets: ['Invoice'], many: false, onDelete: 'reject' }],
        memberships: [
          {
            slot: 'taxOnly',
            index: ['Invoice', ['invoice'], ['posted'], 'tax-only'],
            partition: [{ field: 'invoiceId' }],
            order: [{ field: 'posted' }],
            inputs: { amount: { field: 'amount' } },
            onMissing: 'reject',
          },
          {
            slot: 'allCharges',
            index: ['Invoice', ['invoice'], ['posted'], 'all-charges'],
            partition: [{ field: 'invoiceId' }],
            order: [{ field: 'posted' }],
            inputs: { amount: { field: 'amount' } },
            onMissing: 'reject',
          },
        ],
      },
      Fee: {
        access: true,
        schema: {
          type: 'object',
          properties: { invoiceId: { type: 'string' }, posted: { type: 'string' }, amount: { type: 'string' } },
          required: ['invoiceId', 'posted', 'amount'],
          additionalProperties: false,
        },
        references: [{ slot: 'inv', field: 'invoiceId', targets: ['Invoice'], many: false, onDelete: 'reject' }],
        memberships: [
          {
            slot: 'allCharges',
            index: ['Invoice', ['invoice'], ['posted'], 'all-charges'],
            partition: [{ field: 'invoiceId' }],
            order: [{ field: 'posted' }],
            inputs: { amount: { field: 'amount' } },
            onMissing: 'reject',
          },
        ],
      },
    },
  };
}

test('Phase 1: origin vs non-origin indexes, participant restrictions and structural qualifiers', async () => {
  const catalog = prepareCatalog(baseSchema());
  const taxOnlySig = ['Invoice', ['invoice'], ['posted'], 'tax-only'];
  const allChargesSig = ['Invoice', ['invoice'], ['posted'], 'all-charges'];
  const stockSig = ['Warehouse', ['warehouse', 'product'], ['at']];

  const taxOnlyIdx = Object.values(catalog.indexes).find(i => JSON.stringify(i.signature) === JSON.stringify(taxOnlySig));
  const allChargesIdx = Object.values(catalog.indexes).find(i => JSON.stringify(i.signature) === JSON.stringify(allChargesSig));
  const stockIdx = Object.values(catalog.indexes).find(i => JSON.stringify(i.signature) === JSON.stringify(stockSig));

  assert.equal(taxOnlyIdx.origin, true);
  assert.deepEqual(taxOnlyIdx.participants, ['Tax']);
  assert.equal(allChargesIdx.origin, true);
  assert.deepEqual(allChargesIdx.participants, ['Fee', 'Tax']);
  assert.equal(stockIdx.origin, false);

  // Unauthorized participant model fails at preparation
  const bad = baseSchema();
  bad.models.Fee.memberships.push({
    slot: 'illegal',
    index: taxOnlySig,
    partition: [{ field: 'invoiceId' }],
    order: [{ field: 'posted' }],
    inputs: { amount: { field: 'amount' } },
    onMissing: 'reject',
  });
  assert.throws(() => prepareCatalog(bad), { code: 'INVALID_CATALOG' });

  // Origin: true without any id partition role fails
  const badOrigin = baseSchema();
  badOrigin.models.Invoice.indexes.push({
    version: '1',
    origin: true,
    partitionFields: ['label'],
    orderFields: ['at'],
    roles: { label: 'string', at: 'integer' },
    inputs: { v: 'integer' },
    aggregates: { s: { monoid: 'sum', input: 'v' } },
  });
  assert.throws(() => prepareCatalog(badOrigin), { code: 'INVALID_CATALOG' });

  const engine = createEngine({ store: createMemoryStore(), catalog, tenant });
  await engine.mutate([
    put({ id: 'inv1', tenant, owner: 'u1', model: 'Invoice', createdAt: '1', data: {} }),
    put({ id: 't1', tenant, owner: 'u1', model: 'Tax', createdAt: '2', data: { invoiceId: 'inv1', posted: '10', amount: '18' } }),
    put({ id: 'f1', tenant, owner: 'u1', model: 'Fee', createdAt: '3', data: { invoiceId: 'inv1', posted: '12', amount: '5' } }),
  ]);

  await engine.read(async tx => {
    const taxSummary = await treeAggregate(tx, catalog, { tenant, index: taxOnlySig, partition: ['inv1'] });
    const allSummary = await treeAggregate(tx, catalog, { tenant, index: allChargesSig, partition: ['inv1'] });
    assert.equal(taxSummary.total, 18n);
    assert.equal(allSummary.total, 23n);
  });
  await engine.check();
});

test('Phase 1: automatic referential integrity coverage uses dedicated single-dimension index and falls back safely', async () => {
  const catalog = prepareCatalog(baseSchema());
  // Tax.inv is covered by taxOnly (dedicated single-contributor id index); Fee.inv shares allCharges so it falls back to incoming/
  assert.equal(catalog.referentialCoverage.Tax.inv.mode, 'indexed');
  assert.equal(catalog.referentialCoverage.Tax.inv.slot, 'taxOnly');
  assert.equal(catalog.referentialCoverage.Fee.inv.mode, 'incoming');

  const store = createMemoryStore();
  const engine = createEngine({ store, catalog, tenant });
  await engine.mutate([
    put({ id: 'inv1', tenant, owner: 'u1', model: 'Invoice', createdAt: '1', data: {} }),
    put({ id: 't1', tenant, owner: 'u1', model: 'Tax', createdAt: '2', data: { invoiceId: 'inv1', posted: '10', amount: '18' } }),
    put({ id: 'f1', tenant, owner: 'u1', model: 'Fee', createdAt: '3', data: { invoiceId: 'inv1', posted: '12', amount: '5' } }),
  ]);

  // Only Fee writes an incoming/ key; Tax uses its root header
  const incoming = await engine.read(tx => tx.scan({ prefix: 'incoming/' }));
  assert.equal(incoming.length, 1);
  assert.equal(incoming[0].value.sourceId, 'f1');

  // Deleting inv1 fails while either f1 or t1 exists
  await assert.rejects(engine.mutate([{ type: 'delete', id: 'inv1' }]), { code: 'DELETE_RESTRICTED' });
  await engine.mutate([{ type: 'delete', id: 'f1' }]);
  await assert.rejects(engine.mutate([{ type: 'delete', id: 'inv1' }]), { code: 'DELETE_RESTRICTED' });

  // Authorized incoming read over auto-derived indexed reverse slot uses zero scans
  const policy = {
    tenant,
    principals: [
      { id: tenant, kind: 'tenant', parents: [], active: true, grants: { resources: {}, admin: false } },
      { id: 'u1', kind: 'user', parents: [tenant], active: true, grants: { resources: { Invoice: ['read'], Tax: ['read'] }, admin: true } },
    ],
  };
  const incomingTaxes = await readIncomingAuthorized(
    engine.store,
    catalog,
    { tenant, actor: 'u1' },
    { targetId: 'inv1', model: 'Tax', slot: 'inv', limit: 10 },
    { getAuthority: () => prepareAuthority(catalog, policy), maxScannedKeys: 0 },
  );
  assert.deepEqual(incomingTaxes.records.map(r => r.id), ['t1']);

  await engine.mutate([{ type: 'delete', id: 't1' }, { type: 'delete', id: 'inv1' }]);
  await engine.check();

  // Explicit reverseSlot: 'auto' rejects when no dedicated index covers the reference
  const badAuto = baseSchema();
  badAuto.models.Fee.references[0].reverseSlot = 'auto';
  assert.throws(() => prepareCatalog(badAuto), { code: 'INVALID_CATALOG' });
});

test('Phase 1: compact physical IDs shrink keys and preserve existing IDs across incremental catalog extensions', async () => {
  const def1 = baseSchema();
  const c1 = prepareCatalog(def1);
  const cPlain = prepareCatalog(def1, { compactIds: false });

  const sig = ['Invoice', ['invoice'], ['posted'], 'tax-only'];
  const kCompact = rootKey(c1, { tenant, index: sig, partition: ['inv1'] });
  const kPlain = rootKey(cPlain, { tenant, index: sig, partition: ['inv1'] });
  assert.ok(kCompact.length < kPlain.length, `expected compact key (${kCompact.length}) < plain key (${kPlain.length})`);

  const nCompact = nodeKey(c1, { tenant, index: sig, partition: ['inv1'] }, occurrenceToken({ sourceId: 't1', slot: 'taxOnly' }));
  const nPlain = nodeKey(cPlain, { tenant, index: sig, partition: ['inv1'] }, occurrenceToken({ sourceId: 't1', slot: 'taxOnly' }));
  assert.ok(nCompact.length < nPlain.length);

  // Add a model that sorts alphabetically BEFORE all existing models ("AaaExtra")
  const def2 = baseSchema();
  def2.models.AaaExtra = {
    schema: { type: 'object', properties: { at: { type: 'string' } }, required: ['at'], additionalProperties: false },
    indexes: [
      {
        version: '1',
        partitionFields: [],
        orderFields: ['at'],
        roles: { at: 'integer' },
        inputs: { one: 'integer' },
        aggregates: { count: { monoid: 'sum', input: 'one' } },
      },
    ],
    memberships: [
      {
        slot: 'm',
        index: ['AaaExtra', [], ['at']],
        partition: [],
        order: [{ field: 'at' }],
        inputs: { one: { constant: '1' } },
        onMissing: 'reject',
      },
    ],
  };

  const c2 = prepareCatalog(def2, { previous: c1 });
  assert.equal(c2.compactIds, true);
  // Every previous model and index retained its exact physical ID
  for (const [modelId, pid] of Object.entries(c1.physicalIds.models)) {
    assert.equal(c2.physicalIds.models[modelId], pid);
  }
  for (const [viewId, pid] of Object.entries(c1.physicalIds.indexes)) {
    assert.equal(c2.physicalIds.indexes[viewId], pid);
  }
  // New model and index got sequential IDs after previous max
  assert.equal(c2.physicalIds.models.AaaExtra, Math.max(...Object.values(c1.physicalIds.models)) + 1);

  // Metadata-only install works seamlessly on compactIds store
  const store = createMemoryStore();
  const e1 = createEngine({ store, catalog: c1, tenant });
  await e1.mutate([
    put({ id: 'inv1', tenant, owner: 'u1', model: 'Invoice', createdAt: '1', data: {} }),
    put({ id: 't1', tenant, owner: 'u1', model: 'Tax', createdAt: '2', data: { invoiceId: 'inv1', posted: '10', amount: '18' } }),
  ]);
  const e2 = createEngine({ store, catalog: c2, tenant });
  assert.equal(e2.planBackfill(c1).mode, 'install');
  await e2.install();
  await e2.mutate([put({ id: 'ex1', tenant, owner: 'u1', model: 'AaaExtra', createdAt: '3', data: { at: '5' } })]);
  await e2.check();
});
