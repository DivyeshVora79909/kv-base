import test from 'node:test';
import assert from 'node:assert/strict';
import { createEngine, createMemoryStore, indexId, prepareCatalog } from '../src/index.mjs';
import { indexNodesPrefix, indexRootsPrefix, sourceKey } from '../src/keys.mjs';
import { entry, tenant, catalog, index } from './helpers/bulk-entries.mjs';
import { added, extended } from './helpers/ordering-extension.mjs';
import { referencePathDefinition, referencePathRecords, invoiceIndex } from '../examples/reference-path.mjs';
import { causalDefinition, causalCalculations, causalDiamond } from '../examples/causal.mjs';

const put = record => ({ type: 'put', record });
async function fixture() {
  const store = createMemoryStore();
  const open = (catalog, scope = tenant) => createEngine({ store, catalog, tenant: scope });
  const old = open(catalog),
    next = open(extended);
  const rows = Array.from({ length: 37 }, (_, i) => entry(i, i < 20 ? 'a' : 'g' + i, i % 6));
  await old.mutate(rows.map(put));
  const snapshot = () => store.read(tx => tx.scan());
  return { store, open, old, next, rows, snapshot };
}

test('paged validation rejects a damaged non-root node, removes only new keys and permits retry', async () => {
  const { store, next, snapshot, old } = await fixture(),
    before = await snapshot();
  const prefix = indexNodesPrefix(extended, tenant, indexId(added));
  await assert.rejects(
    next.rebuild({
      fromCatalog: catalog,
      batchSize: 4,
      onProgress: async p => {
        if (p.sources !== 37) return;
        await store.transact(async tx => {
          const { key, value } = (await tx.scan({ prefix })).find(row => row.value.size === 1);
          value.aggregates.running = 0n;
          await tx.set(key, value);
        });
      },
    }),
    { code: 'INTEGRITY' },
  );
  assert.deepEqual(await snapshot(), before);
  await old.check();
  const result = await next.rebuild({ fromCatalog: catalog, batchSize: 5 });
  assert.deepEqual(result.publicationCheck, { sources: 37, trees: 18, occurrences: 37 });
  assert.equal((await next.check()).occurrences, 111);
});

test('an operator can cancel a stalled build without letting its old owner resume, even with another tenant writing', async () => {
  const { store, old, next, open } = await fixture();
  const entered = Promise.withResolvers(),
    release = Promise.withResolvers();
  const pending = next.rebuild({
    fromCatalog: catalog,
    batchSize: 2,
    onProgress: async () => {
      entered.resolve();
      await release.promise;
    },
  });
  await entered.promise;
  try {
    await open(catalog, 'unrelated').mutate([put({ ...entry(99), tenant: 'unrelated' })]);
    await assert.rejects(old.install(), { code: 'CATALOG_MISMATCH' });
    await assert.rejects(next.install(), { code: 'CATALOG_MISMATCH' });
    assert.deepEqual(await next.rebuild({ fromCatalog: catalog, recovery: 'cancel' }), { cancelled: true });
    await old.mutate([put(entry(200))]);
  } finally {
    release.resolve();
  }
  await assert.rejects(pending, { code: 'BACKFILL_FENCED' });
  assert.ok(await store.read(tx => tx.get(sourceKey('unrelated', '99'))));
  assert.equal((await old.check()).sources, 38);
  await assert.rejects(next.rebuild({ fromCatalog: catalog, recovery: 'resume' }), { code: 'NO_BACKFILL' });
});

test('adding a slot on an existing contributor replaces only that index and preserves unrelated root revisions', async () => {
  const { store, next, open } = await fixture();
  await next.rebuild({ fromCatalog: catalog, batchSize: 8 });
  const definition = structuredClone(extended.definition),
    model = definition.models.Entry;
  model.memberships.push({ ...model.memberships[0], slot: 'extra' });
  const target = open(prepareCatalog(definition));
  const prefix = indexRootsPrefix(extended, tenant, indexId(added));
  const independent = () => store.read(tx => tx.scan({ prefix }));
  const before = await independent();
  assert.equal(before.length, 18);
  assert.deepEqual(target.planBackfill(extended), { mode: 'atomic', indexes: [index] });
  const result = await target.rebuild({ fromCatalog: extended });
  assert.equal(result.publicationCheck.occurrences, 111);
  assert.deepEqual(await independent(), before);
  assert.equal((await target.check()).occurrences, 148);
});

test('a new path index follows parents on different source pages and tracks their next change', async () => {
  const definition = structuredClone(referencePathDefinition);
  delete definition.models.Tax.memberships;
  delete definition.models.Invoice.indexes;
  const previous = prepareCatalog(definition),
    target = prepareCatalog(referencePathDefinition);
  const store = createMemoryStore(),
    tenant = 'tenant';
  const open = catalog => createEngine({ store, catalog, tenant });
  const records = referencePathRecords();
  await open(previous).mutate(records.map(put));
  const next = open(target);
  await next.rebuild({ fromCatalog: previous, batchSize: 1 });
  assert.equal(
    (await next.window({ index: invoiceIndex, partition: ['A'], limit: 1 })).occurrences[0].sourceId,
    'tax',
  );
  records[2].data.invoice = 'B';
  await next.mutate([put(records[2])]);
  assert.equal(
    (await next.window({ index: invoiceIndex, partition: ['B'], limit: 1 })).occurrences[0].sourceId,
    'tax',
  );
  await next.check();
});

test('changed ranges with existing calculations retain full replay and source agreement', async () => {
  const previous = prepareCatalog(causalDefinition, { calculations: causalCalculations() });
  const declaration = structuredClone(causalDefinition);
  declaration.models.fact.indexes[0].aggregates.extra = { monoid: 'sum', input: 'amount' };
  const target = prepareCatalog(declaration, { calculations: causalCalculations() });
  const records = causalDiamond(),
    store = createMemoryStore();
  const open = catalog => createEngine({ store, catalog, tenant: records[0].tenant });
  await open(previous).mutate(records.map(put));
  const next = open(target);
  assert.equal(next.planBackfill(previous).mode, 'generation');
  const result = await next.rebuild({ fromCatalog: previous });
  assert.equal(result.mode, 'generation');
  assert.equal(result.generation, 1);
  await next.check();
});

test('metadata-only extension never enumerates sources or changes a storage generation', async () => {
  const { store } = await fixture(),
    definition = structuredClone(catalog.definition);
  const model = structuredClone(definition.models.Entry);
  for (const binding of model.memberships) binding.index[0] = 'Addition';
  definition.models.Addition = model;
  const target = createEngine({
    store,
    tenant,
    catalog: prepareCatalog(definition),
    limits: { maxSources: 0 },
  });
  assert.deepEqual(target.planBackfill(catalog), { mode: 'install', indexes: [] });
  const result = await target.rebuild({ fromCatalog: catalog });
  assert.equal(result.mode, 'install');
  assert.equal((await target.check()).sources, 37);
});

test('a pre-existing key is never assumed to belong to an unstarted or cancelled build', async () => {
  const { next, store, snapshot } = await fixture();
  const key = indexNodesPrefix(extended, tenant, indexId(added)) + 'orphan';
  await store.transact(tx => tx.set(key, 'unexpected'));
  const before = await snapshot();
  await assert.rejects(next.rebuild({ fromCatalog: catalog }), { code: 'INTEGRITY' });
  await assert.rejects(next.rebuild({ fromCatalog: catalog, recovery: 'cancel' }), { code: 'NO_BACKFILL' });
  assert.deepEqual(await snapshot(), before);
});
