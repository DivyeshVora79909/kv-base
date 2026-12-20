import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  openSqliteStore,
  prepareCatalog,
  createEngine,
  createDerivedRuntime,
  createRamEstimator,
  standardMonoids,
} from '../../src/index.mjs';
import { allRootsPrefix, allNodesPrefix } from '../../src/keys.mjs';

const count = Number(process.env.KV_BASE_BENCH_N ?? 2000);
const put = record => ({ type: 'put', record });

function makeDef(packed) {
  return {
    name: packed ? 'bench-packed' : 'bench-unpacked',
    version: '1',
    models: {
      Invoice: {
        schema: { type: 'object', properties: {}, additionalProperties: false },
        indexes: [
          {
            partitionFields: ['invoice'],
            roles: { invoice: 'id' },
            ...(packed ? { packed: true } : {}),
            orderings: [
              {
                version: '1',
                orderFields: ['createdAt'],
                roles: { createdAt: 'integer' },
                inputs: { one: 'integer' },
                aggregates: { count: { monoid: 'sum', input: 'one' } },
              },
              {
                version: '1',
                orderFields: ['effectiveAt'],
                roles: { effectiveAt: 'integer' },
                inputs: { amount: 'integer' },
                aggregates: { balance: { monoid: 'sum', input: 'amount' } },
              },
            ],
          },
        ],
      },
      Line: {
        schema: {
          type: 'object',
          properties: { invoiceId: { type: 'string' }, effectiveAt: { type: 'string' }, amount: { type: 'string' } },
          required: ['invoiceId', 'effectiveAt', 'amount'],
          additionalProperties: false,
        },
        memberships: [
          {
            declaringModel: 'Invoice',
            partitionFields: ['invoice'],
            partition: [{ field: 'invoiceId' }],
            onMissing: 'reject',
            orderings: [
              { slot: 'c', orderFields: ['createdAt'], order: [{ header: 'createdAt' }], inputs: { one: { constant: '1' } } },
              { slot: 'e', orderFields: ['effectiveAt'], order: [{ field: 'effectiveAt' }], inputs: { amount: { field: 'amount' } } },
            ],
          },
        ],
      },
    },
  };
}

async function runPackedComparison(packed, compactIds) {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-bench-v2-'));
  const store = openSqliteStore(join(dir, 'bench.sqlite'));
  const catalog = prepareCatalog(makeDef(packed), { compactIds });
  const tenant = 'T';
  const engine = createEngine({ store, catalog, tenant });
  const records = [put({ id: 'inv1', tenant, owner: 'u1', model: 'Invoice', createdAt: '0', data: {} })];
  for (let i = 1; i <= count; i++) {
    records.push(
      put({
        id: `l${i}`,
        tenant,
        owner: 'u1',
        model: 'Line',
        createdAt: String(i),
        data: { invoiceId: 'inv1', effectiveAt: String((i * 7919) % count), amount: String((i % 20) - 5) },
      }),
    );
  }
  const t0 = performance.now();
  await engine.mutate(records);
  const insertMs = performance.now() - t0;

  const stats = await engine.read(async tx => {
    const roots = await tx.scan({ prefix: allRootsPrefix(catalog, tenant) });
    const nodes = await tx.scan({ prefix: allNodesPrefix(catalog, tenant) });
    const keyBytes = [...roots, ...nodes].reduce((n, r) => n + Buffer.byteLength(r.key), 0);
    return { roots: roots.length, nodes: nodes.length, keyBytes };
  });

  await store.close();
  rmSync(dir, { recursive: true, force: true });
  return { packed, compactIds, records: count, insertMs: Math.round(insertMs * 10) / 10, ...stats };
}

async function runDerivedCoalescing() {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-bench-d-'));
  const store = openSqliteStore(join(dir, 'derived.sqlite'));
  const catalog = prepareCatalog(makeDef(false));
  const tenant = 'T';
  const effIdx = ['Invoice', ['invoice'], ['effectiveAt']];
  const estimator = createRamEstimator({ aggregates: { grand: 'sum' }, monoids: standardMonoids });
  const derived = createDerivedRuntime({
    store,
    catalog,
    onChange: items => {
      for (const item of items) {
        estimator.observe(item.srcKey, {
          oldContrib: item.beforeHeader ? { grand: item.beforeHeader.aggregates.balance } : null,
          newContrib: item.afterHeader ? { grand: item.afterHeader.aggregates.balance } : null,
        });
      }
    },
    definitions: [
      {
        id: 'totals',
        consistency: 'eventual',
        source: { kind: 'index', index: effIdx },
        subscribeFields: ['balance'],
        partitionFields: [],
        orderFields: ['balance'],
        roles: { balance: 'integer' },
        inputs: { balance: 'integer' },
        aggregates: { grand: { monoid: 'sum', input: 'balance' } },
        project: ({ aggregates }) => ({ partition: [], order: [aggregates.balance], inputs: { balance: aggregates.balance } }),
      },
    ],
  });
  const engine = createEngine({ store, catalog, tenant, derived });
  const groups = 20;
  const writesPerGroup = 10;
  const t0 = performance.now();
  for (let g = 0; g < groups; g++) {
    await engine.mutate([put({ id: `inv${g}`, tenant, owner: 'u1', model: 'Invoice', createdAt: '0', data: {} })]);
  }
  for (let w = 0; w < writesPerGroup; w++) {
    for (let g = 0; g < groups; g++) {
      await engine.mutate([
        put({
          id: `l_${g}_${w}`,
          tenant,
          owner: 'u1',
          model: 'Line',
          createdAt: String(w + 1),
          data: { invoiceId: `inv${g}`, effectiveAt: String(w + 1), amount: '10' },
        }),
      ]);
    }
  }
  const writeMs = performance.now() - t0;
  const dirtyBefore = (await derived.discoverDirty('totals', { limit: 1000 })).length;
  const ramEst = estimator.estimate().estimated.aggregates.grand;
  const t1 = performance.now();
  const rec = await derived.reconcileAll();
  const reconcileMs = performance.now() - t1;
  const finalTotal = (await derived.readSummary('totals')).aggregates.grand;

  await store.close();
  rmSync(dir, { recursive: true, force: true });
  return {
    totalSourceWrites: groups * writesPerGroup,
    distinctPartitions: groups,
    coalescedDirtyMarkers: dirtyBefore,
    ramEstimatedTotal: ramEst.toString(),
    reconciledTotal: finalTotal.toString(),
    reconciledItems: rec.processed,
    writeMs: Math.round(writeMs * 10) / 10,
    reconcileMs: Math.round(reconcileMs * 10) / 10,
  };
}

const results = {
  unpackedPlain: await runPackedComparison(false, false),
  unpackedCompact: await runPackedComparison(false, true),
  packedCompact: await runPackedComparison(true, true),
  derivedCoalescing: await runDerivedCoalescing(),
};
console.log(JSON.stringify(results, null, 2));
