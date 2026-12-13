// Real SQLite transactions, identical current and baseline input.
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { enrollment, reportCatalog, reportQueues } from '../../examples/reports.mjs';

const { createEngine, prepareCatalog, openSqliteStore, createTenantHost, createKeyring } = await import(
  process.env.KV_BASE_BENCH_MODULE ?? '../../src/index.mjs'
);
const dir = await mkdtemp(join(tmpdir(), 'kv-six-'));
const open = name => openSqliteStore(join(dir, name + '.db'));
function prepare(count) {
  const names = Array.from({ length: count }, (_, i) => 'k' + i);
  const all = Array.from({ length: 6 }, (_, i) => 'k' + i);
  return prepareCatalog({
    name: 'add-order',
    version: '1',
    models: {
      Entry: {
        schema: {
          type: 'object',
          properties: Object.fromEntries(all.map(k => [k, { type: 'string' }])),
          required: all,
          additionalProperties: false,
        },
        indexes: names.map(k => ({
          version: '1',
          partitionFields: [],
          orderFields: [k],
          roles: { [k]: 'integer' },
          inputs: { n: 'integer' },
          aggregates: { total: { monoid: 'sum', input: 'n' } },
        })),
        memberships: names.map(k => ({
          slot: k,
          index: ['Entry', [], [k]],
          partition: [],
          order: [{ field: k }],
          inputs: { n: { constant: '1' } },
          onMissing: 'reject',
        })),
      },
    },
  });
}

async function sixth() {
  const raw = open('orders'),
    fromCatalog = prepare(5),
    catalog = prepare(6),
    tenant = 't',
    size = 4096;
  try {
    const old = createEngine({ store: raw, tenant, catalog: fromCatalog });
    const rows = Array.from({ length: size }, (_, i) => ({
      type: 'put',
      record: {
        tenant,
        owner: 'u',
        model: 'Entry',
        id: 'r' + i,
        createdAt: '0',
        data: Object.fromEntries(
          Array.from({ length: 6 }, (_, k) => ['k' + k, String((i * (k * 2 + 1)) % size)]),
        ),
      },
    }));
    for (let start = 0; start < size; start += 512) await old.mutate(rows.slice(start, start + 512));
    const original = new Set(
      await raw.read(async tx => (await tx.scan({ prefix: 'node/' })).map(row => row.key)),
    );
    assert.equal(original.size, size * 5);
    let changes = 0,
      largest = 0,
      transactions = 0,
      priorNodesTouched = 0;
    const store = {
      ...raw,
      transact: (fn, options) =>
        raw.transact(async tx => {
          transactions++;
          let writes = 0;
          const touch = key => {
            if (original.has(key)) priorNodesTouched++;
            writes++;
          };
          const result = await fn({
            ...tx,
            set: (key, value) => {
              touch(key);
              return tx.set(key, value);
            },
            delete: key => {
              touch(key);
              return tx.delete(key);
            },
          });
          changes += writes;
          largest = Math.max(largest, writes);
          return result;
        }, options),
    };
    const target = createEngine({ store, tenant, catalog });
    const start = performance.now();
    const result = await target.rebuild({ fromCatalog });
    const elapsedMs = Math.round(performance.now() - start);
    if (result.mode === 'paged') assert.equal(priorNodesTouched, 0);
    const check = await target.check();
    assert.equal(check.occurrences, size * 6);
    assert.equal(check.trees, 6);
    console.log(
      JSON.stringify({
        experiment: 'sixth',
        size,
        mode: result.mode ?? 'generation',
        elapsedMs,
        transactions,
        writes: changes,
        maxWritesPerTransaction: largest,
        priorNodesTouched,
        check,
      }),
    );
  } finally {
    await raw.close();
  }
}

async function queues() {
  const store = open('tenants'),
    size = 256;
  const keyring = createKeyring({ activeKey: 'key', keys: { key: Buffer.alloc(32, 1) } });
  let configured = 0;
  const host = () =>
    createTenantHost({
      store,
      catalog: reportCatalog,
      maxIdleTenants: 8,
      configure() {
        configured++;
        return {
          keyring,
          getRestoreFence: () => 'one',
          logins: { owner: 'operator' },
          passwordPolicy: { N: 1024 },
          queues: reportQueues,
        };
      },
    });
  let service = host();
  try {
    for (let i = 0; i < size; i++) {
      const tenant = 'tenant-' + i;
      await service.create({
        ...enrollment(tenant, 'tenant benchmark passphrase'),
        sources: [
          {
            tenant,
            id: 'job',
            owner: 'operator',
            model: 'Report',
            createdAt: '0',
            data: { state: 'queued', format: 'summary', dueAt: '0', values: [1] },
          },
        ],
      });
    }
    await service.close();
    configured = 0;
    service = host();
    await service.scheduler.reconcile();
    const cold = service.cache(),
      opens = configured;
    await service.scheduler.reconcile();
    const repairs = configured - opens;
    assert.equal((await service.scheduler.summary()).groups, size);
    const jobs = await service.scheduler.dispatch({ maxJobs: 4 });
    assert.equal(jobs.length, 4);
    assert.equal((await service.scheduler.summary()).groups, size - 4);
    console.log(
      JSON.stringify({
        experiment: 'active-queues',
        size,
        cold,
        opens,
        repairs,
        dispatched: jobs.length,
        remaining: service.cache(),
      }),
    );
  } finally {
    await service.close();
    await store.close();
  }
}
try {
  await sixth();
  await queues();
} finally {
  await rm(dir, { recursive: true, force: true });
}
