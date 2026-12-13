import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  prepareCatalog,
  createEngine,
  createKeyring,
  createTenantHost,
  openSqliteStore,
} from '../src/index.mjs';
import { reportCatalog, reportQueues, enrollment } from '../examples/reports.mjs';

async function fixture(t) {
  const directory = await mkdtemp(join(tmpdir(), 'kv-host-'));
  const store = openSqliteStore(join(directory, 'test.sqlite'));
  t.after(async () => {
    await store.close();
    await rm(directory, { force: true, recursive: true });
  });
  const keyring = createKeyring({ keys: { first: Buffer.alloc(32, 2) }, activeKey: 'first' });
  let fence = 'one';
  const configured = [];
  const configure = ({ tenant }) => {
    configured.push(tenant);
    return {
      keyring,
      logins: { owner: 'operator' },
      getRestoreFence: () => fence,
      passwordPolicy: { N: 1024 },
      queues: reportQueues,
    };
  };
  const host = (storage = store, catalog = reportCatalog) =>
    createTenantHost({ catalog, store: storage, configure });
  return {
    store,
    host,
    configured,
    restore: () => {
      fence = 'two';
    },
  };
}
const enroll = tenant => enrollment(tenant, 'test tenant passphrase');
const report = tenant => ({
  id: 'job',
  owner: 'operator',
  model: 'Report',
  tenant,
  createdAt: '2',
  data: { format: 'summary', state: 'queued', dueAt: '0', values: [3, 2] },
});

test('reconciliation pages the durable directory, reads roots and finds an unannounced tenant', async t => {
  const { host, store, configured } = await fixture(t);
  const writer = host(),
    scans = [];
  const reader = host({
    ...store,
    read: callback =>
      store.read(tx =>
        callback({
          ...tx,
          scan: async options => {
            const rows = await tx.scan(options);
            scans.push({ prefix: options.prefix, limit: options.limit, size: rows.length });
            return rows;
          },
        }),
      ),
  });
  t.after(() => Promise.all([writer.close(), reader.close()]));
  const ids = Array.from({ length: 130 }, (_, i) => 'team-' + String(i).padStart(3, '0'));
  for (const tenant of ids)
    await writer.create({ ...enroll(tenant), sources: tenant === ids.at(-1) ? [report(tenant)] : [] });
  configured.length = 0;
  assert.deepEqual(await reader.scheduler.reconcile(), { roots: 1, failed: 0 });
  assert.deepEqual(configured, [ids.at(-1)]);
  const roots = scans.filter(s => s.prefix.includes('/timed/'));
  assert.equal(roots.length, 130);
  assert.equal(
    roots.reduce((n, s) => n + s.size, 0),
    1,
  );
  assert.ok(scans.every(s => s.limit === 128));
  assert.deepEqual(
    scans.filter(s => s.prefix.startsWith('directory/source/')).map(s => s.size),
    [128, 2],
  );
  assert.equal((await reader.scheduler.summary()).groups, 1);
  assert.deepEqual(await Array.fromAsync(reader.list()), ids);
  assert.equal((await reader.checkDirectory()).sources, 130);
  const tenant = '000/early';
  await writer.create({ ...enroll(tenant), sources: [report(tenant)] });
  assert.equal((await reader.scheduler.flush()).roots, 0);
  assert.deepEqual(await reader.scheduler.reconcile(), { roots: 2, failed: 0 });
  assert.equal((await reader.scheduler.summary()).groups, 2);
  assert.equal((await reader.open(tenant)).tenant, tenant);
});

test('enrollment rolls back on a fence change and cannot adopt pre-existing business data', async t => {
  const { host, store, restore } = await fixture(t);
  const service = host(),
    tenant = 'team';
  t.after(() => service.close());
  await assert.rejects(service.create({ ...enroll(tenant), sources: [report(tenant)] }, restore), {
    code: 'RESTORE_FENCED',
  });
  assert.deepEqual(await store.read(tx => tx.scan()), []);
  const engine = createEngine({ catalog: reportCatalog, store, tenant });
  await engine.mutate([{ type: 'put', record: report(tenant) }]);
  await assert.rejects(service.create(enroll(tenant)), { code: 'IDENTITY_EXISTS' });
  await assert.rejects(service.open(tenant), { code: 'UNKNOWN_TENANT' });
  assert.deepEqual(await Array.fromAsync(service.list()), []);
  assert.equal((await engine.check()).sources, 1);
});

test('duplicate subscriptions fail before a tenant is visible and restored hosts stop local work', async t => {
  const { store, host, restore } = await fixture(t);
  const bad = createTenantHost({
    store,
    catalog: reportCatalog,
    configure: () => ({
      keyring: createKeyring({ keys: { a: Buffer.alloc(32, 8) }, activeKey: 'a' }),
      logins: { owner: 'operator' },
      getRestoreFence: () => 'one',
      queues: options => [...reportQueues(options), ...reportQueues(options)],
    }),
  });
  t.after(() => bad.close());
  await assert.rejects(bad.create(enroll('bad')), { code: 'INVALID_SCHEDULE' });
  assert.deepEqual(await store.read(tx => tx.scan()), []);
  const instance = host(),
    tenant = 'team';
  t.after(() => instance.close());
  await instance.create({ ...enroll(tenant), sources: [report(tenant)] });
  restore();
  const [outcome] = await instance.scheduler.dispatch({ maxJobs: 1 });
  assert.equal(outcome.error, 'RESTORE_FENCED');
  assert.equal((await instance.scheduler.summary()).count, 1n);
});

test('an additive deployment preserves login, jobs and authority and revives previously drained roots', async t => {
  const { host, store } = await fixture(t);
  const tenant = 'live',
    old = host();
  t.after(old.close);
  await old.create({ ...enroll(tenant), sources: [report(tenant)] });
  const runtime = await old.open(tenant);
  const login = await runtime.identity.login({
    actor: 'operator',
    password: 'test tenant passphrase',
    operationId: 'before',
  });
  await runtime.engine.rebuild();
  const catalog = prepareCatalog({
    ...reportCatalog.definition,
    models: {
      ...reportCatalog.definition.models,
      Invoice: { schema: { type: 'object', properties: {}, additionalProperties: false } },
    },
  });
  const current = host(store, catalog);
  t.after(current.close);
  assert.deepEqual(await current.scheduler.reconcile(), { roots: 1, failed: 0 });
  const { identity, engine } = await current.open(tenant);
  await identity.checkAuthority();
  assert.equal(await identity.read(login.token, (_tx, context) => context.actor), 'operator');
  await assert.rejects(runtime.engine.check(), { code: 'CATALOG_MISMATCH' });
  await current.scheduler.dispatch({ maxJobs: 1 });
  assert.equal((await current.scheduler.summary()).groups, 0);
  await engine.mutate([{ type: 'put', record: { ...report(tenant), id: 'second' } }]);
  assert.equal((await current.scheduler.flush()).roots, 1);
  assert.equal((await current.scheduler.summary()).count, 1n);
  assert.equal((await engine.check()).sources, 2);
});
