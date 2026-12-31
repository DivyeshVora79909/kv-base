import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  prepareCatalog,
  createEngine,
  createHostBudget,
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
  const host = (storage = store, catalog = reportCatalog, options={}) =>
    createTenantHost({ catalog, store: storage, configure, ...options });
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
  const instance = host(store,reportCatalog,{maxIdleTenants:0}),
    tenant = 'team';
  t.after(() => instance.close());
  await instance.create({ ...enroll(tenant), sources: [report(tenant)] });
  assert.equal(instance.cache().runtimes,0);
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

// Delay delivery after the snapshot commits, leaving SQLite free for concurrent requests.
function pausedRead(store, matches) {
  const entered = Promise.withResolvers(),
    resume = Promise.withResolvers();
  let armed = true;
  return {
    entered: entered.promise,
    release: resume.resolve,
    storage: {
      ...store,
      read: async fn => {
        let wait = false;
        const result = await store.read(tx =>
          fn({
            ...tx,
            scan: options => {
              if (armed && matches(options)) {
                armed = false;
                wait = true;
              }
              return tx.scan(options);
            },
          }),
        );
        if (wait) {
          entered.resolve();
          await resume.promise;
        }
        return result;
      },
    },
  };
}

async function within(work) {
  let timer;
  try {
    return await Promise.race([
      work,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(Error('operation waited for suspended discovery')), 3000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

test('HTTP login, a local commit and automatic execution finish before the first directory page arrives', async t => {
  const { store, host } = await fixture(t),
    writer = host();
  const tenant = 'live';
  await writer.create(enroll(tenant));
  await writer.close();
  const gate = pausedRead(store, o => o.prefix.startsWith('directory/source/'));
  const service = host(gate.storage);
  t.after(() => {
    gate.release();
    return service.close();
  });
  const { port } = await within(service.start({ reconcileMs: 60000 }));
  await within(gate.entered);
  assert.equal(service.scheduler.progress().complete, false);
  const post = async (path, body, token) => {
    const response = await fetch('http://127.0.0.1:' + port + '/tenants/live/v1/' + path, {
      method: 'POST',
      body: JSON.stringify(body),
      headers: { 'content-type': 'application/json', ...(token ? { authorization: 'Bearer ' + token } : {}) },
    });
    assert.equal(response.status, 200);
    return response.json();
  };
  const { token } = await within(
    post('login', { username: 'owner', password: 'test tenant passphrase', operationId: 'login' }),
  );
  await within(
    post(
      'mutate',
      {
        operationId: 'new',
        changes: [
          {
            type: 'put',
            record: {
              id: 'job',
              model: 'Report',
              data: report(tenant).data,
            },
          },
        ],
      },
      token,
    ),
  );
  await within(
    (async () => {
      for (let i = 0; i < 100; i++) {
        const body = await post('query', { kind: 'point', model: 'Report', query: { id: 'job' } }, token);
        if (body.records[0].data.total === '5') return;
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      assert.fail('no work before end of discovery');
    })(),
  );
  assert.equal(service.scheduler.progress().running, true);
  const finished = service.scheduler.reconcile();
  gate.release();
  await finished;
  assert.equal(service.scheduler.progress().complete, true);
  assert.equal((await service.scheduler.summary()).groups, 0);
});

test('a newer commit and drain win over a delayed populated header and concurrent walks join', async t => {
  const { store, host } = await fixture(t),
    writer = host(),
    tenant = 'one';
  await writer.create({ ...enroll(tenant), sources: [report(tenant)] });
  await writer.close();
  const gate = pausedRead(store, o => o.prefix.includes('/timed/'));
  const reader = host(gate.storage);
  t.after(() => {
    gate.release();
    return reader.close();
  });
  const pass = reader.scheduler.reconcile();
  await within(gate.entered);
  assert.equal(reader.scheduler.reconcile(), pass);
  const runtime = await reader.open(tenant);
  await runtime.engine.mutate([{ type: 'put', record: { ...report(tenant), id: 'second' } }]);
  await within(reader.scheduler.flush());
  assert.equal((await reader.scheduler.summary()).count, 2n);
  await within(reader.scheduler.dispatch({ maxJobs: 2 }));
  assert.equal((await reader.scheduler.summary()).count, 0n);
  gate.release();
  await pass;
  assert.equal((await reader.scheduler.summary()).groups, 0);
  assert.equal(reader.scheduler.progress().pass, 1);
});

test('idle cache evicts full handlers while preserving queued summaries and live wakeups', async t => {
  const { store, host, configured } = await fixture(t);
  const reader = host(store, reportCatalog, { maxIdleTenants: 1 });
  t.after(reader.close);
  for (const tenant of ['a', 'b', 'c']) await reader.create(enroll(tenant));
  configured.length = 0;
  const a = await reader.open('a');
  await a.engine.mutate([{ type: 'put', record: report('a') }]);
  await reader.open('b');
  await reader.open('c');
  await reader.scheduler.flush();
  assert.deepEqual(reader.cache(), { runtimes: 1, idle: 1, maxIdleTenants: 1 });
  assert.equal((await reader.scheduler.summary()).groups, 1);
  await reader.scheduler.reconcile();
  assert.deepEqual(configured, ['a', 'b', 'c']);
  assert.notEqual(await reader.open('a'), a);
  await reader.open('b');
  assert.deepEqual(configured, ['a', 'b', 'c', 'a', 'b']);
  await reader.scheduler.dispatch({ maxJobs: 1 });
  assert.equal(reader.cache().runtimes, 1);
  assert.equal(reader.cache().idle, 1);
});

test('one unavailable tenant preserves its roots without preventing cleanup in a healthy tenant', async t => {
  const { timedRootsPrefix } = await import('../src/keys.mjs');
  const { store, host } = await fixture(t);
  const writer = host();
  let offline = false;
  const reader = host({
    ...store,
    read: fn =>
      store.read(tx =>
        fn({
          ...tx,
          scan: options => {
            if (offline && options.prefix === timedRootsPrefix(reportCatalog, 'a')) throw Error('unavailable');
            return tx.scan(options);
          },
        }),
      ),
  });
  t.after(() => Promise.all([reader.close(), writer.close()]));
  for (const tenant of ['a', 'b']) await writer.create({ ...enroll(tenant), sources: [report(tenant)] });
  await reader.scheduler.reconcile();
  assert.equal((await reader.scheduler.summary()).groups, 2);
  await writer.scheduler.dispatch({ maxJobs: 2 });
  assert.equal((await writer.scheduler.summary()).groups, 0);
  offline = true;
  assert.deepEqual(await reader.scheduler.reconcile(), { roots: 0, failed: 1 });
  assert.equal(reader.scheduler.progress().complete, false);
  assert.equal(reader.scheduler.progress().removed, 1);
  assert.deepEqual(
    (await reader.scheduler.peek()).map(g => g.tenant),
    ['a'],
  );
  offline = false;
  await reader.scheduler.reconcile();
  assert.equal(reader.scheduler.progress().complete, true);
  assert.equal((await reader.scheduler.summary()).groups, 0);
});

test('an operator can pin a runtime for a local write even with the idle cache disabled', async t => {
  const { store, host } = await fixture(t);
  const reader = host(store, reportCatalog, { maxIdleTenants: 0 });
  t.after(reader.close);
  await reader.create(enroll('a'));
  await reader.scheduler.reconcile();
  await reader.withTenant('a', async ({ engine }) => {
    assert.equal(reader.cache().runtimes, 1);
    await engine.mutate([{ type: 'put', record: report('a') }]);
  });
  await reader.scheduler.flush();
  assert.equal((await reader.scheduler.summary()).groups, 1);
  assert.equal(reader.cache().runtimes, 0);
  const [outcome]=await reader.scheduler.dispatch({ maxJobs: 1 });
  assert.equal(outcome.error,undefined);
  assert.equal(reader.cache().runtimes, 0);
  assert.equal((await reader.scheduler.summary()).groups,0);
});

test('a slow first tenant does not hold up publishing or draining another tenant', async t => {
  const { timedRootsPrefix } = await import('../src/keys.mjs');
  const { store, host } = await fixture(t),
    writer = host();
  for (const tenant of ['a', 'b']) await writer.create({ ...enroll(tenant), sources: [report(tenant)] });
  await writer.close();
  const gate = pausedRead(store, o => o.prefix === timedRootsPrefix(reportCatalog, 'a'));
  const reader = host(gate.storage, reportCatalog, {
    maxIdleTenants: 0,
    scheduling: { concurrency: 2, reconcileBatchSize: 1 },
  });
  t.after(() => {
    gate.release();
    return reader.close();
  });
  const pass = reader.scheduler.reconcile();
  await within(gate.entered);
  for (let attempt = 0; attempt < 100 && !(await reader.scheduler.summary()).groups; attempt++)
    await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(
    (await reader.scheduler.peek()).map(g => g.tenant),
    ['b'],
  );
  await within(reader.scheduler.dispatch({ maxJobs: 1 }));
  assert.equal((await reader.scheduler.summary()).groups, 0);
  gate.release();
  await pass;
  assert.deepEqual(
    (await reader.scheduler.peek()).map(g => g.tenant),
    ['a'],
  );
  assert.equal(reader.scheduler.progress().tenants, 2);
});

test('sparse admission survives eviction, rediscovery and a fractional threshold', async t => {
  const { host, store } = await fixture(t);
  const keyring = createKeyring({ keys: { first: Buffer.alloc(32, 2) }, activeKey: 'first' });
  let now = 100, cpuAvailable = 0.25;
  const reader = host(store, reportCatalog, {
    maxIdleTenants: 0, clock: () => now,
    scheduling: { retryMs: 10, sampleSystem: () => ({ cpuAvailable }) },
    configure: () => ({
      keyring, logins: { owner: 'operator' }, getRestoreFence: () => 'one', passwordPolicy: { N: 1024 },
      queues: args => reportQueues(args).map(entry => ({ ...entry, admitWhen: { cpuAvailable: { gte: 0.75 } } })),
    }),
  });
  t.after(reader.close);
  await reader.create(enroll('a'));
  await reader.withTenant('a', ({ engine }) => engine.mutate([{ type: 'put', record: report('a') }]));
  for (let i = 0; i < 2; i++) {
    assert.deepEqual(await reader.scheduler.reconcile(), { roots: 1, failed: 0 });
    assert.equal(reader.cache().runtimes, 0);
    assert.deepEqual(await reader.scheduler.dispatch(), []);
    now += 20;
  }
  cpuAvailable = 0.75;
  const [outcome] = await reader.scheduler.dispatch();
  assert.equal(outcome.error, undefined);
  assert.equal((await reader.scheduler.summary()).groups, 0);
  assert.equal(reader.cache().runtimes, 0);
});

test('sparse discovery retains the worker lane when recreating a tenant', async t => {
  const { host, store } = await fixture(t);
  const keyring = createKeyring({ keys: { first: Buffer.alloc(32, 2) }, activeKey: 'first' });
  const hostBudget = createHostBudget({ slots: 1, lanes: { webhook: 1 } });
  const reader = host(store, reportCatalog, {
    maxIdleTenants: 0, clock: () => 100, scheduling: { hostBudget },
    configure: () => ({
      keyring, logins: { owner: 'operator' }, getRestoreFence: () => 'one', passwordPolicy: { N: 1024 },
      queues: args => reportQueues(args).map(entry => ({ ...entry, lane: 'webhook' })),
    }),
  });
  t.after(reader.close);
  await reader.create(enroll('a'));
  await reader.withTenant('a', ({ engine }) => engine.mutate([{ type: 'put', record: report('a') }]));
  const hold = hostBudget.tryAcquire('webhook');
  for (let i = 0; i < 2; i++) {
    assert.deepEqual(await reader.scheduler.reconcile(), { roots: 1, failed: 0 });
    assert.equal(reader.cache().runtimes, 0);
    assert.deepEqual(await reader.scheduler.dispatch(), []);
  }
  hold();
  const [outcome] = await reader.scheduler.dispatch();
  assert.equal(outcome?.tenant, 'a');
  assert.equal(outcome.error, undefined);
  assert.equal((await reader.scheduler.summary()).groups, 0);
});

test('bounded discovery drains every durable tenant after a lost notification and repeated eviction', async t => {
  const {host,store}=await fixture(t);
  const reader=host(store,reportCatalog,{clock:()=>10,maxIdleTenants:0,
    scheduling:{maxDiscoveredGroups:2,reconcileBatchSize:1,concurrency:2}});
  t.after(reader.close);
  await reader.scheduler.reconcile();
  const writer=host();
  const tenants=['a','b','c','d','e','f','g'];
  for(const tenant of tenants) await writer.create({...enroll(tenant),sources:[report(tenant)]});
  await writer.close();
  const seen=[];
  for(let round=0;round<tenants.length;round++){
    assert.equal((await reader.scheduler.reconcile()).failed,0);
    const {groups}=await reader.scheduler.summary();
    assert.ok(groups<=2);
    if(!groups)break;
    for(const result of await reader.scheduler.dispatch({maxJobs:2})){
      assert.equal(result.error,undefined);
      seen.push(result.tenant);
    }
    assert.equal(reader.cache().runtimes,0);
  }
  assert.deepEqual(seen.sort(),tenants);
  assert.equal((await reader.scheduler.reconcile()).roots,0);
});

test('packed schedule discovery splits a two-order root across one-entry pages', async t => {
  const {host,store} = await fixture(t);
  const definition = structuredClone(reportCatalog.definition);
  const model = definition.models.Report;
  const first = model.indexes[0], original = model.memberships[0];
  model.schema.properties.alt = {type:'string'};
  model.indexes[0] = {
    packed:true, partitionFields:first.partitionFields, roles:{ format:'string',state:'string' },
    orderings:['dueAt','alt'].map(field=>({
      version:'1',orderFields:[field],roles:{[field]:'integer'},inputs:first.inputs,aggregates:first.aggregates,
    })),
  };
  const index = ['Report',first.partitionFields,['alt']];
  model.memberships.push({...original,slot:'alt',index,order:[{field:'alt'}],
    inputs:{...original.inputs,due:{field:'alt'}}});
  const catalog = prepareCatalog(definition);
  const keyring = createKeyring({ keys: { first: Buffer.alloc(32, 2) }, activeKey: 'first' });
  const options = {scheduling:{reconcileBatchSize:1}, configure:()=>({
    keyring,logins:{owner:'operator'},getRestoreFence:()=> 'one',passwordPolicy:{N:1024},
    queues:({engine})=>[original.index,index].map((index,i)=>({
      engine,index,partition:['summary','queued'],resource:'r'+i,run:assert.fail,
    })),
  })};
  const writer = host(store,catalog,options), row = report('packed');
  row.data.alt='50';
  await writer.create({...enroll('packed'),sources:[row]});
  await writer.close();
  const reader = host(store,catalog,options);
  t.after(reader.close);
  assert.deepEqual(await reader.scheduler.reconcile(),{roots:2,failed:0});
  assert.deepEqual((await reader.scheduler.peek()).map(g=>g.nextDue),[0n,50n]);
});

test('bounded discovery coalesces hints, defers overflow and recovers every entry from durable queues',async t=>{
  const {host,store}=await fixture(t);
  const reader=host(store,reportCatalog,{maxIdleTenants:0,clock:()=>10,
    scheduling:{maxDiscoveredGroups:2,reconcileBatchSize:1}});
  t.after(reader.close);
  const tenants=['a','b','c','d','e'];
  for(const tenant of tenants)await reader.create(enroll(tenant));
  await reader.scheduler.reconcile();
  for(const tenant of tenants) await reader.withTenant(tenant,({engine})=>engine.mutate([{type:'put',record:report(tenant)}]));
  assert.equal(reader.scheduler.progress().queuedHints,2);
  assert.equal(reader.scheduler.progress().deferredHints,3);
  const done=[];
  for(let i=0;i<tenants.length;i++){
    await reader.scheduler.flush();
    done.push(...(await reader.scheduler.dispatch({maxJobs:2})).map(r=>r.tenant));
    await reader.scheduler.reconcile();
  }
  assert.deepEqual(done.sort(),tenants);
  assert.equal(reader.scheduler.progress().residentGroups,0);
});

test('host scheduling rejects overrides, accessors and misspelled placement fields',async t=>{
  const f=await fixture(t);
  let reads=0;
  for(const scheduling of [{clock:Date.now},{onError:assert.fail},{placment:{}},{get placement(){reads++;}}])
    assert.throws(()=>f.host(undefined,undefined,{scheduling}),{code:'INVALID_TENANT'});
  assert.equal(reads,0);
});
