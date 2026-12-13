import { authorityStore } from '../../src/authority-store.mjs';
import { prepareAuthority } from '../../src/authority.mjs';
import { byOwner, dimensionsCatalog } from '../../examples/dimensions.mjs';
import {added,extended} from './ordering-extension.mjs';
import { intent,externalKey } from '../effects-fixture.mjs';
import { createKeyring,createTenantHost, effectModels, messagingOperations,acceptEffectInTransaction } from '../../src/index.mjs';
import { reportCatalog,reportQueues,enrollment } from '../../examples/reports.mjs';
import { catalog as bulkCatalog, entry, tenant as bulkTenant, index as bulkIndex } from './bulk-entries.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import { prepareCatalog, createEngine, settlementOracle, treeAggregate } from '../../src/index.mjs';
import { mutateInTransaction } from '../../src/mutate.mjs';
import { sourcePrefix, sourceKey, catalogKey, definitionsKey, activeGenerationKey } from '../../src/keys.mjs';
import { referencePathDefinition, referencePathRecords, invoiceIndex } from '../../examples/reference-path.mjs';
import { causalDefinition, causalCalculations, causalDiamond, causalOutput, causalAnchor, causalRecord } from '../../examples/causal.mjs';


export function registerDurableEngineConformance(name, database) {
const put = record => ({ type: 'put', record });

test(
  name + ': sparse owner discovery, checked and live pages share exact transactional authority',
  async t => {
    const store = await (await database(t))(),
      catalog = dimensionsCatalog(),
      tenant = 'T';
    t.after(() => store.close());
    const engine = createEngine({ store, catalog, tenant });
    const graph = authorityStore(catalog, tenant, 'auth/', id => 'credential/' + id);
    const node = (id, kind, parents) => ({
      id,
      kind,
      parents,
      active: true,
      grants: { admin: id === 'reader', resources: { Line: ['read'] } },
    });
    const descendants = Array.from({ length: 128 }, (_, i) => node('sub' + i, 'group', ['reader']));
    const policy = prepareAuthority(catalog, {
      tenant,
      principals: [
        node(tenant, 'tenant', []),
        node('group', 'group', [tenant]),
        node('reader', 'user', ['group']),
        node('hidden', 'group', [tenant]),
        ...descendants,
      ],
    });
    await engine.transact(async tx => {
      await tx.set('credential/reader', true);
      await graph.initialize(tx, policy);
    });
    const context = { tenant, actor: 'reader' },
      options = { getAuthority: graph.authority, maxDiscovery: 24, maxStreams: 3 };
    const query = { model: 'Line', index: byOwner, partition: ['a'], limit: 10 };
    const invoice = id => ({ tenant, id, model: 'Invoice', owner: 'group', createdAt: '0', data: {} });
    const line = (owner, at, invoiceId = 'a') => ({
      tenant,
      id: invoiceId + at,
      model: 'Line',
      owner,
      createdAt: String(at),
      data: { invoiceId, cents: '1', posted: String(at) },
    });
    const initial = [
      invoice('a'),
      invoice('b'),
      line('hidden', 0),
      line('reader', 1),
      line('group', 2),
      line('sub99', 3),
      ...descendants.slice(0, 60).map((s, i) => line(s.id, i, 'b')),
    ];
    await engine.mutate(initial.map(put));
    const read = (q = query, opts = {}) => engine.readAuthorized(context, q, { ...options, ...opts });
    let metrics;
    const expected = ['a1', 'a2', 'a3'];
    assert.deepEqual(
      (await read(query, { onMetrics: m => (metrics = m) })).records.map(r => r.id),
      expected,
    );
    assert.equal(metrics.scans, 2);
    assert.equal(metrics.scannedKeys, 12); // eight domination entries and four root headers
    assert.equal(metrics.streams, 3);
    assert.equal(metrics.candidates, 3);
    for (const budget of [{ maxScannedKeys: 11 }, { maxDiscovery: metrics.discovery - 1 }, { maxStreams: 2 }])
      await assert.rejects(read(query, budget), { code: 'WORK_LIMIT' });
    const automatic = { model: 'Line', orderBy: ['createdAt'], where: { invoiceId: 'a' }, limit: 10 };
    assert.deepEqual(
      (await read(automatic)).records.map(r => r.id),
      expected,
    );
    const distinct = { model: 'Line', index: byOwner, partitions: [['a']], prefixLength: 1, limit: 10 };
    assert.deepEqual(await engine.distinctAuthorized(context, distinct, options), {
      values: [[1n], [2n], [3n]],
    });
    assert.deepEqual(await read({ ...query, partition: ['missing'] }), { records: [] });
    const wide = await read(
      { ...query, partition: ['b'], limit: 100 },
      { maxStreams: 60, maxDiscovery: 180 },
    );
    assert.deepEqual(
      wide.records.map(r => r.id),
      Array.from({ length: 60 }, (_, i) => 'b' + i),
    );
    await engine.rebuild();
    assert.deepEqual(
      (await read()).records.map(r => r.id),
      expected,
    );
    const page = consistency => engine.authorizedPage(context, { ...query, limit: 1, consistency }, options);
    const resume = (consistency, cursor) =>
      engine.authorizedPage(
        context,
        { ...query, limit: 1, consistency },
        { ...options, maxStreams: 5, cursor },
      );
    const checked = await page('checked'),
      live = await page('live');
    await engine.mutate([put(line('sub50', 4))]);
    await assert.rejects(resume('checked', checked.cursor), { code: 'STALE_CURSOR' });
    const second = await resume('live', live.cursor);
    assert.equal(second.records[0].id, 'a2');
    await engine.transact(tx => graph.change(tx, { put: [node('sub99', 'group', [tenant])] }));
    await assert.rejects(resume('live', second.cursor), { code: 'STALE_CURSOR' });
    assert.deepEqual(
      (await read()).records.map(r => r.id),
      ['a1', 'a2', 'a4'],
    );
    await engine.read(graph.check);
    await engine.check();
  },
);

test(
  name + ': paged ordering build preserves old indexes, rolls back and resumes after lost progress',
  async t => {
    const store = await (await database(t))(),
      tenant = bulkTenant;
    t.after(() => store.close());
    const old = createEngine({ store, catalog: bulkCatalog, tenant });
    const rows = Array.from({ length: 43 }, (_, i) => entry(i, i % 5 ? 'a' : 'b', i % 9));
    await old.mutate(rows.map(put));
    await old.rebuild();
    const snapshot = () => store.read(tx => tx.scan());
    const prior = await snapshot();
    const written = new Set(),
      scans = [];
    let drop = false;
    const wrapped = {
      ...store,
      transact: (fn, options) => {
        if (drop) throw Error('writer unavailable');
        return store.transact(
          tx =>
            fn({
              ...tx,
              scan: spec => {
                scans.push(spec);
                return tx.scan(spec);
              },
              set: (key, value) => {
                written.add(key);
                return tx.set(key, value);
              },
              delete: key => {
                written.add(key);
                return tx.delete(key);
              },
            }),
          options,
        );
      },
    };
    const next = createEngine({ store: wrapped, catalog: extended, tenant, limits: { maxSources: 7 } });
    assert.deepEqual(next.planBackfill(bulkCatalog), { mode: 'paged', indexes: [added] });
    const options = { fromCatalog: bulkCatalog, batchSize: 6 };
    await assert.rejects(
      next.rebuild({
        ...options,
        beforeCommit() {
          throw Error('fault');
        },
      }),
      /fault/,
    );
    assert.deepEqual(await snapshot(), prior);
    await assert.rejects(
      next.rebuild({
        ...options,
        onProgress: async ({ batches }) => {
          if (batches !== 2) return;
          await assert.rejects(old.mutate([put(entry(100))]), { code: 'CATALOG_MISMATCH' });
          await assert.rejects(next.check(), { code: 'CATALOG_MISMATCH' });
          await assert.rejects(next.rebuild(options), { code: 'BACKFILL_PENDING' });
          drop = true;
          throw Error('lost process');
        },
      }),
      /writer unavailable/,
    );
    drop = false;
    const progress = [];
    const result = await next.rebuild({
      ...options,
      recovery: 'resume',
      onProgress: p => progress.push(p.sources),
    });
    assert.deepEqual(progress, [18, 24, 30, 36, 42, 43]);
    assert.equal(result.mode, 'paged');
    assert.equal(result.generation, 1);
    assert.equal(result.batches, 8);
    assert.deepEqual(result.publicationCheck, { sources: 43, trees: 2, occurrences: 43 });
    const unchanged = prior.filter(
      ({ key }) => !['engine/', 'catalog/', 'definitions/'].some(prefix => key.startsWith(prefix)),
    );
    assert.ok(unchanged.length > 100);
    assert.ok(unchanged.every(row => !written.has(row.key)));
    assert.ok(scans.every(scan => scan.limit <= 6));
    const b = createEngine({ store, tenant, catalog: extended });
    assert.equal((await b.check()).occurrences, 129);
    await assert.rejects(
      old.read(() => null),
      { code: 'CATALOG_MISMATCH' },
    );
    await b.mutate([put(entry(6, 'b', -11)), { type: 'delete', id: '7' }]);
    assert.equal((await b.check()).occurrences, 126);
    const page = await b.window({ index: added, partition: ['a'], limit: 50 });
    assert.deepEqual(
      page.occurrences.map(o => o.sourceId),
      rows
        .filter(r => r.data.group === 'a' && !['6', '7'].includes(r.id))
        .sort((a, b) => +a.data.tie - +b.data.tie || +a.data.at - +b.data.at || (a.id < b.id ? -1 : 1))
        .map(r => r.id),
    );
  },
);



test(
  name + ': additive model, index and operation install preserves live generations and fences old writers',
  async t => {
    const open = await database(t),
      store = await open(),
      tenant = bulkTenant;
    t.after(() => store.close());
    const operations = {
      ...messagingOperations,
      'payment.capture': {
        type: 'object',
        properties: { amount: { type: 'integer' } },
        required: ['amount'],
        additionalProperties: false,
      },
    };
    const initial = prepareCatalog({
      ...bulkCatalog.definition,
      models: { ...bulkCatalog.definition.models, ...effectModels() },
    });
    const catalog = prepareCatalog({
      ...bulkCatalog.definition,
      models: {
        ...bulkCatalog.definition.models,
        ...effectModels(operations),
        ...reportCatalog.definition.models,
      },
    });
    const create = catalog => createEngine({ store, catalog, tenant });
    const a = create(initial),
      b = create(catalog);
    assert.notEqual(initial.identity, catalog.identity);
    for (const [view, index] of Object.entries(initial.indexes))
      assert.equal(index.identity, catalog.indexes[view].identity);
    await a.mutate([put(entry(1)), put(entry(2))]);
    await a.rebuild();
    const snapshot = () => store.read(tx => tx.scan()),
      before = await snapshot();
    await assert.rejects(
      b.install({
        beforeCommit: () => {
          throw Error('fenced');
        },
      }),
      /fenced/,
    );
    assert.deepEqual(await snapshot(), before);
    if (store.capabilities.adapter === 'foundationdb') {
      const paused = Promise.withResolvers(),
        resume = Promise.withResolvers();
      const writer = a.mutate([put(entry(99))], {
        beforeCommit: async () => {
          paused.resolve();
          await resume.promise;
        },
      });
      await Promise.race([paused.promise, writer]);
      try {
        assert.deepEqual(await b.install(), { changed: true });
      } finally {
        resume.resolve();
      }
      await assert.rejects(writer, { code: 'STORAGE_CONFLICT' });
    } else assert.deepEqual(await b.install(), { changed: true });
    const metadata = new Set([
      catalogKey(tenant),
      definitionsKey(tenant),
      activeGenerationKey(catalog, tenant),
    ]);
    const business = rows => rows.filter(row => !metadata.has(row.key));
    assert.deepEqual(business(await snapshot()), business(before));
    assert.deepEqual(await b.install(), { changed: false });
    assert.equal((await b.inspect()).generation, 1);
    await assert.rejects(a.mutate([put(entry(3))]), { code: 'CATALOG_MISMATCH' });
    await assert.rejects(a.install(), { code: 'CATALOG_MISMATCH' });
    const report = {
      tenant,
      id: 'job',
      owner: 'team',
      model: 'Report',
      createdAt: '1',
      data: { format: 'summary', state: 'queued', dueAt: '0', values: [2] },
    };
    await b.mutate([put(entry(3)), put(report)]);
    assert.equal((await b.check()).sources, 4);
    assert.equal((await b.rebuild()).sources, 4);
    for (const change of [
      models => {
        models.Entry.schema.properties.group.minLength = 1;
      },
      models => {
        models.Entry.indexes[0].version = '2';
      },
      models => {
        models.Effect.variants.cases['payment.capture'].required = [];
      },
      models => {
        models.Another = {
          schema: models.Entry.schema,
          memberships: structuredClone(models.Entry.memberships),
        };
      },
    ]) {
      const definition = structuredClone(catalog.definition);
      change(definition.models);
      await assert.rejects(create(prepareCatalog(definition)).install(), { code: 'CATALOG_MISMATCH' });
    }
    assert.equal((await b.check()).sources, 4);
  },
);

test(
  name + ': explicit index backfill adds ordering, aggregate and existing contributors in one activation',
  async t => {
    const store = await (await database(t))(),
      tenant = bulkTenant;
    t.after(() => store.close());
    const definition = structuredClone(bulkCatalog.definition);
    const model = definition.models.Entry;
    definition.models.Other = { schema: structuredClone(model.schema) };
    const original = prepareCatalog(definition);
    const engine = catalog => createEngine({ store, tenant, catalog });
    const a = engine(original);
    await a.mutate([put(entry(1, 'a', 3, 2)), put({ ...entry(2, 'a', 4, 3), model: 'Other' })]);
    await a.rebuild();
    const before = await store.read(tx => tx.scan());
    const second = ['Entry', ['group'], ['tie', 'at']];
    model.indexes[0].aggregates.sum = { monoid: 'sum', input: 'amount' };
    model.indexes.push({ ...model.indexes[0], orderFields: second[2] });
    definition.models.Other.memberships = [structuredClone(model.memberships[0])];
    model.memberships.push({
      ...model.memberships[0],
      slot: 'second',
      index: second,
      order: [{ field: 'tie' }, { field: 'at' }],
    });
    const target = prepareCatalog(definition),
      b = engine(target);
    await assert.rejects(b.install(), { code: 'CATALOG_MISMATCH' });
    const options = { fromCatalog: original };
    await assert.rejects(
      b.rebuild({
        ...options,
        beforeCommit() {
          throw Error('backfill fault');
        },
      }),
      /backfill fault/,
    );
    await assert.rejects(b.rebuild({ fromCatalog: bulkCatalog }), { code: 'CATALOG_MISMATCH' });
    for (const change of [
      entry => (entry.indexes[0].version = '2'),
      entry => (entry.memberships[0].inputs.amount = { field: 'tie' }),
      entry => entry.memberships.shift(),
      entry => (entry.schema.properties.group.minLength = 1),
    ]) {
      const bad = structuredClone(definition);
      change(bad.models.Entry);
      await assert.rejects(engine(prepareCatalog(bad)).rebuild(options), { code: 'CATALOG_MISMATCH' });
    }
    assert.deepEqual(await store.read(tx => tx.scan()), before);
    const result = await b.rebuild(options);
    assert.equal(result.mode, 'atomic');
    assert.equal(result.indexes, 2);
    assert.equal(result.generation, 1);
    assert.equal((await b.inspect()).generation, 1);
    assert.equal(result.publicationCheck.sources, 2);
    const sum = index =>
      b.read(async tx => (await treeAggregate(tx, target, { tenant, index, partition: ['a'] })).sum);
    assert.equal(await sum(bulkIndex), 7n);
    assert.equal(await sum(second), 2n);
    await assert.rejects(a.mutate([put(entry(3))]), { code: 'CATALOG_MISMATCH' });
    await assert.rejects(b.rebuild(options), { code: 'CATALOG_MISMATCH' });
    await b.mutate([put(entry(3, 'a', 5, 5))]);
    assert.equal(await sum(bulkIndex), 17n);
    assert.equal(await sum(second), 7n);
    assert.equal((await b.check()).sources, 3);
  },
);

test(
  name + ': a large catalog can grow past one native value and missing definition pages block upgrades',
  async t => {
    const open = await database(t),
      store = await open(),
      tenant = 'large';
    const models = Object.fromEntries(
      Array.from({ length: 800 }, (_, i) => [
        'Item' + i,
        {
          schema: { type: 'object', additionalProperties: false, properties: {} },
        },
      ]),
    );
    const build = () =>
      createEngine({ store, tenant, catalog: prepareCatalog({ name: 'app', version: '1', models }) });
    const first = build();
    await first.install();
    assert.equal((await store.read(tx => tx.get(definitionsKey(tenant)))).count, 2);
    models.Payment = { schema: { type: 'object', additionalProperties: false, properties: {} } };
    const next = build(),
      key = definitionsKey(tenant) + '/1';
    const page = await store.read(tx => tx.get(key));
    await store.transact(tx => tx.delete(key));
    await assert.rejects(first.check(), { code: 'INTEGRITY' });
    await assert.rejects(next.install(), { code: 'CATALOG_MISMATCH' });
    await store.transact(tx => tx.set(key, page));
    assert.deepEqual(await next.install(), { changed: true });
    await next.mutate([put({ id: 'p', tenant, owner: 'u', createdAt: '0', model: 'Payment', data: {} })]);
    assert.equal((await next.check()).sources, 1);
  },
);

test(name + ': two tenants sharing a provider account cannot exceed its transactional start limit', async t => {
  const open = await database(t),
    store = await open(),
    catalog = prepareCatalog({
      ...reportCatalog.definition,
      models: { ...reportCatalog.definition.models, ...effectModels() },
    });
  const keyring = createKeyring({ keys: { one: externalKey }, activeKey: 'one' });
  const providers = {
    resend: {
      version: '1',
      operation: 'email.send',
      validate() {},
      send: () => assert.fail('no remote sends'),
    },
  };
  let now = 100,
    limit = 1;
  const clock = () => now;
  const host = createTenantHost({
    store,
    catalog,
    clock,
    sharedQuota: ({ credentialId }) => ({
      id: credentialId === 'other' ? 'separate' : 'same-external-account',
      limit,
      windowMs: 50,
    }),
    configure: () => ({
      providers,
      keyring,
      getRestoreFence: () => 'one',
      logins: { owner: 'operator' },
      passwordPolicy: { N: 1024 },
    }),
  });
  t.after(() => host.close());
  const prepare = async (tenant, credentialId, id) => {
    const { engine, custody, effects } = await host.open(tenant),
      context = { tenant, actor: 'operator' };
    await engine.transact(tx =>
      custody.storeRevision(tx, context, { id: credentialId, provider: 'resend', secret: 'private-fixture' }),
    );
    await engine.transact(tx =>
      acceptEffectInTransaction(
        tx,
        catalog,
        context,
        { ...intent(id), credentialId },
        { custody, providers, clock },
      ),
    );
    const token = await effects.claim('effect:' + id);
    return () => effects.start(token);
  };
  for (const tenant of ['red', 'blue']) {
    const input = enrollment(tenant, 'tenant test password');
    input.principals[1].grants.resources.Credential = ['read', 'create', 'update'];
    await host.create(input);
  }
  const start = [await prepare('red', 'a', 'same'), await prepare('blue', 'b', 'same')];
  const results = await Promise.allSettled(start.map(fn => fn()));
  const winner = results.findIndex(x => x.status === 'fulfilled');
  assert.ok(winner >= 0);
  assert.ok(['RATE_LIMIT', 'STORAGE_CONFLICT'].includes(results[1 - winner].reason?.code));
  assert.equal((await start[winner]()).replayed, true);
  const retry = start[1 - winner];
  await assert.rejects(retry(), { code: 'RATE_LIMIT' });
  limit = 2;
  await assert.rejects(retry(), { code: 'QUOTA_MISMATCH' });
  limit = 1;
  assert.equal((await host.checkSharedQuotas()).occurrences, 1);
  const other = await prepare('red', 'other', 'other');
  assert.equal((await other()).replayed, false);
  now = 149;
  await assert.rejects(retry(), { code: 'RATE_LIMIT' });
  now = 150;
  assert.equal((await retry()).replayed, false);
  assert.equal((await host.checkSharedQuotas()).occurrences, 3);
});

test(name + ': atomic tenant enrollment, isolated HTTP and recovery from the durable tenant index', async t => {
  const open=await database(t), password='correct horse battery staple', key=Buffer.alloc(32,12);
  const keyring=createKeyring({keys:{one:key},activeKey:'one'});
  let now=1000, offline=false, store=await open();
  const configure=({tenant})=>{
    if (offline && tenant==='red') throw Error('red unavailable');
    return {keyring,getRestoreFence:()=>tenant+'-restore',logins:{owner:'operator'},
      passwordPolicy:{N:1024},queues:reportQueues};
  };
  const launch=async()=>{
    const instance=createTenantHost({store,catalog:reportCatalog,clock:()=>now,configure});
    t.after(()=>instance.close());
    const {port}=await instance.start({reconcileMs:0});
    await instance.scheduler.reconcile();
    return {instance,port};
  };
  let {instance,port}=await launch();
  const post=async(tenant,path,body,token)=>{
    const result=await fetch('http://127.0.0.1:'+port+'/tenants/'+encodeURIComponent(tenant)+'/v1/'+path,{
      method:'POST',headers:{'content-type':'application/json',...(token?{authorization:'Bearer '+token}:{})},
      body:JSON.stringify(body),
    });
    return {status:result.status,result:await result.json().catch(()=>undefined)};
  };
  const login=async tenant=>(await post(tenant,'login',{username:'owner',password,operationId:'login'})).result.token;
  const submit=(tenant,token,id,values,state='queued')=>post(tenant,'mutate',{operationId:'op-'+id,changes:[
    {type:'put',record:{id,model:'Report',data:{format:'summary',values,state,dueAt:'0',...(state==='ready'?{total:'77'}:{})}}},
  ]},token);
  const read=(tenant,token)=>post(tenant,'query',{kind:'point',model:'Report',query:{id:'same'}},token);
  await assert.rejects(instance.create(enrollment('ghost',password),()=>{throw Error('discard seed');}),/discard seed/);
  assert.deepEqual(await Array.fromAsync(instance.list()),[]);
  assert.deepEqual(await store.read(tx=>tx.scan()),[]);
  assert.equal((await post('ghost','login',{})).status,404);
  await instance.create(enrollment('blue',password));
  await instance.create(enrollment('red',password));
  await assert.rejects(instance.create(enrollment('blue',password)),{code:'IDENTITY_EXISTS'});
  assert.deepEqual(await Array.fromAsync(instance.list()),['blue','red']);
  const blue=await login('blue'), red=await login('red');
  assert.ok(blue && red && blue!==red);
  assert.equal((await read('blue',red)).status,401);
  assert.equal((await submit('blue',blue,'fake',[1],'ready')).status,409);
  assert.equal((await submit('blue',blue,'same',[4,6])).status,200);
  assert.equal((await submit('red',red,'same',[3])).status,200);
  assert.equal((await submit('red',red,'same',[3])).status,200);
  assert.equal((await instance.scheduler.flush()).roots,2);
  assert.equal((await instance.scheduler.summary()).count,2n);
  await instance.close();
  await store.close();
  store=await open(); offline=true;
  ({instance,port}=await launch());
  assert.equal((await instance.scheduler.summary()).groups,1);
  assert.equal((await instance.scheduler.dispatch({maxJobs:1}))[0].tenant,'blue');
  assert.equal((await read('blue',blue)).result.records[0].data.total,'10');
  offline=false;
  await instance.scheduler.reconcile();
  assert.equal((await instance.scheduler.dispatch({maxJobs:1}))[0].tenant,'red');
  assert.equal((await read('red',red)).result.records[0].data.total,'3');
  assert.equal((await instance.scheduler.summary()).groups,0);
  const runtime=await instance.open('blue');
  assert.equal((await runtime.engine.check()).occurrences,1);
  await runtime.engine.rebuild();
  await runtime.identity.checkAuthority();
  for (const id of ['two','three']) assert.equal((await submit('blue',blue,id,[3])).status,200);
  assert.equal((await submit('blue',blue,'four',[5])).status,429);
  now+=60000;
  assert.equal((await submit('blue',blue,'four',[5])).status,200);
  assert.equal((await runtime.engine.check()).sources,4);
  await instance.close();
});


test(name + ': populated joins roll back as a batch and preserve both membership slots after reopen', async t => {
  const open=await database(t), options={catalog:bulkCatalog,tenant:bulkTenant};
  let store=await open(), engine=createEngine({...options,store});
  const rows=Array.from({length:72},(_,i)=>entry(i,'a',i,1));
  await engine.mutate(rows.map(put));
  const changes=rows.map((row,i)=>i%3===0?{type:'delete',id:row.id}:put(entry(i,i%3===1?'b':'a',-i,2)));
  const totals=async group=>(await engine.read(tx=>treeAggregate(tx,bulkCatalog,{tenant:bulkTenant,index:bulkIndex,partition:[group]}))).running.sum;
  await assert.rejects(engine.mutate(changes,{beforeCommit(){throw Error('cancel joins');}}),/cancel joins/);
  assert.equal(await totals('a'),144n);
  assert.equal(await totals('b'),0n);
  await engine.mutate(changes);
  await store.close();
  store=await open(); engine=createEngine({...options,store});
  assert.equal(await totals('a'),96n);
  assert.equal(await totals('b'),96n);
  assert.equal((await engine.check()).occurrences,96);
});

test(name + ': durable structural path memberships and rotating generations survive reopen without source rewriting', async t => {
  const open = await database(t), catalog = prepareCatalog(referencePathDefinition), records = referencePathRecords();
  let store = await open(), engine = createEngine({ store, catalog, tenant: 'tenant' });
  await engine.mutate(records.map(put));
  const tax = await engine.read(tx => tx.get(sourceKey('tenant', 'tax')));
  records[2].data.invoice = 'B';
  await engine.mutate([put(records[2])]);
  const rebuilt = await engine.rebuild();
  assert.equal(rebuilt.generation, 1); await store.close();
  store = await open(); engine = createEngine({ store, catalog, tenant: 'tenant' });
  assert.equal((await engine.inspect()).generation, 1);
  assert.deepEqual(await engine.read(tx => tx.get(sourceKey('tenant', 'tax'))), tax);
  await engine.read(async tx => {
    // Direct expected amounts come from the untouched tax and final issue facts.
    assert.equal((await treeAggregate(tx, catalog, { tenant: 'tenant', index: invoiceIndex, partition: ['A'] })).balance, 0n);
    assert.equal((await treeAggregate(tx, catalog, { tenant: 'tenant', index: invoiceIndex, partition: ['B'] })).balance, BigInt(tax.data.amount));
  });
  assert.deepEqual(await engine.check(), { sources: 4, trees: 1, occurrences: 1, references: 2, claims: 0 });
  const before = await engine.read(tx => tx.scan());
  await assert.rejects(engine.rebuild({ beforeCommit() { throw Error('reject activation'); } }), /reject activation/);
  assert.deepEqual(await engine.read(tx => tx.scan()), before);
});

test(name + ': persisted levels stop unchanged fan-out and apply a full frontier atomically after reopen', async t => {
  const open = await database(t);
  const catalog = prepareCatalog(causalDefinition, { calculations: causalCalculations() });
  const source = causalRecord('f','fact',{amount:'5', group:'facts',at:'0'});
  const gate = causalAnchor('gate',['f'],'0');
  const children = Array.from({length:16}, (_,i) =>
    causalAnchor('child' + i, [causalOutput('gate')], '2', {group:'shared',at:String(i)}));
  const total = causalAnchor('total',children.map(child=>causalOutput(child.id)));
  let store = await open();
  t.after(()=>store.close());
  let engine = createEngine({store,catalog,tenant:'t'});
  await engine.mutate([total,...children,gate,source].map(put));
  await store.close();
  store = await open();
  engine = createEngine({store,catalog,tenant:'t'});
  source.data.amount='7';
  const pruned = await engine.mutate([put(source)],{maxProducers:1});
  assert.equal(pruned.settlement.pending,1);
  assert.equal(pruned.settlement.evaluated,1);
  const before = await engine.read(tx=>tx.scan());
  gate.data.factor='3';
  await assert.rejects(engine.mutate([put(gate)],{beforeCommit(){throw Error('frontier failure');}}),/frontier failure/);
  assert.deepEqual(await engine.read(tx=>tx.scan()),before);
  const result = await engine.mutate([put(gate)]);
  assert.equal(result.settlement.frontiers,3);
  assert.equal(result.settlement.evaluated,18);
  assert.equal(result.settlement.outputBatches,3);
  assert.equal((await engine.read(tx=>tx.get(sourceKey('t',causalOutput('total'))))).data.amount,'672');
  await engine.check();
});

test(name + ': durable reactive settlement matches full source recomputation after reopen and subsequent edits', async t => {
  const open = await database(t), catalog = prepareCatalog(causalDefinition, { calculations: causalCalculations() }), records = causalDiamond();
  let store = await open(), engine = createEngine({ store, catalog, tenant: 't' });
  await engine.mutate(records.map(put)); await store.close();
  store = await open(); engine = createEngine({ store, catalog, tenant: 't' });
  records[0].data.amount = '9007199254740993'; await engine.mutate([put(records[0])]);
  const expected = await settlementOracle(catalog, 't', records);
  const actual = await engine.read(async tx => (await tx.scan({ prefix: sourcePrefix('t') })).map(row => row.value));
  assert.deepEqual(actual.filter(record => record.model === 'result').sort((a, b) => a.id < b.id ? -1 : 1), [...expected.generated].sort((a, b) => a.id < b.id ? -1 : 1));
  assert.equal((await engine.read(tx => tx.get(sourceKey('t', causalOutput('D'))))).data.amount, String(BigInt(records[0].data.amount) * 5n));
  await engine.check(); await engine.rebuild(); await store.close();
  store = await open(); engine = createEngine({ store, catalog, tenant: 't' }); await engine.check();
});

test(name + ': original durable receipt recovers committed engine mutations after acknowledgement loss and rejects changed requests', async t => {
  const open = await database(t), catalog = prepareCatalog(referencePathDefinition), records = referencePathRecords();
  let store = await open(); let calls = 0;
  const receipt = { id: 'tenant/operator/create-invoice-path', digest: 'source-request-v1' };
  await assert.rejects(store.transact(async tx => {
    calls++; return mutateInTransaction(tx, catalog, 'tenant', records.map(put));
  }, { receipt, afterCommit() { throw Error('lost acknowledgement'); } }), { code: 'COMMIT_UNKNOWN' });
  await store.close(); store = await open();
  const original = await store.getReceipt(receipt.id); assert.ok(original);
  const replay = await store.transact(() => { calls++; throw Error('must not execute again'); }, { receipt });
  assert.deepEqual(replay, original.result); assert.equal(calls, 1);
  await assert.rejects(store.transact(() => { calls++; }, { receipt: { ...receipt, digest: 'different-request' } }), { code: 'RECEIPT_MISMATCH' });
  assert.equal(calls, 1);
  await assert.rejects(store.transact(() => {}, { receipt, verifyReplay() { throw Object.assign(Error('revoked caller'), { code: 'FORBIDDEN' }); } }), { code: 'FORBIDDEN' });
  assert.equal((await createEngine({ store, catalog, tenant: 'tenant' }).check()).sources, 4);
});

test(name + ': engine receipts forward hooks and replay checking reads the active derived generation', async t => {
  const open = await database(t), catalog = prepareCatalog(referencePathDefinition), records = referencePathRecords();
  const store = await open(), engine = createEngine({ store, catalog, tenant: 'tenant' });
  await engine.mutate(records.map(put)); await engine.rebuild();
  const receipt = { id: 'engine/active-generation', digest: 'exact-request' };
  let calls = 0;
  await assert.rejects(engine.transact(async tx => {
    calls++; return treeAggregate(tx, catalog, { tenant: 'tenant', index: invoiceIndex, partition: ['A'] });
  }, { receipt, afterCommit() { throw Error('acknowledgement lost'); } }), { code: 'COMMIT_UNKNOWN' });
  const expected = BigInt(records.find(record => record.model === 'Tax').data.amount);
  const original = await engine.getReceipt(receipt.id); assert.equal(original.result.balance, expected);
  const recovered = await engine.transact(() => { calls++; throw Error('duplicate'); }, { receipt,
    verifyReplay: async tx => {
      assert.equal((await treeAggregate(tx, catalog, { tenant: 'tenant', index: invoiceIndex, partition: ['A'] })).balance, expected);
      await assert.rejects(tx.set('forbidden', true), { code: 'READ_ONLY' });
    },
  });
  assert.deepEqual(recovered, original.result); assert.equal(calls, 1);
});
}
