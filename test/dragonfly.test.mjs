import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createDragonflyAdvisories, prepareCatalog, createMemoryStore, createEngine, createRootScheduler } from '../src/index.mjs';

// One contribution per nonempty owner queue. Multiple owners can belong
// to a single tenant, and the same resource can exist in two tenants.
const index = ['Job', ['resource', 'owner'], ['created']];
const catalog = prepareCatalog({
  name: 'QueueExample', version: '1',
  models: {
    Job: {
      schema: {
        type: 'object', required: ['resource', 'state'], additionalProperties: false,
        properties: { resource: { type: 'string' }, state: { enum: ['queued', 'done'] } },
      },
      indexes: [{
        version: '1', origin: false, partitionFields: index[1], orderFields: index[2],
        roles: { resource: 'id', owner: 'id', created: 'integer' },
        inputs: { one: 'integer' }, aggregates: { jobs: { monoid: 'sum', input: 'one' } },
      }],
      memberships: [{
        index, slot: 'waiting', when: { field: 'state', in: ['queued'] },
        partition: [{ field: 'resource' }, { header: 'owner' }], order: [{ header: 'createdAt' }],
        inputs: { one: { constant: '1' } }, onMissing: 'reject',
      }],
    },
  },
}, {
  derivedIndexes: [{
    id: 'ownerLoad', consistency: 'eventual', source: { kind: 'index', index },
    partitionFields: ['tenant', 'resource'], orderFields: ['count', 'owner'],
    roles: { tenant: 'id', resource: 'id', count: 'integer', owner: 'id' },
    inputs: { jobs: 'integer' }, aggregates: { jobs: { monoid: 'sum', input: 'jobs' } },
    projection: {
      partition: [{ tenant: true }, { partition: 0 }],
      order: [{ summary: 'size' }, { partition: 1 }],
      inputs: { jobs: { summary: 'size' } },
    },
  }],
});
const put = id => ({
  type: 'put', record: { owner: 'alice', id, tenant: 'A', model: 'Job', createdAt: '1',
    data: { resource: 'mail', state: 'queued' } },
});
const socket = process.env.KV_BASE_DRAGONFLY_SOCKET;
async function fixture(t) {
  const store = createMemoryStore();
  const engine = () => createEngine({ catalog, store, tenant: 'A' });
  let client;
  const values = new Map(), commands = [];
  if (socket) {
    const { createClient } = await import(process.env.KV_BASE_ADVISORY_CLIENT ?? '@redis/client');
    client = createClient({ socket: { path: socket, reconnectStrategy: false } });
    await client.connect();
    t.after(() => client.close());
  }
  const connection = {
    async sendCommand(args) {
      commands.push(args);
      if (client) return client.sendCommand(args);
      const [op, key] = args;
      if (op === 'GETRANGE') return values.get(key)?.slice(0, Number(args[3]) + 1) ?? '';
      if (op === 'EVAL') {
        const [, , , target, expected, value] = args;
        if ((values.get(target) ?? '') !== expected) return 0;
        values.set(target, value);
        return 1;
      }
      if (op === 'DEL') return values.delete(key);
      if (op === 'SET') return values.set(key, args[2]);
      assert.fail('Unexpected cache operation ' + op);
    },
  };
  let now = Date.now();
  const settings = { client: connection, deployment: randomUUID(), clock: () => now, ttlMs: 5000, timeoutMs: 500 };
  const host = options => createDragonflyAdvisories({ ...settings, ...options });
  return { connection, host, commands, engine, clock: settings.clock, advance: ms => { now += ms; } };
}
const load = (host, engine, refresh = false) =>
  host.readPrediction(engine, 'ownerLoad', ['A', 'mail'], { refresh });

test('a shared prediction is scoped, expires and falls back to the durable partition', async t => {
  const f = await fixture(t);
  const a = f.host(), b = f.host(), writer = f.engine(), reader = f.engine();
  assert.equal((await load(a, writer)).aggregates.jobs, '0');
  const zero = await load(b, reader);
  assert.equal(zero.source, 'dragonfly');
  assert.equal(zero.serverId, a.serverId);
  const key = f.commands.at(-1)[1];
  await writer.mutate([put('one')]);
  await writer.derived.reconcileAll();
  assert.equal((await load(b, reader)).aggregates.jobs, '0');
  assert.equal((await reader.derived.readEstimate('ownerLoad', ['A', 'mail'])).estimated.aggregates.jobs, 1n);
  assert.equal((await load(f.host({ deployment: randomUUID() }), reader)).aggregates.jobs, '1');
  f.advance(5000);
  assert.equal((await load(b, reader)).aggregates.jobs, '1');
  assert.equal((await load(a, writer)).source, 'dragonfly');
  assert.equal((await a.readPrediction(writer, 'ownerLoad', ['B', 'mail'])).aggregates.jobs, '0');
  await f.connection.sendCommand(['DEL', key]);
  assert.equal((await load(a, writer)).source, 'kv');
  await f.connection.sendCommand(['SET', key, 'malformed']);
  assert.equal((await load(b, reader)).aggregates.jobs, '1');
  assert.equal((await load(a, writer)).source, 'dragonfly');
  await writer.check({ projectionTenants: ['A'] });
});

test('a delayed refresh cannot replace a newer cache publication', { timeout: 5000 }, async t => {
  const f = await fixture(t);
  const entered = Promise.withResolvers(), release = Promise.withResolvers();
  const a = f.host({ client: {
    async sendCommand(args) {
      if (args[0] === 'EVAL') { entered.resolve(); await release.promise; }
      return f.connection.sendCommand(args);
    },
  } });
  const b = f.host(), writer = f.engine();
  await load(b, writer);
  const late = load(a, f.engine(), true);
  try {
    await entered.promise;
    await writer.mutate([put('one')]);
    await writer.derived.reconcileAll();
    assert.equal((await load(b, writer, true)).aggregates.jobs, '1');
  } finally {
    release.resolve();
    await late;
  }
  const latest = await load(b, writer);
  assert.equal(latest.source, 'dragonfly');
  assert.equal(latest.aggregates.jobs, '1');
});

test('presence publishes just the local observations and stale or invalid evidence is unknown', async t => {
  const f = await fixture(t);
  const a = f.host({ sampleSystem: () => ({ cpuAvailable: 0.55, memoryAvailable: 0.75, secret: 'exclude me' }) });
  const b = f.host();
  assert.notEqual(a.serverId, b.serverId);
  assert.equal(await b.readPresence(a.serverId), null);
  assert.equal(await a.publishPresence(), true);
  const report = await b.readPresence(a.serverId);
  assert.equal(report.cpuAvailable, 0.55);
  assert.equal(report.memoryAvailable, 0.75);
  assert.equal(JSON.stringify(f.commands).includes('exclude me'), false);
  assert.equal(await b.readPresence(b.serverId), null);
  f.advance(5000);
  assert.equal(await b.readPresence(a.serverId), null);
  assert.equal(await f.host({ sampleSystem: () => ({ cpuAvailable: 5, memoryAvailable: 0.1 }) }).publishPresence(), false);
});

test('unavailable cache bounds unresolved commands and never hides a durable read failure', { timeout: 2000 }, async t => {
  const f = await fixture(t);
  let calls = 0;
  const a = f.host({ client: { sendCommand() { calls++; return new Promise(() => {}); } }, timeoutMs: 10, maxInFlight: 1 });
  const e = f.engine();
  await e.mutate([put('one')]);
  await e.derived.reconcileAll();
  for (let i = 0; i < 4; i++) assert.equal((await load(a, e)).aggregates.jobs, '1');
  assert.equal(calls, 1);
  assert.equal(await a.readPresence(a.serverId), null);
  await assert.rejects(load(a, { ...e, derived: { ...e.derived, readEstimate: async () => { throw Error('KV offline'); } } }), /KV offline/);
});

test('only the declared metrics travel and the public report never inherits extra cache fields', async t => {
  const f = await fixture(t);
  const a = f.host();
  const real = f.engine(), large = 9007199254740993123456789n;
  const e = { ...real, derived: { ...real.derived, async readEstimate(...args) {
    const snap = await real.derived.readEstimate(...args);
    snap.estimated.aggregates.jobs = large;
    return snap;
  } } };
  const original = await load(a, e);
  assert.equal(original.aggregates.jobs, large.toString());
  const [, , , key, , value] = f.commands.at(-1);
  const injected = { ...JSON.parse(value), urgent: true, cpuAvailable: 1, source: 'kv' };
  await f.connection.sendCommand(['SET', key, JSON.stringify(injected)]);
  const next = await load(a, e);
  assert.equal(next.aggregates.jobs, large.toString());
  assert.equal(Object.hasOwn(next, 'urgent'), false);
  assert.equal(Object.hasOwn(next, 'cpuAvailable'), false);
  const tiny = f.host({ maxBytes: 16 });
  assert.equal((await load(tiny, e)).source, 'kv');
  assert.equal(f.commands.at(-1)[0], 'GETRANGE');
  assert.equal(f.commands.at(-1)[3], '16');
});

test('an expired source observation is uncertain and is never published', async t => {
  const f = await fixture(t);
  const e = f.engine(), a = f.host();
  const delayed = { ...e, derived: { ...e.derived, async readEstimate(...args) {
    const result = await e.derived.readEstimate(...args);
    f.advance(5000);
    return result;
  } } };
  assert.equal((await load(a, delayed)).uncertain, true);
  assert.equal(f.commands.some(([op]) => op === 'EVAL'), false);
  assert.equal((await load(a, e)).source, 'kv');
  assert.equal((await load(a, e)).source, 'dragonfly');
});

test('loss of cache never hides durable markers or permits a scope outside the eventual graph', async t => {
  const f = await fixture(t);
  const a = f.host({ client: { async sendCommand() { throw Error('cache offline'); } } });
  const e = f.engine();
  await e.mutate([put('one')]);
  const report = await load(a, f.engine());
  assert.equal(report.uncertain, true);
  assert.equal(report.pendingCount, 1);
  assert.equal(report.source, 'kv');
  assert.equal((await e.derived.discoverDirty('ownerLoad')).length, 1);
  await assert.rejects(a.readPrediction(e, 'missing'), { code: 'INVALID_ADVISORY' });
  await assert.rejects(a.readPrediction(e, 'ownerLoad', ['A']), { code: 'INVALID_VALUE' });
  assert.equal(await a.readPresence(a.serverId), null);
});

test('a burst for one prediction shares a cold read and a warm hit without sharing result objects', async t => {
  const f = await fixture(t), a = f.host({ maxInFlight: 1 }), e = f.engine();
  await e.mutate([put('a')]);
  await e.derived.reconcileAll();
  let reads = 0;
  const engine = { ...e, derived: { ...e.derived, readEstimate(...args) {
    reads++;
    return e.derived.readEstimate(...args);
  } } };
  for (const source of ['kv', 'dragonfly']) {
    f.commands.length = 0;
    const results = await Promise.all(Array.from({ length: 64 }, () => load(a, engine)));
    assert.equal(reads, 1);
    assert.deepEqual(f.commands.map(c => c[0]), source === 'kv' ? ['GETRANGE', 'EVAL'] : ['GETRANGE']);
    assert.ok(results.every(r => r.source === source && r.aggregates.jobs === '1' && !r.uncertain));
    results[0].aggregates.jobs = 'changed';
    assert.equal(results[1].aggregates.jobs, '1');
  }
});

test('refresh bypasses a delayed estimate and detaches new readers from the older observation', { timeout: 4000 }, async t => {
  const f = await fixture(t), a = f.host(), e = f.engine();
  const entered = Promise.withResolvers(), release = Promise.withResolvers();
  let reads = 0;
  const engine = { ...e, derived: { ...e.derived, async readEstimate(...args) {
    const row = await e.derived.readEstimate(...args);
    if (++reads === 1) {
      entered.resolve();
      await release.promise;
    }
    return row;
  } } };
  const slow = load(a, engine);
  try {
    await entered.promise;
    await e.mutate([put('a')]);
    await e.derived.reconcileAll();
    assert.equal((await load(a, engine, true)).aggregates.jobs, '1');
    assert.equal((await load(a, engine)).aggregates.jobs, '1');
  } finally {
    release.resolve();
    await slow;
  }
  assert.equal((await load(a, engine)).aggregates.jobs, '1');
  assert.equal(reads, 2);
});

test('a failed shared read cannot poison a retry, another runtime or another partition', async t => {
  const f = await fixture(t), a = f.host({ client: { async sendCommand() { throw Error('offline'); } } });
  const e = f.engine();
  let failed = true, reads = 0;
  const engine = { ...e, derived: { ...e.derived, readEstimate(...args) {
    if (failed && args[1][0] === 'A') {
      reads++;
      throw Error('source unavailable');
    }
    return e.derived.readEstimate(...args);
  } } };
  const [bad1,bad2,good,other] = await Promise.allSettled([
    load(a,engine), load(a,engine), load(a,f.engine()), a.readPrediction(engine,'ownerLoad',['B','mail']),
  ]);
  assert.equal(reads, 1);
  for (const result of [bad1,bad2]) assert.match(result.reason.message, /source unavailable/);
  for (const result of [good,other]) assert.equal(result.value.aggregates.jobs, '0');
  failed = false;
  assert.equal((await load(a, engine)).aggregates.jobs, '0');
});

test('new callers can bypass a stalled shared read after the join deadline', { timeout: 4000 }, async t => {
  const f = await fixture(t), e = f.engine(), a = f.host({ timeoutMs: 100 });
  const start = Promise.withResolvers(), release = Promise.withResolvers();
  let reads = 0;
  const engine = { ...e, derived: { ...e.derived, async readEstimate(...args) {
    if (++reads === 1) { start.resolve(); await release.promise; }
    return e.derived.readEstimate(...args);
  } } };
  const slow = load(a, engine);
  try {
    await start.promise;
    f.advance(100);
    assert.equal((await load(a, engine)).source, 'kv');
    assert.equal(reads, 2);
  } finally {
    release.resolve();
    await slow;
  }
});

test('four adapters each read 64 distinct warm predictions without overflowing to storage', async t => {
  const f = await fixture(t), e = f.engine();
  let reads = 0;
  const engine = { ...e, derived: { ...e.derived, readEstimate(...args) {
    reads++;
    return e.derived.readEstimate(...args);
  } } };
  const hosts = Array.from({ length: 4 }, () => f.host());
  const read = (h, i) => h.readPrediction(engine, 'ownerLoad', ['A', 'mail_' + i]);
  for (let i = 0; i < 64; ++i) await read(hosts[0], i);
  for (const width of [1, 16, 64]) {
    reads = 0;
    f.commands.length = 0;
    const all = await Promise.all(hosts.flatMap(h => Array.from({ length: 64 }, (_, i) => read(h, i % width))));
    assert.equal(reads, 0, 'store reads for ' + width + ' distinct keys per client');
    assert.equal(f.commands.length, width * hosts.length);
    assert.ok(all.every(r => r.source === 'dragonfly' && r.aggregates.jobs === '0'));
  }
});

test('a full advisory queue has a finite deadline and never sends an expired read', { timeout: 3000 }, async t => {
  const f = await fixture(t), e = f.engine();
  const delayed = Promise.withResolvers(), entered = Promise.withResolvers();
  let calls = 0;
  const client = { sendCommand() {
    calls++;
    entered.resolve();
    return delayed.promise;
  } };
  const a = f.host({ client, maxInFlight: 1, maxQueued: 1, timeoutMs: 75 });
  for (const maxQueued of [-1, 0.5, Infinity]) assert.throws(() => f.host({ maxQueued }), { code: 'INVALID_ADVISORY' });
  const read = i => a.readPrediction(e, 'ownerLoad', ['A', String(i)]);
  const running = read(1);
  await entered.promise;
  let finished = false;
  const queued = read(2).then(r => { finished = true; return r; });
  assert.equal((await read(3)).source, 'kv');
  assert.equal(finished, false);
  assert.deepEqual((await Promise.all([running, queued])).map(r => r.source), ['kv','kv']);
  delayed.resolve('');
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(calls, 1);
});

test('queued cache reads drain in order with bounded concurrency, even after an error', { timeout: 4000 }, async t => {
  const entered = Array.from({ length: 4 }, () => Promise.withResolvers());
  const f = await fixture(t), gates = [], a = f.host({
    maxInFlight: 1, maxQueued: 3,
    client: { async sendCommand(args) {
      const gate = Promise.withResolvers();
      entered[gates.length].resolve();
      gates.push(gate);
      await gate.promise;
      return f.connection.sendCommand(args);
    } },
  });
  const finished = [];
  const requests = [0, 1, 2, 3].map(i => a.readPresence('host' + i).then(() => finished.push(i)));
  for (let i = 0; i < 4; ++i) {
    await entered[i].promise;
    assert.equal(gates.length, i + 1);
    if (!i) gates[i].reject(Error('offline'));
    else gates[i].resolve();
  }
  await Promise.all(requests);
  assert.deepEqual(finished, [0,1,2,3]);
});

async function queues(t) {
  const {reportCatalog, reportQueues} = await import('../examples/reports.mjs');
  const index = ['Report',['format','state'],['dueAt']];
  const catalog = prepareCatalog(reportCatalog.definition, { derivedIndexes:[{
    id:'waiting',source:{kind:'index',index},partitionFields:['tenant'],orderFields:['count'],
    roles:{tenant:'id',count:'integer'},inputs:{jobs:'integer'},aggregates:{jobs:{monoid:'sum',input:'jobs'}},
    projection:{partition:[{tenant:true}],order:[{summary:'size'}],inputs:{jobs:{summary:'size'}}},
  }] });
  const f=await fixture(t), store=createMemoryStore();
  const engines=['a','b'].map(tenant=>createEngine({catalog,tenant,store}));
  const add=(engine,id)=>engine.mutate([{type:'put',record:{
    id,tenant:engine.tenant,owner:'operator',model:'Report',createdAt:'1',
    data:{state:'queued',format:'summary',dueAt:'0',values:[5]},
  }}]);
  for(const engine of engines)await add(engine,'first');
  await engines[0].derived.reconcileAll();
  const subscriptions=engines.flatMap(engine=>reportQueues({engine,clock:f.clock}));
  const sampleSystem=()=>({cpuAvailable:0.8,memoryAvailable:0.6});
  function scheduler(placement,options={}) {
    const s=createRootScheduler({subscriptions,concurrency:1,clock:f.clock,sampleSystem,
      placement:{timeoutMs:1000,...placement}, ...options});
    t.after(s.stop);
    return s;
  }
  return {...f,engines,add,scheduler,subscriptions,sampleSystem};
}

test('placement / independent hosts spread the same ready page using live reports',async t=>{
  const f=await queues(t);
  const a=f.host({sampleSystem:f.sampleSystem}), b=f.host({sampleSystem:f.sampleSystem});
  for (const host of [a,b]) assert.equal(await host.publishPresence(),true);
  const hosts=[a,b].map(advisories=>f.scheduler({advisories,peers:()=>[a.serverId,b.serverId]}));
  await Promise.all(hosts.map(s=>s.reconcile()));
  const decisions=await Promise.all(hosts.map(s=>s.dispatch({maxJobs:1})));
  assert.deepEqual(decisions.flat().map(r=>r.tenant).sort(),['a','b']);
  for (const [r] of decisions) assert.equal(r.result.outcomes.length,1);
  for(const engine of f.engines) await engine.check();
});

test('placement / fresh peer predictions can break ties, a stale zero cannot suppress a claim',async t=>{
  const f=await queues(t);
  const publisher=f.host(), reader=f.host();
  const prediction=({tenant})=>({id:'waiting',partition:[tenant]});
  const waiting=engine=>publisher.readPrediction(engine,'waiting',[engine.tenant],{refresh:true});
  await f.add(f.engines[1],'more');
  await f.engines[0].derived.reconcileAll();
  await Promise.all(f.engines.map(waiting));
  const seen=[];
  const s=f.scheduler({advisories:reader,prediction,score:({group,host,prediction})=>{
    seen.push([group.tenant,host.serverId,prediction?.aggregates.jobs,prediction?.source]);
    return Number(prediction?.aggregates.jobs ?? 0);
  }});
  const next=async()=> (await s.dispatch({maxJobs:1}))[0];
  assert.equal((await next()).tenant,'b');
  assert.deepEqual(seen,[['a',reader.serverId,'1','dragonfly'],['b',reader.serverId,'2','dragonfly']]);
  assert.equal((await next()).tenant,'a');
  await f.engines[0].derived.reconcileAll();
  assert.equal((await waiting(f.engines[0])).aggregates.jobs,'0');
  await f.add(f.engines[0],'late');
  await s.flush();
  for (const result of [await next(),await next()])assert.equal(result.result.outcomes.length,1);
  assert.equal((await s.summary()).groups,0);
});

test('placement / a stalled lookup releases the scheduler and repeated dispatch does not stack requests',async t=>{
  const f=await queues(t);
  let calls=0;
  const gate=Promise.withResolvers(),waiting=Promise.withResolvers();
  const advisories={serverId:'here',async readPresence(){
    calls++;
    waiting.resolve();
    await gate.promise;
    return null;
  }};
  const s=f.scheduler({advisories,peers:['elsewhere'],timeoutMs:60});
  const first=s.dispatch({maxJobs:1});
  const started=await Promise.race([waiting.promise.then(()=>true),first.then(()=>false)]);
  assert.ok(started);
  const reclaimed=await s.summary();
  assert.equal(reclaimed.groups,2);
  assert.equal((await first).length,1);
  await f.add(f.engines[0],'extra');
  assert.equal((await s.dispatch({maxJobs:1})).length,1);
  assert.equal(calls,1);
  gate.resolve();
});

test('placement / local capacity is checked after durable counts and priority is never overridden',async t=>{
  const f=await queues(t);
  let cpuAvailable=1, checks=0;
  const requests=[];
  const subscriptions=f.subscriptions.map((entry,i)=>({...entry,priority:i}));
  const s=f.scheduler({advisories:f.host(),peers:()=>{requests.push('read');return [];},
    score:({group})=>group.tenant==='b'?99:0},
  {subscriptions,admitWhen:{cpuAvailable:{gte:0.5}},sampleSystem:()=>{
    if(++checks===2)cpuAvailable=0;
    return {cpuAvailable,memoryAvailable:1};
  }});
  assert.deepEqual(await s.dispatch(),[]);
  assert.equal((await s.summary()).groups,2);
  cpuAvailable=1;
  assert.equal((await s.dispatch())[0].tenant,'a');
  assert.deepEqual(requests,[]);
});

test('placement / ignore a changed row and an expired peer while cache I/O is outstanding',async t=>{
  const f=await queues(t);
  const gate=Promise.withResolvers(),waiting=Promise.withResolvers();
  const observedAt=f.clock();
  let scored=0;
  const advisories={serverId:'here',async readPresence(id){
    waiting.resolve();
    await gate.promise;
    return {serverId:id,observedAt,expiresAt:observedAt+1,...f.sampleSystem()};
  }};
  const s=f.scheduler({advisories,peers:['peer'],score:({host})=>{
    assert.equal(host.serverId,'here');
    scored++;
    return 1;
  }});
  const task=s.dispatch({maxJobs:1});
  await waiting.promise;
  f.advance(2);
  await f.add(f.engines[1],'second');
  await s.flush();
  gate.resolve();
  assert.equal((await task)[0].tenant,'a');
  assert.equal(scored,0);
  await f.add(f.engines[0],'again');
  assert.equal((await s.dispatch({maxJobs:1})).length,1);
  assert.equal(scored,2);
});

test('placement / invalid scores and rejected cache reads fall back to durable execution',async t=>{
  const f=await queues(t);
  const errors=[];
  let count=0;
  const peer={serverId:'local',readPresence(){count++;if(count===1)throw Error('offline');return null;}};
  const s=f.scheduler({advisories:peer,peers:['other'],score:()=>NaN},{onError:err=>errors.push(err.code)});
  for(const trial of [0,1]){
    const [result]=await s.dispatch({maxJobs:1});
    assert.equal(result.result.outcomes.length,1);
    await f.add(f.engines[0],'extra'+trial);
  }
  assert.deepEqual(errors,['SCHEDULER_ERROR','INVALID_SCHEDULE']);
  for(const config of [{peers:['']},{lookahead:10000},{timeoutMs:0},{score:123},{prediction:()=>({})}])
    assert.throws(()=>f.scheduler({advisories:peer,...config}),{code:'INVALID_SCHEDULE'});
});

test('placement / automatic dispatch consults a bounded leading tie and ignores uncertain estimates',async t=>{
  const f=await queues(t);
  const seen=[],done=Promise.withResolvers();
  const subscriptions=f.subscriptions.map(q=>({...q,run:async options=>{
    const result=await q.run(options);
    done.resolve(q.engine.tenant);
    return result;
  }}));
  const advisories={
    serverId:'x',readPresence:assert.fail,readPrediction:async()=>{
      const observedAt=f.clock();
      return { observedAt,expiresAt:observedAt+10,uncertain:true,size:22,aggregates:{jobs:'1000'} };
    },
  };
  const s=f.scheduler({advisories,lookahead:2,prediction:()=>({id:'waiting'}),score:({group,prediction})=>{
    seen.push(prediction);
    return group.tenant==='b'?1:0;
  }},{subscriptions});
  await s.reconcile();
  s.start({maxJobs:1,reconcileMs:60000});
  const timeout=setTimeout(()=>done.reject(Error('automatic work stalled')),5000);
  try {
    assert.equal(await done.promise,'b');
    assert.deepEqual(seen,[undefined,undefined]);
  } finally {clearTimeout(timeout);}
});

test('placement / different priorities can share a wave only within the allowed gap',async t=>{
  for (const gap of [1,2]) {
    const f=await queues(t);
    const peers=[f.host({sampleSystem:f.sampleSystem}),f.host({sampleSystem:f.sampleSystem})];
    for(const peer of peers) await peer.publishPresence();
    const plans=[];
    const gate=Promise.withResolvers();
    t.after(gate.resolve);
    const subscriptions=f.subscriptions.map((q,i)=>({...q,priority:i?1:-1,async run(options){
      plans.push(q.engine.tenant);
      if(plans.length===2)gate.resolve();
      await gate.promise;
      return q.run(options);
    }}));
    const hosts=peers.map((advisories,i)=>f.scheduler({
      advisories, peers:peers.map(p=>p.serverId), maxPriorityGap:gap,
    },{subscriptions:i?[...subscriptions].reverse():subscriptions}));
    const results=await Promise.all(hosts.map(s=>s.dispatch({maxJobs:1})));
    assert.deepEqual(plans.sort(),gap===1?['a','a']:['a','b']);
    assert.equal(results.flat().reduce((n,r)=>n+(r.result?.outcomes.length??0),0),gap===1?1:2);
    for(const e of f.engines)await e.check();
  }
});

test('placement / common work scores survive peer comparison and gated hosts never score', async t=>{
  const f=await queues(t);
  const high={cpuAvailable:0.9,memoryAvailable:0.7}, low={...high,cpuAvailable:0.2};
  const observations=[];
  const hosts=['high','low'].map((serverId,i)=>f.scheduler({
    advisories:{serverId, readPresence:id=>({
      serverId:id, observedAt:f.clock(), expiresAt:f.clock()+50, ...(i ? high : low),
    })},
    peers:['low','high'], maxPriorityGap:1,
    score:({host,group})=>{
      observations.push([host.serverId,group.tenant]);
      return (group.tenant==='a'?10:0)+host.cpuAvailable;
    },
  },{sampleSystem:()=>i?low:high,subscriptions:f.subscriptions.map((q,j)=>({
    ...q, priority:j, admitWhen:j?{cpuAvailable:{gte:0.5}}:undefined,
    run:()=>({outcomes:[true]}),
  }))}));
  // Only one host can take B. Assigning A there would leave the other idle.
  const decisions=await Promise.all(hosts.map(s=>s.dispatch({maxJobs:1})));
  assert.deepEqual(decisions.map(([r])=>r.tenant),['b','a']);
  assert.ok(observations.length);
  assert.ok(observations.every(([id,tenant])=>id!=='low'||tenant!=='b'));
});

test('placement / score multiple aligned signals and include an older queue beyond priority leaders',async t=>{
  const f=await queues(t);
  const {reportQueues}=await import('../examples/reports.mjs');
  const extra=createEngine({tenant:'c',catalog:f.engines[0].catalog,store:createMemoryStore()});
  await f.add(extra,'old');
  const subscriptions=[...f.subscriptions,...reportQueues({engine:extra,clock:f.clock})].map((q,i)=>({...q,priority:i}));
  // Give the lower priority queue an earlier absolute due date.
  for(const e of f.engines)await e.mutate([{type:'put',record:{
    id:'first',tenant:e.tenant,owner:'operator',model:'Report',createdAt:'1',
    data:{state:'queued',format:'summary',dueAt:'10',values:[5]},
  }}]);
  const reads=[],seen=[];
  const observedAt=f.clock();
  const advisories={serverId:'local',readPresence:()=>null,readPrediction:(engine,id)=>{
    reads.push([engine.tenant,id]);
    const signals={a:[10,0],b:[0,10],c:[7,7]};
    return {observedAt,expiresAt:observedAt+100, uncertain:id==='stale',
      size:signals[engine.tenant][id==='jobs'?0:1]};
  }};
  const s=f.scheduler({advisories,lookahead:2,maxPriorityGap:2,
    prediction:()=>['jobs','cost','stale'].map(id=>({id})),
    score:({group,now,prediction,predictions})=>{
      seen.push([group.tenant,group.waitMs===now-group.nextDue,prediction===predictions[0],
        predictions[2],Object.isFrozen(predictions)]);
      return predictions[0].size+predictions[1].size;
    }},{subscriptions});
  const [r]=await s.dispatch({maxJobs:1});
  assert.equal(r.tenant,'c');
  assert.deepEqual(seen,['a','b','c'].map(id=>[id,true,true,undefined,true]));
  assert.equal(reads.length,9);
  assert.equal((await s.dispatch({maxJobs:1}))[0].tenant,'a');
});

test('placement / a host-independent work score is meaningful with fresh peers',async t=>{
  const f=await queues(t);
  const advisories={serverId:'a', readPresence:serverId=>({
    ...f.sampleSystem(),serverId,observedAt:f.clock(),expiresAt:f.clock()+50,
  })};
  const s=f.scheduler({advisories,peers:['z'],score:({group})=>group.tenant==='b'?100:1});
  assert.equal((await s.dispatch({maxJobs:1}))[0].tenant,'b');
});

test('placement / local formulas need no peer service, exclude blocked work and respect the priority boundary',async t=>{
  const f=await queues(t);
  const seen=[];
  const subscriptions=f.subscriptions.map((q,i)=>({...q,priority:i,run:()=>({outcomes:[true]})}));
  const policy={maxPriorityGap:1, score:({group,host})=>{
    seen.push([group.tenant,host.serverId]);
    return Number(group.priority);
  }};
  const local=f.scheduler(policy,{subscriptions});
  assert.equal((await local.dispatch({maxJobs:1}))[0].tenant,'b');
  assert.deepEqual(seen,[['a','local'],['b','local']]);
  seen.length=0;
  const restricted=f.scheduler(policy,{subscriptions:subscriptions.map((q,i)=>({
    ...q, admitWhen:i?{memoryAvailable:{gte:0.8}}:undefined,
  }))});
  assert.equal((await restricted.dispatch({maxJobs:1}))[0].tenant,'a');
  assert.deepEqual(seen,[['a','local']]);
  for(const maxPriorityGap of [-1,1.1,Infinity,null,'1'])
    assert.throws(()=>f.scheduler({...policy,maxPriorityGap}),{code:'INVALID_SCHEDULE'});
  assert.throws(()=>f.scheduler(policy,{dispatchOrder:{fields:['field'],project:()=>[1]}}),{code:'INVALID_SCHEDULE'});
  assert.throws(()=>f.scheduler({...policy,peers:['peer']}),{code:'INVALID_SCHEDULE'});
});

test('placement / evidence reads have bounded fan-out, no queued reads launch after timeout',async t=>{
  const f=await queues(t);
  const release=Promise.withResolvers();
  let running=0,peak=0,started=0;
  const request=async()=>{
    started++;
    peak=Math.max(peak,++running);
    await release.promise;
    running--;
    return null;
  };
  const advisories={serverId:'local',readPresence:request,readPrediction:request};
  const s=f.scheduler({advisories,timeoutMs:30,peers:Array.from({length:64},(_,i)=>'p'+i),
    prediction:()=>Array.from({length:8},(_,i)=>({id:'signal'+i})),score:()=>1});
  assert.equal((await s.dispatch({maxJobs:1}))[0].tenant,'a');
  release.resolve();
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(peak,16);
  assert.equal(started,16);
  assert.equal(running,0);
});

test('placement / spare slots do not immediately duplicate peer claims, and a silent peer cannot strand work',async t=>{
  const f=await queues(t);
  const peers=[f.host({sampleSystem:f.sampleSystem}),f.host({sampleSystem:f.sampleSystem})];
  for (const peer of peers) await peer.publishPresence();
  const hosts=peers.map(advisories=>f.scheduler({advisories,peers:peers.map(p=>p.serverId),maxPriorityGap:1},
    {concurrency:2,retryMs:100,subscriptions:f.subscriptions.map((s,i)=>({...s,priority:i,
      run:()=>({outcomes:[true]})}))}));
  const plans=await Promise.all(hosts.map(s=>s.dispatch({maxJobs:2})));
  assert.deepEqual(plans.flat().map(r=>r.tenant).sort(),['a','b']);
  assert.deepEqual(plans.map(p=>p.length),[1,1]);
  await hosts[0].stop();
  const survivor=hosts[1];
  f.advance(99);
  assert.equal((await survivor.dispatch({maxJobs:2})).length,1);
  f.advance(1);
  assert.deepEqual((await survivor.dispatch({maxJobs:2})).map(r=>r.tenant).sort(),['a','b']);
});

test('placement / heterogeneous slot budgets fill the entire wave without repeating a queue',async t=>{
  const f=await queues(t);
  const {reportQueues}=await import('../examples/reports.mjs');
  const subscriptions=[...f.subscriptions];
  for (const tenant of ['c','d']) {
    const engine=createEngine({tenant,catalog:f.engines[0].catalog,store:createMemoryStore()});
    await f.add(engine,'extra');
    subscriptions.push(...reportQueues({engine,clock:f.clock}));
  }
  const slots=[3,1];
  const members=slots.map(workerSlots=>f.host({sampleSystem:()=>({...f.sampleSystem(),workerSlots})}));
  for(const p of members)await p.publishPresence();
  const hosts=members.map((advisories,i)=>f.scheduler({advisories,peers:members.map(p=>p.serverId),
    score:({host})=>host.serverId===members[1].serverId?1:0},
    {concurrency:slots[i],subscriptions:subscriptions.map(s=>({...s,run:()=>({outcomes:[true]})}))}));
  const plans=await Promise.all(hosts.map(s=>s.dispatch({maxJobs:4})));
  assert.deepEqual(plans.map(p=>p.length),slots);
  assert.deepEqual(plans.flat().map(r=>r.tenant).sort(),['a','b','c','d']);
  assert.equal((await members[0].readPresence(members[1].serverId)).workerSlots,1);
});

test('dispatch / a small queue yields unused job budget to a larger ready peer',async t=>{
  const f=await queues(t);
  for(let i=0;i<2;i++)await f.add(f.engines[1],'extra'+i);
  const s=createRootScheduler({subscriptions:f.subscriptions,concurrency:2,clock:f.clock});
  t.after(s.stop);
  assert.deepEqual((await s.dispatch({maxJobs:4})).map(r=>r.result.outcomes.length),[1,3]);
});

test('placement / use the same fresh reports for scoring even when local CPU has changed',async t=>{
  const f=await queues(t);
  const peers=[f.host({sampleSystem:f.sampleSystem}),f.host({sampleSystem:f.sampleSystem})];
  for(const p of peers)await p.publishPresence();
  const samples=[];
  const hosts=peers.map(advisories=>f.scheduler({advisories,peers:peers.map(p=>p.serverId),
    score:({host})=>{samples.push(host.cpuAvailable);return host.cpuAvailable;}},
    {concurrency:2,sampleSystem:()=>({cpuAvailable:0.1,memoryAvailable:0.6}),
      subscriptions:f.subscriptions.map(s=>({...s,run:()=>({outcomes:[true]})}))}));
  const planned=await Promise.all(hosts.map(s=>s.dispatch({maxJobs:2})));
  assert.deepEqual(planned.flat().map(r=>r.tenant).sort(),['a','b']);
  assert.deepEqual([...new Set(samples)],[0.8]);
  f.advance(5001);
  samples.length=0;
  await hosts[0].dispatch({maxJobs:2});
  assert.deepEqual([...new Set(samples)],[0.1]);
});

test('placement / a stale heartbeat cannot waive current CPU or strand a singleton',async t=>{
  const f=await queues(t);
  const a=f.host({sampleSystem:f.sampleSystem}), b=f.host({sampleSystem:f.sampleSystem});
  for(const p of [a,b])await p.publishPresence();
  const s=f.scheduler({advisories:a,peers:[b.serverId],score:({host})=>Number(host.serverId===b.serverId)},
    {subscriptions:f.subscriptions.slice(0,1),concurrency:2,retryMs:100});
  assert.deepEqual(await s.dispatch(),[]);
  f.advance(99);
  await b.publishPresence();
  assert.deepEqual(await s.dispatch(),[]);
  f.advance(1);
  assert.equal((await s.dispatch())[0].result.outcomes.length,1);
  const gated=f.scheduler({advisories:a,peers:[b.serverId],score:({host})=>Number(host.serverId===a.serverId)},
    {subscriptions:[{...f.subscriptions[1],admitWhen:{cpuAvailable:{gte:0.5}}}],
     sampleSystem:()=>({cpuAvailable:0.1,memoryAvailable:0.6})});
  assert.deepEqual(await gated.dispatch(),[]);
});

test('placement / a capped route keeps its takeover deadline through rediscovery',async t=>{
  const f=await queues(t);
  let entries=[f.subscriptions[0]];
  const serverId='stalled';
  const s=f.scheduler({
    advisories:{serverId:'here',readPresence:()=>({serverId,...f.sampleSystem(),observedAt:f.clock(),expiresAt:f.clock()+2000})},
    peers:[serverId], score:({host})=>Number(host.serverId===serverId),
  },{subscriptions:[],maxDiscoveredGroups:1,discover:()=>entries,retryMs:100});
  assert.deepEqual(await s.dispatch(),[]);
  entries=[];
  await s.reconcile();
  entries=[f.subscriptions[0]];
  await s.reconcile();
  f.advance(100);
  assert.equal((await s.dispatch()).length,1);
});

test('placement / exact ties take turns across full multi-slot waves',async t=>{
  const f=await queues(t);
  const {reportQueues}=await import('../examples/reports.mjs');
  const subscriptions=[...f.subscriptions];
  for (const tenant of ['c','d','e','f']) {
    const engine=createEngine({tenant,catalog:f.engines[0].catalog,store:createMemoryStore()});
    await f.add(engine,'job');
    subscriptions.push(...reportQueues({engine,clock:f.clock}));
  }
  // Keep all six heads continuously ready. Each host only observes its
  // own handlers finishing, with a different local insertion order.
  const names=['left','right'];
  for (const score of [undefined,()=>1]) {
    const hosts=names.map((serverId,i)=>f.scheduler({
      advisories:{serverId,readPresence:id=>({serverId:id,observedAt:f.clock(),expiresAt:f.clock()+1000,...f.sampleSystem()})},
      peers:names,score,
    },{concurrency:2,subscriptions:(i?[...subscriptions].reverse():subscriptions)
      .map(s=>({...s,run:()=>({outcomes:[true]})}))}));
    const counts=new Map();
    for(let wave=0;wave<6;wave++){
      const plan=await Promise.all(hosts.map(h=>h.dispatch({maxJobs:2})));
      const tenants=plan.flat().map(r=>r.tenant);
      assert.equal(tenants.length,4);
      assert.equal(new Set(tenants).size,4);
      for(const tenant of tenants) counts.set(tenant,(counts.get(tenant)??0)+1);
      f.advance(10);
    }
    assert.deepEqual([...counts.values()],[4,4,4,4,4,4]);
  }
});
