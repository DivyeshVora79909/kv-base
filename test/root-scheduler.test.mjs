import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { createEngine, createMemoryStore, prepareCatalog, createHostBudget, createRootScheduler, effectSubscriptions, effectModels,
  createCredentialCustody, createEffectWorker, acceptEffectInTransaction, createKeyring, prepareAuthority,
  treeAggregate, EFFECT_OWNER_STARTS } from '../src/index.mjs';
import { sourceKey } from '../src/keys.mjs';
import { intent, externalKey } from './effects-fixture.mjs';

async function fixture(tenant, now) {
  const catalog=prepareCatalog({name:'scheduled',version:'1',models:effectModels()});
  const store=createMemoryStore(), engine=createEngine({store,catalog,tenant}), context={tenant,actor:'root'};
  const principal=(id,kind,parents,admin=false)=>({id,kind,parents,active:true,grants:{admin,resources:{Credential:['read','create','update']}}});
  const policy=prepareAuthority(catalog,{tenant,principals:[principal(tenant,'tenant',[]),principal('root','user',[tenant],true),
    principal('A','group',['root']),principal('B','group',['root'])]});
  const keyring=createKeyring({keys:{root:externalKey},activeKey:'root'}), clock=()=>now.time;
  const custody=createCredentialCustody({catalog,keyring,getAuthority:()=>policy,clock});
  const sent=[];
  const provider=operation=>({version:'1',operation,validate(){},async send({request}){
    sent.push(request.subject??request.text);
    return {status:'accepted',providerId:'ok'};
  }});
  const providers={resend:provider('email.send'),text:provider('sms.send')};
  for (const [id,provider] of [['credential','resend'],['phone','text']])
    await engine.transact(tx=>custody.storeRevision(tx,context,{id,provider,secret:'fixture-only'}));
  const worker=createEffectWorker({engine,custody,providers,clock,leaseMs:10});
  function accept(id,extra={},options={}) {
    const sms=extra.operation==='sms.send'?{provider:'text',credentialId:'phone',request:{to:'+14155550199',text:id}}:{};
    return engine.transact(tx=>acceptEffectInTransaction(tx,catalog,context,{...intent(id),...sms,...extra},{custody,providers,clock}),options);
  }
  const source=id=>engine.read(tx=>tx.get(sourceKey(tenant,'effect:'+id)));
  return {engine,worker,store,accept,source,sent,catalog,clock,custody,context};
}
const schedulerFor=(f,opts={})=>createRootScheduler({subscriptions:effectSubscriptions(f.engine,f.worker),clock:f.clock,...opts});
const empty={groups:0,count:0n,nextDue:null,wake:null};

test('one durable root read serves both views without loading tasks, scanning or writing to the KV',async t=>{
  const now={time:100}, f=await fixture('t',now);
  await f.accept('early',{dueAt:'102'});await f.accept('late',{dueAt:'200'});
  await f.accept('sms',{operation:'sms.send',dueAt:'140'});
  const before=await f.store.read(tx=>tx.scan()), keys=[];
  const engine={...f.engine,read:fn=>f.engine.read(tx=>fn({...tx,get:key=>{keys.push(key);return tx.get(key);},
    scan:()=>assert.fail('no scans'),getMany:()=>assert.fail('no scans or task hydration')}))};
  const scheduler=schedulerFor({...f,engine});t.after(scheduler.stop);
  assert.deepEqual(await scheduler.reconcile(),{roots:10,failed:0});
  assert.equal(keys.filter(k=>k.startsWith('root/')).length,10);
  assert.equal(keys.filter(k=>k.startsWith('node/')).length,0);
  assert.equal(keys.length,10);
  assert.deepEqual(await scheduler.summary(),{groups:2,count:3n,nextDue:102n,wake:102n});
  assert.deepEqual(await scheduler.summary('sms.send'),{groups:1,count:1n,nextDue:140n,wake:140n});
  assert.deepEqual((await scheduler.peek()).map(r=>r.resource),['email.send','sms.send']);
  assert.deepEqual(await f.store.read(tx=>tx.scan()),before);
  await assert.rejects(f.accept('rollback',{dueAt:'100'},{beforeCommit:()=>{throw Error('rejected');}}),/rejected/);
  assert.equal((await scheduler.flush()).roots,0);
  await f.worker.cancel('effect:early');await f.worker.cancel('effect:late');
  assert.equal((await scheduler.flush()).roots,1);
  assert.deepEqual(await scheduler.summary('email.send'),empty);
  assert.equal((await scheduler.summary()).count,1n);
});

test('commit wakeups, resource selection, due time, priority and bounded pages preserve the live task order',async t=>{
  const now={time:100}, f=await fixture('t',now), s=schedulerFor(f);t.after(s.stop);
  await s.reconcile();
  await f.accept('a',{priority:'8',dueAt:'120'});
  await f.accept('z',{priority:'1',dueAt:'120'});
  await f.accept('b',{priority:'1',dueAt:'121'});
  await f.accept('sms',{operation:'sms.send'});
  assert.equal((await s.flush()).roots,2);
  assert.deepEqual(await s.dispatch({resource:'email.send'}),[]);
  await s.dispatch({maxJobs:1});
  assert.deepEqual(f.sent,['sms']);
  now.time=125;
  await s.dispatch({maxJobs:2});
  assert.deepEqual(f.sent,['sms','z','a']);
  assert.equal((await s.summary()).count,1n);
  await s.dispatch();
  assert.deepEqual(f.sent,['sms','z','a','b']);
  assert.deepEqual(await s.summary(),empty);
  await f.engine.check();
});

test('startup, missed notifications, expired leases and another writer deleting a root converge',async t=>{
  const now={time:100}, f=await fixture('t',now);
  const peer=createEngine({store:f.store,catalog:f.catalog,tenant:'t'});
  const s=schedulerFor({...f,engine:peer});t.after(s.stop);
  await s.reconcile();
  await f.accept('x');
  assert.equal((await s.flush()).roots,0);
  assert.deepEqual(await s.summary(),empty);
  await s.reconcile();
  await f.worker.claim('effect:x');
  await s.dispatch(); // stale pending root cannot reclaim a live lease
  assert.deepEqual(f.sent,[]);
  await s.reconcile();
  assert.equal((await s.summary()).nextDue,110n);
  now.time=111;
  await s.dispatch();
  assert.deepEqual(f.sent,['x']);
  await s.reconcile();
  assert.deepEqual(await s.summary(),empty);
  await f.engine.check();
});

test('failed group backs off independently, a capacity callback bounds the total dispatch',async t=>{
  const now={time:1}, a=await fixture('a',now), b=await fixture('b',now), failures=[];
  for (const f of [a,b]) for(const id of ['one','two'])await f.accept(id);
  let fail=true;
  const subscriptions=[...effectSubscriptions(a.engine,{drain:options=>{if(fail)throw Error('unavailable');return a.worker.drain(options);}}),
    ...effectSubscriptions(b.engine,b.worker)];
  const scheduler=createRootScheduler({subscriptions,clock:a.clock,retryMs:10,capacity:({maxJobs})=>Math.min(maxJobs,2),onError:e=>failures.push(e)});
  t.after(scheduler.stop);
  await scheduler.reconcile();
  assert.equal((await scheduler.dispatch()).length,2);
  assert.deepEqual(failures,[{code:'WORKER_ERROR'}]);
  assert.deepEqual(a.sent,[]);assert.equal(b.sent.length,1);
  await scheduler.dispatch();
  assert.equal(b.sent.length,2);
  assert.deepEqual(await scheduler.summary(),{groups:1,count:2n,nextDue:1n,wake:11n});
  now.time=11;fail=false;
  await scheduler.dispatch();
  assert.deepEqual(await scheduler.summary(),empty);
  await a.engine.check();await b.engine.check();
});

test('a failed due-count read cannot monopolize the only worker or lose its retry', async t => {
  const now = { time: 1 }, a = await fixture('a', now), b = await fixture('b', now), errors = [];
  await a.accept('first');
  await b.accept('second');
  let unavailable = true;
  const flaky = {
    ...a.engine,
    read: fn => a.engine.read(tx => fn({
      get(key) {
        if (unavailable && key.startsWith('node/')) throw Error('node unavailable');
        return tx.get(key);
      },
    })),
  };
  const scheduler = createRootScheduler({
    subscriptions: [
      ...effectSubscriptions(flaky, a.worker).map(entry => ({ ...entry, priority: -1 })),
      ...effectSubscriptions(b.engine, b.worker),
    ],
    concurrency: 1, clock: a.clock, retryMs: 10, onError: e => errors.push(e),
  });
  t.after(scheduler.stop);
  assert.deepEqual(await scheduler.dispatch(), []);
  assert.deepEqual((await scheduler.dispatch()).map(job => job.tenant), ['b']);
  assert.equal((await scheduler.summary()).wake, 11n);
  assert.equal(errors.length, 1);
  unavailable = false;
  now.time = 11;
  assert.deepEqual((await scheduler.dispatch()).map(job => job.tenant), ['a']);
  assert.deepEqual(await scheduler.summary(), empty);
});

test('owner and credential start counts are independently checked and expire at the exact open boundary',async t=>{
  const now={time:100}, f=await fixture('t',now), rate={limit:2,ownerLimit:1,windowMs:10};
  for (const [id,owner] of [['one','A'],['two','A'],['three','B']])await f.accept(id,{owner,rate});
  await f.worker.runOne('effect:one');
  assert.equal((await f.worker.runOne('effect:two')).error,'RATE_LIMIT');
  await f.worker.runOne('effect:three');
  assert.deepEqual(f.sent,['one','three']);
  for(const owner of ['A','B']){
    const counts=await f.engine.read(tx=>treeAggregate(tx,f.catalog,{tenant:'t',index:EFFECT_OWNER_STARTS,partition:['credential','1',owner]}));
    assert.equal(counts.starts,1n);
  }
  now.time=110;
  await f.worker.drain();
  assert.deepEqual(f.sent,['one','three','two']);
  await assert.rejects(f.accept('bad',{rate:{...rate,ownerLimit:3}}),{code:'INVALID_EFFECT'});
  await assert.rejects(f.accept('invalid',{dueAt:'300110'}),{code:'INVALID_EFFECT'});
  await f.engine.check();
});

test('automatic scheduler wakes at commit between long reconciliation intervals and stops cleanly',async t=>{
  const now={time:100}, f=await fixture('t',now), s=schedulerFor(f);
  t.after(s.stop);
  s.start({reconcileMs:60000});
  await sleep(30);
  await f.accept('a');
  for(let i=0;i<200&&!f.sent.length;i++)await sleep(10);
  assert.deepEqual(f.sent,['a']);
  await s.stop();
  await f.accept('b');await sleep(30);
  assert.deepEqual(f.sent,['a']);
  await assert.rejects(s.reconcile(),{code:'SERVICE_CLOSED'});
});

test('one queue definition serves both scheduled and direct draining',async()=>{
  const f=await fixture('t',{time:100});
  assert.throws(()=>effectModels({otherLayout:true}),{code:'INVALID_EFFECT'});
  assert.equal(f.catalog.models.Effect.memberships.length,1);
  assert.equal(effectSubscriptions(f.engine,f.worker).length,10);
  await f.accept('direct');
  const scheduler=schedulerFor(f);
  try {
    await scheduler.reconcile();
    assert.equal((await scheduler.summary()).count,1n);
    await f.worker.drain();
    assert.deepEqual(f.sent,['direct']);
    await scheduler.flush();
    assert.deepEqual(await scheduler.summary(),empty);
    await f.engine.check();
  } finally { await scheduler.stop(); }
});

test('a credential can set the shared and per-owner policy, jobs cannot override it or select unrelated owners',async()=>{
  const f=await fixture('t',{time:10}), rate={limit:4,windowMs:3000,ownerLimit:2};
  await f.engine.transact(tx=>f.custody.storeRevision(tx,f.context,{id:'credential',provider:'resend',secret:'rotated',rate}));
  const options={credentialRevision:'2',owner:'A'};
  await assert.rejects(f.accept('override',options),{code:'INVALID_EFFECT'});
  await assert.rejects(f.accept('forged-owner',{...options,rate,owner:'t'}),{code:'FORBIDDEN'});
  await f.accept('policy',{...options,rate});
  assert.deepEqual((await f.source('policy')).data.rate,rate);
  await f.engine.check();
});

test('a commit that arrives during a snapshot remains dirty and a later refresh wins',async t=>{
  const f=await fixture('t',{time:1});
  let notify,resume,hold=true;
  const captured=new Promise(resolve=>{notify=resolve;}),gate=new Promise(resolve=>{resume=resolve;});
  const engine={...f.engine,read:async fn=>{
    const heads=await f.engine.read(fn);
    if(hold){hold=false;notify();await gate;}
    return heads;
  }};
  const s=schedulerFor({...f,engine});t.after(s.stop);
  const earlier=s.reconcile();
  await captured;
  await f.accept('after-snapshot');
  const later=s.flush();
  resume();
  assert.equal((await earlier).roots,10);
  assert.equal((await later).roots,1);
  assert.equal((await s.summary()).count,1n);
});

test('equal due roots rotate with one job per dispatch and a failed tenant snapshot recovers',async t=>{
  const now={time:50},a=await fixture('a',now),b=await fixture('b',now);
  for(const f of [a,b])for(const id of ['first','next'])await f.accept(id);
  let offline=false;
  const engine={...a.engine,read:fn=>offline?Promise.reject(Error('offline')):a.engine.read(fn)};
  const s=createRootScheduler({clock:a.clock,subscriptions:[...effectSubscriptions(engine,a.worker),...effectSubscriptions(b.engine,b.worker)]});
  t.after(s.stop);
  await s.dispatch({maxJobs:1});await s.dispatch({maxJobs:1});
  assert.equal(a.sent.length,1);assert.equal(b.sent.length,1);
  offline=true;
  assert.equal((await s.reconcile()).failed,10);
  assert.deepEqual((await s.peek()).map(r=>r.tenant),['b']);
  offline=false;
  assert.equal((await s.reconcile()).failed,0);
  assert.equal((await s.summary()).count,2n);
});

test('a blocked provider leaves capacity for a later tenant and stop drains admitted work',async t=>{
  const now={time:10}, a=await fixture('a',now), b=await fixture('b',now);
  await a.accept('slow');
  const gate=Promise.withResolvers(), entered=Promise.withResolvers(), delivered=Promise.withResolvers();
  let calls=0;
  const slow={drain:async options=>{
    calls++; entered.resolve(options.maxJobs);
    await gate.promise;
    return a.worker.drain(options);
  }};
  const fast={drain:async options=>{
    const result=await b.worker.drain(options);
    delivered.resolve(options.maxJobs);
    return result;
  }};
  const scheduler=createRootScheduler({clock:a.clock,concurrency:2,subscriptions:[
    ...effectSubscriptions(a.engine,slow),...effectSubscriptions(b.engine,fast),
  ]});
  t.after(async()=>{gate.resolve();await scheduler.stop();});
  const within=async promise=>{
    const controller=new AbortController();
    try {
      return await Promise.race([promise,sleep(5000,null,{signal:controller.signal}).then(()=>assert.fail('worker blocked'))]);
    } finally { controller.abort(); }
  };
  scheduler.start({reconcileMs:60000,maxJobs:2});
  assert.equal(await within(entered.promise),1);
  await b.accept('fast');
  assert.equal(await within(delivered.promise),1);
  assert.deepEqual(b.sent,['fast']);
  assert.deepEqual(a.sent,[]);
  await within(scheduler.reconcile());
  assert.deepEqual(await within(scheduler.dispatch({maxJobs:2})),[]);
  let stopped=false;
  const closing=scheduler.stop().then(()=>{stopped=true;});
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(stopped,false);
  gate.resolve();
  await within(closing);
  assert.equal(calls,1);
  assert.deepEqual(a.sent,['slow']);
});

test('startup builds global and resource orders from one snapshot per tenant with isolated repair',async t=>{
  const clock=()=>400, catalog=prepareCatalog({name:'cold',version:'1',models:{
    Task:{schema:{type:'object',properties:{resource:{type:'string'},due:{type:'string'}},
      required:['resource','due'],additionalProperties:false},
      indexes:[{version:'1',partitionFields:['resource'],orderFields:['due'],
        roles:{resource:'string',due:'integer'},inputs:{time:'integer'},aggregates:{nextDue:{monoid:'min',input:'time'}}}],
      memberships:[{slot:'entry',index:['Task',['resource'],['due']],partition:[{field:'resource'}],
        order:[{field:'due'}],inputs:{time:{field:'due'}},onMissing:'reject'}]},
  }});
  const index=['Task',['resource'],['due']], subscriptions=[], expected=[];
  let offline=true, snapshots=0;
  for(let i=0;i<16;i++){
    const tenant='tenant-'+i, engine=createEngine({tenant,catalog,store:createMemoryStore()});
    const tracked={...engine,read:fn=>{
      snapshots++;
      if(i===5&&offline) throw Error('unavailable');
      return engine.read(fn);
    }};
    const commands=[];
    for(const [j,resource] of ['mail','sms','billing'].entries()){
      const due=String((i*17+j*31)%101);
      const record={id:resource,tenant,owner:'user',createdAt:'0',model:'Task',data:{resource,due}};
      commands.push({type:'put',record});
      expected.push({tenant,resource,due:BigInt(due)});
      subscriptions.push({engine:tracked,index,partition:[resource],resource,run:async()=>{
        await engine.mutate([{type:'delete',id:resource}]);
        return {outcomes:[resource]};
      }});
    }
    await engine.mutate(commands);
  }
  const s=createRootScheduler({subscriptions,clock});t.after(s.stop);
  assert.deepEqual(await s.flush(),{roots:48,failed:3});
  assert.equal(snapshots,16);
  assert.equal((await s.summary()).groups,45);
  offline=false;
  assert.deepEqual(await s.reconcile(),{roots:48,failed:0});
  assert.equal(snapshots,32);
  const check=async resource=>{
    const rows=expected.filter(row=>!resource||row.resource===resource);
    const ordered=rows.map(r=>r.due).sort((a,b)=>Number(a-b));
    assert.deepEqual((await s.peek({resource,limit:64})).map(r=>r.nextDue),ordered);
    assert.deepEqual(await s.summary(resource),{groups:rows.length,count:BigInt(rows.length),nextDue:ordered[0],wake:ordered[0]});
  };
  for(const resource of ['','mail','sms','billing'])await check(resource);
  const [first]=await s.dispatch({maxJobs:1});
  expected.splice(expected.findIndex(row=>row.tenant===first.tenant&&row.resource===first.resource),1);
  await check('');await check(first.resource);
});

test('live registrations drain in isolation and a failed directory fetch cannot evict tenants',async t=>{
  const now={time:10}, a=await fixture('a',now), b=await fixture('b',now);
  await a.accept('a'); await b.accept('b');
  const gate=Promise.withResolvers(), entered=Promise.withResolvers();
  let offline=false, directory=effectSubscriptions(b.engine,b.worker);
  const scheduler=createRootScheduler({clock:a.clock,discover:async function*(){
    yield* directory;
    if (offline) throw Error('interrupted');
  }});
  t.after(async()=>{gate.resolve();await scheduler.stop();});
  const added=effectSubscriptions(a.engine,{drain:async options=>{
    entered.resolve(); await gate.promise; return a.worker.drain(options);
  }});
  await assert.rejects(scheduler.register([...added,added[0]]),{code:'INVALID_SCHEDULE'});
  const dispose=await scheduler.register(added);
  await scheduler.reconcile();
  assert.equal((await scheduler.summary()).groups,2);
  directory=[];offline=true;
  assert.equal((await scheduler.reconcile()).discoveryError,'DISCOVERY_ERROR');
  assert.equal((await scheduler.summary()).groups,2);
  const processing=scheduler.dispatch({maxJobs:1});
  await entered.promise;
  let drained=false;
  const end=dispose().then(()=>{drained=true;});
  assert.deepEqual((await scheduler.peek()).map(r=>r.tenant),['b']);
  assert.equal(drained,false);
  assert.equal((await scheduler.dispatch({maxJobs:2}))[0].tenant,'b');
  gate.resolve();await end;await processing;
  await a.accept('new');
  assert.equal((await scheduler.flush()).roots,0);
  offline=false;
  assert.deepEqual(await scheduler.reconcile(),{roots:0,failed:0});
  assert.deepEqual(await scheduler.summary(),empty);
  await dispose();
});

test('runtime projections keep independent orderings and folds current when only a custom aggregate changes',async t=>{
  const fields={group:{type:'string'},at:{type:'string'},units:{type:'string'}};
  const schema={type:'object',additionalProperties:false,properties:fields,required:Object.keys(fields)};
  const field=field=>({field});
  const declaration=(model,sort,aggregates)=>({
    index:[model,['group'],[sort]], spec:{partitionFields:['group'],orderFields:[sort],version:'1',
      roles:{group:'string',[sort]:'integer'},inputs:{at:'integer',units:'integer'},aggregates},
    binding:{slot:sort,index:[model,['group'],[sort]],partition:[field('group')],order:[field(sort)],
      inputs:{at:field('at'),units:field('units')},onMissing:'reject'},
  });
  const queue=declaration('Task','at',{nextDue:{monoid:'min',input:'at'},weight:{monoid:'sum',input:'units'}});
  const time=declaration('Load','at',{running:{monoid:'prefix',input:'units'}});
  const weight=declaration('Load','units',{latest:{monoid:'max',input:'at'}});
  const catalog=(name,...defs)=>prepareCatalog({name,version:'1',models:{[name]:{
    schema,indexes:defs.map(d=>d.spec),memberships:defs.map(d=>d.binding),
  }}});
  const taskCatalog=catalog('Task',queue), registered=[], runs=[], budgets=[];
  function add(tenant,at) {
    const engine=createEngine({tenant,catalog:taskCatalog,store:createMemoryStore()});
    registered.push({engine,index:queue.index,partition:['job'],resource:'job',run:async()=>{runs.push(tenant);return {outcomes:[]};}});
    return units=>engine.mutate([{type:'put',record:{id:'x',owner:'owner',tenant,model:'Task',createdAt:'0',
      data:{group:'job',at:String(at),units:String(units)}}}]);
  }
  const change=add('a',3);await change(-7);await add('b',6)(2);await add('c',15)(4);
  const scheduler=createRootScheduler({subscriptions:registered,clock:()=>10,jobsPerWorker:2,
    capacity:info=>{budgets.push(info);return info.aggregates.running.sum>0n?3:0;},
    projection:{catalog:catalog('Load',time,weight),model:'Load',
      capacityQuery:({now})=>({index:time.index,partition:['job'],range:{upper:{value:[now]}}}),
      project:({resource,nextDue,aggregates})=>({
      group:resource,at:String(nextDue),units:String(aggregates.weight),
    })}});
  t.after(scheduler.stop);
  assert.deepEqual(await scheduler.reconcile(),{roots:3,failed:0});
  const query={index:time.index,partition:['job']};
  assert.deepEqual((await scheduler.aggregate(query)).running,{sum:-1n,minPrefix:-7n});
  assert.deepEqual(await scheduler.dispatch({maxJobs:4}),[]);
  assert.equal(budgets[0].aggregates.running.sum,-5n);
  await change(8);
  assert.equal((await scheduler.flush()).roots,1);
  assert.deepEqual((await scheduler.aggregate(query)).running,{sum:14n,minPrefix:0n});
  const byWeight={...query,index:weight.index};
  assert.equal((await scheduler.aggregate({...byWeight,range:{lower:{value:['5']}}})).latest,3n);
  const page=await scheduler.window(byWeight,{ranks:{start:0,end:2},limits:{maxOutput:2,maxNodes:60,maxBatches:60,maxBytes:100000,batchKeys:4}});
  assert.deepEqual(page.occurrences.map(o=>o.order[0]),[2n,4n]);
  await scheduler.dispatch({maxJobs:4});
  assert.equal(budgets[1].aggregates.running.sum,10n);
  assert.equal(budgets[0].readyGroups,2);
  assert.equal(budgets[0].queuedInReadyGroups,2n);
  assert.deepEqual(runs,['a']);
});

test('overlapping dispatches count active workers toward the adaptive target',async t=>{
  const now={time:10}, a=await fixture('a',now), b=await fixture('b',now);
  await a.accept('a'); await b.accept('b');
  const entered=Promise.withResolvers(), release=Promise.withResolvers();
  const slow={drain:async()=>{entered.resolve(); await release.promise; return {outcomes:[]};}};
  const scheduler=createRootScheduler({clock:a.clock,concurrency:4,jobsPerWorker:2,
    subscriptions:[...effectSubscriptions(a.engine,slow),...effectSubscriptions(b.engine,slow)]});
  t.after(async()=>{release.resolve();await scheduler.stop();});
  const first=scheduler.dispatch({maxJobs:1});
  await entered.promise;
  const overlaps=['','email.send'].map(resource=>scheduler.dispatch({maxJobs:4,resource}));
  // This read is serialized after both decisions while the first job is active.
  await scheduler.summary();
  release.resolve();
  assert.deepEqual(await Promise.all(overlaps),[[],[]]);
  assert.equal((await first).length,1);
});

test('a fully occupied worker cannot consume the next tenant’s exact due count', async t => {
  const now={time:10}, a=await fixture('a',now), b=await fixture('b',now);
  await a.accept('blocked');
  const entered=Promise.withResolvers(), release=Promise.withResolvers();
  const slow={drain:async()=>{entered.resolve(); await release.promise; return {outcomes:[]};}};
  const scheduler=createRootScheduler({clock:a.clock,concurrency:2,jobsPerWorker:1,
    subscriptions:[...effectSubscriptions(a.engine,slow),...effectSubscriptions(b.engine,b.worker)]});
  t.after(async()=>{release.resolve();await scheduler.stop();});
  const first=scheduler.dispatch({maxJobs:2});
  await entered.promise;
  await b.accept('later');
  // The active worker already has its one job. Both remaining budgets allow B.
  const work=await scheduler.dispatch({maxJobs:2,resource:'email.send'});
  assert.deepEqual(work.map(result=>result.tenant),['b']);
  assert.deepEqual(b.sent,['later']);
  release.resolve();
  await first;
});

test('a new durable operation uses the same credential, lease and queue machinery as messaging',async t=>{
  const tenant='t',context={tenant,actor:'user'},operation='report.render',clock=()=>100;
  const models=effectModels({[operation]:{type:'object',properties:{format:{const:'pdf'}},required:['format'],additionalProperties:false}});
  const catalog=prepareCatalog({name:'reports',version:'1',models}),engine=createEngine({catalog,tenant,store:createMemoryStore()});
  const grants={admin:false,resources:{}};
  const policy=prepareAuthority(catalog,{tenant,principals:[
    {id:tenant,kind:'tenant',parents:[],active:true,grants},
    {id:'user',kind:'user',parents:[tenant],active:true,grants:{admin:true,resources:{Credential:['read','create']}}},
  ]});
  const keyring=createKeyring({keys:{root:externalKey},activeKey:'root'});
  const custody=createCredentialCustody({catalog,keyring,getAuthority:()=>policy,clock});
  const calls=[],providers={reports:{operation,version:'1',validate(){},async send({request}){
    calls.push(request);return {status:'accepted',providerId:'report'};
  }}};
  await engine.transact(tx=>custody.storeRevision(tx,context,{id:'credential',provider:'reports',secret:'private'}));
  const submit=request=>engine.transact(tx=>acceptEffectInTransaction(tx,catalog,context,
    {...intent('report'),provider:'reports',operation,request},{custody,providers,clock}));
  await assert.rejects(submit({format:'unknown'}),{code:'INVALID_RECORD'});
  await submit({format:'pdf'});
  const worker=createEffectWorker({engine,custody,providers,clock}), subscriptions=effectSubscriptions(engine,worker);
  assert.deepEqual([...new Set(subscriptions.map(s=>s.resource))],[operation]);
  const scheduler=createRootScheduler({subscriptions,clock}); t.after(scheduler.stop);
  await scheduler.dispatch({resource:operation});
  assert.deepEqual(calls,[{format:'pdf'}]);
  assert.deepEqual(await scheduler.summary(),empty);
  await engine.check();
});

test('the primary order uses declared root ranks, refreshes changed counts and never advances future work',async t=>{
  const {reportCatalog} = await import('../examples/reports.mjs');
  const index = ['Report',['format','state'],['dueAt']];
  const entries = [], seen = [];
  function add(tenant,priority,at) {
    const engine = createEngine({tenant,store:createMemoryStore(),catalog:reportCatalog});
    entries.push({engine,index,priority,partition:['summary','queued'],resource:'report',
      run:async()=>{seen.push(tenant);return {outcomes:[]};}});
    return id => engine.mutate([{type:'put',record:{
      id,owner:id,tenant,model:'Report',createdAt:'1',data:{format:'summary',state:'queued',dueAt:String(at),values:[]},
    }}]);
  }
  const a=add('a',1,5), b=add('b',1,5), later=add('later',-3,6);
  await a('1'); await b('1'); await b('2'); await later('1');
  const scheduler = createRootScheduler({
    subscriptions:entries,clock:()=>5,concurrency:1,jobsPerWorker:1,
    dispatchOrder:{fields:['class','largestFirst'],project:({priority,count})=>[priority,-count]},
  });
  t.after(scheduler.stop);
  await scheduler.dispatch({maxJobs:1});
  await a('2'); await a('3');
  await scheduler.dispatch({maxJobs:1,resource:'report'});
  assert.deepEqual(seen,['b','a']);
  assert.equal((await scheduler.summary()).count,6n);
  assert.throws(()=>createRootScheduler({dispatchOrder:{fields:['wake'],project:()=>[1]}}),{code:'INVALID_SCHEDULE'});
});

test('adaptive sizing counts only the due prefix of selected queues without reading any tasks', async t => {
  const { reportCatalog } = await import('../examples/reports.mjs');
  const index = ['Report', ['format', 'state'], ['dueAt']],
    partition = ['summary', 'queued'];
  const now = { time: 5 },
    budgets = [],
    jobs = [],
    subscriptions = [];
  let nodeReads = 0;
  for (const tenant of ['a', 'b']) {
    const engine = createEngine({ tenant, store: createMemoryStore(), catalog: reportCatalog });
    await engine.mutate(
      Array.from({ length: 128 }, (_, i) => ({
        type: 'put',
        record: {
          tenant,
          id: String(i),
          model: 'Report',
          owner: String(i),
          createdAt: '0',
          data: { format: 'summary', state: 'queued', dueAt: i < 2 ? '5' : '9', values: [] },
        },
      })),
    );
    const tracked = {
      ...engine,
      read: fn =>
        engine.read(tx =>
          fn({
            get: key => {
              assert.ok(!key.startsWith('source/'));
              if (key.startsWith('node/')) nodeReads++;
              return tx.get(key);
            },
          }),
        ),
    };
    subscriptions.push({
      engine: tracked,
      index,
      partition,
      resource: 'report',
      run: async ({ maxJobs }) => {
        jobs.push(maxJobs);
        return { outcomes: [1] };
      },
    });
  }
  const scheduler = createRootScheduler({
    subscriptions,
    clock: () => now.time,
    concurrency: 2,
    jobsPerWorker: 4,
    capacity: info => {
      budgets.push(info);
      return info.maxJobs;
    },
  });
  t.after(scheduler.stop);
  await scheduler.dispatch({ maxJobs: 20 });
  assert.deepEqual(jobs, [2]);
  assert.equal(budgets[0].queuedInReadyGroups, 256n);
  assert.equal(budgets[0].selectedGroups, 2);
  assert.equal(budgets[0].selectedDue, 4n);
  assert.equal(budgets[0].unorderedGroups, 0);
  assert.ok(nodeReads > 0 && nodeReads <= 18);
  now.time = 9;
  await scheduler.dispatch({ maxJobs: 20 });
  assert.equal(budgets[1].selectedDue, 256n);
  assert.deepEqual(jobs, [2, 10, 10]);
});

test('priority orders the entire ready prefix, with exact ties and a strict time boundary', async t => {
  const { reportCatalog: catalog } = await import('../examples/reports.mjs');
  const store = createMemoryStore(),
    subscriptions = [],
    jobs = [],
    expected = [];
  const index = ['Report', ['format', 'state'], ['dueAt']];
  for (let i = 0; i < 97; i++) {
    const tenant = 't' + i,
      engine = createEngine({ tenant, store, catalog });
    const due = i === 95 ? 49 : i === 96 ? 51 : (i * 13) % 61;
    const priority = i >= 95 ? -Number.MAX_SAFE_INTEGER : i % 5;
    const secondary = i === 96 ? -Number.MAX_SAFE_INTEGER : i === 95 ? Number.MAX_SAFE_INTEGER : i % 3;
    const record = {
      id: 'job',
      tenant,
      model: 'Report',
      owner: 'x',
      createdAt: '1',
      data: { format: 'summary', state: 'queued', dueAt: String(due), values: [] },
    };
    await engine.mutate([{ type: 'put', record }]);
    subscriptions.push({
      engine,
      index,
      partition: ['summary', 'queued'],
      priority,
      resource: 'render',
      run: async options => {
        jobs.push([tenant, options.maxJobs]);
        return { outcomes: [1] };
      },
    });
    if (due <= 50) expected.push({ tenant, priority, secondary, due, i });
  }
  const scheduler = createRootScheduler({
    subscriptions,
    concurrency: 50,
    clock: () => 50,
    dispatchOrder: {
      fields: ['important', 'secondary'],
      project: ({ priority, tenant }) => [
        priority,
        tenant === 't96'
          ? -Number.MAX_SAFE_INTEGER
          : tenant === 't95'
            ? Number.MAX_SAFE_INTEGER
            : Number(tenant.slice(1)) % 3,
      ],
    },
  });
  t.after(scheduler.stop);
  expected.sort((a, b) => a.priority - b.priority || a.secondary - b.secondary || a.due - b.due || a.i - b.i);
  await scheduler.dispatch({ maxJobs: 100, resource: 'render' });
  assert.equal(jobs[0][0], 't95');
  assert.deepEqual(
    jobs,
    expected.slice(0, 50).map(({ tenant }) => [tenant, 1]),
  );
});

test('a blocked directory publishes an early batch and only a complete pass removes missing roots', async t => {
  const now = { time: 10 },
    a = await fixture('a', now),
    b = await fixture('b', now);
  await a.accept('a');
  await b.accept('b');
  const group = f =>
    effectSubscriptions(f.engine, f.worker).find(
      x => x.partition[0] === 'email.send' && x.partition[1] === 'pending',
    );
  const gate = Promise.withResolvers(),
    entered = Promise.withResolvers();
  let phase = 0;
  const s = createRootScheduler({
    clock: a.clock,
    reconcileBatchSize: 1,
    discover: async function* () {
      yield group(a);
      if (phase === 0) {
        entered.resolve();
        await gate.promise;
        yield group(b);
      }
      if (phase === 1) throw Error('directory interrupted');
    },
  });
  t.after(() => {
    gate.resolve();
    return s.stop();
  });
  const pass = s.reconcile();
  await entered.promise;
  assert.equal(s.progress().running, true);
  assert.equal((await s.summary()).count, 1n);
  assert.equal((await s.summary('email.send')).groups, 1);
  await s.dispatch({ maxJobs: 1 });
  assert.deepEqual(a.sent, ['a']);
  gate.resolve();
  await pass;
  assert.equal((await s.summary()).count, 1n);
  phase = 1;
  assert.equal((await s.reconcile()).discoveryError, 'DISCOVERY_ERROR');
  assert.equal(s.progress().complete, false);
  assert.equal((await s.summary()).count, 1n);
  phase = 2;
  await s.reconcile();
  assert.equal(s.progress().removed, 1);
  assert.equal((await s.summary()).count, 0n);
});

test('dispatch sizes work from exact selected counts even with a large unrelated ready backlog', async t => {
  const { reportCatalog: catalog } = await import('../examples/reports.mjs');
  const store = createMemoryStore(),
    subscriptions = [],
    budgets = [],
    jobs = [];
  for (const [i, tenant] of ['first', 'second', 'other'].entries()) {
    const engine = createEngine({ tenant, catalog, store });
    await engine.mutate(
      Array.from({ length: i === 2 ? 101 : 1 }, (_, j) => ({
        type: 'put',
        record: {
          id: String(j),
          tenant,
          model: 'Report',
          owner: String(j),
          createdAt: '0',
          data: { format: 'summary', state: 'queued', dueAt: j === 0 ? '1' : '200', values: [] },
        },
      })),
    );
    subscriptions.push({
      engine,
      index: ['Report', ['format', 'state'], ['dueAt']],
      partition: ['summary', 'queued'],
      resource: 'report',
      priority: i,
      run: async options => {
        jobs.push([tenant, options.maxJobs]);
        return { outcomes: [1] };
      },
    });
  }
  const s = createRootScheduler({
    clock: () => 10,
    subscriptions,
    concurrency: 2,
    jobsPerWorker: 2,
    capacity: info => {
      budgets.push(info);
      return 10;
    },
  });
  t.after(s.stop);
  await s.dispatch({ maxJobs: 10 });
  assert.equal(budgets[0].queuedInReadyGroups, 103n);
  assert.equal(budgets[0].selectedDue, 2n);
  assert.deepEqual(jobs, [['first', 1]]);
});

test('reconciliation paces subsequent passes, manual repair expedites a pass and stop interrupts sleep', async t => {
  const { reconciliation } = await import('../src/reconciliation.mjs');
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const steps = [];
  const loop = reconciliation({
    walk: async pass => {
      for (let i = 0; i < 3 && !pass.signal.aborted; i++) {
        steps.push([pass.id, i]);
        await pass.checkpoint(1);
      }
    },
    report: assert.fail,
  });
  const turn = () => new Promise(resolve => setImmediate(resolve));
  loop.start(60000);
  await loop.reconcile();
  assert.equal(loop.progress().complete, true);
  assert.equal(loop.progress().batches, 3);
  t.mock.timers.tick(19999);
  assert.equal(loop.progress().running, false);
  t.mock.timers.tick(1);
  await turn();
  await turn();
  assert.deepEqual(steps.at(-1), [2, 0]);
  assert.equal(loop.progress().running, true);
  await loop.reconcile();
  assert.deepEqual(steps.at(-1), [2, 2]);
  t.mock.timers.tick(20000);
  await turn();
  await turn();
  assert.deepEqual(steps.at(-1), [3, 0]);
  await loop.stop();
  assert.deepEqual(steps.at(-1), [3, 0]);
  assert.equal(loop.progress().complete, false);
  assert.equal(loop.progress().running, false);
});

test('a partial page from a slow iterator is visible and shutdown cancels the pending read', async t => {
  const now = { time: 10 },
    a = await fixture('a', now),
    b = await fixture('b', now);
  await a.accept('one');
  await b.accept('two');
  const entered = Promise.withResolvers();
  let closed = false;
  const s = createRootScheduler({
    clock: a.clock,
    discover: async function* ({ signal }) {
      try {
        for (const f of [a, b])
          yield effectSubscriptions(f.engine, f.worker).find(
            x => x.partition[0] === 'email.send' && x.partition[1] === 'pending',
          );
        entered.resolve();
        await new Promise(resolve => signal.addEventListener('abort', resolve, { once: true }));
      } finally {
        closed = true;
      }
    },
  });
  t.after(s.stop);
  const pass = s.reconcile();
  await entered.promise;
  await new Promise(resolve => setImmediate(resolve));
  await new Promise(resolve => setImmediate(resolve));
  assert.equal((await s.summary()).count, 2n);
  assert.equal(s.progress().batches, 1);
  assert.equal(s.progress().running, true);
  await s.stop();
  await pass;
  assert.equal(closed, true);
  assert.equal(s.progress().complete, false);
});

test('two schedulers share the last worker slot and release it even on a failed handler', async t => {
  const now = { time: 10 }, a = await fixture('a', now), b = await fixture('b', now);
  await a.accept('a'); await b.accept('b');
  const hostBudget = createHostBudget({ slots: 2, repairReserve: 1 });
  const entered = Promise.withResolvers(), resume = Promise.withResolvers();
  const worker = { drain: async () => { entered.resolve(); await resume.promise; throw Error('provider'); } };
  const one = schedulerFor({ ...a, worker }, { hostBudget }), two = schedulerFor(b, { hostBudget });
  t.after(async () => { resume.resolve(); await Promise.all([one.stop(), two.stop()]); });
  const work = one.dispatch();
  await entered.promise;
  assert.deepEqual(await two.dispatch(), []);
  assert.equal(hostBudget.available('repair'), 1);
  const release = hostBudget.tryAcquire('repair');
  assert.deepEqual(hostBudget.state(), { slots: 2, execution: 1, repair: 1 });
  resume.resolve();
  assert.equal((await work)[0].error, 'WORKER_ERROR');
  assert.equal((await two.dispatch()).length, 1);
  assert.deepEqual(b.sent, ['b']);
  release();
  assert.deepEqual(hostBudget.state(), { slots: 2, execution: 0, repair: 0 });
});

test('capacity can disappear while exact queue counts are in flight', async t => {
  const now = { time: 10 }, f = await fixture('a', now);
  await f.accept('one');
  const hostBudget = createHostBudget({ slots: 1 });
  const counting = Promise.withResolvers(), resume = Promise.withResolvers();
  let pause = false;
  const engine = { ...f.engine, async read(fn, opts) {
    const result = await f.engine.read(fn, opts);
    if (pause) {
      pause = false;
      counting.resolve();
      await resume.promise;
    }
    return result;
  } };
  const scheduler = schedulerFor({ ...f, engine }, { hostBudget });
  t.after(async () => { resume.resolve(); await scheduler.stop(); });
  await scheduler.reconcile();
  pause = true;
  const work = scheduler.dispatch();
  await counting.promise;
  const release = hostBudget.tryAcquire('repair');
  resume.resolve();
  assert.deepEqual(await work, []);
  assert.deepEqual(f.sent, []);
  release();
  await scheduler.dispatch();
  assert.deepEqual(f.sent, ['one']);
});

test('bounded discovery keeps ready rank ahead of sleepers and rotates peers across unordered passes', async t => {
  const { scannedRoot } = await import('../src/root-scheduler.mjs');
  const { reportCatalog:catalog } = await import('../examples/reports.mjs');
  const index = ['Report',['format','state'],['dueAt']], partition = ['summary','queued'];
  const queued = (tenant, nextDue, priority = 0) => ({
    engine: { tenant, catalog, read: assert.fail }, resource:'report', priority, partition, index, run: assert.fail,
    [scannedRoot]: {head:'row',partition,size:1,aggregates:{nextDue}},
  });
  let entries = Array.from({length:1024}, (_,i) => queued('t' + i,BigInt(2000 - i)));
  const config = {discover:() => entries, clock:() => 100, reconcileBatchSize:17};
  const s = createRootScheduler({...config,maxDiscoveredGroups:3});
  t.after(s.stop);
  assert.deepEqual(await s.reconcile(),{roots:1024,failed:0});
  assert.deepEqual((await s.peek()).map(g => g.wake),[977n,978n,979n]);
  assert.equal(s.progress().residentGroups,3);
  const ready = Array.from({length:9}, (_,i) => queued('ready'+i,10n));
  entries.push(...ready, queued('urgent',100n,-1));
  const seen = new Set();
  for(let i=0;i<6;i++){
    entries.reverse();
    const {failed} = await s.reconcile();
    assert.equal(failed,0);
    const current = (await s.peek()).map(g => g.tenant);
    assert.equal(current.length,3);
    assert.ok(current.includes('urgent'));
    current.forEach(id=>seen.add(id));
  }
  assert.equal(seen.size,10);
  for(const size of [0,1.5,-1,null])
    assert.throws(()=>createRootScheduler({...config,maxDiscoveredGroups:size}),{code:'INVALID_SCHEDULE'});
});

test('bounded discovery releases watchers, including empty roots, and excludes fixed registrations from the cap',async t=>{
  const { reportCatalog:catalog } = await import('../examples/reports.mjs');
  const index = ['Report',['format','state'],['dueAt']], partition = ['summary','queued'];
  let watching = 0;
  const make = (tenant, nextDue) => ({
    engine:{tenant,catalog,subscribeIndex(){watching++;return ()=>watching--;},
      read:fn=>fn({get:()=>nextDue===null ? undefined : {head:'row',partition,size:1,aggregates:{nextDue}}})},
    resource:'report',index,partition,run:assert.fail,
  });
  const list = [make('far',30n),make('absent',null),make('soon',20n)];
  const s = createRootScheduler({discover:()=>list,maxDiscoveredGroups:1,
    subscriptions:[make('fixed',90n)],clock:()=>0,reconcileBatchSize:1});
  t.after(s.stop);
  for(let i=0;i<4;i++){
    await s.reconcile();
    assert.deepEqual((await s.peek()).map(g=>g.tenant),['soon','fixed']);
    assert.equal(watching,2);
  }
  await s.stop();
  assert.equal(watching,0);
});

test('bounded discovery checks the live header when deletions during a slow pass exceed the hint budget', async t=>{
  const {scannedRoot} = await import('../src/root-scheduler.mjs');
  const {reportCatalog:catalog} = await import('../examples/reports.mjs');
  const partition=['summary','queued'], index=['Report',['format','state'],['dueAt']];
  let reads=0;
  const stale=tenant=>({
    engine:{tenant,catalog,read:fn=>fn({get(){reads++;return undefined;}})},
    partition,index,resource:'report',run:assert.fail,
    [scannedRoot]:{head:'old',partition,size:1,aggregates:{nextDue:0n}},
  });
  const gate=Promise.withResolvers(), entered=Promise.withResolvers();
  const s=createRootScheduler({maxDiscoveredGroups:1,reconcileBatchSize:1,
    discover:async function*(){
      entered.resolve();
      await gate.promise;
      yield stale('a');
      yield stale('b');
    },
  });
  t.after(()=>{gate.resolve();return s.stop()});
  const pass=s.reconcile();
  await entered.promise;
  await s.announce([stale('a')]);
  await s.announce([stale('b')]);
  gate.resolve();
  await pass;
  assert.equal(reads,3);
  assert.deepEqual(await s.peek(),[]);
});

test('bounded discovery lets another ready queue through after an unavailable worker condition',async t=>{
  const now={time:10},a=await fixture('a',now),b=await fixture('b',now);
  for (const f of [a,b]) await f.accept('queued');
  const queue=f=>effectSubscriptions(f.engine,f.worker).find(x=>x.partition[0]==='email.send'&&x.partition[1]==='pending');
  const entries=[{...queue(a),priority:-1,admitWhen:{cpuAvailable:{gte:0.9}}},{...queue(b),priority:1}];
  const s=createRootScheduler({discover:()=>entries,clock:a.clock,maxDiscoveredGroups:1,retryMs:1,
    sampleSystem:()=>({cpuAvailable:0.5})});
  t.after(s.stop);
  await s.reconcile();
  assert.deepEqual(await s.dispatch(),[]);
  now.time+=100;
  await s.reconcile();
  assert.deepEqual((await s.dispatch()).map(r=>r.tenant),['b']);
  assert.deepEqual(a.sent,[]);
});

test('retry window bounds failure history without allowing early reads under overload', async t => {
  const {scannedRoot} = await import('../src/root-scheduler.mjs');
  const {reportCatalog:catalog} = await import('../examples/reports.mjs');
  let now = 1, reads = 0, entry;
  const partition = ['summary','queued'];
  function queue(tenant) {
    return {
      engine:{tenant,catalog,read(){ reads++; throw Error('unavailable'); }},
      partition, index:['Report',['format','state'],['dueAt']], resource:'report', run:assert.fail,
      [scannedRoot]:{head:'row',partition,size:1,aggregates:{nextDue:0n}},
    };
  }
  const s = createRootScheduler({maxDiscoveredGroups:1, retryMs:1000, clock:()=>now, discover:()=>[entry]});
  t.after(s.stop);
  async function attempt(tenant) {
    entry = queue(tenant);
    await s.reconcile();
    await s.dispatch({maxJobs:1});
  }
  for (let i=0; i<257; i++, now++) await attempt('failed'+i);
  assert.equal(reads,257);
  assert.equal(s.progress().retrySlots,256);
  assert.equal(s.progress().retryOverflows,1);
  now = 1000;
  await attempt('failed0');
  assert.equal(reads,257);
  now = 1001;
  await attempt('failed0');
  assert.equal(reads,258);
  // The last retained deadline remains 1257, independently of the floor.
  now = 1256;
  await attempt('failed256');
  assert.equal(reads,258);
  now = 1257;
  await attempt('failed256');
  assert.equal(reads,259);
  assert.equal(s.progress().retrySlots,256);
});
