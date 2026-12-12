import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { createEngine, createMemoryStore, prepareCatalog, createRootScheduler, effectSubscriptions, effectModels,
  createCredentialCustody, createEffectWorker, acceptEffectInTransaction, createKeyring, prepareAuthority,
  treeAggregate, EFFECT_OWNER_STARTS } from '../src/index.mjs';
import { sourceKey } from '../src/keys.mjs';
import { intent, externalKey } from './effects-fixture.mjs';

async function fixture(tenant, now) {
  const catalog=prepareCatalog({name:'scheduled',version:'1',models:effectModels()});
  const store=createMemoryStore(), engine=createEngine({store,catalog,tenant}), context={tenant,actor:'root'};
  const principal=(id,kind,parents,admin=false)=>({id,kind,parents,active:true,grants:{admin,resources:{Credential:['use']}}});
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
  assert.equal(keys.filter(k=>k.startsWith('node/')).length,2);
  assert.equal(keys.length,12);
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
