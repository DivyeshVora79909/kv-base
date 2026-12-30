import { clusterFile, runtimeFixture, pipelineDefinition } from './helpers/runtime-fixture.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import { createHmac, generateKeyPairSync, sign as signBytes, verify as verifyBytes } from 'node:crypto';
import { mkdtemp,rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createHostBudget, createEngine, createService, createRootScheduler, prepareCatalog, openSqliteStore, webhookModel, createWebhookInbox } from '../src/index.mjs';
import { sourceKey,sourcePrefix } from '../src/keys.mjs';

const provider='gateway', tenant='t', key=Buffer.alloc(32,7);
const str={type:'string'};
const schema=properties=>({type:'object',properties,required:Object.keys(properties),additionalProperties:false});
const payload=schema({account:str,amount:str,status:{enum:['paid','refunded','invalid']}});
const catalog=prepareCatalog({name:'webhook-example',version:'1',models:{
  Payment:{access:true,http:'read',schema:schema({account:str,amount:str,status:{enum:['pending','paid','refunded']},revision:str})},
  Webhook:webhookModel({targets:['Payment'],payload}),
}});
const event=(sequence='1',status='paid')=>({eventId:'receipt-'+sequence,sequence,targetId:'payment',payload:{account:'acct',amount:'60',status}});
const sign=body=>createHmac('sha256',key).update(body).digest('hex');
async function setup(t) {
  const dir=await mkdtemp(join(tmpdir(),'kv-inbox-')), database=join(dir,'test.sqlite');
  const f={database,parses:0,runs:0}, store=openSqliteStore(database);
  const engine=createEngine({tenant,catalog,store});
  const target={id:'payment',owner:'tenant-owner',tenant,createdAt:'0',model:'Payment',
    data:{account:'acct',amount:'60',status:'pending',revision:'0'}};
  await engine.mutate([{type:'put',record:target}]);
  const gateway={key,targetModel:'Payment',sequenceField:'revision',
    parse:body=>{f.parses++;return body;},
    matches:(record,{payload})=>record.data.account===payload.account&&record.data.amount===payload.amount,
    apply:(record,{payload})=>{f.runs++;return {...record.data,status:payload.status};},
  };
  const openInbox=engine=>createWebhookInbox({engine,providers:{gateway},clock:()=>100,checkFence:async()=>{
    if(f.block && ++f.block===3)throw Object.assign(Error('fixture fence'),{code:'RESTORE_FENCED'});
  }});
  const inbox=openInbox(engine);
  const options={engine,identity:{tenant},logins:{},inbox,maxBodyBytes:1024};
  const service=createService(options), {port}=await service.listen();
  const post=async(input,signature,route=provider)=>{
    const body=typeof input==='string'?input:JSON.stringify(input);
    const response=await fetch('http://127.0.0.1:'+port+'/v1/webhooks/'+route,{
      method:'POST',body,headers:{'content-type':'application/json','x-webhook-signature':signature??sign(body)},
    });
    return {status:response.status,body:await response.json()};
  };
  const records=()=>engine.read(async tx=>(await tx.scan({prefix:sourcePrefix(tenant)})).map(r=>r.value));
  const payment=()=>engine.read(tx=>tx.get(sourceKey(tenant,target.id)));
  t.after(async()=>{await service.close();await store.close();await rm(dir,{recursive:true,force:true});});
  return Object.assign(f,{engine,store,inbox,post,records,payment,options,openInbox});
}

test('HMAC is checked over raw bytes before parsing, provider and target are fixed by trusted configuration',async t=>{
  const f=await setup(t), body=JSON.stringify(event());
  for (const [input,sig,route] of [['{',sign(body)],[' '+body,sign(body)],[body,'bad'],[body,sign(body),'unknown']])
    assert.deepEqual(await f.post(input,sig,route),{status:403,body:{error:'FORBIDDEN'}});
  assert.equal(f.parses,0);
  assert.equal((await f.post('{')).status,400);
  assert.equal((await f.post('x'.repeat(1025))).status,413);
  assert.equal((await f.post({...event(),targetId:'other'})).status,403);
  assert.equal((await f.post({...event(),payload:{...event().payload,amount:'20'}})).status,403);
  assert.equal((await f.post(event('1','bad'))).status,400);
  assert.equal((await f.records()).length,1);
  assert.throws(()=>createService({...f.options,writableModels:['Payment']}),{code:'INVALID_SERVICE'});
});

test('failed commit returns no success, repeated authenticated deliveries are idempotent across application',async t=>{
  const f=await setup(t);
  f.block=1;
  assert.equal((await f.post(event())).status,401);
  assert.equal((await f.records()).length,1);
  f.block=0;
  const ok={status:200,body:{accepted:true}};
  assert.deepEqual(await f.post(event()),ok);assert.deepEqual(await f.post(event()),ok);
  assert.equal((await f.post(event('1','refunded'))).status,409);
  assert.equal((await f.payment()).data.status,'pending');
  assert.deepEqual(await f.inbox.drain(provider),{outcomes:['applied']});
  assert.deepEqual(await f.post(event()),ok);
  assert.deepEqual(await f.inbox.drain(provider),{outcomes:[]});
  assert.equal(f.runs,1);
  assert.equal((await f.payment()).data.status,'paid');
  assert.equal((await f.records()).filter(r=>r.model!=='WebhookStateEvent').length,2);
  assert.equal((await f.records()).filter(r=>r.model==='WebhookStateEvent').length,2);
  await f.engine.check();
});

test('a persisted event survives reopen and an older sequence cannot overwrite a newer update',async t=>{
  const f=await setup(t);
  await f.post(event('3','refunded'));
  const store=openSqliteStore(f.database), engine=createEngine({store,catalog,tenant});
  t.after(()=>store.close());
  const inbox=f.openInbox(engine), scheduler=createRootScheduler({subscriptions:inbox.subscriptions(),clock:()=>100});
  t.after(scheduler.stop);
  assert.deepEqual(await scheduler.reconcile(),{roots:1,failed:0});
  assert.equal((await scheduler.summary('webhook/gateway')).count,1n);
  await scheduler.dispatch();
  assert.equal((await f.payment()).data.status,'refunded');
  await f.post(event('2'));
  await scheduler.reconcile();
  await scheduler.dispatch();
  assert.equal(f.runs,1);
  assert.equal((await f.payment()).data.revision,'3');
  assert.deepEqual((await f.records()).filter(r=>r.model==='Webhook').map(r=>r.data.state).sort(),['applied','stale']);
  await engine.check();
});

test('a rejected transition rolls back the domain change, isolates the event and allows independent work',async t=>{
  const f=await setup(t);
  await f.post(event('1','invalid'));
  assert.deepEqual(await f.inbox.drain(provider),{outcomes:['isolated']});
  assert.equal((await f.payment()).data.revision,'0');
  await f.post(event('2'));
  assert.deepEqual(await f.inbox.drain(provider),{outcomes:['applied']});
  await f.engine.check();
});

test('self-hosted FoundationDB dispatches an inbound event after HTTP admission using the same registered roots',
  {skip:!clusterFile && 'Real FoundationDB required'},async t=>{
    const def=pipelineDefinition();
    Object.assign(def.models,catalog.definition.models);
    const f=await runtimeFixture(t,{catalog:prepareCatalog(def)});
    await f.runtime.close();
    const gateway={key,targetModel:'Payment',sequenceField:'revision',parse:input=>input,
      matches:(row,event)=>row.data.account===event.payload.account&&row.data.amount===event.payload.amount,
      apply:(row,event)=>({...row.data,status:event.payload.status})};
    await f.open({webhooks:{gateway}});
    f.bootstrap.sources.push({id:'payment',tenant:'t',model:'Payment',owner:'admin',createdAt:'0',
      data:{account:'acct',amount:'60',status:'pending',revision:'0'}});
    await f.runtime.bootstrap(f.bootstrap);
    await f.start({workerIntervalMs:60000});
    const body=JSON.stringify(event()), url=f.url+'/v1/webhooks/gateway';
    const response=await fetch(url,{method:'POST',body,headers:{'content-type':'application/json','x-webhook-signature':sign(body)}});
    assert.equal(response.status,200);
    assert.deepEqual(await response.json(),{accepted:true});
    const read=()=>f.runtime.engine.read(tx=>tx.get(sourceKey('t','payment')));
    for(let i=0;i<150 && (await read()).data.revision==='0';i++)await new Promise(resolve=>setTimeout(resolve,20));
    assert.equal((await read()).data.status,'paid');
    await f.runtime.engine.check();
  });

test('an asymmetric provider can bind headers and tenant, omit sequence and apply a duplicate once', async t => {
  const f = await setup(t), {privateKey,publicKey} = generateKeyPairSync('ed25519');
  const config = {
    targetModel:'Payment',
    async verify({tenant,provider,headers,body}) {
      const signed = Buffer.concat([Buffer.from(tenant+'/'+provider+'/'),body]);
      body.fill(0);
      return verifyBytes(null,signed,publicKey,Buffer.from(headers['x-receipt'],'base64'));
    },
    parse:event=>event,
    matches:(record,{payload})=>record.data.amount===payload.amount && record.data.account===payload.account,
    apply:(record,{payload})=>({...record.data,status:payload.status}),
  };
  const inbox = createWebhookInbox({engine:f.engine,providers:{gateway:config}});
  assert.throws(()=>createWebhookInbox({engine:f.engine,providers:{gateway:{...config,key}}}),{code:'INVALID_SERVICE'});
  const service = createService({...f.options,inbox}), {port} = await service.listen();
  t.after(()=>service.close());
  const {sequence,...receipt} = event(), body = JSON.stringify(receipt);
  const send = async scope => {
    const signature = signBytes(null,Buffer.from(scope+'/gateway/'+body),privateKey).toString('base64');
    const response = await fetch('http://127.0.0.1:'+port+'/v1/webhooks/gateway',{
      method:'POST',body,headers:{'content-type':'application/json','x-receipt':signature},
    });
    await response.text();
    return response.status;
  };
  assert.equal(await send('other'),403);
  assert.equal((await f.records()).length,1);
  assert.equal(await send(tenant),200);
  assert.equal(await send(tenant),200);
  assert.deepEqual((await inbox.drain('gateway')).outcomes,['applied']);
  assert.deepEqual((await f.payment()).data,{account:'acct',amount:'60',status:'paid',revision:'0'});
  assert.equal(await send(tenant),200);
  assert.deepEqual((await inbox.drain('gateway')).outcomes,[]);
  // Queue occurrence is removed; 2 authoritative WebhookStateEvent history occurrences (pending -> applied) remain.
  assert.equal((await f.engine.check()).occurrences,2);
});

test('built-in inbox uses the webhook reservation and respects an execution-only host', async t => {
  const f = await setup(t);
  await f.post(event('1'));
  for (const lane of ['execution', 'webhook']) {
    const hostBudget = createHostBudget({ slots: 1, lanes: { [lane]: 1 } });
    const s = createRootScheduler({ subscriptions: f.inbox.subscriptions(), hostBudget, clock: () => 100 });
    try {
      const sent = await s.dispatch();
      assert.equal(sent.length, lane === 'webhook' ? 1 : 0);
      assert.equal(f.runs, sent.length);
    } finally { await s.stop(); }
  }
  await f.engine.check();
});
