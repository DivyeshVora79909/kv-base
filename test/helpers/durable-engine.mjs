import { createKeyring,createTenantHost } from '../../src/index.mjs';
import { reportCatalog,reportQueues,enrollment } from '../../examples/reports.mjs';
import { catalog as bulkCatalog, entry, tenant as bulkTenant, index as bulkIndex } from './bulk-entries.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import { prepareCatalog, createEngine, settlementOracle, treeAggregate } from '../../src/index.mjs';
import { mutateInTransaction } from '../../src/mutate.mjs';
import { sourcePrefix, sourceKey } from '../../src/keys.mjs';
import { referencePathDefinition, referencePathRecords, invoiceIndex } from '../../examples/reference-path.mjs';
import { causalDefinition, causalCalculations, causalDiamond, causalOutput } from '../../examples/causal.mjs';


export function registerDurableEngineConformance(name, database) {
const put = record => ({ type: 'put', record });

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
