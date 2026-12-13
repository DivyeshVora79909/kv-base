import test from 'node:test';
import assert from 'node:assert/strict';
import { ownerKey, ownerPrefix, sourcePrefix } from '../src/keys.mjs';
import { createEngine, prepareCatalog, createMemoryStore } from '../src/index.mjs';
import { authorityStore } from '../src/authority-store.mjs';
import { prepareAuthority, permitsRecord, resolveRequestAuthority } from '../src/authority.mjs';

const catalog=prepareCatalog({name:'groups',version:'1',models:{Invoice:{
  access:true,schema:{type:'object',properties:{},additionalProperties:false},
}}});
const node=(id,parents,kind='group')=>({id,parents,kind,active:true,grants:{admin:id==='user',resources:{Invoice:['read']}}});

test('one-way closure matches plain graph traversal after simultaneous rewiring, reordering and deletion',async()=>{
  const tenant='t', store=createMemoryStore(), graph=authorityStore(catalog,tenant,'test/',id=>'credential/'+id);
  const facts=new Map([node('t',[],'tenant'),node('user',['t'],'user')].map(row=>[row.id,row]));
  const policy=prepareAuthority(catalog,{tenant,principals:[...facts.values()]});
  await store.transact(async tx=>{await tx.set('credential/user',true);await graph.initialize(tx,policy);});
  let seed=8274;
  const random=n=>((seed=(Math.imul(seed,1664525)+1013904223)>>>0)>>>6)%n;
  const ids=Array.from({length:18},(_,i)=>'group'+i);
  for (let round=0;round<26;round++) {
    const put=[];
    for (const [pos,id] of ids.entries()) {
      if (round && random(3)) continue;
      const pool=['user','t',...ids.slice(0,pos)];
      const parents=[...new Set(Array.from({length:1+random(4)},()=>pool[random(pool.length)]))];
      const edit=node(id,parents); put.unshift(edit); facts.set(id,edit);
    }
    await store.transact(tx=>graph.change(tx,{put}));
    await store.read(async tx=>{
      await graph.check(tx);
      for (const actor of facts.keys()) {
        const expect=new Set(), pending=[actor];
        while(pending.length) {
          const parent=pending.pop();
          for (const row of facts.values()) if (!expect.has(row.id) && row.parents.includes(parent)) {
            expect.add(row.id);pending.push(row.id);
          }
        }
        assert.deepEqual(new Set((await graph.resolve(tx,actor)).descendants),expect);
      }
    });
  }
  const observed=await store.read(async tx=>{
    const scope=await resolveRequestAuthority(tx,catalog,{tenant,actor:'user'},graph.authority);
    const invoice={tenant,model:'Invoice',owner:ids.at(-1)};
    const permitted=await permitsRecord(scope,invoice,'read');
    assert.equal(await permitsRecord(scope,invoice,'read'),permitted);
    const {metrics}=tx.inspect();
    assert.equal(metrics.scans,0);
    assert.equal(metrics.gets,3); // enrollment, principal, specific pair
    return permitted;
  });
  assert.equal(observed,(await store.read(tx=>graph.resolve(tx,'user'))).descendants.includes(ids.at(-1)));
  await store.transact(tx=>graph.change(tx,{remove:ids}));
  assert.deepEqual((await store.read(graph.check)).principals,2);
  const [pair]=await store.read(tx=>tx.scan({prefix:'test/graph/dominates/'}));
  await store.transact(tx=>tx.set(pair.key,{...pair.value,support:2}));
  await assert.rejects(store.read(graph.check),{code:'CORRUPT_IDENTITY'});
});

test('owner removal probes a single owner prefix and survives transfer and index rebuild', async () => {
  const tenant = 't', store = createMemoryStore(), engine = createEngine({store, catalog, tenant});
  const graph = authorityStore(catalog,tenant,'test/',id=>'credential/'+id);
  const principals = [node('t',[],'tenant'),node('user',['t'],'user'),node('leaf',['user'])];
  await engine.transact(async tx => {
    await tx.set('credential/user',true);
    await graph.initialize(tx,prepareAuthority(catalog,{tenant,principals}));
  });
  const invoice = {tenant,model:'Invoice',owner:'leaf',createdAt:'0',id:'invoice',data:{}};
  await engine.mutate([invoice,...Array.from({length:100},(_,i)=>({...invoice,id:String(i),owner:'user'}))]
    .map(record=>({type:'put',record})));
  const probes = [];
  const remove = () => engine.transact(tx=>graph.change({
    ...tx, scan(options) {
      assert.ok(options?.prefix && !options.prefix.startsWith(sourcePrefix(tenant)));
      if (options.prefix.startsWith('owner/')) probes.push(options);
      return tx.scan(options);
    },
  },{remove:['leaf']}));
  await assert.rejects(remove(), {code:'INVALID_AUTHORITY'});
  await engine.transact(tx=>tx.delete(ownerKey(catalog,invoice)));
  await assert.rejects(engine.check(), {code:'INTEGRITY'});
  await engine.rebuild();
  await assert.rejects(remove(), {code:'INVALID_AUTHORITY'});
  await engine.mutate([{type:'put',record:{...invoice,owner:'user'}}]);
  await remove();
  assert.deepEqual(probes,Array(3).fill({prefix:ownerPrefix(catalog,tenant,'leaf'),limit:1}));
  assert.equal((await engine.read(graph.check)).principals,2);
  assert.equal((await engine.check()).sources,101);
});
