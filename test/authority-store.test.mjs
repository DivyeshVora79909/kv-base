import test from 'node:test';
import assert from 'node:assert/strict';
import { prepareCatalog, createMemoryStore } from '../src/index.mjs';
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
