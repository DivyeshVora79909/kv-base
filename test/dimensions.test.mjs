import test from 'node:test';
import assert from 'node:assert/strict';
import { createEngine, createMemoryStore, prepareCatalog, prepareAuthority, readAnchorSummaryAuthorized,
  readIncomingAuthorized, readPointAuthorized, readAuthorized, treeAggregate, treeSelect } from '../src/index.mjs';
import { sourceKey } from '../src/keys.mjs';
import { dimensionsDefinition, dimensionsCatalog, history, arrivals, byOwner, tenantTotals } from '../examples/dimensions.mjs';

const tenant='T', context={tenant,actor:'reader'};
const record=(id,owner,data,createdAt='1')=>({id,tenant,owner,model:data?'Line':'Invoice',createdAt,data:data??{}});
const line=(id,owner,cents,posted,createdAt,invoiceId='invoice')=>record(id,owner,
  { invoiceId, cents, posted, redacted:{memo:'withheld-'+id} },createdAt);
const put=record=>({type:'put',record});
const forbidden={code:'FORBIDDEN'};

async function fixture() {
  const catalog=dimensionsCatalog(), engine=createEngine({store:createMemoryStore(),catalog,tenant});
  const principal=(id,kind,parents,resources={},admin=false)=>({id,kind,parents,active:true,grants:{resources,admin}});
  const policy={tenant,principals:[principal(tenant,'tenant',[]),principal('admin','user',[tenant],{},true),
    principal('group','group',['admin'],{Invoice:['read','create','update','delete'],Line:['read','create','update','delete']}),
    principal('reader','user',['group']),principal('other','user',['group'])]};
  const options={getAuthority:()=>prepareAuthority(catalog,policy)};
  const a=line('a','reader','100','20','2'), b=line('b','other','-80','10','3'), c=line('c','reader','5','30','1','else');
  await engine.mutate([a,b,c,record('invoice','group'),record('else','other')].map(put));
  const summary=query=>readAnchorSummaryAuthorized(engine.store,catalog,context,query,options);
  const write=rows=>engine.mutateAuthorized(context,rows.map(put),options);
  return {engine,catalog,policy,options,summary,write,a,b,c};
}

test('independent orderings on the same dimensions retain aliases, fold order, stable slots and rebuild',async()=>{
  const {engine,catalog,a,b}=await fixture();
  for (const rebuild of [false,true]) {
    if(rebuild) await engine.rebuild();
    await engine.read(async tx=>{
      for (const [index,field] of [[arrivals,r=>r.createdAt],[history,r=>r.data.posted]]) {
        const expected=[a,b].sort((x,y)=>Number(field(x))-Number(field(y)));
        const scope={tenant,index,partition:['invoice']};
        for(const [rank,row] of expected.entries())assert.equal((await treeSelect(tx,catalog,scope,rank)).sourceId,row.id);
        const result=await treeAggregate(tx,catalog,scope);
        if(index===arrivals)assert.equal(result.count,2n);
        else assert.deepEqual(result.history,{sum:20n,minPrefix:-80n});
      }
    });
    await engine.check();
  }
});

test('invalid ordering groups, proofs and write-only selectors fail at preparation',()=>{
  for(const edit of [
    (invoice,line)=>line.memberships[0].orderings[0].orderFields=['other'],
    (invoice,line)=>line.memberships[0].orderings[0].slot='arrive',
    (invoice,line)=>line.memberships[0].orderings[0].inputs.delta={field:'redacted'},
    invoice=>invoice.indexes[0].orderings[0].roles.invoice='id',
    invoice=>invoice.indexes[0].orderings[0].publication.memberModel='Invoice',
    invoice=>invoice.indexes[0].orderings[0].publication={tenantResource:true,aggregates:['balance']},
    invoice=>invoice.indexes[0].orderings=[],
  ]){
    const def=structuredClone(dimensionsDefinition());
    edit(def.models.Invoice,def.models.Line);
    assert.throws(()=>prepareCatalog(def),{code:'INVALID_CATALOG'});
  }
});

test('member proof binds model, readable owner and exact partition, publication exposes only declared totals',async()=>{
  const {summary,policy}=await fixture();
  const query={index:history,partition:['invoice'],memberId:'a'};
  assert.deepEqual(await summary(query),{summary:{balance:20n}});
  for(const memberId of ['b','c','invoice','missing'])await assert.rejects(summary({...query,memberId}),forbidden);
  await assert.rejects(summary({...query,memberId:'a',partition:['else']}),forbidden);
  await assert.rejects(summary({...query,index:arrivals}),{code:'INVALID_READ'});
  assert.deepEqual(await summary({index:tenantTotals,partition:[]}),{summary:{balance:25n}});
  policy.principals.find(p=>p.id==='group').grants.resources.Invoice=[];
  await assert.rejects(summary(query),forbidden);
  await assert.rejects(summary({index:tenantTotals,partition:[]}),forbidden);
});

test('readable references recheck the final target, parent access cannot grant writes',async()=>{
  const {engine,write,policy,a,c}=await fixture();
  await write([a]);
  await assert.rejects(write([c]),forbidden);
  await assert.rejects(write([record('new','group')]),forbidden);
  await assert.rejects(write([record('invoice','group')]),forbidden);
  await assert.rejects(write([{...a,owner:'group'}]),forbidden);
  policy.principals.find(p=>p.id==='group').grants.resources.Invoice=[];
  await assert.rejects(write([a]),forbidden);
  await engine.check();
});

test('write-only data stays hidden on every record route and survives public replacement',async()=>{
  const {engine,catalog,options,write}=await fixture();
  const query={model:'Line',index:byOwner,partition:['invoice'],limit:5};
  const args=[engine.store,catalog,context];
  for(const {records} of [
    await readPointAuthorized(...args,{id:'a'},options), await engine.readAuthorized(context,query,options),
    await engine.authorizedPage(context,query,options),
    await readIncomingAuthorized(...args,{targetId:'invoice',model:'Line',slot:'invoice',limit:5},options),
  ]){
    assert.deepEqual(records.map(row=>row.id),['a']);
    assert.equal(Object.hasOwn(records[0].data,'redacted'),false);
    await write(records);
  }
  assert.equal((await engine.read(tx=>tx.get(sourceKey(tenant,'a')))).data.redacted.memo,'withheld-a');
});

test('post-commit signals coalesce per partition, ignore no-ops, rollback and listener failures',async()=>{
  const {engine,a,b,write}=await fixture(), seen=[];
  const unsubscribe=engine.subscribeIndex(history,partition=>{seen.push(partition);throw Error('offline');});
  await write([a]);
  a.data.cents='8';b.data.cents='2';
  await assert.rejects(engine.mutate([put(a)],{beforeCommit(){throw Error('rollback');}}),/rollback/);
  assert.deepEqual(seen,[]);
  await engine.mutate([put(a),put(b)]);
  unsubscribe();
  await engine.mutate([{type:'delete',id:a.id}]);
  assert.deepEqual(seen,[['invoice']]);
});

test('one exact dimension replaces incoming keys, supports joint retarget/delete and protects the empty partition',async()=>{
  const {engine,catalog,options,a,b}=await fixture();
  const incoming=()=>engine.read(tx=>tx.scan({prefix:'incoming/'}));
  assert.deepEqual(await incoming(),[]);
  assert.equal((await engine.check()).references,3);
  const read=targetId=>readIncomingAuthorized(engine.store,catalog,context,
    {targetId,model:'Line',slot:'invoice',limit:5},{...options,maxScannedKeys:0});
  assert.deepEqual((await read('invoice')).records.map(r=>r.id),['a']);
  await assert.rejects(engine.mutate([{type:'delete',id:'invoice'}]),{code:'DELETE_RESTRICTED'});
  a.data.invoiceId='else'; b.data.invoiceId='else';
  const result=await engine.mutate([{type:'delete',id:'invoice'},put(a),put(b)]);
  assert.equal(result.metrics.metrics.scans,0);
  assert.deepEqual((await read('else')).records.map(r=>r.id),['a','c']);
  assert.deepEqual(await incoming(),[]);
  await engine.check();
  await assert.rejects(engine.mutate([put({...a,data:{...a.data,invoiceId:'missing'}})]),{code:'INVALID_REFERENCE'});
});

test('partial, multi-dimensional, shared and mismatched reverse projections fail closed',()=>{
  for (const change of [
    model=>model.memberships[0].onMissing='skip',
    model=>model.references[0].reverseSlot='owner',
    model=>model.references[0].reverseSlot='absent',
    model=>model.memberships[0].partition=[{header:'id'}],
    model=>model.memberships[0].orderings.push({...model.memberships[0].orderings[0],slot:'duplicate'}),
  ]) {
    const def=structuredClone(dimensionsDefinition());
    change(def.models.Line);
    assert.throws(()=>prepareCatalog(def),{code:'INVALID_CATALOG'});
  }
});

test('an indexed parent field edit reprojects untouched children without a reverse prefix scan',async()=>{
  const definition=structuredClone(dimensionsDefinition());
  definition.models.Invoice.schema.properties.factor={type:'string'};
  definition.models.Line.memberships[0].orderings[0].inputs.delta={path:[{reference:'invoice',target:'Invoice'}],field:'factor'};
  const catalog=prepareCatalog(definition), engine=createEngine({tenant,catalog,store:createMemoryStore()});
  const invoice={...record('invoice','reader'),data:{factor:'2'}};
  const lines=[line('a','reader','1','1','2'),line('b','other','3','2','1')];
  await engine.mutate([...lines,invoice].map(put));
  invoice.data.factor='7';
  const change=await engine.mutate([put(invoice)]);
  assert.equal(change.metrics.metrics.scans,0);
  assert.equal((await engine.read(tx=>treeAggregate(tx,catalog,{tenant,index:history,partition:['invoice']}))).balance,14n);
  await engine.check();await engine.rebuild();await engine.check();
});

test('bulk load builds each empty AVL partition once from unsorted ties and retains the same exact facts under edits',async()=>{
  const catalog=dimensionsCatalog(),engine=createEngine({catalog,tenant,store:createMemoryStore()});
  const count=257, children=Array.from({length:count},(_,i)=>line(String(i),'reader',String(i%5-2),String(i%19),String(count-i)));
  const records=[record('invoice','reader'),...children];
  const result=await engine.mutate(records.map(put));
  assert.equal(result.changedMemberships,4*count);
  // Generation, catalog and manifest keys, one source and owner entry each, a header per tree and one write per node.
  assert.equal(result.metrics.metrics.stagedWrites,3+2*records.length+4*(count+1));
  const expected=children.toSorted((a,b)=>Number(a.data.posted)-Number(b.data.posted)||Buffer.compare(Buffer.from(a.id),Buffer.from(b.id)));
  let total=0n,minPrefix=0n;
  for (const row of expected) {total+=BigInt(row.data.cents);if(total<minPrefix)minPrefix=total;}
  const target={tenant,index:history,partition:['invoice']};
  await engine.read(async tx=>{
    assert.deepEqual((await treeAggregate(tx,catalog,target)).history,{sum:total,minPrefix});
    for (const rank of [0,1,128,256])assert.equal((await treeSelect(tx,catalog,target,rank)).sourceId,expected[rank].id);
  });
  await engine.check();
  const updates=children.slice(0,15).map(r=>put({...r,data:{...r.data,posted:'8'}}));
  await engine.mutate([...updates,{type:'delete',id:'20'},put(line('z','reader','1','1','1'))]);
  await engine.check();
});

test('independent owner streams start together within the batch budget and finish in the same order',async()=>{
  const {engine,catalog,options}=await fixture();
  const query={model:'Line',index:byOwner,partition:['invoice'],limit:5};
  for (const batchSize of [1,2]) {
    let live=0,peak=0;
    const read=fn=>engine.read(tx=>fn({...tx,async getMany(keys){
      if(!keys.some(k=>k.startsWith('root/')))return tx.getMany(keys);
      peak=Math.max(peak,++live);
      await new Promise(resolve=>setImmediate(resolve));
      live--;
      return tx.getMany(keys);
    }}));
    const {records}=await readAuthorized({read},catalog,context,query,{...options,batchSize});
    assert.deepEqual(records.map(r=>r.id),['a']);
    assert.equal(peak,batchSize);
  }
});

test('resource read permission suffices for a direct tenant total, with no second publication switch',async()=>{
  const def=dimensionsDefinition();
  delete def.models.Invoice.indexes.at(-1).publication;
  const catalog=prepareCatalog(def), store=createMemoryStore(), engine=createEngine({tenant,catalog,store});
  await engine.mutate([record('invoice','group'),line('x','other','-7','0','1')].map(put));
  const {policy}=await fixture();
  const read=()=>readAnchorSummaryAuthorized(engine.store,catalog,context,{index:tenantTotals,partition:[]},
    {getAuthority:()=>prepareAuthority(catalog,policy)});
  assert.equal((await read()).summary.balance,-7n);
  policy.principals.find(node=>node.id==='group').grants.resources.Invoice=[];
  await assert.rejects(read(),forbidden);
});
