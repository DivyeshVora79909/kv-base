import test from 'node:test';
import assert from 'node:assert/strict';
import { prepareCatalog } from '../src/catalog.mjs';
import { indexId } from '../src/index-declaration.mjs';
import { authorizedDefinition, movementIndex } from '../examples/authorized.mjs';

const signature = ['Entry', ['account','owner'], ['created']];
const view = indexId(signature);
function definition() {
  return {name:'access',version:'1',models:{
    Entry:{
      schema:{type:'object',properties:{owner:{type:'string'},account:{type:'string'}},additionalProperties:false},
      indexes:[{version:'1',partitionFields:signature[1],orderFields:signature[2],
        roles:{owner:'id',account:'id',created:'integer'},inputs:{},aggregates:{}}],
      memberships:[{slot:'created',index:signature,partition:[{field:'account'},{header:'owner'}],
        order:[{header:'createdAt'}],inputs:{},onMissing:'skip'}],
      access:true,
    },
    Private:{managed:true,schema:{type:'object',properties:{},additionalProperties:false}},
  }};
}
const plan = d => prepareCatalog(d).models.Entry.ownerPlans[view];

test('owner plans pin trusted structural positions and immutable membership slots',()=>{
  const d=definition(), prepared=plan(d);
  d.models.Entry.memberships[0].partition.reverse();
  assert.equal(prepared.ownerPartition,1);
  assert.equal(plan(d).ownerPartition,0);
  assert.ok(Object.isFrozen(prepared.slots));
  assert.deepEqual(Object.keys(prepared.slots),['created']);
});

test('private by default, explicit model access and managed read opt-in are distinct',()=>{
  const d=definition(), enabled=prepareCatalog(d);
  delete d.models.Entry.access;
  const hidden=prepareCatalog(d);
  assert.equal(hidden.models.Entry.access,null);
  assert.equal(hidden.models.Entry.ownerPlans[view],undefined);
  assert.notEqual(hidden.identity,enabled.identity);
  d.models.Private.access=true;
  assert.equal(prepareCatalog(d).models.Private.access,true);
});

test('only explicit access opt-in is accepted, including on models without indexes',()=>{
  for (const value of [false,null,[],{},'true',{orders:{}},{orders:{created:{view,slot:'created',ownerPartition:1}}}]) {
    const d=definition(); d.models.Private.access=value;
    assert.throws(()=>prepareCatalog(d),{code:'INVALID_CATALOG'});
  }
});

test('a body owner, constant, duplicate owner role or wrong domain never grants a read plan',()=>{
  for (const selector of [{field:'owner'},{constant:'owner'}]) {
    const d=definition(); d.models.Entry.memberships[0].partition[1]=selector;
    assert.equal(plan(d),undefined);
  }
  const d=definition();
  d.models.Entry.memberships[0].partition[0]={header:'owner'};
  assert.equal(plan(d),undefined);
  const wrong=definition(); wrong.models.Entry.indexes[0].roles.owner='string';
  assert.equal(plan(wrong),undefined);
});

test('repeated slots reuse the tree, ambiguous owner positions disable the read plan',()=>{
  const d=definition(), bindings=d.models.Entry.memberships;
  bindings.push({...structuredClone(bindings[0]),slot:'another'});
  assert.deepEqual(Object.keys(plan(d).slots),['created','another']);
  bindings[1].partition.reverse();
  assert.equal(plan(d),null);
});

test('shared business index enables only slots carrying the actual source owner',()=>{
  const d=definition(), bindings=d.models.Entry.memberships;
  bindings.push({...structuredClone(bindings[0]),slot:'business',partition:[{field:'account'},{field:'owner'}]});
  assert.deepEqual(Object.keys(plan(d).slots),['created']);
});

test('authorized activity shares one structural tree with private corrections',()=>{
  const catalog=prepareCatalog(authorizedDefinition()), id=indexId(movementIndex);
  assert.equal(catalog.models.movement.memberships.length,3);
  assert.equal(catalog.models.movement.ownerPlans[id].ownerPartition,1);
  assert.equal(catalog.models.correction.ownerPlans[id],undefined);
  assert.ok(catalog.models.correction.memberships.some(binding=>binding.view===id));
});

test('documented owner query updates a self-owned movement and rejects a parent edit',async()=>{
  const engine=await import('../src/index.mjs'), example=await import('../examples/authorized.mjs');
  const catalog=prepareCatalog(example.authorizedDefinition()), store=engine.createMemoryStore();
  await engine.mutate(store,catalog,'tenant',example.authorizedRecords().map(record=>({type:'put',record})));
  await store.transact(tx=>tx.set('fixture-authority/tenant',example.authorityDefinition()));
  const getAuthority=async tx=>engine.prepareAuthority(catalog,await tx.get('fixture-authority/tenant'));
  const context={tenant:'tenant',actor:'alice'};
  const {records}=await engine.readAuthorized(store,catalog,context,
    {model:'movement',index:movementIndex,partition:['resource'],limit:10},{getAuthority});
  assert.deepEqual(records.map(r=>r.id),['add','use']);
  const update=record=>engine.mutateAuthorized(store,catalog,context,[{type:'put',record}],{getAuthority});
  records[0].data.label='renamed';
  assert.deepEqual(await update(records[0]),{applied:1});
  records[1].data.label='blocked';
  await assert.rejects(update(records[1]),{code:'FORBIDDEN'});
  const incoming=await engine.readIncomingAuthorized(store,catalog,context,
    {targetId:'resource',model:'movement',slot:'resource',limit:10},{getAuthority});
  assert.deepEqual(incoming.records.map(r=>r.data.label),['renamed','use']);
  await engine.checkStore(store,catalog,'tenant');
});
