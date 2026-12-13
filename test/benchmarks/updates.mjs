// Run in a new process. KV_BASE_BENCH_MODULE can select an archived source
// tree by absolute path to compare the same model on two revisions.
const api=await import(process.env.KV_BASE_BENCH_MODULE??'../../src/index.mjs');
import {activityDefinition,activityIndexes,activityRecords} from '../../examples/activity.mjs';
function harness() {
  const store=api.createMemoryStore();
  let batchedKeys=0;
  return {...store,transact:(fn,options)=>store.transact(tx=>fn({...tx,
    getMany:keys=>{batchedKeys+=keys.length;return tx.getMany(keys);},
  }),options),measure(result){
    const stats={...result.metrics.metrics,batchedKeys};
    batchedKeys=0;
    return stats;
  }};
}
import assert from 'node:assert/strict';
const index=['Entry',['group'],['at']];
const field=field=>({field});
const text={type:'string'};
const definition={name:'bulk-baseline',version:'1',models:{Entry:{
  schema:{type:'object',properties:{group:text,at:text,amount:text},additionalProperties:false,required:['group','at','amount']},
  indexes:[{version:'1',partitionFields:index[1],orderFields:index[2],roles:{group:'id',at:'integer'},inputs:{amount:'integer'},aggregates:{running:{monoid:'prefix',input:'amount'}}}],
  memberships:[{slot:'first',index,partition:[field('group')],order:[field('at')],inputs:{amount:field('amount')},onMissing:'reject'}],
}}};
const tenant='tenant',count=1024;
const rows=Array.from({length:count},(_,i)=>({tenant,owner:'owner',model:'Entry',id:String(i),createdAt:'0',data:{group:'one',at:String((i*149)%131),amount:String(i%17-8)}}));
const sorted=rows.toSorted((a,b)=>Number(a.data.at)-Number(b.data.at)||Buffer.compare(Buffer.from(a.id),Buffer.from(b.id)));
let sum=0n,minPrefix=0n;
for(const row of sorted){sum+=BigInt(row.data.amount);if(sum<minPrefix)minPrefix=sum;}
{
  const store=harness(),catalog=api.prepareCatalog(definition),engine=api.createEngine({store,catalog,tenant});
  const put=record=>({type:'put',record});
  const initial=await engine.mutate(rows.slice(0,512).map(put));
  const seed=store.measure(initial);
  const incremental=store.measure(await engine.mutate(rows.slice(512).map(put)));
  const check=await engine.check();
  const root=await engine.read(tx=>api.readRoot(tx,catalog,{tenant,index,partition:['one']}));
  assert.deepEqual(root.aggregates.running,{sum,minPrefix});
  assert.equal(root.size,count);
  console.log(JSON.stringify({catalog:catalog.identity,seed,incremental,check,height:root.height,sum:String(sum),minPrefix:String(minPrefix)}));
}

{
  const store=harness(),catalog=api.prepareCatalog(activityDefinition);
  const engine=api.createEngine({store,catalog,tenant});
  const base=activityRecords(), rows=Array.from({length:128},(_,i)=>({...base[1],id:'row-'+i,data:{...base[1].data,label:'row-'+i}}));
  const put=record=>({type:'put',record});
  store.measure(await engine.mutate([base[0],...rows].map(put)));
  const before=await engine.check();
  for (const record of rows)record.data.units='11';
  const result=await engine.mutate(rows.map(put)), check=await engine.check();
  const root=await engine.read(tx=>api.readRoot(tx,catalog,{tenant,index:activityIndexes.resourceEffective,partition:['resource']}));
  assert.equal(root.aggregates.total,1408n);
  assert.equal(root.size,128);
  assert.deepEqual(check,before);
  console.log(JSON.stringify({catalog:catalog.identity,sharedParent:store.measure(result),check,total:String(root.aggregates.total)}));
}
