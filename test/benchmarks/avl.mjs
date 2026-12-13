// Opt-in physical index workload. No source, relation or validation costs.
import assert from 'node:assert/strict';
import { mkdtemp, rm, readdir, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { prepareCatalog } from '../../src/catalog.mjs';
import { openSqliteStore } from '../../src/sqlite.mjs';
import { editPartition, readRoot, treeSelect } from '../../src/tree.mjs';

const index=['Entry',['group'],['at']];
const catalog=prepareCatalog({name:'avl-scale',version:'1',models:{Entry:{
  schema:{type:'object',properties:{},additionalProperties:false},
  indexes:[{version:'1',partitionFields:index[1],orderFields:index[2],roles:{group:'id',at:'integer'},
    inputs:{units:'integer'},aggregates:{units:{monoid:'sum',input:'units'}}}],
}}});
const scope={tenant:'bench',index,partition:['group']};
const row=(i,units=1n)=>({sourceId:String(i),slot:'one',order:[BigInt(i)],contributions:{units}});
const dir=await mkdtemp(join(tmpdir(),'kv-base-avl-'));
const store=openSqliteStore(join(dir,'tree.sqlite'));
async function write(before,after,measure=false) {
  return store.transact(async tx=>{
    await editPartition(tx,catalog,scope,before,after);
    if (measure) {
      const {sqlWrites,...prepared}=tx.inspect().metrics; // SQL writes happen after the callback.
      return prepared;
    }
  });
}
const limit=Number(process.env.KV_BASE_BENCH_SIZE??100000);
assert.ok([100000,1000000,10000000].includes(limit));
let built=0;
try {
  for (const size of [100000,1000000,10000000]) {
    const start=performance.now(), from=built;
    for (;built<size;built+=10000) {
      await write([],Array.from({length:10000},(_,i)=>row(built+i)));
    }
    const buildMs=Math.round(performance.now()-start);
    const bytes=(await Promise.all((await readdir(dir)).map(async name=>(await stat(join(dir,name))).size))).reduce((a,b)=>a+b);
    const results=[];
    for (const count of [1,100,1000,10000]) {
      const before=Array.from({length:count},(_,i)=>row(Math.floor(i*size/count)));
      const after=before.map(r=>row(Number(r.sourceId),2n));
      const t=performance.now();
      const metrics=await write(before,after,true);
      const ms=performance.now()-t;
      assert.equal(metrics.scans,0);
      assert.equal(metrics.stagedWrites,metrics.touchedEntries);
      const read=performance.now();
      const height=await store.read(async tx=>{
        const root=await readRoot(tx,catalog,scope);
        assert.equal(root.size,size);
        assert.equal(root.aggregates.units,BigInt(size+count));
        for (const rank of [0,Math.floor(size/3),Math.floor(size/2),size-1]) {
          const hit=await treeSelect(tx,catalog,scope,rank);
          assert.equal(hit.sourceId,String(rank));
          assert.equal(hit.contributions.units,rank%(size/count)===0?2n:1n);
        }
        return root.height;
      });
      results.push({count,height,ms:+ms.toFixed(2),updatesPerSecond:Math.round(1000*count/ms),
        checkMs:+(performance.now()-read).toFixed(2),...metrics});
      await write(after,before);
    }
    console.log(JSON.stringify({size,from,buildMs,bytes,peakKiB:process.resourceUsage().maxRSS,results}));
    if (built===limit) break;
  }
} finally {
  await store.close();
  await rm(dir,{recursive:true,force:true});
}
