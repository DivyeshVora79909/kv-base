// Synthetic per-tenant root snapshots drive the actual directory, indexes
// and repair loop. No queue records, network I/O or provider calls.
import assert from 'node:assert/strict';
const { createRootScheduler, prepareCatalog } = await import(process.env.KV_BASE_BENCH_MODULE ?? '../../src/index.mjs');
import { occurrenceToken } from '../../src/keys.mjs';

const index=['Task',['resource'],['due']];
const catalog=prepareCatalog({name:'scheduler-scale',version:'1',models:{Task:{
  schema:{type:'object',properties:{},additionalProperties:false},
  indexes:[{version:'1',partitionFields:index[1],orderFields:index[2],roles:{resource:'id',due:'integer'},
    inputs:{time:'integer'},aggregates:{nextDue:{monoid:'min',input:'time'}}}],
}}});
const head=occurrenceToken({sourceId:'a',slot:'entry'});
const elapsed=start=>+(performance.now()-start).toFixed(2);
for(const size of [1000,10000,100000]) {
  let gets=0, signals=0, listeners=0;
  const directory=Array.from({length:size},(_,i)=>{
    const resource='op'+i%10, partition=[resource];
    const root={sourceId:'a',slot:'entry',size:1,height:1,left:null,right:null,aggregates:{nextDue:BigInt(i+1)}};
    let notify;
    return {index,partition,resource,run:()=>assert.fail('unexpected dispatch'),
      change(due,signal){ root.aggregates.nextDue=due; if(signal){signals++;notify(partition);} },
      engine:{tenant:'t'+i,catalog,
        subscribeIndex(_,fn){listeners++;notify=fn;return ()=>{listeners--;notify=undefined;};},
        read:callback=>callback({get:key=>{
          gets++;
          if (key.startsWith('root/')) return {head,partition,size:root.size,aggregates:{...root.aggregates}};
          assert.ok(key.startsWith('node/') && key.endsWith(head));
          return structuredClone(root);
        }})},
    };
  });
  const scheduler=createRootScheduler({discover:()=>directory});
  try {
    const start=performance.now();
    const building=scheduler.reconcile();
    let firstGroups,done=false;
    building.then(()=>done=true,()=>done=true);
    do {
      await new Promise(resolve=>setImmediate(resolve));
      firstGroups=(await scheduler.summary()).groups;
    } while (!firstGroups && !done);
    const firstMs=elapsed(start);
    assert.deepEqual(await building,{roots:size,failed:0});
    assert.equal(firstGroups,scheduler.progress?256:size);
    const coldMs=elapsed(start);
    assert.equal(gets,size);
    assert.equal((await scheduler.summary()).count,BigInt(size));
    assert.equal((await scheduler.summary('op9')).groups,size/10);
    assert.equal((await scheduler.summary()).nextDue,1n);
    directory.at(-1).change(0n,true);
    const t=performance.now();
    assert.deepEqual(await scheduler.flush(),{roots:1,failed:0});
    const signalMs=elapsed(t);
    assert.equal(gets,size+1);
    assert.equal((await scheduler.peek({limit:1}))[0].tenant,'t'+(size-1));
    directory.at(-1).change(999999n,false);
    assert.equal((await scheduler.flush()).roots,0);
    assert.equal((await scheduler.summary()).nextDue,0n);
    const repair=performance.now();
    assert.deepEqual(await scheduler.reconcile(),{roots:size,failed:0});
    const repairMs=elapsed(repair);
    assert.equal(gets,size*2+1);
    assert.equal((await scheduler.summary()).nextDue,1n);
    console.log(JSON.stringify({size,firstGroups,firstMs,coldMs,signalMs,repairMs,gets,signals,peakKiB:process.resourceUsage().maxRSS}));
  } finally { await scheduler.stop(); }
  assert.equal(listeners,0);
}
