import test from 'node:test';
import assert from 'node:assert/strict';
import { createEngine, createMemoryStore, readRoot, treeSelect, projectRecord } from '../src/index.mjs';
import { editPartition } from '../src/tree.mjs';
import { nodeKey, occurrenceToken } from '../src/keys.mjs';
import { catalog, tenant, index, entry } from './helpers/bulk-entries.mjs';

const put=record=>({type:'put',record});
const remove=id=>({type:'delete',id:String(id)});
const scope=group=>({tenant,index,partition:[group]});

test('mixed joins preserve stable ties, ranks, signed prefixes and AVL metadata after each batch',async()=>{
  const engine=createEngine({catalog,tenant,store:createMemoryStore()}), expected=new Map();
  async function apply(commands) {
    const {metrics:{metrics}}=await engine.mutate(commands);
    assert.equal(metrics.scans,0);
    assert.equal(metrics.stagedWrites,metrics.touchedEntries);
    for (const {record,id} of commands) {
      if (record) expected.set(record.id,record);
      else expected.delete(id);
    }
    const check=await engine.check();
    assert.equal(check.occurrences,2*expected.size);
    for (const group of ['a','b']) {
      const rows=[...expected.values()].filter(row=>row.data.group===group)
        .sort((a,b)=>a.data.at-b.data.at || a.data.tie-b.data.tie || Buffer.compare(Buffer.from(a.id),Buffer.from(b.id)));
      let sum=0n,minPrefix=0n;
      for (const row of rows) {
        sum+=2n*BigInt(row.data.units);
        if (sum<minPrefix) minPrefix=sum;
      }
      await engine.read(async tx=>{
        const target=scope(group), root=await readRoot(tx,catalog,target);
        if (!rows.length) return assert.equal(root,undefined);
        assert.equal(root.size,2*rows.length);
        assert.deepEqual(root.aggregates.running,{sum,minPrefix});
        for (const rank of [0,rows.length,2*rows.length-1]) {
          const hit=await treeSelect(tx,catalog,target,rank);
          assert.equal(hit.sourceId,rows[Math.floor(rank/2)].id);
          assert.equal(hit.slot,rank%2?'two':'one');
        }
      });
    }
    return metrics;
  }
  const batch=(n,fn)=>Array.from({length:n},(_,i)=>fn(i));
  await apply([put(entry(0))]);
  await apply(batch(400,i=>put(entry(i+1))));
  await apply(batch(300,i=>remove(i)));
  await apply(batch(180,i=>put(entry(i,'a',-i))));
  let seed=71;
  const random=n=>((seed=(Math.imul(seed,1664525)+1013904223)>>>0)>>>8)%n;
  for(let round=0;round<24;round++) {
    const ids=new Set(batch(1+random(210),()=>random(410)));
    await apply([...ids].map(i=>random(3)?put(entry(i,random(2)?'a':'b',random(17),random(63)-31)):remove(i)));
  }
  assert.equal((await apply([...expected.values()].map(put))).stagedWrites,0);
  await apply([...expected.keys()].map(remove));
});

test('sparse edits batch shared paths, guard absent insertions and reject stale old contributions',async()=>{
  const store=createMemoryStore(), target=scope('a');
  const rows=Array.from({length:4096},(_,i)=>projectRecord(catalog,entry(i))[0]);
  await store.transact(tx=>editPartition(tx,catalog,target,[],rows));
  const old=rows.slice(2000,2064), after=old.map(o=>({...o,order:[-o.order[0],0n]}));
  await store.transact(async tx=>{
    const seen=new Set();
    function track(key) { assert.ok(!seen.has(key),'duplicate point read'); seen.add(key); }
    await editPartition({...tx,get:key=>{track(key);return tx.get(key);},getMany:keys=>{
      assert.ok(keys.length<=128);
      keys.forEach(track);
      return tx.getMany(keys);
    }},catalog,target,old,after);
    const stats=tx.inspect().metrics;
    assert.equal(stats.scans,0);
    assert.ok(seen.size<160);
    assert.equal(stats.stagedWrites,stats.touchedEntries);
    assert.ok(stats.stagedWrites<100);
  });
  const snapshot=await store.read(tx=>tx.scan());
  const corrupt={code:'CORRUPT_STATE'};
  for (const [before,next] of [[old,after],[[],[after[0]]],[[{...after[0],contributions:{}}],[]],[[],[old[1],old[1]]]]) {
    await assert.rejects(store.transact(tx=>editPartition(tx,catalog,target,before,next)),corrupt);
  }
  assert.deepEqual(await store.read(tx=>tx.scan()),snapshot);
  await store.transact(tx=>tx.delete(nodeKey(catalog,target,occurrenceToken(after[0]))));
  await assert.rejects(store.transact(tx=>editPartition(tx,catalog,target,after,[])),corrupt);
});
