// Force two prepared transactions to overlap. Only retry known conflicts.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { rm } from 'node:fs/promises';
import { createEngine, openFoundationDbStore, readRoot } from '../../src/index.mjs';
import { openFoundationDbTestEnvironment } from '../helpers/foundationdb-environment.mjs';
import { catalog, entry, index, tenant } from '../helpers/bulk-entries.mjs';

const cluster=await openFoundationDbTestEnvironment({server:process.env.KV_BASE_FDB_SERVER,cli:process.env.KV_BASE_FDB_CLI});
const put=record=>({type:'put',record});
const rounds=20;
try {
  for (const shared of [false,true]) {
    const store=await openFoundationDbStore({clusterFile:cluster.clusterFile,prefix:randomUUID()});
    try {
      const engine=createEngine({catalog,store,tenant});
      const pair=i=>[put(entry(i*2,'a',i,1)),put(entry(i*2+1,shared?'a':'b',i,1))];
      await engine.mutate(pair(0));
      let conflicts=0;
      const totals={nativeReads:0,nativeReadBytes:0,nativeWrites:0,nativeWriteBytes:0};
      const record=({metrics})=>{for (const k of Object.keys(totals)) totals[k]+=metrics[k];};
      const start=performance.now();
      for(let i=1;i<=rounds;i++) {
        const gate=Promise.withResolvers(), changes=pair(i);
        let entered=0;
        const beforeCommit=event=>{
          record(event);
          if (++entered===2) gate.resolve();
          return gate.promise;
        };
        const settled=await Promise.allSettled(changes.map(command=>
          engine.mutate([command],{beforeCommit}).catch(error=>{gate.resolve();throw error;})));
        assert.equal(entered,2);
        for(const [j,result] of settled.entries()) if (result.status==='rejected') {
          assert.equal(result.reason.code,'STORAGE_CONFLICT');
          conflicts++;
          await engine.mutate([changes[j]],{beforeCommit:record});
        }
      }
      const ms=performance.now()-start;
      assert.equal(conflicts,shared?rounds:0);
      assert.equal((await engine.check()).sources,2*(rounds+1));
      for(const group of ['a','b']) {
        const root=await engine.read(tx=>readRoot(tx,catalog,{tenant,index,partition:[group]}));
        const expected=2*(rounds+1)*(shared?(group==='a'?2:0):1);
        assert.equal(root?.size??0,expected);
        assert.equal(root?.aggregates.running.sum??0n,BigInt(expected));
      }
      assert.ok(Object.values(totals).every(Number.isSafeInteger));
      console.log(JSON.stringify({shared,rounds,conflicts,ms:+ms.toFixed(2),commitsPerSecond:Math.round(2000*rounds/ms),
        attempts:2*rounds+conflicts,peakKiB:process.resourceUsage().maxRSS,...totals}));
    } finally { await store.close(); }
  }
} finally { await cluster.close(); await rm(cluster.directory,{recursive:true,force:true}); }
