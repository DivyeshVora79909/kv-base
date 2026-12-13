import { resolveIndex } from './index-declaration.mjs';
import { readRoot } from './tree.mjs';
import { rootIndexes } from './root-indexes.mjs';
import { canonical, decodeDomain, fail } from './values.mjs';

const positive=n=>Number.isSafeInteger(n) && n>0;
const invalid=()=>fail('INVALID_SCHEDULE','Invalid root schedule or budget');
const maxTimer=2147483647;

function subscription({engine,index,partition,resource,run,priority=0,due='nextDue'}={}) {
  if (typeof engine?.subscribeIndex!=='function' || typeof engine.read!=='function'
    || typeof run!=='function' || !Number.isSafeInteger(priority)) invalid();
  decodeDomain('id',resource);
  const {view,contract,signature}=resolveIndex(engine.catalog,index);
  const minimum=contract.aggregates[due];
  if (minimum?.monoid!=='min' || contract.inputs[minimum.input]!=='integer') invalid();
  const values=decodeDomain(contract.partition,partition), id=canonical([engine.tenant,view,values]);
  return {id,engine,index:signature,resource,run,priority:BigInt(priority),due,
    scope:{tenant:engine.tenant,view,partition:values},retryAt:0n};
}

// Validate operator-supplied subscriptions before enrollment. One malformed
// tenant must not poison discovery of every other tenant on restart.
export function validateSubscriptions(engine, entries) {
  const ids = new Set();
  for (const entry of entries) {
    const group = subscription(entry);
    if (group.engine !== engine || ids.has(group.id)) invalid();
    ids.add(group.id);
  }
}

/** Trusted host registrations only. Workers recheck durable membership,
 * eligibility and lease ownership transactionally. All clocks use milliseconds.
 */
export function createRootScheduler({subscriptions=[],discover,projection,dispatchOrder,clock=Date.now,concurrency=4,
  retryMs=1000,onError=()=>{},capacity,jobsPerWorker}={}) {
  if (!Array.isArray(subscriptions) || !positive(concurrency) || !positive(retryMs)
    || typeof clock!=='function' || typeof onError!=='function' || capacity!==undefined && typeof capacity!=='function'
    || discover!==undefined && typeof discover!=='function' || jobsPerWorker!==undefined && !positive(jobsPerWorker)) invalid();
  const capacityQuery=projection?.capacityQuery;
  if (capacityQuery!==undefined && (!capacity || typeof capacityQuery!=='function')) invalid();
  const now=()=>{
    const value=clock();
    if (typeof value==='bigint'?value<0n:!Number.isSafeInteger(value)||value<0) invalid();
    return BigInt(value);
  };
  const indexes=rootIndexes(projection, dispatchOrder), {summary,first}=indexes;
  const groups=new Map(), watches=new Map(), dirty=new Set(), active=new Map();
  let reserved=0, sequence=0n, initialized=false, chain=Promise.resolve(), stopping;
  let closed=false, started=false, timer, polling=false, wakePending=false;
  const report=error=>{ try { Promise.resolve(onError({code:error?.code??'SCHEDULER_ERROR'})).catch(()=>{}); } catch {} };
  function serialize(fn) {
    if (closed) return Promise.reject(Object.assign(Error('Scheduler stopped'),{code:'SERVICE_CLOSED'}));
    const task=chain.then(fn);
    chain=task.catch(()=>{});
    return task;
  }
  function wake() {
    if (started && !closed && !polling && !wakePending) arm(0);
  }
  function mark(group) {
    if (!closed && groups.get(group.id)===group) { dirty.add(group); wake(); }
  }
  function detach(group) {
    const {engine,scope:{view,partition}}=group;
    groups.delete(group.id); dirty.delete(group);
    const views=watches.get(engine), watch=views.get(view);
    watch.partitions.delete(canonical(partition));
    if (!watch.partitions.size) {
      views.delete(view);
      if (!views.size) watches.delete(engine);
      watch.unsubscribe();
    }
  }
  function attach(entries,discovered=false) {
    const added=[];
    try {
      for (const group of entries) {
        if (groups.has(group.id)) invalid();
        const {engine,index,scope:{view,partition}}=group;
        const views=watches.get(engine)??new Map();
        if (!views.has(view)) {
          const partitions=new Map();
          const unsubscribe=engine.subscribeIndex(index,key=>{
            const current=partitions.get(canonical(key));
            if (current) mark(current);
          });
          if (typeof unsubscribe!=='function') invalid();
          views.set(view,{partitions,unsubscribe});
          watches.set(engine,views);
        }
        views.get(view).partitions.set(canonical(partition),group);
        group.source=String(++sequence);
        group.discovered=discovered;
        groups.set(group.id,group);
        added.push(group);
        dirty.add(group);
      }
      return added;
    } catch(error) {
      added.forEach(detach);
      throw error;
    }
  }
  attach(subscriptions.map(subscription));
  async function remove(entries) {
    await indexes.publish(entries.filter(g=>g.row).map(group=>({group})));
    entries.forEach(detach);
  }
  // A complete host snapshot owns only discovered registrations. Do not
  // detach existing tenants on a truncated read or a conflicting entry.
  async function syncDirectory(entries) {
    const requested=new Map(), additions=[];
    for await (const entry of entries ?? await discover()) {
      const group=subscription(entry), old=groups.get(group.id);
      if (requested.has(group.id) || old && (!old.discovered || old.engine!==group.engine ||
        old.priority!==group.priority || old.resource!==group.resource || old.due!==group.due)) invalid();
      requested.set(group.id,group);
      if (!old) additions.push(group);
    }
    const removed=entries ? [] : [...groups.values()].filter(g=>g.discovered && !requested.has(g.id));
    attach(additions,true);
    try { await remove(removed); }
    catch (error) { additions.forEach(detach); throw error; }
    for (const [key,group] of requested) groups.get(key).run=group.run;
    return [...requested.keys()].map(id=>groups.get(id));
  }
  // An enrollment commit announces just its own subscriptions. The next
  // full discovery remains authoritative even if this hint was lost.
  function announce(entries) {
    return serialize(async()=>{
      if (!discover || !Array.isArray(entries)) invalid();
      const added=await syncDirectory(entries);
      const result=await refresh(false,added);
      wake();
      return result;
    });
  }

  // Clear dirty flags before awaiting the snapshot. A commit during the read
  // adds its root again. All views share the snapshot and publish together.
  async function refresh(all=false,selected) {
    let discoveryError;
    if (!selected && (all || !initialized) && discover) {
      try { await syncDirectory(); }
      catch (error) { report(error); discoveryError=error?.code??'DISCOVERY_ERROR'; }
    }
    const batch=new Map(), changes=[];
    for (const group of selected??(all?groups.values():dirty)) {
      dirty.delete(group);
      if (!batch.has(group.engine)) batch.set(group.engine,[]);
      batch.get(group.engine).push(group);
    }
    let failed=0, roots=0;
    const pending=batch.entries();
    async function read() {
      for (const [engine,entries] of pending) {
        roots+=entries.length;
        try {
          const heads=await engine.read(async tx=>{
            const values=[];
            for(let i=0;i<entries.length;i+=128) {
              values.push(...await Promise.all(entries.slice(i,i+128).map(g=>readRoot(tx,engine.catalog,g.scope))));
            }
            return values;
          });
          for (const [i,group] of entries.entries()) {
            try {
              const change=indexes.plan(group,heads[i]);
              if (change) changes.push(change);
            } catch(error) { failed++; report(error); if (group.row) changes.push({group}); }
          }
        } catch(error) {
          failed+=entries.length;
          report(error);
          for (const group of entries) if (group.row) changes.push({group});
        }
      }
    }
    await Promise.all(Array.from({length:Math.min(concurrency,batch.size)},read));
    await indexes.publish(changes);
    if (!selected) initialized=true;
    return discoveryError?{roots,failed,discoveryError}:{roots,failed};
  }
  function register(entries) {
    return serialize(async()=>{
      if (!Array.isArray(entries) || !entries.length) invalid();
      const added=attach(entries.map(subscription));
      try { await refresh(false,added); }
      catch(error) { added.forEach(detach); throw error; }
      wake();
      let draining;
      // Never wait for an external handler while holding the scheduler lock.
      return ()=>draining??=closed?stop():serialize(async()=>{
        await remove(added);
        return added.map(group=>active.get(group.id)).filter(Boolean);
      }).then(tasks=>Promise.allSettled(tasks)).then(()=>{});
    });
  }
  function launch(group,jobs) {
    reserved+=jobs;
    const outcome={tenant:group.engine.tenant,resource:group.resource};
    const task=Promise.resolve().then(()=>group.run({maxJobs:jobs})).then(result=>{
      group.failures=0;
      group.retryAt=result?.outcomes?.length?0n:now()+BigInt(retryMs);
      return {...outcome,result};
    },error=>{
      // Keep a persistently failing root from monopolizing the ready prefix.
      const step=group.failures??0;
      group.failures=Math.min(step+1,6);
      group.retryAt=now()+(BigInt(retryMs)<<BigInt(step));
      const code=error?.code??'WORKER_ERROR';
      report({code});
      return {...outcome,error:code};
    }).finally(()=>{
      reserved-=jobs;
      active.delete(group.id);
      group.ran=true;
      const current=groups.get(group.id);
      if (current) mark(current);
      else wake();
    });
    active.set(group.id,task);
    return task;
  }
  async function admit({maxJobs=100,resource=''}={},automatic=false) {
    if (!positive(maxJobs)) invalid();
    await refresh();
    const current=now(), info=await summary(resource);
    if (info.wake===null || info.wake>current || active.size>=concurrency) return [];
    const load=capacity||jobsPerWorker?await indexes.demand(resource,current):undefined;
    // Fold the host's chosen time window in this same serialized decision.
    // Calling the public aggregate() from inside capacity would queue behind it.
    if (capacityQuery) {
      const query=capacityQuery({resource,now:current});
      if (query!==undefined) load.aggregates=await indexes.aggregate(query);
    }
    const budget=capacity?capacity({...info,...load,resource,now:current,maxJobs,activeWorkers:active.size,reserved}):maxJobs;
    if (!Number.isSafeInteger(budget)||budget<0||budget>maxJobs) invalid();
    const available=budget-reserved;
    if (available<=0) return [];
    let limit=Math.min(concurrency-active.size,available);
    if (jobsPerWorker) {
      const target=BigInt(jobsPerWorker);
      const lanes=Number((load.queuedInReadyGroups+target-1n)/target);
      const running=resource?[...active.keys()].filter(id=>groups.get(id)?.resource===resource).length:active.size;
      limit=Math.min(limit,lanes-running,load.readyGroups);
      if (limit<=0) return [];
    }
    const page=await first(resource,active.size+limit);
    if (closed) return [];
    const ready=page.filter(g=>!active.has(g.id) && !dirty.has(g) && g.row.order[0]<=current).slice(0,limit);
    // Automatic runs leave room for new arrivals even when just one root is due.
    const shares=automatic?Math.min(concurrency-active.size,available):ready.length;
    return ready.map((group,i)=>launch(group,Math.floor(available/shares)+(i<available%shares?1:0)));
  }
  async function dispatch(options) {
    const tasks=await serialize(()=>admit(options));
    const results=await Promise.all(tasks);
    if (!closed && tasks.length) await serialize(()=>refresh());
    return results;
  }
  let reconcileMs, maxJobs, nextCheck;
  function arm(delay) {
    if (closed) return;
    clearTimeout(timer);
    wakePending=delay===0;
    timer=setTimeout(tick,Math.min(delay,maxTimer));
    timer.unref();
  }
  async function tick() {
    if (closed) return;
    polling=true;
    wakePending=false;
    let delay=retryMs;
    try {
      await serialize(async()=>{
        if (Date.now()>=nextCheck) {
          await refresh(true);
          nextCheck=Date.now()+reconcileMs;
        }
        const tasks=await admit({maxJobs},true);
        for (const task of tasks) task.catch(report);
        delay=Math.max(1,nextCheck-Date.now());
        if (active.size>=concurrency || reserved>=maxJobs) return;
        // Skip active roots in the ordered prefix. Completion signals another
        // pass even when a handler did not mutate its queue.
        const next=(await first('',active.size+1)).find(group=>!active.has(group.id));
        if (next) {
          const wait=Number(next.row.order[0]-now());
          delay=Math.min(delay,wait>0?wait:retryMs);
        }
      });
    } catch(error) { report(error); }
    finally { polling=false; arm(dirty.size?0:delay); }
  }
  function start({reconcileMs:interval=60000,maxJobs:budget=100}={}) {
    if (closed || started || !positive(interval) || interval>maxTimer || !positive(budget)) invalid();
    started=true;reconcileMs=interval;maxJobs=budget;nextCheck=initialized ? Date.now()+interval : 0;
    arm(0);
  }
  function stop() {
    if (stopping) return stopping;
    closed=true;
    clearTimeout(timer);
    return stopping=chain.then(async()=>{
      for (const group of groups.values()) detach(group);
      await Promise.allSettled([...active.values()]);
      indexes.close();
    });
  }
  return Object.freeze({
    start,stop,register,announce,dispatch,
    reconcile:()=>serialize(()=>refresh(true)),
    flush:()=>serialize(()=>refresh()),
    summary:(resource='')=>serialize(()=>summary(resource)),
    aggregate:query=>serialize(()=>indexes.aggregate(query)),
    window:(query,options)=>serialize(()=>indexes.window(query,options)),
    peek:({resource='',limit=10}={})=>serialize(async()=>(await first(resource,limit)).map(group=>{
      const {count,nextDue,wake}=group.row.contributions;
      return {tenant:group.engine.tenant,resource:group.resource,partition:structuredClone(group.scope.partition),count,nextDue,wake};
    })),
  });
}
