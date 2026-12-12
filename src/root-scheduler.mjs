import { prepareCatalog } from './catalog.mjs';
import { createMemoryStore } from './memory.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { readRoot, treePut, treeDelete } from './tree.mjs';
import { treeReadWindow } from './read-window.mjs';
import { canonical, decodeDomain, fail } from './values.mjs';

// The same AVL implementation indexes the durable roots in volatile storage.
// Empty resource names are reserved for the combined view.
const index = ['Schedule', ['resource'], ['wake', 'priority', 'turn']];
const aggregate = (monoid, input) => ({ monoid, input });
const runtime = prepareCatalog({ name:'root-schedule', version:'1', models:{ Schedule:{
  schema:{type:'object',properties:{},additionalProperties:false},
  indexes:[{
    version:'1', partitionFields:index[1], orderFields:index[2],
    roles:{resource:'string',wake:'integer',priority:'integer',turn:'integer'},
    inputs:{count:'integer',due:'integer',wake:'integer'},
    aggregates:{count:aggregate('sum','count'),nextDue:aggregate('min','due'),wake:aggregate('min','wake')},
  }],
} } });
const scope = resource => ({tenant:'runtime',index,partition:[resource]});
const positive = n => Number.isSafeInteger(n) && n > 0;
const invalid = () => fail('INVALID_SCHEDULE', 'Invalid root schedule or budget');
const maxTimer = 2147483647;

/** Trusted server registrations only. The scheduler never authorizes a task.
 * run must recheck membership, eligibility and lease ownership transactionally.
 * The clock uses integer milliseconds. Costs are bounded per dispatch, while
 * reconciliation covers the complete, explicitly registered root directory.
 */
export function createRootScheduler({ subscriptions, clock=Date.now, concurrency=4,
  retryMs=1000, onError=()=>{}, capacity } = {}) {
  if (!Array.isArray(subscriptions) || !positive(concurrency) || !positive(retryMs)
    || typeof clock!=='function' || typeof onError!=='function' || capacity!==undefined && typeof capacity!=='function') invalid();
  const now = () => {
    const value=clock();
    if (typeof value==='bigint' ? value<0n : !Number.isSafeInteger(value)||value<0) invalid();
    return BigInt(value);
  };
  const memory=createMemoryStore(), groups=new Map(), watches=new Map(), dirty=new Set(), detach=[];
  let turn=0n, chain=Promise.resolve(), closed=false, started=false, timer, polling=false, wakePending=false;
  const report = error => { try { Promise.resolve(onError({code:error?.code??'SCHEDULER_ERROR'})).catch(()=>{}); } catch {} };
  for (const {engine,index,partition,resource,run,priority=0,due='nextDue'} of subscriptions) {
    if (!engine?.subscribeIndex || !engine.read || typeof run!=='function' || !Number.isSafeInteger(priority)) invalid();
    decodeDomain('id',resource);
    const {view,contract}=resolveIndex(engine.catalog,index);
    if (contract.aggregates[due]?.monoid!=='min') invalid();
    const values=decodeDomain(contract.partition,partition), id=canonical([engine.tenant,view,values]);
    if (groups.has(id)) invalid();
    const group={id,engine,resource,run,priority:BigInt(priority),due,scope:{tenant:engine.tenant,view,partition:values},retryAt:0n};
    groups.set(id,group);
    dirty.add(group);
    if (!watches.has(engine)) watches.set(engine,new Map());
    const byView=watches.get(engine);
    if (!byView.has(view)) byView.set(view,{index,partitions:new Map()});
    byView.get(view).partitions.set(canonical(values),group);
  }
  for (const [engine,byView] of watches) for (const {index,partitions} of byView.values()) {
    detach.push(engine.subscribeIndex(index,partition=>{
      const group=partitions.get(canonical(partition));
      if (!closed && group) { dirty.add(group); if (started && !polling && !wakePending) arm(0); }
    }));
  }
  function serialize(fn) {
    if (closed) return Promise.reject(Object.assign(Error('Scheduler stopped'),{code:'SERVICE_CLOSED'}));
    const task=chain.then(fn);
    chain=task.catch(()=>{});
    return task;
  }
  async function replace(group,root) {
    const previous=group.row;
    let row;
    if (root) {
      const due=root.aggregates[group.due];
      if (typeof due!=='bigint') fail('INVALID_SCHEDULE','A nonempty queue needs a minimum due time');
      const wake=due>group.retryAt?due:group.retryAt;
      const count=BigInt(root.size);
      if (previous && previous.contributions.count===count && previous.contributions.nextDue===due
        && previous.order[0]===wake && !group.ran) return;
      row={sourceId:group.id,slot:'root',order:[wake,group.priority,++turn],contributions:{count,nextDue:due,wake}};
    }
    if (!previous && !row) return;
    await memory.transact(async tx=>{
      for (const resource of ['',group.resource]) {
        const target=scope(resource);
        if (previous) await treeDelete(tx,runtime,{...target,...previous});
        if (row) await treePut(tx,runtime,{...target,...row});
      }
    });
    group.row=row;
    group.ran=false;
    if (!row) group.retryAt=0n;
  }
  // Capture dirty roots before the read. A concurrent commit re-adds its root.
  // Each engine supplies one snapshot. Refreshes serialize to prevent an old
  // snapshot overtaking a more recent one. Failed tenants stay out until repair.
  async function refresh(all=false) {
    const batch=new Map();
    for (const group of all?groups.values():dirty) {
      if (!batch.has(group.engine)) batch.set(group.engine,[]);
      batch.get(group.engine).push(group);
    }
    dirty.clear();
    let failed=0, roots=0;
    const pending=batch.entries();
    async function read() {
      for (const [engine,selected] of pending) {
        roots+=selected.length;
        try {
          const heads=await engine.read(tx=>Promise.all(selected.map(group=>readRoot(tx,engine.catalog,group.scope))));
          for (const [i,group] of selected.entries()) await replace(group,heads[i]);
        } catch(error) {
          failed+=selected.length;
          report(error);
          for (const group of selected) await replace(group,undefined);
        }
      }
    }
    await Promise.all(Array.from({length:Math.min(concurrency,batch.size)},read));
    return {roots,failed};
  }
  const summary = resource => memory.read(async tx=>{
    const root=await readRoot(tx,runtime,scope(resource));
    return root?{groups:root.size,...root.aggregates}:{groups:0,count:0n,nextDue:null,wake:null};
  });
  async function first(resource,limit) {
    if (!positive(limit)) invalid();
    const {occurrences}=await memory.read(tx=>treeReadWindow(tx,runtime,scope(resource),{
      ranks:{start:0,end:limit}, limits:{maxNodes:100000,maxBatches:10000,maxBytes:16*1024*1024,maxOutput:limit,batchKeys:64},
    }));
    return occurrences.map(o=>groups.get(o.sourceId));
  }
  async function dispatch({maxJobs=100,resource=''}={}) {
    if (!positive(maxJobs)) invalid();
    await refresh();
    const current=now(), info=await summary(resource);
    if (info.wake===null || info.wake>current) return [];
    const budget=capacity?capacity({...info,resource,now:current,maxJobs}):maxJobs;
    if (!Number.isSafeInteger(budget)||budget<0||budget>maxJobs) invalid();
    if (!budget) return [];
    const ready=(await first(resource,Math.min(concurrency,budget))).filter(group=>group.row.order[0]<=current);
    const results=await Promise.all(ready.map(async (group,i)=>{
      const jobs=Math.floor(budget/ready.length)+(i<budget%ready.length?1:0);
      group.ran=true;
      try {
        const result=await group.run({maxJobs:jobs});
        group.retryAt=result?.outcomes?.length?0n:now()+BigInt(retryMs);
        return {tenant:group.engine.tenant,resource:group.resource,result};
      } catch(error) {
        group.retryAt=now()+BigInt(retryMs);
        const code=error?.code??'WORKER_ERROR';
        report({code});
        return {tenant:group.engine.tenant,resource:group.resource,error:code};
      } finally { dirty.add(group); }
    }));
    await refresh();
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
        const results=await dispatch({maxJobs});
        const {wake}=await summary('');
        delay=Math.max(1,nextCheck-Date.now());
        if (wake!==null) {
          const wait=Number(wake-now());
          delay=Math.min(delay,wait>0?wait:results.length?1:retryMs);
        }
      });
    } catch(error) { report(error); }
    finally { polling=false; arm(dirty.size?0:delay); }
  }
  function start({reconcileMs:interval=60000,maxJobs:budget=100}={}) {
    if (closed || started || !positive(interval) || interval>maxTimer || !positive(budget)) invalid();
    started=true;reconcileMs=interval;maxJobs=budget;nextCheck=0;
    arm(0);
  }
  async function stop() {
    closed=true;
    clearTimeout(timer);
    for (const unsubscribe of detach.splice(0)) unsubscribe();
    await chain;
  }
  return Object.freeze({
    start,stop,
    reconcile:()=>serialize(()=>refresh(true)),
    flush:()=>serialize(()=>refresh()),
    summary:(resource='')=>serialize(()=>summary(resource)),
    dispatch:options=>serialize(()=>dispatch(options)),
    peek:({resource='',limit=10}={})=>serialize(async()=>(await first(resource,limit)).map(group=>({
      tenant:group.engine.tenant,resource:group.resource,partition:structuredClone(group.scope.partition),...group.row.contributions,
    }))),
  });
}
