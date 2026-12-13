import { prepareCatalog, projectRecord } from './catalog.mjs';
import { createMemoryStore } from './memory.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { editPartition, partitionEdits, readRoot, treeAggregate } from './tree.mjs';
import { treeReadWindow } from './read-window.mjs';
import { canonical, fail } from './values.mjs';

// The same AVL implementation indexes the durable roots in volatile storage.
// Empty resource names are reserved for the combined view.
const index = ['Schedule', ['resource'], ['wake', 'priority', 'turn']];
const aggregate = (monoid, input) => ({ monoid, input });
const runtime = prepareCatalog({ name:'root-schedule', version:'1', models:{ Schedule:{
  schema:{type:'object',properties:{},additionalProperties:false},
  indexes:[{
    version:'1', partitionFields:index[1], orderFields:index[2],
    roles:{resource:'string',wake:'integer',priority:'integer',turn:'integer'},
    inputs:{groups:'integer',count:'integer',due:'integer',wake:'integer'},
    aggregates:{groups:aggregate('sum','groups'),count:aggregate('sum','count'),nextDue:aggregate('min','due'),wake:aggregate('min','wake')},
  }],
} } });
const scope=resource=>({tenant:'runtime',index,partition:[resource]});
const invalid=()=>fail('INVALID_SCHEDULE','Expected a pure runtime projection onto declared indexes');

export function rootIndexes(projection) {
  const {catalog,model,project}=projection??{};
  if (projection!==undefined) {
    const spec=catalog?.models?.[model];
    if (!spec?.memberships?.length || typeof project!=='function' || spec.references.length || spec.uniqueness.length
      || spec.calculations.length || spec.managed || spec.paths.length
      || spec.memberships.some(({view})=>!catalog.indexes[view] || catalog.views[view].contract.validators.length)) invalid();
  }
  const bySource=new Map();
  let memory=createMemoryStore();
  let turn=0n;

  // Host projections see detached root values. They cannot alter the private
  // dispatch order, membership of a durable queue or its eligibility.
  function plan(group,root) {
    const previous=group.row;
    if (!root) return previous?{group}:undefined;
    const nextDue=root.aggregates[group.due];
    if (typeof nextDue!=='bigint') fail('INVALID_SCHEDULE','A nonempty queue needs a minimum due time');
    const wake=nextDue>group.retryAt?nextDue:group.retryAt, count=BigInt(root.size);
    const same=previous && !group.ran && previous.contributions.count===count
      && previous.contributions.nextDue===nextDue && previous.order[0]===wake;
    const signature=project && canonical(root.aggregates);
    if (same && signature===previous.signature) return;
    const order=same?previous.order:[wake,group.priority,++turn];
    const row={sourceId:group.source,slot:'root',order,contributions:{groups:1n,count,nextDue,wake},signature};
    if (project) {
      const data=project(structuredClone({tenant:group.scope.tenant,resource:group.resource,index:group.index,
        partition:group.scope.partition,priority:group.priority,count,nextDue,wake,aggregates:root.aggregates}));
      // Use a stable identity for ties in order-sensitive user folds, even
      // when the directory returns its entries in a different order.
      row.extra=data===undefined?[]:projectRecord(catalog,{
        tenant:'runtime',owner:group.scope.tenant,model,id:group.id,createdAt:'0',data,
      });
    }
    return {group,row,same};
  }
  async function publish(changes) {
    if (!changes.length) return;
    const schedules=new Map(), custom=project && partitionEdits(catalog);
    for (const {group,row,same} of changes) {
      if (!same) for (const resource of ['',group.resource]) {
        if (!schedules.has(resource)) schedules.set(resource,{before:[],after:[]});
        const batch=schedules.get(resource);
        if (group.row) batch.before.push(group.row);
        if (row) batch.after.push(row);
      }
      custom?.add(group.row?.extra??[],row?.extra??[]);
    }
    await memory.transact(async tx=>{
      for (const [resource,{before,after}] of schedules) await editPartition(tx,runtime,scope(resource),before,after);
      await custom?.apply(tx);
    });
    for (const {group,row} of changes) {
      group.row=row;
      group.ran=false;
      if (row) bySource.set(group.source,group);
      else { bySource.delete(group.source); group.retryAt=0n; }
    }
  }
  const summary=resource=>memory.read(async tx=>{
    const root=await readRoot(tx,runtime,scope(resource));
    if (!root) return {groups:0,count:0n,nextDue:null,wake:null};
    const {count,nextDue,wake}=root.aggregates;
    return {groups:root.size,count,nextDue,wake};
  });
  const demand=(resource,now)=>memory.read(async tx=>{
    const upper={value:[now,BigInt(Number.MAX_SAFE_INTEGER),turn]};
    const {groups,count}=await treeAggregate(tx,runtime,scope(resource),{upper});
    return {readyGroups:Number(groups),queuedInReadyGroups:count};
  });
  async function first(resource,limit) {
    if (!Number.isSafeInteger(limit) || limit<1) invalid();
    const {occurrences}=await memory.read(tx=>treeReadWindow(tx,runtime,scope(resource),{
      ranks:{start:0,end:limit}, limits:{maxNodes:100000,maxBatches:10000,maxBytes:16*1024*1024,maxOutput:limit,batchKeys:64},
    }));
    return occurrences.map(o=>bySource.get(o.sourceId));
  }
  function customScope({index,partition}) {
    if (!project) invalid();
    return {tenant:'runtime',view:resolveIndex(catalog,index).view,partition};
  }
  return {plan,publish,summary,demand,first,
    close(){bySource.clear();memory=undefined;},
    aggregate:query=>memory.read(tx=>treeAggregate(tx,catalog,customScope(query),query.range)),
    window:(query,options)=>memory.read(tx=>treeReadWindow(tx,catalog,customScope(query),options)),
  };
}
