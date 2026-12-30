import { indexPlan, populateIndexes, replaceIndexes } from './backfill.mjs';
import { randomBytes } from 'node:crypto';
import { createMemoryStore } from './memory.mjs';
import { backfillGeneration, installCatalog, writeCatalog, validGeneration } from './catalog-storage.mjs';
import { rebuilding } from './constraints.mjs';
import { stagedRoots, derivedHook, mappedTenant } from './stage.mjs';
import { createDerivedRuntime, assertDerivedRuntime, tenantDerived } from './derived-indexes.mjs';
import { mutate } from './mutate.mjs';
import { mutateAuthorized } from './authorized-mutate.mjs';
import { readAuthorized, readDistinctAuthorized, mergeAuthorized, ownerQueryFields } from './authorized-read.mjs';
import { checkStore } from './check.mjs';
import { readWindow } from './read-window.mjs';
import { normalizeRange } from './range.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { space, reactivePrefix, routesPrefix, sourcePrefix, definitionsKey, catalogKey, reservationPrefix, activeGenerationKey, initialGeneration } from './keys.mjs';
import { assertJson, canonical, decodeDomain, fingerprint, fail } from './values.mjs';

const bytes=value=>Buffer.byteLength(canonical(value));
const natural=value=>Number.isSafeInteger(value)&&value>=0;
const defaults={maxSources:100000,maxSourceBytes:64*1024*1024,maxSourceScannedKeys:10000000,maxCandidateKeys:1000000,maxCandidateBytes:256*1024*1024,maxCursors:10000};
const windowLimits={maxNodes:100000,maxBatches:10000,maxBytes:16*1024*1024,maxOutput:10000,batchKeys:32};
function fields(input,allowed,required=[],code='INVALID_ENGINE'){
  if(!input||typeof input!=='object'||Array.isArray(input)||![Object.prototype,null].includes(Object.getPrototypeOf(input)))fail(code,'Expected ordinary options');
  for(const key of Reflect.ownKeys(input)){
    const descriptor=Object.getOwnPropertyDescriptor(input,key);
    if(typeof key!=='string'||!allowed.includes(key)||!descriptor.enumerable||!Object.hasOwn(descriptor,'value'))fail(code,'Invalid option descriptor');
  }
  if(required.some(key=>!Object.hasOwn(input,key)))fail(code,'Missing required option');return input;
}
function limits(input={}){
  fields(input,Object.keys(defaults));canonical(input);
  const result={...defaults,...input};for(const value of Object.values(result))if(!natural(value))fail('INVALID_ENGINE','Invalid engine limit');return result;
}
function exact(input,allowed,required=allowed){
  fields(input,allowed,required);canonical(input);
}
const text=(a,b)=>Buffer.compare(Buffer.from(a),Buffer.from(b));

/** A serializable lifecycle boundary around the prepared engine. Sources,
 * catalog identity and host policy keys remain shared. Only derived KV namespaces
 * are generation-specific. Raw writes bypassing this boundary can break integrity.
 */
export function createEngine(configuration){
  fields(configuration,['store','catalog','tenant','limits','derived'],['store','catalog','tenant']);
  const {store,catalog,tenant,limits:configured={},derived:derivedOpt}=configuration;
  const derived =
    derivedOpt === false
      ? undefined
      : derivedOpt === true || (derivedOpt === undefined && catalog?.derivedDefinitions?.length)
        ? catalog?.derivedDefinitions?.length
          ? createDerivedRuntime({
              store,
              catalog,
              tenant,
              monoids: catalog.derivedMonoids,
              validators: catalog.derivedValidators,
            })
          : undefined
        : derivedOpt;
  if(derived!==undefined&&typeof derived?.recordSourceTransitions!=='function')fail('INVALID_ENGINE','Invalid derived runtime');
  if (catalog?.derivedDefinitions?.length) assertDerivedRuntime(derived, catalog, store);
  if(!(store?.capabilities?.serialized||store?.capabilities?.serializable)||typeof store.read!=='function'||typeof store.transact!=='function'||!catalog?.models)fail('INVALID_ENGINE','A serializable transactional store and prepared catalog are required');
  decodeDomain('id',tenant);const caps=limits(configured),tag=canonical(tenant);
  const {storageId}=catalog;
  const projections = catalog.derivedDefinitions?.length ? derived : undefined;
  const activeKey=activeGenerationKey(catalog,tenant),generationBase=`generation/v1/${tag}/${storageId}/`;
  const ids=[storageId,fingerprint(['internal-potential-avl-v1',storageId]),fingerprint(['internal-route-interval-avl-v1',storageId])];
  const owned=[
    ...['root','node','incoming','claim','owner'].flatMap(kind=>ids.map(identity=>space(kind,{identity},tenant))),
    reactivePrefix(catalog,tenant), routesPrefix(catalog,tenant),
  ];
  const isOwned=key=>typeof key==='string'&&owned.some(prefix=>key.startsWith(prefix));
  const prefix=generation=>`${generationBase}${generation}/`;
  const physical=(key,generation)=>generation&&isOwned(key)?prefix(generation)+key:key;
  const cursors=new Map(),pendingCursors=new Set(),readers=new Map();
  function fixedContext(context){
    fields(context,['tenant','actor'],['tenant','actor']);assertJson(context);
    decodeDomain('id',context.tenant);decodeDomain('id',context.actor);
    if(context.tenant!==tenant)fail('FORBIDDEN','Context belongs to another engine tenant');return structuredClone(context);
  }
  async function state(tx,initialize=false){
    const [value,identity]=await tx.getMany([activeKey,catalogKey(tenant)]);
    if(identity!==undefined&&identity!==catalog.identity)fail('CATALOG_MISMATCH','Store catalog differs');
    if(value===undefined){
      if(identity!==undefined || await tx.get(definitionsKey(tenant))!==undefined)fail('CORRUPT_STATE','Missing active generation for initialized catalog');
      const initial=initialGeneration(catalog);
      if(initialize)await writeCatalog(tx,catalog,tenant,initial);
      return initial;
    }
    if(identity===undefined || !validGeneration(value,identity))fail('CORRUPT_STATE','Invalid active generation');
    return value;
  }
  function transaction(tx,generation){
    const mapped={...tx, [mappedTenant]:tenant,
      get:key=>tx.get(physical(key,generation)),getMany:keys=>tx.getMany(keys.map(key=>physical(key,generation))),
      set:(key,value)=>tx.set(physical(key,generation),value),delete:key=>tx.delete(physical(key,generation)),
      async scan(options={}){
        fields(options,['prefix','gte','gt','lte','lt','limit'],[],'INVALID_RANGE');
        const fixed={...options};
        const rangeKeys=['gte','gt','lte','lt'];
        if(options.prefix!==undefined&&typeof options.prefix!=='string'||rangeKeys.some(key=>options[key]!==undefined&&typeof options[key]!=='string')||options.limit!==undefined&&options.limit!==Infinity&&!natural(options.limit))fail('INVALID_RANGE','Invalid logical scan range');
        // Engine prefixes are concrete. A broad host scan filters all inactive
        // generations and maps the active derived keys back to logical keys.
        if(options.prefix&&isOwned(options.prefix)&&rangeKeys.every(key=>fixed[key]===undefined||isOwned(fixed[key]))){
          for(const key of ['prefix','gte','gt','lte','lt'])if(fixed[key]!==undefined)fixed[key]=physical(fixed[key],generation);
          return (await tx.scan(fixed)).map(row=>({...row,key:generation?row.key.slice(prefix(generation).length):row.key}));
        }
        const broad=options.prefix===undefined||options.prefix===''||isOwned(options.prefix)||owned.some(prefix=>prefix.startsWith(options.prefix));
        if(!broad)return tx.scan(fixed);
        const rows=await tx.scan(),result=[];
        for(const row of rows){
          if(row.key===activeKey)continue;
          if(row.key.startsWith(generationBase)){
            if(generation&&row.key.startsWith(prefix(generation)))result.push({...row,key:row.key.slice(prefix(generation).length)});
          }else if(!generation||!isOwned(row.key))result.push(row);
        }
        const selected=result.filter(row=>(options.prefix===undefined||row.key.startsWith(options.prefix))
          &&(options.gte===undefined||text(row.key,options.gte)>=0)&&(options.gt===undefined||text(row.key,options.gt)>0)
          &&(options.lte===undefined||text(row.key,options.lte)<=0)&&(options.lt===undefined||text(row.key,options.lt)<0));
        selected.sort((a,b)=>text(a.key,b.key));return selected.slice(0,options.limit??Infinity);
      },
    };return Object.freeze(mapped);
  }
  const subscribers = new Map();
  function subscribeIndex(index, listener) {
    const { view } = resolveIndex(catalog, index);
    if (typeof listener !== 'function') fail('INVALID_ENGINE', 'Index listener must be a function');
    const listeners = subscribers.get(view) ?? new Set();
    listeners.add(listener);
    subscribers.set(view, listeners);
    return () => {
      listeners.delete(listener);
      if (!listeners.size && subscribers.get(view) === listeners) subscribers.delete(view);
    };
  }
  async function transact(callback, options = {}) {
    const touched = subscribers.size ? new Map() : undefined;
    const derivedState = derived ? { catalog, tenant, recordSourceTransitions: derived.recordSourceTransitions, observed: [] } : undefined;
    const result = await store.transact(async tx => {
      const current = await state(tx,true);
      const mapped = transaction(tx, current.generation);
      const txHandle = touched || derivedState
        ? Object.freeze({
            ...mapped,
            ...(touched ? { [stagedRoots]: touched } : {}),
            ...(derivedState ? { [derivedHook]: derivedState } : {}),
          })
        : mapped;
      return callback(txHandle, { generation:current.generation, catalog, tenant });
    }, { ...options, ...(options.verifyReplay ? {verifyReplay:async(tx, receipt) => {
      const current = await state(tx);
      return options.verifyReplay(transaction(tx, current.generation), receipt);
    }} : {}) });
    if (derivedState?.observed.length && typeof derived.notifyCommitted === 'function') {
      try { await derived.notifyCommitted(derivedState.observed); } catch {}
    }
    // Post-commit invalidations only. Observers re-read the committed roots, so
    // duplicate and out-of-order notifications carry no stale summary values.
    if (touched) for (const {view, partition} of touched.values()) {
      const listeners = subscribers.get(view);
      if (listeners) for (const listener of [...listeners]) {
        try { Promise.resolve(listener(structuredClone(partition))).catch(() => {}); }
        catch { /* A lost hint cannot change an already committed result. */ }
      }
    }
    return result;
  }
  const activeStore=Object.freeze({capabilities:store.capabilities,
    read:callback=>store.read(async tx=>{
      const current=await state(tx),generation=current.generation;readers.set(generation,(readers.get(generation)??0)+1);
      try{return await callback(transaction(tx,generation),{generation,catalog,tenant});}
      finally{const count=readers.get(generation)-1;if(count)readers.set(generation,count);else readers.delete(generation);}
    }),
    transact,
    ...(typeof store.getReceipt==='function'?{getReceipt:id=>store.getReceipt(id)}:{}),
  });
  async function sources(tx){
    const before=tx.inspect().metrics.scannedKeys;
    const rows=await tx.scan({prefix:sourcePrefix(tenant),limit:caps.maxSources+1});
    const scannedKeys=tx.inspect().metrics.scannedKeys-before;
    if(scannedKeys>caps.maxSourceScannedKeys)fail('WORK_LIMIT','Source witness scan budget exceeded');
    if(rows.length>caps.maxSources)fail('WORK_LIMIT','Source witness budget exceeded');
    let sourceBytes=0;for(const row of rows)sourceBytes+=Buffer.byteLength(row.key)+bytes(row.value);
    if(sourceBytes>caps.maxSourceBytes)fail('WORK_LIMIT','Source witness byte budget exceeded');
    return {records:rows.map(row=>row.value),sourceBytes,scannedKeys};
  }
  function consistency(query) {
    const mode = query.consistency ?? 'checked';
    if (query.consistency === null || !['checked', 'live'].includes(mode))
      fail('INVALID_READ', 'Unknown continuation mode');
    return mode;
  }
  function fixedQuery(query) {
    exact(query, ['index', 'partition', 'range', 'limit', 'consistency'], ['index', 'partition', 'limit']);
    if (!natural(query.limit)) fail('INVALID_READ', 'Invalid page limit');
    const index = resolveIndex(catalog, query.index),
      contract = catalog.views[index.view].contract;
    if (!Array.isArray(query.partition) || query.partition.length !== contract.partition.length)
      fail('INVALID_SCOPE', 'Wrong page partition');
    return {
      consistency: consistency(query),
      index: structuredClone(index.signature),
      view: index.view,
      partition: query.partition.map((v, i) => decodeDomain(contract.partition[i], v)),
      range: normalizeRange(contract.order, Object.hasOwn(query, 'range') ? query.range : {}),
      limit: query.limit,
    };
  }
  function token(current,queryHash,dataHash,authorityHash,position,replacing){
    if(cursors.size-(replacing&&cursors.has(replacing)?1:0)>=caps.maxCursors)fail('WORK_LIMIT','Cursor inventory budget exceeded');
    const id=randomBytes(24).toString('base64url');cursors.set(id,{generation:current.generation,queryHash,dataHash,authorityHash,position});if(replacing)cursors.delete(replacing);return id;
  }
  function resume(id,current,queryHash,authorityHash){
    if(id===undefined)return;
    const value=typeof id==='string'&&cursors.get(id);if(!value)fail('INVALID_CURSOR','Unknown or consumed cursor');
    if(value.generation!==current.generation||value.queryHash!==queryHash||value.authorityHash!==authorityHash)fail('STALE_CURSOR','Cursor query, generation, data or authority changed');
    return value;
  }
  function checkRevision(prior, dataHash) {
    if (prior && prior.dataHash !== dataHash) fail('STALE_CURSOR', 'A participating partition changed');
  }
  async function cursorPage(id, read) {
    const held = id !== undefined && typeof id === 'string' && cursors.has(id);
    if (held && pendingCursors.has(id)) fail('INVALID_CURSOR', 'Cursor resume is already in progress');
    if (held) pendingCursors.add(id);
    try {
      const { result, next } = await read();
      const cursor = next
        ? token(next.current, next.queryHash, next.dataHash, next.authorityHash, next.position, id)
        : null;
      if (id !== undefined) cursors.delete(id);
      return { ...result, cursor };
    } finally {
      if (held) pendingCursors.delete(id);
    }
  }
  async function window(query, options = {}) {
    exact(options, ['cursor', 'limits'], []);
    options = structuredClone(options);
    if (options.limits !== undefined) {
      fields(options.limits, Object.keys(windowLimits), Object.keys(windowLimits));
      if (!Object.values(options.limits).every(natural) || options.limits.batchKeys === 0)
        fail('INVALID_READ', 'Invalid window limits');
    }
    const fixed = fixedQuery(query),
      queryHash = fingerprint(['raw', tenant, fixed]);
    return cursorPage(options.cursor, () =>
      activeStore.read(async (tx, current) => {
        const prior = resume(options.cursor, current, queryHash, null);
        const range = { ...fixed.range };
        if (prior) {
          const { order, sourceId, slot } = prior.position;
          range.lower = { value: order, sourceId, slot, inclusive: false };
        }
        const limits = options.limits ?? windowLimits,
          page = { limit: fixed.limit, revision: null };
        const result = await readWindow(
          tx,
          catalog,
          { tenant, view: fixed.view, partition: fixed.partition },
          { range, limits },
          page,
        );
        if (fixed.consistency==='checked') checkRevision(prior, page.revision);
        const next = page.more
          ? {
              current,
              queryHash,
              dataHash: page.revision,
              authorityHash: null,
              position: result.occurrences.at(-1),
            }
          : null;
        const { scans, scannedKeys } = tx.inspect().metrics;
        return {
          next,
          result: { ...result, metrics: { ...result.metrics, scans, scannedKeys }, limits: { ...limits } },
        };
      }),
    );
  }
  async function authorizedPage(context, query, options = {}) {
    context = fixedContext(context);
    exact(query, [...ownerQueryFields, 'consistency'], ['model', 'limit']);
    const live = consistency(query) === 'live';
    query = structuredClone(query);
    delete query.consistency;
    const budgets = [
      'maxDiscovery',
      'maxStreams',
      'maxCandidates',
      'maxRefills',
      'maxNodeVisits',
      'maxBatchCalls',
      'maxReadBytes',
      'maxOutputBytes',
      'maxScannedKeys',
      'batchSize',
    ];
    fields(
      options,
      ['cursor', 'getAuthority', 'getContinuationFence', 'onMetrics', ...budgets],
      ['getAuthority'],
    );
    const { cursor, getContinuationFence, ...readOptions } = options;
    if (getContinuationFence !== undefined && typeof getContinuationFence !== 'function')
      fail('INVALID_READ', 'Invalid continuation fence');
    const queryHash = fingerprint(['authorized', context, query, live]);
    return cursorPage(cursor, () =>
      activeStore.read(async (tx, current) => {
        let prior, authorityHash;
        const page = {
          live,
          async start(scope) {
            const continuationFence =
              getContinuationFence === undefined ? null : await getContinuationFence(tx, context);
            authorityHash = fingerprint({ scope, continuationFence });
            prior = resume(cursor, current, queryHash, authorityHash);
            if (live) page.pinned = prior?.dataHash;
            return prior?.position;
          },
        };
        const result = await mergeAuthorized(tx, catalog, context, query, readOptions, page);
        const dataHash = live ? page.view : fingerprint([page.view, page.revisions]);
        checkRevision(prior, dataHash);
        const next = page.position
          ? { current, queryHash, dataHash, authorityHash, position: page.position }
          : null;
        return { next, result };
      }),
    );
  }
  async function retire(){
    return store.transact(async tx=>{
      const current=await state(tx),ready=current.retired.filter(g=>!readers.has(g));if(!ready.length)return {removed:0,metrics:tx.inspect()};
      const rows=await tx.scan(),keys=rows.filter(row=>ready.some(g=>g===0?isOwned(row.key):row.key.startsWith(prefix(g))));
      for(const row of keys)await tx.delete(row.key);
      await tx.set(activeKey,{...current,retired:current.retired.filter(g=>!ready.includes(g))});return {removed:keys.length,metrics:tx.inspect()};
    });
  }
  async function rebuild(options={}) {
    fields(options, ['beforeCommit','mutation','fromCatalog','batchSize','onProgress','recovery']);
    const {beforeCommit,mutation:mutationOptions={},fromCatalog,batchSize,onProgress,recovery}=options;
    if(beforeCommit!==undefined&&typeof beforeCommit!=='function')fail('INVALID_ENGINE','Invalid publication callback');
    exact(mutationOptions,['maxProducers','maxEdges','maxRouteVisits','maxPotentialVisits'],[]);
    if(!Object.values(mutationOptions).every(natural))fail('INVALID_ENGINE','Invalid rebuild mutation budgets');
    const fixedMutation=structuredClone(mutationOptions);
    const plan = fromCatalog === undefined ? undefined : indexPlan(fromCatalog, catalog);
    if (
      (batchSize !== undefined && (!natural(batchSize) || !batchSize)) ||
      (onProgress !== undefined && typeof onProgress !== 'function') ||
      (recovery !== undefined && !['cancel', 'resume'].includes(recovery)) ||
      (plan?.mode !== 'paged' && [batchSize, onProgress, recovery].some(value => value !== undefined))
    ) fail('INVALID_ENGINE','Invalid paged index build options');
    if (plan && plan.mode !== 'generation') {
      const config = { store, transaction, tenant, catalog, previous: fromCatalog, plan, caps, beforeCommit, derived };
      return plan.mode === 'paged'
        ? populateIndexes({ ...config, batchSize, onProgress, recovery })
        : replaceIndexes({ ...config, sources });
    }
    const result=await store.transact(async tx=>{
      const current=fromCatalog===undefined?await state(tx):await backfillGeneration(tx,tenant,fromCatalog,catalog);
      const logical=transaction(tx,current.generation),witness=await sources(logical),scratch=createMemoryStore();
      const ledger=await logical.scan({prefix:reservationPrefix(catalog,tenant)});
      await scratch.transact(async target=>{for(const row of ledger)await target.set(row.key,row.value);});
      const replay = {transact:fn => scratch.transact(tx => fn({...tx,[rebuilding]:true}))};
      const built=await mutate(replay,catalog,tenant,witness.records.filter(r=>!catalog.models[r.model]?.managed).map(record=>({type:'put',record})),fixedMutation);
      const checked=await checkStore(scratch,catalog,tenant),snapshot=await scratch.read(target=>target.scan({limit:caps.maxCandidateKeys+1}));
      if(snapshot.length>caps.maxCandidateKeys)fail('WORK_LIMIT','Candidate key budget exceeded');
      const candidateBytes=snapshot.reduce((n,row)=>n+Buffer.byteLength(row.key)+bytes(row.value),0);
      if(candidateBytes>caps.maxCandidateBytes)fail('WORK_LIMIT','Candidate byte budget exceeded');
      const original=witness.records.toSorted((a,b)=>text(a.id,b.id)),candidate=snapshot.filter(row=>row.key.startsWith(sourcePrefix(tenant))).map(row=>row.value).sort((a,b)=>text(a.id,b.id));
      if(canonical(original)!==canonical(candidate))fail('REBUILD_SOURCE_MISMATCH','Rebuild changes authoritative source records');
      const generation=current.generation+1;if(!natural(generation))fail('GENERATION_OVERFLOW','Generation counter exhausted');
      if((await tx.scan({prefix:prefix(generation),limit:1})).length)fail('CORRUPT_STATE','Candidate generation namespace is occupied');
      const builtKeys=snapshot.filter(row=>isOwned(row.key));for(const row of builtKeys)await tx.set(prefix(generation)+row.key,row.value);
      if (derived && catalog.derivedDescriptors?.length)
        await derived.seedTenantInTransaction(transaction(tx,generation),tenant,undefined,caps);
      await writeCatalog(tx,catalog,tenant,{generation,retired:[...current.retired,current.generation]});
      const publicationCheck=await checkStore({read:callback=>callback(transaction(tx,generation))},catalog,tenant,projections);
      return {generation,check:checked,publicationCheck,sourceDigest:fingerprint(original),sources:original.length,sourceBytes:witness.sourceBytes,candidateKeys:builtKeys.length,candidateBytes,build:built.metrics,activation:tx.inspect()};
    },{beforeCommit});
    let retirement;try{retirement=await retire();}catch(error){retirement={pending:true,error:{code:error.code??'ERROR',message:error.message}};}
    return { ...result, retirement, ...(plan ? { mode: plan.mode } : {}) };
  }
  async function inspect(){
    return activeStore.read(async(tx,current)=>{
      const witness=await sources(tx),derived=(await tx.scan()).filter(row=>isOwned(row.key));
      return {catalog:catalog.identity,tenant,generation:current.generation,limits:{...caps},sources:witness.records.length,sourceBytes:witness.sourceBytes,derivedKeys:derived.length,derivedBytes:derived.reduce((n,row)=>n+Buffer.byteLength(row.key)+bytes(row.value),0),cursors:cursors.size,readers:[...readers.values()].reduce((a,b)=>a+b,0)-1,metrics:tx.inspect()};
    });
  }
  return Object.freeze({
    catalog,
    tenant,
    ...(derived ? { derived: tenantDerived(derived, tenant) } : {}),
    subscribeIndex,
    store: activeStore,
    read: activeStore.read,
    transact: activeStore.transact,
    ...(activeStore.getReceipt ? { getReceipt: activeStore.getReceipt } : {}),
    mutate: (changes, options) => mutate(activeStore, catalog, tenant, changes, options),
    mutateAuthorized: async (context, changes, options) =>
      mutateAuthorized(activeStore, catalog, fixedContext(context), changes, options),
    readAuthorized: async (context, query, options) =>
      readAuthorized(activeStore, catalog, fixedContext(context), query, options),
    distinctAuthorized: async (context, query, options) =>
      readDistinctAuthorized(activeStore, catalog, fixedContext(context), query, options),
    install: options => installCatalog(store, catalog, tenant, options, (tx, generation, ids) =>
      derived.seedTenantInTransaction(transaction(tx, generation), tenant, ids, caps)),
    planBackfill: previous => {
      const { mode, views = [] } = indexPlan(previous, catalog);
      return {
        mode,
        indexes: (mode === 'generation' ? Object.keys(catalog.indexes) : views).map(
          id => catalog.indexes[id].signature,
        ),
      };
    },
    window,
    authorizedPage,
    rebuild,
    retire,
    inspect,
    check(options = {}) {
      fields(options, ['projectionTenants'], []);
      const { projectionTenants } = options;
      if (projectionTenants !== undefined) {
        if (!projections || !Array.isArray(projectionTenants) || !projectionTenants.includes(tenant) ||
            new Set(projectionTenants).size !== projectionTenants.length)
          fail('INVALID_ENGINE', 'Expected distinct projection tenants including the current tenant');
        for (const id of projectionTenants) decodeDomain('id', id);
      }
      return checkStore(activeStore, catalog, tenant, projections, projectionTenants?.slice());
    },
    releaseCursor: id => (pendingCursors.has(id) ? false : cursors.delete(id)),
  });
}
