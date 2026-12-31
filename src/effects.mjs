import { chargeSharedQuota } from './shared-quota.mjs';
import { mutateInTransaction } from './mutate.mjs';
import { randomUUID, timingSafeEqual } from 'node:crypto';
import { validateRecord } from './catalog.mjs';
import { sourceKey } from './keys.mjs';
import { resolveRequestAuthority, permitsRecord, dominates } from './authority.mjs';
import { defineWindow } from './constraints.mjs';
import { defineQueue } from './queue.mjs';
import { blocked } from './queue-retry.mjs';
import {
  defineStateMachine,
  assertAuthoritativeState,
  buildStateEventInTransaction,
} from './state-resources.mjs';
import { assertJson, canonical, cloneData, decodeDomain, fingerprint, fail, freezeDeep } from './values.mjs';

const own=(value,key)=>Object.hasOwn(value,key);
const integer={type:'string',pattern:'^(0|-?[1-9][0-9]*)$'},string={type:'string',minLength:1};
const schema=(properties,required=Object.keys(properties))=>({type:'object',properties,required,additionalProperties:false});
const reference=(slot,field,target)=>({slot,field,targets:[target],many:false,onDelete:'reject'});
const put=record=>({type:'put',record});
const forbidden=()=>fail('FORBIDDEN','Credential operation is not permitted');
const same=(a,b)=>canonical(a)===canonical(b);
const proofMatches=(a,b)=>{const left=Buffer.from(a),right=Buffer.from(b);return left.length===right.length&&timingSafeEqual(left,right);};
const positive=value=>Number.isSafeInteger(value)&&value>0;
function checkRate(rate) {
  if (!positive(rate?.limit) || !positive(rate?.windowMs)
    || rate.ownerLimit!==undefined && (!positive(rate.ownerLimit)||rate.ownerLimit>rate.limit))
    fail('INVALID_EFFECT','Expected a positive window and an owner limit within the shared limit');
}
const time=clock=>{const value=clock();if(typeof value==='bigint'&&value>=0n)return value;if(Number.isSafeInteger(value)&&value>=0)return BigInt(value);fail('INVALID_EFFECT','Clock must return nonnegative integer milliseconds');};
const envelope=schema({version:string,keyId:string,nonce:string,ciphertext:string,tag:string});
const emailRequest=schema({from:string,to:{type:'array',items:string,minItems:1},subject:string,text:{type:'string'}});
const smsRequest=schema({to:{type:'string',pattern:'^\\+[1-9][0-9]{7,14}$'},text:{type:'string',minLength:1}});
const grantBody=schema({tenant:string,actor:string,effectId:string,credentialId:string,revision:integer,provider:string,requestDigest:string,expiresAt:integer});
grantBody.properties.incarnation=string;
const activeStates=['pending','leased','started','unknown','succeeded'];
const allEffectStates=[...activeStates,'rejected','applied','isolated','cancelled'];
const effectAllow={
  pending:['leased','isolated','cancelled'],
  leased:['started','pending','leased','isolated','cancelled'],
  started:['succeeded','unknown','rejected','pending','isolated','cancelled'],
  unknown:['succeeded','rejected','pending','unknown','isolated','cancelled'],
  succeeded:['applied'],
  rejected:['cancelled'],
  isolated:['cancelled'],
  applied:[],
  cancelled:[],
};
const effectStateMachine=defineStateMachine({
  targetModel:'Effect',
  states:allEffectStates,
  initial:['pending'],
  allow:effectAllow,
  version:'1',
});
export const EFFECT_STATE_HISTORY=effectStateMachine.index;
export const effectMonoids=()=>effectStateMachine.monoids;
export const effectValidators=()=>effectStateMachine.validators;
export const messagingOperations=freezeDeep({'email.send':emailRequest,'sms.send':smsRequest});
const queue=defineQueue({model:'Effect',group:'operation',states:activeStates,priority:'priority'});
export const EFFECT_QUEUE=queue.index;
const byRevision = [{field:'credentialId'},{field:'revision',domain:'integer'}];
const budget = {
  model:'CredentialRevision', aggregate:'starts', time:{field:'startedAt'}, duration:{field:'windowMs'},
};
const shared = defineWindow({...budget, slot:'charged-start', partition:byRevision, max:{field:'limit'}});
const personal = defineWindow({...budget, slot:'owner-start', partition:[...byRevision,{header:'owner'}],
  max:{field:'ownerLimit'}, optional:true});
export const EFFECT_STARTS = shared.index;
export const EFFECT_OWNER_STARTS = personal.index;
function operationsFor(catalog) {
  const operations=catalog.models.Effect?.schema.properties.operation?.enum;
  if (!operations?.length) fail('INVALID_EFFECT','Expected declared effect operations');
  return operations;
}
export function effectSubscriptions(engine, worker) {
  return queue.subscriptions(engine,operationsFor(engine.catalog),options=>worker.drain(options));
}
export const effectRevisionId=(id,revision)=>`@system/credential/${fingerprint([id,String(revision)])}`;
const attemptId=(id,epoch)=>`@system/attempt/${fingerprint([id,epoch])}`;
const factId=(attempt,result)=>`@system/fact/${fingerprint([attempt,result])}`;
const row=(tenant,id,owner,model,createdAt,data)=>({tenant,id,owner,model,createdAt:String(createdAt),data});
const binding=(tenant,purpose,subject,revision)=>({tenant,purpose,subject,revision:String(revision)});
function ordinary(value,allowed,required=allowed){
  assertJson(value);if(!value||Array.isArray(value)||typeof value!=='object'||Object.keys(value).some(key=>!allowed.includes(key))||required.some(key=>!own(value,key)))fail('INVALID_EFFECT','Invalid effect request');return cloneData(value);
}

/** Ordinary model declarations, merged into the application's one prepared catalog.
 * Authoritative chronological `EffectStateEvent` history is enabled by default.
 */
export function effectModels(requestSchemas=messagingOperations, { stateHistory = true } = {}){
  if (!requestSchemas || typeof requestSchemas!=='object' || Array.isArray(requestSchemas)) fail('INVALID_EFFECT','Expected operation schemas');
  if (typeof stateHistory !== 'boolean') fail('INVALID_EFFECT', 'stateHistory must be a boolean');
  assertJson(requestSchemas);
  const operations=Object.keys(requestSchemas).sort();
  if (!operations.length || operations.some(op=>!op || requestSchemas[op]?.type!=='object')) fail('INVALID_EFFECT','Declare a request object schema per operation');
  const rate=schema({limit:{type:'integer',minimum:1},windowMs:{type:'integer',minimum:1},
    ownerLimit:{type:'integer',minimum:1}},['limit','windowMs']);
  const effect=schema({
    provider:string,protocolVersion:string,operation:{type:'string'},credentialId:string,
    credentialRevision:integer,revisionId:string,request:{type:'object'},requestEnvelope:envelope,
    requestDigest:string,providerOperationId:string,grant:schema({body:grantBody,proof:string}),
    state:{enum:allEffectStates},cancelRequested:{type:'boolean'},
    incarnation:string,dispatchIncarnation:string,dispatchFence:integer,leaseIncarnation:string,dueAt:integer,
    epoch:integer,rate,priority:{type:'string',pattern:'^[0-9]$'},leaseOwner:string,leaseUntil:integer,
    attemptId:string,lastFactId:string,reason:string,
  },['provider','protocolVersion','operation','credentialId','credentialRevision','revisionId','requestDigest',
    'providerOperationId','grant','state','dueAt','epoch','rate','priority']);
  // Validate plaintext before sealing. Persist exactly one encrypted request.
  effect.oneOf=[{properties:{request:{}},required:['request']},{properties:{requestEnvelope:{}},required:['requestEnvelope']}];
  return {
    Credential:{access:true,schema:schema({provider:string,activeRevision:integer,status:{enum:['active','revoked']}})},
    CredentialRevision:{
      schema:schema({credentialId:string,revision:integer,provider:string,status:{enum:['active','revoked']},envelope,rate},
        ['credentialId','revision','provider','status','envelope']),
      references:[reference('credential','credentialId','Credential')],
      indexes:[...shared.declaration.indexes, ...personal.declaration.indexes],
    },
    Effect:{
      schema:effect,variants:{field:'operation',payload:'request',cases:cloneData(requestSchemas)},
      references:[reference('credential','credentialId','Credential'),reference('revision','revisionId','CredentialRevision'),
        reference('attempt','attemptId','EffectAttempt'),reference('fact','lastFactId','EffectFact')],
      indexes:[...queue.declaration.indexes],
      memberships:queue.declaration.memberships,
      transitions:{field:'state',initial:['pending'],allow:effectAllow},
      ...(stateHistory ? { stateHistory: { states: allEffectStates, initial: ['pending'], allow: effectAllow, version: '1' } } : {}),
    },
    EffectAttempt:{
      transitions:{field:'state',initial:['started'],allow:{started:['unknown','known'],unknown:['known']}},
      schema:schema({limit:integer,windowMs:integer,ownerLimit:integer,effectId:string,credentialId:string,revision:integer,revisionId:string,providerOperationId:string,
        requestDigest:string,epoch:integer,worker:string,incarnation:string,startedAt:integer,state:{enum:['started','unknown','known']}},
        ['limit','windowMs','effectId','credentialId','revision','revisionId','providerOperationId','requestDigest','epoch','worker','startedAt','state']),
      references:[reference('effect','effectId','Effect'),reference('revision','revisionId','CredentialRevision')],
      memberships:[...shared.declaration.memberships, ...personal.declaration.memberships],
    },
    EffectFact:{schema:schema({effectId:string,attemptId:string,providerOperationId:string,observedAt:integer,
      observerEpoch:integer,observerIncarnation:string,result:schema({status:{enum:['accepted','rejected','unknown','absent']},
        providerId:string,reason:string,fence:integer,incarnation:string,reserved:{type:'boolean'}},['status'])},
      ['effectId','attemptId','providerOperationId','observedAt','observerEpoch','result']),
      references:[reference('effect','effectId','Effect'),reference('attempt','attemptId','EffectAttempt')]},
  };
}
async function load(tx,catalog,tenant,id,model){
  const value=await tx.get(sourceKey(tenant,id));if(value===undefined)return;
  try{const record=validateRecord(catalog,value);if(record.id!==id||record.tenant!==tenant||model&&record.model!==model)throw Error();return record;}catch{fail('CORRUPT_STATE','Invalid service source');}
}
function configured(providers,effect){
  const data=effect.data??effect;
  const provider=providers && own(providers,data.provider) && providers[data.provider];
  return provider&&provider.version===data.protocolVersion&&provider.operation===data.operation?provider:undefined;
}

/** Encrypted custody with request-bound authorization, including retained revisions. */
export function createCredentialCustody({catalog,keyring,getAuthority,clock=Date.now,grantMs=300000,getRestoreFence,getPreviousRestoreFence}){
  if(!catalog?.models?.Credential||!keyring?.seal||!keyring?.open||!keyring?.digest||typeof getAuthority!=='function'||!positive(grantMs)||getRestoreFence!==undefined&&typeof getRestoreFence!=='function'||getPreviousRestoreFence!==undefined&&typeof getPreviousRestoreFence!=='function')fail('INVALID_EFFECT','Invalid credential custody');
  const scope=(tx,context)=>resolveRequestAuthority(tx,catalog,context,getAuthority);
  const restoreFence=async()=>getRestoreFence===undefined?undefined:decodeDomain('id',await getRestoreFence());
  const previousRestoreFence=async()=>{if(getPreviousRestoreFence===undefined)return[];const value=await getPreviousRestoreFence();return(value===undefined?[]:Array.isArray(value)?value:[value]).map(value=>decodeDomain('id',value));};
  async function storeRevision(tx,context,input){
    input=ordinary(input,['id','owner','provider','secret','rate'],['id','provider','secret']);assertJson(context);context=cloneData(context);
    if(input.rate!==undefined)checkRate(input.rate);
    if(typeof input.secret!=='string'||!input.secret.length)fail('INVALID_CREDENTIAL','Provider secret must be nonempty text');
    const now=time(clock),authority=await scope(tx,context),old=await load(tx,catalog,context.tenant,input.id,'Credential');
    const owner=input.owner??old?.owner??context.actor,revision=old?BigInt(old.data.activeRevision)+1n:1n;
    const credential=row(context.tenant,input.id,owner,'Credential',old?.createdAt??now,{provider:input.provider,activeRevision:String(revision),status:'active'});
    if(old&&!await permitsRecord(authority,old,'update')||!await permitsRecord(authority,credential,old?'update':'create'))forbidden();
    if(old&&old.data.provider!==input.provider)fail('INVALID_CREDENTIAL','Provider is immutable');
    const secretEnvelope=keyring.seal({secret:input.secret},binding(context.tenant,'provider-credential',input.id,revision));
    const version=row(context.tenant,effectRevisionId(input.id,revision),owner,'CredentialRevision',now,{credentialId:input.id,revision:String(revision),provider:input.provider,status:'active',envelope:secretEnvelope,...(input.rate?{rate:input.rate}:{})});
    await mutateInTransaction(tx,catalog,context.tenant,[put(credential),put(version)]);
    const finalAuthority=await scope(tx,context);if(old&&!await permitsRecord(finalAuthority,old,'update')||!await permitsRecord(finalAuthority,credential,old?'update':'create'))forbidden();
    return {id:input.id,revision:String(revision)};
  }
  async function revoke(tx,context,{id,revision}){
    const authority=await scope(tx,context),credential=await load(tx,catalog,context.tenant,id,'Credential');
    if(!credential||!await permitsRecord(authority,credential,'update'))forbidden();
    const version=await load(tx,catalog,context.tenant,effectRevisionId(id,revision??credential.data.activeRevision),'CredentialRevision');if(!version)fail('INVALID_CREDENTIAL','Unknown credential revision');
    const changes=[put({...version,data:{...version.data,status:'revoked'}})];
    if(revision===undefined||String(revision)===credential.data.activeRevision)changes.push(put({...credential,data:{...credential.data,status:'revoked'}}));
    await mutateInTransaction(tx,catalog,context.tenant,changes);if(!await permitsRecord(await scope(tx,context),credential,'update'))forbidden();return {revoked:true};
  }
  async function grant(tx,context,effect){
    const authority=await scope(tx,context),credential=await load(tx,catalog,context.tenant,effect.credentialId,'Credential'),version=await load(tx,catalog,context.tenant,effectRevisionId(effect.credentialId,effect.credentialRevision),'CredentialRevision');
    if(!credential||!version||credential.data.status!=='active'||version.data.status!=='active'||credential.data.provider!==effect.provider||!await permitsRecord(authority,credential,'read')||!await permitsRecord(authority,{...credential,owner:version.owner},'read'))forbidden();
    const body={tenant:context.tenant,actor:context.actor,effectId:effect.id,credentialId:effect.credentialId,revision:String(effect.credentialRevision),provider:effect.provider,requestDigest:effect.requestDigest,...(effect.incarnation===undefined?{}:{incarnation:effect.incarnation}),expiresAt:String(time(clock)+BigInt(grantMs))};
    const proof=keyring.digest(body,binding(context.tenant,'credential-use-grant',effect.id,effect.credentialRevision));
    return {grant:{body,proof},rate:version.data.rate};
  }
  async function resolveForStart(tx,effect){
    const {body,proof}=effect.data.grant,expected={tenant:effect.tenant,actor:body.actor,effectId:effect.id,credentialId:effect.data.credentialId,revision:effect.data.credentialRevision,provider:effect.data.provider,requestDigest:effect.data.requestDigest,...(effect.data.incarnation===undefined?{}:{incarnation:effect.data.incarnation}),expiresAt:body.expiresAt};
    if(!same(body,expected)||!proofMatches(proof,keyring.digest(body,binding(effect.tenant,'credential-use-grant',effect.id,body.revision),proof.split(':')[0]))||BigInt(body.expiresAt)<=time(clock))forbidden();
    const authority=await scope(tx,{tenant:effect.tenant,actor:body.actor}),credential=await load(tx,catalog,effect.tenant,body.credentialId,'Credential'),version=await load(tx,catalog,effect.tenant,effect.data.revisionId,'CredentialRevision');
    if(!credential||!version||credential.data.status!=='active'||version.data.status!=='active'||version.data.provider!==body.provider||version.data.credentialId!==credential.id||version.data.revision!==body.revision||!await permitsRecord(authority,credential,'read')||!await permitsRecord(authority,{...credential,owner:version.owner},'read'))forbidden();
    if (!await dominates(authority,effect.owner)) forbidden();
    if (version.data.rate && !same(version.data.rate,effect.data.rate)) forbidden();
    const sealed={envelope:version.data.envelope,binding:binding(effect.tenant,'provider-credential',credential.id,body.revision)};
    const checked=keyring.open(sealed.envelope,sealed.binding);if(typeof checked.secret!=='string')fail('INVALID_CREDENTIAL','Provider secret must be text');
    return sealed;
  }
  async function resolveForRecovery(tx,effect){
    const attempt=await load(tx,catalog,effect.tenant,effect.data.attemptId,'EffectAttempt');
    if(!attempt||attempt.data.effectId!==effect.id||attempt.data.credentialId!==effect.data.credentialId||attempt.data.revisionId!==effect.data.revisionId||attempt.data.providerOperationId!==effect.data.providerOperationId||attempt.data.requestDigest!==effect.data.requestDigest||attempt.data.revision!==effect.data.credentialRevision||effect.data.providerOperationId!==fingerprint(['external-effect',effect.tenant,effect.id])||effect.data.revisionId!==effectRevisionId(effect.data.credentialId,effect.data.credentialRevision))fail('CORRUPT_STATE','Recovery requires the exact durable start proof');
    const version=await load(tx,catalog,effect.tenant,effect.data.revisionId,'CredentialRevision');
    if(!version||version.data.credentialId!==effect.data.credentialId||version.data.revision!==attempt.data.revision||version.data.provider!==effect.data.provider)fail('CORRUPT_STATE','Recovery credential identity differs');
    return {envelope:version.data.envelope,binding:binding(effect.tenant,'provider-credential',version.data.credentialId,version.data.revision)};
  }
  function open(sealed){const value=keyring.open(sealed.envelope,sealed.binding);if(!value||typeof value.secret!=='string'||!value.secret.length)fail('INVALID_CREDENTIAL','Provider secret must be nonempty text');return Buffer.from(value.secret,'utf8');}
  const sealRequest=(tenant,id,revision,value)=>keyring.seal(value,binding(tenant,'effect-request',id,revision));
  const openRequest=effect=>keyring.open(effect.data.requestEnvelope,binding(effect.tenant,'effect-request',effect.id,effect.data.credentialRevision));
  const requestDigest=(context,input,keyId=keyring.activeKey)=>keyring.digest([input.provider,input.protocolVersion,input.operation,input.request,...(input.incarnation===undefined?[]:[input.incarnation])],binding(context.tenant,'effect-request-digest',input.id,input.credentialRevision),keyId);
  return Object.freeze({storeRevision,revoke,grant,resolveForStart,resolveForRecovery,open,sealRequest,openRequest,requestDigest,restoreFence,previousRestoreFence});
}

/** Host composition point: accept alongside domain changes and the original receipt. */
export async function acceptEffectInTransaction(tx,catalog,context,input,{custody,providers,clock=Date.now}={}){
  assertJson(context);context=cloneData(context);
  input=ordinary(input,['id','owner','provider','protocolVersion','operation','credentialId','credentialRevision','request','rate','dueAt','priority'],['id','provider','protocolVersion','operation','credentialId','credentialRevision','request']);
  const provider=configured(providers,input);if(!provider)fail('UNSUPPORTED_EFFECT','Provider protocol or operation is unsupported');provider.validate(input.request);
  const existing=await load(tx,catalog,context.tenant,input.id,'Effect');if(existing)fail('DUPLICATE_EFFECT','Effect identity is already accepted');
  const incarnation=await custody.restoreFence();if(incarnation!==undefined)input.incarnation=incarnation;
  const now=time(clock),requestDigest=custody.requestDigest(context,input);
  const {grant,rate}=await custody.grant(tx,context,{...input,requestDigest});
  const revisionId=effectRevisionId(input.credentialId,input.credentialRevision);
  if (rate) {
    if (input.rate!==undefined && !same(input.rate,rate)) fail('INVALID_EFFECT','Rate differs from the pinned credential policy');
    input.rate=rate;
  }
  if (input.priority===undefined) input.priority='5';
  checkRate(input.rate);
  const dueAt=input.dueAt===undefined?now:decodeDomain('integer',input.dueAt);
  if(dueAt<0n||dueAt>=BigInt(grant.body.expiresAt))fail('INVALID_EFFECT','Scheduled time must precede credential grant expiry');
  const effect=row(context.tenant,input.id,input.owner??context.actor,'Effect',now,{...input,requestDigest,providerOperationId:fingerprint(['external-effect',context.tenant,input.id]),revisionId,grant,state:'pending',dueAt:String(dueAt),epoch:'0'});delete effect.data.id;delete effect.data.owner;
  validateRecord(catalog,effect);
  effect.data.requestEnvelope=custody.sealRequest(context.tenant,effect.id,effect.data.credentialRevision,effect.data.request);delete effect.data.request;
  const stateEv = await buildStateEventInTransaction(tx, catalog, context.tenant, effect, { now });
  await mutateInTransaction(tx,catalog,context.tenant,stateEv ? [put(effect), put(stateEv)] : [put(effect)]);await custody.resolveForStart(tx,effect);return {effectId:effect.id,providerOperationId:effect.data.providerOperationId};
}

/** Durable leases and start proofs fence effects; provider calls are outside tx. */
export function createEffectWorker({engine,custody,providers,workerId=randomUUID(),clock=Date.now,leaseMs=30000,apply,sharedQuota}={}){
  if(sharedQuota!==undefined && typeof sharedQuota!=='function'||!engine?.transact||!custody?.resolveForStart||!positive(leaseMs)||typeof workerId!=='string'||!workerId.length||apply!==undefined&&typeof apply!=='function')fail('INVALID_EFFECT','Invalid effect worker');
  const {catalog,tenant}=engine, partitions=queue.partitions(operationsFor(catalog));
  const failedLeases=new WeakMap(),rememberFailure=(error,token)=>{if(error&&typeof error==='object')failedLeases.set(error,token);return error;};
  const get=(tx,id,model='Effect')=>load(tx,catalog,tenant,id,model);
  const checkHistory=(tx,effect)=>assertAuthoritativeState(tx,catalog,tenant,effect);
  const save=async(tx,records,{recordState=true}={})=>{
    const expanded=[...records];
    if (recordState && catalog.models.EffectStateEvent) {
      const now = time(clock);
      const batchLastAt = new Map();
      for (const rec of records) {
        if (rec.model === 'Effect') {
          const ev = await buildStateEventInTransaction(tx, catalog, tenant, rec, { now, batchLastAt });
          if (ev) expanded.push(ev);
        }
      }
    }
    return mutateInTransaction(tx,catalog,tenant,expanded.map(put));
  };
  const owns=(effect,token)=>effect.id===token.effectId&&effect.data.epoch===token.epoch&&effect.data.leaseOwner===token.workerId&&effect.data.leaseIncarnation===token.incarnation;
  async function transaction(callback, checkPublication) {
    const incarnation = await custody.restoreFence();
    return engine.transact(tx => callback(tx, incarnation), {
      beforeCommit: async () => {
        if (await custody.restoreFence() !== incarnation)
          fail('RESTORE_FENCED', 'Worker incarnation changed before publication');
        checkPublication?.();
      },
    });
  }
  function checkDispatchWindow(data, now = time(clock)) {
    if (BigInt(data.leaseUntil) <= now) fail('STALE_LEASE', 'Effect lease expired');
    if (BigInt(data.grant.body.expiresAt) <= now) forbidden();
  }
  const needsReservation=(effect,incarnation)=>effect.data.incarnation!==undefined&&effect.data.incarnation!==incarnation&&effect.data.dispatchIncarnation!==incarnation;
  const qualified=provider=>provider?.capabilities?.restoreFence&&typeof provider.reserveRestore==='function';
  const predecessors=async effect=>[...new Set([effect.data.incarnation,effect.data.dispatchIncarnation,...await custody.previousRestoreFence()].filter(value=>value!==undefined))];
  const matches=(data,candidate,now)=>!candidate||data.state===candidate.state
    && data.operation===candidate.operation && BigInt(data.priority)===candidate.order[1]
    && BigInt(data.dueAt)===candidate.order[0] && candidate.order[0]<=now;
  async function claim(id,recovery=false,candidate){return transaction(async(tx,incarnation)=>{
    const effect=await get(tx,id);if(!effect)return {claimed:false};const now=time(clock),data=effect.data;if(data.incarnation!==undefined&&incarnation===undefined)fail('RESTORE_FENCED','Required external incarnation unavailable');const restoredLease=data.leaseIncarnation!==undefined&&data.leaseIncarnation!==incarnation;
    const allowed=recovery?['started','unknown'].includes(data.state)&&(data.leaseOwner===workerId||BigInt(data.leaseUntil)<=now||restoredLease):data.state==='pending'&&BigInt(data.dueAt)<=now||data.state==='leased'&&(BigInt(data.leaseUntil)<=now||restoredLease);
    if(!allowed||!matches(data,candidate,now))return {claimed:false};
    // Early recovery by the lease owner (or after a restore) does not
    // waive an explicit postponement beyond the original lease.
    if (data.state !== 'pending' && BigInt(data.dueAt) > BigInt(data.leaseUntil) && BigInt(data.dueAt) > now)
      return {claimed:false};
    if (await blocked(tx,engine,EFFECT_QUEUE,[data.operation,data.state],now)) return {claimed:false};
    await checkHistory(tx,effect);
    if(!configured(providers,effect)){await save(tx,[{...effect,data:{...data,state:'isolated',reason:'unsupported provider configuration'}}]);return {claimed:false,isolated:true};}
    const epoch=String(BigInt(data.epoch)+1n),next={...effect,data:{...data,epoch,leaseOwner:workerId,leaseUntil:String(now+BigInt(leaseMs)),dueAt:String(now+BigInt(leaseMs)),...(incarnation===undefined?{}:{leaseIncarnation:incarnation}),state:recovery?'unknown':'leased'}};
    await save(tx,[next]);return {claimed:true,effectId:id,epoch,workerId,recovery,...(incarnation===undefined?{}:{incarnation})};
  });}
  async function start(token) {
    // Wall time is outside the database read set. Recheck after staging
    // and the last restore fence read. Replays never release credentials.
    let admission;
    return transaction(async (tx, incarnation) => {
      if (token.incarnation !== incarnation) fail('RESTORE_FENCED', 'Worker token incarnation differs');
      const effect = await get(tx, token.effectId);
      if (!effect || !owns(effect, token)) fail('STALE_LEASE', 'Effect lease is obsolete');
      await checkHistory(tx, effect);
      const { data } = effect, aid = attemptId(effect.id, token.epoch);
      const prior = await get(tx, aid, 'EffectAttempt');
      if (data.state === 'started' && data.attemptId === aid && prior)
        return { effect, attemptId: aid, replayed: true };
      if (data.state !== 'leased') fail('STALE_LEASE', 'Effect lease expired');
      const now = time(clock);
      checkDispatchWindow(data, now);
      const provider = configured(providers, effect);
      if (!provider) fail('UNSUPPORTED_EFFECT', 'Provider protocol changed');
      const request = custody.openRequest(effect);
      provider.validate(request);
      if (!/^[A-Za-z0-9_-]{1,64}:[A-Za-z0-9_-]{43}$/.test(data.requestDigest))
        fail('CORRUPT_STATE', 'Accepted request digest is malformed');
      const digest = custody.requestDigest({ tenant }, { ...data, id: effect.id, request }, data.requestDigest.split(':')[0]);
      if (!proofMatches(data.requestDigest, digest) ||
          data.providerOperationId !== fingerprint(['external-effect', tenant, effect.id]) ||
          data.revisionId !== effectRevisionId(data.credentialId, data.credentialRevision))
        fail('CORRUPT_STATE', 'Accepted effect request identity changed');
      if (data.incarnation !== undefined && data.incarnation !== incarnation && !qualified(provider))
        fail('RESTORED_EFFECT_UNSAFE', 'Restored operation requires safe original-key status');
      const credential = await custody.resolveForStart(tx, effect);
      if (sharedQuota) await chargeSharedQuota(tx, sharedQuota, effect, aid, now);
      const charge = { limit: String(data.rate.limit), windowMs: String(data.rate.windowMs) };
      if (data.rate.ownerLimit !== undefined) charge.ownerLimit = String(data.rate.ownerLimit);
      const attempt = row(tenant, aid, effect.owner, 'EffectAttempt', now, {
        ...charge, effectId: effect.id, credentialId: data.credentialId, revision: data.credentialRevision,
        revisionId: data.revisionId, providerOperationId: data.providerOperationId, requestDigest: data.requestDigest,
        epoch: token.epoch, worker: token.workerId, ...(incarnation === undefined ? {} : { incarnation }),
        startedAt: String(now), state: 'started',
      });
      const next = { ...effect, data: { ...data, state: 'started', attemptId: aid } };
      await save(tx, [attempt, next]);
      await custody.resolveForStart(tx, next);
      admission = next.data;
      return { effect: next, attemptId: aid, credential, request, replayed: false };
    }, () => { if (admission) checkDispatchWindow(admission); });
  }
  function externalFence(result, token) {
    if (result.incarnation !== undefined && result.incarnation !== token.incarnation) return -1n;
    return typeof result.fence === 'string' && /^(0|[1-9][0-9]*)$/.test(result.fence)
      ? BigInt(result.fence) : -1n;
  }
  // A restored operation can only reserve. Recovery can only look up.
  // Dispatch may send after proving this lease is the exact external fence.
  async function contactProvider(provider, effect, token, secret, request) {
    const query = {
      operationId: effect.data.providerOperationId, secret, fence: token.epoch, incarnation: token.incarnation,
    };
    const restoring = needsReservation(effect, token.incarnation);
    const dispatch = request !== undefined;
    const unavailable = {
      status: 'unknown', reason: dispatch ? 'provider outcome unavailable' : 'provider lookup unavailable',
    };
    // Local custody failures must stay distinct from an unavailable provider.
    const expectedIncarnations = restoring ? await predecessors(effect) : undefined;
    try {
      if (restoring) {
        if (!qualified(provider)) return { status: 'unknown', reason: 'restored operation lacks incarnation reservation' };
        return (await provider.reserveRestore({ ...query, expectedIncarnations })) || unavailable;
      }
      let preflight;
      if (!dispatch || provider.capabilities?.providerFence) {
        if (!provider.lookup) return { status: 'unknown', reason: 'provider has no authoritative lookup' };
        preflight = await provider.lookup({ ...query });
        if (!preflight) return unavailable;
        if (!dispatch || preflight.status !== 'absent') return preflight;
        const fence = externalFence(preflight, token);
        if (fence < BigInt(token.epoch))
          return { status: 'unknown', reason: 'original operation absence lacks exact external fence' };
        if (fence > BigInt(token.epoch)) return preflight;
      }
      // A slow commit acknowledgement or provider lookup may have consumed
      // the remaining lease or grant. Keep the start for original-key recovery.
      if (await custody.restoreFence() !== token.incarnation) return unavailable;
      checkDispatchWindow(effect.data);
      const result = await provider.send({ ...query, request });
      if (!result) return unavailable;
      if (!preflight) return result;
      return { ...result, fence: preflight.fence,
        ...(preflight.incarnation === undefined ? {} : { incarnation: preflight.incarnation }) };
    } catch {
      return unavailable;
    } finally {
      secret.fill(0);
    }
  }
  // Every observation, including one submitted directly by a recovery worker,
  // must prove a retry is safe before it can release the original operation.
  function observation(effect, attempt, token, result) {
    const restoring = needsReservation(effect, token.incarnation);
    if (!restoring && result.status !== 'absent') return result;
    const provider = configured(providers, effect);
    const epoch = BigInt(token.epoch);
    const fence = externalFence(result, token);
    if (restoring && (!qualified(provider) || result.reserved !== true ||
        result.incarnation !== token.incarnation || fence <= epoch))
      return { status: 'unknown', reason: 'restore reservation evidence missing' };
    if (result.status === 'absent') {
      const capabilities = provider?.capabilities;
      const recovery = token.recovery === true && epoch > BigInt(attempt.data.epoch);
      const superseded = restoring || (capabilities?.providerFence === true && fence > epoch);
      // A send's own epoch still permits that send. A later recovery lookup
      // can use its own epoch, or a reservation can advance beyond the lease.
      if (capabilities?.safeRetryAfterAbsent !== true ||
          (result.incarnation !== undefined && result.incarnation !== token.incarnation) ||
          (capabilities.providerFence && fence < epoch) ||
          (!recovery && !superseded))
        return { status: 'unknown', reason: 'provider absence does not fence obsolete starts' };
    }
    return result;
  }
  async function recordResult(token,aid,result){return transaction(async(tx,incarnation)=>{
    if(token.incarnation!==incarnation)fail('RESTORE_FENCED','Completion token incarnation differs');result=ordinary(result,['status','providerId','reason','fence','incarnation','reserved'],['status']);if(!['accepted','rejected','unknown','absent'].includes(result.status))fail('INVALID_EFFECT','Invalid provider fact');
    const effect=await get(tx,token.effectId),attempt=await get(tx,aid,'EffectAttempt');if(!effect||!attempt||attempt.data.effectId!==effect.id||attempt.data.providerOperationId!==effect.data.providerOperationId||attempt.data.requestDigest!==effect.data.requestDigest)fail('CORRUPT_STATE','Provider fact has no exact start proof');
    if(!token.recovery&&(attempt.data.epoch!==token.epoch||attempt.data.worker!==token.workerId))fail('STALE_LEASE','Provider fact attempt differs from worker lease');
    result = observation(effect, attempt, token, result);
    const now=time(clock),fid=factId(aid,result),fact=row(tenant,fid,effect.owner,'EffectFact',now,{effectId:effect.id,attemptId:aid,providerOperationId:effect.data.providerOperationId,observedAt:String(now),observerEpoch:token.epoch,...(incarnation===undefined?{}:{observerIncarnation:incarnation}),result});
    const old=await get(tx,fid,'EffectFact'),records=old?[]:[fact];if(old&&!same(old.data.result,result))fail('CORRUPT_STATE','Provider fact changed');
    records.push({...attempt,data:{...attempt.data,state:result.status==='unknown'&&attempt.data.state!=='known'?'unknown':'known'}});
    const current=owns(effect,token)&&effect.data.attemptId===aid&&['started','unknown'].includes(effect.data.state);
    const observedState=result.status==='absent'&&effect.data.cancelRequested?'cancelled':{accepted:'succeeded',rejected:'rejected',unknown:'unknown',absent:'pending'}[result.status];
    if(current){
      await checkHistory(tx,effect);
      if(result.reserved&&(!result.fence||result.incarnation!==incarnation||BigInt(result.fence)<=BigInt(token.epoch)))fail('INVALID_EFFECT','Restore reservation proof differs');const state=observedState,epoch=result.fence!==undefined&&BigInt(result.fence)>BigInt(effect.data.epoch)?result.fence:effect.data.epoch;records.push({...effect,data:{...effect.data,epoch,...(result.reserved?{dispatchIncarnation:incarnation,dispatchFence:result.fence}:{}),state,lastFactId:fid,dueAt:result.status==='unknown'?effect.data.leaseUntil:String(now)}});
    }
    if(records.length)await save(tx,records);return {current,state:current?observedState:effect.data.state,factId:fid};
  });}
  async function applyResult(id,candidate){return transaction(async(tx,incarnation)=>{
    const effect=await get(tx,id);if(!effect||effect.data.state==='applied')return {applied:false};
    const now=time(clock);
    if(effect.data.state!=='succeeded'||BigInt(effect.data.dueAt)>now||!matches(effect.data,candidate,now)||
       await blocked(tx,engine,EFFECT_QUEUE,[effect.data.operation,'succeeded'],now))return {applied:false};
    await checkHistory(tx,effect);
    const fact=await get(tx,effect.data.lastFactId,'EffectFact');if(!fact||fact.data.effectId!==id||fact.data.result.status!=='accepted')fail('CORRUPT_STATE','Application has no accepted fact');
    const changes=apply?await apply(tx,{effect:cloneData(effect),fact:cloneData(fact)}):[];if(!Array.isArray(changes))fail('INVALID_EFFECT','Application planner must return source commands');
    const appliedEffect = { ...effect, data: { ...effect.data, state: 'applied' } };
    const stateEv = await buildStateEventInTransaction(tx, catalog, tenant, appliedEffect, { now: time(clock) });
    await mutateInTransaction(tx, catalog, tenant, [...changes, put(appliedEffect), ...(stateEv ? [put(stateEv)] : [])]);return {applied:true};
  });}
  async function runOne(id,candidate){
    const token=await claim(id,false,candidate);if(!token.claimed)return {...token,...await applyResult(id,candidate)};
    let started;
    try{started=await start(token);}catch(error){
      if(error.code==='RESTORE_FENCED')return {effectId:id,error:error.code,restorationRequired:true};
      if(error.code==='STALE_LEASE')return {effectId:id,error:error.code};
      if(error.historyMismatch)return {effectId:id,error:error.code,historyMismatch:true};
      if(['STORAGE_CONFLICT','COMMIT_UNKNOWN','STORAGE_ERROR'].includes(error.code))return {effectId:id,error:error.code,recoveryRequired:error.code==='COMMIT_UNKNOWN'};
      await transaction(async(tx,incarnation)=>{if(token.incarnation!==incarnation)fail('RESTORE_FENCED','Worker error belongs to old incarnation');const effect=await get(tx,id);if(effect&&owns(effect,token)&&effect.data.state==='leased'){await checkHistory(tx,effect);await save(tx,[{...effect,data:{...effect.data,state:error.code==='RATE_LIMIT'?'pending':'isolated',dueAt:String(time(clock)+BigInt(error.retryMs??effect.data.rate.windowMs)),reason:error.code??'start rejected'}}]);}});
      return {effectId:id,error:error.code??'ERROR'};
    }
    if(started.replayed)return {effectId:id,state:'started',recoveryRequired:true};
    let secret;
    try{
      const provider=configured(providers,started.effect);if(!provider)fail('UNSUPPORTED_EFFECT','Dispatch provider configuration changed');
      secret = custody.open(started.credential);
      const result = await contactProvider(provider, started.effect, token, secret, cloneData(started.request));
      const recorded=await recordResult(token,started.attemptId,result);if(recorded.current&&recorded.state==='succeeded')await applyResult(id);return {effectId:id,...recorded};
    }catch(error){throw rememberFailure(error,token);}finally{secret?.fill(0);}
  }
  async function reconcile(id,candidate){
    const token=await claim(id,true,candidate);if(!token.claimed)return token;
    let secret;
    try{
      const effect=await engine.read(tx=>get(tx,id));if(!effect)fail('CORRUPT_STATE','Recovery effect disappeared');const provider=configured(providers,effect);if(!provider)fail('UNSUPPORTED_EFFECT','Recovery provider configuration changed');
      const sealed = await engine.read(tx => custody.resolveForRecovery(tx, effect));
      secret = custody.open(sealed);
      const result = await contactProvider(provider, effect, token, secret);
      const recorded=await recordResult(token,effect.data.attemptId,result);if(recorded.current&&recorded.state==='succeeded')await applyResult(id);return {effectId:id,...recorded};
    }catch(error){throw rememberFailure(error,token);}finally{secret?.fill(0);}
  }
  async function deferJobFailure(id,error){
    const code=typeof error?.code==='string'&&error.code.length?error.code:'ERROR';
    if(['SERVICE_CLOSED','STORAGE_CLOSED','RESTORE_FENCED'].includes(code))throw error;
    if(error?.historyMismatch)return {effectId:id,error:code,historyMismatch:true};
    const storageFailure=['STORAGE_CONFLICT','COMMIT_UNKNOWN','STORAGE_ERROR','STORAGE_LIMIT'].includes(code),token=error&&typeof error==='object'?failedLeases.get(error):undefined;
    return transaction(async tx=>{
      const effect=await get(tx,id);if(!effect)return {effectId:id,error:code};
      if(effect.data.state==='applied')return {effectId:id,error:code,applied:true};
      if(effect.data.state!=='succeeded'&&(!token||!owns(effect,token)))return {effectId:id,error:code,stale:true};
      if(effect.data.state==='succeeded'||storageFailure&&['pending','leased','started','unknown'].includes(effect.data.state)){
        // A late planner failure must not shorten a peer's durable deferral.
        const next=time(clock)+BigInt(leaseMs);
        const dueAt=BigInt(effect.data.dueAt)>next ? effect.data.dueAt : String(next);
        if (dueAt!==effect.data.dueAt)
          await save(tx,[{...effect,data:{...effect.data,dueAt,reason:code}}],{recordState:false});
        return {effectId:id,error:code,deferred:true,dueAt,...(effect.data.state==='succeeded'?{applicationPending:true}:{recoveryRequired:true})};
      }
      if(['pending','leased','started','unknown'].includes(effect.data.state)){await checkHistory(tx,effect);await save(tx,[{...effect,data:{...effect.data,state:'isolated',reason:code}}]);return {effectId:id,error:code,isolated:true};}
      return {effectId:id,error:code};
    });
  }
  async function drain({maxJobs=100,partition,limits,offset=0}={}) {
    const selected=partitions.filter(p=>partition===undefined || same(p,partition));
    if (!selected.length || !Number.isSafeInteger(maxJobs) || maxJobs<0 || (limits && !positive(limits.maxOutput)))
      fail('INVALID_EFFECT','Invalid worker budget or partition');
    return queue.drain(engine,selected,async candidate=>{
      const {sourceId,partition:[operation,state]}=candidate;
      const handle=state==='succeeded'?applyResult:['started','unknown'].includes(state)?reconcile:runOne;
      try { return await handle(sourceId,{...candidate,operation,state}); }
      catch(error) { return deferJobFailure(sourceId,error); }
    },{maxJobs,limits,offset,clock:()=>time(clock)});
  }
  async function cancel(id){return transaction(async(tx,incarnation)=>{
    const effect=await get(tx,id);if(!effect)return {cancelled:false};
    if(effect.data.state==='applied')return {cancelled:false,alreadyApplied:true};
    if(effect.data.state==='cancelled')return {cancelled:true};
    await checkHistory(tx,effect);
    const inFlight=['started','unknown','succeeded'].includes(effect.data.state);
    const data={...effect.data,cancelRequested:true,...(inFlight?{}:{state:'cancelled',epoch:String(BigInt(effect.data.epoch)+1n)})};
    await save(tx,[{...effect,data}],{recordState:!inFlight});return {cancelled:!inFlight,inFlight};
  });}
  return Object.freeze({claim,start,recordResult,apply:applyResult,runOne,reconcile,drain,cancel});
}
