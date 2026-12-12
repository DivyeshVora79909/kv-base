import { createHmac, timingSafeEqual } from 'node:crypto';
import { sourceKey } from './keys.mjs';
import { mutateInTransaction } from './mutate.mjs';
import { treeReadWindow } from './read-window.mjs';
import { validateRecord } from './catalog.mjs';
import { assertJson, cloneData, decodeDomain, fail, fingerprint, freezeDeep } from './values.mjs';

export const WEBHOOK_QUEUE=freezeDeep(['Webhook',['provider','state'],['dueAt']]);
const put=record=>({type:'put',record});
const invalid=()=>fail('INVALID_SERVICE','Invalid webhook configuration');
const denied=()=>fail('FORBIDDEN','Invalid webhook');
const bad=()=>fail('BAD_REQUEST','Invalid webhook event');
const text={type:'string',minLength:1};
const integer={type:'string',pattern:'^(0|[1-9][0-9]*)$'};

/** The host defines the accepted payload and the possible business targets in
 * its existing catalog. No raw HTTP headers, signing keys or bearer grants. */
export function webhookModel({targets,payload}) {
  return {
    schema:{type:'object',additionalProperties:false,
      properties:{provider:text,eventId:text,targetId:text,sequence:integer,payload,digest:text,
        state:{enum:['pending','applied','stale','isolated']},dueAt:integer},
      required:['provider','eventId','targetId','sequence','payload','digest','state','dueAt']},
    references:[{slot:'target',field:'targetId',targets,many:false,onDelete:'reject'}],
    indexes:[{version:'1',partitionFields:WEBHOOK_QUEUE[1],orderFields:WEBHOOK_QUEUE[2],
      roles:{provider:'string',state:'string',dueAt:'integer'},inputs:{due:'integer'},
      aggregates:{nextDue:{monoid:'min',input:'due'}}}],
    memberships:[{slot:'inbox',index:WEBHOOK_QUEUE,partition:[{field:'provider'},{field:'state'}],
      order:[{field:'dueAt'}],inputs:{due:{field:'dueAt'}},onMissing:'reject'}],
  };
}

/** Inbound authenticated JSON events. Only pure domain functions run in the
 * transaction. A successful HTTP acknowledgment means the inbox row committed. */
export function createWebhookInbox({engine,providers,clock=Date.now,checkFence=async()=>{}}) {
  const {catalog,tenant}=engine;
  if (!engine.store?.capabilities?.durable || !catalog.models.Webhook || catalog.models.Webhook.access
    || typeof clock!=='function' || typeof checkFence!=='function' || !providers) invalid();
  const handlers=new Map(), keys=new Set();
  for (const [name,config] of Object.entries(providers)) {
    const {key,targetModel,sequenceField,parse,matches,apply}=config;
    const model=catalog.models[targetModel];
    if (!/^[a-z][a-z0-9-]{0,63}$/.test(name) || !Buffer.isBuffer(key) || key.length<32
      || keys.has(fingerprint(key.toString('hex'))) || !model || model.managed || targetModel==='Webhook'
      || !catalog.models.Webhook.references.some(ref=>ref.field==='targetId'&&ref.targets.includes(targetModel))
      || typeof sequenceField!=='string'|| !Object.hasOwn(model.schema.properties,sequenceField)
      || ![parse,matches,apply].every(fn=>typeof fn==='function')) invalid();
    keys.add(fingerprint(key.toString('hex')));
    handlers.set(name,{key:Buffer.from(key),targetModel,sequenceField,parse,matches,apply});
  }
  async function target(tx,handler,event) {
    const record=await tx.get(sourceKey(tenant,event.targetId));
    if (!record || record.tenant!==tenant || record.id!==event.targetId || record.model!==handler.targetModel) denied();
    const valid=validateRecord(catalog,record);
    let matched;
    try { matched=handler.matches(cloneData(valid),cloneData(event)); } catch { denied(); }
    if (matched!==true) denied();
    return valid;
  }
  async function receive(provider,signature,body) {
    const handler=handlers.get(provider);
    if (!handler || typeof signature!=='string' || !/^[0-9a-f]{64}$/i.test(signature) || !Buffer.isBuffer(body)) denied();
    const mac=createHmac('sha256',handler.key).update(body).digest();
    if (!timingSafeEqual(mac,Buffer.from(signature,'hex'))) denied();
    let event;
    try {
      const input=JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(body));
      assertJson(input);
      event=handler.parse(input);
      assertJson(event);
      if (!event || Object.keys(event).sort().join(',')!=='eventId,payload,sequence,targetId') bad();
      decodeDomain('id',event.eventId); decodeDomain('id',event.targetId);
      if (decodeDomain('integer',event.sequence)<0n) bad();
      event=cloneData(event);
    } catch { bad(); }
    const id='@system/webhook/'+fingerprint([tenant,provider,event.eventId]);
    const digest=fingerprint(event), dueAt=String(clock());
    await checkFence();
    await engine.transact(async tx=>{
      const old=await tx.get(sourceKey(tenant,id));
      if (old) {
        if (old.model!=='Webhook'||old.data.digest!==digest||old.data.provider!==provider)
          fail('RECEIPT_MISMATCH','Webhook event identity already used');
        return;
      }
      const data={...event,provider,digest,dueAt,state:'pending'};
      const row={id,tenant,owner:tenant,createdAt:dueAt,model:'Webhook',data};
      try { validateRecord(catalog,row); } catch { bad(); }
      row.owner=(await target(tx,handler,event)).owner;
      await mutateInTransaction(tx,catalog,tenant,[put(row)]);
    },{beforeCommit:checkFence});
    return {accepted:true};
  }
  function processOne(provider,id,isolate=false) {
    const handler=handlers.get(provider);
    return engine.transact(async tx=>{
      const row=await tx.get(sourceKey(tenant,id));
      if (!row || row.model!=='Webhook' || row.data.provider!==provider
        || row.data.state!=='pending' || BigInt(row.data.dueAt)>BigInt(clock())) return;
      const {eventId,targetId,sequence,payload}=row.data, event={eventId,targetId,sequence,payload};
      const changes=[];
      let state='isolated';
      if (!isolate) {
        const record=await target(tx,handler,event), field=handler.sequenceField;
        const previous=Object.hasOwn(record.data,field)?decodeDomain('integer',record.data[field]):-1n;
        state=BigInt(sequence)>previous?'applied':'stale';
        if (state==='applied') {
          let data;
          try {
            data=handler.apply(cloneData(record),cloneData(event));
            assertJson(data);
          } catch { bad(); }
          if (!data || typeof data!=='object'||Array.isArray(data)) bad();
          changes.push(put({...record,data:{...data,[field]:sequence}}));
        }
      }
      changes.push(put({...row,data:{...row.data,state}}));
      await mutateInTransaction(tx,catalog,tenant,changes);
      return state;
    },{beforeCommit:checkFence});
  }
  async function drain(provider,{maxJobs=32}={}) {
    if (!handlers.has(provider)||!Number.isSafeInteger(maxJobs)||maxJobs<1) invalid();
    await checkFence();
    const partition=[provider,'pending'], end=Math.min(128,maxJobs);
    const page=await engine.read(tx=>treeReadWindow(tx,catalog,{tenant,index:WEBHOOK_QUEUE,partition},{
      ranks:{start:0,end},range:{upper:{value:[BigInt(clock())]}},
      limits:{maxBatches:1000,maxNodes:1000,batchKeys:32,maxOutput:end,maxBytes:4194304},
    }));
    const outcomes=[];
    for (const {sourceId} of page.occurrences) {
      try { outcomes.push(await processOne(provider,sourceId)); }
      catch (error) {
        if (!['FORBIDDEN','INVALID_RECORD','VALIDATION_FAILED','BAD_REQUEST','INVALID_REFERENCE','DUPLICATE_CLAIM'].includes(error.code)) throw error;
        outcomes.push(await processOne(provider,sourceId,true));
      }
    }
    return {outcomes};
  }
  const subscriptions=()=>[...handlers.keys()].map(provider=>({
    engine,index:WEBHOOK_QUEUE,partition:[provider,'pending'],resource:'webhook/'+provider,run:options=>drain(provider,options),
  }));
  return Object.freeze({receive,drain,subscriptions,tenant,targetModels:[...handlers.values()].map(h=>h.targetModel)});
}
