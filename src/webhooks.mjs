import { createHmac, timingSafeEqual } from 'node:crypto';
import { sourceKey } from './keys.mjs';
import { mutateInTransaction } from './mutate.mjs';
import { defineQueue } from './queue.mjs';
import { validateRecord } from './catalog.mjs';
import { buildStateEventInTransaction, stateHistoryIndex } from './state-resources.mjs';
import { assertJson, cloneData, decodeDomain, fail, fingerprint } from './values.mjs';

const queue = defineQueue({ model: 'Webhook', group: 'provider', states: ['pending'], slot: 'inbox' });
export const WEBHOOK_QUEUE = queue.index;
export const WEBHOOK_STATE_HISTORY = stateHistoryIndex('Webhook');
const put = record => ({ type: 'put', record });
const invalid = () => fail('INVALID_SERVICE', 'Invalid webhook configuration');
const denied = () => fail('FORBIDDEN', 'Invalid webhook');
const bad = () => fail('BAD_REQUEST', 'Invalid webhook event');
const text = { type: 'string', minLength: 1 };
const integer = { type: 'string', pattern: '^(0|[1-9][0-9]*)$' };
const webhookStates = ['pending', 'applied', 'stale', 'isolated'];
const webhookAllow = { pending: ['applied', 'stale', 'isolated'] };

/** The host defines the accepted payload and the possible business targets in
 * its existing catalog. No raw HTTP headers, signing keys or bearer grants.
 * Authoritative chronological `WebhookStateEvent` history is enabled by default.
 */
export function webhookModel({ targets, payload, stateHistory = true }) {
  if (typeof stateHistory !== 'boolean') invalid();
  return {
    schema: {
      type: 'object',
      additionalProperties: false,
      properties: {
        provider: text,
        eventId: text,
        targetId: text,
        sequence: integer,
        payload,
        digest: text,
        state: { enum: webhookStates },
        dueAt: integer,
      },
      required: ['provider', 'eventId', 'targetId', 'payload', 'digest', 'state', 'dueAt'],
    },
    references: [{ slot: 'target', field: 'targetId', targets, many: false, onDelete: 'reject' }],
    ...queue.declaration,
    transitions: { field: 'state', initial: ['pending'], allow: webhookAllow },
    ...(stateHistory ? { stateHistory: { states: webhookStates, initial: ['pending'], allow: webhookAllow, version: '1' } } : {}),
  };
}

/** Inbound authenticated JSON events. Only pure domain functions run in the
 * transaction. A successful HTTP acknowledgment means the inbox row committed. */
export function createWebhookInbox({ engine, providers, clock = Date.now, checkFence = async () => {} }) {
  const { catalog, tenant } = engine;
  if (
    !engine.store?.capabilities?.durable ||
    !catalog.models.Webhook ||
    catalog.models.Webhook.access ||
    typeof clock !== 'function' ||
    typeof checkFence !== 'function' ||
    !providers
  )
    invalid();
  const handlers = new Map(),
    keys = new Set();
  for (const [name, config] of Object.entries(providers)) {
    const { key, verify, targetModel, sequenceField, parse, matches, apply } = config;
    const model = catalog.models[targetModel];
    if (
      !/^[a-z][a-z0-9-]{0,63}$/.test(name) ||
      !model ||
      model.managed ||
      targetModel === 'Webhook' ||
      !catalog.models.Webhook.references.some(
        ref => ref.field === 'targetId' && ref.targets.includes(targetModel),
      ) ||
      (sequenceField !== undefined &&
        (typeof sequenceField !== 'string' ||
          !sequenceField ||
          !Object.hasOwn(model.schema.properties, sequenceField))) ||
      ![parse, matches, apply].every(fn => typeof fn === 'function')
    )
      invalid();
    let authenticate = verify;
    if (key !== undefined) {
      if (
        verify !== undefined ||
        !Buffer.isBuffer(key) ||
        key.length < 32 ||
        keys.has(fingerprint(key.toString('hex')))
      )
        invalid();
      keys.add(fingerprint(key.toString('hex')));
      const secret = Buffer.from(key);
      authenticate = ({ body, signature }) =>
        typeof signature === 'string' &&
        /^[0-9a-f]{64}$/i.test(signature) &&
        timingSafeEqual(createHmac('sha256', secret).update(body).digest(), Buffer.from(signature, 'hex'));
    }
    if (typeof authenticate !== 'function') invalid();
    handlers.set(name, { authenticate, targetModel, sequenceField, parse, matches, apply });
  }
  async function target(tx, handler, event) {
    const record = await tx.get(sourceKey(tenant, event.targetId));
    if (
      !record ||
      record.tenant !== tenant ||
      record.id !== event.targetId ||
      record.model !== handler.targetModel
    )
      denied();
    const valid = validateRecord(catalog, record);
    let matched;
    try {
      matched = handler.matches(cloneData(valid), cloneData(event));
    } catch {
      denied();
    }
    if (matched !== true) denied();
    return valid;
  }
  async function receive(provider, signature, bytes, headers = {}) {
    const handler = handlers.get(provider);
    if (!handler || !Buffer.isBuffer(bytes)) denied();
    const body = Buffer.from(bytes);
    try {
      const valid = await handler.authenticate({
        tenant,
        provider,
        signature,
        body: Buffer.from(body),
        headers: structuredClone(headers),
      });
      if (valid !== true) denied();
    } catch {
      denied();
    }
    let event;
    try {
      const input = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(body));
      assertJson(input);
      event = handler.parse(input);
      assertJson(event);
      const shape = handler.sequenceField ? 'eventId,payload,sequence,targetId' : 'eventId,payload,targetId';
      if (!event || Object.keys(event).sort().join(',') !== shape) bad();
      decodeDomain('id', event.eventId);
      decodeDomain('id', event.targetId);
      if (handler.sequenceField && decodeDomain('integer', event.sequence) < 0n) bad();
      event = cloneData(event);
    } catch {
      bad();
    }
    const id = '@system/webhook/' + fingerprint([tenant, provider, event.eventId]);
    const digest = fingerprint(event),
      dueAt = String(clock());
    await checkFence();
    await engine.transact(
      async tx => {
        const old = await tx.get(sourceKey(tenant, id));
        if (old) {
          if (old.model !== 'Webhook' || old.data.digest !== digest || old.data.provider !== provider)
            fail('RECEIPT_MISMATCH', 'Webhook event identity already used');
          return;
        }
        const data = { ...event, provider, digest, dueAt, state: 'pending' };
        const row = { id, tenant, owner: tenant, createdAt: dueAt, model: 'Webhook', data };
        try {
          validateRecord(catalog, row);
        } catch {
          bad();
        }
        row.owner = (await target(tx, handler, event)).owner;
        const stateEv = await buildStateEventInTransaction(tx, catalog, tenant, row, { now: BigInt(dueAt) });
        await mutateInTransaction(tx, catalog, tenant, stateEv ? [put(row), put(stateEv)] : [put(row)]);
      },
      { beforeCommit: checkFence },
    );
    return { accepted: true };
  }
  const worker = queue.worker({
    engine,
    clock,
    checkFence,
    groups: [...handlers.keys()],
    resource: provider => 'webhook/' + provider,
    async process(row, tx) {
      const { provider, eventId, targetId, sequence, payload } = row.data;
      const handler = handlers.get(provider),
        field = handler.sequenceField;
      const event = { eventId, targetId, payload };
      if (sequence !== undefined) event.sequence = sequence;
      if (!!field !== (sequence !== undefined)) invalid();
      const record = await target(tx, handler, event);
      const previous =
        field && Object.hasOwn(record.data, field) ? decodeDomain('integer', record.data[field]) : -1n;
      if (field && BigInt(sequence) <= previous) return { data: { ...row.data, state: 'stale' } };
      let data;
      try {
        data = handler.apply(cloneData(record), cloneData(event));
        assertJson(data);
      } catch {
        bad();
      }
      if (!data || typeof data !== 'object' || Array.isArray(data)) bad();
      const changes = [put({ ...record, data: field ? { ...data, [field]: sequence } : data })];
      return { data: { ...row.data, state: 'applied' }, changes };
    },
    isolate(error) {
      if (
        [
          'FORBIDDEN',
          'INVALID_RECORD',
          'VALIDATION_FAILED',
          'INVALID_TRANSITION',
          'RATE_LIMIT',
          'BAD_REQUEST',
          'INVALID_REFERENCE',
          'DUPLICATE_CLAIM',
        ].includes(error.code)
      )
        return row => ({ data: { ...row.data, state: 'isolated' } });
    },
  });
  async function drain(provider, { maxJobs = 32 } = {}) {
    if (!handlers.has(provider) || !Number.isSafeInteger(maxJobs) || maxJobs < 1) invalid();
    return worker.drain({ partition: [provider, 'pending'], maxJobs: Math.min(128, maxJobs) });
  }
  const subscriptions = () => worker.subscriptions().map(entry => ({ ...entry, lane: 'webhook' }));
  return Object.freeze({
    receive,
    drain,
    subscriptions,
    tenant,
    targetModels: [...handlers.values()].map(h => h.targetModel),
  });
}
