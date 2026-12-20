import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomBytes } from 'node:crypto';
import {
  createMemoryStore,
  openSqliteStore,
  openSurrealKvStore,
  prepareCatalog,
  createEngine,
  createDerivedRuntime,
  createKeyring,
  createIdentity,
  createAuthChannel,
  signExternalPasskeyAttestation,
  createCredentialCustody,
  createEffectWorker,
  acceptEffectInTransaction,
  effectModels,
  messagingOperations,
  EFFECT_STATE_HISTORY,
  webhookModel,
  createWebhookInbox,
  WEBHOOK_STATE_HISTORY,
  treeAggregate,
} from '../src/index.mjs';

const put = record => ({ type: 'put', record });
const rootDir = dirname(dirname(fileURLToPath(import.meta.url)));
const surrealAddon = join(rootDir, '.local', 'surrealkv.node');
const hasSurrealKv = existsSync(surrealAddon);

function makeMultiEngineCatalog() {
  const packedIdxCreated = ['Invoice', ['invoice'], ['createdAt']];
  const packedIdxEffective = ['Invoice', ['invoice'], ['effectiveAt']];
  const derivedDefs = [
    {
      id: 'tenant_balance',
      consistency: 'eventual',
      shards: 4,
      source: { kind: 'index', index: packedIdxEffective },
      partitionFields: ['tenant'],
      orderFields: ['balance'],
      roles: { tenant: 'id', balance: 'integer' },
      inputs: { balance: 'integer' },
      aggregates: { total: { monoid: 'sum', input: 'balance' } },
      projection: {
        partition: [{ tenant: true }],
        order: [{ aggregate: 'balance' }],
        inputs: { balance: { aggregate: 'balance' } },
      },
    },
    {
      id: 'live_tx_sum',
      consistency: 'transactional',
      source: { kind: 'index', index: packedIdxEffective },
      partitionFields: [],
      orderFields: ['balance'],
      roles: { balance: 'integer' },
      inputs: { balance: 'integer' },
      aggregates: { grand: { monoid: 'sum', input: 'balance' } },
      projection: {
        partition: [],
        order: [{ aggregate: 'balance' }],
        inputs: { balance: { aggregate: 'balance' } },
      },
    },
  ];
  const catalog = prepareCatalog(
    {
      name: 'multi-engine-v2',
      version: '1',
      models: {
        Invoice: {
          access: true,
          schema: { type: 'object', properties: { status: { enum: ['open', 'paid'] } }, required: ['status'], additionalProperties: false },
          indexes: [
            {
              origin: true,
              partitionFields: ['invoice'],
              roles: { invoice: 'id' },
              packed: true,
              participants: ['Line'],
              orderings: [
                {
                  version: '1',
                  orderFields: ['createdAt'],
                  roles: { createdAt: 'integer' },
                  inputs: { one: 'integer' },
                  aggregates: { count: { monoid: 'sum', input: 'one' } },
                },
                {
                  version: '1',
                  orderFields: ['effectiveAt'],
                  roles: { effectiveAt: 'integer' },
                  inputs: { amount: 'integer' },
                  aggregates: {
                    balance: { monoid: 'sum', input: 'amount' },
                    stats: { monoid: 'variance', input: 'amount' },
                  },
                },
              ],
            },
          ],
        },
        Line: {
          schema: {
            type: 'object',
            properties: { invoiceId: { type: 'string' }, effectiveAt: { type: 'string' }, amount: { type: 'string' } },
            required: ['invoiceId', 'effectiveAt', 'amount'],
            additionalProperties: false,
          },
          references: [{ slot: 'invoice', field: 'invoiceId', targets: ['Invoice'], many: false, onDelete: 'reject' }],
          memberships: [
            {
              declaringModel: 'Invoice',
              partitionFields: ['invoice'],
              partition: [{ field: 'invoiceId' }],
              onMissing: 'reject',
              orderings: [
                { slot: 'byCreated', orderFields: ['createdAt'], order: [{ header: 'createdAt' }], inputs: { one: { constant: '1' } } },
                { slot: 'byEffective', orderFields: ['effectiveAt'], order: [{ field: 'effectiveAt' }], inputs: { amount: { field: 'amount' } } },
              ],
            },
          ],
        },
        ...effectModels(messagingOperations),
        Webhook: webhookModel({
          targets: ['Invoice'],
          payload: { type: 'object', properties: { status: { enum: ['paid'] } }, required: ['status'], additionalProperties: false },
        }),
      },
    },
    { derivedIndexes: derivedDefs },
  );
  return { catalog, packedIdxCreated, packedIdxEffective };
}

async function openBackend(kind) {
  if (kind === 'memory') {
    const store = createMemoryStore();
    return { store, durable: false, reopen: null, cleanup: async () => {} };
  }
  const dir = mkdtempSync(join(tmpdir(), `kv-base-multi-${kind}-`));
  if (kind === 'sqlite') {
    const dbPath = join(dir, 'app.sqlite');
    let store = openSqliteStore(dbPath);
    return {
      get store() {
        return store;
      },
      durable: true,
      reopen: async () => {
        await store.close();
        store = openSqliteStore(dbPath);
        return store;
      },
      cleanup: async () => {
        await store.close();
        rmSync(dir, { recursive: true, force: true });
      },
    };
  }
  if (kind === 'surrealkv') {
    const dbPath = join(dir, 'surreal-db');
    let store = await openSurrealKvStore(dbPath);
    return {
      get store() {
        return store;
      },
      durable: true,
      reopen: async () => {
        await store.close();
        store = await openSurrealKvStore(dbPath);
        return store;
      },
      cleanup: async () => {
        await store.close();
        rmSync(dir, { recursive: true, force: true });
      },
    };
  }
  throw new Error(`Unknown backend ${kind}`);
}

for (const backend of ['memory', 'sqlite', 'surrealkv']) {
  test(
    `Multi-engine redesign conformance (${backend}): packed AVLs, monoids, derived indexes, state history and auth channel`,
    { skip: backend === 'surrealkv' && !hasSurrealKv && 'Build SurrealKV addon first with npm run build:surrealkv' },
    async () => {
      const env = await openBackend(backend);
      const { catalog, packedIdxCreated, packedIdxEffective } = makeMultiEngineCatalog();
      const tenant = 'T_MULTI';
      let now = 100000;
      const clock = () => now;

      try {
        // 1. Packed multi-order AVL + statistical variance monoid + transactional & eventual derived indexes
        const derived = createDerivedRuntime({ store: env.store, catalog, clock, maxEstimatorPartitions: 8 });
        const engine = createEngine({ store: env.store, catalog, tenant, derived });

        await engine.mutate([
          put({ id: 'inv-1', tenant, owner: 'admin', model: 'Invoice', createdAt: '1', data: { status: 'open' } }),
          put({ id: 'l-1', tenant, owner: 'admin', model: 'Line', createdAt: '10', data: { invoiceId: 'inv-1', effectiveAt: '20', amount: '100' } }),
          put({ id: 'l-2', tenant, owner: 'admin', model: 'Line', createdAt: '11', data: { invoiceId: 'inv-1', effectiveAt: '15', amount: '200' } }),
          put({ id: 'l-3', tenant, owner: 'admin', model: 'Line', createdAt: '12', data: { invoiceId: 'inv-1', effectiveAt: '30', amount: '300' } }),
        ]);

        // Packed orderings agree & pass checkStore
        await engine.read(async tx => {
          const cAgg = await treeAggregate(tx, catalog, { tenant, index: packedIdxCreated, partition: ['inv-1'] });
          const eAgg = await treeAggregate(tx, catalog, { tenant, index: packedIdxEffective, partition: ['inv-1'] });
          assert.equal(cAgg.count, 3n);
          assert.equal(eAgg.balance, 600n);
          assert.equal(eAgg.stats.n, 3n);
          assert.equal(eAgg.stats.sum, 600n);
        });
        await engine.check();

        // Transactional derived index is immediately consistent (tenant-scoped by default); eventual estimator tracks 600n before reconciliation
        assert.equal((await derived.readSummary('live_tx_sum', [], { tenant })).aggregates.grand, 600n);
        assert.equal(derived.estimate('tenant_balance', [tenant]).estimated.aggregates.total, 600n);

        // Reconcile eventual derived index via adaptive reconcileStep
        const step = await derived.reconcileStep();
        assert.equal(step.reconciled, true);
        assert.equal((await derived.readSummary('tenant_balance', [tenant])).aggregates.total, 600n);
        assert.equal(derived.estimate('tenant_balance', [tenant]).uncertain, false);

        // Durable-only checks: identity, authoritative Effect/Webhook state history, AuthChannel & reopen persistence
        if (env.durable) {
          const keyring = createKeyring({ activeKey: 'k1', keys: { k1: randomBytes(32) } });
          const verifierKey = randomBytes(32);
          let authChannel;
          const identity = createIdentity({
            engine,
            keyring,
            getRestoreFence: () => `fence-${backend}`,
            clock,
            passwordPolicy: { N: 1024, maxN: 1024 },
            onLoginInTransaction: (tx, actor, time) => authChannel.enforceLoginInTransaction(tx, actor, time),
          });
          authChannel = createAuthChannel({
            store: env.store,
            tenant,
            identity,
            clock,
            externalVerifierKey: verifierKey,
            contactVerifier: ({ proof }) => proof === 'verified-ok',
          });

          await identity.initialize({
            policy: {
              tenant,
              principals: [
                { id: tenant, kind: 'tenant', parents: [], active: true, grants: { resources: {}, admin: false } },
                { id: 'admin', kind: 'user', parents: [tenant], active: true, grants: { resources: { Credential: ['read', 'create', 'update'], Invoice: ['read', 'create', 'update'] }, admin: true } },
              ],
            },
            credentials: [{ actor: 'admin', password: 'correct-horse-battery' }],
          });

          // AuthChannel: unverified blocked -> verify with proof -> password + passkey login
          await authChannel.registerIdentity({ actor: 'admin', kind: 'email', identifier: 'admin@multi.test' });
          await assert.rejects(
            identity.login({ actor: 'admin', password: 'correct-horse-battery', operationId: 'unv-1' }),
            { code: 'UNAUTHENTICATED' },
          );
          await authChannel.verifyIdentityWithProof({ kind: 'email', identifier: 'admin@multi.test', proof: 'verified-ok' });
          await authChannel.attachPasskey({ actor: 'admin', credentialId: 'pk-multi-1' });

          const pw = await authChannel.loginWithIdentifier({
            kind: 'email',
            identifier: 'admin@multi.test',
            password: 'correct-horse-battery',
            operationId: 'pw-1',
          });
          assert.ok(pw.token);

          const ch = await authChannel.beginPasskeyLogin({ credentialId: 'pk-multi-1' });
          const att = signExternalPasskeyAttestation(verifierKey, {
            tenant,
            actor: 'admin',
            credentialId: 'pk-multi-1',
            challenge: ch.challenge,
            verified: true,
          });
          const pk = await authChannel.finishPasskeyLogin({ challengeId: ch.challengeId, attestation: att });
          assert.ok(pk.token);
          assert.equal((await authChannel.loginAnalytics({ actor: 'admin' })).total, 2n);
          await authChannel.check();

          // Authoritative Effect & Webhook state history
          const custody = createCredentialCustody({
            catalog,
            keyring,
            getAuthority: tx => identity.getAuthorityInTransaction(tx),
            getRestoreFence: () => `fence-${backend}`,
            clock,
          });
          await engine.transact(tx =>
            custody.storeRevision(tx, { tenant, actor: 'admin' }, {
              id: 'c-multi',
              provider: 'mail',
              secret: 'multi-secret',
              rate: { limit: 10, windowMs: 60000 },
            }),
          );
          const providers = {
            mail: {
              name: 'mail',
              version: '1',
              operation: 'email.send',
              validate: r => r,
              send: async () => ({ status: 'accepted', providerId: 'm-1' }),
              capabilities: { protocol: 'resend', idempotentSend: true, authoritativeLookup: false, safeRetryAfterAbsent: true },
            },
          };
          await engine.transact(tx =>
            acceptEffectInTransaction(
              tx,
              catalog,
              { tenant, actor: 'admin' },
              {
                id: 'eff-multi',
                provider: 'mail',
                protocolVersion: '1',
                operation: 'email.send',
                credentialId: 'c-multi',
                credentialRevision: '1',
                request: { from: 'a@b.c', to: ['x@y.z'], subject: 'm', text: 'ok' },
              },
              { custody, providers, clock },
            ),
          );
          const worker = createEffectWorker({ engine, custody, providers, clock });
          await worker.runOne('eff-multi');

          const inbox = createWebhookInbox({
            engine,
            clock,
            providers: {
              gw: {
                verify: () => true,
                targetModel: 'Invoice',
                parse: b => b,
                matches: () => true,
                apply: (_r, ev) => ({ status: ev.payload.status }),
              },
            },
          });
          await inbox.receive('gw', 'sig', Buffer.from(JSON.stringify({ eventId: 'wh-1', targetId: 'inv-1', payload: { status: 'paid' } })));
          assert.deepEqual((await inbox.drain('gw')).outcomes, ['applied']);

          // Reopen durable store and independently verify all persisted state, packed AVLs, derived summaries & state histories!
          const reopenedStore = await env.reopen();
          const reopenedEngine = createEngine({ store: reopenedStore, catalog, tenant });
          const reopenedDerived = createDerivedRuntime({ store: reopenedStore, catalog, clock });

          assert.equal((await reopenedDerived.readSummary('tenant_balance', [tenant])).aggregates.total, 600n);
          assert.equal((await reopenedDerived.readSummary('live_tx_sum', [], { tenant })).aggregates.grand, 600n);
          await reopenedEngine.read(async tx => {
            const effHist = await treeAggregate(tx, catalog, { tenant, index: EFFECT_STATE_HISTORY, partition: ['eff-multi'] });
            assert.equal(effHist.history.valid, true);
            assert.equal(effHist.history.first, 'pending');
            assert.equal(effHist.history.last, 'applied');
            assert.equal(effHist.total, 5n);
          });
          await reopenedEngine.check();
        }
      } finally {
        await env.cleanup();
      }
    },
  );
}
