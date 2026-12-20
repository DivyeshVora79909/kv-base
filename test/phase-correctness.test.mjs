import test from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  createMemoryStore,
  openSqliteStore,
  prepareCatalog,
  createEngine,
  createDerivedRuntime,
  createKeyring,
  createIdentity,
  createIdentityProofs,
  createAuthChannel,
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
import { sourceKey, sourcePrefix } from '../src/keys.mjs';

const put = record => ({ type: 'put', record });

function makeInvoiceDef() {
  return {
    name: 'correctness-inv',
    version: '1',
    models: {
      Invoice: {
        schema: {
          type: 'object',
          properties: { group: { type: 'string' }, at: { type: 'string' }, amount: { type: 'string' } },
          required: ['group', 'at', 'amount'],
          additionalProperties: false,
        },
        indexes: [
          {
            version: '1',
            partitionFields: ['group'],
            orderFields: ['at'],
            roles: { group: 'id', at: 'integer' },
            inputs: { amount: 'integer', at: 'integer' },
            aggregates: {
              total: { monoid: 'sum', input: 'amount' },
              minimum: { monoid: 'min', input: 'at' },
            },
          },
        ],
        memberships: [
          {
            slot: 'main',
            index: ['Invoice', ['group'], ['at']],
            partition: [{ field: 'group' }],
            order: [{ field: 'at' }],
            inputs: { amount: { field: 'amount' }, at: { field: 'at' } },
            onMissing: 'reject',
          },
        ],
      },
    },
  };
}

const invoiceIdx = ['Invoice', ['group'], ['at']];

test('A. Sound derived dependency resolution: conditional JS project subscribes conservatively; declarative projection extracts exact deps', async () => {
  const store = createMemoryStore();
  const catalog = prepareCatalog(makeInvoiceDef());

  // Conditional JS projection: when size > 1 uses aggregates.total, otherwise aggregates.minimum.
  // A dummy-probe with size=1 would miss `total`! Conservative subscription MUST include all fields.
  const derived = createDerivedRuntime({
    store,
    catalog,
    definitions: [
      {
        id: 'branching_js',
        consistency: 'eventual',
        source: { kind: 'index', index: invoiceIdx },
        partitionFields: [],
        orderFields: ['val'],
        roles: { val: 'integer' },
        inputs: { val: 'integer' },
        aggregates: { sum: { monoid: 'sum', input: 'val' } },
        project: ({ size, aggregates }) => {
          const val = size > 1 ? aggregates.total : aggregates.minimum;
          return { partition: [], order: [val], inputs: { val } };
        },
      },
      {
        id: 'declarative_exact',
        consistency: 'eventual',
        source: { kind: 'index', index: invoiceIdx },
        partitionFields: [],
        orderFields: ['val'],
        roles: { val: 'integer' },
        inputs: { val: 'integer' },
        aggregates: { sum: { monoid: 'sum', input: 'val' } },
        projection: {
          partition: [],
          order: [{ aggregate: 'total' }],
          inputs: { val: { aggregate: 'total' } },
        },
      },
    ],
  });

  assert.deepEqual(derived.specs.branching_js.subscribeFields, ['minimum', 'size', 'total']);
  assert.deepEqual(derived.specs.declarative_exact.subscribeFields, ['total']);

  const engine = createEngine({ store, catalog, tenant: 'T1', derived });
  await engine.mutate([
    put({ id: 'i1', tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g1', at: '10', amount: '50' } }),
    put({ id: 'i2', tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: '2', data: { group: 'g1', at: '20', amount: '70' } }),
  ]);
  await derived.reconcileAll();
  // size === 2 -> uses aggregates.total (120n)
  assert.equal((await derived.readSummary('branching_js')).aggregates.sum, 120n);
  assert.equal((await derived.readSummary('declarative_exact')).aggregates.sum, 120n);

  // Now change ONLY `amount` (not `at` or `size`): BOTH branching_js and declarative_exact MUST trigger!
  await engine.mutate([
    put({ id: 'i2', tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: '2', data: { group: 'g1', at: '20', amount: '150' } }),
  ]);
  assert.equal((await derived.discoverDirty('branching_js')).length, 1);
  assert.equal((await derived.discoverDirty('declarative_exact')).length, 1);
  await derived.reconcileAll();
  assert.equal((await derived.readSummary('branching_js')).aggregates.sum, 200n);
  assert.equal((await derived.readSummary('declarative_exact')).aggregates.sum, 200n);

  // Change ONLY `at` (minimum changes, total unchanged): declarative_exact skips; branching_js triggers safely.
  await engine.mutate([
    put({ id: 'i1', tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g1', at: '5', amount: '50' } }),
  ]);
  assert.equal((await derived.discoverDirty('branching_js')).length, 1);
  assert.equal((await derived.discoverDirty('declarative_exact')).length, 0);
});

test('B. RAM estimator hydrates from persisted summary after LRU eviction & process restart and flags uncertainty', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-est-'));
  const dbPath = join(dir, 'est.sqlite');
  const store = openSqliteStore(dbPath);
  const catalog = prepareCatalog(makeInvoiceDef());

  const defs = [
    {
      id: 'by_group',
      consistency: 'eventual',
      source: { kind: 'index', index: invoiceIdx },
      partitionFields: ['group'],
      orderFields: ['total'],
      roles: { group: 'id', total: 'integer' },
      inputs: { total: 'integer' },
      aggregates: { grand: { monoid: 'sum', input: 'total' } },
      projection: {
        partition: [{ partition: 0 }],
        order: [{ aggregate: 'total' }],
        inputs: { total: { aggregate: 'total' } },
      },
    },
  ];

  try {
    const derived = createDerivedRuntime({
      store,
      catalog,
      definitions: defs,
      maxEstimatorPartitions: 2,
    });
    const engine = createEngine({ store, catalog, tenant: 'T1', derived });

    // Seed partition g0 with persisted summary 10,000 (from tenant T1)
    await engine.mutate([
      put({ id: 'a0', tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g0', at: '1', amount: '10000' } }),
    ]);
    await derived.reconcileAll();
    assert.equal((await derived.readSummary('by_group', ['g0'])).aggregates.grand, 10000n);

    // Touch g1 and g2 to evict g0 from the 2-slot LRU cache
    await engine.mutate([
      put({ id: 'a1', tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: '2', data: { group: 'g1', at: '1', amount: '1' } }),
      put({ id: 'a2', tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: '3', data: { group: 'g2', at: '1', amount: '2' } }),
    ]);
    await derived.reconcileAll();

    // Unhydrated sync estimate for evicted g0 explicitly marks hydrated:false and uncertain:true
    const cold = derived.estimate('by_group', ['g0']);
    assert.equal(cold.hydrated, false);
    assert.equal(cold.uncertain, true);

    // New contribution of +100 arrives for g0 (from tenant T2) -> recreated estimator MUST hydrate
    // from persisted 10,000 and report 10,100 (NOT 100)!
    const engine2 = createEngine({ store, catalog, tenant: 'T2', derived });
    await engine2.mutate([
      put({ id: 'b0', tenant: 'T2', owner: 'u2', model: 'Invoice', createdAt: '4', data: { group: 'g0', at: '2', amount: '100' } }),
    ]);
    const recreated = derived.estimate('by_group', ['g0']);
    assert.equal(recreated.hydrated, true);
    assert.equal(recreated.estimated.aggregates.grand, 10100n);
    assert.equal(recreated.persisted.aggregates.grand, 10000n);

    // Simulate process restart while g0 still has an unreconciled durable dirty marker:
    // a fresh derived runtime's readEstimate MUST report persisted=10000 AND uncertain=true (unknownDirty >= 1).
    const restarted = createDerivedRuntime({ store, catalog, definitions: defs, maxEstimatorPartitions: 2 });
    const afterRestart = await restarted.readEstimate('by_group', ['g0']);
    assert.equal(afterRestart.hydrated, true);
    assert.equal(afterRestart.persisted.aggregates.grand, 10000n);
    assert.equal(afterRestart.uncertain, true);
    assert.ok(afterRestart.unknownDirty >= 1);

    await restarted.reconcileAll();
    assert.equal((await restarted.readSummary('by_group', ['g0'])).aggregates.grand, 10100n);
  } finally {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('C. Fair shard discovery prevents hot shard 0 from starving later shards', async () => {
  const store = createMemoryStore();
  const catalog = prepareCatalog(makeInvoiceDef());
  let now = 1000;

  const derived = createDerivedRuntime({
    store,
    catalog,
    clock: () => now,
    definitions: [
      {
        id: 'sharded',
        consistency: 'eventual',
        shards: 4,
        source: { kind: 'index', index: invoiceIdx },
        partitionFields: [],
        orderFields: ['total'],
        roles: { total: 'integer' },
        inputs: { total: 'integer' },
        aggregates: { grand: { monoid: 'sum', input: 'total' } },
        projection: {
          partition: [],
          order: [{ aggregate: 'total' }],
          inputs: { total: { aggregate: 'total' } },
        },
      },
    ],
  });
  const engine = createEngine({ store, catalog, tenant: 'T1', derived });

  // Create 80 distinct partitions spread across all 4 shards (20+ per shard on average)
  const records = [];
  for (let i = 0; i < 80; i++) {
    now = 1000 + i;
    records.push(
      put({ id: `r${i}`, tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: String(i), data: { group: `grp-${i}`, at: '1', amount: '1' } }),
    );
  }
  await engine.mutate(records);

  // Discover only 8 items (well below shard 0's ~20 items) -> MUST include markers from ALL 4 shards!
  const sample = await derived.discoverDirty('sharded', { limit: 8 });
  assert.equal(sample.length, 8);
  const shardsHit = new Set(sample.map(c => c.shard));
  assert.equal(shardsHit.size, 4, `Expected all 4 shards represented in fair discovery, got ${[...shardsHit]}`);

  // Also verify oldest-first ordering within the merged sample
  for (let i = 1; i < sample.length; i++) {
    assert.ok(sample[i].firstDirtyAt >= sample[i - 1].firstDirtyAt);
  }
});

test('D. Catalog manifest and identity fingerprint derived definitions (projection, subscribeFields, consistency, version)', () => {
  const baseDef = makeInvoiceDef();
  const derivedA = {
    id: 'sum_by_tenant',
    consistency: 'eventual',
    source: { kind: 'index', index: invoiceIdx },
    partitionFields: ['tenant'],
    orderFields: ['total'],
    roles: { tenant: 'id', total: 'integer' },
    inputs: { total: 'integer' },
    aggregates: { grand: { monoid: 'sum', input: 'total' } },
    projection: {
      partition: [{ tenant: true }],
      order: [{ aggregate: 'total' }],
      inputs: { total: { aggregate: 'total' } },
    },
  };

  const cNone = prepareCatalog(baseDef);
  const cA = prepareCatalog(baseDef, { derivedIndexes: [derivedA] });
  const cA2 = prepareCatalog(baseDef, { derivedIndexes: [{ ...derivedA }] });
  const cChangedProj = prepareCatalog(baseDef, {
    derivedIndexes: [
      {
        ...derivedA,
        projection: {
          partition: [{ tenant: true }],
          order: [{ aggregate: 'minimum' }],
          inputs: { total: { aggregate: 'minimum' } },
        },
      },
    ],
  });
  const cChangedSub = prepareCatalog(baseDef, {
    derivedIndexes: [{ ...derivedA, subscribeFields: ['total', 'size'] }],
  });
  const cChangedMode = prepareCatalog(baseDef, {
    derivedIndexes: [{ ...derivedA, consistency: 'transactional' }],
  });
  const cChangedFn = prepareCatalog(baseDef, {
    derivedIndexes: [
      {
        ...derivedA,
        projection: undefined,
        project: ({ tenant, aggregates }) => ({ partition: [tenant], order: [aggregates.total], inputs: { total: aggregates.total } }),
      },
    ],
  });
  const cChangedFn2 = prepareCatalog(baseDef, {
    derivedIndexes: [
      {
        ...derivedA,
        projection: undefined,
        project: ({ tenant, aggregates }) => ({ partition: [tenant], order: [aggregates.minimum], inputs: { total: aggregates.minimum } }),
      },
    ],
  });

  assert.equal(cA.identity, cA2.identity);
  assert.notEqual(cNone.identity, cA.identity);
  assert.notEqual(cA.identity, cChangedProj.identity);
  assert.notEqual(cA.identity, cChangedSub.identity);
  assert.notEqual(cA.identity, cChangedMode.identity);
  assert.notEqual(cChangedFn.identity, cChangedFn2.identity);
});

test('E. Authoritative Effect & Webhook state history: default-on, restart-safe ordering, blocks dispatch on mismatch', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-auth-sh-'));
  const store = openSqliteStore(join(dir, 'sh.sqlite'));
  const tenant = 'T_SH';
  const keyring = createKeyring({ activeKey: 'k1', keys: { k1: randomBytes(32) } });
  let now = 50000;

  // Notice: effectModels() and webhookModel() require NO opt-in flags or manual monoid/validator wiring!
  const paymentSchema = {
    type: 'object',
    properties: { status: { enum: ['pending', 'paid'] } },
    required: ['status'],
    additionalProperties: false,
  };
  const catalog = prepareCatalog({
    name: 'default-auth-history',
    version: '1',
    models: {
      ...effectModels(messagingOperations),
      Payment: { access: true, schema: paymentSchema },
      Webhook: webhookModel({
        targets: ['Payment'],
        payload: { type: 'object', properties: { status: { enum: ['paid'] } }, required: ['status'], additionalProperties: false },
      }),
    },
  });

  // Both EffectStateEvent and WebhookStateEvent are automatically compiled into the catalog
  assert.ok(catalog.models.EffectStateEvent);
  assert.ok(catalog.models.WebhookStateEvent);

  const engine = createEngine({ store, catalog, tenant });
  const identity = createIdentity({
    engine,
    keyring,
    getRestoreFence: () => 'fence-sh',
    clock: () => now,
    passwordPolicy: { N: 1024, maxN: 1024 },
  });
  let sends = 0;
  const providers = {
    mail: {
      name: 'mail',
      version: '1',
      operation: 'email.send',
      validate: r => r,
      send: async () => {
        sends++;
        return { status: 'accepted', providerId: `p-${sends}` };
      },
      capabilities: { protocol: 'resend', idempotentSend: true, authoritativeLookup: false, safeRetryAfterAbsent: true },
    },
  };

  try {
    await identity.initialize({
      policy: {
        tenant,
        principals: [
          { id: tenant, kind: 'tenant', parents: [], active: true, grants: { resources: {}, admin: false } },
          { id: 'admin', kind: 'user', parents: [tenant], active: true, grants: { resources: { Credential: ['read', 'create', 'update'], Payment: ['read', 'create', 'update'] }, admin: true } },
        ],
      },
      credentials: [{ actor: 'admin', password: 'correct-horse-battery' }],
    });

    const custody = createCredentialCustody({
      catalog,
      keyring,
      getAuthority: tx => identity.getAuthorityInTransaction(tx),
      getRestoreFence: () => 'fence-sh',
      clock: () => now,
    });
    await engine.transact(tx =>
      custody.storeRevision(tx, { tenant, actor: 'admin' }, {
        id: 'c1',
        provider: 'mail',
        secret: 'secret-value',
        rate: { limit: 10, windowMs: 60000 },
      }),
    );

    // 1. Accept effect at t=50000, then simulate backward clock jump (t=40000) across restart:
    //    durable lastAt guarantees chronological ordering survives restarts & clock skew!
    await engine.transact(tx =>
      acceptEffectInTransaction(
        tx,
        catalog,
        { tenant, actor: 'admin' },
        {
          id: 'eff-1',
          provider: 'mail',
          protocolVersion: '1',
          operation: 'email.send',
          credentialId: 'c1',
          credentialRevision: '1',
          dueAt: '39000',
          request: { from: 'a@b.c', to: ['x@y.z'], subject: 'hi', text: 'hello' },
        },
        { custody, providers, clock: () => now },
      ),
    );
    now = 40000; // Clock jumps backward (simulating restart/skew)
    const worker = createEffectWorker({ engine, custody, providers, clock: () => now });
    await worker.runOne('eff-1');
    assert.equal(sends, 1);

    await engine.read(async tx => {
      const agg = await treeAggregate(tx, catalog, { tenant, index: EFFECT_STATE_HISTORY, partition: ['eff-1'] });
      assert.equal(agg.history.valid, true);
      assert.equal(agg.history.first, 'pending');
      assert.equal(agg.history.last, 'applied');
      assert.equal(agg.total, 5n);
      assert.ok(agg.lastAt > 50000n * 1000000n);
    });

    // 2. Corrupt Effect current status vs authoritative history -> dispatch MUST be blocked!
    await engine.transact(tx =>
      acceptEffectInTransaction(
        tx,
        catalog,
        { tenant, actor: 'admin' },
        {
          id: 'eff-corrupt',
          provider: 'mail',
          protocolVersion: '1',
          operation: 'email.send',
          credentialId: 'c1',
          credentialRevision: '1',
          request: { from: 'a@b.c', to: ['x@y.z'], subject: 'bad', text: 'tampered' },
        },
        { custody, providers, clock: () => now },
      ),
    );
    // Tamper Effect.data.state directly in KV (bypassing EffectStateEvent history)
    await engine.transact(async tx => {
      const rec = await tx.get(sourceKey(tenant, 'eff-corrupt'));
      await tx.set(sourceKey(tenant, 'eff-corrupt'), {
        ...rec,
        data: { ...rec.data, state: 'leased', leaseOwner: 'rogue', leaseUntil: '0' },
      });
    });
    const beforeSends = sends;
    await assert.rejects(worker.claim('eff-corrupt'), { code: 'CORRUPT_STATE' });
    const drainRes = await worker.drain({ maxJobs: 5 });
    assert.equal(sends, beforeSends); // Never dispatched to provider!
    assert.ok(drainRes.outcomes.every(o => o.historyMismatch || o.claimed === false));

    // 3. Webhook authoritative state history: pending -> applied, and mismatch blocks dispatch!
    await engine.mutate([
      put({ id: 'pay-1', tenant, owner: 'admin', model: 'Payment', createdAt: '1', data: { status: 'pending' } }),
    ]);
    const inbox = createWebhookInbox({
      engine,
      clock: () => now,
      providers: {
        gw: {
          verify: () => true,
          targetModel: 'Payment',
          parse: b => b,
          matches: () => true,
          apply: (_r, ev) => ({ status: ev.payload.status }),
        },
      },
    });
    await inbox.receive('gw', 'sig', Buffer.from(JSON.stringify({ eventId: 'ev-1', targetId: 'pay-1', payload: { status: 'paid' } })));
    const drained = await inbox.drain('gw');
    assert.deepEqual(drained.outcomes, ['applied']);

    const whRecords = await engine.read(async tx => {
      const rows = await tx.scan({ prefix: sourcePrefix(tenant) });
      return rows.map(r => r.value).filter(v => v.model === 'Webhook');
    });
    assert.equal(whRecords.length, 1);
    await engine.read(async tx => {
      const agg = await treeAggregate(tx, catalog, { tenant, index: WEBHOOK_STATE_HISTORY, partition: [whRecords[0].id] });
      assert.equal(agg.history.valid, true);
      assert.equal(agg.history.first, 'pending');
      assert.equal(agg.history.last, 'applied');
      assert.equal(agg.total, 2n);
    });

    // Attempting to delete a committed WebhookStateEvent via engine.mutate MUST be rejected (append-only)!
    await inbox.receive('gw', 'sig', Buffer.from(JSON.stringify({ eventId: 'ev-corrupt', targetId: 'pay-1', payload: { status: 'paid' } })));
    const allRows = await engine.read(async tx => (await tx.scan({ prefix: sourcePrefix(tenant) })).map(r => r.value));
    const pendingWh = allRows.find(v => v.model === 'Webhook' && v.data.eventId === 'ev-corrupt');
    const pendingEv = allRows.find(v => v.model === 'WebhookStateEvent' && v.data.targetId === pendingWh.id);
    assert.ok(pendingEv);
    await assert.rejects(engine.mutate([{ type: 'delete', id: pendingEv.id }]), { code: 'INVALID_TRANSITION' });
    // Even if raw KV storage were corrupted underneath (bypassing engine.mutate), dispatch MUST block with CORRUPT_STATE!
    await engine.transact(async tx => {
      const rec = await tx.get(sourceKey(tenant, pendingWh.id));
      await tx.set(sourceKey(tenant, pendingWh.id), { ...rec, data: { ...rec.data, state: 'applied' } });
    });
    // Also verify a pending webhook whose state-history root was wiped directly in raw KV blocks dispatch!
    await inbox.receive('gw', 'sig', Buffer.from(JSON.stringify({ eventId: 'ev-raw-corrupt', targetId: 'pay-1', payload: { status: 'paid' } })));
    const rawRows = await engine.read(async tx => (await tx.scan({ prefix: sourcePrefix(tenant) })).map(r => r.value));
    const rawWh = rawRows.find(v => v.model === 'Webhook' && v.data.eventId === 'ev-raw-corrupt');
    const { rootKey } = await import('../src/keys.mjs');
    await engine.transact(tx => tx.delete(rootKey(catalog, { tenant, index: WEBHOOK_STATE_HISTORY, partition: [rawWh.id] })));
    await assert.rejects(inbox.drain('gw'), { code: 'CORRUPT_STATE' });
  } finally {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('F. Unified auth enforcement: direct identity.login and failed OTP attempts cannot bypass authChannel', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-auth-uni-'));
  const store = openSqliteStore(join(dir, 'auth-uni.sqlite'));
  const tenant = 'T_UNI';
  const keyring = createKeyring({ activeKey: 'k1', keys: { k1: randomBytes(32) } });
  let now = 60000;
  const catalog = prepareCatalog({ name: 'auth-uni', version: '1', models: effectModels(messagingOperations) });
  const engine = createEngine({ store, catalog, tenant });

  let authChannel;
  const identity = createIdentity({
    engine,
    keyring,
    getRestoreFence: () => 'fence-uni',
    clock: () => now,
    passwordPolicy: { N: 1024, maxN: 1024 },
    onLoginInTransaction: (tx, actor, time) => authChannel.enforceLoginInTransaction(tx, actor, time),
  });
  authChannel = createAuthChannel({
    store,
    tenant,
    identity,
    clock: () => now,
    rateLimits: { tenantWindowMs: 60000, tenantLimit: 50, ownerWindowMs: 60000, ownerLimit: 3 },
  });

  const sent = [];
  const providers = {
    mail: {
      name: 'mail',
      version: '1',
      operation: 'email.send',
      validate: r => r,
      send: async ({ request }) => {
        sent.push(request);
        return { status: 'accepted', providerId: `m-${sent.length}` };
      },
      capabilities: { protocol: 'resend', idempotentSend: true, authoritativeLookup: false, safeRetryAfterAbsent: true },
    },
  };

  try {
    await identity.initialize({
      policy: {
        tenant,
        principals: [
          { id: tenant, kind: 'tenant', parents: [], active: true, grants: { resources: {}, admin: false } },
          { id: 'admin', kind: 'user', parents: [tenant], active: true, grants: { resources: { Credential: ['read', 'create', 'update'] }, admin: true } },
          { id: 'carol', kind: 'user', parents: ['admin'], active: true, grants: { resources: {}, admin: false } },
        ],
      },
      credentials: [
        { actor: 'admin', password: 'correct-horse-battery' },
        { actor: 'carol', password: 'carol-strong-password' },
      ],
    });

    // Direct identity.login() rejects unverified carol even when called directly (not via HTTP /v1/login)!
    await assert.rejects(
      identity.login({ actor: 'carol', password: 'carol-strong-password', operationId: 'direct-1' }),
      { code: 'UNAUTHENTICATED' },
    );

    // Set up OTP delivery for carol (without pre-registering AuthIdentity)
    const custody = createCredentialCustody({
      catalog,
      keyring,
      getAuthority: tx => identity.getAuthorityInTransaction(tx),
      getRestoreFence: () => 'fence-uni',
      clock: () => now,
    });
    await engine.transact(tx =>
      custody.storeRevision(tx, { tenant, actor: 'admin' }, {
        id: 'cred-mail',
        provider: 'mail',
        secret: 'k-secret',
        rate: { limit: 100, windowMs: 60000 },
      }),
    );
    const proofs = createIdentityProofs({
      engine,
      identity,
      keyring,
      getRestoreFence: () => 'fence-uni',
      custody,
      providers,
      authChannel,
      deliveryContext: { tenant, actor: 'admin' },
      contacts: { carol: { email: 'carol@example.com' } },
      channels: { email: { provider: 'mail', credentialId: 'cred-mail', credentialRevision: '1', from: 'auth@example.com' } },
      clock: () => now,
    });
    const worker = createEffectWorker({
      engine,
      custody,
      providers,
      clock: () => now,
      apply: (tx, ev) => proofs.applyDelivery(tx, ev),
    });

    const begun = await proofs.begin({ actor: 'carol', channel: 'email', operationId: 'otp-b1' });
    await worker.drain({ maxJobs: 4 });
    const code = /(\d{8})/.exec(sent[0].text)[1];

    // Wrong OTP attempt records denied AuthLoginEvent
    await assert.rejects(
      proofs.complete({ proofId: begun.proofId, code: '00000000', operationId: 'otp-bad-1' }),
      { code: 'UNAUTHENTICATED' },
    );
    assert.equal((await authChannel.loginAnalytics({ actor: 'carol' })).total, 1n);

    // Correct OTP succeeds, creates verified AuthIdentity for carol, and records ok AuthLoginEvent
    const otpSession = await proofs.complete({ proofId: begun.proofId, code, operationId: 'otp-ok-1' });
    assert.ok(otpSession.token);
    const ident = await authChannel.resolveIdentifier({ kind: 'email', identifier: 'carol@example.com' });
    assert.equal(ident.verified, true);
    assert.equal(ident.actor, 'carol');

    // Now direct identity.login() succeeds and records password AuthLoginEvent atomically!
    const pwSession = await identity.login({ actor: 'carol', password: 'carol-strong-password', operationId: 'direct-2' });
    assert.ok(pwSession.token);
    const stats = await authChannel.loginAnalytics({ actor: 'carol' });
    assert.equal(stats.total, 3n); // 1 denied email_otp + 1 ok email_otp + 1 ok password
    assert.equal(stats.counts.email_otp, 2n);
    assert.equal(stats.counts.password, 1n);

    await authChannel.check();
  } finally {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('G. Concurrent estimator reconciliation never double-counts absorbed updates and flags unbounded dirty samples', async () => {
  // 1. Unit-level exact rebase proof for the exact 100 -> 110 -> 120 race scenario:
  const { createRamEstimator } = await import('../src/ram-estimator.mjs');
  const est = createRamEstimator({
    aggregates: { total: 'sum' },
    initialPersisted: { size: 1, aggregates: { total: 100n } },
  });
  // Step 1: source increases 100 -> 110
  est.observe('k1', { oldContrib: { total: 100n }, newContrib: { total: 110n }, sourceDigest: 'd110' });
  assert.equal(est.estimate().estimated.aggregates.total, 110n);
  // Step 2: reconciliation begins processing k1
  est.beginReconcile(['k1']);
  // Step 3: concurrent tx increases source 110 -> 120 while reconciliation is in flight
  est.observe('k1', { oldContrib: { total: 110n }, newContrib: { total: 120n }, sourceDigest: 'd120' });
  // Step 4: reconciliation reads latest source and persists 120 (digest d120)
  est.commitReconcile(
    { size: 1, aggregates: { total: 120n } },
    { reconciledKeys: new Map([['k1', { contributions: { total: 120n }, sourceDigest: 'd120' }]]) },
  );
  // Step 5: activeBuffer entry was already absorbed -> MUST report 120 (NOT 130!) and pendingCount=0
  const snap = est.estimate();
  assert.equal(snap.estimated.aggregates.total, 120n);
  assert.equal(snap.activeCount, 0);
  assert.equal(snap.uncertain, false);

  // Also test the case where an even newer write (130) landed AFTER reconciliation persisted 120:
  est.observe('k1', { oldContrib: { total: 120n }, newContrib: { total: 125n }, sourceDigest: 'd125' });
  est.beginReconcile(['k1']);
  est.observe('k1', { oldContrib: { total: 125n }, newContrib: { total: 130n }, sourceDigest: 'd130' });
  est.commitReconcile(
    { size: 1, aggregates: { total: 125n } },
    { reconciledKeys: new Map([['k1', { contributions: { total: 125n }, sourceDigest: 'd125' }]]) },
  );
  const snapRebased = est.estimate();
  assert.equal(snapRebased.estimated.aggregates.total, 130n);
  assert.equal(snapRebased.activeCount, 1);

  // 2. Truncated dirty-marker sample (> 64 unbuffered dirty markers) MUST report unknownDirtyBounded=false & upper=null
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-unbounded-'));
  const store = openSqliteStore(join(dir, 'unbounded.sqlite'));
  const catalog = prepareCatalog(makeInvoiceDef());
  const defs = [
    {
      id: 'totals',
      consistency: 'eventual',
      source: { kind: 'index', index: invoiceIdx },
      partitionFields: [],
      orderFields: ['total'],
      roles: { total: 'integer' },
      inputs: { total: 'integer' },
      aggregates: { grand: { monoid: 'sum', input: 'total' } },
      projection: {
        partition: [],
        order: [{ aggregate: 'total' }],
        inputs: { total: { aggregate: 'total' } },
      },
    },
  ];
  try {
    const writerDerived = createDerivedRuntime({ store, catalog, definitions: defs });
    const engine = createEngine({ store, catalog, tenant: 'T1', derived: writerDerived });
    // Create 80 distinct dirty partitions without reconciling
    const batch = [];
    for (let i = 0; i < 80; i++) {
      batch.push(
        put({ id: `u${i}`, tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: String(i), data: { group: `ug${i}`, at: '1', amount: '10' } }),
      );
    }
    await engine.mutate(batch);

    // Cold-start runtime samples at most 64 -> sees truncation -> MUST report unknownDirtyBounded:false and bounds.size.upper:null
    const coldDerived = createDerivedRuntime({ store, catalog, definitions: defs });
    const coldEst = await coldDerived.readEstimate('totals');
    assert.equal(coldEst.hydrated, true);
    assert.equal(coldEst.uncertain, true);
    assert.equal(coldEst.unknownDirtyBounded, false);
    assert.equal(coldEst.bounds.size.upper, null);

    // After full reconciliation, persisted aggregate matches independent source sum (800n)
    await coldDerived.reconcileAll();
    assert.equal((await coldDerived.readSummary('totals')).aggregates.grand, 800n);
  } finally {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('H. Strict subscribeFields enforcement rejects undeclared aggregate reads; mandatory onLoginInTransaction cannot be bypassed by per-call hook', async () => {
  // 1. JS project() with explicit subscribeFields=['minimum'] that tries to read aggregates.total MUST fail fast
  const mem = createMemoryStore();
  const invCatalog = prepareCatalog(makeInvoiceDef());
  const strictDerived = createDerivedRuntime({
    store: mem,
    catalog: invCatalog,
    definitions: [
      {
        id: 'strict_check',
        consistency: 'transactional',
        source: { kind: 'index', index: invoiceIdx },
        subscribeFields: ['minimum'],
        partitionFields: [],
        orderFields: ['val'],
        roles: { val: 'integer' },
        inputs: { val: 'integer' },
        aggregates: { sum: { monoid: 'sum', input: 'val' } },
        project: ({ aggregates }) => ({
          partition: [],
          order: [aggregates.total], // Undeclared!
          inputs: { val: aggregates.total },
        }),
      },
    ],
  });
  const invEngine = createEngine({ store: mem, catalog: invCatalog, tenant: 'T1', derived: strictDerived });
  await assert.rejects(
    invEngine.mutate([
      put({ id: 'i1', tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g1', at: '10', amount: '50' } }),
    ]),
    { code: 'INVALID_DERIVED' },
  );

  // 2. Mandatory onLoginInTransaction on createIdentity CANNOT be shadowed by passing options.onSessionInTransaction
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-hook-'));
  const store = openSqliteStore(join(dir, 'hook.sqlite'));
  const tenant = 'T_HOOK';
  const keyring = createKeyring({ activeKey: 'k1', keys: { k1: randomBytes(32) } });
  const catalog = prepareCatalog({ name: 'hook-check', version: '1', models: effectModels(messagingOperations) });
  const engine = createEngine({ store, catalog, tenant });
  let authChannel;
  const identity = createIdentity({
    engine,
    keyring,
    getRestoreFence: () => 'fence-hook',
    clock: () => 70000,
    passwordPolicy: { N: 1024, maxN: 1024 },
    onLoginInTransaction: (tx, actor, time) => authChannel.enforceLoginInTransaction(tx, actor, time),
  });
  authChannel = createAuthChannel({ store, tenant, identity, clock: () => 70000 });
  try {
    await identity.initialize({
      policy: {
        tenant,
        principals: [
          { id: tenant, kind: 'tenant', parents: [], active: true, grants: { resources: {}, admin: false } },
          { id: 'admin', kind: 'user', parents: [tenant], active: true, grants: { resources: {}, admin: true } },
        ],
      },
      credentials: [{ actor: 'admin', password: 'correct-horse-battery' }],
    });
    // Passing a no-op per-call onSessionInTransaction MUST NOT bypass mandatory verified-contact check!
    await assert.rejects(
      identity.login(
        { actor: 'admin', password: 'correct-horse-battery', operationId: 'bypass-attempt' },
        { onSessionInTransaction: async () => {} },
      ),
      { code: 'UNAUTHENTICATED' },
    );
    // Once verified, loginForActor records exactly 1 LoginEvent (not duplicated by both hooks!)
    await authChannel.registerIdentity({
      actor: 'admin',
      kind: 'email',
      identifier: 'admin@hook.example',
      trustedBootstrap: true,
    });
    await authChannel.loginForActor({
      actor: 'admin',
      password: 'correct-horse-battery',
      operationId: 'ok-once',
    });
    assert.equal((await authChannel.loginAnalytics({ actor: 'admin' })).total, 1n);
  } finally {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('I. Sustained concurrent mutations + adaptive reconciliation match independent source oracle with bounded RAM', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-stress-'));
  const store = openSqliteStore(join(dir, 'stress.sqlite'));
  const catalog = prepareCatalog(makeInvoiceDef());
  const derived = createDerivedRuntime({
    store,
    catalog,
    maxEstimatorPartitions: 16,
    definitions: [
      {
        id: 'by_tenant',
        consistency: 'eventual',
        shards: 4,
        source: { kind: 'index', index: invoiceIdx },
        partitionFields: ['tenant'],
        orderFields: ['total'],
        roles: { tenant: 'id', total: 'integer' },
        inputs: { total: 'integer' },
        aggregates: { grand: { monoid: 'sum', input: 'total' } },
        projection: {
          partition: [{ tenant: true }],
          order: [{ aggregate: 'total' }],
          inputs: { total: { aggregate: 'total' } },
        },
      },
      {
        id: 'per_group',
        consistency: 'eventual',
        shards: 4,
        source: { kind: 'index', index: invoiceIdx },
        partitionFields: ['tenant', 'group'],
        orderFields: ['total'],
        roles: { tenant: 'id', group: 'id', total: 'integer' },
        inputs: { total: 'integer' },
        aggregates: { grand: { monoid: 'sum', input: 'total' } },
        projection: {
          partition: [{ tenant: true }, { partition: 0 }],
          order: [{ aggregate: 'total' }],
          inputs: { total: { aggregate: 'total' } },
        },
      },
    ],
  });

  try {
    const tenants = ['T0', 'T1', 'T2', 'T3'];
    const engines = Object.fromEntries(tenants.map(t => [t, createEngine({ store, catalog, tenant: t, derived })]));
    const oracleTotals = new Map(tenants.map(t => [t, 0n]));

    // Start background adaptive reconciler running concurrently with foreground writes
    derived.startReconciler({ intervalMs: 5 });

    // 4 tenants × 30 concurrent batches of mutations across 24 distinct groups each
    await Promise.all(
      tenants.map(async (t, tIdx) => {
        for (let round = 0; round < 20; round++) {
          const grp = `g${(round + tIdx * 3) % 24}`;
          const amount = BigInt((round + 1) * (tIdx + 1));
          oracleTotals.set(t, oracleTotals.get(t) + amount);
          await engines[t].mutate([
            put({
              id: `rec_${t}_${round}`,
              tenant: t,
              owner: 'u1',
              model: 'Invoice',
              createdAt: String(round + 1),
              data: { group: grp, at: String(round + 1), amount: String(amount) },
            }),
          ]);
        }
      }),
    );

    await derived.stopReconciler();
    await derived.reconcileAll();

    // Verify bounded estimator partition cap was never exceeded
    assert.ok(derived.estimatorStats('per_group').trackedPartitions <= 16);

    // Independently verify every tenant's persisted derived total matches the source oracle
    for (const t of tenants) {
      const summary = await derived.readSummary('by_tenant', [t]);
      assert.equal(summary.aggregates.grand, oracleTotals.get(t));
      await engines[t].check();
    }
  } finally {
    await derived.stopReconciler();
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('J. Estimator clears unbounded uncertainty after full drain; broken eventual projection is isolated without blocking healthy derived indexes', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-iso-'));
  const store = openSqliteStore(join(dir, 'iso.sqlite'));
  const catalog = prepareCatalog(makeInvoiceDef());
  let now = 80000;
  const defs = [
    {
      id: 'broken_eventual',
      consistency: 'eventual',
      source: { kind: 'index', index: invoiceIdx },
      subscribeFields: ['minimum'],
      partitionFields: [],
      orderFields: ['val'],
      roles: { val: 'integer' },
      inputs: { val: 'integer' },
      aggregates: { sum: { monoid: 'sum', input: 'val' } },
      // Undeclared field access on `total` will throw INVALID_DERIVED during eventual reconciliation
      project: ({ aggregates }) => ({
        partition: [],
        order: [aggregates.total],
        inputs: { val: aggregates.total },
      }),
    },
    {
      id: 'healthy_eventual',
      consistency: 'eventual',
      source: { kind: 'index', index: invoiceIdx },
      partitionFields: [],
      orderFields: ['total'],
      roles: { total: 'integer' },
      inputs: { total: 'integer' },
      aggregates: { grand: { monoid: 'sum', input: 'total' } },
      projection: {
        partition: [],
        order: [{ aggregate: 'total' }],
        inputs: { total: { aggregate: 'total' } },
      },
    },
  ];
  try {
    const derived = createDerivedRuntime({ store, catalog, clock: () => now, definitions: defs });
    const engine = createEngine({ store, catalog, tenant: 'T1', derived });
    // Write 70 distinct groups so cold hydration truncates (> 64)
    const batch = [];
    for (let i = 0; i < 70; i++) {
      batch.push(
        put({ id: `k${i}`, tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: String(i), data: { group: `grp${i}`, at: String(i + 1), amount: '5' } }),
      );
    }
    await engine.mutate(batch);

    // Cold runtime sees truncated dirty markers -> uncertain & unbounded
    const cold = createDerivedRuntime({ store, catalog, clock: () => now, definitions: defs });
    const before = await cold.readEstimate('healthy_eventual');
    assert.equal(before.uncertain, true);
    assert.equal(before.unknownDirtyBounded, false);

    // Reconcile with isolateOnError: true -> broken_eventual is isolated & reported, while healthy_eventual drains completely!
    const reported = [];
    for (let step = 0; step < 10; step++) {
      const res = await cold.reconcileStep({
        isolateOnError: true,
        onError: err => reported.push(err),
      });
      if (!res.reconciled) break;
    }
    assert.ok(reported.some(e => e.derivedId === 'broken_eventual' && e.code === 'INVALID_DERIVED'));
    assert.equal(cold.reconcilerErrors().broken_eventual.code, 'INVALID_DERIVED');
    assert.equal((await cold.readSummary('healthy_eventual')).aggregates.grand, 350n);

    // Once all dirty markers for healthy_eventual are drained, unbounded uncertainty MUST clear!
    const after = cold.estimate('healthy_eventual');
    assert.equal(after.uncertain, false);
    assert.equal(after.unknownDirtyBounded, true);
    assert.equal(after.persisted.aggregates.grand, 350n);
  } finally {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('K. Independent review P0/P1 regressions: rebuild convergence, catalog isolation, strict validators, packed backfill & discovery, parallel queue workers, mode ordering and state-history immutability', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-p0p1-'));
  try {
    // 1. Rebuild into generation 1 + update + reconcile converges to live total (9n)
    {
      const store = openSqliteStore(join(dir, 'gen.sqlite'));
      const def = makeInvoiceDef();
      const proj = {
        id: 'total',
        consistency: 'eventual',
        source: { kind: 'index', index: invoiceIdx },
        partitionFields: [],
        orderFields: ['total'],
        roles: { total: 'integer' },
        inputs: { x: 'integer' },
        aggregates: { sum: { monoid: 'sum', input: 'x' } },
        projection: { partition: [], order: [{ aggregate: 'total' }], inputs: { x: { aggregate: 'total' } } },
      };
      const catalog = prepareCatalog(def, { derivedIndexes: [proj] });
      const engine = createEngine({ store, catalog, tenant: 'A' });
      assert.ok(engine.derived); // auto-wired from catalog.derivedDefinitions!
      await engine.mutate([put({ id: 'l1', tenant: 'A', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g', at: '1', amount: '5' } })]);
      await engine.derived.reconcileAll();
      assert.equal((await engine.derived.readSummary('total')).aggregates.sum, 5n);
      const { generation } = await engine.rebuild();
      assert.equal(generation, 1);
      await engine.mutate([put({ id: 'l1', tenant: 'A', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g', at: '1', amount: '9' } })]);
      await engine.derived.reconcileAll();
      assert.equal((await engine.derived.readSummary('total')).aggregates.sum, 9n);
      await engine.check();
      await store.close();
    }

    // 2. Strict transactional derived validator executes and rejects invalid mutations, and strict child of eventual parent rejects at prepareCatalog
    {
      const store = createMemoryStore();
      let calls = 0;
      const validators = { deny: { version: '1', validate() { calls++; return false; } } };
      const strictProj = {
        id: 'strict_sum',
        consistency: 'transactional',
        source: { kind: 'index', index: invoiceIdx },
        partitionFields: [],
        orderFields: ['total'],
        roles: { total: 'integer' },
        inputs: { x: 'integer' },
        aggregates: { sum: { monoid: 'sum', input: 'x' } },
        validators: [{ scope: 'root', use: 'deny' }],
        projection: { partition: [], order: [{ aggregate: 'total' }], inputs: { x: { aggregate: 'total' } } },
      };
      const catalog = prepareCatalog(makeInvoiceDef(), { validators, derivedIndexes: [strictProj] });
      const engine = createEngine({ store, catalog, tenant: 'A' });
      await assert.rejects(
        engine.mutate([put({ id: 'l1', tenant: 'A', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g', at: '1', amount: '23' } })]),
        { code: 'VALIDATION_FAILED' },
      );
      assert.equal(calls, 1);
      assert.equal((await engine.derived.readSummary('strict_sum')).aggregates.sum, 0n);

      // Strict child of eventual parent MUST reject at prepareCatalog
      assert.throws(
        () =>
          prepareCatalog(makeInvoiceDef(), {
            derivedIndexes: [
              { ...strictProj, id: 'ev', consistency: 'eventual', validators: undefined },
              {
                ...strictProj,
                id: 'bad_child',
                validators: undefined,
                source: { kind: 'derived', derivedId: 'ev' },
                projection: { partition: [], order: [{ aggregate: 'sum' }], inputs: { x: { aggregate: 'sum' } } },
              },
            ],
          }),
        { code: 'INVALID_DERIVED' },
      );
    }

    // 3. Two independent catalogs sharing a KV store with same derived ID do not steal each other's dirty work
    {
      const store = createMemoryStore();
      const proj = {
        id: 'shared_name',
        consistency: 'eventual',
        source: { kind: 'index', index: invoiceIdx },
        partitionFields: [],
        orderFields: ['total'],
        roles: { total: 'integer' },
        inputs: { x: 'integer' },
        aggregates: { sum: { monoid: 'sum', input: 'x' } },
        projection: { partition: [], order: [{ aggregate: 'total' }], inputs: { x: { aggregate: 'total' } } },
      };
      const defA = makeInvoiceDef();
      const defB = { ...makeInvoiceDef(), name: 'other-catalog' };
      const engA = createEngine({ store, catalog: prepareCatalog(defA, { derivedIndexes: [proj] }), tenant: 'A' });
      const engB = createEngine({ store, catalog: prepareCatalog(defB, { derivedIndexes: [proj] }), tenant: 'B' });
      await engA.mutate([put({ id: 'a1', tenant: 'A', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g', at: '1', amount: '11' } })]);
      await engB.mutate([put({ id: 'b1', tenant: 'B', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g', at: '1', amount: '22' } })]);
      await engA.derived.reconcileAll();
      await engB.derived.reconcileAll();
      assert.equal((await engA.derived.readSummary('shared_name')).aggregates.sum, 11n);
      assert.equal((await engB.derived.readSummary('shared_name')).aggregates.sum, 22n);
    }

    // 4. Packed index paged backfill activates cleanly and passes check()
    {
      const store = openSqliteStore(join(dir, 'packed-bf.sqlite'));
      const baseDef = {
        name: 'packed-bf',
        version: '1',
        models: {
          Line: {
            access: true,
            schema: {
              type: 'object',
              properties: { at: { type: 'string' }, amount: { type: 'string' } },
              required: ['at', 'amount'],
              additionalProperties: false,
            },
          },
        },
      };
      const packedDef = structuredClone(baseDef);
      packedDef.models.Line.indexes = [
        {
          packed: true,
          partitionFields: ['owner'],
          roles: { owner: 'id' },
          orderings: ['at', 'amount'].map(name => ({
            version: '1',
            orderFields: [name],
            roles: { [name]: 'integer' },
            inputs: { x: 'integer', due: 'integer' },
            aggregates: { net: { monoid: 'sum', input: 'x' }, nextDue: { monoid: 'min', input: 'due' } },
          })),
        },
      ];
      packedDef.models.Line.memberships = ['at', 'amount'].map(name => ({
        slot: 'order-' + name,
        index: ['Line', ['owner'], [name]],
        partition: [{ header: 'owner' }],
        order: [{ field: name }],
        inputs: { x: { field: 'amount' }, due: { field: name } },
        onMissing: 'reject',
      }));
      const prev = prepareCatalog(baseDef);
      const next = prepareCatalog(packedDef);
      await createEngine({ store, catalog: prev, tenant: 'A' }).mutate([
        put({ id: 'l1', tenant: 'A', owner: 'op', model: 'Line', createdAt: '1', data: { at: '1', amount: '17' } }),
      ]);
      const eng = createEngine({ store, catalog: next, tenant: 'A' });
      const res = await eng.rebuild({ fromCatalog: prev, batchSize: 1 });
      assert.equal(res.mode, 'paged');
      await eng.check();
      await store.close();
    }

    // 5. Declarative {summary: 'size'} works as integer input; aggregate named 'size' does not collide with header.size
    {
      const store = createMemoryStore();
      const countRule = {
        id: 'counts',
        consistency: 'eventual',
        source: { kind: 'index', index: invoiceIdx },
        partitionFields: [],
        orderFields: ['n'],
        roles: { n: 'integer' },
        inputs: { n: 'integer' },
        aggregates: { total: { monoid: 'sum', input: 'n' } },
        projection: { partition: [], order: [{ summary: 'size' }], inputs: { n: { summary: 'size' } } },
      };
      const eng = createEngine({ store, catalog: prepareCatalog(makeInvoiceDef(), { derivedIndexes: [countRule] }), tenant: 'A' });
      await eng.mutate([
        put({ id: 'c1', tenant: 'A', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g', at: '1', amount: '3' } }),
        put({ id: 'c2', tenant: 'A', owner: 'u1', model: 'Invoice', createdAt: '2', data: { group: 'g', at: '2', amount: '4' } }),
      ]);
      await eng.derived.reconcileAll();
      assert.equal((await eng.derived.readSummary('counts')).aggregates.total, 2n);
    }

    // 6. Parallel queue workers complete 3 distinct ready jobs in a single dispatch
    {
      const { defineQueue, createRootScheduler } = await import('../src/index.mjs');
      const store = createMemoryStore();
      const q = defineQueue({ model: 'Job', group: 'group', states: ['pending'] });
      const catalog = prepareCatalog({
        name: 'par-q',
        version: '1',
        models: {
          Job: {
            schema: {
              type: 'object',
              properties: { group: { type: 'string' }, state: { type: 'string' }, dueAt: { type: 'string' } },
              required: ['group', 'state', 'dueAt'],
              additionalProperties: false,
            },
            ...q.declaration,
          },
        },
      });
      const engine = createEngine({ store, catalog, tenant: 'A' });
      await engine.mutate(
        ['a', 'b', 'c'].map(id => put({ id, tenant: 'A', owner: 'u1', model: 'Job', createdAt: '0', data: { group: 'G', state: 'pending', dueAt: '1' } })),
      );
      const worker = q.worker({
        engine,
        groups: ['G'],
        clock: () => 5,
        process: rec => ({ data: { ...rec.data, state: 'done' }, outcome: rec.id }),
      });
      const scheduler = createRootScheduler({
        subscriptions: worker.subscriptions(),
        maxWorkersPerGroup: 3,
        jobsPerWorker: 1,
        concurrency: 3,
        clock: () => 5,
      });
      try {
        const res = await scheduler.dispatch({ maxJobs: 3 });
        const completed = res.flatMap(r => r.result?.outcomes ?? []).sort();
        assert.deepEqual(completed, ['a', 'b', 'c']);
      } finally {
        await scheduler.stop();
      }
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
