import test from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  openSqliteStore,
  prepareCatalog,
  createEngine,
  createDerivedRuntime,
  createRamEstimator,
  createExecutionController,
  createReactiveTriggers,
  createRootScheduler,
  createTenantHost,
  defineQueue,
  createKeyring,
  createIdentity,
  createIdentityProofs,
  createAuthChannel,
  signExternalPasskeyAttestation,
  createService,
  effectModels,
  effectMonoids,
  effectValidators,
  EFFECT_STATE_HISTORY,
  messagingOperations,
  createCredentialCustody,
  acceptEffectInTransaction,
  createEffectWorker,
  createEmailProvider,
  createFakeEmailClient,
  treeAggregate,
  standardMonoids,
} from '../src/index.mjs';

const put = record => ({ type: 'put', record });

test('Unified integration: engine.mutate auto-tracks derived indexes + RAM estimator + rollback + SQLite reopen', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-integ-'));
  const dbPath = join(dir, 'integ.sqlite');
  let store = openSqliteStore(dbPath);
  const tenant = 'T1';
  const invoiceIdx = ['Invoice', ['group'], ['effectiveAt']];

  const catalog = prepareCatalog({
    name: 'unified-integ',
    version: '1',
    models: {
      Invoice: {
        schema: {
          type: 'object',
          properties: { group: { type: 'string' }, effectiveAt: { type: 'string' }, amount: { type: 'string' } },
          required: ['group', 'effectiveAt', 'amount'],
          additionalProperties: false,
        },
        indexes: [
          {
            version: '1',
            partitionFields: ['group'],
            orderFields: ['effectiveAt'],
            roles: { group: 'id', effectiveAt: 'integer' },
            inputs: { amount: 'integer' },
            aggregates: { balance: { monoid: 'sum', input: 'amount' } },
          },
        ],
        memberships: [
          {
            slot: 'main',
            index: invoiceIdx,
            partition: [{ field: 'group' }],
            order: [{ field: 'effectiveAt' }],
            inputs: { amount: { field: 'amount' } },
            onMissing: 'reject',
          },
        ],
      },
    },
  });

  const estimator = createRamEstimator({
    aggregates: { grandTotal: 'sum' },
    monoids: standardMonoids,
  });

  const makeDerived = targetStore =>
    createDerivedRuntime({
      store: targetStore,
      catalog,
      onChange: observed => {
        for (const item of observed) {
          if (item.derivedId !== 'global_eventual') continue;
          estimator.observe(item.srcKey, {
            oldContrib: item.beforeHeader ? { grandTotal: item.beforeHeader.aggregates.balance } : null,
            newContrib: item.afterHeader ? { grandTotal: item.afterHeader.aggregates.balance } : null,
          });
        }
      },
      definitions: [
        {
          id: 'global_eventual',
          consistency: 'eventual',
          source: { kind: 'index', index: invoiceIdx },
          subscribeFields: ['balance'],
          partitionFields: [],
          orderFields: ['balance'],
          roles: { balance: 'integer' },
          inputs: { balance: 'integer' },
          aggregates: { grandTotal: { monoid: 'sum', input: 'balance' } },
          project: ({ aggregates }) => ({
            partition: [],
            order: [aggregates.balance],
            inputs: { balance: aggregates.balance },
          }),
        },
        {
          id: 'global_tx',
          consistency: 'transactional',
          source: { kind: 'index', index: invoiceIdx },
          subscribeFields: ['balance'],
          partitionFields: [],
          orderFields: ['balance'],
          roles: { balance: 'integer' },
          inputs: { balance: 'integer' },
          aggregates: { liveTotal: { monoid: 'sum', input: 'balance' } },
          project: ({ aggregates }) => ({
            partition: [],
            order: [aggregates.balance],
            inputs: { balance: aggregates.balance },
          }),
        },
      ],
    });

  try {
    let derived = makeDerived(store);
    let engine = createEngine({ store, catalog, tenant, derived });

    // Ordinary engine.mutate automatically updates transactional derived index,
    // writes durable dirty markers for eventual derived index, and updates RAM estimator!
    await engine.mutate([
      put({ id: 'i1', tenant, owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g1', effectiveAt: '10', amount: '100' } }),
      put({ id: 'i2', tenant, owner: 'u1', model: 'Invoice', createdAt: '2', data: { group: 'g2', effectiveAt: '20', amount: '250' } }),
    ]);

    assert.equal((await derived.readSummary('global_tx', [], { tenant })).aggregates.liveTotal, 350n);
    assert.equal((await derived.discoverDirty('global_eventual')).length, 2);
    assert.equal(estimator.estimate().estimated.aggregates.grandTotal, 350n);

    // Rolled-back mutation leaves transactional derived index, dirty markers and RAM estimator untouched!
    await assert.rejects(
      engine.mutate(
        [put({ id: 'i3', tenant, owner: 'u1', model: 'Invoice', createdAt: '3', data: { group: 'g3', effectiveAt: '30', amount: '999' } })],
        { beforeCommit() { throw Error('abort-tx'); } },
      ),
      /abort-tx/,
    );
    assert.equal((await derived.readSummary('global_tx', [], { tenant })).aggregates.liveTotal, 350n);
    assert.equal((await derived.discoverDirty('global_eventual')).length, 2);
    assert.equal(estimator.estimate().estimated.aggregates.grandTotal, 350n);

    // Close and reopen SQLite -> durable dirty markers survive restart and reconcile cleanly!
    await store.close();
    store = openSqliteStore(dbPath);
    derived = makeDerived(store);
    engine = createEngine({ store, catalog, tenant, derived });

    assert.equal((await derived.discoverDirty('global_eventual')).length, 2);
    await derived.reconcileAll();
    assert.equal((await derived.readSummary('global_eventual')).aggregates.grandTotal, 350n);
    assert.equal((await derived.discoverDirty('global_eventual')).length, 0);
    await engine.check();
  } finally {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Unified integration: root scheduler uses executionController and reactiveTriggers during live dispatch', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-sched-'));
  const store = openSqliteStore(join(dir, 'sched.sqlite'));
  const tenant = 'T_SCHED';
  const q = defineQueue({ model: 'Task', group: 'kind', states: ['pending'] });
  const catalog = prepareCatalog({
    name: 'sched-integ',
    version: '1',
    models: {
      Task: {
        schema: {
          type: 'object',
          properties: { kind: { type: 'string' }, state: { type: 'string', enum: ['pending', 'done'] }, dueAt: { type: 'string' } },
          required: ['kind', 'state', 'dueAt'],
          additionalProperties: false,
        },
        ...q.declaration,
      },
    },
  });

  try {
    const engine = createEngine({ store, catalog, tenant });
    await engine.mutate([
      put({ id: 't1', tenant, owner: 'u1', model: 'Task', createdAt: '1', data: { kind: 'email', state: 'pending', dueAt: '100' } }),
      put({ id: 't2', tenant, owner: 'u1', model: 'Task', createdAt: '2', data: { kind: 'email', state: 'pending', dueAt: '200' } }),
    ]);

    const triggered = [];
    const execCtrl = createExecutionController({ minWorkers: 1, maxWorkers: 4, initialDurationSec: 0.5 });
    const triggers = createReactiveTriggers({
      clock: () => 500,
      sampleSystem: () => ({ cpuAvailable: 0.9, memoryAvailable: 0.9 }),
      triggers: [
        {
          id: 'due-work',
          when: { pending: { gt: 0 }, nextDue: { lte: 'now' }, cpuAvailable: { gte: 0.7 } },
          handler: ctx => triggered.push(ctx.context.pending),
        },
      ],
    });

    const processed = [];
    const worker = q.worker({
      engine,
      groups: ['email'],
      clock: () => 500,
      process: async record => {
        processed.push(record.id);
        return { data: { ...record.data, state: 'done' }, outcome: 'done' };
      },
    });

    const scheduler = createRootScheduler({
      subscriptions: worker.subscriptions(),
      clock: () => 500,
      executionController: execCtrl,
      reactiveTriggers: triggers,
      sampleSystem: () => ({ cpuAvailable: 0.9, memoryAvailable: 0.9 }),
    });

    await scheduler.dispatch();
    assert.deepEqual(processed, ['t1', 't2']);
    assert.deepEqual(triggered, [2]);
    await scheduler.stop();
    await engine.check();
  } finally {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Unified integration: parallel workers within a single queue and automatic adaptive reconciler loop', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-par-'));
  const store = openSqliteStore(join(dir, 'par.sqlite'));
  const tenant = 'T_PAR';
  const q = defineQueue({ model: 'Job', group: 'kind', states: ['pending'] });
  const catalog = prepareCatalog({
    name: 'par-integ',
    version: '1',
    models: {
      Job: {
        schema: {
          type: 'object',
          properties: { kind: { type: 'string' }, state: { type: 'string', enum: ['pending', 'done'] }, dueAt: { type: 'string' } },
          required: ['kind', 'state', 'dueAt'],
          additionalProperties: false,
        },
        ...q.declaration,
      },
    },
  });

  const estimator = createRamEstimator({ aggregates: { totalPending: 'sum' }, monoids: standardMonoids });
  const derived = createDerivedRuntime({
    store,
    catalog,
    onChange: observed => {
      for (const item of observed) {
        estimator.observe(item.srcKey, {
          oldContrib: item.beforeHeader ? { totalPending: item.beforeHeader.aggregates.count } : null,
          newContrib: item.afterHeader ? { totalPending: item.afterHeader.aggregates.count } : null,
        });
      }
    },
    definitions: [
      {
        id: 'pending_summary',
        consistency: 'eventual',
        source: { kind: 'index', index: q.index },
        subscribeFields: ['count'],
        partitionFields: [],
        orderFields: ['count'],
        roles: { count: 'integer' },
        inputs: { count: 'integer' },
        aggregates: { totalPending: { monoid: 'sum', input: 'count' } },
        project: ({ aggregates }) => ({
          partition: [],
          order: [aggregates.count],
          inputs: { count: aggregates.count },
        }),
      },
    ],
  });

  try {
    const engine = createEngine({ store, catalog, tenant, derived });
    await engine.mutate([
      put({ id: 'j1', tenant, owner: 'u1', model: 'Job', createdAt: '1', data: { kind: 'email', state: 'pending', dueAt: '10' } }),
      put({ id: 'j2', tenant, owner: 'u1', model: 'Job', createdAt: '2', data: { kind: 'email', state: 'pending', dueAt: '20' } }),
      put({ id: 'j3', tenant, owner: 'u1', model: 'Job', createdAt: '3', data: { kind: 'email', state: 'pending', dueAt: '30' } }),
    ]);

    // Automatic adaptive reconciler loop drains dirty markers and syncs RAM estimator
    derived.startReconciler({ estimators: { pending_summary: estimator }, intervalMs: 15 });
    for (let i = 0; i < 40; i++) {
      const s = await derived.readSummary('pending_summary');
      if (s.aggregates.totalPending === 3n) break;
      await new Promise(r => setTimeout(r, 15));
    }
    assert.equal((await derived.readSummary('pending_summary')).aggregates.totalPending, 3n);
    assert.equal(estimator.estimate().pendingCount, 0);
    await derived.stopReconciler();

    // Parallel workers within ONE single queue (maxWorkersPerGroup: 3)
    let inFlight = 0,
      peakInFlight = 0;
    const gate = Promise.withResolvers();
    const scheduler = createRootScheduler({
      concurrency: 4,
      maxWorkersPerGroup: 3,
      jobsPerWorker: 1,
      clock: () => 100,
      subscriptions: [
        {
          engine,
          index: q.index,
          partition: ['email', 'pending'],
          resource: 'email',
          run: async () => {
            inFlight++;
            peakInFlight = Math.max(peakInFlight, inFlight);
            if (peakInFlight >= 3) gate.resolve();
            await gate.promise;
            inFlight--;
            return { outcomes: ['ok'] };
          },
        },
      ],
    });
    await scheduler.dispatch();
    assert.equal(peakInFlight, 3);
    await scheduler.stop();
  } finally {
    await derived.stopReconciler();
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Unified integration: HTTP service serves authChannel identifier and passkey login routes end-to-end', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-http-'));
  const store = openSqliteStore(join(dir, 'http.sqlite'));
  const tenant = 'T_HTTP';
  const verifierKey = randomBytes(32);

  const catalog = prepareCatalog({
    name: 'http-auth-integ',
    version: '1',
    models: {
      Note: {
        access: true,
        http: 'write',
        schema: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
      },
    },
  });
  const engine = createEngine({ store, catalog, tenant });
  const keyring = createKeyring({ activeKey: 'k1', keys: { k1: randomBytes(32) } });
  let now = 50000;
  const identity = createIdentity({
    engine,
    keyring,
    getRestoreFence: () => 'fence-http',
    clock: () => now,
    passwordPolicy: { N: 1024, maxN: 1024 },
  });
  const authChannel = createAuthChannel({
    store,
    tenant,
    identity,
    clock: () => now,
    externalVerifierKey: verifierKey,
    contactVerifier: ({ proof }) => proof === 'verified-otp',
  });

  const service = createService({
    engine,
    identity,
    logins: { alice: 'alice' },
    authChannel,
    clock: () => now,
  });

  try {
    await identity.initialize({
      policy: {
        tenant,
        principals: [
          { id: tenant, kind: 'tenant', parents: [], active: true, grants: { resources: {}, admin: false } },
          { id: 'alice', kind: 'user', parents: [tenant], active: true, grants: { resources: { Note: ['read', 'create'] }, admin: true } },
        ],
      },
      credentials: [{ actor: 'alice', password: 'correct-horse-battery' }],
    });
    await authChannel.registerIdentity({ actor: 'alice', kind: 'email', identifier: 'alice@example.com' });
    await authChannel.attachPasskey({ actor: 'alice', credentialId: 'pk-http-1' });

    const addr = await service.listen({ host: '127.0.0.1', port: 0 });
    const base = `http://${addr.host}:${addr.port}`;
    const post = async (path, body, bearer) => {
      const res = await fetch(base + path, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...(bearer ? { authorization: `Bearer ${bearer}` } : {}) },
        body: JSON.stringify(body),
      });
      return { status: res.status, json: await res.json() };
    };

    // Legacy /v1/login MUST reject unverified user with 401 UNAUTHENTICATED (no bypass!)
    const legacyBlocked = await post('/v1/login', {
      username: 'alice',
      password: 'correct-horse-battery',
      operationId: 'op-legacy-unverified',
    });
    assert.equal(legacyBlocked.status, 401);
    assert.equal(legacyBlocked.json.error, 'UNAUTHENTICATED');

    await authChannel.verifyIdentityWithProof({ kind: 'email', identifier: 'alice@example.com', proof: 'verified-otp' });

    // Passkey login over HTTP using external verifier attestation
    const begin = await post('/v1/auth/passkey/begin', { credentialId: 'pk-http-1' });
    assert.equal(begin.status, 200);
    const attestation = signExternalPasskeyAttestation(verifierKey, {
      tenant,
      actor: 'alice',
      credentialId: 'pk-http-1',
      challenge: begin.json.challenge,
      verified: true,
    });
    const finish = await post('/v1/auth/passkey/finish', { challengeId: begin.json.challengeId, attestation });
    assert.equal(finish.status, 200);
    assert.ok(finish.json.token);

    // Use issued bearer session to mutate and query a Note over HTTP
    const mut = await post(
      '/v1/mutate',
      { operationId: 'op-note-1', changes: [{ type: 'put', record: { id: 'n1', model: 'Note', data: { text: 'hello' } } }] },
      finish.json.token,
    );
    assert.equal(mut.status, 200);

    const qry = await post('/v1/query', { kind: 'point', model: 'Note', query: { id: 'n1' } }, finish.json.token);
    assert.equal(qry.status, 200);
    assert.equal(qry.json.records[0].data.text, 'hello');

    // Legacy /v1/login enforces verified-contact + atomic LoginEvent when authChannel is active
    const legacyOk = await post('/v1/login', {
      username: 'alice',
      password: 'correct-horse-battery',
      operationId: 'op-legacy-login',
    });
    assert.equal(legacyOk.status, 200);
    assert.ok(legacyOk.json.token);

    // Identifier + password login over HTTP
    const idLogin = await post('/v1/auth/identifier/login', {
      kind: 'email',
      identifier: 'alice@example.com',
      password: 'correct-horse-battery',
      operationId: 'op-id-login',
    });
    assert.equal(idLogin.status, 200);
    assert.ok(idLogin.json.token);

    // Analytics reflects all 3 logins (1 passkey + 1 legacy /v1/login + 1 identifier login)
    const stats = await authChannel.loginAnalytics();
    assert.equal(stats.total, 3n);
  } finally {
    await service.close();
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Unified integration: auto-compiled partitioned RAM estimators, subscribeFields inference, per-handler maxWorkers and tenant-host', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-th-'));
  const store = openSqliteStore(join(dir, 'th.sqlite'));
  const invoiceIdx = ['Invoice', ['group'], ['at']];
  const catalog = prepareCatalog({
    name: 'th-integ',
    version: '1',
    models: {
      Invoice: {
        access: true,
        http: 'write',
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
              balance: { monoid: 'sum', input: 'amount' },
              earliest: { monoid: 'min', input: 'at' },
            },
          },
        ],
        memberships: [
          {
            slot: 'main',
            index: invoiceIdx,
            partition: [{ field: 'group' }],
            order: [{ field: 'at' }],
            inputs: { amount: { field: 'amount' }, at: { field: 'at' } },
            onMissing: 'reject',
          },
        ],
      },
    },
  });

  // Declarative `projection` statically extracts exact dependencies (['balance']),
  // while a JS `project` without `subscribeFields` conservatively subscribes to all upstream fields.
  const derived = createDerivedRuntime({
    store,
    catalog,
    definitions: [
      {
        id: 'by_tenant',
        consistency: 'eventual',
        source: { kind: 'index', index: invoiceIdx },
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
    ],
  });
  assert.deepEqual(derived.specs.by_tenant.subscribeFields, ['balance']);

  try {
    const e1 = createEngine({ store, catalog, tenant: 'T1', derived });
    const e2 = createEngine({ store, catalog, tenant: 'T2', derived });
    await e1.mutate([
      put({ id: 'i1', tenant: 'T1', owner: 'u1', model: 'Invoice', createdAt: '1', data: { group: 'g1', at: '10', amount: '120' } }),
    ]);
    await e2.mutate([
      put({ id: 'i2', tenant: 'T2', owner: 'u2', model: 'Invoice', createdAt: '1', data: { group: 'g2', at: '20', amount: '330' } }),
    ]);

    // Auto-compiled per-partition RAM estimators are populated without manual onChange!
    assert.equal(derived.estimate('by_tenant', ['T1']).estimated.aggregates.total, 120n);
    assert.equal(derived.estimate('by_tenant', ['T2']).estimated.aggregates.total, 330n);

    // Single-pass adaptive reconcileStep reconciles and syncs both partitions
    await derived.reconcileStep();
    assert.equal((await derived.readSummary('by_tenant', ['T1'])).aggregates.total, 120n);
    assert.equal((await derived.readSummary('by_tenant', ['T2'])).aggregates.total, 330n);
    assert.equal(derived.estimate('by_tenant', ['T1']).pendingCount, 0);
    assert.equal(derived.estimate('by_tenant', ['T2']).pendingCount, 0);

    // Per-subscription maxWorkers: 1 restricts a serial handler even when maxWorkersPerGroup: 3 globally
    let activeSerial = 0,
      peakSerial = 0;
    const scheduler = createRootScheduler({
      concurrency: 4,
      maxWorkersPerGroup: 3,
      jobsPerWorker: 1,
      clock: () => 100,
      subscriptions: [
        {
          engine: e1,
          index: invoiceIdx,
          partition: ['g1'],
          due: 'earliest',
          resource: 'serial-inv',
          maxWorkers: 1,
          run: async () => {
            activeSerial++;
            peakSerial = Math.max(peakSerial, activeSerial);
            await new Promise(r => setTimeout(r, 15));
            activeSerial--;
            return { outcomes: ['ok'] };
          },
        },
      ],
    });
    await scheduler.dispatch();
    assert.equal(peakSerial, 1);
    await scheduler.stop();
  } finally {
    await derived.stopReconciler();
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Unified integration: createTenantHost with canonical derivedIndexes, authChannel and bounded estimator partitions', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-mhost-'));
  const store = openSqliteStore(join(dir, 'mhost.sqlite'));
  const invoiceIdx = ['Invoice', ['group'], ['at']];
  const keyring = createKeyring({ activeKey: 'k1', keys: { k1: randomBytes(32) } });
  let now = 20000;

  // Single canonical catalog declares both business models and derived indexes
  const catalog = prepareCatalog(
    {
      name: 'mhost-canonical',
      version: '1',
      models: {
        Invoice: {
          access: true,
          http: 'write',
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
              inputs: { amount: 'integer' },
              aggregates: { balance: { monoid: 'sum', input: 'amount' } },
            },
          ],
          memberships: [
            {
              slot: 'main',
              index: invoiceIdx,
              partition: [{ field: 'group' }],
              order: [{ field: 'at' }],
              inputs: { amount: { field: 'amount' } },
              onMissing: 'reject',
            },
          ],
        },
      },
    },
    {
      derivedIndexes: [
        {
          id: 'per_partition',
          consistency: 'eventual',
          source: { kind: 'index', index: invoiceIdx },
          partitionFields: ['tenant', 'group'],
          orderFields: ['balance'],
          roles: { tenant: 'id', group: 'id', balance: 'integer' },
          inputs: { balance: 'integer' },
          aggregates: { total: { monoid: 'sum', input: 'balance' } },
          project: ({ tenant, partition, aggregates }) => ({
            partition: [tenant, partition[0]],
            order: [aggregates.balance],
            inputs: { balance: aggregates.balance },
          }),
        },
      ],
    },
  );

  const host = createTenantHost({
    store,
    catalog,
    clock: () => now,
    derived: { maxEstimatorPartitions: 4, reconciler: { intervalMs: 15 } },
    configure: ({ tenant }) => ({
      keyring,
      getRestoreFence: () => `fence-${tenant}`,
      passwordPolicy: { N: 1024, maxN: 1024 },
      logins: { admin: 'admin' },
      authChannel: { contactVerifier: ({ proof }) => proof === 'ok-proof' },
    }),
  });

  try {
    await host.create({
      tenant: 't1',
      principals: [
        { id: 't1', kind: 'tenant', parents: [], active: true, grants: { resources: {}, admin: false } },
        { id: 'admin', kind: 'user', parents: ['t1'], active: true, grants: { resources: { Invoice: ['read', 'create'] }, admin: true } },
      ],
      credentials: [{ actor: 'admin', password: 'correct-horse-battery' }],
    });

    const addr = await host.start({ host: '127.0.0.1', port: 0, reconcileMs: 0 });
    const base = `http://${addr.host}:${addr.port}/tenants/t1`;
    const post = async (path, body, bearer) => {
      const res = await fetch(base + path, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...(bearer ? { authorization: `Bearer ${bearer}` } : {}) },
        body: JSON.stringify(body),
      });
      return { status: res.status, json: await res.json() };
    };

    // Unverified user blocked on /tenants/t1/v1/login
    const blocked = await post('/v1/login', { username: 'admin', password: 'correct-horse-battery', operationId: 'l1' });
    assert.equal(blocked.status, 401);

    // Verify contact via authChannel, then login and write 10 distinct partitions
    const rt = await host.open('t1');
    await rt.authChannel.registerIdentity({ actor: 'admin', kind: 'email', identifier: 'admin@t1.example' });
    await rt.authChannel.verifyIdentityWithProof({ kind: 'email', identifier: 'admin@t1.example', proof: 'ok-proof' });

    const login = await post('/v1/login', { username: 'admin', password: 'correct-horse-battery', operationId: 'l2' });
    assert.equal(login.status, 200);

    for (let g = 0; g < 10; g++) {
      const m = await post(
        '/v1/mutate',
        {
          operationId: `m-${g}`,
          changes: [{ type: 'put', record: { id: `inv-${g}`, model: 'Invoice', data: { group: `g${g}`, at: String(g + 1), amount: '10' } } }],
        },
        login.json.token,
      );
      assert.equal(m.status, 200);
    }

    // Bounded RAM estimator strictly respects maxEstimatorPartitions: 4
    assert.ok(host.derived.estimatorStats('per_partition').trackedPartitions <= 4);

    // Background adaptive reconciler drains all 10 partitions durably
    for (let i = 0; i < 60; i++) {
      const dirty = await host.derived.discoverDirty('per_partition', { limit: 1 });
      if (dirty.length === 0) break;
      await new Promise(r => setTimeout(r, 15));
    }
    assert.equal((await host.derived.discoverDirty('per_partition', { limit: 1 })).length, 0);
    assert.equal((await host.derived.readSummary('per_partition', ['t1', 'g9'])).aggregates.total, 10n);
  } finally {
    await host.close();
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Unified integration: authoritative Effect state history and OTP proof sharing authChannel', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-eff-otp-'));
  const store = openSqliteStore(join(dir, 'eff.sqlite'));
  const tenant = 'T_EFF';
  const keyring = createKeyring({ activeKey: 'k1', keys: { k1: randomBytes(32) } });
  let now = 30000;

  const catalog = prepareCatalog(
    {
      name: 'eff-state-otp',
      version: '1',
      models: effectModels(messagingOperations, { stateHistory: true }),
    },
    { monoids: effectMonoids(), validators: effectValidators() },
  );

  const engine = createEngine({ store, catalog, tenant });
  const identity = createIdentity({
    engine,
    keyring,
    getRestoreFence: () => 'fence-eff',
    clock: () => now,
    passwordPolicy: { N: 1024, maxN: 1024 },
  });
  const authChannel = createAuthChannel({
    store,
    tenant,
    identity,
    clock: () => now,
    rateLimits: { tenantWindowMs: 60000, tenantLimit: 50, ownerWindowMs: 60000, ownerLimit: 10 },
  });

  const sent = [];
  const providers = {
    fakeEmail: {
      name: 'fakeEmail',
      version: '1',
      operation: 'email.send',
      validate: req => req,
      send: async ({ request }) => {
        sent.push(request);
        return { status: 'accepted', providerId: `msg-${sent.length}` };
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
          { id: 'bob', kind: 'user', parents: ['admin'], active: true, grants: { resources: {}, admin: false } },
        ],
      },
      credentials: [
        { actor: 'admin', password: 'correct-horse-battery' },
        { actor: 'bob', password: 'another-strong-password' },
      ],
    });

    const custody = createCredentialCustody({
      catalog,
      keyring,
      getAuthority: tx => identity.getAuthorityInTransaction(tx),
      getRestoreFence: () => 'fence-eff',
      clock: () => now,
    });
    await engine.transact(tx =>
      custody.storeRevision(tx, { tenant, actor: 'admin' }, {
        id: 'cred-email',
        provider: 'fakeEmail',
        secret: 'api-key-secret',
        rate: { limit: 100, windowMs: 60000 },
      }),
    );

    const proofs = createIdentityProofs({
      engine,
      identity,
      keyring,
      getRestoreFence: () => 'fence-eff',
      custody,
      providers,
      authChannel,
      deliveryContext: { tenant, actor: 'admin' },
      contacts: { bob: { email: 'bob@example.com' } },
      channels: { email: { provider: 'fakeEmail', credentialId: 'cred-email', credentialRevision: '1', from: 'auth@example.com' } },
      clock: () => now,
    });

    const worker = createEffectWorker({
      engine,
      custody,
      providers,
      clock: () => now,
      apply: (tx, event) => proofs.applyDelivery(tx, event),
    });

    // Register bob's email as unverified -> password login is blocked
    await authChannel.registerIdentity({ actor: 'bob', kind: 'email', identifier: 'bob@example.com' });
    await assert.rejects(
      authChannel.loginForActor({ actor: 'bob', password: 'another-strong-password', operationId: 'p-blocked' }),
      { code: 'UNAUTHENTICATED' },
    );

    // Begin email OTP proof -> creates Effect + initial EffectStateEvent ('pending')
    const begun = await proofs.begin({ actor: 'bob', channel: 'email', operationId: 'otp-begin-1' });
    const effectId = `identity-proof:${begun.proofId}`;

    // Drain effect worker through leased -> started -> succeeded -> applied
    await worker.drain({ maxJobs: 4 });
    assert.equal(sent.length, 1);

    // Inspect authoritative chronological EffectStateEvent history at O(1) root!
    await engine.read(async tx => {
      const agg = await treeAggregate(tx, catalog, { tenant, index: EFFECT_STATE_HISTORY, partition: [effectId] });
      assert.equal(agg.history.valid, true);
      assert.equal(agg.history.first, 'pending');
      assert.equal(agg.history.last, 'applied');
      assert.equal(agg.counts.pending, 1n);
      assert.equal(agg.counts.leased, 1n);
      assert.equal(agg.counts.started, 1n);
      assert.equal(agg.counts.succeeded, 1n);
      assert.equal(agg.counts.applied, 1n);
    });

    // Complete OTP proof -> atomically verifies bob's email + records email_otp AuthLoginEvent + issues session!
    const codeMatch = /(\d{8})/.exec(sent[0].text);
    assert.ok(codeMatch);
    const otpSession = await proofs.complete({ proofId: begun.proofId, code: codeMatch[1], operationId: 'otp-done-1' });
    assert.ok(otpSession.token);

    // Bob's email is now verified and AuthLoginEvent recorded email_otp
    const bobIdent = await authChannel.resolveIdentifier({ kind: 'email', identifier: 'bob@example.com' });
    assert.equal(bobIdent.verified, true);
    const analytics = await authChannel.loginAnalytics({ actor: 'bob' });
    assert.equal(analytics.counts.email_otp, 1n);

    // Password login is now unlocked!
    const pwSession = await authChannel.loginForActor({
      actor: 'bob',
      password: 'another-strong-password',
      operationId: 'p-unlocked',
    });
    assert.ok(pwSession.token);

    await engine.check();
    await authChannel.check();
  } finally {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
