import test from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { existsSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  buildStateEventInTransaction, createHostBudget, createAuthChannel, createDerivedRuntime, createEngine, createIdentity, createKeyring, createMemoryStore, createService, defineIndex, mutate,
  openFoundationDbStore, openSqliteStore, openSurrealKvStore, prepareCatalog, readStateHistory, treeAggregate, treeReadWindow,
} from '../src/index.mjs';
import { createMutation } from '../src/stage.mjs';
import { physicalRootKey, rootKey, sourceKey, sourcePrefix } from '../src/keys.mjs';
import { causalAnchor, causalCalculations, causalDefinition, causalIndex, causalOutput, causalRecord } from '../examples/causal.mjs';

const tenant = 'shop';
const openers = { memory: createMemoryStore, sqlite: openSqliteStore, surrealkv: openSurrealKvStore };
const clusterFile = process.env.KV_BASE_FDB_CLUSTER_FILE;
if (clusterFile) openers.foundationdb = prefix => openFoundationDbStore({ clusterFile, prefix });
const hasNative = existsSync(new URL('../.local/surrealkv.node', import.meta.url));

// Each case owns its database. Recreate the runtime on every adapter and actually
// close/reopen both persistent stores before making the second observation.
function contract(name, run, { durableOnly = false } = {}) {
  for (const [adapter, open] of Object.entries(openers)) {
    if (durableOnly && adapter === 'memory') continue;
    const skip = adapter === 'surrealkv' && !hasNative && 'Build with npm run build:surrealkv';
    test(adapter + ' | ' + name, { timeout: 15_000, skip }, async t => {
      const dir = await mkdtemp(join(tmpdir(), 'kv-contract-'));
      const path = join(dir, 'store');
      let store;
      try {
        store = await open(path);
        const reopen = async () => {
          if (store.capabilities.durable) {
            await store.close();
            store = await open(path);
          }
          return store;
        };
        await run(t, store, reopen);
      } finally {
        await store?.close?.();
        await rm(dir, { recursive: true, force: true });
      }
    });
  }
}

const engineFor = (store, catalog) => createEngine({ store, catalog, tenant });
const schema = (...keys) => ({
  type: 'object', additionalProperties: false, required: keys,
  properties: Object.fromEntries(keys.map(key => [key, { type: 'string' }])),
});
const put = (model, id, data) => ({
  type: 'put', record: { tenant, owner: 'user', model, id, createdAt: '0', data },
});
const entry = (id, group, amount, at = 1) =>
  put('Entry', id, { group: String(group), amount: String(amount), at: String(at) });
const sum = rows => rows.reduce((acc, { record }) => acc + BigInt(record.data.amount), 0n);
const snapshot = store => store.read(tx => tx.scan());
const sourceIndex = ['Entry', ['group'], ['at']];
const total = async (e, id) => (await e.derived.readSummary(id)).aggregates.total;
const pending = async (e, id) => (await e.derived.discoverDirty(id, { limit: 16 })).length;
const drain = e => e.derived.reconcileAll({ batchSize: 1, maxRounds: 16 });

// Keep the independently computed assertion even when the built-in audit
// disagrees with it. A successful audit alone cannot establish convergence.
async function compare(t, engine, actual, expected) {
  const audit = await engine.check().then(() => 'accepted', err => err.code ?? err.message);
  t.diagnostic('Store audit: ' + audit);
  assert.deepEqual(actual, expected);
  assert.equal(audit, 'accepted');
}

function projection(id, parent) {
  return {
    id, consistency: id === 'strict' ? 'transactional' : 'eventual',
    source: parent ? { kind: 'derived', derivedId: parent } : { kind: 'index', index: sourceIndex },
    partitionFields: [], orderFields: ['value'], roles: { value: 'integer' },
    inputs: { x: 'integer' }, aggregates: { total: { monoid: 'sum', input: 'x' } },
    projection: { partition: [], order: [{ aggregate: 'total' }], inputs: { x: { aggregate: 'total' } } },
  };
}

function entries({ projections = [], positive = false, packed, extend = false } = {}) {
  const orders = packed === undefined ? ['at'] : ['at', 'amount'];
  const definition = {
    name: 'postings', version: '1',
    models: { Entry: {
      schema: schema('group', 'amount', 'at'),
      indexes: [{
        partitionFields: ['group'], roles: { group: 'integer' }, packed: packed ?? false,
        orderings: orders.map(field => ({
          version: '1', orderFields: [field], roles: { [field]: 'integer' }, inputs: { x: 'integer' },
          aggregates: {
            total: { monoid: 'sum', input: 'x' },
            ...(extend && field === 'at' ? { smallest: { monoid: 'min', input: 'x' } } : {}),
          },
        })),
      }],
      memberships: orders.map(field => ({
        slot: field, index: ['Entry', ['group'], [field]], onMissing: 'reject',
        partition: [{ field: 'group' }], order: [{ field }], inputs: { x: { field: 'amount' } },
      })),
    } },
  };
  const derivedIndexes = projections.map(id => projection(id, id === 'child' ? 'parent' : undefined));
  const validators = {};
  if (positive) {
    validators.positive = { version: '1', validate: ({ total }) => total > 0n };
    derivedIndexes.find(p => p.id === 'strict').validators = [{ scope: 'root', use: 'positive' }];
  }
  return prepareCatalog(definition, { derivedIndexes, validators });
}

async function balances(e, rows) {
  return e.read(async tx => {
    const records = await tx.getMany(rows.map(({ record }) => sourceKey(tenant, record.id)));
    const roots = [];
    for (const { record } of rows) {
      const scope = { tenant, index: sourceIndex, partition: [BigInt(record.data.group)] };
      roots.push((await treeAggregate(tx, e.catalog, scope)).total);
    }
    return { amounts: records.map(r => r?.data.amount), roots };
  });
}

function expectedBalances(rows) {
  const amounts = rows.map(r => r.record.data.amount);
  return { amounts, roots: amounts.map(BigInt) }; // One independently authored row per group.
}

// A strict rule concerns the final sum across groups. The first edit alone
// would temporarily put the sum below zero, the second restores it.
contract('writer / offsetting normal batch', async (t, store) => {
  const e = engineFor(store, entries({ projections: ['strict', 'parent'], positive: true }));
  await e.mutate([entry('a', 1, 13), entry('b', 2, 2)]);
  await drain(e);
  const rows = [entry('a', 1, -5), entry('b', 2, 20)];
  await e.mutate(rows);
  assert.deepEqual(await balances(e, rows), expectedBalances(rows));
  assert.equal(await total(e, 'strict'), sum(rows));
  assert.equal(await pending(e, 'parent'), 2);
  await drain(e);
  assert.equal(await total(e, 'parent'), sum(rows));
  assert.equal(await pending(e, 'parent'), 0);
});

const writers = {
  normal: (e, store, changes) => e.mutate(changes),
  privileged: (e, store, changes) => mutate(store, e.catalog, tenant, changes),
  disabled: (e, store, changes) => createEngine({ store, tenant, catalog: e.catalog, derived: false }).mutate(changes),
};

for (const [name, write] of Object.entries(writers)) {
  contract('writer / reject negative via ' + name, async (t, store, reopen) => {
    const catalog = entries({ projections: ['strict', 'parent'], positive: true });
    const e = engineFor(store, catalog);
    const rows = [entry('a', 1, 15)];
    await e.mutate(rows);
    await drain(e);
    assert.equal(await total(e, 'strict'), sum(rows));
    const before = await snapshot(store);
    let rejected = false;
    try {
      await write(e, store, [entry('a', 1, -1)]);
    } catch (err) {
      if (err.code !== 'VALIDATION_FAILED') {
        if (name === 'normal' || !['INVALID_ENGINE', 'INVALID_MUTATION', 'INVALID_DERIVED'].includes(err.code)) throw err;
        t.diagnostic('Writer explicitly refused: ' + err.code);
      }
      rejected = true;
    }
    const reopened = await reopen();
    const live = engineFor(reopened, catalog);
    await compare(t, live, {
      rejected, ...await balances(live, rows), strict: await total(live, 'strict'),
      eventual: await total(live, 'parent'), pending: await pending(live, 'parent'),
    }, { rejected: true, ...expectedBalances(rows), strict: sum(rows), eventual: sum(rows), pending: 0 });
    assert.deepEqual(await snapshot(reopened), before);
  });
}

// Refusing an unsafe rollout is a separate outcome. It must leave the old
// database exactly as it was, including the active catalog and pending work.
async function activate(t, store, old, operation) {
  const before = await snapshot(store);
  try {
    await operation();
    return true;
  } catch (err) {
    if (!['CATALOG_MISMATCH', 'REBUILD_REQUIRED'].includes(err.code)) throw err;
    assert.deepEqual(await snapshot(store), before);
    await old.check();
    t.diagnostic('Safe refusal before activation: ' + err.code);
    return false;
  }
}

for (const method of ['fresh', 'install', 'rebuild']) {
  contract('rollout / ' + method + ' with strict and eventual totals', async (t, store, reopen) => {
    const rows = [entry('a', 1, 11), entry('b', 2, -6)];
    const catalog = entries({ projections: ['strict', 'parent'] });
    const e = engineFor(store, catalog);
    if (method === 'fresh') {
      await e.install();
      await e.mutate(rows);
    } else {
      const old = engineFor(store, entries());
      await old.mutate(rows);
      if (!await activate(t, store, old, () => method === 'install'
        ? e.install() : e.rebuild({ fromCatalog: old.catalog }))) return;
    }
    const immediate = await total(e, 'strict');
    const live = engineFor(await reopen(), catalog);
    await drain(live);
    assert.deepEqual(await balances(live, rows), expectedBalances(rows));
    await compare(t, live, {
      immediate, strict: await total(live, 'strict'), eventual: await total(live, 'parent'),
      pending: await pending(live, 'parent'),
    }, { immediate: sum(rows), strict: sum(rows), eventual: sum(rows), pending: 0 });
  });
}

const parentCatalog = () => entries({ projections: ['parent'] });
const graphCatalog = () => entries({ projections: ['parent', 'child'] });

async function drainedGraph(e) {
  await drain(e);
  return {
    parent: await total(e, 'parent'), child: await total(e, 'child'),
    pendingParent: await pending(e, 'parent'), pendingChild: await pending(e, 'child'),
  };
}

const expectedGraph = rows => ({ parent: sum(rows), child: sum(rows), pendingParent: 0, pendingChild: 0 });

for (const fresh of [true, false]) {
  contract('rollout / child over ' + (fresh ? 'fresh' : 'settled') + ' parent', async (t, store, reopen) => {
    const rows = [entry('a', 1, 17)];
    const catalog = graphCatalog();
    const e = engineFor(store, catalog);
    if (fresh) {
      await e.mutate(rows);
    } else {
      const old = engineFor(store, parentCatalog());
      await old.mutate(rows);
      await drain(old);
      assert.equal(await total(old, 'parent'), sum(rows));
      assert.equal(await pending(old, 'parent'), 0);
      if (!await activate(t, store, old, () => e.rebuild({ fromCatalog: old.catalog }))) return;
    }
    const live = engineFor(await reopen(), catalog);
    assert.deepEqual(await balances(live, rows), expectedBalances(rows));
    await compare(t, live, await drainedGraph(live), expectedGraph(rows));
  });
}

for (const resume of [false, true]) {
  contract('generation / ' + (resume ? 'resume retired worker' : 'current worker only'), async (t, store, reopen) => {
    const old = engineFor(store, parentCatalog());
    await old.mutate([entry('a', 1, 5)]);
    // The API splits discovery from commit. This await is the barrier. Keep
    // the exact discovered candidate across both graph and generation changes.
    const candidates = await old.derived.discoverDirty('parent');
    assert.equal(candidates.length, 1);
    const current = engineFor(store, graphCatalog());
    await current.rebuild({ fromCatalog: old.catalog });
    const switched = await current.rebuild();
    assert.equal(switched.generation, 1);
    const rows = [entry('a', 1, 9)];
    await current.mutate(rows);
    assert.equal(await pending(current, 'parent'), 1);
    if (resume) {
      try {
        await old.derived.reconcileBatch('parent', { candidates });
      } catch (err) {
        if (!['CATALOG_MISMATCH', 'STALE_GENERATION', 'STORAGE_CONFLICT'].includes(err.code)) throw err;
        t.diagnostic('Retired worker refused: ' + err.code);
      }
    }
    const live = engineFor(await reopen(), current.catalog);
    assert.deepEqual(await balances(live, rows), expectedBalances(rows));
    await compare(t, live, await drainedGraph(live), expectedGraph(rows));
  });
}

const postings = [entry('x', 7, 30, 2), entry('z', 7, 10, 1), entry('y', 7, 10, 3)];
const limits = { maxNodes: 32, maxBatches: 16, maxBytes: 65536, maxOutput: 8, batchKeys: 4 };

function expectedPage(field) {
  const ordered = postings.map(({ record }) => [record.id, BigInt(record.data[field])]);
  ordered.sort(([a, x], [b, y]) => x < y ? -1 : x > y ? 1 : a < b ? -1 : a > b ? 1 : 0);
  return { count: ordered.length, total: sum(postings), ordered };
}

function pages(e, field, group) {
  return e.read(async tx => {
    const scope = { tenant, index: ['Entry', ['group'], [field]], partition: [group] };
    const { total } = await treeAggregate(tx, e.catalog, scope);
    const { total: count, occurrences } = await treeReadWindow(tx, e.catalog, scope, { limits });
    return { count, total, ordered: occurrences.map(o => [o.sourceId, o.order[0]]) };
  });
}

for (const packed of [false, true]) {
  const layout = packed ? 'packed' : 'separate';
  for (const group of [7n, '7']) {
    contract('layout / ' + layout + ' lookup with ' + typeof group, async (t, store, reopen) => {
      const catalog = entries({ packed });
      const e = engineFor(store, catalog);
      await e.mutate(postings);
      const first = await pages(e, 'amount', group);
      const live = engineFor(await reopen(), catalog);
      const second = await pages(live, 'amount', group);
      await compare(t, live, [first, second], [expectedPage('amount'), expectedPage('amount')]);
    });
  }

  contract('layout / ' + layout + ' sibling after changing one order', async (t, store, reopen) => {
    const old = engineFor(store, entries({ packed }));
    await old.mutate(postings);
    assert.deepEqual(await pages(old, 'amount', 7n), expectedPage('amount'));
    const catalog = entries({ packed, extend: true });
    const current = engineFor(store, catalog);
    if (!await activate(t, store, old, () => current.rebuild({ fromCatalog: old.catalog }))) return;
    const observe = async e => ({
      changed: await pages(e, 'at', 7n),
      sibling: await pages(e, 'amount', 7n),
      siblingString: await pages(e, 'amount', '7'),
    });
    const first = await observe(current);
    const live = engineFor(await reopen(), catalog);
    const second = await observe(live);
    const expected = () => ({
      changed: expectedPage('at'), sibling: expectedPage('amount'), siblingString: expectedPage('amount'),
    });
    await compare(t, live, [first, second], [expected(), expected()]);
  });
}

const job = state => put('Job', 'j', { state });
const states = ['ready', 'active', 'done'];
const stateMachine = mode => prepareCatalog({
  name: 'dispatch', version: '1',
  models: { Job: {
    schema: schema('state'),
    stateHistory: { mode, states, initial: ['ready'], allow: { ready: ['active'], active: ['done'], done: [] } },
  } },
});

// Replay the authored event rows in chronological order, independent of both
// the stored status and the AVL validation monoid. Event IDs sort backwards.
async function history(e, mode) {
  return e.read(async tx => {
    const current = await tx.get(sourceKey(tenant, 'j'));
    const events = (await tx.scan({ prefix: sourcePrefix(tenant) }))
      .map(row => row.value)
      .filter(row => row.data.targetId === 'j')
      .sort((a, b) => Number(a.data.at) - Number(b.data.at));
    const replay = events.map(row => mode === 'single' ? row.data.state : row.model.slice('Job_'.length));
    const { last, size, valid } = await readStateHistory(tx, e.catalog, tenant, 'Job', 'j');
    return { replay, current: current.data.state, last, size, valid };
  });
}

const expectedHistory = replay => ({
  replay, current: replay.at(-1), last: replay.at(-1), size: replay.length, valid: true,
});

for (const mode of ['single', 'per-state']) {
  const event = (state, at, id) => put(mode === 'single' ? 'JobStateEvent' : 'Job_' + state, id, {
    targetId: 'j', at: String(at), ...(mode === 'single' ? { state } : {}),
  });
  const ready = event('ready', 1, 'z');
  const active = event('active', 2, 'y');
  const done = event('done', 3, 'x');
  for (const paired of [true, false]) {
    contract('history / ' + mode + (paired ? ' paired' : ' event alone'), async (t, store, reopen) => {
      const catalog = stateMachine(mode);
      const e = engineFor(store, catalog);
      await e.mutate([job('ready'), ready]);
      assert.deepEqual(await history(e, mode), expectedHistory(['ready']));
      const before = await snapshot(store);
      let expected = ['ready', 'active'];
      try {
        await e.mutate(paired ? [active, job('active')] : [active]);
      } catch (err) {
        if (paired || !['INVALID_TRANSITION', 'CORRUPT_STATE', 'VALIDATION_FAILED'].includes(err.code)) throw err;
        assert.deepEqual(await snapshot(store), before);
        expected = ['ready'];
        t.diagnostic('Event-only transaction rejected atomically: ' + err.code);
      }
      const live = engineFor(await reopen(), catalog);
      await compare(t, live, await history(live, mode), expectedHistory(expected));
    });
  }

  for (const edit of [true, false]) {
    contract('history / ' + mode + (edit ? ' terminal edit' : ' terminal deletion'), async (t, store, reopen) => {
      const catalog = stateMachine(mode);
      const e = engineFor(store, catalog);
      await e.mutate([job('done'), done, ready, active]);
      assert.deepEqual(await history(e, mode), expectedHistory(states));
      const before = await snapshot(store);
      const change = edit ? event('done', 4, 'x') : { type: 'delete', id: 'x' };
      await assert.rejects(e.mutate([change]), { code: 'INVALID_TRANSITION' });
      const reopened = await reopen();
      assert.deepEqual(await snapshot(reopened), before);
      assert.deepEqual(await history(engineFor(reopened, catalog), mode), expectedHistory(states));
    });
  }
}

for (const parallel of [false, true]) {
  contract('challenges / ' + (parallel ? 'three simultaneous starts' : 'serial capacity and expiry'), async (t, store) => {
    let now = 1000;
    const clock = () => now;
    const identity = createIdentity({
      engine: engineFor(store, entries()), clock, getRestoreFence: () => 'test',
      keyring: createKeyring({ activeKey: 'local', keys: { local: randomBytes(32) } }),
      passwordPolicy: { N: 1024, maxN: 1024 },
    });
    const actor = 'user';
    const principal = (id, kind, parents) => ({
      id, kind, parents, active: true, grants: { admin: kind === 'user', resources: {} },
    });
    await identity.initialize({
      policy: { tenant, principals: [principal(tenant, 'tenant', []), principal(actor, 'user', [tenant])] },
      credentials: [{ actor, password: randomBytes(24).toString('hex') }],
    });
    const channel = createAuthChannel({
      store, tenant, identity, clock, challengeTtlMs: 50, maxPendingChallenges: 1,
      externalVerifierKey: randomBytes(32),
    });
    await channel.registerIdentity({ actor, kind: 'email', identifier: 'user@example.test', trustedBootstrap: true });
    const credentialId = 'test-passkey';
    await channel.attachPasskey({ actor, credentialId });
    const begin = () => channel.beginPasskeyLogin({ credentialId });
    const start = Promise.withResolvers();
    const calls = Array.from({ length: parallel ? 3 : 1 }, () => start.promise.then(begin));
    start.resolve();
    const results = await Promise.allSettled(calls);
    const admitted = results.filter(r => r.status === 'fulfilled').length;
    const refused = results.filter(r => r.status === 'rejected').map(r => r.reason.code);
    const pending = channel.pendingChallenges();
    await assert.rejects(begin(), { code: 'WORK_LIMIT' });
    now += 51;
    assert.equal(channel.pendingChallenges(), 0);
    await begin();
    assert.equal(channel.pendingChallenges(), 1);
    assert.deepEqual({ admitted, pending, refused }, {
      admitted: 1, pending: 1, refused: parallel ? ['WORK_LIMIT', 'WORK_LIMIT'] : [],
    });
  }, { durableOnly: true });
}

// Shared projections have no single tenant at deeper levels. The middle
// worker was dispatched before a third level was installed.
const threeLevels = () => prepareCatalog(entries().definition, {
  derivedIndexes: [projection('parent'), projection('child', 'parent'), projection('tail', 'child')],
});

contract('recursive recovery / outstanding intermediate work survives graph extension', async (t, store, reopen) => {
  const old = engineFor(store, graphCatalog());
  await old.mutate([entry('a', 1, 11), entry('b', 2, -6)]);
  await old.derived.reconcileBatch('parent');
  const candidates = await old.derived.discoverDirty('child');
  assert.equal(candidates.length, 1);
  const updated = engineFor(store, threeLevels());
  await updated.install();
  const before = await snapshot(store);
  try {
    await old.derived.reconcileBatch('child', { candidates });
  } catch (error) {
    assert.equal(error.code, 'CATALOG_MISMATCH');
    assert.deepEqual(await snapshot(store), before);
  }
  const current = engineFor(await reopen(), updated.catalog);
  await drain(current);
  for (const id of ['parent', 'child', 'tail']) {
    assert.equal(await total(current, id), 5n, id);
    assert.equal(await pending(current, id), 0);
  }
});

contract('recursive recovery / compatible tenants at different rollout points', async (t, store, reopen) => {
  const old = parentCatalog();
  const a = engineFor(store, old);
  const b = createEngine({ store, tenant: 'b', catalog: old });
  await a.mutate([entry('a', 1, 11)]);
  const other = entry('a', 1, -6);
  other.record.tenant = 'b';
  await b.mutate([other]);
  const next = engineFor(store, graphCatalog());
  await next.install();
  const current = engineFor(await reopen(), next.catalog);
  await drain(current);
  assert.equal(await total(current, 'parent'), 5n);
  assert.equal(await total(current, 'child'), 5n);
});

contract('upgrade / validator and root limits roll back activation', async (t, store, reopen) => {
  const old = engineFor(store, entries());
  await old.mutate([entry('a', 1, 4), entry('b', 2, -6)]);
  const catalog = entries({ projections: ['parent', 'strict'], positive: true });
  const before = await snapshot(store);
  await assert.rejects(engineFor(store, catalog).install(), { code: 'VALIDATION_FAILED' });
  assert.deepEqual(await snapshot(store), before);
  const limited = createEngine({ store, catalog, tenant, limits: { maxCandidateKeys: 1 } });
  await assert.rejects(limited.install(), { code: 'WORK_LIMIT' });
  assert.deepEqual(await snapshot(await reopen()), before);
});

contract('upgrade / new contributor changes an existing projection', async (t, store, reopen) => {
  const definition = structuredClone(entries().definition);
  const model = definition.models.Entry;
  definition.models.Adjustment = { schema: structuredClone(model.schema) };
  const options = { derivedIndexes: [projection('parent'), projection('strict')] };
  const old = engineFor(store, prepareCatalog(definition, options));
  const other = entry('b', 1, -6);
  other.record.model = 'Adjustment';
  await old.mutate([entry('a', 1, 11), other]);
  await drain(old);
  assert.equal(await total(old, 'strict'), 11n);
  definition.models.Adjustment.memberships = structuredClone(model.memberships);
  const updated = engineFor(store, prepareCatalog(definition, options));
  await updated.rebuild({ fromCatalog: old.catalog });
  assert.equal(await total(updated, 'strict'), 5n);
  const current = engineFor(await reopen(), updated.catalog);
  await drain(current);
  assert.equal(await total(current, 'parent'), 5n);
});

contract('recursive recovery / candidates cannot be reassigned or applied twice', async (t, store) => {
  const current = engineFor(store, graphCatalog());
  await current.mutate([entry('a', 1, 9)]);
  const candidates = await current.derived.discoverDirty('parent');
  const before = await snapshot(store);
  await assert.rejects(current.derived.reconcileBatch('child', { candidates }), { code: 'INVALID_DERIVED' });
  await assert.rejects(current.derived.reconcileBatch('parent', { candidates: [...candidates, ...candidates] }), { code: 'INVALID_DERIVED' });
  assert.deepEqual(await snapshot(store), before);
  await drain(current);
  assert.equal(await total(current, 'child'), 9n);
});

if (clusterFile) for (const takeover of ['graph activation', 'concurrent source change']) {
  test('foundationdb | protected repair conflicts with ' + takeover, { timeout: 15000 }, async t => {
    const store = await openers.foundationdb('projection-' + randomBytes(16).toString('hex'));
    t.after(() => store.close());
    const original = engineFor(store, graphCatalog());
    await original.mutate([entry('a', 1, 5)]);
    const upgrade = takeover === 'graph activation';
    if (upgrade) await original.derived.reconcileBatch('parent');
    const current = upgrade ? engineFor(store, threeLevels()) : original;
    // The second commit lands after the worker has read and staged all of
    // its changes, and before FoundationDB sees the worker's commit.
    const staged = Promise.withResolvers();
    const competing = staged.promise.then(() => upgrade ? current.install() : current.mutate([entry('a', 1, 9)]));
    const racing = engineFor({
      ...store,
      transact: run => store.transact(run, {
        beforeCommit: () => { staged.resolve(); return competing; },
      }),
    }, original.catalog);
    const id = upgrade ? 'child' : 'parent';
    await assert.rejects(racing.derived.reconcileBatch(id), { code: 'STORAGE_CONFLICT' });
    assert.equal(await pending(current, id), 1);
    await drain(current);
    assert.equal(await total(current, upgrade ? 'tail' : 'child'), upgrade ? 5n : 9n);
  });
}

contract('audit / detect wrong strict summary despite intact original rows', async (t, store) => {
  const e = engineFor(store, entries({ projections: ['strict'] }));
  await e.mutate([entry('x', 1, 9)]);
  await e.check();
  const { derivedCatalog, specs } = e.derived;
  const key = rootKey(derivedCatalog, { tenant, view: specs.strict.view, partition: [] });
  await store.transact(async tx => {
    const header = await tx.get(key);
    header.aggregates.total = 99n;
    await tx.set(key, header);
  });
  await assert.rejects(e.check(), { code: 'INTEGRITY' });
});

contract('audit / replay a drained shared chain and detect missing contribution', async (t, store, reopen) => {
  const graph = threeLevels();
  const a = engineFor(store, graph);
  const b = createEngine({ store, catalog: graph, tenant: 'b' });
  const other = entry('a', 1, -6);
  other.record.tenant = 'b';
  await a.mutate([entry('a', 1, 11)]);
  await b.mutate([other]);
  const options = { projectionTenants: [tenant, 'b'] };
  await a.check(); // ordinary tenant checks allow pending work
  await assert.rejects(a.check(options), { code: 'PENDING_WORK' });
  await drain(a);
  const current = engineFor(await reopen(), graph);
  const report = await current.check(options);
  assert.deepEqual(report.projections, { tenants: 2, trees: 3, occurrences: 4 });
  assert.equal(await total(current, 'tail'), 5n);
  await assert.rejects(current.check({ projectionTenants: [tenant] }), { code: 'INTEGRITY' });
  await current.store.transact(async tx => {
    const [row] = await tx.scan({ prefix: 'derived/v1/' + graph.storageId + '/contrib/child/' });
    await tx.delete(row.key);
  });
  await assert.rejects(current.check(options), { code: 'INTEGRITY' });
});

contract('audit / embedded path words do not turn ordinary nodes into packed containers', async (t, store) => {
  const e = engineFor(store, entries());
  await e.mutate([entry('item/pack/key', 1, 9)]);
  assert.equal((await e.check()).occurrences, 1);
});

contract('audit / global partitions move, disappear and reappear across partial drains', async (t, store, reopen) => {
  const parent = projection('byAmount');
  parent.partitionFields = ['bucket'];
  parent.roles.bucket = 'integer';
  parent.projection.partition = [{ aggregate: 'total' }];
  const catalog = prepareCatalog(entries().definition, {
    derivedIndexes: [projection('tail', 'middle'), projection('middle', 'byAmount'), parent],
  });
  const e = engineFor(store, catalog);
  await e.mutate([entry('a', 1, 5), entry('b', 2, 5), entry('c', 3, 4)]);
  await drain(e);
  const audit = { projectionTenants: [tenant] };
  assert.equal((await e.check(audit)).projections.trees, 4);
  await e.mutate([entry('a', 1, -1), entry('b', 2, -1)]);
  await e.derived.reconcileBatch('byAmount', { limit: 1 });
  await e.mutate([entry('c', 3, 5)]);
  const live = engineFor(await reopen(), catalog);
  await drain(live);
  assert.equal(await total(live, 'tail'), 3n);
  assert.equal((await live.derived.readSummary('byAmount', [4n])).size, 0);
  assert.equal((await live.derived.readSummary('byAmount', ['-1'])).size, 2);
  assert.deepEqual((await live.check(audit)).projections, { tenants: 1, trees: 4, occurrences: 6 });
});

test('audit / source resource may have the same structural signature as a derived tree', async () => {
  const def = structuredClone(entries().definition);
  def.models.Derived_strict = {
    schema: schema('value'),
    indexes: [{
      version: '1', partitionFields: [], orderFields: ['value'], roles: { value: 'integer' },
      inputs: { x: 'integer' }, aggregates: { total: { monoid: 'sum', input: 'x' } },
    }],
    memberships: [{
      slot: 'input', index: ['Derived_strict', [], ['value']], onMissing: 'reject',
      partition: [], order: [{ field: 'value' }], inputs: { x: { field: 'value' } },
    }],
  };
  const catalog = prepareCatalog(def, { derivedIndexes: [projection('strict')] });
  const e = engineFor(createMemoryStore(), catalog);
  await e.mutate([put('Derived_strict', 'other', { value: '17' }), entry('a', 1, 9)]);
  assert.equal(await total(e, 'strict'), 9n);
  await e.check();
});

// An observer may outlive the writer, miss commit notifications and keep its
// local cache after a different worker drains the durable markers.
contract('estimates / uncertainty crosses unprocessed ancestors and clears after remote repair', async (t, store) => {
  const catalog = threeLevels();
  const writer = engineFor(store, catalog), observer = engineFor(store, catalog);
  const read = () => observer.derived.readEstimate('tail');
  await writer.install();
  assert.equal((await read()).uncertain, false);
  await writer.mutate([entry('x', 1, 11), entry('y', 2, -6)]);
  for (const id of ['parent', 'child', 'tail']) {
    const before = await read();
    assert.equal(before.uncertain, true, 'outstanding work at ' + id);
    if (id !== 'tail') assert.equal(before.bounds.size.upper, null);
    await writer.derived.reconcileBatch(id);
  }
  const fresh = await read();
  assert.equal(fresh.uncertain, false);
  assert.equal(fresh.persisted.aggregates.total, 5n);
  assert.equal(fresh.estimated.aggregates.total, 5n);
  assert.equal(fresh.pendingCount, 0);
});

contract('estimates / refresh after a different worker absorbed local writes', async (t, store) => {
  const catalog = parentCatalog();
  const writer = engineFor(store, catalog), worker = engineFor(store, catalog);
  await writer.mutate([entry('x', 1, 5)]);
  await drain(worker);
  await worker.mutate([entry('x', 1, 12)]);
  await drain(worker);
  const fresh = await writer.derived.readEstimate('parent');
  assert.equal(fresh.persisted.aggregates.total, 12n);
  assert.equal(fresh.estimated.aggregates.total, 12n);
  assert.equal(fresh.pendingCount, 0);
  assert.equal(fresh.uncertain, false);
  assert.equal(writer.derived.estimate('parent').estimated.aggregates.total, 12n);
});

contract('estimates / canonical integer partition shares one observation', async (t, store) => {
  const byGroup = projection('groups');
  byGroup.partitionFields = ['group'];
  byGroup.roles.group = 'integer';
  byGroup.projection.partition = [{ partition: 0 }];
  const catalog = prepareCatalog(entries().definition, { derivedIndexes: [byGroup] });
  const e = engineFor(store, catalog);
  await e.mutate([entry('x', 7, 5)]);
  assert.equal(e.derived.estimate('groups', ['7']).estimated.aggregates.total, 5n);
  assert.deepEqual(e.derived.estimate('groups', ['7']), e.derived.estimate('groups', [7n]));
  await drain(e);
  await e.derived.readEstimate('groups', ['7']);
  assert.equal(e.derived.estimatorStats('groups').trackedPartitions, 1);
});

contract('estimates / delayed refresh cannot erase a new local observation', async (t, store) => {
  const catalog = parentCatalog();
  const staged = Promise.withResolvers(), resume = Promise.withResolvers();
  let pause = false;
  const e = engineFor({
    ...store,
    async read(fn) {
      const result = await store.read(fn);
      if (pause) {
        pause = false;
        staged.resolve();
        await resume.promise;
      }
      return result;
    },
  }, catalog);
  await e.install();
  await e.derived.readEstimate('parent');
  pause = true;
  const refresh = e.derived.readEstimate('parent');
  await staged.promise;
  try { await e.mutate([entry('x', 1, 7)]); } finally { resume.resolve(); }
  assert.equal((await refresh).uncertain, true);
  assert.equal(e.derived.estimate('parent').estimated.aggregates.total, 7n);
});

contract('estimates / overflow clears after incremental drain', async (t, store) => {
  const catalog = parentCatalog();
  const derived = createDerivedRuntime({ store, catalog, maxPendingPerPartition: 1 });
  const e = createEngine({ store, catalog, tenant, derived });
  await e.mutate([entry('a', 1, 7), entry('b', 2, -3), entry('c', 3, 8)]);
  assert.equal(derived.estimate('parent').overflowCount, 2);
  await drain(e);
  const after = derived.estimate('parent');
  assert.equal(after.estimated.aggregates.total, 12n);
  assert.equal(after.pendingCount, 0);
  assert.equal(after.uncertain, false);
});

contract('estimates / postcommit probe failure never strands in-flight entries', async (t, store) => {
  let interrupt = false;
  const wrapped = {
    ...store,
    read(fn) {
      if (interrupt) {
        interrupt = false;
        throw Object.assign(Error('injected after repair commit'), { code: 'PROBE' });
      }
      return store.read(fn);
    },
  };
  const e = engineFor(wrapped, parentCatalog());
  await e.mutate([entry('a', 1, 7)]);
  const candidates = await e.derived.discoverDirty('parent');
  interrupt = true;
  await assert.rejects(e.derived.reconcileBatch('parent', { candidates }), { code: 'PROBE' });
  assert.equal(await total(e, 'parent'), 7n);
  assert.equal(await pending(e, 'parent'), 0);
  assert.equal(e.derived.estimate('parent').processingCount, 0);
  await e.mutate([entry('a', 1, 11)]);
  await drain(e);
  assert.equal(await total(e, 'parent'), 11n);
});

test('estimates / a removed minimum cannot be inferred from the previous minimum', async () => {
  const min = projection('minimum');
  min.aggregates = { least: { monoid: 'min', input: 'x' } };
  const catalog = prepareCatalog(entries().definition, { derivedIndexes: [min] });
  const e = engineFor(createMemoryStore(), catalog);
  await e.mutate([entry('x', 1, 5), entry('y', 2, 9)]);
  await drain(e);
  await e.mutate([entry('x', 1, 15)]);
  const snap = e.derived.estimate('minimum');
  assert.ok(snap.uncertain || snap.estimated.aggregates.least === 9n);
  await drain(e);
  assert.equal(e.derived.estimate('minimum').estimated.aggregates.least, 9n);
  assert.equal(e.derived.estimate('minimum').uncertain, false);
});

contract('tenant safety / one runtime serves two private strict roots', async (t, store) => {
  const catalog = entries({ projections: ['strict'] });
  const derived = createDerivedRuntime({ store, catalog, tenant });
  const a = createEngine({ store, catalog, tenant, derived });
  const b = createEngine({ store, catalog, tenant: 'b', derived });
  const other = entry('a', 1, 13);
  other.record.tenant = 'b';
  await a.mutate([entry('a', 1, 7)]);
  await b.mutate([other]);
  for (const [e, amount] of [[a, 7n], [b, 13n]]) {
    assert.equal(await total(e, 'strict'), amount);
    assert.equal((await e.derived.readRange('strict')).total, amount);
    assert.deepEqual((await e.derived.selectRank('strict')).order, [amount]);
    const foreign = e === a ? 'b' : tenant;
    await assert.rejects(async () => e.derived.readSummary('strict', [], { tenant: foreign }), { code: 'INVALID_SCOPE' });
    const window = await e.derived.readWindow('strict', [], { limits });
    assert.deepEqual(window.occurrences.map(o => o.order), [[amount]]);
    await e.check();
  }
  assert.deepEqual((await a.check({ projectionTenants: [tenant, 'b'] })).projections,
    { tenants: 2, trees: 2, occurrences: 2 });
});

contract('tenant safety / raw writer cannot silently reintroduce a retired generation', async (t, store) => {
  const catalog = entries();
  const e = engineFor(store, catalog);
  await e.mutate([entry('a', 1, 7)]);
  await e.rebuild();
  const before = await snapshot(store);
  await assert.rejects(mutate(store, catalog, tenant, [entry('b', 2, 5)]), { code: 'INVALID_MUTATION' });
  assert.deepEqual(await snapshot(store), before);
  await e.mutate([entry('b', 2, 5)]);
  assert.equal((await e.check()).occurrences, 2);
});

test('tenant safety / a private strict projection cannot silently inherit shared input', () => {
  const shared = { ...projection('strict'), id: 'shared', shared: true };
  const local = projection('strict', 'shared');
  assert.throws(() => prepareCatalog(entries().definition, { derivedIndexes: [shared, local] }),
    { code: 'INVALID_DERIVED' });
  assert.doesNotThrow(() => prepareCatalog(entries().definition,
    { derivedIndexes: [shared, { ...local, shared: true }] }));
});

test('tenant safety / catalog writers cannot redirect durable markers into a private namespace', () => {
  const store = createMemoryStore(), catalog = parentCatalog();
  assert.throws(() => {
    const derived = createDerivedRuntime({ store, catalog, namespace: 'different' });
    createEngine({ store, catalog, tenant, derived });
  }, { code: 'INVALID_DERIVED' });
});

test('tenant safety / complete derived summary uses one root lookup', async () => {
  const store = createMemoryStore(), catalog = parentCatalog();
  let keys;
  const reader = engineFor({
    ...store,
    read: fn => store.read(tx => fn({
      ...tx, get: key => { keys.push(key); return tx.get(key); },
    })),
  }, catalog);
  const writer = engineFor(store, catalog);
  await writer.mutate([entry('x', 1, 13)]);
  await drain(writer);
  keys = [];
  assert.equal(await total(reader, 'parent'), 13n);
  assert.equal(keys.length, 1);
});

test('tenant safety / declared graph rejects a partial runtime and unrelated storage', () => {
  const store = createMemoryStore();
  const catalog = graphCatalog();
  assert.throws(() => createDerivedRuntime({ catalog, store, definitions: [projection('parent')] }),
    { code: 'INVALID_DERIVED' });
  const other = createDerivedRuntime({ store: createMemoryStore(), catalog });
  assert.throws(() => createEngine({ store, catalog, tenant, derived: other }), { code: 'INVALID_ENGINE' });
  const empty = { recordSourceTransitions: () => [] };
  assert.throws(() => createEngine({ store, catalog, tenant, derived: empty }), { code: 'INVALID_ENGINE' });
});

contract('tenant safety / raw reads must resolve the physical owner of the tree', async (t, store) => {
  const catalog = entries({ projections: ['strict', 'parent'] });
  const raw = createDerivedRuntime({ store, catalog });
  const e = createEngine({ store, catalog, tenant, derived: raw });
  await e.mutate([entry('a', 1, 13)]);
  await drain(e);
  const scoped = { tenant };
  assert.equal((await raw.readSummary('strict', [], scoped)).aggregates.total, 13n);
  assert.equal((await raw.readRange('strict', [], {}, scoped)).total, 13n);
  assert.deepEqual((await raw.selectRank('strict', [], 0, scoped)).order, [13n]);
  assert.equal((await raw.readWindow('strict', [], { limits }, scoped)).occurrences.length, 1);
  assert.equal((await raw.readSummary('parent')).aggregates.total, 13n);
  for (const read of [
    () => raw.readSummary('strict'),
    () => raw.readRange('strict'),
    () => raw.selectRank('strict'),
    () => raw.readWindow('strict', [], { limits }),
    () => raw.readSummary('parent', [], scoped),
    () => e.derived.readSummary('parent', [], scoped),
  ]) await assert.rejects(read, { code: 'INVALID_SCOPE' });
  assert.equal(await total(e, 'strict'), 13n);
});

contract('potential ranges / absent outputs at a boundary still close a cycle in either command order', async (t, store, reopen) => {
  const calculations = causalCalculations();
  const { resolve, evaluate } = calculations.derive;
  let evaluations = 0;
  calculations.derive.evaluate = args => { evaluations++; return evaluate(args); };
  calculations.derive.resolve = async args => {
    const shape = await resolve(args), { data } = args.record;
    if (data.range !== undefined) shape.reads = [{
      slot: 'range', kind: 'range', index: causalIndex, aggregate: 'total',
      partition: [data.sources[0]], lower: { value: [0n] }, upper: { value: [1n], inclusive: data.range },
    }];
    return shape;
  };
  const catalog = prepareCatalog(causalDefinition, { calculations });
  const open = store => createEngine({ store, catalog, tenant: 't' });
  const a = (inclusive, enabled = false) => causalAnchor('A', ['B'], '2', { range: inclusive, enabled });
  const b = (at, enabled = false) => causalAnchor('B', ['A'], '3', { range: true, at, enabled });
  const puts = (...records) => records.map(record => ({ type: 'put', record }));
  let e = open(store);
  async function cycle(...records) {
    const before = await snapshot(store);
    evaluations = 0;
    await assert.rejects(e.mutate(puts(...records)), { code: 'CALCULATION_CYCLE' });
    assert.equal(evaluations, 0);
    assert.deepEqual(await snapshot(store), before);
  }
  await cycle(a(true), b('1'));
  await cycle(b('1'), a(true));
  await e.mutate(puts(a(false), b('1')));
  await e.check();
  store = await reopen();
  e = open(store);
  await cycle(a(true));
  await cycle(a(true), causalAnchor('B', [causalOutput('A')], '3', { enabled: false }));
  // Moving B outside A's range creates a safe chain. A consumes only the
  // independent input of 5. B consumes A's 10 at its inclusive upper bound.
  const base = causalRecord('base', 'fact', { amount: '5', at: '0', group: 'B' });
  await e.mutate(puts(b('2', true), a(true, true), base));
  const result = id => store.read(async tx => (await tx.get(sourceKey('t', causalOutput(id)))).data.amount);
  assert.deepEqual(await Promise.all(['A', 'B'].map(result)), ['10', '30']);
  await cycle(b('1', true));
  await e.check();
});

contract('subscriptions / separate tree size and an aggregate named size through a packed source', async (t, store, reopen) => {
  const definition = structuredClone(entries({ packed: true }).definition);
  const order = definition.models.Entry.indexes[0].orderings[0];
  order.aggregates.size = { monoid: 'sum', input: 'x' };
  const rows = { summary: 'size' }, amounts = { aggregate: 'size' };
  const single = (id, selector) => ({
    ...projection(id), projection: { partition: [], order: [selector], inputs: { x: selector } },
  });
  const both = {
    ...projection('both'),
    inputs: { n: 'integer', x: 'integer' },
    aggregates: { n: { monoid: 'sum', input: 'n' }, total: { monoid: 'sum', input: 'x' } },
    projection: { partition: [], order: [amounts], inputs: { n: rows, x: amounts } },
  };
  const catalog = prepareCatalog(definition, { derivedIndexes: [
    single('rows', rows), single('amounts', amounts), both, projection('child', 'both'),
  ] });
  let e = engineFor(store, catalog);
  const counts = () => Promise.all(['rows', 'amounts', 'both', 'child'].map(id => pending(e, id)));
  await e.mutate([entry('a', 1, 7)]);
  assert.deepEqual(await counts(), [1, 1, 1, 0]);
  await drain(e);
  await e.mutate([entry('a', 1, 9)]);
  assert.deepEqual(await counts(), [0, 1, 1, 0]);
  await drain(e);
  assert.equal(await total(e, 'child'), 9n);
  await e.mutate([entry('b', 1, 0)]);
  assert.deepEqual(await counts(), [1, 0, 1, 0]);
  e = engineFor(await reopen(), catalog);
  await drain(e);
  const result = await e.derived.readSummary('both');
  assert.equal(result.aggregates.n, 2n);
  assert.equal(result.aggregates.total, 9n);
  assert.equal(await total(e, 'rows'), 2n);
  assert.equal(await total(e, 'amounts'), 9n);
  assert.equal(await total(e, 'child'), 9n);
  assert.deepEqual(await counts(), [0, 0, 0, 0]);
  await e.check({ projectionTenants: [tenant] });
});

test('projection compiler / engines reuse immutable definitions and keep all working state independent', async () => {
  const catalog = graphCatalog(), store = createMemoryStore();
  const a = engineFor(store, catalog), b = engineFor(store, catalog);
  assert.equal(a.derived.derivedCatalog === b.derived.derivedCatalog, true);
  assert.equal(a.derived.specs === b.derived.specs, true);
  assert.equal(a.derived.topoOrder === b.derived.topoOrder, true);
  assert.ok(Object.isFrozen(a.derived.specs.parent));
  assert.notEqual(a.derived, b.derived);
  await a.mutate([entry('x', 2, 17)]);
  assert.equal(a.derived.estimate('parent').bufferedCount, 1);
  assert.equal(b.derived.estimate('parent').bufferedCount, 0);
  await drain(b);
  assert.equal(await total(a, 'child'), 17n);
  assert.equal(a.derived.estimate('parent').bufferedCount, 1);
  await a.derived.readEstimate('parent');
  assert.equal(a.derived.estimate('parent').bufferedCount, 0);
});

for (const [reason, change] of Object.entries({
  'unknown index': p => { p.source.index = ['Entry', ['group'], ['missing']]; },
  'unknown field': p => { p.projection.inputs.x = { aggregate: 'missing' }; },
  'bad partition selector': p => { p.projection.inputs.x = { partition: 1 }; },
  'missing required input': p => { p.projection.inputs = {}; },
  'extra input': p => { p.projection.inputs.y = { aggregate: 'total' }; },
  'wrong order arity': p => { p.projection.order.push({ aggregate: 'total' }); },
  'wrong partition arity': p => { p.projection.partition.push({ tenant: true }); },
  'undeclared subscription': p => { p.subscribeFields = ['size']; },
  'invalid shared flag': p => { p.shared = 'false'; },
  'invalid declared constant': p => { p.projection.inputs.x = { constant: 'abc' }; },
})) test('projection compiler / reject ' + reason + ' before opening any store', () => {
  const p = projection('pending');
  change(p);
  assert.throws(() => prepareCatalog(entries().definition, { derivedIndexes: [p] }), { code: 'INVALID_DERIVED' });
});

function modalProjection(id, direct) {
  const p = projection(id);
  p.aggregates = { popular: { monoid: 'mode', input: 'x' } };
  if (!direct) p.projection.order = [{ partition: 0 }];
  return p;
}

test('projection compiler / exact mode rejects ordering by a different selector', () => {
  const bad = modalProjection('strict', false);
  assert.throws(() => prepareCatalog(entries().definition, { derivedIndexes: [bad] }), { code: 'INVALID_DERIVED' });
});

test('projection compiler / exact mode requires a common comparison domain', () => {
  const p = modalProjection('strict', true);
  p.roles.value = 'string';
  assert.throws(() => prepareCatalog(entries().definition, { derivedIndexes: [p] }), { code: 'INVALID_DERIVED' });
});

contract('ordered mode / string mode counts all source groups by tenant', async (t, store) => {
  const p = projection('popular');
  p.roles.value = p.inputs.x = 'string';
  p.aggregates = { popular: { monoid: 'stringMode', input: 'x' } };
  p.projection = { order: [{ tenant: true }], inputs: { x: { tenant: true } } };
  const e = engineFor(store, prepareCatalog(entries().definition, { derivedIndexes: [p] }));
  await e.mutate([entry('a', 1, 3), entry('b', 2, 1)]);
  await drain(e);
  const { popular } = (await e.derived.readSummary('popular')).aggregates;
  assert.deepEqual([popular.modeValue, popular.modeFreq], [tenant, 2n]);
  await e.check({ projectionTenants: [tenant] });
});

contract('ordered mode / strict and eventual summaries count separated duplicates after reordering', async (t, store) => {
  const catalog = prepareCatalog(entries().definition, {
    derivedIndexes: [modalProjection('strict', true), modalProjection('popular', true)],
  });
  const e = engineFor(store, catalog);
  await e.mutate([entry('a', 1, 3), entry('b', 2, 1), entry('c', 3, 3)]);
  await drain(e);
  for (const id of ['strict', 'popular']) {
    const { popular } = (await e.derived.readSummary(id)).aggregates;
    assert.deepEqual([popular.modeValue, popular.modeFreq], [3n, 2n]);
    const cut = (await e.derived.readRange(id, [], { lower: { value: [3n] } })).popular;
    assert.deepEqual([cut.modeValue, cut.modeFreq], [3n, 2n]);
  }
  await e.check({ projectionTenants: [tenant] });
});

contract('ordered mode / dynamic projection cannot publish a longest streak as the mode', async (t, store) => {
  const p = modalProjection('strict', false);
  delete p.projection;
  p.project = ({ partition, aggregates }) => ({
    order: [partition[0]], inputs: { x: aggregates.total },
  });
  const e = engineFor(store, prepareCatalog(entries().definition, { derivedIndexes: [p] }));
  await e.mutate([entry('control', 5, 5)]);
  const before = await snapshot(store);
  await assert.rejects(e.mutate([entry('a', 1, 3), entry('b', 2, 1), entry('c', 3, 3)]), { code: 'INVALID_DERIVED' });
  assert.deepEqual(await snapshot(store), before);
  await e.check();
});

contract('repair limits / lookahead never enters a one-marker commit', async (t, store) => {
  const e = engineFor(store, parentCatalog());
  await e.mutate([entry('a', 1, 7), entry('b', 2, 1), entry('c', 3, 5)]);
  for (const left of [2, 1, 0]) {
    const res = await e.derived.reconcileStep({ policies: { parent: { maxBatch: 1 } } });
    assert.equal(res.processed, 1);
    assert.equal(res.remaining, left > 0);
    assert.equal(await pending(e, 'parent'), left);
  }
  assert.equal(await total(e, 'parent'), 13n);
  await e.check({ projectionTenants: [tenant] });
});

contract('repair limits / policy cannot replace observed facts or expand a custom batch', async (t, store) => {
  const e = engineFor(store, parentCatalog());
  await e.mutate([entry('a', 1, 7), entry('b', 2, 1), entry('c', 3, 5)]);
  const controller = {
    observeSystem() {}, recordBatch() {}, state() {},
    selectNext([observation]) {
      assert.equal(observation.id, 'parent');
      assert.equal(observation.pending, 2);
      assert.ok(observation.oldestPendingAt > 0);
      return [{ id: 'parent', batchSize: 90 }];
    },
  };
  const res = await e.derived.reconcileStep({
    policies: { parent: { maxBatch: 1, id: 'other', pending: 0, oldestPendingAt: 0 } },
    controller,
  });
  assert.equal(res.processed, 1);
  const candidates = await e.derived.discoverDirty('parent');
  assert.equal((await e.derived.reconcileBatch('parent', { candidates, limit: 1 })).processed, 1);
  assert.equal(await pending(e, 'parent'), 1);
  await drain(e);
  await e.check({ projectionTenants: [tenant] });
});

test('sparse repair / a projection ID cannot occupy another ready-key prefix', () => {
  const defs = [projection('global'), projection('global/0000')];
  assert.throws(() => prepareCatalog(entries().definition, { derivedIndexes: defs }), { code: 'INVALID_DERIVED' });
});

test('sparse repair / inherited object properties do not count as estimators', async () => {
  const e = engineFor(createMemoryStore(), entries({ projections: ['constructor'] }));
  await e.mutate([entry('item', 1, 8)]);
  const step = await e.derived.reconcileStep();
  assert.equal(step.processed, 1);
  assert.equal(await total(e, 'constructor'), 8n);
});

contract('sparse repair / empty gaps cost at most two seeks, sparse visits follow occupied shards', async (t, store) => {
  const p = { ...projection('sparse'), shards: 4096 };
  const catalog = prepareCatalog(entries().definition, { derivedIndexes: [p] });
  let scans = 0;
  const e = engineFor({
    ...store,
    read: fn => store.read(tx => fn({ ...tx, scan(options) { scans++; return tx.scan(options); } })),
  }, catalog);
  const probe = async (limit, expected, budget) => {
    scans = 0;
    const rows = await e.derived.discoverDirty('sparse', { limit });
    assert.equal(rows.length, expected);
    assert.ok(scans <= budget, 'logical scans ' + scans + ' exceed ' + budget);
    return rows;
  };
  await probe(1, 0, 2);
  await probe(64, 0, 2);
  await e.mutate([entry('a', 1, 7), entry('b', 2, 1), entry('c', 3, 5)]);
  const all = await probe(64, 3, 8);
  const rotation = new Set();
  for (let i = 0; i < 3; i++) rotation.add((await probe(1, 1, 2))[0].shard);
  assert.deepEqual(rotation, new Set(all.map(row => row.shard)));
  await drain(e);
  await probe(64, 0, 2);
  assert.equal(await total(e, 'sparse'), 13n);
  await e.check({ projectionTenants: [tenant] });
});

for (const change of ['during verification', 'at publication', 'credential retired', 'credential replaced']) {
  contract('passkey completion / ' + change, async (t, store) => {
    let now = 100, finishing = false;
    const actor = 'user', credentialId = 'fixture', session = 'fixture/session';
    const channel = createAuthChannel({
      store: {
        ...store,
        transact(fn, options = {}) {
          return store.transact(fn, {
            ...options,
            async beforeCommit(event) {
              if (finishing && change === 'at publication') now = 150;
              await options.beforeCommit?.(event);
            },
          });
        },
      },
      tenant, clock: () => now, challengeTtlMs: 50,
      identity: {
        tenant,
        async issueSessionInTransaction(tx, id) {
          await tx.set(session, { actor: id });
          return { expiresAt: '1000' };
        },
      },
      passkeyVerifier: async () => {
        if (change === 'during verification') now = 151;
        return true;
      },
    });
    await channel.registerIdentity({ actor, kind: 'email', identifier: 'owner@example.test', trustedBootstrap: true });
    const { id } = await channel.attachPasskey({ actor, credentialId });
    const challenge = await channel.beginPasskeyLogin({ credentialId });
    const db = channel.authEngine;
    if (change.startsWith('credential')) {
      const current = await db.read(tx => tx.get(sourceKey(db.tenant, id)));
      if (change === 'credential retired') {
        current.data.active = false;
        await db.mutate([{ type: 'put', record: current }]);
      } else {
        await db.mutate([{ type: 'delete', id }]);
        await channel.attachPasskey({ actor, credentialId });
      }
    }
    finishing = true;
    await assert.rejects(channel.finishPasskeyLogin(challenge), { code: 'UNAUTHENTICATED' });
    assert.equal(await store.read(tx => tx.get(session)), undefined);
    assert.equal((await channel.loginAnalytics()).total, 0n);
    assert.equal(channel.pendingChallenges(), 0);
    await channel.check();
  });
}

test('auth scope / fixed tenant configurations must agree before serving requests', () => {
  const store = createMemoryStore(), engine = engineFor(store, entries());
  const identity = { tenant, async issueSessionInTransaction() {} };
  assert.throws(() => createAuthChannel({ store, tenant: 'other', identity }), { code: 'INVALID_AUTH' });
  const authChannel = createAuthChannel({ store, tenant: 'other', identity: { ...identity, tenant: 'other' } });
  assert.throws(() => createService({ engine, identity, authChannel, logins: {} }), { code: 'INVALID_SERVICE' });
});

contract('index handles / add a second aggregate over populated dimensions and reopen', async (t, store, reopen) => {
  const previous = entries();
  const e = engineFor(store, previous);
  await e.mutate([entry('a', 1, 5), entry('b', 1, 7), entry('c', 2, 8)]);
  const base = { tenant, index: sourceIndex, partition: [1n] };
  const before = await e.read(tx => tx.get(rootKey(previous, base)));
  const minimum = defineIndex('Entry', {
    version: '1', partitionFields: ['group'], orderFields: ['at'],
    roles: { group: 'integer', at: 'integer' },
    inputs: { x: 'integer' }, aggregates: { total: { monoid: 'min', input: 'x' } },
    memberships: { Entry: [{
      partition: [{ field: 'group' }], order: [{ field: 'at' }],
      inputs: { x: { field: 'amount' } }, onMissing: 'reject',
    }] },
  });
  const definition = structuredClone(previous.definition);
  definition.models.Entry.indexes.push(minimum);
  const catalog = prepareCatalog(definition, { previous });
  const next = engineFor(store, catalog);
  assert.deepEqual(next.planBackfill(previous), { mode: 'paged', indexes: [minimum.index] });
  const result = await next.rebuild({ fromCatalog: previous, batchSize: 2 });
  assert.equal(result.batches, 2);
  const fresh = engineFor(await reopen(), prepareCatalog(JSON.parse(JSON.stringify(definition))));
  assert.deepEqual(await fresh.read(tx => tx.get(rootKey(catalog, base))), before);
  const read = index => fresh.read(tx => treeAggregate(tx, catalog, { ...base, index })).then(row => row.total);
  assert.equal(await read(sourceIndex), 12n);
  assert.equal(await read(minimum.index), 5n);
  await fresh.mutate([entry('a', 1, 9)]);
  assert.equal(await read(sourceIndex), 16n);
  assert.equal(await read(minimum.index), 7n);
  await fresh.check();
});

for (const packed of [false, true]) {
  contract('bulk projection / one header read per physical root and bounded reports, packed=' + packed, async (t, store) => {
    const catalog = entries({ projections: ['parent','strict'], packed });
    const points = [], batches = [], scans = [];
    const e = engineFor({ ...store, transact: (fn, options) => store.transact(tx => fn({
      ...tx,
      get(key) { points.push(key); return tx.get(key); },
      getMany(keys) { batches.push(keys); return tx.getMany(keys); },
      scan(query) { scans.push(query); return tx.scan(query); },
    }), options) }, catalog);
    const rows = Array.from({ length: 16 }, (_, i) => entry('line-' + i, i, i + 1));
    const roots = rows.map((_, i) => physicalRootKey(catalog, { tenant, index: sourceIndex, partition: [BigInt(i)] }));
    const groupRead = part => batches.some(keys => keys.length === rows.length && keys.every(k => k.includes(part)));
    await e.mutate(rows);
    assert.equal(await total(e, 'strict'), sum(rows));
    const readKeys = points.concat(batches.flat());
    for (const key of roots) assert.equal(readKeys.filter(k => k === key).length, 1);
    assert.ok(groupRead('/dirty/pending/parent/'));
    assert.ok(groupRead('/contrib/strict/'));
    batches.length = scans.length = 0;
    const result = await e.derived.reconcileBatch('parent', { limit: rows.length });
    assert.equal(result.processed, rows.length);
    assert.equal(scans.length, 0, 'discovery is outside the write transaction');
    assert.ok(batches.some(keys => keys.length === roots.length && roots.every(k => keys.includes(k))));
    assert.ok(groupRead('/contrib/parent/'));
    assert.equal(await total(e, 'parent'), sum(rows));
    await e.check({ projectionTenants: [tenant] });
  });
}

contract('packed / reverted work preserves both cursor revisions and creates no new debt', async (t, store) => {
  const catalog = entries({ projections: ['parent'], packed: true });
  const e = engineFor(store, catalog);
  const row = entry('line', 1, 7);
  await e.mutate([row]);
  await drain(e);
  const key = physicalRootKey(catalog, { tenant, index: sourceIndex, partition: [1n] });
  const before = await e.read(tx => tx.get(key));
  assert.equal(Object.keys(before).length, 2);
  await e.transact(async tx => {
    const mutation = await createMutation(tx, catalog, tenant);
    await mutation.stage([entry('line', 1, 9)]);
    await mutation.stage([row]);
    await mutation.finish();
  });
  assert.deepEqual(await e.read(tx => tx.get(key)), before);
  assert.equal(await pending(e, 'parent'), 0);
});

contract('bulk projection / drain siblings and roll back acknowledgements on failure', async (t, store) => {
  const catalog = entries({ projections: ['parent', 'child'] });
  const e = engineFor(store, catalog);
  const rows = Array.from({ length: 12 }, (_, i) => entry('line-' + i, i, i + 1));
  await e.mutate(rows);
  const before = await snapshot(store);
  let started = 0, finished = 0;
  const failing = engineFor({ ...store, transact: (fn, options) => store.transact(tx => fn({
    ...tx, async delete(key) {
      if (!key.includes('/dirty/ready/parent/')) return tx.delete(key);
      if (++started === 1) throw Error('acknowledgement failed');
      await new Promise(resolve => setImmediate(resolve));
      await tx.delete(key);
      finished++;
    },
  }), options) }, catalog);
  await assert.rejects(failing.derived.reconcileBatch('parent'), /acknowledgement failed/);
  assert.equal(started, 8);
  assert.equal(finished, started - 1);
  assert.deepEqual(await snapshot(store), before);
  await drain(e);
  assert.equal(await total(e, 'child'), sum(rows));
});

contract('bulk projection / never consume a marker with a substituted partition', async (t, store) => {
  const e = engineFor(store, entries({ projections: ['parent'] }));
  await e.mutate([entry('a', 1, 7), entry('b', 2, 3)]);
  const [one, two] = await e.derived.discoverDirty('parent');
  await store.transact(async tx => {
    const [first, second] = await tx.getMany([one.pendingKey, two.pendingKey]);
    await tx.set(one.pendingKey, { ...first, sourceScope: second.sourceScope });
  });
  const before = await snapshot(store);
  await assert.rejects(e.derived.reconcileBatch('parent'), { code: 'CORRUPT_STATE' });
  assert.deepEqual(await snapshot(store), before);
});

contract('adaptive repair / discovery faults back off only the failing projection', async (t, store) => {
  const catalog = entries({ projections: ['slow', 'healthy'] });
  const e = engineFor(store, catalog);
  await e.mutate([entry('a', 1, 5)]);
  let now = 100, unavailable = true, probes = 0;
  const worker = createDerivedRuntime({ catalog, clock: () => now, store: {
    ...store, read: fn => store.read(tx => fn({ ...tx, scan(query) {
      if (query.gte?.includes('/dirty/ready/slow/')) {
        probes++;
        if (unavailable) throw Object.assign(Error('offline'), { code: 'PROBE_FAILED' });
      }
      return tx.scan(query);
    } })),
  } });
  const failures = [];
  const options = { isolateOnError: true, errorBackoffMs: 50, onError: ({ derivedId, code }) => failures.push([derivedId, code]) };
  await assert.rejects(worker.reconcileStep(), { code: 'PROBE_FAILED' });
  assert.equal((await worker.reconcileStep(options)).derivedId, 'healthy');
  assert.equal(await total(e, 'healthy'), 5n);
  assert.equal(await pending(e, 'slow'), 1);
  assert.deepEqual(failures, [['slow', 'PROBE_FAILED']]);
  assert.equal(worker.reconcilerErrors().slow.failures, 1);
  const failedProbes = probes;
  unavailable = false;
  now += 49;
  assert.equal((await worker.reconcileStep(options)).processed, 0);
  assert.equal(probes, failedProbes);
  now += 1;
  assert.equal((await worker.reconcileStep(options)).derivedId, 'slow');
  assert.equal(await total(e, 'slow'), 5n);
  assert.deepEqual(worker.reconcilerErrors(), {});
});

test('automatic repair / wake a newly dirtied descendant before the idle polling interval', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const e = engineFor(createMemoryStore(), graphCatalog());
  const stop = e.derived.startReconciler({ intervalMs: 60000 });
  t.after(stop);
  const advance = async ms => {
    t.mock.timers.tick(ms);
    await new Promise(resolve => setImmediate(resolve));
  };
  await e.mutate([entry('a', 1, 5)]);
  await advance(1);
  assert.equal(await total(e, 'parent'), 5n);
  assert.equal(await pending(e, 'child'), 1);
  await advance(10);
  assert.equal(await total(e, 'child'), 5n);
  assert.equal(await pending(e, 'child'), 0);
});

test('automatic repair / a commit racing an empty discovery requests another turn', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const store = createMemoryStore();
  let pause = true;
  const scanned = Promise.withResolvers(), resume = Promise.withResolvers();
  const e = engineFor({ ...store, async read(fn, opts) {
    const result = await store.read(fn, opts);
    if (pause) {
      pause = false;
      scanned.resolve();
      await resume.promise;
    }
    return result;
  } }, parentCatalog());
  const stop = e.derived.startReconciler({ intervalMs: 60000 });
  t.after(async () => { resume.resolve(); await stop(); });
  t.mock.timers.tick(60000);
  await scanned.promise;
  await e.mutate([entry('a', 1, 8)]);
  resume.resolve();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(await pending(e, 'parent'), 1);
  t.mock.timers.tick(1);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(await total(e, 'parent'), 8n);
  assert.equal(await pending(e, 'parent'), 0);
});

contract('host budget / repair reserves through commit and releases on rollback', async (t, store) => {
  const hostBudget = createHostBudget({ slots: 1 });
  const e = engineFor(store, parentCatalog());
  await e.mutate([entry('a', 1, 5)]);
  const release = hostBudget.tryAcquire('execution');
  assert.equal((await e.derived.reconcileStep({ hostBudget })).deferred, true);
  assert.equal(await pending(e, 'parent'), 1);
  release();
  const worker = createDerivedRuntime({ catalog: e.catalog, store: {
    ...store, transact: fn => store.transact(fn, { beforeCommit() {
      assert.equal(hostBudget.tryAcquire('execution'), undefined);
      throw Error('rollback');
    } }),
  } });
  await assert.rejects(worker.reconcileStep({ hostBudget }), /rollback/);
  assert.equal(hostBudget.available('execution'), 1);
  assert.equal((await e.derived.reconcileStep({ hostBudget })).processed, 1);
  assert.equal(await total(e, 'parent'), 5n);
  assert.equal(hostBudget.available('execution'), 1);
});

for (const mode of ['single','per-state']) {
  contract('state windows / ' + mode + ' enforces one owner limit across different event types', async (t, store, reopen) => {
    const catalog = prepareCatalog({
      name: 'dispatch', version: '1',
      models: { Job: {
        schema: schema('state'),
        stateHistory: { mode, states, initial: ['ready'], allow: { ready: ['active'], active: ['done'], done: [] },
          rateLimit: { windowMs: 10, max: 2 } },
      } },
    });
    const step = (engine, state, now) => engine.transact(async tx => {
      const target = job(state);
      const record = await buildStateEventInTransaction(tx, catalog, tenant, target.record, { now });
      const change = await createMutation(tx, catalog, tenant);
      await change.stage([target, { type: 'put', record }]);
      await change.finish();
    });
    const e = engineFor(store, catalog);
    await step(e, 'ready', 1);
    await step(e, 'active', 2);
    const peer = engineFor(await reopen(), catalog);
    await assert.rejects(step(peer, 'done', 10), { code: 'RATE_LIMIT' });
    assert.deepEqual(await history(peer, mode), expectedHistory(['ready', 'active']));
    await step(peer, 'done', 11);
    assert.deepEqual(await history(peer, mode), expectedHistory(['ready','active','done']));
    await peer.check();
  });
}

// One job, two chronological roots and one strict rollup share the job ID.
// The independent expectations below use authored amounts directly.
const jobRow = (id, priority, owner = 'x', note = '') => ({
  type: 'put', record: { ...put('Job', id, { priority: String(priority), note }).record, owner },
});
const removeRow = id => ({ type: 'delete', id });
const byJob = ['Entry',['group'],['at']];
const membership = (kind, fields, missing = 'empty') => ({ kind, ...fields, missing });
function joinedDefinition() {
  return {
    name: 'joined', version: '1',
    models: {
      Job: { schema: schema('priority','note') },
      Entry: {
        schema: schema('group','at','amount'),
        indexes: [{
          partitionFields: ['group'], roles: { group: 'id' }, packed: true,
          orderings: ['at','amount'].map(field => ({
            version: '1', orderFields: [field], roles: { [field]: 'integer' },
            inputs: { x: 'integer' }, aggregates: { total: { monoid: 'sum', input: 'x' } },
          })),
        }],
        memberships: ['at','amount'].map(field => ({
          slot: field, index: ['Entry',['group'],[field]], onMissing: 'reject',
          partition: [{ field: 'group' }], order: [{ field }], inputs: { x: { field: 'amount' } },
        })),
      },
    },
  };
}
function joinedSpecs(calls = []) {
  const net = {
    ...projection('strict'), id: 'net', source: { kind: 'index', index: byJob },
    partitionFields: ['job'], roles: { job: 'id', value: 'integer' },
    projection: { partition: [{ partition: 0 }], order: [{ aggregate: 'total' }], inputs: { x: { aggregate: 'total' } } },
  };
  const source = { kind: 'join', inputs: {
    job: membership('record', { model: 'Job', fields: ['priority'], headers: ['owner'] }, 'reject'),
    events: membership('index', { index: byJob, subscribeFields: ['size'] }),
    byAmount: membership('index', { index: ['Entry',['group'],['amount']], subscribeFields: ['total'] }),
    net: membership('derived', { derivedId: 'net' }),
  } };
  const roll = {
    id: 'combined', consistency: 'transactional', source,
    partitionFields: ['owner'], orderFields: ['priority'], roles: { owner: 'id', priority: 'integer' },
    inputs: { x: 'integer' }, aggregates: { total: { monoid: 'sum', input: 'x' } },
    validators: [{ scope: 'root', use: 'floor' }],
    project({ partition, sources: { job, events, byAmount, net } }) {
      calls.push(partition[0]);
      assert.equal(byAmount.aggregates.total, net.aggregates.total);
      assert.equal(events.exists, net.exists);
      return { partition: [job.headers.owner], order: [job.fields.priority],
        inputs: { x: BigInt(job.fields.priority) + BigInt(events.size) + net.aggregates.total } };
    },
  };
  const asyncView = { ...roll, id: 'later', consistency: 'eventual', validators: [], source: structuredClone(source) };
  asyncView.source.inputs.job.missing = 'skip';
  return [asyncView, roll, net];
}
const prepareJoined = (defs = joinedSpecs(), previous) => prepareCatalog(joinedDefinition(), {
  previous, derivedIndexes: defs, validators: { floor: { version: '1', validate: ({ total }) => total >= 0n } },
});
const joinedValue = async (e, owner, id = 'combined') => (await e.derived.readSummary(id,[owner])).aggregates.total;

contract('joined inputs / one final row for all changed branches, isolated moves, rollback and restart', async (t, store, reopen) => {
  const calls = [], catalog = prepareJoined(joinedSpecs(calls));
  const e = engineFor(store, catalog);
  await e.mutate([entry('a','j',-5),jobRow('j',4)]);
  assert.deepEqual(calls, ['j']);
  assert.equal(await joinedValue(e,'x'), 0n);
  await e.mutate([jobRow('j',4,'x','cosmetic')]);
  assert.deepEqual(calls, ['j']);
  await e.mutate([jobRow('j',5)]);
  assert.deepEqual(calls, ['j','j']);
  assert.equal(await joinedValue(e,'x'), 1n);
  await e.mutate([jobRow('j',2,'y'), entry('a','j',-3)]);
  assert.deepEqual(calls, ['j','j','j']);
  assert.equal((await e.derived.readSummary('combined',['x'])).size, 0);
  assert.equal(await joinedValue(e,'y'), 0n);
  assert.equal(await pending(e,'later'), 1);
  const before = await snapshot(store);
  await assert.rejects(e.mutate([jobRow('j',1,'y')]), { code: 'VALIDATION_FAILED' });
  await assert.rejects(e.mutate([removeRow('j')]), { code: 'MISSING_PROJECTION_INPUT' });
  assert.deepEqual(await snapshot(store), before);
  const peer = engineFor(await reopen(),catalog);
  await drain(peer);
  assert.equal((await peer.derived.readSummary('later',['y'])).size, 1);
  await peer.mutate([removeRow('a')]);
  assert.equal(await joinedValue(peer,'y'), 2n);
  await drain(peer);
  assert.equal(await joinedValue(peer,'y','later'), 2n);
  await peer.check({ projectionTenants: [tenant] });
  await peer.mutate([removeRow('j')]);
  await drain(peer);
  for (const name of ['combined','later'])
    assert.equal((await peer.derived.readSummary(name,['y'])).size, 0);
  await peer.check({ projectionTenants: [tenant] });
});

contract('joined inputs / activation from existing records and packed roots, offsetting changes and distinct tenants', async (t,store) => {
  const base = prepareJoined([]);
  const e = engineFor(store, base);
  await e.mutate([jobRow('j',2),jobRow('k',6),entry('a','j',-9)]);
  const upgraded = prepareJoined(joinedSpecs(),base);
  const current = engineFor(store,upgraded);
  await current.install();
  assert.equal(await joinedValue(current,'x'),0n);
  const other = createEngine({store,tenant:'second',catalog: upgraded});
  const row = jobRow('j',5);
  row.record.tenant = 'second';
  await other.mutate([row]);
  await current.mutate([jobRow('k',1),entry('a','j',-4)]);
  await current.rebuild();
  await current.mutate([jobRow('j',3)]);
  await drain(current);
  assert.equal(await joinedValue(current,'x'),1n);
  assert.equal(await joinedValue(other,'x'),5n);
  assert.equal(await joinedValue(other,'x','later'),6n);
  await current.check({ projectionTenants: [tenant,'second'] });
});

function sharedJoinDefs() {
  const [later] = joinedSpecs();
  const left = { ...later, id:'left', source: {kind:'index',index:byJob}, project: ({partition,aggregates}) =>
    ({ partition, order:[aggregates.total], inputs:{x:aggregates.total} }) };
  const right = { ...left, id:'right', subscribeFields:['size'], project: ({partition,size}) =>
    ({ partition, order:[BigInt(size)], inputs:{x:BigInt(size)} }) };
  const both = { ...left, id:'both', source:{kind:'join',inputs:{
    amount:membership('derived',{derivedId:'left'}),
    rows:membership('derived',{derivedId:'right'},'skip'),
  }}, project:({partition,sources:{amount,rows}}) => ({
    partition, order:[rows.aggregates.total], inputs:{x:amount.aggregates.total * rows.aggregates.total},
  }) };
  return [both, right, left];
}

contract('joined inputs / late subscription over drained shared parents, independent repair, stale selection', async (t,store,reopen) => {
  const defs = sharedJoinDefs();
  const base = prepareJoined(defs.slice(1));
  const first = engineFor(store,base);
  await first.mutate([entry('a','j',7)]);
  await drain(first);
  const current = prepareJoined(defs,base);
  const e = engineFor(store,current);
  await e.install();
  await drain(e);
  assert.equal(await joinedValue(e,'j','both'),7n);
  await e.mutate([entry('b','j',3)]);
  await e.derived.reconcileBatch('left');
  const candidates = await e.derived.discoverDirty('both');
  assert.equal(candidates.length,1);
  await e.derived.reconcileBatch('both',{ candidates });
  assert.equal(await joinedValue(e,'j','both'),10n);
  const estimate = await e.derived.readEstimate('both',['j']);
  assert.equal(estimate.uncertain,true);
  assert.equal(estimate.bounds.size.upper,null);
  const worker = engineFor(await reopen(),current);
  await worker.derived.reconcileBatch('right');
  await worker.mutate([entry('a','j',8)]);
  await worker.derived.reconcileBatch('left');
  assert.equal(await pending(worker,'both'),1);
  assert.equal((await worker.derived.reconcileBatch('both',{candidates})).processed,1);
  assert.equal((await worker.derived.reconcileBatch('both',{candidates})).processed,0);
  assert.equal(await joinedValue(worker,'j','both'),22n);
  assert.equal((await worker.derived.readEstimate('both',['j'])).uncertain,false);
  await worker.check({ projectionTenants:[tenant] });
  await worker.mutate([removeRow('b'),removeRow('a')]);
  await worker.derived.reconcileBatch('right');
  await worker.derived.reconcileBatch('both');
  assert.equal((await worker.derived.readSummary('both',['j'])).size,0);
  await drain(worker);
  await worker.check({ projectionTenants:[tenant] });
});

test('joined inputs / reject ambiguous participation, undeclared fields, mixed scopes and cycles before use', async () => {
  for (const change of [
    inputs => { delete inputs.job.missing; },
    inputs => { inputs.job.fields = null; },
    inputs => { inputs.job.headers = ['credential']; },
    inputs => { inputs.job.fields = ['nonexistent']; },
    inputs => { inputs.net = { ...inputs.events }; },
    inputs => { inputs.net.derivedId = 'combined'; },
    inputs => { inputs.events.subscribeFields = ['noAmount']; },
    inputs => { inputs.net.derivedId = 'later'; },
  ]) {
    const defs = joinedSpecs();
    change(defs[1].source.inputs);
    assert.throws(() => prepareJoined(defs), { code:'INVALID_DERIVED' }, String(change));
  }
  const shared = sharedJoinDefs();
  shared[0].source.inputs.rows = membership('index',{ index:byJob });
  assert.throws(() => prepareJoined(shared), { code:'INVALID_DERIVED' });
  const joined = joinedSpecs();
  joined[2].roles.job = 'string';
  assert.throws(() => prepareJoined(joined), { code:'INVALID_DERIVED' });
  for (const read of [
    s => s.job.fields.note, s => s.job.headers.createdAt, s => s.events.aggregates.total, s => s.byAmount.size,
  ]) {
    const defs = joinedSpecs();
    defs[1].project = ({sources}) => read(sources);
    const store = createMemoryStore(), e = engineFor(store,prepareJoined(defs));
    await assert.rejects(e.mutate([jobRow('x',2)]), {code:'INVALID_DERIVED'});
    assert.deepEqual(await snapshot(store),[]);
  }
});

contract('retry window survives displacement, rediscovery and an in-flight eviction', async (t, store) => {
  const { createRootScheduler } = await import('../src/index.mjs');
  const { scannedRoot } = await import('../src/root-scheduler.mjs');
  const { reportCatalog } = await import('../examples/reports.mjs');
  const engine = engineFor(store, reportCatalog);
  await engine.mutate([put('Report','job',{format:'summary',state:'queued',dueAt:'0',values:[3]})]);
  const index = ['Report',['format','state'],['dueAt']], partition = ['summary','queued'];
  const header = nextDue => ({head:'row', partition, size:1, aggregates:{nextDue}});
  const queued = { engine, index, partition, resource:'report', [scannedRoot]:header(0n) };
  const sleepers = Array.from({length:256}, (_, i) => ({
    ...queued, engine:{tenant:'later'+i,catalog:reportCatalog,read:assert.fail},
    run:assert.fail, [scannedRoot]:header(100n),
  }));
  for (const cap of [undefined, 1, 256]) {
    let now = 10, calls = 0;
    // Independent fixtures. Restarting another scheduler for the same
    // queue must now observe the previous empty result's delay.
    const tenant='cap'+(cap ?? 'all');
    const isolated=createEngine({store,tenant,catalog:reportCatalog});
    const command=put('Report','job',{format:'summary',state:'queued',dueAt:'0',values:[3]});
    command.record.tenant=tenant;
    await isolated.mutate([command]);
    const job = {...queued, engine:isolated, run(){ calls++; return {outcomes:[]}; }};
    const entries = [job,...sleepers.slice(0, cap ?? 1)];
    const s = createRootScheduler({clock:()=>now, retryMs:1000, maxDiscoveredGroups:cap, discover:()=>entries});
    t.after(s.stop);
    for (let i=0; i<5; i++) {
      await s.reconcile();
      await s.dispatch({maxJobs:1});
    }
    assert.equal(calls, 1, 'empty handler with cap ' + cap);
    await s.stop();
    const restarted=createRootScheduler({clock:()=>now,retryMs:1000,discover:()=>entries});
    t.after(restarted.stop);
    assert.deepEqual(await restarted.dispatch({maxJobs:1}),[]);
    assert.equal(calls,1);
  }

  let now = 10, calls = 0;
  const entered = Promise.withResolvers(), finish = Promise.withResolvers();
  const failing = {...queued, async run(){
    calls++;
    entered.resolve();
    await finish.promise;
    throw Error('failed');
  }};
  let entries = [failing];
  const s = createRootScheduler({clock:()=>now, retryMs:1000, maxDiscoveredGroups:1, discover:()=>entries});
  t.after(()=>{ finish.resolve(); return s.stop(); });
  await s.reconcile();
  const task = s.dispatch({maxJobs:1});
  await entered.promise;
  // Sweep and recreate the subscription before its old handler settles.
  entries = [];
  await s.reconcile();
  entries = [failing];
  await s.reconcile();
  finish.resolve();
  await task;
  for (const [time, expected] of [[1009,1],[1010,2],[3009,2],[3010,3]]) {
    entries = [];
    await s.reconcile();
    entries = [failing];
    now = time;
    await s.reconcile();
    await s.dispatch({maxJobs:1});
    assert.equal(calls,expected,'failure at ' + time);
  }
});

contract('distributed cooldown / another scheduler and a restarted worker respect a queue failure',async (t,store,reopen)=>{
  const { createRootScheduler } = await import('../src/index.mjs');
  const { reportCatalog, reportQueues } = await import('../examples/reports.mjs');
  const engine = engineFor(store,reportCatalog);
  await engine.mutate([put('Report','job',{format:'summary',state:'queued',dueAt:'0',values:[3]})]);
  let time=10, calls=0;
  const clock=()=>time;
  function start(store) {
    const engine=engineFor(store,reportCatalog);
    const [q]=reportQueues({engine,clock});
    const s=createRootScheduler({clock,retryMs:1000,subscriptions:[{...q,run(options){
      calls++;
      if(calls<=2)throw Error('offline');
      return q.run(options);
    }}]});
    t.after(s.stop);
    return s;
  }
  const first=start(store), peer=start(store);
  await peer.reconcile();
  assert.equal((await first.dispatch())[0].error,'WORKER_ERROR');
  assert.deepEqual(await peer.dispatch(),[]);
  await first.stop();
  await peer.stop();
  const resumed=start(await reopen());
  for (const [at,expected] of [[1009,1],[1010,2],[3009,2],[3010,3]]){
    time=at;
    await resumed.dispatch();
    assert.equal(calls,expected,'observed attempts at '+time);
  }
  assert.equal((await resumed.summary()).groups,0);
});

contract('distributed cooldown / a stale plan cannot bypass or refresh a peer delay',async (t,store)=>{
  const { createRootScheduler }=await import('../src/index.mjs');
  const { reportCatalog,reportQueues }=await import('../examples/reports.mjs');
  const engine=engineFor(store,reportCatalog);
  await engine.mutate([put('Report','job',{format:'summary',state:'queued',dueAt:'0',values:[3]})]);
  let time=10;
  const clock=()=>time, [q]=reportQueues({engine,clock});
  const entered=Promise.withResolvers(), release=Promise.withResolvers();
  function scheduler(run) {
    const s=createRootScheduler({clock,retryMs:1000,subscriptions:[{...q,run}]});
    t.after(s.stop);
    return s;
  }
  const delayed=scheduler(async options=>{
    entered.resolve();
    await release.promise;
    return q.run(options);
  }).dispatch();
  await entered.promise;
  try {
    const failure=scheduler(()=>{ throw Error('offline'); });
    assert.equal((await failure.dispatch())[0].error,'WORKER_ERROR');
    time=510;
  } finally { release.resolve(); }
  assert.deepEqual((await delayed)[0].result.outcomes,[]);
  time=1009;
  assert.deepEqual((await q.run({maxJobs:1})).outcomes,[]);
  time=1010;
  assert.equal((await q.run({maxJobs:1})).outcomes.length,1);
  await engine.check();
});
