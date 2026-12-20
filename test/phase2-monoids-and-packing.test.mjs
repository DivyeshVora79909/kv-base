import test from 'node:test';
import assert from 'node:assert/strict';
import {
  createEngine,
  createMemoryStore,
  prepareCatalog,
  standardMonoids,
  createFrequencyMonoid,
  createStateMachineMonoid,
  treeAggregate,
  treeSelect,
  treeReadWindow,
} from '../src/index.mjs';
import { allRootsPrefix, allNodesPrefix } from '../src/keys.mjs';

const tenant = 'T';
const put = record => ({ type: 'put', record });

test('Phase 2: variance, moments, ordered mode and frequency-vector monoids satisfy associativity and exact range folds', async () => {
  // Verify associativity on all 3-way splits of a sample array
  const sample = [2n, 2n, 2n, 3n, 3n, 3n, 3n, 5n, 5n, 5n];
  for (const name of ['variance', 'moments', 'mode']) {
    const m = standardMonoids[name];
    const fold = arr => arr.reduce((acc, x) => m.combine(acc, m.lift(x)), m.identity());
    const full = fold(sample);
    for (let i = 0; i <= sample.length; i++) {
      for (let j = i; j <= sample.length; j++) {
        const left = fold(sample.slice(0, i));
        const mid = fold(sample.slice(i, j));
        const right = fold(sample.slice(j));
        assert.deepEqual(m.combine(m.combine(left, mid), right), full, `${name} split (${i},${j})`);
        assert.deepEqual(m.combine(left, m.combine(mid, right)), full, `${name} assoc (${i},${j})`);
      }
    }
  }

  // Exact mode on value-ordered AVL + variance + moments + frequency vector
  const states = ['pending', 'leased', 'sent', 'failed'];
  const stateFreq = createFrequencyMonoid(states);
  const catalog = prepareCatalog(
    {
      name: 'phase2-stats',
      version: '1',
      models: {
        Metric: {
          schema: {
            type: 'object',
            properties: {
              group: { type: 'string' },
              val: { type: 'string' },
              state: { type: 'string', enum: states },
            },
            required: ['group', 'val', 'state'],
            additionalProperties: false,
          },
          indexes: [
            {
              version: '1',
              partitionFields: ['group'],
              orderFields: ['val'],
              roles: { group: 'id', val: 'integer' },
              inputs: { val: 'integer', state: 'string' },
              aggregates: {
                var: { monoid: 'variance', input: 'val' },
                mom: { monoid: 'moments', input: 'val' },
                mode: { monoid: 'mode', input: 'val' },
                freq: { monoid: 'stateFreq', input: 'state' },
              },
            },
          ],
          memberships: [
            {
              slot: 'main',
              index: ['Metric', ['group'], ['val']],
              partition: [{ field: 'group' }],
              order: [{ field: 'val' }],
              inputs: { val: { field: 'val' }, state: { field: 'state' } },
              onMissing: 'reject',
            },
          ],
        },
      },
    },
    { monoids: { ...standardMonoids, stateFreq } },
  );

  const engine = createEngine({ store: createMemoryStore(), catalog, tenant });
  const rows = [
    ['m1', '2', 'pending'],
    ['m2', '2', 'sent'],
    ['m3', '2', 'sent'],
    ['m4', '3', 'sent'],
    ['m5', '3', 'failed'],
    ['m6', '3', 'sent'],
    ['m7', '3', 'leased'],
    ['m8', '5', 'failed'],
    ['m9', '5', 'sent'],
    ['m10', '5', 'pending'],
  ];
  await engine.mutate(
    rows.map(([id, val, state], i) =>
      put({ id, tenant, owner: 'u1', model: 'Metric', createdAt: String(i + 1), data: { group: 'g1', val, state } }),
    ),
  );

  await engine.read(async tx => {
    const scope = { tenant, index: ['Metric', ['group'], ['val']], partition: ['g1'] };
    const full = await treeAggregate(tx, catalog, scope);
    assert.deepEqual(standardMonoids.mode.finalize(full.mode), { count: 10n, mode: 3n, frequency: 4n });
    const varFinal = standardMonoids.variance.finalize(full.var);
    assert.equal(varFinal.count, 10n);
    // sum = 6 + 12 + 15 = 33, sumSq = 12 + 36 + 75 = 123, var = (10*123 - 33^2)/100 = 141/100 = 1.41
    assert.equal(varFinal.varianceNumerator, 141n);
    assert.equal(varFinal.varianceDenominator, 100n);
    assert.equal(varFinal.variance, 1.41);

    const momFinal = standardMonoids.moments.finalize(full.mom);
    assert.ok(Math.abs(momFinal.variance - 1.41) < 1e-12);
    assert.ok(Number.isFinite(momFinal.skewness) && Number.isFinite(momFinal.kurtosis));

    const freqFinal = stateFreq.finalize(full.freq);
    assert.equal(freqFinal.total, 10n);
    assert.equal(freqFinal.mode, 'sent');
    assert.equal(freqFinal.modeFrequency, 5n);

    // Contiguous range mode [2, 3]: 2 appears 3 times, 3 appears 4 times -> mode 3
    const range23 = await treeAggregate(tx, catalog, scope, {
      lower: { value: ['2'], inclusive: true },
      upper: { value: ['3'], inclusive: true },
    });
    assert.deepEqual(standardMonoids.mode.finalize(range23.mode), { count: 7n, mode: 3n, frequency: 4n });

    // Range [2, 2]: mode 2 freq 3
    const range2 = await treeAggregate(tx, catalog, scope, {
      lower: { value: ['2'], inclusive: true },
      upper: { value: ['2'], inclusive: true },
    });
    assert.deepEqual(standardMonoids.mode.finalize(range2.mode), { count: 3n, mode: 2n, frequency: 3n });
  });
  await engine.check();
});

test('Phase 2: historical state-machine monoid validates chronological transitions in O(1) at root', async () => {
  const sm = createStateMachineMonoid({
    states: ['initiated', 'leased', 'tried', 'succeeded', 'dead'],
    initial: ['initiated'],
    allow: {
      initiated: ['leased', 'dead'],
      leased: ['tried', 'succeeded', 'dead'],
      tried: ['leased', 'tried', 'succeeded', 'dead'],
      succeeded: [],
      dead: [],
    },
  });

  const catalog = prepareCatalog(
    {
      name: 'phase2-sm',
      version: '1',
      models: {
        Email: {
          schema: { type: 'object', properties: {}, additionalProperties: false },
          indexes: [
            {
              version: '1',
              partitionFields: ['email'],
              orderFields: ['at'],
              roles: { email: 'id', at: 'integer' },
              inputs: { state: 'string' },
              aggregates: { history: { monoid: 'emailSm', input: 'state' } },
              validators: [{ scope: 'root', use: 'emailSmValid' }],
            },
          ],
        },
        EmailEvent: {
          schema: {
            type: 'object',
            properties: { emailId: { type: 'string' }, at: { type: 'string' }, state: { type: 'string' } },
            required: ['emailId', 'at', 'state'],
            additionalProperties: false,
          },
          references: [{ slot: 'email', field: 'emailId', targets: ['Email'], many: false, onDelete: 'reject' }],
          memberships: [
            {
              slot: 'hist',
              index: ['Email', ['email'], ['at']],
              partition: [{ field: 'emailId' }],
              order: [{ field: 'at' }],
              inputs: { state: { field: 'state' } },
              onMissing: 'reject',
            },
          ],
        },
      },
    },
    {
      monoids: { ...standardMonoids, emailSm: sm.monoid },
      validators: { emailSmValid: sm.validator },
    },
  );

  const engine = createEngine({ store: createMemoryStore(), catalog, tenant });
  const ev = (id, at, state) =>
    put({ id, tenant, owner: 'u1', model: 'EmailEvent', createdAt: at, data: { emailId: 'e1', at, state } });

  await engine.mutate([
    put({ id: 'e1', tenant, owner: 'u1', model: 'Email', createdAt: '1', data: {} }),
    ev('ev1', '10', 'initiated'),
    ev('ev2', '20', 'leased'),
    ev('ev3', '30', 'tried'),
    ev('ev4', '40', 'dead'),
  ]);

  // Cannot transition out of terminal 'dead' state
  await assert.rejects(engine.mutate([ev('ev5', '50', 'leased')]), { code: 'VALIDATION_FAILED' });
  // Cannot insert an invalid backdated transition (initiated -> succeeded is disallowed)
  await assert.rejects(engine.mutate([ev('ev_bad', '15', 'succeeded')]), { code: 'VALIDATION_FAILED' });

  // Latest state is O(1) at root summary
  await engine.read(async tx => {
    const agg = await treeAggregate(tx, catalog, { tenant, index: ['Email', ['email'], ['at']], partition: ['e1'] });
    assert.deepEqual(sm.monoid.finalize(agg.history), { count: 4n, first: 'initiated', last: 'dead', valid: true });
  });
  await engine.check();
});

test('Phase 2: packed multi-order index class shares one root key and one node key per record across orderings', async () => {
  const def = {
    name: 'phase2-packed',
    version: '1',
    models: {
      Invoice: {
        schema: { type: 'object', properties: {}, additionalProperties: false },
        indexes: [
          {
            partitionFields: ['invoice'],
            roles: { invoice: 'id' },
            packed: true,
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
                  prefix: { monoid: 'prefix', input: 'amount' },
                },
              },
            ],
          },
        ],
      },
      Line: {
        schema: {
          type: 'object',
          properties: {
            invoiceId: { type: 'string' },
            effectiveAt: { type: 'string' },
            amount: { type: 'string' },
          },
          required: ['invoiceId', 'effectiveAt', 'amount'],
          additionalProperties: false,
        },
        references: [{ slot: 'inv', field: 'invoiceId', targets: ['Invoice'], many: false, onDelete: 'reject' }],
        memberships: [
          {
            declaringModel: 'Invoice',
            partitionFields: ['invoice'],
            partition: [{ field: 'invoiceId' }],
            onMissing: 'reject',
            orderings: [
              {
                slot: 'byCreated',
                orderFields: ['createdAt'],
                order: [{ header: 'createdAt' }],
                inputs: { one: { constant: '1' } },
              },
              {
                slot: 'byEffective',
                orderFields: ['effectiveAt'],
                order: [{ field: 'effectiveAt' }],
                inputs: { amount: { field: 'amount' } },
              },
            ],
          },
        ],
      },
    },
  };

  // Compiler rejects incompatible packed membership (e.g., different onMissing)
  const bad = structuredClone(def);
  bad.models.Line.memberships[0].orderings.pop();
  assert.throws(() => prepareCatalog(bad), { code: 'INVALID_CATALOG' });

  const catalog = prepareCatalog(def);
  const store = createMemoryStore();
  const engine = createEngine({ store, catalog, tenant });

  const createdIdx = ['Invoice', ['invoice'], ['createdAt']];
  const effectiveIdx = ['Invoice', ['invoice'], ['effectiveAt']];

  const lines = [
    { id: 'l1', createdAt: '30', effectiveAt: '10', amount: '100' },
    { id: 'l2', createdAt: '10', effectiveAt: '30', amount: '-40' },
    { id: 'l3', createdAt: '20', effectiveAt: '20', amount: '-70' },
    { id: 'l4', createdAt: '40', effectiveAt: '40', amount: '50' },
  ];
  await engine.mutate([
    put({ id: 'inv1', tenant, owner: 'u1', model: 'Invoice', createdAt: '1', data: {} }),
    ...lines.map(l =>
      put({
        id: l.id,
        tenant,
        owner: 'u1',
        model: 'Line',
        createdAt: l.createdAt,
        data: { invoiceId: 'inv1', effectiveAt: l.effectiveAt, amount: l.amount },
      }),
    ),
  ]);

  // Verify physical packing: 1 root key (not 2) and 4 node keys (not 8)!
  await engine.read(async tx => {
    const roots = await tx.scan({ prefix: allRootsPrefix(catalog, tenant) });
    const nodes = await tx.scan({ prefix: allNodesPrefix(catalog, tenant) });
    assert.equal(roots.length, 1);
    assert.equal(nodes.length, 4);

    // Independent orderings & summaries
    const cScope = { tenant, index: createdIdx, partition: ['inv1'] };
    const eScope = { tenant, index: effectiveIdx, partition: ['inv1'] };
    assert.equal((await treeAggregate(tx, catalog, cScope)).count, 4n);
    assert.deepEqual((await treeAggregate(tx, catalog, eScope)).prefix, { sum: 40n, minPrefix: -10n });
    // Order by createdAt: l2(10), l3(20), l1(30), l4(40)
    assert.equal((await treeSelect(tx, catalog, cScope, 0)).sourceId, 'l2');
    assert.equal((await treeSelect(tx, catalog, cScope, 3)).sourceId, 'l4');
    // Order by effectiveAt: l1(10), l3(20), l2(30), l4(40)
    assert.equal((await treeSelect(tx, catalog, eScope, 0)).sourceId, 'l1');
    assert.equal((await treeSelect(tx, catalog, eScope, 1)).sourceId, 'l3');
    // Window read over packed index
    const win = await treeReadWindow(tx, catalog, eScope, {
      ranks: { start: 1, end: 3 },
      limits: { maxNodes: 100, maxBatches: 100, maxBytes: 1024 * 1024, maxOutput: 10, batchKeys: 16 },
    });
    assert.deepEqual(win.occurrences.map(o => o.sourceId), ['l3', 'l2']);
  });
  await engine.check();

  // Update one record and delete all records -> packed root and all packed nodes clean up completely
  await engine.mutate([
    put({
      id: 'l3',
      tenant,
      owner: 'u1',
      model: 'Line',
      createdAt: '20',
      data: { invoiceId: 'inv1', effectiveAt: '5', amount: '-120' },
    }),
  ]);
  await engine.read(async tx => {
    const eScope = { tenant, index: effectiveIdx, partition: ['inv1'] };
    assert.deepEqual((await treeAggregate(tx, catalog, eScope)).prefix, { sum: -10n, minPrefix: -120n });
  });
  await engine.check();

  await engine.mutate(lines.map(l => ({ type: 'delete', id: l.id })));
  await engine.read(async tx => {
    assert.equal((await tx.scan({ prefix: allRootsPrefix(catalog, tenant) })).length, 0);
    assert.equal((await tx.scan({ prefix: allNodesPrefix(catalog, tenant) })).length, 0);
  });
  await engine.check();
});
