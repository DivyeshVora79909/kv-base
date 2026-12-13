import test from 'node:test';
import assert from 'node:assert/strict';
import { createEngine, prepareCatalog, createMemoryStore } from '../src/index.mjs';
import { producerKey, sourceKey, rootKey } from '../src/keys.mjs';
import { producerId } from '../src/calculation-identity.mjs';
import {
  causalDefinition,
  causalCalculations,
  causalRecord,
  causalAnchor,
  causalOutput,
  causalIndex,
} from '../examples/causal.mjs';

const put = (record) => ({ type: 'put', record });
const fact = (id, amount, at = '0') =>
  causalRecord(id, 'fact', { amount: String(amount), group: 'facts', at });
const read = (engine, id) =>
  engine.read(async (tx) => (await tx.get(sourceKey('t', causalOutput(id))))?.data.amount);
function setup(configure = () => {}) {
  const definition = structuredClone(causalDefinition),
    calculations = causalCalculations();
  configure(definition, calculations.derive);
  const store = createMemoryStore();
  const catalog = prepareCatalog(definition, { calculations });
  const engine = createEngine({ store, catalog, tenant: 't' });
  return { store, catalog, engine, apply: (records, options) => engine.mutate(records.map(put), options) };
}

test('an unchanged value stops discovery before a wide dependent layer, with no private rewrites', async () => {
  const { engine, apply, catalog } = setup(),
    base = fact('base', 4),
    zero = causalAnchor('zero', ['base'], '0');
  const children = Array.from({ length: 80 }, (_, i) =>
    causalAnchor('child' + i, [causalOutput('zero')], '3', { group: 'shared' }),
  );
  await apply([base, zero, ...children]);
  const watched = new Set(children.map((c) => producerKey(catalog, 't', producerId('t', c.id, 'main'))));
  base.data.amount = '100';
  const result = await apply([base], {
    maxProducers: 1,
    maxEdges: 0,
    maxRouteVisits: 1,
    beforeCommit({ changes }) {
      assert.ok(
        changes.every((change) => !change.key.startsWith('reactive/') && !change.key.startsWith('routes/')),
      );
    },
  });
  assert.equal(result.settlement.evaluated, 1);
  assert.equal(result.settlement.pending, 1);
  assert.equal(result.settlement.reordered, 0);
  assert.equal(result.changedSources, 1);
  assert.ok(result.metrics.guards.every((g) => !watched.has(g.key)));
  zero.data.factor = '2';
  const published = await apply([zero]);
  assert.equal(published.settlement.evaluated, 81);
  assert.equal(published.settlement.frontiers, 2);
  assert.equal(published.settlement.outputBatches, 2);
  assert.equal(await read(engine, 'child18'), '600');
  await engine.check();
});

test('only consumed fields propagate, including a changed header on an otherwise equal output', async () => {
  const { engine, apply } = setup((definition, rule) => {
    definition.models.anchor.schema.properties.note = { type: 'string' };
    const resolve = rule.resolve,
      evaluate = rule.evaluate;
    rule.resolve = async (args) => {
      const p = await resolve(args);
      if (args.record.id === 'watcher') {
        p.reads[0].selector = { header: 'owner' };
        p.parameters.watch = true;
      }
      return p;
    };
    rule.evaluate = (args) =>
      args.parameters.watch
        ? { outputs: { value: { amount: args.values.source0.value === 'new' ? '8' : '2' } } }
        : evaluate(args);
  });
  const source = fact('base', 4),
    a = causalAnchor('a', ['base']);
  await apply([
    source,
    a,
    causalAnchor('watcher', [causalOutput('a')]),
    causalAnchor('value', [causalOutput('a')]),
  ]);
  a.data.note = 'unconsumed';
  const unrelated = await apply([a]);
  assert.equal(unrelated.settlement.evaluated, 0);
  assert.equal(unrelated.metrics.metrics.stagedWrites, 1);
  a.owner = 'new';
  const changed = await apply([a]);
  assert.equal(changed.settlement.evaluated, 2);
  assert.equal(changed.settlement.reordered, 0);
  assert.equal(await read(engine, 'watcher'), '8');
  source.data.amount = '6';
  const amount = await apply([source]);
  assert.equal(amount.settlement.evaluated, 2);
  assert.equal(await read(engine, 'value'), '6');
  await engine.check();
});

test('dirty inputs at unequal depths coalesce once, including a clean intermediate branch', async () => {
  const { engine, apply } = setup(),
    left = fact('left', 4),
    right = fact('right', 5),
    a = causalAnchor('a', ['left'], '2');
  const b = causalAnchor('b', [causalOutput('a')], '3'),
    c = causalAnchor('c', [causalOutput('b'), 'right', causalOutput('a')]);
  await apply([c, b, a, left, right]);
  left.data.amount = '7';
  right.data.amount = '8';
  const result = await apply([right, left]);
  assert.equal(result.settlement.evaluated, 3);
  assert.equal(result.settlement.frontiers, 3);
  assert.equal(await read(engine, 'c'), '64');
  b.data.factor = '0';
  await apply([b]);
  left.data.amount = '9';
  const second = await apply([left]);
  assert.equal(second.settlement.evaluated, 3);
  assert.equal(await read(engine, 'c'), '26');
  // Removing a level and later restoring it must repair unchanged children.
  b.data.sources = ['right'];
  b.data.factor = '3';
  await apply([b]);
  left.data.amount = '11';
  right.data.amount = '1';
  const flat = await apply([left, right]);
  assert.equal(flat.settlement.frontiers, 2);
  assert.equal(await read(engine, 'c'), '26');
  await engine.check();
  b.data.sources = [causalOutput('a')];
  await apply([b]);
  await engine.check();
  const snapshot = await engine.read((tx) => tx.scan());
  a.data.sources = [causalOutput('c')];
  await assert.rejects(apply([a]), { code: 'CALCULATION_CYCLE' });
  assert.deepEqual(await engine.read((tx) => tx.scan()), snapshot);
});

test('same-level outputs edit a populated index in one batch and share a field input', async () => {
  const { catalog, store, apply, engine } = setup(),
    base = fact('base', 3);
  const anchors = Array.from({ length: 32 }, (_, i) =>
    causalAnchor('a' + i, ['base'], String(i + 1), { group: 'shared', at: String(i) }),
  );
  await apply([base, ...anchors]);
  const key = rootKey(catalog, { tenant: 't', index: causalIndex, partition: ['shared'] });
  let heads = 0,
    inputs = 0;
  const traced = {
    ...store,
    transact: (fn, opts) =>
      store.transact(
        (tx) =>
          fn({
            ...tx,
            set(k, v) {
              if (k === key) heads++;
              return tx.set(k, v);
            },
            getMany(keys) {
              inputs += keys.filter((k) => k === sourceKey('t', 'base')).length;
              return tx.getMany(keys);
            },
          }),
        opts,
      ),
  };
  base.data.amount = '8';
  const result = await createEngine({ store: traced, catalog, tenant: 't' }).mutate([put(base)]);
  assert.equal(result.settlement.outputBatches, 1);
  assert.equal(result.settlement.evaluated, 32);
  assert.equal(heads, 1);
  assert.ok(inputs <= 2); // Original command and a single shared evaluation read.
  assert.equal(await read(engine, 'a31'), '256');
  await engine.check();
});

test('a range uses the actual old and final summary for cancellations, ties and an empty partition', async () => {
  const { engine, apply } = setup((definition, rule) => {
    const resolve = rule.resolve;
    rule.resolve = async (args) => {
      const shape = await resolve(args);
      if (args.record.data.range) {
        shape.reads[0].lower = { value: ['0'] };
        shape.reads[0].upper = { value: ['2'], inclusive: false };
        shape.outputs[0].data.group = 'answers';
      }
      return shape;
    };
  });
  const a = fact('a', 10),
    b = fact('b', -4, '1'),
    r = causalAnchor('r', [], '1', { range: true, group: 'facts' });
  await apply([a, b, r, causalAnchor('tail', [causalOutput('r')])]);
  a.data.amount = '12';
  b.data.amount = '-6';
  const result = await apply([a, b], { maxProducers: 1 });
  assert.equal(result.settlement.unchangedInputs, 1);
  assert.equal(result.settlement.evaluated, 0);
  a.data.at = '1';
  b.data.at = '0';
  assert.equal((await apply([a, b])).settlement.evaluated, 0);
  a.data.at = '2';
  assert.equal((await apply([a])).settlement.evaluated, 2);
  assert.equal(await read(engine, 'tail'), '-6');
  await engine.mutate([
    { type: 'delete', id: 'a' },
    { type: 'delete', id: 'b' },
  ]);
  assert.equal(await read(engine, 'tail'), '0');
  await engine.check();
});

test('reading selected local fields skips resolution on unrelated changes and follows optional fields', async () => {
  let calls = 0;
  const { engine, apply } = setup((definition, rule) => {
    definition.models.anchor.schema.properties.note = { type: 'string' };
    rule.resolve = async ({ anchorId, readField }) => {
      calls++;
      const selected = await readField(anchorId, { field: 'parent' });
      const factor = await readField(selected.value ?? anchorId, { field: 'factor' });
      return {
        parameters: { factor: BigInt(factor.value), enabled: true },
        reads: [{ slot: 'v', kind: 'field', sourceId: 'base', selector: { field: 'amount' } }],
        outputs: [
          {
            role: 'value',
            model: 'result',
            owner: 'o',
            createdAt: '1',
            data: { at: '1', group: anchorId, amount: '0' },
            computed: ['amount'],
          },
        ],
      };
    };
  });
  const a = causalAnchor('a', [], '4'),
    b = causalAnchor('b', [], '7');
  await apply([fact('base', 5), a, b]);
  calls = 0;
  a.data.note = 'irrelevant';
  const skipped = await apply([a]);
  assert.equal(calls, 0);
  assert.equal(skipped.settlement.resolved, 0);
  assert.equal(skipped.settlement.evaluated, 0);
  a.data.parent = 'b';
  await apply([a]);
  assert.equal(await read(engine, 'a'), '35');
  a.data.factor = '8';
  assert.equal((await apply([a])).settlement.resolved, 0);
  b.data.factor = '3';
  assert.equal((await apply([b])).settlement.resolved, 2);
  assert.equal(await read(engine, 'a'), '15');
  delete a.data.parent;
  await apply([a]);
  assert.equal(await read(engine, 'a'), '40');
  await engine.check();
});

test('equal-value rebinding replaces subscriptions without walking unchanged descendants', async () => {
  const { engine, apply } = setup();
  const a = causalAnchor('a', ['x'], '2'),
    x = fact('x', 5),
    y = fact('y', 5);
  await apply([a, x, y, causalAnchor('b', [causalOutput('a')])]);
  a.data.sources = ['y'];
  const switchSource = await apply([a], { maxProducers: 1 });
  assert.equal(switchSource.settlement.reordered, 0);
  assert.equal(switchSource.settlement.evaluated, 0);
  assert.equal(switchSource.settlement.unchangedInputs, 1);
  x.data.amount = '20';
  assert.equal((await apply([x])).settlement.evaluated, 0);
  y.data.amount = '9';
  await apply([y]);
  assert.equal(await read(engine, 'b'), '18');
  // Switch at the same time as both sources change. Compare against the
  // original value of the old source, not its new value in the overlay.
  x.data.amount = '7';
  y.data.amount = '7';
  a.data.sources = ['x'];
  await apply([a, x, y]);
  assert.equal(await read(engine, 'b'), '14');
  await engine.check();
});

test('moving an output and making it absent informs field readers exactly once, including later reappearance', async () => {
  const { engine, apply } = setup();
  const a = causalAnchor('a', ['x'], '2'),
    b = causalAnchor('b', [causalOutput('a')], '3');
  await apply([a, b, fact('x', 4)]);
  a.data.at = '2';
  assert.equal((await apply([a])).settlement.evaluated, 1);
  a.data.at = '4';
  a.data.enabled = false;
  assert.equal((await apply([a])).settlement.evaluated, 2);
  assert.equal(await read(engine, 'b'), '0');
  a.data.enabled = true;
  await apply([a]);
  assert.equal(await read(engine, 'b'), '24');
  await engine.mutate([{ type: 'delete', id: 'a' }]);
  assert.equal(await read(engine, 'b'), '0');
  await engine.check();
});

test('seeded moving graphs with simultaneous changes agree with independent full replay', async () => {
  const { engine, apply } = setup();
  const facts = [fact('f0', 1), fact('f1', 3), fact('f2', 5)];
  const nodes = Array.from({ length: 9 }, (_, i) => causalAnchor('n' + i, ['f0']));
  let seed = 7337;
  function random(n) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed % n;
  }
  await apply([...facts, ...nodes]);
  for (let i = 0; i < 35; i++) {
    const rows = new Set();
    const order = nodes.slice();
    for (let j = order.length - 1; j > 0; j--) {
      const k = random(j + 1);
      [order[j], order[k]] = [order[k], order[j]];
    }
    for (const [j, a] of order.entries()) {
      const input = () => (j && random(3) ? causalOutput(order[random(j)].id) : facts[random(3)].id);
      a.data.sources = Array.from({ length: random(3) + 1 }, input);
      a.data.factor = String(random(4));
      a.data.enabled = random(7) > 0;
      a.data.at = String(random(3));
      rows.add(a);
    }
    const f = facts[random(3)];
    f.data.amount = String(random(21) - 10);
    rows.add(f);
    await apply([...rows]);
    await engine.check();
  }
});

test('a continuously reserved but absent role keeps its first model and creation time', async () => {
  const { engine, apply } = setup((definition, rule) => {
    definition.models.second = structuredClone(definition.models.result);
    const resolve = rule.resolve;
    rule.resolve = async (args) => {
      const p = await resolve(args);
      if (args.record.data.factor === '2') p.outputs[0].model = 'second';
      if (args.record.data.factor === '3') p.outputs[0].createdAt = '2';
      return p;
    };
  });
  const a = causalAnchor('a', [], '1', { enabled: false });
  await apply([a]);
  const before = await engine.read((tx) => tx.scan());
  for (const factor of ['2', '3']) {
    a.data.factor = factor;
    await assert.rejects(apply([a]), { code: 'INVALID_CALCULATION' });
    assert.deepEqual(await engine.read((tx) => tx.scan()), before);
  }
  await engine.check();
});
