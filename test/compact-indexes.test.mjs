import test from 'node:test';
import assert from 'node:assert/strict';
import { serialize } from 'node:v8';
import { setImmediate } from 'node:timers/promises';
import { createEngine, createMemoryStore, treeAggregate } from '../src/index.mjs';
import { occurrenceToken, rootKey, nodeKey, sourceKey, sourcePrefix } from '../src/keys.mjs';
import { encodeKvData, decodeKvData } from '../src/values.mjs';
import { catalog, tenant, index, entry } from './helpers/bulk-entries.mjs';

const scope = group => ({ tenant, index, partition: [group] });
const put = record => ({ type: 'put', record });

test('tuple boundaries preserve embedded separators, full digests and distinct Unicode spellings', () => {
  const hex = 'a'.repeat(64);
  const ids = [
    'a',
    'a/',
    'a\0',
    'a\0\0',
    '\0\x01',
    '\x02',
    '\x05',
    'á',
    'a\u0301',
    '🍈',
    hex,
    hex.slice(1) + 'b',
    hex.toUpperCase(),
    Buffer.from(hex, 'hex').toString('base64url'),
    '@next/derived/' + hex,
    '@next/producer/' + hex,
  ];
  const sources = new Set(),
    nodes = new Set();
  const prefixes = ids.map(id => sourcePrefix(id));
  for (const sourceId of ids)
    for (const slot of ids) {
      const key = sourceKey(sourceId, slot);
      assert.equal(prefixes.filter(prefix => key.startsWith(prefix)).length, 1);
      sources.add(key);
      for (const group of ids) nodes.add(nodeKey(catalog, scope(group), occurrenceToken({ sourceId, slot })));
    }
  assert.equal(sources.size, ids.length ** 2);
  assert.equal(nodes.size, ids.length ** 3);
  assert.throws(() => rootKey(catalog, { tenant, index, partition: new Array(1) }), {
    code: 'INVALID_VALUE',
  });
  const token = occurrenceToken({ sourceId: 'a', slot: 'b' });
  assert.notEqual(token, occurrenceToken({ sourceId: 'a\0', slot: 'b' }));
  assert.ok(Buffer.byteLength(token) < 10);
});

test('packed nodes and headers retain exact values, aliases, cycles and field order', () => {
  const value = { total: 2n ** 128n };
  const header = { head: 's', revision: '0'.repeat(32), partition: ['☀'], size: 1, aggregates: value };
  const node = {
    sourceId: 's',
    slot: '',
    order: [2n ** 255n],
    contributions: value,
    left: null,
    right: null,
    height: 1,
    size: 1,
    aggregates: value,
  };
  for (const row of [node, header]) {
    const bytes = encodeKvData(row);
    assert.ok(bytes.length < serialize(row).length);
    // The positional array must stay dense across V8 warmup.
    for (let i = 0; i < 6000; i++) assert.ok(encodeKvData(row).equals(bytes));
    const read = decodeKvData(bytes);
    assert.deepEqual(read, row);
    assert.deepEqual(Object.keys(read), Object.keys(row));
    if (row === node) assert.equal(read.contributions, read.aggregates);
    for (const other of [Object.fromEntries(Object.entries(row).reverse()), { ...row, extra: false }]) {
      const unpacked = decodeKvData(encodeKvData(other));
      assert.deepEqual(unpacked, other);
      assert.deepEqual(Object.keys(unpacked), Object.keys(other));
    }
    const cyclic = { ...row, aggregates: new Map() };
    cyclic.aggregates.set('self', cyclic);
    const restored = decodeKvData(encodeKvData(cyclic));
    assert.equal(restored.aggregates.get('self'), restored);
  }
});

test('persistent full summaries cost one header read and checked ranges still use the tree', async () => {
  const engine = createEngine({ catalog, tenant, store: createMemoryStore() });
  await engine.mutate(Array.from({ length: 128 }, (_, i) => put(entry(i, 'a', i, 1))));
  await engine.read(async tx => {
    for (const group of ['a', 'empty']) {
      const reads = [];
      const target = scope(group);
      const result = await treeAggregate(
        {
          get: key => {
            reads.push(key);
            return tx.get(key);
          },
        },
        catalog,
        target,
      );
      assert.equal(result.running.sum, group === 'a' ? 256n : 0n);
      assert.deepEqual(reads, [rootKey(catalog, target)]);
    }
    const range = await treeAggregate(tx, catalog, scope('a'), {
      lower: { value: ['4', '0'] },
      upper: { value: ['8', '2'] },
    });
    assert.equal(range.running.sum, 10n);
    const header = await tx.get(rootKey(catalog, scope('a')));
    for (const patch of [{ revision: 'bad' }, { size: 0 }, { partition: ['b'] }, { aggregates: {} }])
      await assert.rejects(
        treeAggregate({ get: async () => ({ ...header, ...patch }) }, catalog, scope('a')),
        { code: 'CORRUPT_STATE' },
      );
  });
});

test('one transaction overlaps disjoint partitions, drains errors and rolls back every staged edit', async () => {
  const store = createMemoryStore();
  let active = 0,
    peak = 0,
    started = 0,
    inject = false;
  const traced = {
    ...store,
    transact: (fn, options) =>
      store.transact(
        tx =>
          fn({
            ...tx,
            async get(key) {
              if (!key.startsWith('root/')) return tx.get(key);
              const i = ++started;
              peak = Math.max(peak, ++active);
              try {
                if (inject && i === 2) throw Error('partition unavailable');
                await setImmediate();
                return await tx.get(key);
              } finally {
                active--;
              }
            },
          }),
        options,
      ),
  };
  const engine = createEngine({ catalog, tenant, store: traced });
  const batch = units => Array.from({ length: 51 }, (_, i) => put(entry(i, 'g' + (i % 17), i, units)));
  await engine.mutate(batch(1));
  assert.equal(started, 17);
  assert.equal(peak, 8);
  const before = await store.read(tx => tx.scan());
  inject = true;
  started = 0;
  await assert.rejects(engine.mutate(batch(2)), /partition unavailable/);
  assert.equal(active, 0);
  assert.equal(started, 8);
  assert.deepEqual(await store.read(tx => tx.scan()), before);
  inject = false;
  await engine.mutate(batch(2));
  assert.equal((await engine.check()).occurrences, 102);
});
