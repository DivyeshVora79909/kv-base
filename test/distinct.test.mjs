import test from 'node:test';
import assert from 'node:assert/strict';
import { createEngine, createMemoryStore, treeDistinct } from '../src/index.mjs';
import { catalog, tenant, entry, index } from './helpers/bulk-entries.mjs';

const scope = value => ({ tenant, index, partition: [value] });
async function populate(rows) {
  const engine = createEngine({ store: createMemoryStore(), catalog, tenant });
  await engine.mutate(rows.map(record => ({ type: 'put', record })));
  return (groups, options) =>
    engine.read(tx =>
      treeDistinct(
        {
          getMany: keys => {
            assert.ok(keys.every(key => key.startsWith('node/') || key.startsWith('root/')));
            return tx.getMany(keys);
          },
        },
        catalog,
        groups.map(scope),
        options,
      ),
    );
}

test('one iterator skips duplicate slots and equal tuples, lagging partitions jump over gaps', async () => {
  const rows = Array.from({ length: 1024 }, (_, i) => entry(i, 'a', 0));
  rows.push(entry(1024, 'a', 777), entry(1025, 'a', 1000), entry(1026, 'b', 777), entry(1027, 'b', 999));
  const read = await populate(rows);
  const options = { prefixLength: 1, limit: 20, maxReads: 65 };
  const { values, metrics } = await read(['a'], options);
  assert.deepEqual(values, [[0n], [777n], [1000n]]);
  assert.ok(metrics.reads < 65);
  assert.deepEqual((await read(['a', 'b'], options)).values, [[777n]]);
  assert.deepEqual((await read(['a', 'c'], options)).values, []);
  await assert.rejects(read(['a', 'b'], { ...options, maxReads: 2 }), { code: 'WORK_LIMIT' });
  await assert.rejects(read(['a'], { ...options, prefixLength: 3 }), { code: 'INVALID_READ' });
});

test('distinct prefix intersections match independent source sets across ties, limits and strict cuts', async () => {
  const groups = ['a', 'b', 'c'];
  const rows = Array.from({ length: 411 }, (_, i) =>
    entry(i, groups[Math.floor(i / 7) % 3], ((i * i + 11 * i) % 53) - 21),
  );
  const read = await populate(rows);
  for (const prefixLength of [1, 2]) {
    const key = r => [+r.data.at, +r.data.tie].slice(0, prefixLength);
    const compare = (a, b) => a[0] - b[0] || (a[1] ?? 0) - (b[1] ?? 0);
    const sets = groups.map(
      g => new Set(rows.filter(r => r.data.group === g).map(r => JSON.stringify(key(r)))),
    );
    for (const count of [1, 2, 3]) {
      const expected = [...sets[0]]
        .filter(k => sets.slice(0, count).every(s => s.has(k)))
        .map(k => JSON.parse(k))
        .sort(compare);
      assert.ok(expected.length > 5);
      for (const inclusive of [true, false]) {
        const lower = expected[2],
          upper = expected.at(-2);
        const range = {
          lower: { value: lower.map(String), inclusive },
          upper: { value: upper.map(String), inclusive },
        };
        const selected = expected.filter(
          k => compare(k, lower) >= (inclusive ? 0 : 1) && compare(k, upper) <= (inclusive ? 0 : -1),
        );
        for (const limit of [0, 1, 100]) {
          const result = await read(groups.slice(0, count), { prefixLength, range, limit });
          assert.deepEqual(
            result.values,
            selected.slice(0, limit).map(tuple => tuple.map(BigInt)),
          );
        }
      }
    }
  }
});
