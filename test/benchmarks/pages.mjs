// Run the same first page and continuation against an archived src/ or the working tree.
import assert from 'node:assert/strict';
import { catalog as template, entry, tenant, index } from '../helpers/bulk-entries.mjs';

const api = await import(process.env.KV_BASE_BENCH_MODULE ?? '../../src/index.mjs');
const catalog = api.prepareCatalog(template.definition);
const storage = api.createMemoryStore();
let scans, scannedKeys;
const store = {
  ...storage,
  read: fn =>
    storage.read(async tx => {
      const result = await fn(tx);
      ({ scans, scannedKeys } = tx.inspect().metrics);
      return result;
    }),
};
const engine = api.createEngine({ catalog, store, tenant });
let inserted = 0;
for (const rows of [10000, 100000]) {
  for (; inserted < rows; inserted += 5000) {
    await engine.mutate(Array.from({ length: 5000 }, (_, j) => ({ type: 'put', record: entry(inserted + j) })));
  }
  const lower = rows - 150;
  const query = { index, partition: ['a'], range: { lower: { value: [String(lower), '0'] } }, limit: 99 };
  let cursor;
  for (let page = 0; page < 2; page++) {
    const start = performance.now();
    const result = await engine.window(query, cursor ? { cursor } : {});
    const ms = +(performance.now() - start).toFixed(2);
    cursor = result.cursor;
    assert.ok(cursor);
    const expected = Array.from({ length: query.limit }, (_, j) => {
      const rank = 2 * lower + page * query.limit + j;
      const i = Math.floor(rank / 2);
      return { sourceId: String(i), slot: rank % 2 ? 'two' : 'one', order: [BigInt(i), BigInt(i % 3)], rank };
    });
    assert.deepEqual(result.occurrences, expected);
    const { nodes, batches } = result.metrics;
    if (!process.env.KV_BASE_BENCH_MODULE) {
      assert.equal(scans, 0);
      assert.ok(nodes < query.limit + 6 * Math.ceil(Math.log2(rows * 2)));
    }
    console.log(
      JSON.stringify({
        rows,
        occurrences: result.total,
        page,
        returned: query.limit,
        nodes,
        batches,
        scans,
        scannedKeys,
        ms,
      }),
    );
  }
  assert.equal(engine.releaseCursor(cursor), true);
}
