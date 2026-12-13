// Run the same SQLite workload against the current source or a git archive.
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  causalDefinition,
  causalCalculations,
  causalAnchor,
  causalOutput,
  causalRecord,
  causalIndex,
} from '../../examples/causal.mjs';

const src = resolve(process.env.KV_BASE_BENCH_SRC ?? join(import.meta.dirname, '../../src'));
const { createEngine, prepareCatalog, openSqliteStore } = await import(join(src, 'index.mjs'));
const { sourceKey, rootKey } = await import(join(src, 'keys.mjs'));
const { encodeKvData } = await import(join(src, 'values.mjs'));
const { affectedSubscribers } = await import(join(src, 'routes.mjs'));
const dir = await mkdtemp(join(tmpdir(), 'kv-reactive-'));
const store = openSqliteStore(join(dir, 'reactive.db'));
const tenant = 't',
  width = Number(process.env.KV_BASE_BENCH_WIDTH ?? 96),
  readers = 32;
assert.ok(Number.isSafeInteger(width) && width > 0);
const calculations = causalCalculations(),
  original = calculations.derive.resolve;
calculations.derive.resolve = async (args) => {
  const p = await original(args);
  if (args.record.data.range) {
    p.reads[0].lower = { value: [0n] };
    p.reads[0].upper = { value: [BigInt(width)], inclusive: false };
    p.outputs[0].data.group = 'answers';
  }
  return p;
};
const catalog = prepareCatalog(causalDefinition, { calculations }),
  root = rootKey(catalog, { tenant, index: causalIndex, partition: ['shared'] });
let writes = 0;
const traced = {
  ...store,
  transact: (fn, opts) =>
    store.transact(
      (tx) =>
        fn({
          ...tx,
          set(k, v) {
            if (k === root) writes++;
            return tx.set(k, v);
          },
        }),
      opts,
    ),
};
const engine = createEngine({ store: traced, catalog, tenant });
const source = causalRecord('input', 'fact', { amount: '3', group: 'facts', at: '0' }),
  gate = causalAnchor('gate', ['input'], '0');
const outputs = Array.from({ length: width }, (_, i) =>
  causalAnchor('row' + i, [causalOutput('gate')], String(i + 1), { group: 'shared', at: String(i) }),
);
const subscribers = Array.from({ length: readers }, (_, i) =>
  causalAnchor('reader' + i, [], '1', { group: 'shared', range: true, at: String(i) }),
);
async function run(experiment, records, expected) {
  writes = 0;
  let changes;
  const start = performance.now();
  const { settlement, metrics } = await engine.mutate(
    records.map((record) => ({ type: 'put', record })),
    {
      beforeCommit: (event) => {
        changes = event.changes;
      },
    },
  );
  const elapsedMs = Math.round(performance.now() - start);
  const payloadBytes = changes.reduce(
    (n, c) => n + Buffer.byteLength(c.key) + (c.type === 'set' ? encodeKvData(c.value).length : 0),
    0,
  );
  const answer = await engine.read((tx) => tx.get(sourceKey(tenant, causalOutput('reader0'))));
  assert.equal(answer.data.amount, String(expected));
  const audit = await engine.check();
  assert.equal(audit.sources, 2 * (width + readers) + 3);
  const { gets, getMany, scans, scannedKeys, stagedWrites, sqlReads } = metrics.metrics;
  console.log(
    JSON.stringify({
      experiment,
      width,
      readers,
      elapsedMs,
      settlement,
      sharedRootWrites: writes,
      gets,
      getMany,
      scans,
      scannedKeys,
      stagedWrites,
      sqlReads,
      pointGuards: metrics.guards.filter((g) => g.type === 'point').length,
      finalWrites: changes.length,
      payloadBytes,
      audit,
    }),
  );
}

try {
  await run('initial', [source, gate, ...outputs, ...subscribers], 0);
  source.data.amount = '5';
  await run('unchanged-gate', [source], 0);
  gate.data.factor = '1';
  await run('enable', [gate], (5 * width * (width + 1)) / 2);
  source.data.amount = '7';
  await run('cascade', [source], (7 * width * (width + 1)) / 2);
  const points = outputs.map((r, i) => ({
    index: causalIndex,
    partition: ['shared'],
    order: [BigInt(i)],
    aggregate: 'total',
    sourceId: causalOutput(r.id),
    slot: 'main',
  }));
  const result = await engine.read((tx) => affectedSubscribers(tx, catalog, tenant, { points }));
  assert.equal(result.subscribers.length, readers);
  console.log(JSON.stringify({ experiment: 'route', width, readers, ...result.metrics }));
} finally {
  await store.close();
  await rm(dir, { recursive: true, force: true });
}
