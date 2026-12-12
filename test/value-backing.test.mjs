import test from 'node:test';
import assert from 'node:assert/strict';
import { serialize } from 'node:v8';
import { DatabaseSync } from 'node:sqlite';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { encodeKvData, decodeKvData } from '../src/values.mjs';
import { openSqliteStore } from '../src/sqlite.mjs';
import { openFoundationDbStore } from '../src/foundationdb.mjs';
const clusterFile = process.env.KV_BASE_FDB_CLUSTER_FILE, skip = clusterFile ? false : 'Selected real FDB cluster required';
const names = ['Int8Array', 'Uint8Array', 'Uint8ClampedArray', 'Int16Array', 'Uint16Array', 'Int32Array', 'Uint32Array', 'Float16Array', 'Float32Array', 'Float64Array', 'BigInt64Array', 'BigUint64Array'];
function graph(viewFirst = false) {
  const buffer = new ArrayBuffer(128); new Uint8Array(buffer).set(Array.from({ length: 128 }, (_, i) => i));
  const views = names.filter(name => typeof globalThis[name] === 'function').map(name => new globalThis[name](buffer, 32, 2)), data = new DataView(buffer, 35, 17);
  const result = viewFirst ? { views, data, buffer } : { buffer, views, data }; result.duplicate = views[0]; result.map = new Map([[buffer, views], [data, buffer]]); result.self = result; return result;
}
function check(actual) {
  assert.equal(actual.self, actual); assert.equal(actual.duplicate, actual.views[0]); assert.equal(actual.map.get(actual.buffer), actual.views); assert.equal(actual.map.get(actual.data), actual.buffer);
  assert.deepEqual([...new Uint8Array(actual.buffer)], Array.from({ length: 128 }, (_, i) => i));
  for (const view of actual.views) { assert.equal(view.buffer, actual.buffer); assert.equal(view.byteOffset, 32); assert.equal(view.length, 2); }
  assert.equal(actual.data.buffer, actual.buffer); assert.equal(actual.data.byteOffset, 35); assert.equal(actual.data.byteLength, 17);
}
function exactGraph() { const cycle = { exact: 900719925474099312345678901n }; cycle.self = cycle; return { cycle, bytes: Uint8Array.from([0, 255, 128, 7]), map: new Map([['exact', 6n]]) }; }
function checkExact(value) { assert.equal(value.cycle.self, value.cycle); assert.equal(value.cycle.exact, 900719925474099312345678901n); assert.deepEqual([...value.bytes], [0, 255, 128, 7]); assert.deepEqual(value.map, new Map([['exact', 6n]])); }

test('value codec preserves every available fixed typed view and graph identity in either traversal order', () => {
  for (const viewFirst of [false, true]) {
    const source = graph(viewFirst), encoded = encodeKvData(source); new Uint8Array(source.buffer).fill(255); const restored = decodeKvData(encoded); check(restored); assert.notEqual(restored.buffer, source.buffer);
    restored.data.setUint8(0, 222); assert.equal(new Uint8Array(restored.views[0].buffer)[35], 222); check(decodeKvData(encoded));
  }
});

test('the tagged codec round trips exact values and rejects untagged or truncated bytes', () => {
  const value = { ...exactGraph(), date: new Date(1700000000000), expression: /source+/giu, set: new Set([9n, 'literal']), marker: { protocol: 'kv-base-value-2', type: 'DataView' } };
  const read = decodeKvData(encodeKvData(value));
  checkExact(read);
  assert.equal(read.date.getTime(), 1700000000000);
  assert.equal(read.expression.source, 'source+');
  assert.equal(read.expression.flags, 'giu');
  assert.deepEqual(read.set, new Set([9n, 'literal']));
  assert.deepEqual(read.marker, value.marker);
  assert.throws(() => decodeKvData(serialize(value)), {code:'INVALID_VALUE'});
  assert.throws(() => decodeKvData(encodeKvData(graph()).subarray(0, 20)));
});

const receipt = {id:'original', digest:'request'};
const untaggedReceipt = () => serialize({...receipt,result:exactGraph()});

test('SQLite rejects untagged data and receipts without replaying a transaction', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'kv-value-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const filename = join(directory, 'state.sqlite');
  const store = openSqliteStore(filename);
  try { await store.transact(tx => tx.set('good', graph(true))); } finally { await store.close(); }
  const native = new DatabaseSync(filename);
  try {
    native.prepare('INSERT INTO kv(k,v) VALUES(?,?)').run(Buffer.from('bad'), serialize(exactGraph()));
    native.prepare('INSERT INTO receipts(k,v) VALUES(?,?)').run(Buffer.from(receipt.id), untaggedReceipt());
  } finally { native.close(); }
  const reopened = openSqliteStore(filename);
  t.after(()=>reopened.close());
  check(await reopened.read(tx => tx.get('good')));
  await assert.rejects(reopened.read(tx => tx.get('bad')), {code:'CORRUPT_STATE'});
  await assert.rejects(reopened.getReceipt(receipt.id), {code:'CORRUPT_STATE'});
  await assert.rejects(reopened.transact(()=>assert.fail('must not replay'), {receipt}), {code:'CORRUPT_STATE'});
});

test('FoundationDB restore rejects untagged data or receipts before writing and preserves valid bytes', { skip }, async t => {
  const store = await openFoundationDbStore({clusterFile, prefix:'values-'+randomUUID()});
  t.after(()=>store.close());
  await store.transact(async tx => { await tx.set('value', graph(true)); return exactGraph(); }, {receipt});
  const checkpoint = await store.captureCheckpoint();
  const target = await openFoundationDbStore({clusterFile, prefix:'restore-'+randomUUID()});
  t.after(()=>target.close());
  const empty = await target.captureCheckpoint();
  for(const [tag,bytes] of [[0,serialize(graph())],[1,untaggedReceipt()]]) {
    const rows = checkpoint.rows.map(([key,value])=>[key,key[0]===tag?bytes:value]);
    await assert.rejects(target.restoreCheckpoint({...checkpoint,rows}),{code:'CORRUPT_STATE'});
    assert.deepEqual(await target.captureCheckpoint(), empty);
  }
  await target.restoreCheckpoint(checkpoint);
  assert.deepEqual(await target.captureCheckpoint(), checkpoint);
  check(await target.read(tx=>tx.get('value')));
  checkExact((await target.getReceipt(receipt.id)).result);
  checkExact(await target.transact(()=>assert.fail('receipt must recover'), {receipt}));
});
