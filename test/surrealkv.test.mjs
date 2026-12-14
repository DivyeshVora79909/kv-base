import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { existsSync } from 'node:fs';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile, readdir, cp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { openSurrealKvStore } from '../src/index.mjs';
import { registerDurableEngineConformance } from './helpers/durable-engine.mjs';
import { registerIdentityConformance, prepareIdentityFixture } from './helpers/identity-conformance.mjs';
import { registerKvConformance } from './helpers/kv-conformance.mjs';

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'kv-base-surrealkv-'));
  const handles = [];
  t.after(async () => {
    for (const handle of handles) await handle.close();
    await rm(dir, { recursive: true, force: true });
  });
  return {
    dir,
    async open(options) {
      const store = await openSurrealKvStore(dir, options);
      handles.push(store);
      return store;
    },
  };
}

if (!existsSync(new URL('../.local/surrealkv.node', import.meta.url))) {
  test('SurrealKV is opt-in and requires npm run build:surrealkv', async (t) => {
    const { open, dir } = await fixture(t);
    await assert.rejects(open(), { code: 'SURREALKV_UNAVAILABLE' });
    assert.deepEqual(await readdir(dir), []);
  });
} else {
  registerKvConformance(
    'SurrealKV',
    async (t) => {
      return (await fixture(t)).open();
    },
    { receipts: true },
  );

  test('SurrealKV refuses foreign directories and holds its lock until queued work finishes', async (t) => {
    const foreign = await fixture(t);
    await writeFile(join(foreign.dir, 'other'), 'foreign');
    await assert.rejects(foreign.open(), { code: 'STORAGE_FORMAT_MISMATCH' });
    assert.deepEqual(await readdir(foreign.dir), ['other']);
    const { open } = await fixture(t);
    await assert.rejects(open({ readOnly: true }), { code: 'STORAGE_FORMAT_MISMATCH' });
    const db = await open();
    await assert.rejects(open(), { code: 'STORAGE_CONFLICT' });
    const gate = Promise.withResolvers();
    const first = db.transact(async (tx) => {
      assert.deepEqual(await tx.scan({ prefix: 'n' }), []);
      await gate.promise;
      await tx.set('n', 1n);
    });
    const second = db.transact(async (tx) => tx.set('n', (await tx.get('n')) + 1n));
    const close = db.close();
    await assert.rejects(
      db.read(() => {}),
      { code: 'STORAGE_CLOSED' },
    );
    gate.resolve();
    await Promise.all([first, second, close]);
    const reader = await open({ readOnly: true });
    await assert.rejects(
      reader.transact(() => {}),
      { code: 'READ_ONLY' },
    );
    assert.equal(await reader.read((tx) => tx.get('n')), 2n);
  });

  test('SurrealKV never initializes over a missing or incompatible format marker', async (t) => {
    const { dir, open } = await fixture(t);
    const store = await open();
    await store.transact((tx) => tx.set('first', 1n));
    await store.close();
    const native = createRequire(import.meta.url)('../.local/surrealkv.node');
    const path = join(dir, 'kv-base-surrealkv-v1');
    for (const replacement of [Buffer.from('another codec'), null]) {
      const raw = await native.openTree(path);
      try {
        raw.begin();
        raw.apply([Buffer.of(0)], [replacement]);
        await raw.commit();
      } finally {
        await raw.close();
      }
      await assert.rejects(open(), { code: 'STORAGE_FORMAT_MISMATCH' });
      await assert.rejects(open({ readOnly: true }), { code: 'STORAGE_FORMAT_MISMATCH' });
    }
  });

  test('SurrealKV keeps record, receipt and format keys separate across disk flush and replay', async (t) => {
    const { open } = await fixture(t);
    const receipt = { id: '\0', digest: 'same' },
      db = await open();
    const keys = [
      '\0',
      '\0\0',
      '\x01',
      '\x02',
      '\u{10FFFF}',
      ...Array.from({ length: 512 }, (_, i) => 'k' + i),
    ];
    const sorted = keys.toSorted((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
    await assert.rejects(
      db.transact(
        async (tx) => {
          for (const key of keys) await tx.set(key, key);
          return 99n;
        },
        {
          receipt,
          afterCommit() {
            throw Error('lost ack');
          },
        },
      ),
      { code: 'COMMIT_UNKNOWN', receiptId: receipt.id },
    );
    await db.close();
    const reopened = await open();
    assert.equal(await reopened.transact(() => assert.fail('replayed'), { receipt }), 99n);
    await reopened.read(async (tx) => {
      assert.deepEqual(
        (await tx.scan()).map((row) => row.key),
        sorted,
      );
      assert.deepEqual(await tx.getMany([...keys, 'missing', keys[0]]), [...keys, undefined, keys[0]]);
      assert.deepEqual(await tx.scan({ gt: '\0', lte: '\0\0' }), [{ key: '\0\0', value: '\0\0' }]);
      assert.deepEqual(await tx.scan({ prefix: 'k', gte: 'z' }), []);
    });
    await reopened.transact(async (tx) => {
      await tx.delete(receipt.id);
      await tx.set('k3', 'changed');
    });
    await reopened.close();
    const final = await open();
    assert.deepEqual(await final.getReceipt(receipt.id), { ...receipt, result: 99n });
    assert.deepEqual(await final.read((tx) => tx.getMany(['k3', receipt.id])), ['changed', undefined]);
  });

  registerDurableEngineConformance('SurrealKV', async (t) => (await fixture(t)).open);

  registerIdentityConformance('SurrealKV', async (t, options) => {
    const dir = await mkdtemp(join(tmpdir(), 'kv-base-surrealkv-identity-'));
    const path = join(dir, 'current'),
      backup = join(dir, 'backup');
    return prepareIdentityFixture(t, options, {
      open: () => openSurrealKvStore(path),
      async physical() {
        const files = await readdir(path, { recursive: true, withFileTypes: true });
        return Buffer.concat(
          await Promise.all(
            files.filter((file) => file.isFile()).map((file) => readFile(join(file.parentPath, file.name))),
          ),
        );
      },
      async capture() {
        await cp(path, backup, { recursive: true });
        return backup;
      },
      async restore(snapshot) {
        await rm(path, { recursive: true });
        await cp(snapshot, path, { recursive: true });
      },
      cleanup: () => rm(dir, { recursive: true, force: true }),
    });
  });

  for (const phase of ['before', 'after'])
    test(
      `SurrealKV SIGKILL ${phase} commit recovers the matching receipt and data`,
      { timeout: 20000 },
      async (t) => {
        const { dir, open } = await fixture(t);
        const db = await open();
        await db.transact((tx) => tx.set('counter', 0n));
        await db.close();
        const child = fork(
          new URL('./fixtures/local-process.mjs', import.meta.url),
          [dir, phase, 'surrealkv'],
          { execArgv: [] },
        );
        const exit = once(child, 'exit');
        try {
          const [msg] = await Promise.race([once(child, 'message'), exit]);
          assert.deepEqual(msg, { event: 'ready' });
          await assert.rejects(open(), { code: 'STORAGE_CONFLICT' });
        } finally {
          child.kill('SIGKILL');
          assert.deepEqual(await exit, [null, 'SIGKILL']);
        }
        const recovered = await open(),
          done = phase === 'after';
        assert.deepEqual(
          await recovered.read((tx) => tx.getMany(['counter', 'new'])),
          done ? [1n, { value: 9n }] : [0n, undefined],
        );
        assert.deepEqual(
          await recovered.getReceipt('original-operation'),
          done ? { id: 'original-operation', digest: 'request-one', result: { value: 1n } } : undefined,
        );
      },
    );
}
