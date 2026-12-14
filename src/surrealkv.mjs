import { mkdir, readdir } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join, resolve } from 'node:path';
import { error, localOptions, localStore } from './local-store.mjs';
import { kvFormat as format } from './values.mjs';

// Disjoint physical spaces. A scan of every application key still stops before receipts.
const marker = Buffer.of(0);
const version = Buffer.from('kv-base-surrealkv-1/' + format);
const data = (name) => Buffer.from('\x01' + name);
const receipt = (id) => Buffer.from('\x02' + id);
const physical = (tag, bytes) => Buffer.concat([Buffer.of(tag), bytes]);
const child = 'kv-base-surrealkv-v1';
const mismatch = () => error('STORAGE_FORMAT_MISMATCH', 'Expected a dedicated KV-Base SurrealKV directory');

export async function openSurrealKvStore(directory, options = {}) {
  const readOnly = localOptions(directory, options);
  let native;
  try {
    native = createRequire(import.meta.url)('../.local/surrealkv.node');
  } catch (cause) {
    throw error('SURREALKV_UNAVAILABLE', 'Build the SurrealKV binding with npm run build:surrealkv', cause);
  }

  // Do not ask the native opener to interpret an unrelated database or create
  // a replacement when an existing tree has lost its format key.
  const root = resolve(directory),
    path = join(root, child);
  if (!readOnly) await mkdir(root, { recursive: true, mode: 0o700 });
  const entries = await readdir(root, { withFileTypes: true });
  const fresh = entries.length === 0;
  if (fresh) {
    if (readOnly) throw mismatch();
    try {
      await mkdir(path, { mode: 0o700 });
    } catch (cause) {
      if (cause.code === 'EEXIST')
        throw error('STORAGE_CONFLICT', 'Concurrent database initialization', cause);
      throw cause;
    }
  } else if (entries.length !== 1 || entries[0].name !== child || !entries[0].isDirectory()) throw mismatch();

  let db;
  try {
    db = await native.openTree(path);
    db.begin();
    const [stored] = db.readMany([marker]);
    if (fresh && stored == null) {
      db.apply([marker], [version]);
      await db.commit();
    } else {
      db.rollback();
      if (!stored?.equals(version)) throw mismatch();
    }
  } catch (cause) {
    if (db) {
      db.rollback();
      await db.close();
    }
    if (!db && cause.message.includes('already locked by another process'))
      throw error('STORAGE_CONFLICT', 'SurrealKV directory is locked', cause);
    throw cause;
  }

  return localStore(
    Object.freeze({
      adapter: 'surrealkv',
      format,
      serialized: !readOnly,
      volatile: false,
      durable: true,
      readOnly,
      durability: 'Immediate',
      guards: 'Exclusive native directory lock and serialized callbacks',
      scans: 'Bounded SurrealKV byte range plus touched overlay merge',
    }),
    {
      reads: 'nativeReads',
      writes: 'nativeWrites',
      begin: () => db.begin(),
      rollback: () => db.rollback(),
      commit: () => db.commit(),
      close: () => db.close(),
      readMany: (names) => db.readMany(names.map(data)),
      receipt: (id) => db.readMany([receipt(id)])[0],
      *scan(start, end, limit) {
        const page = db.scan(physical(1, start), end ? physical(1, end) : Buffer.of(2), limit);
        for (let i = 0; i < page.length; i += 2) yield [page[i].toString('utf8', 1), page[i + 1]];
      },
      apply(edits, id, bytes) {
        const keys = edits.map(([name]) => data(name)),
          values = edits.map(([, value]) => value);
        if (id !== undefined) {
          keys.push(receipt(id));
          values.push(bytes);
        }
        db.apply(keys, values);
      },
    },
  );
}
