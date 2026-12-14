import { DatabaseSync } from 'node:sqlite';
import { localOptions, localStore, error } from './local-store.mjs';
import { kvFormat as format } from './values.mjs';

const conflict = (cause) => [5, 6].includes(cause?.errcode & 0xff);
/** Persistent local KV transactions. Writable handles reserve the SQLite writer
 * before every read/write callback, including awaits. Busy conflicts are definite
 * rejection; this adapter supplies no optimistic or distributed concurrency. */
export function openSqliteStore(filename, options = {}) {
  const readOnly = localOptions(filename, options),
    db = new DatabaseSync(filename, { readOnly });
  try {
    db.exec('PRAGMA busy_timeout=0');
    const version = db.prepare('PRAGMA user_version').get().user_version;
    if (version !== 0 && version !== 1) throw error('STORAGE_FORMAT_MISMATCH', 'Unsupported storage format');
    if (version === 0) {
      if (readOnly || db.prepare("SELECT name FROM sqlite_master WHERE type='table'").all().length)
        throw error('STORAGE_FORMAT_MISMATCH', 'Unrecognized database');
      db.exec('BEGIN IMMEDIATE');
      try {
        db.exec(
          'CREATE TABLE kv(k BLOB PRIMARY KEY NOT NULL,v BLOB NOT NULL) WITHOUT ROWID;CREATE TABLE receipts(k BLOB PRIMARY KEY NOT NULL,v BLOB NOT NULL) WITHOUT ROWID;CREATE TABLE kv_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL) WITHOUT ROWID;PRAGMA user_version=1',
        );
        db.prepare('INSERT INTO kv_meta VALUES(?,?)').run('format', format);
        db.exec('COMMIT');
      } catch (cause) {
        try {
          db.exec('ROLLBACK');
        } catch {}
        throw cause;
      }
    }
    if (db.prepare('SELECT v FROM kv_meta WHERE k=?').get('format')?.v !== format)
      throw error('STORAGE_FORMAT_MISMATCH', 'Unsupported value codec');
    if (!readOnly) {
      const mode = db.prepare('PRAGMA journal_mode=WAL').get().journal_mode;
      if (mode !== 'wal') throw error('INVALID_STORAGE', 'WAL is required');
      db.exec('PRAGMA synchronous=FULL');
    }
  } catch (cause) {
    db.close();
    if (conflict(cause)) throw error('STORAGE_CONFLICT', 'Database is locked', cause);
    throw cause;
  }
  const get = db.prepare('SELECT v FROM kv WHERE k=?'),
    put = db.prepare('INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v'),
    remove = db.prepare('DELETE FROM kv WHERE k=?');
  const receiptGet = db.prepare('SELECT v FROM receipts WHERE k=?'),
    receiptPut = db.prepare('INSERT INTO receipts(k,v) VALUES(?,?)');
  const capabilities = Object.freeze({
    serialized: !readOnly,
    volatile: false,
    durable: true,
    adapter: 'node:sqlite',
    format,
    readOnly,
    journal: 'WAL',
    synchronous: readOnly ? 'writer configuration owned by writable handle' : 'FULL',
    scans: 'indexed SQLite BLOB key bounds plus touched overlay merge',
    guards: readOnly
      ? 'coherent SQLite read snapshot; concurrent writer exclusion is not claimed'
      : 'BEGIN IMMEDIATE excludes concurrent writable adapter transactions; point/absence/range evidence retained',
  });
  return localStore(capabilities, {
    reads: 'sqlReads',
    writes: 'sqlWrites',
    conflict,
    begin: () => db.exec(readOnly ? 'BEGIN' : 'BEGIN IMMEDIATE'),
    readMany: (names) => names.map((name) => get.get(Buffer.from(name))?.v),
    receipt: (id) => receiptGet.get(Buffer.from(id))?.v,
    *scan(start, end, amount) {
      let sql = 'SELECT k,v FROM kv WHERE k>=?',
        params = [start];
      if (end) {
        sql += ' AND k<?';
        params.push(end);
      }
      sql += ' ORDER BY k';
      if (amount !== Infinity) {
        sql += ' LIMIT ?';
        params.push(Math.min(Number.MAX_SAFE_INTEGER, amount));
      }
      for (const row of db.prepare(sql).iterate(...params)) yield [Buffer.from(row.k).toString(), row.v];
    },
    apply(edits, id, bytes) {
      for (const [name, value] of edits) {
        const key = Buffer.from(name);
        if (value === null) remove.run(key);
        else put.run(key, value);
      }
      if (id !== undefined) receiptPut.run(Buffer.from(id), bytes);
    },
    commit: () => db.exec('COMMIT'),
    rollback: () => db.exec('ROLLBACK'),
    close: () => db.close(),
  });
}
