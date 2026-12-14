import { AsyncLocalStorage } from 'node:async_hooks';
import { copyKvData as copy, checkKvKey, WriteOverlay } from './kv-data.mjs';
import { prepareKvWrite, encodeKvData, decodeKvData, sameKvData } from './values.mjs';

const context = new AsyncLocalStorage();
export const error = (code, message, cause) =>
  Object.assign(new Error(message, cause ? { cause } : undefined), { code });
function fields(value, allowed) {
  if (!value || typeof value !== 'object' || ![Object.prototype, null].includes(Object.getPrototypeOf(value)))
    throw error('INVALID_OPTIONS', 'Expected ordinary options');
  for (const name of Reflect.ownKeys(value)) {
    const d = Object.getOwnPropertyDescriptor(value, name);
    if (typeof name !== 'string' || !allowed.includes(name) || !d.enumerable || !Object.hasOwn(d, 'value'))
      throw error('INVALID_OPTIONS', 'Invalid option descriptor');
  }
}
function decode(value) {
  try {
    return decodeKvData(value);
  } catch (cause) {
    throw error('CORRUPT_STATE', 'Invalid persisted value', cause);
  }
}
function range(options = {}) {
  fields(options, ['prefix', 'gte', 'gt', 'lte', 'lt', 'limit']);
  const result = {};
  for (const name of ['prefix', 'gte', 'gt', 'lte', 'lt'])
    if (options[name] !== undefined)
      result[name] = name === 'prefix' && options[name] === '' ? '' : checkKvKey(options[name]);
  const limit = options.limit ?? Infinity;
  if (limit !== Infinity && (!Number.isSafeInteger(limit) || limit < 0))
    throw error('INVALID_RANGE', 'Invalid scan limit');
  return { ...result, limit };
}
function prefixEnd(bytes) {
  const end = Buffer.from(bytes);
  for (let i = end.length - 1; i >= 0; i--)
    if (end[i] < 255) {
      end[i]++;
      return end.subarray(0, i + 1);
    }
}
function receiptSpec(value) {
  fields(value, ['id', 'digest']);
  if (Object.keys(value).length !== 2) throw error('INVALID_RECEIPT', 'Receipt requires id and digest');
  return { id: checkKvKey(value.id), digest: checkKvKey(value.digest) };
}
function storedReceipt(blob, id) {
  const value = decode(blob);
  if (
    !value ||
    Object.keys(value).length !== 3 ||
    value.id !== id ||
    typeof value.digest !== 'string' ||
    !Object.hasOwn(value, 'result')
  )
    throw error('CORRUPT_STATE', 'Invalid receipt');
  return value;
}

// Both embedded drivers have byte-ordered keys. The immediate byte successor
// of an exact key is that key followed by NUL (including for keys ending in NUL).
function bounds(r) {
  let start = Buffer.from(r.prefix ?? ''),
    end = prefixEnd(start);
  for (const name of ['gt', 'gte', 'lt', 'lte']) {
    if (r[name] === undefined) continue;
    const value = Buffer.from(r[name] + (name === 'gt' || name === 'lte' ? '\0' : ''));
    if (name[0] === 'g') {
      if (value.compare(start) > 0) start = value;
    } else if (!end || value.compare(end) < 0) end = value;
  }
  return { start, end };
}

export function localOptions(path, options) {
  fields(options, ['readOnly']);
  if (
    typeof path !== 'string' ||
    !path.length ||
    path.includes('\0') ||
    path === ':memory:' ||
    !path.isWellFormed() ||
    (options.readOnly !== undefined && typeof options.readOnly !== 'boolean')
  )
    throw error('INVALID_STORAGE', 'Expected a persistent path and typed options');
  return options.readOnly ?? false;
}

// The driver holds its native transaction from begin through commit or rollback.
// Queue callbacks including awaits. Never retry application code implicitly.
export function localStore(capabilities, driver) {
  const { readOnly } = capabilities;
  const { conflict = () => false, reads, writes } = driver;
  const identity = Symbol(capabilities.adapter);
  let queue = Promise.resolve(),
    closing;
  function run(callback, options, readonly) {
    if (context.getStore()?.has(identity))
      return Promise.reject(error('NESTED_TRANSACTION', 'Same-store nested transactions are unsupported'));
    if (closing) return Promise.reject(error('STORAGE_CLOSED', 'Store is closing or closed'));
    if (typeof callback !== 'function')
      return Promise.reject(error('INVALID_CALLBACK', 'Expected a callback'));
    let fixed;
    try {
      fields(options, ['beforeCommit', 'afterCommit', 'receipt', 'verifyReplay']);
      for (const name of ['beforeCommit', 'afterCommit', 'verifyReplay'])
        if (options[name] !== undefined && typeof options[name] !== 'function')
          throw error('INVALID_OPTIONS', 'Expected callback');
      fixed = {
        ...options,
        ...(options.receipt === undefined ? {} : { receipt: receiptSpec(options.receipt) }),
      };
    } catch (cause) {
      return Promise.reject(cause);
    }
    if (readOnly && !readonly) return Promise.reject(error('READ_ONLY', 'Store is read-only'));
    const parents = context.getStore() ?? new Set();
    const task = queue.then(() =>
      context.run(new Set([...parents, identity]), async () => {
        const overlay = new WriteOverlay(),
          base = new Map(),
          points = new Map(),
          ranges = [];
        const metrics = {
          gets: 0,
          getMany: 0,
          scans: 0,
          scannedKeys: 0,
          stagedWrites: 0,
          [reads]: 0,
          [writes]: 0,
        };
        let open = true,
          begun = false,
          committed = false,
          commitAttempted = false;
        const assertOpen = () => {
          if (!open) throw error('TRANSACTION_CLOSED', 'Transaction is closed');
        };
        function preload(names) {
          if (!names.length) return;
          metrics[reads] += names.length;
          const blobs = driver.readMany(names);
          if (blobs.length !== names.length) throw error('CORRUPT_STATE', 'Incomplete native batch');
          names.forEach((name, i) =>
            base.set(name, blobs[i] == null ? { exists: false } : { exists: true, value: decode(blobs[i]) }),
          );
        }
        function load(name) {
          if (!base.has(name)) preload([name]);
          return base.get(name);
        }
        function guard(name) {
          checkKvKey(name);
          if (!points.has(name)) points.set(name, { type: 'point', key: name, exists: load(name).exists });
        }
        const current = (name) => overlay.get(name) ?? load(name);
        const read = (name) => {
          guard(name);
          const value = current(name);
          return value.exists ? copy(value.value) : undefined;
        };
        function facade(forceReadonly = false) {
          return Object.freeze({
            async get(name) {
              assertOpen();
              metrics.gets++;
              return read(name);
            },
            async getMany(names) {
              assertOpen();
              if (!Array.isArray(names)) throw error('INVALID_KEYS', 'Expected keys');
              names.forEach(checkKvKey);
              metrics.getMany++;
              preload([...new Set(names.filter((name) => !base.has(name)))]);
              return names.map(read);
            },
            async set(name, value) {
              assertOpen();
              if (readonly || forceReadonly) throw error('READ_ONLY', 'Cannot write in a read transaction');
              checkKvKey(name);
              if (value === undefined) throw error('INVALID_VALUE', 'Undefined denotes absence');
              const entry = prepareKvWrite(value);
              guard(name);
              overlay.set(name, entry);
              metrics.stagedWrites++;
            },
            async delete(name) {
              assertOpen();
              if (readonly || forceReadonly) throw error('READ_ONLY', 'Cannot write in a read transaction');
              guard(name);
              overlay.set(name, { exists: false });
              metrics.stagedWrites++;
            },
            async scan(options = {}) {
              assertOpen();
              const r = range(options);
              ranges.push({ type: 'range', ...r });
              metrics.scans++;
              const page = overlay.scan(r, metrics),
                { start, end } = bounds(r),
                rows = new Map();
              if (page.amount > 0 && (!end || start.compare(end) < 0)) {
                metrics[reads]++;
                for (const [name, bytes] of driver.scan(start, end, page.amount)) {
                  metrics.scannedKeys++;
                  rows.set(name, decode(bytes));
                }
              }
              return page.merge(rows);
            },
            inspect() {
              assertOpen();
              return copy({
                metrics: { ...metrics, touchedEntries: overlay.size },
                guards: [...points.values(), ...ranges],
              });
            },
          });
        }
        try {
          driver.begin();
          begun = true;
          if (fixed.receipt) {
            metrics[reads]++;
            const prior = driver.receipt(fixed.receipt.id);
            if (prior != null) {
              const value = storedReceipt(prior, fixed.receipt.id);
              if (value.digest !== fixed.receipt.digest)
                throw error('RECEIPT_MISMATCH', 'Operation identity has another digest');
              if (fixed.verifyReplay) await fixed.verifyReplay(facade(true), copy(value));
              open = false;
              await driver.commit();
              committed = true;
              return copy(value.result);
            }
          }
          const result = await callback(facade());
          const changes = [];
          for (const [name, entry] of overlay) {
            const previous = load(name);
            if (entry.exists) {
              if (!previous.exists || !sameKvData(previous.value, entry.value))
                changes.push({ type: 'set', key: name, value: entry.value });
            } else if (previous.exists) changes.push({ type: 'delete', key: name });
          }
          const receipt = fixed.receipt ? { ...fixed.receipt, result: copy(result) } : undefined,
            receiptBytes = receipt ? encodeKvData(receipt) : undefined;
          open = false;
          if (changes.length || receipt) {
            driver.apply(
              changes.map((c) => [c.key, overlay.get(c.key).bytes ?? null]),
              receipt?.id,
              receiptBytes,
            );
            metrics[writes] += changes.length + (receipt ? 1 : 0);
          }
          if (fixed.beforeCommit) await fixed.beforeCommit({ changes: copy(changes) });
          commitAttempted = true;
          await driver.commit();
          committed = true;
          if (fixed.afterCommit) await fixed.afterCommit({ receipt: receipt ? copy(receipt) : undefined });
          return result;
        } catch (cause) {
          if (committed || (commitAttempted && !conflict(cause))) {
            const failure = error(
              'COMMIT_UNKNOWN',
              'Commit outcome requires original receipt recovery',
              cause,
            );
            if (fixed.receipt) failure.receiptId = fixed.receipt.id;
            throw failure;
          }
          if (conflict(cause)) throw error('STORAGE_CONFLICT', 'Database is locked', cause);
          throw cause;
        } finally {
          open = false;
          if (begun && !committed)
            try {
              driver.rollback();
            } catch {}
        }
      }),
    );
    queue = task.catch(() => {});
    return task;
  }
  async function close() {
    if (context.getStore()?.has(identity))
      throw error('NESTED_TRANSACTION', 'Cannot close within its transaction');
    return (closing ??= queue.then(() => driver.close()));
  }
  const store = Object.freeze({
    capabilities,
    transact: (callback, options = {}) => run(callback, options, false),
    read: (callback) => run(callback, {}, true),
    getReceipt: (id) =>
      run(
        () => {
          const bytes = driver.receipt(checkKvKey(id));
          return bytes == null ? undefined : storedReceipt(bytes, id);
        },
        {},
        true,
      ),
    close,
  });
  return store;
}
