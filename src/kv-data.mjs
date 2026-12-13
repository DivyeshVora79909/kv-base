/** Detach adapter values; only fixed private ArrayBuffers are supported. */
export function copyKvData(value, onRootReference) {
  const detached = structuredClone(value),
    seen = new WeakSet();
  function check(item) {
    if (item === null || typeof item !== 'object') return;
    if (seen.has(item)) {
      if (item === detached) onRootReference?.();
      return;
    }
    seen.add(item);
    if (
      item instanceof SharedArrayBuffer ||
      (ArrayBuffer.isView(item) && item.buffer instanceof SharedArrayBuffer)
    ) {
      throw Object.assign(new Error('Shared memory is not supported in engine values'), {
        code: 'INVALID_VALUE',
      });
    }
    if (ArrayBuffer.isView(item)) {
      check(item.buffer);
      return;
    }
    if (item instanceof ArrayBuffer) {
      if (item.resizable)
        throw Object.assign(new Error('Resizable backing is not supported in engine values'), {
          code: 'INVALID_VALUE',
        });
      return;
    }
    if (item instanceof Map)
      for (const [key, entry] of item) {
        check(key);
        check(entry);
      }
    if (item instanceof Set) for (const entry of item) check(entry);
    for (const key of Object.getOwnPropertyNames(item)) check(item[key]);
  }
  check(detached);
  return detached;
}

export function checkKvKey(key) {
  if (typeof key !== 'string' || key.length === 0 || !key.isWellFormed()) {
    throw Object.assign(new Error('Keys must be nonempty well-formed Unicode strings'), {
      code: 'INVALID_KEY',
    });
  }
  return key;
}

export const compareKvKeys = (left, right) => Buffer.compare(Buffer.from(left), Buffer.from(right));

// Start at most width independent operations. Drain every sibling before
// reporting the first error in input order to the transaction owner.
export async function forBatches(items, width, run) {
  let batch = [],
    index = 0;
  const invoke = async (item, i) => run(item, i);
  async function finish() {
    const results = await Promise.allSettled(batch);
    const failure = results.find(result => result.status === 'rejected');
    if (failure) throw failure.reason;
    batch = [];
  }
  for (const item of items) {
    batch.push(invoke(item, index++));
    if (batch.length === width) await finish();
  }
  if (batch.length) await finish();
}

/** Bound simultaneous point reads without losing positional absence evidence. */
export async function readBatches(tx, keys) {
  const values = [];
  for (let start = 0; start < keys.length; start += 128) {
    const batch = keys.slice(start, start + 128);
    const rows = await tx.getMany(batch);
    if (!Array.isArray(rows) || rows.length !== batch.length)
      throw Object.assign(Error('Incomplete point read'), { code: 'CORRUPT_STATE' });
    values.push(...rows);
  }
  return values;
}

// A transaction retains one value per key. Index just the names on demand
// so repeated prefix probes never enumerate unrelated staged mutations.
// New keys join sorted runs of geometrically decreasing size. Replacing a
// value or staging a deletion under a known key needs no index edits.
export class WriteOverlay extends Map {
  #pending = [];
  #runs = [];

  set(key, entry) {
    if (!this.has(key)) this.#pending.push(key);
    return super.set(key, entry);
  }

  #index() {
    if (!this.#pending.length) return;
    const run = this.#pending.map(key => ({ key, bytes: Buffer.from(key) }));
    this.#pending = [];
    while (this.#runs.length && this.#runs.at(-1).length < 2 * run.length) {
      for (const item of this.#runs.pop()) run.push(item);
    }
    run.sort((a, b) => Buffer.compare(a.bytes, b.bytes));
    this.#runs.push(run);
  }

  scan(range, metrics) {
    const { prefix = '', gt, gte, lt, lte, limit } = range;
    const edits = [];
    let removed = 0;
    if (this.size && limit) {
      this.#index();
      const start = Buffer.from(
        [prefix, gt, gte]
          .filter(v => v !== undefined)
          .sort(compareKvKeys)
          .at(-1),
      );
      const upper = lt === undefined ? lte : lte === undefined || compareKvKeys(lt, lte) <= 0 ? lt : lte;
      const end = upper === undefined ? undefined : Buffer.from(upper);
      for (const run of this.#runs) {
        let lo = 0,
          hi = run.length;
        while (lo < hi) {
          const mid = lo + Math.floor((hi - lo) / 2);
          if (Buffer.compare(run[mid].bytes, start) < 0) lo = mid + 1;
          else hi = mid;
        }
        // Once this run alone supplies a full page, no later key in it
        // (including a deletion) can change that page.
        let live = 0;
        for (let i = lo; i < run.length && live < limit; i++) {
          const { key, bytes } = run[i];
          if (!key.startsWith(prefix) || key === lt || (end && Buffer.compare(bytes, end) > 0)) break;
          if (key === gt) continue;
          const entry = this.get(key);
          edits.push([key, entry]);
          if (entry.exists) live++;
          else removed++;
        }
      }
    }
    metrics.scannedKeys += edits.length;
    return {
      // Only matching deletions can consume committed page positions.
      amount: limit + removed,
      merge(rows) {
        for (const [key, entry] of edits)
          if (entry.exists) rows.set(key, entry.value);
          else rows.delete(key);
        return [...rows]
          .sort(([a], [b]) => compareKvKeys(a, b))
          .slice(0, limit)
          .map(([key, value]) => ({ key, value: copyKvData(value) }));
      },
    };
  }
}
