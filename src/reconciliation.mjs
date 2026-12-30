import { setImmediate as yieldTurn } from 'node:timers/promises';

// A host page includes progress even when the tenant has no populated roots.
export const discoveryPage = Symbol('discovery page');

// Synchronous inventories fill one page at a time. With an asynchronous
// provider, publish a partial page if the next item waits on I/O. Keep just
// one iterator read in flight. Host pages already carry their own boundary.
export async function* discoveryBatches(source, limit, signal) {
  const asyncIterator = source[Symbol.asyncIterator]?.();
  const iterator = asyncIterator ?? source[Symbol.iterator]();
  let entries = [],
    pending,
    deadline,
    done = false;
  function take() {
    const page = { entries };
    entries = [];
    deadline = undefined;
    return page;
  }
  try {
    while (!signal.aborted) {
      let step;
      if (asyncIterator) {
        pending ??= iterator.next();
        step = entries.length ? await Promise.race([pending, (deadline ??= yieldTurn())]) : await pending;
        if (step === undefined) {
          yield take();
          continue;
        }
        pending = undefined;
      } else step = iterator.next();
      if (step.done) {
        done = true;
        if (entries.length) yield take();
        return;
      }
      const entry = step.value;
      if (entry[discoveryPage]) {
        if (entries.length) yield take();
        yield entry;
      } else {
        entries.push(entry);
        if (entries.length === limit) yield take();
      }
    }
  } finally {
    if (!done) await iterator.return?.();
  }
}

// Walks never overlap. Only publication of one bounded batch enters the
// scheduler's serialized section. A manual caller can finish a paced pass now.
export function reconciliation({ walk, report, maxSuperseded = Infinity }) {
  let running,
    current,
    timer,
    interval,
    stopped = false;
  let previous = 0,
    completedAt = null,
    number = 0;
  const progress = () => ({
    running: !!running,
    pass: number,
    completedAt,
    complete: false,
    ...current?.stats,
  });
  function schedule(delay) {
    if (!interval || stopped) return;
    timer = setTimeout(() => begin(false), Math.max(1, delay));
    timer.unref();
  }
  function begin(manual = true) {
    if (stopped) return Promise.reject(Object.assign(Error('Scheduler stopped'), { code: 'SERVICE_CLOSED' }));
    if (running) {
      if (manual) current.expedite();
      return running;
    }
    clearTimeout(timer);
    const controller = new AbortController(),
      started = performance.now();
    const stats = { tenants: 0, roots: 0, failed: 0, removed: 0, batches: 0, complete: false };
    let paced = !manual && previous > 0,
      release,
      units = 0,
      firstUnits = 0;
    const pass = (current = {
      id: ++number,
      stats,
      signal: controller.signal,
      newer: new Set(),
      expedite() {
        paced = false;
        release?.();
      },
      abort() {
        controller.abort();
        pass.expedite();
      },
      async checkpoint(work) {
        units += work;
        firstUnits ||= work;
        stats.batches++;
        // Yield to I/O even on fast in-memory stores. Charge actual time
        // spent on storage, index edits and foreground work against the delay.
        await yieldTurn();
        if (!paced || units >= previous || stopped) return;
        const delay = (interval * units) / previous - (performance.now() - started);
        if (delay > 1)
          await new Promise(resolve => {
            const wait = setTimeout(resolve, delay);
            wait.unref();
            release = () => {
              clearTimeout(wait);
              resolve();
            };
          });
        release = undefined;
      },
    });
    running = Promise.resolve()
      .then(() => walk(pass))
      .catch(error => {
        if (!stopped) {
          stats.discoveryError = error?.code ?? 'DISCOVERY_ERROR';
          report(error);
        }
      })
      .then(() => {
        const { roots, failed, discoveryError } = stats;
        stats.complete = !stopped && !failed && !discoveryError;
        stats.durationMs = Math.round(performance.now() - started);
        if (stats.complete) completedAt = Date.now();
        if (!discoveryError) previous = units;
        pass.newer.clear();
        running = undefined;
        // Start-to-start target. Avoid a second full interval after a long pass.
        const delay = paced
          ? interval - stats.durationMs
          : previous && !discoveryError
            ? (interval * firstUnits) / previous
            : interval;
        schedule(delay);
        return discoveryError ? { roots, failed, discoveryError } : { roots, failed };
      });
    return running;
  }
  return {
    progress,
    reconcile: () => begin(true),
    supersede(id, group) {
      if (!running) return;
      if (group) group.newer = current.id;
      if (current.newer.size < maxSuperseded) current.newer.add(id);
      // After the tombstone budget fills, protect still-attached groups by
      // stamp. Reread later candidates in case an absent key was deleted.
      else current.reread = true;
    },
    start(ms) {
      interval = ms;
      if (!number) begin(false);
      else if (!running) schedule(ms);
    },
    async stop() {
      stopped = true;
      clearTimeout(timer);
      if (running) {
        current.abort();
        await running;
      }
    },
  };
}
