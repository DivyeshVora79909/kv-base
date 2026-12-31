import { isDeepStrictEqual } from 'node:util';
import { setImmediate as yieldTurn } from 'node:timers/promises';
import { reconciliation, discoveryBatches } from './reconciliation.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { rootKey, physicalRootKey, readPhysicalHeader } from './keys.mjs';
import { countThrough } from './tree.mjs';
import { checkHostBudget, matchesCondition } from './feedback-controller.mjs';
import { advisoryPlacement } from './placement.mjs';
import { readRetry, retryAfter, finishRetry } from './queue-retry.mjs';
import { rootWindow, retryWindow } from './root-window.mjs';
import { rootIndexes } from './root-indexes.mjs';
import { canonical, decodeDomain, fail } from './values.mjs';

// The tenant host can hand over an already-read header in a complete discovery pass.
export const scannedRoot = Symbol('scanned root');
export const knownRoot = Symbol('known queue route');
const positive = n => Number.isSafeInteger(n) && n > 0;
const invalid = () => fail('INVALID_SCHEDULE', 'Invalid root schedule or budget');
const maxTimer = 2147483647;
// Preserve the usual number API while keeping larger counts and dates exact.
const metric = v => v !== null && v >= Number.MIN_SAFE_INTEGER && v <= Number.MAX_SAFE_INTEGER ? Number(v) : v;

// Conditions on a host snapshot control admission only. They never replace
// transactional job eligibility, quota and lease checks in the handler.
function admission(when) {
  if (when === undefined) return;
  function entries(value) {
    if (!value || typeof value !== 'object' || ![null, Object.prototype].includes(Object.getPrototypeOf(value))) invalid();
    return Reflect.ownKeys(value).map(name => {
      const entry = Object.getOwnPropertyDescriptor(value, name);
      if (!entry.enumerable || !Object.hasOwn(entry, 'value')) invalid();
      return [name, entry.value];
    });
  }
  for (const [name, condition] of entries(when)) {
    if (!['cpuAvailable', 'memoryAvailable', 'now'].includes(name)) invalid();
    const terms = typeof condition === 'number' ? [['eq', condition]] : entries(condition);
    if (!terms.length) invalid();
    for (const [op, target] of terms) {
      if (!['gt', 'gte', 'lt', 'lte', 'eq', 'neq'].includes(op)) invalid();
      if (name === 'now' ? !Number.isSafeInteger(target) || target < 0
        : !Number.isFinite(target) || target < 0 || target > 1) invalid();
    }
  }
  return structuredClone(when);
}

function permits(when, system, now) {
  if (!when) return true;
  for (const [field, condition] of Object.entries(when)) {
    const value = field === 'now' ? now : system[field];
    if (field !== 'now' && (!Number.isFinite(value) || value < 0 || value > 1)) return false;
    if (!matchesCondition(value, condition, now)) return false;
  }
  return true;
}

function subscription({
  engine,
  index,
  partition,
  resource,
  lane = 'execution',
  run,
  priority = 0,
  due = 'nextDue',
  maxWorkers,
  admitWhen,
  [scannedRoot]: header,
} = {}) {
  if (
    (header === undefined && typeof engine?.subscribeIndex !== 'function') ||
    typeof engine?.read !== 'function' ||
    typeof run !== 'function' ||
    (lane !== 'execution' && lane !== 'webhook') ||
    !Number.isSafeInteger(priority) ||
    (maxWorkers !== undefined && !positive(maxWorkers))
  )
    invalid();
  decodeDomain('id', resource);
  const { view, contract, signature } = resolveIndex(engine.catalog, index);
  const minimum = contract.aggregates[due];
  if (minimum?.monoid !== 'min' || contract.inputs[minimum.input] !== 'integer') invalid();
  const values = decodeDomain(contract.partition, partition),
    id = rootKey(engine.catalog, { tenant: engine.tenant, view, partition: values });
  return {
    id,
    engine,
    sparse: header !== undefined,
    header,
    index: signature,
    resource,
    lane,
    run,
    priority: BigInt(priority),
    due,
    maxWorkers,
    admitWhen: admission(admitWhen),
    scope: { tenant: engine.tenant, view, partition: values },
    retryAt: 0n,
  };
}

// Hosts own the clock, error sink and routes. Copy options before an
// asynchronous bootstrap so later edits cannot replace those bindings.
const policies = new Set([
  'concurrency', 'maxWorkersPerGroup', 'hostBudget', 'admitWhen', 'executionController',
  'reactiveTriggers', 'sampleSystem', 'jobsPerWorker', 'capacity', 'placement',
  'retryMs', 'reconcileBatchSize', 'dispatchOrder', 'projection',
]);
export function hostScheduling(options, discovery) {
  const reject = () => fail(discovery ? 'INVALID_TENANT' : 'INVALID_DEPLOYMENT', 'Invalid host scheduling options');
  if (!options || typeof options !== 'object' || ![Object.prototype,null].includes(Object.getPrototypeOf(options))) reject();
  const copy = {};
  for (const key of Reflect.ownKeys(options)) {
    if (!policies.has(key) && !(discovery && key === 'maxDiscoveredGroups')) reject();
    const d = Object.getOwnPropertyDescriptor(options,key);
    if (!d.enumerable || !Object.hasOwn(d,'value')) reject();
    copy[key] = d.value;
  }
  return Object.freeze(copy);
}

// Validate operator-supplied subscriptions before enrollment. One malformed
// tenant must not poison discovery of every other tenant on restart.
export function validateSubscriptions(engine, entries) {
  const ids = new Set();
  for (const entry of entries) {
    const group = subscription(entry);
    if (group.engine !== engine || ids.has(group.id)) invalid();
    ids.add(group.id);
  }
}

/** Trusted host registrations only. Workers recheck durable membership,
 * eligibility and lease ownership transactionally. All clocks use milliseconds.
 */
export function createRootScheduler({
  subscriptions = [],
  discover,
  projection,
  dispatchOrder,
  placement,
  clock = Date.now,
  concurrency = 4,
  maxWorkersPerGroup = 1,
  reconcileBatchSize = 256,
  maxDiscoveredGroups,
  retryMs = 1000,
  onError = () => {},
  capacity,
  jobsPerWorker,
  executionController,
  hostBudget,
  reactiveTriggers,
  sampleSystem,
  admitWhen,
} = {}) {
  checkHostBudget(hostBudget);
  const supports = lane => !hostBudget || hostBudget.supports(lane);
  const supportsJobs = supports('execution'), supportsHooks = supports('webhook');
  const hostConditions = admission(admitWhen);
  if (
    !Array.isArray(subscriptions) ||
    !positive(concurrency) ||
    !positive(maxWorkersPerGroup) ||
    !positive(retryMs) ||
    !positive(reconcileBatchSize) ||
    (maxDiscoveredGroups !== undefined && (!positive(maxDiscoveredGroups) || !discover)) ||
    typeof clock !== 'function' ||
    typeof onError !== 'function' ||
    (capacity !== undefined && typeof capacity !== 'function') ||
    (discover !== undefined && typeof discover !== 'function') ||
    (jobsPerWorker !== undefined && !positive(jobsPerWorker)) ||
    (executionController !== undefined && typeof executionController?.targetWorkers !== 'function') ||
    (reactiveTriggers !== undefined && typeof reactiveTriggers?.evaluate !== 'function') ||
    (placement !== undefined && !sampleSystem) ||
    (sampleSystem !== undefined && typeof sampleSystem !== 'function')
  )
    invalid();
  const capacityQuery = projection?.capacityQuery;
  if (capacityQuery !== undefined && (!capacity || typeof capacityQuery !== 'function')) invalid();
  const now = () => {
    const value = clock();
    if (typeof value === 'bigint' ? value < 0n : !Number.isSafeInteger(value) || value < 0) invalid();
    return BigInt(value);
  };
  const indexes = rootIndexes(projection, dispatchOrder),
    { summary, first } = indexes;
  const window = maxDiscoveredGroups && rootWindow(maxDiscoveredGroups);
  const retries = window && retryWindow(Math.max(256, maxDiscoveredGroups, concurrency));
  if (window) window.begin(now());
  let displaced = 0, deferredHints = 0;
  const fixed = new Set(),
    notices = new Map(),
    groups = new Map(),
    watches = new Map(),
    dirty = new Set(),
    active = new Set(),
    activePerGroup = new Map();
  let gated = 0,
    reserved = 0,
    sequence = 0n,
    chain = Promise.resolve(),
    stopping;
  let closed = false,
    started = false,
    timer,
    polling = false,
    wakePending = false;
  const report = error => {
    try {
      Promise.resolve(onError({ code: error?.code ?? 'SCHEDULER_ERROR' })).catch(() => {});
    } catch {}
  };
  const advisor = placement !== undefined && advisoryPlacement(placement, report);
  if (advisor?.crossRank && dispatchOrder) invalid();
  function serialize(fn) {
    if (closed) return Promise.reject(Object.assign(Error('Scheduler stopped'), { code: 'SERVICE_CLOSED' }));
    const task = chain.then(fn);
    chain = task.catch(() => {});
    return task;
  }
  function wake() {
    if (!started || closed || wakePending) return;
    if (polling) wakePending = true;
    else arm(0);
  }
  function mark(group) {
    if (!closed && groups.get(group.id) === group) {
      maintenance.supersede(group.id, group);
      dirty.add(group);
      wake();
    }
  }
  function detach(group) {
    const {
      engine,
      scope: { view },
    } = group;
    if (group.admitWhen) gated--;
    window?.forget(group);
    groups.delete(group.id);
    dirty.delete(group);
    fixed.delete(group);
    if (group.sparse) return;
    const views = watches.get(engine),
      watch = views.get(view);
    if (!--watch.users) {
      views.delete(view);
      if (!views.size) watches.delete(engine);
      watch.unsubscribe();
    }
  }
  function watch(group) {
    const {
      engine,
      index,
      scope: { view },
    } = group;
    const views = watches.get(engine) ?? new Map();
    if (!views.has(view)) {
      const unsubscribe = engine.subscribeIndex(index, key => {
        const current = groups.get(rootKey(engine.catalog, { tenant: engine.tenant, view, partition: key }));
        if (current?.engine === engine) mark(current);
      });
      if (typeof unsubscribe !== 'function') invalid();
      views.set(view, { users: 0, unsubscribe });
      watches.set(engine, views);
    }
    views.get(view).users++;
  }
  function attach(entries, discovered = false) {
    const added = [];
    const time = discovered && retries ? now() : 0n;
    try {
      for (const group of entries) {
        if (!supports(group.lane)) continue;
        if (groups.has(group.id)) invalid();
        if (!group.sparse) watch(group);
        group.source = String(++sequence);
        group.discovered = discovered;
        if (!discovered) fixed.add(group);
        else retries?.restore(group, time);
        if (group.admitWhen) gated++;
        groups.set(group.id, group);
        added.push(group);
      }
      return added;
    } catch (error) {
      added.forEach(detach);
      throw error;
    }
  }
  attach(subscriptions.map(subscription));
  async function remove(entries) {
    await indexes.publish(entries.filter(g => g.row).map(group => ({ group })));
    entries.forEach(detach);
  }
  function match(group) {
    const old = groups.get(group.id);
    if (
      old &&
      (!old.discovered ||
        (old.sparse ? old.engine.read !== group.engine.read : old.engine !== group.engine) ||
        old.sparse !== group.sparse ||
        old.priority !== group.priority ||
        old.resource !== group.resource ||
        old.lane !== group.lane ||
        old.maxWorkers !== group.maxWorkers ||
        !isDeepStrictEqual(old.admitWhen, group.admitWhen) ||
        old.due !== group.due)
    )
      invalid();
    return old;
  }
  // Only the current batch needs a staging area. A full pass uses a number
  // on each registration and remembers concurrent changes, including deletes.
  function accept(entries, pass) {
    const batch = [],
      additions = [],
      ids = new Set();
    for (const entry of entries) {
      const candidate = subscription(entry),
        id = candidate.id;
      if (ids.has(id)) invalid();
      ids.add(id);
      if (pass && (pass.newer.has(id) || groups.get(id)?.newer === pass.id)) continue;
      const old = match(candidate);
      if (!supports(candidate.lane)) continue;
      if (pass && old?.seen === pass.id) invalid();
      const group = old ?? candidate;
      if (!old) additions.push(group);
      batch.push({ group, run: candidate.run, head: pass && !pass.reread ? candidate.header : undefined });
      candidate.header = undefined;
    }
    attach(additions, true);
    for (const { group, run } of batch) {
      group.run = run;
      if (pass) {
        group.seen = pass.id;
        dirty.delete(group);
        // A hint predating this walk is covered by the newer observation.
        notices.delete(group.id);
      } else maintenance.supersede(group.id, group);
    }
    return batch;
  }
  // An already scanned root needs no second lookup. Other roots share one
  // read snapshot per engine in the batch. No directory I/O holds the lock.
  async function observe(batch) {
    const engines = new Map();
    for (const item of batch) {
      if (item.head !== undefined) continue;
      const { engine } = item.group;
      if (!engines.has(engine)) engines.set(engine, []);
      engines.get(engine).push(item);
    }
    const pending = engines.entries();
    async function read() {
      for (const [engine, items] of pending) {
        try {
          const values = await engine.read(async tx => {
            const heads = [];
            for (let i = 0; i < items.length; i += 128)
              heads.push(
                ...(await Promise.all(
                  items.slice(i, i + 128).map(async ({ group }) => {
                    const raw = await tx.get(physicalRootKey(engine.catalog, group.scope));
                    return readPhysicalHeader(engine.catalog, group.scope.view, raw);
                  }),
                )),
              );
            return heads;
          });
          for (const [i, item] of items.entries()) item.head = values[i];
        } catch (error) {
          report(error);
          for (const item of items) item.failed = true;
        }
      }
    }
    await Promise.all(Array.from({ length: Math.min(concurrency, engines.size) }, read));
  }

  // Local commits, enrollment, cold discovery and periodic repair all publish
  // through the same set of AVL edits. Discard a delayed snapshot after a newer
  // local event, even if that event already removed the group.
  async function publish(batch, pass) {
    const changes = [],
      empty = [];
    let failed = 0;
    for (const { group, head, failed: unavailable } of batch) {
      if (
        groups.get(group.id) !== group ||
        (pass && (pass.newer.has(group.id) || group.newer === pass.id)) ||
        dirty.has(group) ||
        notices.has(group.id)
      ) {
        // A superseded first observation must not leave an unindexed
        // registration alive for every distinct writer in a long walk.
        if (window && group.discovered && !group.row && groups.get(group.id) === group) {
          if (dirty.has(group)) deferredHints++;
          detach(group);
        }
        continue;
      }
      if (!unavailable) {
        try {
          if (
            head !== undefined &&
            (!head ||
              typeof head.head !== 'string' ||
              !positive(head.size) ||
              canonical(head.partition) !== canonical(group.scope.partition))
          )
            invalid();
          const change = indexes.plan(group, head);
          if (change) changes.push(change);
          if (head === undefined && (group.sparse || (window && group.discovered))) empty.push(group);
          continue;
        } catch (error) {
          report(error);
        }
      }
      failed++;
      if (group.row) changes.push({ group });
      if (window && group.discovered) empty.push(group);
    }
    let published = changes;
    if (window) {
      const retained = window.select(changes);
      published = retained.changes;
      try {
        await indexes.publish(retained.changes);
      } catch (error) {
        for (const { group } of batch)
          if (group.discovered && !group.row && groups.get(group.id) === group) detach(group);
        window.reset(groups.values());
        throw error;
      }
      displaced += retained.displaced.size;
      retained.displaced.forEach(detach);
    } else await indexes.publish(changes);
    empty.forEach(detach);
    if (published.length && pass) wake();
    return { roots: batch.length, failed };
  }

  async function refresh(selected) {
    if (!selected && notices.size) {
      const page = [];
      for (const [id, item] of notices) {
        page.push(item);
        notices.delete(id);
        if (page.length === reconcileBatchSize) break;
      }
      for (const { group } of accept(page)) dirty.add(group);
    }
    const batch = selected ?? [];
    if (!selected) {
      for (const group of dirty) {
        batch.push({ group });
        if (batch.length === reconcileBatchSize) break;
      }
    }
    for (const { group } of batch) {
      dirty.delete(group);
      maintenance.supersede(group.id, group);
    }
    await observe(batch);
    return publish(batch);
  }
  async function flush() {
    if (!progress().pass && !started) return reconcile();
    const result = { roots: 0, failed: 0 };
    // Bound work to the hints already queued. Continuous new traffic must
    // not prevent a flush from returning.
    let remaining;
    do {
      const page = await serialize(() => {
        remaining ??= notices.size + dirty.size;
        return refresh();
      });
      result.roots += page.roots;
      result.failed += page.failed;
      remaining -= page.roots;
      if (!page.roots || remaining <= 0) break;
      await yieldTurn();
    } while (!closed);
    return result;
  }
  function announce(entries) {
    return serialize(async () => {
      if (!discover || !Array.isArray(entries)) invalid();
      const result = { roots: 0, failed: 0 };
      const width = window ? reconcileBatchSize : entries.length || 1;
      for (let i = 0; i < entries.length; i += width) {
        const page = await refresh(accept(entries.slice(i, i + width)));
        result.roots += page.roots;
        result.failed += page.failed;
      }
      wake();
      return result;
    });
  }
  function notify(entry) {
    if (closed) return;
    const hint = { ...entry, [scannedRoot]: null },
      { id, lane } = subscription(hint);
    if (!supports(lane)) return;
    const current = groups.get(id);
    if (window && current?.sparse) return mark(current);
    if (window && !notices.has(id) && notices.size >= maxDiscoveredGroups) {
      deferredHints++;
      return; // Complete durable discovery covers excess hints.
    }
    maintenance.supersede(id, current);
    notices.set(id, hint);
    wake();
  }

  async function walk(pass) {
    const { stats, signal } = pass,
      last = sequence,
      unavailable = new Set();
    const retainedTenants = window && new Set(Array.from(groups.values(), g => g.scope.tenant));
    if (window) await serialize(() => window.begin(now()));
    async function apply(entries, explicit = false, units = entries.length) {
      if (closed) return;
      if (entries.length) {
        const batch = explicit
          ? entries.map(group => ({ group }))
          : await serialize(() => accept(entries, pass));
        if (explicit) for (const { group } of batch) if (!pass.newer.has(group.id)) dirty.delete(group);
        await observe(batch);
        if (closed) return;
        const result = await serialize(() => publish(batch, pass));
        stats.roots += result.roots;
        stats.failed += result.failed;
      }
      await pass.checkpoint(units);
    }
    let buffer = [];
    for (const group of fixed) {
      if (closed || BigInt(group.source) > last) break;
      buffer.push(group);
      if (buffer.length === reconcileBatchSize) {
        await apply(buffer, true);
        buffer = [];
      }
    }
    if (buffer.length) await apply(buffer, true);
    if (!discover || closed || (!supportsJobs && !supportsHooks)) return;
    const source = await discover({ signal, batchSize: reconcileBatchSize });
    for await (const { entries, tenants, failures = [] } of discoveryBatches(
      source,
      reconcileBatchSize,
      signal,
    )) {
      if (closed) return;
      stats.tenants += tenants ?? 0;
      stats.failed += failures.length;
      for (const tenant of failures)
        if (!retainedTenants || retainedTenants.has(tenant)) unavailable.add(tenant);
      await apply(entries, false, tenants);
    }
    // Never infer absence from a truncated traversal or unavailable tenant.
    if (closed) return;
    const sweep = async candidates => {
      await serialize(async () => {
        const missing = candidates.filter(group => groups.get(group.id) === group && !pass.newer.has(group.id) && group.newer !== pass.id);
        await remove(missing);
        stats.removed += missing.length;
      });
    };
    let visited = 0,
      missing = [];
    for (const group of groups.values()) {
      if (closed || BigInt(group.source) > last) break;
      if (group.discovered && group.seen !== pass.id && !unavailable.has(group.scope.tenant))
        missing.push(group);
      if (++visited % reconcileBatchSize === 0) {
        if (missing.length) await sweep(missing);
        missing = [];
        await yieldTurn();
      }
    }
    if (missing.length && !closed) await sweep(missing);
  }
  const maintenance = reconciliation({ walk, report, maxSuperseded: maxDiscoveredGroups });
  const { reconcile } = maintenance;
  const progress = () => window ? {
    ...maintenance.progress(), maxDiscoveredGroups, residentGroups: window.size(),
    queuedHints: notices.size, displaced, deferredHints, ...retries.stats(),
  } : maintenance.progress();
  function register(entries) {
    return serialize(async () => {
      if (!Array.isArray(entries) || !entries.length) invalid();
      const added = attach(entries.map(subscription));
      try {
        await refresh(added.map(group => ({ group })));
      } catch (error) {
        added.forEach(detach);
        throw error;
      }
      wake();
      let draining;
      // Never wait for an external handler while holding the scheduler lock.
      return () =>
        (draining ??= closed
          ? stop()
          : serialize(async () => {
              await remove(added);
              const ids = new Set(added.map(group => group.id));
              return [...active].filter(worker => ids.has(worker.id)).map(worker => worker.task);
            })
              .then(tasks => Promise.allSettled(tasks))
              .then(() => {}));
    });
  }
  // A worker can finish after discovery has evicted or replaced its queue.
  // A parallel success must not cancel a sibling's still-live failure delay.
  function cooldown(group, reason, time = now(), shared) {
    const current = groups.get(group.id);
    if (group.discovered && retries && current !== group) {
      if (current?.discovered) group = current;
      else retries.restore(group, time);
    }
    const next = shared ?? retryAfter(reason,time,retryMs,group.failures ?? 0);
    const until = reason === 'success' ? 0n : next.until;
    if (group.retryAt > time && group.retryAt >= until) return;
    group.retryAt = until;
    if (reason !== 'gate') group.failures = next.failures;
    if (group.discovered) retries?.remember(group, time);
  }
  function launch(group, jobs, workerIndex = 0, offset = 0) {
    const release = hostBudget?.tryAcquire(group.lane);
    if (hostBudget && !release) return;
    reserved += jobs;
    const outcome = { tenant: group.engine.tenant, resource: group.resource };
    const startedAt = performance.now(), observed = group.retry;
    async function finish(reason, code) {
      const time = now();
      // A host losing a claim or closing cannot delay work on other hosts.
      let shared;
      if (!['STORAGE_CONFLICT','COMMIT_UNKNOWN','RESTORE_FENCED','SERVICE_CLOSED','STORAGE_CLOSED'].includes(code)) {
        try { shared = await finishRetry(group,observed,reason,time,retryMs); }
        catch (error) { report({code:'RETRY_PERSISTENCE_FAILED', cause:error?.code}); }
      }
      cooldown(group, reason, time, shared);
    }
    const slot = { id: group.id, jobs, end: offset + jobs, resource: group.resource, task: null };
    activePerGroup.set(group.id, (activePerGroup.get(group.id) ?? 0) + 1);
    const task = Promise.resolve()
      .then(() =>
        group.sparse
          ? group.run({ maxJobs: jobs, workerIndex, offset }, group)
          : group.run({ maxJobs: jobs, workerIndex, offset }),
      )
      .then(
        async result => {
          await finish(result?.outcomes?.length ? 'success' : 'empty');
          executionController?.recordOutcome?.({ durationMs: performance.now() - startedAt, failed: false });
          return { ...outcome, result };
        },
        async error => {
          const code = error?.code ?? 'WORKER_ERROR';
          await finish('failure',code);
          executionController?.recordOutcome?.({ durationMs: performance.now() - startedAt, failed: true });
          report({ code });
          return { ...outcome, error: code };
        },
      )
      .finally(() => {
        release?.();
        reserved -= jobs;
        active.delete(slot);
        const remaining = (activePerGroup.get(group.id) ?? 1) - 1;
        if (remaining > 0) activePerGroup.set(group.id, remaining);
        else activePerGroup.delete(group.id);
        const current = groups.get(group.id);
        if (current) {
          current.ran = true;
          mark(current);
        }
        else wake();
      });
    slot.task = task;
    active.add(slot);
    return task;
  }
  // Count only selected queues. Unrelated future backlog never sets the
  // worker target. A custom unsorted minimum can prove only one due item.
  async function countCandidate(group, current) {
    const { engine, scope } = group;
    const ordered = engine.catalog.indexes[scope.view].orderedMinima.includes(group.due);
    if (!ordered && !engine.transact) return { count:1, ordered };
    try {
      const [count,retry] = await engine.read(tx => Promise.all([
        ordered ? countThrough(tx, engine.catalog, scope, current) : 1,
        engine.transact && readRetry(tx,group.id),
      ]));
      group.retry = retry;
      if (retry) {
        group.failures = retry.failures;
        if (retry.until > current) {
          group.retryAt = retry.until;
          if (group.discovered) retries?.remember(group,current);
          mark(group);
          return {count:0, ordered};
        }
      }
      if (!count) mark(group);
      return {count, ordered};
    } catch (error) {
      cooldown(group, 'failure');
      mark(group);
      report(error);
      return { count: 0, ordered: true };
    }
  }
  async function consult({ maxJobs = 100, resource = '' } = {}) {
    if (!advisor || advisor.busy() || active.size >= concurrency || !positive(maxJobs)) return;
    const page = await serialize(async () => {
      await refresh();
      if (closed || hostBudget?.workerLimits().total === 0) return [];
      const time = now(), ranked = await indexes.eligible(resource, time, advisor.limit);
      return advisor.shortlist(ranked, time, n => first(resource, n));
    });
    if (!closed) return advisor.observe(page);
  }

  async function admit({ maxJobs = 100, resource = '' } = {}, automatic = false, advice) {
    if (!positive(maxJobs)) invalid();
    await refresh();
    const room = hostBudget?.workerLimits();
    if (room?.total === 0) return { tasks: [] };
    const current = now(),
      info = await summary(resource);
    if (info.wake === null || info.wake > current || active.size >= concurrency) return { tasks: [] };
    const system = sampleSystem && (advisor || executionController || reactiveTriggers || hostConditions || gated)
      ? { ...sampleSystem() } : {};
    if (!permits(hostConditions, system, current)) return { tasks: [] };
    const slots = Math.min(maxJobs, concurrency - active.size, room?.total ?? Infinity);
    // Look past blocked heads without scanning the entire ready set. Defer
    // rejected groups on the existing wake ordering so later pages progress.
    const limited = room && ((supportsJobs && room.execution < slots) || (supportsHooks && room.webhook < slots));
    const lookahead = gated || limited ? Math.min(reconcileBatchSize, 64) : 0;
    let page = await indexes.eligible(resource, current,
      Math.min(info.groups, Math.max(activePerGroup.size + slots + lookahead, advice ? advisor.limit : 0)));
    const groupCap = group => group.maxWorkers ?? maxWorkersPerGroup;
    const availableHere = group => group.retryAt <= current && (activePerGroup.get(group.id) ?? 0) < groupCap(group) &&
      !dirty.has(group) && !notices.has(group.id);
    if (advice) {
      const fresh = await advisor.shortlist(page, current, n => first(resource, n));
      page = advisor.order(page, fresh, advice, system, current, permits,
        group => availableHere(group) && room?.[group.lane] !== 0, slots, retryMs);
    }
    // Rank windows are hints within this host. While a parallel wave is
    // running, start additional workers after its last reserved rank.
    const startRank = new Map();
    for (const { id, end } of active) startRank.set(id, Math.max(startRank.get(id) ?? 0, end));
    const counts = new Map();
    let due = 0n, unordered = 0, cursor = 0;
    while (cursor < page.length && counts.size < slots) {
      const batch = [];
      while (cursor < page.length && batch.length < slots - counts.size) {
        const group = page[cursor++];
        if (!availableHere(group)) continue;
        if (startRank.has(group.id) && BigInt(startRank.get(group.id)) >= group.row.contributions.count) continue;
        if (room?.[group.lane] === 0 || !permits(group.admitWhen, system, current)) {
          cooldown(group, 'gate', current);
          mark(group);
          continue;
        }
        batch.push(group);
      }
      if (!batch.length) break;
      const sizes = await Promise.all(batch.map(group => countCandidate(group, current)));
      for (const [i, group] of batch.entries()) {
        const { count, ordered } = sizes[i];
        // The total may include future jobs. If this host already reserved
        // the whole due prefix, fill the slot from the rest of this page.
        if (startRank.has(group.id) && startRank.get(group.id) >= count) continue;
        if (room?.[group.lane] === 0) continue;
        if (room && count) room[group.lane]--;
        counts.set(group, count);
        if (ordered) due += BigInt(count);
        else unordered++;
      }
    }
    if (!counts.size) return { tasks: [] };
    const selected = [...counts.keys()];
    const load = capacity
      ? {
          ...(await indexes.demand(resource, current)),
          selectedGroups: selected.length,
          selectedDue: due,
          unorderedGroups: unordered,
        }
      : undefined;
    // Fold the host's chosen time window in this same serialized decision.
    // Calling the public aggregate() from inside capacity would queue behind it.
    if (capacityQuery) {
      const query = capacityQuery({ resource, now: current });
      if (query !== undefined) load.aggregates = await indexes.aggregate(query);
    }
    const budget = capacity
      ? capacity({ ...info, ...load, resource, now: current, maxJobs, activeWorkers: active.size, reserved })
      : maxJobs;
    if (!Number.isSafeInteger(budget) || budget < 0 || budget > maxJobs) invalid();
    const available = budget - reserved;
    if (available <= 0) return { tasks: [] };
    let limit = Math.min(concurrency - active.size, available);
    if (executionController) {
      const decision = executionController.targetWorkers({
        ...system,
        backlog: Number(due + BigInt(unordered)),
        activeWorkers: active.size,
      });
      if (!Number.isSafeInteger(decision?.admit) || decision.admit < 0) invalid();
      limit = Math.min(limit, decision.admit);
      if (limit <= 0) return { tasks: [] };
    }
    if (jobsPerWorker) {
      const target = BigInt(jobsPerWorker);
      // selected excludes active roots. Only the unused part of an active
      // worker's target can offset demand from these other groups.
      let remaining = due + BigInt(unordered);
      for (const running of active.values()) {
        if (resource && resource !== running.resource) continue;
        if (running.jobs < jobsPerWorker) remaining -= target - BigInt(running.jobs);
      }
      if (remaining <= 0n) return { tasks: [] };
      limit = Math.min(limit, Number((remaining + target - 1n) / target));
    }
    // Other schedulers and repairs may have started during the queue reads.
    const remainingSlots = hostBudget?.workerLimits();
    if (remainingSlots) limit = Math.min(limit, remainingSlots.total);
    if (closed || !limit) return { tasks: [] };
    // Ordinary dispatch owns one consistent sample shared with the
    // controller and triggers. Peer scoring adds a separate live veto.
    const latest = advisor && (hostConditions || gated) ? { ...sampleSystem?.() } : undefined;
    const start = latest ? now() : current;
    if (latest && !permits(hostConditions, latest, start)) return { tasks: [] };
    const ready = selected.filter(g => g.retryAt <= start && remainingSlots?.[g.lane] !== 0 &&
      (!latest || permits(g.admitWhen, latest, start)) &&
      !dirty.has(g) && !notices.has(g.id) && counts.get(g) > 0);
    // Distribute up to `limit` worker slots across ready groups; respect per-group
    // `maxWorkers` (so handlers that cannot run concurrently stay at 1 even when
    // the global `maxWorkersPerGroup` is higher).
    const assignments = [];
    const anyParallel = ready.some(g => groupCap(g) > 1);
    if (!anyParallel) {
      const picked = [];
      for (const group of ready) {
        if (remainingSlots?.[group.lane] === 0) continue;
        if (remainingSlots) remainingSlots[group.lane]--;
        picked.push(group);
        if (picked.length === limit) break;
      }
      const shares = automatic ? Math.min(concurrency - active.size, available) : picked.length;
      let spare = 0;
      picked.forEach((group, i) => {
        const share = Math.floor(available / shares) + (i < available % shares ? 1 : 0);
        const jobs = Math.min(share, counts.get(group));
        spare += share - jobs;
        assignments.push({ group, jobs });
      });
      // Reuse only the share of a picked queue. Keep the automatic
      // dispatcher's unallocated shares for later arrivals.
      for (const task of assignments) {
        if (!spare) break;
        const extra = Math.min(spare, counts.get(task.group) - task.jobs);
        task.jobs += extra;
        spare -= extra;
      }
    } else {
      const assignedPerGroup = new Map();
      const jobsLeft = new Map(ready.map(g => [g.id, counts.get(g) - (startRank.get(g.id) ?? 0)]));
      let slotsLeft = limit,
        budgetLeft = available;
      let progressed = true;
      while (slotsLeft > 0 && budgetLeft > 0 && progressed) {
        progressed = false;
        for (const group of ready) {
          if (slotsLeft <= 0 || budgetLeft <= 0) break;
          const cap = groupCap(group);
          const running = (activePerGroup.get(group.id) ?? 0) + (assignedPerGroup.get(group.id) ?? 0);
          const remaining = jobsLeft.get(group.id) ?? 0;
          if (running >= cap || remaining <= 0 || remainingSlots?.[group.lane] === 0) continue;
          if (remainingSlots) remainingSlots[group.lane]--;
          const perWorker = jobsPerWorker ?? Math.max(1, Math.ceil(remaining / Math.min(slotsLeft, cap - running)));
          const take = Math.min(perWorker, remaining, budgetLeft);
          const workerIndex = assignedPerGroup.get(group.id) ?? 0;
          // Widths can differ, so the offset is the sum of earlier widths.
          const offset = counts.get(group) - remaining;
          assignments.push({ group, jobs: take, workerIndex, offset });
          assignedPerGroup.set(group.id, workerIndex + 1);
          jobsLeft.set(group.id, remaining - take);
          slotsLeft--;
          budgetLeft -= take;
          progressed = true;
        }
      }
    }
    const observation = reactiveTriggers && assignments.length ? {
      metrics: {
        pending: metric(info.count), due: metric(due), readyGroups: ready.length,
        nextDue: metric(info.nextDue), resource,
      },
      snapshot: { now: metric(current), system: sampleSystem ? system : undefined },
    } : undefined;
    const tasks = assignments.map(({ group, jobs, workerIndex, offset }) => launch(group, jobs, workerIndex, offset)).filter(Boolean);
    return { tasks, observation };
  }

  // Advisory observers can query the scheduler. Never await them on its
  // serialized chain. A slow observer has at most one replacement snapshot.
  async function observeAdmission(observation) {
    if (!observation) return;
    try { await reactiveTriggers.evaluate(observation.metrics, observation.snapshot); }
    catch (error) { report(error); }
  }
  let observing = false, latest;
  async function observeAutomatic(observation) {
    if (!observation || closed) return;
    latest = observation;
    if (observing) return;
    observing = true;
    try {
      while (latest && !closed) {
        const snapshot = latest;
        latest = undefined;
        await observeAdmission(snapshot);
      }
    } finally { observing = false; }
  }
  async function dispatch(options) {
    if (!progress().pass && !started) await reconcile();
    const advice = advisor ? await consult(options) : undefined;
    const { tasks, observation } = await serialize(() => admit(options, false, advice));
    const [results] = await Promise.all([Promise.all(tasks), observeAdmission(observation)]);
    if (!closed && tasks.length) await serialize(() => refresh());
    return results;
  }
  let maxJobs;
  function arm(delay) {
    if (closed) return;
    clearTimeout(timer);
    wakePending = delay === 0;
    timer = setTimeout(tick, Math.min(delay, maxTimer));
    timer.unref();
  }
  async function tick() {
    if (closed) return;
    polling = true;
    wakePending = false;
    let delay = retryMs, observation;
    try {
      const advice = advisor ? await consult({ maxJobs }) : undefined;
      if (closed) return;
      await serialize(async () => {
        const work = await admit({ maxJobs }, true, advice);
        observation = work.observation;
        for (const task of work.tasks) task.catch(report);
        delay = maxTimer;
        if (active.size >= concurrency || reserved >= maxJobs) return;
        // Skip active roots in the ordered prefix. Completion signals another
        // pass even when a handler did not mutate its queue.
        const next = (await first('', activePerGroup.size + 1)).find(
          group => (activePerGroup.get(group.id) ?? 0) < (group.maxWorkers ?? maxWorkersPerGroup),
        );
        if (next) {
          const wait = Number(next.row.order[0] - now());
          delay = Math.min(delay, wait > 0 ? wait : retryMs);
        }
      });
    } catch (error) {
      report(error);
    } finally {
      polling = false;
      arm(wakePending || dirty.size || notices.size ? 0 : delay);
      void observeAutomatic(observation);
    }
  }
  function start({ reconcileMs: interval = 60000, maxJobs: budget = 100 } = {}) {
    if (closed || started || !positive(interval) || interval > maxTimer || !positive(budget)) invalid();
    started = true;
    maxJobs = budget;
    maintenance.start(interval);
    arm(0);
  }
  function stop() {
    if (stopping) return stopping;
    closed = true;
    clearTimeout(timer);
    return (stopping = Promise.all([chain, maintenance.stop()]).then(async () => {
      for (const group of groups.values()) detach(group);
      await Promise.allSettled([...active].map(worker => worker.task));
      notices.clear();
      window?.reset([]);
      retries?.clear();
      indexes.close();
    }));
  }
  return Object.freeze({
    start,
    stop,
    register,
    announce,
    dispatch,
    [scannedRoot]: notify,
    [knownRoot](id, header) {
      const hint = notices.get(id);
      if (hint) return { ...hint, [scannedRoot]: header };
      const group = groups.get(id);
      if (!group?.sparse) return;
      const { engine, index, scope, resource, lane, due, priority, maxWorkers, admitWhen, run } = group;
      return {
        engine,
        index,
        partition: scope.partition,
        resource,
        lane,
        due,
        priority: Number(priority),
        ...(maxWorkers !== undefined ? { maxWorkers } : {}),
        ...(admitWhen !== undefined ? { admitWhen } : {}),
        run,
        [scannedRoot]: header,
      };
    },
    reconcile,
    progress,
    flush,
    summary: (resource = '') => serialize(() => summary(resource)),
    aggregate: query => serialize(() => indexes.aggregate(query)),
    window: (query, options) => serialize(() => indexes.window(query, options)),
    peek: ({ resource = '', limit = 10 } = {}) =>
      serialize(async () =>
        (await first(resource, limit)).map(group => {
          const { count, nextDue, wake } = group.row.contributions;
          return {
            tenant: group.engine.tenant,
            resource: group.resource,
            partition: structuredClone(group.scope.partition),
            count,
            nextDue,
            wake,
          };
        }),
      ),
  });
}
