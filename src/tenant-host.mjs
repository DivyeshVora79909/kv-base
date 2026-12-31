import { isDeepStrictEqual } from 'node:util';
import { checkSharedQuotas } from './shared-quota.mjs';
import { prepareCatalog, validateRecord } from './catalog.mjs';
import { createEngine } from './lifecycle.mjs';
import { createIdentity } from './identity.mjs';
import { createAuthChannel } from './auth-channel.mjs';
import { createDerivedRuntime } from './derived-indexes.mjs';
import { createCredentialCustody, createEffectWorker, effectSubscriptions } from './effects.mjs';
import { openObjectStore } from './objects.mjs';
import { createWebhookInbox } from './webhooks.mjs';
import { httpListener, serviceHandler } from './service.mjs';
import { checkStore } from './check.mjs';
import { discoveryPage } from './reconciliation.mjs';
import { createRootScheduler, hostScheduling, scannedRoot, knownRoot, validateSubscriptions } from './root-scheduler.mjs';
import { mutateInTransaction } from './mutate.mjs';
import { namespace } from './namespace.mjs';
import { rootKey, sourceKey, sourcePrefix, timedRootsPrefix, packedRootsPrefix } from './keys.mjs';
import { assertJson, canonical, cloneData, decodeDomain, fail } from './values.mjs';

// The ordered primary keys of these private sources form the directory.
// No permanent root is updated by every tenant queue.
const directory = prepareCatalog({
  name: 'directory',
  version: '1',
  models: {
    Tenant: {
      schema: {
        type: 'object',
        additionalProperties: false,
        required: ['catalog'],
        properties: { catalog: { type: 'string' } },
      },
    },
  },
});
const system = 'directory';
const records = tx => namespace(tx, 'directory/');
const invalid = () => fail('INVALID_TENANT', 'Invalid tenant host configuration');

function tenantId(id) {
  decodeDomain('id', id);
  if (id === '.' || id === '..' || id.startsWith('@next/derived/')) invalid();
  return id;
}

/** One operator-owned store, one listener, one catalog for business records.
 * Callers own the store, key custody, deployment fencing and provider setup.
 * The creation API is deliberately absent from the public HTTP routes.
 */
export function createTenantHost({
  store,
  catalog,
  configure,
  clock = Date.now,
  scheduling = {},
  derived: derivedConfig,
  maxIdleTenants = 128,
  sharedQuota,
  onError = () => {},
}) {
  if (
    !store?.capabilities?.durable ||
    !catalog?.identity ||
    typeof configure !== 'function' ||
    (sharedQuota !== undefined && typeof sharedQuota !== 'function') ||
    typeof clock !== 'function' ||
    typeof onError !== 'function' ||
    !Number.isSafeInteger(maxIdleTenants) ||
    maxIdleTenants < 0
  )
    invalid();
  scheduling = hostScheduling(scheduling, true);
  const derivedRuntime = derivedConfig
    ? typeof derivedConfig.recordSourceTransitions === 'function'
      ? derivedConfig
      : createDerivedRuntime({
          store,
          catalog,
          monoids: catalog.derivedMonoids,
          validators: catalog.derivedValidators,
          clock,
          ...derivedConfig,
        })
    : catalog.derivedDefinitions?.length
      ? createDerivedRuntime({
          store,
          catalog,
          monoids: catalog.derivedMonoids,
          validators: catalog.derivedValidators,
          clock,
          definitions: catalog.derivedDefinitions,
        })
      : undefined;
  const tenants = new Map(),
    pending = new Set();
  let closing = false,
    stopping,
    started = false;
  const report = error => {
    try {
      Promise.resolve(onError({ code: error?.code ?? 'TENANT_ERROR' })).catch(() => {});
    } catch {}
  };
  function check(row) {
    const value = validateRecord(directory, row);
    if (
      value.model !== 'Tenant' ||
      value.tenant !== system ||
      value.owner !== value.id ||
      value.data.catalog !== catalog.storageId
    )
      fail('CATALOG_MISMATCH', 'Tenant registration differs');
    return tenantId(value.id);
  }
  // Read a bounded page in each transaction. Concurrent insertions that
  // precede the cursor arrive via announce() or the next full pass.
  async function* list() {
    let gt;
    for (;;) {
      const rows = await store.read(tx =>
        records(tx).scan({
          prefix: sourcePrefix(system),
          limit: 128,
          ...(gt ? { gt } : {}),
        }),
      );
      for (const { key, value } of rows) {
        const id = check(value);
        if (key !== sourceKey(system, id)) fail('INTEGRITY', 'Invalid directory source key');
        yield id;
        gt = key;
      }
      if (rows.length < 128) return;
    }
  }

  async function build(tenant) {
    const engine = createEngine({ store, catalog, tenant, ...(derivedRuntime ? { derived: derivedRuntime } : {}) });
    const config = await configure({ tenant, engine });
    const {
      keyring,
      getRestoreFence: readFence,
      passwordPolicy,
      logins,
      authChannel: authChannelConfig,
      providers,
      webhooks,
      worker,
      queues,
      http = {},
    } = config;
    if (typeof readFence !== 'function') invalid();
    const incarnation = decodeDomain('id', await readFence());
    const getRestoreFence = async () => {
      if ((await readFence()) !== incarnation) fail('RESTORE_FENCED', 'Reopen the host after a restore');
      return incarnation;
    };
    let authChannel;
    const identity = createIdentity({
      engine,
      keyring,
      getRestoreFence,
      clock,
      passwordPolicy,
      ...(authChannelConfig
        ? { onLoginInTransaction: (tx, actor, time) => authChannel?.enforceLoginInTransaction(tx, actor, time) }
        : {}),
    });
    authChannel = authChannelConfig
      ? typeof authChannelConfig.loginWithIdentifier === 'function'
        ? authChannelConfig
        : createAuthChannel({ ...authChannelConfig, store, tenant, identity, clock })
      : undefined;
    const objects =
      config.objects &&
      (await openObjectStore({
        ...config.objects,
        engine,
        identity,
        keyring,
        getRestoreFence,
        clock,
      }));
    const subscriptions = [];
    let custody, effects, inbox;
    if (providers) {
      custody = createCredentialCustody({
        catalog,
        keyring,
        getRestoreFence,
        clock,
        getAuthority: identity.getAuthorityInTransaction,
      });
      effects = createEffectWorker({
        ...worker,
        engine,
        custody,
        providers,
        clock,
        sharedQuota: sharedQuota ?? worker?.sharedQuota,
      });
      subscriptions.push(...effectSubscriptions(engine, effects));
    }
    if (webhooks) {
      inbox = createWebhookInbox({ engine, providers: webhooks, clock, checkFence: getRestoreFence });
      subscriptions.push(...inbox.subscriptions());
    }
    if (queues) subscriptions.push(...queues({ engine, identity, clock, checkFence: getRestoreFence }));
    validateSubscriptions(engine, subscriptions);
    const handle = serviceHandler({
      ...http,
      engine,
      identity,
      ...(authChannel ? { authChannel } : {}),
      objects,
      inbox,
      logins,
      clock,
      onError: report,
    });
    return {
      tenant,
      engine,
      identity,
      ...(authChannel ? { authChannel } : {}),
      custody,
      effects,
      inbox,
      objects,
      subscriptions,
      handle,
      incarnation,
      checkFence: getRestoreFence,
    };
  }
  // Active handlers, requests and walks pin their runtime. Idle
  // runtimes share a bounded least-recently-used cache, including listeners.
  const idle = new Map(),
    routes = new WeakMap();
  function retain(runtime) {
    const state = routes.get(runtime);
    state.users++;
    idle.delete(runtime.tenant);
    return () => {
      if (--state.users || !tenants.has(runtime.tenant)) return;
      idle.set(runtime.tenant, runtime);
      if (idle.size > maxIdleTenants) {
        const id = idle.keys().next().value;
        for (const unsubscribe of routes.get(idle.get(id)).unsubscribe) unsubscribe();
        idle.delete(id);
        tenants.delete(id);
      }
    };
  }
  // These functions belong to the host. A parked queue holds a small
  // descriptor with no closures over the runtime, keyring or providers.
  function readQueue(fn) {
    return createEngine({ store, catalog, tenant: this.tenant, derived: derivedRuntime }).read(fn);
  }
  function transactQueue(fn) {
    return lookup(this.tenant, runtime => runtime.engine.transact(fn, { beforeCommit: async () => {
      if (await runtime.checkFence() !== this.incarnation) fail('RESTORE_FENCED', 'Queue incarnation changed');
    }}));
  }
  async function runQueue(options, group) {
    return lookup(group.scope.tenant, async runtime => {
      if ((await runtime.checkFence()) !== group.engine.incarnation)
        fail('RESTORE_FENCED', 'Queue belongs to a previous incarnation');
      const actual = routes.get(runtime).byRoot.get(group.id)?.actual;
      if (
        !actual ||
        actual.resource !== group.resource ||
        (actual.lane ?? 'execution') !== group.lane ||
        (actual.due ?? 'nextDue') !== group.due ||
        actual.maxWorkers !== group.maxWorkers ||
        !isDeepStrictEqual(actual.admitWhen, group.admitWhen) ||
        BigInt(actual.priority ?? 0) !== group.priority
      )
        fail('INVALID_SCHEDULE', 'Queue routing changed');
      return actual.run(options);
    });
  }
  function watch(runtime) {
    const engine = { tenant: runtime.tenant, catalog, derived: derivedRuntime, incarnation: runtime.incarnation, read: readQueue, transact: transactQueue };
    const byRoot = new Map(),
      watched = new Set(),
      unsubscribe = [];
    routes.set(runtime, { byRoot, unsubscribe, users: 0 });
    const key = (index, partition) => rootKey(catalog, { tenant: runtime.tenant, index, partition });
    for (const entry of runtime.subscriptions) {
      if (scheduling.hostBudget && !scheduling.hostBudget.supports(entry.lane ?? 'execution')) continue;
      const signature = canonical(entry.index);
      const { index, partition, resource, lane, priority, due, maxWorkers, admitWhen } = entry;
      byRoot.set(key(index, partition), {
        actual: entry,
        route: {
          engine,
          index,
          partition,
          resource,
          lane,
          priority,
          due,
          ...(maxWorkers !== undefined ? { maxWorkers } : {}),
          ...(admitWhen !== undefined ? { admitWhen: cloneData(admitWhen) } : {}),
          run: runQueue,
        },
      });
      if (watched.has(signature)) continue;
      watched.add(signature);
      unsubscribe.push(
        runtime.engine.subscribeIndex(entry.index, partition => {
          const item = byRoot.get(key(entry.index, partition));
          if (item && !closing) scheduler[scannedRoot](item.route);
        }),
      );
    }
    return runtime;
  }
  async function acquire(tenant, created) {
    if (!tenants.has(tenant)) {
      const opening = created
        ? Promise.resolve(watch(created))
        : build(tenant).then(async runtime => {
            await runtime.engine.install({ beforeCommit: runtime.checkFence });
            return watch(runtime);
          });
      tenants.set(tenant, opening);
      opening.catch(() => {
        if (tenants.get(tenant) === opening) tenants.delete(tenant);
      });
    }
    const runtime = await tenants.get(tenant);
    return { runtime, release: retain(runtime) };
  }
  async function lookup(tenant, fn) {
    tenantId(tenant);
    if (!tenants.has(tenant)) {
      const row = await store.read(tx => records(tx).get(sourceKey(system, tenant)));
      if (!row || check(row) !== tenant) fail('UNKNOWN_TENANT', 'Unknown tenant');
    }
    const { runtime, release } = await acquire(tenant);
    try {
      return await fn(runtime);
    } finally {
      release();
    }
  }
  const timed = Object.values(catalog.indexes).some(index => index.timed);
  const timedPackKeys = [...new Set(
    Object.values(catalog.indexes)
      .filter(index => index.timed && index.packKey !== undefined)
      .map(index => index.packKey),
  )];
  // One transaction per page. A rebuild between pages invalidates the
  // coverage proof, so an interrupted tenant can never cause a removal sweep.
  async function* populated(id, limit, signal) {
    if (!timed) return;
    const scanSpecs = [
      { prefix: timedRootsPrefix(catalog, id), packed: false },
      ...timedPackKeys.map(packKey => ({ prefix: packedRootsPrefix(catalog, id, packKey), packed: true })),
    ];
    let lease, generation;
    try {
      if (tenants.has(id)) lease = await acquire(id);
      const engine = lease?.runtime.engine ?? createEngine({ store, catalog, tenant: id });
      for (const { prefix, packed } of scanSpecs) {
        let gt;
        while (!signal?.aborted) {
          const scan = engine =>
            engine.read(async (tx, state) => ({
              generation: state.generation,
              rows: await tx.scan({ prefix, limit, ...(gt ? { gt } : {}) }),
            }));
          let page;
          try {
            page = await scan(engine);
          } catch (error) {
            if (error.code !== 'CATALOG_MISMATCH' || lease) throw error;
            lease = await acquire(id);
            page = await scan(lease.runtime.engine);
          }
          if (generation !== undefined && generation !== page.generation)
            fail('GENERATION_CHANGED', 'Queue generation changed during discovery');
          generation = page.generation;
          if (!page.rows.length) break;
          const entries = [];
          for (const { key, value } of page.rows) {
            const logicalItems = packed
              ? Object.entries(value ?? {})
                  .filter(([view]) => catalog.indexes?.[view]?.timed)
                  .map(([view, header]) => [rootKey(catalog, { tenant: id, view, partition: header.partition }), header])
              : [[key, value]];
            for (const [logicalKey, header] of logicalItems) {
              const known = scheduler[knownRoot](logicalKey, header);
              if (known) {
                entries.push(known);
                continue;
              }
              lease ??= await acquire(id);
              const entry = routes.get(lease.runtime).byRoot.get(logicalKey);
              if (entry) entries.push({ ...entry.route, [scannedRoot]: header });
            }
          }
          // One packed KV entry can expand into several scheduled orders.
          for (let i = 0; i < entries.length; i += limit) yield entries.slice(i, i + limit);
          if (page.rows.length < limit) break;
          gt = page.rows.at(-1).key;
        }
      }
    } finally {
      lease?.release();
    }
  }

  async function* discover({ signal, batchSize }) {
    const width = scheduling.concurrency ?? 4;
    const limit = Math.min(batchSize, 128);
    // Each lane holds at most one page. A slow tenant cannot prevent another
    // lane publishing its results. Pull the next page only after publication.
    const directory = list(),
      lanes = new Set(),
      ready = [];
    let waiter,
      exhausted = false;
    const read = lane => {
      lane.pending = (async () => {
        try {
          if (!lane.pages) {
            const item = await directory.next();
            if (item.done) return { end: true };
            lane.tenant = item.value;
            lane.pages = populated(item.value, limit, signal);
          }
          const { done, value } = await lane.pages.next();
          if (done) lane.pages = null;
          return { entries: value ?? [], tenants: +done };
        } catch (error) {
          if (!lane.pages) return { error };
          report(error);
          lane.pages = null;
          return { entries: [], tenants: 1, failed: lane.tenant };
        }
      })().then(result => {
        ready.push({ lane, result });
        waiter?.resolve();
      });
    };
    for (let i = 0; i < width; i++) {
      const lane = {};
      lanes.add(lane);
      read(lane);
    }
    try {
      while (lanes.size && !signal.aborted) {
        if (!ready.length) {
          waiter = Promise.withResolvers();
          await waiter.promise;
          waiter = undefined;
        }
        const resume = [],
          entries = [],
          failures = [];
        let tenants = 0;
        while (ready.length && tenants < batchSize) {
          const { lane, result } = ready[0];
          if (result.error) throw result.error;
          if (result.end) {
            ready.shift();
            exhausted = true;
            lanes.delete(lane);
            continue;
          }
          if (entries.length + result.entries.length > batchSize) break;
          ready.shift();
          entries.push(...result.entries);
          tenants += result.tenants;
          if (result.failed) failures.push(result.failed);
          resume.push(lane);
        }
        if (!resume.length) continue;
        yield { [discoveryPage]: true, entries, tenants, failures };
        for (const lane of resume) {
          if (exhausted && !lane.pages) lanes.delete(lane);
          else if (!signal.aborted) read(lane);
        }
      }
    } finally {
      await Promise.all(
        Array.from(lanes, async lane => {
          await lane.pending;
          await lane.pages?.return();
        }),
      );
      await directory.return();
    }
  }
  async function checkDirectory() {
    return checkStore({ read: fn => store.read(tx => fn(records(tx))) }, directory, system);
  }
  const scheduler = createRootScheduler({ ...scheduling, discover, clock, onError: report });
  async function create(input, seed) {
    assertJson(input);
    if (
      !input ||
      Object.keys(input).some(key => !['tenant', 'principals', 'credentials', 'sources'].includes(key))
    )
      invalid();
    const { tenant, principals, credentials, sources = [] } = cloneData(input);
    tenantId(tenant);
    if (!Array.isArray(sources) || (seed !== undefined && typeof seed !== 'function')) invalid();
    const runtime = await build(tenant);
    await runtime.identity.initialize({ policy: { tenant, principals }, credentials }, async tx => {
      const dir = records(tx);
      if (await dir.get(sourceKey(system, tenant))) fail('IDENTITY_EXISTS', 'Tenant already registered');
      if ((await tx.scan({ prefix: sourcePrefix(tenant), limit: 1 })).length)
        fail('IDENTITY_EXISTS', 'Tenant data already exists');
      const record = {
        id: tenant,
        owner: tenant,
        tenant: system,
        model: 'Tenant',
        createdAt: String(clock()),
        data: { catalog: catalog.storageId },
      };
      await mutateInTransaction(dir, directory, system, [{ type: 'put', record }]);
      if (sources.length)
        await mutateInTransaction(
          tx,
          catalog,
          tenant,
          sources.map(record => ({ type: 'put', record })),
        );
      if (seed) await seed(tx, runtime);
    });
    if (!seed && !sources.length) return { tenant };
    const lease = await acquire(tenant, runtime);
    try {
      for await (const entries of populated(tenant, Math.min(128, scheduling.reconcileBatchSize ?? 256)))
        if (entries.length) await scheduler.announce(entries);
    } catch (error) {
      report(error);
    } finally {
      lease.release();
    }
    return { tenant };
  }
  const listener = httpListener(async (request, response) => {
    try {
      const match = /^\/tenants\/([^/?#]+)(\/v1\/.*)$/.exec(request.url);
      if (!match || closing) fail('UNKNOWN_TENANT', 'Unknown route');
      let tenant;
      try {
        tenant = decodeURIComponent(match[1]);
      } catch {
        fail('UNKNOWN_TENANT', 'Unknown route');
      }
      if (encodeURIComponent(tenant) !== match[1]) fail('UNKNOWN_TENANT', 'Unknown route');
      request.url = match[2];
      await lookup(tenant, runtime => runtime.handle(request, response));
    } catch (error) {
      request.resume();
      const unknown = ['UNKNOWN_TENANT', 'INVALID_TENANT', 'INVALID_VALUE'].includes(error.code);
      if (!unknown) report(error);
      if (response.headersSent) return response.destroy();
      response.writeHead(unknown ? 404 : 503, { 'cache-control': 'no-store', connection: 'close' });
      response.end();
    }
  });
  function admit(fn) {
    if (closing) return Promise.reject(Object.assign(Error('Host closed'), { code: 'SERVICE_CLOSED' }));
    const work = fn();
    pending.add(work);
    work.finally(() => pending.delete(work)).catch(() => {});
    return work;
  }
  async function start({ host, port, reconcileMs = 60000, maxJobs = 100 } = {}) {
    if (started) invalid();
    started = true;
    try {
      const address = await listener.listen({ host, port });
      if (derivedRuntime && derivedConfig?.reconciler !== false) {
        derivedRuntime.startReconciler({ hostBudget: scheduling.hostBudget, onError: report, ...(derivedConfig?.reconciler ?? {}) });
      }
      if (reconcileMs === 0) void scheduler.reconcile();
      else scheduler.start({ reconcileMs, maxJobs });
      return address;
    } catch (error) {
      await derivedRuntime?.stopReconciler?.();
      await listener.close();
      throw error;
    }
  }
  function close() {
    closing = true;
    return (stopping ??= (async () => {
      await Promise.allSettled([...pending]);
      await derivedRuntime?.stopReconciler?.();
      await listener.close();
      await scheduler.stop();
      for (const opening of tenants.values()) {
        const runtime = await opening.catch(() => null);
        if (runtime) for (const unsubscribe of routes.get(runtime).unsubscribe) unsubscribe();
      }
      idle.clear();
      tenants.clear();
    })());
  }
  return Object.freeze({
    scheduler,
    ...(derivedRuntime ? { derived: derivedRuntime } : {}),
    list,
    checkDirectory: () => admit(checkDirectory),
    checkSharedQuotas: () => admit(() => checkSharedQuotas(store)),
    create: (...args) => admit(() => create(...args)),
    open: id => admit(() => lookup(id, runtime => runtime)),
    withTenant: (id, fn) => admit(() => lookup(id, fn)),
    cache: () => ({ runtimes: tenants.size, idle: idle.size, maxIdleTenants }),
    start: options => admit(() => start(options)),
    close,
  });
}
