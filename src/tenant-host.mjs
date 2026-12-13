import { prepareCatalog, validateRecord } from './catalog.mjs';
import { createEngine } from './lifecycle.mjs';
import { createIdentity } from './identity.mjs';
import { createCredentialCustody, createEffectWorker, effectSubscriptions } from './effects.mjs';
import { openObjectStore } from './objects.mjs';
import { createWebhookInbox } from './webhooks.mjs';
import { httpListener, serviceHandler } from './service.mjs';
import { checkStore } from './check.mjs';
import { createRootScheduler, scannedRoot, validateSubscriptions } from './root-scheduler.mjs';
import { mutateInTransaction } from './mutate.mjs';
import { namespace } from './namespace.mjs';
import { rootKey, sourceKey, sourcePrefix, timedRootsPrefix } from './keys.mjs';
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
  onError = () => {},
}) {
  if (
    !store?.capabilities?.durable ||
    !catalog?.identity ||
    typeof configure !== 'function' ||
    typeof clock !== 'function' ||
    typeof onError !== 'function' ||
    scheduling.discover ||
    scheduling.subscriptions
  )
    invalid();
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
    const engine = createEngine({ store, catalog, tenant });
    const config = await configure({ tenant, engine });
    const {
      keyring,
      getRestoreFence: readFence,
      passwordPolicy,
      logins,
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
    const identity = createIdentity({ engine, keyring, getRestoreFence, clock, passwordPolicy });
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
      effects = createEffectWorker({ ...worker, engine, custody, providers, clock });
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
      custody,
      effects,
      inbox,
      objects,
      subscriptions,
      handle,
      checkFence: getRestoreFence,
    };
  }
  // One listener per configured index handles transitions from empty to nonempty.
  // The scheduler only retains active groups. A cold, idle tenant needs no handlers.
  const unwatch = new Set(),
    subscriptionsByRoot = new WeakMap();
  function watch(runtime) {
    const byRoot = new Map(),
      watched = new Set();
    const key = (index, partition) => rootKey(catalog, { tenant: runtime.tenant, index, partition });
    for (const entry of runtime.subscriptions) {
      const signature = canonical(entry.index);
      byRoot.set(key(entry.index, entry.partition), entry);
      if (watched.has(signature)) continue;
      watched.add(signature);
      unwatch.add(
        runtime.engine.subscribeIndex(entry.index, partition => {
          const item = byRoot.get(key(entry.index, partition));
          if (item) scheduler[scannedRoot](item);
        }),
      );
    }
    subscriptionsByRoot.set(runtime, byRoot);
    return runtime;
  }
  // Only successful registrations can populate this cache. Concurrent
  // reconciliation and HTTP requests share one engine and its commit hooks.
  function open(tenant) {
    if (!tenants.has(tenant)) {
      const opening = build(tenant).then(async runtime => {
        await runtime.engine.install({ beforeCommit: runtime.checkFence });
        return watch(runtime);
      });
      tenants.set(tenant, opening);
      opening.catch(() => {
        if (tenants.get(tenant) === opening) tenants.delete(tenant);
      });
    }
    return tenants.get(tenant);
  }
  async function lookup(tenant) {
    tenantId(tenant);
    if (!tenants.has(tenant)) {
      const row = await store.read(tx => records(tx).get(sourceKey(system, tenant)));
      if (!row || check(row) !== tenant) fail('UNKNOWN_TENANT', 'Unknown tenant');
    }
    return open(tenant);
  }
  const timed = Object.values(catalog.indexes).some(index => index.timed);
  async function populated(id) {
    if (!timed) return [];
    const prefix = timedRootsPrefix(catalog, id);
    const scan = engine =>
      engine.read(async tx => {
        const headers = new Map();
        let gt;
        for (;;) {
          const rows = await tx.scan({ prefix, limit: 128, ...(gt ? { gt } : {}) });
          for (const row of rows) headers.set(row.key, row.value);
          if (rows.length < 128) return headers;
          gt = rows.at(-1).key;
        }
      });
    let headers;
    try {
      headers = await scan(
        tenants.has(id) ? (await open(id)).engine : createEngine({ store, catalog, tenant: id }),
      );
    } catch (error) {
      if (error.code !== 'CATALOG_MISMATCH') throw error;
      // A new release may need to install additive declarations first.
      headers = await scan((await open(id)).engine);
    }
    if (!headers.size) return [];
    const byRoot = subscriptionsByRoot.get(await open(id)),
      entries = [];
    for (const [key, header] of headers) {
      const entry = byRoot.get(key);
      if (entry) entries.push({ ...entry, [scannedRoot]: header });
    }
    return entries;
  }
  async function* discover() {
    const width = scheduling.concurrency ?? 4;
    const load = id =>
      populated(id).catch(error => {
        report(error);
        return [];
      });
    let batch = [];
    for await (const id of list()) {
      batch.push(id);
      if (batch.length === width) {
        for (const group of await Promise.all(batch.map(load))) yield* group;
        batch = [];
      }
    }
    for (const group of await Promise.all(batch.map(load))) yield* group;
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
    if (!tenants.has(tenant)) tenants.set(tenant, Promise.resolve(watch(runtime)));
    // A missed hint cannot invalidate the durable enrollment.
    try {
      await scheduler.announce(await populated(tenant));
    } catch (error) {
      report(error);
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
      const runtime = await lookup(tenant);
      request.url = match[2];
      await runtime.handle(request, response);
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
      const result = await scheduler.reconcile();
      if (result.discoveryError) fail(result.discoveryError, 'Tenant enumeration failed');
      const address = await listener.listen({ host, port });
      if (reconcileMs) scheduler.start({ reconcileMs, maxJobs });
      return address;
    } catch (error) {
      await listener.close();
      throw error;
    }
  }
  function close() {
    closing = true;
    return (stopping ??= (async () => {
      await Promise.allSettled([...pending]);
      await listener.close();
      await scheduler.stop();
      for (const unsubscribe of unwatch) unsubscribe();
      unwatch.clear();
      tenants.clear();
    })());
  }
  return Object.freeze({
    scheduler,
    list,
    checkDirectory: () => admit(checkDirectory),
    create: (...args) => admit(() => create(...args)),
    open: id => admit(() => lookup(id)),
    start: options => admit(() => start(options)),
    close,
  });
}
