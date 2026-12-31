import { randomUUID } from 'node:crypto';
import { cpus, freemem, totalmem } from 'node:os';
import { decodeDomain, fail, fingerprint } from './values.mjs';

// A refresh compares the exact bytes it observed before reading the KV.
// A second publisher may have finished in the meantime. Only one cache key
// participates and no cache operation belongs to a business transaction.
const replace = `local old = redis.call('GET', KEYS[1]) or ''
if old ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
return 1`;
const natural = n => Number.isSafeInteger(n) && n >= 0;
const fraction = n => Number.isFinite(n) && n >= 0 && n <= 1;
const metrics = x => fraction(x?.cpuAvailable) && fraction(x?.memoryAvailable) &&
  (x.workerSlots === undefined || natural(x.workerSlots));
const slots = x => x.workerSlots === undefined ? {} : {workerSlots:x.workerSlots};
const invalid = () => fail('INVALID_ADVISORY', 'Invalid cache configuration or advisory scope');

function cpuCounters() {
  let total = 0, idle = 0;
  for (const { times } of cpus()) {
    idle += times.idle;
    total += times.idle + times.user + times.nice + times.sys + times.irq;
  }
  return { total, idle };
}

/** Optional operator channel. The caller owns the Dragonfly connection.
 * Freshness is an observation age, never proof of a complete queue or lease.
 */
export function createDragonflyAdvisories({
  client, deployment, clock = Date.now, sampleSystem,
  ttlMs = 15000, timeoutMs = 100, maxInFlight = 16, maxQueued = 64, maxBytes = 65536,
} = {}) {
  if (typeof client?.sendCommand !== 'function' || typeof clock !== 'function' ||
      typeof deployment !== 'string' || !deployment ||
      (sampleSystem !== undefined && typeof sampleSystem !== 'function') ||
      !natural(maxQueued) || maxQueued > 2147483647 ||
      ![ttlMs, timeoutMs, maxInFlight, maxBytes].every(n => natural(n) && n > 0 && n <= 2147483647))
    invalid();

  const serverId = randomUUID(), prefix = 'kv-base:advice:1:' + fingerprint(deployment) + ':';
  const presenceKey = id => prefix + 'host:' + fingerprint(decodeDomain('id', id));
  let previous = sampleSystem ? null : cpuCounters();
  let pending = 0, timer;
  const now = () => {
    const n = clock();
    if (!natural(n) || !natural(n + ttlMs)) invalid();
    return n;
  };
  function sample() {
    if (sampleSystem) return sampleSystem();
    const current = cpuCounters();
    const cpuAvailable = (current.idle - previous.idle) / (current.total - previous.total);
    previous = current;
    return { cpuAvailable, memoryAvailable: freemem() / totalmem() };
  }

  // Queue compact reads only. A queued request spends its original time
  // budget. Keep a timed-out command counted until the client settles it.
  const waiting = new Set();
  let stalled = 0;
  function command(args) {
    if (pending >= maxInFlight &&
        (args[0] !== 'GETRANGE' || waiting.size >= maxQueued || stalled === pending)) return;
    return new Promise(resolve => {
      const until = performance.now() + timeoutMs;
      let expired = false;
      function expire() {
        if (!waiting.delete(start)) stalled++;
        expired = true;
        resolve();
      }
      const timer = setTimeout(expire, timeoutMs);
      function start() {
        waiting.delete(start);
        if (performance.now() >= until) {
          clearTimeout(timer);
          resolve();
          return;
        }
        pending++;
        Promise.resolve().then(() => client.sendCommand(args)).catch(() => undefined).then(value => {
          clearTimeout(timer);
          if (expired) stalled--;
          pending--;
          resolve(value);
          while (pending < maxInFlight && waiting.size) waiting.values().next().value();
        });
      }
      if (pending < maxInFlight) start();
      else waiting.add(start);
    });
  }

  async function fetch(key) {
    // GETRANGE's last offset is inclusive. One byte of lookahead detects
    // oversized values without reading an unbounded cache entry.
    const raw = await command(['GETRANGE', key, '0', String(maxBytes)]);
    if (typeof raw !== 'string' || Buffer.byteLength(raw) > maxBytes) return {};
    if (raw) {
      try {
        const data = JSON.parse(raw), current = now();
        if (data?.key === key && typeof data.serverId === 'string' && data.serverId &&
            natural(data.observedAt) && data.observedAt <= current &&
            natural(data.expiresAt) && current < Math.min(data.expiresAt, data.observedAt + ttlMs))
          return { raw, data };
      } catch { /* malformed observations fall back to the source */ }
    }
    return { raw };
  }
  async function publish(raw, data) {
    const remaining = data.expiresAt - now();
    if (raw === undefined || remaining <= 0) return false;
    const value = JSON.stringify(data);
    if (Buffer.byteLength(value) > maxBytes) return false;
    return (await command(['EVAL', replace, '1', data.key, raw, value, String(remaining)])) === 1;
  }

  let lastPresence;
  async function publishPresence() {
    const key = presenceKey(serverId);
    const { raw } = await fetch(key);
    const observedAt = now(), system = sample();
    if (!metrics(system)) return false;
    const { cpuAvailable, memoryAvailable } = system;
    const report = { serverId, observedAt, expiresAt: observedAt + ttlMs, cpuAvailable, memoryAvailable, ...slots(system) };
    const sent = await publish(raw, { key, ...report });
    if (sent && (!lastPresence || observedAt >= lastPresence.observedAt)) lastPresence = Object.freeze(report);
    return sent;
  }
  async function readPresence(id) {
    const { data } = await fetch(presenceKey(id));
    if (data?.serverId !== id || !metrics(data)) return null;
    const { observedAt, expiresAt, cpuAvailable, memoryAvailable } = data;
    return { serverId: id, observedAt, expiresAt, cpuAvailable, memoryAvailable, ...slots(data) };
  }
  function start() {
    if (timer) return;
    const beat = () => publishPresence().catch(() => false);
    timer = setInterval(beat, Math.max(1, Math.floor(ttlMs / 3)));
    timer.unref();
    return beat();
  }
  function stop() {
    clearInterval(timer);
    timer = undefined;
  }

  // Coalesce only simultaneous advisory reads. An explicit refresh starts
  // a new observation even while an older read is waiting for the store.
  const reading = new Map();
  async function readPrediction(engine, id, partition = [], { refresh = false } = {}) {
    const { catalog, derived } = engine;
    const spec = derived?.specs?.[id];
    if (!catalog?.derivedDefinitions?.length || spec?.consistency !== 'eventual' || typeof refresh !== 'boolean')
      invalid();
    const tuple = decodeDomain(spec.contract.partition, partition);
    const key = prefix + 'estimate:' + fingerprint([catalog.identity, derived.namespace, id, tuple]);
    if (refresh) {
      reading.delete(key);
      return observe(derived, spec, id, tuple, key, true);
    }
    const current = reading.get(key), started = now();
    if (current?.derived === derived && current.started <= started &&
        started - current.started < Math.min(timeoutMs, ttlMs))
      return structuredClone(await current.result);

    const result = observe(derived, spec, id, tuple, key, false);
    if (!current && reading.size >= maxInFlight + maxQueued) return result;
    reading.set(key, { derived, started, result });
    try { return await result; }
    finally {
      if (reading.get(key)?.result === result) reading.delete(key);
    }
  }

  async function observe(derived, spec, id, tuple, key, refresh) {
    const { raw, data } = await fetch(key);
    const fields = Object.keys(spec.contract.aggregates);
    if (!refresh && data && natural(data.size) && natural(data.pendingCount) &&
        typeof data.uncertain === 'boolean' && data.aggregates && typeof data.aggregates === 'object' &&
        !Array.isArray(data.aggregates) && Object.keys(data.aggregates).length === fields.length &&
        fields.every(name => Object.hasOwn(data.aggregates, name))) {
      const { serverId, observedAt, expiresAt, size, pendingCount, uncertain, aggregates } = data;
      return { serverId, observedAt, expiresAt, size, pendingCount, uncertain, aggregates, source: 'dragonfly' };
    }
    const observedAt = now();
    const result = await derived.readEstimate(id, tuple);
    // Keep the public report JSON-compatible, including exact large integers.
    const aggregates = JSON.parse(JSON.stringify(result.estimated.aggregates,
      (_, v) => typeof v === 'bigint' ? String(v) : v));
    const prediction = {
      serverId, observedAt, expiresAt: observedAt + ttlMs, aggregates,
      size: result.estimated.size, pendingCount: result.pendingCount,
      uncertain: !result.hydrated || result.uncertain || !result.unknownDirtyBounded,
    };
    await publish(raw, { key, ...prediction });
    if (now() >= prediction.expiresAt) prediction.uncertain = true;
    return { ...prediction, source: 'kv' };
  }
  return Object.freeze({ serverId, publishPresence, lastPresence: () => lastPresence, readPresence, readPrediction, start, stop });
}
