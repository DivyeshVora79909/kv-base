import { fail, fingerprint, freezeDeep } from './values.mjs';

const invalid = () => fail('INVALID_SCHEDULE', 'Invalid advisory placement policy');
const fraction = x => Number.isFinite(x) && x >= 0 && x <= 1;
const capacity = x => fraction(x?.cpuAvailable) && fraction(x?.memoryAvailable);
const current = (x, now) => Number.isSafeInteger(x?.observedAt) && x.observedAt >= 0 &&
  Number.isSafeInteger(x.expiresAt) && x.observedAt <= now && x.expiresAt > now;

// Weighted rendezvous affinity. Every host computes the same value for a
// given queue/report pair without electing a leader or writing to a lease.
function affinity(key, host) {
  const bits = fingerprint([key, host.serverId]).slice(0, 12);
  const unit = (Number.parseInt(bits, 16) + 1) / (2 ** 48 + 1);
  return Math.min(host.cpuAvailable, host.memoryAvailable) / -Math.log(unit);
}

function synchronous(value) {
  if (typeof value?.then === 'function') {
    Promise.resolve(value).catch(() => {});
    invalid();
  }
  return value;
}

export function advisoryPlacement(options, report) {
  const { advisories, peers = [], prediction, score, lookahead = 8, timeoutMs = 25, ...unknown } = options ?? {};
  const localId = advisories?.serverId;
  if (Object.keys(unknown).length || typeof localId !== 'string' || !localId ||
      typeof advisories.readPresence !== 'function' ||
      (typeof peers !== 'function' && !Array.isArray(peers)) ||
      (score !== undefined && typeof score !== 'function') ||
      (prediction !== undefined && (!score || typeof prediction !== 'function' ||
        typeof advisories.readPrediction !== 'function')) ||
      !Number.isSafeInteger(lookahead) || lookahead < 2 || lookahead > 64 ||
      !Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2147483647) invalid();
  function roster(ids) {
    if (!Array.isArray(ids) || ids.length > 64) invalid();
    for (const id of ids) if (typeof id !== 'string' || !id) invalid();
    return [...new Set(ids)].filter(id => id !== localId);
  }
  const fixed = Array.isArray(peers) && roster(peers);
  const yielded = new WeakSet();
  let pending = false;

  // Observe only the leading tie. Rows and membership are checked again
  // after the await. No cache I/O runs in the admission critical section.
  async function collect(candidates) {
    const ids = fixed || roster(synchronous(peers()));
    const jobs = ids.map(async id => {
      const host = await advisories.readPresence(id);
      return host?.serverId === id ? host : null;
    });
    if (prediction) for (const item of candidates) jobs.push((async () => {
      const ref = synchronous(prediction(structuredClone(item.info)));
      if (ref === undefined) return;
      return advisories.readPrediction(item.group.engine, ref.id, ref.partition);
    })());
    const results = await Promise.allSettled(jobs);
    const error = results.find(r => r.status === 'rejected');
    if (error) throw error.reason;
    const hosts = results.slice(0, ids.length).map(r => r.value);
    for (const [i, item] of candidates.entries()) item.prediction = results[ids.length+i]?.value;
    return { candidates, hosts };
  }

  async function observe(page) {
    if (pending || page.length < 2 || yielded.has(page[0].row)) return;
    const candidates = [];
    for (const group of page) {
      const { row, scope, index, resource, priority, lane } = group;
      if (row.contributions.best !== page[0].row.contributions.best) break;
      const { count, nextDue, wake } = row.contributions;
      candidates.push({ group, row, info: { tenant: scope.tenant, partition: scope.partition, index,
        resource, priority, lane, count, nextDue, wake } });
    }
    if (candidates.length < 2) return;
    // A timeout releases dispatch. Leave the in-flight slot occupied until
    // even a late KV fallback finishes, so a dead peer cannot pile up work.
    pending = true;
    let timer;
    const result = collect(candidates).catch(report).finally(() => { pending = false; });
    try {
      return await Promise.race([result, new Promise(resolve => { timer = setTimeout(resolve, timeoutMs); })]);
    } finally { clearTimeout(timer); }
  }

  function order(page, observation, system, now, permits) {
    if (!observation || !capacity(system)) return;
    const { candidates, hosts } = observation;
    if (candidates.some(({group,row},i) => page[i] !== group || row !== group.row) ||
        yielded.has(page[0].row)) return;
    const live = hosts.filter(host => capacity(host) && current(host, now))
      .map(({serverId, cpuAvailable, memoryAvailable}) => Object.freeze({serverId, cpuAvailable, memoryAvailable}));
    if (!score && !live.length) return;
    const self = Object.freeze({ serverId: localId, cpuAvailable: system.cpuAvailable, memoryAvailable: system.memoryAvailable });
    try {
      const ranked = candidates.map(({ group, info, prediction }) => {
        const snapshot = score && freezeDeep(structuredClone(info));
        const estimate = prediction?.uncertain === false && current(prediction, now)
          ? freezeDeep(structuredClone(prediction)) : undefined;
        function value(host) {
          if (!score) return affinity(group.id, host);
          const result = synchronous(score({ group: snapshot, host, prediction: estimate, now }));
          if (!Number.isFinite(result)) invalid();
          return result;
        }
        let best;
        for (const host of live) {
          if (!permits(group.admitWhen, host, now)) continue;
          best = Math.max(best ?? -Infinity, value(host));
        }
        // Prefer the work for which this host has the greatest advantage.
        // A negative advantage never rules out running a job locally.
        const advantage = value(self) - (best ?? 0);
        if (!Number.isFinite(advantage)) invalid();
        return { group, advantage };
      });
      ranked.sort((a,b) => b.advantage - a.advantage);
      if (ranked[0].group !== page[0]) yielded.add(page[0].row);
      for (const [i,item] of ranked.entries()) page[i] = item.group;
    } catch (error) { report(error); }
  }

  return { observe, order, lookahead, busy: () => pending };
}
