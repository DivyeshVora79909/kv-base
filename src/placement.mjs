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

const compare = (a,b) => a === b ? 0 : a < b ? -1 : 1;

// One queue per host in each round. Try free hosts before moving a
// higher-ranked queue along an augmenting path. A flexible queue can
// thus leave a scarce eligible host to a more restricted queue.
function match(work, localId, hostCount) {
  if (hostCount === 1) return work.map(item => item.group);
  const preferred = [], fallback = [];
  let remaining = work;
  while (remaining.length) {
    const assigned = new Map(), next = [];
    function place(item, seen) {
      for (const {id} of item.hosts) {
        if (!assigned.has(id)) {
          assigned.set(id,item);
          return true;
        }
      }
      for (const {id} of item.hosts) {
        if (seen.has(id)) continue;
        seen.add(id);
        if (place(assigned.get(id), seen)) {
          assigned.set(id,item);
          return true;
        }
      }
      return false;
    }
    for (const item of remaining)
      if (assigned.size === hostCount || !place(item, new Set())) next.push(item);
    for (const [id, item] of assigned)
      (id === localId ? preferred : fallback).push(item.group);
    remaining = next;
  }
  // A peer preference never reserves work. The original queue remains
  // available if this host has capacity after trying its own assignments.
  return preferred.concat(fallback);
}

export function advisoryPlacement(options, report) {
  const { advisories, peers = [], prediction, score, maxPriorityGap = 0, lookahead = 8, timeoutMs = 25, ...unknown } = options ?? {};
  const local = advisories === undefined;
  const localId = local ? 'local' : advisories?.serverId;
  if (Object.keys(unknown).length || typeof localId !== 'string' || !localId ||
      (local ? !score || !Array.isArray(peers) || peers.length !== 0 || prediction !== undefined
        : typeof advisories.readPresence !== 'function') ||
      (typeof peers !== 'function' && !Array.isArray(peers)) ||
      (score !== undefined && typeof score !== 'function') ||
      (prediction !== undefined && (!score || typeof prediction !== 'function' ||
        typeof advisories.readPrediction !== 'function')) ||
      !Number.isSafeInteger(maxPriorityGap) || maxPriorityGap < 0 ||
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

  const gap = BigInt(maxPriorityGap);
  const includeOldest = gap > 0n && Boolean(score);
  const limit = lookahead + (includeOldest ? 1 : 0);

  // Bound both views. Only consult the time ordering if the first view
  // missed ready work. Recreate this same shortlist after asynchronous I/O.
  async function shortlist(page, time, first) {
    if (page.length < 2 || yielded.has(page[0].row)) return [];
    const last = page[0].row.contributions.best + gap;
    const groups = new Set(page.slice(0, lookahead));
    if (includeOldest && page.length > lookahead) {
      for (const group of await first(lookahead)) {
        if (group.row.contributions.wake > time) break;
        groups.add(group);
      }
    }
    const candidates = [];
    for (const group of groups) {
      const {row, scope, index, resource, priority, lane} = group;
      const {count, nextDue, wake, best} = row.contributions;
      if (best <= last) candidates.push({group, row, info: {
        tenant:scope.tenant, partition:scope.partition, index, resource, priority, lane, count, nextDue, wake,
      }});
    }
    return candidates;
  }

  // Cache I/O runs outside admission. Bound fan-out even for many signals
  // per queue. Drain started requests on failure or timeout before reuse.
  async function collect(candidates, expired) {
    const ids = fixed || roster(synchronous(peers()));
    const hosts = [];
    const jobs = ids.map(id => async () => {
      const host = await advisories.readPresence(id);
      if (host?.serverId === id) hosts.push(host);
    });
    if (prediction) for (const item of candidates) {
      const ref = synchronous(prediction(structuredClone(item.info)));
      const refs = ref === undefined ? [] : Array.isArray(ref) ? ref : [ref];
      if (refs.length > 8) invalid();
      item.signals = Array(refs.length).fill(undefined);
      for (const [i, entry] of refs.entries()) {
        if (entry === undefined) continue;
        const {id, partition} = entry;
        jobs.push(async () => {
          item.signals[i] = await advisories.readPrediction(item.group.engine, id, partition);
        });
      }
    }
    const queue = jobs.values();
    let failure;
    async function read() {
      for (const job of queue) {
        if (failure || expired()) return;
        try { await job(); }
        catch (error) { failure = {error}; }
      }
    }
    await Promise.all(Array.from({length:Math.min(16, jobs.length)}, read));
    if (failure) throw failure.error;
    return { candidates, hosts };
  }

  async function observe(candidates) {
    if (pending || candidates.length < 2) return;
    if (local) return { candidates, hosts: [] };
    pending = true;
    let timer, expired = false;
    const result = collect(candidates, () => expired).catch(report).finally(() => { pending = false; });
    try {
      return await Promise.race([result, new Promise(resolve => {
        timer = setTimeout(() => { expired = true; resolve(); }, timeoutMs);
      })]);
    } finally { clearTimeout(timer); }
  }

  function order(page, fresh, observation, system, now, permits, localRoom) {
    const { candidates, hosts } = observation;
    if (!capacity(system) || fresh.length !== candidates.length ||
        candidates.some(({group,row},i) => fresh[i].group !== group || fresh[i].row !== row)) return page;
    const live = hosts.filter(host => capacity(host) && current(host, now))
      .map(({serverId, cpuAvailable, memoryAvailable}) => Object.freeze({serverId, cpuAvailable, memoryAvailable}));
    if (!score && !live.length) return page;
    live.push(Object.freeze({serverId:localId, cpuAvailable:system.cpuAvailable, memoryAvailable:system.memoryAvailable}));
    try {
      const work = [];
      for (const {group, row, info, signals} of candidates) {
        const snapshot = score && freezeDeep(structuredClone({...info, waitMs:now-info.nextDue}));
        const predictions = score && freezeDeep((signals ?? []).map(p =>
          p?.uncertain === false && current(p, now) ? structuredClone(p) : undefined));
        const hosts = [];
        for (const host of live) {
          if (!permits(group.admitWhen, host, now) || (host.serverId === localId && !localRoom(group))) continue;
          const value = score
            ? synchronous(score({group:snapshot, host, predictions, prediction:predictions[0], now}))
            : affinity(group.id, host);
          if (!Number.isFinite(value)) invalid();
          hosts.push({id:host.serverId, value});
        }
        if (!hosts.length) continue;
        hosts.sort((a,b) => compare(b.value,a.value) || compare(a.id,b.id));
        work.push({group, row, hosts, value:score ? hosts[0].value : 0});
      }
      // Absolute scores retain signals shared by every host, e.g. backlog.
      // Stable identities settle ties independently of local insertion order.
      work.sort((a,b) => compare(b.value,a.value) ||
        compare(a.row.contributions.best,b.row.contributions.best) ||
        compare(a.row.contributions.wake,b.row.contributions.wake) || compare(a.group.id,b.group.id));
      const ranked = match(work, localId, live.length);
      if (!ranked.length) return page;
      if (ranked[0] !== page[0]) yielded.add(page[0].row);
      const seen = new Set(ranked);
      return ranked.concat(page.filter(group => !seen.has(group)));
    } catch (error) { report(error); return page; }
  }

  return { shortlist, observe, order, limit, crossRank:gap > 0n, busy: () => pending };
}
