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

// A bounded capacitated matching. Never materialize an array of advertised
// slots. Fill one slot per willing host before giving it a second queue.
// An augmenting path can move a flexible assignment to fit a constrained one.
function match(work, limits) {
  const assigned = new Map([...limits.keys()].map(id => [id, new Set()]));
  function place(item, seen) {
    let free;
    for (const {id} of item.hosts) {
      const used = assigned.get(id).size;
      if (used < limits.get(id) && (free === undefined || used < assigned.get(free).size)) free = id;
    }
    if (free !== undefined) {
      assigned.get(free).add(item);
      return true;
    }
    for (const {id} of item.hosts) {
      if (seen.has(id)) continue;
      seen.add(id);
      const held = assigned.get(id);
      for (const other of held) {
        if (!place(other,seen)) continue;
        held.delete(other);
        held.add(item);
        return true;
      }
    }
    return false;
  }
  for (const item of work) place(item,new Set());
  for (const [id,items] of assigned) for (const item of items) item.owner = id;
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
  const yielded = new WeakSet(), deferred = new Map();
  // Both replicas can observe a planned turn. Only one of them will
  // see the handler finish. Weak keys cannot retain an evicted route.
  const turns = new WeakMap();
  let turn = 0n;
  const distributed = !fixed || fixed.length > 0;
  let pending = false;

  const gap = BigInt(maxPriorityGap);
  const includeOldest = gap > 0n && Boolean(score);
  const limit = lookahead + (includeOldest ? 1 : 0);

  // Bound both views. Only consult the time ordering if the first view
  // missed ready work. Recreate this same shortlist after asynchronous I/O.
  async function shortlist(page, time, first) {
    if (!page.length || (!distributed && (page.length === 1 || yielded.has(page[0].row)))) return [];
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
    return candidates.length === 1 && page.length > 1 ? [] : candidates;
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
    if (pending || !candidates.length) return;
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

  function order(page, fresh, observation, system, now, permits, localRoom, slots = 1, retryMs = 1000) {
    const { candidates, hosts } = observation;
    if (!capacity(system) || fresh.length !== candidates.length ||
        candidates.some(({group,row},i) => fresh[i].group !== group || fresh[i].row !== row)) return page;
    const limits = new Map([[localId,slots]]);
    for (const h of hosts) if (capacity(h) && current(h,now) &&
      (h.workerSlots === undefined || (Number.isSafeInteger(h.workerSlots) && h.workerSlots > 0)))
      limits.set(h.serverId, h.workerSlots ?? slots);
    const live = hosts.filter(host => limits.has(host.serverId))
      .map(({serverId, cpuAvailable, memoryAvailable}) => Object.freeze({serverId, cpuAvailable, memoryAvailable}));
    if (!score && !live.length) return page;
    try {
      // Compare the same reported observations on all hosts. A newer
      // private sample still decides whether this host may actually run.
      const published = live.length && advisories?.lastPresence?.();
      const self = published?.serverId === localId && current(published, now) && capacity(published)
        ? published : system;
      live.push(Object.freeze({serverId:localId, cpuAvailable:self.cpuAvailable, memoryAvailable:self.memoryAvailable}));
      const work = [];
      for (const {group, row, info, signals} of candidates) {
        const snapshot = score && freezeDeep(structuredClone({...info, waitMs:now-info.nextDue}));
        const predictions = score && freezeDeep((signals ?? []).map(p =>
          p?.uncertain === false && current(p, now) ? structuredClone(p) : undefined));
        const hosts = [];
        for (const host of live) {
          const here = host.serverId === localId;
          if (!permits(group.admitWhen, here ? system : host, now) || (here && !localRoom(group))) continue;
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
      const lastTurn = item => live.length > 1 ? turns.get(item.group) ?? 0n : item.row.order.at(-1);
      work.sort((a,b) => compare(b.value,a.value) ||
        compare(a.row.contributions.best,b.row.contributions.best) ||
        compare(a.row.contributions.wake,b.row.contributions.wake) ||
        compare(lastTurn(a),lastTurn(b)) || compare(a.group.id,b.group.id));
      if (!work.length) return page;
      if (live.length > 1) {
        match(work, limits);
        for (const {group,owner} of work) if (owner) turns.set(group,++turn);
      }
      const seen = new Set(), preferred = [], takeover = [];
      for (const {group,owner} of work) {
        seen.add(group);
        if (owner && owner !== localId) {
          // Expiry is local and deliberately independent of the peer's
          // heartbeat. A live but stalled peer cannot renew this grace.
          const until = deferred.get(group.id);
          if (until === undefined) {
            if (deferred.size < 2 * lookahead) {
              deferred.set(group.id,now + BigInt(retryMs));
              continue;
            }
            // The directory can rotate faster than the grace period.
            // At capacity allow a claim instead of continually restarting
            // the grace on rediscovery. Retire expired hints opportunistically.
            for (const [key, deadline] of deferred) if (deadline <= now) deferred.delete(key);
          } else if (now < until) continue;
          takeover.push(group);
        } else if (yielded.has(group.row)) takeover.push(group);
        else preferred.push(group);
        deferred.delete(group.id);
        yielded.delete(group.row);
      }
      const ranked = takeover.concat(preferred);
      if (score && ranked[0] !== page[0] && preferred.includes(page[0]) &&
          work[0].value > work.find(item => item.group === page[0]).value) yielded.add(page[0].row);
      return ranked.concat(page.filter(group => !seen.has(group)));
    } catch (error) { report(error); return page; }
  }

  return { shortlist, observe, order, limit, crossRank:gap > 0n, busy: () => pending };
}
