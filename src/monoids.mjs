import { canonical, compareDomain, decodeDomain, fail, fingerprint, freezeDeep } from './values.mjs';

const integer = value => decodeDomain('integer', value);
const text = value => decodeDomain('string', value);

function pickMode(domain, candidates) {
  let bestVal = null,
    bestFreq = 0n;
  for (const [val, freq] of candidates) {
    if (freq <= 0n || val === null) continue;
    if (freq > bestFreq || (freq === bestFreq && compareDomain(domain, val, bestVal) < 0)) {
      bestVal = val;
      bestFreq = freq;
    }
  }
  return [bestVal, bestFreq];
}

// Run-length summaries need equal values to be contiguous. The same proof
// applies to selector mappings from source records and from root summaries.
export function checkOrderedInputs(contract, mapping, label, code) {
  const first = Array.isArray(mapping.order) ? mapping.order[0] : mapping.order;
  const domain = Array.isArray(contract.order) ? contract.order[0] : contract.order;
  for (const [name, agg] of Object.entries(contract.aggregates)) {
    if (agg.implementation.requiresInputOrder &&
        (domain !== contract.inputs[agg.input] || canonical(first) !== canonical(mapping.inputs[agg.input])))
      fail(code, `Exact ${agg.monoid} aggregate "${name}" on ${label} requires ordering by its input (order[0] must equal inputs.${agg.input})`);
  }
}

function makeModeMonoid(domain) {
  const decode = value => decodeDomain(domain, value);
  return {
    version: '1',
    inputDomain: domain,
    requiresInputOrder: true,
    identity: () => ({
      size: 0n,
      firstValue: null,
      firstRun: 0n,
      lastValue: null,
      lastRun: 0n,
      modeValue: null,
      modeFreq: 0n,
    }),
    lift: value => {
      const v = decode(value);
      return {
        size: 1n,
        firstValue: v,
        firstRun: 1n,
        lastValue: v,
        lastRun: 1n,
        modeValue: v,
        modeFreq: 1n,
      };
    },
    combine: (a, b) => {
      if (a.size === 0n) return b;
      if (b.size === 0n) return a;
      const sameBoundary = a.lastValue === b.firstValue;
      const firstRun = a.firstRun === a.size && a.firstValue === b.firstValue ? a.firstRun + b.firstRun : a.firstRun;
      const lastRun = b.lastRun === b.size && b.lastValue === a.lastValue ? b.lastRun + a.lastRun : b.lastRun;
      const candidates = [
        [a.modeValue, a.modeFreq],
        [b.modeValue, b.modeFreq],
      ];
      if (sameBoundary) candidates.push([a.lastValue, a.lastRun + b.firstRun]);
      const [modeValue, modeFreq] = pickMode(domain, candidates);
      return {
        size: a.size + b.size,
        firstValue: a.firstValue,
        firstRun,
        lastValue: b.lastValue,
        lastRun,
        modeValue,
        modeFreq,
      };
    },
    finalize: summary => ({
      count: summary.size,
      mode: summary.modeValue,
      frequency: summary.modeFreq,
    }),
  };
}

/** Exact frequency vector monoid over a small fixed set of string states.
 * Supports O(1) exact range counts, proportions, mode, and RAM estimation.
 */
export function createFrequencyMonoid(states, { version = '1' } = {}) {
  if (!Array.isArray(states) || !states.length || states.some(s => typeof s !== 'string' || !s.length))
    fail('INVALID_CATALOG', 'Frequency monoid requires a nonempty array of state names');
  const sorted = [...new Set(states)].sort((a, b) => compareDomain('string', a, b));
  if (sorted.length !== states.length) fail('INVALID_CATALOG', 'Frequency monoid states must be distinct');
  const allowed = new Set(sorted);
  const zero = () => Object.fromEntries(sorted.map(s => [s, 0n]));
  return freezeDeep({
    // A digest has no colon, so it cannot collide with a simple version.
    version: String(version).includes(':') || sorted.some(s => /[:,]/.test(s))
      ? fingerprint(['frequency', version, sorted])
      : `${version}:${sorted.join(',')}`,
    inputDomain: 'string',
    states: sorted,
    commutative: true,
    identity: zero,
    lift: value => {
      const s = text(value);
      if (!allowed.has(s)) fail('INVALID_VALUE', `Unknown frequency state ${s}`);
      const counts = zero();
      counts[s] = 1n;
      return counts;
    },
    combine: (a, b) => {
      const out = Object.create(null);
      for (const s of sorted) out[s] = a[s] + b[s];
      return out;
    },
    remove: (total, part) => {
      const out = Object.create(null);
      for (const s of sorted) out[s] = total[s] - part[s];
      return out;
    },
    estimate: (persisted, added, removed) => {
      const out = Object.create(null);
      for (const s of sorted) out[s] = persisted[s] + added[s] - removed[s];
      return out;
    },
    bounds: (persisted, dirtyCount) => {
      const d = BigInt(dirtyCount);
      const low = Object.create(null),
        high = Object.create(null);
      for (const s of sorted) {
        low[s] = persisted[s] > d ? persisted[s] - d : 0n;
        high[s] = persisted[s] + d;
      }
      return { lower: low, upper: high };
    },
    finalize: summary => {
      let total = 0n,
        mode = null,
        modeFreq = 0n;
      for (const s of sorted) {
        const c = summary[s];
        total += c;
        if (c > modeFreq) {
          mode = s;
          modeFreq = c;
        }
      }
      return { total, counts: { ...summary }, mode, modeFrequency: modeFreq };
    },
  });
}

/** Associative monoid for validating an entire chronological state history.
 * V(A + B) = V(A) && V(B) && T(A.last, B.first).
 */
export function createStateMachineMonoid({ states, initial, allow, version = '1' }) {
  if (!Array.isArray(states) || !states.length || states.some(s => typeof s !== 'string' || !s.length))
    fail('INVALID_CATALOG', 'State machine monoid requires a nonempty list of states');
  const sorted = [...new Set(states)].sort((a, b) => compareDomain('string', a, b));
  if (sorted.length !== states.length) fail('INVALID_CATALOG', 'State machine states must be distinct');
  const allowed = new Set(sorted);
  if (!Array.isArray(initial) || !initial.length || initial.some(s => !allowed.has(s)))
    fail('INVALID_CATALOG', 'State machine requires valid initial states');
  if (!allow || typeof allow !== 'object' || Array.isArray(allow))
    fail('INVALID_CATALOG', 'State machine requires an allow transition map');
  const edges = new Map();
  for (const s of sorted) edges.set(s, new Set());
  for (const [from, targets] of Object.entries(allow)) {
    if (!allowed.has(from) || !Array.isArray(targets) || targets.some(t => !allowed.has(t)))
      fail('INVALID_CATALOG', `Invalid state machine transition from ${from}`);
    edges.set(from, new Set(targets));
  }
  const initialSet = new Set(initial);
  const graph = sorted.map(s => [s, [...edges.get(s)].sort()]);
  const starts = [...initialSet].sort();
  const ambiguous = String(version).includes(':') || sorted.some(s => /[:,;|\[\]]/.test(s));
  const monoid = freezeDeep({
    version: ambiguous
      ? fingerprint(['state-machine', version, starts, graph])
      : `${version}:${starts.join(',')}|${graph.map(([s, targets]) => `${s}:[${targets.join(',')}]`).join(';')}`,
    inputDomain: 'string',
    identity: () => ({ count: 0n, first: null, last: null, valid: true }),
    lift: value => {
      const s = text(value);
      if (!allowed.has(s)) fail('INVALID_VALUE', `Unknown state machine value ${s}`);
      return { count: 1n, first: s, last: s, valid: true };
    },
    combine: (a, b) => {
      if (a.count === 0n) return b;
      if (b.count === 0n) return a;
      const valid = a.valid && b.valid && edges.get(a.last).has(b.first);
      return { count: a.count + b.count, first: a.first, last: b.last, valid };
    },
    finalize: summary => ({
      count: summary.count,
      first: summary.first,
      last: summary.last,
      valid: summary.count === 0n ? true : summary.valid && initialSet.has(summary.first),
    }),
  });
  const validator = freezeDeep({
    version: monoid.version,
    validate: (aggregates, { aggregate = 'history' } = {}) => {
      const summary = Object.hasOwn(aggregates, aggregate)
        ? aggregates[aggregate]
        : Object.values(aggregates).find(v => v && typeof v === 'object' && Object.hasOwn(v, 'first') && Object.hasOwn(v, 'valid'));
      if (!summary) return false;
      return summary.count === 0n || (summary.valid === true && initialSet.has(summary.first));
    },
  });
  return { monoid, validator };
}

/** Constant-field exact summaries. BigInt byte/arithmetic cost is additional. */
export const standardMonoids = freezeDeep({
  sum: {
    commutative: true,
    version: '1',
    inputDomain: 'integer',
    identity: () => 0n,
    lift: integer,
    combine: (a, b) => a + b,
    remove: (total, part) => total - part,
    estimate: (persisted, added, removed) => persisted + added - removed,
    bounds: (persisted, dirtyCount, { minContribution, maxContribution } = {}) => {
      if (minContribution === undefined || maxContribution === undefined) return null;
      const d = BigInt(dirtyCount);
      return { lower: persisted + d * integer(minContribution), upper: persisted + d * integer(maxContribution) };
    },
  },
  prefix: {
    version: '1',
    inputDomain: 'integer',
    identity: () => ({ sum: 0n, minPrefix: 0n }),
    lift: value => {
      const sum = integer(value);
      return { sum, minPrefix: sum < 0n ? sum : 0n };
    },
    combine: (a, b) => ({
      sum: a.sum + b.sum,
      minPrefix: a.minPrefix < a.sum + b.minPrefix ? a.minPrefix : a.sum + b.minPrefix,
    }),
  },
  min: {
    version: '1',
    inputDomain: 'integer',
    identity: () => null,
    lift: integer,
    combine: (a, b) => (a === null ? b : b === null ? a : a < b ? a : b),
    estimate: (persisted, added) => {
      if (persisted === null) return added;
      if (added === null) return persisted;
      return added < persisted ? added : persisted;
    },
  },
  max: {
    version: '1',
    inputDomain: 'integer',
    identity: () => null,
    lift: integer,
    combine: (a, b) => (a === null ? b : b === null ? a : a > b ? a : b),
    estimate: (persisted, added) => {
      if (persisted === null) return added;
      if (added === null) return persisted;
      return added > persisted ? added : persisted;
    },
  },
  variance: {
    commutative: true,
    version: '1',
    inputDomain: 'integer',
    identity: () => ({ n: 0n, sum: 0n, sumSquares: 0n }),
    lift: value => {
      const x = integer(value);
      return { n: 1n, sum: x, sumSquares: x * x };
    },
    combine: (a, b) => ({ n: a.n + b.n, sum: a.sum + b.sum, sumSquares: a.sumSquares + b.sumSquares }),
    remove: (a, b) => ({ n: a.n - b.n, sum: a.sum - b.sum, sumSquares: a.sumSquares - b.sumSquares }),
    estimate: (persisted, added, removed) => ({
      n: persisted.n + added.n - removed.n,
      sum: persisted.sum + added.sum - removed.sum,
      sumSquares: persisted.sumSquares + added.sumSquares - removed.sumSquares,
    }),
    finalize: s => {
      if (s.n === 0n) return { count: 0n, mean: null, variance: null, stdDev: null, varianceNumerator: 0n, varianceDenominator: 0n };
      const num = s.n * s.sumSquares - s.sum * s.sum;
      const den = s.n * s.n;
      const mean = Number(s.sum) / Number(s.n);
      const variance = Number(num) / Number(den);
      return { count: s.n, mean, variance, stdDev: Math.sqrt(Math.max(0, variance)), varianceNumerator: num, varianceDenominator: den };
    },
  },
  moments: {
    commutative: true,
    version: '1',
    inputDomain: 'integer',
    identity: () => ({ n: 0n, m1: 0n, m2: 0n, m3: 0n, m4: 0n }),
    lift: value => {
      const x = integer(value),
        x2 = x * x;
      return { n: 1n, m1: x, m2: x2, m3: x2 * x, m4: x2 * x2 };
    },
    combine: (a, b) => ({
      n: a.n + b.n,
      m1: a.m1 + b.m1,
      m2: a.m2 + b.m2,
      m3: a.m3 + b.m3,
      m4: a.m4 + b.m4,
    }),
    remove: (a, b) => ({
      n: a.n - b.n,
      m1: a.m1 - b.m1,
      m2: a.m2 - b.m2,
      m3: a.m3 - b.m3,
      m4: a.m4 - b.m4,
    }),
    estimate: (p, a, r) => ({
      n: p.n + a.n - r.n,
      m1: p.m1 + a.m1 - r.m1,
      m2: p.m2 + a.m2 - r.m2,
      m3: p.m3 + a.m3 - r.m3,
      m4: p.m4 + a.m4 - r.m4,
    }),
    finalize: s => {
      if (s.n === 0n) return { count: 0n, mean: null, variance: null, stdDev: null, skewness: null, kurtosis: null };
      const n = Number(s.n);
      const mean = Number(s.m1) / n;
      const ex2 = Number(s.m2) / n;
      const ex3 = Number(s.m3) / n;
      const ex4 = Number(s.m4) / n;
      const variance = Math.max(0, ex2 - mean * mean);
      const stdDev = Math.sqrt(variance);
      if (variance === 0) return { count: s.n, mean, variance: 0, stdDev: 0, skewness: 0, kurtosis: 0 };
      const mu3 = ex3 - 3 * mean * ex2 + 2 * mean ** 3;
      const mu4 = ex4 - 4 * mean * ex3 + 6 * mean * mean * ex2 - 3 * mean ** 4;
      return {
        count: s.n,
        mean,
        variance,
        stdDev,
        skewness: mu3 / stdDev ** 3,
        kurtosis: mu4 / (variance * variance),
      };
    },
  },
  mode: makeModeMonoid('integer'),
  stringMode: makeModeMonoid('string'),
});
