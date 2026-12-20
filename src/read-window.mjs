import { createOrderedStream } from './ordered-stream.mjs';
import { canonical, compareDomain, decodeDomain, fail } from './values.mjs';
import { rootKey, nodeKey, occurrenceToken } from './keys.mjs';
import { normalizeRange, compareKey, belowRange, aboveRange } from './range.mjs';
import { normalizeScope } from './index-declaration.mjs';
import { packedReadTx } from './packed-storage.mjs';

const invalid = () => fail('INVALID_READ', 'Invalid read window options');
const corrupt = () => fail('CORRUPT_STATE', 'Invalid read window tree');
function fields(value, allowed) {
  if (!value || typeof value !== 'object' || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) invalid();
  for (const key of Reflect.ownKeys(value)) {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (!allowed.includes(key) || !descriptor.enumerable || !Object.hasOwn(descriptor, 'value')) invalid();
  }
}
const natural = value => Number.isSafeInteger(value) && value >= 0;
const bytes = value => Buffer.byteLength(canonical(value));

/** Distinct leading tuples shared by one or more ordered partitions.
 * A lagging iterator seeks straight to the largest head in the same snapshot.
 */
export async function treeDistinct(tx, catalog, scopes, options) {
  fields(options, ['prefixLength', 'limit', 'range', 'maxReads']);
  const { prefixLength, limit, maxReads = 100000 } = options;
  if (
    !Array.isArray(scopes) ||
    !scopes.length ||
    !natural(prefixLength) ||
    !prefixLength ||
    !natural(limit) ||
    !natural(maxReads)
  )
    invalid();
  canonical(scopes);
  const fixed = structuredClone(scopes).map(scope => normalizeScope(catalog, scope));
  let domain;
  for (const scope of fixed) {
    rootKey(catalog, scope);
    const prefix = catalog.views[scope.view].contract.order.slice(0, prefixLength);
    if (
      scope.tenant !== fixed[0].tenant ||
      prefix.length !== prefixLength ||
      (domain && canonical(prefix) !== canonical(domain))
    )
      invalid();
    domain = prefix;
  }
  const range = normalizeRange(domain, options.range);
  if (range.lower?.sourceId !== undefined || range.upper?.sourceId !== undefined) invalid();
  const metrics = { reads: 0, seeks: 0 },
    values = [];
  if (!limit) return { values, metrics };
  function fetch(keys) {
    metrics.reads += keys.length;
    if (metrics.reads > maxReads) fail('WORK_LIMIT', 'Distinct read budget exceeded');
    return tx.getMany(keys);
  }
  const groups = fixed.map(scope => {
    let stream;
    return [
      {
        async next(before) {
          stream ??= await createOrderedStream(catalog, scope, {}, fetch);
          metrics.seeks++;
          return stream.next(before);
        },
      },
    ];
  });
  await intersectPrefixes(groups, domain, range, limit, 32, value => values.push(value));
  return { values, metrics };
}

// Each requested partition can have several authorized owner streams.
// Take their union within the partition and intersect across partitions.
// A head beyond the current cut is retained until the other streams catch up.
export async function intersectPrefixes(groups, domain, range, limit, batchSize, output) {
  const compare = (a, b) => compareDomain(domain, a, b);
  const prefix = node => node.order.slice(0, domain.length);
  const items = groups.flat();
  let lower = range.lower;
  for (let count = 0; count < limit; ) {
    const before = lower && (node => belowRange(domain, { order: prefix(node) }, { lower }));
    const pending = items.filter(
      item => !Object.hasOwn(item, 'head') || (item.head && before && before(item.head)),
    );
    for (let i = 0; i < pending.length; i += batchSize) {
      const results = await Promise.allSettled(
        pending.slice(i, i + batchSize).map(async item => {
          item.head = await item.next(before);
        }),
      );
      const error = results.find(r => r.status === 'rejected');
      if (error) throw error.reason;
    }
    let largest,
      aligned = true;
    for (const group of groups) {
      let first;
      for (const { head } of group)
        if (head) {
          const value = prefix(head);
          if (!first || compare(value, first) < 0) first = value;
        }
      if (!first || aboveRange(domain, { order: first }, range)) return;
      if (largest && compare(largest, first) !== 0) aligned = false;
      if (!largest || compare(first, largest) > 0) largest = first;
    }
    if (aligned) {
      output(largest);
      count++;
    }
    lower = { value: largest, inclusive: !aligned };
  }
}

/** Privileged raw occurrences. Use one read-only transaction for all composed windows.
 * Bytes are logical encoding charges checked after the adapter's eager batch clone;
 * they do not bound heap allocation or network transfer. Hard limits return no page.
 */
export function treeReadWindow(tx, catalog, scope, options) {
  return readWindow(tx, catalog, scope, options);
}

// The private page control collects the partition revision and a one-row
// lookahead. Neither the lookahead nor its bytes count as disclosed output.
export function readWindow(tx, catalog, scope, options, page, inspect) {
  scope = normalizeScope(catalog, scope);
  if (catalog.indexes?.[scope.view]?.packKey) tx = packedReadTx(tx, catalog, scope);
  fields(options, ['ranks', 'range', 'limits']);
  fields(options.limits, ['maxNodes', 'maxBatches', 'maxBytes', 'maxOutput', 'batchKeys']);
  const limits = { ...options.limits };
  for (const name of ['maxNodes', 'maxBatches', 'maxBytes', 'maxOutput', 'batchKeys']) {
    if (!natural(limits[name])) invalid();
  }
  if (limits.batchKeys === 0 || !tx || typeof tx.getMany !== 'function') invalid();
  let start = 0, end;
  if (Object.hasOwn(options, 'ranks')) {
    fields(options.ranks, ['start', 'end']);
    ({ start, end } = options.ranks);
    if (!natural(start) || !natural(end) || start > end) invalid();
  }
  const headerKey = rootKey(catalog, scope); // Validate the full typed scope before I/O.
  const domain = catalog.views[scope.view].contract.order;
  if (Object.hasOwn(options, 'range') && options.range === undefined) fail('INVALID_RANGE', 'Expected range object');
  const range = Object.hasOwn(options, 'range') ? normalizeRange(domain, options.range) : {};
  const fixedScope = structuredClone(scope);
  return read();

  async function read() {
    const metrics = { nodes: 0, batches: 0, readBytes: 0, outputBytes: 0, waves: 0, maxFrontier: 0, outputs: 0 };
    const cache = new Map(), owners = new Map(), selected = new Map();
    const compare = (a, b) => compareKey(domain, a, b);
    const limited = () => fail('WORK_LIMIT', 'Read window budget exceeded');
    const charge = () => {
      if (metrics.readBytes + metrics.outputBytes > limits.maxBytes) limited();
    };
    async function fetch(keys, nodes) {
      const result = [];
      for (let offset = 0; offset < keys.length; offset += limits.batchKeys) {
        const chunk = keys.slice(offset, offset + limits.batchKeys);
        if (metrics.batches >= limits.maxBatches || (nodes && metrics.nodes + chunk.length > limits.maxNodes)) limited();
        metrics.batches++;
        if (nodes) metrics.nodes += chunk.length;
        const values = await tx.getMany(chunk);
        if (!Array.isArray(values) || values.length !== chunk.length) corrupt();
        for (let index = 0; index < chunk.length; index++) {
          metrics.readBytes += Buffer.byteLength(chunk[index]);
          if (values[index] !== undefined) {
            try { metrics.readBytes += bytes(values[index]); } catch { corrupt(); }
          }
          charge();
          result.push(values[index]);
        }
      }
      return result;
    }
    function validate(node, token) {
      try {
        if (!node || occurrenceToken(node) !== token || !Number.isSafeInteger(node.height) || node.height < 1
          || !Number.isSafeInteger(node.size) || node.size < 1
          || ![node.left, node.right].every(link => link === null || typeof link === 'string')
          || node.left === token || node.right === token
          || (node.left !== null && node.left === node.right)) corrupt();
        decodeDomain(domain, node.order); decodeDomain('id', node.sourceId); decodeDomain('string', node.slot);
      } catch { corrupt(); }
    }
    async function load(tokens) {
      const missing = [...new Set(tokens.filter(token => token !== null && !cache.has(token)))];
      const values = await fetch(missing.map(token => nodeKey(catalog, fixedScope, token)), true);
      missing.forEach((token, index) => { validate(values[index], token); cache.set(token, values[index]); });
    }
    const [header] = await fetch([headerKey], false);
    if (header === undefined) return { total: 0, occurrences: [], metrics };
    if (!header || typeof header.head !== 'string') corrupt();
    await load([header.head]);
    const total = cache.get(header.head).size;
    if (page) {
      if (typeof header.revision !== 'string' || header.size !== total) corrupt();
      page.revision = header.revision;
      // Seek the first possible rank by skipping complete left subtrees.
      // The breadth walk below reuses the same cache and budgets.
      if (range.lower) {
        let token = header.head;
        const seen = new Set();
        while (token !== null) {
          if (seen.has(token)) corrupt();
          seen.add(token);
          const node = cache.get(token);
          await load([node.left, node.right]);
          if (belowRange(domain, node, range)) {
            start += (cache.get(node.left)?.size ?? 0) + 1;
            token = node.right;
          } else token = node.left;
        }
      }
      end = page.limit ? start + page.limit + 1 : start;
    }
    const stop = Math.min(end ?? total, total);
    if (start >= stop) return { total, occurrences: [], metrics };
    owners.set(header.head, null);
    let frontier = [{ token: header.head, offset: 0 }];
    let minimum = Infinity, maximum = -1;
    while (frontier.length) {
      metrics.waves++;
      metrics.maxFrontier = Math.max(metrics.maxFrontier, frontier.length);
      const tokens = [];
      for (const item of frontier) {
        const n = cache.get(item.token);
        for (const token of [n.left, n.right]) {
          if (token === null) continue;
          if (owners.has(token)) corrupt();
          owners.set(token, item.token); tokens.push(token);
        }
      }
      await load(tokens);
      const next = [];
      for (const item of frontier) {
        const n = cache.get(item.token), l = cache.get(n.left), r = cache.get(n.right);
        if (n.size !== 1 + (l?.size ?? 0) + (r?.size ?? 0)
          || n.height !== 1 + Math.max(l?.height ?? 0, r?.height ?? 0)
          || Math.abs((l?.height ?? 0) - (r?.height ?? 0)) > 1) corrupt();
        const bounded = (node, lower, upper) => {
          if (node && ((lower && compare(node, lower) <= 0) || (upper && compare(node, upper) >= 0))) corrupt();
        };
        bounded(n, item.lower, item.upper);
        bounded(l, item.lower, n); bounded(r, n, item.upper);
        const rank = item.offset + (l?.size ?? 0);
        if (!natural(rank) || rank >= total) corrupt();
        if (rank >= start && rank < stop && !belowRange(domain, n, range) && !aboveRange(domain, n, range)) {
          inspect?.(n,l,r,rank,header.head===item.token);
          if (page && rank===start+page.limit) {
            page.more=true;
          } else {
            if (selected.size >= limits.maxOutput) limited();
            const occurrence = { rank, sourceId: n.sourceId, slot: n.slot, order: n.order };
            metrics.outputBytes += bytes(occurrence); charge();
            selected.set(rank, occurrence); minimum = Math.min(minimum, rank); maximum = Math.max(maximum, rank);
          }
        }
        if (l && item.offset < stop && rank > start && !belowRange(domain, n, range)) {
          next.push({ token: n.left, offset: item.offset, lower: item.lower, upper: n });
        }
        if (r && rank + 1 < stop && item.offset + n.size > start && !aboveRange(domain, n, range)) {
          next.push({ token: n.right, offset: rank + 1, lower: n, upper: item.upper });
        }
      }
      frontier = next;
    }
    const occurrences = [];
    for (let rank = minimum; rank <= maximum; rank++) {
      if (!selected.has(rank)) corrupt();
      occurrences.push(selected.get(rank));
    }
    metrics.outputs = occurrences.length;
    return { total, occurrences, metrics };
  }
}
