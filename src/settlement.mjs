import { createMutation } from './stage.mjs';
import { canonical, decodeDomain, fingerprint, fail, selectValue } from './values.mjs';
import { validateRecord } from './catalog.mjs';
import { minHeap } from './min-heap.mjs';
import { readBatches } from './kv-data.mjs';
import { producerId, generatedId, GENERATED_PREFIX } from './calculation-identity.mjs';
import { sourceKey, producerKey, reservationKey, potentialOwnerKey } from './keys.mjs';
import { affectedSubscribers, replaceRouteBatch, readRouteLists } from './routes.mjs';
import { replacePotentialBatch, potentialPredecessors, outputPathSources } from './potential.mjs';
import {
  resolveProducer,
  evaluateProducer,
  evaluationInputs,
  registrationsFor,
  signalsForSource,
  signalsForOutputs,
  signalsForProjections,
  validateFieldSelector,
} from './calculation-runtime.mjs';

const equal = (a, b) => (a === undefined || b === undefined ? a === b : canonical(a) === canonical(b));
const check = (ok) => {
  if (!ok) fail('CORRUPT_STATE', 'Missing or mismatched calculation state');
};
const exact = (value, keys) =>
  value !== null &&
  typeof value === 'object' &&
  !Array.isArray(value) &&
  Reflect.ownKeys(value).length === keys.length &&
  keys.every((k) => Object.hasOwn(value, k));
const natural = (n) => Number.isSafeInteger(n) && n >= 0;
function reservation(tenant, p, { role, record }) {
  return {
    tenant,
    anchorId: p.anchorId,
    calculation: p.calculation,
    role,
    outputId: record.id,
    model: record.model,
    createdAt: record.createdAt,
  };
}

function validateProducer(catalog, tenant, id, p, routes) {
  check(
    exact(p, [
      'id',
      'anchorId',
      'calculation',
      'parameters',
      'reads',
      'outputs',
      'resolveReads',
      'anchorReads',
      'level',
      'predecessors',
    ]),
  );
  check(
    p.id === id &&
      producerId(tenant, p.anchorId, p.calculation) === id &&
      Array.isArray(p.outputs) &&
      Array.isArray(p.reads) &&
      Array.isArray(p.resolveReads),
  );
  check(natural(p.level) && natural(p.predecessors) && !!p.level === !!p.predecessors);
  check(p.anchorReads === null || Array.isArray(p.anchorReads));
  for (const selector of p.anchorReads ?? []) validateFieldSelector(catalog, selector);
  check(equal(routes, registrationsFor(p)));
  for (const read of p.resolveReads)
    check(read.kind === 'field' && read.slot === 'resolve:' + fingerprint([read.sourceId, read.selector]));
  const roles = new Set();
  for (const output of p.outputs) {
    check(
      exact(output, ['role', 'record', 'computed']) &&
        typeof output.role === 'string' &&
        !roles.has(output.role),
    );
    roles.add(output.role);
    try {
      decodeDomain('id', output.role);
      validateRecord(catalog, output.record);
      check(
        output.record.tenant === tenant &&
          catalog.models[output.record.model]?.managed === true &&
          output.record.id === generatedId(tenant, p.anchorId, p.calculation, output.role),
      );
      check(
        Array.isArray(output.computed) &&
          new Set(output.computed).size === output.computed.length &&
          output.computed.every(
            (field) =>
              typeof field === 'string' &&
              Object.hasOwn(catalog.models[output.record.model].schema.properties, field),
          ),
      );
    } catch {
      fail('CORRUPT_STATE', 'Invalid stored potential output');
    }
  }
}

async function reserve(tx, catalog, tenant, added) {
  const keys = added.map((row) => reservationKey(catalog, tenant, row.outputId));
  const previous = await readBatches(tx, keys);
  const fresh = [];
  for (const [i, row] of added.entries()) {
    if (previous[i] === undefined) fresh.push(i);
    else if (!equal(previous[i], row)) fail('INVALID_CALCULATION', 'Reservation metadata changed');
  }
  const actual = await readBatches(
    tx,
    fresh.map((i) => sourceKey(tenant, added[i].outputId)),
  );
  check(actual.every((record) => record === undefined));
  for (const i of fresh) await tx.set(keys[i], added[i]);
}

// Only changed read descriptors and changed potential positions can add
// or remove edges. Their readers and final descendants are the only levels
// that can change. Every new cycle must include one of these edges.
async function repairLevels({ tx, catalog, tenant, roots, load, get, route, limits, metrics, own }) {
  const cohort = new Map();
  for (let wave = [...roots]; wave.length; ) {
    await load(wave);
    const outputs = [];
    for (const id of wave) {
      const p = get(id);
      check(p);
      cohort.set(id, p);
      // A new producer's entire inventory was already routed as a delta.
      if (!own.has(id) || own.get(id).old) for (const o of p.outputs) outputs.push(o);
    }
    const sources = await outputPathSources(tx, catalog, tenant, outputs);
    const signals = signalsForOutputs(catalog, outputs, sources, { existenceOnly: true });
    wave = (await route(signals)).subscribers.filter((id) => !cohort.has(id));
  }
  if (!cohort.size) return;
  metrics.reordered = cohort.size;
  const reads = [...cohort.values()].flatMap((p) => p.reads);
  const { bySlot, visits } = await potentialPredecessors(tx, catalog, tenant, reads, {
    maxVisits: limits.maxPotentialVisits - metrics.potentialVisits,
  });
  metrics.potentialVisits += visits;
  // Existing predecessors outside the cohort keep their verified level.
  const boundary = new Set(),
    outgoing = new Map(),
    remaining = new Map(),
    ready = [];
  let cursor = 0,
    edges = 0;
  for (const [id, p] of cohort) {
    const parents = new Set();
    for (const read of p.reads) for (const from of bySlot[cursor++].producers) parents.add(from);
    edges += parents.size;
    if (edges > limits.maxEdges) fail('CALCULATION_BUDGET', 'Edge budget exceeded');
    let count = 0;
    p.level = 0;
    p.predecessors = parents.size;
    for (const from of parents) {
      if (cohort.has(from)) count++;
      else boundary.add(from);
      if (!outgoing.has(from)) outgoing.set(from, []);
      outgoing.get(from).push(id);
    }
    remaining.set(id, count);
    if (!count) ready.push(id);
  }
  // A predecessor may itself be a newly declared source-only producer
  // in this attempt. Its metadata has not been published to the overlay yet.
  const missing = [...boundary].filter((id) => !get(id));
  const external = await readBatches(
    tx,
    missing.map((id) => producerKey(catalog, tenant, id)),
  );
  const known = new Map(cohort);
  let index = 0;
  for (const id of boundary) {
    const p = get(id) ?? external[index++];
    check(p?.id === id && natural(p.level));
    known.set(id, p);
  }
  for (const [i, read] of reads.entries())
    if (read.kind === 'field' && bySlot[i].producers.length) {
      const producer = known.get(bySlot[i].producers[0]);
      const template = producer.outputs.find((o) => o.record.id === read.sourceId);
      check(template);
      validateFieldSelector(catalog, read.selector, template.record);
    }
  function advance(from) {
    for (const id of outgoing.get(from) ?? []) {
      const p = cohort.get(id);
      p.level = Math.max(p.level, known.get(from).level + 1);
      check(natural(p.level));
      if (!cohort.has(from)) continue;
      const n = remaining.get(id) - 1;
      remaining.set(id, n);
      if (!n) ready.push(id);
    }
  }
  for (const id of boundary) advance(id);
  for (let cursor = 0; cursor < ready.length; cursor++) advance(ready[cursor]);
  if (ready.length !== cohort.size) fail('CALCULATION_CYCLE', 'Potential calculation graph contains a cycle');
}

// Actual value signals, including the before and after positions of any
// membership moved through an authored reference path.
function changesFor(catalog, stage, originals = new Map(), suppress) {
  const fields = [];
  for (const { id, old, next } of stage.sources) {
    if (suppress?.has(id)) continue;
    const before = originals.get(id) ?? old;
    // Every direct registration includes an existence route. Creation
    // and deletion can therefore use a single protected prefix scan.
    if (!!before !== !!next) fields.push({ sourceId: id, selector: { header: 'id' } });
    else if (!equal(before, next)) fields.push(...signalsForSource(catalog, before, next, [], []).fields);
  }
  return { fields, points: stage.projections.flatMap((p) => signalsForProjections(catalog, p.old, p.next)) };
}

/** One attempt, one authored overlay, then one bulk difference per dirty level. */
export async function settle(tx, catalog, tenant, changes, options = {}) {
  decodeDomain('id', tenant);
  const limits = {};
  for (const name of ['maxProducers', 'maxEdges', 'maxRouteVisits', 'maxPotentialVisits']) {
    const value = options[name] === undefined ? Infinity : options[name];
    if (value !== Infinity && !natural(value)) fail('CALCULATION_BUDGET', 'Invalid settlement budget');
    limits[name] = value;
  }
  const metrics = {
    resolved: 0,
    evaluated: 0,
    routeVisits: 0,
    potentialVisits: 0,
    edges: 0,
    pending: 0,
    reordered: 0,
    frontiers: 0,
    outputBatches: 0,
    unchangedInputs: 0,
  };
  const beforeTrees = new Map();
  const mutation = await createMutation(tx, catalog, tenant, beforeTrees);
  if (!Array.isArray(changes)) fail('INVALID_MUTATION', 'Expected changes array');
  for (const change of changes) {
    const id = change?.type === 'put' ? change.record?.id : change?.id;
    decodeDomain('id', id);
    if (id.startsWith(GENERATED_PREFIX) || catalog.models[change?.record?.model]?.managed)
      fail('INVALID_CALCULATION', 'Client cannot mutate managed identities or models');
  }
  const authored = await mutation.stage(changes);
  const own = new Map(),
    resolve = new Set();
  for (const { old, next } of authored.sources) {
    if (old && catalog.models[old.model].managed)
      fail('INVALID_CALCULATION', 'Client cannot mutate managed identities or models');
    if (equal(old, next)) continue;
    const anchor = next ?? old;
    // Explicit absence overrides a newly created path target in old templates.
    authored.oldContext.set(anchor.id, old);
    for (const rule of catalog.models[anchor.model].calculations) {
      const id = producerId(tenant, anchor.id, rule.slot);
      own.set(id, { old, next, rule });
      resolve.add(id);
    }
  }

  const states = new Map(),
    anchors = new Map();
  const get = (id) => states.get(id)?.next;
  async function load(ids) {
    const fresh = [...new Set(ids)].filter((id) => !states.has(id));
    if (!fresh.length) return;
    if (states.size + fresh.length > limits.maxProducers)
      fail('CALCULATION_BUDGET', 'Producer budget exceeded');
    const stored = await readBatches(
      tx,
      fresh.map((id) => producerKey(catalog, tenant, id)),
    );
    const lists = await readRouteLists(tx, catalog, tenant, fresh);
    const keys = [],
      expected = [];
    fresh.forEach((id, i) => {
      const old = stored[i],
        routes = lists[i];
      if (own.has(id) && !own.get(id).old) check(old === undefined && !routes.length);
      else {
        validateProducer(catalog, tenant, id, old, routes);
        for (const output of old.outputs) {
          if (metrics.potentialVisits >= limits.maxPotentialVisits)
            fail('POTENTIAL_BUDGET', 'Potential visit budget exhausted');
          metrics.potentialVisits++;
          keys.push(
            reservationKey(catalog, tenant, output.record.id),
            potentialOwnerKey(catalog, tenant, output.record.id),
          );
          expected.push(reservation(tenant, old, output), { producer: id });
        }
      }
      states.set(id, { old, next: old && { ...old }, routes });
    });
    const ledger = await readBatches(tx, keys);
    ledger.forEach((value, i) => check(equal(value, expected[i])));
  }
  async function route(signals) {
    if (!signals.fields.length && !signals.points.length) return { matches: [], subscribers: [] };
    const result = await affectedSubscribers(tx, catalog, tenant, signals, {
      maxVisits: limits.maxRouteVisits - metrics.routeVisits,
    });
    metrics.routeVisits += result.metrics.intervalNodes + result.metrics.directEntries;
    return result;
  }
  async function rules(ids) {
    const missing = new Set();
    for (const id of ids) {
      if (own.has(id)) continue;
      const p = get(id);
      check(p);
      if (!anchors.has(p.anchorId)) missing.add(p.anchorId);
    }
    const rows = await readBatches(
      tx,
      [...missing].map((id) => sourceKey(tenant, id)),
    );
    [...missing].forEach((id, i) => {
      const row = rows[i];
      check(row?.tenant === tenant && row.id === id);
      anchors.set(id, row);
    });
    return ids.map((id) => {
      if (own.has(id)) return own.get(id);
      const p = get(id),
        next = anchors.get(p.anchorId);
      const rule = catalog.models[next.model].calculations.find((r) => r.slot === p.calculation);
      check(rule);
      return { next, rule };
    });
  }

  const initial = await route(changesFor(catalog, authored));
  const remote = new Set(
    initial.matches.filter((hit) => hit.slot.startsWith('resolve:')).map((hit) => hit.subscriber),
  );
  for (const id of remote) resolve.add(id);
  const resolving = [...resolve].sort();
  await load(resolving);
  const handlers = await rules(resolving);
  const routeUpdates = [],
    potentialUpdates = [],
    added = [],
    repair = new Set(),
    forced = new Set();
  const resolvedSources = new Map(authored.sources.map(({ id, next }) => [id, next])),
    compareInputs = new Set();
  const dependencies = (p) =>
    p.reads.filter((read) => read.kind === 'range' || read.sourceId.startsWith(GENERATED_PREFIX));
  for (const [i, id] of resolving.entries()) {
    const { next: anchor, rule } = handlers[i],
      state = states.get(id),
      { old, routes } = state;
    if (anchor && old && old.anchorReads !== null && !remote.has(id)) {
      const before = own.get(id).old;
      if (
        old.anchorReads.every((selector) => {
          const a = selectValue(before, selector),
            b = selectValue(anchor, selector);
          return a.present === b.present && (!a.present || equal(a.value, b.value));
        })
      )
        continue;
    }
    const next = anchor
      ? await resolveProducer(tx, catalog, tenant, anchor, rule, resolvedSources)
      : undefined;
    if (next) {
      metrics.resolved++;
      next.level = old?.level ?? 0;
      next.predecessors = old?.predecessors ?? 0;
      if (!equal(old ? dependencies(old) : [], dependencies(next))) repair.add(id);
      if (!old || !equal(old.parameters, next.parameters) || !equal(old.outputs, next.outputs))
        forced.add(id);
      else if (!equal(old.reads, next.reads)) {
        forced.add(id);
        if (
          equal(
            old.reads.map((r) => r.slot),
            next.reads.map((r) => r.slot),
          )
        )
          compareInputs.add(id);
      }
      // Existing reservations were checked with the producer. They still
      // constrain a replacement template when its actual output is absent.
      const prior = new Map(old?.outputs.map((o) => [o.record.id, o.record]));
      for (const output of next.outputs) {
        const before = prior.get(output.record.id);
        if (!before) added.push(reservation(tenant, next, output));
        else if (before.model !== output.record.model || before.createdAt !== output.record.createdAt)
          fail('INVALID_CALCULATION', 'Reservation metadata changed');
      }
    }
    state.next = next;
    const registrations = next ? registrationsFor(next) : [];
    if (!equal(routes, registrations)) routeUpdates.push({ subscriber: id, previous: routes, registrations });
    const oldOutputs = old?.outputs ?? [],
      newOutputs = next?.outputs ?? [];
    if (!equal(oldOutputs, newOutputs) || oldOutputs.some((o) => catalog.models[o.record.model].paths.length))
      potentialUpdates.push({ producerId: id, oldOutputs, newOutputs });
  }
  await reserve(tx, catalog, tenant, added);
  await replaceRouteBatch(tx, catalog, tenant, routeUpdates);
  const delta = await replacePotentialBatch(tx, catalog, tenant, potentialUpdates, {
    oldSources: authored.oldContext,
  });
  const points = delta.positions.flatMap(({ view, partition, order, sourceId, slot }) =>
    Object.keys(catalog.views[view].contract.aggregates).map((aggregate) => ({
      view,
      partition,
      order,
      sourceId,
      slot,
      aggregate,
    })),
  );
  for (const id of (await route({ fields: delta.fields, points })).subscribers) repair.add(id);
  await repairLevels({ tx, catalog, tenant, roots: repair, load, get, route, limits, metrics, own });
  for (const [id, { old, next }] of states)
    if (!equal(old, next)) {
      if (next) await tx.set(producerKey(catalog, tenant, id), next);
      else await tx.delete(producerKey(catalog, tenant, id));
    }

  // Process the smallest dirty level. All final edges increase level, so
  // even a short and a long path into the same consumer coalesce here.
  const heap = minHeap((a, b) => a - b),
    levels = new Map(),
    charged = new Set();
  function charge(id) {
    if (charged.has(id)) return;
    metrics.edges += get(id)?.predecessors ?? 0;
    if (metrics.edges > limits.maxEdges) fail('CALCULATION_BUDGET', 'Edge budget exceeded');
    charged.add(id);
  }
  for (const id of states.keys()) charge(id);
  let current = -1;
  function enqueue(id, direct) {
    const p = get(id);
    if (!p) return; // Removed in the authored overlay.
    charge(id);
    check(p.level > current);
    if (!levels.has(p.level)) {
      levels.set(p.level, new Map());
      heap.push(p.level);
    }
    const wave = levels.get(p.level);
    wave.set(id, direct || wave.get(id) || false);
  }
  async function notify({ matches }) {
    await load(matches.map((m) => m.subscriber));
    for (const { subscriber: id, slot } of matches) {
      if (slot.startsWith('resolve:') || !get(id) || forced.has(id)) continue;
      const state = states.get(id);
      state.rangeSlots ??= new Set(
        state.next.reads.filter((r) => r.kind === 'range').map((r) => 'evaluate:' + r.slot),
      );
      enqueue(id, !state.rangeSlots.has(slot));
    }
  }
  for (const id of forced) enqueue(id, true);
  await notify(initial);

  // Removed positions can be read by a now independent or earlier level.
  // Withdraw only those rows, together, before evaluating that level.
  // For moved rows compare direct fields to their original actual values.
  const moved = new Map();
  if (delta.withdraw.size) {
    const removed = await mutation.stage(
      [...delta.withdraw].map((id) => ({ type: 'delete', id })),
      { onlyChanges: true },
    );
    if (removed.projections.length) metrics.outputBatches++;
    for (const { old } of removed.sources) if (old && !delta.deleted.has(old.id)) moved.set(old.id, old);
    await notify(await route(changesFor(catalog, removed, undefined, moved)));
  }

  const prior = {
    get: (key) => (beforeTrees.has(key) ? beforeTrees.get(key) : tx.get(key)),
    async getMany(keys) {
      const rows = await readBatches(
        tx,
        keys.filter((key) => !beforeTrees.has(key)),
      );
      let i = 0;
      return keys.map((key) => (beforeTrees.has(key) ? beforeTrees.get(key) : rows[i++]));
    },
  };
  while (heap.length) {
    current = heap.pop();
    const wave = levels.get(current);
    levels.delete(current);
    const ids = [...wave.keys()].sort(),
      producers = ids.map(get);
    const inputs = await evaluationInputs(tx, catalog, tenant, producers);
    // Range membership is a candidate signal. Offsetting corrections and
    // order changes can leave the exact consumed summary unchanged.
    const compare = new Map();
    for (const p of producers) {
      if (compareInputs.has(p.id)) compare.set(p.id, states.get(p.id).old);
      else if (!wave.get(p.id)) compare.set(p.id, { reads: p.reads.filter((r) => r.kind === 'range') });
    }
    const before = await evaluationInputs(prior, catalog, tenant, compare.values());
    const work = [];
    for (const p of producers) {
      const values = inputs(p),
        query = compare.get(p.id);
      if (query) {
        const previous = before(query);
        if (query.reads.every((r) => equal(values[r.slot], previous[r.slot]))) {
          metrics.unchangedInputs++;
          continue;
        }
      }
      work.push({ p, values });
    }
    if (!work.length) continue;
    const implementations = await rules(work.map(({ p }) => p.id));
    const commands = [];
    metrics.frontiers++;
    for (const [i, { p, values }] of work.entries()) {
      const records = await evaluateProducer(
        tx,
        catalog,
        tenant,
        p,
        implementations[i].rule.implementation,
        values,
      );
      metrics.evaluated++;
      const actual = new Set();
      for (const record of records) {
        actual.add(record.id);
        commands.push({ type: 'put', record });
      }
      for (const { record } of p.outputs)
        if (!actual.has(record.id)) commands.push({ type: 'delete', id: record.id });
    }
    if (!commands.length) continue;
    const stage = await mutation.stage(commands, { onlyChanges: true });
    if (stage.projections.length) metrics.outputBatches++;
    await notify(await route(changesFor(catalog, stage, moved)));
  }
  metrics.pending = states.size;
  return { ...(await mutation.finish({ scopes: [...delta.scopes.values()] })), settlement: metrics };
}
