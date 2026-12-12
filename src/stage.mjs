import { readBatches } from './kv-data.mjs';
import { validateRecord, projectRecord } from './catalog.mjs';
import { canonical, decodeDomain, selectValue } from './values.mjs';
import { sourceKey, catalogKey, incomingPrefix, incomingKey, claimKey, activeGenerationKey, initialGeneration } from './keys.mjs';
import { insertPartition, treePut, treeDelete, readRoot, treeGet } from './tree.mjs';
import { affectedPathContributors, loadPathSources } from './reference-path.mjs';

// The engine collects scopes across composed mutations. Only the transaction
// owner knows whether publication succeeded.
export const stagedRoots = Symbol('staged roots');
const fail = (code, message) => { throw Object.assign(new Error(message), { code }); };
const equal = (a, b) => canonical(a) === canonical(b);
function relations(catalog, record) {
  const references = [], claims = [], indexed = [];
  const model = catalog.models[record.model];
  for (const spec of model.references) {
    if (!Object.hasOwn(record.data, spec.field)) continue;
    const value = record.data[spec.field];
    if (spec.many && !Array.isArray(value)) fail('INVALID_REFERENCE', 'Expected reference array');
    (spec.many ? value : [value]).forEach((id, position) => {
      decodeDomain('id', id);
      (spec.reverseSlot ? indexed : references).push({ tenant: record.tenant, sourceId: record.id, slot: spec.slot, position, targetId: id, targets: [...spec.targets] });
    });
  }
  for (const spec of model.uniqueness) {
    const values = spec.fields.map(selector => {
      const selected = selectValue(record, selector);
      if (!selected.present || selected.value === undefined) fail('MISSING_CLAIM', `Missing claim value ${spec.slot}`);
      return selected.value;
    });
    claims.push({ tenant: record.tenant, model: record.model, slot: spec.slot, values, sourceId: record.id });
  }
  return { references, claims, indexed };
}

// Resolve a claim swap as one change per physical key. Both unchanged rows
// and absent acquisitions are protected, even on payload-only edits.
async function reconcileRelations(tx, catalog, tenant, touched) {
  const changes = new Map(), targets = new Map();
  function add(side, key, value, claim) {
    const change = changes.get(key) ?? {key, claim};
    if (change[side]) {
      if (side === 'next' && claim) fail('DUPLICATE_CLAIM', 'Multiple final claim owners');
      fail('CORRUPT_STATE', 'Duplicate relation key');
    }
    change[side] = value;
    changes.set(key, change);
  }
  for (const {oldRelations, nextRelations} of touched) {
    for (const [side, rows] of [['old',oldRelations], ['next',nextRelations]]) {
      for (const ref of rows.references)
        add(side, incomingKey(catalog, tenant, ref.targetId, ref), ref, false);
      for (const claim of rows.claims)
        add(side, claimKey(catalog, tenant, claim.model, claim.slot, claim.values), claim, true);
    }
    for (const ref of [...nextRelations.references, ...nextRelations.indexed])
      targets.set(ref.targetId, sourceKey(tenant, ref.targetId));
  }
  const values = await readBatches(tx,[...changes.keys(), ...targets.values()]);
  let offset = 0;
  for (const {old,claim} of changes.values()) {
    const stored = values[offset++];
    if (old ? stored === undefined || !equal(stored, old) : stored !== undefined) {
      if (!old && claim) fail('DUPLICATE_CLAIM', 'Claim already held');
      fail('CORRUPT_STATE', 'Missing or inconsistent relation');
    }
  }
  for (const id of targets.keys()) targets.set(id, values[offset++]);
  for (const {nextRelations} of touched) {
    for (const ref of [...nextRelations.references, ...nextRelations.indexed]) {
      const target = targets.get(ref.targetId);
      if (!target || target.tenant !== tenant || target.id !== ref.targetId || !ref.targets.includes(target.model))
        fail('INVALID_REFERENCE', 'Invalid final reference '+ref.targetId);
    }
  }
  for (const {key,old,next} of changes.values()) {
    if (!next) await tx.delete(key);
    else if (!old || !equal(old,next)) await tx.set(key,next);
  }
}

const scopeOf = occurrence => ({ tenant: occurrence.tenant, view: occurrence.view, partition: occurrence.partition });

function commandsFor(catalog, tenant, changes) {
  if (!Array.isArray(changes)) fail('INVALID_MUTATION', 'Expected changes array');
  const seen = new Set();
  const commands = changes.map(change => {
    if (!change || typeof change !== 'object' || Array.isArray(change)) fail('INVALID_MUTATION', 'Expected command');
    let record, id;
    if (change.type === 'put') {
      if (Object.keys(change).some(key => !['type', 'record'].includes(key))) fail('INVALID_MUTATION', 'Unknown command field');
      record = validateRecord(catalog, change.record); id = record.id;
      if (record.tenant !== tenant) fail('NAMESPACE_MISMATCH', 'Record belongs to another tenant');
    } else if (change.type === 'delete') {
      if (Object.keys(change).some(key => !['type', 'id'].includes(key))) fail('INVALID_MUTATION', 'Unknown command field');
      id = decodeDomain('id', change.id);
    } else fail('INVALID_MUTATION', 'Unknown command');
    if (seen.has(id)) fail('DUPLICATE_SOURCE', `Duplicate command for ${id}`);
    seen.add(id);
    return { id, record };
  });
  return commands;
}

function occurrencesBySlot(occurrences) {
  return new Map(occurrences.map(o => [canonical([o.view, o.slot]), o]));
}

async function reconcileMemberships(tx, catalog, oldRows, nextRows, additions) {
  const old = occurrencesBySlot(oldRows);
  const next = occurrencesBySlot(nextRows);
  for (const key of new Set([...old.keys(), ...next.keys()])) {
    const a = old.get(key), b = next.get(key);
    const samePosition = a && b && equal(a.partition, b.partition) && equal(a.order, b.order);
    if (samePosition) {
      const node = await treeGet(tx, catalog, a, a);
      if (!node || node.sourceId !== a.sourceId || node.slot !== a.slot || !equal(node.order, a.order) || !equal(node.contributions, a.contributions)) fail('CORRUPT_STATE', 'Missing or invalid old membership');
      if (equal(a, b)) continue;
      await treePut(tx, catalog, b);
      continue;
    }
    if (a) {
      if (!await treeDelete(tx, catalog, a)) fail('CORRUPT_STATE', 'Missing old membership');
    }
    if (b) {
      const target = canonical(scopeOf(b));
      if (!additions.has(target)) additions.set(target, []);
      additions.get(target).push(b);
    }
  }
}

function membershipTransitions(oldRows, nextRows) {
  const old = occurrencesBySlot(oldRows);
  const next = occurrencesBySlot(nextRows);
  return [...new Set([...old.keys(), ...next.keys()])].filter(key => !old.has(key) || !next.has(key) || !equal(old.get(key), next.get(key)))
    .map(key => [old.get(key), next.get(key)]);
}

/** Attempt-local internal workspace. Caller must propagate errors to abort its transaction. */
export async function createMutation(tx, catalog, tenant) {
  decodeDomain('id', tenant);
  const identityKey = catalogKey(tenant), identity = await tx.get(identityKey);
  if (identity === undefined) {
    // A first write can also come through a raw adapter transaction with a
    // receipt. Publish the same generation marker as the engine in that commit.
    const key = activeGenerationKey(catalog, tenant);
    const active = await tx.get(key);
    if (active === undefined) await tx.set(key, initialGeneration(catalog));
    else if (!equal(active, initialGeneration(catalog))) fail('CORRUPT_STATE', 'Missing catalog for active generation');
    await tx.set(identityKey, catalog.identity);
  } else if (identity !== catalog.identity) fail('CATALOG_MISMATCH', 'Store catalog identity differs');
  const entries = new Map();
  const referenceWork = { pathReads: 0, reverseVisits: 0, scannedKeys: 0 };
  let state = 'open';
  function assertOpen() {
    if (state !== 'open') fail('MUTATION_CLOSED', `Mutation workspace is ${state}`);
  }
  async function stage(changes) {
    assertOpen();
    state = 'staging';
    try {
      const commands = commandsFor(catalog, tenant, changes), changed = [];
      const previous = await readBatches(tx, commands.map(command => sourceKey(tenant, command.id)));
      commands.forEach((command, n) => { command.old = previous[n]; });
      for (const command of commands) {
        const current = command.old, next = command.record;
        command.next = next;
        if (current !== undefined) {
          validateRecord(catalog, current);
          if (current.id !== command.id || current.tenant !== tenant) fail('CORRUPT_STATE', 'Source key mismatch');
        }
        const entry = entries.get(command.id);
        for (const prior of [entry?.old, current, entry?.header]) {
          if (prior !== undefined && next && (prior.model !== next.model || prior.createdAt !== next.createdAt)) fail('IMMUTABLE_HEADER', 'Model and createdAt are immutable');
        }
        // Parse relation shapes now; existence and claims belong to the final graph.
        if (next) relations(catalog, next);
        if (current === undefined ? next !== undefined : next === undefined || !equal(current, next)) changed.push(command);
      }
      const affected = await affectedPathContributors(tx, catalog, tenant, changed,
        new Map([...entries].map(([id, entry]) => [id, entry.next])), referenceWork);
      // Ordinary no-op commands still protect/check their old memberships.
      for (const command of commands) affected.add(command.id);
      const originals = new Map(), byId = new Map(commands.map(command => [command.id, command]));
      const otherKeys = [...affected].filter(id => !byId.has(id)).map(id => sourceKey(tenant,id));
      const others = await readBatches(tx, otherKeys);
      let offset = 0;
      for (const id of affected) originals.set(id, byId.has(id) ? byId.get(id).old : others[offset++]);
      const oldContext = await loadPathSources(tx, catalog, tenant, [...originals.values()], referenceWork);
      const before = new Map();
      for (const [id, record] of originals) {
        if (record) validateRecord(catalog, record);
        const rows = record ? projectRecord(catalog, record, oldContext) : [];
        before.set(id, rows);
        if (!entries.has(id)) entries.set(id, { old: record, next: record, header: record,
          oldOccurrences: rows, nextOccurrences: rows });
      }
      // All authored source writes precede path projection of the final graph.
      for (const command of changed) {
        const key = sourceKey(tenant, command.id);
        if (command.next) await tx.set(key, command.next); else await tx.delete(key);
      }
      const finals = new Map();
      for (const id of affected) finals.set(id, byId.has(id) ? byId.get(id).next : originals.get(id));
      const finalContext = await loadPathSources(tx, catalog, tenant, [...finals.values()], referenceWork);
      const projections = [], additions = new Map();
      for (const [id, record] of finals) {
        const rows = record ? projectRecord(catalog, record, finalContext) : [];
        await reconcileMemberships(tx, catalog, before.get(id), rows, additions);
        const entry = entries.get(id);
        entry.next = record; entry.header ??= record; entry.nextOccurrences = rows;
        projections.push({ sourceId: id, old: before.get(id), next: rows });
      }
      for (const rows of additions.values()) await insertPartition(tx,catalog,rows);
      state = 'open';
      return { sources: commands.map(command => ({ old: command.old, next: command.next })), projections, oldContext, finalContext };
    } catch (error) { state = 'failed'; throw error; }
  }
  async function finish({ scopes: extraScopes = [] } = {}) {
    assertOpen();
    state = 'finishing';
    try {
      const touched = [...entries.values()].map(entry => ({
        ...entry,
        changed: entry.old === undefined ? entry.next !== undefined : entry.next === undefined || !equal(entry.old, entry.next),
        oldRelations: entry.old !== undefined ? relations(catalog, entry.old) : { references: [], claims: [], indexed: [] },
        nextRelations: entry.next !== undefined ? relations(catalog, entry.next) : { references: [], claims: [], indexed: [] },
      }));
      await reconcileRelations(tx, catalog, tenant, touched);
      for (const entry of touched) if (entry.old && !entry.next) {
        const { id, model } = entry.old;
        for (const view of catalog.reverseViews[model] ?? []) {
          if (await readRoot(tx, catalog, { tenant, view, partition:[id] }))
            fail('DELETE_RESTRICTED', `Source ${id} still referenced`);
        }
        if (catalog.incomingModels.includes(model) && (await tx.scan({ prefix: incomingPrefix(catalog, tenant, id), limit: 1 })).length)
          fail('DELETE_RESTRICTED', `Source ${id} still referenced`);
      }
      // Validator obligations follow committed old-to-final transitions. A scope
      // visited only by transient stages is not part of the final mutation.
      const scopes = new Map();
      let changedMemberships = 0;
      for (const entry of touched) {
        const transitions = membershipTransitions(entry.oldOccurrences, entry.nextOccurrences);
        changedMemberships += transitions.length;
        for (const transition of transitions) for (const occurrence of transition) {
          if (!occurrence) continue;
          const scope = scopeOf(occurrence);
          scopes.set(canonical(scope), scope);
        }
      }
      if (!Array.isArray(extraScopes)) fail('INVALID_SCOPE', 'Expected final scope list');
      for (const scope of extraScopes) {
        if (scope?.tenant !== tenant) fail('NAMESPACE_MISMATCH', 'Scope belongs to another tenant');
        scopes.set(canonical(scope), scope);
      }
      for (const scope of scopes.values()) {
        const contract = catalog.views[scope.view].contract, root = await readRoot(tx, catalog, scope);
        const aggregates = root?.aggregates ?? Object.fromEntries(Object.entries(contract.aggregates).map(([name, spec]) => [name, spec.implementation.identity()]));
        for (const rule of contract.validators) {
          const result = rule.implementation.validate(structuredClone(aggregates), { scope: structuredClone(scope) });
          if (result && typeof result.then === 'function') Promise.resolve(result).catch(() => {});
          if (result !== true) fail('VALIDATION_FAILED', `Summary validator ${rule.use} rejected scope`);
        }
      }
      // Counts describe committed old-to-final differences, not transient staging work.
      const changedSources = touched.filter(entry => entry.changed).length;
      if (tx[stagedRoots]) for (const [key, scope] of scopes) tx[stagedRoots].set(key, scope);
      state = 'finished';
      return { changedSources, changedMemberships, trees: [...scopes.values()], metrics: tx.inspect(), referenceWork };
    } catch (error) { state = 'failed'; throw error; }
  }
  return { stage, finish };
}
