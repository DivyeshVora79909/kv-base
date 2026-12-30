import { assertAuthoritativeState } from './state-resources.mjs';
import { writeCatalog } from './catalog-storage.mjs';
import { rebuilding, checkTransition, checkWindows } from './constraints.mjs';
import { readBatches } from './kv-data.mjs';
import { validateRecord, projectRecord } from './catalog.mjs';
import { canonical, decodeDomain, selectValue } from './values.mjs';
import { rootKey, packedRootKey, ownerKey, sourceKey, catalogKey, incomingPrefix, incomingKey, claimKey, activeGenerationKey, definitionsKey } from './keys.mjs';
import { partitionEdits, readRoot, treeAggregate } from './tree.mjs';
import { affectedPathContributors, loadPathSources } from './reference-path.mjs';

// The engine collects scopes across composed mutations. Only the transaction
// owner knows whether publication succeeded.
export const stagedRoots = Symbol('staged roots');
export const derivedHook = Symbol('derived hook');
export const mappedTenant = Symbol('mapped tenant');
const readHeader = async (tx, catalog, scope) => {
  const idx = catalog.indexes?.[scope.view];
  if (idx?.packKey !== undefined) {
    const container = await tx.get(packedRootKey(catalog, scope.tenant, idx.packKey, scope.partition));
    return container?.[scope.view];
  }
  return tx.get(rootKey(catalog, scope));
};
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
      (spec.resolvedReverseSlot ?? spec.reverseSlot ? indexed : references).push({ tenant: record.tenant, sourceId: record.id, slot: spec.slot, position, targetId: id, targets: [...spec.targets] });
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
  for (const {old, next, oldRelations, nextRelations} of touched) {
    if (old?.owner !== next?.owner) {
      if (old) add('old', ownerKey(catalog, old), old.model, false);
      // The transaction already protected the source ID, including absence.
      // The new marker belongs exclusively to that ID and has no competing claimant.
      if (next) await tx.set(ownerKey(catalog, next), next.model);
    }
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

function membershipTransitions(oldRows, nextRows) {
  const old = occurrencesBySlot(oldRows);
  const next = occurrencesBySlot(nextRows);
  return [...new Set([...old.keys(), ...next.keys()])].filter(key => !old.has(key) || !next.has(key) || !equal(old.get(key), next.get(key)))
    .map(key => [old.get(key), next.get(key)]);
}

/** Attempt-local internal workspace. Caller must propagate errors to abort its transaction. */
export async function createMutation(tx, catalog, tenant, beforeTrees) {
  decodeDomain('id', tenant);
  // A trusted composition may also write a separate catalog in generation
  // zero (for example, a protected login event in the session transaction).
  const hook = tx[derivedHook]?.tenant === tenant && tx[derivedHook].catalog === catalog
    ? tx[derivedHook] : undefined;
  if (catalog.derivedDefinitions?.length && !tx[rebuilding] && !hook)
    fail('INVALID_MUTATION', 'A catalog with projections requires its engine transaction');
  const identityKey = catalogKey(tenant), identity = await tx.get(identityKey);
  if (identity === undefined) {
    // A first write can also come through a raw adapter transaction with a
    // receipt. Publish the same generation marker as the engine in that commit.
    const key = activeGenerationKey(catalog, tenant);
    const [active, manifest] = await tx.getMany([key,definitionsKey(tenant)]);
    if (active !== undefined || manifest !== undefined) fail('CORRUPT_STATE', 'Missing catalog for active generation');
    await writeCatalog(tx,catalog,tenant);
  } else if (identity !== catalog.identity) fail('CATALOG_MISMATCH', 'Store catalog identity differs');
  else if (tx[mappedTenant] !== tenant) {
    // An unwrapped adapter transaction only knows the generation-zero keys.
    const active = await tx.get(activeGenerationKey(catalog, tenant));
    if (active?.generation !== 0 || active.catalog !== catalog.identity)
      fail('INVALID_MUTATION', 'An active generation requires its engine transaction');
  }
  const entries = new Map(), originalRevisions = new Map(), beforeDerivedHeaders = hook ? new Map() : undefined;
  let stages = 0;
  const referenceWork = { pathReads: 0, reverseVisits: 0, scannedKeys: 0 };
  let state = 'open';
  function assertOpen() {
    if (state !== 'open') fail('MUTATION_CLOSED', `Mutation workspace is ${state}`);
  }
  // Capture first observations only in reactive transactions. AVL edits
  // replace links, contributions and summaries, so a shallow snapshot is
  // sufficient. Unvisited subtrees are still available through the adapter.
  function remember(key, value) {
    if (!beforeTrees.has(key)) beforeTrees.set(key, value && { ...value });
    return value;
  }
  const treeTx = beforeTrees ? {
    get: async key => remember(key, await tx.get(key)),
    getMany: async keys => (await tx.getMany(keys)).map((value, i) => remember(keys[i], value)),
    set: tx.set, delete: tx.delete,
  } : tx;
  async function stage(changes, { onlyChanges = false } = {}) {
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
      // Managed records cannot be path targets. Avoid rebuilding the
      // transaction-local reverse lookup on every generated frontier.
      const canAffectPaths = catalog.hasReferencePaths &&
        changed.some(c => !catalog.models[(c.next ?? c.old).model].managed);
      const affected = canAffectPaths ? await affectedPathContributors(tx, catalog, tenant, changed,
        new Map([...entries].map(([id, entry]) => [id, entry.next])), referenceWork) : new Set();
      // Ordinary no-op commands still protect/check their old memberships.
      for (const command of onlyChanges ? changed : commands) affected.add(command.id);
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
        if (beforeTrees && !beforeTrees.has(key)) beforeTrees.set(key, command.old);
        if (command.next) await tx.set(key, command.next); else await tx.delete(key);
      }
      const finals = new Map();
      for (const id of affected) finals.set(id, byId.has(id) ? byId.get(id).next : originals.get(id));
      const finalContext = await loadPathSources(tx, catalog, tenant, [...finals.values()], referenceWork);
      stages++;
      const projections = [], edits = partitionEdits(catalog,originalRevisions), changedIds = new Set(changed.map(command=>command.id));
      for (const [id, record] of finals) {
        const rows = record ? projectRecord(catalog, record, finalContext) : [];
        if (beforeDerivedHeaders) {
          for (const occ of [...before.get(id), ...rows]) {
            const scope = scopeOf(occ), k = canonical(scope);
            if (!beforeDerivedHeaders.has(k)) beforeDerivedHeaders.set(k, await readHeader(tx, catalog, scope));
          }
        }
        edits.add(before.get(id),rows,changedIds.has(id));
        const entry = entries.get(id);
        entry.next = record; entry.header ??= record; entry.nextOccurrences = rows;
        projections.push({ sourceId: id, old: before.get(id), next: rows });
      }
      await edits.apply(treeTx);
      state = 'open';
      return { sources: commands.map(command => ({ id: command.id, old: command.old, next: command.next })), projections, oldContext, finalContext };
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
      if (!tx[rebuilding]) {
        for (const {old, next} of touched) if (next) checkTransition(catalog.models[next.model], old, next);
        await checkWindows(tx, catalog, touched);
      }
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
      // A reverted intermediate write must not invalidate a continuation.
      if (stages>1 && originalRevisions.size) {
        for (const {changed,oldOccurrences,nextOccurrences} of touched) if (changed)
          for (const occurrence of [...oldOccurrences,...nextOccurrences])
            originalRevisions.delete(canonical(scopeOf(occurrence)));
        for (const [key,{scope,revision}] of originalRevisions) if (!scopes.has(key) && revision) {
          const id=rootKey(catalog,scope), header=await tx.get(id);
          if (header && header.revision!==revision) await tx.set(id,{...header,revision});
        }
      }
      if (!Array.isArray(extraScopes)) fail('INVALID_SCOPE', 'Expected final scope list');
      for (const scope of extraScopes) {
        if (scope?.tenant !== tenant) fail('NAMESPACE_MISMATCH', 'Scope belongs to another tenant');
        scopes.set(canonical(scope), scope);
      }
      for (const scope of scopes.values()) {
        const contract = catalog.views[scope.view].contract;
        if (!contract.validators.length) continue;
        const aggregates = await treeAggregate(tx, catalog, scope);
        for (const rule of contract.validators) {
          const result = rule.implementation.validate(structuredClone(aggregates), { scope: structuredClone(scope) });
          if (result && typeof result.then === 'function') Promise.resolve(result).catch(() => {});
          if (result !== true) fail('VALIDATION_FAILED', `Summary validator ${rule.use} rejected scope`);
        }
      }
      // New events affect their parent even when the parent is absent from
      // the command list. Compare once per target after all edits have settled.
      if (catalog.stateMachines && Object.keys(catalog.stateMachines).length) {
        const targets = new Set();
        for (const { old, next, changed } of touched) {
          if (old && changed && catalog.stateEventTargets[old.model])
            fail('INVALID_TRANSITION', 'Authoritative state-history events are append-only');
          if (!next) continue;
          if (catalog.stateMachines[next.model]) targets.add(next.id);
          if (catalog.stateEventTargets[next.model]) targets.add(next.data.targetId);
        }
        const missing = [...targets].filter(id => !entries.has(id));
        const records = await readBatches(tx, missing.map(id => sourceKey(tenant, id)));
        let cursor = 0;
        for (const id of targets) {
          const record = entries.has(id) ? entries.get(id).next : records[cursor++];
          if (!record) fail('CORRUPT_STATE', 'Missing state-history target');
          const field = catalog.models[record.model].transitions?.field ?? 'state';
          if (Object.hasOwn(record.data, field))
            await assertAuthoritativeState(tx, catalog, tenant, record, { stateField: field });
        }
      }
      // Counts describe committed old-to-final differences, not transient staging work.
      const changedSources = touched.filter(entry => entry.changed).length;
      if (tx[stagedRoots] && tx[mappedTenant] === tenant) for (const [key, scope] of scopes) tx[stagedRoots].set(key, scope);
      if (hook && scopes.size) {
        const transitions = [];
        for (const [key, scope] of scopes) {
          const afterHeader = await readHeader(tx, catalog, scope);
          transitions.push({
            ...scope,
            beforeHeader: beforeDerivedHeaders.get(key),
            afterHeader,
          });
        }
        const marked = await hook.recordSourceTransitions(tx, transitions);
        if (marked?.length) hook.observed.push(...marked);
      }
      state = 'finished';
      return { changedSources, changedMemberships, trees: [...scopes.values()], metrics: tx.inspect(), referenceWork };
    } catch (error) { state = 'failed'; throw error; }
  }
  return { stage, finish };
}
