import { permitsRecord, resolveRequestAuthority } from './authority.mjs';
import { validateRecord } from './catalog.mjs';
import { mutateInTransaction } from './mutate.mjs';
import { sourceKey } from './keys.mjs';
import { readBatches } from './kv-data.mjs';
import { GENERATED_PREFIX } from './calculation-identity.mjs';
import { assertJson, cloneData, decodeDomain, fail } from './values.mjs';

const forbidden = () => fail('FORBIDDEN', 'Operation is not permitted');
const permit = async (scope, record, action) => { if (!await permitsRecord(scope, record, action)) forbidden(); };

function mutationOptions(options) {
  if (!options || typeof options !== 'object' || Array.isArray(options)
      || ![Object.prototype, null].includes(Object.getPrototypeOf(options))) fail('INVALID_MUTATION', 'Expected mutation options');
  const allowed = ['getAuthority', 'beforeCommit', 'maxProducers', 'maxEdges', 'maxRouteVisits', 'maxPotentialVisits'];
  for (const key of Reflect.ownKeys(options)) {
    const descriptor = Object.getOwnPropertyDescriptor(options, key);
    if (!allowed.includes(key) || !descriptor.enumerable || !Object.hasOwn(descriptor, 'value')) fail('INVALID_MUTATION', 'Unknown mutation option');
  }
  if (typeof options.getAuthority !== 'function') fail('INVALID_AUTHORITY', 'Expected transaction authority provider');
  if (options.beforeCommit !== undefined && typeof options.beforeCommit !== 'function') fail('INVALID_MUTATION', 'Expected commit hook');
  for (const key of allowed.slice(2)) if (options[key] !== undefined && options[key] !== Infinity
      && (!Number.isSafeInteger(options[key]) || options[key] < 0)) fail('CALCULATION_BUDGET', 'Invalid settlement budget');
  return { ...options };
}

function parseChanges(changes) {
  assertJson(changes);
  if (!Array.isArray(changes)) fail('INVALID_MUTATION', 'Expected changes array');
  const detached = cloneData(changes), seen = new Set();
  for (const change of detached) {
    if (!change || typeof change !== 'object' || Array.isArray(change)) fail('INVALID_MUTATION', 'Expected command');
    const allowed = change.type === 'put' ? ['type', 'record'] : change.type === 'delete' ? ['type', 'id'] : [];
    if (Object.keys(change).length !== allowed.length || allowed.some(key => !Object.hasOwn(change, key))) fail('INVALID_MUTATION', 'Invalid command');
    const id = change.type === 'put' ? change.record?.id : change.id;
    decodeDomain('id', id);
    if (seen.has(id)) fail('DUPLICATE_SOURCE', 'Duplicate source command');
    seen.add(id);
  }
  return detached;
}

function references(catalog, record) {
  const result = [];
  if (record) for (const spec of catalog.models[record.model].references) {
    if (!Object.hasOwn(record.data, spec.field)) continue;
    const value = record.data[spec.field];
    if (spec.many && !Array.isArray(value)) fail('INVALID_REFERENCE', 'Expected reference array');
    (spec.many ? value : [value]).forEach(targetId => {
      decodeDomain('id', targetId);
      result.push({targetId,targets:spec.targets});
    });
  }
  return result;
}

/** Authorized commands and their privileged settlement publish once.
 * getAuthority is trusted host code and must read current policy through this tx. */
export async function mutateAuthorized(store, catalog, context, changes, options) {
  const { getAuthority, beforeCommit, ...settlementOptions } = mutationOptions(options);
  assertJson(context);
  const request = cloneData(context), commands = parseChanges(changes);
  return store.transact(tx => applyAuthorized(tx, catalog, request, commands, getAuthority, settlementOptions), { beforeCommit });
}

/** The trusted host owns the transaction. Parsing and detachment still precede
 * any awaits; final authority is reloaded inside the caller's atomic boundary. */
export async function mutateAuthorizedInTransaction(tx, catalog, context, changes, options) {
  const { getAuthority, beforeCommit, ...settlementOptions } = mutationOptions(options);
  if (beforeCommit !== undefined) fail('INVALID_MUTATION', 'The transaction owner supplies commit hooks');
  assertJson(context);
  const request = cloneData(context), commands = parseChanges(changes);
  return applyAuthorized(tx, catalog, request, commands, getAuthority, settlementOptions);
}

async function applyAuthorized(tx, catalog, request, commands, getAuthority, settlementOptions) {
  const initialScope = await resolveRequestAuthority(tx, catalog, request, getAuthority);
  const entries = new Map(), uses = [];
  // Keep absences in the snapshot too. Shared targets need one read per
  // phase, even when several commands or array positions point to them.
  async function readSources(ids, snapshot = new Map()) {
    const missing = [...new Set(ids)].filter(id => !snapshot.has(id));
    const rows = await readBatches(tx, missing.map(id => sourceKey(request.tenant, id)));
    missing.forEach((id, i) => {
      const record = rows[i];
      if (record !== undefined) {
        try { validateRecord(catalog, record); } catch { fail('CORRUPT_STATE', 'Invalid stored source'); }
        if (record.id !== id || record.tenant !== request.tenant) fail('CORRUPT_STATE', 'Source key mismatch');
      }
      snapshot.set(id, record);
    });
    return snapshot;
  }
  async function authorize(scope, entry, next = entry.next) {
    if (entry.old) await permit(scope, entry.old, entry.action);
    if (next) await permit(scope, next, entry.action);
  }
  const originals = await readSources(commands.map(c => c.type === 'put' ? c.record.id : c.id));
  for (const command of commands) {
    const id = command.type === 'put' ? command.record.id : command.id;
    const old = originals.get(id), next = command.type === 'put' ? command.record : undefined;
    if (!old && !next) forbidden();
    const entry = { old, next, action: next ? old ? 'update' : 'create' : 'delete' };
    // Scope precedes immutable-header, reference, uniqueness and business diagnostics.
    await authorize(initialScope, entry);
    // Reading and saving the public representation must not erase a secret.
    if (old && next?.data && typeof next.data === 'object' && !Array.isArray(next.data)
      && Object.hasOwn(old.data, 'redacted') && !Object.hasOwn(next.data, 'redacted'))
      next.data.redacted = cloneData(old.data.redacted);
    if (next) validateRecord(catalog, next);
    entries.set(id, entry);
  }
  for (const entry of entries.values()) {
    for (const ref of references(catalog, entry.next)) uses.push(ref);
  }
  const targetIds = uses.map(ref => ref.targetId);
  await readSources(targetIds, originals);
  for (const {targetId, targets} of uses) {
    const old = originals.get(targetId);
    const next = entries.has(targetId) ? entries.get(targetId).next : old;
    if (old) await permit(initialScope, old, 'read');
    if (next) {
      if (!targets.includes(next.model)) forbidden();
      await permit(initialScope, next, 'read');
    } else if (!targetId.startsWith(GENERATED_PREFIX) || entries.has(targetId)) forbidden();
  }
  await mutateInTransaction(tx, catalog, request.tenant, commands, settlementOptions);
  const finalScope = await resolveRequestAuthority(tx, catalog, request, getAuthority);
  // Settlement can create a generated target or move a record. Reload all
  // final owners independently of the cached pre-settlement snapshot.
  const settled = await readSources([...entries.keys(), ...targetIds]);
  for (const [id, entry] of entries) {
    await authorize(finalScope, entry);
    const next = settled.get(id);
    if (next) await permit(finalScope, next, entry.action);
  }
  for (const ref of uses) {
    const old = originals.get(ref.targetId);
    if (old) await permit(finalScope, old, 'read');
    const next = settled.get(ref.targetId);
    if (!next || !ref.targets.includes(next.model)) forbidden();
    await permit(initialScope, next, 'read');
    await permit(finalScope, next, 'read');
  }
  // Raw mutation results contain privileged derived scopes and guard keys.
  return { applied: commands.length };
}
