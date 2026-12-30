import { readBatches } from './kv-data.mjs';
import { assertJson, fail, fingerprint } from './values.mjs';
import { activeGenerationKey, catalogKey, definitionsKey, initialGeneration } from './keys.mjs';

export const projectionSources = source =>
  source.kind === 'join' ? Object.values(source.inputs) : [source];

export const representationVersion = 7;
const mismatch = () => fail('CATALOG_MISMATCH', 'Installed definitions require validation or rebuilding');

/** Build a deterministic, JSON-serializable manifest descriptor for a derived
 * index definition so catalog identity and compatibility checks cover derived
 * projections, subscriptions, consistency, shards and aggregate semantics.
 */
export function derivedManifestDescriptor(def) {
  const bad = msg => fail('INVALID_DERIVED', msg);
  if (!def || typeof def !== 'object' || Array.isArray(def)) bad('Derived definition must be an object');
  if (typeof def.id !== 'string' || !def.id.length) bad('Derived index requires a nonempty string id');
  // One literal path component in ready, pending and contribution keys.
  if (def.id.includes('/')) bad('Derived index id cannot contain the storage separator /');
  if (def.shared !== undefined && typeof def.shared !== 'boolean') bad('Derived shared flag must be boolean');
  const consistency = def.consistency ?? 'eventual';
  if (!['eventual', 'transactional'].includes(consistency)) bad(`Unsupported consistency mode ${consistency}`);
  const shards = def.shards ?? 4;
  if (!Number.isSafeInteger(shards) || shards < 1 || shards > 4096) bad('Invalid shard count');
  if (!def.source || !['index', 'derived', 'join'].includes(def.source.kind))
    bad(`Derived index ${def.id} requires an index, derived or join source`);
  if (def.source.kind === 'join') {
    const { inputs } = def.source;
    if (Object.keys(def.source).length !== 2 || !inputs || typeof inputs !== 'object' ||
        Array.isArray(inputs) || Object.keys(inputs).length < 2 || def.subscribeFields !== undefined)
      bad('Join requires at least two named inputs with per-input subscriptions');
    for (const input of Object.values(inputs)) {
      if (!input || !['index','derived','record'].includes(input.kind) ||
          !['empty','skip','reject'].includes(input.missing))
        bad('Every join input requires a source and explicit missing policy');
    }
  }
  const hasFn = typeof def.project === 'function';
  const hasDecl = def.projection !== undefined;
  if (hasFn === hasDecl)
    bad(`Derived index ${def.id} requires exactly one of project (function) or projection (declarative object)`);
  if (hasDecl) assertJson(def.projection);
  if (def.subscribeFields !== undefined && (!Array.isArray(def.subscribeFields) || !def.subscribeFields.length))
    bad(`Derived index ${def.id} subscribeFields must be a nonempty array when specified`);
  const partitionFields = def.partitionFields ?? [];
  const orderFields = def.orderFields;
  if (!Array.isArray(partitionFields)) bad(`Derived index ${def.id} partitionFields must be an array`);
  if (!Array.isArray(orderFields) || !orderFields.length) bad(`Derived index ${def.id} requires orderFields`);
  if (def.projectionVersion !== undefined && (typeof def.projectionVersion !== 'string' || !def.projectionVersion.length))
    bad(`Derived index ${def.id} projectionVersion must be a nonempty string`);

  const descriptor = {
    id: def.id,
    version: def.version ?? '1',
    consistency,
    ...(def.shared === true ? { shared: true } : {}),
    shards,
    source: def.source,
    partitionFields,
    orderFields,
    roles: def.roles,
    inputs: def.inputs,
    aggregates: def.aggregates,
    ...(def.validators ? { validators: def.validators } : {}),
    subscribeFields: def.subscribeFields
      ? [...new Set(def.subscribeFields)].sort()
      : hasDecl
        ? 'declarative'
        : 'all',
    ...(def.projectionVersion !== undefined ? { projectionVersion: def.projectionVersion } : {}),
    ...(hasDecl
      ? { projection: def.projection }
      : { projectDigest: fingerprint(Function.prototype.toString.call(def.project)) }),
  };
  assertJson(descriptor);
  return descriptor;
}

// Deterministically allocate compact sequential numeric IDs for models and
// indexes. When extending a previous catalog, preserve all existing IDs and
// allocate next sequential IDs for new declarations without renumbering.
export function assignPhysicalIds(declaration, indexes, previous) {
  function allocate(names, priorMap = {}) {
    const map = Object.create(null);
    let next = 1;
    for (const value of Object.values(priorMap)) {
      if (Number.isSafeInteger(value) && value >= next) next = value + 1;
    }
    const sorted = [...names].sort();
    for (const key of sorted) {
      if (Object.hasOwn(priorMap, key) && Number.isSafeInteger(priorMap[key]) && priorMap[key] >= 1) {
        map[key] = priorMap[key];
      }
    }
    for (const key of sorted) {
      if (!Object.hasOwn(map, key)) map[key] = next++;
    }
    return map;
  }
  return {
    models: allocate(Object.keys(declaration.models ?? {}), previous?.physicalIds?.models),
    indexes: allocate(Object.keys(indexes ?? {}), previous?.physicalIds?.indexes),
  };
}

// Compare independently hashed declarations. An additional contributor changes
// what a shared tree means, even if its original declaration has not changed.
export function catalogManifest(declaration, indexes, versions, { compactIds = true, derivedDescriptors = [] } = {}) {
  const storageId = fingerprint([representationVersion, declaration.name, declaration.version]);
  const entries = {},
    participants = new Map();
  function add(kind, id, definition) {
    const digest = fingerprint(definition);
    entries[fingerprint([kind, id])] = digest;
    return digest;
  }
  add('format', 'representation', { representationVersion, compactIds });
  for (const [id, model] of Object.entries(declaration.models)) {
    const { variants, ...base } = model;
    if (variants) {
      const { cases, ...names } = variants;
      base.variants = names;
      for (const [tag, schema] of Object.entries(cases)) add('variant', [id, tag], schema);
    }
    if (Array.isArray(base.indexes)) {
      base.indexes = [...base.indexes].sort((a, b) => {
        const ka = JSON.stringify([a.partitionFields, a.orderFields, a.qualifier ?? null]);
        const kb = JSON.stringify([b.partitionFields, b.orderFields, b.qualifier ?? null]);
        return ka < kb ? -1 : ka > kb ? 1 : 0;
      });
    }
    add('model', id, base);
    for (const binding of model.memberships ?? []) {
      if (!participants.has(binding.view)) participants.set(binding.view, new Set());
      participants.get(binding.view).add(id);
    }
  }
  for (const [id, spec] of Object.entries(indexes)) {
    const contract = declaration.contracts[id];
    const monoids = Object.keys(contract.aggregates).sort()
      .map(name => versions.monoids[contract.aggregates[name].monoid]);
    const validators = (contract.validators ?? []).map(rule => versions.validators[rule.use]);
    spec.identity = add('index', id, {
      signature: spec.signature,
      contract,
      monoids,
      validators,
      contributors: [...(participants.get(id) ?? [])].sort(),
      ...(spec.participants ? { participants: spec.participants } : {}),
      ...(spec.packKey !== undefined ? { packKey: spec.packKey } : {}),
      ...(compactIds === false ? { compactIds: false } : {}),
    });
  }
  for (const descriptor of derivedDescriptors) {
    add('derived', descriptor.id, descriptor);
  }
  for (const [kind, registry] of Object.entries(versions)) {
    for (const [id, value] of Object.entries(registry)) add(kind, id, value);
  }
  // Keep even a large catalog below the native single-value limit. Ordering
  // by digest makes declaration order irrelevant. Only deployments and audits read pages.
  const sorted = Object.entries(entries).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
    pages = [];
  for (let i = 0; i < sorted.length || i === 0; i += 512)
    pages.push(Object.fromEntries(sorted.slice(i, i + 512)));
  return { storageId, pages };
}

const pageKey = (tenant, i) => definitionsKey(tenant) + '/' + i;
export async function readManifest(tx, tenant, first, maxPages) {
  if (
    typeof first?.storageId !== 'string' ||
    Object.keys(first).length !== 3 ||
    !Number.isSafeInteger(first.count) ||
    first.count < 1 ||
    first.count > maxPages ||
    !first.entries
  )
    return;
  const rest = await readBatches(
    tx,
    Array.from({ length: first.count - 1 }, (_, i) => pageKey(tenant, i + 1)),
  );
  if (rest.some(page => !page)) return;
  return { storageId: first.storageId, pages: [first.entries, ...rest] };
}

export function validGeneration(value, identity) {
  const natural = n => Number.isSafeInteger(n) && n >= 0;
  return (
    !!value &&
    Object.keys(value).length === 3 &&
    value.catalog === identity &&
    natural(value.generation) &&
    Array.isArray(value.retired) &&
    new Set(value.retired).size === value.retired.length &&
    value.retired.every(g => natural(g) && g < value.generation)
  );
}

// Shared roots outlive individual tenant generations. Publish the compatible
// definition and its subscribers once, only changing it during activation.
// A worker must read this key in the transaction that consumes its markers.
export function sharedProjections(descriptors, monoids, validators) {
  const contracts = Object.create(null);
  for (const d of descriptors) {
    if (d.consistency !== 'eventual' && !d.shared) continue;
    const versions = Object.keys(d.aggregates).sort().map(key => monoids[d.aggregates[key].monoid]);
    const rules = (d.validators ?? []).map(rule => validators[rule.use]);
    contracts[d.id] = { identity: fingerprint([d, versions, rules]), children: [] };
  }
  for (const d of descriptors)
    for (const source of projectionSources(d.source))
      if (source.kind === 'derived') contracts[source.derivedId]?.children.push(d.id);
  for (const contract of Object.values(contracts)) contract.children.sort();
  return contracts;
}

const contractKey = (catalog, id) => 'derived/v1/' + catalog.storageId + '/graph/' + id;

function matchesContract(installed, proposed, extending) {
  if (!installed || installed.identity !== proposed?.identity || !Array.isArray(installed.children)) mismatch();
  if (installed.children.every((child, i) => proposed.children[i] === child) &&
      installed.children.length === proposed.children.length) return true;
  const additions = new Set(proposed.children);
  if (!extending || !installed.children.every(child => additions.has(child))) mismatch();
  return false;
}

export async function checkSharedProjection(tx, catalog, id, seeding) {
  const existing = await tx.get(contractKey(catalog, id));
  // Older format-7 databases predate this deployment key. The first
  // extension registers it atomically with the new subscribers.
  if (existing !== undefined) matchesContract(existing, catalog.sharedProjections[id], seeding);
}

// The only cross-revision case accepted for direct work is an older tenant
// manifest contained in the worker catalog, with this projection installed.
export async function checkProjectionSource(tx, catalog, tenant, identity, id) {
  const first = await tx.get(definitionsKey(tenant));
  const installed = await readManifest(tx, tenant, first, catalog.manifest.pages.length);
  const key = fingerprint(['derived', id]);
  if (!installed || installed.storageId !== catalog.storageId || fingerprint(installed) !== identity ||
      !installed.pages.some(page => Object.hasOwn(page, key)) ||
      !includesDefinitions(Object.assign({}, ...catalog.manifest.pages), installed)) mismatch();
}

export async function writeCatalog(tx, catalog, tenant, current = initialGeneration(catalog)) {
  const shared = Object.entries(catalog.sharedProjections ?? {});
  if (shared.length) {
    const keys = shared.map(([id]) => contractKey(catalog, id));
    const saved = await readBatches(tx, keys);
    const extending = current.catalog !== undefined && current.catalog !== catalog.identity;
    for (const [i, [, proposed]] of shared.entries()) {
      if (saved[i] === undefined || !matchesContract(saved[i], proposed, extending))
        await tx.set(keys[i], proposed);
    }
  }
  const { storageId, pages } = catalog.manifest;
  await tx.set(definitionsKey(tenant), { storageId, count: pages.length, entries: pages[0] });
  for (let i = 1; i < pages.length; i++) await tx.set(pageKey(tenant, i), pages[i]);
  await tx.set(catalogKey(tenant), catalog.identity);
  await tx.set(activeGenerationKey(catalog, tenant), { ...current, catalog: catalog.identity });
}

function includesDefinitions(entries, previous, changed) {
  for (const page of previous.pages)
    for (const [key,digest] of Object.entries(page))
      if (!changed?.has(key) && entries[key] !== digest) return false;
  return true;
}

// Only additive index changes can pass this gate. The caller supplies the
// prepared source catalog so that no second copy of the schemas is stored.
export function metadataOnly(previous, next) {
  if (
    !previous?.compiled ||
    previous.storageId !== next.storageId ||
    fingerprint(previous.manifest) !== previous.identity
  )
    mismatch();
  const entries = Object.assign({}, ...next.manifest.pages);
  if (includesDefinitions(entries, previous.manifest)) return true;
  const changed = new Set();
  function subset(before, after) {
    for (const [name, value] of Object.entries(before))
      if (!Object.hasOwn(after, name) || fingerprint(after[name]) !== fingerprint(value)) mismatch();
  }
  function retain(before, after, additions) {
    if (!after) mismatch();
    const old = { ...before },
      current = { ...after };
    for (const name of additions) {
      subset(old[name] ?? {}, current[name] ?? {});
      delete old[name];
      delete current[name];
    }
    if (fingerprint(old) !== fingerprint(current)) mismatch();
  }
  for (const [name, model] of Object.entries(previous.compiled.models)) {
    if (!Object.hasOwn(next.compiled.models, name)) mismatch();
    const { indexes = [], memberships = [], ...schema } = model;
    const { indexes: newer = [], memberships: bindings = [], ...base } = next.compiled.models[name];
    if (fingerprint(schema) !== fingerprint(base)) mismatch();
    changed.add(fingerprint(['model', name]));
    const key = index => fingerprint([index.partitionFields, index.orderFields, index.qualifier ?? null]);
    const ordered = new Map(newer.map(item => [key(item), item]));
    const slots = new Map(bindings.map(item => [item.slot, item]));
    for (const index of indexes) retain(index, ordered.get(key(index)), ['inputs', 'aggregates', 'validators']);
    for (const binding of memberships) retain(binding, slots.get(binding.slot), ['inputs']);
  }
  for (const view of Object.keys(previous.indexes)) changed.add(fingerprint(['index', view]));
  // Registered implementation versions and operation schemas are immutable.
  if (!includesDefinitions(entries, previous.manifest, changed)) mismatch();
  return false;
}

// Structural compatibility is checked by indexPlan before opening the transaction.
export async function backfillGeneration(tx, tenant, previous, next, owner) {
  const [revision, first, current] = await tx.getMany([
    catalogKey(tenant),
    definitionsKey(tenant),
    activeGenerationKey(next, tenant),
  ]);
  const match =
    owner === undefined
      ? revision === previous.identity
      : revision?.kind === 'index-backfill' &&
        revision.from === previous.identity &&
        revision.to === next.identity &&
        revision.owner === owner;
  if (!match || !validGeneration(current, previous.identity)) mismatch();
  const installed = await readManifest(tx, tenant, first, previous.manifest.pages.length);
  if (!installed || fingerprint(installed) !== previous.identity) mismatch();
  return current;
}

// A deployment operation. Regular readers and writers check only the compact
// revision. Old writers cannot continue across an installation.
export async function installCatalog(store, catalog, tenant, { beforeCommit, existingOnly = false } = {}, seed) {
  if (typeof existingOnly !== 'boolean' || (beforeCommit !== undefined && typeof beforeCommit !== 'function'))
    fail('INVALID_ENGINE', 'Invalid catalog installation options');
  const key = catalogKey(tenant);
  const revision = await store.read(tx => tx.get(key));
  if (revision === catalog.identity || (existingOnly && revision === undefined)) return { changed: false };
  return store.transact(
    async tx => {
      const [identity, first, current] = await tx.getMany([
        key,
        definitionsKey(tenant),
        activeGenerationKey(catalog, tenant),
      ]);
      if (identity === catalog.identity) return { changed: false };
      if (identity === undefined) {
        if (existingOnly || current !== undefined || first !== undefined) mismatch();
      } else {
        const previous = await readManifest(tx, tenant, first, catalog.manifest.pages.length);
        if (
          !previous ||
          previous.storageId !== catalog.storageId ||
          fingerprint(previous) !== identity ||
          !validGeneration(current, identity)
        )
          mismatch();
        const next = Object.assign({}, ...catalog.manifest.pages);
        if (!includesDefinitions(next, previous)) mismatch();
        if (catalog.derivedDescriptors?.length) {
          const installed = Object.assign({}, ...previous.pages);
          const added = catalog.derivedDescriptors
            .filter(d => !Object.hasOwn(installed, fingerprint(['derived', d.id])))
            .map(d => d.id);
          if (added.length) {
            if (!seed) mismatch();
            await seed(tx, current.generation, added);
          }
        }
      }
      await writeCatalog(tx, catalog, tenant, current);
      return { changed: true };
    },
    beforeCommit ? { beforeCommit } : {},
  );
}
