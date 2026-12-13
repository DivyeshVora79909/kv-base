import { readBatches } from './kv-data.mjs';
import { fail, fingerprint } from './values.mjs';
import { activeGenerationKey, catalogKey, definitionsKey, initialGeneration } from './keys.mjs';

export const representationVersion = 5;
const mismatch = () => fail('CATALOG_MISMATCH', 'Installed definitions require validation or rebuilding');

// Compare independently hashed declarations. An additional contributor changes
// what a shared tree means, even if its original declaration has not changed.
export function catalogManifest(declaration, indexes, versions) {
  const storageId = fingerprint([representationVersion, declaration.name, declaration.version]);
  const entries = {},
    participants = new Map();
  function add(kind, id, definition) {
    const digest = fingerprint(definition);
    entries[fingerprint([kind, id])] = digest;
    return digest;
  }
  for (const [id, model] of Object.entries(declaration.models)) {
    const { variants, ...base } = model;
    if (variants) {
      const { cases, ...names } = variants;
      base.variants = names;
      for (const [tag, schema] of Object.entries(cases)) add('variant', [id, tag], schema);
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
    });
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

export async function writeCatalog(tx, catalog, tenant, current = initialGeneration(catalog)) {
  const { storageId, pages } = catalog.manifest;
  await tx.set(definitionsKey(tenant), { storageId, count: pages.length, entries: pages[0] });
  for (let i = 1; i < pages.length; i++) await tx.set(pageKey(tenant, i), pages[i]);
  await tx.set(catalogKey(tenant), catalog.identity);
  await tx.set(activeGenerationKey(catalog, tenant), { ...current, catalog: catalog.identity });
}

// A deployment operation. Regular readers and writers check only the compact
// revision. Old writers cannot continue across an installation.
export async function installCatalog(store, catalog, tenant, { beforeCommit, existingOnly = false } = {}) {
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
        for (const page of previous.pages)
          for (const [name, digest] of Object.entries(page)) if (next[name] !== digest) mismatch();
      }
      await writeCatalog(tx, catalog, tenant, current);
      return { changed: true };
    },
    beforeCommit ? { beforeCommit } : {},
  );
}
