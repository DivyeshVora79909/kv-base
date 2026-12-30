import { createHash } from 'node:crypto';
import { prepareCatalog } from './catalog.mjs';
import { checkProjectionSource, checkSharedProjection, derivedManifestDescriptor, validGeneration } from './catalog-storage.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { standardMonoids } from './monoids.mjs';
import { rootKey, physicalRootKey, readPhysicalHeader, activeGenerationKey, catalogKey, indexRootsPrefix, packedRootsPrefix } from './keys.mjs';
import { partitionEdits, readTreeSummary, treeAggregate, treeSelect } from './tree.mjs';
import { treeReadWindow } from './read-window.mjs';
import { assertJson, canonical, decodeDomain, fail, fingerprint, freezeDeep } from './values.mjs';
import { createReconciliationController } from './feedback-controller.mjs';
import { createRamEstimator } from './ram-estimator.mjs';

export { derivedManifestDescriptor };

const invalid = msg => fail('INVALID_DERIVED', msg);
// A writer may share an actual runtime across tenants. It cannot replace the
// catalog's required graph with a partial or unrelated callback.
const bindings = new WeakMap();
export function assertDerivedRuntime(runtime, catalog, store) {
  const binding = bindings.get(runtime);
  if (binding?.catalog !== catalog || binding.store !== store)
    fail('INVALID_ENGINE', 'Declared projections require a matching derived runtime');
}
// Hosts reuse the compiled graph, reconciler and bounded caches across tenants.
// Only the four privileged read methods need the calling engine's tenant.
export function tenantDerived(runtime, tenant) {
  const binding = bindings.get(runtime);
  if (!binding || !binding.local) return runtime;
  function scope(id, options) {
    const spec = runtime.specs[id];
    if (!spec || spec.shared || spec.consistency !== 'transactional') return options;
    if (options?.tenant !== undefined && options.tenant !== tenant)
      fail('INVALID_SCOPE', 'Private projection belongs to another tenant');
    return { tenant };
  }
  const scoped = Object.freeze({
    ...runtime,
    readSummary: (id, partition, options) => binding.runtime.readSummary(id, partition, scope(id, options)),
    readRange: (id, partition, range, options) => binding.runtime.readRange(id, partition, range, scope(id, options)),
    selectRank: (id, partition, rank, options) => binding.runtime.selectRank(id, partition, rank, scope(id, options)),
    readWindow: (id, partition, page, options) => binding.runtime.readWindow(id, partition, page, scope(id, options)),
  });
  bindings.set(scoped, binding);
  return scoped;
}

const padTime = ms => String(BigInt(ms)).padStart(20, '0');
const own = (o, k) => Object.hasOwn(o, k);

function shardOf(key, shards) {
  if (shards <= 1) return '0000';
  const digest = createHash('sha256').update(key).digest();
  const n = digest.readUInt32BE(0) % shards;
  return String(n).padStart(4, '0');
}

// Keep reserved metadata bits (`__exists`, `__size`) completely disjoint from
// user aggregate names (`agg:<name>`) so an aggregate named `size` never
// collides with the tree's permanent element count.
function buildFieldBits(aggregateNames) {
  const bits = Object.create(null);
  bits.__size = 1n << 0n;
  const sorted = [...aggregateNames].sort();
  sorted.forEach((name, i) => {
    bits[`agg:${name}`] = 1n << BigInt(i + 1);
  });
  bits.__exists = 1n << BigInt(sorted.length + 1);
  return bits;
}

export function computeChangedMask(before, after, fieldBits) {
  let mask = 0n;
  if ((before === undefined) !== (after === undefined)) {
    mask |= fieldBits.__exists | fieldBits.__size;
    for (const [key, bit] of Object.entries(fieldBits)) {
      if (key !== '__exists' && key !== '__size') mask |= bit;
    }
    return mask;
  }
  if (before === undefined) return 0n;
  if (before.size !== after.size) mask |= fieldBits.__size;
  for (const [key, bit] of Object.entries(fieldBits)) {
    if (!key.startsWith('agg:')) continue;
    const name = key.slice(4);
    if (canonical(before.aggregates?.[name]) !== canonical(after.aggregates?.[name])) mask |= bit;
  }
  return mask;
}

async function sourceGeneration(tx, catalog, tenant, projectionId) {
  const [gen, identity] = await tx.getMany([activeGenerationKey(catalog, tenant), catalogKey(tenant)]);
  if (projectionId === undefined && gen === undefined && identity === undefined) return 0;
  if (typeof identity !== 'string' || !validGeneration(gen, identity))
    fail('CATALOG_MISMATCH', 'Projection source catalog changed');
  if (identity !== catalog.identity)
    await checkProjectionSource(tx, catalog, tenant, identity, projectionId);
  return gen.generation;
}

async function readSourceHeader(tx, catalog, scope, generation) {
  const rawKey = physicalRootKey(catalog, scope);
  generation ??= await sourceGeneration(tx, catalog, scope.tenant);
  const key = generation > 0
    ? `generation/v1/${canonical(scope.tenant)}/${catalog.storageId}/${generation}/${rawKey}`
    : rawKey;
  const raw = await tx.get(key);
  return readPhysicalHeader(catalog, scope.view, raw);
}

// String subscriptions on trusted callbacks are intentionally conservative
// when "size" can refer to both a user aggregate and the permanent count.
function explicitMask(id, fields, bits) {
  let mask = bits.__exists;
  for (const field of fields) {
    const aggregate = bits['agg:' + field];
    if (field === 'size') mask |= bits.__size;
    else if (aggregate === undefined) invalid(`Derived index ${id} subscribes to unknown field ${field}`);
    if (aggregate !== undefined) mask |= aggregate;
  }
  return mask;
}

function compileValueExpr(expr, upstreamBits, partitionArity, deps) {
  if (!expr || typeof expr !== 'object' || Array.isArray(expr))
    invalid('Declarative projection selector must be an object');
  const keys = Object.keys(expr);
  if (keys.length !== 1) invalid('Declarative projection selector requires exactly one key');
  const key = keys[0];
  if (key === 'tenant') {
    if (expr.tenant !== true) invalid('tenant selector must be true');
    return ctx => ctx.tenant;
  }
  if (key === 'sourceKey') {
    if (expr.sourceKey !== true) invalid('sourceKey selector must be true');
    return ctx => ctx.sourceKey;
  }
  if (key === 'summary') {
    if (expr.summary !== 'size') invalid(`Unsupported summary selector ${expr.summary}`);
    deps.add('__size');
    // Permanent tree size is a safe JS integer; return BigInt so integer wire
    // domains accept it directly without INVALID_VALUE conversion failures.
    return ctx => BigInt(ctx.size);
  }
  if (key === 'aggregate') {
    if (typeof expr.aggregate !== 'string' || !own(upstreamBits, `agg:${expr.aggregate}`))
      invalid(`Unknown upstream aggregate ${expr.aggregate} in declarative projection`);
    deps.add('agg:' + expr.aggregate);
    const aggName = expr.aggregate;
    return ctx => ctx.aggregates[aggName];
  }
  if (key === 'partition') {
    if (!Number.isSafeInteger(expr.partition) || expr.partition < 0 || expr.partition >= partitionArity)
      invalid(`Invalid upstream partition index ${expr.partition}`);
    const idx = expr.partition;
    return ctx => ctx.partition[idx];
  }
  if (key === 'constant') {
    const val = expr.constant;
    return () => val;
  }
  invalid(`Unsupported declarative projection selector ${key}`);
}

/** Compile a declarative, JSON-serializable derived projection specification
 * into a pure projection function AND statically extract its exact upstream
 * summary dependencies (100% sound — no dynamic probing or missed branches).
 */
export function compileDeclarativeProjection(projection, upstreamBits, partitionArity) {
  assertJson(projection);
  if (!projection || typeof projection !== 'object' || Array.isArray(projection))
    invalid('Declarative projection must be an object');
  const allowed = ['partition', 'order', 'inputs'];
  for (const k of Object.keys(projection)) if (!allowed.includes(k)) invalid(`Unknown projection key ${k}`);
  if (!Array.isArray(projection.order) || !projection.order.length)
    invalid('Declarative projection requires nonempty order array');
  if (projection.partition !== undefined && !Array.isArray(projection.partition))
    invalid('Declarative projection partition must be an array');
  if (!projection.inputs || typeof projection.inputs !== 'object' || Array.isArray(projection.inputs))
    invalid('Declarative projection requires inputs object');

  const deps = new Set();
  const partFns = (projection.partition ?? []).map(e => compileValueExpr(e, upstreamBits, partitionArity, deps));
  const orderFns = projection.order.map(e => compileValueExpr(e, upstreamBits, partitionArity, deps));
  const inputEntries = Object.entries(projection.inputs).map(([name, e]) => [
    name,
    compileValueExpr(e, upstreamBits, partitionArity, deps),
  ]);

  const project = ctx => ({
    partition: partFns.map(fn => fn(ctx)),
    order: orderFns.map(fn => fn(ctx)),
    inputs: Object.fromEntries(inputEntries.map(([name, fn]) => [name, fn(ctx)])),
  });
  // Only the public field-name list is lossy. Compile the actual mask from
  // typed selectors so a user aggregate called "size" cannot wake count-only
  // subscribers or hide an independently requested permanent count.
  let subscribedMask = upstreamBits.__exists;
  const fields = new Set();
  for (const key of deps) {
    subscribedMask |= upstreamBits[key];
    fields.add(key === '__size' ? 'size' : key.slice(4));
  }
  return { project, subscribeFields: [...fields].sort(), subscribedMask };
}

/** Compile declarative derived indexes (indexes over index summaries) with
 * deterministic field-level bitset subscriptions, acyclic graph enforcement,
 * hydrated LRU-bounded per-partition RAM estimators, fair starvation-free
 * shard discovery, durable coalesced dirty markers, and single-pass bulk AVL
 * reconciliation.
 */
export function createDerivedRuntime({
  store,
  catalog,
  definitions = catalog?.derivedDefinitions,
  monoids = catalog?.derivedMonoids ?? standardMonoids,
  validators = catalog?.derivedValidators ?? {},
  clock = Date.now,
  namespace = `derived/v1/${catalog?.storageId ?? 'default'}`,
  tenant: defaultTenant,
  maxEstimatorPartitions = 1024,
  maxPendingPerPartition = 1024,
  onChange,
}) {
  if (!store || typeof store.read !== 'function' || typeof store.transact !== 'function')
    invalid('Store with read/transact is required');
  if (!catalog?.indexes) invalid('Prepared source catalog is required');
  if (!Array.isArray(definitions) || !definitions.length) invalid('Expected nonempty derived index definitions');
  if (catalog.derivedDefinitions?.length) {
    if (namespace !== 'derived/v1/' + catalog.storageId)
      invalid('Catalog projections require the installed durable namespace');
    if (definitions !== catalog.derivedDefinitions &&
        canonical(definitions.map(derivedManifestDescriptor)) !== canonical(catalog.derivedDescriptors))
      invalid('Runtime definitions differ from the prepared catalog');
    definitions = catalog.derivedDefinitions;
    monoids = catalog.derivedMonoids;
    validators = catalog.derivedValidators;
  }
  if (!Number.isSafeInteger(maxEstimatorPartitions) || maxEstimatorPartitions < 1)
    invalid('maxEstimatorPartitions must be a positive integer');
  if (!Number.isSafeInteger(maxPendingPerPartition) || maxPendingPerPartition < 1)
    invalid('maxPendingPerPartition must be a positive integer');

  const byId = new Map();
  const models = Object.create(null);
  const rawDefs = new Map();

  for (const def of definitions) {
    // Validate common structure and semantics consistently with catalog fingerprinting
    derivedManifestDescriptor(def);
    if (byId.has(def.id)) invalid(`Duplicate derived index ${def.id}`);
    const consistency = def.consistency ?? 'eventual';
    const shards = def.shards ?? 4;
    const modelName = `Derived_${def.id}`;
    const partitionFields = def.partitionFields ?? [];
    const orderFields = def.orderFields;
    models[modelName] = {
      schema: { type: 'object', properties: {}, additionalProperties: false },
      indexes: [
        {
          version: def.version ?? '1',
          partitionFields,
          orderFields,
          roles: def.roles,
          inputs: def.inputs,
          aggregates: def.aggregates,
          ...(def.validators ? { validators: def.validators } : {}),
        },
      ],
    };
    rawDefs.set(def.id, { ...def, consistency, shards, modelName, partitionFields, orderFields });
    byId.set(def.id, null);
  }

  const derivedCatalog = prepareCatalog(
    { name: `${catalog.definition.name}:derived:${catalog.storageId}`, version: '1', models },
    { monoids, validators },
  );

  // Resolve sources, field bitsets, subscription masks, and verify acyclicity
  const sourceSubscribers = new Map(); // sourceKey -> [derivedSpec]
  const derivedSubscribers = new Map(); // parentDerivedId -> [childDerivedSpec]
  const sourceFieldBits = new Map(); // sourceView -> fieldBits

  for (const [id, def] of rawDefs) {
    const signature = [def.modelName, def.partitionFields, def.orderFields];
    const index = resolveIndex(derivedCatalog, signature);
    const fieldBits = buildFieldBits(Object.keys(index.contract.aggregates));

    let upstreamBits, sourceView, upstreamContract;
    if (def.source.kind === 'index') {
      const srcIdx = resolveIndex(catalog, def.source.index);
      sourceView = srcIdx.view;
      upstreamContract = srcIdx.contract;
      if (!sourceFieldBits.has(sourceView)) {
        sourceFieldBits.set(sourceView, buildFieldBits(Object.keys(srcIdx.contract.aggregates)));
      }
      upstreamBits = sourceFieldBits.get(sourceView);
    } else {
      if (!rawDefs.has(def.source.derivedId)) invalid(`Unknown upstream derived index ${def.source.derivedId}`);
      const parentDef = rawDefs.get(def.source.derivedId);
      if (def.consistency === 'transactional' && !def.shared && parentDef.shared)
        invalid('A strict subscriber of a shared projection must declare shared scope');
      if (def.consistency === 'transactional' && parentDef.consistency !== 'transactional') {
        invalid(`Transactional derived index ${id} cannot subscribe to eventual derived index ${parentDef.id}`);
      }
      const parentIdx = resolveIndex(derivedCatalog, [parentDef.modelName, parentDef.partitionFields, parentDef.orderFields]);
      upstreamContract = parentIdx.contract;
      upstreamBits = buildFieldBits(Object.keys(parentIdx.contract.aggregates));
    }

    // Deterministic dependency resolution:
    // 1. Declarative `projection` statically extracts exact dependencies.
    // 2. Explicit `subscribeFields` uses declared upstream fields.
    // 3. JS `project` without explicit `subscribeFields` conservatively subscribes
    //    to ALL upstream fields (never probe with dummy values!).
    let projectFn = def.project;
    let subscribeFields, inferredMask;
    const allUpstreamNames = [
      'size',
      ...Object.keys(upstreamBits)
        .filter(k => k.startsWith('agg:'))
        .map(k => k.slice(4)),
    ];
    if (def.projection !== undefined) {
      const compiled = compileDeclarativeProjection(def.projection, upstreamBits, upstreamContract.partition.length);
      projectFn = compiled.project;
      if (def.subscribeFields) {
        for (const req of compiled.subscribeFields) {
          if (!def.subscribeFields.includes(req))
            invalid(`Derived index ${id} subscribeFields omits field ${req} referenced by declarative projection`);
        }
        subscribeFields = [...new Set(def.subscribeFields)].sort();
      } else {
        subscribeFields = compiled.subscribeFields;
        inferredMask = compiled.subscribedMask;
      }
    } else if (def.subscribeFields) {
      subscribeFields = [...new Set(def.subscribeFields)].sort();
    } else {
      subscribeFields = [...new Set(allUpstreamNames)].sort();
    }

    const subscribedMask = inferredMask ?? explicitMask(id, subscribeFields, upstreamBits);

    const spec = freezeDeep({
      id,
      consistency: def.consistency,
      shared: def.shared === true,
      shards: def.shards,
      source: def.source,
      sourceView,
      signature,
      view: index.view,
      contract: index.contract,
      fieldBits,
      upstreamBits,
      subscribeFields,
      subscribedMask,
      strictFieldAccess: def.projection === undefined && def.subscribeFields !== undefined,
      project: projectFn,
    });
    byId.set(id, spec);
    if (def.source.kind === 'index') {
      if (!sourceSubscribers.has(sourceView)) sourceSubscribers.set(sourceView, []);
      sourceSubscribers.get(sourceView).push(spec);
    } else {
      if (!derivedSubscribers.has(def.source.derivedId)) derivedSubscribers.set(def.source.derivedId, []);
      derivedSubscribers.get(def.source.derivedId).push(spec);
    }
  }

  // Enforce acyclic derived dependency graph (Kahn's topological sort)
  const inDegree = new Map();
  for (const id of byId.keys()) inDegree.set(id, 0);
  for (const [, children] of derivedSubscribers) {
    for (const child of children) inDegree.set(child.id, inDegree.get(child.id) + 1);
  }
  const queue = [...inDegree.entries()].filter(([, d]) => d === 0).map(([id]) => id);
  const topoOrder = [];
  while (queue.length) {
    const id = queue.shift();
    topoOrder.push(id);
    for (const child of derivedSubscribers.get(id) ?? []) {
      const next = inDegree.get(child.id) - 1;
      inDegree.set(child.id, next);
      if (next === 0) queue.push(child.id);
    }
  }
  if (topoOrder.length !== byId.size) invalid('Cyclic derived index dependency detected');

  // Key helpers for durable coalesced dirty markers & stored contributions
  const pendingKey = (derivedId, shard, srcKey) => `${namespace}/dirty/pending/${derivedId}/${shard}/${srcKey}`;
  const readyPrefix = (derivedId, shard) => `${namespace}/dirty/ready/${derivedId}/${shard}/`;
  const readyKey = (derivedId, shard, firstDirtyAt, srcKey) =>
    `${readyPrefix(derivedId, shard)}${padTime(firstDirtyAt)}/${srcKey}`;
  const contribKey = (derivedId, srcKey) => `${namespace}/contrib/${derivedId}/${srcKey}`;

function headerDigest(header) {
  return header ? fingerprint({ size: header.size, aggregates: header.aggregates }) : null;
}

function projectToOccurrence(spec, srcKey, sourceScope, header) {
    if (!header) return null;
    // When explicit subscribeFields are declared on a JS `project` function,
    // expose ONLY those declared summary fields so undeclared field reads fail
    // fast instead of silently drifting out of sync.
    const allowedAggs = Object.create(null);
    const hasSize = spec.subscribeFields.includes('size');
    for (const field of spec.subscribeFields) {
      if (own(header.aggregates, field)) allowedAggs[field] = header.aggregates[field];
    }
    const guardedAggs = spec.strictFieldAccess
      ? new Proxy(allowedAggs, {
          get(target, prop, receiver) {
            if (typeof prop === 'string' && !own(target, prop) && own(spec.upstreamBits, `agg:${prop}`)) {
              invalid(
                `Derived index ${spec.id} project() read undeclared aggregate "${prop}" (subscribeFields: [${spec.subscribeFields.join(', ')}])`,
              );
            }
            return Reflect.get(target, prop, receiver);
          },
        })
      : header.aggregates;
    const input = spec.strictFieldAccess
      ? {
          tenant: sourceScope.tenant,
          partition: sourceScope.partition,
          get size() {
            if (!hasSize) {
              invalid(
                `Derived index ${spec.id} project() read undeclared field "size" (subscribeFields: [${spec.subscribeFields.join(', ')}])`,
              );
            }
            return header.size;
          },
          aggregates: guardedAggs,
          sourceKey: srcKey,
        }
      : {
          tenant: sourceScope.tenant,
          partition: sourceScope.partition,
          size: header.size,
          aggregates: header.aggregates,
          sourceKey: srcKey,
        };
    const projected = spec.project(input);
    if (!projected) return null;
    const partition = decodeDomain(spec.contract.partition, projected.partition ?? []);
    const order = decodeDomain(spec.contract.order, projected.order);
    const contributions = Object.create(null);
    for (const [name, agg] of Object.entries(spec.contract.aggregates)) {
      const inputVal = decodeDomain(spec.contract.inputs[agg.input], projected.inputs[agg.input]);
      contributions[name] = agg.implementation.lift(inputVal);
    }
    // Transactional derived indexes are tenant-scoped by default unless the
    // declaration explicitly sets `shared: true` (for intentional cross-tenant
    // analytics or shared-account quotas). Eventual global summaries keep the
    // shared `__derived__` namespace.
    const derivedTenant =
      spec.consistency === 'transactional' && !spec.shared ? sourceScope.tenant : '__derived__';
    return {
      tenant: derivedTenant,
      sourceId: srcKey,
      view: spec.view,
      slot: spec.id,
      partition,
      order,
      contributions,
    };
  }

  async function markDirty(tx, spec, srcKey, sourceScope, changedMask) {
    const shard = shardOf(srcKey, spec.shards);
    const pKey = pendingKey(spec.id, shard, srcKey);
    const existing = await tx.get(pKey);
    if (existing) {
      const mergedMask = BigInt(existing.changedMask) | changedMask;
      if (mergedMask === BigInt(existing.changedMask)) return false; // Coalesced no-op
      await tx.set(pKey, {
        ...existing,
        changedMask: mergedMask.toString(),
      });
      return true;
    }
    const now = Number(clock());
    await tx.set(pKey, {
      firstDirtyAt: now,
      changedMask: changedMask.toString(),
      sourceScope,
      srcKey,
      shard,
    });
    await tx.set(readyKey(spec.id, shard, now, srcKey), 1);
    return true;
  }

  async function applyDerivedBatchInTx(tx, spec, items, seeding = false) {
    if (spec.consistency === 'eventual' || spec.shared)
      await checkSharedProjection(tx, catalog, spec.id, seeding);
    // items: [{ srcKey, sourceScope, header }]
    const edits = partitionEdits(derivedCatalog, new Map());
    const touchedPartitions = new Map();
    const beforeHeaders = new Map();
    const persistedByPartition = new Map(); // pKey -> Map<srcKey, { contributions, sourceDigest }>

    const recordPersisted = (pKey, srcKey, contributions, sourceDigest) => {
      let map = persistedByPartition.get(pKey);
      if (!map) {
        map = new Map();
        persistedByPartition.set(pKey, map);
      }
      map.set(srcKey, { contributions, sourceDigest });
    };

    for (const { srcKey, sourceScope, header } of items) {
      const cKey = contribKey(spec.id, srcKey);
      const oldOcc = await tx.get(cKey);
      const newOcc = projectToOccurrence(spec, srcKey, sourceScope, header);
      const digest = headerDigest(header);
      if (oldOcc && (!newOcc || canonical([oldOcc.tenant, oldOcc.partition]) !== canonical([newOcc.tenant, newOcc.partition]))) {
        recordPersisted(canonical(oldOcc.partition), srcKey, null, digest);
      }
      if (newOcc) {
        recordPersisted(canonical(newOcc.partition), srcKey, newOcc.contributions, digest);
      }
      if (canonical(oldOcc ?? null) === canonical(newOcc ?? null)) continue;

      for (const occ of [oldOcc, newOcc]) {
        if (!occ) continue;
        const pKey = canonical([occ.tenant, occ.partition]);
        if (!touchedPartitions.has(pKey)) {
          const scope = { tenant: occ.tenant, view: spec.view, partition: occ.partition };
          touchedPartitions.set(pKey, scope);
          beforeHeaders.set(pKey, await tx.get(rootKey(derivedCatalog, scope)));
        }
      }
      edits.add(oldOcc ? [oldOcc] : [], newOcc ? [newOcc] : []);
      if (newOcc) await tx.set(cKey, newOcc);
      else await tx.delete(cKey);
    }

    if (!touchedPartitions.size) return { changes: [], persistedByPartition };
    await edits.apply(tx);

    // Enforce declared derived validators on every touched final root before
    // committing so a rejecting validator aborts the entire transaction.
    if (spec.contract.validators?.length) {
      for (const scope of touchedPartitions.values()) {
        const aggregates = await treeAggregate(tx, derivedCatalog, scope);
        for (const rule of spec.contract.validators) {
          const ok = rule.implementation.validate(structuredClone(aggregates), { scope: structuredClone(scope) });
          if (ok && typeof ok.then === 'function') Promise.resolve(ok).catch(() => {});
          if (ok !== true) fail('VALIDATION_FAILED', `Derived validator ${rule.use} rejected ${spec.id}`);
        }
      }
    }

    // Propagate to downstream derived indexes (multi-level acyclic propagation)
    const downstream = derivedSubscribers.get(spec.id) ?? [];
    const changedResults = [];
    const downstreamByChild = new Map(); // childId -> { child, items: [] }
    for (const [pKey, scope] of touchedPartitions) {
      const before = beforeHeaders.get(pKey);
      const after = await tx.get(rootKey(derivedCatalog, scope));
      const dSrcKey = `${spec.id}:${pKey}`;
      changedResults.push({ derivedId: spec.id, partition: scope.partition, before, after });
      if (!downstream.length) continue;
      const mask = computeChangedMask(before, after, spec.fieldBits);
      if (mask === 0n) continue;
      for (const child of downstream) {
        if ((mask & child.subscribedMask) === 0n) continue;
        if (child.consistency === 'transactional') {
          let bucket = downstreamByChild.get(child.id);
          if (!bucket) {
            bucket = { child, items: [] };
            downstreamByChild.set(child.id, bucket);
          }
          bucket.items.push({ srcKey: dSrcKey, sourceScope: scope, header: after });
        } else {
          await markDirty(tx, child, dSrcKey, scope, mask);
        }
      }
    }
    for (const { child, items } of downstreamByChild.values()) {
      await applyDerivedBatchInTx(tx, child, items, seeding);
    }
    return { changes: changedResults, persistedByPartition };
  }

  // Auto-compiled bounded RAM estimators per (derivedId, partitionKey) for all
  // eventual derived indexes — strictly capped by maxEstimatorPartitions (LRU),
  // hydrated from persisted summaries and tracking uncertainty on dirty evictions.
  const autoEstimators = new Map(); // derivedId -> Map<partitionKey, estimator>
  const dirtyEvictedByDerived = new Map(); // derivedId -> number of evicted pending entries
  const coldStartChecked = new Set(); // derivedId checked for pre-existing durable dirty markers on startup
  const shardCursors = new Map(); // derivedId -> next rotating shard index
  for (const [id, spec] of byId) {
    if (spec.consistency === 'eventual') {
      autoEstimators.set(id, new Map());
      dirtyEvictedByDerived.set(id, 0);
      shardCursors.set(id, 0);
    }
  }

  function isKeyBuffered(derivedId, srcKey) {
    const byPart = autoEstimators.get(derivedId);
    if (!byPart) return false;
    for (const est of byPart.values()) {
      if (est.hasKey(srcKey)) return true;
    }
    return false;
  }

  function getPartitionEstimator(derivedId, partition = [], create = true) {
    const byPart = autoEstimators.get(derivedId);
    if (!byPart) return undefined;
    const pKey = canonical(decodeDomain(byId.get(derivedId).contract.partition, partition));
    let est = byPart.get(pKey);
    if (est) {
      // Refresh LRU position
      byPart.delete(pKey);
      byPart.set(pKey, est);
      return est;
    }
    if (!create) return undefined;
    if (byPart.size >= maxEstimatorPartitions) {
      // Evict oldest clean partition first; otherwise evict oldest entry and record dirty eviction
      let evictedKey = null;
      for (const [k, candidate] of byPart) {
        if (candidate.status().clean) {
          evictedKey = k;
          break;
        }
      }
      const victimKey = evictedKey ?? byPart.keys().next().value;
      const victim = byPart.get(victimKey);
      if (victim) {
        const victimPending = victim.status().buffered;
        if (victimPending > 0) {
          dirtyEvictedByDerived.set(
            derivedId,
            Math.min(Number.MAX_SAFE_INTEGER, (dirtyEvictedByDerived.get(derivedId) ?? 0) + victimPending),
          );
        }
      }
      byPart.delete(victimKey);
    }
    const spec = byId.get(derivedId);
    est = createRamEstimator({
      aggregates: spec.contract.aggregates,
      monoids,
      maxPendingEntries: maxPendingPerPartition,
      hydrated: false,
      externalDirtyBaseline: dirtyEvictedByDerived.get(derivedId) ?? 0,
    });
    byPart.set(pKey, est);
    return est;
  }

  function summaryFromHeader(spec, header) {
    if (header) return { size: header.size, aggregates: header.aggregates };
    return {
      size: 0,
      aggregates: Object.fromEntries(
        Object.entries(spec.contract.aggregates).map(([k, agg]) => [k, agg.implementation.identity()]),
      ),
    };
  }

  async function hydrateEstimatorsBatch(items) {
    if (!items.length) return;
    const keys = items.map(({ derivedId, partition }) => {
      const spec = byId.get(derivedId);
      return rootKey(derivedCatalog, { tenant: '__derived__', view: spec.view, partition });
    });
    const epochs = items.map(({ est }) => est.epoch());
    const headers = await store.read(tx => tx.getMany(keys));

    // On first local notification account for pre-existing durable work.
    // Explicit refreshes below also check upstream work in the same snapshot.
    const unbufferedByDerived = new Map();
    for (const { derivedId } of items) {
      if (unbufferedByDerived.has(derivedId)) continue;
      const evictedDirty = dirtyEvictedByDerived.get(derivedId) ?? 0;
      if (evictedDirty > 0) {
        unbufferedByDerived.set(derivedId, { count: evictedDirty, unbounded: true });
        continue;
      }
      if (coldStartChecked.has(derivedId)) {
        unbufferedByDerived.set(derivedId, { count: evictedDirty, unbounded: evictedDirty > 0 });
        continue;
      }
      coldStartChecked.add(derivedId);
      const sampleLimit = Math.min(64, maxPendingPerPartition) + 1;
      const dirtySample = await discoverDirty(derivedId, { limit: sampleLimit, advanceCursor: false });
      const truncated = dirtySample.length >= sampleLimit;
      let unbuffered = 0;
      let anyUnreconciledPreexisting = false;
      for (const d of dirtySample) {
        if (!isKeyBuffered(derivedId, d.srcKey)) unbuffered++;
        else anyUnreconciledPreexisting = true;
      }
      // If durable dirty markers already existed on disk when a fresh/recreated
      // runtime first hydrated (even for a key currently in activeBuffer), its
      // baseline before the new write may differ from the persisted summary.
      const unbounded = truncated || evictedDirty > 0 || anyUnreconciledPreexisting;
      unbufferedByDerived.set(derivedId, {
        count: Math.max(unbuffered, evictedDirty, anyUnreconciledPreexisting ? 1 : 0),
        unbounded,
      });
    }

    for (let i = 0; i < items.length; i++) {
      const { derivedId, est } = items[i];
      const spec = byId.get(derivedId);
      const info = unbufferedByDerived.get(derivedId) ?? { count: 0, unbounded: false };
      est.hydrate(summaryFromHeader(spec, headers[i]), {
        externalDirtyCount: info.count,
        unboundedUnknown: info.unbounded,
        expectedEpoch: epochs[i],
      });
    }
  }

  function estimatorStats(derivedId) {
    const byPart = autoEstimators.get(derivedId);
    if (!byPart) return null;
    return {
      trackedPartitions: byPart.size,
      maxEstimatorPartitions,
      dirtyEvictions: dirtyEvictedByDerived.get(derivedId) ?? 0,
    };
  }

  async function observeForAutoEstimators(observed) {
    const toHydrate = new Map(); // `${derivedId}:${pKey}` -> { derivedId, partition, est }
    for (const item of observed) {
      const spec = byId.get(item.derivedId);
      if (!spec || spec.consistency !== 'eventual') continue;
      const oldOcc = projectToOccurrence(spec, item.srcKey, item.sourceScope, item.beforeHeader);
      const newOcc = projectToOccurrence(spec, item.srcKey, item.sourceScope, item.afterHeader);
      const oldPartKey = oldOcc ? canonical(oldOcc.partition) : null;
      const newPartKey = newOcc ? canonical(newOcc.partition) : null;
      const at = Number(clock());
      const digest = headerDigest(item.afterHeader);
      // If `item.wrote === false`, a durable dirty marker for this srcKey already
      // existed on disk (e.g. from a previous runtime before restart). An estimator
      // that was not already buffering this key cannot trust `beforeHeader` as its
      // persisted baseline, so mark it conservatively uncertain until reconciled.
      const preexistingDirty = item.wrote === false;
      if (oldOcc && oldPartKey !== newPartKey) {
        const est = getPartitionEstimator(spec.id, oldOcc.partition);
        const alreadyBuffered = est.hasKey(item.srcKey);
        est.observe(item.srcKey, {
          oldContrib: oldOcc.contributions,
          newContrib: null,
          at,
          sourceDigest: digest,
          unbounded: preexistingDirty && !alreadyBuffered,
        });
        if (!est.isHydrated()) {
          toHydrate.set(`${spec.id}:${oldPartKey}`, { derivedId: spec.id, partition: oldOcc.partition, est });
        }
      }
      if (newOcc) {
        const est = getPartitionEstimator(spec.id, newOcc.partition);
        const alreadyBuffered = est.hasKey(item.srcKey);
        est.observe(item.srcKey, {
          oldContrib: oldPartKey === newPartKey && oldOcc ? oldOcc.contributions : null,
          newContrib: newOcc.contributions,
          at,
          sourceDigest: digest,
          unbounded: preexistingDirty && !alreadyBuffered,
        });
        if (!est.isHydrated()) {
          toHydrate.set(`${spec.id}:${newPartKey}`, { derivedId: spec.id, partition: newOcc.partition, est });
        }
      }
    }
    if (toHydrate.size) {
      await hydrateEstimatorsBatch([...toHydrate.values()]);
    }
  }

  /** Synchronous view of the partition RAM estimator. Reports `hydrated: false`
   * and `uncertain: true` if the partition has not yet been hydrated from
   * persisted storage (e.g. cold start or post-eviction before observation).
   */
  function estimate(derivedId, partition = []) {
    const est = getPartitionEstimator(derivedId, partition, false);
    if (!est) {
      const spec = byId.get(derivedId);
      if (!spec || spec.consistency !== 'eventual') return null;
      return createRamEstimator({
        aggregates: spec.contract.aggregates,
        monoids,
        maxPendingEntries: maxPendingPerPartition,
        hydrated: false,
        externalDirtyBaseline: dirtyEvictedByDerived.get(derivedId) ?? 0,
      }).estimate();
    }
    return est.estimate();
  }

  // Explicit refresh is one consistent read even after a remote worker ran.
  // A nonempty ancestor can create or remove multiple destination partitions,
  // so a bound based on the local queue alone would be unsound.
  async function readEstimate(derivedId, partition = []) {
    const est = getPartitionEstimator(derivedId, partition, true);
    if (!est) return null;
    const spec = byId.get(derivedId);
    const epoch = est.epoch();
    const key = rootKey(derivedCatalog, derivedScope(spec, partition));
    const limit = Math.min(64, maxPendingPerPartition) + 1;
    const { header, count, upstream } = await store.read(async tx => {
      const pending = (id, limit) => tx.scan({ prefix: namespace + '/dirty/pending/' + id + '/', limit });
      const [header, markers] = await Promise.all([tx.get(key), pending(derivedId, limit)]);
      let current = spec;
      while (current.source.kind === 'derived') {
        current = byId.get(current.source.derivedId);
        if (current.consistency !== 'eventual') break;
        if ((await pending(current.id, 1)).length)
          return { header, count: markers.length, upstream: true };
      }
      return { header, count: markers.length, upstream: false };
    });
    const previous = est.estimate();
    if (epoch !== est.epoch() || previous.processingCount)
      return est.estimate({ unverified: true });
    const summary = summaryFromHeader(spec, header);
    if (count && previous.bufferedCount && canonical(previous.persisted) === canonical(summary)) {
      // A local prediction is useful, but the same key could have been
      // updated elsewhere. Never certify that overlay as an exact bound.
      est.hydrate(summary, { externalDirtyCount: count, unboundedUnknown: true });
    } else {
      // An empty queue or changed baseline invalidates local arithmetic.
      // In particular, never add buffered inputs to an already repaired root.
      est.reset(summary, { externalDirtyCount: count, unboundedUnknown: upstream || count === limit });
    }
    return est.estimate();
  }

  /** Record committed source-root transitions inside the same foreground transaction.
   * `transitions`: [{ tenant, view, partition, beforeHeader, afterHeader }]
   */
  async function recordSourceTransitions(tx, transitions) {
    const marked = [];
    const txBySpec = new Map(); // derivedId -> { spec, items: [] }
    for (const { tenant, view, partition, beforeHeader, afterHeader } of transitions) {
      const subs = sourceSubscribers.get(view);
      if (!subs?.length) continue;
      const fieldBits = sourceFieldBits.get(view);
      const mask = computeChangedMask(beforeHeader, afterHeader, fieldBits);
      if (mask === 0n) continue;
      const scope = { tenant, view, partition };
      const srcKey = rootKey(catalog, scope);
      for (const spec of subs) {
        if ((mask & spec.subscribedMask) === 0n) continue;
        if (spec.consistency === 'transactional') {
          let bucket = txBySpec.get(spec.id);
          if (!bucket) {
            bucket = { spec, items: [] };
            txBySpec.set(spec.id, bucket);
          }
          bucket.items.push({ srcKey, sourceScope: scope, header: afterHeader });
        } else {
          const wrote = await markDirty(tx, spec, srcKey, scope, mask);
          marked.push({ derivedId: spec.id, srcKey, sourceScope: scope, wrote, beforeHeader, afterHeader });
        }
      }
    }
    for (const { spec, items } of txBySpec.values()) {
      await applyDerivedBatchInTx(tx, spec, items);
    }
    return marked;
  }

  /** Helper: capture before/after root headers around a source mutation callback
   * inside one serializable transaction, automatically marking dirty or updating
   * transactional derived indexes atomically.
   */
  async function transactWithDerived(scopesToWatch, mutationFn) {
    let observed = [];
    const result = await store.transact(async tx => {
      const normalized = scopesToWatch.map(s => {
        const idx = resolveIndex(catalog, s.index);
        return { tenant: s.tenant, view: idx.view, partition: s.partition };
      });
      const before = await Promise.all(normalized.map(s => readSourceHeader(tx, catalog, s)));
      const res = await mutationFn(tx);
      const after = await Promise.all(normalized.map(s => readSourceHeader(tx, catalog, s)));
      const transitions = normalized.map((s, i) => ({
        ...s,
        beforeHeader: before[i],
        afterHeader: after[i],
      }));
      observed = await recordSourceTransitions(tx, transitions);
      return res;
    });
    if (observed.length) await notifyCommitted(observed);
    return result;
  }

  /** Fair, starvation-free discovery of up to `limit` dirty markers across all
   * shards in a single read-only transaction. Uses rotating round-robin
   * water-filling so a hot shard (e.g. shard 0) can never starve later shards,
   * and returns the merged fair selection sorted oldest-first.
   */
  async function discoverDirty(derivedId, { limit = 64, advanceCursor = true } = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    if (!Number.isSafeInteger(limit) || limit < 1) invalid('discoverDirty limit must be a positive integer');
    const startShard = shardCursors.get(derivedId) ?? 0;
    const candidates = [];
    let nextCursor = startShard;

    await store.read(async tx => {
      if (limit === 1) {
        for (let offset = 0; offset < spec.shards; offset++) {
          const s = (startShard + offset) % spec.shards;
          const shard = String(s).padStart(4, '0');
          const prefix = readyPrefix(derivedId, shard);
          const rows = await tx.scan({ prefix, limit: 1 });
          if (rows.length) {
            const row = rows[0];
            const rest = row.key.slice(prefix.length);
            const slash = rest.indexOf('/');
            const firstDirtyAt = Number(rest.slice(0, slash));
            const srcKey = rest.slice(slash + 1);
            candidates.push({
              shard,
              firstDirtyAt,
              srcKey,
              readyKey: row.key,
              pendingKey: pendingKey(derivedId, shard, srcKey),
            });
            nextCursor = (s + 1) % spec.shards;
            return;
          }
        }
        return;
      }

      let active = Array.from({ length: spec.shards }, (_, i) => ({
        s: (startShard + i) % spec.shards,
        gt: undefined,
      }));
      let lastVisited = startShard;

      while (candidates.length < limit && active.length > 0) {
        const nextActive = [];
        for (let i = 0; i < active.length && candidates.length < limit; i++) {
          const entry = active[i];
          const remainingBudget = limit - candidates.length;
          const remainingShards = active.length - i;
          const quota = Math.max(1, Math.ceil(remainingBudget / remainingShards));
          const shard = String(entry.s).padStart(4, '0');
          const prefix = readyPrefix(derivedId, shard);
          const rows = await tx.scan({ prefix, limit: quota, ...(entry.gt ? { gt: entry.gt } : {}) });
          lastVisited = entry.s;
          for (const row of rows) {
            const rest = row.key.slice(prefix.length);
            const slash = rest.indexOf('/');
            const firstDirtyAt = Number(rest.slice(0, slash));
            const srcKey = rest.slice(slash + 1);
            candidates.push({
              shard,
              firstDirtyAt,
              srcKey,
              readyKey: row.key,
              pendingKey: pendingKey(derivedId, shard, srcKey),
            });
          }
          if (rows.length === quota) {
            entry.gt = rows[rows.length - 1].key;
            nextActive.push(entry);
          }
        }
        active = nextActive;
      }

      if (candidates.length > 0) {
        nextCursor = (lastVisited + 1) % spec.shards;
      }
    });

    if (advanceCursor && candidates.length > 0) {
      shardCursors.set(derivedId, nextCursor);
    }
    candidates.sort(
      (a, b) => a.firstDirtyAt - b.firstDirtyAt || (a.srcKey < b.srcKey ? -1 : a.srcKey > b.srcKey ? 1 : 0),
    );
    return candidates.slice(0, limit);
  }

  /** Reconcile a bounded batch of dirty markers for one derived index in a single
   * serializable transaction: verifies markers, reads current source headers,
   * bulk-updates the derived AVL, deletes processed markers, propagates downstream,
   * and synchronizes auto-compiled per-partition RAM estimators.
   */
  async function reconcileBatch(derivedId, { limit = 64, candidates: preselected } = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    if (spec.consistency !== 'eventual') invalid('Only eventual projections have repair work');
    if (preselected !== undefined && !Array.isArray(preselected)) invalid('Expected a candidate list');
    const candidates = preselected === undefined
      ? await discoverDirty(derivedId, { limit })
      : preselected.map(c => ({ srcKey: c?.srcKey, shard: c?.shard, pendingKey: c?.pendingKey }));
    if (preselected !== undefined) {
      const keys = new Set();
      for (const c of candidates) {
        if (typeof c?.srcKey !== 'string' || c.shard !== shardOf(c.srcKey, spec.shards) ||
            c.pendingKey !== pendingKey(derivedId, c.shard, c.srcKey) || keys.has(c.srcKey))
          invalid('Expected distinct dirty candidates from this projection');
        keys.add(c.srcKey);
      }
    }
    if (!candidates.length) return { processed: 0, remaining: false, changes: [], persistedByPartition: new Map() };

    const pickedKeys = candidates.map(c => c.srcKey);
    const partMap = autoEstimators.get(derivedId);
    const started = [];
    let outcome;
    try {
      for (const est of partMap.values()) {
        if (!est.status().buffered) continue;
        est.beginReconcile(pickedKeys);
        started.push(est);
      }
      outcome = await store.transact(async tx => {
        const markers = await tx.getMany(candidates.map(c => c.pendingKey));
        const active = [];
        for (let i = 0; i < candidates.length; i++) {
          const marker = markers[i], candidate = candidates[i];
          if (marker === undefined) continue;
          if (marker.srcKey !== candidate.srcKey || marker.shard !== candidate.shard)
            fail('CORRUPT_STATE', 'Dirty marker identity mismatch');
          active.push({ candidate, marker });
        }
        if (!active.length) return { processed: 0, changes: [], persistedByPartition: new Map() };

        const items = [], generations = new Map();
        for (const { marker } of active) {
          let header;
          if (spec.source.kind === 'index') {
            const { tenant } = marker.sourceScope;
            if (!generations.has(tenant)) generations.set(tenant, await sourceGeneration(tx, catalog, tenant, spec.id));
            header = await readSourceHeader(tx, catalog, marker.sourceScope, generations.get(tenant));
          } else {
            header = await tx.get(rootKey(derivedCatalog, marker.sourceScope));
          }
          items.push({ srcKey: marker.srcKey, sourceScope: marker.sourceScope, header });
        }
        const { changes, persistedByPartition } = await applyDerivedBatchInTx(tx, spec, items);
        for (const { candidate, marker } of active) {
          await tx.delete(candidate.pendingKey);
          await tx.delete(readyKey(derivedId, candidate.shard, marker.firstDirtyAt, marker.srcKey));
        }
        return { processed: active.length, changes, persistedByPartition };
      });
    } catch (error) {
      if (error?.code === 'COMMIT_UNKNOWN') {
        partMap.clear();
        coldStartChecked.delete(derivedId);
      }
      else for (const est of started) est.abortReconcile();
      throw error;
    }

    // Both manual and scheduled repair use this path. Failure after the
    // durable commit invalidates advisory state instead of restoring inputs
    // that the transaction may already have consumed.
    try {
      const more = await discoverDirty(derivedId, { limit: 1, advanceCursor: false });
      const remaining = more.length > 0;
      if (!remaining) dirtyEvictedByDerived.set(derivedId, 0);
      const touched = new Set();
      const finish = (est, key, summary) => est.commitReconcile(summary, {
        clearedExternalDirty: remaining ? outcome.processed : Number.MAX_SAFE_INTEGER,
        clearUnbounded: !remaining,
        reconciledKeys: outcome.persistedByPartition.get(key) ?? new Map(),
      });
      for (const change of outcome.changes) {
        const key = canonical(change.partition);
        touched.add(key);
        const est = getPartitionEstimator(derivedId, change.partition);
        finish(est, key, summaryFromHeader(spec, change.after));
      }
      for (const [key, est] of partMap) {
        if (touched.has(key)) continue;
        const state = est.status();
        if (state.processing || (!remaining && !state.clean)) finish(est, key, est.estimate().persisted);
      }
      return { ...outcome, remaining };
    } catch (error) {
      partMap.clear();
      coldStartChecked.delete(derivedId);
      throw error;
    }
  }

  /** Seed derived projections from already-populated source roots for a tenant
   * (used during additive catalog backfill/rebuild when new derived definitions
   * are installed over existing data).
   */
  async function seedTenantInTransaction(tx, tenant, derivedIds, caps = {}) {
    const targetIds = derivedIds ? new Set(derivedIds) : null;
    let remaining = caps.maxCandidateKeys ?? Infinity;
    let bytes = caps.maxCandidateBytes ?? Infinity;
    for (const id of topoOrder) {
      if (targetIds && !targetIds.has(id)) continue;
      const spec = byId.get(id);
      // A newly installed subscriber can depend on a parent which has
      // already drained all of its work and may never change again.
      const parent = spec.source.kind === 'derived' && byId.get(spec.source.derivedId);
      const source = parent ? derivedCatalog : catalog;
      const owner = parent && (parent.consistency === 'eventual' || parent.shared) ? '__derived__' : tenant;
      const view = parent ? parent.view : spec.sourceView;
      const srcIdx = source.indexes[view];
      const prefix =
        srcIdx.packKey !== undefined
          ? packedRootsPrefix(source, owner, srcIdx.packKey)
          : indexRootsPrefix(source, owner, view);
      const rows = await tx.scan({ prefix, limit: remaining + 1 });
      remaining -= rows.length;
      if (remaining < 0) fail('WORK_LIMIT', 'Projection seed root budget exceeded');
      const items = [];
      for (const { key, value: raw } of rows) {
        bytes -= Buffer.byteLength(key) + Buffer.byteLength(canonical(raw));
        if (bytes < 0) fail('WORK_LIMIT', 'Projection seed byte budget exceeded');
        const header = readPhysicalHeader(source, view, raw);
        if (!header) continue;
        const scope = { tenant: owner, view, partition: header.partition };
        const srcKey = parent ? `${parent.id}:${canonical([owner, scope.partition])}` : rootKey(source, scope);
        if (spec.consistency === 'transactional') {
          items.push({ srcKey, sourceScope: scope, header });
        } else {
          await markDirty(tx, spec, srcKey, scope, spec.subscribedMask);
        }
      }
      if (items.length) {
        await applyDerivedBatchInTx(tx, spec, items, true);
      }
    }
  }

  /** Reconcile all levels in topological order until no dirty markers remain. */
  async function reconcileAll({ batchSize = 64, maxRounds = 1000 } = {}) {
    let totalProcessed = 0,
      rounds = 0;
    for (const id of topoOrder) {
      const spec = byId.get(id);
      if (spec.consistency !== 'eventual') continue;
      for (;;) {
        if (++rounds > maxRounds) fail('WORK_LIMIT', 'Reconciliation round budget exceeded');
        const res = await reconcileBatch(id, { limit: batchSize });
        totalProcessed += res.processed;
        if (!res.remaining) break;
      }
    }
    return { processed: totalProcessed, rounds };
  }

  function derivedScope(spec, partition = [], tenant) {
    const local = spec.consistency === 'transactional' && !spec.shared;
    if (!local && tenant !== undefined && tenant !== '__derived__')
      fail('INVALID_SCOPE', 'Shared projections have no tenant-specific tree');
    const scopeTenant = local ? (tenant === undefined ? defaultTenant : tenant) : '__derived__';
    if (typeof scopeTenant !== 'string' || !scopeTenant)
      fail('INVALID_SCOPE', 'Private projection reads require a tenant');
    return { tenant: scopeTenant, view: spec.view, partition };
  }

  async function readSummary(derivedId, partition = [], { tenant } = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => readTreeSummary(tx, derivedCatalog, derivedScope(spec, partition, tenant)));
  }

  async function readRange(derivedId, partition = [], range = {}, { tenant } = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => treeAggregate(tx, derivedCatalog, derivedScope(spec, partition, tenant), range));
  }

  async function selectRank(derivedId, partition = [], rank = 0, { tenant } = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => treeSelect(tx, derivedCatalog, derivedScope(spec, partition, tenant), rank));
  }

  async function readWindow(derivedId, partition = [], options = {}, { tenant } = {}) {
    const spec = byId.get(derivedId);
    if (!spec) invalid(`Unknown derived index ${derivedId}`);
    return store.read(tx => treeReadWindow(tx, derivedCatalog, derivedScope(spec, partition, tenant), options));
  }

  let reconcilerTimer,
    reconcilerRunning = false,
    reconcilerActive = false,
    reconcilerInFlight = null,
    reconcilerConfig = null;
  const derivedBackoffUntil = new Map(); // derivedId -> timestamp ms until retry
  const derivedErrors = new Map(); // derivedId -> { code, message, at, failures }

  /** Execute one adaptive reconciliation step using the feedback controller:
   * discovers candidate dirty keys ONCE per derived index (with fair shard traversal),
   * scores by urgency/age/backlog, reconciles the exact selected batch in one
   * serializable transaction, and synchronizes per-partition RAM estimators.
   * When `isolateOnError` is true (default in `startReconciler`), a failing
   * derived projection is reported via `onError` and backed off so it cannot
   * obstruct unrelated derived indexes.
   */
  async function reconcileStep({
    controller = reconcilerConfig?.controller ?? createReconciliationController(),
    estimators = reconcilerConfig?.estimators ?? {},
    sampleSystem = reconcilerConfig?.sampleSystem,
    policies = reconcilerConfig?.policies ?? {},
    isolateOnError = false,
    onError = reconcilerConfig?.onError,
    errorBackoffMs = 5000,
  } = {}) {
    const sys = sampleSystem ? sampleSystem() : {};
    controller.observeSystem(sys);

    const candidates = [];
    const discoveredById = new Map();
    const nowMs = Number(clock());
    for (const id of topoOrder) {
      const spec = byId.get(id);
      if (spec.consistency !== 'eventual') continue;
      if (isolateOnError && (derivedBackoffUntil.get(id) ?? 0) > nowMs) continue;
      const policy = policies[id] ?? {};
      const maxBatch = policy.maxBatch ?? 64;
      const sample = await discoverDirty(id, { limit: maxBatch + 1 });
      if (sample.length > 0) {
        discoveredById.set(id, sample);
        candidates.push({
          id,
          pending: sample.length,
          oldestPendingAt: sample[0].firstDirtyAt,
          ...policy,
        });
      }
    }

    const ranked = controller.selectNext(candidates, nowMs);
    if (!ranked.length) return { reconciled: false, processed: 0 };

    for (const top of ranked) {
      const batch = discoveredById.get(top.id).slice(0, top.batchSize);
      const pickedKeys = batch.map(c => c.srcKey);
      const extEst = estimators[top.id];
      if (extEst && pickedKeys.length) extEst.beginReconcile(pickedKeys);
      const t0 = performance.now();
      try {
        const res = await reconcileBatch(top.id, { candidates: batch });
        const durationMs = performance.now() - t0;
        controller.recordBatch({ itemsProcessed: res.processed, durationMs });
        derivedBackoffUntil.delete(top.id);
        derivedErrors.delete(top.id);
        if (extEst && pickedKeys.length) {
          const targetPart = res.changes.length === 1 ? res.changes[0].partition : [];
          const persisted = await readSummary(top.id, targetPart);
          extEst.commitReconcile(persisted, {
            clearedExternalDirty: res.remaining ? res.processed : Number.MAX_SAFE_INTEGER,
            clearUnbounded: !res.remaining,
            reconciledKeys: res.persistedByPartition?.get(canonical(targetPart)) ?? new Map(),
          });
        }
        return { reconciled: true, derivedId: top.id, ...res, durationMs, controllerState: controller.state() };
      } catch (error) {
        if (extEst && pickedKeys.length) extEst.abortReconcile();
        if (!isolateOnError) throw error;
        const prev = derivedErrors.get(top.id);
        const failures = (prev?.failures ?? 0) + 1;
        derivedErrors.set(top.id, {
          code: error?.code ?? 'DERIVED_ERROR',
          message: error?.message ?? String(error),
          at: nowMs,
          failures,
        });
        derivedBackoffUntil.set(top.id, nowMs + Math.min(60000, errorBackoffMs * failures));
        try {
          onError?.({ derivedId: top.id, code: error?.code ?? 'DERIVED_ERROR', error });
        } catch {}
        // Continue to next healthy derived index so one broken projection never blocks others.
      }
    }
    return { reconciled: false, processed: 0, isolated: Object.fromEntries(derivedErrors) };
  }

  function scheduleReconciler(delayMs) {
    if (!reconcilerActive) return;
    clearTimeout(reconcilerTimer);
    reconcilerTimer = setTimeout(() => {
      if (!reconcilerActive || reconcilerRunning) return;
      reconcilerRunning = true;
      reconcilerInFlight = reconcileStep({ isolateOnError: true, ...reconcilerConfig })
        .then(res => {
          const nextDelay = res.reconciled && res.remaining ? 10 : reconcilerConfig.intervalMs;
          reconcilerRunning = false;
          scheduleReconciler(nextDelay);
        })
        .catch(error => {
          reconcilerRunning = false;
          try {
            reconcilerConfig.onError?.(error);
          } catch {}
          scheduleReconciler(reconcilerConfig.intervalMs);
        });
    }, Math.max(1, delayMs));
    reconcilerTimer.unref();
  }

  function startReconciler({
    controller = createReconciliationController(),
    estimators = {},
    policies = {},
    intervalMs = 250,
    sampleSystem,
    onError = () => {},
  } = {}) {
    if (reconcilerActive) return stopReconciler;
    reconcilerConfig = { controller, estimators, policies, intervalMs, sampleSystem, onError };
    reconcilerActive = true;
    scheduleReconciler(intervalMs);
    return stopReconciler;
  }

  async function stopReconciler() {
    reconcilerActive = false;
    clearTimeout(reconcilerTimer);
    if (reconcilerInFlight) {
      await reconcilerInFlight.catch(() => {});
      reconcilerInFlight = null;
    }
  }

  async function notifyCommitted(observed) {
    if (observed?.length) await observeForAutoEstimators(observed);
    if (onChange && observed?.length) await onChange(observed);
    if (reconcilerActive && observed?.length && !reconcilerRunning) scheduleReconciler(1);
  }

  const runtime = freezeDeep({
    derivedCatalog,
    namespace,
    topoOrder,
    specs: Object.fromEntries(byId),
    recordSourceTransitions,
    seedTenantInTransaction,
    notifyCommitted,
    transactWithDerived,
    discoverDirty,
    reconcileBatch,
    reconcileAll,
    reconcileStep,
    startReconciler,
    stopReconciler,
    estimate,
    readEstimate,
    estimatorStats,
    reconcilerErrors: () => Object.fromEntries(derivedErrors),
    readSummary,
    readRange,
    selectRank,
    readWindow,
  });
  const local = definitions.some(d => d.consistency === 'transactional' && !d.shared);
  bindings.set(runtime, { store, catalog, runtime, local });
  return runtime;
}
