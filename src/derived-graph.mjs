import { derivedManifestDescriptor } from './catalog-storage.mjs';
import { checkOrderedInputs } from './monoids.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { assertJson, decodeDomain, fail, freezeDeep } from './values.mjs';

const own = Object.hasOwn;
const invalid = msg => fail('INVALID_DERIVED', msg);
const dictionary = map => Object.assign(Object.create(null), Object.fromEntries(map));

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

// Match declarative outputs to the same ordinary index contract used at
// execution. Custom JS is never probed with fabricated summary values.
function validateShape(id, projection, contract) {
  const { partition = [], order, inputs } = projection;
  const names = Object.keys(contract.inputs);
  if (partition.length !== contract.partition.length || order.length !== contract.order.length ||
      names.length !== Object.keys(inputs).length || names.some(k => !own(inputs, k)))
    invalid(`Projection ${id} must map the declared partition, order and inputs exactly`);
  checkOrderedInputs(contract, projection, id, 'INVALID_DERIVED');
  function constant(expr, domain) {
    if (!own(expr, 'constant')) return;
    try { decodeDomain(domain, expr.constant); }
    catch { invalid(`Projection ${id} has an invalid constant for ${domain}`); }
  }
  partition.forEach((e, i) => constant(e, contract.partition[i]));
  order.forEach((e, i) => constant(e, contract.order[i]));
  names.forEach(k => constant(inputs[k], contract.inputs[k]));
}

// The synthetic catalog contains only ordinary AVL declarations. Reuse the
// same compiler once, then share immutable contracts across engine instances.
export function compileDerivedGraph(prepareCatalog, catalog, definitions, monoids, validators) {
  const byId = new Map();
  const models = Object.create(null);
  const rawDefs = new Map();

  for (const def of definitions) {
    // Validate common structure and semantics consistently with catalog fingerprinting
    if (definitions !== catalog.derivedDefinitions) derivedManifestDescriptor(def);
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
  const recordSubscribers = new Map();
  function register(map, key, spec) {
    if (!map.has(key)) map.set(key, []);
    map.get(key).push(spec);
  }
  const sourceFieldBits = new Map(); // sourceView -> fieldBits

  for (const [id, def] of rawDefs) {
    const signature = [def.modelName, def.partitionFields, def.orderFields];
    const index = resolveIndex(derivedCatalog, signature);
    const fieldBits = buildFieldBits(Object.keys(index.contract.aggregates));

    if (def.source.kind === 'join') {
      const join = compileJoin(def, catalog, derivedCatalog, rawDefs, sourceFieldBits);
      if (definitions !== catalog.derivedDefinitions) invalid('Joins must be installed in the prepared catalog');
      if (!def.project) invalid('A joined projection requires a project function');
      const spec = freezeDeep({
        id, consistency: def.consistency, shared: def.shared === true, shards: def.shards,
        source: def.source, signature, view: index.view, contract: index.contract, fieldBits,
        join, project: def.project,
      });
      byId.set(id, spec);
      for (const input of join.inputs) {
        if (input.kind === 'record') register(recordSubscribers, input.model, { spec, input });
        else if (input.kind === 'index') register(sourceSubscribers, input.view, spec);
        else register(derivedSubscribers, input.derivedId, spec);
      }
      continue;
    }
    let upstreamBits, sourceView, upstreamContract;
    if (def.source.kind === 'index') {
      let srcIdx;
      try { srcIdx = resolveIndex(catalog, def.source.index); }
      catch { invalid(`Projection ${id} must reference a declared source index`); }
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
      validateShape(id, def.projection, index.contract);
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
    if (def.source.kind === 'index') register(sourceSubscribers, sourceView, spec);
    else register(derivedSubscribers, def.source.derivedId, spec);
  }

  // Enforce acyclic derived dependency graph (Kahn's topological sort)
  const inDegree = new Map();
  for (const id of byId.keys()) inDegree.set(id, 0);
  for (const [, children] of derivedSubscribers) {
    for (const child of children) inDegree.set(child.id, inDegree.get(child.id) + 1);
  }
  const queue = [...inDegree.entries()].filter(([, d]) => d === 0).map(([id]) => id);
  const topoOrder = [];
  for (let i = 0; i < queue.length; i++) {
    const id = queue[i];
    topoOrder.push(id);
    for (const child of derivedSubscribers.get(id) ?? []) {
      const next = inDegree.get(child.id) - 1;
      inDegree.set(child.id, next);
      if (next === 0) queue.push(child.id);
    }
  }
  if (topoOrder.length !== byId.size) invalid('Cyclic derived index dependency detected');

  return freezeDeep({
    derivedCatalog, topoOrder, specs: dictionary(byId),
    hasRecordInputs: recordSubscribers.size > 0, recordSubscribers: dictionary(recordSubscribers),
    sourceSubscribers: dictionary(sourceSubscribers),
    derivedSubscribers: dictionary(derivedSubscribers),
    sourceFieldBits: dictionary(sourceFieldBits),
  });
}

// A joined input is addressed directly by tenant and the entire typed
// partition. No cross-product, secondary lookup, or inferred missing policy.
function compileJoin(def, catalog, derivedCatalog, rawDefs, sourceBits) {
  const inputs = [], masks = Object.create(null);
  let partition, shared;
  function checkFields(list, allowed) {
    if (!Array.isArray(list) || list.some(s => typeof s !== 'string' || !allowed.includes(s)) ||
        new Set(list).size !== list.length) invalid('Invalid join field selection');
  }
  for (const name of Object.keys(def.source.inputs).sort()) {
    const src = def.source.inputs[name];
    if (!name) invalid('A joined input requires a name');
    if (src.missing === 'reject' && def.consistency !== 'transactional')
      invalid('A rejecting missing-input policy requires transactional consistency');
    const options = src.kind === 'record' ? ['model','fields','headers'] :
      [src.kind === 'index' ? 'index' : 'derivedId', 'subscribeFields'];
    checkFields(Object.keys(src), ['kind','missing',...options]);
    let shape, global = false;
    if (src.kind === 'record') {
      if (typeof src.model !== 'string' || !own(catalog.models, src.model) || inputs.some(i => i.kind === 'record'))
        invalid('A join supports one declared record model keyed by ID');
      if (src.fields !== undefined) checkFields(src.fields, Object.keys(catalog.models[src.model].schema.properties ?? {}));
      if (src.headers !== undefined) checkFields(src.headers, ['owner','createdAt']);
      inputs.push({ fields: [], headers: [], ...src, name });
      shape = ['id'];
    } else {
      let idx;
      if (src.kind === 'index') {
        try { idx = resolveIndex(catalog, src.index); }
        catch { invalid('Unknown index in joined projection ' + def.id); }
      } else {
        const parent = rawDefs.get(src.derivedId);
        if (!parent) invalid('Unknown derived input in ' + def.id);
        if (def.consistency === 'transactional' && parent.consistency !== 'transactional')
          invalid('A transactional join cannot read an eventual input');
        global = parent.consistency === 'eventual' || parent.shared === true;
        idx = resolveIndex(derivedCatalog, [parent.modelName, parent.partitionFields, parent.orderFields]);
      }
      const { view, contract } = idx;
      const key = src.kind + ':' + view;
      if (own(masks,key)) invalid('Duplicate join input');
      const names = Object.keys(contract.aggregates);
      const bits = buildFieldBits(names);
      if (src.kind === 'index') sourceBits.set(view, bits);
      if (src.subscribeFields !== undefined) checkFields(src.subscribeFields, ['size', ...names]);
      const fields = src.subscribeFields ?? ['size', ...names];
      masks[key] = explicitMask(def.id, fields, bits);
      inputs.push({ ...src, name, view, contract, fields });
      shape = contract.partition;
    }
    if (partition && (partition.length !== shape.length || partition.some((d,i) => d !== shape[i]) || shared !== global))
      invalid('Joined roots must have identical partition domains and source scope');
    partition = shape;
    shared = global;
  }
  if (shared && def.consistency === 'transactional' && !def.shared)
    invalid('A private join cannot read a shared projection');
  return { inputs, masks, partition, shared };
}
