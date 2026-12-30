import { assignPhysicalIds, sharedProjections, catalogManifest, derivedManifestDescriptor, representationVersion } from './catalog-storage.mjs';
import { validatePath, selectPath } from './reference-path.mjs';
import Ajv2020 from 'ajv/dist/2020.js';
import { canonical, cloneData, freezeDeep, fingerprint, decodeDomain, assertJson, selectValue } from './values.mjs';
import { standardMonoids } from './monoids.mjs';
import { lowerIndexes } from './index-declaration.mjs';
import { defineStateMachine } from './state-resources.mjs';

const fail = (message, code = 'INVALID_CATALOG') => { throw Object.assign(new Error(message), { code }); };
const own = (o, k) => Object.hasOwn(o, k);
const object = (v, label) => { if (!v || typeof v !== 'object' || Array.isArray(v)) fail(`${label} must be an object`); return v; };
const name = (v, label) => { if (typeof v !== 'string' || !v.length) fail(`${label} must be a nonempty string`); return v; };
const keysOnly = (value, allowed, label) => { object(value, label); for (const key of Object.keys(value)) if (!allowed.includes(key)) fail(`Unknown ${label} key ${key}`); };
const asyncFunctionPrototype = Object.getPrototypeOf(async () => {});
const domains = new Set(['id', 'string', 'integer', 'boolean']);
const domain = value => { if (!domains.has(value)) fail(`Unsupported domain ${value}`); return value; };
const emptyDeferred = value => value === undefined || (Array.isArray(value) ? value.length === 0 : value && typeof value === 'object' && Object.keys(value).length === 0);
function slots(entries, label) {
  if (!Array.isArray(entries)) fail(`${label} must be an array`);
  const seen = new Set();
  for (const entry of entries) { object(entry, label); name(entry.slot, `${label} slot`); if (seen.has(entry.slot)) fail(`Duplicate ${label} slot ${entry.slot}`); seen.add(entry.slot); }
}
function selector(model, value, expected, modelDefinitions, allowsType) {
  object(value, 'Selector');
  if (own(value, 'path')) {
    const terminal = validatePath(modelDefinitions, model, value);
    return selector(terminal, own(value,'field') ? {field:value.field} : {header:value.header}, expected, modelDefinitions, allowsType);
  }
  const keys = Object.keys(value);
  if (keys.length !== 1 || !['field', 'header', 'constant'].includes(keys[0])) fail('Selector requires exactly one field, header or constant');
  let schema;
  if (own(value, 'field')) {
    name(value.field, 'Selector field');
    if (value.field === 'redacted') fail('Write-only data cannot be used as an index, reference or claim');
    if (!own(model.schema.properties, value.field)) fail(`Unknown binding field ${value.field}`);
    schema = model.schema.properties[value.field];
  } else if (own(value, 'header')) {
    if (!['id', 'tenant', 'owner', 'createdAt'].includes(value.header)) fail('Unsupported header selector');
    if (expected && (value.header === 'createdAt' ? expected !== 'integer' : !['id', 'string'].includes(expected))) fail('Incompatible header domain');
  } else if (expected) decodeDomain(expected, value.constant);
  if (expected && schema !== undefined && !allowsType(model, schema, expected === 'boolean' ? 'boolean' : 'string')) fail(`Field ${value.field} is incompatible with ${expected} wire values`);
}

/** Compile immutable declarations and trusted implementation references once. */
export function prepareCatalog(
  definition,
  { monoids = standardMonoids, validators = {}, calculations = {}, previous, compactIds, autoReverse, derivedIndexes } = {},
) {
  assertJson(definition);
  // Expand declarative model `stateHistory` specs into chronological state-event
  // models, history indexes, and built-in monoids/validators before lowering.
  const expandedDefinition = cloneData(definition);
  const effectiveMonoids = { ...monoids };
  const effectiveValidators = { ...validators };
  const stateMachines = Object.create(null), stateEventTargets = Object.create(null);
  if (expandedDefinition?.models && typeof expandedDefinition.models === 'object' && !Array.isArray(expandedDefinition.models)) {
    for (const [modelId, spec] of Object.entries(expandedDefinition.models)) {
      if (!spec || typeof spec !== 'object' || Array.isArray(spec) || spec.stateHistory === undefined) continue;
      const sh = spec.stateHistory;
      delete spec.stateHistory;
      if (sh === false) continue;
      let cfg;
      if (sh === true) {
        if (!spec.transitions) fail(`Model ${modelId} stateHistory: true requires transitions`);
        const states = spec.schema?.properties?.[spec.transitions.field]?.enum;
        cfg = {
          targetModel: modelId,
          states,
          initial: spec.transitions.initial,
          allow: spec.transitions.allow,
        };
      } else if (sh && typeof sh === 'object' && !Array.isArray(sh)) {
        if (sh.targetModel !== undefined && sh.targetModel !== modelId) fail('Mismatched stateHistory target');
        cfg = { ...sh, targetModel: modelId };
      } else {
        fail(`Model ${modelId} stateHistory must be a boolean or object`);
      }
      const sm = defineStateMachine(cfg);
      stateMachines[modelId] = sm;
      spec.indexes = [...(spec.indexes ?? []), ...sm.targetIndexes];
      for (const [evName, evModel] of Object.entries(sm.models)) {
        if (own(expandedDefinition.models, evName)) fail('State-history model name collision: ' + evName);
        stateEventTargets[evName] = modelId;
        expandedDefinition.models[evName] = cloneData(evModel);
      }
      for (const [mName, mImpl] of Object.entries(sm.monoids)) {
        if (!own(effectiveMonoids, mName)) effectiveMonoids[mName] = mImpl;
      }
      for (const [vName, vImpl] of Object.entries(sm.validators)) {
        if (!own(effectiveValidators, vName)) effectiveValidators[vName] = vImpl;
      }
    }
  }
  const declaredDerived = expandedDefinition?.derivedIndexes;
  if (declaredDerived !== undefined) {
    if (!Array.isArray(declaredDerived)) fail('Catalog derivedIndexes must be an array');
    delete expandedDefinition.derivedIndexes;
  }
  const { declaration, indexes } = lowerIndexes(expandedDefinition);
  keysOnly(
    declaration,
    ['name', 'version', 'contracts', 'views', 'models', 'calculations', 'dependencies', 'autoReverse', 'compactIds'],
    'Catalog',
  );
  name(declaration.name, 'Catalog name');
  name(declaration.version, 'Catalog version');
  if (declaration.autoReverse !== undefined && typeof declaration.autoReverse !== 'boolean')
    fail('autoReverse must be a boolean');
  if (declaration.compactIds !== undefined && typeof declaration.compactIds !== 'boolean')
    fail('compactIds must be a boolean');
  if (compactIds !== undefined && typeof compactIds !== 'boolean') fail('compactIds must be a boolean');
  if (autoReverse !== undefined && typeof autoReverse !== 'boolean') fail('autoReverse must be a boolean');
  if (derivedIndexes !== undefined && !Array.isArray(derivedIndexes)) fail('derivedIndexes must be an array');
  const allDerivedDefinitions = [...(declaredDerived ?? []), ...(derivedIndexes ?? [])];
  const useCompactIds = compactIds ?? declaration.compactIds ?? (previous ? previous.compactIds === true : true);
  const useAutoReverse = autoReverse ?? declaration.autoReverse ?? true;
  if (previous !== undefined && (!previous?.physicalIds || !previous?.manifest))
    fail('previous must be a prepared catalog');
  for (const key of ['calculations', 'dependencies']) if (!emptyDeferred(declaration[key])) fail(`${key} are unsupported in JS-P1`);
  const contracts = Object.create(null), views = Object.create(null), models = Object.create(null), usedMonoids = Object.create(null), usedValidators = Object.create(null), usedCalculations = Object.create(null);
  const declared = {...declaration, models:Object.fromEntries(Object.entries(object(declaration.models,'Models'))
    .map(([id, spec]) => [id,{...spec}]))};
  const ajv = new Ajv2020({ strict: true, allErrors: true, ownProperties: true, coerceTypes: false, useDefaults: false, removeAdditional: false, validateSchema: true });
  const modelValidators = new Map(), modelBases = new Map(), schemaBases = new WeakMap();
  const resolve = (base, ref) => ajv.opts.uriResolver.resolve(base, ref);
  const collectBases = (schema, inheritedBase) => {
    if (!schema || typeof schema !== 'object') return;
    const bases = schemaBases.get(schema) ?? new Set(); bases.add(inheritedBase); schemaBases.set(schema, bases);
    const base = typeof schema.$id === 'string' ? resolve(inheritedBase, schema.$id) : inheritedBase;
    for (const child of Object.values(schema)) collectBases(child, base);
  };
  // This only rules out impossible wire types. Ajv remains the value validator;
  // patterns, conditionals and arbitrary schema satisfiability are not inferred.
  const possibleType = (schema, expected, inheritedBase, active = new Set()) => {
    if (typeof schema === 'boolean') return schema;
    if (active.has(schema)) return true;
    active.add(schema);
    const base = typeof schema.$id === 'string' ? resolve(inheritedBase ?? '', schema.$id) : inheritedBase;
    let possible = schema.type === undefined || (Array.isArray(schema.type) ? schema.type : [schema.type]).includes(expected);
    if (possible && schema.$ref !== undefined && base !== undefined) {
      const target = ajv.getSchema(resolve(base, schema.$ref))?.schema;
      if (target !== undefined) {
        const bases = schemaBases.get(target);
        possible = possibleType(target, expected, bases?.size === 1 ? [...bases][0] : undefined, active);
      }
    }
    if (possible && schema.allOf) possible = schema.allOf.every(child => possibleType(child, expected, base, active));
    for (const keyword of ['anyOf', 'oneOf']) if (possible && schema[keyword]) possible = schema[keyword].some(child => possibleType(child, expected, base, active));
    active.delete(schema);
    return possible;
  };
  const allowsType = (model, schema, expected) => possibleType(schema, expected, modelBases.get(model));
  for (const [id, spec] of Object.entries(object(declaration.models, 'Models'))) {
    object(spec.schema, 'Model schema');
    if (spec.schema.type !== 'object' || spec.schema.additionalProperties !== false) fail('Model schema requires object root and additionalProperties:false');
    object(spec.schema.properties, 'Schema properties');
    // Append-only tagged request types compile to ordinary JSON Schema.
    if (spec.variants !== undefined) {
      keysOnly(spec.variants, ['field', 'payload', 'cases'], 'Variants');
      const { field, payload, cases } = spec.variants;
      const tags = Object.keys(object(cases, 'Variant schemas')).sort();
      if (
        !tags.length ||
        tags.includes('') ||
        field === payload ||
        typeof field !== 'string' ||
        typeof payload !== 'string' ||
        !spec.schema.required?.includes(field) ||
        !own(spec.schema.properties, field) ||
        !own(spec.schema.properties, payload) ||
        canonical(spec.schema.properties[field]) !== canonical({ type: 'string' })
      )
        fail('Invalid tagged request declaration');
      spec.schema = {
        ...spec.schema,
        properties: { ...spec.schema.properties, [field]: { enum: tags } },
        allOf: [
          ...(spec.schema.allOf ?? []),
          ...tags.map(tag => ({
            if: { properties: { [field]: { const: tag } }, required: [field] },
            then: { properties: { [payload]: cases[tag] } },
          })),
        ],
      };
    }
    const rejectAsync = value => { if (!value || typeof value !== 'object') return; if (value.$async !== undefined) fail('$async schemas are unsupported'); for (const child of Object.values(value)) rejectAsync(child); };
    rejectAsync(spec.schema);
    const key = `https://kv-base.invalid/catalog/models/${encodeURIComponent(id)}`;
    ajv.addSchema(spec.schema, key);
    // A declared root $id is Ajv's base, including when it is relative; the
    // internal registration key is only the base for an anonymous root.
    collectBases(spec.schema, typeof spec.schema.$id === 'string' ? '' : key);
    modelBases.set(spec, typeof spec.schema.$id === 'string' ? resolve('', spec.schema.$id) : key);
    modelValidators.set(spec, key);
  }
  // Register all schemas before compiling so declared references and path terminals
  // are independent of the order in which models appear in the catalog.
  for (const [spec, key] of modelValidators) modelValidators.set(spec, ajv.getSchema(key));
  for (const [id, spec] of Object.entries(object(declaration.contracts, 'Contracts'))) {
    keysOnly(spec, ['version','partition','order','inputs','aggregates','validators','calculations','dependencies'], 'Contract');
    for (const key of ['calculations', 'dependencies']) if (!emptyDeferred(spec[key])) fail(`${key} are unsupported in JS-P1`);
    name(spec.version, 'Contract version');
    if (!Array.isArray(spec.partition)) fail('Contract partition must be an array');
    spec.partition.forEach(domain); if (Array.isArray(spec.order)) { if (!spec.order.length) fail('Order requires domains'); spec.order.forEach(domain); } else domain(spec.order); object(spec.inputs, 'Contract inputs'); Object.values(spec.inputs).forEach(domain);
    const aggregates = Object.create(null);
    for (const [slot, aggregate] of Object.entries(object(spec.aggregates, 'Aggregates'))) {
      keysOnly(aggregate, ['monoid','input'], 'Aggregate');
      const implementation = own(effectiveMonoids, aggregate.monoid) ? { ...effectiveMonoids[aggregate.monoid] } : undefined;
      if (!implementation || typeof implementation.identity !== 'function' || typeof implementation.lift !== 'function' || typeof implementation.combine !== 'function') fail(`Unknown monoid ${aggregate.monoid}`);
      name(implementation.version, 'Monoid version');
      if (!own(spec.inputs, aggregate.input) || implementation.inputDomain !== spec.inputs[aggregate.input]) fail(`Incompatible monoid input ${slot}`);
      aggregates[slot] = { ...aggregate, implementation };
      usedMonoids[aggregate.monoid] = { version: implementation.version, inputDomain: implementation.inputDomain };
    }
    const compiledValidators = (spec.validators ?? []).map(rule => {
      keysOnly(rule, ['scope','use'], 'Validator');
      if (!['root', 'allPrefixes'].includes(rule.scope)) fail('Unsupported validator scope');
      const implementation = own(effectiveValidators, rule.use) ? { ...effectiveValidators[rule.use] } : undefined;
      if (!implementation || typeof implementation.validate !== 'function') fail(`Unknown validator ${rule.use}`);
      name(implementation.version, 'Validator version'); usedValidators[rule.use] = { version: implementation.version };
      return { ...rule, implementation };
    });
    contracts[id] = { ...spec, aggregates, validators: compiledValidators };
  }
  for (const [id, spec] of Object.entries(object(declaration.views, 'Views'))) {
    keysOnly(spec, ['contract','calculations','dependencies'], 'View');
    for (const key of ['calculations', 'dependencies']) if (!emptyDeferred(spec[key])) fail(`${key} are unsupported in JS-P1`);
    if (!own(contracts, spec.contract)) fail(`Unknown contract ${spec.contract}`);
    views[id] = { ...spec, contract: contracts[spec.contract], contractId: spec.contract };
  }
  for (const [id, spec] of Object.entries(object(declaration.models, 'Models'))) {
    keysOnly(spec, ['schema','references','uniqueness','memberships','managed','calculations','dependencies','access','indexes','transitions','http','variants','autoReverse'], 'Model');
    if (spec.autoReverse !== undefined && typeof spec.autoReverse !== 'boolean') fail('Model autoReverse must be a boolean');
    if (!emptyDeferred(spec.dependencies)) fail('dependencies are unsupported in JS-P3b.1');
    if (spec.managed !== undefined && typeof spec.managed !== 'boolean') fail('Model managed must be a boolean');
    if (own(spec, 'access') && spec.access !== true) fail('Use access: true to enable authorized operations');
    const managed = spec.managed ?? false;
    if (spec.http !== undefined && (!spec.access || managed || !['read','write'].includes(spec.http)))
      fail('HTTP exposure requires an accessible authored model');
    if (spec.transitions !== undefined) {
      const rule = spec.transitions;
      keysOnly(rule, ['field','initial','allow'], 'State transitions');
      name(rule.field, 'State field');
      const states = spec.schema.properties[rule.field]?.enum;
      if (managed || rule.field === 'redacted' || !spec.schema.required?.includes(rule.field)
        || !Array.isArray(states) || states.some(state => typeof state !== 'string'))
        fail('Transitions require a required string enum');
      const subset = list => Array.isArray(list) && new Set(list).size===list.length && list.every(value => states.includes(value));
      if (!subset(rule.initial) || !rule.initial.length) fail('Invalid initial states');
      for (const [from, to] of Object.entries(object(rule.allow, 'Allowed transitions')))
        if (!states.includes(from) || !subset(to)) fail('Unknown transition state');
    }
    const calculationDeclarations = spec.calculations ?? [];
    if (spec.calculations === null) fail('Model calculations must be an array');
    slots(calculationDeclarations, 'calculation');
    if (managed && calculationDeclarations.length) fail('Managed models cannot declare calculations');
    const compiledCalculations = calculationDeclarations.map(rule => {
      keysOnly(rule, ['slot','use'], 'Calculation');
      name(rule.use, 'Calculation use');
      const registered = own(calculations, rule.use) ? calculations[rule.use] : undefined;
      if (!registered || typeof registered.resolve !== 'function' || typeof registered.evaluate !== 'function' || Object.getPrototypeOf(registered.evaluate) === asyncFunctionPrototype) fail(`Unknown or invalid calculation ${rule.use}`);
      name(registered.version, 'Calculation version');
      const implementation = { version: registered.version, resolve: registered.resolve, evaluate: registered.evaluate };
      usedCalculations[rule.use] = { version: implementation.version, producerFormat: 2 };
      return { ...rule, implementation };
    });
    const validate = modelValidators.get(spec);
    if (validate.$async) fail('$async schemas are unsupported');
    const references = spec.references ?? [], uniqueness = spec.uniqueness ?? [], memberships = spec.memberships ?? [];
    slots(references, 'reference'); slots(uniqueness, 'uniqueness'); slots(memberships, 'membership');
    for (const reference of references) {
      keysOnly(reference, ['slot','field','targets','many','onDelete','reverseSlot'], 'Reference');
      selector(spec, { field: reference.field });
      if (!Array.isArray(reference.targets) || !reference.targets.length || reference.targets.some(target => !own(declaration.models, target))) fail('Unknown reference target');
      if (typeof reference.many !== 'boolean' || reference.onDelete !== 'reject') fail('Unsupported reference behavior');
      const fieldSchema = spec.schema.properties[reference.field];
      if (!allowsType(spec, fieldSchema, reference.many ? 'array' : 'string')) fail('Incompatible reference field schema');
    }
    for (const unique of uniqueness) { keysOnly(unique, ['slot','fields'], 'Uniqueness'); if (!Array.isArray(unique.fields) || !unique.fields.length) fail('Uniqueness requires fields'); unique.fields.forEach(value => selector(spec, value)); }
    for (const membership of memberships) {
      keysOnly(membership, ['slot','view','partition','order','inputs','onMissing','when','window'], 'Membership');
      const view = views[membership.view]; if (!view) fail(`Unknown view ${membership.view}`);
      const contract = view.contract;
      if (membership.when !== undefined) {
        const {when} = membership;
        keysOnly(when, ['field','in'], 'Membership condition');
        selector(spec,{field:when.field});
        const values = spec.schema.properties[when.field]?.enum;
        if (managed || !Array.isArray(when.in) || !when.in.length || new Set(when.in).size!==when.in.length ||
            when.in.some(v => typeof v !== 'string' || (values && !values.includes(v))))
          fail('Invalid membership condition');
      }
      if (membership.window !== undefined) {
        const rule = membership.window;
        keysOnly(rule, ['aggregate','max','duration','optional'], 'Admission window');
        if (managed || membership.when || membership.onMissing !== 'reject' ||
            contract.order.length !== 1 || contract.order[0] !== 'integer' ||
            contract.aggregates[rule.aggregate]?.monoid !== 'sum' || monoids.sum !== standardMonoids.sum ||
            (rule.optional !== undefined && typeof rule.optional !== 'boolean'))
          fail('Admission windows require a complete time ordering and sum');
        for (const value of [rule.duration,rule.max]) {
          if (!value || value.path || (!own(value,'field') && !own(value,'constant'))) fail('Expected a direct limit value');
          selector(spec, value, 'integer', declaration.models, allowsType);
          if (own(value,'constant') && BigInt(value.constant) < (value === rule.duration ? 1n : 0n))
            fail('Invalid admission window bounds');
        }
      }
      if (!Array.isArray(membership.partition) || membership.partition.length !== contract.partition.length) fail('Wrong partition arity');
      membership.partition.forEach((value, index) => selector(spec, value, contract.partition[index], declaration.models, allowsType));
      if (Array.isArray(contract.order)) {
        if (!Array.isArray(membership.order) || membership.order.length !== contract.order.length) fail('Wrong order arity');
        membership.order.forEach((value, index) => selector(spec, value, contract.order[index], declaration.models, allowsType));
      } else selector(spec, membership.order, contract.order, declaration.models, allowsType);
      object(membership.inputs, 'Membership inputs');
      if (Object.keys(membership.inputs).length !== Object.keys(contract.inputs).length || Object.keys(membership.inputs).some(key => !own(contract.inputs, key))) fail('Membership input mismatch');
      for (const [key, expected] of Object.entries(contract.inputs)) selector(spec, membership.inputs[key], expected, declaration.models, allowsType);
      // Equal-run `mode`/`stringMode` monoids are exact ONLY when equal values
      // are contiguous in the index ordering (i.e. input matches order[0]).
      for (const [aggName, aggSpec] of Object.entries(contract.aggregates)) {
        if (
          (aggSpec.monoid === 'mode' && effectiveMonoids.mode === standardMonoids.mode) ||
          (aggSpec.monoid === 'stringMode' && effectiveMonoids.stringMode === standardMonoids.stringMode)
        ) {
          const order0 = Array.isArray(membership.order) ? membership.order[0] : membership.order;
          const inputSel = membership.inputs[aggSpec.input];
          if (canonical(order0) !== canonical(inputSel)) {
            fail(
              `Exact ${aggSpec.monoid} aggregate "${aggName}" on ${id}.${membership.slot} requires ordering by its input (order[0] must equal inputs.${aggSpec.input})`,
            );
          }
        }
      }
      if (membership.window && [...membership.partition, ...membership.order, ...Object.values(membership.inputs)].some(s=>s.path))
        fail('Charges must use local immutable inputs');
      if (!['reject', 'skip'].includes(membership.onMissing)) fail('Membership requires onMissing policy');
    }
    // Compile structural owner reads once. A role on the referenced parent or
    // a body field never proves ownership of the source. Ambiguous roles close
    // this query only, preserving the index for ordinary business summaries.
    const ownerPlans = Object.create(null);
    if (spec.access) for (const { view, partition, slot } of memberships) {
      if (!indexes[view] || ownerPlans[view] === null) continue;
      const positions = partition.flatMap((selector, i) => !selector.path && selector.header === 'owner' ? [i] : []);
      if (positions.length !== 1 || views[view].contract.partition[positions[0]] !== 'id') continue;
      const plan = ownerPlans[view] ??= { view, ownerPartition: positions[0], slots: Object.create(null) };
      if (plan.ownerPartition !== positions[0]) ownerPlans[view] = null;
      else plan.slots[slot] = true;
    }
    const pathSelectors = new Map();
    for (const binding of memberships) {
      for (const selector of [...binding.partition, ...[binding.order].flat(), ...Object.values(binding.inputs)])
        if (selector.path) pathSelectors.set(canonical(selector), selector);
    }
    models[id] = { ...spec, windows:memberships.filter(m => m.window), ownerPlans, paths:[...pathSelectors.values()], access: spec.access ?? null, managed, calculations: compiledCalculations, references, uniqueness, memberships, validate };
  }
  const viewBindings = new Map();
  for (const model of Object.values(models)) for (const binding of model.memberships) {
    if (!viewBindings.has(binding.view)) viewBindings.set(binding.view, []);
    viewBindings.get(binding.view).push(binding);
  }
  for (const model of Object.values(models)) for (const binding of model.windows)
    if (viewBindings.get(binding.view)?.length!==1) fail('Admission windows require a dedicated charge index');
  // Validate packed ordering groups: all orderings in a packed class must share
  // identical participants, partition projections, conditions and missing policy.
  const packGroups = Object.create(null);
  for (const index of Object.values(indexes)) {
    if (index.packKey === undefined) continue;
    (packGroups[index.packKey] ??= []).push(index.view);
  }
  for (const [packKey, packViews] of Object.entries(packGroups)) {
    packViews.sort();
    for (const [modelId, model] of Object.entries(models)) {
      const groupBindings = model.memberships.filter(b => packViews.includes(b.view));
      if (!groupBindings.length) continue;
      if (groupBindings.length !== packViews.length || new Set(groupBindings.map(b => b.view)).size !== packViews.length)
        fail(`Model ${modelId} must contribute exactly once to every ordering in packed group ${packKey}`);
      const first = groupBindings[0];
      const baseSig = canonical([first.partition, first.when ?? null, first.onMissing]);
      for (const b of groupBindings.slice(1)) {
        if (canonical([b.partition, b.when ?? null, b.onMissing]) !== baseSig)
          fail(`Packed ordering group ${packKey} requires identical partition, when and onMissing across orderings`);
      }
    }
    for (const view of packViews) indexes[view].packViews = packViews;
  }
  // Validate explicit origin indexes: when an index explicitly declares
  // `origin: true` on a model whose own ID is partitioned (different from a
  // self-partitioned model), every external participant model contributing a
  // direct field to the id partition role must declare a reference to the
  // declaring model so orphan child rows cannot exist without their origin.
  for (const index of Object.values(indexes)) {
    if (index.explicitOrigin !== true) continue;
    const declaringModel = index.signature[0];
    const contract = views[index.view].contract;
    const idPositions = index.partitionFields
      .map((f, i) => (contract.partition[i] === 'id' ? i : -1))
      .filter(i => i >= 0);
    for (const [modelId, model] of Object.entries(models)) {
      if (modelId === declaringModel) continue;
      for (const binding of model.memberships) {
        if (binding.view !== index.view) continue;
        const hasOriginRef = idPositions.some(pos => {
          const sel = binding.partition[pos];
          if (!sel || sel.path || !sel.field) return false;
          return model.references.some(
            ref => ref.field === sel.field && ref.targets.includes(declaringModel),
          );
        });
        if (!hasOriginRef) {
          fail(
            `Origin index ${index.view} requires participant ${modelId} to declare a reference targeting ${declaringModel}`,
          );
        }
      }
    }
  }
  // Only a complete, dedicated scalar dimension proves exactly the incoming
  // relation. Shared/opening rows, path aliases and skipped projections cannot.
  // With reverseSlot:'auto' or autoReverse:true, the compiler derives coverage automatically.
  const reverseViews = Object.create(null),
    incomingModels = new Set(),
    referentialCoverage = Object.create(null);
  const eligibleReverse = (binding, ref) =>
    !ref.many &&
    !!binding &&
    !binding.when &&
    binding.onMissing === 'reject' &&
    !!indexes[binding.view] &&
    !indexes[binding.view].packKey &&
    binding.partition.length === 1 &&
    binding.partition[0].field === ref.field &&
    !binding.partition[0].path &&
    views[binding.view].contract.partition[0] === 'id' &&
    viewBindings.get(binding.view)?.length === 1;
  for (const [modelId, model] of Object.entries(models)) {
    const modelAuto = model.autoReverse ?? useAutoReverse;
    const coverage = Object.create(null);
    for (const ref of model.references) {
      const eligible = model.memberships
        .filter(binding => eligibleReverse(binding, ref))
        .map(binding => binding.slot)
        .sort();
      let resolved;
      if (ref.reverseSlot === 'auto') {
        if (!eligible.length)
          fail(`Auto reverseSlot on ${modelId}.${ref.slot} requires a dedicated, complete scalar reference partition`);
        resolved = eligible[0];
      } else if (ref.reverseSlot !== undefined) {
        const binding = model.memberships.find(m => m.slot === ref.reverseSlot);
        if (!eligibleReverse(binding, ref))
          fail('Reverse slot requires a dedicated, complete scalar reference partition');
        resolved = ref.reverseSlot;
      } else if (modelAuto && eligible.length) {
        resolved = eligible[0];
      }
      if (resolved !== undefined) {
        ref.resolvedReverseSlot = resolved;
        const view = model.memberships.find(m => m.slot === resolved).view;
        for (const target of ref.targets) (reverseViews[target] ??= []).push(view);
        coverage[ref.slot] = { mode: 'indexed', slot: resolved, view, autoEligible: true, eligibleSlots: eligible };
      } else {
        for (const target of ref.targets) incomingModels.add(target);
        coverage[ref.slot] = {
          mode: 'incoming',
          slot: null,
          view: null,
          autoEligible: eligible.length > 0,
          eligibleSlots: eligible,
        };
      }
    }
    referentialCoverage[modelId] = coverage;
  }
  // A tenant-wide summary on an accessible resource inherits that resource's
  // read permission. Never infer disclosure from private or indirect inputs.
  for (const index of Object.values(indexes)) {
    if (index.publication || index.partitionFields.length || !models[index.signature[0]].access) continue;
    const contributors=Object.values(models).filter(m=>m.memberships.some(b=>b.view===index.view));
    if (contributors.length && contributors.every(m=>m.access && !m.paths.length)) {
      index.publication={tenantResource:true,aggregates:Object.keys(index.aggregates)};
    }
  }
  // Validate and fingerprint derived index definitions so any change to derived
  // projections, subscriptions, consistency, shards, aggregates or versions
  // updates catalog.manifest and catalog.identity. Also validate acyclicity,
  // consistency hierarchy (a transactional derived index cannot subscribe to an
  // eventual parent), and unknown sources at catalog preparation time.
  const derivedDescriptors = [];
  const derivedIds = new Set();
  const derivedById = new Map();
  for (const def of allDerivedDefinitions) {
    const descriptor = derivedManifestDescriptor(def);
    if (derivedIds.has(descriptor.id)) fail(`Duplicate derived index ${descriptor.id}`);
    derivedIds.add(descriptor.id);
    derivedById.set(descriptor.id, descriptor);
    if (descriptor.aggregates && typeof descriptor.aggregates === 'object') {
      for (const agg of Object.values(descriptor.aggregates)) {
        const impl = own(effectiveMonoids, agg?.monoid) ? effectiveMonoids[agg.monoid] : undefined;
        if (!impl || typeof impl.identity !== 'function' || typeof impl.lift !== 'function' || typeof impl.combine !== 'function')
          fail(`Unknown derived monoid ${agg?.monoid}`);
        name(impl.version, 'Monoid version');
        usedMonoids[agg.monoid] = { version: impl.version, inputDomain: impl.inputDomain };
      }
    }
    for (const rule of descriptor.validators ?? []) {
      const impl = own(effectiveValidators, rule?.use) ? effectiveValidators[rule.use] : undefined;
      if (!impl || typeof impl.validate !== 'function') fail(`Unknown derived validator ${rule?.use}`);
      name(impl.version, 'Validator version');
      usedValidators[rule.use] = { version: impl.version };
    }
    derivedDescriptors.push(descriptor);
  }
  if (derivedDescriptors.length) {
    const inDeg = new Map();
    const children = new Map();
    for (const d of derivedDescriptors) inDeg.set(d.id, 0);
    for (const d of derivedDescriptors) {
      if (d.source.kind === 'derived') {
        const parent = derivedById.get(d.source.derivedId);
        if (!parent) fail(`Unknown upstream derived index ${d.source.derivedId}`, 'INVALID_DERIVED');
        if (d.consistency === 'transactional' && !d.shared && parent.shared)
          fail('A strict subscriber of a shared projection must declare shared scope', 'INVALID_DERIVED');
        if (d.consistency === 'transactional' && parent.consistency !== 'transactional') {
          fail(
            `Transactional derived index ${d.id} cannot subscribe to eventual derived index ${parent.id}`,
            'INVALID_DERIVED',
          );
        }
        inDeg.set(d.id, inDeg.get(d.id) + 1);
        if (!children.has(parent.id)) children.set(parent.id, []);
        children.get(parent.id).push(d.id);
      }
    }
    const q = [...inDeg.entries()].filter(([, deg]) => deg === 0).map(([id]) => id);
    let visited = 0;
    while (q.length) {
      const cur = q.shift();
      visited++;
      for (const nxt of children.get(cur) ?? []) {
        const nextDeg = inDeg.get(nxt) - 1;
        inDeg.set(nxt, nextDeg);
        if (nextDeg === 0) q.push(nxt);
      }
    }
    if (visited !== derivedDescriptors.length) fail('Cyclic derived index dependency detected', 'INVALID_DERIVED');
  }
  const hasReferencePaths = Object.values(models).some(model => model.paths.length);
  const physicalIds = assignPhysicalIds(declared, indexes, previous);
  const manifest = catalogManifest(
    declared,
    indexes,
    { monoids: usedMonoids, validators: usedValidators, calculations: usedCalculations },
    { compactIds: useCompactIds, physicalIds, derivedDescriptors },
  );
  const identity = fingerprint(manifest);
  for (const [id,view] of Object.entries(views)) view.identity = indexes[id].identity;
  for (const index of Object.values(indexes)) {
    index.contract = views[index.view].contract;
    const minima = Object.entries(index.contract.aggregates).filter(
      ([,agg]) => agg.monoid === 'min' && index.contract.inputs[agg.input] === 'integer');
    index.timed = minima.length > 0;
    const owners = new Set();
    for (const binding of viewBindings.get(index.view) ?? [])
      binding.partition.forEach((s,i) => { if (!s.path && s.header === 'owner') owners.add(i); });
    if (owners.size === 1) index.rootOwner = owners.values().next().value;
    // A prefix count is valid only if every contributor supplies the same
    // exact integer for the minimum and the first ordering component.
    index.orderedMinima = minima.filter(([,agg]) => index.contract.order[0] === 'integer' &&
      viewBindings.get(index.view)?.every(b=>canonical(b.order[0])===canonical(b.inputs[agg.input])))
      .map(([name])=>name);
  }
  return freezeDeep({
    identity,
    manifest,
    storageId: manifest.storageId,
    representationVersion,
    compactIds: useCompactIds,
    autoReverse: useAutoReverse,
    physicalIds,
    packGroups,
    referentialCoverage,
    sharedProjections: sharedProjections(derivedDescriptors, usedMonoids, usedValidators),
    derivedDefinitions: allDerivedDefinitions,
    derivedDescriptors,
    derivedMonoids: effectiveMonoids,
    derivedValidators: effectiveValidators,
    stateMachines, stateEventTargets,
    definition: cloneData(definition),
    compiled: declaration,
    contracts,
    views,
    models,
    indexes,
    hasReferencePaths,
    reverseViews,
    incomingModels: [...incomingModels],
  });
}

export function validateRecord(prepared, record) {
  assertJson(record); object(record, 'Record');
  const headers = ['id', 'tenant', 'owner', 'model', 'createdAt', 'data'];
  if (Object.keys(record).length !== headers.length || headers.some(key => !own(record, key))) fail('Invalid record headers', 'INVALID_RECORD');
  for (const key of ['id', 'tenant', 'owner', 'model']) decodeDomain('id', record[key]);
  decodeDomain('integer', record.createdAt);
  const model = own(prepared.models, record.model) && prepared.models[record.model]; if (!model) fail('Unknown model', 'INVALID_RECORD');
  if (!model.validate(record.data)) fail(`Invalid record data: ${JSON.stringify(model.validate.errors)}`, 'INVALID_RECORD');
  return cloneData(record);
}

export function projectRecord(prepared, input, sources = new Map()) {
  const record = validateRecord(prepared, input), result = [];
  for (const membership of prepared.models[record.model].memberships) {
    if (membership.when && !membership.when.in.includes(record.data[membership.when.field])) continue;
    const contract = prepared.views[membership.view].contract;
    let missing = false;
    const read = (selector, expected) => { const selected = selectPath(prepared, record, selector, sources); if (!selected.present) { missing = true; return undefined; } return decodeDomain(expected, selected.value); };
    const partition = membership.partition.map((selector, index) => read(selector, contract.partition[index]));
    const order = Array.isArray(contract.order) ? membership.order.map((value, index) => read(value, contract.order[index])) : read(membership.order, contract.order), inputs = Object.create(null);
    for (const [key, expected] of Object.entries(contract.inputs)) inputs[key] = read(membership.inputs[key], expected);
    if (missing) { if (membership.onMissing === 'skip') continue; fail(`Missing projection value in ${membership.slot}`, 'MISSING_PROJECTION'); }
    const contributions = Object.create(null);
    for (const [key, aggregate] of Object.entries(contract.aggregates)) contributions[key] = aggregate.implementation.lift(inputs[aggregate.input]);
    result.push({ tenant: record.tenant, sourceId: record.id, view: membership.view, slot: membership.slot, partition, order, inputs, contributions });
  }
  return result;
}
