import { validatePath, selectPath } from './reference-path.mjs';
import Ajv2020 from 'ajv/dist/2020.js';
import { cloneData, freezeDeep, fingerprint, decodeDomain, assertJson, selectValue } from './values.mjs';
import { standardMonoids } from './monoids.mjs';
import { lowerIndexes } from './index-declaration.mjs';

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
export function prepareCatalog(definition, { monoids = standardMonoids, validators = {}, calculations = {} } = {}) {
  assertJson(definition);
  const { declaration, indexes } = lowerIndexes(definition);
  keysOnly(declaration, ['name','version','contracts','views','models','calculations','dependencies'], 'Catalog'); name(declaration.name, 'Catalog name'); name(declaration.version, 'Catalog version');
  for (const key of ['calculations', 'dependencies']) if (!emptyDeferred(declaration[key])) fail(`${key} are unsupported in JS-P1`);
  const contracts = Object.create(null), views = Object.create(null), models = Object.create(null), usedMonoids = Object.create(null), usedValidators = Object.create(null), usedCalculations = Object.create(null);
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
      const implementation = own(monoids, aggregate.monoid) ? { ...monoids[aggregate.monoid] } : undefined;
      if (!implementation || typeof implementation.identity !== 'function' || typeof implementation.lift !== 'function' || typeof implementation.combine !== 'function') fail(`Unknown monoid ${aggregate.monoid}`);
      name(implementation.version, 'Monoid version');
      if (!own(spec.inputs, aggregate.input) || implementation.inputDomain !== spec.inputs[aggregate.input]) fail(`Incompatible monoid input ${slot}`);
      aggregates[slot] = { ...aggregate, implementation };
      usedMonoids[aggregate.monoid] = { version: implementation.version, inputDomain: implementation.inputDomain };
    }
    const compiledValidators = (spec.validators ?? []).map(rule => {
      keysOnly(rule, ['scope','use'], 'Validator');
      if (!['root', 'allPrefixes'].includes(rule.scope)) fail('Unsupported validator scope');
      const implementation = own(validators, rule.use) ? { ...validators[rule.use] } : undefined;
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
    keysOnly(spec, ['schema','references','uniqueness','memberships','managed','calculations','dependencies','access','indexes'], 'Model');
    if (!emptyDeferred(spec.dependencies)) fail('dependencies are unsupported in JS-P3b.1');
    if (spec.managed !== undefined && typeof spec.managed !== 'boolean') fail('Model managed must be a boolean');
    const managed = spec.managed ?? false;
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
      usedCalculations[rule.use] = { version: implementation.version };
      return { ...rule, implementation };
    });
    const validate = modelValidators.get(spec);
    if (validate.$async) fail('$async schemas are unsupported');
    const references = spec.references ?? [], uniqueness = spec.uniqueness ?? [], memberships = spec.memberships ?? [];
    slots(references, 'reference'); slots(uniqueness, 'uniqueness'); slots(memberships, 'membership');
    for (const reference of references) {
      keysOnly(reference, ['slot','field','targets','many','onDelete','permission','reverseSlot'], 'Reference');
      if (reference.permission !== undefined && !['read','use'].includes(reference.permission)) fail('Invalid reference permission');
      selector(spec, { field: reference.field });
      if (!Array.isArray(reference.targets) || !reference.targets.length || reference.targets.some(target => !own(declaration.models, target))) fail('Unknown reference target');
      if (typeof reference.many !== 'boolean' || reference.onDelete !== 'reject') fail('Unsupported reference behavior');
      const fieldSchema = spec.schema.properties[reference.field];
      if (!allowsType(spec, fieldSchema, reference.many ? 'array' : 'string')) fail('Incompatible reference field schema');
    }
    for (const unique of uniqueness) { keysOnly(unique, ['slot','fields'], 'Uniqueness'); if (!Array.isArray(unique.fields) || !unique.fields.length) fail('Uniqueness requires fields'); unique.fields.forEach(value => selector(spec, value)); }
    for (const membership of memberships) {
      keysOnly(membership, ['slot','view','partition','order','inputs','onMissing'], 'Membership');
      const view = views[membership.view]; if (!view) fail(`Unknown view ${membership.view}`);
      const contract = view.contract;
      if (!Array.isArray(membership.partition) || membership.partition.length !== contract.partition.length) fail('Wrong partition arity');
      membership.partition.forEach((value, index) => selector(spec, value, contract.partition[index], declaration.models, allowsType));
      if (Array.isArray(contract.order)) {
        if (!Array.isArray(membership.order) || membership.order.length !== contract.order.length) fail('Wrong order arity');
        membership.order.forEach((value, index) => selector(spec, value, contract.order[index], declaration.models, allowsType));
      } else selector(spec, membership.order, contract.order, declaration.models, allowsType);
      object(membership.inputs, 'Membership inputs');
      if (Object.keys(membership.inputs).length !== Object.keys(contract.inputs).length || Object.keys(membership.inputs).some(key => !own(contract.inputs, key))) fail('Membership input mismatch');
      for (const [key, expected] of Object.entries(contract.inputs)) selector(spec, membership.inputs[key], expected, declaration.models, allowsType);
      if (!['reject', 'skip'].includes(membership.onMissing)) fail('Membership requires onMissing policy');
    }
    models[id] = { ...spec, access: own(spec, 'access') ? spec.access : null, managed, calculations: compiledCalculations, references, uniqueness, memberships, validate };
  }
  // Access views are explicit resource candidates, never inferred from field names.
  // Validate after all bindings so another model cannot silently share a stream.
  const viewBindings = new Map();
  for (const [modelId, model] of Object.entries(models)) for (const membership of model.memberships) {
    const entries = viewBindings.get(membership.view) ?? [];
    entries.push({ modelId, membership }); viewBindings.set(membership.view, entries);
  }
  // Only a complete, dedicated scalar dimension proves exactly the incoming
  // relation. Shared/opening rows, path aliases and skipped projections cannot.
  const reverseViews = Object.create(null), incomingModels = new Set();
  for (const model of Object.values(models)) for (const ref of model.references) {
    if (ref.reverseSlot === undefined) {
      for (const target of ref.targets) incomingModels.add(target);
      continue;
    }
    const binding = model.memberships.find(m => m.slot === ref.reverseSlot);
    if (ref.many || !binding || binding.onMissing !== 'reject' || !indexes[binding.view]
      || binding.partition.length !== 1 || binding.partition[0].field !== ref.field || binding.partition[0].path
      || views[binding.view].contract.partition[0] !== 'id' || viewBindings.get(binding.view).length !== 1)
      fail('Reverse slot requires a dedicated, complete scalar reference partition');
    for (const target of ref.targets) (reverseViews[target] ??= []).push(binding.view);
  }
  for (const [modelId, model] of Object.entries(models)) {
    if (model.access === null && !own(declaration.models[modelId], 'access')) continue;
    const accessObject = (value, allowed, label) => {
      if (!value || Array.isArray(value) || typeof value !== 'object') fail(`Invalid ${label}`);
      keysOnly(value, allowed, label);
    };
    accessObject(model.access, ['orders'], 'Access');
    accessObject(model.access.orders, Object.keys(model.access.orders ?? {}), 'Access orders');
    const used = new Set();
    for (const [orderName, order] of Object.entries(model.access.orders)) {
      name(orderName, 'Access order name');
      accessObject(order, ['view', 'slot', 'ownerPartition'], 'Access order');
      name(order.view, 'Access order view'); name(order.slot, 'Access order slot');
      const membership = model.memberships.find(entry => entry.slot === order.slot);
      if (!membership || membership.view !== order.view) fail('Access order requires a matching model membership');
      const contract = views[order.view].contract;
      if (!Number.isSafeInteger(order.ownerPartition) || order.ownerPartition < 0
        || order.ownerPartition >= contract.partition.length || contract.partition[order.ownerPartition] !== 'id') fail('Invalid access owner partition');
      const ownerPositions = membership.partition.flatMap((selector, index) => !selector.path && selector.header === 'owner' ? [index] : []);
      if (ownerPositions.length !== 1 || ownerPositions[0] !== order.ownerPartition) fail('Access partition must bind exactly one trusted source owner');
      const bindings = viewBindings.get(order.view);
      if (bindings.length !== 1 || bindings[0].modelId !== modelId || bindings[0].membership !== membership) fail('Access view must be dedicated to one model membership');
      if (used.has(order.view)) fail('Duplicate access order alias');
      used.add(order.view);
    }
  }
  const representationVersion = 2;
  const hasReferencePaths = Object.values(models).some(model => model.memberships.some(membership =>
    [...membership.partition, ...(Array.isArray(membership.order) ? membership.order : [membership.order]), ...Object.values(membership.inputs)].some(value => value.path)));
  const identity = fingerprint({ representationVersion, declaration, monoids: usedMonoids, validators: usedValidators, ...(Object.keys(usedCalculations).length ? { calculations: usedCalculations } : {}) });
  for (const [id, view] of Object.entries(views)) view.identity = fingerprint({ catalog: identity, view: id });
  for (const index of Object.values(indexes)) index.contract = views[index.view].contract;
  return freezeDeep({ identity, representationVersion, definition: declaration, contracts, views, models, indexes, hasReferencePaths, reverseViews, incomingModels:[...incomingModels] });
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
