import { assertJson, cloneData, fail } from './values.mjs';

const invalid = message => fail('INVALID_CATALOG', message);
const domains = new Set(['id', 'string', 'integer', 'boolean']);
export function indexId(signature) {
  if (!Array.isArray(signature) || signature.length !== 3 || typeof signature[0] !== 'string' || !signature[0].length
    || signature.slice(1).some(fields => !Array.isArray(fields) || fields.some(field => typeof field !== 'string' || !field.length))) invalid('Invalid structural index signature');
  // A validated signature only contains strings and arrays. Its JSON
  // encoding is already unambiguous and is repeated in every tree key.
  assertJson(signature);
  return `@index/${JSON.stringify(signature)}`;
}
export function resolveIndex(catalog, signature) {
  const id = indexId(signature), index = catalog.indexes?.[id];
  if (!index) fail('INVALID_SCOPE', 'Unknown structural index');
  return index;
}
export function normalizeScope(catalog, scope) {
  if (scope?.index !== undefined) {
    if (scope.view !== undefined) fail('INVALID_SCOPE', 'Specify one index identity');
    const { index, ...rest } = scope;
    return { ...rest, view: resolveIndex(catalog, index).view };
  }
  return scope;
}

// Expand the common dimensions before validating or hashing. An equivalent
// explicit list of structural indexes has exactly the same catalog identity.
function expandGroups(entries, binding) {
  if (!Array.isArray(entries)) invalid('Expected an array of index declarations or bindings');
  return entries.flatMap(group => {
    if (group?.orderings === undefined) return [group];
    const allowed = binding ? ['declaringModel','partitionFields','partition','onMissing'] : ['partitionFields','roles'];
    const { partitionFields, roles, orderings } = group;
    if (!Array.isArray(orderings) || !orderings.length || !Array.isArray(partitionFields)
      || Object.keys(group).some(key => key !== 'orderings' && !allowed.includes(key))) invalid('Invalid ordering group');
    if (!binding && (!roles || typeof roles !== 'object' || Array.isArray(roles) || Object.keys(roles).length !== partitionFields.length
      || partitionFields.some(field => !Object.hasOwn(roles, field)))) invalid('Expected one domain per partition field');
    return orderings.map(ordering => {
      if (!ordering || typeof ordering !== 'object' || Array.isArray(ordering)) invalid('Invalid ordering');
      if (binding) {
        const { orderFields, ...terms } = ordering;
        if (Object.keys(ordering).some(key => !['slot','orderFields','order','inputs','when','window'].includes(key))) invalid('Invalid ordering binding');
        return { ...terms, index:[group.declaringModel,partitionFields,orderFields], partition:group.partition, onMissing:group.onMissing };
      }
      if (Object.hasOwn(ordering, 'partitionFields') || !ordering.roles || typeof ordering.roles !== 'object' || Array.isArray(ordering.roles)
        || Object.keys(ordering.roles).some(key => partitionFields.includes(key))) invalid('Invalid or overlapping order roles');
      return { ...ordering, partitionFields, roles:{ ...roles, ...ordering.roles } };
    });
  });
}

/** Lower model-owned declarations once into the engine's compiled contracts.
 * The generated identifier retains both ordered arrays; it is not a public alias.
 */
export function lowerIndexes(definition) {
  const declaration = cloneData(definition), indexes = Object.create(null);
  if (Object.hasOwn(declaration,'contracts') || Object.hasOwn(declaration,'views'))
    invalid('Declare indexes on their model');
  declaration.contracts = Object.create(null);
  declaration.views = Object.create(null);
  for (const [modelId, model] of Object.entries(declaration.models ?? {})) {
    if (model.indexes === undefined) continue;
    model.indexes = expandGroups(model.indexes, false);
    for (const spec of model.indexes) {
      if (!spec || typeof spec !== 'object' || Array.isArray(spec)
        || Object.keys(spec).some(key => !['version','partitionFields','orderFields','roles','inputs','aggregates','validators','publication'].includes(key))) invalid('Invalid index declaration');
      const signature = [modelId, spec.partitionFields, spec.orderFields], id = indexId(signature);
      const fields = [...spec.partitionFields, ...spec.orderFields];
      if (new Set(fields).size !== fields.length || !spec.orderFields.length) invalid('Index roles must be distinct with at least one order role');
      if (!spec.roles || Array.isArray(spec.roles) || typeof spec.roles !== 'object'
        || Object.keys(spec.roles).length !== fields.length || fields.some(field => !domains.has(spec.roles[field]))) invalid('Index role domains must match its signature');
      if (spec.publication !== undefined) {
        const publication = spec.publication;
        const anchor = publication?.anchorPartition;
        const byAnchor = Number.isSafeInteger(anchor) && anchor >= 0 && anchor < spec.partitionFields.length
          && spec.roles[spec.partitionFields[anchor]] === 'id';
        const byMember = typeof publication?.memberModel === 'string' && !!model.access && !!declaration.models[publication.memberModel]?.access;
        const byTenant = publication?.tenantResource === true && !!model.access && !spec.partitionFields.length;
        if (!publication || typeof publication !== 'object' || Array.isArray(publication)
          || Object.keys(publication).length !== 2 || !(byAnchor || byMember || byTenant)
          || !Array.isArray(publication.aggregates) || !publication.aggregates.length
          || new Set(publication.aggregates).size !== publication.aggregates.length
          || publication.aggregates.some(name => typeof name !== 'string' || !Object.hasOwn(spec.aggregates ?? {}, name))) invalid('Invalid anchor publication');
      }
      if (indexes[id]) invalid('Duplicate or conflicting structural index definition');
      const order = spec.orderFields.map(field => spec.roles[field]);
      declaration.contracts[id] = { version: spec.version, partition: spec.partitionFields.map(field => spec.roles[field]), order, inputs: spec.inputs, aggregates: spec.aggregates, ...(spec.validators === undefined ? {} : { validators: spec.validators }) };
      declaration.views[id] = { contract: id };
      indexes[id] = { signature, view: id, ...spec };
    }
  }
  for (const model of Object.values(declaration.models ?? {})) {
    if (model.memberships !== undefined) model.memberships = expandGroups(model.memberships, true);
    for (const binding of model.memberships ?? []) {
      if (binding.index === undefined) invalid('Expected a structural index binding');
      if (binding.view !== undefined) invalid('Membership specifies two index identities');
      const id = indexId(binding.index);
      if (!indexes[id]) invalid('Unknown structural index declaration');
      if (!Array.isArray(binding.order) || binding.order.length !== indexes[id].orderFields.length) invalid('Wrong order binding arity');
      binding.view = id; delete binding.index;
    }
  }
  for (const { view, publication } of Object.values(indexes)) {
    if (publication?.memberModel && !declaration.models[publication.memberModel].memberships?.some(m => m.view === view))
      invalid('Published member model must contribute to the index');
  }
  return { declaration, indexes };
}
