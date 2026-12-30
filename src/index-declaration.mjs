import { assertJson, cloneData, fail, fingerprint, freezeDeep } from './values.mjs';

const invalid = message => fail('INVALID_CATALOG', message);
const domains = new Set(['id', 'string', 'integer', 'boolean']);
export function indexId(signature) {
  if (
    !Array.isArray(signature) ||
    (signature.length !== 3 && signature.length !== 4) ||
    typeof signature[0] !== 'string' ||
    !signature[0].length ||
    signature.slice(1, 3).some(fields => !Array.isArray(fields) || fields.some(field => typeof field !== 'string' || !field.length)) ||
    (signature.length === 4 && (typeof signature[3] !== 'string' || !signature[3].length))
  )
    invalid('Invalid structural index signature');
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
  return entries.flatMap((group, groupIndex) => {
    if (group?.orderings === undefined) return [group];
    const allowed = binding
      ? ['declaringModel', 'partitionFields', 'partition', 'onMissing', 'when']
      : ['partitionFields', 'roles', 'origin', 'participants', 'packed'];
    const { partitionFields, roles, orderings, origin, participants, packed } = group;
    if (
      !Array.isArray(orderings) ||
      !orderings.length ||
      !Array.isArray(partitionFields) ||
      Object.keys(group).some(key => key !== 'orderings' && !allowed.includes(key))
    )
      invalid('Invalid ordering group');
    if (packed !== undefined && typeof packed !== 'boolean') invalid('packed must be a boolean');
    if (packed && orderings.length < 2) invalid('Packed ordering group requires at least two orderings');
    if (
      !binding &&
      (!roles ||
        typeof roles !== 'object' ||
        Array.isArray(roles) ||
        Object.keys(roles).length !== partitionFields.length ||
        partitionFields.some(field => !Object.hasOwn(roles, field)))
    )
      invalid('Expected one domain per partition field');
    const packOrderings = packed
      ? orderings.map(o => [o?.orderFields ?? [], o?.qualifier ?? null]).sort((a, b) => (JSON.stringify(a) < JSON.stringify(b) ? -1 : 1))
      : undefined;
    return orderings.map(ordering => {
      if (!ordering || typeof ordering !== 'object' || Array.isArray(ordering)) invalid('Invalid ordering');
      if (binding) {
        const { orderFields, qualifier, ...terms } = ordering;
        if (Object.keys(ordering).some(key => !['slot', 'orderFields', 'qualifier', 'order', 'inputs', 'when', 'window'].includes(key)))
          invalid('Invalid ordering binding');
        const sig =
          qualifier !== undefined
            ? [group.declaringModel, partitionFields, orderFields, qualifier]
            : [group.declaringModel, partitionFields, orderFields];
        return {
          ...terms,
          index: sig,
          partition: group.partition,
          onMissing: group.onMissing,
          ...(group.when !== undefined && terms.when === undefined ? { when: group.when } : {}),
        };
      }
      if (
        Object.hasOwn(ordering, 'partitionFields') ||
        !ordering.roles ||
        typeof ordering.roles !== 'object' ||
        Array.isArray(ordering.roles) ||
        Object.keys(ordering.roles).some(key => partitionFields.includes(key))
      )
        invalid('Invalid or overlapping order roles');
      return {
        ...ordering,
        partitionFields,
        roles: { ...roles, ...ordering.roles },
        ...(origin !== undefined && ordering.origin === undefined ? { origin } : {}),
        ...(participants !== undefined && ordering.participants === undefined ? { participants } : {}),
        ...(packed ? { packGroup: packOrderings } : {}),
      };
    });
  });
}

// An opt-in declaration owns the complete set of contributing mappings.
// Normalize only unordered collections. Both dimension arrays stay ordered.
function handleSignature(model, spec) {
  const rows = spec?.memberships;
  if (!rows || typeof rows !== 'object' || Array.isArray(rows) || !Object.keys(rows).length ||
      ['index', 'qualifier', 'participants', 'packGroup', 'orderings'].some(k => Object.hasOwn(spec, k)))
    invalid('Expected an independent index and its participant memberships');
  for (const mappings of Object.values(rows)) {
    if (!Array.isArray(mappings) || !mappings.length) invalid('Expected a nonempty list of mappings per participant');
    for (const row of mappings) {
      if (!row || typeof row !== 'object' || Array.isArray(row) ||
          ['index', 'view', 'orderings'].some(k => Object.hasOwn(row, k)) ||
          (mappings.length > 1 && typeof row.slot !== 'string'))
        invalid('Repeated contributions require stable slots and all mappings inherit the index');
    }
    mappings.sort((a, b) => a.slot < b.slot ? -1 : a.slot > b.slot ? 1 : 0);
  }
  const signature = [model, spec.partitionFields, spec.orderFields, fingerprint(['handle-1', model, spec])];
  indexId(signature);
  return signature;
}

/** Return a JSON declaration with a stable signature for queries and subscriptions. */
export function defineIndex(model, definition) {
  assertJson(definition);
  const spec = cloneData(definition);
  return freezeDeep({ ...spec, index: handleSignature(model, spec) });
}

/** Lower model-owned declarations once into the engine's compiled contracts.
 * The generated identifier retains both ordered arrays; it is not a public alias.
 */
export function lowerIndexes(definition) {
  const declaration = cloneData(definition),
    indexes = Object.create(null);
  if (Object.hasOwn(declaration, 'contracts') || Object.hasOwn(declaration, 'views'))
    invalid('Declare indexes on their model');
  declaration.contracts = Object.create(null);
  declaration.views = Object.create(null);
  const handles = new Map();
  const allowedIndexKeys = [
    'version',
    'partitionFields',
    'orderFields',
    'qualifier',
    'roles',
    'inputs',
    'aggregates',
    'validators',
    'publication',
    'origin',
    'participants',
    'packGroup',
  ];
  for (const [modelId, template] of Object.entries(declaration.models ?? {})) {
    // A JS declaration may reuse a model or a mapping object. Lowering
    // replaces index with view and must never rewrite a sibling template.
    const model = declaration.models[modelId] = { ...template };
    if (model.memberships !== undefined)
      model.memberships = expandGroups(model.memberships, true).map(row => ({ ...row }));
    if (model.indexes === undefined) continue;
    model.indexes = expandGroups(model.indexes, false).map(entry => {
      if (entry?.memberships === undefined) return entry;
      const { index, ...spec } = entry;
      const signature = handleSignature(modelId, spec);
      const id = indexId(signature);
      if (indexId(index) !== id) invalid('Index handle differs from its declaring model or mappings');
      const { memberships, ...fields } = spec;
      handles.set(id, { index, memberships });
      return { ...fields, participants: Object.keys(memberships), qualifier: signature[3] };
    });
    for (const spec of model.indexes) {
      if (
        !spec ||
        typeof spec !== 'object' ||
        Array.isArray(spec) ||
        Object.keys(spec).some(key => !allowedIndexKeys.includes(key))
      )
        invalid('Invalid index declaration');
      const signature =
        spec.qualifier !== undefined
          ? [modelId, spec.partitionFields, spec.orderFields, spec.qualifier]
          : [modelId, spec.partitionFields, spec.orderFields];
      const id = indexId(signature);
      const fields = [...spec.partitionFields, ...spec.orderFields];
      if (new Set(fields).size !== fields.length || !spec.orderFields.length)
        invalid('Index roles must be distinct with at least one order role');
      if (
        !spec.roles ||
        Array.isArray(spec.roles) ||
        typeof spec.roles !== 'object' ||
        Object.keys(spec.roles).length !== fields.length ||
        fields.some(field => !domains.has(spec.roles[field]))
      )
        invalid('Index role domains must match its signature');
      if (spec.origin !== undefined && typeof spec.origin !== 'boolean')
        invalid('Index origin must be a boolean');
      const inferredOrigin = spec.partitionFields.length === 1 && spec.roles[spec.partitionFields[0]] === 'id';
      const origin = spec.origin ?? inferredOrigin;
      if (origin && !spec.partitionFields.some(field => spec.roles[field] === 'id'))
        invalid('Origin index requires at least one id partition role');
      let participants;
      if (spec.participants !== undefined) {
        if (
          !Array.isArray(spec.participants) ||
          !spec.participants.length ||
          new Set(spec.participants).size !== spec.participants.length ||
          spec.participants.some(name => typeof name !== 'string' || !Object.hasOwn(declaration.models, name))
        )
          invalid('Index participants must be a nonempty list of distinct known models');
        participants = [...spec.participants].sort();
        spec.participants = participants;
      }
      if (spec.publication !== undefined) {
        const publication = spec.publication;
        const anchor = publication?.anchorPartition;
        const byAnchor =
          Number.isSafeInteger(anchor) &&
          anchor >= 0 &&
          anchor < spec.partitionFields.length &&
          spec.roles[spec.partitionFields[anchor]] === 'id';
        const byMember =
          typeof publication?.memberModel === 'string' &&
          !!model.access &&
          !!declaration.models[publication.memberModel]?.access;
        const byTenant = publication?.tenantResource === true && !!model.access && !spec.partitionFields.length;
        if (
          !publication ||
          typeof publication !== 'object' ||
          Array.isArray(publication) ||
          Object.keys(publication).length !== 2 ||
          !(byAnchor || byMember || byTenant) ||
          !Array.isArray(publication.aggregates) ||
          !publication.aggregates.length ||
          new Set(publication.aggregates).size !== publication.aggregates.length ||
          publication.aggregates.some(name => typeof name !== 'string' || !Object.hasOwn(spec.aggregates ?? {}, name))
        )
          invalid('Invalid anchor publication');
      }
      if (indexes[id]) invalid('Duplicate or conflicting structural index definition');
      const order = spec.orderFields.map(field => spec.roles[field]);
      declaration.contracts[id] = {
        version: spec.version,
        partition: spec.partitionFields.map(field => spec.roles[field]),
        order,
        inputs: spec.inputs,
        aggregates: spec.aggregates,
        ...(spec.validators === undefined ? {} : { validators: spec.validators }),
      };
      declaration.views[id] = { contract: id };
      // Order-independent packKey derived from the declaring model, partition
      // signature, and sorted orderings inside the packed class so reordering
      // unrelated index declarations never shifts physical packed addresses.
      const packKey =
        spec.packGroup !== undefined
          ? `${modelId}#${JSON.stringify([spec.partitionFields, spec.packGroup])}`
          : undefined;
      indexes[id] = {
        signature,
        view: id,
        ...spec,
        origin,
        explicitOrigin: spec.origin === true,
        ...(participants ? { participants } : {}),
        ...(packKey !== undefined ? { packKey } : {}),
      };
    }
  }
  // Expand into the same membership representation as hand-written slots.
  // A short default slot is local to its model and checked for uniqueness.
  const generated = new Set();
  for (const id of [...handles.keys()].sort()) {
    const { index, memberships } = handles.get(id);
    for (const [name, rows] of Object.entries(memberships)) {
      const model = declaration.models[name];
      if (model.memberships === undefined) model.memberships = [];
      for (const row of rows) {
        const binding = { slot: '@' + index[3].slice(0, 16), ...row, index };
        generated.add(binding);
        model.memberships.push(binding);
      }
    }
  }
  for (const [modelId, model] of Object.entries(declaration.models ?? {})) {
    for (const binding of model.memberships ?? []) {
      if (binding.index === undefined) invalid('Expected a structural index binding');
      if (binding.view !== undefined) invalid('Membership specifies two index identities');
      const id = indexId(binding.index);
      if (!indexes[id]) invalid('Unknown structural index declaration');
      if (handles.has(id) && !generated.has(binding)) invalid('All contributions to a handle must be declared together');
      if (indexes[id].participants && !indexes[id].participants.includes(modelId))
        invalid(`Model ${modelId} is not an allowed participant of ${id}`);
      if (!Array.isArray(binding.order) || binding.order.length !== indexes[id].orderFields.length)
        invalid('Wrong order binding arity');
      binding.view = id;
      delete binding.index;
    }
  }
  for (const { view, publication } of Object.values(indexes)) {
    if (publication?.memberModel && !declaration.models[publication.memberModel].memberships?.some(m => m.view === view))
      invalid('Published member model must contribute to the index');
  }
  return { declaration, indexes };
}
