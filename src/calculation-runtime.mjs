import { readBatches } from './kv-data.mjs';
import { validateRecord, projectRecord } from './catalog.mjs';
import { normalizeScope } from './index-declaration.mjs';
import { loadPathSources } from './reference-path.mjs';
import { generatedId, producerId } from './calculation-identity.mjs';
import { canonical, fingerprint, decodeDomain, freezeDeep, fail } from './values.mjs';
import { sourceKey } from './keys.mjs';
import { normalizeRange } from './range.mjs';
import { treeAggregate } from './tree.mjs';

const own = (o, k) => Object.hasOwn(o, k);
const bad = (message) => fail('INVALID_CALCULATION', message);
function detached(value) {
  canonical(value);
  const copy = (v) =>
    Array.isArray(v)
      ? v.map(copy)
      : v && typeof v === 'object'
        ? Object.assign(
            Object.create(null),
            Object.fromEntries(Object.entries(v).map(([k, x]) => [k, copy(x)])),
          )
        : v;
  return freezeDeep(copy(value));
}
function fields(value, allowed, required = allowed) {
  canonical(value);
  if (
    !value ||
    typeof value !== 'object' ||
    Array.isArray(value) ||
    Object.keys(value).some((k) => !allowed.includes(k)) ||
    required.some((k) => !own(value, k))
  )
    bad('Invalid calculation object keys');
}
function array(value) {
  if (!Array.isArray(value)) bad('Expected array');
  return value;
}
export function validateFieldSelector(catalog, s, record) {
  fields(s, ['field', 'header'], []);
  if (Object.keys(s).length !== 1) bad('Expected one field selector');
  if (own(s, 'field')) {
    decodeDomain('id', s.field);
    const models = record ? [catalog.models[record.model]] : Object.values(catalog.models);
    if (!models.some((m) => m && own(m.schema.properties, s.field))) bad('Unknown read field');
  } else if (!['id', 'tenant', 'model', 'owner', 'createdAt'].includes(s.header)) bad('Unknown header');
  return { ...s };
}
function direct(record, selector) {
  if (!record) return { exists: false, present: false };
  const object = own(selector, 'field') ? record.data : record,
    key = selector.field ?? selector.header;
  return own(object, key)
    ? { exists: true, present: true, value: object[key] }
    : { exists: true, present: false };
}
async function readSource(tx, catalog, tenant, id) {
  return checkedSource(catalog, tenant, id, await tx.get(sourceKey(tenant, id)));
}
function checkedSource(catalog, tenant, id, stored) {
  if (stored === undefined) return undefined;
  const record = validateRecord(catalog, stored);
  if (record.id !== id || record.tenant !== tenant) bad('Stored source identity mismatch');
  return record;
}
async function readShape(catalog, input, load) {
  if (input?.kind === 'range') input = normalizeScope(catalog, input);
  if (input?.kind === 'field') {
    fields(input, ['slot', 'kind', 'sourceId', 'selector']);
    decodeDomain('id', input.slot);
    decodeDomain('id', input.sourceId);
    const record = await load(input.sourceId);
    return { ...input, selector: validateFieldSelector(catalog, input.selector, record) };
  }
  fields(
    input,
    ['slot', 'kind', 'view', 'partition', 'aggregate', 'lower', 'upper'],
    ['slot', 'kind', 'view', 'partition', 'aggregate'],
  );
  decodeDomain('id', input.slot);
  const view = own(catalog.views, input.view) && catalog.views[input.view].contract;
  if (input.kind !== 'range' || !view || !own(view.aggregates, input.aggregate)) bad('Invalid range read');
  if (array(input.partition).length !== view.partition.length) bad('Wrong partition arity');
  const bounds = {};
  for (const side of ['lower', 'upper']) if (own(input, side)) bounds[side] = input[side];
  return {
    slot: input.slot,
    kind: 'range',
    view: input.view,
    partition: input.partition.map((v, i) => decodeDomain(view.partition[i], v)),
    aggregate: input.aggregate,
    ...normalizeRange(view.order, bounds),
  };
}

/** Trusted pure callbacks receive detached data and an authored-only point reader. */
export async function resolveProducer(tx, catalog, tenant, anchor, rule, sourcesById = new Map()) {
  const record = validateRecord(catalog, anchor);
  if (
    record.tenant !== tenant ||
    record.id.startsWith('@next/derived/') ||
    catalog.models[record.model].managed
  )
    bad('Invalid authored anchor');
  let open = true,
    firstFailure,
    failed = false;
  const pending = [],
    calls = [],
    local = new Map();
  function load(id) {
    if (id === record.id) return record;
    if (!sourcesById.has(id)) sourcesById.set(id, readSource(tx, catalog, tenant, id));
    return sourcesById.get(id);
  }
  const readField = (id, s) => {
    // Throw synchronously after closure: ignored late calls cannot leak a rejected promise.
    if (!open) bad('Resolver read facade closed');
    const index = calls.length;
    calls.push([]);
    const promise = (async () => {
      decodeDomain('id', id);
      if (id.startsWith('@next/derived/')) bad('Resolver cannot read managed topology');
      const requested = detached(s);
      const source = await load(id);
      if (source && catalog.models[source.model]?.managed) bad('Resolver cannot read managed topology');
      const selected = validateFieldSelector(catalog, requested, source);
      if (id === record.id) local.set(canonical(selected), selected);
      else
        calls[index] = [selected, { header: 'id' }].map((selector) => ({
          slot: 'resolve:' + fingerprint([id, selector]),
          kind: 'field',
          sourceId: id,
          selector,
        }));
      return detached(direct(source, selected));
    })();
    // Attach immediately, including fire-and-forget reads; keep the original promise for awaiters.
    pending.push(
      promise.catch((error) => {
        if (!failed) {
          failed = true;
          firstFailure = error;
        }
      }),
    );
    return promise;
  };
  // A callback that takes the full record may use any field. Reading
  // individual anchor fields instead records just those selectors locally.
  let shape,
    callbackFailure,
    callbackFailed = false,
    whole;
  const args = Object.freeze({
    anchorId: record.id,
    readField,
    get record() {
      return (whole ??= detached(record));
    },
  });
  try {
    shape = await rule.implementation.resolve(args);
  } catch (error) {
    callbackFailed = true;
    callbackFailure = error;
  } finally {
    open = false;
  }
  await Promise.all(pending);
  if (failed) throw firstFailure;
  if (callbackFailed) throw callbackFailure;
  shape = detached(shape);
  fields(shape, ['parameters', 'reads', 'outputs']);
  // Explicit field reads are known together once the callback returns.
  // The cache spans this resolution pass only, before any output edits.
  const declared = array(shape.reads);
  if (tx.getMany) {
    const ids = [
      ...new Set(declared.filter((r) => r?.kind === 'field').map((r) => decodeDomain('id', r.sourceId))),
    ].filter((id) => id !== record.id && !sourcesById.has(id));
    const records = await readBatches(
      tx,
      ids.map((id) => sourceKey(tenant, id)),
    );
    ids.forEach((id, i) => sourcesById.set(id, checkedSource(catalog, tenant, id, records[i])));
  }
  const reads = [];
  for (const r of declared) reads.push(await readShape(catalog, r, load));
  if (new Set(reads.map((r) => r.slot)).size !== reads.length) bad('Duplicate read slots');
  const roles = new Set(),
    outputs = [];
  for (const output of array(shape.outputs)) {
    fields(output, ['role', 'model', 'owner', 'createdAt', 'data', 'computed']);
    decodeDomain('id', output.role);
    if (roles.has(output.role)) bad('Duplicate output role');
    roles.add(output.role);
    if (!own(catalog.models, output.model) || !catalog.models[output.model].managed)
      bad('Output requires managed model');
    const computed = array(output.computed);
    if (
      new Set(computed).size !== computed.length ||
      computed.some((f) => typeof f !== 'string' || !own(catalog.models[output.model].schema.properties, f))
    )
      bad('Invalid computed fields');
    const template = validateRecord(catalog, {
      id: generatedId(tenant, record.id, rule.slot, output.role),
      tenant,
      model: output.model,
      owner: output.owner,
      createdAt: output.createdAt,
      data: output.data,
    });
    const sources = await loadPathSources(tx, catalog, tenant, [template]);
    projectRecord(catalog, template, sources);
    // A fixed template's authored path targets are also topology dependencies,
    // including existence while the actual managed output is absent.
    const pathReads = new Map();
    const track = (id, selector) => {
      const slot = 'resolve:' + fingerprint([id, selector]);
      pathReads.set(slot, { slot, kind: 'field', sourceId: id, selector });
    };
    for (const selector of catalog.models[template.model].paths) {
      let current = template;
      for (const hop of selector.path) {
        const ref = catalog.models[current.model].references.find((rule) => rule.slot === hop.reference);
        if (current !== template) track(current.id, { field: ref.field });
        if (!own(current.data, ref.field)) {
          current = undefined;
          break;
        }
        const id = current.data[ref.field];
        track(id, { header: 'id' });
        current = sources.get(id);
        if (!current) break;
      }
      if (current)
        track(current.id, own(selector, 'field') ? { field: selector.field } : { header: selector.header });
    }
    calls.push([...pathReads.values()]);
    outputs.push({ role: output.role, record: template, computed: [...computed] });
  }
  const resolveReads = new Map();
  for (const read of calls.flat()) resolveReads.set(read.slot, read);
  return {
    anchorReads: whole ? null : [...local.values()],
    level: 0,
    predecessors: 0,
    id: producerId(tenant, record.id, rule.slot),
    anchorId: record.id,
    calculation: rule.slot,
    parameters: shape.parameters,
    reads,
    outputs,
    resolveReads: [...resolveReads.values()],
  };
}
export function registrationsFor(producer) {
  return [
    ...producer.resolveReads,
    ...producer.reads.flatMap((read) => [
      { ...read, slot: 'evaluate:' + read.slot },
      ...(read.kind === 'field' && read.selector.header !== 'id'
        ? [
            {
              slot: 'evaluate-existence:' + read.slot,
              kind: 'field',
              sourceId: read.sourceId,
              selector: { header: 'id' },
            },
          ]
        : []),
    ]),
  ];
}
const topology = (rows) => rows.map(({ inputs, contributions, ...row }) => row);
// All members of a dependency level observe the same staged state.
// Read each distinct source once and fold identical cuts just once for
// all requested summaries. A later level gets a fresh read set.
export async function evaluationInputs(tx, catalog, tenant, producers) {
  const sources = new Map(),
    ranges = new Map(),
    keys = new Map();
  for (const producer of producers)
    for (const read of producer.reads) {
      if (read.kind === 'field') sources.set(read.sourceId, undefined);
      else {
        const { view, partition } = read,
          bounds = {};
        for (const side of ['lower', 'upper']) if (own(read, side)) bounds[side] = read[side];
        const key = canonical([view, partition, bounds]);
        keys.set(read, key);
        if (!ranges.has(key)) ranges.set(key, { scope: { tenant, view, partition }, bounds });
      }
    }
  const ids = [...sources.keys()],
    sourceKeys = ids.map((id) => sourceKey(tenant, id));
  const rows = tx.getMany
    ? await readBatches(tx, sourceKeys)
    : await Promise.all(sourceKeys.map((key) => tx.get(key)));
  ids.forEach((id, i) => sources.set(id, checkedSource(catalog, tenant, id, rows[i])));
  const cuts = [...ranges.values()];
  for (let i = 0; i < cuts.length; i += 32) {
    const results = await Promise.allSettled(
      cuts.slice(i, i + 32).map(async (cut) => {
        cut.values = await treeAggregate(tx, catalog, cut.scope, cut.bounds);
      }),
    );
    for (const result of results) if (result.status === 'rejected') throw result.reason;
  }
  return (producer) => {
    const values = Object.create(null);
    for (const read of producer.reads) {
      if (read.kind === 'field') {
        const record = sources.get(read.sourceId);
        validateFieldSelector(catalog, read.selector, record);
        values[read.slot] = direct(record, read.selector);
      } else values[read.slot] = ranges.get(keys.get(read)).values[read.aggregate];
    }
    return values;
  };
}

export async function evaluateProducer(tx, catalog, tenant, producer, implementation, values) {
  values ??= (await evaluationInputs(tx, catalog, tenant, [producer]))(producer);
  const result = implementation.evaluate(detached({ parameters: producer.parameters, values }));
  if (result && typeof result.then === 'function') {
    Promise.resolve(result).catch(() => {});
    bad('Evaluation must be synchronous');
  }
  const evaluated = detached(result);
  fields(evaluated, ['outputs']);
  fields(
    evaluated.outputs,
    producer.outputs.map((o) => o.role),
  );
  const records = [];
  for (const output of producer.outputs) {
    const patch = evaluated.outputs[output.role];
    if (patch === null) continue;
    fields(patch, output.computed);
    const actual = validateRecord(catalog, { ...output.record, data: { ...output.record.data, ...patch } });
    const sources = await loadPathSources(tx, catalog, tenant, [actual, output.record]);
    if (
      canonical(topology(projectRecord(catalog, actual, sources))) !==
      canonical(topology(projectRecord(catalog, output.record, sources)))
    )
      bad('Computed patch changes topology');
    records.push(actual);
  }
  return records;
}
function point(row, aggregate) {
  return {
    view: row.view,
    partition: row.partition,
    aggregate,
    order: row.order,
    sourceId: row.sourceId,
    slot: row.slot,
  };
}
const equal = (a, b) => (a === undefined || b === undefined ? a === b : canonical(a) === canonical(b));
export function signalsForSource(catalog, old, next, oldRows, nextRows) {
  const fields = [],
    points = [],
    sourceId = (next ?? old)?.id;
  if (!sourceId) return { fields, points };
  for (const header of ['id', 'tenant', 'model', 'owner', 'createdAt'])
    if (!equal(old?.[header], next?.[header])) fields.push({ sourceId, selector: { header } });
  const names = new Set([...Object.keys(old?.data ?? {}), ...Object.keys(next?.data ?? {})]);
  for (const field of names)
    if (
      !equal(
        old && own(old.data, field) ? old.data[field] : undefined,
        next && own(next.data, field) ? next.data[field] : undefined,
      )
    )
      fields.push({ sourceId, selector: { field } });
  return {
    fields,
    points: signalsForProjections(
      catalog,
      oldRows ?? (old ? projectRecord(catalog, old) : []),
      nextRows ?? (next ? projectRecord(catalog, next) : []),
    ),
  };
}
export function signalsForProjections(catalog, oldRows, nextRows) {
  const points = [];
  const before = new Map(oldRows.map((r) => [canonical([r.view, r.slot]), r]));
  const after = new Map(nextRows.map((r) => [canonical([r.view, r.slot]), r]));
  for (const key of new Set([...before.keys(), ...after.keys()])) {
    const a = before.get(key),
      b = after.get(key);
    const moved = !a || !b || !equal([a.partition, a.order], [b.partition, b.order]);
    for (const aggregate of Object.keys(catalog.views[(a ?? b).view].contract.aggregates))
      if (moved || !equal(a.contributions[aggregate], b.contributions[aggregate])) {
        if (a) points.push(point(a, aggregate));
        if (b) points.push(point(b, aggregate));
      }
  }
  return [...new Map(points.map((p) => [canonical(p), p])).values()];
}
export function signalsForOutputs(catalog, outputs, sources = new Map(), { existenceOnly = false } = {}) {
  const fields = [],
    points = [];
  for (const output of outputs) {
    const record = output.record;
    for (const header of existenceOnly ? ['id'] : ['id', 'tenant', 'model', 'owner', 'createdAt'])
      fields.push({ sourceId: record.id, selector: { header } });
    if (!existenceOnly)
      for (const field of Object.keys(catalog.models[record.model].schema.properties))
        fields.push({ sourceId: record.id, selector: { field } });
    for (const row of projectRecord(catalog, record, sources))
      for (const aggregate of Object.keys(catalog.views[row.view].contract.aggregates))
        points.push(point(row, aggregate));
  }
  return { fields, points };
}
