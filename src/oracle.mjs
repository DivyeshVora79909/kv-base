import { validateRecord } from './catalog.mjs';
import { canonical, decodeDomain, compareDomain } from './values.mjs';

const reject = (code, message) => { throw Object.assign(new Error(message), { code }); };
const own = (object, key) => Object.hasOwn(object, key);
const textCompare = (left, right) => compareDomain('id', left, right);
// Deliberately do not use projectRecord/selectValue or any writer/index state.
function select(record, selector, sources, models) {
  if (own(selector, 'constant')) return { present: true, value: selector.constant };
  for (const hop of selector.path ?? []) {
    const reference = models[record.model].references.find(rule=>rule.slot===hop.reference);
    if (!own(record.data,reference.field)) return {present:false};
    const target=sources.get(canonical([record.tenant,record.data[reference.field]]));
    if (!target) return {present:false};
    if (target.model!==hop.target) reject('INVALID_REFERENCE','Independent path target type');
    record=target;
  }
  const object = own(selector, 'field') ? record.data : record;
  const key = selector.field ?? selector.header;
  return { present: own(object, key), value: object[key] };
}

// Full, unindexed sort and left fold. Shared by source and projection audits.
export function summarizeTree(prepared, tree) {
  const declaration = prepared.compiled.contracts[prepared.compiled.views[tree.view].contract];
  const contract = prepared.contracts[prepared.compiled.views[tree.view].contract];
  tree.members.sort((a, b) => compareDomain(declaration.order, a.order, b.order) || textCompare(a.sourceId, b.sourceId) || textCompare(a.slot, b.slot));
  tree.count = tree.members.length;
  tree.aggregates = Object.create(null);
  for (const [name, aggregate] of Object.entries(contract.aggregates)) {
    tree.aggregates[name] = tree.members.reduce((summary, member) => aggregate.implementation.combine(summary, member.contributions[name]), aggregate.implementation.identity());
  }
}

/** Flat, source-derived inventory. Enumeration/sorting is intentionally unindexed. */
export function sourceOracle(prepared, records) {
  const sources = new Map(), groups = new Map(), references = [], claims = [], claimed = new Set();
  for (const input of records) {
    const record = validateRecord(prepared, input);
    const key = canonical([record.tenant, record.id]);
    if (sources.has(key)) reject('DUPLICATE_SOURCE', `Duplicate source ${record.id}`);
    sources.set(key, record);
  }
  for (const record of sources.values()) {
    const model = prepared.compiled.models[record.model];
    for (const reference of model.references ?? []) {
      if (!own(record.data, reference.field)) continue;
      const value = record.data[reference.field];
      if (reference.many && !Array.isArray(value)) reject('INVALID_REFERENCE', 'Expected reference array');
      const ids = reference.many ? value : [value];
      ids.forEach((id, position) => {
        decodeDomain('id', id);
        const target = sources.get(canonical([record.tenant, id]));
        if (!target || !reference.targets.includes(target.model)) reject('INVALID_REFERENCE', `Invalid reference ${id}`);
        references.push({ tenant: record.tenant, sourceId: record.id, slot: reference.slot, position, targetId: id, targets: [...reference.targets] });
      });
    }
    for (const unique of model.uniqueness ?? []) {
      const values = unique.fields.map(selector => {
        const selected = select(record, selector, sources, prepared.compiled.models);
        if (!selected.present) reject('MISSING_CLAIM', `Missing claim value ${unique.slot}`);
        return selected.value;
      });
      const key = canonical([record.tenant, record.model, unique.slot, values]);
      if (claimed.has(key)) reject('DUPLICATE_CLAIM', `Duplicate claim ${unique.slot}`);
      claimed.add(key);
      claims.push({ tenant: record.tenant, model: record.model, slot: unique.slot, values, sourceId: record.id });
    }
    for (const {view, partition, ...member} of oracleMembers(prepared,record,sources)){
      const key = canonical([record.tenant, view, partition]);
      if (!groups.has(key)) groups.set(key, { tenant: record.tenant, view, partition, members: [] });
      groups.get(key).members.push(member);
    }
  }
  const trees = [...groups.values()];
  for (const tree of trees) summarizeTree(prepared, tree);
  trees.sort((a, b) => textCompare(canonical([a.tenant, a.view, a.partition]), canonical([b.tenant, b.view, b.partition])));
  references.sort((a, b) => textCompare(a.tenant, b.tenant) || textCompare(a.sourceId, b.sourceId) || textCompare(a.slot, b.slot) || a.position - b.position);
  claims.sort((a, b) => textCompare(a.tenant, b.tenant) || textCompare(a.model, b.model) || textCompare(a.slot, b.slot) || textCompare(a.sourceId, b.sourceId));
  return { trees, references, claims };
}

// Shared by the full audit and bounded checks on newly populated indexes.
export function* oracleMembers(prepared, record, sources) {
  const model=prepared.compiled.models[record.model];
  for (const binding of model.memberships ?? []) {
    if (binding.when && !binding.when.in.some(value=>record.data[binding.when.field]===value)) continue;
    const contractId = prepared.compiled.views[binding.view].contract;
    const declaration = prepared.compiled.contracts[contractId];
    const contract = prepared.contracts[contractId];
    let missing = false;
    const read = (selector, domain) => {
      const selected = select(record, selector, sources, prepared.compiled.models);
      if (!selected.present) { missing = true; return undefined; }
      return decodeDomain(domain, selected.value);
    };
    const partition = binding.partition.map((selector, index) => read(selector, declaration.partition[index]));
    const order = Array.isArray(declaration.order) ? binding.order.map((selector, index) => read(selector, declaration.order[index])) : read(binding.order, declaration.order), inputs = Object.create(null);
    for (const [name, domain] of Object.entries(declaration.inputs)) inputs[name] = read(binding.inputs[name], domain);
    if (missing) {
      if (binding.onMissing === 'skip') continue;
      reject('MISSING_PROJECTION', `Missing membership value ${binding.slot}`);
    }
    const contributions = Object.create(null);
    for (const [name, aggregate] of Object.entries(declaration.aggregates)) contributions[name] = contract.aggregates[name].implementation.lift(inputs[aggregate.input]);
    yield {view:binding.view, partition, sourceId:record.id,slot:binding.slot,order,inputs,contributions};
  }
}
