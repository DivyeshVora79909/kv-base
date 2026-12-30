import { isDeepStrictEqual } from 'node:util';
import { canonical, fail } from './values.mjs';
import { generationKey, physicalRootKey, readPhysicalHeader, rootKey, sourceKey } from './keys.mjs';
import { readBatches } from './kv-data.mjs';

export const joinedKey = ({ tenant, partition }) => 'join:' + canonical([tenant, partition]);

// A record change and several header changes can all describe one logical row.
export function addJoin(pending, spec, scope) {
  let rows = pending.get(spec.id);
  if (!rows) pending.set(spec.id, rows = new Map());
  const srcKey = joinedKey(scope);
  if (!rows.has(srcKey)) rows.set(srcKey, {
    spec, srcKey, mask: 1n,
    sourceScope: { tenant: scope.tenant, partition: scope.partition, view: spec.view },
  });
}

export function addRecordJoins(pending, subscribers, records) {
  for (const { old, next, changed } of records) {
    if (!changed) continue;
    const row = next ?? old;
    for (const { spec, input } of subscribers[row.model] ?? []) {
      if (old && next && input.headers.every(k => old[k] === next[k]) &&
          input.fields.every(k => isDeepStrictEqual(old.data[k], next.data[k]))) continue;
      addJoin(pending, spec, { tenant: row.tenant, partition: [row.id] });
    }
  }
}

// Read the final staged values. Two orderings in the same pack share a
// physical fetch. A background transaction supplies the active generations.
export async function readJoined(tx, catalog, derived, spec, scopes, generations) {
  const keys = new Map();
  const rows = scopes.map(({ tenant, partition }) => spec.join.inputs.map(input => {
    const scope = { tenant, partition, view: input.view };
    let key;
    if (input.kind === 'record') key = sourceKey(tenant, partition[0]);
    else if (input.kind === 'derived') key = rootKey(derived, scope);
    else {
      key = generationKey(catalog, tenant, generations?.get(tenant), physicalRootKey(catalog, scope));
    }
    if (!keys.has(key)) keys.set(key, keys.size);
    return keys.get(key);
  }));
  const values = await readBatches(tx, [...keys.keys()]);
  return rows.map((row, n) => row.map((slot, i) => {
    const input = spec.join.inputs[i], value = values[slot];
    if (value === undefined) return;
    if (input.kind === 'record') {
      if (value?.tenant !== scopes[n].tenant || value?.id !== scopes[n].partition[0])
        fail('CORRUPT_STATE', 'Joined record identity mismatch');
      return value.model === input.model ? value : undefined;
    }
    const header = input.kind === 'index' ? readPhysicalHeader(catalog, input.view, value) : value;
    if (header !== undefined && (canonical(header?.partition) !== canonical(scopes[n].partition) ||
        !Number.isSafeInteger(header.size) || header.size < 1))
      fail('CORRUPT_STATE', 'Joined root identity mismatch');
    return header;
  }));
}

function selected(input, fields, row) {
  const values = Object.create(null);
  for (const field of fields) if (row && Object.hasOwn(row, field)) values[field] = structuredClone(row[field]);
  return new Proxy(values, {
    get(target, key) {
      if (typeof key === 'string' && !fields.includes(key))
        fail('INVALID_DERIVED', 'Undeclared joined field ' + input.name + '.' + key);
      return target[key];
    },
  });
}

// Absence of every input withdraws the row. Otherwise an explicit rejection
// takes precedence over skipping it, independently of alias order.
export function projectJoined(spec, scope, sourceKey, values) {
  if (values.every(v => v === undefined)) return null;
  const sources = Object.create(null);
  let skip = false;
  for (const [i, input] of spec.join.inputs.entries()) {
    const value = values[i], exists = value !== undefined;
    if (!exists) {
      if (input.missing === 'reject') fail('MISSING_PROJECTION_INPUT', spec.id + '.' + input.name);
      if (input.missing === 'skip') skip = true;
    }
    if (input.kind === 'record') {
      sources[input.name] = { exists,
        fields: selected(input, input.fields, value?.data), headers: selected(input, input.headers, value) };
    } else {
      const aggregates = exists ? value.aggregates : Object.fromEntries(
        Object.entries(input.contract.aggregates).map(([name, agg]) => [name, agg.implementation.identity()]));
      sources[input.name] = {
        exists, aggregates: selected(input, input.fields, aggregates),
        get size() {
          if (!input.fields.includes('size')) fail('INVALID_DERIVED', 'Undeclared joined size ' + input.name);
          return exists ? value.size : 0;
        },
      };
    }
  }
  return skip ? null : spec.project({ sourceKey, tenant: scope.tenant, partition: [...scope.partition], sources });
}
