import { readBatches } from './kv-data.mjs';
import { canonical, fail } from './values.mjs';

// A directed acyclic graph has one derived key per reachable pair. Each
// immediate child supplies at most one vote for a given descendant. Direct
// edges, validation of the endpoints and access rules belong to the caller.
export function reachability(prefix, { corrupt, cycle }) {
  const from = id => prefix + canonical(id) + '/';

  function support(row, id) {
    if (row === undefined) return 0;
    if (row?.id !== id || !Number.isSafeInteger(row.support) || row.support < 1) corrupt();
    return row.support;
  }

  async function has(tx, ancestor, target) {
    return support(await tx.get(from(ancestor) + canonical(target)), target) > 0;
  }

  async function page(tx, ancestor, limit, gt) {
    const prefix = from(ancestor);
    const rows = await tx.scan({
      prefix,
      ...(gt !== undefined && { gt }),
      ...(Number.isSafeInteger(limit) && { limit }),
    });
    for (const { key, value } of rows) {
      if (
        !value ||
        key !== prefix + canonical(value.id) ||
        !support(value, value.id) ||
        value.id === ancestor
      )
        corrupt();
    }
    return rows;
  }

  async function descendants(tx, ancestor, limit = Infinity) {
    const rows = await page(tx, ancestor, limit + 1);
    if (rows.length > limit) fail('WORK_LIMIT', 'Descendant discovery budget exceeded');
    return rows.map(row => row.value.id);
  }

  // Apply a single edge change against the caller's current topology in
  // the same transaction. Only zero crossings change an ancestor's vote.
  async function propagate(tx, parent, child, delta, parentsOf) {
    const targets = [child, ...(await descendants(tx, child))];
    if (targets.includes(parent)) cycle();
    const work = [{ parent, targets }];
    while (work.length) {
      const { parent, targets } = work.pop(),
        prefix = from(parent),
        changed = [];
      const keys = targets.map(id => prefix + canonical(id)),
        old = await readBatches(tx, keys);
      for (const [i, id] of targets.entries()) {
        const count = support(old[i], id),
          next = count + delta;
        if (next < 0 || !Number.isSafeInteger(next)) corrupt();
        if (next === 0) await tx.delete(keys[i]);
        else await tx.set(keys[i], { id, support: next });
        if (!count || !next) changed.push(id);
      }
      if (changed.length) for (const p of await parentsOf(parent)) work.push({ parent: p, targets: changed });
    }
  }
  return { has, descendants, page, propagate };
}
