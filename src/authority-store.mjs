import {
  authorityGraph,
  bindAuthority,
  normalizePrincipal,
  prepareAuthority,
  resolveRequestAuthority,
} from './authority.mjs';
import { assertJson, canonical, cloneData, decodeDomain, fail } from './values.mjs';
import { readBatches } from './kv-data.mjs';
import { incomingPrefix, ownerPrefix, sourceKey, sourcePrefix } from './keys.mjs';
import { namespace } from './namespace.mjs';
import { prepareCatalog } from './catalog.mjs';
import { checkStore } from './check.mjs';
import { mutateInTransaction } from './mutate.mjs';

// Ordinary source records and typed parent references in a private namespace.
// Separate keys for transitive support let a point check do one exact read.
const principals = prepareCatalog({
  name: 'authority',
  version: '1',
  models: {
    Principal: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          kind: { enum: ['tenant', 'group', 'user'] },
          active: { type: 'boolean' },
          parents: { type: 'array', items: { type: 'string' }, uniqueItems: true },
          grants: {
            type: 'object',
            additionalProperties: false,
            required: ['admin', 'resources'],
            properties: { admin: { type: 'boolean' }, resources: { type: 'object' } },
          },
        },
        required: ['kind', 'active', 'parents', 'grants'],
      },
      references: [
        { slot: 'parents', field: 'parents', targets: ['Principal'], many: true, onDelete: 'reject' },
      ],
    },
  },
});

const corrupt = () => fail('CORRUPT_IDENTITY', 'Inconsistent principal or domination index');
const invalid = message => fail('INVALID_AUTHORITY', message);
const forbidden = () => fail('FORBIDDEN', 'Operation is not permitted');
const same = (a, b) => canonical(a) === canonical(b);

// Direct parents live on the principal. Direct children support targeted
// grant changes. Only downward transitive pairs are materialized.
export function authorityStore(catalog, tenant, prefix, credentialKey) {
  const stateKey = prefix + 'state',
    base = prefix + 'graph/',
    records = prefix + 'records/';
  const space = tx => namespace(tx, records);
  const key = id => records + sourceKey(tenant, id);
  const putPrincipal = ({ id, ...data }) => ({
    type: 'put',
    record: { tenant, id, owner: id, model: 'Principal', createdAt: '0', data },
  });
  const pairs = id => base + 'dominates/' + canonical(id) + '/';
  const admins = base + 'administrator/';
  function principal(id, value) {
    if (
      !value ||
      value.id !== id ||
      value.tenant !== tenant ||
      value.model !== 'Principal' ||
      value.owner !== id
    )
      corrupt();
    try {
      return normalizePrincipal(catalog, { id, ...value.data });
    } catch {
      corrupt();
    }
  }
  function support(row, id) {
    if (row === undefined) return 0;
    if (row?.id !== id || !Number.isSafeInteger(row.support) || row.support < 1) corrupt();
    return row.support;
  }
  async function descendants(tx, actor, limit) {
    const prefix = pairs(actor);
    const rows = await tx.scan({
      prefix,
      ...(Number.isSafeInteger(limit) && limit < Number.MAX_SAFE_INTEGER ? { limit: limit + 1 } : {}),
    });
    if (rows.length > limit) fail('WORK_LIMIT', 'Authorized discovery budget exceeded');
    return rows.map(({ key, value }) => {
      if (!value || key !== prefix + canonical(value.id) || !support(value, value.id) || value.id === actor)
        corrupt();
      return value.id;
    });
  }
  async function authority(tx) {
    const state = await tx.get(stateKey);
    if (state === undefined) fail('IDENTITY_UNINITIALIZED', 'Identity has not been initialized');
    if (
      state?.version !== 'identity-3' ||
      state.tenant !== tenant ||
      state.catalog !== catalog.identity ||
      typeof state.enrollment !== 'string'
    )
      corrupt();
    return bindAuthority(catalog, tenant, state.enrollment, tx, async (actor, charge, enumerate) => {
      charge(1);
      const stored = await tx.get(key(actor));
      if (!stored) forbidden();
      const value = principal(actor, stored);
      if (!value.active) forbidden();
      const nodes = new Map(),
        hits = new Map();
      charge(value.parents.length);
      const rows = await readBatches(tx, value.parents.map(key));
      value.parents.forEach((id, i) => nodes.set(id, principal(id, rows[i])));
      const visible = new Set();
      if (enumerate !== false) {
        for (const id of await descendants(tx, actor, enumerate === true ? Infinity : enumerate)) {
          charge(1);
          visible.add(id);
        }
      }
      function lookup(id) {
        if (!hits.has(id)) {
          charge(1);
          hits.set(
            id,
            tx.get(pairs(actor) + canonical(id)).then(row => support(row, id) > 0),
          );
        }
        return hits.get(id);
      }
      return { node: value, nodes, descendants: visible, lookup: enumerate === false ? lookup : undefined };
    });
  }
  async function user(tx, actor) {
    const row = await tx.get(key(actor));
    if (!row) return false;
    const node = principal(actor, row);
    return node.kind === 'user' && node.active;
  }
  const resolve = (tx, actor) =>
    resolveRequestAuthority(tx, catalog, { tenant, actor }, authority, undefined, true);

  // Bottom-up enrollment and independent audit. Support counts *immediate
  // children* leading to each descendant, never the number of complete paths.
  async function inventory(tx, prepared) {
    const { nodes, children: direct, order } = authorityGraph(prepared),
      expected = new Map(),
      reach = new Map();
    for (const id of order.toReversed()) {
      const node = nodes.get(id),
        counts = new Map();
      for (const child of direct.get(id)) {
        const include = target => counts.set(target, (counts.get(target) ?? 0) + 1);
        include(child);
        for (const target of reach.get(child).keys()) include(target);
      }
      reach.set(id, counts);
      for (const [target, support] of counts)
        expected.set(pairs(id) + canonical(target), { id: target, support });
      if (
        node.kind === 'user' &&
        node.active &&
        (node.grants.admin ||
          node.parents.some(parent => {
            const p = nodes.get(parent);
            return p.active && p.kind !== 'user' && p.grants.admin;
          })) &&
        (await tx.get(credentialKey(id)))
      )
        expected.set(admins + canonical(id), id);
    }
    return expected;
  }
  async function initialize(tx, prepared) {
    if ((await tx.get(stateKey)) !== undefined) fail('IDENTITY_EXISTS', 'Identity is already initialized');
    if ((await tx.scan({ prefix: base, limit: 1 })).length) corrupt();
    if ((await tx.scan({ prefix: records, limit: 1 })).length) corrupt();
    const changes = [...authorityGraph(prepared).nodes.values()].map(putPrincipal);
    await mutateInTransaction(space(tx), principals, tenant, changes);
    const rows = await inventory(tx, prepared);
    for (const [k, v] of rows) await tx.set(k, v);
    await tx.set(stateKey, {
      version: 'identity-3',
      tenant,
      catalog: catalog.identity,
      enrollment: prepared.identity,
    });
  }
  async function check(tx) {
    await authority(tx);
    const stored = await tx.scan({ prefix: base });
    await checkStore({ read: fn => fn(space(tx)) }, principals, tenant);
    const records = (await space(tx).scan({ prefix: sourcePrefix(tenant) })).map(({ value }) =>
      principal(value.id, value),
    );
    const prepared = prepareAuthority(catalog, { tenant, principals: records });
    const expected = await inventory(tx, prepared);
    if (stored.length !== expected.size || !stored.some(r => r.key.startsWith(admins))) corrupt();
    for (const { key, value } of stored) if (!expected.has(key) || !same(value, expected.get(key))) corrupt();
    return { ...prepared.metrics, entries: stored.length };
  }

  // A branch contributes at most one vote per descendant. Only a crossing
  // between zero and one propagates further up the DAG.
  async function propagate(tx, parent, child, delta, parentsOf) {
    const targets = [child, ...(await descendants(tx, child, Infinity))];
    if (targets.includes(parent)) invalid('Principal cycle');
    const work = [{ parent, targets }];
    while (work.length) {
      const { parent, targets } = work.pop(),
        prefix = pairs(parent),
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
      if (!changed.length) continue;
      for (const p of await parentsOf(parent)) work.push({ parent: p, targets: changed });
    }
  }
  async function change(tx, input, enrolled) {
    assertJson(input);
    if (!input || typeof input !== 'object' || Array.isArray(input)) invalid('Expected principal edits');
    const { put = [], remove = [] } = cloneData(input);
    if (
      Object.keys(input).some(k => !['put', 'remove'].includes(k)) ||
      !Array.isArray(put) ||
      !Array.isArray(remove)
    )
      invalid('Expected principal edits');
    await authority(tx);
    const updates = new Map(),
      review = new Set(enrolled ? [enrolled] : []),
      drop = new Set(remove);
    for (const node of put) {
      normalizePrincipal(catalog, node);
      if (
        node.id === tenant
          ? node.kind !== 'tenant' || !node.active || node.parents.length
          : node.kind === 'tenant' || !node.parents.length
      )
        invalid('Expected one active tenant root and connected principals');
      updates.set(node.id, node);
    }
    for (const id of remove) updates.set(decodeDomain('id', id), undefined);
    if (updates.size !== put.length + remove.length || drop.has(tenant))
      invalid('Duplicate edit or tenant removal');
    for (const id of remove) {
      if ((await tx.scan({ prefix: ownerPrefix(catalog, tenant, id), limit: 1 })).length)
        invalid('Cannot remove an owner with records');
    }
    // The working parent sets track the exact topology at each propagation
    // step. Publish final rows together so references can point forward.
    const deletions = [],
      additions = [],
      working = new Map();
    const ids = [...updates.keys()],
      rows = await readBatches(tx, ids.map(key));
    for (const [i, id] of ids.entries()) {
      const next = updates.get(id),
        old = rows[i] === undefined ? undefined : principal(id, rows[i]);
      if (!next && (!old || (await tx.get(credentialKey(id)))))
        invalid('Disable enrolled users instead of removing them');
      if (old && next && old.kind !== next.kind) invalid('Principal kind is immutable');
      if (old && next && same(old, next)) continue;
      const parents = new Set(old?.parents),
        wanted = new Set(next?.parents);
      working.set(id, parents);
      for (const p of parents) if (!wanted.has(p)) deletions.push([p, id]);
      for (const p of wanted) if (!parents.has(p)) additions.push([p, id]);
      if (next?.kind === 'user') review.add(id);
      if (
        old &&
        old.kind !== 'user' &&
        (old.active !== next?.active || old.grants.admin !== next?.grants.admin)
      ) {
        const prefix = incomingPrefix(principals, tenant, id);
        for (const { value } of await space(tx).scan({ prefix })) review.add(value.sourceId);
      }
    }
    const parentsOf = async id => working.get(id) ?? principal(id, await tx.get(key(id))).parents;
    for (const [parent, child] of deletions) {
      working.get(child).delete(parent);
      await propagate(tx, parent, child, -1, parentsOf);
    }
    for (const [parent, child] of additions) {
      if (drop.has(parent) || (!updates.has(parent) && !(await tx.get(key(parent))))) invalid('Unknown parent');
      await propagate(tx, parent, child, 1, parentsOf);
      working.get(child).add(parent);
    }
    if (working.size) {
      const changes = [...working.keys()].map(id =>
        drop.has(id) ? { type: 'delete', id } : putPrincipal(updates.get(id)),
      );
      try {
        await mutateInTransaction(space(tx), principals, tenant, changes);
      } catch (error) {
        if (error.code === 'DELETE_RESTRICTED') invalid('Cannot orphan a principal');
        throw error;
      }
    }
    for (const actor of review) {
      if (drop.has(actor) || !(await tx.get(credentialKey(actor)))) continue;
      const k = admins + canonical(actor),
        current = await tx.get(k);
      const admin =
        (await user(tx, actor)) &&
        (await resolveRequestAuthority(tx, catalog, { tenant, actor }, authority)).grants.admin;
      if (admin && !current) await tx.set(k, actor);
      if (!admin && current) await tx.delete(k);
    }
    if (!(await tx.scan({ prefix: admins, limit: 1 })).length)
      invalid('Retain an enrolled active administrator');
    return { addedEdges: additions.length, removedEdges: deletions.length };
  }
  return { initialize, authority, user, resolve, change, check };
}
