import { prepareCatalog, projectRecord } from './catalog.mjs';
import { createMemoryStore } from './memory.mjs';
import { resolveIndex } from './index-declaration.mjs';
import { bestInPrefix, editPartition, partitionEdits, readRoot, treeAggregate } from './tree.mjs';
import { treeReadWindow } from './read-window.mjs';
import { canonical, fail } from './values.mjs';

// The same AVL implementation indexes the durable roots in volatile storage.
// Empty resource names are reserved for the combined view.
const invalid = () => fail('INVALID_SCHEDULE', 'Expected a pure runtime projection onto declared indexes');
const aggregate = (monoid, input) => ({ monoid, input });
const maximum = BigInt(Number.MAX_SAFE_INTEGER);

function dispatchIndex(fields) {
  const index = ['Schedule', ['resource'], ['wake', ...fields, 'turn']];
  if (
    new Set(index[2]).size !== index[2].length ||
    fields.includes('resource') ||
    fields.some(name => typeof name !== 'string' || !name)
  )
    invalid();
  const runtime = prepareCatalog({
    name: 'root-schedule',
    version: '1',
    models: {
      Schedule: {
        schema: { type: 'object', properties: {}, additionalProperties: false },
        indexes: [
          {
            version: '1',
            partitionFields: index[1],
            orderFields: index[2],
            roles: { resource: 'string', ...Object.fromEntries(index[2].map(key => [key, 'integer'])) },
            inputs: { groups: 'integer', count: 'integer', due: 'integer', wake: 'integer', score: 'integer' },
            aggregates: {
              groups: aggregate('sum', 'groups'),
              count: aggregate('sum', 'count'),
              nextDue: aggregate('min', 'due'),
              wake: aggregate('min', 'wake'),
              best: aggregate('min', 'score'),
            },
          },
        ],
      },
    },
  });
  const scope = resource => ({ tenant: 'runtime', index, partition: [resource] });
  return { runtime, scope, upper: fields.map(() => maximum) };
}
const standard = dispatchIndex(['priority']);

export function rootIndexes(projection, dispatchOrder) {
  if (
    dispatchOrder !== undefined &&
    (!Array.isArray(dispatchOrder?.fields) ||
      typeof dispatchOrder.project !== 'function' ||
      Object.keys(dispatchOrder).length !== 2)
  )
    invalid();
  const rank = dispatchOrder?.project;
  const { runtime, scope, upper: rankUpper } = rank ? dispatchIndex([...dispatchOrder.fields]) : standard;
  const { catalog, model, project } = projection ?? {};
  if (projection !== undefined) {
    const spec = catalog?.models?.[model];
    if (
      !spec?.memberships?.length ||
      typeof project !== 'function' ||
      spec.references.length ||
      spec.uniqueness.length ||
      spec.calculations.length ||
      spec.managed ||
      spec.paths.length ||
      spec.windows.length ||
      spec.transitions ||
      spec.memberships.some(
        ({ view }) => !catalog.indexes[view] || catalog.views[view].contract.validators.length,
      )
    )
      invalid();
  }
  const bySource = new Map();
  let memory = createMemoryStore();
  let turn = 0n;

  // The rank and analytics callbacks receive separate detached snapshots.
  // Eligibility and membership remain facts of the durable queue.
  function plan(group, root) {
    const previous = group.row;
    if (!root) return previous ? { group } : undefined;
    const nextDue = root.aggregates[group.due];
    if (typeof nextDue !== 'bigint') fail('INVALID_SCHEDULE', 'A nonempty queue needs a minimum due time');
    const wake = nextDue > group.retryAt ? nextDue : group.retryAt,
      count = BigInt(root.size);
    const snapshot = () =>
      structuredClone({
        tenant: group.scope.tenant,
        resource: group.resource,
        index: group.index,
        partition: group.scope.partition,
        priority: group.priority,
        count,
        nextDue,
        wake,
        aggregates: root.aggregates,
      });
    const signature = (project || rank) && canonical(root.aggregates);
    let same =
      previous &&
      !group.ran &&
      previous.contributions.count === count &&
      previous.contributions.nextDue === nextDue &&
      previous.order[0] === wake;
    if (same && signature === previous.signature) return;
    // The time prefix keeps eligibility and wakeups searchable. Only the
    // intervening ranks are host-selected. Equal ranks rotate by turn.
    const values = rank ? rank(snapshot()) : [group.priority];
    if (!Array.isArray(values) || values.length !== rankUpper.length) invalid();
    const ranks = Array.from(values, value => {
      if (!Number.isSafeInteger(value) && (typeof value !== 'bigint' || value < -maximum || value > maximum))
        invalid();
      return BigInt(value);
    });
    same = same && ranks.every((value, i) => previous.order[i + 1] === value);
    const order = same ? previous.order : [wake, ...ranks, ++turn];
    // All rank components are bounded signed integers. One radix step
    // exceeds their full span, preserving the exact lexicographic order.
    const best = ranks.reduce((score, value) => score * (2n * maximum + 1n) + value, 0n);
    const row = {
      sourceId: group.source,
      slot: 'root',
      order,
      contributions: { groups: 1n, count, nextDue, wake, best },
      signature,
    };
    if (project) {
      const data = project(snapshot());
      // Use a stable identity for ties in order-sensitive user folds, even
      // when the directory returns its entries in a different order.
      row.extra =
        data === undefined
          ? []
          : projectRecord(catalog, {
              tenant: 'runtime',
              owner: group.scope.tenant,
              model,
              id: group.id,
              createdAt: '0',
              data,
            });
    }
    return { group, row, same };
  }
  async function apply(target, changes) {
    const schedules = new Map(),
      custom = project && partitionEdits(catalog);
    for (const { group, row, same } of changes) {
      if (!same)
        for (const resource of ['', group.resource]) {
          if (!schedules.has(resource)) schedules.set(resource, { before: [], after: [] });
          const batch = schedules.get(resource);
          if (group.row) batch.before.push(group.row);
          if (row) batch.after.push(row);
        }
      custom?.add(group.row?.extra ?? [], row?.extra ?? []);
    }
    await target.transact(async tx => {
      for (const [resource, { before, after }] of schedules)
        await editPartition(tx, runtime, scope(resource), before, after);
      await custom?.apply(tx);
    });
  }
  async function publish(changes) {
    if (!changes.length) return;
    await apply(memory, changes);
    for (const { group, row } of changes) {
      group.row = row;
      group.ran = false;
      if (row) bySource.set(group.source, group);
      else {
        bySource.delete(group.source);
        group.retryAt = 0n;
      }
    }
  }
  const summary = resource =>
    memory.read(async tx => {
      const root = await readRoot(tx, runtime, scope(resource));
      if (!root) return { groups: 0, count: 0n, nextDue: null, wake: null };
      const { count, nextDue, wake } = root.aggregates;
      return { groups: root.size, count, nextDue, wake };
    });
  const demand = (resource, now) =>
    memory.read(async tx => {
      const upper = { value: [now, ...rankUpper, turn] };
      const { groups, count } = await treeAggregate(tx, runtime, scope(resource), { upper });
      return { readyGroups: Number(groups), queuedInReadyGroups: count };
    });
  async function eligible(resource, now, limit) {
    const upper = { value: [now, ...rankUpper, turn] };
    const rows = await memory.read(tx => bestInPrefix(tx, runtime, scope(resource), upper, 'best', limit));
    return rows.map(node => bySource.get(node.sourceId));
  }
  async function first(resource, limit) {
    if (!Number.isSafeInteger(limit) || limit < 1) invalid();
    const { occurrences } = await memory.read(tx =>
      treeReadWindow(tx, runtime, scope(resource), {
        ranks: { start: 0, end: limit },
        limits: {
          maxNodes: 100000,
          maxBatches: 10000,
          maxBytes: 16 * 1024 * 1024,
          maxOutput: limit,
          batchKeys: 64,
        },
      }),
    );
    return occurrences.map(o => bySource.get(o.sourceId));
  }
  function customScope({ index, partition }) {
    if (!project) invalid();
    return { tenant: 'runtime', view: resolveIndex(catalog, index).view, partition };
  }
  return {
    plan,
    publish,
    summary,
    demand,
    eligible,
    first,
    close() {
      bySource.clear();
      memory = undefined;
    },
    aggregate: query => memory.read(tx => treeAggregate(tx, catalog, customScope(query), query.range)),
    window: (query, options) => memory.read(tx => treeReadWindow(tx, catalog, customScope(query), options)),
  };
}
