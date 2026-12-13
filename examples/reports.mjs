// One catalog, a local job and a rolling per-owner admission rule.
// The HTTP client only supplies id, model and data. The service supplies
// owner and creation time. Only the worker can change the report state.
import { defineQueue, defineWindow, prepareCatalog } from '../src/index.mjs';

const work = defineQueue({ model: 'Report', group: 'format', states: ['queued'] });
const rate = defineWindow({
  model: 'Report',
  slot: 'submissions',
  partition: [{ header: 'owner' }],
  duration: { constant: '60000' },
  max: { constant: '3' },
});

export const reportCatalog = prepareCatalog({
  name: 'reports',
  version: '1',
  models: {
    Report: {
      access: true,
      http: 'write',
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          format: { enum: ['summary'] },
          state: { enum: ['queued', 'ready'] },
          dueAt: { type: 'string', pattern: '^(0|[1-9][0-9]*)$' },
          values: { type: 'array', items: { type: 'integer' }, maxItems: 1000 },
          total: { type: 'string' },
        },
        required: ['format', 'state', 'dueAt', 'values'],
        if: { properties: { state: { const: 'queued' } } },
        then: { properties: { total: false } },
        else: { required: ['total'], properties: { total: { type: 'string' } } },
      },
      transitions: { field: 'state', initial: ['queued'], allow: { queued: ['ready'] } },
      indexes: [...work.declaration.indexes, ...rate.declaration.indexes],
      memberships: [...work.declaration.memberships, ...rate.declaration.memberships],
    },
  },
});

export function reportQueues({ engine, clock, checkFence }) {
  return work
    .worker({
      engine,
      clock,
      checkFence,
      groups: ['summary'],
      process({ data }) {
        const total = data.values.reduce((sum, value) => sum + BigInt(value), 0n);
        return { data: { ...data, state: 'ready', total: String(total) } };
      },
    })
    .subscriptions();
}

export function enrollment(tenant, password) {
  return {
    tenant,
    principals: [
      { id: tenant, kind: 'tenant', parents: [], active: true, grants: { admin: false, resources: {} } },
      {
        id: 'operator',
        kind: 'user',
        parents: [tenant],
        active: true,
        grants: { admin: true, resources: { Report: ['create', 'read'] } },
      },
    ],
    credentials: [{ actor: 'operator', password }],
  };
}
