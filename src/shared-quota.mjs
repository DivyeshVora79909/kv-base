import { prepareCatalog } from './catalog.mjs';
import { checkStore } from './check.mjs';
import { defineWindow } from './constraints.mjs';
import { sourceKey } from './keys.mjs';
import { mutateInTransaction } from './mutate.mjs';
import { namespace } from './namespace.mjs';
import { assertJson, canonical, decodeDomain, fail, fingerprint } from './values.mjs';

// Private rows in the same store transaction as the provider start. Only
// workers using the same external account share a rolling window.
const scope = 'provider',
  records = tx => namespace(tx, 'shared-quota/');
const text = { type: 'string', minLength: 1 };
const schema = properties => ({
  type: 'object',
  properties,
  additionalProperties: false,
  required: Object.keys(properties),
});
const limits = { limit: text, windowMs: text };
const window = defineWindow({
  model: 'Charge',
  slot: 'start',
  partition: [{ field: 'account' }],
  max: { field: 'limit' },
  duration: { field: 'windowMs' },
});
const catalog = prepareCatalog({
  name: 'shared-quota',
  version: '1',
  models: {
    Account: { schema: schema(limits) },
    Charge: {
      schema: schema({ account: text, ...limits }),
      ...window.declaration,
      references: [
        { slot: 'account', field: 'account', targets: ['Account'], many: false, onDelete: 'reject' },
      ],
    },
  },
});

function partition(rule, tenant, owner) {
  if (
    !rule ||
    typeof rule !== 'object' ||
    Array.isArray(rule) ||
    !Number.isSafeInteger(rule.limit) ||
    rule.limit < 1 ||
    !Number.isSafeInteger(rule.windowMs) ||
    rule.windowMs < 1 ||
    Object.keys(rule).some(name => !['id', 'scope', 'limit', 'windowMs'].includes(name))
  )
    fail('INVALID_QUOTA', 'Invalid quota policy');
  // The server derives owner and tenant from the stored intent. Account IDs
  // deliberately span tenants. The other partition types never can.
  const id = rule.id === undefined ? null : decodeDomain('id', rule.id);
  switch (rule.scope === undefined ? 'account' : rule.scope) {
    case 'account':
      if (id !== null) return 'account:' + fingerprint(id);
      break;
    case 'tenant':
      return 'tenant:' + fingerprint([tenant, id]);
    case 'owner':
      return 'owner:' + fingerprint([tenant, owner, id]);
  }
  fail('INVALID_QUOTA', 'Invalid quota partition');
}

export async function chargeSharedQuota(tx, resolve, effect, attemptId, now) {
  const {
    tenant,
    owner,
    data: { provider, credentialId },
  } = effect;
  const selection = resolve({ tenant, provider, credentialId });
  if (selection === null) return;
  assertJson(selection);
  const rules = Array.isArray(selection) ? selection : [selection];
  const accounts = rules.map(rule => partition(rule, tenant, owner));
  if (!accounts.length || new Set(accounts).size !== accounts.length)
    fail('INVALID_QUOTA', 'Expected distinct quota policies');
  const space = records(tx),
    charges = [];
  const ids = accounts.map(account => 'start:' + fingerprint([tenant, attemptId, account]));
  const existing = await space.getMany([...accounts, ...ids].map(id => sourceKey(scope, id)));
  for (const [i, account] of accounts.entries()) {
    const rule = rules[i],
      old = existing[i];
    const policy = { limit: String(rule.limit), windowMs: String(rule.windowMs) };
    const put = (model, id, data) => ({
      type: 'put',
      record: { tenant: scope, owner: account, createdAt: String(now), id, model, data },
    });
    if (old === undefined) charges.push(put('Account', account, policy));
    else if (old?.model !== 'Account' || !samePolicy(old, account, policy))
      fail('QUOTA_MISMATCH', 'Workers must agree on the quota policy');
    if (existing[accounts.length + i] !== undefined) fail('CORRUPT_STATE', 'Duplicate quota charge');
    charges.push(put('Charge', ids[i], { account, ...policy }));
  }
  await mutateInTransaction(space, catalog, scope, charges);
}

function samePolicy(row, id, policy) {
  return row.id === id && row.owner === id && row.tenant === scope && canonical(row.data) === canonical(policy);
}
export const checkSharedQuotas = store =>
  checkStore({ read: fn => store.read(tx => fn(records(tx))) }, catalog, scope);
