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

export async function chargeSharedQuota(tx, resolve, effect, attemptId, now) {
  const {
    tenant,
    data: { provider, credentialId },
  } = effect;
  const rule = resolve({ tenant, provider, credentialId });
  if (rule === null) return;
  assertJson(rule);
  if (
    !rule ||
    !Number.isSafeInteger(rule.limit) ||
    rule.limit < 1 ||
    !Number.isSafeInteger(rule.windowMs) ||
    rule.windowMs < 1 ||
    Object.keys(rule).length !== 3
  )
    fail('INVALID_QUOTA', 'Invalid shared provider quota');
  const account = 'account:' + fingerprint(decodeDomain('id', rule.id));
  const policy = { limit: String(rule.limit), windowMs: String(rule.windowMs) };
  const put = (model, id, data) => ({
    type: 'put',
    record: { tenant: scope, owner: account, createdAt: String(now), id, model, data },
  });
  const space = records(tx),
    old = await space.get(sourceKey(scope, account));
  const charges = [];
  if (old === undefined) charges.push(put('Account', account, policy));
  else if (old?.model !== 'Account' || canonical(old.data) !== canonical(policy))
    fail('QUOTA_MISMATCH', 'Workers must agree on the shared account policy');
  const id = 'start:' + fingerprint([tenant, attemptId]);
  if ((await space.get(sourceKey(scope, id))) !== undefined)
    fail('CORRUPT_STATE', 'Duplicate shared quota charge');
  charges.push(put('Charge', id, { account, ...policy }));
  try {
    await mutateInTransaction(space, catalog, scope, charges);
  } catch (error) {
    if (error.code === 'RATE_LIMIT') error.retryMs = rule.windowMs;
    throw error;
  }
}

export const checkSharedQuotas = store =>
  checkStore({ read: fn => store.read(tx => fn(records(tx))) }, catalog, scope);
