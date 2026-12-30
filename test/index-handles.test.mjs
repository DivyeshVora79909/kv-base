import test from 'node:test';
import assert from 'node:assert/strict';
import * as kv from '../src/index.mjs';
import { rootKey } from '../src/keys.mjs';

const tenant = 'shop';
const field = field => ({ field });
const schema = (...names) => ({
  type: 'object', required: names, additionalProperties: false,
  properties: Object.fromEntries(names.map(n => [n, { type: 'string' }])),
});
const ref = (field, target) => ({ slot: field, field, targets: [target], many: false, onDelete: 'reject' });
const data = (model, id, fields) => ({
  type: 'put', record: { tenant, owner: 'shop', model, id, createdAt: '0', data: fields },
});
const binding = (value = 'amount') => ({
  partition: [field('invoiceId')], order: [field('at')], inputs: { x: field(value) }, onMissing: 'reject',
});
const shape = (monoid = 'sum') => ({
  version: '1', origin: true, partitionFields: ['invoice'], orderFields: ['at'],
  roles: { invoice: 'id', at: 'integer' }, inputs: { x: 'integer' },
  aggregates: { total: { monoid, input: 'x' } },
});
function models(indexes) {
  const charge = () => ({
    schema: schema('invoiceId', 'amount', 'at'), references: [ref('invoiceId', 'Invoice')],
  });
  return {
    name: 'orders', version: '1',
    models: { Invoice: { schema: schema(), indexes }, Tax: charge(), Fee: charge() },
  };
}
const declare = (memberships, monoid) => kv.defineIndex('Invoice', { ...shape(monoid), memberships });

test('handles / same dimensions select independent participants, monoids and mapped fields', async () => {
  const tax = declare({ Tax: [binding()] });
  const amount = declare({ Tax: [binding()], Fee: [binding()] });
  const minimum = declare({ Tax: [binding()], Fee: [binding()] }, 'min');
  const times = declare({ Tax: [binding('at')], Fee: [binding('at')] });
  const handles = [tax, amount, minimum, times];
  assert.equal(new Set(handles.map(h => kv.indexId(h.index))).size, handles.length);
  const catalog = kv.prepareCatalog(models(handles));
  const e = kv.createEngine({ store: kv.createMemoryStore(), catalog, tenant });
  const read = handle => e.read(tx => kv.treeAggregate(tx, catalog, { tenant, index: handle.index, partition: ['a'] }))
    .then(row => row.total);
  await e.mutate([
    data('Invoice', 'a', {}),
    data('Tax', 't', { invoiceId: 'a', amount: '7', at: '10' }),
    data('Fee', 'f', { invoiceId: 'a', amount: '3', at: '20' }),
  ]);
  assert.deepEqual(await Promise.all(handles.map(read)), [7n, 10n, 3n, 30n]);
  await assert.rejects(e.mutate([{ type: 'delete', id: 'a' }]), { code: 'DELETE_RESTRICTED' });
  await e.check();
});

test('handles / declaration order, object keys and contributor order leave the physical IDs and manifest stable', () => {
  const a = declare({ Tax: [binding()], Fee: [binding()] });
  const b = declare({ Tax: [binding()] });
  const reversed = kv.defineIndex('Invoice', {
    memberships: { Fee: [binding()], Tax: [binding()] },
    ...Object.fromEntries(Object.entries(shape()).reverse()),
  });
  assert.deepEqual(a.index, reversed.index);
  const left = kv.prepareCatalog(models([a, b]));
  const right = kv.prepareCatalog(JSON.parse(JSON.stringify(models([b, reversed]))));
  assert.equal(left.identity, right.identity);
  const scope = { tenant, index: a.index, partition: ['origin'] };
  assert.equal(rootKey(left, scope), rootKey(right, scope));
  assert.ok(Object.isFrozen(a.memberships.Tax[0].partition));
});

test('handles / stale mapping, extra manual bindings, duplicate declarations and missing participants fail closed', () => {
  const tax = declare({ Tax: [binding()] });
  const bad = structuredClone(tax);
  bad.memberships.Tax[0].inputs.x = field('at');
  const extra = models([tax]);
  extra.models.Tax.memberships = [{ ...binding(), slot: 'other', index: tax.index }];
  for (const def of [models([bad]), extra, models([tax, tax]), models([declare({ Absent: [binding()] })])])
    assert.throws(() => kv.prepareCatalog(def), { code: 'INVALID_CATALOG' });
});

test('explicit origins reject polymorphic, free-form and inconsistent ID roles', () => {
  const index = ['Invoice', ['invoice'], ['at']];
  const ambiguous = models([shape()]);
  ambiguous.models.Tax.references[0].targets.push('Fee');
  ambiguous.models.Tax.memberships = [{ ...binding(), slot: 'line', index }];
  const arbitrary = models([shape()]);
  arbitrary.models.Invoice.memberships = [{
    ...binding(), slot: 'line', index, order: [{ header: 'createdAt' }],
    partition: [{ header: 'owner' }], inputs: { x: { constant: '1' } },
  }];
  const mixed = models([{
    ...shape(), partitionFields: ['invoice', 'second'], roles: { ...shape().roles, second: 'id' },
  }]);
  for (const name of ['Tax', 'Fee']) {
    const partition = [field('invoiceId'), { header: 'owner' }];
    mixed.models[name].memberships = [{
      ...binding(), partition: name === 'Tax' ? partition : partition.reverse(),
      slot: 'line', index: ['Invoice', ['invoice', 'second'], ['at']],
    }];
  }
  for (const def of [ambiguous, arbitrary, mixed])
    assert.throws(() => kv.prepareCatalog(def), { code: 'INVALID_CATALOG' });
});

test('handles / a typed ancestor moves a grandchild between origin partitions', async () => {
  const hop = { reference: 'taxId', target: 'Tax' };
  const indirect = { ...binding(), partition: [{ path: [hop], field: 'invoiceId' }] };
  const origin = declare({ Fee: [indirect], Tax: [binding()] });
  const def = models([origin]);
  def.models.Fee = { schema: schema('taxId', 'at', 'amount'), references: [ref('taxId', 'Tax')] };
  const catalog = kv.prepareCatalog(def);
  const e = kv.createEngine({ tenant, catalog, store: kv.createMemoryStore() });
  const tax = invoiceId => data('Tax', 'line', { invoiceId, amount: '5', at: '10' });
  const balance = id => e.read(tx => kv.treeAggregate(tx, catalog, { tenant, index: origin.index, partition: [id] }))
    .then(row => row.total);
  await e.mutate([data('Invoice', 'a', {}), data('Invoice', 'b', {}), tax('a'),
    data('Fee', 'extra', { taxId: 'line', amount: '3', at: '11' })]);
  assert.equal(await balance('a'), 8n);
  await e.mutate([tax('b')]);
  assert.equal(await balance('a'), 0n);
  assert.equal(await balance('b'), 8n);
  await e.check();
});

test('handles / stable occurrence slots survive reordering within a participant', () => {
  const a = { ...binding(), slot: 'one' }, b = { ...binding('at'), slot: 'two' };
  const left = declare({ Tax: [a, b] });
  const right = declare({ Tax: [b, a] });
  assert.deepEqual(left.index, right.index);
  assert.equal(kv.prepareCatalog(models([left])).identity, kv.prepareCatalog(models([right])).identity);
  assert.throws(() => declare({ Tax: [binding(), binding()] }), { code: 'INVALID_CATALOG' });
});

test('handles / using a model template twice keeps generated contributions separate', () => {
  const tax = declare({ Tax: [binding()] });
  const fee = declare({ Fee: [binding()] });
  const def = models([tax, fee]);
  def.models.Fee = def.models.Tax;
  const catalog = kv.prepareCatalog(def);
  assert.deepEqual(catalog.models.Tax.memberships.map(m => m.view), [kv.indexId(tax.index)]);
  assert.deepEqual(catalog.models.Fee.memberships.map(m => m.view), [kv.indexId(fee.index)]);
});
