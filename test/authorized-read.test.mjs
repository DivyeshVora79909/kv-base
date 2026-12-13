import test from 'node:test';
import assert from 'node:assert/strict';
import { prepareCatalog } from '../src/catalog.mjs';
import { prepareAuthority } from '../src/authority.mjs';
import { createMemoryStore } from '../src/memory.mjs';
import { mutate } from '../src/mutate.mjs';
import { checkStore } from '../src/check.mjs';
import { readAuthorized, readIncomingAuthorized } from '../src/authorized-read.mjs';
import { sourceKey, incomingPrefix, nodeKey, rootKey } from '../src/keys.mjs';
import { treeAggregate } from '../src/tree.mjs';

const integer = { type: 'string', pattern: '^(0|-?[1-9][0-9]*)$' };
const named = { type: 'object', properties: { name: { type: 'string' } }, required: ['name'], additionalProperties: false };
const index = ['Entry', ['account','owner','active'], ['effective']];
function definition() {
  return {
    name: 'authorized-read-witness', version: '1',
    models: {
      Entry: {
        schema: { type: 'object', additionalProperties: false, properties: {
          account: { type: 'string' }, active: { type: 'boolean' }, effective: integer,
          amount: integer, label: { type: 'string' }, target: { type: 'string' },
          links: { type: 'array', items: { type: 'string' } },
        }, required: ['account', 'active', 'effective', 'amount', 'label'] },
        indexes: [{version:'1', partitionFields:index[1], orderFields:index[2],
          roles:{account:'string',owner:'id',active:'boolean',effective:'integer'},
          inputs:{amount:'integer'}, aggregates:{total:{monoid:'sum',input:'amount'}}}],
        memberships: [{ slot: 'main', index, partition: [{ field: 'account' }, { header: 'owner' }, { field: 'active' }], order: [{ field: 'effective' }], inputs: { amount: { field: 'amount' } }, onMissing: 'reject' }],
        references: [
          { slot: 'target', field: 'target', targets: ['Anchor', 'Secret'], many: false, onDelete: 'reject' },
          { slot: 'links', field: 'links', targets: ['Anchor'], many: true, onDelete: 'reject' },
        ],
        access: true,
      },
      Anchor: { schema: named, access: true },
      Secret: { schema: named },
    },
  };
}
function graph(tenant = 't') {
  const principal = (id, kind, parents, resources = {}, admin = false) => ({ id, kind, parents, active: true, grants: { admin, resources } });
  return { tenant, principals: [
    principal(tenant, 'tenant', []), principal('administrator', 'user', [tenant], {}, true),
    principal('g', 'group', [tenant], { Entry: ['read'], Anchor: ['read'] }),
    principal('u', 'user', ['g']), principal('d', 'user', ['u']),
    principal('x', 'user', ['g']), principal('without-grants', 'user', [tenant]),
  ] };
}
const context = { tenant: 't', actor: 'u' };
const query = { model: 'Entry', index, partition: ['book', true], limit: 100 };
const record = (id, owner, effective, data = {}, tenant = 't') => ({ id, tenant, owner, model: 'Entry', createdAt: '0', data: { account: 'book', active: true, effective: String(effective), amount: '1', label: id, target: 'anchor', ...data } });
const anchor = (id = 'anchor', owner = 'u', model = 'Anchor', tenant = 't') => ({ id, tenant, owner, model, createdAt: '0', data: { name: id } });
function records(tenant = 't') {
  return [anchor('anchor', 'u', 'Anchor', tenant), anchor('hidden-anchor', 'x', 'Anchor', tenant), anchor('secret-anchor', 'u', 'Secret', tenant),
    record('A', 'u', -3, { links: ['anchor', 'anchor'] }, tenant),
    record('z', 'g', 2, { links: ['anchor'] }, tenant),
    record('é', 'd', 2, {}, tenant), record('😀', 'u', 2, {}, tenant),
    record('late', 'g', '9007199254740993123456789', {}, tenant),
    record('later', 'd', '9007199254740993123456790', {}, tenant),
    record('hidden-first', 'x', -100, { amount: '900', links: ['anchor'] }, tenant),
    record('hidden-last', tenant, '99999999999999999999999999999', {}, tenant),
    record('other-book', 'u', -200, { account: 'elsewhere' }, tenant),
    record('inactive-partition', 'u', -300, { active: false }, tenant),
  ];
}
async function fixture(input = records(), declaration = definition()) {
  const catalog = prepareCatalog(declaration), store = createMemoryStore();
  await mutate(store, catalog, 't', input.map(record => ({ type: 'put', record })));
  const prepared = prepareAuthority(catalog, graph());
  return { catalog, store, input, options: { getAuthority: async () => prepared } };
}
const textCompare = (a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b));
const compare = (a, b) => {
  const x = BigInt(a.data.effective), y = BigInt(b.data.effective);
  return x < y ? -1 : x > y ? 1 : textCompare(a.id, b.id);
};
// This witness uses declared fixture facts directly. It deliberately does not use
// permits, projectRecord, sourceOracle, range helpers, or any stored index state.
function expected(input, request = query) {
  return input.filter(row => row.tenant === 't' && row.model === 'Entry'
    && ['u', 'd', 'g'].includes(row.owner)
    && row.data.account === request.partition[0] && row.data.active === request.partition[1])
    .sort(compare).filter(row => {
      for (const side of ['lower', 'upper']) {
        const bound = request.range?.[side];
        if (!bound) continue;
        const x = BigInt(row.data.effective), y = BigInt(bound.value[0]);
        let c = x < y ? -1 : x > y ? 1 : 0;
        if (!c && Object.hasOwn(bound, 'sourceId')) c = textCompare(row.id, bound.sourceId) || textCompare('main', bound.slot);
        if (side === 'lower' ? c < 0 || (c === 0 && bound.inclusive === false) : c > 0 || (c === 0 && bound.inclusive === false)) return false;
      }
      return true;
    }).slice(0, request.limit);
}
const read = (f, request = query, options = {}) => readAuthorized(f.store, f.catalog, context, request, { ...f.options, ...options });
const incoming = (f, request = {}, options = {}) => readIncomingAuthorized(f.store, f.catalog, context,
  { targetId: 'anchor', model: 'Entry', slot: 'target', limit: 100, ...request }, { ...f.options, ...options });

test('authorized owner merge matches independent source filtering, exact ties and composite cuts', async () => {
  const f = await fixture();
  const requests = [query, { ...query, limit: 0 }, { ...query, limit: 1 }, { ...query, limit: 4 },
    { ...query, partition: ['elsewhere', true] }, { ...query, partition: ['book', false] },
    { ...query, partition: ['absent', true] },
    { ...query, range: { lower: { value: ['2'] }, upper: { value: ['2'] } } },
    { ...query, range: { lower: { value: ['2'], sourceId: 'z', slot: 'main', inclusive: false }, upper: { value: ['9007199254740993123456789'] } } },
    { ...query, range: { lower: { value: ['3'] }, upper: { value: ['-1'] } } },
  ];
  for (const request of requests) for (const batchSize of [1, 2, 32]) {
    assert.deepEqual(await read(f, request, { batchSize }), { records: expected(f.input, request) });
  }
  await checkStore(f.store, f.catalog, 't');
});

test('authorized pages track independently modeled payload, order, owner and lifetime history', async () => {
  const rows = [anchor(), ...Array.from({ length: 150 }, (_, index) => record(
    `history-${String(index).padStart(3, '0')}`, ['u', 'd', 'g', 'x', 't'][index % 5],
    index % 29 === 0 ? '9007199254740993123456789' : String(index % 17 - 8),
    { account: index % 7 === 0 ? 'elsewhere' : 'book', active: index % 11 !== 0, amount: String(index - 50) },
  ))];
  const f = await fixture(rows), facts = new Map(rows.map(row => [row.id, structuredClone(row)]));
  const requests = [
    ...[0, 1, 7, 35, 200].map(limit => ({ ...query, limit })),
    { ...query, range: { lower: { value: ['-3'] }, upper: { value: ['4'], inclusive: false } } },
    { ...query, limit: 9, range: { lower: { value: ['2'], sourceId: 'history-025', slot: 'main', inclusive: false } } },
    { ...query, range: { lower: { value: ['9007199254740993123456788'] } } },
    { ...query, partition: ['elsewhere', true], limit: 19 },
  ];
  async function compareSnapshot() {
    for (const request of requests) assert.deepEqual((await read(f, request, { batchSize: 3 })).records, expected([...facts.values()], request));
  }
  async function apply(commands) {
    await mutate(f.store, f.catalog, 't', commands);
    for (const command of commands) {
      if (command.type === 'delete') facts.delete(command.id);
      else facts.set(command.record.id, structuredClone(command.record));
    }
    await compareSnapshot();
  }
  await compareSnapshot();
  await apply(Array.from({ length: 35 }, (_, index) => {
    const row = structuredClone(facts.get(`history-${String(index).padStart(3, '0')}`));
    row.data.label = `payload revision ${index}`;
    if (index % 2 === 0) row.data.effective = String(BigInt(row.data.effective) + 11n);
    return { type: 'put', record: row };
  }));
  await apply(Array.from({ length: 40 }, (_, offset) => {
    const row = structuredClone(facts.get(`history-${String(offset + 40).padStart(3, '0')}`));
    row.owner = ['u', 'd', 'g'].includes(row.owner) ? 'x' : 'd';
    return { type: 'put', record: row };
  }));
  await apply([
    ...Array.from({ length: 15 }, (_, index) => ({ type: 'delete', id: `history-${String(index).padStart(3, '0')}` })),
    ...Array.from({ length: 20 }, (_, index) => ({ type: 'put', record: record(`new-${index}`, ['g', 'x', 'u'][index % 3], String(index % 5 - 2), { label: `new body ${index}` }) })),
  ]);
  await checkStore(f.store, f.catalog, 't');
});

test('shared business summaries retain hidden contributions without disclosing hidden rows or summary values', async () => {
  const declaration = definition();
  const sharedIndex=['Entry',['account'],['effective']];
  declaration.models.Entry.indexes.push({version:'1',partitionFields:sharedIndex[1],orderFields:sharedIndex[2],
    roles:{account:'string',effective:'integer'},inputs:{amount:'integer'},aggregates:{total:{monoid:'sum',input:'amount'}}});
  declaration.models.Entry.memberships.push({ slot: 'shared', index:sharedIndex, partition: [{ field: 'account' }], order: [{ field: 'effective' }], inputs: { amount: { field: 'amount' } }, onMissing: 'reject' });
  const rows = [anchor(), record('visible', 'u', 1, { amount: '7' }), record('hidden-contributor', 'x', 2, { amount: '900000000000000000000', label: 'hidden body' })];
  const f = await fixture(rows, declaration);
  const shared = await f.store.read(tx => treeAggregate(tx, f.catalog, { tenant: 't', index:sharedIndex, partition: ['book'] }));
  assert.equal(shared.total, 900000000000000000007n);
  const page = await read(f);
  assert.deepEqual(page, { records: [rows[1]] });
  assert.deepEqual(await incoming(f), { records: [rows[1]] });
  assert.deepEqual(Object.keys(page), ['records']);
  assert.equal(JSON.stringify(page).includes('hidden'), false);
  assert.equal(JSON.stringify(page).includes('900000000000000000000'), false);
  await checkStore(f.store, f.catalog, 't');
});

test('private source models and missing grants fail closed while relation anchors confer no grant', async () => {
  const f = await fixture();
  await assert.rejects(readAuthorized(f.store, f.catalog, { ...context, actor: 'without-grants' }, query, f.options), { code: 'FORBIDDEN' });
  await assert.rejects(read(f, { ...query, model: 'Secret' }), { code: 'FORBIDDEN' });
  assert.deepEqual(await incoming(f, { targetId: 'hidden-anchor' }), { records: [] });
  assert.deepEqual(await incoming(f, { targetId: 'secret-anchor' }), { records: [] });
  await assert.rejects(incoming(f, { targetId: 'missing-anchor' }), { code: 'FORBIDDEN' });
  assert.deepEqual(Object.keys(await read(f)), ['records']);
  assert.deepEqual(Object.keys(await incoming(f)), ['records']);
});

test('tenant data and catalog authority never cross request boundaries', async () => {
  const f = await fixture();
  const elsewhere = records('other').map(row => row.model === 'Entry' ? { ...row, data: { ...row.data, label: 'OTHER TENANT' } } : row);
  await mutate(f.store, f.catalog, 'other', elsewhere.map(record => ({ type: 'put', record })));
  assert.deepEqual((await read(f)).records, expected(f.input));
  await assert.rejects(readAuthorized(f.store, f.catalog, { tenant: 'other', actor: 'u' }, query, f.options), { code: 'FORBIDDEN' });
  const changed = definition(); changed.version = '2';
  const otherCatalog = prepareCatalog(changed), wrong = prepareAuthority(otherCatalog, graph());
  await assert.rejects(read(f, query, { getAuthority: async () => wrong }));
});

test('each request reloads fixture authority inside its protected snapshot', async () => {
  const f = await fixture(), key = 'fixture-authority/t'; let calls = 0;
  await f.store.transact(tx => tx.set(key, graph()));
  const getAuthority = async tx => { calls++; return prepareAuthority(f.catalog, await tx.get(key)); };
  assert.deepEqual((await read(f, query, { getAuthority })).records, expected(f.input));
  await f.store.transact(async tx => {
    const current = await tx.get(key); current.principals.find(row => row.id === 'g').grants.resources.Entry = [];
    await tx.set(key, current);
  });
  await assert.rejects(read(f, query, { getAuthority }), { code: 'FORBIDDEN' });
  assert.equal(calls, 2);
});

test('cached stream heads avoid repeatedly hydrating unpopped candidates', async () => {
  const rows = [anchor(), ...Array.from({ length: 93 }, (_, index) => record(`s${String(index).padStart(3, '0')}`, ['u', 'd', 'g'][index % 3], index))];
  const f = await fixture(rows), fetched = [];
  const wrapped = { read: callback => f.store.read(tx => callback({ ...tx,
    async getMany(keys) { fetched.push(...keys.filter(key => key.startsWith('source/'))); return tx.getMany(keys); },
    async get(key) { if (key.startsWith('source/')) fetched.push(key); return tx.get(key); },
  })) };
  let metrics;
  const request = { ...query, limit: 17 };
  const result = await readAuthorized(wrapped, f.catalog, context, request, { ...f.options, batchSize: 2, onMetrics: value => { metrics = value; } });
  assert.deepEqual(result.records, expected(rows, request));
  assert.equal(fetched.length, new Set(fetched).size, 'cached heads must not be rehydrated on every merge comparison');
  assert.ok(fetched.length < rows.length - 1, 'bounded page should not hydrate the entire source population');
  assert.equal(metrics.streams, 3);
  assert.ok(metrics.refills > 0);
});

test('finite discovery, stream, candidate, refill, node, batch and byte budgets reject without a partial page', async () => {
  const f = await fixture(); let metrics;
  const result = await read(f, query, { batchSize: 1, onMetrics: value => { metrics = value; } });
  const caps = { maxDiscovery: metrics.discovery, maxStreams: metrics.streams, maxCandidates: metrics.candidates,
    maxRefills: metrics.refills, maxNodeVisits: metrics.nodes, maxBatchCalls: metrics.batches,
    maxReadBytes: metrics.readBytes, maxOutputBytes: metrics.outputBytes };
  assert.deepEqual(await read(f, query, { batchSize: 1, ...caps }), result);
  for (const [key, value] of Object.entries(caps)) {
    assert.ok(value > 0, `${key} must account for work`);
    await assert.rejects(read(f, query, { batchSize: 1, ...caps, [key]: value - 1 }), { code: 'WORK_LIMIT' });
  }
});

test('malformed query and budget controls reject without evaluating getters', async () => {
  const f = await fixture();
  for (const options of [{ maxDiscovery: Infinity }, { maxStreams: -1 }, { maxCandidates: 1.5 },
    { batchSize: 0 }, { maxReadBytes: '5' }, { maxRefills: undefined }, { unknown: true }]) {
    await assert.rejects(read(f, query, options));
  }
  for (const request of [{ ...query, order:'effective' }, {model:'Entry', order:'effective', partition:['book',true], limit:1},
    { ...query, limit: -1 }, { ...query, limit: Infinity }, { ...query, limit: 1.5 },
    { ...query, partition: ['book'] }, { ...query, partition: ['book', 'true'] }, { ...query, range: null }, { ...query, unexpected: true }]) {
    await assert.rejects(read(f, request));
  }
  let calls = 0;
  const options = Object.defineProperty({ ...f.options }, 'maxCandidates', { enumerable: true, get() { calls++; return 10; } });
  await assert.rejects(readAuthorized(f.store, f.catalog, context, query, options));
  assert.equal(calls, 0);
});

test('hydration rejects missing, wrong-key, malformed and mismatched source occurrences', async () => {
  for (const damage of ['missing', 'id', 'tenant', 'model', 'owner', 'order', 'partition', 'contribution', 'shape']) {
    const f = await fixture([anchor(), record('A', 'u', 1)]);
    await f.store.transact(async tx => {
      const key = sourceKey('t', 'A'), source = await tx.get(key);
      if (damage === 'missing') return tx.delete(key);
      if (damage === 'id') source.id = 'impostor';
      if (damage === 'tenant') source.tenant = 'other';
      if (damage === 'model') { source.model = 'Anchor'; source.data = { name: 'impostor' }; }
      if (damage === 'owner') source.owner = 'd';
      if (damage === 'order') source.data.effective = '2';
      if (damage === 'partition') source.data.account = 'different';
      if (damage === 'contribution') source.data.amount = '2';
      if (damage === 'shape') source.data.amount = false;
      await tx.set(key, source);
    });
    await assert.rejects(read(f), { code: 'CORRUPT_STATE' }, damage);
  }
});

test('occurrence slot and source identity corruption cannot disclose an unrelated row', async () => {
  for (const field of ['sourceId', 'slot']) {
    const f = await fixture([anchor(), record('A', 'u', 1)]);
    const scope = { tenant: 't', index, partition: ['book', 'u', true] };
    await f.store.transact(async tx => {
      const root = await tx.get(rootKey(f.catalog, scope)), key = nodeKey(f.catalog, scope, root.head), node = await tx.get(key);
      node[field] = 'anchor'; await tx.set(key, node);
    });
    await assert.rejects(read(f), { code: 'CORRUPT_STATE' });
  }
});

test('reverse relation discovery applies disclosure and deduplicates repeated source slots', async () => {
  const f = await fixture();
  const visible = f.input.filter(row => row.model === 'Entry' && ['u', 'd', 'g'].includes(row.owner) && row.data.target === 'anchor').sort((a, b) => textCompare(a.id, b.id));
  assert.deepEqual(await incoming(f), { records: visible });
  assert.deepEqual(await incoming(f, { limit: 2 }), { records: visible.slice(0, 2) });
  assert.deepEqual(await incoming(f, { slot: 'links' }), { records: visible.filter(row => row.data.links?.includes('anchor')) });
  const empty = anchor('empty');
  await mutate(f.store, f.catalog, 't', [{ type: 'put', record: empty }]);
  assert.deepEqual(await incoming(f, { targetId: 'empty' }), { records: [] });
});

test('reverse discovery budgets include hidden candidates and physical memory scan work', async () => {
  const f = await fixture(); let metrics;
  const result = await incoming(f, {}, { onMetrics: value => { metrics = value; } });
  assert.ok(metrics.candidates > result.records.length, 'hidden source candidates still consume work');
  assert.ok(metrics.scannedKeys > metrics.candidates, 'memory prefix scan enumerates unrelated store keys');
  const caps = { maxDiscovery: metrics.discovery, maxCandidates: metrics.candidates,
    maxScannedKeys: metrics.scannedKeys, maxReadBytes: metrics.readBytes, maxOutputBytes: metrics.outputBytes };
  assert.deepEqual(await incoming(f, {}, caps), result);
  for (const [key, value] of Object.entries(caps)) {
    assert.ok(value > 0);
    await assert.rejects(incoming(f, {}, { ...caps, [key]: value - 1 }), { code: 'WORK_LIMIT' });
  }
});

test('reverse metadata must agree with the authoritative source reference slot and position', async () => {
  for (const damage of ['target', 'position', 'source', 'missing-source-id', 'tenant']) {
    const f = await fixture([anchor(), anchor('elsewhere'), record('A', 'u', 1)]);
    await f.store.transact(async tx => {
      const [{ key, value }] = await tx.scan({ prefix: incomingPrefix(f.catalog, 't', 'anchor') });
      if (damage === 'target') value.targetId = 'elsewhere';
      if (damage === 'position') value.position = 42;
      if (damage === 'source') value.sourceId = 'missing';
      if (damage === 'missing-source-id') delete value.sourceId;
      if (damage === 'tenant') value.tenant = 'other';
      await tx.set(key, value);
    });
    await assert.rejects(incoming(f), { code: 'CORRUPT_STATE' });
  }
});

test('authority and hydration share one snapshot while a payload update waits', { timeout: 10000 }, async () => {
  const f = await fixture(); let entered, release, writerFinished = false, calls = 0, authorityLoads = 0;
  const authorityKey = 'fixture-authority/t';
  await f.store.transact(tx => tx.set(authorityKey, graph()));
  const reached = new Promise(resolve => { entered = resolve; });
  const gate = new Promise(resolve => { release = resolve; });
  const wrapped = { read: callback => f.store.read(tx => callback({ ...tx,
    async getMany(keys) {
      const values = await tx.getMany(keys);
      if (keys.some(key => key.startsWith('source/')) && calls++ === 0) { entered(); await gate; }
      assert.equal(writerFinished, false);
      return values;
    },
  })) };
  const currentAuthority = async tx => {
    authorityLoads++;
    return prepareAuthority(f.catalog, await tx.get(authorityKey));
  };
  const reading = readAuthorized(wrapped, f.catalog, context, query, { getAuthority: currentAuthority, batchSize: 1 });
  await reached;
  const changed = structuredClone(f.input.find(row => row.id === 'A')); changed.data.label = 'changed after reader';
  const writing = mutate(f.store, f.catalog, 't', [{ type: 'put', record: changed }]).then(() => { writerFinished = true; });
  release();
  assert.deepEqual((await reading).records, expected(f.input));
  assert.equal(authorityLoads, 1);
  await writing;
  assert.equal((await read(f)).records.find(row => row.id === 'A').data.label, 'changed after reader');
});

test('protected empty owner roots and empty incoming ranges remain in the read evidence', async () => {
  const f = await fixture([anchor()]); let ownerGuards, incomingGuards;
  const capture = save => ({ read: callback => f.store.read(async tx => { const result = await callback(tx); save(tx.inspect().guards); return result; }) });
  assert.deepEqual(await readAuthorized(capture(guards => { ownerGuards = guards; }), f.catalog, context, query, f.options), { records: [] });
  for (const owner of ['u', 'd', 'g']) {
    const key = rootKey(f.catalog, { tenant: 't', index, partition: ['book', owner, true] });
    assert.ok(ownerGuards.some(guard => guard.type === 'point' && guard.key === key && guard.exists === false), owner);
  }
  assert.deepEqual(await readIncomingAuthorized(capture(guards => { incomingGuards = guards; }), f.catalog, context,
    { targetId: 'anchor', model: 'Entry', slot: 'target', limit: 10 }, f.options), { records: [] });
  assert.ok(incomingGuards.some(guard => guard.type === 'range' && guard.prefix === incomingPrefix(f.catalog, 't', 'anchor')));
});

test('automatic owner merge uses observed group sizes, applies residual predicates before the limit and rejects incompatible orders',async()=>{
  const d=definition(), model=d.models.Entry;
  const byLabel=['Entry',['owner','label'],['effective']];
  model.indexes.push({version:'1',partitionFields:byLabel[1],orderFields:byLabel[2],
    roles:{owner:'id',label:'string',effective:'integer'},inputs:{},aggregates:{}});
  model.memberships.push({slot:'label',index:byLabel,partition:[{header:'owner'},{field:'label'}],
    order:[{field:'effective'}],inputs:{},onMissing:'reject'});
  const rows=[anchor(),record('unrelated','u',0,{account:'else',label:'wanted'}),record('first','g',1,{label:'wanted'}),
    record('last','d',5,{label:'wanted'}),record('private','x',-1,{label:'wanted'})];
  for(let i=0;i<30;i++)rows.push(record('row'+i,'u',i));
  const f=await fixture(rows,d), plans=[];
  const run=query=>readAuthorized(f.store,f.catalog,context,query,{...f.options,onMetrics:m=>plans.push(m.index)});
  const q={model:'Entry',where:{account:'book',active:true,label:'wanted'},orderBy:['effective'],limit:1};
  assert.deepEqual((await run(q)).records.map(r=>r.id),['first']);
  assert.deepEqual(plans.pop(),byLabel);
  assert.deepEqual((await run({...q,where:{...q.where,account:'else'}})).records.map(r=>r.id),['unrelated']);
  assert.deepEqual(plans.pop(),index);
  for (const bad of [{range:{lower:{value:['1'],sourceId:'first',slot:'label'}}},{orderBy:['amount']},{where:{}},{where:{redacted:'secret'}},{index}])
    await assert.rejects(run({...q,...bad}),{code:'INVALID_READ'});
});

test('distinct values union authorized owners before intersecting partitions, with no hidden matches', async () => {
  const { readDistinctAuthorized, createEngine } = await import('../src/index.mjs');
  const f = await fixture([
    ...records(),
    record('other-match', 'g', -3, { account: 'elsewhere' }),
    record('other-match-2', 'u', 2, { account: 'elsewhere' }),
    record('other-hidden', 'x', '9007199254740993123456789', { account: 'elsewhere' }),
    record('trap', 'd', -100, { account: 'elsewhere' }),
    ...Array.from({ length: 96 }, (_, i) => record('copy-' + i, 'd', 2)),
  ]);
  const engine = createEngine({ store: f.store, catalog: f.catalog, tenant: 't' });
  const q = { model: 'Entry', index, partitions: [['book', true]], prefixLength: 1, limit: 5 };
  let stats;
  const read = (request, opts) => engine.distinctAuthorized(context, request, { ...f.options, ...opts });
  assert.deepEqual(await read(q, { onMetrics: m => (stats = m) }), {
    values: [[-3n], [2n], [9007199254740993123456789n], [9007199254740993123456790n]],
  });
  assert.ok(stats.candidates < 10);
  const both = { ...q, partitions: [...q.partitions, ['elsewhere', true]] };
  assert.deepEqual(await read(both), { values: [[-3n], [2n]] });
  assert.deepEqual(await read({ ...both, range: { lower: { value: ['-3'], inclusive: false } } }), {
    values: [[2n]],
  });
  assert.deepEqual(await read({ ...both, limit: 1 }), { values: [[-3n]] });
  assert.deepEqual(await read({ ...both, limit: 0 }), { values: [] });
  await assert.rejects(read(both, { maxStreams: 1 }), { code: 'WORK_LIMIT' });
  await assert.rejects(read(both, { maxCandidates: 1 }), { code: 'WORK_LIMIT' });
  await assert.rejects(read({ ...q, partitions: [['book', 'x', true]] }), { code: 'INVALID_READ' });
  await assert.rejects(read({ ...q, model: 'Secret' }), { code: 'FORBIDDEN' });
  await assert.rejects(
    readDistinctAuthorized(f.store, f.catalog, { ...context, actor: 'without-grants' }, both, f.options),
    { code: 'FORBIDDEN' },
  );
  const revoked = graph();
  revoked.principals.find(p => p.id === 'g').grants.resources.Entry = [];
  await assert.rejects(read(q, { getAuthority: () => prepareAuthority(f.catalog, revoked) }), {
    code: 'FORBIDDEN',
  });
});

test('distinct queries cannot disclose the sort keys of a referenced private parent', async () => {
  const { readDistinctAuthorized } = await import('../src/index.mjs');
  const declaration = definition();
  const model = declaration.models.Entry;
  model.indexes[0].roles.effective = 'string';
  model.memberships[0].order = [{ path: [{ reference: 'target', target: 'Secret' }], field: 'name' }];
  const f = await fixture(
    [anchor('private', 'x', 'Secret'), record('a', 'u', 3, { target: 'private' })],
    declaration,
  );
  await assert.rejects(
    readDistinctAuthorized(
      f.store,
      f.catalog,
      context,
      { model: 'Entry', index, partitions: [query.partition], prefixLength: 1, limit: 10 },
      f.options,
    ),
    { code: 'INVALID_READ' },
  );
});

test('sparse root and owner probes agree across a change in the cheaper side of a checked page', async () => {
  const { createEngine } = await import('../src/index.mjs');
  const policy = graph();
  for (let i = 0; i < 20; i++)
    policy.principals.push({
      id: 'leaf' + i,
      kind: 'group',
      parents: ['u'],
      active: true,
      grants: { admin: false, resources: {} },
    });
  const owned = Array.from({ length: 10 }, (_, i) => record('mine' + i, 'leaf' + i, i));
  const other = Array.from({ length: 80 }, (_, i) =>
    record('other' + i, 'hidden' + i, -i, { active: false }),
  );
  const { store, catalog } = await fixture([anchor(), ...owned, ...other]);
  const engine = createEngine({ tenant: 't', store, catalog });
  const authority = prepareAuthority(catalog, policy);
  const options = { getAuthority: () => authority, maxStreams: 10 };
  const page = { ...query, limit: 3 };
  let counts;
  const first = await engine.authorizedPage(context, page, { ...options, onMetrics: m => (counts = m) });
  assert.equal(counts.streams, 10);
  assert.equal(counts.candidates, 10);
  assert.deepEqual(
    first.records.map(r => r.id),
    ['mine0', 'mine1', 'mine2'],
  );
  // Owners are the middle field. Wrong suffixes and hidden roots do not
  // participate in the continuation or force opening unreadable streams.
  await engine.mutate(other.map(r => ({ type: 'put', record: { ...r, data: { ...r.data, active: true } } })));
  const second = await engine.authorizedPage(context, page, { ...options, cursor: first.cursor });
  assert.deepEqual(
    second.records.map(r => r.id),
    ['mine3', 'mine4', 'mine5'],
  );
  const scans = [];
  const wrapped = {
    read: fn =>
      engine.read(tx =>
        fn({
          ...tx,
          async scan(opts) {
            const rows = await tx.scan(opts);
            scans.push(rows.length);
            return rows;
          },
        }),
      ),
  };
  const result = await readAuthorized(wrapped, catalog, context, query, options);
  assert.deepEqual(
    result.records.map(r => r.id),
    owned.map(r => r.id),
  );
  assert.deepEqual(scans, [23]);
});
