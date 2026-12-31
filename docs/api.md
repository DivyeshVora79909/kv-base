# Engine API guide

Use one prepared catalog for validation, indexing, authorization, calculations
and background work. The [design brief](../CONTEXT.md) summarizes the target.
[Checkpoints](checkpoints.md) preserve the scope and results of earlier runs.
See [deployment](deployment.md) for the self-hosted Node service.

Use Node 24+ and `npm ci` at the repository root. There is no custom command parser;
`npm test` uses the standard Node test runner. From the repository-root Node REPL:

```js
const engine = await import('./src/index.mjs');
const example = await import('./examples/activity.mjs');
const catalog = engine.prepareCatalog(example.activityDefinition);
const records = example.activityRecords();
const store = engine.createMemoryStore();
await engine.mutate(store, catalog, 'tenant',
  records.map(record => ({ type: 'put', record })));
await engine.checkStore(store, catalog, 'tenant');
// { sources: 4, trees: 5, occurrences: 9, references: 3, claims: 3 }
const scope = { tenant: 'tenant', index: example.activityIndexes.resourceEffective, partition: ['resource'] };
await store.read(async tx => ({
  first: await engine.treeSelect(tx, catalog, scope, 0),
  totals: await engine.treeAggregate(tx, catalog, scope),
  throughTwo: await engine.treeAggregate(tx, catalog, scope,
    { upper: { value: ['2'] } }),
}));
await engine.mutate(store, catalog, 'tenant', [{ type: 'delete', id: 'fix' }]);
await engine.checkStore(store, catalog, 'tenant');
```

The example declares two source models mapping different amount fields into shared
declarations and three structural indexes. Effective and created indexes have distinct identities
and folds; three contributing records produce nine occurrences. `sourceOracle` sorts
and folds complete source facts; it never reads maintained indexes. It also checks
final reference targets and unique claims. This deliberate whole-source operation is
an inspector/test oracle, not a mutation algorithm.

### Distinct order prefixes and intersections

Use `treeDistinct` inside one trusted read transaction. For example, on an
index ordered by `[customer, date]`, the following returns the first 50
customer values present in both partitions.

```js
const {values, metrics} = await engine.read(tx =>
  treeDistinct(tx, catalog, ['invoiced', 'paid'].map(state => ({
    tenant, index: ['Order', ['state'], ['customer', 'date']], partition: [state]
  })), {prefixLength: 1, limit: 50, maxReads: 10000})
);
```

One scope gives distinct prefixes. Multiple scopes intersect their leading
tuples. Use the same tenant, compatible ordered domains and matching business
meaning. This compares order values, including aliases. It never joins records
by source ID implicitly. `values` contains decoded tuples in ascending order.
An optional `range` takes prefix tuple cuts without occurrence IDs. Resume
after a tuple with `lower:{value:lastTuple,inclusive:false}`. Each call reads
its own snapshot. `metrics.reads` counts headers and nodes against `maxReads`
(default 100000), and `metrics.seeks` counts iterator advances. Exceeding
the budget rejects the whole result. These raw results can disclose private
values and are restricted to trusted code.

### Distinct values visible to a caller

Use `engine.distinctAuthorized(context, query, {getAuthority})` or
`readDistinctAuthorized(store, catalog, context, query, options)` for
owner-scoped data. The authenticated HTTP form is a POST to `/v1/query`.

```json
{
  "kind": "distinct",
  "query": {
    "model": "Entry",
    "index": ["Entry", ["account", "owner", "active"], ["effective"]],
    "partitions": [["book", true], ["elsewhere", true]],
    "prefixLength": 1,
    "limit": 50
  }
}
```

The response contains only `{values}`. This example asks which effective
times occur in both accounts on readable active entries. The caller omits
the owner component. The server unions allowed owner streams within each
partition, then intersects the resulting prefixes. One partition returns
distinct values. Prefix cuts use the same `range` as the raw query above.
Integers are exact bigints in Node and decimal strings over HTTP.
Use one model and one owner-compatible ordering. Partition selectors and
returned components may not follow parent paths or expose redacted fields.
Normal authorized read budgets and source checks apply. No totals, private
owner IDs, scan metrics or privileged query options appear in the response.

## Structural declarations (R1)

Models declare `indexes: [{ version, partitionFields, orderFields, roles, inputs,
aggregates, validators? }]`. Role domains are `id`, `string`, `integer` or
`boolean`. The base signature is `[declaringModel, partitionFields[], orderFields[]]` and
both ordered arrays and their boundary enter identity. Roles need not be fields on
the declaring model: contributors bind local selectors in `memberships: [{ slot,
index: signature, partition: selectors[], order: selectors[], inputs, onMissing }]`.
Unknown declarations, duplicate/conflicting signatures, role/domain mismatches and
binding arity errors reject during preparation. The same prepared catalog compiles
schemas and all summary implementations.

`resolveIndex(catalog, signature)` returns frozen declaration/contract metadata.
Raw scopes accept `{ tenant, index: signature, partition: values[] }`. The signature
contains a model name, never a record ID; an anchor is an explicit partition value.
Unanchored country/year partitions work identically. Each populated partition owns
its rotating AVL head. Stable source/slot identities distinguish repeated memberships.
An anchor creates no automatic opening: only explicitly authored memberships enter
the fold. See `examples/activity.mjs` for an importable example.

R2 carries typed lexicographic tuples through all structural indexes, including
singleton orders as `[value]`. Comparison appends source ID and stable slot after
the tuple. Bounds use `{value: [componentValues], inclusive?}` for an entire equal
tuple group; adding both `sourceId` and `slot` cuts at one complete occurrence.
Range calculations, reverse subscription intervals, potential inventories, rank/
select, raw pages and owner merges preserve this order. Identical projections and
payload-only edits perform no occurrence writes. Prepared catalogs expose
`representationVersion: 7`, included in identity. Use a fresh namespace when upgrading from 6.
Declare indexes on their models. Top-level `contracts` and `views` are rejected.
`catalog.definition` is a detached structural declaration you can prepare again.
The compiler and independent inspectors use generated contracts internally.

### Deriving a signature from the participants

Use `defineIndex(model, definition)` when two independent indexes share their
dimensions and order. Put the result in the declaring model's `indexes` array.
Use its `.index` as the signature for reads, projections and subscriptions.

```js
const charge = {
  partition: [{ field: 'invoiceId' }], order: [{ field: 'posted' }],
  inputs: { amount: { field: 'amount' } }, onMissing: 'reject',
};
const byInvoice = {
  version: '1', origin: true,
  partitionFields: ['invoice'], orderFields: ['posted'],
  roles: { invoice: 'id', posted: 'integer' }, inputs: { amount: 'integer' },
  aggregates: { total: { monoid: 'sum', input: 'amount' } },
};
const taxes = defineIndex('Invoice', { ...byInvoice, memberships: { Tax: [charge] } });
const charges = defineIndex('Invoice', {
  ...byInvoice, memberships: { Tax: [charge], Fee: [charge] },
});
```

With `indexes: [taxes, charges]` on Invoice, Tax contributes to both indexes
and Fee contributes only to `charges.index`. Each child declares a scalar
reference from invoiceId to Invoice. Explicit `origin: true` requires a common
ID position across all contributions. That position must select the declaring
record's own ID or a scalar reference targeting only that model. A typed
reference path can supply either. A separate incoming relation still protects
deletion where a complete reverse partition cannot be proven.

The helper appends a fourth signature component derived from the declaration,
including mappings, conditions, aggregates, validators and version. Object
key order and the order of distinct slots are immaterial. Dimension order
is significant. The catalog still checks registered implementation versions.
A single mapping gets a checked default slot. Multiple mappings from one
model require distinct explicit slots. Declare all of them inside the handle.
The compiler rejects extra bindings and modified handles with stale signatures.
Explicit qualifiers, unqualified triples and packed ordering groups retain
their existing representation. Adopting a handle for an existing index changes
its signature and must go through the usual catalog checks and backfill.

### Adding a model or operation

Keep the catalog name and version fixed when extending the same application.
The first write installs the catalog. The adapter value codec has its own
format check. Opening a store successfully does not establish catalog
compatibility. There is no in-place conversion from representation 6 to 7.
For a tenant already on representation 7, prepare the complete next declaration, then run
`install` on the new engine before serving requests.

```js
const definition = reportCatalog.definition;
const catalog = prepareCatalog({
  ...definition,
  models: {
    ...definition.models,
    Payment: {
      schema: {
        type: 'object', additionalProperties: false, required: ['amount'],
        properties: { amount: { type: 'string', pattern: '^[0-9]+$' } },
      },
    },
  },
});
const next = createEngine({store, tenant, catalog});
const {changed} = await next.install();
```

`install({beforeCommit?,existingOnly?})` is a trusted deployment operation.
It returns `{changed:false}` for the current revision. With `existingOnly:true`
it also skips an uninitialized store. An installation compares definition
hashes and publishes metadata in one transaction. It preserves sources,
existing index keys, active generation and enrolled users. Stop writers
using the old revision. They will encounter a transaction conflict or
`CATALOG_MISMATCH`. Keep custody keys and the restore fence intact.

| Change | Behavior |
| --- | --- |
| New model with its own indexes, constraints and handlers | Install without scanning business records |
| New operation schema in `effectModels({...messagingOperations, 'payment.capture': schema})` | Existing variants keep their validation rules |
| Change or drop an existing model, binding, variant, constraint, ordering or used implementation version | Reject |
| Add an ordering, aggregate, binding or contributor over existing records | Use the explicit rebuild below |

When adding a second ordering to an existing model, keep the original
prepared catalog. Use the same store and tenant for both revisions. Check
the plan and take that tenant out of service before applying the change.

```js
const target = createEngine({store, tenant, catalog: prepareCatalog(nextDefinition)});
const plan = target.planBackfill(previousCatalog);
console.log(plan.mode, plan.indexes);
const options = {fromCatalog: previousCatalog};
if (plan.mode === 'paged') {
  options.batchSize = 128;
  options.onProgress = ({sources}) => console.log(sources);
}
const result = await target.rebuild(options);
if (result.retirement.pending) await target.retire();
```

`planBackfill` compares declarations without I/O. It lists structural
signatures. Applying the plan also checks the installed manifest.

| Mode | Work |
| --- | --- |
| `install` | Publish metadata only when existing definitions are unchanged. For independent additions, prefer `install()` directly. |
| `paged` | Populate new orderings in bounded transactions, then verify them and publish the catalog. |
| `atomic` | Replace only affected indexes in one transaction for changed signatures or rolling windows. This allows rollback of live keys and checks historical charges together. |
| `generation` | Replay the tenant when an existing index changes in a catalog with calculations. Generated records and subscriptions must still agree. |

The first three modes keep the current physical generation. The catalog
revision fences prior engines. `result.indexes` in those modes counts affected
indexes. `publicationCheck` for selective builds counts source rows examined
and trees and occurrences checked within the selection. Run `target.check()`
for the whole inventory. A plain `rebuild()` remains a full repair.

**Paged maintenance.** The tenant's catalog key holds a temporary fence.
Both old and new engine requests fail with `CATALOG_MISMATCH` while it is
held. Other tenants can still commit between transactions. The source
inventory is keyed by tenant and record ID, so each page may contain
unrelated models. Only new bindings produce writes. `batchSize` defaults to
128 and is capped by `maxSources`. Source scan and byte budgets apply per
page. Adapter and tree read limits still apply. Reduce the batch size for
wide rows or many bindings. `onProgress` runs outside the transaction after
a source page commits and receives `{batches,sources,occurrences}`. Keep it
free of irreversible side effects. `beforeCommit` runs at final publication.

An ordinary build or validation failure removes the new keys and restores
the old catalog. If the process dies or storage fails during cleanup, use
the same pair of prepared catalogs. After confirming that the original
operator has stopped, resume with
`await target.rebuild({fromCatalog: previousCatalog, recovery: 'resume'})`.
The new owner continues after the last committed source page and verifies
the full new index. To discard the candidate, use `recovery: 'cancel'`.
A cancellation already in progress can only be cancelled again to finish
cleanup. A takeover fences the previous builder. After an unknown commit,
check whether `target.read(() => true)` succeeds before acting. Successful
activation keeps the new data. Never edit maintenance keys by hand.

Use `batchSize`, `onProgress` and `recovery` only for paged builds. All
single-transaction modes must fit the selected adapter. Existing schemas,
access rules, slots, selectors, summaries and implementation versions must
retain their meaning. Add inputs, aggregates and appended validators
without replacing old ones. Use `install` separately for new tagged cases.

A tagged model can declare `variants:{field,payload,cases}`. The required
tag field has schema `{type:'string'}` and the payload property must be
declared. The compiler adds the tag enum and one conditional JSON Schema
per case. The base schema determines when the payload is required. This
lets the effect model keep an encrypted envelope after request validation.

The [durable tests](../test/helpers/durable-engine.mjs) demonstrate additive
installation, incompatible changes, rollback and multiple metadata pages.
Changing code behind a trusted version requires bumping that version.
Format upgrades and
changes to installed data semantics require a separate release procedure.

### Grouped orderings and bulk writes

[The invoice example](../examples/dimensions.mjs) declares a group once and gives
each ordering its own inputs, monoids, validators and publication. For example,
one order can maintain effective balance and minimum prefix while another counts
arrivals. Use the following forms in `indexes` and `memberships` respectively.

```js
const indexGroup = {
  partitionFields: ['invoice'], roles: { invoice: 'id' },
  orderings: [{
    version: '1', orderFields: ['effective'], roles: { effective: 'integer' },
    inputs: { delta: 'integer' }, aggregates: { balance: { monoid: 'sum', input: 'delta' } },
  }],
};
const bindingGroup = {
  declaringModel: 'Invoice', partitionFields: ['invoice'],
  partition: [{ field: 'invoiceId' }], onMissing: 'reject',
  orderings: [{
    slot: 'post', orderFields: ['effective'], order: [{ field: 'posted' }],
    inputs: { delta: { field: 'cents' } },
  }],
};
```

Append further orderings to either array. Every binding needs a unique slot in
its contributing model. Group expansion precedes validation and fingerprinting.
The equivalent flat declarations have the same identity. Ordered role lists
remain significant. Each ordering has an independent sparse AVL root and one
node per actual occurrence. The [shared host](#one-host-for-many-tenants)
uses a separate directory of tenant records. Its keys change at enrollment.
Ordinary work updates only the affected tenant's durable indexes.

Pass all source commands to a single `mutate` or `mutateAuthorized` call.
The engine batches previous source reads and sorts changes by complete key
within each partition. It splits the batch at existing nodes, builds empty
branches bottom-up and joins the results. Moved occurrences use their original
and final positions. One edit stages each affected node at most once. A later
reactive settlement stage can revisit the same node.

## Model rules and local work

The [report app](../examples/reports.mjs) is a complete example. These rules
apply to every mutation through the engine, including those made by workers.

- `access:true` enables authorization. Set `http:'read'` to allow generic
  queries or `http:'write'` to also allow generic mutation. Routes still
  check grants, ownership and protected fields. Omit `http` for a server-only
  model. Managed models cannot opt into generic HTTP.
- `transitions:{field:'state', initial:['queued'], allow:{queued:['ready']}}`
  checks a required string enum at creation and when its value changes.
  Missing outgoing edges make a state terminal. The rule does not grant
  access, prohibit same-state edits or restrict deletion. For a worker-only
  result give clients create and read grants and withhold update and delete.
- `when:{field:'state', in:['queued']}` on an authored membership keeps
  only matching rows in the tree. Leaving the set removes that occurrence.
  A partial index cannot prove a complete reverse relation or serve as the
  automatic index for an unrestricted query.

### Rolling limits

`defineWindow` generates one ordinary structural index and its binding.
Use `...rule.declaration` in a model with no other indexes. To combine rules,
concatenate their `declaration.indexes` and `declaration.memberships` arrays.
The declaring model can hold the index while another contributes the charges.
The [effect declarations](../src/effects.mjs) do this for a credential revision
and again for each owner using that revision.

```js
const rule = defineWindow({
  model: 'Payment', slot: 'spent', partition: [{header:'owner'}],
  aggregate: 'amount', weight: {field:'cents'},
  duration: {constant:'60000'}, max: {constant:'10000'},
});
```

Partition selectors are direct fields or headers. Their default domain is
`id`. Supply `domain:'integer'` on an integer role. Time defaults to the
trusted `createdAt` header. A server-managed charge may use `time:{field:'at'}`.
Omitting `weight` counts each record once. `rule.index` is the structural
address. The expanded membership uses `window:{aggregate,duration,max,optional}`
on one dedicated sum ordered by a single integer. Keep the weight positive,
the duration positive and the maximum nonnegative. The latter two can come
from trusted fields. With `optional:true` an absent maximum leaves that
charge uncapped and counted toward later limits.

To let several resources charge the same window, declare the participants
on the index and use an identical, unconditional binding in every model,
including the slot, selectors and constant duration and maximum. Uncharged
members and mixed policies are rejected during catalog preparation.

Each partition's final batch must fit every new limit over
`(time - duration, time]`. Equal timestamps count together. The lower edge
is open. Insertions may arrive unsorted in a batch. They cannot precede an
already committed charge. Changing its position, contribution or policy,
or deleting it, fails. A refund belongs in a separate accounting record.
Use the ordered prefix validator for a running balance that can decrease.
The server must own policy and time inputs when enforcing a quota.

### Queues and local workers

`defineQueue({model,group,states,state?,due?,priority?,slot?})` generates
a conditional membership partitioned by group and state. The defaults are
`state`, `dueAt` and slot `queue`. Due time and optional priority use exact
integer strings. Earlier times and lower priorities sort first.

Call `queue.worker({engine,groups,clock,checkFence,process})` with trusted
group IDs. The optional fence runs before work and at commit. The worker
rereads each candidate and verifies its group, state and order. The local
`process(record,tx)` returns `{data, changes?, outcome?}`. All changes and
the new job state commit together. Finish the job or move it into the future.
Return `worker.subscriptions()` to a host or call `worker.drain({maxJobs})`.
Keep this callback free of external I/O. Email and payment dispatch need the
[leased effect protocol](#durable-effects-and-provider-custody-d3).

## Reference-path participation (R3)

A membership selector may use `{path:[{reference:'issue',target:'Issue'},
{reference:'invoice',target:'Invoice'}], header:'id'}` or a terminal `field`.
Preparation checks every declared scalar reference slot, explicit allowed target
model and terminal domain. Paths are finite literal arrays. Many-valued hops and
managed target topology reject; managed contributors may follow authored targets.
Membership `onMissing: 'skip' | 'reject'` governs absent edges/terminal values;
invalid present values and mismatched target types always reject.

`projectRecord(catalog,record,sourcesMap?)` accepts an explicit tenant-local Map
keyed by source ID for path dependencies. The writer groups independent
parent reads at each level into batches of at most 128 keys. A shared or missing
target gets one probe per projection. It stages all commands before projecting
the final graph. It finds untouched contributors through committed incoming
entries and a temporary lookup of staged edges per model and reference slot. It retains original/final occurrences across repeated settlement stages.
Their changes route to subscribers within the same atomic transaction. Managed
potential templates register authored path dependencies, including target existence
while actual outputs are absent. Hydration charges path reads to the request budget.
The source, calculation and maintained-state checkers independently traverse source
facts without the writer's path/projection helpers. See `examples/reference-path.mjs`.

Mutation diagnostics add `referenceWork: {pathReads,reverseVisits,scannedKeys}`.
Incoming prefix scans and attempt-local graph enumeration remain real work; no
whole-transaction logarithmic claim follows from an AVL path. Independent full
checking detects omitted reverse edges; every mutation does not detect every possible
pre-existing omission.

## Current functions

- `prepareCatalog(definition, { monoids, validators, calculations })`: compile JSON Schema and
  check binding/reference/view declarations, returning frozen metadata and identity.
- `validateRecord(catalog, record)`: validate and detach one source record. It does
  not check database references, authorize callers, or execute summary validators.
- `projectRecord(catalog, record)`: derive zero/one/many typed membership contributions.
- `sourceOracle(catalog, records)`: independent expected trees, references and claims
  for a complete supplied snapshot. Partial data is not proof of full-store integrity.
- `mutate(store, catalog, tenant, changes, options?)`: atomically apply
  `{ type: 'put', record }` / `{ type: 'delete', id }` commands, one per source ID.
  Resolve memberships, reverse references and claims against the final graph.
  Verify old facts and final owners once per key. Joint swaps work in either
  command order. Unchanged claims and references stay guarded without writes. `model` and `createdAt`
  are immutable on update. Return changed-source/membership counts, touched tree scopes
  and adapter metrics. Reactive catalogs also return `settlement` metrics; see below.
  The optional `beforeCommit` fault hook runs before publication.
- `readAuthorized`, `readIncomingAuthorized`, `mutateAuthorized`: transaction-owned
  permission checks with current authority, safe result shapes and protected
  disclosure; see [JS-P4b.2](#js-p4b2-authorized-request-composition) for exact contracts.
- `checkStore(store, catalog, tenant)`: independently reconstruct complete active-generation
  inventories from source facts, then check ordering, links, AVL balance, heights,
  structural sizes, subtree folds, references, claims and business validators.
  Return source/tree/occurrence/reference/claim counts; throw on disagreement.
- `readRoot(tx, catalog, scope)`: return the current head node, or `undefined`.
  Scope is `{ tenant, view, partition }`; the stable anchor is independent of its head.
- `treeGet(tx, catalog, scope, { order, sourceId, slot })`: exact occurrence lookup.
- `treeSelect(tx, catalog, scope, rank)`: zero-based structural occurrence selection.
  Missing keys/out-of-range ranks return `undefined`; invalid ranks reject.
- `treeAggregate(tx, catalog, scope, { lower, upper }?)`: ordered aggregate map.
  With no bounds a persistent business tree needs one header read. This also
  supplies the complete fold for final validators. Use `readRoot` when you
  need the actual node. Bounds are `{ value, inclusive? }` on the declared order domain (inclusive by default),
  applying equally to all record/slot ties. A complete occurrence bound adds both
  `sourceId` and `slot`: `{ value, sourceId, slot, inclusive? }`, cutting within a tie
  group in order/source/slot order. Empty ranges return monoid identities.
- `treeReadWindow(tx, catalog, scope, { ranks?, range?, limits })`: batched raw
  occurrences in order, with absolute ranks and work metrics. Rank bounds are
  half-open `{ start, end }`; key cuts use the same syntax as `treeAggregate`.
  Both constraints intersect. Counts and member IDs are privileged; see below.
- `createMemoryStore()`: caller-owned `transact` and `read` callbacks; transaction
  methods are `get`, `getMany`, `set`, `delete`, `scan`, and `inspect` for work/guards.
  A `beforeCommit({ changes })` fault hook receives detached changes before publication.

Declarations are JSON data; trusted ordinary monoid/validator functions are supplied
separately with explicit versions. Function source is not a semantic fingerprint.
Authors must update versions when behavior changes. `standardMonoids` supplies
exact integer sum, minimum, maximum and ordered minimum-prefix state. Validators are
executed synchronously against final touched-root summaries in JS-P2. An `allPrefixes`
rule requires a suitable witness monoid (for example, `prefix.minPrefix >= 0n`);
the engine does not quantify an arbitrary predicate over every prefix. Validators must
return exactly `true`. Deleting the last occurrence validates identity summaries before
removing the anchor; persistent live empty-anchor lifetimes remain deferred.

## Batched raw windows

Compose windows inside one `store.read` callback to keep the same snapshot. All
limits below are caller-selected budgets, not fixed engine capacity ceilings:

```js
const limits = {
  maxNodes: 2000, maxBatches: 200, maxBytes: 4_000_000,
  maxOutput: 100, batchKeys: 64,
};
await store.read(async tx => {
  const first = await engine.treeReadWindow(tx, catalog, scope, {
    ranks: { start: 0, end: 2 }, limits,
  });
  const second = await engine.treeReadWindow(tx, catalog, scope, {
    ranks: { start: 2, end: 4 }, limits,
  });
  return { first, second };
});
```

The result is `{ total, occurrences, metrics }`. Each occurrence is
`{ rank, sourceId, slot, order }`: two slots from one source are two occurrences.
`total` is the complete raw tree count; ranks always refer to that tree, even when
`range` removes some rows. Without `ranks`, read the whole requested key range;
without `range`, use only ranks. Ends beyond the tree count are clipped. An
exclusive complete lower cut also composes continuation within the same snapshot.
These calls are not serialized cursors; another read callback may see changed data.

All five limits are required finite safe integers, nonnegative except positive
`batchKeys`. Misspelled options reject. Exhausting a budget throws `WORK_LIMIT`
without returning a partial page. `maxOutput` rejects oversized results rather
than truncating a breadth-first frontier into an incorrectly ordered page.

`metrics.nodes` counts distinct node keys fetched, including child-root count
probes; `batches` counts every `getMany`, including the root header. `readBytes`
counts UTF-8 requested keys plus canonical encoded present values; `outputBytes`
counts encoded returned occurrences. Their sum is capped by `maxBytes`. This check
happens **after** the memory adapter fetches/clones a batch; it does not bound
earlier transfer, cloning or heap allocation. `waves` counts traversal levels
after header/head setup, `maxFrontier` counts the largest processing frontier,
and `outputs` counts occurrences. Empty windows still read header/head for `total`.

For valid AVL trees, traversal plus child metadata probes takes `O(log(n+1)+k)`
node work; cached nodes are fetched once, and rank scattering orders results in
`O(k)` without sorting them. Adequate batch capacity gives logarithmic dependent
tree levels, not guaranteed logarithmic wall time or bytes. Finite batches add
storage calls; a batch is not a measured network round trip. The reader checks
loaded identities and expanded local structure but trusts summaries in pruned
subtrees. Use `checkStore` for independent full integrity checking.

This raw API neither hydrates sources nor authorizes disclosure. Use the separate
JS-P4b.2 functions below for authorized reads. The R5 page API covers
cross-request cursor fencing.
JS-P4a acceptance: 152 tests passed on Node 24.22.1, zero failed/skipped; see
[evidence](https://github.com/DivyeshVora79909/next-base/blob/76b6e84/docs/checkpoints/js-p4a.json).

## JS-P3a internal primitives

The staging and routing primitives below are internal imports, not exports from
`src/index.mjs`. The extended `treeAggregate` remains public.
`createMutation(tx, catalog, tenant)` in `src/stage.mjs` (re-exported internally by
`src/mutate.mjs`) returns asynchronous
`stage(changes)` and `finish()`. Repeated stages update sources/trees in the local
transaction overlay; finish checks final references, unique claims and root validators,
allowing joint repairs before publication. Call finish exactly once and propagate any
error to abort the surrounding transaction. Final validator scopes derive from the
original-to-final transition, excluding transient-only scopes. Intermediate staging has no independently
valid graph or managed/private-output guarantees. Public `mutate` wraps plain catalogs in one stage/finish transaction and dispatches
calculation/managed-model catalogs through incremental settlement. Internal
`finish({ scopes })` can add final live potential scopes for identity validation.

`src/routes.mjs` supplies `replaceRoutes`, `readRoutes` and `affectedSubscribers` for
explicit direct-field and typed aggregate-range registrations. Callers must supply
changed fields and old/new occurrence points; the JS-P3b.2 writer now supplies these
signals automatically.
Registrations may persist when the selected range is empty; unchanged registrations
retain guards without delete/reinsert work. The router reuses AVL
nodes with maximum-upper summaries and conservative pruning; it reports actual
interval-node/direct-entry visits and matches. `maxVisits` exhaustion rejects rather
than returning an incomplete answer. Worst-case interval routing is O(R) for R
registrations, not a demonstrated logarithmic-plus-matches bound. Memory prefix scans
still enumerate the Map, outside the logical route-visit budget.

Acceptance: 81 Node tests passed on Node 24.22.1, zero failed/skipped.
JS-P3b.1 adds prepared calculation contracts and a full-snapshot reference below.
Incremental routing/staging integration and managed storage are accepted locally
in JS-P3b.2.

## JS-P3b.1 calculation reference

From the repository-root Node REPL:

```js
const engine = await import('./src/index.mjs');
const causal = await import('./examples/causal.mjs');
const catalog = engine.prepareCatalog(causal.causalDefinition,
  { calculations: causal.causalCalculations() });
const result = await engine.settlementOracle(catalog, 't', causal.causalDiamond());
Object.fromEntries(['A', 'B', 'D'].map(id =>
  [id, result.generated.find(r => r.id === causal.causalOutput(id)).data.amount]));
// { A: '20', B: '30', D: '50' }
```

`settlementOracle(catalog, tenant, authored, { reservations, maxProducers, maxEdges }?)`
is a full recomputation reference, not a transactional writer. Supply the complete tenant
**authored** snapshot and complete historical reservation ledger, including retired roles;
these are caller preconditions, not facts checked against a database. It returns final
`records`, `generated`, retained `reservations`, producers, graph order/edges, routes,
static inventory and work metrics. `generatedId(tenant, anchorId, calculationSlot, role)`
is public; `producerId` remains an internal module function.

Authored models declare `calculations: [{ slot, use }]`. Output-only models declare
`managed: true` and must not declare calculations. The trusted calculation registry
supplies a version and ordinary `resolve`/`evaluate` functions.
Resolve may be synchronous or asynchronous. Its `readField(id, selector)` is synchronous
(and await-compatible), returns `{ exists, present, value? }`, reads authored records
only and records implicit field/existence routes. Dynamic topology may depend only on
authored facts. Explicit reads are direct fields or typed aggregate ranges with the
same complete cuts as tree reads.

Resolve returns parameters, reads and complete schema-valid output templates with a
role, managed model, owner, creation time, data and exact `computed` field names.
Template values establish potential membership topology; placeholders never serve as
computed values. Potential edges include outputs whose evaluation is null. The oracle
orders/checks the full potential graph for cycles before evaluation. Synchronous evaluate
returns `{ outputs: { role: patchOrNull } }`; each patch contains exactly its declared
computed fields and must preserve membership topology. Null emits no current record.
The first potential declaration reserves output model and creation time even if null;
retired reservations remain, and a later changed model/time rejects rather than being
automatically replaced with historical metadata.

Callbacks are trusted ordinary JavaScript with a developer purity obligation, not a
sandbox. The reference deliberately scans/sorts complete snapshots, compares potential
edges pairwise and repeatedly scans during topological ordering; work may be quadratic
or higher with query costs. Producer/edge caps do not bound all CPU, bytes or callback
work. No incremental complexity, durability or production capacity follows.

The JS-P3b.2 writer now accepts calculation/managed-model catalogs through public
`mutate`; direct caller commands still reject managed models and reserved derived IDs.
`sourceOracle` inspects static final-record inventories inside the reference, while
`checkStore` independently compares reactive and public inventories in one snapshot.
Acceptance: 102 Node tests passed on Node 24.22.1, zero failed/skipped.
See [JS-P3b.1 evidence](https://github.com/DivyeshVora79909/next-base/blob/76b6e84/docs/checkpoints/js-p3b-oracle.json).

## JS-P3b.2 transactional settlement

Using `engine`, `causal` and `catalog` from the reference example above:

```js
const store = engine.createMemoryStore();
const mutation = await engine.mutate(store, catalog, 't',
  causal.causalDiamond().map(record => ({ type: 'put', record })),
  { maxProducers: 100, maxEdges: 1000,
    maxRouteVisits: 10000, maxPotentialVisits: 10000 });
const checked = await engine.checkStore(store, catalog, 't');
const d = await store.read(tx => engine.treeGet(tx, catalog,
  { tenant: 't', view: 'effective', partition: ['D'] },
  { order: '1', sourceId: engine.generatedId('t', 'D', 'main', 'value'), slot: 'main' }));
d.contributions.total; // 50n
mutation.settlement; // resolved, evaluated, routeVisits, potentialVisits, edges, pending
```

Use one `mutate` call for one or many commands. The engine stages all
authored records first. It sorts changed index positions together within
each partition, finds the affected readers and processes ready calculations
at the same dependency level in one batch. Direct field reads of the same
source and identical range folds share work within a level. Each consumer
sees the final values of its predecessors. Unchanged generated rows receive
no writes. The final source, generated, aggregate, reference, reservation,
uniqueness and authorization checks share the same transaction. A failing
check or `beforeCommit` hook aborts the attempt.

**Local field selection.** A resolver can ask for the anchor ID and use the
same tracked `readField` function it uses for other records. For example,
this calculation takes a multiplier from its own record and a price from
a referenced record. The output schema in this example requires `amount`.

```js
const lineAmount = {
  version: '1',
  async resolve({anchorId, readField}) {
    const own = selector => readField(anchorId, selector);
    const quantity = await own({field: 'quantity'});
    const product = await own({field: 'productId'});
    return {
      parameters: {quantity: BigInt(quantity.value)},
      reads: [{kind: 'field', slot: 'price', sourceId: product.value,
        selector: {field: 'price'}}],
      outputs: [{role: 'value', model: 'LineAmount',
        owner: (await own({header: 'owner'})).value,
        createdAt: (await own({header: 'createdAt'})).value,
        data: {amount: '0'}, computed: ['amount']}],
    };
  },
  evaluate({parameters, values}) {
    const price = values.price;
    return {outputs: {value: price.present
      ? {amount: String(parameters.quantity * BigInt(price.value))}
      : null}};
  },
};
```

Changing a description leaves this resolver and evaluator idle. An
optional field becoming present or missing is a change. Reading `record`
instead gives the resolver access to every field, so any change to that
record can require resolving again. An unchanged declaration alone does
not cause evaluation. Dynamic changes to parent or range subscriptions
take effect even when their values are equal. New inputs with the same
slot order, parameters, output templates and values can reuse the result.

A changed member inside a subscribed interval makes its reader a candidate.
The engine compares the consumed summary before and after all earlier levels
have settled. Two offsetting corrections can leave a sum unchanged while
changing the minimum running balance. Only the reader of the changed summary
needs evaluation. A moved or retired output can require an early removal
batch to hide obsolete positions. Cycle checks include possible outputs
even when a calculation currently returns `null`.

**Storage contract.** Calculation catalogs now include producer format 2
in their manifest. Each producer row holds its dependency level, predecessor
count and local field selections. Start these catalogs in a fresh namespace.
An older calculation manifest fails the revision check. There is no automatic
conversion. Catalogs without calculations keep their existing identity.

Runtime resolver `readField` is asynchronous; await its result. Outstanding reads are
drained and failures latched even if a callback ignores their promises. The batch
reference facade remains synchronous and await-compatible. Both enforce authored-only
resolver topology and exact synchronous evaluation patches. Reservations retain first
potential model/time; caller commands cannot write managed models or reserved IDs.

Options `maxProducers`, `maxEdges`, `maxRouteVisits` and `maxPotentialVisits`
default to `Infinity`. They cap logical work. The returned `settlement`
counters have the following meanings.

| Counter | Meaning |
| --- | --- |
| `pending` | Distinct producers brought into this attempt, including deleted anchors and graph repair work |
| `edges` | Sum of incoming potential predecessor counts for the active producers considered |
| `routeVisits` | Direct entries and interval nodes visited across all routing calls |
| `potentialVisits` | Checked stored output owners plus potential-tree nodes and owner probes during graph repair |
| `resolved`, `evaluated` | Actual resolver and evaluator calls |
| `reordered` | Producers included in the dependency level calculation |
| `frontiers` | Levels at which at least one calculation ran |
| `outputBatches` | Nonempty generated change batches including any early withdrawals |
| `unchangedInputs` | Candidate calculations skipped after an exact comparison of input values |

The counters do not bound callback cost, bytes, adapter scans or retries.
A broad topology change can still involve many readers and edges. The
memory adapter enumerates its Map for prefix scans. Changed source counts
include authored and generated rows.

`checkStore` runs the independent full reference in the same snapshot as public-tree
checking and verifies active managed records, producers, routes, potential forests and
retained reservations. Its full scans are deliberate. A missing retired reservation
cannot always be inferred from present facts alone; historical ledger completeness
remains a precondition. See [JS-P3b.2 evidence](https://github.com/DivyeshVora79909/next-base/blob/76b6e84/docs/checkpoints/js-p3b-settlement.json)
Acceptance: 140 Node tests passed on Node 24.22.1, zero failed/skipped.
Subsequent checkpoints added raw windows and authorized owner-stream reads.
Cross-request continuations and generation lifecycle remain open under R5.

## Explicit boundaries

Sources contain exactly `id`, `tenant`, `owner`, `model`, `createdAt`, `data`.
IDs are nonempty well-formed Unicode strings in this prototype, not a claim of UUID
authentication. Authored inputs cannot use the reserved `@next/derived/` prefix,
including through plain static-catalog mutations; generated identities are engine-owned. Integers in ordered/input roles and creation metadata use canonical
decimal strings; computations use BigInt. Ordinary JSON numbers must be safe integers.
Strings compare by UTF-8 bytes, not locale. Generic decimal/floating domains are not
implemented. Structural counts are distinct from business sums.

Schemas use synchronous JSON Schema 2020-12 via Ajv 8.20.0 (MIT), with strict mode,
no coercion/defaults/property removal, no remote schema loading and no async schemas.
Binding selectors require explicitly declared top-level properties, trusted header
selectors or constants. Supported role domains are `integer`, `id`, `string`,
`boolean`; unknown configuration keys reject. Binding checks resolve explicit schema
types through Ajv-registered references and composition. Incompatible referenced
types reject like inline types; opaque predicates remain conservative and Ajv alone
validates records. This does not prove arbitrary schema satisfiability.
Missing values skip a membership only
under `onMissing: 'skip'`; malformed present values still fail. Scalar/array/polymorphic
references and unique tuples are declared once. Static distinct membership slots can
repeat a source in the same view. Array-expanded membership binding is not yet supplied.
Nonempty contract-level calculation/dependency declarations remain unsupported; model
calculation contracts use the reference and incremental paths described above.

The memory adapter serializes **both readers and writers**, retains protected-read
evidence and publishes a touched-key overlay without copying the complete store.
Point operations use Map lookup; prefix scans enumerate the entire Map and sort matches,
so reference guards using scans are not logarithmic index queries. AVL point/select/range
reads and per-membership repairs take O(h) logical path work for bounded summaries;
a whole-root fold takes O(1) logical reads. Bulk maintenance can have up to
eight independent partitions in progress per batch. Their storage reads can
overlap on asynchronous adapters. All partitions share the same transaction.
Unchanged projections still require O(h)
guarded lookup but cause zero physical occurrence writes; a complete no-op on an
initialized valid store causes zero physical writes. Variable-width BigInt cost,
multiple memberships, cascades and adapter scans add work. Values are detached;
undefined is the absence sentinel. Within one value or original receipt result,
fixed private ArrayBuffers and overlapping typed-array/DataView views retain their
backing relationships, offsets, types and repeated references on every adapter.
Buffer normalizes to Uint8Array as with structured cloning. Shared and resizable
backings reject; encoded view offsets and byte lengths must fit unsigned32-bit values.
Binary-containing graphs additionally use exact codec bytes for no-op comparison,
so alias splits/merges, offsets and full backing bytes remain observable writes.
This includes binary views held in a structured-cloned `Error.cause`.
Traversal-order changes can stage additional binary writes; ordinary deep-equal
object/Map/Set no-op behavior is preserved.
Reentry into the same store and transaction use after closure reject.
This memory adapter supplies no crash durability. Direct adapter calls are trusted
internal operations, not authorized RPCs.

### Embedded SQLite

`openSqliteStore(filename, {readOnly: false})` supplies persistent transactions
through Node's built-in SQLite binding. Writable handles use WAL, FULL synchronization,
zero busy timeout and `BEGIN IMMEDIATE` before both read and write callbacks. Callbacks
on one handle queue; another handle/process receives `STORAGE_CONFLICT` before entry
when the writer reservation is held. Reads, absent points and empty ranges stay
protected across awaits. UTF-8 BLOB keys support embedded NUL and exact binary bounds;
scans use SQLite bounds and merge the touched overlay. Values use a versioned V8
codec preserving BigInts, cycles, bytes and view backing identities.

### Embedded SurrealKV

`await openSurrealKvStore(directory, { readOnly: false })` opens a local
[SurrealKV 1.4.0](https://docs.rs/surrealkv/1.4.0/surrealkv/) tree directly.
No SurrealDB server, query language or separate schema is involved. Use Node 24,
a current stable Rust toolchain with Cargo and a native linker. The verified
platform is Linux x64. From the repository root run `npm ci` and
`npm run test:surrealkv`. This builds the locked Node-API binding and runs
the storage, engine, identity and recovery tests. `npm run build:surrealkv`
builds alone. The ordinary test suite runs the native cases when the binding
exists and checks the opt-in error otherwise.

```js
import { openSurrealKvStore } from './src/index.mjs';

const store = await openSurrealKvStore('./.local/ledger');
try {
  await store.transact(async tx => {
    await tx.set('entry/a', 5n);
    await tx.set('entry/b', 8n);
  });
  console.log(await store.read(tx => tx.scan({ prefix: 'entry/' })));
} finally {
  await store.close();
}
```

Use the same `store` in `createEngine({ store, catalog, tenant })` for business
records. Give the adapter a new or empty directory or reopen its own directory.
It creates a dedicated `kv-base-surrealkv-v1` child and checks a private format
key. An unrecognized layout or missing format key fails closed. Opening a
locked tree returns `STORAGE_CONFLICT`. One handle holds the native lock
until close. Callbacks on that handle queue across awaits. `readOnly: true`
disables transaction writes at the API boundary. Native recovery, locking
and flushing still require a writable filesystem and exclusive access.

Point reads and bounded iterators are synchronous native calls. Large reads
can occupy the Node thread. Opening, committing with `Durability::Immediate`
and closing are asynchronous. A single native transaction includes all final
changes and the optional receipt. `inspect()` counts logical point keys and
range requests as `nativeReads`, independent of physical disk operations.
The source package includes the Cargo lock and binding sources. Build the
local `.local/surrealkv.node` on the target machine. Only the FoundationDB
deployment currently provides the signed checkpoint and restore workflow.

### Durable transaction behavior

All persistent adapters keep one staged value per key. On demand they order
new key names into sorted runs in memory. Each range scan seeks into those
runs and merges only relevant edits. Matching removals can require fetching
extra committed rows to fill a page. `scannedKeys` counts committed candidates
read and eligible staged entries inspected. It excludes sorting and binary
search comparisons. The complete requested range remains protected even
for an empty or limited result.

All persistent adapters require tagged values and receipts. Untagged bytes
fail with `CORRUPT_STATE`, including during FoundationDB checkpoint validation. `readOnly: true` supplies coherent inspection
snapshots with `serialized: false` and cannot back the engine facade.

`store.transact(callback, {receipt: {id, digest}, verifyReplay, beforeCommit,
afterCommit})` commits the original result with the KV changes. An existing ID with
another digest rejects `RECEIPT_MISMATCH`; a match skips the callback and optionally
runs `verifyReplay(tx, receipt)` with a readonly snapshot before disclosure.
`afterCommit` failure reports `COMMIT_UNKNOWN` and `receiptId`; recover via
`getReceipt(id)` or retry the original ID/digest, never invent another operation.
Receipts are privileged and may contain secrets unless the caller encrypts them.
The engine forwards receipt options and maps replay checking to the active generation;
`engine.getReceipt(id)` is privileged original-receipt access. `store.close()` drains
queued operations. Process-kill tests cover local SQLite and SurrealKV recovery.
They establish no guarantee about power loss, replicated storage or automatic retries.

### FoundationDB

`openFoundationDbStore({clusterFile, prefix, timeoutMs: 4500,
transactionBytes: 10000000, readOnly: false})` is the primary durable target. An
explicit binary tuple namespace isolates KV rows, original receipts and codec
metadata. Initialization/checkpoints use exact tuple bounds; a name extended by an
embedded NUL remains a separate namespace. Physical addresses are unchanged.
One Node service may execute multiple native transactions concurrently:
the adapter advertises `serializable: true`, `serialized: false`. Normal point and
batch reads protect present/missing keys. Scans add a native conflict range over
the complete requested interval, including keys beyond a limited page or a
zero-output request. Touched overlays preserve the same ordering/value API.

Application callbacks run once. A definite native conflict returns
`STORAGE_CONFLICT`; keys/values/transaction size and timeout controls return
`STORAGE_LIMIT` when FoundationDB confirms no commit. Native maybe-committed errors
and failed post-commit acknowledgement return `COMMIT_UNKNOWN`. Use the same
receipt ID/digest for recovery. Only internal idempotent codec initialization may
retry a definite conflict; client mutation callbacks never silently retry.
Encoded physical keys include namespace overhead and must fit 10000 bytes; V8
values and receipts must fit 100000 bytes. The native transaction limit includes
write and conflict-range overhead. Engine budgets remain additional limits.

Fresh D1F verification uses the Node `foundationdb` 2.0.1 N-API binding, compatible
API720, and native client/server7.3.81. The host supplies `libfdb_c.so` and an explicit
cluster file; the SDK loads lazily, so other adapters need no installed FoundationDB library.
`close()` drains active callbacks and closes that database handle. Tests select an
owned target with `KV_BASE_FDB_CLUSTER_FILE` and library search configuration.
Without a selected cluster, the real-target witnesses report skipped acceptance.
The local single-server witnesses do not certify replicated/server failures,
disk/power loss, native commit-response fault injection or general capacity.

The checker covers the requested tenant and current catalog generation, not unknown
inactive generations or lifecycle activation. Raw mutation/read functions are trusted
internal APIs: tenant partitioning is not caller authentication or authorization.

See [JS-P3a evidence](https://github.com/DivyeshVora79909/next-base/blob/76b6e84/docs/checkpoints/js-p3a.json),
[JS-P2 evidence](https://github.com/DivyeshVora79909/next-base/blob/76b6e84/docs/checkpoints/js-p2.json),
[historical JS-P1 evidence](https://github.com/DivyeshVora79909/next-base/blob/76b6e84/docs/checkpoints/js-p1.json) and
[remaining gates](checkpoints.md).

## Principals and resource permissions

Each principal has `id`, `kind` (`tenant`, `group` or `user`), `parents`, `active`
and `grants: { admin, resources: { model: [actions] } }`. Actions are `read`,
`create`, `update` and `delete`. Maintain one active tenant root and at least
one active enrolled user administrator. The administrator flag protects
operator enrollment. Every resource action still needs its own grant.

Models are private by default. Add `access: true` to enable authorized
operations on a model. Action grants and owner scope still apply.
Catalog preparation derives eligible owner query plans directly from structural
memberships. An owner role must use the trusted source owner header exactly
once with domain `id`. Conflicting positions make the query ineligible.
The same tree may include contributions from other slots and private models.

Reads include self, descendants and immediate group parents. A readable
target may be referenced or used. Create, update and delete require self or
descendants. Both owners must qualify for a transfer. An immediate tenant
parent stays outside ordinary read scope. A user inherits only the direct
grants of active immediate group or tenant parents.

Durable identity stores individual principals, direct links and a lookup per
reachable pair. A point permission check reads the actor, direct parents and
any required pair. Listing accessible owners scans that actor's descendants.
See [operator changes](#editing-the-principal-graph) for incremental maintenance.

For an immutable in-memory example, `prepareAuthority(catalog, {tenant, principals},
{maxPrincipals?, maxEdges?}?)` checks the graph in `O(V+E)` plus grant validation
and sorting. The optional nonnegative safe integer caps default to `Infinity`.
`resolveAuthority(prepared, {tenant, actor})` walks the reachable graph in
memory and returns a scope for `permits(scope, record, action)`. These helpers
also support enrollment and independent checks. A static handle cannot track
revocations.

## JS-P4b.2 authorized request composition

`readAuthorized`, `readIncomingAuthorized` and `mutateAuthorized` each own one adapter
transaction. They require `{ tenant, actor }` and a trusted host option
`getAuthority: identity.getAuthorityInTransaction` or an equivalent trusted
provider for the same catalog. A durable handle is valid only inside the
transaction that loaded it. A constant provider is suitable for immutable
examples. Only host code can supply these functions and diagnostics. The host
must authenticate the actor before calling the authorized entry points.

Executable composition from a repository-root Node REPL:

```js
const engine = await import('./src/index.mjs');
const example = await import('./examples/authorized.mjs');
const catalog = engine.prepareCatalog(example.authorizedDefinition());
const store = engine.createMemoryStore();
await engine.mutate(store, catalog, 'tenant',
  example.authorizedRecords().map(record => ({ type: 'put', record })));
const immutable = engine.prepareAuthority(catalog, example.authorityDefinition());
const getAuthority = async () => immutable;
const context = { tenant: 'tenant', actor: 'alice' };
const page = await engine.readAuthorized(store, catalog, context,
  { model: 'movement', index: example.movementIndex, partition: ['resource'], limit: 10 },
  { getAuthority });
page.records.map(record => record.id); // ['add', 'use']
const changed = structuredClone(page.records[0]);
changed.data.label = 'renamed';
await engine.mutateAuthorized(store, catalog, context,
  [{ type: 'put', record: changed }], { getAuthority }); // { applied: 1 }
await engine.readIncomingAuthorized(store, catalog, context,
  { targetId: 'resource', model: 'movement', slot: 'resource', limit: 10 },
  { getAuthority }); // { records: [changed, the use record] }
await engine.checkStore(store, catalog, 'tenant');
```

`readAuthorized(store, catalog, context, query, options)` accepts an explicit
query `{ model, index, partition, range?, limit }`. The `index` value is
`[declaringModel, partitionFields, orderFields]`. Supply only **non-owner**
roles in `partition` in their declared order. Authority supplies the owner.
A range uses typed tuple cuts, including `[value]` for one order role.
Explicit null or undefined ranges reject.
`limit` is a finite nonnegative safe integer. There is no filtered rank parameter.
Private models or missing Read grants reject with `FORBIDDEN`.

For automatic selection pass `{model, where?, orderBy, bounds?, range?, limit}`.
For example, the query below can use the owner and resource index above.

```js
await engine.readAuthorized(store, catalog, context,
  {model:'movement', where:{resource:'resource'}, orderBy:['effective'], limit:10},
  {getAuthority});
```

Use direct field equalities with string or boolean values. Each eligible
index has one required contribution from this model, the trusted owner role,
other partition fields bound by `where` and an exact match for the requested
order fields or headers. Ambiguous comparison domains and missing plans reject.
Use `range` for a contiguous interval of whole tuples. A user-supplied
cut naming a source and slot requires an explicit index. Both automatic
and explicit queries support opaque continuations.

To combine independent intervals on ordered data fields, use `bounds`.

```js
const request = {
  model: 'Entry', where: {ledgerId: 'ledger'}, orderBy: ['at', 'sequence'],
  bounds: {
    at: {lower: {value: '10'}, upper: {value: '20'}},
    sequence: {lower: {value: '50', inclusive: false}},
  },
  limit: 50,
};
const page = await engine.authorizedPage(context, request, {getAuthority});
```

This returns entries at times 10 through 20 with sequence above 50.
A field may appear in either `where` or `bounds`. Each component
bound uses a scalar value, with inclusive endpoints by default. Only
unambiguous direct order fields can take bounds. Inside a subtree with
one known time, the sequence can exclude a whole branch. Across different
times it can restart from zero. Omitting the time filter is legal and
can still require visiting the entire index. The reader skips source
hydration for excluded keys. Exact equalities on ordered fields also
participate in pruning.

For multiple candidates the engine reads the owner root sizes in batches,
chooses the smallest total and breaks ties by the number of bound dimensions.
It reuses those root reads. Remaining predicates run on disclosed rows before
the limit. This estimate counts all occurrences in those partitions, including
other contributors and rows outside the requested range. The host can inspect
the chosen signature in `onMetrics`. Budget for these reads and owner discovery.

Small permission sets use direct root probes. For wider sets, if the index
has a consistent owner position, the server pages through two prefixes in
one snapshot. One contains reachable owners and the other contains populated
roots for the bound dimensions. When the roots run out first, it checks each
owner against current permissions. When the owners run out first, it probes
their roots. It also handles the actor and directly readable parent groups.
An ambiguous physical layout uses the owner path. A standalone in-memory
policy still resolves its graph in memory.

The reader opens the resulting streams and merges their hydrated heads with
a heap using exact order/source/slot comparison. Advancing a popped stream
retains its traversal stack; it does not seek from the root for each row. Source
hydration validates the schema, tenant, ID, model, projected partition, occurrence
slot/order and contribution before disclosure. Dangling/mismatched candidates reject
with `CORRUPT_STATE`. A successful result is only `{ records }`; it contains no raw
ranks, totals, summaries, hidden IDs or continuation token. Zero limit returns an
empty page after request/authority validation, without discovering streams.

`readIncomingAuthorized(store, catalog, context, query, options)` accepts exactly
`{ targetId, model, slot, limit }`, where `slot` names a declared reference of the
requested source model. The target's identity and type are validated; it requires
no Read grant. Absent targets reject with `FORBIDDEN`. Incoming entries are validated against their
key, target and hydrated source's declared reference slot/array position before the
same disclosure check. Other models/slots and hidden owners are filtered. Return
distinct source records sorted by UTF-8 ID, clipped to `limit` **after** bounded
discovery. Repeated array references do not duplicate records. This query uses the
existing incoming metadata, without another relation inventory. It scans all bounded
target candidates, even for a small output limit.

Both readers support these finite options; unknown options and invalid limits reject.
Every exhausted limit throws `WORK_LIMIT` and returns no partial page:

| Option | Default | Charged work |
| --- | ---: | --- |
| `maxDiscovery` | 10000 | Actor, parents, descendant entries, root candidates, permission probes or incoming entries |
| `maxStreams` | 256 | Owner stream setups, including absent roots on small direct probes |
| `maxCandidates` | 10000 | Hydrated candidate occurrences/references, including filtered incoming entries |
| `maxRefills` | 10000 | Stream advances after an output is popped, including exhausted streams |
| `maxNodeVisits` | 100000 | Loaded tree nodes |
| `maxBatchCalls` | 10000 | Reader `getMany` calls, including catalog/root/source reads |
| `maxReadBytes` | 16777216 | UTF-8 keys and canonical values of metered fetches and discovery pages |
| `maxOutputBytes` | 4194304 | Canonical encoded disclosed records |
| `maxScannedKeys` | 1000000 | Physical keys inspected by discovery scans on the selected adapter |
| `batchSize` | 32 | Positive maximum keys per fetch call; it does not promise full batches |

An optional trusted `onMetrics(metrics)` receives `discovery`, `streams`, `candidates`,
`refills`, `nodes`, `batches`, `readBytes`, `outputBytes`, `outputs`, `scans` and
`scannedKeys` on success. Keep these diagnostics in the host: incoming work counters
can reveal hidden population. Callback failure rejects the read. Runtime/work-limit
behavior is not a timing noninterference guarantee.

For valid trees and bounded comparison, owner traversal loads
`O(sum(log(n_owner+1)) + candidates)` nodes; heap comparisons add
`O(candidates log(streams+1))`. Setup and authority discovery also cost work.
The current stream traversal can use single-key batches; no network RTT bound follows.
Cached paths use memory proportional to loaded nodes. Budgeting is logical and often
post-fetch: encoding, source validation/projection, authority provider preparation,
grant copying and trusted callback CPU are not hard heap/transport/CPU caps. Memory
incoming scans still enumerate the store and sort matches; the physical scan cap is
checked after scanning. No logarithmic reverse query or transaction claim follows.

`mutateAuthorized(store, catalog, context, changes, options)` accepts the same authored
put/delete commands as `mutate`, with required `getAuthority` plus the existing
settlement caps and optional `beforeCommit` fault hook. It authorizes existing and
requested owners before immutable-header, reference, uniqueness and business checks.
Create requires Create on the requested owner, update requires Update on both owners,
and delete requires Delete on the existing owner. Missing and inaccessible deletes both
reject with `FORBIDDEN`. No CAS protocol is introduced by this gate.

Originals and settled values are read in batches of up to 128 keys.
Each phase reads a shared target once for authorization, even when it
appears at many positions. Each position retains its own type check.
Every supplied reference needs read access, including a retained ID. Check
original and proposed target owners and recheck the settled result under the
initial and final permissions. Generated targets can first appear during
settlement. Removing a position does not require reading its old target.
See [reverse index reuse](relations.md#reuse-a-scalar-dimension).

The entire top-level `record.data.redacted` property is write-only on authorized
point, index, page and incoming reads. Replacing a record without this property
preserves the previous value. Supply a replacement explicitly to change it.
A schema can permit explicit null for clearing. Index, uniqueness and reference
selectors cannot select it. Trusted code, storage, backups and raw APIs can see
it. Use encrypted custody for secrets and avoid copying sensitive values into
other fields through trusted calculations.
Managed repairs remain privileged; direct managed/reserved-identity commands reject.
After settlement, reload authority through the **same** transaction and recheck the
original/requested/final owners and supplied reference targets. Denial, settlement
failure or commit-hook failure rolls back sources, indexes, claims, routes, generated
state and policy effects together. Results contain only `{ applied: changes.length }`,
counting accepted authored commands, including no-ops; raw derived counts and guards
are not returned. Raw `mutate`, adapter calls and low-level tree APIs remain trusted.

The [first request checkpoint](evidence/2026-11-14-js-p4b2.json) covers
the original command boundary. See [current results](checkpoints.md) for
the indexed graph, read requirements and batched checks.

## Structural owner queries and explicit anchor publication (R4)

Enable authorized actions with `access: true` on the model. The requested model's membership must bind exactly one `id`
partition role to its own trusted `{ header: 'owner' }`. Bindings to a body field
or a related record's owner do not qualify. All qualifying membership slots must
place that header in the same role position. Other typed partition values remain
ordinary query inputs.

```js
const ownerIndex = ['Invoice', ['anchor', 'owner'], ['day', 'sequence']];
const page = await engine.readAuthorized(store, catalog, context, {
  model: 'Entry', index: ownerIndex, partition: ['invoice'], limit: 10,
  range: { lower: { value: ['1', '2'], inclusive: true } },
}, { getAuthority });
```

The `partition` query array excludes the trusted owner role. The reader substitutes
each accessible owner and merges cached stream heads by the complete typed order
and stable source/slot tie-breakers. Different models and repeated memberships can
share an ordinary structural index. Every encountered occurrence is checked against
its source facts, then filtered to the requested model and qualifying slots.
Repeated qualifying slots remain repeated rows. The source owner must match the
stream owner. Returned bodies pass the same record policy used by direct and
reverse reads. Setup, candidates, refills, nodes, batches and logical bytes retain
the finite reader budgets; diagnostics stay in the privileged `onMetrics` callback.

`readPointAuthorized(store, catalog, context, { id }, options)` returns
`{ records: [record] }` for a readable point, or `{ records: [] }` for an absent or
unreadable point. Reverse traversal validates the target's identity and type but
requires no Read grant on it. The source's own policy controls every returned row.
An absent reverse target still rejects with `FORBIDDEN`; a dangling or mismatched
source/reference rejects with `CORRUPT_STATE`. Neither traversal nor an intermediate
record grants access to a source.

A model-owned declaration can explicitly publish a selected full-anchor summary:

```js
{
  version: '1', partitionFields: ['anchor'], orderFields: ['day', 'sequence'],
  roles: { anchor: 'id', day: 'integer', sequence: 'integer' },
  inputs: { amount: 'integer' },
  aggregates: { total: { monoid: 'sum', input: 'amount' } },
  publication: { anchorPartition: 0, aggregates: ['total'] },
}

await engine.readAnchorSummaryAuthorized(store, catalog, context, {
  index: ['Invoice', ['anchor'], ['day', 'sequence']], partition: ['invoice'],
}, { getAuthority }); // { summary: { total: 20n } }
```

`anchorPartition` names an `id` partition position. It must resolve to a record of
the declaring model that passes Read in the same tenant and snapshot. The optional
query `anchorId` must equal that partition value. The query uses the entire
partition and has no range or filtered-owner inputs. Only explicitly selected
aggregate names are returned; source identities, member bodies, ranks, counts and
undeclared summaries are absent. A visible `+100` contribution and a hidden `-80`
contribution therefore yield a published full balance of `20`, while row reads
return only permitted occurrences. Exact summary values retain their ordinary
Node `BigInt` representation. An empty authorized anchor fold uses the declared
monoid identity and protects its absent root.

Trusted hosts can compose `readAuthorizedInTransaction(tx, catalog, context,
query, options)` and `readAnchorSummaryAuthorizedInTransaction(tx, catalog,
context, query, options)` within one `store.read` callback. The host owns the
read-only transaction lifetime. Each operation still loads current
authority through that transaction and applies all disclosure checks. This permits
public rows, a declared full summary and independent source-derived inspection to
be checked in one snapshot.

### Member and tenant summaries

An index with `partitionFields: []` inherits read access on the declaring
resource when it and all contributing models have `access: true` and contributors
have no reference paths. This exposes all its aggregates across owners.
An explicit publication can narrow the list or specify another proof. Other
indexes require an explicit publication. Choose one proof per index.

- `publication: { memberModel: 'Line', aggregates: ['balance'] }` requires a
  query `memberId`. The actor needs Read on the declaring resource and the
  specific contributor. The engine projects the source through its current
  paths and verifies an actual occurrence in this exact partition. A readable
  line for another invoice cannot unlock this invoice.
- `publication: { tenantResource: true, aggregates: ['balance'] }` is restricted
  to `partitionFields: []`. Query with `partition: []`. The declaring resource's
  Read grant is sufficient within the current tenant. This can reveal totals
  across owners, so publish only values safe for every such reader.

Independent owner streams start in waves of up to `batchSize` within one
snapshot. Their hydrated heads are merged in exact order.

## Continuations, generations and developer tools (R5)

`createEngine({store,catalog,tenant,limits?})` supplies one fixed-tenant lifecycle
boundary over a serialized or explicitly serializable store. Configurable lifecycle
limits are `maxSources`,
`maxSourceBytes`, `maxSourceScannedKeys`, `maxCandidateKeys`, `maxCandidateBytes` and
`maxCursors`, all nonnegative safe integers. Use its `read`, `transact`, `mutate`,
`mutateAuthorized`, `readAuthorized` and `check` methods after activation.
The prepared catalog, authoritative sources and host policy keys stay shared;
only derived index/reference/claim/route/potential/reservation namespaces rotate.
A fresh namespace begins at generation zero. Every operation checks the
catalog identity. First writes through either the engine or the transaction-level
mutation API create the same active generation marker. An initialized catalog
with a missing marker fails closed. Use engine methods for all work in a
lifecycle-managed namespace. Authorized contexts for another tenant reject before provider or data I/O.
Raw adapter writes bypass this lifecycle boundary and remain privileged.

`engine.window({index,partition,range?,limit,consistency?},{cursor?,limits?})` returns a raw
window, an opaque cursor or `null`, selected limits and privileged metrics
including `scans` and `scannedKeys`. It finds the next complete occurrence
using subtree sizes, then reads the page and checks for one more match.
A page of p entries in one healthy partition of n occurrences visits
O(log n + p) tree nodes. A page can take multiple sequential read batches.

`engine.authorizedPage(context,query,{getAuthority,cursor?,onMetrics?,...readBudgets})`
accepts either form of the ordered query above and returns only `{records,cursor}`.
Each request resolves current authority and validates disclosed candidates
in the active snapshot. The owner merge keeps the full tuple, source and
slot for the next seek. Costs include authority discovery, opening streams,
residual filters, hidden contributors and looking for another eligible result.

Both page queries accept `consistency:'checked'` (default) or `'live'`.
The HTTP `kind:'page'` route passes this field inside `query`. With live
pages, each request reads the current committed state after the last complete
key. Rows inserted ahead may appear. A change of sort position can repeat
or omit a row. Live handles still bind the query, chosen index, generation
and current authority, including the HTTP session and restore fence.
Both modes bind the tenant's durable authority graph revision. Adding or
removing any parent link in that tenant invalidates an authorized cursor,
even when the link concerns another user. Start a fresh query on
`STALE_CURSOR` or when changing modes.

Each populated business root holds a random revision, size and aggregates.
Changes to member records update the affected headers, including payload-only
edits. Checked resume checks the generation, query, selected index, participating
partition revisions and current authority. A change elsewhere in a participating
partition can invalidate the cursor even outside the requested range.
Changes to other partitions usually preserve it. No global revision is written.
Full source reconstruction runs during audits and rebuilds.

Cursors are bounded random process-local handles whose positions and authority
state remain private. Resume reserves a handle synchronously; overlapping resumes
reject `INVALID_CURSOR`. Successful storage return publishes one successor and
consumes the old handle; failed reads do not consume it.
`engine.releaseCursor(handle)` frees an unused handle and returns false while it
is reserved by an active resume. Restart,
another engine instance, tampering or reuse rejects. Old-generation handles reject
after activation. This is volatile continuation, with no persistent/session-restore
promise. Page reads have their own tree and authority limits. The lifecycle
source budgets apply to inspection and reconstruction. Full checks can detect
corruption in branches that page reads never visit.

`engine.rebuild({beforeCommit?,mutation?})` performs full repair within one
transaction. It reconstructs a scratch candidate from authored facts and
the retained reservation ledger, checks it independently, verifies exact shared
source preservation, stages the new derived namespace and independently checks
that staged state again. Activation is atomic. Candidate/validator/publication
failure leaves the old active generation and its cursors usable. In-flight reads
finish before activation; old derived entries retire afterwards. A cleanup failure
returns successful activation with `retirement.pending` and an error; call
`engine.retire()` to retry. It never turns a known successful activation into an
apparent rebuild failure. By default rebuild uses the current catalog.
[Explicit additive backfill](#adding-a-model-or-operation) also accepts the
prior catalog. Changing stored source values or catching up online requires
a separate procedure.

`inspectEngine(engine)` reports active population/generation, derived keys/bytes,
work counters and runtime. `populateAdaptive(engine,records,options?)` changes
future batch size from measured latency/rejection and reports each actual atomic
batch outcome. It never silently splits a rejected batch into different semantics.
`runSeededWorkload(engine,{seed,steps,generate,verify?,readQuery?,readLimits?,dataset?})`
runs reproducible caller-authored plans and records accepted/rejected transactions,
KV gets/batches/writes, scans, logical bytes, optional window visits and latency.
`attemptedChangeBytes` sums every measured staged mutation set key/value and delete
key, including validation rollback; `publicationDeltaBytes` encodes the final
adapter change list and `committedChangeBytes` is zero for rejection. These are
different measurements. Mutation latency excludes subsequent verification and
window work. `pageScans` and `pageScannedKeys` measure actual page scans.
Stream setup and AVL visits remain separate costs. Encoded byte caps do not bound eager adapter cloning or heap allocation.

`examples/workload.mjs` exports `runWorkloadExample()` without work on import.
It uses the activity schemas, skewed partitions, equal tuple groups, exact values,
constraint rejection and injected rollback, independently checks source outcomes,
and rebuilds the final inventory. Its evidence describes this small fixture and
machine/runtime, with no production capacity or whole-transaction logarithmic claim.

## Password custody and authenticated sessions (D2a)

`createKeyring({ keys: { keyId: Buffer32 }, activeKey })` copies externally supplied
root keys into a private closure. The host keeps those keys outside database files
and backups. Its ordinary import API is `seal(JSONvalue, binding)`,
`open(envelope, binding)` and `digest(value, binding, keyId?)`. Bindings contain
`{ tenant, purpose, subject, revision, fence? }`. Revision is an exact decimal
integer string. AES-256-GCM uses a fresh 12-byte nonce and authenticates the binding,
key identifier and protocol version. HKDF-SHA256 separates tenant/purpose keys;
request digests are keyed HMACs. Envelopes retain their key identifier, so old keys
must remain available while retained envelopes or sessions use them. Unknown
protocol/key versions reject as unsupported; altered ciphertext/bindings reject
integrity. Keys are never an enumerable or serialized handle field.

`createIdentity({ engine, keyring, getRestoreFence, clock?, passwordPolicy? })`
requires a durable engine with receipt recovery. `getRestoreFence()` reads trusted
external incarnation state, distinct from the database being restored. The default
password work is scrypt `N=131072, r=8, p=1`, with a fresh 16-byte salt and 32-byte
digest, and at most two concurrent derivations per identity instance. Passwords
use their exact UTF-8 bytes. Default enrollment minimum/maximum is 12/4096 bytes;
trusted host configuration can select explicit limits. Credential envelopes are
bound to tenant, actor and revision and remain decryptable after a managed restore.
No plaintext password, password digest, salt or bearer is stored in engine state.
Original bearer results are retained only as authenticated ciphertext in receipts.
JavaScript string inputs remain transient host memory; this is not a memory-erasure
or timing-noninterference claim.

### Editing the principal graph

Privileged operators call `identity.initialize({policy, credentials: [{actor,
password}]})` once. The enrollment graph is validated, then stored as individual
private Principal records. Their typed parent references create the reverse
links. Descendant support counts and administrator markers are derived. Credentials and sessions stay private across generation
rotation.

- `identity.enroll({principal, password})` enrolls an active user.
- `identity.changePrincipals({put:[principal], remove:[id]})` replaces selected
  rows and updates affected links atomically. Either array may be omitted.
  `identity.changePrincipalsInTransaction(tx, edits)` composes with other changes.
  A second path to a descendant preserves access after the first is removed.
- Disable enrolled users with `active:false`. Removing another principal checks
  one owner prefix with a one-key limit. Cycles, orphans and removal of the last
  active enrolled administrator reject.
- `identity.resolveInTransaction(tx, actor)` lists the actor's scope.
  `identity.checkAuthority()` rebuilds the expected graph inventory and checks
  every stored membership. Reserve that full scan for audits.

### Sessions and authenticated operations

`login({ actor, password, operationId }, hooks?)` returns
`{ token, expiresAt }`. The opaque token contains a custody key identifier and 32
random secret bytes. Session state stores its keyed digest, actor, credential
revision, issue/expiry times and external restore fence. Invalid/unknown/inactive
actors receive the same authentication failure; unknown actors allocate no durable
failure/receipt rows. Known failed password proofs commit one bounded actor failure
counter per original operation. The default is five failures per fifteen-minute
window followed by a fifteen-minute lock. Wrong old-password proofs use the same
counter. Password derivation runs outside the write transaction; final credential
revision, active actor and restore incarnation are checked inside issuance.

Each successful session operation retains its encrypted original result under the
request identity and a keyed digest of the exact request, including any password
proof. A lost acknowledgement reports the adapter's `COMMIT_UNKNOWN`; repeating
that identity recovers the original result and does not mint another session or
repeat source writes. Changed requests reject. Changed-password guesses against an
existing successful login operation consume the bounded failure allowance; exact
mismatch retries do not recount. A lock prevents release of the original successful
result until expiry. Recovered login results require the
original session to remain valid. An old incarnation's result cannot be released
after restore; a fresh operation can authenticate against restored credentials.

`authenticateInTransaction(tx, token)` supplies trusted
`{ context: { tenant, actor }, getAuthority, binding }`. The private binding contains
`tenant`, `actor`, keyed `digest`, `keyId`, `credentialRevision`, `fence` and
`expiresAt`; it contains no bearer. `authenticateBindingInTransaction(tx, binding)`
is a host-worker composition point that reloads the session, current credential,
active graph, expiry and external fence. It permits recovery without storing a
bearer in worker intent. Public request handlers must accept tokens rather than
arbitrary bindings or caller-supplied actor context.

`read(token, callback(tx, context, getAuthority))` and
`transact(token, { operationId, request }, callback, hooks?)` own authenticated
engine transactions. The provider checks the session and current persisted graph
on every authority load; the transaction rechecks authentication before completion.
`mutate(token, changes, { operationId, ...settlementCaps })` composes
`mutateAuthorizedInTransaction` with that provider. It preserves both-owner checks,
read checks on all supplied references, hidden atomic settlement and final authority.
The direct `mutateAuthorized` wrapper still detaches its context/commands before
awaiting transaction admission. Its in-transaction counterpart leaves commit hooks
to the transaction owner.

`logout(token, { operationId }, hooks?)` durably revokes that session.
`changePassword(token, { oldPassword, newPassword, operationId }, hooks?)` increments
the encrypted credential revision and invalidates all previous sessions. Their
original results remain recoverable after a lost acknowledgement, including after
the old token was intentionally invalidated. Receipt/failure metadata stays private.
`issueSessionInTransaction(tx, actor)` is a privileged verified-proof handoff for an
already enrolled active actor; its caller must seal the returned bearer into the
same original-result receipt. Delivered email/phone proof issuance follows in D2b
and is not supplied merely by this handoff.

The service selects one tenant, maps its admitted username to an actor, and supplies
clock, custody keys, fences and work budgets as host configuration. Public handlers
expose authorized operations only. Raw engine transactions, principal changes,
credentials, diagnostic callbacks, inspection, generation controls and secret/worker
helpers remain privileged imports. KDF/read/receipt budgets are explicit work
limits, not whole-process heap or deployment-capacity evidence.

`identity.authorizedPage(token, query, options)` composes the R5 page reader with
current authenticated context. Its private trusted `getContinuationFence(tx,
context)` callback includes the exact session digest, credential revision and
restore incarnation in the cursor's authority fence, within the page transaction.
A replacement session cannot resume an old session's cursor even if actor/grants
and source data are unchanged. Password changes and live incarnation rotation
also reject old cursors. Unrelated source writes still allow progress with the
same session. The callback and fence values are never wire query/options fields.

## Durable effects and provider custody (D3)

Merge `...effectModels()` into the application's one catalog. The default
`messagingOperations` contains email and SMS. Supply your own mapping of
operation names to request object schemas to replace or extend that set.

```js
const models = engine.effectModels({
  ...engine.messagingOperations,
  'report.render': {
    type:'object', properties:{format:{const:'pdf'}},
    required:['format'], additionalProperties:false,
  },
});
```

The [pipeline example](../examples/pipeline.mjs) accepts the same mapping.
Register a trusted provider with matching `operation`, `version`, validation,
delivery and any recovery functions. A declaration alone cannot contact a
provider. The [custom operation test](../test/root-scheduler.test.mjs) follows
a report request through acceptance and dispatch.

Only `Credential` metadata opts in to resource access. `CredentialRevision`,
`Effect`, `EffectAttempt` and `EffectFact` remain private. The actor needs read
access to the credential under both its current and retained owners. Request
proofs, expiry, quotas and ownership are checked independently. Retained
revisions keep their original owners and encryption keys.

`createCredentialCustody({catalog,keyring,getAuthority,clock,grantMs})` supplies
privileged `storeRevision(tx,context,{id,owner?,provider,secret,rate?})`,
`revoke(tx,context,{id,revision?})` and request-bound grants. Revision secrets and
accepted requests persist as authenticated ciphertext. Request identity uses keyed
HMAC bound to tenant, effect and credential revision, protecting low-entropy proof
codes from offline guesses using database contents. Initial and final authority
checks include both current and retained-revision owner scope.

`acceptEffectInTransaction(tx,catalog,context,intent,{custody,providers,clock})`
accepts `{id,owner?,provider,protocolVersion:'1',operation,credentialId,
credentialRevision,request,dueAt?,priority?,rate?:{limit,windowMs,ownerLimit?}}`.
`dueAt` is a canonical nonnegative millisecond string before the grant expires.
The default is now. Priority is a digit string from `'0'` (first) to `'9'`
(last), default `'5'`, for ties within a queue. The owner must be the actor or
a descendant at acceptance and start. A rate pinned at credential enrollment
applies to that revision. Omit the intent rate or supply the identical policy.
An unpinned revision requires a trusted host-supplied rate per intent. The
optional positive `ownerLimit` cannot exceed `limit`. Every physical start
participates in both `EFFECT_STARTS` and `EFFECT_OWNER_STARTS` for that exact
credential revision. Both configured limits are checked before dispatch.

Email requests are
`{from,to:[email],subject,text}`; SMS requests are `{to:E164,text}`. Unsupported
protocol/operation/schema/byte limits reject before acceptance. Compose this call
with domain mutations and the original operation receipt in one `engine.transact`.
It returns `{effectId,providerOperationId}` to the host; the operation identity is
immutable. No public route accepts custody/context/provider configuration.

`createEffectWorker({engine,custody,providers,workerId,clock,leaseMs,apply,sharedQuota})`
exposes privileged `claim`, `start`, `recordResult`, `runOne`, `reconcile`, `apply`,
`drain` and `cancel`. Start commits a monotone lease epoch, exact request/revision
proof and admission charge before network I/O. The rate interval is
`(now-windowMs,now]`, including time zero when in range. A committed admission can
retain its charge after death before dispatch. Callbacks do not silently retry.
Existing starts require recovery and never send again directly.

Each worker defaults to its own UUID. Use distinct explicit worker IDs for
independent workers. An owner can request recovery of its own operation
before the lease expires. Another worker must wait for expiry or a restore
fence change. The start checks the lease and credential grant again at the
adapter's final precommit hook. Expiry there rolls back the attempt and
charge. After a slow commit acknowledgement or provider lookup, the built-in
worker checks the clock and restore fence immediately before sending.
Expiry then keeps the admitted attempt in recovery without sending. A
privileged caller using low-level `start` and a custom transport must
enforce the same handoff checks. Only a provider can fence requests already
on the network.

To combine limits across credentials or tenants, configure a trusted,
synchronous `sharedQuota` resolver on the tenant host, effect worker or
self-hosted `workerLimits`. For example, when several mail credentials
draw on one provider account, use

```js
function sharedQuota({provider, tenant, credentialId}) {
  if (provider !== 'mail') return null;
  return [
    {scope: 'owner', limit: 20, windowMs: 60000},
    {scope: 'tenant', limit: 100, windowMs: 60000},
    {scope: 'account', id: 'mail-account-1', limit: 1000, windowMs: 60000}
  ];
}
```

Return one rule, an array of distinct rules or `null` for no extra charges.
The default scope is `account`, which requires a stable account ID. The
engine derives tenant and owner from the stored effect. In these two scopes
an optional ID separates independent budgets, such as mail and payments.
Omitting it combines all credentials to which the rule applies. Account
mapping stays with the operator because different keys may share a contract.

All limits and durations must be positive safe integers. Writers sharing
a quota need the same store, physical prefix, clock basis, mapping and policy.
A different policy on an existing partition fails with `QUOTA_MISMATCH`.
Every start also checks the credential revision and its optional owner
limit. All charges commit with the attempt or roll back together. Replaying
a start adds no charge. A rate rejection defers automatic retry by the
rejected window. `await host.checkSharedQuotas()` audits the private
inventory. Charges remain stored. Activity outside the store is invisible.

Provider calls execute outside transactions. Immutable accepted/rejected/unknown/
fenced-absent facts retain the original operation, attempt and observer epoch.
Stale observations cannot select application. `apply(tx,{effect,fact})` returns
source commands; domain changes and the applied marker commit atomically. Failed
validation retains the accepted fact for application retry without a new send.
`drain` includes facts awaiting application and has finite job/read budgets.
A failed application retains its accepted fact and original provider identity,
defers its due time by the configured lease duration, reports `applicationPending`
and continues other due jobs. Later application retries do not send again. Direct
`apply`/`runOne` still throw the application failure. Malformed/missing local
attempt or credential evidence stays a diagnosed local error; `drain` isolates
that owned job rather than manufacturing provider uncertainty. Stale error cleanup
cannot change a newer lease. Storage/fence/closure failures can still stop a drain.

Unknown outcomes require lookup under the original key and retained credential.
The worker checks absence at `recordResult` for both manual and automatic
recovery. A retry requires the provider's explicit `safeRetryAfterAbsent`
capability. A provider using `providerFence` must also return a canonical
epoch at least as new as the recovery lease. The original send's own epoch
can still authorize that send. It cannot by itself authorize a retry. A
later external fence can supersede the original lease. An explicit
incarnation must match. A restored operation needs an acknowledged
reservation for the current incarnation with a strictly higher epoch.
Missing or insufficient evidence leaves the outcome unknown. Fake transports
provide an explicit durable fence-and-lookup protocol; live Brevo has no inferred
lookup/idempotency/fencing. Unreconcilable work remains unknown or isolated.
Cancellation before admission prevents a send; cancellation after admission cannot
promise suppression of external success, and accepted work may still apply.

`createEmailProvider({protocol:'resend'|'brevo',baseUrl,...})` implements distinct
HTTP payloads and authentication headers. `createSmsProvider({protocol:'brevo',...})`
uses an E164 recipient and host-selected sender. `createFakeEmailClient`,
`createFakeSmsClient` and `createFakeProviderServer` are test/demo transports with
an independently durable external ledger. Fresh fake delivery/crash evidence does
not certify live provider acceptance. External keys are host supplied; transient
JavaScript secret strings are not memory-erasure evidence.

`identity.getAuthorityInTransaction(tx)` and
`identity.inspectActorInTransaction(tx,actor)` are privileged host composition
helpers. The latter requires an active enrolled User and authenticates stored
credential integrity, returning `{tenant,actor,credentialRevision}` without a secret.

## One host for many tenants

`createTenantHost` accepts an open durable store and a prepared business
catalog. Provide the trusted keyring, restore fence and login map for each
tenant in `configure`. Keys stay out of the directory.

```js
import { createTenantHost } from './src/index.mjs';
import { reportCatalog, reportQueues, enrollment } from './examples/reports.mjs';

const host = createTenantHost({
  store, catalog: reportCatalog,
  configure: async ({tenant}) => ({
    keyring: await keyringFor(tenant),
    getRestoreFence: () => currentIncarnation(tenant),
    logins: {owner:'operator'}, queues: reportQueues,
  }),
});
await host.create(enrollment('blue', initialPassword));  // operator, once
await host.start({host:'127.0.0.1', port:8080});
```

Supply `store`, `keyringFor`, `currentIncarnation` and `initialPassword` from
the deployment. Use `/tenants/blue/v1/login`, then the same tenant prefix for
`/v1/mutate` and `/v1/query`. Encode the tenant as one URL component.
A route selects a tenant. A live session establishes the caller's authority.
On shutdown await `host.close()` and then close the caller-owned store.

- `host.create({tenant,principals,credentials,sources?}, seed?)` commits the
  directory record, principal graph, credentials, optional source records
  and trusted `seed(tx,runtime)` in one transaction. It rejects existing data.
  Make seed changes through the supplied transaction. No network calls or
  nested transactions. Enrollment is operator-only.
- `host.list()` is an async iterator over the directory in pages of 128.
  `await host.open(id)` loads the trusted runtime of a registered tenant.
  `await host.checkDirectory()` performs a full directory inventory check.
  Check individual engines and authorities separately.
- `configure` may also supply `passwordPolicy`, `objects:{storage,model}`,
  `providers` and `worker` for effects, `webhooks`, `http` service options
  and `queues({engine,identity,clock,checkFence})` returning subscriptions.
  Keep provider keys and object namespaces distinct across tenants.
- `await host.start({host,port,reconcileMs,maxJobs})` opens the listener
  and starts discovery in the background. Automatic dispatch can use the
  first published roots. `reconcileMs:0` starts one background pass with
  manual dispatch. For a complete directory walk, await
  `host.scheduler.reconcile()` and check `host.scheduler.progress()`.
  An unfinished walk and partial totals are normal during startup.
- The host enumerates tenants and scans active root headers for indexes with
  an integer minimum. This can include business indexes. Each transaction
  reads at most 128 headers. Generation changes interrupt that tenant's
  scan. A slow tenant occupies one discovery lane. Other lanes can publish
  independently up to `scheduling.concurrency` (default 4).
- A request, a populated candidate prefix or a catalog installation may
  open a tenant runtime. The host keeps at most `maxIdleTenants` idle
  runtimes (default 128, zero disables caching). `host.cache()` reports
  `{runtimes,idle,maxIdleTenants}`. Requests, executing workers and active
  scans can pin their runtime. A queued group keeps a lightweight route
  and its summary. A known route can refresh without configuring the
  service again. Dispatch opens the runtime on demand and checks its
  restore fence and route. Keep routing stable for the life of the host.
  For direct operator work, use `await host.withTenant(id, async runtime => { ... })` to pin it
  until the callback settles. After eviction, a new runtime cannot resume old
  page handles. A retained `open` handle may still access the engine but loses
  local wakeups. Reopen after a restore.
- Enrollment announces populated roots after commit. A local edit can wake
  an empty queue. A missed signal or remote write is repaired on a later
  pass. Configuration failures are reported and retried. Install compatible
  revisions per tenant and avoid running overlapping catalog versions.

### Scheduling from durable roots

`EFFECT_QUEUE` partitions by operation and state within the engine tenant,
orders by due time and priority, and maintains count and minimum due time.
Only pending, leased, started, unknown and succeeded roots need worker attention.
`worker.drain({ partition: ['email.send','pending'], maxJobs: 10 })` reads a
bounded due page from that partition. Omitting the partition compares the heads
of all eligible queues. Eligibility is checked again in the worker transaction.

```js
const scheduler = createRootScheduler({
  subscriptions: [...effectSubscriptions(engineA, workerA), ...effectSubscriptions(engineB, workerB)],
  concurrency: 4,
});
await scheduler.reconcile();
await scheduler.summary();              // all registered tenants and operations
await scheduler.summary('email.send');
await scheduler.peek({ limit: 5 });
await scheduler.dispatch({ maxJobs: 20 });
scheduler.start({ reconcileMs: 60000, maxJobs: 20 });
// At shutdown, before closing the engines
await scheduler.stop();
```

These are trusted host functions. Register each tenant, index and partition once.
A custom subscription supplies `{engine,index,partition,resource,run,priority?,due?,maxWorkers?,admitWhen?}`.
The index needs a minimum integer aggregate named by `due` (default `nextDue`).
Use nonempty resource names. Among **all currently eligible roots** a
smaller subscription priority wins. Equal priorities prefer earlier wake
times and exact ties take turns. Priority never advances a future job.
Sustained higher-priority work can delay lower-priority queues.

Optional `admitWhen` on the scheduler and on each subscription gates **local
dispatch**. All supplied conditions must pass. For example,
`{cpuAvailable:{gte:0.7},memoryAvailable:{gt:0.2},now:{gte:1000}}` requires
70% free CPU, more than 20% free memory and a clock reading of at least 1000 ms.
Use a number for equality or combine `gt`, `gte`, `lt`, `lte`, `eq` and `neq`.
The scheduler clock supplies time. A synchronous `sampleSystem()` supplies
fractions from 0 through 1. Missing or invalid readings block the corresponding
condition. One observation is shared by the gates and execution controller
per ordinary dispatch. Placement adds a final live veto after the queue
reads. The controller must return a nonnegative safe integer `admit`.
A blocked subscription waits for `retryMs` while dispatch considers a bounded
page of other groups. Conditions can change after admission. Host measurements
confer no durable rights or leases.

Advisory triggers observe admitted work. The scheduler passes its captured
clock and any host readings into `evaluate(metrics, {now, system})`. Standalone
evaluation uses the registry clock and sampler. Missing or invalid resource
measurements do not match a condition. Clock readings and cooldowns use
integer milliseconds. Large exact dates arrive as BigInt. Callbacks can
await scheduler reads because evaluation runs outside the scheduler lock.
Manual `dispatch` waits for its advisory call alongside the workers. Automatic
dispatch keeps at most one observer running and one latest snapshot waiting.
A slow observer can miss intermediate snapshots. Shutdown discards queued
observations and does not wait for advisory code. Use durable queue records
for work that must survive missed signals.

To rank ready roots by more fields, supply the scheduler with
`dispatchOrder:{fields:['class','largestFirst'],project:({priority,count})=>[priority,-count]}`.
The pure projector receives the same detached snapshot as the optional
runtime projection below. Return one safe integer or equivalent bigint per
field. Ranks compare lexicographically. `peek` shows chronological wake
order for diagnostics, while dispatch searches the eligible prefix by rank.

`run({maxJobs,workerIndex,offset})` must limit
its work, recheck the source transactionally, and return `{outcomes}`. Handlers
share the total job budget across at most `concurrency` active workers.
A root defaults to one worker. Use `maxWorkersPerGroup` or an explicit
subscription `maxWorkers` to permit parallel workers. The zero-based
`workerIndex` is local to a dispatch and group. `offset` hints at the first
rank to try. Uneven job budgets use cumulative widths and concurrent waves
start beyond ranks still reserved on this host. Queue positions may shift
after any commit. The scheduler serializes decisions and lets the
handlers run independently. Manual dispatch awaits its own handlers.
Automatic dispatch reserves a share of the budget per worker, leaving slots
for later arrivals. `stop()` drains admitted handlers. A synchronous
optional `capacity({groups,count,nextDue,wake,now,resource,maxJobs,readyGroups,
queuedInReadyGroups,activeWorkers,reserved,aggregates,selectedGroups,selectedDue,
unorderedGroups})` can lower the budget to zero.

`readyGroups` and `queuedInReadyGroups` report the current runtime prefix.
The latter includes future tasks in those groups. For each selected group
where every binding orders first by the exact due selector, a subtree
count finds the number due at the current clock including ties. This costs
O(log n) node reads per group and reads no task bodies. `selectedDue` sums
these counts as a bigint. `selectedGroups` includes the `unorderedGroups`
whose custom minimum permits only a conservative one-job offer each.
With `jobsPerWorker`, start with selected due work plus one per unordered group.
Selected counts exclude roots at their worker cap or whose entire due
prefix this host already reserved. Future jobs in a busy root cannot
occupy a slot ahead of other eligible roots on the same bounded page.
Subtract only the unfilled portion of each
active worker's target in scope, then divide positive remaining demand by the
target and round up. Job reservations and concurrency still cap dispatch. Group
shares are capped at the respective count. These observations can come
from different snapshots. Workers still validate membership, leases,
credentials and quotas. No global due count is inferred.

Empty work delays a group by `retryMs` (default 1000). Repeated failures
double the delay up to 64 times the base. With a transactional engine, a
failed or empty handler that leaves the queue due records one KV deadline
and failure step per logical queue. All processes using that store check it
when counting selected queues. Built-in queue workers, effect claims and
accepted-result application also check inside the transaction. Direct
application and `runOne` respect a postponed application even without a
scheduler. A later failure cannot shorten its deadline. Application retries
never repeat the external send.

The guarantee starts at the deadline commit. A worker already executing
may finish. A crash before recording a failure, a read-only adapter or an
unavailable store can leave only a local delay. `onError` reports
`RETRY_PERSISTENCE_FAILED` on a bookkeeping error. Claim conflicts, unknown
commits, closure, fencing, admission gates and failed due-count reads use
local backoff so one host cannot suspend healthy peers for those reasons.
Custom handlers must still transactionally protect any business retry rules
and leases. Use synchronized clocks and consistent retry settings. The host
bounds callback I/O.

`const unregister = await scheduler.register(entries)` adds groups immediately.
`await unregister()` removes them and waits for their active handlers. An
optional `discover({signal,batchSize})` supplies a complete trusted
iterable or async iterable. Honor the abort signal during external I/O
so shutdown can drain the iterator. Keep engine identity, resource, priority
and due selector stable until removal. Static registrations cannot overlap
this directory. The scheduler publishes up to `reconcileBatchSize` roots
per discovery batch (default 256). A slow async source can publish a shorter
page. A failed traversal retains already published changes, skips the
absence sweep and returns `discoveryError`. A shared host that cannot read
one tenant keeps that tenant's entries and can remove confirmed missing
roots elsewhere.

Set `maxDiscoveredGroups` on a scheduler with a complete `discover` source
(or `scheduling.maxDiscoveredGroups` on the tenant host) to retain a bounded
working set. The default keeps all discovered queues. A positive limit
caps resident discovered queues and separately caps pending hints and
remembered superseded keys. Fixed subscriptions and active tasks have
independent lifetimes. With a cap, `summary`, `peek`, runtime projections
and capacity queries describe **only the resident set plus fixed groups**.
`progress()` adds `residentGroups`, `maxDiscoveredGroups`, `queuedHints`
and cumulative `displaced` and `deferredHints` counters. Completion describes
directory coverage, even when most entries did not fit.

Discovered queues keep local retry deadlines and backoff steps across
eviction. The scheduler retains up to `max(256, maxDiscoveredGroups,
concurrency)` small retry entries. `retrySlots` includes expired entries
waiting for reuse. `retryOverflows` counts displacements of live deadlines.
During overflow a newly discovered queue without a slot can wait until
the last displaced deadline. Its next failure can start at the base
delay for local errors. Stopping discards the local window. Committed
queue cooldowns, job deadlines, leases and provider limits survive
scheduler restart. The next successful scheduled handler clears the
expired deadline it observed. Direct queue deletion or draining outside
the scheduler can leave an expired marker until the next scheduled success.

The window keeps ready queues ahead of sleepers, then the nearest future
wake times. At each pass equal-priority peers rotate by queue identity.
A retrying group triggers a rotation across ranks for the next ready
window so an unavailable worker condition can yield to other queues.
Normal dispatch still applies the configured rank and exact eligibility
checks inside the window. A displaced queue or excess hint may wait for
later discovery passes. Enable periodic reconciliation or call `reconcile()`
repeatedly when driving a capped scheduler by hand. Size the window and
pass interval for the tolerated delay. This mode trades complete runtime
totals and potentially longer waits for bounded resident state.

For additional runtime indexes supply `projection: {catalog, model, project}`.
`project({tenant,index,partition,resource,priority,count,nextDue,wake,aggregates})`
receives detached values. Return model data, converting exact integers to
decimal strings, or `undefined` to skip this root. Use ordinary memberships,
orderings and monoids on a pure model without paths, references, uniqueness,
calculations, managed sources, transitions, charge windows or validators. Query with
`await scheduler.aggregate({index,partition,range})` (range optional) or
`await scheduler.window({index,partition},options)` with normal window limits.
With a capacity callback you can also supply
`projection.capacityQuery({resource,now})`. Return an aggregate query over a
projected index or `undefined`. The scheduler passes that range's summaries
to `capacity` as `aggregates` during the same decision. For example, a sum of
weights for groups due in the next minute can determine the budget. The
built-in due order still controls dispatch. See the
[working example and checks](../test/root-scheduler.test.mjs).

`engine.subscribeIndex(signature, listener)` returns an unsubscribe function.
A successful local transaction signals each affected partition once. Signals
carry the tuple only. A rollback sends none. A lost acknowledgment, another
writer or a restart can leave the cache stale. `flush()` rereads queued
changes in batches. Before the first walk a manual flush or dispatch
initiates reconciliation. `start()` schedules an eager first pass and handles
signals and wakeups independently of the directory reader.
`reconcile()` starts a full walk, or joins and expedites the current walk.
It returns `{roots,failed}` plus `discoveryError` on traversal failure.
`roots` counts observations considered. Explicit subscriptions can include
empty partitions. A tenant host counts matching populated headers.

Use `scheduler.progress()` for `running`, `pass`, `batches`, `tenants`,
`roots`, `failed`, `removed`, `complete` and the last successful
`completedAt` in epoch milliseconds. Finished passes include `durationMs`.
Coverage means that traversal succeeded. The directory is read across
snapshots, so totals can still lag concurrent writes. Automatic walks use
the previous tenant count (or registration count) and elapsed work time
to spread batches across `reconcileMs` (default 60000). One million tenants
over six hours implies about 46.3 tenants per second, plus the cost of
reading populated headers. The interval is a target. Slow reads, new
tenants and foreground work can extend it. Walks never overlap.

`summary()` and `peek()` inspect the published subset. Count includes future
tasks and in-flight leases. `nextDue` comes from storage and `wake` includes
local backoff.
No global runtime summary grants permission, reserves a task or admits a quota.

## Delivered email and phone proofs (D2b)

`identity.getAuthorityInTransaction(tx)` is a privileged current-policy provider
for host components such as credential custody. It uses the existing identity graph.
`identity.inspectActorInTransaction(tx, actor)` privately checks enrollment, current
credential integrity and active User membership and returns `{ tenant, actor,
credentialRevision }`. Neither is a public request entry point.

`createIdentityProofs({ engine, identity, keyring, getRestoreFence, custody,
providers, deliveryContext, contacts, channels, clock?, proofPolicy? })` uses the
same prepared catalog, the D2a identity graph and the D3 effects pipeline. Contacts
are operator-selected `{ actor: { email?, phone? } }` for already enrolled users;
this does not enroll or manage principals. Channels bind each delivery kind to its
provider registry key, credential ID and exact revision. Email also declares `from`.
The delivery principal needs current owner scope and read access to Credential.
Recipient actors and delivery authority have separate roles.

`begin({ actor, channel: 'email' | 'phone', operationId }, hooks?)` privately admits
one delivery and returns only `{ proofId, expiresAt }`. The service maps admitted
usernames to actors; it does not accept actor IDs or contact replacements from
clients. One transaction records the bounded actor admission, private proof state,
encrypted provider intent and sealed original admission result. Email sends the
canonical email request; phone sends the canonical `sms.send` E164 request. No code
is returned by admission or generated by the client. Fake transports exercise local
HTTP protocols; live delivery requires operator credentials and provider acceptance.

Default codes have eight cryptographically selected decimal digits, expire after
five minutes, allow five distinct failed proof operations and permit three proof
starts per actor per fifteen minutes. Trusted configuration can raise the code length
to ten digits and select finite limits. The actor admission counter survives restart.
Stored counters are validated independently of the current limits. A lower maximum
throttles valid history in its active window; expired or changed-incarnation
admission windows reset before the new policy applies. Malformed history remains
corruption, while a lowered attempt limit can deny an existing active proof.
Unknown/missing-contact actors create no durable proof or receipt. Failed completion
records one bounded attempt and encrypted original denial per request identity;
retries do not recount. Changed requests against a committed completion also consume
the same bounded allowance through sealed HMAC-identified mismatch receipts; exact
mismatch retries do not recount. The cap blocks further original bearer release.
Locked, undelivered, expired and consumed proofs deny new completion identities.

`applyDelivery(tx, { effect, fact })` is a private worker planner. It marks delivery
only from the effect's current accepted provider fact and returns no source commands.
The worker commits that metadata with applied effect state. Unknown external outcomes
keep proofs undelivered until original-key reconciliation establishes acceptance.
The planner never issues a session. Expired, restored, contact-changed, credential-
changed or revoked proof targets remain unusable even if an old delivery completes.

`complete({ proofId, code, operationId }, hooks?)` checks current enrollment,
credential revision, operator contact, exact expiry, delivery and restore incarnation,
then consumes the proof and issues one D2a session within the same original-result
transaction. It returns `{ token, expiresAt }`; the durable result is AES-sealed.
Different or repeated concurrent operation identities cannot mint duplicate sessions.
A committed original completion can recover after the proof deadline while its
issued session and target binding remain valid and recovery attempts are available. Changed requests reject, and restored receipts cannot
release pre-restore bearers. Key rotation retains keys needed by encrypted delivery
payloads, keyed request/proof verifiers and original receipts. No plaintext password,
proof code, root/provider secret or bearer is stored in application KV or receipts.

Proofs are private versioned identity protocol metadata, not a second application
schema or grant DSL. Public handlers must apply request byte limits and expose only
the two sanitized results; contacts, private delivery state, effect IDs, key custody,
worker callbacks and raw transactions remain host imports. Logical limits do not
establish whole-process memory, live-provider delivery or deployment capacity.

## Local objects and fixed authenticated HTTP (D4)

`objectModel()` supplies an ordinary Object source declaration; merge it with domain
and effect models before preparing the one catalog. Its fields are
`{state:'pending'|'ready',bytes,sha256}`, with exact safe integer byte sizes up to
256MiB, a lowercase SHA256 and no additional fields. Optional typed attachments
require read access to every supplied Object. Reference deletion policy
still applies; remove attachments before tombstoning a referenced Object.

`await openObjectStore({engine,identity,keyring,getRestoreFence,storage,model,
clock?,limits?,onPhase?})` requires durable storage and matching tenant identity.
Use `storage:fileStorage(absoluteDirectory)` for the local adapter with private
`stages/` and `objects/` directories. Give each tenant its own directory.

A trusted `storage({tenant,model})` factory may instead supply these asynchronous
operations. The [adapter test](../test/objects.test.mjs) recovers after a lost
promotion reply. All byte operations run outside database transactions.

| Operation | Required behavior |
| --- | --- |
| `stage(id)` | Create an exclusive writer with `write(chunk)`, durable `commit()` and `close()` on failure. |
| `promote({stage,file,bytes,sha256})` | Verify and publish immutable bytes. Repeating after a lost reply must succeed for the exact same bytes. |
| `read({file,bytes,sha256})` | Verify the bytes and return a readable stream. |
| `discard(stages,file?)` | Idempotently remove the listed stages and optional final object. |
| `list()` | Return stable inventories `{stages,objects}` of private names. |
| `inspect(kind,name,limit)` | Recompute `{bytes,sha256}` within the byte limit. |

Defaults are
16MiB per object, five-minute grant,30s upload,4 concurrent uploads,8 attempts and
100 reconciliation rows. `onPhase` is a privileged fault/observation callback.
Only server-selected random names enter paths. Source records and opaque lifecycle
metadata commit together; files are streamed, hashed, fsynced and reconciled outside
transactions. File/source checking derives expected ready bytes from source facts.

The dedicated APIs are `begin(token,{operationId,id,owner,bytes,sha256})`,
`upload(token,uploadToken,asyncByteStream)`,
`finalize(token,{operationId,id,uploadToken})`,
`remove(token,{operationId,id})`, `transfer(token,{operationId,id,owner})`,
`status(token,id)` and `download(token,id)`. Begin returns an opaque upload grant,
bound to exact issuing session, incarnation, owner, size, digest and expiry. Upload
persists bounded attempt evidence; finalize persists intent before file promotion,
then current authority, ready source and original result commit atomically. Original
finalize recovery cannot select another grant/version. Concurrent promotion drivers
recheck the exact destination and digest when a stage disappears; reconciliation
cannot abort valid promoted bytes as missing. Downloads require current
Read and return `{bytes,sha256,stream}`. Transfers require both owners; pending
transfers abort old grants. Tombstones commit with source deletion, while cleanup
preserves later versions. Original begin recovery rechecks session and Update.

Privileged `reconcile({maxJobs?,after?})` returns bounded progress and an opaque
internal row cursor. It completes valid finalizations and cleans aborted/tombstoned
versions. Unsupported/corrupt bytes cannot activate. `checkFiles({maxFiles?,
maxBytes?,maxSources?,maxRows?})` checks complete source/private-row/file identity,
hashes ready/staged files and detects concurrent inventory changes; defaults are
10000 files/sources/rows and256MiB total file bytes. Source and retained-row scans
use pages of at most128 keys within each snapshot; cleaned historical rows still
count toward `maxRows`. `inspectFiles()` remains private.
These scans and per-download hashing are proportional work, not logarithmic queries.

`createService({engine,identity,logins,objects?,inbox?,
operations?,...limits})` exposes fixed HTTP handlers. Host usernames map to existing
actors; all other authenticated routes derive actor/tenant from live Bearer tokens.
The model's `http` declaration controls exposure. Generic writes to object
metadata and webhook target models are prohibited.
The trusted host supplies operations as functions or `{authenticated,handle}`;
authenticated extensions receive a validated bearer and must own final transactional
authority checks. Anonymous proof begin/complete handlers map usernames themselves.
No client supplies an actor, tenant, authority provider, secret key, transport or
raw engine command. Generic mutation sets trusted tenant/creation time/default owner.

| Route | Request / result |
| --- | --- |
| `GET /health` | Sanitized status only |
| `POST /v1/login` | `{username,password,operationId}` → opaque session |
| `POST /v1/logout`, `/v1/password` | Existing identity inputs; Bearer required |
| `POST /v1/mutate` | `{operationId,changes}`; puts accept only id/model/owner?/data |
| `POST /v1/query` | `{kind,query,model?,cursor?}`; kind point/index/page/distinct/incoming/summary |
| `POST /v1/objects/begin`, `/finalize`, `/remove`, `/transfer` | Dedicated object inputs above |
| `PUT /v1/objects/upload` | Bearer, `X-Upload-Grant`, octet-stream bytes |
| `GET /v1/objects/:id`, `/:id/data` | Current-authority metadata or streamed bytes |

Query contracts are the existing authorized contracts; only a page accepts a cursor.
Summary output contains solely declared published aggregates. JSON routes default to
256KiB input,4MiB output,100 page/change items and32 active requests. Upload/download
defaults16MiB; request/body/download deadlines default30s. Strict UTF8/JSON and
field validation reject malformed input, query strings and browser Origin. Errors
contain a sanitized code; hidden IDs, secrets, counters, ranks and raw diagnostics
are not wire fields. `listen({host,port})` defaults loopback/ephemeral and `close()`
stops admission and drains admitted requests. TLS/proxy and browser integration are
operator deployment choices. Logical byte limits do not prove a heap/capacity bound.

### Authenticated webhook inbox

Use `Webhook: webhookModel({targets:['Payment'],payload:payloadSchema})` in
the catalog. The model is private. Configure `openSelfHosted({webhooks,...})`
or pass `inbox = createWebhookInbox({engine, providers:webhooks})` to
`createService`. Each domain handler is trusted and synchronous.

```js
const webhooks = {
  gateway: {
    key: signingKeyBuffer,
    targetModel: 'Payment',
    sequenceField: 'revision',
    parse: input => ({ eventId:input.id, sequence:input.sequence,
      targetId:input.context.payment, payload:input.payload }),
    matches: (row,event) => row.data.account === event.payload.account
      && row.data.amount === event.payload.amount,
    apply: (row,event) => ({ ...row.data, status:event.payload.status }),
  },
};
```

The example assumes a signed event with a per-target increasing sequence and
a host-chosen target ID. Validate all provider-specific identifiers, amounts,
currency and legal transitions in your own functions. Reserve the revision
field for this stream. Use a different signing key for every provider and
tenant, at least 32 bytes. The built-in protocol accepts JSON at
`POST /v1/webhooks/<provider>` with hex HMAC-SHA256 over the raw body in
`x-webhook-signature`. No browser origin, domain or bearer token authenticates a
provider. The configured route selects the verification key. This is an
explicit protocol, without automatic compatibility with third-party formats.

Alternatively replace `key` with
`verify({tenant,provider,signature,body,headers})`. It receives a private
copy of the raw bytes and HTTP headers. Only a resolved boolean `true` admits
the event to JSON parsing. Bind the signature to the expected tenant and
provider. The [Ed25519 test](../test/webhooks.test.mjs) demonstrates this.

Event IDs and target IDs are nonempty strings. With `sequenceField`, return
a canonical nonnegative integer string as `sequence`. Omit both for a stream
with event identity alone. Such a stream deduplicates retries but cannot
establish order between distinct events. The provider and signed event ID deduplicate the
parsed event within a tenant. Changed content for the same identity returns
409. Successful acknowledgment follows durable commit. Processing rechecks
the target and, for ordered streams, applies only a newer sequence. The new target data, revision
and event status commit together. Stale events receive a terminal marker.
Invalid transitions are isolated. Transient storage failures leave work for
retry. Keep handlers free of external side effects. The persistent event and
its typed reference are retained, so target deletion requires retiring references.
Event payloads are stored as supplied. Store only required fields.

`inbox.subscriptions()` plugs into the same scheduler. With automatic scheduling
disabled use `runtime.drainWebhooks(provider,{maxJobs})` or
`inbox.drain(provider,{maxJobs})`. The inbox requires durable storage.
The service rejects generic writable target models. See the
[HTTP and restart tests](../test/webhooks.test.mjs).

### Optional shared predictions and host presence

A trusted host can share observations with Dragonfly. Supply a dedicated,
connected, text-mode Redis-compatible client with `sendCommand(string[])`.
The operator owns connection limits, authentication, TLS, disconnect handling
and shutdown. Choose a deployment identifier unique to the store and change
it after a restore. Keep this interface private to trusted workers.

```js
const hints = createDragonflyAdvisories({
  client, deployment: 'shop-production-incarnation-7',
  ttlMs: 15000, timeoutMs: 100, maxInFlight: 16, maxBytes: 65536,
  sampleSystem, // optional synchronous local CPU and memory fractions
});
await hints.start(); // publishes this process's presence, then renews every TTL / 3
const report = await hints.readPrediction(engine, 'ownerLoad', ['shop', 'mail']);
const publisher = await hints.readPresence(report.serverId);
// A local wake or a periodic observer can request a fresh KV snapshot.
await hints.readPrediction(engine, 'ownerLoad', ['shop', 'mail'], { refresh: true });
hints.stop(); // stops renewal. Already published information expires by TTL.
```

Overlapping ordinary reads through the same advisory instance, derived
runtime and partition can share one lookup. Each caller gets its own
report object. The instance tracks at most `maxInFlight + maxQueued` prediction keys.
Completed reads leave no local cache. A fresh `refresh: true` request
bypasses and detaches any earlier shared read for that key. Later readers
stop joining a slow lookup after the shorter of `ttlMs` and `timeoutMs`.
The underlying KV read still has the store's own deadline.

At most `maxInFlight` cache commands run concurrently (default 16).
Up to `maxQueued` additional reads (default 64) wait in arrival order
within their original timeout. Set it to zero for immediate fallback.
An expired queued read never starts. When the queue fills or all active
commands are stalled, predictions fall back to KV. Optional publications
can be dropped at capacity. Bound application concurrency separately.
For example, admitting 96 simultaneous distinct reads on an otherwise
idle client with 16 active commands needs at least 80 waiting places.
Increasing this bound trades more retained requests for fewer fallbacks.
Only use it if the reads can still finish within the timeout.

Each instance owns an ephemeral server ID. `publishPresence()` also works
without a timer. The default observations use OS CPU counter deltas and
free memory divided by total memory. Supply container-aware measurements
when host-wide readings are unsuitable. Missing or expired presence returns
`null`. In addition to CPU and memory fractions, a heartbeat can include
`workerSlots`, a nonnegative safe integer supplied by `sampleSystem`.
Report the number of workers the host can currently accept. Zero
advertises no spare capacity. Without this field peers assume equal
wave widths. Supply live local measurements for scheduler gates.

Predictions cover catalog-declared eventual partitions. Keys include the
deployment, catalog identity, derived namespace, index ID and typed partition.
Reports contain `source` (`dragonfly` or `kv`), `serverId`, `observedAt`,
`expiresAt`, estimated `size` and `aggregates`, `pendingCount` and `uncertain`.
Times are UTC milliseconds. BigInt values travel as decimal strings.
Uncertainty describes the observation when made. Even a fresh zero may
already be stale. Clock skew and eviction can affect these hints.

A miss, timeout or forced refresh calls `derived.readEstimate`. Errors from
the KV propagate. Cache reads use bounded `GETRANGE`. A single-key `EVAL`
replaces only the bytes seen before refresh and sets an expiry. A slow
reader therefore cannot overwrite an intervening different report. Eviction
can erase the comparison history. Outstanding timed-out cache commands
count toward the concurrency limit until they actually settle. Configure
the client to bound retries and offline queues. No storage transaction,
claim or lease depends on this connection. The caller chooses which
partitions to share. Keep durable discovery and the local dispatch checks
running independently of the reports.

### Optional decentralized placement

Pass `placement` and a synchronous `sampleSystem()` to the root scheduler
or the tenant host's `scheduling` options. By default, only queues with
the same leading rank can change places. With ordinary numeric priorities,
`maxPriorityGap` allows a queue to move ahead if its priority is at most
that many units above the best ready priority. Lower numbers run first.
For example, a gap of two lets priority 7 share a decision with priority
5 while protecting both from priority 8. The gap must be a nonnegative
safe integer. A custom `dispatchOrder` requires the default gap of zero.

For shared placement, each process calls `await hints.start()` and
`hints.stop()` at shutdown. Exchange process IDs through the trusted host
environment. The following example assumes two declared eventual
projections partitioned by tenant. Tune the units to the application.

```js
const scheduler = createRootScheduler({
  subscriptions, sampleSystem,
  placement: {
    advisories: hints,
    peers: () => currentServerIds,
    maxPriorityGap: 2,
    lookahead: 8,
    timeoutMs: 25,
    prediction: ({ tenant }) => [
      { id: 'waiting', partition: [tenant] },
      { id: 'recentFailures', partition: [tenant] },
    ],
    score({ group, host, predictions: [waiting, failures] }) {
      const age = Math.min(Number(group.waitMs) / 60000, 10);
      const demand = waiting ? Math.log1p(waiting.size) : 0;
      const penalty = failures ? Math.log1p(failures.size) : 0;
      return age + demand - penalty - Number(group.priority)
        + Math.min(host.cpuAvailable, host.memoryAvailable);
    },
  },
});
```

For local scoring alone omit `advisories`, `peers` and `prediction`.
The scorer then sees one host with ID `local`. For shared placement,
`peers` is a list of up to 64 server IDs or a synchronous callback
returning one. The scheduler ignores its own ID, missing reports and
expired reports. Without a scorer, queues retain their rank preference
and a deterministic affinity weighted by available CPU and memory
selects preferred hosts.

A pure synchronous `score({ group, host, prediction, predictions, now })`
returns a finite number. A larger score favors the queue and host.
Read-only group fields include `tenant`, `index`, `partition`, `resource`,
`lane`, `priority`, `count`, `wake`, `nextDue` and `waitMs` (time since
`nextDue`). Metric fields and `now` use bigint. The host supplies
`serverId`, `cpuAvailable` and `memoryAvailable`. Optional
`prediction(group)` returns one reference, up to eight references in
order, or `undefined`. It requires a scorer. Missing, expired or
uncertain signals retain their positions as `undefined`. The singular
`prediction` argument is `predictions[0]`. Even a fresh zero can be stale.

The scheduler considers the first `lookahead` ready queues by rank
(default 8, range 2–64). A positive gap with a scorer also considers
up to that many earliest wake times within the same priority bound.
The best combined score can lie outside these bounded views. The
scheduler assigns distinct queues across the reported worker slots.
When score, rank and wake time tie, prefer the least recently assigned
queue, including peer assignments. This rotates a stable set of ready
queues when hosts agree on the placement history. A turn is advisory.
Eviction, different bounded pages, differing budgets or a missed wave
can put hosts out of step.

While a peer report is fresh it scores its own host using its last
successful heartbeat when available. Live local conditions and actual
slot limits still control admission. A small queue can give its unused
share of the job budget to other selected queues.

A peer assignment defers a local attempt for at most one `retryMs`
grace period before allowing takeover on the next eligible dispatch.
The clock starts on first deferral and fresh heartbeats cannot extend
it. A scheduler remembers up to twice `lookahead` such deadlines across
directory evictions. At saturation it allows competing claims. Advice
can be lost on restart. Missing peers, differing observations, short
grace periods or changing candidates can still produce overlapping
attempts. Choose a grace period compatible with normal claim times
and keep periodic discovery running.

Errors, changed candidates or an observation timeout (default 25 ms)
leave ordinary ordering in place. At most 16 advisory reads run at
once per scheduler. A timeout prevents starting further reads in that
batch. Outstanding calls must settle before another batch starts.
Manual and automatic dispatch check local gates and budgets again.
Every handler must still verify and claim work transactionally.

## Linux runtime, recovery and release (D5)

The [deployment guide](deployment.md) owns operator recipes. `readDeployment(path)`
and `readKeyringFile(path)` read bounded private regular files; symlinks, public
permissions and unsupported formats reject. `writeDeployment({deploymentFile,
descriptor})` creates the initial fsynced descriptor without replacing an existing
installation. A descriptor binds version, explicit cluster file/prefix, object root,
tenant, catalog identity and external incarnation; restored descriptors also retain
known previous incarnations and original backup/activation identity. Keys stay external.
Initial publication links a complete fsynced staged file into the absent destination,
so concurrent initializers have exactly one winner; `DEPLOYMENT_EXISTS` never
overwrites an existing selection. A published descriptor can retain its second
private staging link after interruption. Descriptor reads accept that state;
keyring and backup artifacts still require a single link. A failure after publication
reports `COMMIT_UNKNOWN`; inspect the selected descriptor before retrying.

`openSelfHosted({descriptor?,deploymentFile?,definition?|catalog?,keys?|keyring?|
keyringFile?,activeKey?,logins,contacts,channels,providers,deliveryContext?,...})`
opens the selected Linux FoundationDB installation. Select one catalog and one
custody source. It validates actual adapter location against the descriptor.
Engine, identity, proofs, custody, effects, objects and HTTP share that catalog and
current identity policy. Candidate open starts no listener or worker. Service and
worker tuning fields cannot replace those fixed components. Host clock, password,
proof, engine/object limits and private callbacks remain trusted configuration.
`objectCheckLimits:{maxFiles,maxBytes,maxSources,maxRows}` supplies finite positive
overrides for bootstrap and explicit audits. Defaults are 10,000 entries
and 256 MiB of files. Increase these budgets as retained state grows.
Paged checks still accumulate bounded inventories and obey native lifetime limits.

`runtime.bootstrap({operationId,policy,credentials,sources,providerCredentials})`
is privileged initial enrollment. A private HMAC claim binds the entire original
request and catalog. Interrupted claim/identity/seed phases resume under that exact
identity; final seed/provider changes and original receipt commit together. Completed
bootstrap never reseeds or rotates provider revisions on replay. A different request
cannot take over the namespace. Bootstrap includes source and file checks.
Credentials and provider secrets never persist as plaintext.

`runtime.start({host?,port?,workerIntervalMs?,maxJobs?,audit?,scheduler?})`
checks readiness and the restore fence. For an already bootstrapped tenant
it installs compatible additions. The operator must update the deployment
descriptor to the exact prepared catalog identity. The scheduler reads
queue root headers.
Pass `audit:true` for complete authority, source and file checks before opening
the listener. Defaults are loopback, ephemeral port, a 60-second repair
interval and one job per dispatch. Local commits wake the dispatcher
immediately. Zero interval disables local worker admission.

Pass `scheduling` to either `openSelfHosted` or `createTenantHost`.
The self-hosted entry point also accepts its original `schedulerOptions`
name. Use only one. Both support placement, capacity, admission,
worker and job limits, retry delay, reconciliation batch size, custom
dispatch order and projections. Only the tenant host has a discovery
source and supports `maxDiscoveredGroups`. Hosts own subscriptions,
discovery, clock and error handling. Unknown policy keys are rejected.
Configure placement on an externally supplied scheduler directly.

To share workers across tenants, start one scheduler in the host and pass
`{scheduler:shared}` when starting each runtime. The host owns the interval
and job budget. Each runtime keeps its own descriptor, custody and listener.
Close the runtimes to unregister and drain each tenant, then `await shared.stop()`.
With the local scheduler the runtime owns the interval and budget.
With `maxJobs` above one, up to four independent roots can run concurrently.
Workers can progress alongside unrelated requests and uploads.
HTTP health
uses runtime readiness:200 for ready/ok,503 for unavailable/stopped/uninitialized.
It contains no target, secret or diagnostic fields. `runtime.health()` is also an
importable sanitized status. A changed selected descriptor/incarnation makes the
old runtime unavailable; reopen the newly selected installation explicitly.

`runtime.drainEffects(options)` and the returned identity/proof/object/engine/worker
facades register work synchronously before async admission. HTTP work is registered
before reading its body; accepted JSON/upload requests may finish domain calls during
the pause and drain before maintenance. Nested work is tracked;
escaped async contexts cannot reuse an expired admission. `runtime.quiesce(callback)`
stops new ingress/workers and waits for admitted HTTP/uploads/provider calls and
application. Its callback admits only maintenance read/check/cleanup work; it then
closes the runtime. `close()` drains before storage close. Nested lifecycle calls
reject instead of waiting on themselves. Raw `runtime.storage`, raw underlying
facades and independently retained privileged helpers can bypass admission; they
must not write during quiescence.

`store.captureCheckpoint({maxRows?,maxBytes?})` is a privileged FoundationDB
snapshot of the exact selected native suffix/value bytes, including data, receipts
and format. Defaults are100000 rows and8MiB. The full native namespace range is
protected. `restoreCheckpoint(snapshot,{...limits,beforeCommit?,afterCommit?})`
requires an initialized empty candidate namespace, validates binary ordering/format,
and imports once atomically. Definite failures and lost acknowledgement remain
distinct. Native key/value/transaction/lifetime limits additionally apply. This
versioned Node/V8 artifact is not a cross-runtime migration format.

`writeBackup({runtime,objectRoot,directory,keyring,incarnation,sourceIdentity,
backupId?,quiesce,limits?,checkpointLimits?,after?})` requires a trusted complete
pause. It checks the engine/files, captures the native checkpoint, hashes/copies
ready/staged bytes, rechecks the inventory and publishes a signed manifest plus
`snapshot.bin` and `files/` by directory rename. `sourceIdentity` is the checked
release's `{revision,sourceHash,lockHash,catalogIdentity}`. External keys/descriptor
are not backup contents. Default bounds are10000 files,256MiB file bytes,1MiB
manifest and16MiB serialized snapshot. Actual native backup size remains bounded
by the adapter's smaller checkpoint/transaction caps.

`readBackup({directory,keyring,limits?})` authenticates before V8 decoding and rejects
missing/unexpected artifacts and inconsistent inventories. `prepareRestoration({
backupDirectory,keyring,target:{store,prefix,clusterFile,objectRoot},catalog,tenant,
openCandidate,previousIncarnations?,...limits})` verifies actual target identity,
imports into empty state and opens an offline candidate with a fresh incarnation.
It checks complete source/derived/receipt/file state and returns a verified
process-local handle. The opener must retain that exact raw storage handle and
supply the quiescence boundary. Partial candidates never replace active state.

`activateRestoration({handle,deploymentFile,operationId,stopPrevious,after?})`
stops the previous runtime and quiesces the candidate for the entire final check
and descriptor publication. Exact native bytes and file inventory/hash/modes must
still match the authenticated backup. Candidate facade writes are denied during
publication. Activation serializes admission per deployment file within the selected
process. The descriptor commits by fsynced rename; lost acknowledgement recovers
the original descriptor and different backups cannot share that operation identity.
Activation closes the candidate; reopen/start the selected descriptor. Separate
operator processes must coordinate; distributed activation is not accepted.

Custody configuration `getRestoreFence` and `getPreviousRestoreFence` binds effects
to external incarnation history. Accepted request/grant identity remains immutable;
claims, starts, completion tokens and publication checks bind current incarnation.
Restored pending intent first requires original-key provider status. Fake providers
implement `reserveRestore` with a fixed known predecessor list, atomic incarnation
takeover and strict external epoch advance. Old-incarnation lookup/send rejects even
when its numeric epoch is higher. Reservation facts and dispatch markers persist
before a newly admitted send. Stale restore CAS cannot revive after a later restore.
Unsupported/no-lookup restored work is isolated, including live Resend without
qualified restore fencing. Live idempotency retention is not inferred from headers.

`prepareRelease({repository,directory,sourceIdentity:revision,catalogIdentity,
maxFiles?,maxBytes?})` produces a deterministic checked source directory and
`RELEASE.json`, excluding installed dependencies, keys and application state.
`checkRelease({directory,...limits})` verifies its source/lock/catalog identity and
complete selected inventory. Defaults are10000 files/128MiB. Ordinary `npm ci` and
`npm pack` supply install/package mechanics. `RELEASE-LOCK.json` is generated
byte-for-byte from the authoritative `package-lock.json`, since npm can omit its
reserved lock filenames from archives. The derived file is required by the checker;
when the original lock exists both must match. Extract an archive, check it, copy
the derived lock to `package-lock.json`, then run `npm ci` and check again. Installing
into another application's dependency tree does not enforce this release's lock.
Source inventory determinism does not
certify arbitrary native build identity or remote deployment.

Workload functions also retain `nativeAdapter` counters per outcome and aggregate
native read/attempted/committed write bytes separately from logical staged/change
bytes and page scan counts. These native counters include namespace/V8 encoding,
but exclude network framing, disk amplification and replication. RSS/CPU and latency
are measured local observations, not a general capacity or heap guarantee.

## Phases 1–6 redesign primitives (`redesign/v2`)

- **Origin/non-origin declarations, participants, qualifiers and compact physical IDs**:
  Index declarations accept optional `origin` (boolean), `participants` (allowed contributing
  models), `qualifier` (4th signature element `[declaringModel, partitionFields[], orderFields[], qualifier]`)
  and `packed: true` on multi-ordering groups. `compactIds: true` (deterministic 64-bit view
  key tags that never renumber on additive extensions) and `autoReverse: true` (automatic
  deduction of dedicated single-dimension reverse indexes in `catalog.referentialCoverage`,
  falling back to `incoming/` entries whenever coverage is incomplete) are enabled by default.
  `prepareCatalog(def, { previous, derivedIndexes })` bumps `representationVersion` to `7`
  (incorporating `{ representationVersion, compactIds }` into the catalog manifest so legacy
  format-6 databases reject safely with `CATALOG_MISMATCH` instead of reading empty roots),
  preserves sequential `catalog.physicalIds`, enforces origin referential declarations on
  explicit `origin: true` indexes, enforces `order[0] === input` for exact equal-run
  `mode`/`stringMode` monoids, compiles declarative model `stateHistory` specs (enforcing
  append-only state-event history and final-state agreement inside `stage.mjs`), validates
  derived graph acyclicity and consistency hierarchy (rejecting transactional subscribers of
  eventual parents), and hashes normalized derived definitions (`derivedManifestDescriptor`)
  into `catalog.manifest` and `catalog.identity`.
- **Statistical, state-machine monoids and packed multi-order AVLs**:
  `standardMonoids` adds exact BigInt `variance`, `moments`, `mode` and `stringMode` alongside
  `sum`, `prefix`, `min`, `max` (with optional `remove`/`estimate`/`bounds` hooks).
  An exact mode requires identical selectors and comparison domains for its input
  and the first ordering component. This applies to record memberships and
  projections over root summaries, including monoid aliases. A custom projection
  is checked on each returned contribution. A mismatch rejects the transaction,
  leaving an eventual marker available for repair. For an unrelated ordering,
  `createFrequencyMonoid(states)` maintains exact frequency vectors and modes;
  `createStateMachineMonoid({ states, initial, allow })` validates chronological transition
  histories associatively in `O(1)` at the root. Ordering groups with `packed: true` store all
  compatible orderings under one physical root key and one physical node key per record.
- **Incremental derived indexes, sound dependencies and fair discovery (`createDerivedRuntime`)**:
  Declares `eventual` or `transactional` derived indexes over source index summaries or other
  derived indexes. Catalog preparation resolves sources and validates graph
  order, consistency, selected fields, tuple lengths, input names and constant
  domains. Invalid declarations can now fail at preparation before an engine
  opens. Tenant engines reuse one immutable compiled graph per prepared
  catalog. Estimators, retry state and reconciliation cursors belong to the
  runtime. Explicitly supplying the same runtime shares that runtime state.
  Trusted functions are checked on real inputs at execution.

  A catalog projection with `source.kind: 'join'` combines named inputs into
  **one contribution per source tenant and complete typed partition**. For
  example, when the job ID is the sole partition dimension of both histories,
  these fields can replace the ordinary source and callback on a projection.

  ```js
  source: {
    kind: 'join',
    inputs: {
      job: { kind: 'record', model: 'Job', headers: ['owner'], fields: ['priority'], missing: 'reject' },
      attempts: { kind: 'index', index: byJob, subscribeFields: ['size'], missing: 'empty' },
      cost: { kind: 'derived', derivedId: 'costByJob', subscribeFields: ['total'], missing: 'empty' }
    }
  },
  project({ sources: { job, attempts, cost } }) {
    return {
      partition: [job.headers.owner],
      order: [job.fields.priority],
      inputs: { x: BigInt(attempts.size) + cost.aggregates.total }
    };
  }
  ```

  Declare at least two distinct inputs. For a record input, join on `[id]`
  and explicitly select top-level data fields and headers (`owner`, `createdAt`).
  A join can have one record model. A summary input defaults to the size
  and all aggregates. Use per-input `subscribeFields` to restrict access.
  All inputs expose `exists`. Each must declare a missing policy. `empty` gives
  absent record fields or a zero count and aggregate identities. `skip`
  withdraws the contribution. `reject` aborts a strict transaction, takes
  precedence over `skip` and is forbidden on eventual joins. Absence of
  every input always withdraws the contribution.

  Inputs must have identical partition domains and all be tenant-local or
  all shared. A transactional child requires transactional parents. A
  transactional child of shared roots must declare `shared: true`. Declare
  the join on the prepared catalog and use the ordinary engine mutation
  path. Joins use a pure synchronous `project({tenant, partition, sourceKey,
  sources})` callback. Each projection decides its own business formula.
  A join reads aligned values by key. It does not search arbitrary records
  or combine all pairs of rows.

  Dependency subscriptions are strictly
  deterministic: declarative `projection` specifications (`compileDeclarativeProjection`)
  infer dependencies from the selectors. The compiled `subscribedMask`
  distinguishes `{summary:'size'}` (permanent count) from a user-defined
  `{aggregate:'size'}` even when both feed one projection. An explicit field
  name `size` subscribes to both if present. Explicit `subscribeFields` on a JS `project`
  function are enforced at runtime via a restricted summary view so reading any undeclared
  summary field fails fast with `INVALID_DERIVED`; and arbitrary JS `project` functions
  without explicit `subscribeFields` conservatively subscribe to all upstream fields so
  conditional branches can never miss updates. **Trusted-function contract:** when using a
  custom JS `project` function instead of declarative `projection`, the function must be pure
  and callers must bump `projectionVersion` (or `version`) whenever external constants or
  imported helpers referenced by `project` change, because function-source hashing alone cannot
  observe closure or module-level changes. Field-level bitset masks (`computeChangedMask`)
  coalesce dirty markers (`dirty/pending` + oldest-first `dirty/ready`) in the foreground
  transaction. Each projection ID occupies one literal key component and must
  exclude `/`. A record ID can still contain a slash. `discoverDirty` seeks over
  empty shard ranges and rotates the starting shard, redistributing remaining
  capacity among occupied shards. The selected rows are sorted oldest first.
  Discovery happens in a read-only snapshot. The repair transaction rechecks
  each selected marker and reads its current source before committing.
  `reconcileBatch(id, {limit, candidates})` applies the limit even to supplied
  candidates (default 64). In `reconcileStep({policies})`, `policies[id].maxBatch`
  bounds the transaction, including with a custom controller. The extra
  discovery row reports backlog. The default controller puts missed deadlines
  first, in order of lateness. `maxAgeMs` is a scheduling target. A minimum
  batch or age threshold cannot raise its corresponding maximum.
  The automatic loop backs off a failed discovery or repair independently.
  Manual `reconcileStep` reports the error unless `isolateOnError: true` is set.
  On success `remaining` describes the chosen projection and `followUp` hints
  that another pass may find work, including a newly queued child. Automatic
  passes coalesce commits and retry promptly after an in-flight wakeup.
  The idle poll interval must fit a positive Node timer delay in milliseconds.
  Per-partition RAM estimators (`derived.estimate` /
  async `derived.readEstimate`) are LRU-bounded (`maxEstimatorPartitions`), hydrate from
  durable persisted summaries in batched point reads, rebase concurrent `activeBuffer` updates
  using committed `sourceDigest` / contribution proofs on `commitReconcile` so updates already
  absorbed by reconciliation are never double-counted, and explicitly report `hydrated`,
  `uncertain`, and `unknownDirtyBounded` (`bounds.size.upper: null` whenever dirty-marker
  discovery was truncated or unverified). The synchronous `estimate` is a local
  observation and can lag another server. `await readEstimate(id, partition)`
  refreshes the persistent baseline and checks a bounded prefix of outstanding
  work in one snapshot. It probes each eventual ancestor for outstanding work.
  A dirty ancestor makes the size bound unbounded because a repair can move
  contributions between partitions. A delayed observation cannot clear a newer
  local update. A source updated during repair counts once in `bufferedCount`
  and `pendingCount`. Each buffer reports its own membership, so their
  individual counts can overlap. Partial acknowledgements leave unproved
  replacements uncertain. Repeated estimates with the same evidence can
  reuse a fold. Returned values are detached from the stored baseline.

  If every aggregate declares `commutative: true` and implements exact
  `remove(total, part)`, subsequent observations adjust the cached totals
  in work proportional to the aggregate count for fixed-size summaries.
  The built-in sum, variance, moments and frequency vectors support this.
  The first read after a repair or reset folds the remaining buffer.
  Ordered and non-invertible aggregates retain the conservative path.
  When a baseline changes, the engine discards stale arithmetic
  and reports any remaining uncertainty. A removed minimum or maximum can
  leave an estimate uncertain until the ordered index is updated. These values
  are scheduling hints. All execution and authorization decisions still require
  transactionally checked facts.
  Catalog-declared projections require a runtime bound to that prepared catalog
  and store. Use the engine mutation APIs. A single runtime can serve multiple
  engines. Each engine binds private strict summary, range, rank and window
  reads to its own tenant and rejects a conflicting tenant option. A strict
  child of a shared parent must declare shared scope explicitly. Graph
  declarations always use the installed catalog namespace. The raw runtime
  remains an operator interface. Raw private reads require either a default
  runtime tenant or an explicit `{tenant}` argument. Supplying a tenant-specific
  scope for a shared tree fails with `INVALID_SCOPE`. Generation-zero adapter writes are refused
  after the engine activates another generation. Trusted login events can
  still participate in their own generation-zero catalog within a session
  transaction. Disabling the runtime or calling raw
  `mutate(store, ...)` outside the matching engine transaction is rejected.
  Additive installation seeds existing source roots and settled upstream
  projections in the activation transaction. Strict validators see the final
  batch. Eventual projections receive durable work. The candidate key and byte
  limits bound seed inputs. A failed validation or exceeded limit aborts
  activation. A worker rereads the direct source catalog and active generation
  before consuming pending work.
  A worker can process an older tenant when the installed manifest is an
  unchanged subset of its catalog and includes the requested projection.
  Shared projection contracts bind the definition, implementation versions
  and required immediate subscribers. A repair checks that contract in the
  same transaction as its writes, including at intermediate levels where
  the original tenant is no longer available. Extend a shared graph through
  installation or rebuild on an existing tenant before initializing another
  tenant with that graph. Deploy the updated workers before changing graphs.
  Preselected candidate lists must contain distinct entries for one projection.
  A packed ordering rebuild includes all siblings sharing its physical keys.
  State-history events are append-only. A transaction that appends an event
  must also leave any materialized parent state equal to the chronological
  tail. The store audit checks that agreement from the source rows.

  `await engine.check()` also replays the tenant's declared strict local
  projections. It permits outstanding eventual work and preserves the original
  report shape. For a privileged, offline verification of the shared graph use
  `await engine.check({ projectionTenants: ['a', 'b'] })`. Supply every participating
  tenant, including the engine's tenant, with the same installed catalog.
  Pending work returns `PENDING_WORK`. After draining, the check recomputes
  projected contributions in dependency order from source rows and checks the
  physical roots, ordered nodes, summaries and validators. The report adds
  `projections` with tenant, tree and occurrence counts. This operation reads the
  full supplied inventory in one snapshot and inherits adapter transaction
  limits. The caller supplies the tenant list. The checker cannot discover a
  completely omitted tenant whose contribution is also missing from storage.
- **RAM estimators, adaptive controllers and reactive triggers**:
  `createRamEstimator` maintains bounded `activeBuffer` and `processingBuffer` overlays with
  hydration epochs (`hydrate`), revision-aware rebasing (`reconciledKeys`), explicit
  `hydrated`/`uncertain`/`unknownDirtyBounded` flags, and conservative unbounded bounds
  whenever unknown changes cannot be bounded. `createReconciliationController` (AIMD budget,
  urgency priority, cost EMA) and `createExecutionController` (adaptive worker sizing bounded
  by CPU/memory/failure rate) provide deterministic mathematical feedback loops.
  The reconciliation target stays between the larger of `minBudgetMs` and
  `minReservedBudgetMs` and the configured maximum. Actual duration still
  depends on batch cost. Supply thresholds as fractions from zero to one
  and smoothing coefficients in (0, 1].
  `createReactiveTriggers` evaluates declarative `when` conditions against RAM summaries and
  system metrics.

  Optionally share one process-local concurrency limit between the controllers.

  ```js
  const hostBudget = createHostBudget({ slots: 6, repairReserve: 1, executionReserve: 2 })
  const scheduler = createRootScheduler({ subscriptions, concurrency: 6, hostBudget })
  const stopRepair = engine.derived.startReconciler({ hostBudget })
  ```

  Here at most five workers, at most four repair steps and at most six
  combined can run. A worker call takes one slot regardless of job count.
  One adaptive step holds one from discovery through completion. Reservations
  default to zero. Their sum must fit, leaving each kind able to run. Pass
  the same object to additional schedulers. Tenant hosts forward
  `scheduling.hostBudget` and self-hosted services forward
  `schedulerOptions.hostBudget` to their automatic reconciler by default.
  An explicit `derived.reconciler.hostBudget` overrides that default.
  With no free slot, `reconcileStep({hostBudget})` returns `deferred: true`
  without probing queues. Low-level `reconcileBatch` and `reconcileAll` remain
  direct maintenance calls. The limit counts overlapping calls on one event
  loop. It cannot enforce a cluster quota or terminate a stuck handler.
  `hostBudget.state()` reports slot counts. Custom integrations can use
  `hostBudget.tryAcquire('execution')` or `hostBudget.tryAcquire('repair')`, skip work
  on `undefined` and call the returned release function in a `finally` block.

  To reserve independent webhook capacity, use `lanes` in place of the
  two reserve options. Each number reserves worker calls on this host.
  The unreserved slots remain available to all three lanes.

  ```js
  const shared = createHostBudget({ slots: 6, lanes: { repair: 1, execution: 2, webhook: 1 } })
  const inboxOnly = createHostBudget({ slots: 4, lanes: { webhook: 4 } })
  ```

  The first host shares two spare slots. On the second host only webhook
  workers can run. The built-in inbox sets `lane: 'webhook'`. Trusted
  subscriptions otherwise default to `lane: 'execution'`. Without `lanes`,
  both draw from the original execution pool. Independent reservations
  protect slots from other lanes. Lower scheduler concurrency, priority,
  admission conditions and job budgets still affect which jobs run.

  `supports(lane)` reports whether the host can ever run that lane.
  `available(lane)` reports current capacity. For a mixed wave, also
  respect `workerLimits().total` because the individual ceilings overlap.
  Queue summaries and listeners omit permanently disabled lanes. A
  repair-only scheduler skips worker discovery. A mixed directory scan
  can still encounter disabled roots. A host without repair capacity
  leaves automatic marker processing off. Keep a capable host running
  for every required lane. Direct drains remain privileged manual calls.

- **Authoritative server-controlled state resources (`defineStateMachine`)**:
  Compiles either a single state-event model (`mode: 'single'`) or separate per-state participant
  models (`mode: 'per-state'`) onto a shared chronological AVL with transition validation,
  frequency analytics, durable `lastAt` (`max` monoid for restart- and clock-skew-safe
  monotonic ordering without process-local counters), optional `maxAttempts` and rolling
  `rateLimit` windows. Both layouts charge every event to one rolling
  window per owner in the tenant. The limit applies across event types.
  Charge time is the trusted `createdAt` header in milliseconds. The separate
  logical history order can advance several ticks within one millisecond.
  A clock reversal cannot backdate a charge. The transaction rejects it.
  `maxAttempts` counts only `attemptStates` for a target and requires a
  nonempty list of distinct states. Generated validator and monoid names
  are reserved. State labels containing version delimiters now use a
  structural digest. Check catalog compatibility before deploying those
  labels or either layout with `rateLimit`. A single-model window now
  orders by the creation header. Per-state models gain a shared window.
  Rebuild affected indexes from existing events during maintenance before
  activating the revised catalog.
  `effectModels` and `webhookModel` enable authoritative `stateHistory`
  by default (`EFFECT_STATE_HISTORY`, `WEBHOOK_STATE_HISTORY`), compiled automatically by
  `prepareCatalog`. Both `createEffectWorker` and `defineQueue.worker` enforce
  `assertAuthoritativeState` before dispatch, blocking execution with `CORRUPT_STATE` whenever
  authoritative history and current status disagree.
- **Indexed authentication channel (`createAuthChannel`)**:
  Stores decoupled `AuthIdentity` (`email`/`phone` with unique claims), externally provisioned
  `AuthPasskey` credentials and `AuthLoginEvent` records in an isolated private auth namespace
  above `createIdentity`. Contacts start unverified and require `verifyIdentityWithProof`
  (via a trusted proof/OTP `contactVerifier`, rechecking actor ownership inside the committing
  transaction). Passkey login consumes signed attestations from an external verifier
  (`externalVerifierKey` / `passkeyVerifier`), keeping WebAuthn ceremony and enrollment external,
  with bounded pending challenges (`maxPendingChallenges`) and expiry eviction.
  A one-use challenge belongs to one channel instance. Route completion to
  that instance or begin again after eviction or restart. The original
  credential record must remain active for the same actor and identifier.
  The deadline is exclusive, checked at presentation, after external
  verification and at the adapter's last precommit hook. Storage may take
  longer to acknowledge a commit. Identity, channel, service and OTP
  configuration must agree on `tenant`, including caller-supplied channels.
  Host configuration binds the store, tenant, identity and clock.
  Legacy `/v1/login`,
  direct `identity.login` (via `onLoginInTransaction`), `/v1/auth/identifier/login`,
  `/v1/auth/passkey/finish`, and `createIdentityProofs` OTP completion/failure all enforce
  mandatory verified contact, rolling rate limits, `AuthLoginEvent` recording and session
  issuance atomically in one transaction.
- **Unified runtime wiring**:
  `createEngine({ ..., derived })` automatically records derived transitions in `stage.mjs`
  inside the source mutation transaction and updates per-partition RAM estimators post-commit;
  `derived.startReconciler(...)` / `stopReconciler()` runs the adaptive AIMD reconciliation loop.
  `createRootScheduler({ ..., maxWorkersPerGroup, executionController, reactiveTriggers })`
  supports parallel workers per queue, per-subscription `maxWorkers`, adaptive worker admission
  and condition-based triggers. `createService({ ..., authChannel })`, `openSelfHosted`, and
  `createTenantHost` all wire `derived`, `authChannel`, and scheduler controllers end-to-end.
