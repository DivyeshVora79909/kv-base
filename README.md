# KV-Base

KV-Base is a Node ESM engine for building transactional applications over a
key-value store. Clients submit records. A prepared catalog tells the server
how to check them, maintain indexes and schedule work.

Start with [the report app](examples/reports.mjs). One model defines client
access, legal state changes, a rolling limit and a queue. Its worker calculates
the result and publishes it in the same transaction that removes the work
from the queue. The [shared host](docs/api.md#one-host-for-many-tenants) uses
one HTTP listener and a durable tenant directory. It accepts requests as soon
as it listens and starts scheduling from the first batch of queue summaries.
The [tests](test/helpers/durable-engine.mjs)
take this app through login, two tenants, restart, retry and rebuild.

The [design brief](CONTEXT.md) follows a single invoice change from input to
authorization, derived indexes, dependent calculations and background work.
The [latest checks](docs/checkpoints.md) include a comparison with the previous
implementation and reproducible bulk update measurements.

The [invoice example](examples/dimensions.mjs) shows how to submit one record,
index it several ways, reuse an exact reverse relation and publish a selected
total. The [scheduler](docs/api.md#scheduling-from-durable-roots) uses tenant
queue summaries to choose work across resources. Its global views live in
memory and are rebuilt from durable roots. [Signed webhook events](docs/api.md#authenticated-webhook-inbox)
use the same queue machinery.

Use a catalog with representation version 7. Start in a fresh namespace
when moving from format 6. [Index declarations](docs/api.md#structural-declarations-r1)
can derive a signature from their complete participant mappings. You can [install another model or
operation](docs/api.md#adding-a-model-or-operation) without rebuilding
existing indexes. To add an ordering to populated data, preview
`target.planBackfill(previousCatalog)` and run a checked
[backfill](docs/api.md#adding-a-model-or-operation) during tenant maintenance.
New orderings build in pages without rewriting existing trees. Use
[distinct values](docs/api.md#distinct-values-visible-to-a-caller) to
intersect readable order prefixes across partitions. Pages check the
participating partitions by default. Use `consistency: 'live'` to continue
from the last key as records change. Full inventory checks remain available through
`engine.check()`. Models are private unless they opt in with
`access: true`. Declare `http: 'read'` or `http: 'write'` for the generic
routes. Authorized reads can select a compatible index by observed
partition sizes. On wide permission sets, they can check the owners of
populated roots without listing every descendant. A group can grant actions
without granting the right to edit its own records. The
[authorized example](examples/authorized.mjs) shows the distinction.

Use Node 24 or newer.

```sh
npm ci
npm test
node
```

From the repository-root Node REPL:

```js
const engine = await import('./src/index.mjs');
const example = await import('./examples/activity.mjs');
const catalog = engine.prepareCatalog(example.activityDefinition);
const store = engine.createMemoryStore();
await engine.mutate(store, catalog, 'tenant',
  example.activityRecords().map(record => ({ type: 'put', record })));
await engine.checkStore(store, catalog, 'tenant');
const scope = { tenant: 'tenant', index: example.activityIndexes.resourceEffective, partition: ['resource'] };
await store.read(tx => engine.treeAggregate(tx, catalog, scope));
```

The serialized volatile adapter supports atomic source/index/reference/uniqueness
updates and [reactive settlement](docs/api.md#js-p3b2-transactional-settlement).
Single edits and batches use one transaction. A changed value reaches its
direct and range readers. Independent calculations at the same dependency
level share input reads and one batch of output edits. Unchanged results
stop propagation. Authorized owner-stream reads, reverse
reference discovery and mutations now compose the same transaction boundary.
Structural declarations, composite ordering, authored reference paths, selected
anchor publication, owner queries and mutations are implemented. The importable
`createEngine` lifecycle supplies volatile continuations and checked generation
rebuilds; population, inspection and seeded workloads use the same prepared catalog.
FoundationDB is the durable primary behind the same ordered transactional adapter.
One Node service accepts writes through concurrent serializable transactions.
SQLite and [SurrealKV](docs/api.md#embedded-surrealkv) each serialize local
transactions. For SurrealKV, install stable Rust with Cargo and run
`npm run test:surrealkv` to build and test the embedded engine. Other adapters
need no Rust toolchain. Encrypted identity sessions,
privately delivered email/phone proofs and durable provider effects compose the
same catalog and owner policy. The memory adapter remains volatile.

Object grants, a pluggable byte store, streaming upload/finalize/download and fixed
authenticated HTTP routes are implemented. The [pipeline example](examples/pipeline.mjs)
shares one ordinary catalog for ledger calculations, typed object attachments and
private provider delivery. Signed complete offline backup/restore, restore fencing,
explicit bootstrap, draining shutdown and a checked self-hosted Linux source release
are implemented. Verification covers a packed, locked
installation and a local FoundationDB cluster. The [API guide](docs/api.md) and
[checkpoint evidence](docs/checkpoints.md) record the tested scope and results.
Primary-target tests require an owned FoundationDB cluster and its native client library.

```sh
KV_BASE_FDB_CLUSTER_FILE=/path/to/fdb.cluster npm test
```

Set the native library search path if `libfdb_c.so` is not installed system-wide.
Absent a selected cluster, real-target tests skip and do not establish acceptance.
The installed release smoke also requires `KV_BASE_RELEASE_PACKAGE` pointing to
a checked extracted package after its locked `npm ci`; see
[Linux deployment](docs/deployment.md) for release and custody setup.
The release CI job first runs `npm run build:surrealkv`. It runs
`node test/helpers/verified-environment.mjs` with a temporary native cluster
and locked installed release, rejecting skipped tests.
Run that same helper locally with absolute `KV_BASE_FDB_SERVER` and
`KV_BASE_FDB_CLI` paths to the verified 7.3.81 artifacts and its native library path.
MIT licensed; see [LICENSE](LICENSE).
[.nvmrc](.nvmrc) selects the Node 24 baseline. Hosted CI results are separate from
this local verification. Live provider delivery, replicated failure, power loss,
online migration and larger operational capacity retain separate evidence.

Read the [design brief](CONTEXT.md), the [API guide](docs/api.md),
[architecture](docs/architecture.md), [mathematics](docs/index-mathematics.md),
[relations](docs/relations.md), [capability preservation](docs/capabilities.md) and
[checkpoint gates](docs/checkpoints.md). The API guide owns function and calculation
contracts. The checkpoints record current acceptance and remaining work.
