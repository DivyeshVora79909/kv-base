# KV-Base handoff

## Goal

A client writes ordinary records once. One prepared catalog defines their
schemas, references, indexes, summaries, validation and reactive outputs.
The storage adapter supplies ordered transactional keys. The Node host owns
credentials, provider calls and scheduling.

Read [AGENTS.md](AGENTS.md), the [checkpoint record](docs/checkpoints.md) and
the [API guide](docs/api.md) before changing behavior. The checkpoint record
keeps historical results and links to the original evidence.

## Design decisions

- Address an index by `[declaringModel, partitionFields, orderFields]`. Keep
  both ordered arrays intact. Each group may have several orderings with
  separate aliases, stable membership slots, summaries and validators.
  [Invoice example](examples/dimensions.mjs)
- Store sparse AVL roots and external nodes per occurrence. Build a new
  partition bottom-up. Reuse nodes only during the current edit. Combine
  summaries in exact left-to-right order. Verify against independent source facts.
- Load related records in batches at each depth. A complete scalar dimension
  can also serve as its reverse reference. Other relationships retain incoming
  entries. Validate claims, targets and deletions on the final graph.
  [Relationship rules](docs/relations.md)
- Models are private by default. Use `access: true` and grant actions explicitly.
  Reads and granted Use can reach an immediate group parent. Writes require
  self or descendant ownership, including both owners on transfer. A readable
  row can prove membership for a declared summary. Tenant totals require
  explicit publication. Authorized reads omit `data.redacted`. Store secrets
  through encrypted custody. [Owner example](examples/authorized.mjs)
- Durable task queues belong to one tenant, operation and state. The server
  maintains global and per-resource AVL indexes in memory from the same root
  summaries. Commit signals select roots to refresh. Startup and periodic
  reconciliation cover every registered root. Workers recheck permissions,
  leases and quotas transactionally. A signed webhook commits a private event
  before acknowledgment. [Scheduler](docs/api.md#scheduling-from-durable-roots)
- Start with a fresh namespace. Use `effectModels()` or `pipelineDefinition()`.
  Use structural indexes for owner queries. Stored values and receipts must
  carry the current format tag. Rebuild and backup recovery require a matching
  catalog. [Self-hosted Linux](docs/deployment.md)

## Review and limits

The local topology is one writable Node service with FoundationDB as the primary
adapter. SQLite supplies serialized persistent transactions. Memory is volatile.
Use Node 24 and `npm ci`. The [verification procedure](docs/deployment.md)
uses an isolated native cluster and a packed installation. The latest
[review evidence](docs/evidence/2026-12-12-current-format.json) records the
exact source and before/after work counters. All 640 tests passed with zero skips.

- The scheduler reads queue roots. Startup also runs a separate full integrity
  audit. Continuation checks, rebuilds and backups still inspect bounded inventories.
- The service defaults to one job. Increase `maxJobs` for concurrent queues.
  Bound provider calls. The scheduler cannot cancel a provider's external work.
- The supplied delivery examples cover email and SMS. Provider-specific
  payment and object callbacks require trusted mappings and validation.
- Local verification uses synthetic providers and a single FoundationDB server.
  Hosted CI, live delivery, replicated failure, power loss and capacity at large
  tenant counts need independent measurements.
