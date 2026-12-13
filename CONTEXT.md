# KV-Base design brief

**The client writes a fact once. The server derives everything that follows from it.**
A developer should be able to add a business rule, ordering or kind of work
through a declaration and, when needed, a small trusted function. The same
transactional code should work across KV stores.

This is the design target. The fifth iteration defines the data model. The
later access, scheduling and webhook decisions refine it. See the
[checkpoints](docs/checkpoints.md) for what has actually been verified,
[API](docs/api.md) for contracts and [architecture](docs/architecture.md)
for implementation details. Read [AGENTS.md](AGENTS.md) before editing.

## Where a new feature belongs

Start from [one model with a worker](examples/reports.mjs). Put state,
access, participation and limits alongside the schema. Use an ordinary
membership for a queue or charge. Let the engine update it with the source.
Use a direct function for local work and a fenced effect for an external
call. Clients never operate the queue or supply a grant.

[Install independent additions](docs/api.md#adding-a-model-or-operation)
without rewriting prior data. Existing projections must keep their meaning.
Keep a full source reconstruction available for audits and rebuilds.
Plan changes with `target.planBackfill(previousCatalog)`. Add a new ordering
in bounded pages during tenant maintenance. Validate the new index against
original facts before activation. Replace only affected indexes when safe.
Retain full replay when changed ranges may affect generated outputs.

Seek by the last complete key. Check partition revisions by default or opt
into a live view while retaining permission checks. A later component of a
composite order can exclude whole branches when earlier components are fixed.
For owner queries, intersect existing populated roots with exact permissions.
Use direct probes for small owner sets. Keep this decision inside one snapshot.

The [shared host](src/tenant-host.mjs) discovers tenants through the ordered
keys of private Tenant records. The [authority store](src/authority-store.mjs)
puts principals and parent references through the same record engine.
A separate [graph algorithm](src/reachability.mjs) maintains transitive support counts. Independent
spaces keep the directory and identity data out of business queries. Restore
fences, password checks and provider protocols remain server responsibilities.

## Follow one invoice change

1. A user submits a charge. The server derives the tenant and actor from
   the session. It checks the record schema, ownership, referenced invoice
   and any parent values the charge uses. The user supplies no index edits.
2. One catalog maps fields from invoices, charges and taxes into shared
   dimensions. For example, group by invoice, or by invoice and owner.
   Within either group, order independently by effective time, creation
   time or priority and time. Each ordering picks its own field aliases,
   summary inputs and checks. A stable slot distinguishes two contributions
   by the same record, even when their sort keys match.
3. Only populated groups have roots. An ordered AVL tree stores enough
   information to skip whole subtrees, page by rank and combine ranges.
   Read the stored header for a whole partition. A count answers how many. A sum gives the balance. A minimum running
   balance catches a temporary overdraft even when the final sum is positive.
   One model can use an index alone or several can contribute to it.
4. A correction can move a charge between invoices and change a past balance.
   Consider both old and new positions. Recompute direct field dependencies
   and subscribers whose declared range covers a change. Group all changed
   points in a partition before searching the reverse interval tree. Check
   the actual value of each selected summary. Process dirty calculations in
   dependency order, staging their changed outputs in bulk at each level.
   Stop a branch when its consumed values stay equal. Reject cycles,
   duplicate claims, dangling references and invalid final balances. Apply
   all source changes, derived values and index edits together or none.
   Independent tree edits can overlap their reads inside that one transaction.
5. Reuse a complete single-dimension index for reverse lookups and deletion
   checks. Keep separate evidence when the index misses references or loses
   their positions. The dependency on an interval includes the exact index,
   group, summary and lower and upper bounds.
6. Choose a compatible declared index with the smallest useful search area.
   An unrelated leading field cannot deliver the requested global order.
   Merge the authorized owner streams in order. Read independent branches
   together and skip branches using their summaries. Dependent levels still
   take separate reads. Measure total keys, bytes, batches and retries.

## Who can see and change what

- The tenant is the isolation boundary. Within it, users and groups form
  a directed graph with multiple parents, no cycles and no orphans.
  Store direct links and one lookup per reachable ancestor and descendant.
  On a link change propagate only newly gained or lost reachability.
  A second route to the same owner must survive removing the first.
- Check both resource permission and ownership. A user inherits grants
  from immediate groups. Reading includes self, descendants and immediate
  parent groups. A readable record may be referenced or used. Writes need
  self or descendant ownership, including both owners on transfer.
  A credential's secret stays hidden. Recheck access, expiry and quotas
  at execution. A readable credential never gives a client its key.
- A readable participant can prove access to its group's summary without
  exposing other members' records. Resource permission governs tenant
  totals. Keep private models and redacted fields out of client output.

## Work outside the transaction

- A pending email, payment or file change is a typed fact. Its state, due
  time, priority, owner and credential are ordinary dimensions. Keep durable
  queues separate by tenant and resource. Apply owner, tenant and shared
  account limits in the same transaction using ordinary charge indexes. Unrelated tenants should never compete for a durable
  scheduling root.
- After commit, refresh the affected root once. In memory, index those
  summaries globally, by resource and in other useful orders. Choose ready
  groups first, then a bounded page of tasks inside them. Adapt capacity to
  the near-term workload and host limits. Keep retries fair and bounded.
- A lost signal delays work. Serve requests while the first directory walk
  runs. Publish bounded batches from populated roots using the same AVL edits
  as live signals. Pace later walks and report partial coverage. Remove missing
  roots only where the pass established absence. Retain the summary and a
  compact route for each waiting group. Load a full runtime for execution.
- Dispatch by priority among eligible groups. Use ordered prefix counts on the
  selected groups to size work without extrapolating a global due count.
  A worker must claim a lease and recheck the
  task in a transaction. Record provider outcomes idempotently and handle
  uncertain delivery explicitly. A database commit cannot roll back a
  remote call.
- For incoming webhooks authenticate the provider, verify the message,
  bind its context to the intended tenant and record, and deduplicate it.
  Persist the event before acknowledgement. The same queue and worker
  rules apply. Provider-specific code belongs at the server boundary.

## Keep the implementation small

Use Node, typed schemas, one catalog and a transactional adapter. Start with
a fresh namespace. Keep physical node layout, index naming and choice of KV
engine separate from the business model. Add permutations only when their
read or validation benefit pays for their writes. Test against separate
calculations from the original records. A logarithmic tree path is only one
part of a transaction that may change many indexes and dependent records.
