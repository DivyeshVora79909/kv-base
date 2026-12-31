# Engine architecture and retained design obligations

The [design brief](../CONTEXT.md) describes the target. The
[checkpoints](checkpoints.md) track implementation, measurements and
limits. This engine runs on Node.

## 1. Index declarations and bindings

The prepared catalog compiles JSON Schema 2020-12 with Ajv. Models
contribute through stable membership slots. Opted-in models use the same
structural indexes for authorized reads. See the [API guide](api.md).

The declaring model owns each index's role
domains, contribution types, summaries and validators. Its public identity is
`[declaringModel, partitionFields[], orderFields[]]`. For example, the following
three signatures address distinct indexes on the Invoice model.

```js
['Invoice', ['id'],          ['effectiveAt']]
['Invoice', ['id', 'owner'], ['effectiveAt']]
['Invoice', ['id'],          ['owner', 'effectiveAt']]
```

The prepared catalog preserves component order and both array boundaries. A
contributor maps its own fields, trusted headers or explicitly declared reference
paths into the roles. For the second signature a Tax can supply the invoice ID
through its Issue, its own owner header, and its effective date. Other models can
use different field names for the same roles. Preparation checks arity, domains,
and binding provenance, and rejects conflicting definitions of one signature.
The signature identifies the declaration across callers. The catalog fingerprint
also covers behavior such as aggregate and validator versions so changed semantics
can require a new generation. Trusted function implementations run locally.

The declaring model is a schema. An optional semantic anchor is a record such as
Invoice I. Each populated partition has its own AVL head, which can rotate. An
anchor contributes an opening amount only through an explicit binding with a
defined scope and stable slot. Creating another owner partition cannot duplicate
an invoice-wide opening contribution. A partition key identifies a complete tuple.
Queries spanning several partitions must discover the applicable tuples and merge
streams whose order is compatible with the requested order.

### Multiple orderings for one group

The source record is the only client write. The catalog expands shared dimension
declarations into the same ordered structural signatures used by path projection,
validation, interval routing, publication, generation rebuilds and checking.
Dimensions determine where an occurrence belongs. An ordering determines how to
traverse and combine that group's contributions. Aliases, stable slots, inputs,
monoids and validation rules belong to each ordering. Each populated order uses
a sparse root and external AVL nodes. This keeps rotations independent of record
payload size. It costs one node per occurrence and adds work for each ordering.

Staging groups the original and final occurrences by partition. Sort each
batch by full occurrence key, split the sorted edits at existing pivots and
read independent child heads together. Untouched subtrees stay in place.
Build empty branches bottom-up. Join the edited sides through the pivot,
descending the taller spine and rebalancing as needed. Removing a pivot
joins the two remaining trees. Moves remove and reinsert the same stable
occurrence through a shared cache. Each edit publishes the final value for
each changed node once. Settlement may require several edits. Root and member
reads stay in the same guarded transaction as the source update. See
[work bounds](index-mathematics.md).

## 2. Occurrences, tree structure and arithmetic

R1–R2 retain generation-scoped membership and tree identities while changing the
index and order components. The following keys describe the target semantics.

```text
tree       = (tenantNamespace, catalogGeneration, indexSignature, partitionTuple)
membership = (tenantNamespace, catalogGeneration, sourceId, indexSignature, stableBindingOccurrence)
orderKey   = (projectedOrderTuple, sourceId, stableBindingOccurrence)
```

Within a partition, compare order tuple components lexicographically by their
declared domains, then source ID and stable slot. A cut on the full tuple bounds
the entire tie group. Adding source ID and slot locates one occurrence in that
group. Insert, delete, rank, folds, windows, interval routing, potential-output
discovery and merged reads must agree on these comparisons and open/closed bounds.
Preserve exact integer arithmetic and deterministic UTF-8 string order. Check the
maintained order and subscriber matches against an independent source-derived
reference. A store with an incompatible key format requires explicit rejection or
rebuild. Candidate generation keys must be disjoint from the active generation.

Format 6 encodes physical key components with byte tags and escaped NUL
terminators inside the shared UTF-8 key contract. Fixed-width digests retain
all bits in base64url. Index signatures use the JSON encoding of the
validated string arrays. Numeric ordering remains an AVL comparison. The
key codec needs equality and exact prefix boundaries for these components.
All durable adapters use one versioned V8 codec. It stores the ordered fields
of ordinary tree nodes and headers positionally. Other shapes and objects
that refer back to their root keep the general graph encoding.

Each occurrence owns left/right links, height or balance metadata, structural size
and summaries. A business root header stores the head token, partition, size,
aggregates and a 128-bit random revision. One point read supplies a full
fold, final validation, planning or scheduling. Header shape and partition
are checked at the fold. The independent checker compares stored values
against recomputed source facts. Deleting the final member drops the header. Internal runtime
and routing trees only need the head token. Keep source bodies separate
from engine-owned membership entries so unrelated index-node changes do not all
rewrite the source body. All entries still share one atomic transaction. Logical
segment objects need not be serialized as one giant source record.

`size(v)=size(L)+1+size(R)`; rank is derived, not stored globally. The engine reconciles
old/final membership multisets: remove old positions, insert new, repair changed
contributions, skip unchanged projections. Retargets affect old and new partitions;
deleting the final occurrence changes that partition to the monoid identity.
Group edits by physical root. Up to eight disjoint groups at the same
dependency level can overlap asynchronous reads. Each has its own node
workspace. Drain the batch before starting the next one or propagating a
failure. Each group retains the sorted AVL bulk algorithm. Final checks
and one commit still cover the complete mutation.

The editor hands subscribers the headers it already read and staged. Keep
the first and last versions across settlement and propagate only the final
changed fields. A reverted ordering restores its own revision in the physical
container. Reserve projection scopes in input order before overlapping reads.
Group pending markers, source headers and previous contributions into protected
point reads of at most 128 keys each. The worker checks the source identity,
reads the active generation, applies the changes and clears both marker keys
in the same transaction. Selection scans stay in a separate read transaction.

For multi-source projections, each subscribed branch schedules its complete
tenant and partition tuple. A record contributes its ID as the tuple.
Deduplicate tuples per projection and process the affected joins in
topological order after upstream edits. Point reads then see final staged
values, including record-only edits, both sides of a move and packed siblings.
Each strict join applies one batch and validates the final roots. Each
eventual join uses one durable pending marker per tuple, irrespective of
which branch changed. Repair reads all inputs again and acknowledges the
marker atomically. Parents repaired separately may expose intermediate
results. Estimate refresh checks pending work through every eventual parent.

Installation seeds from the union of current input keys within the existing
maintenance budgets. The checker groups the original source inventory and
independently summarized trees by tuple before applying the declared formula.
Neither path needs historical dirty markers.

Repeated references/participation require stable occurrence IDs and defined duplicate
semantics. Structural occurrence count and distinct-source count are different.

For each ordered monoid: `A(v)=A(L) combine lift(v) combine A(R)` with identity.
Rotations preserve inorder; associativity permits regrouping, not operand permutation.
No subtraction/inverse is required. Update descendants before recomputing ancestors.
Expose `finalize(summary)` for average/SD/etc; do not average averages. Prototype
exact quantities use BigInt in memory with explicit units/scale and canonical decimal
strings in JSON. No JSON BigInt or unsafe Number round-trip. Arbitrary rationals and
floating statistics need their own declared arithmetic contract before admission.
Floating regrouping is approximate unless proved otherwise. Monoid laws are developer
obligations backed by algebraic witnesses; a schema validator cannot prove them.

Counts/sums/min/max/prefix summaries are initial modules. Variable-size monoids may
be supported but must account for combine/storage/output bytes. String length can
use sum-of-lengths; materialized concatenation has no constant-size guarantee simply
because inputs are often empty. No claim every associative operation is cheap.

## 3. Validation, references and publication

Separate record shape, record/parent predicates, tree structure, cached-summary
correctness and business invariants. Business validators name whole partition,
all-prefix, or explicit range scopes. Do not apply a root-balance rule blindly to
each rotation-dependent subtree. All-prefix nonnegativity uses a proved prefix
monoid; arbitrary quantified rules need suitable augmentation or explicit extra work.
Linear predicates over summaries check conditions; they do not solve constraints or
generate valid records automatically. A validator's inspected fields/ranges are
dependencies just like a calculation's inputs.
Validator lifetime follows its declared scope/anchor: a live empty scope validates
the identity summary. Removing the final member alone cannot erase that obligation;
retiring the anchor and all its dependents may retire the scope explicitly.

Relations declare source field/array slots, target model/domain, optionality and
`onDelete: reject` initially. The engine derives protected reverse-reference entries;
models/tools do not maintain a second relationship inventory. 1:1 requires tuple
uniqueness; n:m is a junction with two 1:n references and optional pair uniqueness.
The writer compares original and final owners once per claim key.
Joint swaps are valid when each final key has one owner. Payload-only edits
retain the guards on unchanged claims and references without restaging them. Protect missing keys as well as existing keys. Stage all authored rows
before checking forward references; reject unresolved final references. Reference
cycles and forbidden causal cycles are distinct. Generic cascade/nullify is deferred.
Cross-parent equality or chronological predicates are explicit rules, not inferred
from matching reference types. R3 compiles finite, scalar reference paths from these declarations. A change to
an intermediate relation must find contributors through the original and final
edges and reread affected fields in the transaction. Staged references
are grouped by target once per referenced slot. At each path depth, the
writer deduplicates target IDs and reads independent keys in bounded batches. Moving an Issue to a new
Invoice reprojects its Taxes even when no Tax body changed. Both invoices' trees,
owner partitions, and downstream outputs settle before final validation. Hidden
dependents and previously empty targets participate in the same rollback boundary.

Conceptual mutation pipeline (ordinary functions, one transaction owner):

```text
authenticate/authorize command scope
  -> validate/stage authored final inputs
  -> resolve final reference/unique/membership changes
  -> settle dependent computations and generated occurrences
  -> validate final scopes and final authority
  -> publish source + indexes + routes + revisions + receipt + effect intent once
```

Intermediate structural assertions may fail early; business validation must allow
jointly repairing commands whose settled final state is valid. Unresolved computed
values are pending/errors, never zero. Reconcile generated output creation, update,
absence and reactivation with stable producer/role identities and first-creation
metadata. Direct client writes cannot modify these internal rows. External provider
calls occur after a committed intent, never in a replayable calculation/validator.

## 4. Reactive semantics

Two dependency types share one explicit registration interface:

- Direct: `(sourceIdentity, field)` including declared relationship/authority inputs.
- Ordered: `(viewId, partition, summaryField, keyBounds)` with explicit open/closed
  endpoints and optional infinities. Numeric/string/time orders use the same engine.

Resolved declared selectors supply pure-function inputs. Dynamic bounds/calculations
may use an explicit transaction-bound tracked read facade which records successful,
absent and empty reads before returning values or pending results. Raw store access,
ambient clock/random/I/O and undeclared mutable closure inputs are unavailable to
replayable model calculations. Ordinary JavaScript is not automatically dependency-
tracked; there is no source-code analysis that infers hidden reads.

JS-P3b uses two ordinary callbacks, preserving the existing native
`ReactiveBinding::resolve/evaluate` separation ([causal.rs](https://github.com/DivyeshVora79909/next-base/blob/76b6e84/src/causal.rs), [dependency.rs](https://github.com/DivyeshVora79909/next-base/blob/76b6e84/src/dependency.rs)):
**resolve final authored topology, then evaluate settled values**. Resolution can
follow tracked authored fields and compute dynamic bounds/partitions. It declares
all potential emission roles and positions before amounts or presence are evaluated.
Calculated publications may be explicit evaluation inputs; they cannot control this
first implementation's topology. Reject unsupported computed-dependent topology;
do not discover edges by evaluating arbitrary callbacks against stale computed rows.
Trusted callbacks are not sandboxed: ordinary JS can access ambient globals, so
purity is an author obligation, not an isolation claim.

A producer stores its declared reads, possible output positions, dependency
level and the number of distinct predecessors. Level zero has no predecessors.
Every other level is one greater than the maximum level of its predecessors.
This includes templates whose actual output is absent. The independent audit
recomputes both numbers from authored facts. No separate graph table is needed.

When the topology changes, install the final registrations and potential
positions in bulk. Every changed edge ends at a reader whose declaration
changed or whose range or field covers a changed potential position. Find
these readers through the reverse indexes. Include their final descendants,
then recompute levels in dependency order using existing levels at the
boundary. An unprocessed cycle aborts before evaluation, even when all
outputs on that cycle are absent. Changing the direction of an edge in
one batch is legal when the resulting graph is acyclic. A wide topology
change can still require visiting the entire affected graph.

For ordinary value changes, start with the matching readers. Take the
lowest dirty level, share its field reads and range folds, and apply the
changed output records in one call to the same mutation workspace used for
authored records. Every path into a reader comes from a strictly lower
level, including when a short path and a long path converge. A consumer
therefore runs at most once. No evaluation of its descendants is needed
unless a relevant field or projected summary changes.

Withdraw retired outputs and stale positions together before evaluating
the first level. This prevents a reader that has become independent of a
moved output from observing its old contribution. Stable positions can
stay in the tree until their level is ready. The workspace remembers the
first observed public tree headers, nodes and source values during editing.
A range reader can compare its original and final inputs even across
rotations or multiple levels. Unchanged branches use protected adapter
reads. The workspace is discarded after the attempt.

Both resolver and evaluation field reads protect existence as well as the requested
field. An asynchronous KV read facade must retain/await outstanding reads and latch
failures before accepting a resolver result; discarding a returned promise cannot
discard its failure. The synchronous reference facade is not that adapter proof.

Staging may temporarily visit a partition that never existed initially or finally.
Final business-scope obligations follow original-to-final membership transitions,
including an emptied original root, rather than transient staging paths. Final
references and unique acquisitions wait for all authored and managed rows. Stable
producer/role reservations outlive output absence. JS-P3b.1 reserves model and canonical
creation time at the first **potential declaration**, including one that emits nothing;
reactivation must redeclare those same values, otherwise it rejects. Source commands
cannot take over managed identities. These integrated managed/causal guarantees are implemented through JS-P3b.2.

For reverse interval lookup, group all changed points by index, partition
and aggregate. Sort the distinct complete keys once. Each relevant interval
node is visited at most once per group and routing call. A right branch
inherits the earliest possible point from its lower bound. A subtree whose
maximum upper bound falls below that point can be skipped. Binary search on
the complete lower cut and a test against the upper cut handle ties, open
ends and slot boundaries. Unbounded lower cuts have their own tree.
The inverse lookup shares nodes across overlapping potential ranges and
deduplicates owner probes.

This avoids a separate tree walk for each point. With `b` points and `v`
visited interval nodes in one group, comparison work for sorting and
searching is bounded by `O((b + v) log(b + 1))` before output sorting.
Adversarial overlaps can still force a whole interval tree visit. Building
the dependency graph also costs work proportional to the edges considered.
Keep direct reads, callback work, adapter scans, validation and retries in
any end-to-end measurement.

Reject causal feedback cycles initially; do not silently iterate to an unproved fixed
point. A calculation sees settled predecessors or remains pending. Read evidence and
registrations must reconcile even when the visible result is unchanged. Final-state
equality/no-op elimination cannot discard conflict guards.

An upper-endpoint AVL with lower-bound pruning does not automatically prove
`O(log n + matches)` reporting. Select a proved reporter or charge actual visited
registrations; worst-case linear discovery is possible. Keep this distinct from
`O(log n)` range folds. One-sided, fixed-orientation subscriptions can reduce to
threshold ranges. Rank reads are supported, but reactive rank-window subscriptions
are deferred: insertion before a rank window can change it without stabbing it.
Time passing without a stored change requires explicit clock/wakeup input; the
ordering index alone is not a scheduler or rate-limit admission protocol.

## 5. Read, authority and work contracts

Assuming bounded comparison and fixed-size summary arithmetic, logical tree work for
point/rank/select and range folds is `O(log(n+1))`. Enumerate a
contiguous window in `O(log(n+1)+k)` node work; count/bound-pruned BFS batches independent
frontiers and hydration on one snapshot. Finite concurrency, buffering and bytes
remain costs. A batch is not necessarily one wire RTT. Do not call select separately
for every rank. Residual filters can inspect many candidates for little output;
raw occurrence ranks are not visible, filtered or distinct-record ranks.

The tenant, action and owner must qualify. Reads cover self, descendants
and immediate parent groups. A readable source can be used or referenced.
Writes need self or descendants. Transfers check both owners. Users inherit
direct resource grants from active immediate groups or the tenant. The
administrator marker protects enrollment and grants no resource actions.
Authorized writes recheck owners and supplied references with current authority
after settlement. Raw writes and repairs remain privileged.

Durable authority uses an ordinary private Principal model. Its typed parent
array produces the reverse entries, including each position, through the
same transaction and checker as business models. The graph algorithm adds
one downward entry per reachable pair. Each such entry counts
the immediate children through which that descendant can be reached. Suppose
two groups lead to Alice. Removing the first path changes two to one. Higher
ancestors still reach Alice. Only zero to one or one to zero changes propagate.
Replacing several links removes obsolete edges before inserting new ones.
Principal and link changes commit together. Enrollment and audits can rebuild
the expected inventory from direct relationships.

A point check needs the actor and direct parents, then at most one pair lookup
per distinct descendant in that scope. Enumerating owners reads the actor's
descendant prefix. This saves traversal on reads at the cost of extra storage,
up to quadratic in the number of principals. Rewiring can touch many ancestor
and descendant pairs. Removing a principal probes an owner prefix with a
one-key limit. Every source has one marker identified by owner and source
ID in the active generation. An insert already protects the source ID.
Transfers delete the old marker and write the new one. Unchanged owners
require no marker edits. Inventory checks and rebuilds derive the markers
again from sources. This avoids a shared counter and a tenant source scan.
Full audits and large graph changes have to fit the adapter transaction limits.

For ordered queries with equalities, the planner compares compatible, complete
one-slot projections. It batches and reuses root reads and selects the smallest
sum of owner partition sizes. Extra predicates run before the output limit.
Range selectivity, correlations and hidden contributors can affect the real cost.
Automatic and explicit plans can both resume. A user-provided cut containing
a stable occurrence slot is meaningful only for a specified index. Within
an ordered stream, independent field bounds reject a subtree only if its
enclosing keys prove exclusion. Once earlier components can differ, a later
axis can restart and further pruning needs a narrower subtree. Worst-case
work for an unconstrained leading field can be linear.

For a consistent owner dimension, the physical root suffix puts the owner
last. This keeps all owners for the other bound dimensions under one prefix.
The public tuple, stored header and AVL order keep their declared positions.
No additional directory or global count is maintained. The reader checks a
small owner set directly. For wider queries it advances bounded pages of
both the descendant prefix and the matching root prefix. A completed prefix
defines the candidates for exact probes against the other side. Headers and
permission checks are reused across index selection and stream setup.
A checked cursor binds sorted pairs of populated owner and revision so a
different discovery direction preserves the same proof.

To avoid reading every descendant just to fence a cursor, administrative
edge edits advance an exact revision on the tenant's existing authority
state record. A change elsewhere in the same tenant graph can therefore
invalidate a cursor. Business data edits leave this revision alone.

The reader merges eligible streams in order with bounded initialization
and candidate work. The catalog compiles
trusted owner positions and eligible slots once per model and index. A shared
tree can contain other models or slots. Source hydration verifies all candidates
before disclosing eligible records.
K-way merge is a general multi-stream algorithm, not an authorization primitive alone.
Full-parent ordered integrity can require a separate owner-independent membership;
noncommutative summaries from owner streams cannot simply be concatenated in owner
order. Shared business roots may contend legitimately. Tenant namespace alone does
not require a mutable tenant-wide aggregate/counter.

The implemented authorized reader retains one inorder iterator and hydrated head
per owner stream and merges using a heap. Source/schema/key/partition/slot/order and
contribution agreement is checked before disclosure. Declared reverse-reference
discovery composes that same source validation and disclosure with existing incoming
entries; it adds no business edge inventory. Records are the request result; raw
totals, summaries and work counters are excluded. A separate trusted diagnostic
callback records budgeted work, including hidden candidates and the memory adapter's
physical scan enumeration. This is not a timing confidentiality guarantee. Cached
paths, authority discovery, schema/projection work and post-fetch byte/scan accounting
remain distinct costs; see the exact limits in [the API](api.md#js-p4b2-authorized-request-composition).

R4 binds the existing owner decision to ordinary structural indexes using the
contributor's trusted source owner. A record reached directly, through an indexed
list, or through reverse references must satisfy the same tenant, action and
owner checks. Knowing the traversal path neither widens access nor requires a
separate Read grant on a record used only as a lookup key. The accepted reverse reader validates the lookup target without an extra Read grant.
Authority changes alter the eligible streams without rewriting business rows.
Transfers check both owners and settle affected memberships atomically.

R4 also lets a readable anchor publish a declared FULL summary. An invoice can
publish a balance of 20 from a visible +100 and a hidden −80 while its member
page discloses only the permitted source records. A summary grants no contributor
identities, bodies or undeclared counts. Direct tenant totals on opted-in models
inherit the resource read grant when all contributors opt in and have no paths.
Use an explicit list to narrow disclosure. Member and anchor proofs require
their own declarations.

All cursors bind structural query, catalog, generation and authority.
Checked cursors also guard participating roots against payload edits and
owner transfers. Live cursors pin the chosen view and recheck current
access at the last complete position. A record moving across that position
may be missed or appear twice.

Distinct leading tuples, owner reads and indexed reverse relations use
one ordered iterator. During intersection, every stream behind the maximum
head seeks to that prefix. When all heads agree, emit the tuple and advance
strictly past it. A pending left branch whose enclosing pivot is already
below the new cut can be skipped wholesale. This skips duplicates and gaps.
Alternating disjoint values can still require visiting most nodes. The
privileged intersection compares ordered values across compatible scopes.
It never infers permission to disclose a value.

### Durable work and the runtime index of indexes

An effect is a private typed source. A change of state or due time moves its
ordinary membership. The tenant namespace, operation and state identify its
durable queue. Queue count and earliest due time are enough to decide which
queue to inspect. Starts, results, credential revisions, quota admission and
leases stay transactional. Dispatch orders a bounded page by time and priority,
then rechecks the source in the lease or application transaction. Unknown
provider outcomes continue through the existing recovery protocol.

In the shared host, a directory is the ordered primary index of private
Tenant records. A scoped transaction prefixes point and range operations.
The directory, principal records, credentials and initial business data
commit together under one store transaction. A registration hint follows
commit. A crash before that hint delays scheduling until reconciliation.
There is no tenant registry in the client and no durable cross-tenant queue.

Discovery reads the directory in pages of 128. With bounded concurrency it
scans each tenant's active prefix of populated roots that have an integer
minimum. These keys already hold the root headers. The host matches those
keys against its subscription routes. There is one prefix probe per tenant
when the catalog has such indexes, plus pages of matching headers. Other
business minima can add rows. This avoids probing an empty partition for
every configured resource and state. A cold tenant with an empty prefix
and current catalog needs no provider setup.

The listener accepts requests during the first walk. Idle runtimes share
a bounded least-recently-used cache. Requests, active scans and handlers
can hold a runtime. The shared host keeps a compact route for each queued
group. A common reader opens the current generation when needed. The
scheduler can match a known key without constructing providers. Dispatch
reacquires the tenant and verifies its incarnation and subscription before
calling the worker. Explicit third-party registrations retain their supplied
engine and callback. Memory still grows with memberships, projections and
changed keys during a pass. Each scan lane holds at most one page
of root headers. A generation change between pages invalidates that
tenant's coverage. The durable directory remains the only tenant inventory.

Startup and periodic repair are the same walk. Directory I/O runs outside
the serialized dispatch decision. Each batch publishes through the same
volatile AVL transaction as commit hints. Local changes supersede older
observations for the pass, even when the group has already been drained.
After traversing the directory, a bounded sweep removes unseen discovered
groups, skipping unavailable tenants and concurrent changes. A truncated
directory suppresses the sweep entirely. Previously published batches
remain visible. Startup statistics are partial. Remote commits that race a
page can require another pass. Between batches the walker yields to I/O.
Later automatic passes spread earlier observed work over a target interval.

A handler can finish after its process loses a planning race, so placement
advice cannot enforce a retry delay. A private `queue-retry/` key uses the
logical tenant, view and partition, independent of physical packing and
generation. When a failed or empty handler leaves a due queue, check the
actual header and merge the deadline in a serializable transaction. Avoid
shortening a peer's delay or renewing it for a stale empty read. Retry
bookkeeping alone on a conflict or uncertain commit. Success clears only
the expired marker observed at admission. On the healthy path there is no
extra coordination write. A missing marker is a protected read in built-in
job transactions. No directory scan or Dragonfly lookup is required.

For capped discovery, store a delayed queue's identity, deadline and
failure step separately from its subscription. Record the delay when a
read fails, a gate defers work or a handler finishes. A late result can
belong to a previous subscription for the same root. Restore its current
deadline before ranking it and check again before launching. A parallel
success cannot clear another worker's live cooldown. Reclaim the earliest
slots first using a bounded heap. The maximum discarded live deadline
protects unknown IDs even if many more queues fail than fit in memory.

With an explicit resident limit K, keep the worst retained candidate at
the head of a heap. Compare each observed change against that heap before
editing the volatile AVLs. Eviction drops the route and releases any watch.
Rebuild the heap when superseded entries exceed the live budget. One
cutoff per pass keeps selection transitive. Dispatch checks the live clock.
Remember failures only for tenants present at the start of a pass.
If the supersession set fills, stamp live groups and reread newly discovered
headers to protect deletes. Bound pending notifications separately.
Overflow is recoverable from the next complete walk. The space bound covers
O(K) retained routes plus fixed subscriptions, active handlers and in-flight
pages. The walk still examines the full directory and may have to reopen
more tenant runtimes. Physical packs expand into bounded logical pages.

Two volatile trees order roots globally and per resource. A host projection
can add dimensions, orders and summaries using ordinary catalog declarations.
A changed aggregate refreshes projections even when count and due time
are unchanged. Each time-ordered tree also stores the minimum priority
tuple encoded as an exact mixed-radix integer. The radix exceeds the full
span of a rank. Split the eligible prefix into complete branches and pivots.
A heap expands the best minimum first and uses in-order position to break
ties. This lets a newly due high-priority group win while preserving time
range counts and the earliest future wake in the same tree.

For optional decentralized placement, bound the candidates by priority
distance from the ready head. Custom rank tuples stay strict. When using
a positive gap and a scorer, merge the rank and wake views by queue
identity. This can include an old queue beyond the rank leaders using
the same AVL. Release serialization for advisory reads. Reconstruct the
candidate set and compare queue and row identities before using the result.

Apply eligibility conditions before scoring each queue and host pair.
An application score ranks a queue by its best feasible host score.
This preserves shared signals such as backlog. By default the queue
keeps its rank and the host preference uses weighted rendezvous hashing.
For exact ties compare the last planned turn, then stable identity.
Track both local and remote assignments because a replica observes
only its own completions. Weak keys release the turn on eviction. Use the last successful
local heartbeat for comparison with a peer while it remains fresh.
Placement rechecks live gates after durable counts. Ordinary dispatch
keeps one shared host snapshot for its gates, controller and triggers.
Both paths check remaining host budget before launching workers.

Keep a set of assigned queues per host. Prefer a free slot on a host
with fewer assignments, then use an augmenting path if a constrained
queue needs that host. This stores at most one assignment per shortlisted
queue even for enormous advertised budgets. Matching distributes roots.
Worker offsets within each root remain local. The feasible graph can omit live
lane restrictions or differ across hosts.

A peer preference gives that host a short head start. Keep this clock
by queue identity across eviction and allow takeover even if a stalled
peer keeps renewing its heartbeat. Under hint pressure allow an earlier
attempt. No shared planner or cache lock owns a claim. Only the durable
transaction determines whether the worker can proceed.

Only selected groups need durable due counts. When the declared minimum
matches the first order key across every binding, inclusive prefix counts
follow one AVL path per group. For an unordered minimum the scheduler
offers one job. The total of all queued items in ready groups still includes
future work and never determines the default worker target.

An authored record may participate only while its state matches a condition.
The local worker rechecks the row and changes job and domain records in one
transaction. Provider effects use the same queue but need durable lease and
result evidence across a network call. Both use declared state transitions.

Admission uses an ordinary time-ordered sum per quota partition. Each charge
has positive weight. A strict suffix after the earliest new timestamp must
contain exactly the later charges from this batch. Then one range fold per
distinct endpoint and duration checks the tightest new cap. A charge stays
in the index after delivery. A full audit uses sorted source rows and prefix
sums. Separate commits can share a timestamp. Checking the smallest remaining
allowance first verifies that at least one valid order exists. The snapshot
cannot recover the actual order of those commits or past state transitions.
A trusted account mapping can add shared rolling windows across credentials
and tenants. The stored effect supplies owner and tenant. The operator
identifies any shared external account. One start can contribute to all
three scopes, including separate durations and limits. The private account policy and charged starts use ordinary
records with references and time indexes under one shared store prefix.
Their changes commit or roll back with the attempt and per-tenant charges.
Only writers in the same quota partition must coordinate for that limit.

Commit signals mark affected roots. A serialized refresh consumes a snapshot
of those marks before reading. Signals arriving during refresh stay pending.
A full pass repairs lost signals. Explicit registrations probe each partition,
including empty ones. The shared host discovers occupied roots instead.
Each pass applies changes in batches using the same AVL joins as ordinary
writes. The first batch builds trees bottom-up. An optional worker target
uses the selected counts described above. Hosts can cap admission by current load
or fold a custom projected range in the same scheduling decision. Workers
already running count towards the target for the requested resource.
Repeated failures delay that root exponentially up to a configured base times 64.
Handlers run outside the serialized refresh. Admission accounts for active
handlers and their reserved job budgets. A slow provider occupies its own
slot. A single-slot configuration processes one queue at a time.
Reading one durable root header supplies both volatile memberships. Per-resource and global
summaries combine counts by addition and due times by minimum. Only the worker
decides eligibility. A webhook uses the same pattern in the opposite direction.
It authenticates and persists a typed private event, then commits its local
domain transition and processed marker together. See the [API](api.md#scheduling-from-durable-roots).

## 6. Storage, index lifecycle and limits

Adapter obligations: coherent point/batch reads, protected absence/ranges used by
invariants, staged put/delete, one atomic commit, rollback and an explicit commit
outcome. A generic KV `get/put` interface without these semantics is insufficient.
Node owns the engine. The optional SurrealKV adapter uses a Rust binding for
native storage operations only. Snapshot isolation alone does not prevent write
skew. Later adapters must prove read/write invariant protection or explicit guards.

Memory baseline may serialize writers and use an attempt overlay over a stable base;
avoid deep-cloning the complete store per mutation while claiming logarithmic work.
Serialization is a labeled test-adapter property, not a production global mutation
counter or distributed acceptance. After known conflicts, reject cleanly initially;
unknown commit outcomes require original receipt/status recovery, never blind replay
with a new operation identity. Prototype atomic rollback is not crash durability.

D1 accepts optional embedded SQLite. A writable adapter
reserves the writer before every callback, protects absence/ranges for its entire
snapshot, and publishes touched KV rows plus the original receipt in one transaction.
Contention rejects before callback execution without blocking the event loop. The
adapter has process-kill/reopen evidence with WAL/FULL; neither synchronous settings
nor these witnesses certify power-loss or multi-host storage. Readonly inspection
handles provide snapshots without claiming writer exclusion. Codec identity rejects
unknown persisted formats; source/catalog evolution requires separate acceptance.

SQLite and SurrealKV share one [local transaction implementation](../src/local-store.mjs).
It queues callbacks through completion, protects base reads and absences, merges
staged edits into bounded scans and commits the original receipt alongside changes.
Both drivers receive the same half-open byte bounds. Appending NUL advances past
one exact key. Incrementing the final non-255 byte and truncating after it skips a
whole prefix. All persistent adapters retain the detached value and its encoding
together until commit so a final write can reuse validated bytes.

SurrealKV uses one exclusive native lock per directory for the handle lifetime.
The Rust bridge passes batched reads to `get_many` and walks an ordered range
only to the compensated page limit. One native write set contains the final
overlay and receipt, followed by one immediate-durability commit. Physical
prefixes 00, 01 and 02 separate format, data and receipts. The application
never sees the metadata or receipt spaces through a range scan.

D1F selects FoundationDB as the durable primary. One writable Node service means
one service owns write ingress; it does not mean one globally serialized transaction.
The adapter protects normal point/absence reads and explicit complete range predicates
with native conflict ranges, then publishes data and original receipts atomically.
Disjoint engine source mutations can overlap and both commit. Conflicting work aborts
definitively without replaying application callbacks. Startup metadata initialization
precedes ingress, avoiding an accidental shared write on the disjoint path.
Native transactions retain their finite lifetime/key/value/byte limits. One local
FoundationDB process is the conformance target, not replicated-failure acceptance.

D2a resolves indexed authority in the active transaction. Password envelopes
use independent salts and scrypt outside the writer transaction, with bounded work
and durable admitted failure counters. The final transaction rechecks credential
revision, actor activity, authority and the external incarnation. Sessions persist
only keyed bearer digests; original issuance receipts hold authenticated ciphertext.
Password changes revoke old sessions by credential revision. Restore retains stable
credential encryption bindings and changes the external incarnation, allowing fresh
login while rejecting old sessions/results. Authorized cursors include the private
session binding in their authority fence. Enrollment and individual principal
changes are privileged operator functions.

Format 6 separates storage identity from the installed catalog revision.
The format, catalog name and application version determine the storage
namespace. Hashes cover models, tagged variants, structural indexes,
contributors and used implementation versions. Pages of up to 512 entries
bound each metadata value. A metadata-only installation preserves every installed digest. A new contributor could change an existing summary, so it requires
explicit validation. The deployment transaction updates the manifest,
revision and generation marker together. Existing writers protect the
revision with a serializable read. A tenant can advance independently
of other tenants. Old revisions cannot write after the change.

Accepted R5 uses a fixed-tenant engine facade and the same prepared catalog. Sources
and host policy stay shared; only derived namespaces rotate. A serializable rebuild
checks source-derived scratch state, preserves source records exactly, stages and
checks the candidate namespace, then atomically activates it. Optimistic adapters
protect active-generation metadata and the complete source inventory; conflicting
publication aborts. Writers are paused for the operational rebuild procedure.
Old reads drain and
retirement follows. Cleanup errors report pending retirement after successful
activation. Process-local opaque cursors fence query, complete position, generation,
current authority and, in checked mode, participating root revisions. A payload-only edit
updates each affected root, which may increase contention even when no AVL
node needs rewriting. Reverted changes within one mutation workspace restore
the revision. Raw seek uses subtree sizes to locate the next rank. The
authorized merge seeks after the last complete occurrence in each permitted
owner stream. Neither path reconstructs a tenant inventory. The independent
checker still reprojects and sorts source facts and checks root summaries.
A checked additive backfill also requires the prior prepared catalog. The
stored manifest must match its fingerprint. Structural comparisons preserve
every old model base, binding, role, ordering, summary and implementation
version. Additional indexes, inputs, aggregates, validators and contributors
run against all retained facts. Rebuild refuses changed source outputs.
A new ordering occupies previously empty root and node prefixes. During
maintenance the catalog revision key holds a durable source cursor and
a unique builder token. Reads and writes through either engine reject.
A page commits ordinary bulk AVL edits with its cursor. A replacement
operator takes ownership transactionally. Every subsequent edit, cleanup
step and publication checks the token. Only a successful verification
replaces the fence with the new catalog revision. Cancellation deletes only
the prefixes proved empty before this build and restores the old revision.

Independent selectors count expected occurrences from source records.
Rank windows check ordering, AVL shape, subtree summaries, source identity,
membership and contributions. Root counts and physical node inventory must
agree. Validators run on complete partitions. A lost build can resume from
the last source cut and repeat verification. No second persistent directory
or permanent lock key is needed.

Changes to populated signatures and historical rolling windows use the
adapter's single-transaction rollback and the flat source checker for
affected trees. The planner compares slots as well as contributor IDs.
These selective modes preserve the storage generation and unchanged root
revisions. When an existing signature changes in a catalog with calculations,
the conservative fallback is a complete generation replay. New semantics
for existing data need an independent migration design.
The lifecycle obligations below continue to constrain future migration/durable work.

Full generation lifecycle follows `declared -> building -> checked -> active -> retired`. Initially pause
all writers, including workers, while building a candidate generation; readers retain
the old catalog/snapshot. Build/fold/check from source, activate once, retain old data
until admitted in-flight reads finish. Activation invalidates old-generation cursors;
idle serialized cursors do not pin storage forever. Failed validation leaves the old active
generation intact. Changing order/mapping/monoid can require rebuilding; changing only
a whole-partition validator may reuse verified summaries for revalidation. Removal
rejects live references to the view or replaces dependencies in the same migration.
Rebind/rebuild affected routes, computations, claims and validator evidence as part of
the candidate generation and settle them before activation. If a changed definition
changes generated source records, stage those changes too; switching only root pointers
is insufficient. Initial support may reject a migration class it cannot settle safely,
with explicit recreation as the alternative, instead of leaving stale derived state.
Physical cleanup is proportional to entries. Persistent chunking, crash recovery and
online catch-up are separate gates, not hidden in the memory prototype.

Unsorted bulk input generally requires `O(n log n)` sorting; sorted bulk tree/summary
construction is `O(n)` plus projection/validation. New index construction has an
input-size lower bound. Full independent inventories are explicitly batch/stream
operations; normal writes/open must not acquire hidden population scans or arbitrary
4096-record ceilings. Work/byte/time budgets remain explicit and configurable;
exhaustion returns rejection or incomplete evidence, never a false integrity pass.

## 7. Composition, dependencies and unresolved gates

D3 accepts a map of operation names to request object schemas. A trusted
handler supplies the provider protocol. Provider intent, credential revisions,
charged starts and facts are ordinary models in the same prepared catalog.
Request and credential ciphertext and keyed
request identity remain private. Leases fence database application; external
fence-and-lookup is additionally needed to stop an obsolete non-idempotent sender.
An unknown observation never changes the original provider key. Admission is a
durable permission to start, not a measurement of HTTP dispatch. Cancellation
retains admitted evidence. Provider facts and their atomic domain application are
separate commits, allowing application recovery without repeating external work.
Fake providers own an independent durable ledger; live capability claims require
their own evidence. D5 restores older pending intent only with external recovery
fencing before dispatch; unsupported restored providers isolate their work.

D2b stores private delivered-proof protocol metadata beside D2a session metadata,
while its encrypted delivery intent is an ordinary D3 Effect. Operator contacts and
delivery principal are fixed host inputs. Beginning admission never returns a code;
the worker marks delivery only from the current accepted provider fact. Completion
protects enrollment, contact digest, credential revision, expiry and incarnation,
then commits one-use proof consumption with sealed original session issuance.
Failed original or recovery guesses consume the same bounded allowance. Delivery
does not grant authority: each session still uses the current owner graph.

A byte storage adapter handles exclusive staging, publication, verified
reads, inventory and deletion. It receives opaque names and byte facts.
The local adapter syncs both directories around a rename. The lifecycle
owns authorization and recovery, including an unknown promotion result.

D4 separates public Object source facts from private file/version/grant evidence,
using the same catalog and source mutation path. A file can be staged/promoted before
ready publication; durable finalize intent and current issuing-session authority
control activation. Tombstones and source removal commit together, then cleanup
targets the immutable version. Pending transfers abort grants; ready transfers
retain bytes while both owner scopes are checked. Public generic mutations cannot
bypass this lifecycle. Full checking compares source-derived size/digest/mappings
with the complete private filesystem and detects concurrent changes. Filesystem
hashing, reconciliation and protected scans are metered proportional work.

The HTTP service exposes fixed host routes, current Bearer authority and selected
publication contracts, with finite input/output/admission/time limits. The
prepared model controls generic reads and writes through its `http` declaration.
Grant checks continue inside the authenticated transaction. Anonymous proof endpoints are explicit host composition. Secret keys,
context, transports, worker controls, raw transactions and inspection stay imports.
Private error details and reader counters are never response fields. The service
uses concurrent FoundationDB transactions; it adds no global write queue.

D5 composes those same engine, identity, proof, effect, object and service modules
in one Linux runtime. Admission is registered before async work, nested tasks drain,
and inherited contexts expire when their admission finishes. Shutdown and offline
maintenance stop ingress and wait for uploads, provider calls and application before
closing storage. Raw retained privileged handles remain the operator's responsibility.
Bootstrap is an original-request-bound private protocol. Normal restart checks
readiness and the restore fence, then rebuilds worker hints from queue roots.
Full graph, source and file audits can be requested before serving and are
included in offline recovery checks.

Offline recovery checks and signs the complete native namespace, including exact
original receipts, plus ready/staged file hashes and modes. It imports only into an
empty separate namespace and file root. Candidate quiescence covers final independent
source/file checking and fsynced external descriptor publication. The selected
descriptor and custody keys remain outside backups. Restored sessions, proofs,
upload grants, effect leases and cursors bind a fresh external incarnation.
Restore dispatch requires original-key status and incarnation/epoch takeover on the
independent provider ledger; a high obsolete numeric epoch cannot revive old work.
Process-local activation serialization is not coordination across operator processes.

The release inventory records source, dependency lock and catalog identities.
Generated `RELEASE-LOCK.json` preserves the sole source lock across npm archive
exclusions; extracted installations restore that lock before ordinary `npm ci`.
Independent checks traverse actual installed dependency resolution and start/stop/
reopen the packaged runtime against FoundationDB. The signed backup and release
inventories are bounded scans. Native payload bytes, logical staged bytes, source
checking, CPU/RSS and latency are distinct measurements; none proves large-system
capacity, replication, power-loss safety or arbitrary native-build reproducibility.

Public surface should represent real capabilities: prepare catalog, transact/read,
source-derived checking and the R5 lifecycle, population and workload tools.
Use the same prepared structural catalog for those tools and future RPC handlers. Internal balancing/secret/worker helpers are not remotely callable.
No wrapper around each filesystem operation, loop or process command; no bespoke CLI.
Keep population candidates caller-owned, seeded and proposal-local; commit/reject
updates available reference space/uniqueness/fanout only after authoritative outcome.
Optional solvers supply candidates, not a validity or performance guarantee.

Choose one validator: JSON Schema 2020-12 + Ajv 8.20.0 is selected. JS-P1 checked supported dialect, exact-value schemas, license/security
and compatible maintained versions; compile/cache once. Avoid parallel Zod/Valibot
authority or a portability wrapper before a real requirement. Use Node built-ins for
test runner, async orchestration and resource measurement. Authoring is trusted ESM
plus standard schemas; arbitrary closures are not a portable wire configuration.

Post-D5 corrections retain that boundary. All model schemas register in the same
Ajv before binding preparation; explicit referenced/composed wire types can exclude
an incompatible role without creating another validator. Durable view-aware codecs
retain private backing graphs and exact offsets; ordinary JSON no-op rules remain
unchanged, while binary graphs compare codec bytes. Exact tuple namespace bounds
exclude escaped-NUL extensions without changing stored key addresses.

Cursor resume admission reserves one handle until storage succeeds or fails; only
successful publication consumes it and creates a successor. HTTP admission registers
before body I/O, so quiescence preserves work it already accepted. Periodic workers
do not wait for unrelated foreground work. An accepted provider fact survives failed
application, receives a future retry time and cannot cause another send. Local
credential/start corruption remains distinct from transport uncertainty and error
cleanup is fenced to its lease. Historical proof counters validate independently of
current policy limits.

Initial descriptor publication is a no-replace link of a complete fsynced file;
post-publication failures report unknown acknowledgement. Object promotion recovery
rechecks the exact destination when a stage disappears. Complete object checks page
their source/retained-row reads and use explicit deployment budgets; neither paging
nor higher budgets establishes unlimited restart capacity. Hosted CI now selects
the real native backend and locked extracted release and rejects skipped tests.

FoundationDB is the selected primary persistent adapter after fresh D1F Node/native
conformance. SQLite and SurrealKV provide optional serialized local stores.
The FoundationDB topology uses one writable Node service with concurrent
native serializable transactions. Replicated failure and power loss remain unverified.
TiKV, B/B+ page rewrites, canonical exact-median trees and native-rank-skip assumptions
are not selected. No promise JIT matches Rust CPU/memory behavior. Model/system
metadata should remain opaque typed data so measured hotspots can later move behind
the same semantic boundary; speculative FFI frameworks are unnecessary now.

R1–R5 and D1–D5 establish the engine, local durable conformance, identity/custody,
fake-provider pipeline, object lifecycle and selected offline Linux operations.
Live delivery/retention, remote deployment and larger operational capacity need
fresh evidence against their concrete targets.
Maintain distinct provider implementations (e.g. Resend/Brevo), without requiring a
versioned operation naming convention. Optional live feeds, recurrence, frontend,
domain accounting/CRM/HRM models and TiKV remain separate. See the capability map for
retained guarantees and missing behaviors; omission from the prototype is not deletion.

| Decision still requiring evidence | Gate / disposition |
| --- | --- |
| Exact JSON Schema subset, codecs and supported Node/Ajv versions | JS-P1 compatibility/dependency check; explicit integer/string order baseline above |
| Reverse-interval reporter and its actual adversarial bound | JS-P3 algorithm witness; never substitute rank-window enumeration or claim a proof from AVL balance |
| Reuse of current population/workload code versus replacement | R5 demonstrate equivalent constraints with the same prepared catalog; compare maintenance surface |
| Native Node persistent client and concurrency mapping | D1F accepted FoundationDB binding2.0.1/API720/native7.3.81; optional SQLite D1 and SurrealKV 1.4.0 with dedicated local tests |
| Online migration, custom floating/variable-size algebras, reactive rank windows | Outside initial acceptance; require explicit semantics and cost evidence before adding |
