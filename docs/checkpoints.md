# Checkpoints and acceptance gates

## Rotation under sustained demand, 2026-12-31 UTC

Parent 0ff6491 passed 1,253 checks without skips using the installed package
and real local FoundationDB and Dragonfly. Five fresh FoundationDB clients
terminated with SIGKILL after dispatch respected both retry boundaries
(10, 1010, 3010 ms). Killing the preferred process before a claim left
the survivor able to complete both jobs with the stale heartbeat present.

A placement-only control kept six equal-ranked queue heads continuously
ready. Two two-slot schedulers running 32 synchronized rounds selected
four queues 32 times each and two queues zero times. After counting peer
turns as well as local ones, all six received 21 or 22 assignments, with
zero competing choices. With 24 heads and the default eight-entry shortlist,
the hosts' pages diverged. All queues received turns but 11 of 128 choices
overlapped. This control measures decisions using Memory, with no external
delivery or elapsed deadline. On Node 24.22.1
`node --test test/{dragonfly,dispatch-admission,root-scheduler}.test.mjs`
passed 81 checks, including reversed subscription order and constant scores.

## Cross-process retry deadlines, 2026-12-31 UTC

Parent 928ae10 passed 1,243 checks without skips in the installed-package
gate on Node 24.22.1, FoundationDB 7.3.81 and local Dragonfly. At ae8adcc,
five fresh Node processes on one local FoundationDB cluster attempted the
same failing queue at 10, 1009, 1010 and 3009 ms before succeeding at
3010 ms. Each was killed after dispatch. A 1000 ms base delay should
suppress 1009 and 3009. Direct application of an accepted effect could
also bypass a committed deferral. A concurrent planner with a shorter
lease reduced a 1100 ms deadline to 1010 ms.

After correction, the 14 retry checks selected by
`node --test --test-name-pattern='distributed cooldown|retry window|direct application|shorten an application' test/{execution-contracts,effects-recovery}.test.mjs`
passed with all four adapters available. The ordinary
`node --test --test-concurrency=4 test/*.test.mjs` pass had 920 successes,
168 service skips and zero failures. These checks use local stores and
a simulated provider. They cannot recover a deadline never committed or
guarantee clock synchronization across machines.

## Multi-slot placement and runtime integration, 2026-12-31 UTC

Parent ae8adcc. Two Node processes using local FoundationDB and
Dragonfly each had two slots and saw two single-job queues. Twelve
synchronized trials launched 48 handlers, had 24 conflicts and
completed 24 jobs. With four ready queues all 48 completed without
conflicts. A 3+1 slot split and four queues completed 36 of 48.
The revised first-wave checks completed 24, 48 and 48 jobs respectively
without repeated launches in these trials. Very different local and
reported CPU readings exposed a mutual deferral in an intermediate build.
Replaying the same reports for scoring fixed the witness.

On Node 24.22.1, `node --test test/{dragonfly,root-scheduler,self-hosted,tenant-host}.test.mjs`
passed the initial 98 checks against local Dragonfly and FoundationDB, including
the self-hosted policy rejection reproduced before the change, automatic
delivery, host gate changes, capped rediscovery and grace expiry. This
does not establish coordination across arbitrary inconsistent views.
The full gate then exposed three violations of ordinary dispatch's
single-snapshot contract. After restoring it, all 80 local cases in
`test/{dispatch-admission,dragonfly,root-scheduler}.test.mjs` passed.
The live veto remains specific to placement.

## Bounded priority sharing and queue selection, 2026-12-31 UTC

The isolated suite at parent 3a03ddf passed all 1,229 tests on Node
24.22.1, including FoundationDB 7.3.81, SurrealKV and local Dragonfly.
Four new placement tests failed on the parent. With this change all 27
cases in `node --test test/dragonfly.test.mjs` passed. The local run of
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`
passed 906 with 166 service-dependent skips.

A local two-process barrier on FoundationDB and Dragonfly compared one
slot per process and two due reports. With priorities 0 and 1 the strict
policy gave 12 overlapping first choices in 12 trials. Opting into a gap
of one gave zero, with 24 first-wave completions. Killing one worker after
selection and before claiming allowed the survivor to complete both jobs.
An external brute-force check matched the number of distinct first choices
for all 8,848 small eligibility matrices tested with shared observations.
These checks cover local processes and bounded candidates. They give no
fleet-wide guarantee of collision avoidance or optimal throughput.

Four clients each issuing 96 simultaneous warm prediction reads fell
back to KV 64 times across the clients with 16 active and 64 queued
commands per client. With 80 queued the same trial had zero fallbacks.
Memory, SQLite, SurrealKV and FoundationDB agreed. A timeout can still
cause fallback. Default cache limits remain unchanged.

## Retry deadlines under capped discovery, 2026-12-31 UTC

Parent ce54ec4, Node 24.22.1. The frozen-clock witness failed with three
calls instead of one on Memory, SQLite and SurrealKV before the fix.
`node --test --test-name-pattern='retry window' test/{execution-contracts,root-scheduler}.test.mjs`
passed all four local cases, including a worker completing after a sweep,
the exact first and doubled deadlines, and 257 failing queue reads.
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`
passed 900, skipped 166 with FoundationDB and external services disabled.
The bounded retry history is process-local. Saturating its slots can
delay discovery of unrelated work until the displaced deadlines pass.

## Advisory placement for independent workers, 2026-12-30 UTC

Parent `b3e90e9ab18cc5c219632834f410b922da5d5e50` passed all 1,217
isolated native checks. Three placement controls failed on the parent.
Seven tests now cover decentralized tie selection, fresh and uncertain
predictions, blocked I/O, stale pages, invalid scores, local rechecks and
automatic invocation. The local suite on Node v24.22.1 passed 896 tests
and skipped 166 native checks using
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.

A separate barrier test on one machine gave two Node processes identical
ready queues and one slot apiece. Each process reported its selection
before either worker could claim. Across 12 trials with ordinary dispatch
both selected the same queue in all 12. With shared placement the initial
selections differed in all 12 trials. First-wave completions rose from
12 to 24. The workers used FoundationDB 7.3.81 and Dragonfly 2.2.1 with
equal local capacity. This deliberately aligned two-host case measures
selection collisions. It cannot establish fleet availability, absence of
collisions on real traffic or protection against external delivery errors.

## Bounded scheduling across discovery passes, 2026-12-30 UTC

Parent `d68913a372ff667d276dbb072d05195f8db8a95d` passed 1,210/1,210
in the isolated verification environment (Node v24.22.1, SQLite,
SurrealKV 1.4.0, FoundationDB 7.3.81 and Dragonfly 2.2.1 on one machine).
Three new resident-limit controls failed against that parent.
`node --test --test-name-pattern='bounded discovery|packed schedule' test/root-scheduler.test.mjs test/tenant-host.test.mjs`
passed 7/7 after implementing retention, protecting deletes during
notification overflow, splitting packed pages and rotating after blocked
admissions. An earlier local pass before the retry rotation ran 888
successfully and skipped 166 native checks.

Synthetic cold discovery on this host measured additional retained JS heap
after an explicit GC. A 50,000-root stream retained about 149 MiB with full
residency and about 1.5 MiB with a 256-group window. A 100,000-root stream
at the same cap retained about 1.5 MiB. The test used generated sleeping
headers, one resource, no worker I/O and no custom runtime projections.
This measures retained objects. Temporary allocations, RSS and the cost
of tenant discovery still matter. No deployment-scale claim follows.

## Aligned multi-source projections, 2026-12-30 UTC

The parent `25b35c397b05c5d4b9b62925dcefecaf905691fb` passed all 1,197
verified tests on this host and rejected the new join fixtures at catalog
preparation. The new projection tests use Node v24.22.1 and
`node --test --test-name-pattern='joined inputs' test/execution-contracts.test.mjs`.
All 10 local cases passed with Memory, SQLite and SurrealKV 1.4.0. The
local suite ran 882 tests successfully and skipped 166 native checks
before the final generation-key refactor. Run the isolated native gate
against the commit for FoundationDB, Dragonfly and installed-package evidence.

Witnesses cover field-only invalidation, two packed orders, one final
contribution, offsetting changes, rejection without side effects, multiple
tenants, additive installation, rebuild, stale selection and an independently
dirty second parent. The join is an exact aligned tuple operation. The tests
do not establish arbitrary joins or atomic visibility across eventual steps.

## Bounded prediction bursts, 2026-12-30 UTC

At `d9b85896c2bb5771d1c12a4bcc6cf1c6ae1e8dab`, four local clients
issued 64 simultaneous warm reads each. With one or 16 distinct keys
per client, there were no store reads. With 64 keys per client, 192 of
256 requests fell through to KV. The same workload on the revised
adapter returned all 256 from Dragonfly with zero KV reads and at most
16 active commands per client. Each distinct key still requires its
own cache lookup. Saturation and timeout still allow fallback.

The check used Node v24.22.1 and Dragonfly 2.2.1 on one machine with
Memory, SQLite, SurrealKV 1.4.0 and FoundationDB 7.3.81 in turn.
`node --test --test-reporter=tap test/dragonfly.test.mjs` passed all
14 tests with the local socket, including queue expiry and errors.

## Concurrent advisory reads, 2026-12-30 UTC

At `19426d5365a89caaf2e270c7c00d14bf624691d3` the packaged native
suite passed 1190 checks with zero skips. A 64-request cold burst
through one process-local adapter performed 64 FoundationDB reads for
one prediction. With four warmed adapters, 256 requests still caused
192 fallback reads. The default cap of 16 cache requests per adapter
had pushed excess work onto the store.

The updated adapter shared one cold read. The warm burst used four
Dragonfly commands and zero FoundationDB reads. This one-machine check
used FoundationDB 7.3.81 and Dragonfly 2.2.1. A committed change was
still invisible to a cache hit until refresh. Expiry, durable fallback
and transactional admission remain necessary. No throughput claim.

Node v24.22.1 passed all 11 tests in `test/dragonfly.test.mjs` against
the local server, including a stalled read and overtaking refresh.
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`
passed 869 with 166 FoundationDB skips.

## Per-host webhook, execution and repair capacity, 2026-12-30 UTC

At `e2e33bb148ce31ff92c9fbef6acb85d8188d81d6` the packaged native run
passed 1184 tests with zero skips. Six new cases cover dedicated hosts,
mixed reservations, a real inbox, parallel job ranks and tenant eviction.
A host dedicated to repair went from one listener, one root read and one
directory scan to zero of each in the focused test. Existing combined
worker reservations retain their behavior.

Node v24.22.1 passed 865 checks with 166 FoundationDB skips using
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.
An external enumeration compared shared spare capacity against 494
reservation configurations for one to eight slots, 22670 feasible active
states and 68010 individual admissions. Repeated releases restored the
initial counts. This tests process-local accounting. It makes no guarantee
of throughput or of meeting deadlines across hosts.

## Available worker ranks, 2026-12-30 UTC

At `3256637e17fd66b999aa530437103904a08fb5d4` the native package run
passed 1183 tests with zero skips. In a new two-worker regression, one
active priority root had a single due job and another future job. The
other eligible queue got no worker. Dispatch now checks the remaining
due prefix against local reservations and continues on the same bounded
page. Advancing the clock admits the next rank of the original queue.

On Node v24.22.1 the updated scheduler, dispatch and tenant-host tests
passed 50 checks. Running
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`
passed 859 with 166 FoundationDB skips. Rank positions remain local
hints and can shift under concurrent edits.

## State windows and generated validation, 2026-12-30 UTC

The packaged native suite at `85e829d8e8dbb268b8bf885dd4fb229f445f381d`
passed 1172 tests with zero skips. With these changes, Node v24.22.1
passed 858 checks with 166 FoundationDB skips using
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.
The six local layout and store combinations first reproduced a missing
rejection with server-generated timestamps. Both layouts now charge a
single owner window in milliseconds across state types. After restart,
a third event at the limit rolls back. The event at the open boundary
commits. Collision tests distinguish state labels and transitions and
keep generated validation authoritative even with a matching user-supplied
version. Existing catalogs using rate limits or ambiguous state labels
need a compatibility check and may require a rebuild during maintenance.

## Incremental RAM totals, 2026-12-30 UTC

At `ea1c7fab090cc28e00034a86c988d64024a50422` the native suite passed
1171 tests with zero skips. The revised checkout passed 849 tests with
166 FoundationDB skips on Node v24.22.1 using
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.
Two replacements among 100 buffered keys used one addition and two
removals for the sum. A separate seeded replay recomputed sum, variance
inputs, fourth moments and frequency vectors from the original values in
6000 checks with 125 aborts and 375 partial commits. The optimization
requires commutativity and exact removal. Bounds for incomplete evidence
and ordered operations still need the conservative path.

## Overlapping estimate updates, 2026-12-30 UTC

The packaged native suite at `632adc68d148fad69e9a59e179a90d102491c159`
passed 1167 tests with zero skips. A separate three-tenant replay ran
96 commits on each of memory, SQLite, SurrealKV and FoundationDB. Each
store matched 288 private totals and 292 moved or retired partition checks
across eight drains and four runtime restarts. Persistent stores were
closed and reopened. This run used packed roots and three asynchronous
levels with a small estimator budget.

The revised checkout passed 848 tests with 166 FoundationDB skips via
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`
on Node v24.22.1. New tests cover an active replacement during repair,
a partial key acknowledgement, mutation of a returned estimate and reuse
of a fold until the evidence changes. A local estimate can still lag a
commit from another server. Use durable checks before executing work.

## Shared host capacity, 2026-12-30 UTC

At `fdd513bdbcacd4228f3624e468b4d12f2058136f` the native suite passed
1160 tests with zero skips. On Node v24.22.1 the revised checkout passed
844 tests with 166 FoundationDB skips via
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.
The new tests run two schedulers against one slot, withdraw capacity
during a due-count read, inject worker failure and reject a repair at
commit. They check the reserve and the ability to admit work again after
release. The optional budget counts concurrent calls inside one JS
process. Separate processes still compete through durable storage.

## Reconciliation liveness and feedback limits, 2026-12-30 UTC

The native suite at `986930b5640a4d96c14f9fb051ec521154b2b29f` passed
1153 tests, zero skips. In three alternating local FoundationDB 7.3.81
runs per revision, each with 3 warmups and 11 timed updates, the median
over 33 updates to 48 partitions changed from 68.2 ms at `0bafa02` to
38.9 ms at `986930b`. The corresponding median repair changed from
42.2 to 22.8 ms. The two transactions retained 339 and 244 native key
reads respectively, with zero scans inside the writes. Each iteration
checked the strict and eventual sums. Each run ended with a source audit.
The workload is local. It does not measure distributed throughput.

The revised checkout passed 838 tests with 166 FoundationDB skips on
Node v24.22.1 via `node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.
Injected discovery failure, controlled timer and in-flight notification
cases check backoff isolation and continued child repair. Repeated pressure
respects the configured minimum target. Capacity and deadlines remain
dependent on workload, available resources and healthy storage.

## Bulk projection reads and packed cursors, 2026-12-30 UTC

The native suite at `0bafa02d1640429931cc75655038ea375bb4c6df` passed
1133 tests with zero skips. On Node v24.22.1 the revised checkout passed
832 tests with 166 FoundationDB skips using
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.
New tests count source header reads, check protected point batches and
inject a failure during acknowledgement after the parent and child edits.
A substituted source partition now aborts repair. Reverting a packed edit
keeps both original revisions. The batching tests measure API calls.
A store with a read cache can still load the same number of distinct keys.

## Index declarations and origin coverage, 2026-12-30 UTC

At `a8b3a9edf623592d285074c7d556554172d08f9b` the native suite passed
1122 tests with zero skips. The revised checkout passed 817 tests with
166 FoundationDB skips on Node v24.22.1 using
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.
The new cases cover independent participants, aggregates and field mappings,
stable ordering of declarations and occurrences, a reused model template,
and a grandchild moving between invoices. Memory, SQLite and SurrealKV
cases built a second index in pages, checked the prior root and compared
both aggregates after reopening and editing a record. Packing remains
explicit. Testing does not establish a general online migration procedure.

## Authentication publication boundary, 2026-12-30 UTC

At `c15898bbf576c0aa4a945f9454594db8afd79e28` the native suite passed
1105 tests without skips. New tests showed successful publication beyond a
challenge deadline and following retirement or replacement of the credential.
The revised checkout passed 807 tests with 166 FoundationDB skips on Node
v24.22.1 using `node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.
The expiry and retirement cases use a controlled verifier and session
writer. Both the successful event and session remain absent on rejection.
External WebAuthn verification is still the operator's responsibility.

## Reentrant advisory callbacks, 2026-12-30 UTC

The native suite at `b94e75670c0fcb66093534d2dd8566489db93516` passed
1100 tests with zero skips. New cases exposed a callback waiting for its own
scheduler lock, delayed workers, missing resource readings matching thresholds,
rounded millisecond timestamps and two different snapshots of one admission.
On Node v24.22.1 the revised code passed 25 local checks with
`node --test --test-reporter=tap test/dispatch-admission.test.mjs test/phase4*.test.mjs test/phase-integration.test.mjs`.
A paused observer allowed three independent worker admissions. Trigger
observations can be coalesced and do not guarantee delivery.

## Bounded reconciliation and sparse discovery, 2026-12-30 UTC

At `768e742f27f85d7d5b5b1ba030a69a3981cbe468` the native suite passed
1084 tests without skips. New regression cases reproduced two committed
markers with a cap of one and 4096 scan calls on 4096 empty shards.
The revised checkout passed 789 tests with 166 FoundationDB skips using
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`
on Node v24.22.1. Memory, SQLite and SurrealKV tests bound the empty
discovery cost to at most two logical range scans across cursor wrap.
An external memory-store check compared all 256 distributions of 0, 1,
2 or 6 keys on each of four shards, across 11264 bounded reads and 1024
rotations. These are logical operations, with no throughput claim.

## Exact modes across projected roots, 2026-12-30 UTC

The isolated native suite at `909557dfb98ea0b4131c4e42f056e25b445bbe1c`
passed 1070 tests with zero skips. An independent example at this baseline
projected totals 3, 1, 3 ordered by group, which allowed the longest run to
be reported as the mode. The compiler now rejects the incompatible mapping.
On Node v24.22.1 the revised checkout passed all twelve local cases with
`node --test --test-reporter=tap --test-name-pattern='ordered mode|exact mode|mode monoid' test/execution-contracts.test.mjs test/phase2*.test.mjs`.
These cover numeric and string inputs, ranges and dynamic projections.
No arbitrary-order exact mode algorithm is implied.

## Compile projection graphs once, 2026-12-30 UTC

At `5573451b2ab0faf6ba038e54c33c7ebfc93d789f` the native suite passed 1059
tests with no skips. The eleven additional compiler cases failed on this
baseline. The revised code passed all eleven with
`node --test --test-name-pattern='projection compiler' test/execution-contracts.test.mjs`.
The local suite passed 765 tests with 166 FoundationDB skips using
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.

Three Node v24.22.1 processes per revision used the owner-load catalog from
`test/dragonfly.test.mjs`, one memory store, ten warmup engine constructions
and 250 retained engines with distinct tenant IDs. The number of distinct
`derived.derivedCatalog` objects fell from 250 to one. Median construction
time went from 2265 ms to 12.2 ms. Median retained heap difference after
`global.gc()` with `--expose-gc` fell from 7.31 MB to 2.65 MB. Catalog
preparation, storage I/O, business operations and server startup are outside
this measurement. Heap observations depend on GC and runtime version.

## Shared advisory observations, 2026-12-30 UTC

The native suite at `0c28696620143c1aad7509c97ffe476991a0b74f` passed 1052
tests without skips. On the new code `node --test test/dragonfly.test.mjs`
passed seven tests on Node v24.22.1 with an in-memory client and again with
Dragonfly 2.2.1 on a disposable Unix socket. For a live run, set
`KV_BASE_DRAGONFLY_SOCKET` and `KV_BASE_ADVISORY_CLIENT` (absolute path to
the operator-installed @redis/client module, tested with 5.12.5). Use a
disposable instance. No application dependency was added.

In a separate local trial two worker processes saw a cached zero, rediscovered
one due job, and refused it at low CPU availability. After capacity returned,
the two claims staged against FoundationDB 7.3.81. One committed and made a
simulated send. The second conflicted without sending. With both clients
disconnected, another job completed. The final audit found two attempts,
two facts and no remaining projected work. One machine, fixed clocks,
forced interleaving and a simulated transport limit this observation.

## Independent workers and dispatch deadlines, 2026-12-30 UTC

The installed package at `7808e535146943f762fe1f922bd076f2c46d1329` passed
1040 native tests, zero skips. Two default workers then reproduced premature
recovery. Advancing the clock exactly to either expiry at the precommit hook
or during preflight admitted a late start or send. With those guards,
`node --test --test-reporter=tap --test-name-pattern='D3 recheck|independently constructed|delayed commit acknowledgement' test/effects.test.mjs`
passed six SQLite cases on Node v24.22.1, using a local provider. Delayed
acknowledgement left a charged start, followed by lookup and one delivery
under the original operation ID. This does not test live provider contracts.

## Projection scopes, dependency masks and cycle boundaries, 2026-12-30 UTC

The native suite at `7c230854d92995c955eaed73a0a37613fd395be3` passed 1028
tests with zero skips. Subsequent probes reproduced ambiguous raw tenant
reads and an unnecessary marker for a count-only subscriber when a user
aggregate named `size` changed. On Node v24.22.1,
`node --test --test-reporter=tap test/execution-contracts.test.mjs` passed
145 checks on Memory, SQLite and SurrealKV. These include a packed source
with both selectors feeding one projection, durable reopen, recursive audit
and disabled potential range cycles. Both command orders rejected the cycle
before evaluation and preserved the original KV snapshot. Moving the producer
past the inclusive upper bound gave the hand-computed values 10 and 30.

## Worker admission and parallel queue windows, 2026-12-30 UTC

The installed package at `2526a8d984d815ba26623d27ec997fe6b5320930` passed
1019 tests with zero skips. New tests reproduced duplicate rank hints for
five jobs on three workers and two overlapping dispatches, inconsistent
observations, ignored gates and invalid capacity decisions. On this change,
`node --test --test-concurrency=4 --test-reporter=tap test/dispatch-admission.test.mjs test/root-scheduler.test.mjs test/tenant-host.test.mjs test/phase*.test.mjs`
passed 80 tests on Node v24.22.1. Includes eviction and rediscovery with no
idle tenant cache and progress past 70 blocked roots. Host observations and
rank windows coordinate local admission only.

## Shared runtime and private strict reads, 2026-12-30 UTC

The native package suite at `f0dff775a74ca129c6f2c90cf14fbfbafe45b496` passed
1007 tests with zero skips. New tests then found tenant B observing 7 instead
of 13 when reusing a runtime created with tenant A, a raw writer using retired
keys, unsafe implicit shared inputs and duplicated summary lookups. The first
guard also blocked eight valid composed authentication cases. After scoping
the guard to the active generation and catalog, Node v24.22.1 passed 722
tests locally with 166 FoundationDB skips via
`node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs`.
The extended `node --test --test-name-pattern='tenant safety' test/execution-contracts.test.mjs`
passed all ten local cases, including explicit foreign reads and runtime binding.

## Remote estimate refresh and interrupted repairs, 2026-12-30 UTC

The native package verification at
`4d0b10623c22f93d3a5a007ec0f74c350d4a2c78` passed 982 tests with no skips
on Node v24.22.1. Additional tests reproduced missed remote changes, hidden
upstream work, inconsistent numeric wire keys, stale overflow after drain,
stranded processing after a failed postcommit probe, and an incorrectly
certain minimum after removal. The fixes here passed 162 tests with
`node --test --test-reporter=tap --test-concurrency=4 test/phase*.test.mjs test/execution-contracts.test.mjs`
on Memory, SQLite and SurrealKV. A suspended snapshot race verifies a delayed
read cannot discard a later write. This is deterministic local testing with
separate runtime instances sharing a store.

## Independent projection replay, 2026-12-30 UTC

The native suite at `e69305806f7cbcf5404c6528fd075f4c0d718e2e` passed
965 tests with no skips on Node v24.22.1, including FoundationDB 7.3.81.
The extended controls on that revision exposed acceptance of a corrupted
strict total, no check for an undrained shared graph, and rejection of IDs
containing `/pack/`. On the repair in this checkpoint
`node --test --test-reporter=tap test/execution-contracts.test.mjs`
passed all 107 local checks. These include moving and removing partitions
across a partial drain, a three-level replay after reopen and a source model
with the same structural signature as a derived projection. The independent
oracle reuses declared pure functions and aggregate implementations.

## Recursive activation and recovery, 2026-12-29 UTC

The native package verification at
`df46cd109d0f24002c8c81bb4323c39d44c9a113` passed 916 tests with zero skips
on Node v24.22.1 using `node test/helpers/verified-environment.mjs` and an
isolated local FoundationDB 7.3.81 server. Extending the controls then exposed
nine additional failures on Memory, SQLite and SurrealKV. The new tests
reproduce intermediate marker loss, compatible mixed-tenant rollout blockage
and an unchanged projection over a newly added contributor.

The repairs in this checkpoint passed all 128 focused cases with
`KV_BASE_FDB_CLUSTER_FILE` set for a temporary FoundationDB server and
`node --test --test-reporter=tap test/execution-contracts.test.mjs`.
Two of those cases commit a source update or a catalog upgrade while another
transaction has staged a repair. Both repairs conflicted and retained their
work. Local execution without FoundationDB passed all 94 focused tests and
681 tests overall, with 166 backend-specific skips. These runs cover one host.

## V2 write and rollout contracts, 2026-12-29 UTC

The six independent controls in `test/execution-contracts.test.mjs` at
`f661fd67618a21df00d01cb7e2c3b66484ff8c39` exposed 29 failures against
`2cf164b9f7a2020f0067a9efc7d6f32c62bdc21f`. With the engine changes in
this checkpoint the same 79 cases passed, including close and reopen on
SQLite and SurrealKV. The cases exercise privileged write rejection,
installation and projection seeding, retired direct workers, packed integer
partitions and sibling rebuild, state history, and passkey challenge admission.

Node v24.22.1, SQLite 3.53.4 and SurrealKV 1.4.0 on Linux.

- `node --test --test-reporter=tap test/execution-contracts.test.mjs` passed 79 of 79.
- `node --test --test-concurrency=4 --test-reporter=tap test/*.test.mjs` passed 666,
  failed 0, skipped 166 FoundationDB cases in the local run.

The new controls use temporary local stores. This run does not cover a
distributed cluster, live providers or a production rollout.

## Phases 1–6 architectural redesign (`redesign/v2`)

**Verified locally on 2026-12-20** on branch `redesign/v2` (branched from `1a2b871`).
Node `v26.12.0` ran:
- `npm test`: **587 passing tests, 0 failures, 0 cancellations** (166 FoundationDB-only
  tests skipped because no local `fdbserver` binary is installed in this environment).
  Includes 40 new independent tests across Phases 1–6, unified end-to-end integration,
  deterministic correctness hardening (`test/phase-correctness.test.mjs`, including all
  P0/P1 regressions from the independent architectural audit), and multi-engine redesign
  conformance across Memory, SQLite, and SurrealKV (`test/phase-multi-engine.test.mjs`).
- `RUSTUP_TOOLCHAIN=1.95.0 npm run test:surrealkv`: **51 passing native SurrealKV tests,
  0 failures, 0 skips** (including SIGKILL crash recovery, reopen persistence, multi-tenant
  host, identity, reactive settlement, and backfill).
- Independent audit replay (`review.mjs` across Memory, SQLite, and SurrealKV + all 7
  independent control suites: 2,048 authority cases, 1,536 causal cases, 108 link cases,
  4,107 composite queries / 500 pages, 43 rollback interruptions, 25,344 range checks
  each on SQLite and SurrealKV, and 40 SurrealKV SIGKILL crash recoveries): all P0
  blockers and targeted P1 correctness bugs verified fixed with 0 control failures.

- **Phase 1 (`test/phase1-schema-identity.test.mjs`)**: origin vs. non-origin index
  declarations, participant allow-lists, 4th-element structural qualifiers, automatic
  referential integrity coverage (`autoReverse: true` by default; `reverseSlot: 'auto'`),
  deterministic compact physical index keys (`compactIds: true` by default, zero
  renumbering on additive extensions), sequential `physicalIds` preserved across catalog
  extensions, and full catalog manifest/identity fingerprinting of derived index definitions
  (`derivedManifestDescriptor`).
- **Phase 2 (`test/phase2-monoids-and-packing.test.mjs`, `test/monoids.test.mjs`)**:
  exact BigInt `variance`, `moments`, `mode`/`stringMode`, `createFrequencyMonoid`,
  `createStateMachineMonoid` (exhaustive 3-way associativity witnesses), and physically
  packed multi-order AVL classes (`packed: true`: 1 root key and `N` node keys across
  independent orderings, verified by `checkStore`). Packing trades fewer KV keys and
  smaller key bytes against potential write contention when independent orderings
  share physical containers; unpacked storage remains the default.
- **Phase 3 (`test/phase3-derived-indexes.test.mjs`, `test/phase-correctness.test.mjs`)**:
  declarative derived indexes over index summaries (`eventual` and `transactional`),
  acyclic graph enforcement, sound deterministic dependency resolution (static extraction
  from declarative `projection` specs, explicit `subscribeFields`, or conservative
  all-field subscription for arbitrary JS `project` functions — no unsafe dynamic
  dummy-input probing), field-level bitset subscriptions, coalesced durable dirty markers
  preserving `firstDirtyAt`, fair rotating water-filling shard discovery (preventing
  shard-0 starvation), partial batch reconciliation, deletion handling, multi-level
  propagation, hydrated LRU-bounded per-partition RAM estimators (`estimate` /
  `readEstimate`) that recover from persisted summaries after eviction/restart and report
  explicit `hydrated`/`uncertain` status, and an automatic adaptive background
  reconciliation loop (`startReconciler` / `stopReconciler` / `reconcileStep`).
- **Phase 4 (`test/phase4-estimators-and-controllers.test.mjs`)**: bounded two-buffer
  RAM summary estimators with hydration epochs, uncertainty flags, partial-reconciliation
  preservation and overflow bounds, AIMD reconciliation controller with starvation
  protection, adaptive execution worker controller, and condition-based reactive triggers
  (`when` over time/CPU/memory/backlog).
- **Phase 5 (`test/phase5-state-resources.test.mjs`, `test/phase-correctness.test.mjs`, `test/webhooks.test.mjs`)**:
  `defineStateMachine` compiling both `single` state-event and `per-state` participant
  resources with `O(1)` root transition validation, durable `lastAt` (`max` monoid for
  restart- and clock-skew-safe monotonic chronological ordering without process-local
  counters), attempt caps, and rolling rate-limit windows; enabled by default on both
  `effectModels` (`EFFECT_STATE_HISTORY`) and `webhookModel` (`WEBHOOK_STATE_HISTORY`),
  with `assertAuthoritativeState` blocking dispatch on status/history mismatch in both
  `createEffectWorker` and `defineQueue.worker`.
- **Phase 6 (`test/phase6-auth-channel.test.mjs`, `test/phase-correctness.test.mjs`)**:
  `createAuthChannel` over SQLite with indexed `email`/`phone` identities, unique claims,
  proof-gated contact verification (`verifyIdentityWithProof`, rechecking actor ownership
  inside the committing transaction), external passkey verifier signed attestations
  (`signExternalPasskeyAttestation` / `passkeyVerifier`, keeping WebAuthn ceremony
  external), bounded challenge retention with expiry eviction (`maxPendingChallenges`),
  single-transaction atomic `AuthLoginEvent` + rate-limit + session issuance across
  `/v1/login`, direct `identity.login` (`onLoginInTransaction`), `/v1/auth/identifier/login`,
  `/v1/auth/passkey/finish`, and OTP proofs (`createIdentityProofs`, including failed OTP
  recording and atomic verified-contact establishment), and index-based login analytics.
- **Unified runtime integration (`test/phase-integration.test.mjs`)**: exercises
  `createEngine({ ..., derived })` auto-tracking ordinary `engine.mutate` writes into
  transactional/eventual derived indexes and hydrated per-partition RAM estimators
  with rollback and SQLite reopen recovery; `derived.startReconciler(...)` draining
  dirty markers in a single pass; `createRootScheduler({ ..., maxWorkersPerGroup,
  executionController, reactiveTriggers })` supporting parallel workers per queue and
  per-subscription `maxWorkers` restrictions; `createService({ ..., authChannel })`
  enforcing verified-contact checks on `/v1/login` alongside `/v1/auth/*`; and both
  `openSelfHosted` and `createTenantHost` wiring `derived`, `authChannel`, and
  scheduler controllers cleanly.

### Local SQLite measurements (`test/benchmarks/redesign-v2.mjs`)

Single-host local SQLite run inserting 2,000 records across two orderings (`createdAt`
and `effectiveAt`), plus 1,000 source writes across 200 distinct partitions feeding
two eventual derived indexes (`totals` and partitioned `by_invoice` with
`maxEstimatorPartitions: 64`):

| Layout (2,000 records, 2 orderings) | Root keys | Node keys | Index key bytes | Insert time |
| --- | ---: | ---: | ---: | ---: |
| Unpacked, plain IDs (`compactIds: false`) | 2 | 4,000 | 490,006 | 701.1 ms |
| Unpacked, default `compactIds: true` | 2 | 4,000 | 345,934 | 533.3 ms |
| Packed (`packed: true`) + `compactIds: true` | 1 | 2,000 | 174,972 | 441.6 ms |

Derived coalescing & bounded memory: 1,000 source writes across 200 partitions
coalesced to 200 durable dirty markers; hydrated RAM estimator matched `10000`
before reconciliation; partitioned RAM estimator stayed strictly capped at `64 / 64`
tracked partitions (recording `936` dirty evictions cleanly); single-pass adaptive
reconciliation with fair shard discovery drained all 200 partitions in `8` controller
steps (`294.9 ms`).

Limits: FoundationDB tests were skipped (no local `fdbserver` binary installed on
this host). Native SurrealKV built and passed cleanly using `RUSTUP_TOOLCHAIN=1.95.0`
(default system Cargo `1.83.0` cannot compile `block-buffer 0.12.2` which requires
`edition2024` / Cargo >= `1.85`). Multi-host contention, million-record scale, and
deferred developer tools (incremental maintainer, constraint-aware faker, cloner,
neural-network scheduler) remain outside scope.

## Embedded SurrealKV and worker allocation

**2026-12-14**. The [adapter](api.md#embedded-surrealkv) uses SurrealKV 1.4.0
through Node-API. The Linux x64 checkout passed **797 tests** including **51
SurrealKV tests**, with zero skips, cancellations or failures. The baseline
passed 745. See [commands, source hashes and measurements](evidence/2026-12-14-surrealkv.json).

SQLite and SurrealKV now share the callback queue, guard checks, ordered
overlay and receipts. The three durable stores reuse the validated encoding of
a staged value when publishing it. SurrealKV holds its directory lock across
callbacks and commits with immediate durability. Independent checks interrupted
each of 43 staged writes and killed 40 child processes around commit. Reopened
data and receipts agreed in every case.

The review also reproduced a scheduling error. With one job per worker and
two worker slots, a busy tenant could hold up the next tenant despite a free
slot. Selected counts already exclude active roots. Only the unused portion
of a running worker's target now offsets new demand.

### Local index measurements

A single AVL partition grew in batches of 10,000. After each reopen, a batch
changed evenly spaced contributions and then restored them. All twelve measured
updates used zero scans. The checks verified size, sum and four ranks at each
batch size, then verified the restored root on disk.

| Entries | Height | Keys touched for one edit | Keys touched for 10,000 edits | Time for 10,000 edits |
| ---: | ---: | ---: | ---: | ---: |
| 100,000 | 18 | 17 | 33,821 | 2.17 s |
| 1,000,000 | 21 | 21 | 65,301 | 4.63 s |
| 10,000,000 | 24 | 24 | 92,001 | 8.91 s |

These are single observations of physical index work on a shared host.
They exclude source validation, reactive fan-out and permission checks.
Process termination tests do not establish power-loss resilience. FoundationDB
remains the verified service and backup target.

## Design review and failure recovery

**Verified locally on 2026-12-13 and 2026-12-14.** The installed package passed **745 tests**
with zero failures, cancellations or skips. The unmodified checkout passed
738 on the same setup. See the [test environment, hashes and additional
checks](evidence/2026-12-13-vision-audit.json). These checks use the
[design brief](../CONTEXT.md) and the later decisions on indexing and recovery.

### What the review found

- A tenant whose due count could not be read could monopolize the only
  worker. Queue counts and worker failures now use the same bounded retry
  delay. A healthy tenant ran on the next dispatch and the failed queue
  recovered at its deadline.
- An unproven provider absence could release a send for retry. A mismatched
  restore identity could also authorize dispatch. The worker now separates
  sending, lookup and restore reservation. The same proof check applies to
  both manual and automatic results. Insufficient evidence leaves the job
  unknown. A subsequent verified lookup can release a retry.
- The storage comparison could lose edits to bytes outside a typed view
  inside an error's non-enumerable cause. All three adapters now preserve
  this change. The stored format is unchanged.

A repeat run on `4237f29` caught a race in the SQLite crash test. Node could
exit with code 13 before the parent sent `SIGKILL`. The child fixtures now
keep their parent connection open while waiting. With the parent deliberately
delayed by 50 ms, all 20 pre-commit and 20 post-commit trials ended by
`SIGKILL` and recovered the expected counter and receipt. This follow-up
changed only tests and evidence.

### Coverage by design requirement

Each row gives representative tests in `test/`. The extra finite cases
were checked separately and do not increase the package test count.

| Requirement | Evidence and limits |
| --- | --- |
| One write updates all dependent facts | `settlement-bulk`, `mutate`, `check-reactive`. A SQLite batch survived interruption at each of 43 writes and just before commit. Reopening after each rollback gave the original inventory. The successful retry produced the expected value of −45. |
| Independent orderings and exact summaries | `dimensions`, `composite-order`, `monoids`, `bulk-join`, `compact-indexes`. These exercise stable slots, signed prefixes, ties, rotations, whole-root reads, bounded folds and concurrent partition reads within one commit. |
| Changes propagate only where needed | `routes`, `settlement-bulk`, `reference-path`. Across three input layouts, 75 acyclic graphs agreed with a separate evaluator and 1,461 cyclic graphs rolled back. Topology changes still require graph checks even when values agree. |
| References and index changes preserve integrity | `backfill`, `dimensions`, `lifecycle`. After adding one ordering, 32 legal deletion batches kept exact totals and 76 invalid ones rolled back. Both reference layouts preserved the existing root through the addition. Some changes to existing orders still require maintenance replay. |
| Exact permissions and disclosure | `authority-store`, `authorized-mutate`, `structural-authority`, `identity-proofs`. A separate reachability model agreed on 100 valid edits. All 1,948 cyclic edits failed atomically. Transfers, references, redaction, published summaries and session revocation have dedicated tests. |
| Sparse owner reads and ordered pages | `authorized-read`, `compact-indexes`, `lifecycle`, `distinct`. Plain filtering and sorting agreed on 4,107 queries, 500 pages and 48 intersections. Pruning depends on the ordering. Hidden owners and ties were included. |
| Scheduling without a blocking directory rebuild | `root-scheduler`, `tenant-host`. Tests cover partial startup, early execution, missed hints, slow tenants, priority, capacity, inactive runtime eviction and repairs. Counts are exact for the selected ordered queues. |
| Transactional limits and external effects | `standard-model`, `effects`, `effects-recovery`, `restored-effects`, `webhooks`. Tests use local providers for quota rollback, lost replies, lease ownership, restore fencing, signed intake, duplicates and event order. Operators still supply shared-account mappings. |
| Persistence and service lifecycle | `kv-conformance`, `foundationdb-service`, `objects`, `operations-runtime-crash`, `backup-restore`, `full-restore-audit`. These exercise real local adapters, conflicts, original receipts, staged objects, process failure, signed backup and recovery. |

The checks establish these cases on Node 24.22.1, local SQLite and isolated
FoundationDB 7.3.81. Live provider behavior, multi-host failover and
million-tenant capacity remain unverified. Per-path AVL bounds do not imply
a bound on a complete cascade. The review keeps the existing adapter limits,
maintenance strategy, quota history and process-local cursors. It adds no
collective range fold, extra reverse index, graph compression or contention
policy.

## Compact indexes and exact owner discovery

**Verified locally on 2026-12-13.** All 738 tests passed with zero failures,
skips or cancellations. Node 24.22.1 ran the installed package, SQLite and
an isolated FoundationDB 7.3.81 server. See the
[commands, measurements, source hashes and limitations](evidence/2026-12-13-compact-indexes.json).
Start with a fresh format 6 namespace. Both durable adapters reject older
formats. Earlier checkpoints describe the formats tested at the time.

### Comparison with `a5f2f94`

A FoundationDB transaction updated one entry in each of 24 populated
partitions, with two membership slots per entry. Both versions made 290
native reads and 192 native writes per update. A separate audit verified 384
source records and 768 occurrences. We ran two fresh processes per version,
each with three warmup transactions and 20 measured transactions.

| FoundationDB measurement | Previous | Format 6 |
| --- | ---: | ---: |
| Median time per transaction | 45.987 ms | 24.569 ms |
| Median bytes read | 175,004 | 86,564 |
| Median bytes written | 112,328 | 56,600 |
| Native reads for 24 whole-partition summaries | 48 | 24 |

The [SQLite workload](../test/benchmarks/reactive.mjs) updated an input
feeding 1,000 rows and 32 range readers through one multiplier. Both
versions ran 1,033 calculations and committed 2,075 changes in the full
cascade. The independent checker verified 2,067 sources after each step.

| SQLite measurement | Previous | Format 6 |
| --- | ---: | ---: |
| Initial encoded payload | 6,627,316 bytes | 5,042,722 bytes |
| Full cascade encoded payload | 1,187,762 bytes | 718,892 bytes |
| Full cascade time, one run | 719 ms | 657 ms |

These local timings include all changes together. SQLite payload counts sum
the UTF-8 keys and encoded values. FoundationDB byte counts include physical
key prefixes. Neither measurement includes replication or disk overhead.

### Exactness and failure checks

- A 17-partition mutation reached eight overlapping root reads. A failure in
  the first batch drained outstanding reads, stopped later batches and
  left the entire store unchanged. The next mutation and audit succeeded.
- Both durable adapters found three readable streams among 128 descendants
  after scanning eight reachability entries and four root headers. Exact
  owner checks excluded a hidden root. A separate checked page resumed
  across a switch in the cheaper discovery direction. A change to a
  parent link can invalidate other authorized cursors in that tenant.
- Compact key and value tests covered embedded NUL, Unicode, full digests,
  cycles, aliases and stable bytes across serializer warmup. Whole-tree
  validation uses one header read. Independent audits still reconstruct
  the expected tree from records.

## Change-driven bulk settlement

**Verified locally on 2026-12-13.** All 731 tests passed on Node 24.22.1
with zero failures, cancellations or skips. The installed package ran with
SQLite and an isolated FoundationDB 7.3.81 server. See the
[commands, measurements and source identities](evidence/2026-12-13-reactive-batches.json)
and [calculation API](api.md#js-p3b2-transactional-settlement).

- A producer whose value stayed at zero stopped before loading any of
  80 direct dependents. A field change and a header change reached
  different readers. Switching to a different input with the same value
  installed the new subscription without evaluating either calculation.
- A seeded workload changed the graph 35 times. Full replay independently
  reconstructed the levels, edge counts, outputs, subscriptions and indexes
  after each transaction. Tests also covered unequal path lengths, cycles
  through absent outputs, reserved identities, moves and offsetting sums.
- Both durable adapters reopened a three-level graph, skipped unchanged
  descendants, rolled back an injected publication failure and committed
  the next attempt with all 18 calculated outputs in three batches.
  Interleaved scans, replacements and deletions matched a byte-sorted
  reference with Unicode keys and open, closed and limited ranges.
- An interval search over tied, duplicated and widely separated points
  read each visited node once. Overlapping forward ranges shared their node
  and owner probes. An unrelated change to an ancestor skipped reverse
  reference discovery entirely.

### Local SQLite comparison with `90cd846`

The [benchmark](../test/benchmarks/reactive.mjs) changed one input feeding
a multiplier, 1,000 records in a shared index and 32 readers of overlapping
ranges. With the multiplier at zero, the result was unchanged. After
enabling it, a second input change reached all 1,033 calculations. A
separate full audit checked 2,067 sources, five trees and 1,036 occurrences
after every step. Both versions produced the expected totals.

| Measurement | Previous | Change-driven |
| --- | ---: | ---: |
| Initial transaction | 25,031 ms | 1,895 ms |
| Unchanged multiplier result | 5,305 ms | 5 ms |
| Calculations run for the unchanged result | 1,033 | 1 |
| Full cascade | 5,193 ms | 675 ms |
| Staged writes in the full cascade | 24,136 | 2,075 |
| Staged writes to the shared root | 1,999 | 1 |
| Final committed changes in the full cascade | 2,075 | 2,075 |
| Interval nodes visited for 1,000 points and 32 readers | 32,000 | 32 |

Times are one run per version, including the commit hook and excluding
the audit. Both versions already committed once. The reduction comes from
avoiding recalculation, repeated tree edits and unrelated staged key scans.
The full cascade encoded 1,187,762 logical key and value bytes on the
new version. The initial transaction encoded 6,627,316 bytes, up from
6,587,003 bytes with the earlier producer metadata. These figures exclude
native storage overhead and conflict ranges.

The new private producer format requires a fresh namespace for calculation
catalogs. Broad changes to dependency structure can still reach many
calculations. Every genuinely changed materialized value still requires
work. Transaction limits, the maintenance policy and external provider
behavior are unchanged. This workload does not measure distributed
contention, live provider traffic or production throughput.

## Selective index backfills and lightweight queue registrations

**Verified locally on 2026-12-13.** The installed package passed 713 tests
on Node 24.22.1 with SQLite and isolated FoundationDB 7.3.81. Zero failures,
skips or cancellations. See the [commands, measurements and source hashes](evidence/2026-12-13-selective-indexes.json).

- A new independent model with its own index installed with a zero source
  budget. Adding an ordering to existing records scanned source pages and
  validated the new index before publication. Other tenants could commit
  while the affected tenant was paused.
- On both durable stores, a simulated outage interrupted a build after 12
  of 43 records and prevented cleanup. Recovery resumed at the next page
  of six. Both catalogs refused requests during maintenance. The original
  data and index keys received no writes. Further checks covered cancellation,
  a stale builder, corrupted candidate data, reference paths across pages
  and ordinary edits after activation.
- Replacing an existing index or validating historical rolling windows
  still needs one bounded transaction. Changes to existing indexes in a
  catalog with calculations conservatively use full replay. See the
  [deployment procedure](api.md#adding-a-model-or-operation).
- The shared host reopens handlers at dispatch and checks the restore fence.
  A second directory walk reused the known routes. Owner, tenant and mapped
  provider limits were tested together, including rollback on rejection.
- Authorized distinct queries combine readable owners within each partition
  before intersecting across partitions. Tests cover revocation, hidden
  ordering values, read limits and authenticated HTTP. These queries use
  leading fields from a single compatible index.

### Local SQLite comparison with `b7612c2`

One run of [the same workload](../test/benchmarks/extension.mjs) per revision
added a sixth ordering to 4,096 records. Both independent final audits checked
six trees and 24,576 entries. Timing includes activation and automatic
retirement, and excludes the audit. Writes count logical sets and deletes.

| Measurement | Previous | Selective |
| --- | ---: | ---: |
| Time to complete | 6,547 ms | 1,827 ms |
| Writes to existing index nodes | 20,480 | 0 |
| Total writes | 53,263 | 16,204 |
| Largest write count in one transaction | 28,681 | 778 |
| Write transactions | 2 | 35 |

A separate run populated queues for 256 tenants with an idle cache limit
of eight. Both hosts initially configured all 256 and dispatched four jobs.
After discovery, the previous host retained 256 full runtimes and the new
one retained eight. This measures cached objects only. Heap usage,
million-tenant operation, production failover and live providers remain
unverified by these experiments.

## Incremental scheduling and checked index backfill

**Verified locally on 2026-12-13.** The installed package run passed 700
tests on Node 24.22.1 with zero failures, skips or cancellations, including
SQLite and isolated FoundationDB 7.3.81. See the
[commands, source identities and measurements](evidence/2026-12-13-streaming-runtime.json).

- The shared HTTP host accepted a login, committed work and completed it
  while the initial directory page was held back. A second test suspended
  one tenant's first root scan while a healthy tenant published and drained.
  Delayed headers, aborted scans, missed signals, unavailable tenants and
  changes during removal have separate checks. A timer test exercises
  automatic pacing, joining a running pass and cancellation.
- Dispatch compares priorities across the eligible prefix. An independent
  sort checked a 97-group fixture with future jobs and extreme ranks.
  A two-group choice saw two due jobs despite 103 queued items across
  ready groups. No estimate of global due work enters the worker target.
- Two tenants sharing one account raced a one-start limit on each durable
  adapter. Tests cover independent accounts, policy disagreement, replay
  and the exact window boundary. An operator must map every participating
  credential to the shared account. No external provider was contacted.
- Existing sources acquired a second ordering, a new aggregate and a new
  contributor through checked rebuild on both stores. Failed activation
  preserved previous state. An invalid historical rolling limit failed
  independently. This full tenant rebuild must fit one transaction.
- Checked paging remains the default. Live paging survived edits and
  rejected changed permissions and replacement HTTP sessions. Distinct
  leading tuples and intersections matched independent sets for one to
  three partitions. A long duplicate run with over 2,000 occurrences
  required fewer than 65 header and node reads to obtain three values.

### Time to first published batch

The same [scheduler benchmark](../test/benchmarks/scheduler.mjs) measured
one synthetic directory of 100,000 populated groups on each revision. It
observes when an ordinary summary first returns data, then waits for full
coverage. Each process ran the 1,000 and 10,000 cases first.

| Measurement | `ef7aef7` | Incremental |
| --- | ---: | ---: |
| First visible groups | 100,000 | 256 |
| Time to first nonempty summary | 5,985 ms | 11.54 ms |
| Time to finish the cold walk | 5,985 ms | 7,773 ms |
| Manual repair after one missed signal | 1,193 ms | 953 ms |
| Peak process RSS including fixtures | 969 MiB | 710 MiB |
| Logical header reads across startup, one hint and repair | 200,001 | 200,001 |

The first batch was usable much earlier. Completing the cold walk took
about 30% longer in this run. The memory figure includes Node, the test
directory, registrations and their listeners. Results exclude provider
traffic, real tenant initialization, disk and network latency. Each walk
still visits every tenant. The interval is a pacing target. No million-tenant
throughput, hard deadline or production latency follows from these timings.

## Additive installation, bounded pagination and sparse queue discovery

**Verified locally on 2026-12-13.** All 680 tests passed on Node 24.22.1
with zero skips, failures or cancellations. The run includes a checked
installed package, SQLite and an isolated FoundationDB 7.3.81 server.
See the [measurements, commands and source hashes](evidence/2026-12-13-sparse-indexes.json).

### What changed for an application developer

- Start with a fresh format 5 store. [Install independent models and
  operations](api.md#adding-a-model-or-operation) without reindexing existing
  records. A two-page, 800-model catalog grew on both durable stores.
  Installation rejected a missing page, changed schemas and a new contributor
  to an existing tree. An old native writer paused before commit lost its
  transaction to a concurrent installation. Prior generation keys, sessions,
  permissions and queued work survived a compatible extension.
- Use an explicit signature or ask for an order and filters. A repeated
  two-axis fixture verifies ranges, ties, hidden owners and later-axis
  filters against plain source facts. A full scan of the selected tree is
  still possible if ordered prefixes do not exclude any branches.
- Each page checks participating root revisions. The reader can skip
  unrelated tenants and partitions. A payload change within a partition
  can force a restart even if the changed row lies outside the requested
  range. Recreating an emptied partition cannot revive an old token.
  Full audits still check stored header totals against source facts.
- The shared host visited 130 directory rows, scanned a root prefix for
  each tenant, read one populated header and configured one tenant.
  A second writer's missed enrollment was discovered on the next pass.
  This still costs at least one visit per tenant. Opened runtimes remain
  cached. Indexes with unrelated integer minima can add candidate rows.
- The scheduler counted four due tasks out of 256 in two ordered queues
  without hydrating tasks. It samples at most one dispatch window.
  Unsampled groups contribute estimates. Providers, capacity policy and
  live service acceptance remain application responsibilities.
- Graph propagation now lives in [one module](../src/reachability.mjs).
  Direct principal edits use the record engine. A separate full graph
  reconstruction checks the resulting support counts.

### Comparison with `7649997`

The [page benchmark](../test/benchmarks/pages.mjs) checks both positions
against independently calculated ranks, source IDs, slots and order tuples.
Each page returns 99 entries near the end of 200,000 occurrences from
100,000 records. The memory adapter's scan enumerates every key.

| Measurement | Previous | Format 5 |
| --- | ---: | ---: |
| Keys enumerated by scans on the continuation | 400,003 | 0 |
| Tree nodes read for the continuation | 132 | 133 |
| Tree read batches for the continuation | 21 | 28 |
| Staged writes for 512 inserts into one populated partition | 1,930 | 1,931 |
| Staged writes for 128 changes across three partitions | 512 | 515 |
| Synthetic root reads across startup, signal and repair at 100,000 groups | 400,002 | 200,001 |
| Peak process RSS including synthetic groups | 1,099 MiB | 961 MiB |

Extra root writes keep revisions and summaries current. In 20 forced
overlaps per case on FoundationDB, both versions observed zero conflicts
on independent partitions and 20 on a shared partition. Shared-root
attempted write bytes rose from 284,402 to 313,920. These are local
observations. They do not establish production latency, memory per
tenant, provider reliability or multi-host recovery. Physical AVL nodes
remain separate from source records. This comparison did not benchmark
an intrusive alternative.

## Shared model rules, tenant hosting and adapter boundaries

**Verified locally on 2026-12-13.** All 672 tests passed with no skips,
failures or cancellations on Node 24.22.1. This run used an isolated
FoundationDB 7.3.81 server, SQLite and the checked installed package.
See the [evidence and commands](evidence/2026-12-13-shared-models.json).

### What a developer now owns

Start with [the report app](../examples/reports.mjs) and the
[host example](api.md#one-host-for-many-tenants). Define the schema,
grants, state transitions, charge window and queue. Supply a small function
to calculate the result. The engine applies the local result and queue
change in one commit. The [durable tests](../test/helpers/durable-engine.mjs)
exercise this workflow on both stores with real HTTP requests.

| Design question | Verified behavior | Limit |
| --- | --- | --- |
| How does a tenant appear? | One transaction creates the directory entry, principals, credentials and seed data. A listener serves multiple tenants. On SQLite two hosts recovered a missed announcement. Discovery read 130 directory rows in pages of 128 and 2 and probed 130 queue roots. | Operator enrollment only. The host caches opened tenants and registered partitions. Full reconciliation visits even the empty subscriptions. |
| What is ordinary data? | Principal records, parent references and tenant entries use the source engine inside private key spaces. The graph checker also verifies ordinary relationships. An owner lookup with a one-key limit protects removal after transfer and rebuild. | Reachability counts, active administrators, session envelopes and password lockouts retain dedicated checks. |
| How does a developer add a rule? | The model controls HTTP exposure and state changes. The same time-window sum limits credential starts, per-owner starts and report submissions. Tests cover weighted payments, equal times, backdating, exact large values, rollback and audit after tampering. | Charges are positive, append-only and use server-controlled policy. A rolling sum does not model password lockouts that reset on success. |
| How do jobs run? | Local jobs, webhooks and durable effects use conditional memberships. Terminal rows leave the queue. Custom integer ranks break wake-time ties. Independent runtime indexes provide additional ordering and aggregates. | External calls retain lease, proof, recovery and idempotency logic. Host capacity and ranking are explicit policies. |
| What can a provider replace? | HMAC or custom signature verification precedes parsing. An Ed25519 test covers tenant binding and duplicate delivery without sequences. Both local files and an in-memory byte adapter recovered promotion after lost acknowledgments. | No live payment, messaging or remote object provider was exercised. Backup and restore remain verified for the dedicated local-file runtime. |

### Costs and reproducibility

The engine gained 1,251 net source lines relative to `c9896aa`, including
formatting. The goal is to reduce application-specific implementation and
duplicate enforcement. Format 4 requires a fresh namespace. Catalog identity
still fails closed on changed declarations. There is no migration path.

| Same in-memory workload on both revisions | Previous | Current |
| --- | ---: | ---: |
| Add 512 records to 512, logical keys read | 1,537 | 1,537 |
| Add 512 records to 512, staged keys | 1,418 | 1,930 |
| Edit 128 records with one shared parent, logical keys read | 781 | 781 |
| Edit 128 records with one shared parent, staged keys | 512 | 512 |

Each insertion adds one owner marker. Neither workload issued a scan.
The two runs produced identical counts, sums, heights and minimum prefixes
where applicable. Reads count individual gets and keys in batched calls.

In 20 pairs of overlapping FoundationDB writes, independent roots produced
zero conflicts. A shared root produced 20 conflicts and 20 explicit retries.
The separate scheduler benchmark used synthetic root snapshots. With
100,000 groups, cold refresh took 6.80 seconds, repair took 1.79 seconds
and refreshing one signaled root took 2.82 ms. These single local timings
exclude remote I/O and the cost of opening real tenant runtimes.

Run `node test/helpers/verified-environment.mjs` with the two FoundationDB
binary variables in [deployment](deployment.md). The evidence includes
the source, lock and catalog digests and exact Git trees for comparison.
The earlier entries below describe their respective revisions.

## Indexed permissions, bulk edits and shared scheduling

**Verified locally on 2026-12-12.** All 659 tests passed on Node 24.22.1,
an isolated FoundationDB 7.3.81 server, SQLite and the installed package.
There were zero failures, cancellations or skips. The [evidence](evidence/2026-12-12-indexed-authority.json)
contains identities, commands, counters and timings. The [design brief](../CONTEXT.md)
describes the target. Earlier entries describe earlier revisions.

| Design question | What changed | Boundary |
| --- | --- | --- |
| Can one declaration drive every index? | Model-owned dimensions and orderings are the public input. Aliases, validators and folds can differ by order. | Format 3 requires a fresh namespace. Compiled contracts remain internal. Each occurrence has an external node. |
| Can a write change many entries efficiently? | A batch splits around existing pivots, joins edited branches and stages each changed key once per partition edit. | A reactive transaction can revisit a partition. Work also depends on the number of references, subscribers and outputs. |
| Can permissions change without loading the whole graph? | Principal and link edits maintain ancestor lookups. Tests compare 26 rounds of rewiring with independent traversal, including paths that survive removing a link. | Point checks use direct parents and pair lookups. Lists still enumerate accessible owners. Dense graphs may need quadratic storage. Principal edits remain privileged. |
| Who may see a result? | Reading a target allows reference and use. Self or descendant ownership is needed for writes. Direct opted-in tenant totals inherit resource access. | Member and anchor totals retain explicit proofs. A request-bound credential proof, quota and expiry still apply. Secret keys stay private. |
| How is an index chosen? | Ordered authorized queries can compare actual group sizes and select a compatible index automatically. | Direct equalities and matching order only. Continued pages use explicit indexes and a bounded source inventory. |
| Can a new job use existing workers? | Operation schemas and trusted providers share durable intent, admission, leases and recovery. The tests deliver a synthetic report in addition to email and SMS. | Each live provider needs its own implementation and evidence. |
| Can several tenants share capacity? | Host discovery, live registration, projected runtime indexes and a range-based capacity decision run over durable queue summaries. Two FoundationDB runtimes share one scheduler in a test. | The host supplies the directory, descriptors and listeners. Dispatch orders by due time and priority. Default restart skips a full inventory. Pass `audit:true` for one before ingress. |

### Measured work

The same memory workloads ran against `1df1808` and this implementation.
Every key in a multi-key read counts. Each comparison checked the final
sources and summaries independently. Neither run scanned during the measured
mutation.

| Workload | Key reads before | Key reads now | Staged writes before | Staged writes now | Distinct changed keys in both |
| --- | ---: | ---: | ---: | ---: | ---: |
| Add 512 entries to 512, tied keys and signed running balances | 10,829 | 1,537 | 6,572 | 1,418 | 1,418 |
| Change 128 rows with a shared parent and three orderings | 8,149 | 781 | 2,459 | 512 | 512 |

The reduction is in repeated work. The first workload made 18 batch calls
instead of five. Staging counts do not measure disk writes or network latency.
Each original and final authorization pass also deduplicates shared targets.
A separate test checks that the final pass over 130 rows and 260 links to one
parent reads 131 distinct keys in batches of 128 and three.

For the physical SQLite test, one index grew in batches of 10,000 nodes.
Each timed transaction changed the contributions of evenly spaced entries,
then a separate check verified the root count, total and four selected ranks.
The benchmark reversed the changes before the next sample.

| Stored nodes | Height | 1 edit | 100 edits | 1,000 edits | 10,000 edits |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 | 18 | 2.79 ms | 89.97 ms | 665.63 ms | 2.82 s |
| 1,000,000 | 21 | 3.01 ms | 132.80 ms | 984.53 ms | 6.34 s |
| 10,000,000 | 24 | 20.93 ms | 223.13 ms | 1.57 s | 10.32 s |

At ten million nodes the files occupied 6.93 GB. One edit used 47 SQL reads
and staged 24 keys. Ten thousand edits used 176,001 SQL reads and staged
92,001 keys. There were no scans. These single local samples include commit
and inspection. They exclude business sources, permissions and reactive work.

The native conflict experiment forced 20 concurrent pairs to overlap.
Separate roots completed 40 writes in 40 attempts. A shared root took 60
attempts with 20 explicit retries. The scheduler experiment injected synthetic
tenant roots into the real directory and memory indexes. With 100,000 groups,
the two runs took 6.42 and 6.74 seconds to initialize, 2.75 and 2.82 ms to
refresh one signaled group and about 1.68 seconds for full reconciliation
after a lost signal. These results exclude real network and provider latency.

### Reproduce

Use the [native setup](deployment.md) and set `KV_BASE_FDB_SERVER` and
`KV_BASE_FDB_CLI` to the absolute paths for 7.3.81. Put the native library
on the loader path. The large SQLite run needs several GB of free disk.
The benchmark scripts run separately from the test suite.

```sh
npm ci
node test/helpers/verified-environment.mjs
node test/benchmarks/updates.mjs
node test/benchmarks/contention.mjs
node --max-old-space-size=10000 test/benchmarks/scheduler.mjs
KV_BASE_BENCH_SIZE=10000000 node --max-old-space-size=6400 test/benchmarks/avl.mjs
```

To reproduce the earlier implementation with the same input, extract only
its engine from Git and use this checkout's installed dependencies.

```sh
baseline=$(mktemp -d)
git archive 1df1808 src | tar -x -C "$baseline"
ln -s "$PWD/node_modules" "$baseline/node_modules"
KV_BASE_BENCH_MODULE="$baseline/src/index.mjs" node test/benchmarks/updates.mjs
```

## Previous format and design review

**Accepted 2026-12-12.** The [verified changes](evidence/2026-12-12-current-format.json)
based on `de4f305` passed all 640 tests on Node 24.22.1 with a local
FoundationDB 7.3.81 cluster, SQLite and a packed installation. No tests were
skipped or cancelled. The [handoff](../CONTEXT.md) summarizes current decisions.
Earlier results below describe the code that was tested at each checkpoint.

- Use one effect queue layout, one tagged value and receipt format, and
  structural owner queries. A first source mutation initializes the generation
  marker even when composed inside an adapter transaction. Unsupported data
  and missing generation metadata fail closed.
- The catalog compiles owner slots and path selectors. Independent reads at
  the same depth share a batch. Unchanged relations stay guarded without
  writes. Claim swaps and joint repairs remain atomic.
- The first schedule builds both views bottom-up. Active handlers reserve
  worker slots while other groups can use remaining capacity. Tests cover
  blocked providers, shutdown, an offline tenant and recovery.
- In memory, inserting 512 more records into a 512-record partition used
  10,315 individual gets compared with 26,489 before, with five batch reads
  each. Editing 128 records sharing a parent reduced staged writes from
  2,971 to 2,459. Both comparisons preserved independently checked results.
  Disk speed, production capacity and live delivery remain unmeasured.

The R1–R5, D1, D1F, D2a, D2b, D3, D4, D5 and post-D5 gates are accepted.
FoundationDB is the primary adapter. One writable Node service can execute
disjoint transactions concurrently. SQLite is an optional serialized adapter.

## Grouped indexes and runtime scheduling

**Accepted 2026-12-12.** The [verified worktree](evidence/2026-12-12-grouped-indexes.json)
based on `7159372` passed 632 tests with zero failures, cancellations or skips on
Node 24.22.1, local FoundationDB 7.3.81 and the extracted locked release.
Twenty-six added tests cover the following changes.

- Multiple orderings expand into existing structural signatures. A complete
  scalar dimension can supply reverse discovery, path maintenance and
  deletion protection. A bulk load into an empty tree builds it bottom-up.
- Immediate parent groups remain readable with the right grants. Writes
  require self or descendant ownership. Independent owner heads can start
  concurrently. Authorized reads omit write-only data. Member and tenant
  publications require explicit declarations.
- Durable operation queues feed global and per-resource in-memory AVL views.
  Commit notifications, missed signals, stale and expired leases, reconciliation
  races, fairness, quota admission and failing tenants have independent tests.
- A signed HTTP event commits before acknowledgment. Duplicate, conflicting,
  stale and invalid events, restart and automatic dispatch through a running
  FoundationDB service are exercised with synthetic providers.

Live delivery, alternate signature formats,
replication, power loss, large-scale measurements and cross-catalog migration
remain outside these results.

## Baseline

| Historical gate | Verified capability to carry forward |
| --- | --- |
| JS-P1–P2 | One Ajv-prepared catalog, serialized memory transactions, guarded absent/empty reads, lawful ordered summaries, AVL sizes/ranks, stable source/slot identities, atomic memberships, typed references and final uniqueness checks. |
| JS-P3 | Old/new interval routing, zero-output producer discovery, cycle rejection and incremental settlement compared with a separate full-snapshot computation. |
| JS-P4a | Budgeted batched rank/key windows and complete occurrence cuts within one snapshot. |
| JS-P4b.1 | Private-by-default fixture policy, owner-DAG scope and action grants. Migration verification at `f67e6d5` recorded 171 passing tests. |
| JS-P4b.2 | Source hydration, same-snapshot owner-stream merge, incoming reads and atomic authorized mutations. Verification at `8f337cd` recorded 206 passing tests. |

The earlier counts describe their original test runs. See the
[migration evidence](evidence/2026-11-14-migration.json),
[JS-P4b.2 evidence](evidence/2026-11-14-js-p4b2.json) and
[checkpoint history at 8f337cd](https://github.com/DivyeshVora79909/kv-base/blob/8f337cdfe0ef0c33c0aac175b84eb22e4932fdf9/docs/checkpoints.md).

## R1 — Structural declarations

**Accepted 2026-11-18.** Fresh R1 verification: 213 tests passed on Node 26.12.0, including seven independent structural witnesses. See [R1 evidence](evidence/2026-11-18-r1.json). Composite declaration execution continues at R2.

`prepareCatalog` already compiles model schemas and checks
membership arity, domains, input bindings and unique slots. Replace public view
names with a declaration owned by the model. Its signature is
`[declaringModel, partitionFields[], orderFields[]]`. Preserve element order and
the boundary between arrays in lookup, equality and catalog identity. The model
owns role types, ordered summaries and validators. Contributors bind their local
fields or headers to those roles. R3 extends these bindings to explicit reference
paths. Keep one prepared catalog and the existing Ajv validator.

**Exit.** Two different contributing models bind different field names to the
same signature. Moving a role from the partition array to the order array selects
a different declaration. Reject incompatible types, arity and conflicting
definitions at preparation. The declaring model identifies a schema. An optional
anchor identifies a record. Each populated partition has its own rotating AVL head.
An unanchored declaration can partition by ordinary typed fields such as country
and year. Verify lookup without a record ID in that tuple. Only a declared opening
contribution enters the fold. Check two owner partitions
and repeated participation by distinct stable slots against independently enumerated
occurrences, including the number and scope of any opening contributions.

## R2 — Composite ordering throughout the engine

**Accepted 2026-11-18.** Fresh R2 verification: 221 tests passed on Node 26.12.0, including eight independent composite-order witnesses. See [R2 evidence](evidence/2026-11-18-r2.json).

Existing AVL comparisons, bounds, range routing and owner-stream
merge use a scalar order followed by source ID and slot. Carry the typed
lexicographic order tuple followed by those same tie-breakers through projection,
CRUD, rank/select, folds, batched reads, merge heads, subscription intervals and
potential outputs. Define inclusive/exclusive bounds both for a whole equal-tuple
group and for one complete occurrence. Version the representation and reject opening
incompatible state unless an explicit validated rebuild is available.

**Exit.** Hold the first component constant and edit only the second. Prove the
row moved, both old and new intervals reached the right subscribers, and no-op
projections caused no occurrence writes. Compare ties, ranks, folded values,
bounded pages, potential matches and settled outputs with independent sorting,
direct interval matching and full recomputation from source facts. Preserve exact
domains and noncommutative fold order.

## R3 — Reference-path participation

**Accepted 2026-11-19.** Fresh R3 verification: 231 tests passed on Node 26.12.0, including ten independent reference-path witnesses. See [R3 evidence](evidence/2026-11-19-r3.json). Finite paths target authored scalar topology; managed contributors are supported.

Current membership projection reads the contributing record's fields
and headers. Compile finite, explicitly declared scalar reference paths, including
each hop's allowed target type and policy for missing values. Use existing typed
forward/reverse references and the old and staged final graph to find affected
contributors when an intermediate edge or terminal field changes. Reconcile their
old and final projections, summaries, routes and derived outputs within the same
transaction.

**Exit.** Move an issue from invoice A to invoice B while leaving its tax records
untouched. Check removal and insertion in both business indexes and the corresponding
owner partitions, including empty results and downstream calculations. Compare with
a full source traversal and recomputation. A failing final validator must restore
sources, reverse edges, occurrences, aggregates and outputs together.

## R4 — Owner-constrained queries and mutations

**Accepted 2026-11-19.** Fresh R4 verification: 245 tests passed on Node 26.12.0, including fourteen independent structural-authority witnesses and the joint R3/R4 snapshot. See [R4 evidence](evidence/2026-11-19-r4.json).

Keep the existing tenant, action and owner-DAG checks,
hydration, same-snapshot merge and both-owner/final-authority mutation checks. Bind
accessible owners to a structural partition role backed by the **contributing
record's trusted owner header**. A related record's owner has a different meaning.
Plan ordinary compatible partitions and merge cached stream heads by the R2 order.
Direct, indexed and reverse-reference results use the same record policy. The
traversal path grants no permission and requires no extra read grant on an
intermediate record. Keep internal integrity checks over complete business state.
Selected full-anchor summaries use explicit publication declarations.

**Exit.** One invoice has a visible +100 entry and a hidden −80 entry. A reader
authorized for the declared full balance sees 20 and only their permitted rows.
Keep hidden IDs, bodies, ranks and undeclared counts private. Transfer a row
between owners with checks on both. Revoke group access and verify visibility
changes without rewriting source rows. Compare results to an independently
filtered, ordered source inventory. Exercise tenant boundaries, repeated
memberships, equal keys and discovery, candidate, refill, node and byte budgets.

R3 and R4 can proceed independently once R1 and R2 establish the representation.
Their joint witness moves an ancestor and transfers a contributor between owners
in the presence of tied order keys. Check the committed inventory, public rows
and summary in one snapshot.

## R5 — Continuations, generation lifecycle and developer tools

**Accepted 2026-11-19.** Fresh R5 verification: 272 tests passed on Node 26.12.0, including 27 independent lifecycle/workload witnesses. Seed20261119 exercised 64 contributors/three skewed partitions through 80 steps: 65 accepted, 15 intentional rejections/rollbacks. Source checking and generation rebuild both passed. See [R5 evidence](evidence/2026-11-19-r5.json). Cursors are process-local; generations use the same prepared catalog and preserve shared sources.

Raw windows and fixture reads already share a transaction snapshot.
Cross-request continuation requires fencing on the exact structural query, total
position, catalog/generation, authority and relevant data state. Test payload-only
edits, owner transfers and revocation. An unrelated edit must allow progress without
a global mutation counter.

**Exit.** Exercise resume/rejection across requests. With writers paused, build a
candidate generation from source facts, independently check its memberships, routes
and derived state, then activate atomically. A failed rebuild leaves the active
generation usable. Fence old cursors and retire the old generation after in-flight
reads finish. Expose inspection, adaptive population and workload functions through
ordinary Node imports, using the same prepared catalog and actual transaction
outcomes. Run reproducible seeded workloads with skew, ties, rejection and rollback.
Report runtime, dataset, budgets, visits, reads/writes, bytes and latency. Account for
memory scans and stream setup separately from AVL path length.

## Verification and subsequent gates

## D1 — Durable adapter and original receipts

**Accepted 2026-11-19.** 287 tests passed on Node 26.12.0, including 15 new
adapter/engine witnesses. Real child-process writer conflicts and SIGKILL before
and after SQL commit protect source/receipt atomicity. Reopened structural paths,
reactive recomputation, generation activation rollback and active-generation replay
checking passed. See [D1 evidence](evidence/2026-11-19-d1.json).
This accepts the optional SQLite adapter; it does not select SQLite as the durable
primary or satisfy the FoundationDB concurrent-service gate below.

Use the same engine over an embedded persistent adapter with explicit serialized
transactions, protected present/absent/range reads, exact detached values and
atomic publication. Select Node's built-in SQLite binding only after fresh adapter
conformance; WAL and FULL synchronization are configuration, not crash evidence.
Busy/conflicting writers reject definitively before callback execution. Preserve
the original operation ID, request digest and result in the same commit as data;
unknown acknowledgement recovers that receipt without inventing a new operation.

**Exit.** Reopen and independently check structural/path/reactive inventories and
generation state. Independent adapter witnesses cover rollback, no-op, Unicode/NUL
keys, exact values, absent/empty guards, multiple handles/processes, writer conflict,
process death before publication and after committed-but-unacknowledged receipt.
Mismatch/replay protection returns the original result once. No distributed or
optimistic-concurrency claim follows from serialized SQLite locking.

## D1F — FoundationDB and one concurrent writable service

**Accepted 2026-11-19.** 343 tests passed, zero failed/skipped, on Node26.12.0
after `npm ci`. FoundationDB binding2.0.1/API720 with native client/server7.3.81
passed30 adapter/engine tests and13 single-service tests. Disjoint source mutations
overlap and both commit; all ten shared conflict schedules reject stale publication;
lost committed HTTP response recovers its original receipt once across service
SIGKILL/reopen. See [D1F evidence](evidence/2026-11-19-d1f.json).

Reused cases: exact detached values/batches, Unicode/NUL ordering, paged overlays,
callback/hook rollback, no-op guards and original receipts; predecessor schedules
for present/absent batches, absence claims, empty-range insertions, range deletions,
limited pages, no-op dependencies, references and revocation. Added fresh Node
single-service concurrency/response-loss witnesses, zero-limit protection, native
physical limits, binary namespace/format isolation and close/callback lifetime.

FoundationDB is the first durable deployment target. Keep the same engine behind
the ordered transactional KV boundary. One Node service accepts writes, with
multiple simultaneous transactions rather than a service-wide writer queue.
Normal reads protect exact points/absence and the entire requested range, including
keys beyond a limited page. Conflict aborts and unknown outcomes are distinct;
callbacks do not silently retry. Original receipts publish with all state once.

**Exit.** Reuse the shared Node byte/value/overlay/rollback/receipt cases and semantic
schedules from the predecessor conformance harness. On a fresh FoundationDB target,
prove disjoint points both commit; present/absent batch reads, insertion/deletion
phantoms, limited ranges, no-op dependencies, references and revocation protect
stale publication. Verify engine reopen, structural paths, reactive state and
generation lifecycle through the same adapter. Through one writable Node service,
exercise disjoint commits and those conflict schedules; drop a committed response
and recover the original receipt without applying twice. Record actual Node/native
client/server versions, physical limits and target ownership. One local FoundationDB
server is not replicated-failure or power-loss acceptance. D2a follows this gate.

## D2 — Credential custody, identity and session fencing

**D2a accepted 2026-11-19.** 377 tests passed, zero failed/skipped, Node26.12.0,
including nineteen primary FoundationDB identity witnesses, fourteen optional SQLite
witnesses and one independent keyring witness. Concurrent policy revocation,
credential revision, owner transfer and original issuance collisions reject stale
publication. Private session-fenced cursors reject replacement sessions and restore
incarnations while unrelated source edits allow progress. See
[D2a evidence](evidence/2026-11-19-d2a.json). D2b delivered email/phone proofs follows D3.

D2a follows D1F: real credentials and opaque sessions use external encryption/HMAC
keys, one existing authority graph, bounded authentication attempts, expiry,
revocation and an external restore incarnation. Actor/tenant comes from validated
sessions; initial and final authority checks remain in the transaction. Original
session issuance recovery must not store plaintext bearer credentials in receipts.
D2b accepted 2026-11-19: **434 tests passed**, zero failed/skipped, Node26.12.0.
Sixteen fresh primary FoundationDB witnesses use separately durable email/E164 SMS
delivery evidence, independent HMAC reconstruction, bounded admission/guesses,
one-use issuance, encrypted original recovery, contact/password/revocation/restore
fences, concurrency and actual SIGKILL before/after completion commit. See
[D2b evidence](evidence/2026-11-19-d2b.json). Live delivery remains unverified.

D2b follows D3 delivery: email/phone proof admission uses privately delivered proof,
bounded attempts, expiry, one-use issuance and original recovery.

**Exit.** Credential rotation, lost acknowledgement, invalid/expired/revoked tokens,
owner transfers, policy revocation and restore reject or recover correctly. Restored
credentials can issue new sessions while pre-restore sessions/proofs stay invalid.
No public route accepts an actor, authority provider, encryption key or raw KV access.

## D3 — Durable effects and provider protocols

**Accepted 2026-11-19.** 418 tests passed, zero failed/skipped, Node26.12.0.
Thirty-seven new effect witnesses (21 primary FoundationDB,16 optional SQLite)
use a separately durable provider ledger, exact start reconstruction and source
checking. SIGKILL covers claim/start/provider success/fact/application and provider
ledger publication. Concurrent quota, revocation, stale completion and application
schedules pass. Four shared identity recovery regressions close bounded guessing
against original successful login receipts. See [D3 evidence](evidence/2026-11-19-d3.json).
Delivered proof D2b follows; older-backup effect fencing remains D5.

Commit effect intent with business state and receipt. Claim/start evidence, pinned
credential revision and admission charge precede external execution. Calls occur
outside engine transactions. Preserve fenced leases, immutable provider operation
identity, known/unknown facts, idempotent application and original-key reconciliation.
Two concrete fake protocols exercise the worker; live provider credentials remain
operator supplied. Unsupported work rejects before acceptance or is isolated
without blocking unrelated jobs.

**Exit.** Kill/reopen around claim, physical start, provider success, fact storage
and application. Stale workers cannot apply; unknown work never blindly resends.
Cancellation, retries, admission and credential changes preserve original evidence.
Fresh fake transports prove protocol semantics, not live-provider certification.

## D4 — Objects, authenticated service and full pipeline

**Accepted 2026-11-19.** 481 tests passed, zero failed/skipped, Node26.12.0.
Forty-seven fresh witnesses cover29 object/schema/config tests,17 authenticated HTTP
tests and one shared-catalog full pipeline. Real SIGKILL covers object stage/intent/
promotion/activation/cleanup and HTTP before/after authorized mutation commit.
Independent file hashes, source checking, delivery ledger, hidden balance20 and
bounded/stalled request/download schedules pass. Generic Object lifecycle writes
are excluded from public mutation routes. See [D4 evidence](evidence/2026-11-19-d4.json).
Backup/restore/release remains D5; live provider and remote deployment acceptance
are separate.

Use ordinary Node imports and HTTP routes over the same prepared catalog. Private
upload grants bind owner, session/incarnation, expiry, size and digest; filenames
are server selected. Stream/hash/stage, durable finalize, activation, tombstone and
cleanup reconcile file/DB crash boundaries. Downloads require current record Read.
Expose only authorized mutations/queries/relations/publications and selected service
operations. Complete the delivered-proof, effect and object pipeline locally.

**Exit.** Adversarial HTTP and subprocess witnesses cover request limits, tenant and
owner boundaries, missing grants, transfers/revocation, stale upload/finalize tokens,
oversized/mismatched bytes, crash recovery and idempotent cleanup/application.
No secret, hidden source ID, undeclared summary count or raw diagnostic reaches clients.

## D5 — Recovery, release and selected operations

**Accepted 2026-11-19.** Fresh complete verification passed526 tests, zero
failed/skipped, Node26.12.0, including45 new independent registrations. Signed
native namespace/receipt and ready/staged file backups restore into empty candidates;
full HTTP/source/reference/file pipeline checking, old session/proof/cursor fencing,
provider incarnation takeover, concurrent activation rejection and real SIGKILL
at backup/prepare/activation pass. Runtime admission drains nested HTTP/upload/provider
work; bootstrap, health and packaged start/stop/reopen pass. Extracted archives retain
the exact source lock, reject alternate/tampered locks and resolve all8 dependencies
to the locked versions after `npm ci`. Two local packs were byte-identical.
Seed20261119 measured128 rows/40 steps,31 commits/9 deliberate failures;
mutation p50=27.26ms/p95=39.65ms. Source witness scans and CPU/RSS/native client
bytes are separately recorded in [D5 evidence](evidence/2026-11-19-d5.json).
The [deployment guide](deployment.md) describes the selected Linux installation.
Live provider delivery/retention, remote hosting, replicated server failure, disk/
power loss, multi-process activation and larger capacity remain unverified.

Build a reproducible self-hosted Linux release with external custody keys, explicit
bootstrap, health/shutdown, database/object backup and restore incarnation rotation.
Verify install/start/stop/reopen, complete restored source/file inventories and
session invalidation. Report seeded workload latency, visits, logical/physical bytes,
memory and adapter scan costs separately. Publish deployment instructions and actual
local release evidence; remote hosting requires a concrete operator target.

**Exit.** Restore a verified backup and independently check the full pipeline; old
sessions/proofs/cursors reject. Faulted/incomplete backups never replace the active
installation. Release smoke and measured capacity include dataset/runtime/limits.
Online catalog migration, multi-host writes, recurrence/frontend/full domain suites
retain separate explicit acceptance and are not prerequisites for this release.

## Post-D5 review — corrective acceptance

**Accepted 2026-11-19.** The review against `3ce9f35` reopened concurrency,
recovery and value-contract obligations. Fresh Node24.22.1/npm11.19.1 verification
ran `npm test` through the hosted-job helper against an owned FoundationDB7.3.81
cluster and a separately packed, extracted, locked-installed release:606 passed,
zero failed/skipped/cancelled. Eighty added registrations check:

- Independent due effects after failed application, retained facts/no resend,
  local custody/proof diagnosis, stale error cleanup and lowered proof policies.
- Exclusive raw/authorized cursor resume, failed-read retry, exact private backing
  aliases/offsets and alias-only writes on every adapter; exact NUL-extended namespaces.
- No-replace initializer publication and post-publication unknown recovery,
  concurrent object promotion, paged complete inventories and configured restart
  at10000/10001 valid sources; HTTP admission and worker/foreground overlap.
- The supplied referenced-schema controls plus ref chains/composition/resources
  and late path terminals through the same prepared Ajv catalog.

The hosted workflow adds a mandatory real-backend/release job, verifies native
Debian artifact digests and rejects skips. Its exact helper path was verified
locally; hosted execution is separate evidence. See
[corrective evidence](evidence/2026-11-19-review-corrections.json).
Binary graph traversal-order changes can cause extra writes.
Schema compatibility is conservative type exclusion, not arbitrary satisfiability.
Paged checks remain bounded complete scans. Live delivery, replication, power loss,
remote TLS/hosting and larger capacity remain separate acceptance obligations.

### Checkpoint method

For each implementation checkpoint, run the relevant independent witnesses and
the Node test suite. Record the revision or tested source digest, runtime,
commands, counts and remaining limits before advancing the handoff. The expected
inventory and order must be derivable from source facts independently of the
writer's projection, routing and tree traversal.

Persistent transaction conflicts, crash/reopen, protected ranges and original
receipt recovery require a durable adapter. Session authentication, restore
fencing, credentials and key custody, durable effect intent, provider fencing and
unknown outcomes, object lifecycle, services and deployment retain separate gates.
Capacity, backup/restore, staged rollout and online migration require their own
evidence. See the [preservation inventory](capabilities.md) for retained application
and operational obligations.
