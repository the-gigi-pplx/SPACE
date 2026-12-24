# Prototype: the sandbox as one versioned document

Status: prototype, off by default. Nothing in this prototype makes a decision
for SPACE: it adds a table, a pure domain model, a storage crate and one
read-only follower loop in the cluster controller.

## Assumption challenged

Today a sandbox's lifecycle truth is spread across one wide `sandboxes` row
and its side tables, written by many independent paths. Each path brings its
own guard: a `WHERE lifecycle = ...` compare-and-set, the restore lease token,
execution generations, activation fences, migration claims. In
`pplx-space-sandbox-store` alone, `UPDATE ... SET lifecycle` statements live in
more than a dozen modules, each separately reasoned.

The prototype challenges the assumption that this has to be so. It treats the
sandbox as one aggregate: a single versioned document, read and written only
by compare-and-set on its version. Three ideas fall out of that one rule:

- Document store: a sandbox is a point read and a conditional write, which
  fits a keyed document store as well as a Postgres row. The domain crate
  defines the store as a trait; the Postgres backend is one implementation.
- Lifecycle lease: the document version is the fencing epoch. An operation's
  epoch is the version its opening write produced. A completion or failure
  carries that epoch and is refused once anything else has written the
  document, so no separate lease row, token or expiry column is needed.
- Golden states: classification is a pure function of one document and the
  clock, with no facts gathered from other tables.

## What it adds

| Piece | Where | What it does |
| --- | --- | --- |
| Domain model | `crates/l20_domain/sandbox/aggregate/model` | `SandboxDocument` (schema 1: desired state, observed lifecycle, node, open operation), `DocumentVersion`, the transition function `apply(document, command, now)`, the lifecycle graph, `classify`, the `SandboxDocumentStore` trait, an in-memory store and the `drive` read-modify-write loop. No I/O. |
| Postgres store | `crates/l30_storage/sandbox/aggregate/store` | `PgDocumentStore` over `sandbox_documents (sandbox_id, version, doc jsonb, updated_at)`. Every write is `UPDATE ... SET version = version + 1 WHERE sandbox_id = $1 AND version = $2`. Includes the `race` example. |
| Migration | `db/postgres/20261224014509_sandbox_documents.*.sql` | Additive table. No foreign key to `sandboxes`, on purpose: the key check would take `FOR KEY SHARE` on the parent row and could delay a legacy `SELECT ... FOR UPDATE`. |
| Read verb | `pplx-space-sandbox-store`, `aggregate_shadow_source` | Pages `sandboxes` by id, returning id, stored lifecycle, active node and `lifecycle_changed_at`. |
| Shadow follower | `pplx-space-cluster-controller-server`, `sandbox_aggregate_shadow` | Behind `SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED` (default off), leader only. Each tick mirrors every row into its document through `Command::Observe` and the compare-and-set path, sorts every lifecycle change a legacy writer made by whether the aggregate's operations explain it (direct, skipped transient, repair, missed settled state, illegal), and logs a golden/converging/problem census. It prunes documents whose `sandboxes` row is gone (never a schema it can't read), a bounded page per tick, and stops between rows when the controller shuts down. |

### Commands

- `Begin { kind, actor, deadline }` opens an operation (create, start, stop,
  pause, resume, suspend, restore, checkpoint or delete). It records the owner's new
  desired state and moves the sandbox into the operation's transient
  lifecycle. The write's version becomes the operation's epoch. Delete
  supersedes an open operation; any other kind is refused while one is open.
- `Complete { epoch, node }` and `Fail { epoch }` close the operation opened
  at `epoch`. They're refused as stale unless `epoch` is both the open
  operation's epoch and the version read, so any write since the opening,
  even a raw rewrite of the same document, fences them.
- `Observe { lifecycle, node, changed_at }` mirrors what a legacy writer
  stored. It's how shadow mode follows today's tables without changing them.
  Re-entering the same transient lifecycle with a different `changed_at`
  (the row's `lifecycle_changed_at`, kept at Postgres's microsecond
  precision) opens a new mirrored operation with a fresh deadline. The
  stamp can move backward, because the legacy trigger stamps the
  transaction's start. An observation that keeps a
  shadow operation open but changes anything else (such as its node)
  re-stamps the operation's epoch with the new version.

Observations are ordered by read order, not by timestamps. The legacy
trigger stamps `lifecycle_changed_at` with the transaction's start time, and
node-only changes don't touch it, so it isn't a revision. Instead, the
follower re-reads the row after reading the document and compare-and-sets
on that document's version. A write at version N+1 saw a row read after
version N committed, so the document only moves forward through the row's
history.

Each operation kind says what happens to the resident node: create, start,
resume and restore place it; stop, pause and checkpoint keep it; suspend
and delete clear it.

### Classification

`classify(document, now)` is total. A document is golden (settled, matches
desired, nothing open), converging (an operation open within its deadline) or
in a problem cell: operation overdue, transient lifecycle with no operation,
desired state not reached with nothing moving it, operator hold (`failed`,
`quarantined`), or a schema this code can't read (held, never overwritten).

## What it proves

1. Stale writers are rejected by the version alone. A writer that read
   version N and writes after anyone else gets `Stale { current }` back; real
   Postgres and the in-memory store behave the same.
2. Concurrent actors serialize per version. N actors opening an operation on
   one document produce exactly one winner; every loser re-reads, re-decides
   and is refused as busy.
3. The version is a sufficient fencing epoch. A worker that completes an
   operation after a delete superseded it is refused, even if it re-reads the
   latest document first, because its epoch no longer names the open
   operation.
4. Shadow mode is safe beside the legacy writers. The follower writes only
   `sandbox_documents`, observing is idempotent (an unchanged row costs no
   version bump), two followers racing on the same rows write each change
   exactly once, and a follower holding a stale read can't regress a
   document, node-only changes included.
5. Every lifecycle change in today's tables can be expressed as a document
   transition, and each one is labeled by how the aggregate explains it.
   Because the follower polls, it can miss settled states as well as
   transient ones; those changes are labeled `missed`, not illegal. The
   census of repair and illegal edges is the evidence for or against the
   aggregate boundary.

It doesn't prove the dual-write or cutover phases, cross-sandbox invariants
(node capacity, placement, warm pools) or write latency at production scale.

## How to run

Unit, property and Postgres tests (Postgres comes from the repo's nextest
setup script, so Docker must be reachable):

```sh
cargo build -p pplx-space-db-test-fixtures --bin space-nextest-postgres-setup
cargo nextest run \
  -p pplx-space-sandbox-aggregate-model \
  -p pplx-space-sandbox-aggregate-store \
  -p pplx-space-sandbox-store \
  -p pplx-space-cluster-controller-server \
  -E 'package(pplx-space-sandbox-aggregate-model) | package(pplx-space-sandbox-aggregate-store) | test(aggregate_shadow)'
```

The race example, against a database no shadow follower runs against (the
follower prunes documents that have no `sandboxes` row, and the example's
document has none); a scratch database with the baseline and
`sandbox_documents` migrations applied is enough:

```sh
DATABASE_URL=postgres://... cargo run -p pplx-space-sandbox-aggregate-store --example race -- 16
```

Shadow mode on a cluster: set `SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED=true`
on the cluster controller (and optionally
`SPACE_SANDBOX_AGGREGATE_SHADOW_TICK_SECS`), then watch for
`sandbox aggregate shadow tick` log lines and read `sandbox_documents`.

Enforce mode for the suspend and user restore slice: set
`SPACE_SANDBOX_AGGREGATE_ENFORCE=true` on every API and controller
process (on KinD: `space-api`, `space-cluster-controller`,
`space-internal-api` and `space-admin-api`), and keep the shadow follower on, since it drains the change feed and settles
documents a legacy writer moved. Turning it off again needs no migration:
the trigger keeps fencing, the follower keeps the documents caught up, and
turning it back on catches each document up from its row at its first
enforced step.

## Results

### Stage 1: code and tests

71 tests, all passing:

- Domain model, 44: transition rules per command; exhaustive exploration of
  every document reachable from a create within 8 writes, checking that an
  operation is open exactly while the lifecycle is transient, that only the
  open epoch completes or fails, and that observations converge to what they
  saw; in-memory racing threads and a 2,000-seed interleaving property in
  which every write is fenced by the version; an observation with an older
  timestamp still mirrored; re-entry into a transient lifecycle; pause,
  resume and stop keeping the resident node; a node-only observation
  re-stamping the open epoch so the old epoch is stale; custom deadlines
  stored at document precision; a re-entry a microsecond later opening a new
  operation; edges through an unseen settled state or a repair labeled
  missed, not illegal; observations refused by `drive`; an earlier stamp on
  an unchanged transient lifecycle treated as re-entry; an operation fenced
  by a raw rewrite of its document; every move into `quarantined` labeled
  a repair, since no operation produces it; a deadline past what a
  timestamp can hold refused rather than panicking.
- Postgres store, 9: round trip and create-once, stale writer rejected with
  the current version, 12 concurrent compare-and-sets with exactly one
  commit, 8 concurrent actors with exactly one winner, a superseded operation
  that can't complete, a newer schema (or a missing or non-numeric one)
  (`1.0` included), or a schema-1 document the reader can't decode, held
  rather than overwritten or pruned, id paging plus
  delete for pruning, a rewrite that keeps a top-level field a newer writer
  added, and JSON the reader can't parse failing only its own row.
- Sandbox store read verb, 2: paging in id order bounded by the high-water
  id, and re-reading one row plus reporting which ids still exist.
- Shadow follower, 16: off unless flagged; a tick that mirrors rows,
  classifies them and labels later legacy edges (a skipped transient, a
  direct completion, an illegal resurrection of a tombstone); two concurrent
  followers that write each change exactly once; a stale row read that
  isn't applied over a newer mirror; a stale node read that doesn't restore
  the old node; a change stamped earlier than the mirror that's still
  followed; a row removed after its page read left out of the census,
  whether or not its document needed a write;
  re-entry restarting the deadline; documents of removed rows pruned; a
  cancelled tick writing nothing; a row removed before its first mirror not
  resurrected; a newer schema created after the page read held without
  failing the tick; a cancelled prune deleting nothing; a lost create race
  re-reading the row; a mirror cancelled after its reads writing nothing.

The workspace's `cargo fmt`, `cargo clippy -D warnings` and archcheck pass on
the changed packages.

Ten `codex review` passes against the base shaped the follower:

- The first pass found two P1 and five P2 issues: stale observations from a
  concurrent follower could regress a document; a node-only observation
  kept the old epoch; re-entry into a transient lifecycle wasn't tracked;
  pause cleared the node; documents of removed rows were never pruned; the
  keyset paging used one statement with an optional cursor; and a tick
  ignored shutdown.
- The second pass found that a timestamp fence can't cover node-only
  changes or the trigger's transaction-start stamps, that missed settled
  states were labeled illegal, and that custom deadlines weren't stored at
  document precision. The read-order fence, the `missed` label and deadline
  normalization fix those.
- The third pass found three P2 issues: the generic `drive` loop would
  replay a stale observation after a lost compare-and-set; millisecond
  timestamps hid a legacy delete claim re-stamped a microsecond later; and
  reachability ignored repairs. `drive` now refuses observations, documents
  keep microseconds, and repairs count toward `missed`.
- The fourth pass found three P2 issues and one P3: a raw compare-and-set of
  an unchanged document didn't fence the open operation; re-entry stamped
  earlier than the mirror wasn't detected; pruning could delete a newer
  schema; and a row that vanished mid-tick was still counted. Completions
  now check the version read, re-entry compares stamps for inequality,
  pruning holds unknown schemas, and vanished rows are skipped.
- The fifth pass found four P2 issues: a tick's scan had no upper bound, so
  sustained creation could keep it from finishing; the create path didn't
  re-read the row, so a vanished sandbox could be resurrected; a newer
  schema written after the page read failed the whole tick; and pruning
  compared schemas with JSONB ordering. Each tick now stops at the
  high-water id it read first, the first mirror re-reads the row, decode
  failures on the create and retry paths are held per document, and
  pruning deletes only the exact schema this code reads.
- The sixth pass found two P2 issues and one P3: an unchanged document whose
  row vanished after the page read was still counted; pruning's JSONB
  equality took `1.0` for schema 1, which the reader refuses; and the race
  example left its document behind on failure. Each page now reads which
  of its mirrored rows still exist after reading their documents, pruning
  compares the schema as the text the reader decodes, and the example
  removes its document on every path.
- The seventh pass found four P2 issues: a rewrite dropped top-level fields
  a newer writer added under the same schema; JSON the driver couldn't
  parse failed a whole page; pruning didn't recheck leadership before its
  delete; and a mirror that lost every retry went unreported. Rewrites now
  merge over the stored document (`doc || $new`; every known field is
  always encoded, so only unknown keys carry over; nested unknown fields
  aren't kept), documents are read as text and parsed per row, the prune
  rechecks cancellation before deleting, and the tick reports `unresolved`.
- The eighth pass found three P2 issues: a follower that lost the create
  race compared the document with its page read instead of re-reading;
  the shallow merge can't keep a field added inside the operation; and
  quarantine was labeled a direct edge though no operation produces it. A
  lost create now re-reads the row, the schema's compatibility rule says
  nested additions bump the schema (which older code holds), and moves
  into `quarantined` are repairs.
- The ninth pass found two P2 issues and two P3: a former leader could
  still write or retry after reads that outlasted leadership; a first
  mirror delayed past another follower's prune could resurrect a document;
  vanished rows weren't counted on every exit; and the race example's
  document is what an active follower prunes. Writes and retries recheck
  cancellation, a created document whose row is gone after the insert is
  removed, `vanished` counts every exit, and the example runs against a
  scratch database.
- The tenth pass found two P2 issues and one P3: the delete after a create
  whose row vanished didn't recheck leadership; pruning matched the schema
  number only, so a schema-1 document the reader can't decode could be
  deleted; and a `Duration::MAX` deadline panicked in the timestamp
  addition. The delete now rechecks cancellation, pruning decodes each
  candidate as the reader does and deletes only at the version it decoded,
  and an unrepresentable deadline is a `DeadlineOutOfRange` refusal.

Each pass found fewer and narrower issues, all in the shadow follower's
edge cases (leadership handoff, mixed-version rollouts, unreadable rows)
rather than in the model's transition rules. The review stops at the tenth
pass with its findings fixed; a later pass may still find edge cases of
the same kind.

### Stage 2: on the KinD stack

Run on a six-node KinD bench built from this branch
(`infra/space/kind/scripts/up.sh` with `SPACE_KIND_IMAGE_BUILDER=docker`)
on December 23, 2026, 7:24 to 8:09 PM Pacific. The flag was turned on in
place on the cluster controller:

```sh
kubectl --context kind-<bench> -n space set env deployment/space-cluster-controller \
  SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED=true SPACE_SANDBOX_AGGREGATE_SHADOW_TICK_SECS=5
```

The migration ran with the stack's own migrate job. The follower started
only on the elected leader and ticked every 5 seconds.

Scenarios, all through the public API (`/v1/sandboxes`) unless noted:

1. One sandbox through create, stop, start, pause, resume and suspend.
   The follower created its document at version 1 and mirrored each
   settled lifecycle, ending at version 6 `suspended`, matching the row.
   The bench's resume from `suspended` then failed in the legacy path
   ("sandbox is not assigned to a node-api", 16 attempts). The row and the
   document both stayed `suspended`, because the follower only mirrors
   lifecycles and never sees operation results.
2. Concurrent actors: eight lifecycle calls (pause, pause, start, stop,
   start, suspend, stop, stop) fired at one sandbox at once. Six succeeded
   and two failed in the legacy path. The follower mirrored the end state
   (`suspended`, document version 4) and labeled the hops it couldn't see
   as `missed`, with no `illegal` or `repair` edge.
3. Stale writers on the live `sandbox_documents` table, with `psql` in
   the Postgres pod running the store's compare-and-set statement: a
   worker that read version 1 before a legacy stop (which the follower
   mirrored to version 2) wrote nothing (`UPDATE 0`). Two writers that
   both read version 2 left the document at 3, and four writers that all
   read version 3 produced one `UPDATE 1` and three `UPDATE 0` (version
   4). The follower's next tick found the row and the document agreeing.
4. Deleting both API sandboxes: each sandbox row went away, and the
   follower pruned its document on the next tick.

The follower's tick log over the run:

| Measure | Value |
| --- | --- |
| Ticks | 541 |
| Documents created | 3 |
| Mirror writes | 9 |
| Documents pruned | 2 |
| Compare-and-set conflicts | 0 |
| Vanished, undecodable or unresolved rows | 0 |
| Edges skipped (a transient finished inside one tick) | 7 |
| Edges missed (an unseen settled state between ticks) | 2 |
| Edges labeled repair or illegal | 0 |
| Slowest tick | 18 ms |
| Census values seen | `golden=1..3`, `converging=1,golden=2` (a create in flight) |

The legacy transitions on this bench complete in a second or two, so a
5-second tick sees almost none of the transient lifecycles. Every edge it
saw was explained, which is the shadow phase's pass condition. A finer
tick or a change feed would be needed to label direct edges in shadow.

The race example didn't run on the bench: a `kubectl port-forward` to
the Postgres pod reset each connection from the example's pool. The same
race (N actors, one winner, then a stale completion fenced) runs against a
throwaway Postgres in the store's tests, and scenario 3 covers it on the
live table.

The bench was torn down afterwards (`teardown.sh`, then
`docker builder prune`).

### The enforce slice

`SPACE_SANDBOX_AGGREGATE_ENFORCE` (off by default) turns one vertical slice
into document-first writes: Kubernetes suspend (claim, artifact commit,
pod retirement) and user restore (lease claim, completion, release). With
the flag on, each step of the slice runs as:

1. `aggregate_enforce::plan` reads the document, then the row. It catches
   the document up to whatever a legacy writer did (`Command::Observe`),
   then applies the slice's command in memory.
2. The caller writes the row the plan decided. That's the projection, and
   its `WHERE` keeps only the business preconditions (an execution that's
   still running, a snapshot that isn't on disk) plus the restore lease
   token, for mixed mode.
3. `aggregate_enforce::commit` re-reads the row and compare-and-sets the
   document at the version the plan read. That's the step's only exclusion.

On that path the legacy decisions are bypassed: the suspend claim's
two-lifecycle CAS loop, `claim_user_restore_checked_with_policy`, the owned
restore completion and the lifecycle half of the pod-retirement finalizer.
The `sandboxes_aggregate_change` trigger fences everything outside the
slice. A lifecycle or restore-lease-token change that isn't marked
`space.sandbox_aggregate_writer = enforce` bumps the document's version and
drops a schema-1 operation's owner, so an enforced step that read before it
loses its compare-and-set.

The enforced suspend finalizer still takes the sandbox row lock first. It
also retires the `sandbox_k8s_executions` row, which sits outside the
one-table aggregate, and the lock order across the two tables has to match
the legacy finalizer's. That's a real limit of an aggregate that covers only
`sandboxes`.

#### The change feed

The shadow follower's blind spot was a transition that starts and finishes
between two scans. The same trigger now appends one row per lifecycle
change to `sandbox_lifecycle_changes` (an outbox, not `NOTIFY`, so nothing
is lost while the follower is down or between leaders), but only while the
follower has heartbeated `sandbox_lifecycle_feed_consumer` in the last 5
minutes. With no live consumer it appends nothing. The follower drains the
feed at the start of each tick, classifies each edge and deletes what it
read. It heartbeats every 60 seconds and on every scan page, so a long
scan doesn't switch the feed off.

On one 144-operation bench run (12 cycles of pause, resume, suspend,
restore, stop and start over 2 sandboxes, enforce off), the scan saw 55
edges and the feed recorded 196 changes:

| Edge kind | Scan | Feed |
| --- | --- | --- |
| Direct | 15 | 98 |
| Skipped | 24 | 96 |
| Missed | 16 | 2 |
| Repair or illegal | 0 | 0 |

The feed's 96 skipped edges are 24 each of pause, resume, stop and start,
all single legacy `UPDATE`s that jump over the transient lifecycle in one
statement. The scan can't tell that apart from a transient it slept
through; the feed can. Two edges stay `missed` in the feed too, which means
one legacy statement moved a row across a settled lifecycle.

#### Lines of code for the slice

Counted against `27f06a4bad`, the commit before the slice, production code
only (tests, docs and build files excluded):

| Part | Added | Removed |
| --- | --- | --- |
| Enforce core (`aggregate_enforce.rs`) | 384 | 0 |
| Model: `transition.rs`, `document.rs` | 195 | 0 |
| Store: `suspend.rs`, `restore_lease.rs` | 348 | 2 |
| Substrate core and the Kubernetes suspend and restore stores | 214 | 21 |
| Aggregate store `lib.rs`, sandbox store `lib.rs` | 16 | 2 |
| Change feed: `feed.rs`, follower, edge graph, migration (up and down) | 339 | 7 |
| Ingest suspend finalize: `suspend.rs`, `aggregate_enforce.rs`, internal API `published_state.rs` | 128 | 3 |
| Ingest restore converge and receipt release: `ingest_enforce.rs`, `ingest.rs` (148 lines of queries moved to module scope, counted both ways), internal API `published_state.rs` and `sandbox_quarantine_store.rs` | 427 | 159 |
| Codex pass 14 and 16 fixes: `restore_lease.rs`, follower, aggregate store `lib.rs`, migration | 118 | 27 |
| Total | 2,169 | 221 |

Tests added 1,426 lines. Bypassed on the enforce path, left in place for
mode off: about 280 lines (the suspend claim 35, the checked restore claim
90, the owned restore completion 32, the legacy pod-retirement body 82,
and the Kubernetes claim loop and legacy branches 41). The legacy
finalizer statements (`finalize_with_committed_artifact`,
`lock_committed_artifact`, `release_user_restore_lease`) are reused as
projections, not bypassed.

At a cutover that deletes the bypassed code, the slice comes to about
+1,670 lines net with the feed, or about +1,280 without it. The migration, which also
holds the fence trigger, is counted with the feed. Much of the rest is
mixed-mode fencing (the first-document row lock, the release retry, the
lease token guards) that only matters while legacy writers remain. The slice's own enforced functions are small: the restore claim 95
lines, completion 64, release 43 and the Kubernetes pod-retirement finish 91.

#### On the KinD stack

On a six-node KinD stack built from this branch (`654e44299`), December 23,
2026, 10:25 to 11:21 PM Pacific, with enforce on in `space-api` and
`space-cluster-controller` (and later `space-internal-api` and
`space-admin-api`):

| Replay (`scripts/tests/smoke-kind-typed.sh`) | Enforce on |
| --- | --- |
| `local.ecw_reconnect_after_suspend_rollback` | pass, 36 s |
| `local.concurrent_restore_converges_to_one_execution` | pass, 45 s, one execution, no `409` |
| `local.interrupted_streamed_restore_retries_with_new_scope` | pass, 45 s |

Under enforce, a concurrent restore that loses gets the same "not claimed"
answer a held legacy lease gives (the document refuses it as busy), so
the losers take the path they take against a held lease, and the scenario
ends with one execution.

The streamed-restore replay failed on the first try, then failed again in
an A/B rerun with enforce off. The cause was the bench, not the code: the
Docker disk filled, the nodes' btrfs `/space/cache` loop images hit
`ENOSPC` and remounted read-only, and every sandbox create then timed out
with `pod_never_ready`. Freeing space didn't recover them.
`docker restart` of the worker node containers did, because
`space-cache.service` reformats the cache on node start. After that the
replay passed.

Each census after a replay showed no document with an open operation, no
document whose lifecycle differed from its row and an empty feed.

#### Rollback and mixed versions

`rollback.sh` (one sandbox, 20 operations, all passed) covers:

1. Two rounds of a suspend started under enforce with the flag flipped off
   right after, then a restore started under off with the flag flipped on.
   A rollout takes about 25 seconds and a step about 4, so these steps
   finish on the old pods. They prove the mode switch itself is safe, not
   a step split across it.
2. Steady-state suspend and start under each mode.
3. Split mode, the real mixed-version window: two suspend and start
   cycles with the API on and the controller off, then two with the
   reverse, so a step is claimed under one mode and finished under the
   other.
4. A suspend started while two controller replica sets are live during a
   rollout to on, and another during the rollback to off.

The run ended with 2 documents, both settled and matching their rows, and
an empty feed.

One gap showed up, and `c1f5a60448` closes it. In KinD the suspend has two
finalizers that race: the controller's pod-retirement finish (in the
slice) and the internal API's ingest of the node's published state
(`ingest::finalize_suspended_with_captures`, a batched legacy write). A
temporary trigger on the bench's database recorded the writer of each
lifecycle `UPDATE`. In the suspend it recorded end to end, the ingest
wrote `suspended` 2 seconds after the enforced claim, before the pod
deletion returned, and the same document lag showed in the other probe
suspends and in about half of the rollback run's suspend snapshots. The
trigger fenced it, and the enforced finish then found the row already
settled. The plan caught the document up in memory but wrote nothing,
since nothing was decided, so the document stayed `suspending` until the
follower settled it from the feed one tick later (about 2 seconds). The
row and the document never disagreed about who may write next, but for
that step the document wasn't the source of truth.

With enforce on, the ingest now finalizes through the document
(`suspend::finalize_observed_enforced`). Each candidate gets a plan
under the ingest's row locks: settle the open unowned Suspend the
enforced claim opened, or else mirror the report as `suspended`, which
closes whatever else is open, as the follower would. The batched
statement runs as the projection, and each finalized row's document
commits in the same transaction, re-planned up to three times on a race.
A candidate whose document refuses or doesn't decode (a newer schema)
sends the whole batch down the legacy write, which the trigger fences.
The ingest clears the transaction's enforce mark when it's done, so the
publish transaction's later writes stay fenced legacy writes. Four new
Postgres tests cover it. One reproduces the ordering: an enforced claim,
then the ingest's finalize, then the controller's settle, which finds
nothing left to write. One shows the legacy ingest leaving the document
to the follower. The other two cover the mirror with no open operation
and the newer-schema fallback.

On a fresh KinD stack at `c1f5a60448`, December 23 to 24, 2026, 11:43 PM
to 12:15 AM Pacific, with enforce on in all four deployments:

| Check | Result |
| --- | --- |
| `local.interrupted_streamed_restore_retries_with_new_scope` | pass, 56 s |
| `local.ecw_reconnect_after_suspend_rollback` | pass, 37 s |
| `rollback.sh` (same rounds as above) | 20 operations, all passed; every suspend snapshot shows the document `suspended` with the row |
| Lockstep probe, 6 suspend and start cycles, 0.2-second samples | the document reached `suspended` in the same sample as the row in 6 of 6 |
| Internal API finalize errors | 0 |
| Census after the runs | no document whose lifecycle differs from its row, an empty feed |

The first streamed-restore attempt failed on the bench again: the Docker
disk filled (99% when checked after the failure, 43% before the build),
the suspend's backup never became durable, and the controller's 300-second wait gave up. The ingest's
finalize never ran for that sandbox, which the census leaves `suspending`
on both the row and the document. Pruning the build cache and restarting
the worker node containers recovered the stack, and the rerun above
passed.

That run also showed a separate lag on the restore side. Right after a
start returned, the document read `restoring` while the row read `started`
in 1 of 6 probe cycles and 2 of 10 rollback starts. It isn't inherent, and
`185c711781`, `39726e9419` and `4fb16ab35a` close it.

A temporary trigger on the bench's database recorded the writer of every
row move from `restoring` to `started`: the enforce mark, and the
statement's source locator. It named three finishers. The controller's
enforced completion (`restore_lease::complete_owned_user_restore_enforced`)
finished most restores. Two legacy writes in the internal API's ingest of
the node's published state race it: the converge of a `restoring` row the
node reports `started` (`ingest::converge_published_restoring_to_started`)
and the release of the activation-completed receipt the node writes once
the guest is ready (`ingest::release_completed_activations`). The trace
caught the receipt release finishing a restore. Either one moves the row
as a legacy write, which the trigger fences: the document keeps
`restoring` with its owner dropped, the controller's completion then finds
the row already `started` and writes nothing, and the document waits for
the follower's next tick.

With enforce on, both ingest paths now settle through the document
(`ingest_enforce`), the way the suspend finalize does. Each locked row
gets a plan under the ingest's row locks: settle an open unowned operation
that ends in the target (a legacy claim's, or one the trigger fenced), or
else mirror the report, which closes the Restore an enforced claim holds.
The legacy statement runs as the projection, and each projected row's
document commits in the same transaction, re-planned up to three times on
a race. A document that refuses or doesn't decode sends the batch down
the fenced legacy write. Five Postgres tests cover it: the converge and
the receipt release each finishing an enforced claim before the
controller (one settle, no fence, and the controller's completion then
finds nothing to do), each one's legacy contrast leaving the document
`restoring`, and the converge settling a restore a legacy takeover left
unowned.

Codex pass 16 then found a third cause in the slice's own completion. A
follower write between the completion's plan and its commit (a node
observation, say) made the completion roll back and return `false`, which
its caller reads as a lost lease and doesn't retry. The restore then
waited in `restoring` for another writer. The completion now decides
again from the start, up to three times, and a Postgres test injects one
document write from the completion's own row update to check it.

On a KinD stack built from this branch and rebuilt at `4fb16ab35a`,
December 24, 2026, 1:15 to 1:24 AM Pacific, with enforce on in all four
deployments and the trace trigger installed (`rollback.sh` toggles only
`space-api` and `space-cluster-controller`, so the internal API stayed
enforced throughout):

| Check | Result |
| --- | --- |
| Lockstep probe, 6 suspend and start cycles, 0.2-second samples | the document reached `suspended` in the same sample as the row in 6 of 6, and `started` with no operation open in the same sample as the row in 6 of 6 |
| `rollback.sh` (same rounds as above) | 20 operations, all passed; every snapshot after a start shows the document `started` with no operation open |
| Restore finishers traced across both runs (16 restores) | 10 by the enforced completion, 1 by the enforced receipt release (a restore the API claimed with enforce off), 5 by the legacy completion with enforce off; no fenced legacy finish with enforce on |
| Internal API errors from the suspend finalize, the restore converge and the receipt release | 0 |
| Census after the runs | 4 documents, none with an open operation or a lifecycle that differs from its row, an empty feed |

An earlier probe on the same stack, at `185c711781` (before the receipt
release change), also read 0 of 6 lagged starts: the controller won every
race in that run, and the trace named it for all 6. The bench's trace
trigger also caused one stall of its own, which isn't a branch finding:
the first install ran as the database owner without `SECURITY DEFINER`, so
the services' role couldn't write the trace table and every restore
finish failed until it was reinstalled. It also has to be dropped before
the stack's migration job runs, because the job's role bootstrap can't
adopt objects it doesn't own.

#### Latency and database load

The same harness and stack shape as the golden-lifecycle prototype's
baseline (12 cycles × 2 sandboxes, 144 operations, 0.2-second polling):

| Step, p50/p99 (s) | Baseline (`a229e69e8f`) | This branch, enforce off | This branch, enforce on |
| --- | --- | --- | --- |
| pause | 0.24/0.24 | 0.24/0.25 | 0.24/0.24 |
| resume | 0.24/0.24 | 0.24/0.25 | 0.24/0.25 |
| suspend | 3.40/4.44 | 3.18/4.19 | 3.18/4.14 |
| restore | 1.08/1.08 | 1.08/1.73 | 1.08/1.09 |
| stop | 0.87/0.87 | 0.87/0.87 | 0.87/0.87 |
| start | 3.18/3.19 | 2.66/3.18 | 2.34/3.34 |
| Failed operations | 0 | 0 | 0 |
| Bench wall time | 210 s | 199 s | 197 s |

`pg_stat_database` deltas over the bench window (the baseline ran on a
different stack, so off against on on the same stack is the cleaner
comparison):

| Delta | Baseline | Enforce off | Enforce on |
| --- | --- | --- | --- |
| Transactions | 20,125 | 20,287 | 20,136 |
| Tuples updated | 2,623 | 2,960 | 2,980 |
| Tuples inserted | 825 | 1,013 | 1,027 |
| Tuples deleted | not recorded | 191 | 194 |
| Idle 60 s transactions | 3,069 | 3,432 | 3,266 |

Enforce costs nothing measurable over shadow mode. The extra load against
the baseline (about 340 updates, 190 inserts and 190 deletes per 144
operations) comes from the trigger's version bump on every legacy
lifecycle write and from the feed's rows, which are written and drained in
both modes. The follower's p99 tick took 12 ms in the enforce-off run.

#### Codex passes on the slice

Six `codex review --base a229e69e8f` passes ran on the slice. The first
three were each followed by a fix commit and a clean clippy and test gate
(91 targeted tests in the third pass's gate):

1. Pass 11 found mixed-version gaps: a legacy write between the plan's two
   reads, a sandbox with no document for the trigger to fence, a legacy
   lease takeover or renewal the document didn't see, and an artifact
   replacement the trigger doesn't watch (`e7eebe72e7`).
2. Pass 12 found that the first document for a sandbox wasn't fenced
   against a concurrent legacy write, that the trigger could strip fields
   from a newer schema's document, a case-sensitive lifecycle compare and
   a release that gave up on its first race (`fcc42381ad`).
3. Pass 13 found that an ownerless settle or revert could finish another
   owner's lease, a feed that could switch itself off during a long scan,
   a tick that drained the feed after losing leadership and a lost partial
   report (`654e44299`).
4. Pass 14, at `c1f5a60448`, found nothing in the ingest change. It
   raised four edge cases in earlier slice code, all fixed in
   `185c711781`: the restore claim's disk-pin guard now keys on the
   lifecycle the plan parsed (Rust's `trim()` and SQL's `TRIM` disagreed
   on a tab-padded `suspended`); the trigger strips an owner only from an
   integer schema-1 document with an object operation (`1.0` keeps its
   fields, and a malformed operation can't fail the legacy write); the
   follower heartbeats the feed beside its ticks, not between them; and
   the prune stops at the highest document id when it starts.
5. Pass 15, at `185c711781`, found nothing in the restore converge. It
   raised a P1 that's structural for landing, not for the prototype: the
   repository's migration-isolation check wants the two migrations in
   their own pull request ahead of the code. Its four P2s are left open:
   a legacy restore-lease release (expiry only) that the trigger doesn't
   fence, so an enforced claim released that way waits out the
   document's deadline; a feed backlog with no bound when the follower
   falls behind; an enforced claim on a missing sandbox that answers
   retryable `Unavailable` where the legacy claim answers `NotFound`; and
   a store-level retry of an ownerless `Settle` or `Revert` that could
   act on a replacement operation of the same kind.
6. Pass 16, at `39726e9419`, found the completion race above as a P1,
   fixed in `4fb16ab35a`. Its P2s are left open: the feed backlog again;
   `Complete` and `Fail` that match on the epoch alone and so could close
   an owned operation without its owner (the slice's restore steps use
   `Settle`, which checks the owner); and the enforced Kubernetes suspend
   finish, which duplicates the legacy finalizer's locks and retirement
   instead of sharing one flow.

#### One clock for execution generations

Enforce mode numbers a new Kubernetes execution on the document's clock:
its `ExecutionGeneration` is the epoch of the operation that creates it,
instead of one past the highest `sandbox_k8s_executions` row. The rule
(`SandboxDocument::next_execution_generation`) is:

- A sandbox's first execution is 1. That's the create's epoch (a
  document's first write is version 1), so the rules that read generation
  1 as "first" are unchanged: a fresh on-demand pod, and the node's
  generation-fenced teardown. A warm-pool reservation's retired generation
  1 still moves the first real execution to 2.
- Any later execution takes `max(anchor, MAX(generation) + 1,
  document.execution_generation + 1)`, where the anchor is the open
  operation's epoch. With nothing open (a started sandbox's recovery), the
  anchor is the version of the write that records the execution.

The document records the generation as `execution_generation` (a new
optional field, so documents an older build wrote read as having none) in
the same transaction as the execution row's insert,
`aggregate_enforce::execution::{mint, record}` from
`K8sStore::insert_active_execution_claim_in`. The minter locks the
document row after the caller's `sandboxes` lock, the order the trigger
takes them in, and the transaction is unmarked again before its later
lifecycle writes. A sandbox with no document, or one the aggregate can't
write (a tombstone, a newer schema's document, which it leaves untouched),
falls back to `MAX + 1`.

A restore completion names the execution it activated
(`Command::Settle { execution }`), whether its activation attempt owned,
joined or found the fence completed. If the document has recorded a newer
one since, the settle is refused with `Refusal::StaleGeneration`. The
completion also takes the `sandboxes` row lock first and requires the
named execution to still be the active row, which covers an old build
replacing it under the same lease without the document seeing. So a
superseded execution's writer completes nothing even with the restore's
epoch and lease. A completion naming a newer generation than the
document's (one an old build claimed) catches the record up.

Mixed versions and rollback: old and new minters both take the
`sandboxes` row lock and read the table's maximum, so they serialize and
neither goes below the other. An old build after an epoch of 57 mints 58,
and the next enforced claim goes past 58. Rolling back to an old build
continues `MAX + 1` from the gapped maximum. Gaps are expected: every
document write bumps the version, including the follower's observations.
Nothing does arithmetic on a Kubernetes execution generation except the two
allocators. Everything else compares (`<`, `>`, equality), the node's
SQLite columns and the protos are 64-bit, and a pod name fits the 63
character label limit for any `i64`.

One thing doesn't fit the clock exactly: a second claim inside one
operation (a reset claim) can't reuse the epoch, so it takes the next
generation up. A recorded execution is also a write inside its operation,
so it fences an epoch-named `Complete` or `Fail`. Every operation in the
enforce slice finishes with the owner-checked `Settle`, and `Complete` and
`Fail` are only used in the model's tests.

Direct isn't in the slice. `route_provenance::advance_generations` would
take the same rule, `GREATEST(epoch, last + 1)`.

Size: 333 production lines added and 19 removed (215 and 16 of them code
rather than comments or blank lines), and 606 test lines. Tests:

- Model: the first execution is 1; a new execution takes the creating
  epoch, with gaps, across start, restore and restart; a recovery with
  nothing open takes its own write; generations never go back across legacy
  and enforced minters; a stale generation and epoch pair is refused; a
  newer named generation catches the record up; a tombstone records
  nothing; a property over every reachable document that a recorded
  generation is above everything before it and nothing else in the
  document moves; and the field's serde round trip.
- Database (`aggregate_enforce/execution/tests.rs`): legacy, then
  enforced with no document, then enforced under a restore at a low epoch
  (the rows win), then at a high epoch (exactly the epoch), then legacy
  (epoch + 1), then enforced again (epoch + 2); and a restore completion
  naming a superseded execution is refused and writes nothing, while the
  current one completes and records its generation; a completion naming
  an execution an old build replaced under the same lease is refused and
  the replacement's completes; and a newer schema's document falls back to
  `MAX + 1` and stays byte-for-byte as it was.

Codex pass 17 (`codex review --commit 856de27d8b`) raised three P1s, all
fixed in the follow-up commit: the newer-schema fallback didn't catch the
store's decode error, a joined or already-completed activation passed no
generation to the completion, and a legacy replacement under the same
lease passed the document's check.

## Simplification scorecard

Measured at base `a229e69e8f` against the shadow phase (`27f06a4bad`).
The shadow phase only adds code, behind a flag, and the legacy writers
still decide every lifecycle. The enforce slice above bypasses about 280
lines on its path but deletes none, so mode off keeps working. The deletion
projection below is what an enforce phase that retires the legacy path
could remove. It isn't something this branch does.

### Net lines of code

| Category | Added | Removed | Net |
| --- | --- | --- | --- |
| Production code | 2,437 | 0 | +2,437 |
| Inline `#[cfg(test)]` in production files (`mod tests;` hooks) | 18 | 0 | +18 |
| Tests (`tests.rs`, `test_util.rs`, the race example) | 2,679 | 0 | +2,679 |
| Migration | 32 | 0 | +32 |
| Build (`Cargo.toml`, `Cargo.lock`, `BUILD.bazel`, `ARCHITECTURE.toml`) | 268 | 0 | +268 |
| Docs | 446 | 0 | +446 |

Prod splits into the aggregate core that an enforce phase would keep, the
domain model (1,312) and the Postgres store (378), and the
shadow-only code a cutover would delete: the follower and its wiring
(610) and the `sandboxes` read verb (137). The race example
is counted as test code.

### Deletion projection

These are line ranges at `a229e69e8f`, with function sizes that include
their doc comments. "Confident" means the guard or lock is exactly what
the prototype's version compare-and-set and operation epoch replace, and
the function writes only `sandboxes`. "Speculative" means the function
also writes sibling tables (executions, port exposures, observed state,
quarantine), or does work the document doesn't model yet (drain,
placement, snapshot sets), or is a reconciler whose detection half the
document's deadlines replace but whose compensation half stays.

| Item (at `a229e69e8f`) | LOC | Confidence |
| --- | --- | --- |
| `crates/l30_storage/sandbox/store/src/action_stamp.rs:229-393`: three action-stamp lifecycle CASes | 163 | confident |
| `crates/l30_storage/sandbox/store/src/delete.rs:24-156`: `mark_deleting`, `lock_delete_precondition`, `restore_lifecycle_from_deleting` | 103 | confident |
| `crates/l30_storage/sandbox/store/src/wake.rs:26-137`: `complete_wake`, `fenced_completion_cas` | 111 | confident |
| `crates/l30_storage/sandbox/store/src/suspend.rs:24-127,199-230`: suspend lock, claim, record, missing-pod finalize | 134 | confident |
| `crates/l30_storage/sandbox/store/src/create.rs:444-550,704-809`: `finalize_created`, failed-create claim and restore | 212 | confident |
| `crates/l30_storage/sandbox/store/src/restore_lease.rs:229-329,400-489,608-639,719-843`: restore claims, completion, three reverts, `lock_restore_claim` | 345 | confident |
| `crates/l30_storage/sandbox/store/src/direct.rs:70-246`: restore lease claim, end and complete | 108 | confident |
| `crates/l30_storage/sandbox/store/src/row_locks.rs:26-79,132-150`: the three lifecycle `FOR UPDATE` verbs (17 prod call sites) | 60 | confident |
| `crates/l40_api/cluster/controller/server/src/transient_lifecycle_census.rs:1-79`: replaced by `classify` | 79 | confident |
| Confident subtotal | 1,315 | |
| `crates/l30_storage/sandbox/store/src/drain.rs`: 12 lifecycle functions, 65-1624 | 612 | speculative |
| `crates/l30_storage/sandbox/store/src/ingest.rs`: 8 functions, 83-1185 (3 also write executions, ports or observed state) | 855 | speculative |
| `crates/l30_storage/sandbox/store/src/sweeper.rs`: 11 guarded writes and undos, 704-1530 | 351 | speculative |
| `crates/l30_storage/sandbox/store/src/orphan.rs:151-511`: three orphan transitions (also executions and ports) | 281 | speculative |
| `crates/l30_storage/sandbox/store/src/lost.rs:121-392`: two lost transitions | 170 | speculative |
| `crates/l30_storage/sandbox/store/src/pod_tracking.rs:160-401`: two recoveries | 185 | speculative |
| `crates/l30_storage/sandbox/store/src/quarantine.rs:19-128`, `repair.rs:155-256`: rollback and repairs | 211 | speculative |
| `crates/l30_storage/sandbox/store/src/restore_dispatch_fence.rs:148-175,360-457` | 126 | speculative |
| `crates/l30_storage/sandbox/store/src/suspend.rs:129-197`: finalize with artifact (also executions and ports) | 69 | speculative |
| `crates/l30_storage/sandbox/store/src/memory_drop/restore.rs:42-62` | 21 | speculative |
| `crates/l40_api/cluster/controller/server/src/transient_lifecycle_sweeper/` (prod parts of `mod.rs:1-225`, `classify.rs`, `failed_cleanup_backoff.rs`, `probe.rs`, `restoring_episode.rs`, `store.rs:1-306`): aged-transient detection becomes a deadline query | 1,183 | speculative |
| `crates/l40_api/cluster/controller/server/src/failed_restorable_repair/` (prod parts) | 136 | speculative |
| `crates/l30_storage/sandbox/store/src/fork_source_lifecycle.rs:1-76`: advisory lock that also guards the snapshot set | 76 | speculative |
| `crates/l30_storage/public/operation/store/src/operations.rs:1718-1734`: `lock_sandbox_key`, per-sandbox operation advisory lock | 17 | speculative |
| `db/postgres/20261002070625_baseline.up.sql:35-91`: four lifecycle `BEFORE UPDATE` trigger functions | 54 | speculative |
| Speculative subtotal | 4,347 | |
| Total | 5,662 | |

`crates/l40_api/control/plane/src/controllers/sandbox/lifecycle.rs:1281-2088`
(`tracked_action`, 808 lines) issues one `SET lifecycle` among its
orchestration and isn't counted.

Against that, enforce adds back a command dispatch at each confident call
site (28 functions, around 10 lines each, roughly 280 lines) and
keeps the aggregate core (1,690 lines). Against the base, the confident
items alone come to about +650 lines net. The design becomes a clear
reduction only if the speculative items hold, about −3,690 net with both.

The baseline has 149 `SET lifecycle =` statements in 64 files. 81 of them
are in tests and fixtures. The 68 in production code sit in 66 functions
across 18 files, and the items above cover 67 of those statements.

### Concept count

Counting rules, shared with the golden-lifecycle prototype
(`transmuter/c1-golden-lifecycle`): a lock mechanism is a distinct way a
writer serializes or fences a lifecycle change, not a call site.
Trigger-cleared markers are state a lock reads, not a lock, so they don't
count. A table counts when a transaction that changes a lifecycle also
writes it; one that's only read as a guard
(`sandbox_runtime_upgrade_dispatches` in the restore claim) doesn't.

| Concept | Before (`a229e69e8f`) | After (enforce) |
| --- | --- | --- |
| Lifecycle states | 16 live states plus the `deleted` tombstone, with trigger-cleared marker columns beside them (`command_ready_pending`, `evacuation_restore_target`, the restore lease) | The same 17, plus one `operation` slot (9 kinds) that holds what the markers and the lease encode; this branch removes no state |
| Lock mechanisms for lifecycle serialization | 6: row locks (`FOR UPDATE`/`FOR NO KEY UPDATE`, with the `NOWAIT` and `SKIP LOCKED` probes), guarded-`WHERE` CAS on lifecycle and change timestamps, advisory transaction locks (fork source, per-sandbox operation key), the restore lease token and expiry, the restore dispatch fence, and sweeper and compensation write tokens | 1: the document version compare-and-set (the operation epoch is the version) |
| Places a transition can originate | 68 production `SET lifecycle` statements in 66 functions across 18 files, plus 4 triggers that react to them | 1 decision function (`apply`), with 2 write statements (insert and compare-and-set) |
| Tables a lifecycle transition writes | 6: `sandboxes`, plus `sandbox_k8s_executions`, `sandbox_port_exposures`, `sandbox_observed_states`, `sandbox_quarantine_history` and `sandbox_quarantine_state` in the same transaction | 1 for the decision (`sandbox_documents`); the sibling side effects stay where they are, which this prototype doesn't address |

### Invariants now checked mechanically

These are checked by this branch's tests or by the shadow follower at run
time. The baseline enforces some of them per statement but doesn't check
them as properties.

1. An operation is open exactly while the lifecycle is transient, checked
   over every document reachable from a create within 8 writes.
2. Only the open operation's epoch completes or fails it, and only when
   that epoch is also the version read, so any later write fences a stale
   worker.
3. Every write is fenced by the version: N concurrent writers produce
   exactly one commit (in-memory threads, a 2,000-seed interleaving
   property, and real Postgres).
4. At most one operation is open per sandbox; a second opener is refused
   as busy.
5. A stale read can't regress a document, node-only changes included (the
   read-order fence).
6. Every lifecycle change a legacy writer makes is labeled direct, skipped,
   repair, missed or illegal, so unexplained transitions are counted at run
   time instead of found in incidents.
7. Every document is classified as golden, converging or a problem against
   its operation's deadline, the check the transient census and sweeper
   approximate today.
8. Documents in a schema this code can't read are never overwritten or
   pruned.
