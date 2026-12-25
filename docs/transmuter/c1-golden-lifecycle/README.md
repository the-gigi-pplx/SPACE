# Golden lifecycle: one lease replaces the hot-path guards

This branch replaces the serialization of SPACE's user lifecycle operations
with one mechanism: a per-sandbox lifecycle lease with a fencing epoch.
There's no flag and no mode. The lease is the only thing that serializes
start, stop, suspend, restore and wake, and delete, and the per-path guards it
supersedes on those paths are deleted, not bypassed.

It started as an additive prototype behind a flag (`off`, `shadow`,
`enforce`). That version is the `transmuter/c1-golden-lifecycle` branch. This
one keeps its design (golden states, the classifier, the reconciler, one
clock for epochs and generations) and turns it into the replacement, so the
line count, the concept count and the latency against main measure the
design itself.

## The rule

Every sandbox has exactly one lease row, `sandbox_lifecycle_leases`. An
`AFTER INSERT` trigger on `sandboxes` creates it with the sandbox, whichever
release inserts the row, and a second migration backfills the existing ones. Its
`epoch` starts at 0, and the first operation opens at 1.

- Opening an operation is one statement: a conditional `UPDATE` of the lease
  row that only matches while no operation is open and no hold is set, bumps
  the epoch, and records the kind, owner, origin and deadline. There's no
  `INSERT` path, because the row always exists. A refusal (another operation
  open, a hold, an unknown lifecycle) reads the row on the statement's
  snapshot and takes no lock. Only an opener whose snapshot saw the lease
  free and then lost the race to a concurrent opener waits on a row lock,
  once, and it reports `Contended`.
- An owner write carries its operation's epoch (a task-local fencing token)
  and lands while `epoch` still equals it, whether the operation is open or
  already closed. A takeover bumps the epoch, so a superseded owner's writes
  match nothing.
- A write outside any operation (a pause's or a resume's stamp, a pooled
  create's wake) lands only while no operation is open and no hold is set.
  So does a Direct route reservation outside one, which is how an implicit
  wake from runtime access or a control verb's fallback wake stays out of
  an open operation's or a hold's way: its node call comes after the
  reservation.
- An operation's final write closes the lease in the same statement
  (`closing_write!`): the guarded `UPDATE` runs as a data-modifying `WITH`,
  and the close reads the written rows, so it only runs when the write
  landed. A delete's final statement removes the row, and the lease
  cascades with it. So a successful operation costs one lock round trip for
  the lease (the open), and no separate close.
- Each check runs inside the write's own statement: an `EXISTS` on the lease
  row (`lease_allows!`, `FOR SHARE`, or `FOR NO KEY UPDATE` in a closing
  write), or `sandbox_lifecycle_fence_assert(sandbox, epoch)` in the
  `WHERE` of a write that already read and checked its rows. The function
  returns `TRUE` or raises `LF001`, so it costs no statement of its own. An
  acquire or a takeover, which updates the lease row, waits for a write that
  passed the check and makes a later one miss.
- The lease row's only index is its primary key, which no verb changes, and
  the table has `fillfactor = 70`, so every lease update can be HOT. The
  deadline isn't indexed; the reconciler's scan for expired operations reads
  the table.

Pause and resume don't open a lease. Before the node call, the gate reads
the lease row once, without a lock, and refuses with `409` while another
operation is open or a hold is set. Then comes a single optimistic stamp
outside an operation, as on main, which rechecks the same thing under the
lease row's lock. E2B's "pause" is a suspend in SPACE, which does open one.

Every stamp writes only over the lifecycles its action can be in flight
over (main's per-stamp sets: the running ones, plus `stopped` and
`restoring` for a start or a stop, and `suspended` for a suspend), in or out
of its operation, because the background writers below don't take the lease
yet. A start's `suspended` is the one case main split by substrate (a
Direct cold boot of a suspended sandbox claims no `restoring`; a Kubernetes
one does). Here there's no split. Inside its operation, a start writes over
a `suspended` row only if its operation opened from it and the row's
lifecycle hasn't changed since (`lifecycle_changed_at <= op_opened_at`). A
drain that evacuates the sandbox during the start's node call and finalizes
`suspended` changes the row after the operation opened, so the start keeps
its hands off it, as on main. Outside an operation, which a start only is
when its gate found no lease row (and in tests), it can't tell its origin
and writes over `suspended` as main's Direct start did.

A wake of a sandbox that's already `started` opens a start operation too.
It isn't a no-op: a started-sandbox recovery redispatches its wake, and a
Kubernetes start recreates a missing pod, so it mustn't run while a stop,
a delete or a hold owns the sandbox. A connect that finds the guest running
in place only touches it and opens nothing, as on main.

A wake that finds the same wake open (concurrent connects) joins it instead
of failing. Once the joined wake lands, the joiner answers the same success
body without running the operation again (`Gate::guard_joining`), so it
makes no second node call or route reservation. Same wake means the same
operation kind, the same action (for an implicit wake, the same activity,
since each activity has its own wake policy) and the same blocking mode,
which the opener records on the lease (`op_join`): on Direct a start of a suspended sandbox boots it without a
snapshot while a restore selects one, so neither joins the other. A
takeover clears it, so nothing joins the reconciler's repair. Lands means
`started` with nothing open, no hold, and a last outcome of `completed` or
`converged`: a recovery of a sandbox that was already `started` leaves the
row `started` when it fails, so its joiner runs its own. A joiner only
takes a landing at the epoch it saw open, so a later wake that opened and
landed in between doesn't count. The joiner
validates its activation options first, as the action does, and waits no
longer than its own budget: the request's ready timeout, or a connect's 135
seconds less what it has spent. Its last poll sleeps only what's left, less
a short reserve for one more read, and it answers `503` when the budget
runs out first. The caller's deadline bounds every acquisition a wake
makes in the gate, a failed join's reacquisition included. An acquisition
is one autocommit statement that dropping its future wouldn't cancel, so
past the deadline the gate answers at once and hands the statement to a
task that closes whatever it opens as failed. A wake that runs after a
failed join is built with only what's left of the caller's ready timeout. The gate never
cuts a running operation off, though: the wake keeps its substrate's own
timeouts and cancellation handling, as the substrate contract requires (a
Direct restore converges or rolls back under its own budget). A suspend or
a stop never joins and never takes the ready timeout; it keeps its
substrate's budget.
Every other operation is refused while one is open.

A wake opens an operation from every lifecycle: a `restoring` sandbox's
wake opens (or joins) a restore, a `suspended` one's a restore, and every
other lifecycle a start. That includes `paused`: the single-call resume is
the `resume` action's, and a wake or a start of a paused row runs the start
path (on Direct, a route reservation, a node call and a receipt), so it
stays fenced. If an operation's body succeeds but its
epoch was taken over before the closing write, the gate answers `409`
rather than reporting a success the reconciler may be undoing.

## What's here

| Layer | Path | What it does |
|---|---|---|
| Domain (pure) | `crates/l20_domain/golden/lifecycle` | Golden states, each operation as a graph of sub-operations (`graph`), the lease vocabulary and a reference model (`lease`), and the classifier with its repair table (`classify`). No I/O. |
| Schema | `db/postgres/20261224014306_sandbox_lifecycle_leases.*.sql` | The lease table, the insert trigger, `sandbox_lifecycle_fence_assert`, and `sandbox_lifecycle_generation_floor`; and `sandbox_lifecycle_lease_backfill`; then `20261224014307_sandbox_lifecycle_leases_backfill.*.sql`, which calls it. |
| Store | `crates/l30_storage/sandbox/store/src/lifecycle_lease.rs` | `acquire`, `close`, `close_at`, `quarantine`, `take_over`, `clear_hold`, the reconciler's `census` and `expired` scans, and the check macros (`lease_allows!`, `closing_write!`). |
| Hot-path writes | `action_stamp.rs`, `wake.rs`, `suspend.rs`, `restore_lease.rs`, `direct.rs` (the restore lease and the live adoption), `delete.rs`, `k8s_executions/claim.rs` in the same crate, the Kubernetes store's unsent-restore takeover and user restore dispatch confirm, and the Direct substrate's route reservation, receipts and route clear | Each lifecycle write of the gated operations checks the lease in its own statement, or asserts the fence in its transaction. The stamps and the wake completion are closing writes. |
| API gate | `crates/l40_api/control/plane/src/golden_lifecycle.rs` | The action to operation mapping and `Gate::guard`, which opens the lease and runs the operation inside its fencing token. Always on. |
| Reconciler | `crates/l40_api/control/plane/src/golden_lifecycle/reconciler.rs` | Classifies every leased sandbox, and takes over each expired operation to converge it, roll it back or quarantine it. |
| Fencing token | `crates/l10_foundation/fencing/token` | A task-local `(sandbox, epoch)` token, with a flag the store sets when a closing write closed the lease (`scope_releasing`, `mark_released`). |
| Worker floor | `crates/l40_api/sbx/mgr/server/src/service/lifecycle_epoch.rs`, `crates/l40_api/node/api/client/src/connected.rs` | The node API client sends the token on each lifecycle RPC, and sandbox-manager refuses an epoch below the highest it admitted with `FAILED_PRECONDITION`. |
| KinD scenarios | `space_smoke/golden_lifecycle.py`, `space_smoke/scenarios/local_golden_lifecycle_*.py` | Manual-tier typed scenarios that set the deadline and reconcile interval, read the lease table and replay lifecycle races. |

Tuning, all whole seconds: `SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS`
(default 300; a suspend gets twice it), `SPACE_GOLDEN_LIFECYCLE_RECONCILE_INTERVAL_SECS` (10) and
`SPACE_GOLDEN_LIFECYCLE_LAG_SECS` (60). Set them on both the API and the
cluster controller, whose public-operation executor runs the gated
operations.

## What the lease replaced

On each path, the lease took over the job the old guard did.

| Path | Main at `a229e69e8f` | This branch |
|---|---|---|
| Stop and start stamps | A transaction that prelocks `sandboxes FOR NO KEY UPDATE`, re-checks the lifecycle against the `ActionStamp::admits` table under a fresh snapshot, then stamps (4 round trips). A start's admitted set depends on the substrate (`StartSubstrate`). | One closing write at the operation's epoch (1 round trip). No prelock, no transaction, no substrate split. |
| Wake and restore outer completion (`complete_wake`) | A guard transaction that prelocks the row, then the completion CAS (4 round trips). | One closing write (1 round trip). The runtime-upgrade producer runs inside a lifecycle operation instead (contract W0), so the completion can't race it. |
| Suspend claim, record and finalize | Lifecycle, execution and token CASes, with row prelocks in the record and finalize transactions. | The same statements, with the lease check inlined in their `WHERE`. Finalize closes the lease in its own statement. |
| Restore lease claim, renewal and completion (both substrates) | The restore lease token and expiry CAS. | The same statements with the epoch check inlined. The token columns stay (see remaining legacy). |
| Delete intent and hard delete | The fork advisory lock and `sandboxes FOR UPDATE`. | The same, with `sandbox_lifecycle_fence_assert` inlined in the intent and the hard delete, whose cascade closes the operation. |
| Execution generation mint | `MAX(generation) + 1`. | `GREATEST(epoch, MAX + 1)` inside an operation, checked against the lease: one clock for epochs and generations. |

Inside an operation the stamps still keep main's per-stamp admitted sets.
No lifecycle operation can move the row out of them while the lease is
open, but the background writers that don't take the lease yet can. The
sets lose main's substrate split here, and they go once those writers take
the lease.

## Round trips, main vs this branch

Counted for a successful, uncontended call. `A` is an autocommit statement;
a transaction counts `BEGIN`, its statements and `COMMIT`. A check inlined
in a statement costs nothing extra. Main's counts come from a survey of
`a229e69e8f`.

| Verb | Main | This branch | Change |
|---|---:|---:|---|
| Pause, resident resume | 1 | 2 | +1: a lock-free primary-key read of the lease before the node call |
| Wake or start of a sandbox already `started` (not running in place) or `paused` | the wake's own writes | +2 | acquire, and the gate's close when no final write closed it |
| Stop | 4 | 2 | acquire + closing stamp |
| Start, result phase | 4 | 2 | acquire + closing stamp |
| Direct suspend | stamp 1 + route clear + artifact write | +3 | acquire; the stamp closes; a fence assert in the route clear's and the artifact write's transactions |
| Kubernetes suspend | claim + 2 transactions with 2 prelocks | +2 | acquire; finalize closes; a fence assert in the artifact write's transaction |
| Restore and wake outer completion | 4 | 1 | closing write, no prelock |
| Restore, whole path | claim, owner completion, outer completion and dispatch | about -2 (Kubernetes about -1) | +1 acquire, -3 on the outer completion; on Kubernetes, +1 for a fence assert in the user dispatch confirm's transaction |
| Direct activation route reservation and receipt, inside an operation | 2 transactions | +2 | a fence assert in each |
| Direct activation route reservation outside an operation (an implicit or fallback wake, a pooled create's wake) | 1 transaction | +1 | a fence assert that the lease is free |
| Delete | intent + finalize transactions | +1 | acquire; asserts inline, cascade closes |
| Create | unchanged | unchanged | the trigger inserts the lease row inside the create's own `INSERT` |

The additive prototype added two autocommits (open and close) to every
operation. The replacement removes the close everywhere, and removes more
than it adds on stop, start and restore. What a lease open adds beyond a
plain update is the generation floor (two indexed `MAX` reads), which runs
inside the same statement. The fence asserts on suspend are one `SELECT`
each, inside transactions that already lock the sandbox row; they could fold
into the row lock's statement, at the cost of a second lock helper.

## Golden states and the reconciler

A sandbox is golden when every layer that records it agrees on a steady
state (created, started, paused, suspended, stopped, or absent) and no
operation is open. Two deviations are legal for a bounded time: an open
operation inside its deadline, and eventual-consistency lag while a node
report catches up. Anything else is a problem, and every problem maps to one
repair.

For an expired operation, the reconciler takes it over (bumping the epoch,
so the superseded actor is fenced), re-reads the sandbox's facts and
compares them with the operation's graph:

- The row and the node rest at the target: converge, closing the lease as
  `converged`.
- The row and the node still rest at the origin: roll back, closing it as
  `rolled_back`.
- Anything else, including every transitional row: quarantine. That sets
  `hold_reason`, and every operation is refused until an operator clears
  it.

A node report only counts as evidence when it comes from the sandbox's
current placement (`active_node_id`). A report the previous node left after
a cross-node move, or any report once the row has no placement, is stale: it never agrees with a state, and an expired
operation whose only report is stale waits up to the lag bound for the
current placement to report (`awaiting_report` in the tick), then
quarantines if it still hasn't. That's conservative for an unplaced row: an
expired operation on one whose last node still reports it holds for an
operator instead of converging. A report without a status (a degraded
publication) is unknown, not absent, so it never agrees with a suspended,
stopped or created row.

Converge and roll back are one `close_at_witnessed`, which only lands while
the row still rests where the repair read it and its placement and node
report are still the ones the repair decided on. It takes the per-sandbox
observation lock node-state publication holds while it writes, so a report
in flight, a first one included, lands before the check or after the close.
If an operation ran but its own fallback close hit a database error, the
call answers `503` instead of a success nothing vouched for, and the
reconciler closes what's left open. The reconciler never writes
`sandboxes.lifecycle` and never drives the node. An engine retry of the
same public operation reuses its epoch while its last attempt closed
`failed` and nothing else opened since (`op_key`, `op_key_epoch`). A wake
that finds the same wake open (concurrent connects to one suspended sandbox)
waits for it and answers with it, up to the deadline, instead of failing.
A wake whose request is cancelled mid-flight hands its completion to a
bounded redrive that runs fenced at the wake's epoch; the redrive's
completion closes the operation in the same statement, and a redrive that
finds the row already `started` closes it with `close_at`.

One clock: inside an operation, a new execution's generation is the
operation's epoch, or the next free one for a second execution in the same
epoch. An acquire or a takeover jumps the epoch past every generation the
sandbox has (`sandbox_lifecycle_generation_floor`, which locks the lease row
before it reads them). A sandbox's first execution is still generation 1,
which three readers rely on.

## Migration story

The table is new and every write of it is in this branch, so the rollout is
expand and contract.

Expand, in two migrations that can ship before the code:

1. Create `sandbox_lifecycle_leases`, the insert trigger, the fence and floor
   functions and the backfill procedure, in one short transaction.
2. Backfill one row per existing sandbox, after the trigger commits (it
   already covers new sandboxes, so the order is safe). This one runs
   outside a transaction, as one `CALL` of the procedure, which commits
   every 1000 sandboxes, so it holds no lock on `sandboxes` beyond each batch's
   key-share row locks. It's rerunnable (`ON CONFLICT DO NOTHING`) and
   fails unless every sandbox ends with a lease, so the code that reads the
   lease ships only once the backfill is whole. A production table may still
   want it as a separate job with its own review of row counts and write
   load, which the repo's migration rules ask for on hot tables.

An older binary against the expanded schema:

- It never reads or writes the lease. Its creates still get a lease row
  from the trigger, and its deletes still cascade the row away.
- Its lifecycle writes don't check the lease, so during a mixed rollout an
  old replica's stop can land while a new replica holds an operation open.
  That's main's behavior: the old replica still has its own guards, and the
  new replica's next lease check sees whatever the old one wrote. The
  reconciler quarantines a row the facts can't explain instead of
  overwriting it.
- Its execution mints take `MAX + 1`, which can run ahead of the epoch. The
  next new acquire jumps past it, so generations stay monotonic.
- Rolling back to it is safe for the rows it touches: it ignores the
  lease rows, and a later roll-forward finds them with whatever epoch they
  had, which only moves forward. The gap: an operation a new replica left
  open, which an old replica then moved past (a stop left open from
  `started` while an old replica suspends the sandbox), reads after the
  roll-forward as neither the operation's origin nor its target, and the
  reconciler quarantines a healthy sandbox. A real rollout needs a
  rollout-aware repair (converge to any settled state the facts agree on
  while old binaries may have run) and mixed-version tests for it; this
  prototype doesn't have them.

Contract, once no old binary runs: bring the background writers under the
lease (below), then drop the per-path guards that remain only for them, in
their own migrations: the in-operation refuse list, the restore lease token
columns and their clearing trigger, and the runtime-upgrade dispatch
exclusion on the hot paths.

The down migration drops the functions, the trigger and the table. It's only
safe on a database no new binary runs against.

## Deleted

Main code deleted, not bypassed:

| What | Where |
|---|---|
| `StartSubstrate` (`ClaimsRestoring`, `LeavesSuspended`) and every use of it, 24 files | `sandbox/store/src/action_stamp.rs`, callers in the substrates, the lifecycle crate and test support |
| `ActionStamp::admits` and `admitted_values`, the per-substrate admits table (the per-stamp lists stay, as `ActionStamp::admitted`) | `sandbox/store/src/action_stamp.rs` |
| The stop and start stamps' guard transaction and `sandboxes FOR NO KEY UPDATE` prelock | `sandbox/store/src/action_stamp.rs` |
| `complete_wake`'s guard transaction and prelock, and the `GuardedWriteHandle` bound on the three stamp and wake functions | `sandbox/store/src/wake.rs`, `action_stamp.rs` |
| `start_substrate()` and the substrate argument of `maybe_mark_started_after_start` | `sandbox/lifecycle/src/stamps.rs` |
| The substrate core's `start_of_suspended_claims_restoring` | `substrate/core` |

Prototype code deleted on the way to the replacement: the `off`, `shadow`
and `enforce` modes and their config, the dual gated and ungated paths, the
lease upsert's `INSERT` branch, the separate open and close autocommits,
the `op_deadline` index, the fence-on-every-write SQL function
(`sandbox_lifecycle_fence_holds`), and the separate fence and generation
floor migrations, now folded into one.

## Tests adapted or deleted

- Main's `each_stamp_writes_its_own_states_and_refuses_another_intents` is
  now `outside_an_operation_each_stamp_writes_its_own_states_and_refuses_another_intents`,
  without the substrate split. New tests cover a stamp inside its operation
  (`inside_its_operation_a_stamp_writes_and_closes_the_lease`,
  `inside_its_operation_a_stamp_refuses_a_writer_outside_the_lease`,
  `inside_its_operation_a_start_writes_over_the_suspended_row_it_opened_from`)
  and a stale or unfenced one. The stamps keep main's per-stamp admitted
  sets, so the lifecycle characterization tests `case_6_suspend` and
  `case_2_start_after_wake_ack` pass unchanged. In
  `post_action_stamps_write_only_over_an_in_flight_lifecycle`, the
  `state_stamp` column (a start's stamp outside any operation) now writes
  over `suspended`, which main only did for a Direct start; the Kubernetes
  start that claimed `restoring` is covered by the characterization below it
  and by the store's in-operation tests.
- The runtime-upgrade guard tests' producer now opens the lease first (W0)
  in every mode. Their lease-checked writers (`complete_wake`, the start and
  stop stamps, `stamp_started_after_start`) refuse the producer's open
  operation. In the settle race, `complete_wake` now refuses at once instead
  of queueing on the settle's row lock, since it's one statement whose
  snapshot sees the dispatch unsettled. The no-admission-widening case (3e)
  opens the concurrent claim's restore operation first, as the gate commits
  it before any claim runs, so a start's stamp outside it refuses on the
  open operation instead of queueing on the claim's row lock. The EXPLAIN
  sweep binds the live adoption's new epoch parameter.
- `owned_restore_does_not_resurrect_concurrent_delete` (Kubernetes): a
  delete outside any operation is now refused with `LF001` while the
  restore's operation is open, instead of queueing on the restore's row
  lock. The test checks that refusal, then has the delete take over the
  restore's expired operation, as the reconciler would, and tear down under
  the new epoch; the original assertions (the delete waits for the
  in-flight pod create, and the restore loses its finalization) hold
  unchanged.
- `seed_leased_restore_with_completer`, the Kubernetes fixture behind the
  joining-follower tests, now runs its out-of-band restore owner under its
  own restore operation and closes it, as the gate does, so a gated
  follower joins it instead of opening an operation that refuses the
  owner's completion.
- The gate's joining test checks that a joiner answers without running the
  wake again. A new test checks that a pause or a resume is refused before
  it runs while an operation is open or a hold is set, and another that a
  start writes over the `suspended` row its operation opened from, but not
  over one that changed after it opened. The join-deadline test also checks
  that a shorter caller budget ends the join with `503`, and the mapping
  test that a wake or a start of a `started` sandbox opens a start.
- New after the third review: `a_joiner_of_a_failed_recovery_runs_its_own`
  and `a_wake_doesnt_join_one_that_opened_with_another_key` (the gate), and
  `a_superseded_epochs_route_receipt_doesnt_land` (Direct). The store's
  `open_restore` test helper opens its restore with the `wake` join key, as
  a connect's wake would, so the Kubernetes joining-follower tests still
  join it.
- New after the fourth review: `a_superseded_owner_doesnt_dispatch_its_wake`
  (the Kubernetes user restore dispatch confirm refuses a superseded epoch
  with `TakenOver`), `a_wake_opens_an_operation_from_every_lifecycle`, and
  `an_operation_taken_over_before_it_completes_is_a_conflict`.
- New after the fifth review: `a_tracked_suspend_carries_its_close_back_to_the_waiter`
  (a Kubernetes suspend's finalize closes the operation inside a spawned
  task, and the waiter carries that close back to the gate), and the
  mapping test checks that a wake or a start of a `paused` row opens a
  start.
- New after the sixth review: `an_unfenced_route_reservation_waits_for_a_free_lease`
  (Direct), `a_report_from_a_previous_placement_doesnt_repair` (the
  reconciler), `a_stale_report_never_repairs_an_expired_operation` (the
  classifier sweep, which now covers stale reports), and a delete
  tombstone test for the worker floor, which replaced
  `forgetting_a_sandbox_drops_its_floor` and was itself replaced after the
  seventh review.
  `the_reconciler_fences_a_late_api_completion` now expects the late API
  call to answer `409`.
- New after the seventh review: `a_witnessed_close_refuses_once_the_node_report_moved`
  (the store), `a_floor_lives_past_its_last_call_until_it_idles_out`,
  `a_refused_caller_gives_back_the_floor_it_raised` and
  `idle_floors_are_swept_as_new_ones_arrive` (the worker floor, replacing
  the delete tombstone test).
- New after the eighth review: `a_superseded_restore_cant_renew_its_lease`
  (Direct; the restore lease renewal now checks the fence, so a superseded
  restore can't take a renewal as leave to clean up its source),
  `a_witnessed_close_serializes_with_a_first_node_report` and
  `a_report_without_a_status_isnt_an_absence` (the store), and
  `an_overlapping_refused_caller_never_lowers_an_authorized_floor` (the
  worker floor).
- New after the ninth review: `a_superseded_owner_cant_reclaim_the_active_execution`
  (Kubernetes; the execution claim checks the fence before it reuses the
  active execution or mints one). An acquisition now opens only while the
  epoch and last close it read still stand, so an operation that opened and
  closed before the row lock can't lend it a stale origin; and a wake's
  ready timeout bounds every acquisition it makes in the gate (the tenth
  review took back an earlier bound on the running operation, which broke
  the substrates' own timeout handling).
- After the eleventh review: a suspend's lease deadline is twice the
  operation deadline (10 minutes by default), since its durability wait
  alone may take five; a timed-out acquisition is closed rather than left
  open; and a wake after a failed join only gets the rest of the caller's
  ready timeout.
- After the twelfth review: the backfill moved to its own batched
  migration outside the trigger's transaction; a wake that finds a suspend
  open answers `503` with `Retry-After`, as a wake that found the suspend
  finalizing always has; the wake's substrate timeout also leaves out what
  the gate spent; and the held-operation scenario requires the takeover's
  newer epoch and a repair outcome.
- After the thirteenth and fourteenth reviews: the backfill is a procedure
  the lease migration creates and the backfill migration calls, locking
  each batch's sandboxes `FOR KEY SHARE` so a concurrent delete can't fail
  it; the markerless restore claim (a user wake of a `restoring` row, or a
  lapsed-restore reclaim on access) checks the lifecycle lease like the
  suspended one; and an acquisition that finishes past a wake caller's
  deadline is closed as failed rather than run.
- After the fifteenth review: a node report older than an expired
  operation's deadline is stale evidence, so a repair waits (up to the lag
  bound) for a report that can show the operation's effect; and the
  worker's epoch floor commits only for calls that may have reached the
  runtime, not ones turned down on validation (`INVALID_ARGUMENT`,
  `FAILED_PRECONDITION`, `NOT_FOUND`).
- After the sixteenth review: the staleness test can't be NULL for an idle
  sandbox, and a repair judges the node report against the deadline it took
  over, not the one its takeover set.
- After the seventeenth review: every acquisition runs in a task of its
  own and hands an opened operation back in a guard that closes it as
  failed unless the caller takes it, so a caller that goes away mid-acquire
  (not just one whose deadline passed) leaves nothing open.
- After the eighteenth review: the Kubernetes restore's detached cleanup
  and compensation tasks re-enter the caller's fencing token, as the wake
  leader does, so the owner's own revert isn't refused.

Still open after the last review round (each is a design change, not a
patch, so they're listed rather than fixed):

- Mixed-version repair: an operation a new replica left open, which an
  old replica then moved past, is quarantined after roll-forward (see the
  migration story). It needs a rollout-aware repair and mixed-version
  tests.
- Pause and resume take no lease. Their final stamp is refused while
  another operation is open, so a pause that succeeds on the node while a
  delete holds the lease (and then fails without changing the sandbox)
  is acknowledged but not stamped. Giving them a lease of their own costs
  two round trips on the fastest paths.
- A wake that reacquires after a failed join reruns with the sandbox row
  it loaded before it waited, not a fresh one.
- A Direct restore cancelled before it dispatches leaves its lifecycle
  operation open until the deadline.
- The census reads a fixed page of the most recently changed sandboxes,
  and the reconciler runs on every API replica rather than in the cluster
  controller.
- New: `adopt_live_execution_lands_only_under_the_lifecycle_lease` (Direct
  live adoption) and
  `a_superseded_actor_cannot_take_over_an_unsent_restore` (the Kubernetes
  takeover fallback): a superseded epoch takes nothing over and leaves the
  owner's fence, and the current epoch takes it over.
- `concurrent_acquirers_have_exactly_one_winner_per_round` counts `Contended`
  as a refusal, since a racer whose snapshot saw the lease free no longer
  reports `Busy`.
- Deleted with the mechanisms they tested: the shadow and off gate tests,
  `the_fence_passes_the_current_epoch_and_is_off_in_shadow`, the previous
  release's acquire SQL and its tests
  (`a_retry_never_reuses_an_epoch_an_older_release_opened`, the older
  acquire interleavings in `generations_stay_monotonic_across_old_new_old_flips`),
  and `a_first_acquire_that_loses_the_insert_jumps_past_the_winners_mints`,
  since there's no insert to lose.
- The `local.golden_lifecycle_mode_rollback` scenario became
  `local.golden_lifecycle_held_operation_is_repaired`: it holds a stop open
  as a dead actor would, checks that an SDK pause (a suspend) doesn't apply,
  waits for the reconciler to repair the lease, then checks that a suspend
  and a restore each take a new epoch.

## Remaining legacy

These paths keep their own guards and don't read the lease. The replacement
covers the user lifecycle operations end to end; these are the next slice.

- Background lifecycle writers: node drain and evacuation, the
  transient-lifecycle sweeper and its compensations, node ingest and its
  published-state convergence, pod tracking, the orphan and lost-started
  loops, the repair, memory-drop and quarantine writers, and idle delete.
  They keep their lifecycle CAS. That's why every stamp keeps main's
  per-stamp admitted sets above, in or out of its operation.
- The public-operation advisory keys (admission order, joining, queued
  before create), the fork-source and orphan-observation advisory locks, and
  `row_locks::lock_id` with the row locks that keep foreign keys and
  execution rows atomic.
- Implicit wakes from runtime access (the spaced and port paths, a control
  verb's fallback wake) don't open an operation. On Direct their route
  reservation refuses while one is open or a hold is set, and a Kubernetes
  restore claim does the same, but a Kubernetes recreate of a lost pod for
  a `started` sandbox (`ensure_pod_exists`) is still unfenced.
- The restore dispatch fence, which tells unsent node work from work that
  may be running. Its user dispatch confirm also asserts the lease fence
  now, but the fence itself stays.
- `restore_lease_token` and `restore_lease_expires_at`, which memory drop,
  evacuation claims and the runtime-upgrade producer still use.
- `lifecycle_changed_at` as a compensation and rollback witness, and the
  runtime-upgrade dispatch exclusion as a data predicate.
- Create's own lifecycle writes: create opens no operation, and its finalize
  and rollback keep their CAS and witnesses.

## Results

RESULTS_PLACEHOLDER

## Simplification scorecard

SCORECARD_PLACEHOLDER

## Limitations

- Pause and resume are optimistic: they open no lease, so they can't be
  taken over or repaired by the reconciler. The gate refuses them before the
  node call while another operation is open or a hold is set, and their
  stamp refuses the same way. An operation that opens between that read and
  the node call can still meet a VM the pause or resume just changed; its
  own node call and final write sort that out, as on main.
- The worker floor is an admission check with an in-memory floor, not a
  fence at the node's mutation point. A floor lives 15 minutes past its
  sandbox's last fenced call, however the sandbox left the worker, so a
  delayed older call is still refused right after a delete, and idle floors
  are swept. The handler authorizes the peer after admission, so an
  admitted call only holds the floor while it runs and commits its epoch
  when it ends, unless the handler refused the caller; overlapping calls
  can't leave a refused epoch in place or lower an authorized one. A stale
  call that arrives while a refused one runs is refused. A sandbox-manager
  restart forgets it,
  and a call already admitted runs to completion. The database fence still
  refuses that call's writes.
- An operation whose request is cancelled mid-flight leaves its lease open
  until the deadline, when the reconciler repairs it, unless it's a wake,
  whose redrive closes it.
- Every API replica runs a reconciler, always on. The repo's rule is that a
  new background behavior ships behind a default-off flag. The maintainer
  asked for this replacement to have no flag and no off mode, so that's a
  deliberate exception here; the reconciler is the lease's repair path, and
  turning it off would leave expired operations open until an operator
  steps in. Running it on every replica is safe (a takeover is a conditional
  write), but the replicas repeat the same scans. A real version belongs in
  the cluster controller, rolled out behind a flag.
- The migration and the code that uses it land on one branch, where the
  repo's own rules want separate PRs. That's fine for a fork prototype, not
  for a real rollout.
