# Golden lifecycle: one lease replaces the lifecycle guards

This branch replaces the serialization of SPACE's lifecycle operations with
one mechanism: a per-sandbox lifecycle lease with a fencing epoch. There's
no flag and no mode. The lease is the only thing that serializes start,
stop, pause, resume, suspend, restore and wake, and delete, and the
background writers (drain, sweepers, node reports, orphan, repair, lost and
quarantine writes) take part in it too. The guards it supersedes are
deleted, not bypassed: the per-action lifecycle allowlists, the stamp
transactions and their row prelocks, the restore lease token and its
expiry, and the Kubernetes restore dispatch fence.

It started as an additive prototype behind a flag (`off`, `shadow`,
`enforce`). That version is the `transmuter/c1-golden-lifecycle` branch. This
one keeps its design (golden states, the classifier, the reconciler, one
clock for epochs and generations) and turns it into the replacement, so the
line count, the concept count and the latency against main measure the
design itself. It was built in four slices on top of `a229e69e8f`:

1. A: every result lands through one settle verb that closes the lease, and
   the stamp module and its allowlists are gone.
2. B: background writers take part in the lease (`idle_write`), and pause
   and resume open it like every other operation.
3. C: the lease epoch is the only restore ownership. The restore lease
   token, its expiry and the restore dispatch fence are retired.
4. D: a pooled create's wake runs inside a lifecycle operation, and its
   post-wake update loses its own allowlist.

## The rule

Every sandbox has exactly one lease row, `sandbox_lifecycle_leases`. An
`AFTER INSERT` trigger on `sandboxes` creates it with the sandbox, whichever
release inserts the row, and a second migration backfills the existing ones.
Its `epoch` starts at 0.

- Opening an operation is one statement, run inside the operation's first
  write (see "Opening at the first write"): a conditional `UPDATE` of the lease
  row that only matches while no operation is open and no hold is set, bumps
  the epoch past every execution generation the sandbox has, and records the
  kind, owner, origin and deadline. A refusal (another operation open, a
  hold, an unknown lifecycle) reads the row on the statement's snapshot and
  takes no lock.
- An owner's write carries its operation's epoch (a task-local fencing
  token) and lands while `epoch` still equals it. A takeover, a newer
  operation and every background write bump the epoch, so a superseded
  owner's writes match nothing.
- A background write is one statement that lands only while no operation
  is open and no hold is set, and bumps the epoch in the same statement
  (`idle_write`). It keeps its own filter whole; the lease check joins its
  `WITH` list, and its data-modifying CTEs are fenced too. The sweeper's
  writes over a `restore` or a seal that overran its deadline by the
  sweep's whole age window close that operation as `rolled_back` in the
  same statement (`idle_write_reclaiming`), as the retired restore lease's
  expiry did.
- An operation's result lands through `lifecycle_lease::settle` (or
  `settle_pooled_wake` for a pooled create's wake): the final write of the
  operation in scope, which closes the lease in the same statement
  (`closing_write!`). The guarded `UPDATE` runs as a data-modifying `WITH`,
  and the close reads the written rows, so it only runs when the write
  landed. A delete's final statement removes the row, and the lease cascades
  with it. A successful operation adds no commit of its own: it opens in
  its first write's transaction and closes in its last write's statement.
- Settle doesn't check the lifecycle it finds against a per-action list.
  Nothing else writes while the operation is open, so it only refuses to
  bring back a terminal row (`failed`, `quarantined`, `deleting`, `deleted`,
  an unknown value) and a row an unsettled runtime-upgrade dispatch owns.
- Each check runs inside the write's own statement: an `EXISTS` on the lease
  row (`lease_allows!`, `FOR SHARE`, or `FOR NO KEY UPDATE` in a closing
  or background write), or `sandbox_lifecycle_fence_assert(sandbox, epoch)`
  in the `WHERE` of a write that already read and checked its rows. The
  function returns `TRUE` or raises `LF001`, so it costs no statement of its
  own. A Kubernetes generation mint, which has no row count to refuse
  through, asserts the fence in a statement of its own, and only when its
  transaction didn't just open the operation: an open that lands there
  already holds the lease row at the scope's epoch until that transaction
  ends (`open_pending_fenced`).
- The lease row's only index is its primary key, which no verb changes, and
  the table has `fillfactor = 70`, so every lease update can be HOT.

A wake that finds the same wake open (concurrent connects) joins it instead
of failing, and answers once the joined wake lands without running the
operation again (`Gate::guard_joining`). Same wake means the same operation
kind, the same action and the same blocking mode, which the opener records
on the lease (`op_join`). A joiner waits no longer than its own budget.
Every other operation is refused with `409` while one is open.

A wake opens an operation from every lifecycle: a `restoring` or
`suspended` sandbox's wake opens (or joins) a restore, and every other
lifecycle's a start. If an operation's body succeeds but its epoch was
taken over before the closing write, the gate answers `409` rather than
report a success the reconciler may be undoing.

## Opening at the first write

The gate doesn't open the operation in a commit of its own. It reads the
lease first (`lifecycle_lease::peek`, a plain read on the statement's
snapshot, no lock and no WAL flush), refuses or joins exactly as before
when an operation is open or a hold is set, and otherwise runs the
operation with the open pending (`lifecycle_lease::deferred`). The
operation's first lease-fenced write opens it inside that write's own
transaction (`open_pending`), and the open and the write land in one
commit. If the open finds another operation got there first, it raises
`LF001`, the transaction rolls back, and the gate answers `409` as it did
for a refused acquire. Where each operation opens:

| Operation | Its first write, which opens |
|---|---|
| Start, Kubernetes | the execution claim's transaction (`mint_generation`) |
| Start, Direct | the route generation reservation, under its row lock |
| Restore, and a wake that redrives a `restoring` row | the restore claim's transaction, before it reads the epoch it returns |
| Suspend, Kubernetes | the suspend claim (`suspend::claim_from`), from `started`, `paused` or a `suspending` row a retry continues |
| Suspend, Direct | its own commit before it picks the worker and calls it (`open_pending_now`): a refusal after the node published an artifact would leave it unrecorded, and the placement it reads is the one its epoch owns |
| Wake of a live resident, or one that adopts a live record, Direct | its own commit before the node call or the adoption (`open_pending_now`): the wake reserves nothing first, and a suspend that ran and finished during an unfenced call would be stamped over |
| Stop, Direct | the route identity clear's transaction |
| Delete | the delete intent's transaction (`mark_deleting`) |
| Stop, Kubernetes; pause; resume | the result write itself, which opens and closes in one statement |

A claim only opens from the lifecycles it takes (`open_pending_from`): on
a row in any other lifecycle it opens nothing and doesn't wait for the row
lock, the way the claim skips the row, and the operation stays pending.
The row can still move into one of those lifecycles before the claim's
own statement runs, so a miss (including a row lock that matched nothing,
which mustn't fall through to the acquire with the sandbox row unlocked)
fences the scope at an epoch no lease holds:
the claim then matches nothing instead of landing outside an operation,
and a later opening write lifts the fence. That epoch stays local to the
database writes: a node call made under it carries no token, and the
worker reads one at that value as none, so it can't raise a floor that
every real epoch would then fall under.
An operation that never writes opens nothing, and the gate returns its
result.

Lock order. Every open locks the sandbox row before the lease row. Most
opens already run under the caller's row lock (a delete's intent, a
Kubernetes generation mint, a Direct route reservation); the others (the
restore and suspend claims, a Direct stop's route clear) take it first
(`open_pending_from`, `open_pending_locked`), so two opening transactions
can't deadlock. A claim's open only locks a row in a lifecycle it takes,
for the reason above. The one-write result of a pause or a resume opens
too, so it takes the sandbox row first in the same `FOR NO KEY UPDATE OF`
clause as the lease row. Closing writes, other writes outside an
operation and a fenced write's check (`sandbox_lifecycle_fence_assert`, a
share lock on the lease row) lock the lease row first, as on main: none of
them opens, and making a wake's completion queue behind a result write's
row lock would stall it. Against an open, that order can deadlock;
PostgreSQL breaks it by failing one side with a retryable error, in a race
the open loses anyway.

Pause and resume skip the read too. Their only write is the result, and
it's one statement (`SETTLE_ONE_WRITE_SQL`) that lands only while no
operation is open and no hold is set, bumps the epoch, and records the
outcome: open and close in one. That's one round trip, like main's
guarded stamp. Nothing was open during the node call, so another
operation may have run and finished meanwhile; the one-write result keeps
main's stamp rule for that and doesn't land on what such an operation
leaves (a pause or a resume not on `stopped`, `restoring` or `suspended`,
a stop not on `suspended`: `Settle::one_write_refuses`). Like main's
stamp, it can't tell a stop and a start that both finished during the
node call from no operation at all.

Every operation whose node call comes before its first write (pause,
resume, a Kubernetes or Direct stop) has the same window: two of them can
both pass the read and both call the node, and the second's first write
is refused. Main has that window too; its stamps run after the node call.
A Direct suspend opens before its node call instead, since what it leaves
behind (a published artifact) needs its write.

Pause and resume, refused. Main's pause calls the node, then stamps
`paused` under its in-flight guard; when another writer owns the row the
stamp is refused, logged, and the pause still answers `200`. This branch
does the same node call first and refuses the result write in the same
cases, plus while an operation is open or a hold is set. It answers `409`
only for those two, naming the open operation or the hold; any other
refusal (the row moved on, or the sandbox is gone) is logged and answers
`200`, as on main. Either way a
refused pause leaves the VM paused on the node and the row as the other
writer left it, usually still `started`. Who repairs it:

- When an operation is open, that operation owns the sandbox. A suspend
  claims from `started` or `paused` alike, and a stop or a delete tears
  the VM down whichever state it's in; their own result writes set the
  row.
- When nothing follows (a hold, or the open operation fails), the row says
  `started` while the node reports `paused`. The reconciler's census
  classifies that as `Diverged { stored: started, observed: paused }` once
  the lag bound passes, with the repair `operator_hold`: no automatic
  action, the same as main, where nothing repairs a refused stamp either.
  A retried pause lands and stamps `paused`.

A refused resume is the mirror case: the VM runs and the row says
`paused`.

Two pauses or resumes whose node calls overlap can also land out of
order: a pause stalls between its node call and its write, a resume runs
and stamps `started`, then the pause stamps `paused` over it while the VM
runs. Neither holds a lease during its node call, so nothing orders them.
Main has the same window, since its stamps run after the node call with no
lease either. The census flags the mismatch as above once the lag passes.

When the result write fails rather than being refused (both of
`settle_best_effort`'s attempts error, say during a database blip), a
pause, a resume or a Kubernetes stop hasn't opened anything yet. It opens
then, in a commit of its own (`open_pending_now`), and leaves that lease
for the reconciler like any operation whose result didn't land, so the
expired-operation repair still finds it. If that open fails too, nothing
records the operation, and the census case above applies. Main has no
recovery at all for a lost stamp.

A result write fenced at an open whose transaction rolled back (the
claim's transaction failed or gave up its work, and a later step still
ran) is refused, since that epoch never landed. On that refusal only,
`reopen_after_rollback` checks the open's transaction, opens again in a
commit of its own and writes the result once more at the new epoch; the
wake completion does the same. It replays only when nothing moved the
lease since (its epoch is still below the freed one, checked under the
lease row's lock): if another operation or a write outside one landed
meanwhile, the result is older than the row and stays refused. A refusal for any other reason costs at
most that one status read. A later opener can be handed the epoch the
rollback freed, so every closing write also checks, in its own statement,
that the transaction that opened at its epoch is its own or committed
(`fence_xact`): a stale result neither lands on nor closes the new
owner's operation.

Rollback safety. An open's epoch is only real once its transaction
commits. The open records the transaction that ran it
(`pg_current_xact_id_if_assigned`); if that transaction rolled back, the
lease never moved, and a later opener can be handed the same epoch. So a
later opening write in the same operation checks `pg_xact_status` and
opens again, and the gate closes nothing at an epoch whose open didn't
commit (`open_landed`). A transaction that's still in progress on another
connection doesn't count as landed, since a dropped one's rollback can
still be on its way; only the open's own transaction does. The
operation's shared open state survives a cancelled open: a dropped or
failed open puts back what it found. Once the gate returns, work that
outlives it (a detached wake) keeps what opened, so its later writes still
check the opening transaction, but it can't open, or replay a rolled-back
open, with no gate left to close it, whether the gate returned or was
dropped mid-operation, including an open that was waiting on a lock when
the gate went away: it's refused when it resolves, which aborts its
transaction. A caller's own deadline (a wake's ready timeout) carries into
the deferred open the same way: an open that lands past it is refused
before the operation dispatches work, as the old up-front acquire was
bounded by it, and the call answers 503 as an elapsed deadline did,
not 409. The open stamps the lease's deadline from the wall clock when
it runs (`clock_timestamp()`), not the transaction's start, so a claim
that waited on the sandbox row doesn't open with its budget already spent.

Placement checks. A Direct start or resident wake picks its worker before
its first write opens the operation, so a restore can move the sandbox in
between. When the route reservation (or, for a live resident, the wake's
own open) is the open, it reads `active_node_id` again under the row lock
or the new epoch. A sandbox no longer placed on the picked worker (moved
by a restore, or released by a suspend) fails the call with a conflict
instead of dispatching to the old worker. A Direct suspend
opens before it picks its worker, so it needs no such check. A write that would otherwise skip the open (a
Kubernetes suspend claim, a Direct open before its node call) runs it when
the scope's open was refused, so the refusal raises instead of the write
landing unfenced. Tests cover each case: an open that lands after the
read refuses the first write, an open whose transaction rolled back opens
nothing, a claim's open skips a row the claim wouldn't take and fences the
claim after a miss, an open waiting on the sandbox row holds nothing on
the lease row, a one-write result doesn't overwrite an operation
that finished meanwhile, a result write after a rolled-back open
spares the operation that took the freed epoch, and detached work after
the gate, returned or cancelled, can't open, and an open past the
caller's deadline is refused.

## Restore ownership

A restore is owned by the epoch it claimed under, and nothing else:

- The user restore claim runs inside its restore operation and returns the
  epoch; the owner's later writes (materialization renewal, completion,
  revert, memory-drop commit) check it. Direct's restore claim carries its
  epoch the same way (`ClaimedRestoreLease { epoch, restore_retry }`).
- A restoring create (a fork from a disk snapshot) opens its `restore`
  operation in the insert itself, at the row's first epoch, and the gate
  closes it if the finalize didn't.
- A memory drop's seal is a `suspend` operation on the lease, so a restore
  claim refuses a sealed row and the user restore observation reports the
  seal as in flight.
- The evacuation restore claim stays a background write, fenced by its
  `evacuation_restore_target` marker.
- Only the reconciler takes over an operation whose deadline passed. The
  request-time takeover of a lapsed restore, the user restore lease
  release, the restore quiet window and the dispatch fence (which told
  unsent node work from work that may be running) are gone: an unsent
  dispatch of a superseded owner is fenced by the epoch at the worker
  (below) and in the database.

## Pooled creates

A pooled create opens a `resume` operation in its claim commit, after the
claim's executions are written, so the epoch clears their generations. Its
prepare, rollback and wake run fenced at that epoch. The wake's settle is
the operation's closing write; a create that doesn't wait for the wake
closes the operation once prepared (the wake's own report settles the row
after that), and a failed prepare or a lost settle closes it failed. A
plain create still opens no operation (see remaining legacy).

## What's here

| Layer | Path | What it does |
|---|---|---|
| Domain (pure) | `crates/l20_domain/golden/lifecycle` | Golden states, each operation as a graph of sub-operations (`graph`), the lease vocabulary and a reference model (`lease`), and the classifier with its repair table (`classify`). No I/O. |
| Schema | `db/postgres/20261224014306_sandbox_lifecycle_leases.*.sql`, `20261224014307_sandbox_lifecycle_leases_backfill.*.sql`, `20261224014308_retire_restore_lease_token.*.sql` | The lease table, the insert trigger, the fence and generation floor functions and the backfill procedure; the backfill; and the contract step that drops the restore lease and dispatch fence columns. |
| Store | `crates/l30_storage/sandbox/store/src/lifecycle_lease.rs` | `acquire`, `close`, `take_over`, `quarantine`, `clear_hold`, `settle`, `settle_pooled_wake`, `open_pooled_create`, `renew_live`, the reconciler's scans, and the check macros (`lease_allows!`, `epoch_owns!`, `closing_write!`, `idle_write`). |
| Hot-path writes | `wake.rs`, `suspend.rs`, `restore_lease.rs`, `direct.rs`, `delete.rs`, `memory_drop.rs`, `k8s_executions/claim.rs` in the same crate, the Kubernetes store's execution claim, and the Direct substrate's route reservation, receipts and route clear | Each lifecycle write checks the lease in its own statement, or asserts the fence in its transaction. |
| Background writes | `sweeper.rs`, `ingest.rs`, `drain.rs`, `pod_tracking.rs`, `lost.rs`, `quarantine.rs`, `repair.rs` in the same crate | Single statements wrapped in `idle_write`. |
| API gate | `crates/l40_api/control/plane/src/golden_lifecycle.rs` | The action to operation mapping and `Gate::guard`, which opens the lease and runs the operation inside its fencing token. Always on. |
| Reconciler | `crates/l40_api/control/plane/src/golden_lifecycle/reconciler.rs` | Classifies every leased sandbox, and takes over each expired operation to converge it, roll it back or quarantine it. |
| Fencing token | `crates/l10_foundation/fencing/token` | A task-local `(sandbox, epoch)` token, with a flag the store sets when a closing write closed the lease. |
| Worker floor | `crates/l40_api/sbx/mgr/server/src/service/lifecycle_epoch.rs`, `crates/l40_api/node/api/client/src/connected.rs` | The node API client sends the token on each lifecycle RPC, and sandbox-manager refuses an epoch below the highest it admitted with `FAILED_PRECONDITION`. |
| KinD scenarios | `space_smoke/golden_lifecycle.py`, `space_smoke/scenarios/local_golden_lifecycle_*.py` | Manual-tier typed scenarios that set the deadline and reconcile interval, read the lease table and replay lifecycle races. |

Tuning, all whole seconds: `SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS`
(default 300; a suspend gets twice it), `SPACE_GOLDEN_LIFECYCLE_RECONCILE_INTERVAL_SECS` (10) and
`SPACE_GOLDEN_LIFECYCLE_LAG_SECS` (60). Set them on both the API and the
cluster controller, whose public-operation executor runs the gated
operations.

## Lock mechanisms and tables

Lifecycle serialization only. Locks that keep other data consistent
(foreign keys, execution rows, fork sources, request ordering) aren't
counted, and stay.

| Mechanism | Main at `a229e69e8f` | This branch |
|---|---|---|
| Per-action lifecycle allowlists (`ActionStamp::admitted`, `admits`, the per-substrate table, `POOLED_WAKE_FROM`) | yes, 3 tables of sets | gone; settle has one terminal guard |
| Stamp guard transactions with a `sandboxes FOR NO KEY UPDATE` prelock (stop, start, wake completion) | yes | gone |
| Restore lease token and expiry (`sandboxes.restore_lease_token`, `restore_lease_expires_at`, their pair constraint) | yes | dropped (contract migration) |
| Kubernetes restore dispatch fence (`sandbox_k8s_executions.restore_dispatch_fence_token`, `_expires_at`, its check) | yes | dropped (contract migration) |
| Request-time takeover of a lapsed restore, restore lease release, Direct's restore quiet window | yes | gone; the reconciler takes over |
| Background writers' own lifecycle CAS as their only serialization | yes | kept as a filter, plus the lease (`idle_write`) |
| Lifecycle lease (`sandbox_lifecycle_leases`, epoch fence, worker epoch floor) | no | the one mechanism |
| Memory-drop seal token | a token on the row | a `suspend` operation on the lease, plus the token for the drop's own retries |
| Create rollback witnesses (`xmin`, `xid8`, `lifecycle_changed_at`) | yes | kept (remaining legacy) |
| Runtime-upgrade dispatch exclusion | a data predicate | kept, in settle's guard |
| Public-operation advisory keys, fork-source and orphan-observation advisory locks, `row_locks` | yes | kept (not lifecycle serialization) |

Counted as concepts a reader has to hold to know whether a lifecycle write
may land, main has 9: the allowlists, the stamp prelock transactions, the
restore token, the restore expiry and its request-time takeover, the
dispatch fence, the quiet window, the background CAS, the rollback
witnesses and the runtime-upgrade exclusion. This branch has 4: the lease
and its epoch, the background filters it wraps, the rollback witnesses and
the runtime-upgrade exclusion.

Tables: main has no lease table and carries the restore columns on
`sandboxes` and `sandbox_k8s_executions`. This branch adds one table
(`sandbox_lifecycle_leases`, 13 columns) and drops 4 columns and 2
constraints.

Raw SQL on `sandbox_lifecycle_leases` outside `lifecycle_lease.rs`: 9
statements in 8 production files (`suspend.rs`, `direct.rs`, `row_reads.rs`,
`wake.rs`, `create.rs`, `restore_lease.rs`, `memory_drop/restore.rs`, and
the portability crate's `pinnable.rs`), mostly a lease read joined into a
larger statement. Every other check goes through the lease module's
macros, whose SQL lives in `lifecycle_lease.rs`.

## Round trips, main vs this branch

Counted from the code for a successful, uncontended call, not measured. `A`
is an autocommit statement; a transaction counts `BEGIN`, its statements and
`COMMIT`. A check inlined in a statement costs nothing extra.

| Verb | Main | This branch | Change |
|---|---:|---:|---|
| Pause, resident resume | 1 | 1 | the result write opens and closes; no read first |
| Stop | 4 | 2 | the read + the result write, which opens and closes (a Direct stop opens in its route clear's transaction, one more statement) |
| Start, result phase | 4 | 3 | the read, the open inside the execution claim's transaction, closing settle (a Direct start re-reads its placement in the reservation's transaction, one more statement) |
| Wake or start of a sandbox already `started` or `paused` | the wake's own writes | +1 to +3 | the read; when a write opened, the open's statement and the gate's close when no final write closed it; on Direct, the open is a commit of its own before the node call, plus one placement re-read |
| Restore and wake outer completion | 4 | 1 | closing write, no prelock |
| Kubernetes restore, whole path | claim, dispatch fence, owner completion, outer completion | about −5 | +1 read, +1 open in the claim's transaction, −3 on the outer completion, the dispatch fence's transaction gone |
| Direct restore, whole path | claim, renewal, reservation, receipt, owner completion, outer completion | about −1 | +1 read, +1 open in the claim's transaction, −3 on the outer completion |
| Direct suspend | stamp + route clear + artifact write | +4 | the read; the open before the node call, a commit of its own; the settle closes; a fence assert in the route clear's and the artifact write's transactions |
| Kubernetes suspend | claim + 2 transactions with 2 prelocks | +5 | the read; the claim, one statement on main, becomes a transaction with the open; finalize closes; a fence assert in the artifact write's transaction |
| Delete | intent + finalize transactions | +2 | the read; the open in the intent's transaction; asserts inline, cascade closes |
| Plain create | unchanged | unchanged | the trigger inserts the lease row inside the create's own `INSERT` |
| Restoring create | unchanged | unchanged | the operation opens in the insert; the finalize closes it |
| Pooled create | claim transaction + post-wake update | +1 statement | the open, inside the claim's transaction; the post-wake update closes; a create that doesn't wait closes in one more autocommit |
| Background write | 1 | 1 | the lease check and the epoch bump run inside the statement |

The lease adds round trips but no commit: the read is a plain snapshot
read, and every open runs inside a transaction the operation already
commits, except a Direct suspend's and a Direct wake of a live resident's,
which open in a commit of their own before the node call. Round trips on a local connection cost far less than a durable
flush, which is what the earlier, separate acquire cost. What an open adds
beyond a plain update is the generation floor (two indexed `MAX` reads)
inside the same statement. A background write now also
updates the lease row (the bump), inside its own statement; that's a second
row write per background statement, all HOT.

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
current placement and is newer than the deadline the reconciler took over.
An expired operation whose only report is stale waits up to the lag bound
for one that can show the operation's effect (`awaiting_report` in the
tick), then quarantines if it still hasn't. Converge and roll back are one
`close_at_witnessed`, which only lands while the row, its placement and
its node report are still the ones the repair decided on. The reconciler
never writes `sandboxes.lifecycle` and never drives the node.

One clock: inside an operation, a new execution's generation is the
operation's epoch, or the next free one for a second execution in the same
epoch. An acquire or a takeover jumps the epoch past every generation the
sandbox has (`sandbox_lifecycle_generation_floor`, which locks the lease row
before it reads them). A sandbox's first execution is still generation 1.

## Attempt-scoped handles and bounded retries

Two invariants hold on top of this lifecycle on the
[`c2-on-c1`](../c2-on-c1/README.md#attempt-scoped-handles-and-bounded-operations)
branch, not on C1 itself:

- Every per-attempt external handle (a cross-node restore's transfer scope,
  the staging directory and receipts under it) is minted fresh for each
  attempt that pulls, never taken from the row. An old attempt's cancel or
  retire can't touch the current attempt's handle (the scope row records the
  operation's attempt, so a delayed older operation on a route that kept its
  attempt can't take a newer one's scope over), and the same attempt running
  again after its scope was cancelled pulls into a fresh scope, as on main.
- Every open operation has a deadline, and so does a run of them: with the
  default-off `SPACE_GOLDEN_LIFECYCLE_RETRY_HOLD` switch on, the gate holds
  a sandbox whose starts or restores have kept failing or rolling back for
  longer than one operation deadline: the next one's open refuses it, and
  the gate records the hold (`hold_exhausted_retries` over
  `sandboxes.failing_run`), so a client that retries Start can't keep the
  sandbox failing without bound.

## Migration story

Three migrations, expand then contract:

1. `20261224014306`: create `sandbox_lifecycle_leases`, the insert trigger,
   the fence and floor functions and the backfill procedure, in one short
   transaction.
2. `20261224014307`: backfill one row per existing sandbox. It runs outside
   a transaction, as one `CALL` of the procedure, which commits every 1000
   sandboxes and locks each batch `FOR KEY SHARE`. It's rerunnable and fails
   unless every sandbox ends with a lease.
3. `20261224014308`: the contract step. It drops the restore lease token,
   its expiry and their pair constraint from `sandboxes`, the dispatch fence
   columns and their check from `sandbox_k8s_executions`, and the token
   clearing from the restore trigger function.

Mixed versions. The first two migrations can ship before the code, and an
old binary against the expanded schema never reads or writes the lease: its
creates still get a lease row from the trigger, its deletes still cascade
it, and its lifecycle writes don't check it. The third can't: old binaries
read and write the columns it drops. So the rollout is:

1. Ship migrations 1 and 2.
2. Roll out this code. While old and new replicas run together, an old
   replica's lifecycle write can land while a new replica holds an
   operation open (main's behavior, with main's own guards on the old
   replica), and an old replica's restore claim still uses the token
   columns, which the new code ignores. The reconciler quarantines a row
   the facts can't explain instead of overwriting it.
3. Once no old binary runs, ship migration 3.

Rollback. Before migration 3, rolling back to main is safe for the rows it
touches: main ignores the lease rows, and a later roll-forward finds them
with whatever epoch they had, which only moves forward. The gap: an
operation a new replica left open, which an old replica then moved past,
reads after the roll-forward as neither its origin nor its target, and the
reconciler quarantines a healthy sandbox. A real rollout needs a
rollout-aware repair and mixed-version tests; this prototype has neither.
After migration 3, rolling the code back means first running its down
migration, which restores the columns empty, so a restore in flight at that
moment has no token the old code would recognize as its owner's.

Each down migration is only safe on a database no binary that needs the
dropped objects runs against.

## Deleted

Production files deleted:

- `crates/l30_storage/sandbox/store/src/action_stamp.rs`
- `crates/l30_storage/sandbox/store/src/restore_dispatch_fence.rs`
- `crates/l40_api/sandbox/lifecycle/src/stamps.rs`
- `crates/l40_api/substrate/kubernetes/src/restore_dispatch_fence.rs`
- `crates/l40_api/substrate/kubernetes/src/store/restore_dispatch_fence.rs`

Test files deleted: `action_stamp/tests.rs` and the Kubernetes store's
`restore_dispatch_fence_tests.rs`.

Functions deleted (a function name that no longer appears anywhere in the
diff's added lines): 41 in production code and 59 in tests. The production
ones by mechanism:

| Mechanism | Functions |
|---|---|
| Stamps and allowlists | `admits`, `admitted_values`, `stamp_action_lifecycle`, `stamp_started_after_start`, `stamp_pooled_post_wake`, `post_action_stamp`, `maybe_update_sandbox_lifecycle`, `maybe_mark_started_after_start`, `start_substrate`, and `StartSubstrate` with every use |
| Restore dispatch fence | `fence_unsent_user_restore`, `renew_unsent_user_restore_fence`, `take_over_unsent_user_restore`, `take_over_reverted_user_restore`, `release_reverted_user_restore_fence`, `clear_for_dispatch`, `holds_fence`, `lock_dispatch_ownership`, `activated_in_place`, `confirm_user_restore_dispatch`, `may_send`, `fence_ttl_secs`, `holds_restore_dispatch_fence`, `with_restore_dispatch_fence`, `from_enabled`, `is_enabled` and their `_in` variants |
| Restore lease token | `lock_restore_lease_token`, `release_user_restore_lease` (both stores), `restore_lease_token`, `release_lease_logged`, `park_or_release_after_restore_drop_failure`, `wake_failure_should_release_restore_lease` |
| Request-time restore takeover | `join_restore_takeover`, `restore_was_taken_over` |

The pooled post-wake allowlist (`POOLED_WAKE_FROM`) went in slice D, and
the additive prototype's modes, dual paths, open and close autocommits and
fence-on-every-write function went before slice A.

## Tests adapted or deleted

Deleted with the mechanisms they tested: the stamp allowlist sweeps, the
restore dispatch fence suite (15 tests and their helpers), the Kubernetes
takeover-and-join suite (`a_taken_over_restore_*`,
`a_takeover_creates_the_pod_its_dead_owner_never_created`,
`follower_losing_expiry_reclaim_keeps_original_budget_and_new_lease_hint`,
`wake_follower_reclaims_expired_restore_with_remaining_readiness_budget`),
`clean_redrive_failure_releases_restore_lease_for_immediate_retry`,
`abandon_unmaterialized_create_claim_is_fenced_by_restore_lease_token`,
the dispatch-fenced runtime-upgrade tests, and the aged fixtures that
lapsed a token or a fence.

Adapted:

- The lifecycle characterization sweeps now show settle's one terminal
  guard: the start, pause and pooled post-wake columns write over every
  live lifecycle outside an operation, and refuse every terminal or unknown
  one.
- Tests that seeded a restore by writing a token now claim it inside a
  restore operation (`open_restore`, `claim_user_restore`, `as_owner`,
  `close_owner_completed`, `close_owner_failed` in the store's test
  support), and tests of a lapsed restore age the operation's deadline
  instead of the token's expiry.
- Tests that wrote a lifecycle outside an operation while one was open now
  expect the `LF001` refusal, then take over or close the operation as the
  reconciler or the gate would.
- `runtime_upgrade_memory_drop` runs its restores through helpers that
  open an operation when none is open, join when one is, and close it
  unless the restore answered in flight; its expected message is now
  "without a user restore claim".
- New: the pooled create tests check that the operation closes
  `completed` after a settled wake or a create that doesn't wait, and
  `failed` after a failed prepare.

## Remaining legacy

- A plain create opens no operation. Its finalize and rollback keep their
  own CAS, and the rollback keeps its `xmin`, `xid8` and
  `lifecycle_changed_at` witnesses (`CreateRollbackDeleteClaim`,
  `claim_failed_create_for_delete`, `restore_failed_create_from_deleting`).
  Folding them into a create operation means running the multi-transaction
  rollback inside it; it's the next slice.
- Background writers keep their own lifecycle filters inside `idle_write`.
  They're no longer what serializes them, but they still say which rows a
  writer means to touch.
- The evacuation restore claim is fenced by its marker, not an epoch.
- The memory-drop seal keeps its token for the drop's own retries, beside
  its `suspend` operation.
- The runtime-upgrade dispatch exclusion stays a data predicate in
  settle's guard.
- Implicit wakes from runtime access (the spaced and port paths, a control
  verb's fallback wake) don't open an operation; their route reservation
  and restore claim refuse while one is open, but a Kubernetes recreate of
  a lost pod for a `started` sandbox (`ensure_pod_exists`) is unfenced.
- Nine raw statements on the lease table outside its module (above).

## API behavior changes vs main

Answers that differ from main's, to review before any adoption:

- An operation that meets another one open, or a hold, answers `409`
  naming it. Main lets most overlapping operations through to their own
  guarded writes.
- A refused pause or resume answers `409` when an operation is open or a
  hold is set; main answers `200` for every refused stamp ("Pause and
  resume, refused" above).
- A wake whose first write lost its open to a racing opener that then
  failed answers `409` "lease contended, retry"; main answers `500`, the
  failure of the claim it raced. The retry starts a fresh operation, which
  is the right client action. The pre-golden scenario
  `local.concurrent_restore_converges_to_one_execution` accepts that `409`
  in its `failed_post` phase.
- An operation whose body succeeded after a takeover of its epoch answers
  `409`, not the success the reconciler may be undoing.

## Review items still open

Two review passes ran on the replacement (the earlier rounds were on the
additive prototype). Between them they raised eight distinct items; four
were fixed, four stay open.

Fixed:

- A memory-drop seal could overwrite an operation that opened while it
  waited on the lease row: its lease test was a subquery that kept reading
  the snapshot from before the wait. The test now sits on the row the
  `UPDATE` writes, which PostgreSQL rechecks after the wait, and a test
  holds an acquire open while a seal queues behind it.
- A failed result write (after node work succeeded) was logged and dropped,
  so the gate closed the operation `Completed` with the row never moved.
  It's now retried once; if it still fails, the call returns an error and
  the operation is left open for the reconciler.
- The gate then closed that operation `Failed` anyway, because it only
  honored a closing write's marker on success. It now closes nothing when
  the marker is set, whatever the result, and a test covers it.
- A restoring create's finalize checked its epoch with a plain read of the
  lease row, so one that waited on a takeover could publish `started` from
  its snapshot. The owner check (`epoch_owns!`) now locks the lease row
  `FOR SHARE`, so a takeover and an owner's write serialize, and a test
  holds a takeover open while a finalize queues behind it.

Open:

- The contract migration ships with the code. Old binaries read and write
  the columns it drops, so a mixed-version rollout or a code rollback past
  it breaks restore claims. The rollout order in the migration story is
  the answer; this branch doesn't enforce it.
- There's no bridge for legacy ownership while old and new replicas run
  together: the backfill opens no operation for a sandbox an old replica
  holds by restore token or memory-drop seal, and an old replica doesn't
  check the lease. A real rollout needs a compatibility phase that honors
  both, with mixed-version tests.
- A control verb's fallback wake (a dormant sandbox's runtime client) runs
  its restore claim outside the gate. The claim refuses while an operation
  is open, but it doesn't open one, so a wake can acquire the lease while
  that restore runs. Listed under remaining legacy with the other implicit
  wakes.
- The reconciler has no default-off switch and runs in every API replica
  rather than in the cluster controller. Both are deliberate here and
  listed under limitations.

One gap the reviews didn't raise: when a substrate refuses a restore
because a detached memory drop is still running, the gate closes the
restore `Failed`. The drop loses its epoch, and the next wake redrives the
sandbox from the facts. No state is lost, but the drop's work is wasted
and the caller sees a failure it could have waited out.

## Results

Line counts at the final head against `a229e69e8f` (added, deleted, net):

| Kind | Files | Added | Deleted | Net |
|---|---:|---:|---:|---:|
| Production | 101 | 8507 | 3453 | +5054 |
| Tests | 148 | 7682 | 4881 | +2801 |
| Test harness | 6 | 348 | 2 | +346 |
| Migrations | 6 | 298 | 0 | +298 |
| Build files | 22 | 201 | 14 | +187 |
| Docs | 4 | 795 | 1 | +794 |
| Total | 287 | 17831 | 8351 | +9480 |

Production grows by about 5050 lines net: the lease module, the gate and
the reconciler, against about 3400 lines of guards deleted. About 1400 of
those came with opening at the first write, which threads the pending
open through each operation's first transaction. The new
crate (`golden-lifecycle`: states, classifier, graph) is in those numbers.

Gates at the final head, on a Linux/KVM Kind bench:

- `cargo nextest` across the 18 packages the change touches, at the
  final head: 8634 passed, 3 skipped, 0 failed.
- Clippy with `-D warnings`: clean. The architecture check: clean.
  `cargo fmt --check`: clean apart from one file this branch doesn't touch.
- Migration version checks and squawk (PostgreSQL 17) on the three up
  migrations: no issues.
- Latency and throughput against main: a regression, past the kill line
  (p99 +5%, throughput −5%). Synthetic load at the database level
  (PostgreSQL 16, synchronous commit on, fdatasync about 0.9 ms), medians of
  three interleaved runs, this branch at `72f3d6b628` against main at
  `a229e69e8f`. Details are in the perf section below.
- Kind end-to-end and incident replays, at `47f5918569` on a Kind stack
  rebuilt at that commit, all pass:
  - `generation_is_epoch`: generations 1, 4, 7 over two suspend and restore
    cycles (suspend epochs 3 and 6, restore epochs 5 and 8). Each restore's
    execution takes an epoch after its suspend's. Background writes take
    epochs too, so the scenario checks that the generation lies between
    the suspend's epoch and the lease's epoch after the restore; the
    database tests pin the equality.
  - `held_operation_is_repaired`: while an operation is left open on the
    lease (epoch 3), a suspend gets `409`. Past its deadline the reconciler
    takes it over and rolls it back (epoch 4), then a suspend and a restore
    each take a new epoch (5 and 7), and nothing is left open or held.
  - `reconnect_after_suspend_rollback`: a suspend that fails before or
    after backup registration rolls back to the running VM, and the lease
    settles.
  - `concurrent_restore_converges`: 20 concurrent connects to a suspended
    sandbox all get 200, and so do 20 more after its pod vanishes, with
    one new generation (executions 1, 4, 7, one running). At `feea041575`
    the pod-vanished phase got one `409` from a wake that lost its open to
    a racing opener; `47f5918569` answers that caller from the winner, and
    the final head only from the same wake, open or closed (see
    Limitations). Kind wasn't rerun at the final head. The API pods restart during the scenarios, so whether
    that path ran in the passing run isn't in the logs.
  - `interrupted_cross_node_restore`: killing the sandbox manager mid-download
    of a cross-node restore leaves a retry that lands on the destination
    with the payload intact.
  - The census after each scenario: one row, nothing open, held or expired.

## Performance against main

Throughput (successful ops per second):

| Load | Main | This branch | Change |
|---|---:|---:|---:|
| Disjoint sandboxes, 64 workers | 5742 | 4804 | −16.3% |
| Disjoint sandboxes, 1 worker | 171 | 138 | −19.1% |
| 600 s sustained, 64 workers | | | −16.5% |
| Hot sandboxes (overlapping ops) | | | −18% to −25% |
| Create only, 64 and 256 workers | | | −1.0%, −3.3% |

Part of the hot-sandbox drop is the gate refusing overlapping operations
with a 409, which main lets through.

Latency in ms (p50 / p99), open loop at 2500 ops/s, where neither side
queues:

| Verb | Main | This branch |
|---|---:|---:|
| Create | 12.92 / 14.91 | 13.54 / 16.23 |
| Stop | 4.31 / 5.71 | 6.58 / 7.87 |
| Start | 8.95 / 10.53 | 11.09 / 13.11 |
| Pause | 2.37 / 3.14 | 4.44 / 5.81 |
| Resume | 2.37 / 3.17 | 4.44 / 5.78 |
| Suspend | 8.56 / 9.89 | 11.00 / 13.65 |
| Restore | 13.87 / 16.07 | 16.51 / 18.75 |
| Delete | 6.66 / 9.37 | 9.20 / 12.08 |

Closed-loop p99 at 64 workers: stop +28%, start +21%, pause and resume
+84%, suspend +29%, restore +11%, delete +27%, create +0.7%.

Measured round trips per op, one worker (main → this branch): stop 5 → 3,
start 12 → 11, restore 18 → 16, pause and resume 1 → 2, suspend 14 → 15,
delete 14 → 15, create 11 → 11.

Those numbers are for the branch before the open moved into the first
write. Why it regressed: every gated operation paid a flat 1.0 to 1.3 ms
at p50, even where round trips fell. Statement time on the server added
only 0.1 to 0.2 ms; the rest was the acquire's own synchronous commit, a
durable flush main doesn't have before the operation's first write. The
cost wasn't the extra checks but the separate commit that opened the
operation.

The fix is "Opening at the first write": the gate reads the lease instead
of opening it, and the open lands in the operation's first write's
transaction. Commits per successful operation, from the code:

| Verb | Main | Before the fix | Now |
|---|---:|---:|---:|
| Pause, resume | 1 | 2 | 1 |
| Direct suspend | main's | main's + 1 | main's + 1 (opens before its node call) |
| Direct wake of a live resident, or one that adopts a live record | main's | main's + 1 | main's + 1 (opens before its node call or the adoption) |
| Every other gated verb | main's | main's + 1 | main's |

No commit runs with `synchronous_commit = off`; the epoch stays durable.
The read the gate runs first costs a round trip but no flush, and an open
inside a transaction is one more statement there. The Kubernetes suspend
claim, one autocommit statement on main, becomes a transaction of two
statements when it opens. A rerun against main is pending.

The reconciler ran clean under load: 0 errors and 0 repairs over 61 ticks
per 600 s run, tick p50 34 ms. Its census flagged 245 problem rows per run,
the same in every run. They come from the benchmark's seeding, not a
classifier gap. The harness never writes a node report
(`sandbox_observed_states`), and its seeded mix is 20% `started` and 5%
`paused`. The first tick runs as the run starts, and its census window
(the 1000 most recently changed rows, `scan_limit`) is still seeded rows,
whose last change is older than the lag bound. A `started` or `paused`
row the node doesn't report is `Diverged` with `operator_hold`, which is
the right answer for a running sandbox no node knows about: about a
quarter of 1000, the same rows every run. Later ticks see rows the load
just changed, which are inside the lag bound (`converging`).

## Simplification scorecard

| Measure | Main at `a229e69e8f` | This branch |
|---|---:|---:|
| Concepts that decide whether a lifecycle write may land | 9 | 4 |
| Lifecycle serialization mechanisms | 6 (allowlists, stamp prelocks, restore token and expiry, request-time takeover, dispatch fence, quiet window) | 1 (the lease) |
| Lifecycle allowlist tables | 3 | 0 |
| Lifecycle tables and columns | 4 columns, 2 constraints on `sandboxes` and `sandbox_k8s_executions` | 1 table (13 columns) |
| Production files deleted | | 5 |
| Functions deleted (production, tests) | | 41, 59 |
| Stop, start round trips | 4, 4 | 2, 3 |
| Restore and wake outer completion round trips | 4 | 1 |
| Pause, resident resume round trips | 1 | 1 |
| Commits the lease adds to an operation | | 0 (1 for a Direct suspend or a Direct wake of a live resident) |
| Flags or modes | | 0 |

## Limitations

- A caller's deadline refuses an open that lands late, but doesn't cut
  short the wait for it: an open queued behind another transaction's lock
  on the sandbox or lease row waits for that transaction, as a write on
  main does. Opening transactions don't make node calls, so that wait is a
  transaction's length, not an operation's. The old up-front acquire
  returned at the deadline instead.
- A refused pause or resume reads the lease after its write matched
  nothing to decide between 409 and 200, in a statement of its own. An
  operation that closes in between turns a refusal into a 200 (main's
  answer for every refused stamp); one that opens in between turns a
  lifecycle refusal into a 409.
- A joinable wake (a restore or a resident wake) whose own first write
  loses the open to a racing opener can't rerun: its operation has
  already been consumed. Before it answers 409 it checks the winner by the
  rule a waiting caller joins by: the same wake kind with the same join
  key. If the winner is still open it joins that epoch and answers with
  the winner's success when it finishes started inside the caller's join
  budget. A winner that already closed is checked by the join key the
  lease keeps, bound to the epoch it opened (`op_key_epoch`, which no
  other bump sets), though not by kind: the key names the action, so a
  closed wake with the same key that started the sandbox, with no bump
  since, answers. A different operation, a winner that fails, or one that
  outlasts the budget leaves the 409, which a retry clears.
- The worker floor is an admission check with an in-memory floor, not a
  fence at the node's mutation point. A floor lives 15 minutes past its
  sandbox's last fenced call, and a sandbox-manager restart forgets it; the
  database fence still refuses a late call's writes.
- An operation whose request is cancelled mid-flight leaves its lease open
  until the deadline, when the reconciler repairs it, unless it's a wake,
  whose redrive closes it. The redrive waits, within its budget, for an
  open still committing on another connection (a detached wake's claim),
  or still resolving on another task, rather than taking it for rolled
  back; one budget bounds that wait and the completion after it. A cancelled operation that hasn't opened yet
  can't open later: its detached work (a Kubernetes wake's coalesced
  owner) is refused at its first write and the sandbox stays where it was.
  One whose detached open is already in flight when the request is
  cancelled lands it, and that lease stays open until the deadline, when
  the reconciler converges it. With the request-time takeover gone, a crashed
  restore owner blocks its sandbox for up to the deadline plus a reconcile
  interval.
- Every API replica runs a reconciler, always on. The repo's rule is that a
  new background behavior ships behind a default-off flag. The maintainer
  asked for this replacement to have no flag and no off mode, so that's a
  deliberate exception here; turning the reconciler off would leave expired
  operations open until an operator steps in. Running it on every replica
  is safe (a takeover is a conditional write), but the replicas repeat the
  same scans. A real version belongs in the cluster controller.
- The migrations and the code that uses them land on one branch, where the
  repo's own rules want separate PRs, and the contract migration ships with
  the code instead of after it. That's fine for a fork prototype, not for a
  real rollout.
