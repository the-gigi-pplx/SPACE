# Golden lifecycle: one lease, one classifier

A prototype that joins two ideas for SPACE's sandbox lifecycle:

- Golden states. A sandbox is golden when every layer that records it
  agrees on a steady state and no operation is open. Two deviations are
  legal for a bounded time: an open operation inside its deadline, and
  eventual-consistency lag while a node report catches up. Anything else is
  a problem, and every problem maps to exactly one repair.
- One lifecycle lease with a fencing epoch. Every lifecycle operation
  (start, suspend, restore, resume, pause, stop, delete) opens through one
  conditional write that bumps a per-sandbox epoch. A write that carries an
  older epoch is stale and matches nothing.

## Assumption challenged

Today each lifecycle path guards itself: its own compare-and-set on
`sandboxes.lifecycle`, its own retry and backoff, and its own sweeper that
notices when an operation got stuck. The assumption is that per-path guards
are enough, and that a cross-cutting lease would be one more moving part.

The prototype tests the opposite: that one lease per sandbox, opened by one
conditional write, can carry all of these at once, so that

1. two operations on one sandbox can't both run (the second is refused
   before it starts);
2. an actor that lost its operation to a takeover can't overwrite the
   result (its writes carry a stale epoch);
3. one classifier over (stored row, node report, open operation, hold)
   names every sandbox as golden, converging (with a deadline) or a
   problem, and the problem cells partition into converge, roll back and
   quarantine;
4. an operation past its deadline always ends in a golden state or a
   quarantine an operator must clear, never in a silent limbo.

## What's here

| Layer | Path | What it does |
|---|---|---|
| Domain (pure) | `crates/l20_domain/golden/lifecycle` | Golden states, each operation as a graph of sub-operations with origins, transitional and target states (`graph`); the lease vocabulary and a reference model of it (`lease`); the classifier and its repair table (`classify`). No I/O. |
| Schema | `db/postgres/20261224014306_sandbox_lifecycle_leases.*.sql` | One additive table, `sandbox_lifecycle_leases`: the epoch, the open operation (all-or-none columns), the last outcome and an operator hold. Cascades with its sandbox. |
| Store | `crates/l30_storage/sandbox/store/src/lifecycle_lease.rs` | `acquire` (one upsert that bumps the epoch and opens the operation, or reports busy/held/not found), `close`, `close_at` (a close that only lands while the row rests at a given state), `quarantine`, `take_over`, `clear_hold`, `write_lifecycle_fenced` (a `sandboxes.lifecycle` CAS that only lands while the epoch is current; the fencing primitive an owner's in-operation writes would use), and the reconciler's `census` and `expired` scans. |
| API | `crates/l40_api/control/plane/src/golden_lifecycle.rs` | The config flag, the action → operation mapping, and `Gate::guard`, which wraps each lifecycle delegate (actions, connect-time wake, delete). |
| Reconciler | `crates/l40_api/control/plane/src/golden_lifecycle/reconciler.rs` | A periodic task in the API: classifies every leased sandbox, logs the census, and takes over each expired operation to converge it, roll it back or quarantine it. |
| Fencing token | `crates/l10_foundation/fencing/token` | A task-local `(sandbox, epoch)` token. An operation runs inside its scope, and the store writes and node RPCs below it read the token and carry it. Detached work re-enters the scope explicitly. |
| Fence (schema) | `db/postgres/20261224040000_sandbox_lifecycle_fence.*.sql` | `sandbox_lifecycle_fence_holds(sandbox, epoch)`, which a fenced write adds to its `WHERE`, and `sandbox_lifecycle_fence_assert`, which raises `LF001` for writes with no row count to report through. Plus `op_key` and `op_key_epoch`, which let an engine retry reuse its epoch. |
| One clock (schema) | `db/postgres/20261224230000_sandbox_lifecycle_generation_floor.*.sql` | `sandbox_lifecycle_generation_floor(sandbox)`, the floor a new or bumped epoch takes: one past every execution generation the sandbox has. It locks the lease row before it reads them. |
| Worker floor | `crates/l40_api/sbx/mgr/server/src/service/lifecycle_epoch.rs`, `crates/l40_api/node/api/client/src/connected.rs` | The node API client puts the token on each lifecycle RPC. sandbox-manager keeps the highest epoch it has admitted per sandbox and refuses a lower one with `FAILED_PRECONDITION`. |
| KinD scenarios | `space_smoke/golden_lifecycle.py`, `space_smoke/scenarios/local_golden_lifecycle_*.py` | Typed, manual-tier scenarios that flip the flag, read the lease table and replay lifecycle races on the stack. |

## The flag

`SPACE_GOLDEN_LIFECYCLE`, default `off`, read wherever a `SandboxController`
is built. On the full stack that's two deployments: the API, which runs the
reconciler, and the cluster controller, whose public-operation executor runs
the lifecycle delegates the gate wraps. Set it on both.



- `off`: no lease is read or written and the reconciler doesn't start. The
  API behaves exactly as it does without the prototype.
- `shadow`: every lifecycle operation opens and closes a lease and the
  reconciler runs, but a refused lease only logs a warning and the
  operation runs anyway.
- `enforce`: a refused lease fails the operation with a conflict before it
  starts, and a lease store error fails it as unavailable. A synchronous
  caller sees `409` or `503`. Through the public API, the request is
  accepted (`202`) and the operation ends `failed` with
  `terminal_error_code: conflict`, because the gate runs in the executor.
  One exception: a wake that finds the same wake open (concurrent connects
  to one suspended sandbox) waits for it and answers with it, up to the
  operation deadline, instead of failing.

Tuning, all whole seconds: `SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS`
(default 300), `SPACE_GOLDEN_LIFECYCLE_RECONCILE_INTERVAL_SECS` (10),
`SPACE_GOLDEN_LIFECYCLE_LAG_SECS` (60).

## How the pieces fit

Opening an operation is one statement: an upsert on
`sandbox_lifecycle_leases` that only takes effect if no operation is open
and no hold is set, bumps `epoch`, and records the kind, owner, origin and
deadline. Its `RETURNING` hands the caller the new epoch. A loser reads the
row once to say why (busy with which operation, held for what reason).

Closing writes the outcome under the epoch the opener got. If the reconciler
took the operation over in between, the epoch moved, the close matches no
row, and the API logs `stale epoch, completion rejected`; the reconciler's
repair stands.

In `enforce`, the operation itself runs fenced at its epoch. The gate wraps
the delegate in a fencing-token scope, and each in-operation lifecycle write
in the sandbox store adds `sandbox_lifecycle_fence_holds($id, $epoch)` to
its `WHERE`: the wake claim and completion, the suspend intent, record and
finalize, the restore lease claim, end and completion, the direct restore's
claim, completion and reverts, action stamps, and delete. That function reads
the lease row `FOR SHARE` and holds only while the epoch is still the
lease's. A write whose caller already locked and re-checked the row, so it
has no row count to report a refusal through, calls
`sandbox_lifecycle_fence_assert` first, which raises `LF001` and aborts the
transaction. Either way, a superseded actor's write matches nothing, which
its caller already reads as "another writer won". A takeover's upsert waits
on the `FOR SHARE` lock, so a write that passed the fence commits before the
epoch moves. A NULL epoch (the flag off or in shadow, a sweeper, an older
caller) always passes, so every path outside the gate is unchanged.

The token also crosses the node boundary. The node API client's interceptor
sends it as `x-space-fencing-token: <sandbox>:<epoch>` on each lifecycle
RPC, and sandbox-manager refuses a call below the highest epoch it has
admitted for that sandbox with `FAILED_PRECONDITION`, before it runs. That's
an admission check with an in-memory floor, so the database fence is still
what refuses the writes. Detached work an operation spawns (the k8s suspend
continuation, the wake redrive, the direct substrate's lease release)
re-enters the scope explicitly, since a task-local doesn't follow a spawn.

An engine retry of the same public operation reuses its epoch. `acquire`
records the operation ID as `op_key` with the epoch it opened
(`op_key_epoch`). A retry whose last attempt closed `failed` reopens at
that epoch instead of bumping it, as long as nothing else has opened since.
Every other outcome (a takeover's included) and any other opener still bump
it, and a release without the column bumps
the epoch past `op_key_epoch`, so a later retry can't reuse an epoch it
didn't open.

`write_lifecycle_fenced` is the same CAS as a standalone store call, which
the lease tests use as the owner's write. The reconciler itself never
writes the sandbox row.

For an expired operation, the reconciler takes it over first (bumping the
epoch), then re-reads that sandbox's facts and compares them against the
operation's graph:

- the row rests at the target and the node agrees (the owner finalized but
  never closed the lease): converge, which closes the lease as `converged`;
- the row and the node still rest at the origin (nothing happened, or the
  owner's own compensation already ran): roll back, which closes it as
  `rolled_back`;
- anything else, including every transitional row: quarantine, which sets
  `hold_reason`, after which every operation is refused until an operator
  clears it.

A transitional row is never repair evidence, in either direction. Moving it
forward would skip steps only the owner's final write evidences (a
suspend's committed snapshot); moving it back could undo durable side
effects the row doesn't show (a suspend's artifact committed while the row
still says `suspending`, a direct restore's source window). The existing
sweepers and compensations own those rows.

Converge and roll back are a single `close_at`: it closes under the
reconciler's epoch only while the row still rests at the state the repair
read, checked and locked in the same statement. If the row moved, the repair
quarantines instead.

What a newer release wrote stays out of the way. `acquire` only opens from
a lifecycle this release knows, so it never commits a lease whose origin it
can't read back; on any other it reports the row unreadable, which
`enforce` refuses with `503` instead of passing it through as not found. The `expired` scan filters on known kinds and origins in
SQL, so a page of foreign leases can't starve the repairs behind it. The
census keeps reporting such rows as unreadable instead of failing.

## What's proven

Unit and property tests in the domain crate:

- every operation graph keeps its structural rules (one opening root, no
  duplicate steps, dependencies only on earlier steps, no user-visible step
  waiting on an async tail, a transitional state that's really transient),
  and `validate` rejects a graph that breaks each one;
- a wake resolves to exactly one operation that opens from the stored state;
- an exhaustive sweep over every combination of stored state, node report,
  open operation, hold and clock position (111,780 cases) checks that golden
  cells have no open operation, no hold and an agreeing node; an open
  operation converges until its deadline and is a problem after; every
  expired operation has exactly one repair and it carries the epoch; a
  converge or roll back only ever comes from a row already resting at its
  state, so every transitional row quarantines; evidence for the target and
  for the origin never both hold; unknown facts
  never produce a convergent repair; a hold wins over every other fact; node
  lag converges within its bound and diverges after;
- the lease reference model, under random interleavings of several actors,
  never has two operations open at once and never accepts a close or write
  under a superseded epoch.

Postgres tests (testcontainers) for the store:

- each opened operation bumps the epoch, and a second acquire while one is
  open is refused as busy;
- concurrent acquirers on one sandbox have exactly one winner per round;
- a takeover fences the superseded actor: its close and its fenced
  lifecycle write match nothing;
- a fenced write holds off a concurrent takeover until it commits;
- a quarantine refuses every operation until it's cleared;
- missing and deleted sandboxes open nothing, an unknown-lifecycle sandbox
  is refused as unreadable with nothing committed, and leases cascade with
  their sandbox;
- the census and expired scans feed the classifier the right facts; the
  census keeps an unreadable row apart instead of failing, and the expired
  scan skips it even when it's the oldest, so a one-row page still holds a
  repairable lease;
- `close_at` finalizes only under the current epoch and only while the row
  holds the given state;
- a differential test drives random sequences of acquire, close, take
  over, quarantine and clear-hold from several actors against both the real
  table and the reference model and requires them to agree step by step.

API tests (testcontainers):

- the flag defaults off and parses `shadow` and `enforce`, rejecting other
  values;
- every lifecycle action maps to one operation, and a wake resolves to the
  start, resume or restore its stored state allows (a wake on a `restoring`
  row goes through the restore lease, so it can't bypass a busy lease or a
  hold);
- `off` never writes a lease;
- in `enforce`, a second operation while one is in flight gets `409` and
  never runs, unless it's the same wake, which joins the one in flight; in
  `shadow` it runs and the refusal is logged;
- in `enforce`, an operation on a lifecycle a newer release wrote gets `503`
  and never runs, and no lease is committed;
- the stale-writer case end to end: an in-flight suspend outlives its
  deadline with the row still `started`, the reconciler takes it over and
  rolls it back at epoch 2, the
  API's late completion at epoch 1 changes nothing, and the next operation
  opens at epoch 3;
- an expired suspend whose owner finalized the row converges (the lease
  closes as `converged`); one whose node is half-way is quarantined and
  refuses the next operation;
- a repair decides from facts read after its takeover: when the old owner
  moves the row on after the scan, the repair quarantines instead of
  rolling back on the stale picture.

## How to run

Unit and DB tests (Docker is needed for testcontainers):

```bash
cargo nextest run \
  -p pplx-space-golden-lifecycle \
  -p pplx-space-sandbox-store \
  -p pplx-space-control-plane \
  -p pplx-space-db-test-fixtures \
  -E 'test(golden) | test(lifecycle_lease)'
```

On the KinD stack (`infra/space/kind/scripts/up.sh`), set the flag on both
deployments and grep both for `golden lifecycle:`:

```bash
for d in space-api space-cluster-controller; do
  kubectl --context kind-<cluster> -n space set env deployment/$d \
    SPACE_GOLDEN_LIFECYCLE=enforce \
    SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS=60 \
    SPACE_GOLDEN_LIFECYCLE_RECONCILE_INTERVAL_SECS=5
done
```

The stage 2 scenario below drives the public API with `curl` and plays the
second actor with `psql` in the Postgres pod.

## Results

Stage 1 (code and tests), on the build box:

| Suite | Tests | Result |
|---|---|---|
| `pplx-space-golden-lifecycle` (domain, incl. 111,780-case sweep) | 18 | pass |
| `pplx-space-sandbox-store` lease tests (Postgres) | 10 | pass |
| `pplx-space-control-plane` `golden_lifecycle` tests (Postgres) | 9 | pass |
| Full suites of the three touched crates plus the DB fixtures, flag off | 1583 | pass, no regressions |

`cargo fmt --check`, `cargo arch`, squawk and the partial-index guard pass on
the new migration, and clippy with `-D warnings` finds nothing in the new
code (the base already carries one dead-code error in the sandbox
controller, so the final run allows `dead_code`).

Two Codex review passes ran over the branch.

The first found four issues, all fixed with a test each: converging a
suspend from a transitional row without evidence of its snapshot; wakes on
`restoring` rows bypassing the gate; repairs deciding from facts read before
the takeover; and one unreadable row failing a whole scan. A fifth, that the
reconciler belongs in the cluster controller rather than every API replica,
is a limitation below.

The second found six:

- Rolling a `suspending` row back could undo a committed artifact, and
  rolling a `restoring` row back bypasses the direct restore's source-window
  guard. Fixed by never writing the sandbox row from the reconciler: a
  transitional row quarantines.
- `acquire` committed a lease before parsing its origin, and unreadable
  expired leases could fill the scan's page. Fixed in SQL, each with a test.

A third pass over that fix found that an unknown lifecycle then read as
"not found", which `enforce` lets through; `acquire` now reports it as
unreadable, and an API test checks `enforce` refuses it.
- A wake or start on a `started` row (implicit recovery) stays ungated, and
  the census's full-table sort isn't index-backed. Both are limitations
  below.

### Stage 2: the KinD stack

The OSS KinD stack ran on a Linux/KVM Kind bench: 6 nodes, Kubernetes
substrate, branch head `920891bd49`. `enforce` was on, with a 60s operation
deadline and a 5s reconcile interval, on both `space-api` replicas and both
`space-cluster-controller` replicas. Every step drove the public API (`/v1`).
The second actor in the stale-writer and concurrency cases was a `psql`
session writing the lease table, the way another replica would.

| Case | What ran | What happened |
|---|---|---|
| Golden path | create, then suspend, restore, stop and start | Each operation opened a lease in the cluster controller, bumped the epoch (1 to 4) and closed it `completed`. The lifecycle went `started → suspended → started → stopped → started`. |
| Concurrent actors, through the engine | suspend and stop posted at the same moment | Both were accepted. The public operation engine already serializes a sandbox's operations, so the stop's lease opened 15ms after the suspend's closed, and the gate never saw an overlap. The stop then failed for its own reason (the sandbox was suspended). The engine retried it 16 times, and each retry opened and closed a fresh lease (epochs 6 to 21). |
| Concurrent actors, two owners | Another actor holds an open `stop` (epoch 3), then a suspend arrives | The gate refused it before it ran: the operation ended `failed`, `terminal_error_code: conflict`, "sandbox ... has a stop operation open at epoch 3". A close under the stale epoch 2 matched 0 rows. Once the other actor closed under epoch 3, the next suspend opened at epoch 4 and completed. |
| Stale writer | A suspend is in flight (epoch 23) when another actor takes it over (epoch 24, 20s deadline) | The suspend itself finished, but its completion was refused: `golden lifecycle: stale epoch, completion rejected` (epoch 23), and the lease stayed open under 24. After the deadline, an API replica's reconciler took it over (`superseded: 24, epoch: 25`). The row and node rested at the target, so it converged to `suspended` with `last_outcome = converged`. |
| Rollback | An expired suspend (epoch 27) on a row still at its origin, `started` | Takeover at epoch 28, `repair: roll_back`, `to: started`, `last_outcome = rolled_back`. The row wasn't written. |
| Quarantine | An expired suspend (epoch 29) on a row set to `suspending` | Takeover at epoch 30, then `golden lifecycle: quarantined` with "expired suspend: facts show neither target nor origin". The row stayed `suspending`. The next suspend ended `conflict`, "held for an operator". After an operator cleared the hold, a suspend opened at epoch 31 and completed. |
| Delete | Delete through the API | The delete opened a lease, and the lease row cascaded with the sandbox (0 rows left). |
| Regression | `scripts/tests/smoke-kind-e2e.sh` with `enforce` on | Pass (create, file round trip, delete). |

Across the run, the two services logged 31 `lease opened` and 27
`lease closed` lines. The 4 opens without a close are the three deletes
(whose lease goes with the row) and the one rejected completion. They also
logged 3 takeovers, 2 repairs, 1 quarantine, 2 refusals and 1 rejected
completion. Nothing logged `lease unavailable`, `lease close failed`,
`tick failed` or `unreadable row skipped`. At the end, the lease table held
no rows, no open operations and no holds.

Stage 2 findings:

- The gate has to be on in the cluster controller. That's where the
  public-operation executor runs lifecycle operations. With the flag only on
  the API, every operation ran ungated and the table stayed empty.
- The operation engine already serializes per sandbox, so the gate's
  refusal only matters across actors outside the engine: another replica's
  sweeper, a direct substrate call, or an operator. The two-owner case is
  the one that exercises it.
- Engine retries churn epochs, one per attempt. That's harmless, since the
  epoch is a fencing counter, not a version anyone reads, but a real version
  would hold one lease across an operation's retries.
- A conflict from the gate surfaces through the engine with the progress
  message "sandbox create conflicted", whatever the operation was. That's
  the engine's existing conflict mapping, not this branch.

### Stage 2 hardening: fencing, replays and metrics

The hardening pass, still on the KinD stack, closes the stale-writer gap
the first stage 2 run left open, replays lifecycle races as typed KinD
scenarios, and measures the branch against an unmodified base on the same
bench.

Tests that a late actor's in-operation write is refused:

| Test | What it shows |
|---|---|
| `in_operation_writes_refuse_a_stale_epoch` (store, Postgres) | After a takeover, each fenced store write under the old epoch matches nothing or fails with `LF001`, and the row keeps the newer actor's state. Under the current epoch, the same writes land. |
| `a_passed_fence_holds_off_a_takeover_until_commit` (store) | A takeover started after a write passed the fence waits for that write's transaction, then bumps the epoch. |
| `enforce_refuses_a_late_actors_in_operation_write` (control plane) | An operation through the gate whose lease is taken over mid-flight can't land its own lifecycle write afterwards. |
| `the_fence_passes_the_current_epoch_and_is_off_in_shadow` (control plane) | In `shadow` the operation runs unfenced, so the flag's rollout order is safe. |
| `a_call_from_a_superseded_epoch_is_refused` (sandbox-manager) | A lifecycle RPC below the sandbox's floor gets `FAILED_PRECONDITION`. An unfenced call is admitted and leaves the floor alone. |
| `the_channel_interceptor_carries_the_callers_fencing_token`, `a_fenced_caller_carries_its_token_and_an_unfenced_one_carries_none` (node API client) | The token rides on the RPC only inside a fenced scope. |
| `spawned_work_is_unfenced_unless_it_re_enters_the_scope` (fencing token) | Detached work doesn't inherit a token by accident. |
| `a_failed_operations_retry_reuses_its_epoch`, `a_retry_of_a_failed_operation_keeps_its_epoch`, `a_retry_never_reuses_an_epoch_an_older_release_opened` | An engine retry reuses its epoch, and a mixed-version bump (the previous release's acquire SQL, run verbatim) stops a later retry from reusing it. |

The seven touched Rust packages pass in full under `cargo nextest` (4,228
tests), as does `pplx-space-substrate-kubernetes` (1,152). Clippy with
`-D warnings` is clean on the touched crates apart from one dead-code
warning the base already carries, and the smoke package's Python tests pass
(866, 1 skipped). A Codex review of the fencing commit found six gaps: the
interceptor on connected clients, scopes on three detached paths, delete's
fence, and the retry key's epoch binding. All six are fixed, with tests.
At the join fix (`505d44fda4`), `pplx-space-control-plane` passes in full
(1,265 tests, including the four join tests), and clippy with `-D warnings`
and `cargo fmt --check` are clean.

#### Scenarios

Four manual-tier typed scenarios, run by name with
`scripts/tests/smoke-kind-typed.sh <id>`. Each builds on a public scenario
that already exists for the same behavior with the gate off, turns
`enforce` on for its body, and adds lease checks.

| Scenario | Race it replays | Lease claims | Result |
|---|---|---|---|
| `local.golden_lifecycle_reconnect_after_suspend_rollback` | An idle suspend whose acknowledgement is lost, then one that fails before it registers a capture, each rolled back on the worker, with a reconnect after each (`local.ecw_reconnect_after_suspend_rollback`) | Every reconnect resumes the same guest, and the lease settles with nothing open, expired or held | pass (54s): both reconnects resumed the same guest, and the lease ended at epoch 2, `completed` |
| `local.golden_lifecycle_concurrent_restore_converges` | Twenty connects to a suspended sandbox across two or more API replicas, then twenty after its pod is deleted (`local.concurrent_restore_converges_to_one_execution`) | Each race makes exactly one new execution, and the lease settles at a later epoch | First run failed: one execution and one pod, but 19 of 20 callers got `409` (see below). With the join fix: pass (53s). All 20 callers got `200` in both races, and each race made one execution (generations 2 and 3) and one lease epoch (2 and 3) |
| `local.golden_lifecycle_interrupted_cross_node_restore` | A restore onto another node with sandbox-manager killed mid-download, as a drain's evacuation can leave one (`local.interrupted_streamed_restore_retries_with_new_scope`) | The retry gets the lease and lands on the destination with data intact, and nothing is left past its deadline or held | pass (67s): the kill left a partial, unpublished instance under the first scope. The retry took a new scope, landed on the destination with the payload digest intact, and closed the restore at epoch 2 (the suspend was epoch 1) |
| `local.golden_lifecycle_mode_rollback` | The flag moving `enforce`, `off`, `shadow`, `enforce` with an operation left open (a dead actor's lease) | Described below | pass (6.7 min) |

The concurrent race's first run failed, and the failure is a real gap in
the gate, not in the harness. Convergence held (one new execution, one
pod), but 19 of the 20 callers got `409 Conflict` ("a restore operation
open at epoch 2") instead of `200`. With the gate off, those callers join
the one restore in flight. In `enforce`, the gate refused every wake that
found the lease open, including a wake of the same kind, so racing
connects turned into errors. The fix: in `enforce`, a wake (start, resume
or restore) that finds the same wake open waits for that epoch to close,
polling the lease with a backoff from 50ms to 250ms for up to the
operation deadline. If the row reached `started` with nothing open and no
hold, the wake runs fenced at the epoch the joined wake closed under. It
writes nothing on a started sandbox, and if another operation opens first,
its writes match nothing. If the joined wake failed or was rolled back, or
another operation opened, the wake goes back to the lease: it opens the
next epoch itself or is refused. A wake that loses the lease's write race
retries up to three times instead of returning `409`. Any other kind is
still refused at once, and so is a join that outlives the deadline.
`shadow` doesn't wait. A Codex review of the first cut found that it ran
the joiner ungated even when a newer operation had opened, and that the
deadline didn't bound its retries. Both are fixed. Four control-plane
tests cover the join:
`a_wake_joins_the_same_wake_open_and_answers_when_it_lands` (start, resume
and restore), `a_joined_wake_that_fails_hands_the_lease_to_the_joiner`,
`a_joiner_doesnt_run_past_a_newer_operation` and
`a_join_gives_up_at_the_deadline_and_other_kinds_never_join`.

All four scenarios ran again at `505d44fda4`, the join fix, on a fresh
stack, and all four passed: reconnect in 54s, concurrent restore in 53s,
cross-node restore in 64s and the mode rollback in 6.9 minutes.

#### Mixed versions and rollback

`local.golden_lifecycle_mode_rollback` checks the flag's rollout and
rollback contract on one sandbox. The scenario plays a dead actor by leaving
an open `pause` on the sandbox's lease (`hold`, a direct write to the lease
table). It passed with these epochs:

1. `enforce`, with the hold open at epoch 1 (60s deadline): a pause of the
   sandbox got a `409` and the row stayed `started` while the hold was
   live. After the
   deadline, the reconciler took the hold over and rolled it back (epoch 2,
   `rolled_back`), since the row still rested at `started`.
2. With a new hold open at epoch 3 (300s), the flag went back to `off`
   while that operation was still open. A pause and a reconnect worked, as
   they do without the prototype, and the lease stayed at epoch 3 with the
   operation open: the gate didn't read or write it.
3. `shadow`: a pause and a reconnect worked again. The gate saw the open
   operation and only logged it.
4. `enforce` again: after the hold's deadline, the reconciler rolled it
   back (epoch 4), and the next pause and resume each opened and closed a
   lease at a new epoch (5 and 6, `completed`). At the end the stack had no
   open, expired or held leases.

Each flag switch rolled both Deployments in about 10s, the cluster
controller first, so no operation ran ungated while the API enforced. The
scenario restored the standing env (the flag unset) when it ended.

Two mixed-version cases are covered by tests, not by a stack running two
builds:

- A release without the `op_key_epoch` column bumps the epoch without
  writing the key. `a_retry_never_reuses_an_epoch_an_older_release_opened`
  runs the previous release's `acquire` SQL verbatim between two attempts
  of one operation and checks that the retry doesn't reuse the older
  release's epoch.
- A caller that sends no token (an older control plane, or the flag off or
  in `shadow`) is admitted by the worker floor and passes the database
  fence, as `an_unfenced_call_is_admitted_and_leaves_the_floor_alone` and
  `the_fence_passes_the_current_epoch_and_is_off_in_shadow` show. So a
  rolling deploy of either side never refuses a write the old build would
  land.

#### Metrics

The same bench drove each stack: 12 cycles of pause, resume, suspend,
restore, stop and start on 2 sandboxes (144 operations), timed from the
`POST` to the operation's terminal state, polled every 0.2s. The baseline is
an unmodified `a229e69e8f` stack, and the branch stack ran at
`60abe2d5c5` with the flag off and then on `enforce`, all on the same bench.
All 432 operations succeeded.

| Step | Baseline p50 / p99 (s) | Branch, off | Branch, enforce |
|---|---|---|---|
| pause | 0.24 / 0.24 | 0.24 / 0.25 | 0.24 / 0.24 |
| resume | 0.24 / 0.24 | 0.24 / 0.24 | 0.24 / 0.24 |
| suspend | 3.40 / 4.44 | 3.39 / 3.60 | 3.40 / 4.25 |
| restore | 1.08 / 1.08 | 1.08 / 1.09 | 1.08 / 1.08 |
| stop | 0.87 / 0.87 | 0.87 / 0.87 | 0.87 / 0.88 |
| start | 3.18 / 3.19 | 3.08 / 3.19 | 2.34 / 3.35 |

With 24 samples per step, p99 is the maximum, so a single slow suspend or
start moves it. Start is bimodal on every stack, with samples clustered at
2.13s and 3.18s, so its p50 lands in whichever cluster holds the middle
sample: 7 of 24 baseline starts, 11 off and 13 enforce took under 2.4s,
and the means are 2.88s, 2.72s and 2.63s. The other p50s match within the
poll interval. The gate and the fence add no visible latency at this
resolution. The bench runs one operation per sandbox at a time, so it never
takes the busy path, and the join fix (after `60abe2d5c5`) doesn't change
these numbers.

DB load per operation, from `pg_stat_database` and `pg_stat_user_tables`
around the bench. The first three rows subtract a 60s idle window measured
just before the bench. The per-table rows are raw counts over the bench
window:

| Measure | Baseline | Branch, off | Branch, enforce |
|---|---:|---:|---:|
| Transactions | 65.1 | 64.7 | 66.7 |
| Rows inserted | 5.7 | 7.2 | 5.8 |
| Rows updated | 14.1 | 15.9 | 19.2 |
| Writes to `sandboxes` | 2.78 | 2.75 | 2.74 |
| Writes to `sandbox_k8s_executions` | 2.86 | 2.89 | 2.85 |
| Writes to `public_operations` | 2.99 | 2.99 | 2.99 |
| Writes to `sandbox_lifecycle_leases` | n/a | 0 | 1.99 |
| Scans of `sandbox_lifecycle_leases` | n/a | 0 | 7.6 |

`enforce` adds two lease writes per operation (open and close), about 1.6
transactions, and the fence's `FOR SHARE` reads, which also count the two
API replicas' reconciler ticks every 5s. Flag off, the branch matches the
base. Row reads (`tup_returned`) aren't in the table: they're dominated by
background scans whose size tracks each stack's history, so they don't
compare across stacks.

Retry epoch churn: on the bench, every operation opened one epoch (epoch sum
144 for 144 operations, and no operation retried). To force retries, a
suspend and a stop were posted together on a fresh sandbox, three times.
Each time the losing operation failed and the engine retried it 16 times.
In stage 2, each of those attempts bumped the epoch (16 epochs per losing
operation). Now each retry reopened at its operation's epoch: the
controller logged 45 `reused: true` opens out of 48 attempts, and each
sandbox's lease ended at epoch 2, one for each operation.

### One clock: an execution's generation is its creating epoch

Generations and lease epochs used to be two counters. Now they're one
clock: under `enforce`, a new execution's generation is the lease epoch of
the operation that created it. It's still monotonic, but with gaps.

- The mint (`k8s_executions::claim::mint_generation`) runs inside the
  operation's fencing token. It asserts the fence first (SQLSTATE `LF001`
  when stale), then takes `GREATEST(epoch, MAX(generation) + 1)`. An
  unfenced mint (`off`, `shadow`, create, the warm pool, an older release)
  still takes `MAX + 1`. The direct substrate's
  `route_provenance::advance_generations_at_least` does the same for
  its shared route and execution counter.
- A new or bumped epoch (`acquire`, `take_over`) jumps past every generation
  the sandbox has in either substrate's table:
  `GREATEST(epoch + 1, sandbox_lifecycle_generation_floor(id))`. The
  floor function locks the lease row before it reads the generations, so a
  mint still in flight under the old epoch commits first, and the jump
  clears it too. A bump recomputes the floor under the conflict lock, which
  covers a first acquire that lost the insert race.
- So every operation's first execution is exactly its epoch. A second
  execution in one epoch (an in-operation replacement, or a retry that
  reuses its epoch) takes the next free generation, and the next operation
  resyncs. Every generation an operation creates falls in
  `[its epoch, the next epoch)`. That's why the existing fence doubles as the
  stale generation and epoch check, and why there's no `created_epoch`
  column.
- The one exception is a sandbox's first execution, which is always
  generation 1, as on main. Three places read 1 as "first":
  `parse_pod_create_context` (`generation <= 1` makes a fresh on-demand pod
  even when prior state exists), the shim's `requiresGenerationTeardown`
  (above 1 means a generation-fenced capture on teardown, not a release),
  and the orphaned restore pod GC's suspended warm pods (only generation 1).
  Creates and warm-pool claims mint 1 unfenced, at create, so they never
  meet the rule. But a gated start on a `created` or `stopped` sandbox with
  no executions can run after the epoch has moved (a stop, a failed start,
  a takeover), and it would otherwise mint its first execution above 1.
  The direct substrate's first generation comes from `initialize` (1), and
  its advances are always above 1, as on main.

Nothing on main needs contiguous generations. Pod names (`-g<N>`), the
orphaned restore pod GC, superseded receipts, the snapshot store, and the
node's SQLite generation fields all compare by order or equality. The warm
pool's generation 1 and the retired pool generation are unfenced creates,
and the first acquire jumps past them.

Mixed versions and rollback keep generations monotonic, since every
minter takes at least `MAX + 1`. An old binary's mint or the previous
release's acquire (no jump) can only make an epoch and its first generation
drift apart until the next new acquire. Rolling back to `off` or to the base
binary goes back to `MAX + 1` from wherever the clock stands. There's no
backfill: an existing sandbox's first `enforce` acquire jumps to
`MAX(generation) + 1`.

| Test | What it shows |
| --- | --- |
| `an_executions_generation_is_the_epoch_that_created_it` | After the create's generation 1: generations 3, 4, 5, 7 for epochs 3 (two executions), 5 and 7. The lock-free hint agrees with the mint, and a direct sandbox at generation 7 opens at epoch 8. |
| `a_sandboxs_first_execution_is_generation_one_whatever_the_epoch` | A first execution minted at epoch 2 is generation 1, the next one in that epoch is 2, and the next operation's is its epoch (3). |
| `generations_stay_monotonic_across_old_new_old_flips` | The previous release's acquire and the base mint, interleaved with the new ones, give generations 1 through 8 with no reuse. A sandbox with 9 generations and a lease at 4 opens at 10 and mints 10. |
| `a_late_actors_mint_under_a_stale_epoch_is_refused` | After a takeover, the superseded actor's mint fails with `LF001` and leaves no row. The reconciler mints its own epoch. |
| `a_takeover_jumps_past_a_mint_it_waited_out` | A takeover parked on a mint in flight takes the epoch past that mint's generation. |
| `a_first_acquire_that_loses_the_insert_jumps_past_the_winners_mints` | A first acquire that loses the insert to an opener that then mints twice opens past both. |
| `provenance_advances_to_the_lease_epoch_but_never_backwards` (direct store) | The direct counter takes the epoch, or one past itself when it's already ahead. |

A Codex review found the takeover race (the inlined floor was read before
the takeover waited on the mint's lock), and a second review found the
first-acquire case. Both race tests wait until Postgres shows the racer
blocked before they commit. A cross-check of the three generation 1 readers
found the gated first start, and a third review of that fix found nothing
above Low. `pplx-space-sandbox-store`, `pplx-space-direct-store` and
`pplx-space-control-plane` pass in full (1,578 tests, 1 skipped), as does
`pplx-space-substrate-direct` (159). Clippy with `-D warnings` and
`cargo fmt --check` are clean on the touched crates, and the smoke inventory
check and the golden lifecycle smoke unit tests pass.

On the KinD stack at this commit, all five typed scenarios pass:
`local.golden_lifecycle_generation_is_epoch` (the create's execution is
generation 1, then two suspend and restore cycles give generations 3 and 5,
each its restore's epoch, with epochs 2 and 4 for the suspends and nothing
left open), plus the four from the hardening pass
(`reconnect_after_suspend_rollback`, `concurrent_restore_converges`,
`interrupted_cross_node_restore` and `mode_rollback`).

## Simplification scorecard

Measured at base `a229e69e8f` against the hardened head. The first stage 2 scorecard
was taken at `920891bd49`, and the hardening adds the fence, the worker floor,
the same-wake join and the KinD scenarios on top. The branch is still additive behind a flag that
defaults to off: it deletes nothing, and it adds a table, a lock mechanism
and a set of concepts on top of everything main already has. The deletion
projection below is what retiring the legacy path could remove once the
design runs in enforce. It isn't what the branch removes.

The lock-mechanism and table counts use one definition across the
prototypes, so they compare with the other experiments run on this base.
The first scorecard counted 8 lock mechanisms and 5 tables with a looser definition.

### Net LOC by category

| Category | Added | Removed | Net |
| --- | ---: | ---: | ---: |
| Prod (Rust, non-test files) | 3,156 | 81 | +3,075 |
| Test (Rust, sibling `tests.rs` and `*_tests.rs`) | 3,069 | 8 | +3,061 |
| Migration | 192 | 0 | +192 |
| Build (`BUILD.bazel`, `Cargo.toml`, `Cargo.lock`) | 209 | 0 | +209 |
| Smoke scenarios and harness (Python) | 707 | 0 | +707 |
| Smoke tests (Python) | 138 | 0 | +138 |
| Docs | 727 | 0 | +727 |
| Total | 8,198 | 89 | +8,109 |

The first scorecard stood at +2,396 prod and +1,670 test. The hardening adds
about 630 prod lines: the fencing-token crate, the fence on 20 store write
sites in 7 files, the node API interceptor, the worker floor and the
same-wake join. The 64 removed prod lines are the call sites in
`lifecycle_delegates.rs` that the gate wraps, plus the store statements
whose `WHERE` gained the fence.
The one clock adds 50 prod lines net (the mint, the acquire and takeover
floors, the direct counter's floor and the first-execution exception),
468 test lines, one 44-line migration and one 85-line KinD scenario.

### Deletion projection

Tiers:

- Confident: the prototype already does the job, so the code goes once enforce is on and the legacy path is retired.
- Likely: it goes once the README's documented next steps land: the writes outside the gate (drain, sweepers, background loops) take the fence too, and the reconciler moves into the cluster controller. The hardening fenced the gated operations' own writes.
- Speculative: it needs design work the prototype doesn't do.

| # | Main code at `a229e69e8f` | LOC | Tier | Why |
| --- | --- | ---: | --- | --- |
| 1 | `crates/l30_storage/sandbox/store/src/action_stamp.rs:179-226` (`ActionStamp::admits`, `admitted_values`) | 48 | Likely | The admits table answers "can the row hold this while the action is in flight with no other intent owning it". An open lease under the stamping actor's epoch answers that directly, so the stamp becomes a fenced write. |
| 2 | `crates/l30_storage/sandbox/store/src/stuck.rs:1-149` and `crates/l40_api/cluster/controller/server/src/transient_lifecycle_census.rs:1-79` | 228 | Likely | It's a read-only census of rows sitting in a transient lifecycle. The reconciler's census already classifies every row as golden, converging or problem. The gauges (`metrics/sandbox/transient_lifecycle.rs`, 124 LOC) would be repointed rather than deleted. |
| 3 | `crates/l30_storage/sandbox/store/src/row_locks.rs:29-43` (`lock_lifecycle`) and its lock-then-recheck blocks at `create.rs:632`, `create.rs:751`, `create.rs:825`, `cluster/controller/server/src/lost_started_sandboxes/store.rs:92` and `suspended_execution_reaper/store.rs:101` | ~65 | Speculative | The lease serializes whole operations, but the row lock also orders these paths against writers of other columns in the same transaction. |
| 4 | Transient-lifecycle sweeper age-out in `crates/l30_storage/sandbox/store/src/sweeper.rs:283-646` (aged-transient guards, select and row) and `sweeper.rs:865-994` (`fail_aged_candidate` and its undo) | ~494 | Speculative | Under enforce, a transitional row with an expired lease is the reconciler's problem cell. But the reconciler quarantines it for an operator instead of failing or reverting it, and the sweeper's probe-first, verify-before-destroy checks and evacuation guards have no counterpart. The controller side (`transient_lifecycle_sweeper/`, 4,757 LOC non-test) isn't counted, because only part of it is the age-out. |
| 5 | `crates/l30_storage/sandbox/store/src/restore_lease.rs:1-1155` and `restore_dispatch_fence.rs:1-457` | ~1,612 | Speculative | The restore lease (`restore_lease_token` and `restore_lease_expires_at`) plus the dispatch fence form a restore-only lease with takeover. The epoch lease generalizes that to every operation, but the dispatch fence also fences node work (the Wake), and the hardening's worker floor is only an admission check with an in-memory floor, not a fence at the node's mutation point. |
| 6 | The 68 non-test `SET lifecycle =` sites in 18 files (of 149 sites in 64 files; the other 81 are in tests) | 0 | n/a | They aren't deleted. Each becomes a fenced write, so its hand-written `WHERE lifecycle = ANY(...)` guard turns into an epoch check. The net LOC change is about zero. |

Totals:

- Confident: 0 LOC.
- Likely: about 276 LOC (items 1 and 2).
- Speculative: about 2,171 LOC (items 3, 4 and 5).
- Likely and speculative together: about 2,447 LOC, compared with the +3,025 prod LOC the branch adds after the hardening. Even the speculative ceiling doesn't break even on LOC, and fencing the writes outside the gate would add more. So the case for the design rests on concepts and invariants, not on line count.

### Concept count

| Concept | Before (main) | Branch today | Projected (enforce, legacy retired) |
| --- | --- | --- | --- |
| Lifecycle states | 16 stored: 5 steady (created, started, paused, suspended, stopped), 9 transient (creating, starting, restoring, pausing, resuming, suspending, stopping, deleting, checkpointing), and quarantined and failed | 16 stored, plus 6 golden states (the 5 steady ones and absent) and 7 operation kinds as a projection | Speculative: a transient lifecycle becomes "golden state plus open operation", so the stored set could shrink to the 6 golden states plus holds (about 8) |
| Lock mechanisms used for lifecycle serialization | 6 distinct mechanisms a writer uses to serialize or fence a lifecycle change: row locks on `sandboxes`, `sandbox_k8s_executions` and `sandbox_quarantine_state` (`FOR UPDATE`/`FOR NO KEY UPDATE`, with the `NOWAIT` and `SKIP LOCKED` probes); the guarded-`WHERE` CAS on the state column; advisory xact locks (the fork source and the per-sandbox operation key); the restore lease token and expiry; the restore dispatch fence; and the sweeper and compensation write tokens (`LIFECYCLE_WRITE_TOKEN`, the `lifecycle_changed_at` token that binds a compensation). Trigger-cleared markers aren't counted. Lock sites are a separate count: 85 in non-test sandbox storage. | 7: adds the epoch lease, whose fence now also guards the in-operation writes of the gated operations | Speculative: about 5. The restore lease and dispatch fence fold into the epoch lease, and the CAS becomes the epoch check. |
| Places a transition can originate | 18 writer modules with 68 non-test `SET lifecycle =` sites. They're referenced from about 23 caller subsystems (API and control-plane routes, the public operation engine, the lifecycle crate, node ingest, sbx-mgr, 3 substrates, the cluster controller and 7 of its loops, and 6 storage coordinators). That's an upper bound, since some callers only read. | Same. The gate covers one entry point, the control plane's lifecycle delegates (start, suspend, restore, resume, pause, stop, delete). | The same writers, but one authority: only the holder of the current epoch can land a write |
| Tables involved | 6 written in the same transaction as a lifecycle change: `sandboxes`, `sandbox_k8s_executions`, `sandbox_port_exposures`, `sandbox_observed_states`, `sandbox_quarantine_history` and `sandbox_quarantine_state`. `sandbox_runtime_upgrade_dispatches` isn't counted: a lifecycle transaction only reads it as a guard. | 7: adds `sandbox_lifecycle_leases`, which every gated write now reads `FOR SHARE` | 7, though the restore-lease columns on `sandboxes` and the fence columns on executions could go |

### Invariants now checked mechanically

Before the branch, only restore had a fenced lease. Every other operation's
exclusion was implicit in per-site `WHERE` guards and transaction-scoped row
locks.

1. A sandbox has at most one open lifecycle operation. The primary key and the conditional upsert enforce it, and `concurrent_acquirers_have_exactly_one_winner_per_round` and the KinD concurrent-actor run check it.
2. A superseded actor's completion never lands. It's enforced by the epoch-fenced close, and checked by `a_takeover_fences_the_superseded_actor`, `the_reconciler_fences_a_late_api_completion` and the KinD stale-writer run.
3. Every open operation records its owner, origin, open time and deadline, enforced by the `open_op_check` constraint.
4. Every operation kind declares its origins and target, checked by `every_operation_graph_keeps_the_structural_rules` and `validate_rejects_each_broken_rule`.
5. The classifier is total: every combination of stored, observed, lease and time facts maps to exactly one cell, and every expired operation maps to exactly one epoch-carrying repair. That's checked by `the_sweep_covers_every_combination` and `every_expired_operation_has_exactly_one_epoch_carrying_repair`.
6. Unknown facts never produce a convergent action, checked by `unknown_facts_never_produce_a_convergent_action` and `enforce_refuses_a_lifecycle_it_cant_read`.
7. The reconciler never moves a transitional row. It finalizes only from rest and otherwise quarantines, checked by `expired_operations_finalize_only_from_rest_and_quarantine_transitional_rows` and `close_at_finalizes_only_while_the_row_holds_the_state`.
8. A hold blocks every new operation until an operator clears it, checked by `quarantine_holds_every_operation_until_cleared`.
9. The lease SQL agrees with a reference model under random interleavings, checked by `the_sql_agrees_with_the_reference_model` and `lease_protocol_invariants_hold_under_random_interleavings`.
10. In `enforce`, a superseded actor's in-operation lifecycle write never lands, and a write that passed the fence commits before a takeover. It's enforced by `sandbox_lifecycle_fence_holds` and `_assert` on the gated writes, and checked by `in_operation_writes_refuse_a_stale_epoch`, `a_passed_fence_holds_off_a_takeover_until_commit` and `enforce_refuses_a_late_actors_in_operation_write`.
11. A worker never runs a lifecycle RPC from an epoch below one it already admitted for that sandbox, checked by `a_call_from_a_superseded_epoch_is_refused`.
12. An engine retry reuses only the epoch its own operation opened, checked by `a_failed_operations_retry_reuses_its_epoch` and `a_retry_never_reuses_an_epoch_an_older_release_opened`.
13. In `enforce`, an operation's first execution's generation is its epoch, and generations never go backwards across release and flag flips. It's checked by `an_executions_generation_is_the_epoch_that_created_it`, `generations_stay_monotonic_across_old_new_old_flips`, `a_takeover_jumps_past_a_mint_it_waited_out` and `a_first_acquire_that_loses_the_insert_jumps_past_the_winners_mints`. A sandbox's first execution is still generation 1, checked by `a_sandboxs_first_execution_is_generation_one_whatever_the_epoch`.

## Limitations

- The fence covers the gated operations' own writes in the sandbox store
  (wake, suspend, the restore lease, the direct restore, action stamps and
  delete) in `enforce`. Writers outside the gate still use only their own
  CAS: node drain and evacuation, the transient-lifecycle sweepers and
  compensations, the lost-started and orphan loops, and node ingest. Their
  writes carry no epoch, so the fence passes them, and a stale one of them
  can still land. Bringing them under the lease means turning each loop's
  work into an operation, which is the bulk of a real change.
- The worker floor is an admission check, not a fence at the node's
  mutation point. It's in memory, so a sandbox-manager restart forgets it;
  a stale call that arrives before any newer one is admitted; and a call
  already admitted runs to completion. The database fence still refuses
  that call's writes.
- `shadow` runs operations unfenced on purpose, so turning the flag on in
  that order can't refuse a write that `off` would land. That also means
  `shadow` doesn't exercise the fence.
- The reconciler never writes `sandboxes.lifecycle` and never drives the
  node (it never resends a suspend or a stop). It only finalizes leases
  whose row and node already rest at a golden state, and quarantines the
  rest; the existing sweepers and compensations, or an operator, own
  transitional rows.
- A wake or start on a `started` row maps to no operation and stays
  ungated: gating it would serialize every implicit wake, and the
  existing recovery path (`claim_or_join_started_recovery`) does its own
  claim. A real version would make recovery an operation of its own. One
  consequence: a quarantined `started` sandbox can still launch recovery.
- An operation whose request is cancelled mid-flight leaves its lease open
  until the deadline; the reconciler then repairs it like any other expired
  operation.
- The migration and the code that uses it land on one branch (as two
  commits), where the repo's own rules want separate PRs. That's fine for a
  fork prototype, not for a real rollout.
- Every API replica runs a reconciler. That's safe (a takeover is a
  conditional write, and the loser counts a lost takeover and moves on) but
  each replica repeats the same scans. A real version belongs in the
  cluster controller, which owns cluster-wide background work.
- The census reads one bounded page (`scan_limit`, most recently changed
  first), but that sort covers the whole `sandboxes` table and no index
  backs it. A fleet-wide census would page by ID, or need a matching index.
