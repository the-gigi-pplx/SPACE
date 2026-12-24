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

The fenced lifecycle write, `write_lifecycle_fenced`, is a CAS on
`sandboxes.lifecycle` that joins the lease row `FOR SHARE` and requires the
writer's epoch, so an actor that lost a takeover can't land one. The tests
use it as the owner's write; the reconciler itself never writes the
sandbox row.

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
  never runs; in `shadow` it runs and the refusal is logged;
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

## Simplification scorecard

Measured at base `a229e69e8f` against code head `920891bd49`. The commit that adds this scorecard only changes this README. Today's branch is
additive behind a flag that defaults to off: it deletes nothing, and it adds
a table, a lock mechanism and a set of concepts on top of everything main
already has. The deletion projection below is what retiring the legacy path
could remove once the design runs in enforce. It isn't what the branch
removes.

### Net LOC by category

| Category | Added | Removed | Net |
| --- | ---: | ---: | ---: |
| Prod (Rust, non-test files) | 2,413 | 17 | +2,396 |
| of which: code / comments / blank | 2,048 / 218 / 147 | | |
| Inline `#[cfg(test)]` | 6 | 0 | +6 (three `mod tests;` stubs; counted in prod) |
| Test (sibling `tests.rs`) | 1,670 | 0 | +1,670 |
| Migration | 69 | 0 | +69 |
| Build (`BUILD.bazel`, `Cargo.toml`, `Cargo.lock`) | 94 | 0 | +94 |
| Docs | 274 | 0 | +274 (before this scorecard and the stage 2 results) |
| Total | 4,520 | 17 | +4,503 |

The 17 removed lines are the call sites in `lifecycle_delegates.rs` that the
gate now wraps.

### Deletion projection

Tiers:

- Confident: the prototype already does the job, so the code goes once enforce is on and the legacy path is retired.
- Likely: it goes once the README's documented next steps land: every in-operation write moves to `write_lifecycle_fenced`, and the reconciler moves into the cluster controller.
- Speculative: it needs design work the prototype doesn't do.

| # | Main code at `a229e69e8f` | LOC | Tier | Why |
| --- | --- | ---: | --- | --- |
| 1 | `crates/l30_storage/sandbox/store/src/action_stamp.rs:179-226` (`ActionStamp::admits`, `admitted_values`) | 48 | Likely | The admits table answers "can the row hold this while the action is in flight with no other intent owning it". An open lease under the stamping actor's epoch answers that directly, so the stamp becomes a fenced write. |
| 2 | `crates/l30_storage/sandbox/store/src/stuck.rs:1-149` and `crates/l40_api/cluster/controller/server/src/transient_lifecycle_census.rs:1-79` | 228 | Likely | It's a read-only census of rows sitting in a transient lifecycle. The reconciler's census already classifies every row as golden, converging or problem. The gauges (`metrics/sandbox/transient_lifecycle.rs`, 124 LOC) would be repointed rather than deleted. |
| 3 | `crates/l30_storage/sandbox/store/src/row_locks.rs:29-43` (`lock_lifecycle`) and its lock-then-recheck blocks at `create.rs:632`, `create.rs:751`, `create.rs:825`, `cluster/controller/server/src/lost_started_sandboxes/store.rs:92` and `suspended_execution_reaper/store.rs:101` | ~65 | Speculative | The lease serializes whole operations, but the row lock also orders these paths against writers of other columns in the same transaction. |
| 4 | Transient-lifecycle sweeper age-out in `crates/l30_storage/sandbox/store/src/sweeper.rs:283-646` (aged-transient guards, select and row) and `sweeper.rs:865-994` (`fail_aged_candidate` and its undo) | ~494 | Speculative | Under enforce, a transitional row with an expired lease is the reconciler's problem cell. But the reconciler quarantines it for an operator instead of failing or reverting it, and the sweeper's probe-first, verify-before-destroy checks and evacuation guards have no counterpart. The controller side (`transient_lifecycle_sweeper/`, 4,757 LOC non-test) isn't counted, because only part of it is the age-out. |
| 5 | `crates/l30_storage/sandbox/store/src/restore_lease.rs:1-1155` and `restore_dispatch_fence.rs:1-457` | ~1,612 | Speculative | The restore lease (`restore_lease_token` and `restore_lease_expires_at`) plus the dispatch fence form a restore-only lease with takeover. The epoch lease generalizes that to every operation, but the dispatch fence also fences node work (the Wake), and the prototype doesn't fence in-operation writes. |
| 6 | The 68 non-test `SET lifecycle =` sites in 18 files (of 149 sites in 64 files; the other 81 are in tests) | 0 | n/a | They aren't deleted. Each becomes a fenced write, so its hand-written `WHERE lifecycle = ANY(...)` guard turns into an epoch check. The net LOC change is about zero. |

Totals:

- Confident: 0 LOC.
- Likely: about 276 LOC (items 1 and 2).
- Speculative: about 2,171 LOC (items 3, 4 and 5).
- Likely and speculative together: about 2,447 LOC, compared with the +2,396 prod LOC the branch adds. Even the speculative ceiling only roughly breaks even on LOC, and the gate would still have to grow to fence the 68 write sites. So the case for the design rests on concepts and invariants, not on line count.

### Concept count

| Concept | Before (main) | Branch today | Projected (enforce, legacy retired) |
| --- | --- | --- | --- |
| Lifecycle states | 16 stored: 5 steady (created, started, paused, suspended, stopped), 9 transient (creating, starting, restoring, pausing, resuming, suspending, stopping, deleting, checkpointing), and quarantined and failed | 16 stored, plus 6 golden states (the 5 steady ones and absent) and 7 operation kinds as a projection | Speculative: a transient lifecycle becomes "golden state plus open operation", so the stored set could shrink to the 6 golden states plus holds (about 8) |
| Lock mechanisms used for lifecycle serialization | 8: `sandboxes` row `FOR UPDATE`/`FOR NO KEY UPDATE`; the lifecycle CAS in each write's `WHERE`; the restore lease token and expiry; the restore dispatch fence; execution row locks and state CAS; advisory xact locks (3 sites); `NOWAIT` contention probes; the quarantine-state row lock. That's 85 lock sites in non-test sandbox storage. | 9 (adds the epoch lease) | Speculative: about 5. The restore lease and dispatch fence fold into the epoch lease, and the CAS becomes the epoch check. |
| Places a transition can originate | 18 writer modules with 68 non-test `SET lifecycle =` sites. They're referenced from about 23 caller subsystems (API and control-plane routes, the public operation engine, the lifecycle crate, node ingest, sbx-mgr, 3 substrates, the cluster controller and 7 of its loops, and 6 storage coordinators). That's an upper bound, since some callers only read. | Same. The gate covers one entry point, the control plane's lifecycle delegates (start, suspend, restore, resume, pause, stop, delete). | The same writers, but one authority: only the holder of the current epoch can land a write |
| Tables involved | 5: `sandboxes`, `sandbox_k8s_executions`, `sandbox_runtime_upgrade_dispatches`, `sandbox_observed_states`, `sandbox_quarantine_state` | 6 (adds `sandbox_lifecycle_leases`) | 6, though the restore-lease columns on `sandboxes` and the fence columns on executions could go |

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

## Limitations

- Only the lease open, close and the reconciler's repair writes are
  fenced. The writes the existing lifecycle controller makes inside an
  operation still use their own CAS on `sandboxes.lifecycle` and don't carry
  the epoch, so a superseded actor's in-operation writes can still land;
  `enforce` shrinks the window (nothing else opens while the operation is
  open) but doesn't close it. Threading the epoch into those writes is the
  next step and the bulk of a real change.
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
