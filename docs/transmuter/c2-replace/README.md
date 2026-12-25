# Prototype: the sandbox aggregate as a replacement

This branch (`transmuter/c2-replace`, base `a229e69e8f`) is the replacement
version of the sandbox-aggregate prototype. The earlier version
(`transmuter/c2-sandbox-aggregate`) added a versioned document beside the
legacy lifecycle writers, behind a shadow/enforce/off flag, and lost to main
on latency because every step paid main's locks and then its own. Here the
new mechanism is the only lifecycle serialization on the paths it covers,
and the legacy code it supersedes is deleted. There's no flag and no mode.

## The idea

The sandbox is one versioned aggregate: the `sandboxes` row, with a new
`lifecycle_epoch` column as its version. The version is the fence, and
there's one clock.

1. The row is the document. Its lifecycle and marker columns are the
   aggregate's state, so there's no second table to project into and no
   follower to keep in sync. The prototype's `sandbox_documents` table,
   feed, shadow follower and fence-on-every-write SQL function are gone.
2. `lifecycle_epoch` starts at 1 (the create's epoch). The existing
   `sandboxes_touch_lifecycle_changed_at` trigger bumps it inside the same
   `UPDATE` whenever the lifecycle or the restore lease token changes, so
   every writer moves it, including a binary that doesn't know the column.
   Only the trigger moves it; a value a writer sets is replaced. The
   trigger decides nothing and refuses nothing.
3. An operation that opens with a claim (suspend) gets the epoch from the
   claim's `RETURNING`. Each later step adds `AND lifecycle_epoch = $epoch`
   to the guarded `UPDATE` that's already its first statement. A stale
   worker's step writes nothing, and the step costs no extra round trip.
4. A one-statement step whose guard reads another table (the action stamps
   and `complete_wake` check for an unsettled runtime-upgrade dispatch) is
   an epoch CAS: a `MATERIALIZED` snapshot CTE reads the epoch and every
   guard, and the `UPDATE` requires the row's epoch to still equal it. If a
   concurrent writer commits while the statement waits on the row lock,
   PostgreSQL re-checks the epoch against the new version, the `UPDATE`
   writes nothing, and the statement runs again on a fresh snapshot (at most
   3 tries). There's no lock-only statement first and no transaction
   wrapper.
5. One clock: a new execution's generation is the epoch of the operation
   that claimed it (`GREATEST(MAX(generation) + 1, lifecycle_epoch)`; the
   first execution is 1). Generations stay strictly increasing and can skip
   values.

## What's replaced, end to end

| Path | Main | This branch |
| --- | --- | --- |
| Suspend claim | Two-try loop: lock the execution (`lock_suspended_execution`, `FOR UPDATE`), check for a successor (`successor_exists`), then a guarded `UPDATE` | One guarded `UPDATE ... RETURNING lifecycle_epoch` |
| Suspend commit | `lock_committed_artifact` (row lock), then the guarded write | `commit_artifact`: one statement, guarded by `lifecycle = 'suspending'` and the epoch, that marks the execution committed in a CTE; the rare paths (pod cleanup already retired the execution, or a replay) lock the row and read the epoch (`lifecycle_epoch::lock`) |
| Suspend finalize | Row lock, re-checks, then `finalize_with_committed_artifact` | `finalize`: one epoch-guarded statement that retires the execution and resets port exposures in CTEs; only a miss falls back to the locked replay check |
| Stop, start (`ClaimsRestoring`), pause, resume stamps (`stamp_action_lifecycle`) | Start and stop: a guard transaction, `SELECT ... FOR NO KEY UPDATE`, then the guarded `UPDATE` | One epoch CAS statement |
| `stamp_started_after_start` | Guard transaction, row lock, guarded `UPDATE` | One epoch CAS statement |
| Wake and restore completion (`complete_wake`) | Guard transaction, `SELECT ... FOR NO KEY UPDATE`, guarded `UPDATE` | One epoch CAS statement |
| Execution generation (`mint_generation`) | `MAX(generation) + 1` | `GREATEST(MAX(generation) + 1, lifecycle_epoch)`, first is 1; the lock-free `unclaimed_generation` hint stays main's `MAX + 1`, a lower bound that's safe against an old binary's concurrent claim |

Deleted functions: `suspend::lock_committed_artifact`,
`k8s_executions::suspend::lock_suspended_execution` (with its test and the
`execution_key_share_blocked` helper), `k8s_executions::successor_exists`,
the suspend claim's two-try loop in the Kubernetes substrate, and the
lock-first bodies of `stamp_action_lifecycle`, `stamp_started_after_start`
and `complete_wake`. `suspend::record_committed_artifact` lost its last
production caller and is now test staging only (`cfg(test)` or the
`test-support` feature).

Deleted prototype code (everything the additive version added): the
`sandbox-aggregate-model` and `sandbox-aggregate-store` crates, the
`aggregate_enforce`, `aggregate_shadow_source` and `ingest_enforce` store
modules, the cluster controller's shadow follower, the documents and feed
migrations, and the mode flag.

## What remains legacy

1. The restore claim transaction (`BEGIN`, claim,
   `advance_fresh_restore_claim_cutoff`, `COMMIT`) and the restore lease
   token, which stays the restore operation's identity. Rotating the token
   bumps the epoch, so the token and the epoch both identify the restore.
2. The execution claim transaction (`lock_lifecycle_with_active_node_drain`,
   `FOR UPDATE` on the sandbox joined with its node's drain), which mints
   the generation.
3. `finalize_missing_suspending_pod_with_current_snapshot` and the delete
   path (`lock_id`, `mark_deleting`).
4. The other `GuardTxOps` lock-first writers: `ingest.rs` (4), `drain.rs`
   (2), `sweeper.rs` (1) and `quarantine_rollback.rs` (1), plus the
   `row_locks` verbs their callers use. They're not on the measured hot
   path; each would convert to the same epoch CAS.
5. Create's lifecycle writes (`finalize_created` and the failed-create
   claim). A create starts at epoch 1 and isn't contended, so nothing here
   needed the epoch.

## Token and epoch overlap

On this branch's slices the suspend has no token; the epoch is its only
identity. On restore, the lease token and the epoch are redundant: the
token rotates once per restore operation, and that rotation bumps the
epoch. A follow-up could drop `restore_lease_token`: the restore claim
would return the epoch, and completion, release and revert would check
`lifecycle_epoch = $epoch` instead of the token. The token has 334
references in 35 production files (not counting the firewall and
campaign leases that share the name).
Converting them is mostly mechanical, roughly 400 changed lines, and it
would delete the token column, its mint, and the token branch of the
`clear_restore_lease` trigger.

## Behavior changes

1. Suspend no longer waits behind a `FOR KEY SHARE` lock (a child-table
   insert): its writes are non-key `UPDATE`s, whose `FOR NO KEY UPDATE`
   lock doesn't conflict with it. The characterization test is renamed
   `activations_wait_for_a_key_share_lock_and_suspend_does_not`. Start and
   wake still wait there, in the legacy execution claim.
2. `complete_wake` and the stamps refuse immediately while a dispatch
   `settle` is uncommitted, where main waited on the row lock and then
   decided. Only `record_dispatch` reaches that interleaving, and it has
   no production callers. A lock-only dispatch producer that doesn't touch
   the `sandboxes` row would be outside the producer contract (W1) and
   isn't seen; no such producer exists.
3. Execution generations skip values. Tests that pinned generation 2 for
   the first replacement now assert the replacement's generation from the
   epoch (or that it's above 1), and the fixtures that seed a pod at "the
   next generation" read it from `mint_generation`.

## Tests deleted, adapted and added

Deleted, since they tested only removed mechanisms:

1. The test of `lock_suspended_execution` and its local
   `execution_key_share_blocked` helper.
2. The `successor_exists` assertion in the execution tests.
3. The additive prototype's guard test of `finalize_with_committed_artifact`
   (that function is back to main's body).

Adapted:

1. The key-share characterization test, renamed
   `activations_wait_for_a_key_share_lock_and_suspend_does_not` (behavior
   change 1).
2. `suspend_handoff_accepts_projection_between_lookup_and_commit` waits on
   the suspend commit statement instead of the old `lock_id` select.
3. The runtime-upgrade dispatch guard tests: the epoch CAS writers race the
   producer contract (W1) only, and `complete_wake` refuses at once during
   an uncommitted settle (behavior change 2).
4. Generation assertions (behavior change 3) and the new epoch argument
   of the suspend calls, across the remaining 24 changed test files. Among
   them: the e2b tests (a new `in_claim_order` helper), the sessions route tests
   (staging a suspend through the new commit and finalize),
   three substrate sites in `tests.rs`, `restored_generation` in the
   Kubernetes store tests (now the epoch), `stopped_start_stale_pod`, the
   node drain store tests, and the `api_faults` and `v2_drain_restore`
   cases, which predict the next generation with `claim::mint_generation`.

Added: `sandbox/store/src/suspend/tests.rs` (the claim returns the epoch,
commit and finalize refuse another epoch, the finalize bumps it) and
`sandbox/store/src/lifecycle_epoch/tests.rs` (the trigger bumps only on a
lifecycle or token change, a writer can't set the epoch, `lock`, and the
generation rule).

## Lines of code (against `a229e69e8f`)

From `git diff a229e69e8f --numstat`. Test means a test file (`tests.rs`,
`*_tests.rs`, `tests/`, `test_support.rs`, test fixtures); the inline
`#[cfg(test)]` wrappers in production files count as production.

| Category | Added | Removed | Net |
| --- | --- | --- | --- |
| Production code | 864 | 530 | +334 |
| Tests | 657 | 296 | +361 |
| Migration | 54 | 0 | +54 |

Production by file:

| File | Added | Removed | Net |
| --- | --- | --- | --- |
| `kubernetes/src/store/suspend.rs` | 241 | 185 | +56 |
| `sandbox/store/src/suspend.rs` | 215 | 72 | +143 |
| `sandbox/store/src/action_stamp.rs` | 90 | 108 | -18 |
| `sandbox/store/src/lifecycle_epoch.rs` (new) | 140 | 0 | +140 |
| `sandbox/store/src/wake.rs` | 50 | 66 | -16 |
| `sandbox/store/src/k8s_executions/suspend.rs` | 7 | 38 | -31 |
| `sandbox/store/src/runtime_upgrade_dispatches/mod.rs` | 39 | 3 | +36 |
| `sandbox/store/src/suspend_reads.rs` | 16 | 16 | 0 |
| `sandbox/store/src/k8s_executions.rs` | 7 | 23 | -16 |
| `sandbox/store/src/k8s_executions/claim.rs` | 22 | 7 | +15 |
| `kubernetes/src/store.rs` | 15 | 4 | +11 |
| `kubernetes/src/adapter/suspend.rs` | 9 | 3 | +6 |
| `sandbox/store/BUILD.bazel` | 4 | 0 | +4 |
| `sandbox/store/src/lib.rs` | 4 | 3 | +1 |
| `kubernetes/src/adapter.rs` | 3 | 1 | +2 |
| `kubernetes/src/store/execution_rows.rs` | 2 | 1 | +1 |

`sandbox/store` is `crates/l30_storage/sandbox/store` and `kubernetes` is
`crates/l40_api/substrate/kubernetes`. This README isn't counted.

Production grows. The new statements are longer than the lock-first ones
they replace: each epoch CAS carries its guards in a snapshot CTE, the
suspend commit and finalize fold the execution and port writes into one
statement, and the epoch module (`lifecycle_epoch.rs`) and its docs are
new. The deleted lock verbs were short. The LOC win of this design is in
the follow-ups (the token, the remaining lock-first writers), not in this
slice.

## Concept counts

Rules shared with `transmuter/c1-golden-lifecycle`: a lock mechanism is a
distinct way a writer serializes or fences a lifecycle change, not a call
site; trigger-cleared markers are state, not locks. A table counts when a
transaction that changes a lifecycle also writes it.

| Concept | Main (`a229e69e8f`) | This branch |
| --- | --- | --- |
| Lock mechanisms, repo-wide | 6: row locks, guarded-`WHERE` CAS, advisory locks, the restore lease token, the restore dispatch fence, sweeper and compensation write tokens | 6: the epoch is a guarded-`WHERE` CAS on a version column, and the other five stay for the legacy paths |
| Lock mechanisms on suspend | 2: row locks (execution `FOR UPDATE`, sandbox `FOR UPDATE`) and guarded CAS | 1: the epoch CAS (row locks only on the rare replay paths) |
| Lock mechanisms on stop/start/pause/resume stamps and wake completion | 2: row lock (`FOR NO KEY UPDATE`) and guarded CAS | 1: the epoch CAS |
| Lock mechanisms on restore | 3: row locks, guarded CAS, lease token | 3, unchanged (the token follow-up would make it 2) |
| Tables a lifecycle transition writes | 6 | 6 |
| Transition origins | 68 production `SET lifecycle` statements in 18 files, plus 4 triggers | 68 in 18 files, plus the same 4 triggers (one now also bumps the epoch) |

The origin count doesn't move: this slice rewrites how each step fences,
not where transitions start.

## Round trips (from the code; the perf harness measures them)

| Operation | Main | This branch |
| --- | --- | --- |
| Suspend (claim, commit, finalize) | 14 | 10: read and claim (2), commit transaction (4), finalize transaction (4) |
| Restore (claim, execution, complete, release, wake completion) | 18 | 15: `complete_wake` drops from 4 to 1 |
| Stop | 5 | 2 |
| Pause or resume | 4 | 1 |
| Start | 12 | 9 |
| Delete | unchanged | unchanged |

An epoch CAS statement runs again only when another writer moved the epoch
while it waited on the row, so the counts above are uncontended.

The epoch adds no statement: it rides in the `RETURNING` and `WHERE` of
statements each step already runs. The column has no index, so bumping it
doesn't change whether an update can be HOT (`lifecycle` itself is in 4
indexes on `sandboxes`, so a lifecycle change isn't HOT on main either).

## Migration story

The prototype is the end state. The repository's migration guard
(`scripts/check-postgres-migrations-isolated.sh`) rejects a change that
carries a migration and runtime code together, so a real rollout lands it
as two PRs. Branch `transmuter/c2-replace-migration` is the first one: the
base plus the migration alone, and it passes that guard. This branch
carries both and fails it by design, since it's the measured end state.

1. Expand: migration `20261225061719_sandbox_lifecycle_epoch` adds
   `lifecycle_epoch BIGINT NOT NULL DEFAULT 1` (a metadata-only change in
   PostgreSQL 11 and later) and replaces the trigger function so it also
   bumps the epoch. Old binaries keep working: they don't read the column,
   and the trigger bumps it for their writes too. Rows that existed before
   the migration start at 1, and their next lifecycle change moves them to
   2.
2. Mixed versions: a new binary's epoch CAS is correct against an old
   binary's writers, since every old lifecycle or token write bumps the
   epoch through the trigger. An old binary's lock-first writers take row
   locks that the new binary's statements wait on, which only costs
   latency. Generations minted by old binaries (`MAX + 1`) and new ones
   (`GREATEST(MAX + 1, epoch)`) stay strictly increasing either way, since
   both take the sandbox's row lock to mint.
3. Contract: nothing to drop in the database. The deleted lock verbs were
   code only.
4. Rollback: redeploy the old binary; the column and trigger are inert for
   it. Run the down migration (restores the baseline trigger body and drops
   the column) only after no new binary is left.

## How to check it

```bash
P="-p pplx-space-sandbox-store -p pplx-space-substrate-kubernetes \
   -p pplx-space-control-plane -p pplx-space-api \
   -p pplx-space-cluster-controller-server -p pplx-space-internal-api-server \
   -p pplx-space-public-operation-engine -p pplx-space-substrate \
   --features pplx-space-api/kubernetes"
cargo clippy $P --all-targets -- -D warnings
cargo nextest run $P
cargo arch
```

## Results

Gates on the code head (`05661f74fa`), on the build box:

1. `cargo clippy --all-targets -D warnings` on the 8 touched crates: clean.
2. `cargo nextest run` on the same crates: 5657 passed, 2 skipped.
3. `cargo arch`: passed. `rustfmt --check` on the changed files: clean.
   `cargo fmt --all --check` reports one file this branch doesn't touch,
   and main reports it too.
4. Gazelle's diff mode on the sandbox store: no change.
5. Codex review against `a229e69e8f`: pass 1 found a P1 (the lock-free
   generation hint must stay `MAX + 1` so a newer binary can't delete an
   older binary's concurrently claimed pod) and a P2 (the mint query lost
   its index lookup), both fixed. Pass 2 found a P1 (Bazel targets), fixed.
   Pass 3's only P1 is the migration-isolation rule above, handled by the
   migration-only branch.

On a six-node KinD stack built from this branch (`infra/space/kind/scripts/up.sh`
with `SPACE_KIND_IMAGE_BUILDER=docker`), December 24, 2026, 11:46 PM to
11:57 PM Pacific. The stack's migrate job applied `20261225061719`.

| Run | Result |
| --- | --- |
| `scripts/tests/smoke-kind-e2e.sh` | pass |
| `local.ecw_reconnect_after_suspend_rollback` (`smoke-kind-typed.sh`) | pass, 38 s |
| `local.concurrent_restore_converges_to_one_execution` | pass, 51 s: 20 concurrent connects after a suspend; active generations 5 (after the suspend), 8 (pod vanished, one new generation) and 14 (admission refused, one winner); no late `500` |
| `local.interrupted_streamed_restore_retries_with_new_scope` | pass, 51 s |
| Epoch probe: one sandbox through suspend, start, stop, start, pause, resume, suspend, start | all succeed; see below |

The probe printed the lifecycle, the epoch and the execution generations
(`*` is the active one) after each step:

| Step | Lifecycle | Epoch | Generations |
| --- | --- | --- | --- |
| create | started | 2 | 1* |
| suspend | suspended | 4 | 1 |
| start | started | 6 | 1, 5* |
| stop | stopped | 7 | 1, 5* |
| start | started | 8 | 1, 5, 7* |
| pause | paused | 9 | 1, 5, 7* |
| resume | started | 10 | 1, 5, 7* |
| suspend | suspended | 12 | 1, 5, 7 |
| start | started | 14 | 1, 5, 7, 13* |

Each new generation is the epoch the claim read: a restore claims after
it moves to `restoring` (epochs 5 and 13), and a start from `stopped`
claims before its one lifecycle change (epoch 7). Generations and
lifecycle steps share one clock. Each step moved the epoch only by its
own lifecycle changes: one for pause, resume, stop and a start from
`stopped`, two for a suspend or a restore.

The perf comparison with main runs separately, in a quiet window on the
build box.
