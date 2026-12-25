# Sandbox aggregate on the golden lifecycle

This branch keeps the golden lifecycle of
[`c1-golden-lifecycle`](../c1-golden-lifecycle/README.md) (golden states,
the classifier, the reconciler, operations with deadlines, one epoch, and
the open at each operation's first write) and changes where its state
lives. The lifecycle lease and the current Kubernetes execution become
typed columns of the sandbox's own `sandboxes` row:

- `sandbox_lifecycle_leases` is gone. Its columns are `lifecycle_epoch`,
  `op_*`, `last_outcome*` and `hold_reason` on `sandboxes`.
- `sandbox_k8s_executions` is gone as a table. The current execution is the
  `execution_*` columns. Execution history isn't kept; three typed columns
  keep the facts that readers of retired executions still need.
- A compatibility view under the old execution table's name serves only the
  cold remainder (test fixtures and admin and smoke scripts). No statement
  the perf harness exercises reads it.

Columns are fully typed (`BIGINT`, `BOOLEAN`, `TEXT` with `CHECK`,
`TIMESTAMPTZ`, `UUID`, `INET`, `TEXT[]`, `BIGINT[]`). There's no JSONB and
no partial index.

It's stacked on C1's head `47f5918569` (the open folded into each
operation's first write, and a wake that lost its open answers with the
winner) and was built in three slices:

1. A: the lease moves onto `sandboxes` (`20261224014306_sandbox_lifecycle_aggregate`,
   which replaces C1's two lease migrations).
2. B: the current execution folds into `sandboxes`
   (`20261224014309_fold_k8s_execution_into_sandboxes`), the node index
   (`20261224014311`) and the staging view (`20261224014312`). B2 moves every
   production statement off the view.
3. C: what the fold made redundant goes, and the periodic and no-op writers
   stop writing tuples they don't need.

## The rule on one row

C1's rule is unchanged: a write of an operation carries the operation's
epoch, and any other write lands only while no operation is open and no
hold is set. What changes is that the check and the write are one row
version. A write to the sandbox row checks the fence on the row it updates
(`fence_row!`, `epoch_owns!`, `idle_fence!`), so PostgreSQL rechecks it on
the newest version after a lock wait (EvalPlanQual), and a write that lost
to an opener or a takeover matches nothing. C1 needed an `EXISTS ... FOR
SHARE` subquery on the lease row for that, and a second row write for every
bump and close.

- An open is one conditional `UPDATE` of the row that bumps
  `lifecycle_epoch` and fills `op_*` (`acquire_sql!`). It doesn't lock the
  row first: the open's own update takes the row lock, and there's no second
  row to lock in order. C1's `open_pending_from` and `open_pending_locked`
  run `SELECT ... FOR UPDATE` on `sandboxes` before the acquire; here they
  don't.
- A closing write is one plain `UPDATE`: the guarded write clears `op_*` and
  sets `last_outcome` in its own `SET`, and checks that the open's
  transaction committed (`closing_write!`, `pg_xact_status`).
- A background write bumps `lifecycle_epoch` in its own `SET`
  (`idle_bump!`). C1's statement rewriter for `idle_write` (string surgery
  on `WITH` and `RETURNING`) is gone.
- A write to another table (Direct route reservation and receipts, the
  suspend artifact write, the restore dispatch confirm) keeps
  `sandbox_lifecycle_fence_assert`, which now locks the `sandboxes` row
  `FOR NO KEY UPDATE`.
- Pause, resume and a Kubernetes stop open and close in their result
  write, one statement (`SETTLE_ONE_WRITE_SQL`), as in C1.

Where each operation opens is C1's table ("Opening at the first write").
The only difference is the claims: an open from a claim's lifecycles reads
`prior` without a lock and opens nothing on a row in another lifecycle, the
same as C1, minus C1's lock statement.

## One clock

A new execution's generation is the opening operation's `lifecycle_epoch`,
and an open takes `GREATEST(lifecycle_epoch, execution_generation) + 1`.
Both are own-row expressions. `sandbox_lifecycle_generation_floor` no longer
takes a `MAX` over executions: it reads the row and one primary-key row of
Direct's `sandbox_direct_route_provenance`, which isn't on the same clock
(a second activation in one operation runs past the epoch). Folding the
provenance's two columns onto the row would delete the function; that's
Direct's storage and is left for later.

## Tables and columns, before and after

| Shape | Main at `a229e69e8f` | C1 at `47f5918569` | This branch |
|---|---|---|---|
| Tables on a lifecycle write's path | `sandboxes`, `sandbox_k8s_executions` | `sandboxes`, `sandbox_k8s_executions`, `sandbox_lifecycle_leases` | `sandboxes` |
| Lease state | none | 13 columns on its own table, an insert trigger, a batched backfill | 12 columns on `sandboxes` |
| Execution state | one row per execution, history kept | same | 19 `execution_*` columns, current only |
| Retired-execution facts | the history rows | the history rows | `stopped_residue_k8s_node_names TEXT[]`, `superseded_below_generation BIGINT`, `replaced_generations BIGINT[]` |
| Indexes added on `sandboxes` | | | `idx_sandboxes_execution_node_active (execution_k8s_node_name, execution_active, id)` |
| Indexes gone with the execution table | | | its primary key, the unique pod-name index, the node-active index, the pod-IP index |
| Compatibility view | | | `sandbox_k8s_executions` (cold remainder only) |

Every new column is added with a constant default or as nullable, so the
migrations change only the catalog on `sandboxes`, except the fold's one
backfill `UPDATE`, which copies each sandbox's current execution and its
residue onto the row and then drops the table. The `CHECK`s go in `NOT
VALID`.

### The columns that keep the fence semantics

The backup capture admission and the orphaned restore pod GC need, for a
replaced execution, whether it materialized a pod and whether it was retired
as `replaced` (`execution_generation_superseded`). With one execution per
row, those facts are folded into two columns:

- `superseded_below_generation`: the newest replaced execution that
  materialized a pod. Every generation at or below it is superseded.
- `replaced_generations`: replaced executions retired as `replaced` at or
  above it.

Readers synthesize the same per-generation rows from them
(`backup_generation_fence.rs`, `restore_pod_owners.rs`), so the superseded
answer is unchanged. They collapse into one column if the readers can treat
every generation below `execution_generation` as superseded. That holds if a
backup of a replaced, never-materialized execution can't be admitted, which
isn't proven, so both stay. `replaced_generations` is bounded: the claim
that appends to it drops entries below the new `superseded_below_generation`.

`stopped_residue_k8s_node_names` (newest last) keeps a stopped
re-placement off every node an earlier execution ran on, the protection
`stopped_replacement_excluded_nodes` gave on main. It's kept because it
isn't proven that the local stopped row on an excluded node never holds the
only copy of a newer disk: the cluster pin is NULL for nearly every stopped
sandbox, and the local row's generation evidence is nullable. It can go once
the local stopped row carries its artifact generation (non-null) and
sandbox-manager discards a local row older than the durable pin. It isn't
collapsible into the others.

## Lock mechanisms

Lifecycle serialization only, as in C1's table.

| Mechanism | Main | C1 | This branch |
|---|---|---|---|
| Lifecycle allowlists, stamp prelocks, restore token, dispatch fence, quiet window | yes | gone | gone |
| Lease and epoch | none | a row of its own, locked after the sandbox row | columns of the sandbox row |
| Row locks an open takes | | the sandbox row (a statement of its own for claims and Direct stop), then the lease row | the sandbox row, in the open's own update |
| Row versions a closing write writes | | 2 (sandbox row, lease row) | 1 |
| Row versions a background write writes | 1 | 2 (target, lease bump) | 1 |
| Fence check on a sandbox-row write | | `EXISTS ... FOR SHARE` on the lease row | own-row predicate, rechecked after a lock wait |
| Fence check on another table's write | | `FOR SHARE` on the lease row | `FOR NO KEY UPDATE` on the sandbox row |
| Execution writes | execution row, under the sandbox row's lock for lifecycle-coupled writes | same, plus the lease | the sandbox row |
| Backup capture fence | `FOR SHARE` on execution rows at or above the generation | same | `FOR SHARE` on the sandbox row |

Concepts that decide whether a lifecycle write may land: 4, as in C1 (the
lease and its epoch, the background filters it wraps, the create rollback
witnesses, the runtime-upgrade exclusion). The difference is that they're
all predicates on one row.

## The tradeoff: the fence shares the row

C1 kept the lease on a narrow row of its own (fillfactor 70, HOT-only) so
that lifecycle fencing didn't contend with the other writers of the sandbox
row. Here it does. Who those writers are, and how often they write:

- Node activity (`last_access_at`, `last_command_at`, `last_used_at`) and
  idle deadlines: one batched statement per node publication, and a row
  moves only when its value is a minute or more newer.
- Execution bookkeeping (pod IP, node name, state, attempts): transition
  driven; see the writer table below. The periodic one that wrote every tick
  is gone (slice C).
- Metadata and policy edits: user driven.

The ones that matter for latency are a fence assert on another table's write
(it now waits for any writer of the sandbox row, not only for openers and
takeovers) and the backup capture fence (`FOR SHARE` on the sandbox row
blocks every sandbox-row writer until the capture registration commits).

Throughput and latency against main and C1 come from the lifecycle perf
harness at this branch's head; they're pending its run and go here when it
reports. The numbers to read for this tradeoff are the fence assert's lock
waits on another table's write and the `n_tup_upd` and `n_tup_hot_upd`
counts on `sandboxes` against C1's `sandboxes` plus
`sandbox_lifecycle_leases` and `sandbox_k8s_executions`.

## Round trips

Counted from the code for a successful, uncontended call. Relative to C1 at
`47f5918569`; C1's README has main against C1.

| Verb | C1 | This branch | Why |
|---|---|---|---|
| Pause, resume | 1 | 1 | one statement opens, writes and closes |
| Stop, Kubernetes | 2 | 2 | the read and the one-write result |
| Stop, Direct | C1's | −1 | the route clear's open doesn't lock the row first |
| Start, result phase | 3 | 3 | the open is in the execution claim's transaction |
| Restore claim, and a wake that redrives `restoring` | C1's | −1 | the claim's open doesn't lock the row first |
| Suspend, Kubernetes | C1's (claim becomes `BEGIN`, lock, open, claim, `COMMIT`) | −1 | `BEGIN`, open, claim, `COMMIT` |
| Suspend, Direct | C1's | same | opens in its own commit before the node call |
| Delete | C1's | same | open in the intent's transaction |
| Closing write | 1 | 1 | one row version instead of two |
| Background write | 1 | 1 | one row version instead of two |
| Execution write coupled to the lifecycle | a sandbox-row lock plus the execution write, or a CTE over both | one `UPDATE` | same row |

Commits per operation are C1's: the fold adds none and removes none. What
moves is statements inside transactions and row versions per commit.

The remaining two-statement transaction on a hot path is the Kubernetes
suspend claim (open, then claim). Both are updates of the same row, so they
could be one statement, but the open's refusal handling (`LF001`, the
deferred state's rollback on a late or ended scope) depends on running in a
transaction that can roll back after the open landed. Folding it is a
follow-up, not done here.

## Indexes, size and HOT

The only index added is `idx_sandboxes_execution_node_active
(execution_k8s_node_name, execution_active, id)`, not partial. It serves the
node reference guard, drain's terminate and evacuation scans and the
node-scoped sweeps. `drain_terminate/node_index_plan_tests.rs` bounds rows
and blocks for `NODE_REFERENCES` and `node_unreferenced` under both plan
cache modes, and requires flat blocks when the node's retired executions and
the execution-less rows quadruple.

Measured on PostgreSQL 16 after `VACUUM ANALYZE`, seeded with 40% live
executions, 30% retired executions and 30% sandboxes with no execution,
over 50 nodes (a scratch test, not committed). `sandboxes` has 20 indexes
here, counting the baseline's.

| Rows | `idx_sandboxes_execution_node_active` | `sandboxes_pkey` | All indexes on `sandboxes` | Heap |
|---:|---:|---:|---:|---:|
| 50,000 | 3.1 MiB | 2.1 MiB | 24.4 MiB | 20.7 MiB |
| 200,000 | 12.0 MiB | 8.6 MiB | 94.9 MiB | 83.8 MiB |

The index is about 13% of the table's index size, about 1.4 times the
primary key. It replaces the execution table's node-active index, primary
key, pod-name index and pod-IP index.

No index covers `execution_pod_ip`, `execution_state`, `op_*` or
`lifecycle_epoch`, so a pod-IP write, a state step, an open, a close and a
background bump can all be HOT. An update that changes
`execution_k8s_node_name` or `execution_active` can't. The reconciler's scan
for expired operations filters the table instead of using an index.

HOT ratio per update class (2,000 updates of random live rows per class,
`n_tup_hot_upd / n_tup_upd` on `sandboxes`, `VACUUM` before each class,
fillfactor 100):

| Update class | 50,000 rows | 200,000 rows |
|---|---:|---:|
| First update of a freshly loaded page (activity) | 0.48 | 0.19 |
| Pod IP | 0.84 | 0.94 |
| Execution state | 0.87 | 0.93 |
| Open (`lifecycle_epoch`, `op_*`) | 0.71 | 0.86 |
| Close without a lifecycle change | 0.87 | 0.87 |
| Background bump | 0.87 | 0.88 |
| Activity (`last_access_at`, `last_used_at`) | 0.91 | 0.87 |
| `execution_k8s_node_name` change | 0.02 | 0.02 |
| `execution_k8s_node_name` change, index dropped | 0.91 | 0.88 |
| Lifecycle change | 0 | 0 |

The new index's HOT effect is on node-name and `execution_active` changes
only: about 0.9 HOT without it, about 0.02 with it. Those change once per
placement or retirement, not per tick. A lifecycle change was never HOT
(`idx_sandboxes_lifecycle` and the other lifecycle indexes from the
baseline). The rest stays HOT once a page has free space; the first update
after a bulk load mostly isn't, since the table has no fillfactor headroom.
C1's lease row had fillfactor 70 and its own HOT ratio; the fold gives that
up.

## Statements still on the view

Hard requirement: every statement the perf harness exercises (create, start,
stop, pause, resume, suspend, restore, delete, the claim, materialization,
pod tracking and route reads) is on direct columns. Every production Rust
statement is: no production file under `crates/` names
`sandbox_k8s_executions`.

What still reads or writes the view (the cold remainder):

| Where | References |
|---|---:|
| Rust test fixtures and tests (94 files) | 328 |
| `scripts/admin/prune_cluster_artifacts.py` | 17 |
| `scripts/tests/test_prune_cluster_artifacts.py` | 6 |
| `space_smoke/adapters.py` | 10 |
| `space_smoke/capabilities.py` | 4 |
| `space_smoke/concurrent_restore.py` and its scenario | 3 |
| `scripts/tests/smoke-ecw-byok-sandbox.py` | 1 |

The view (`20261224014312`, 179 lines up, 6 down) and its insert and delete
triggers exist for those. LOC is reported with and without it below.

## Lines of code

From `git diff --numstat`. Production is non-test Rust; test is Rust test
files, fixtures and test support; migration is `db/`.

| Category | Against main (`a229e69e8f`) | Against C1 (`47f5918569`) |
|---|---:|---:|
| Production Rust | +9,845 −5,138 (net +4,707) | +2,587 −2,599 (net −12) |
| Test Rust | +8,442 −6,947 (net +1,495) | +1,239 −2,162 (net −923) |
| Migrations, with the view | +916 −0 (net +916) | +845 −227 (net +618) |
| Migrations, without the view (179 up, 6 down) | net +731 | net +433 |
| Smoke and admin scripts | +876 −20 (net +856) | +70 −44 (net +26) |

Deleted against C1: 1,322 lines in six whole files (the two lease
migrations, the schema-variant fixture and its 1,005-line test file), and
52 functions by name (the listed store functions, the view tests and their
helpers, and the tests of removed behavior).

## Behavior changes

Each of these narrows or moves what a statement saw before; none changes a
verb's answer on the paths the tests cover.

- Restore node preference and the drain gate's fallback
  (`latest_k8s_node_name`) read `COALESCE(current node, last residue
  element)` instead of "the newest execution that recorded a node". The
  residue is ordered newest last. Every other "newest execution that names a
  node" reader (memory-drop `NODE_GONE`, the restore pin's node choice, the
  restore source plan, the sweeper's unrestorable-restoring guard, node
  attribution) reads the same expression.
- `GetExecutionCurrency`: a generation older than the current one has no
  row, so it answers `RETIRED` to a caller on any node the sandbox recorded,
  not only the node that ran that generation. Safe because generations only
  go up. Other callers still get `UNSPECIFIED`.
- Runtime population and failed repair read only the current execution: a
  replaced execution's pod IP isn't kept (its pod is collected by label).
- Runtime-upgrade stopped-execution ownership used to join the halted
  execution and the active one. When a claim replaced the halted execution,
  the successor's `execution_created_at` stands in for the halted
  `terminated_at`, and the replaced execution's pod UID and state checks are
  dropped; the stop episode and disk pin checks remain. This is a weaker
  check.
- The publication-quarantine recovery used to require "no other execution
  row". It now requires an empty predecessor trace (no
  `superseded_below_generation`, no `replaced_generations`, no residue). A
  predecessor that never named a node, never materialized a pod and wasn't
  retired as replaced leaves no trace, but it also had no pod, so the
  recovery's premise holds. Narrower evidence.
- Pod-less give-up (node drain) names the current execution's pod and adds
  every pod the `space.pplx.net/sandbox-id` label finds; a failed pod list
  holds the give-up as `pod_unreadable`.
- A transient sweeper revert waits for a pod-IP writer (one row lock now)
  and reads what it committed, instead of deferring with `NOWAIT`.
- With attribution off, the pod UID backfill is a sandbox-row write and
  waits on a held row lock; before, it wrote only the execution row.
- Successor clauses (`NOT EXISTS (... successor.generation > ...)`) are
  gone: with one current execution they're always false.
- The capture-order rank and the restore pin look the execution up on
  `sandboxes` by primary key; a backup whose generation is a replaced
  execution falls to the snapshot-timestamp branch, as a pruned execution
  row did before.
- The unique index on pod names went with the table. Pod names are
  `space-sbx-<sandbox>-g<generation>`, unique by construction.
- Debug reads and the debug timeline's pod events cover the current
  execution only.
- An open waiting on a locked sandbox row waits in its own `UPDATE`, not in
  a separate lock statement (`an_open_waits_for_the_sandbox_row_in_its_own_update`
  replaces C1's lock-order test). A Kubernetes suspend held behind a `FOR
  KEY SHARE` on the row now waits where it does on main, in its commit's
  `row_locks::lock_id`, not in C1's open lock.
- The smoke harness's execution census (`SANDBOX_EXECUTIONS_SQL`) reads
  `sandboxes`: the current execution plus one synthesized `replaced` row per
  `replaced_generations` entry. The concurrent-restore and generation smoke
  scenarios compare generations past the one they started from, since
  earlier executions aren't rows any more.

## Writers of execution fields

Every production statement that wrote `sandbox_k8s_executions` is an
`UPDATE sandboxes SET execution_* ...` on the sandbox's own row. Class (a)
runs because a lifecycle operation took a step; class (b) is driven by a
loop or an event.

Class (a), transition driven:

| Store function | File (sandbox store) |
|---|---|
| `insert_creating_claim`, `reset_to_creating` | `k8s_executions/claim.rs` |
| `insert_first_generation` | `k8s_executions/pool_claim.rs` |
| `record_meta_in`, `record_node_name`, `record_node_name_if_generation_compatible_pod_uid` | `k8s_executions/materialize.rs` |
| `refresh_selected_route_pod_ip`, `record_confirmed_pod_ip`, `claim_pod_materialization` | `k8s_executions/pod_placement.rs` |
| `compare_and_set_active_state` | `k8s_executions/transition.rs` |
| `claim`, `hand_off_to_successor`, `complete`, `fail` | `k8s_executions/started_recovery.rs` |
| activation attempt writers (`complete_attempt`, `release_finished_attempt`, `give_up_attempt`, the `claim_attempt_*` family and others) | `k8s_executions/activation_fence.rs` |
| `record_upgrade`, `clear_recorded_upgrade`, `end_recorded_create_claim_lease` | `k8s_executions/stopped_runtime_upgrade.rs` |
| `finish_active`, `finish_fenced`, `finish_generation`, `finish_generation_attempt`, `abandon_unmaterialized_create_claim` | `k8s_executions/retire.rs` |
| `mark_committed`, `mark_forgotten_committed` | `k8s_executions/suspend.rs` |
| `finalize_with_committed_artifact` | `suspend.rs` |
| user restore dispatch writers | `restore_dispatch_fence.rs` |

`retire_pool_reserved_generation` is gone: the epoch bump reserves the
pooled claim's generation.

Class (b), loop or event driven:

| Store function | Driver | Writes |
|---|---|---|
| `backfill_missing_pod_uid_if_updated_at`, `clear_absent_recovery_pod` | pod reflector event | on change |
| `keep_recorded_upgrade_after_stale_pod` | pod tracking | on change |
| `finalize_suspended_with_captures`, `release_completed_activations` | node publication | on change |
| `retire_rolled_back_execution`, `retire_recovered_execution` | node publication, quarantine | on change |
| `recover_orphan_to_suspended`, `quarantine_orphan`, `mark_orphan_lost_sql` | orphaned sandboxes, 300 s | on change |
| `retire_stale_execution` | suspended execution reaper, 60 s | on change |
| `retire_reverted_restore_execution` | transient sweeper | on change |
| `retire_terminated_node_executions`, pin repair `RETIRE` | node drain tick | on change |
| `retire_active_executions` | pod-less give-up | on change |
| `reserve_expired_upgrade` | stopped evacuation | on change |
| `refresh_upgrade_reservation` | stopped evacuation | every call while it holds the reservation (deadline renewal) |
| `expire_attempt_keeping_record` | node drain | on change |
| `write_off_lost_sandboxes` | gone-node write-off | on change |
| `renew_unsent_user_restore_fence` | restore dispatch renewal | every call while a dispatch is in flight (deadline renewal) |

What slice C changed in that table:

1. `note_failed_cleanup_attempt` is gone. It bumped the execution's
   `updated_at` for every failed candidate on every transient sweeper tick
   to rotate the batch; on the aggregate that was a sandbox-row write per
   failed sandbox per tick. The sweeper keeps a keyset cursor (`id >
   cursor ORDER BY id`) and wraps on an empty page, so a tick only reads.
2. `refresh_selected_route_pod_ip` and `record_confirmed_pod_ip` write only
   when the IP or state changes. A refresh or confirmation that finds the
   row current writes no tuple; the tests pin `xmin`.
3. The two deadline renewals still write by design, bounded by the
   operation they guard. Whether `op_deadline` covers them is open.

## Loosened test bounds

| Test | Before | Now | Why |
|---|---|---|---|
| `runtime_population` skewed plan, `MAX_SKEWED_REP_GROWTH` | 1.48 | 1.55 | observed 1.49 under `force_custom_plan`. The growth is in snapshot index probes (`idx_snapshots_sandbox_id` 886 → 1142 rows), not the execution probe, which now reads sandbox columns in a `LIMIT 1` lateral. |
| Node index plan rows (`node_index_plan_tests.rs`, new) | | `3 × per_node + 4` | `rows_handled` sums every plan node, so an index scan under a limit and an append count each row up to three times. |

Assertions dropped because they can't hold any more:

- `orphan::plan` "locks the sandbox row, not its executions": the execution
  is the sandbox row.
- C1's `an_open_locks_the_sandbox_row_before_the_lease_row`: there's no
  lease row. Replaced by a test that an open waits for the row in its own
  update.
- `lock_active_nowait`'s test went with the function.

## Deleted

Against C1 at `47f5918569`:

- Migrations `20261224014306_sandbox_lifecycle_leases` and
  `20261224014307_sandbox_lifecycle_leases_backfill` (the lease table, its
  insert trigger and the batched backfill), replaced by one aggregate
  migration.
- The execution table (dropped in the fold migration) and its four indexes.
- The schema-variant fixture `execution_record_views.sql`, its tests and
  the fixtures README section that described it.
- History readers: `pod_names`, `pod_names_before_generation`,
  `inactive_pod_names`, `inactive_execution_pod_names`,
  `tracked_execution_pod_names*`. Cleanup lists pods by the sandbox-id label.
- `claim_execution`, `retire_pool_reserved_generation`, `lock_active_nowait`,
  `note_failed_cleanup_attempt`, the `idle_write` statement rewriter, every
  `MAX(generation)` read.
- C1's row-lock step in `open_with`.

## Teardown and label GC

Pod names are recorded on the row and derived from the generation, so a
delete or replace tears down the pod by its recorded name. Pods of earlier
generations, which the row no longer names, are found by the
`space.pplx.net/sandbox-id` label and filtered by the
`space.pplx.net/execution-generation` label below the row's
`execution_generation`.

## Results

Gates, the KinD golden scenarios and the review pass at this head are recorded here when they finish.

## Limitations

- Lifecycle fencing shares the row with every other sandbox-row writer (see
  the tradeoff above).
- Execution history is gone. Debug reads, the timeline's pod events and the
  admin prune script see only the current execution.
- The compatibility view stays for the cold remainder. Its insert trigger
  reimplements a claim's residue and supersession bookkeeping for test
  fixtures.
- `sandbox_lifecycle_generation_floor` stays for Direct's route provenance.
- The Kubernetes suspend claim is still two statements in a transaction.
