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
- Nothing reads the old execution table's name: test fixtures and the admin
  and smoke scripts read and write `sandbox_execution` directly (G7 removed
  the compatibility view).

Columns are fully typed (`BIGINT`, `BOOLEAN`, `TEXT` with `CHECK`,
`TIMESTAMPTZ`, `UUID`, `INET`, `TEXT[]`, `BIGINT[]`). There's no JSONB and
no partial index.

It's stacked on C1's head `5017deb49c` (the open folded into each
operation's first write, and a wake that lost its open answers with the
winner) and was built in three slices:

1. A: the lease moves onto `sandboxes` (`20261224014306_sandbox_lifecycle_aggregate`,
   which replaces C1's two lease migrations).
2. B: the current execution folds into `sandboxes`
   (`20261224014309_fold_k8s_execution_into_sandboxes`), the node index
   (`20261224014311`) and the staging view (`20261224014312`). B2 moves every
   production statement off the view; G7 removes it.
3. C: what the fold made redundant goes, and the periodic and no-op writers
   stop writing tuples they don't need.

## Pillars

| Pillar | What it is | Status |
|---|---|---|
| Golden lifecycle (G2 and G3) | C1's golden states, classifier, reconciler, operations with deadlines and one epoch per sandbox | In place, from C1. This branch moves its state onto the row and folds the open into each operation's first statement, and G14 makes the graph the admission gate for every request. See [Admission gate (G14)](#admission-gate-g14) |
| Sandbox aggregate (G1) | One typed `sandboxes` row holds the lease and the current execution, with no JSONB | In place (slices A, B and C), with statement-count folds in progress |
| Unified placement (G6) | One execution shape for Kubernetes and Direct: Direct's route identity moves onto `sandbox_execution`, its provenance table goes, and the generation is the lifecycle epoch for both | In place (slice E). See [Unified placement (G6)](#unified-placement-g6) |

The delete contract (slice D) is in place: once a delete is accepted, every
later operation answers not-found, and a failed teardown is retried rather
than reverted. See [Delete contract vs main](#delete-contract-vs-main).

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
- A background write bumps `lifecycle_epoch` in its own `SET` and checks
  that no operation is open and no hold is set on the same row. Statements
  written with the macros do that directly (`idle_bump!`, `idle_fence!`).
  The ones passed through `idle_write` get it from its rewriter, which puts
  the bump and the check into the outer `UPDATE sandboxes` (40 call
  sites). There's no CTE over a second table.
- A write to another table (Direct route reservation and receipts, the
  suspend artifact write, the restore dispatch confirm) keeps
  `sandbox_lifecycle_fence_assert`, which now locks the `sandboxes` row
  `FOR NO KEY UPDATE`.
- A Direct suspend opens and closes in its result write, one statement
  (`SETTLE_ONE_WRITE_SQL`), as in C1. Stop and kill (from G10) and pause
  and resume (from G13) open in a commit of their own before the node call
  instead, and their result is the closing write.

Where each operation opens is C1's table ("Opening at the first write").
The only difference is the claims: an open from a claim's lifecycles reads
`prior` without a lock and opens nothing on a row in another lifecycle, the
same as C1, minus C1's lock statement.

## One clock

A new execution's generation is the opening operation's `lifecycle_epoch`,
and an open takes `GREATEST(lifecycle_epoch + 1, execution_generation + 1)`
(`epoch_floor!`), reading the sandbox's one execution row. That holds for
both substrates since slice E: a Direct activation's route generation is the
epoch too, and Direct's provenance table and
`sandbox_lifecycle_generation_floor` are gone. See
[Unified placement (G6)](#unified-placement-g6).

## Tables and columns, before and after

| Shape | Main at `a229e69e8f` | C1 at `5017deb49c` | This branch |
|---|---|---|---|
| Tables on a lifecycle write's path | `sandboxes`, `sandbox_k8s_executions` | `sandboxes`, `sandbox_k8s_executions`, `sandbox_lifecycle_leases` | `sandboxes` |
| Lease state | none | 13 columns on its own table, an insert trigger, a batched backfill | 12 columns on `sandboxes` |
| Execution state | one row per execution, history kept | same | 19 `execution_*` columns, current only |
| Retired-execution facts | the history rows | the history rows | `stopped_residue_k8s_node_names TEXT[]`, `superseded_below_generation BIGINT`, `replaced_generations BIGINT[]` |
| Indexes added on `sandboxes` | | | `idx_sandboxes_execution_node_active (execution_k8s_node_name, execution_active, id)` |
| Indexes gone with the execution table | | | its primary key, the unique pod-name index, the node-active index, the pod-IP index |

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

## The hot/cold split (P4)

`20261226000300_split_sandbox_execution` moves the 22 execution columns
(the 19 `execution_*` columns and the three retired-execution facts) off
`sandboxes` onto a narrow child, `sandbox_execution`, one row per sandbox,
keyed by `execution_sandbox_id` (`ON DELETE CASCADE`). The parent keeps
identity, the lifecycle, `lifecycle_epoch`, the op slot and placement. The
epoch lives only on the parent. The columns keep their names, so a read
joins the child once and reads them unqualified.

Why: an execution write rewrote the whole `sandboxes` row. The perf
harness's attribution put that write at about 255 µs against 48 µs for
main's write to `sandbox_k8s_executions`: about 55% user triggers, 34% row
width and 20% secondary indexes. The child has no user triggers, two
indexes (its primary key and `idx_sandbox_execution_node_active
(execution_k8s_node_name, execution_active, execution_sandbox_id)`) and a
226-byte row against 498 bytes. On PostgreSQL 16, 50,000 rows, 16 clients
(a scratch probe, not committed):

| Write | Wide `sandboxes` row | Child row |
|---|---:|---:|
| HOT-eligible execution write | 0.31 to 0.33 ms | 0.095 to 0.097 ms |
| Same, child behind the parent lock (`FOR SHARE`) | | 0.097 to 0.101 ms |
| Node-name write (index maintained) | 0.38 to 0.41 ms | 0.102 to 0.105 ms |
| Read of parent and execution | 0.18 ms | 0.17 ms (one join) |

The child row always exists: the migration copies one per sandbox, and an
`AFTER INSERT` trigger on `sandboxes` makes one per new sandbox (`ON
CONFLICT DO NOTHING`, so a statement can insert both through a CTE).
`idx_sandboxes_execution_node_active` goes with the columns.

### Lock order

Every statement that writes the child, or writes the parent from the
child's values, takes both rows in one statement, parent first. A parent
write that reads execution columns locks both in a derived table:

```sql
UPDATE sandboxes s_w SET ...
  FROM (SELECT p.*, x.* FROM sandboxes p
          JOIN sandbox_execution x ON x.execution_sandbox_id = p.id
         WHERE p.id = $1
         FOR NO KEY UPDATE OF p FOR SHARE OF x) s
 WHERE s_w.id = s.id AND ...
```

(`locked_sandbox!`). The hot writes (the fused open-and-claim of create,
start, restore and suspend, and the restore's completion) list the columns
they read instead of `p.*, x.*`: a wider derived row costs plan width and a
bigger row copy for the recheck, and buys nothing. A child write locks only
the parent in its derived table, with the parent columns it reads, and
reads the child from the row it writes; it writes no parent version:

```sql
UPDATE sandbox_execution sx_w SET ...
  FROM (SELECT p.id FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) s
 WHERE sx_w.execution_sandbox_id = s.id AND <fence on s> AND <tests on sx_w>
```

The `UPDATE` locks the child after the derived table locked the parent, so
the order is the same, and PostgreSQL rechecks a written row's tests on its
newest version after a wait. Locking the child in the derived table as well
(P4's first form) scanned it twice, joined it and copied the whole joined
row for the recheck, for nothing the `UPDATE`'s own lock doesn't give. The
rules:

1. Parent before child, everywhere. The parent's `FOR NO KEY UPDATE`
   serializes a sandbox's writers the way the single row's lock did, so the
   child's `FOR SHARE` never meets another sharer that wants to upgrade.
2. The fence (the epoch) is checked on the locked parent version. A child
   write that waited out an epoch bump rechecks the newer parent and lands
   nowhere.
3. A parent statement reads execution values only from the locked derived
   table. After a lock wait, PostgreSQL rechecks only the rows the statement
   locked or writes; a plain `FROM sandbox_execution` join or a sub-select
   keeps the version it read before the wait.
4. `FOR SHARE`, not `FOR KEY SHARE`, on the child: `FOR KEY SHARE` doesn't
   conflict with a non-key update, so it doesn't wait for a concurrent
   execution write and returns the stale version.
5. The parent lock is `FOR NO KEY UPDATE`, not `FOR SHARE`, even for a
   statement that writes only the child: two `FOR SHARE` holders that both
   then update the parent deadlock on the upgrade.
6. The epoch floor (`epoch_floor!`, used by every open and takeover) reads
   the child's generation through the same parent-then-child lock, so an
   open that waited out a mint lands past the generation it committed. The
   SQL `sandbox_lifecycle_generation_floor` locked the same way until G6
   dropped it.

`lifecycle_lease/tests/execution_split_tests.rs` checks rules 2, 3 and 6
under a real lock wait (including that the plain join does act on the stale
row), and runs eight workers through interleaved single-statement and
two-statement transactions of both orders, which must finish with no
deadlock.

One reader locks both rows `FOR SHARE` instead, as the single row was
locked before the split: the backup capture fence
(`share_lock_from_generation`). It writes neither row, and a writer can't
reach the child without the parent's `FOR NO KEY UPDATE`, which waits for
it.

Child-only sub-selects inside a write (the activation owner guard, the
restoring-episode sweeps' `overdue` and `unrestorable`) read the statement
snapshot, as their self-join sub-selects did on the wide row.

## The updated_at trigger (P5)

`20261226000255_sandboxes_trigger_guards` gave `sandboxes_set_updated_at`
a `WHEN` that compares 48 columns of `NEW` and `OLD`, so the function runs
only when a non-bookkeeping column changed. PostgreSQL compiles a trigger's
`WHEN` once per statement execution, whether or not the trigger fires; the
perf harness measured that at about 78 µs per single-row `UPDATE` of
`sandboxes`. `20261226000301_sandboxes_updated_at_compare_in_body` keeps the
behavior and moves the cost: the `WHEN` checks only that the update left
`updated_at` as it was, and the new function
`sandboxes_touch_updated_at_if_changed` does the 48-column comparison in its
body, whose plan PL/pgSQL caches for the session.

`updated_at` still moves to `NOW()` exactly when an update leaves it as it
was and changes a compared column; activity stamps, the op slot, the epoch
and other bookkeeping don't move it, and a value the update sets itself is
kept. `tests/trigger_guards_tests.rs` checks the function's comparison
against the catalog's columns and pins each of those cases.

One difference from the `WHEN`: PL/pgSQL resolves `NEW.<column>` by name
when it runs, where the `WHEN` bound columns by position. A migration that
renames a `sandboxes` column must update the function in the same
transaction, or every `sandboxes` update fails; the catalog test fails first.
A substrate test that renamed `auto_lifecycle_json` to make the create's
policy reload fail now stores an undecodable value instead.

## Unified placement (G6)

Slice E (`20261226000303_direct_identity_into_execution`) gives both
substrates one execution shape: a Direct sandbox's route identity lives on
its `sandbox_execution` row, the row a Kubernetes execution already uses,
and both mint generations from the lifecycle epoch.

| Direct route identity (before) | `sandbox_execution` (after) |
|---|---|
| a row in `sandbox_direct_route_identities` | `execution_active` with `execution_state = 'running'` and no pod |
| `route_generation`, `execution_generation` | `execution_generation` (the higher of the two) |
| `current_node_id` | `execution_node_id` (new, Direct-only) |
| `activation_attempt_id` | `execution_route_activation_id` |
| `updated_at` | `execution_created_at`, `execution_updated_at` |
| `substrate_kind`, `pod_uid` | gone: always `space` and `NULL` |
| `sandbox_direct_route_provenance` | gone: a cleared route retires the execution and keeps its generation, and the epoch only grows |

### The discriminator

A Kubernetes execution has a pod and a Direct one never does, so
`execution_pod_name IS NOT NULL` tells them apart on the child alone. It's
named once, in `pplx-space-sandbox-execution`: `k8s_execution!(alias)` for
Kubernetes readers (about 110 predicates use it) and `direct_route!(alias)`
(`active AND execution_pod_name IS NULL`) for Direct's. Test fixtures and
the smoke and admin scripts spell the same predicate out.

A `CHECK` can't span the parent and the child, so the rule that an
execution with a generation has a pod exactly when its sandbox's
`managed_by` is Kubernetes is a census,
`test_support::reads::execution_shape_mismatches`. Its own test crosses
each shape, and every Direct substrate test that reads a stored route
identity asserts it's empty for the whole database.

### The node-ID seam

`execution_node_id` is set only by Direct. Kubernetes keeps
`execution_k8s_node_name`, because a pod can land before its node's row
exists. Readers that need one node id take
`COALESCE(direct_route.execution_node_id, s.active_node_id)`. The later fix
is to register the node before scheduling onto it, so Kubernetes can write
the id too.

### Generation is the epoch

- Inside a lifecycle operation, a Direct activation runs at the operation's
  epoch and writes nothing to reserve it.
- Outside one (an implicit wake from runtime access, a control verb's
  fallback wake, a pooled create's wake), the activation is an operation of
  one write: `lifecycle_lease::activation_generation` bumps the epoch past
  the row's and its execution's generation in one `UPDATE` that lands only
  while no operation is open and no hold is set.
- Every attempt of an operation bumps the epoch (`Acquired::Opened.retry`).
  C1 reopened a retried operation at its old epoch; here a retry's
  activation is always newer than the failed attempt's.
- A node's route token still carries a route and an execution generation.
  They're stored as one, the higher of the two. A legacy identity whose two
  generations differed refuses its route until the next activation, which
  sandbox-manager treats as a refreshable mismatch.
- A restore claim outside an operation bumps the epoch the same way, and
  the restore activates at the claim's epoch. A cross-node restore's
  candidates all run at that one generation; their activation attempt IDs
  tell them apart, and the worker admits a same-generation claim only when
  it's the same claim.
- A two-step create (create, then start) starts with the route identity its
  create returned instead of reserving a second generation.
- Because any epoch bump may have reserved a generation, a `restoring` row
  is adopted only while its epoch still equals the record's generation: the
  claim's owner stopped after its receipt and nothing moved the epoch since.
  After an expired claim is taken over, the wake restores elsewhere and
  keeps the source record.
- Direct leaves `execution_activation_attempt_*` NULL; those are
  Kubernetes's claim fields.

### What else changed

- The reservation no longer reads the source node's retained route history
  (`recover_direct_route_provenance`) and no longer refuses a node that
  reports Kubernetes ownership. The migration lifts each epoch to the
  highest generation either Direct table recorded, so the next activation
  is newer than any of them; a node history the database never saw is a
  limitation listed below.
- The live adoption's "one generation" is now the route's generation equal
  to the epoch and the record's. Its candidate lock covers the execution row
  too, so it waits out an uncommitted route write instead of deciding past
  it (`adoption_waits_out_a_route_writer`). Every route writer locks the
  `sandboxes` row first, the same order.
- The admin listing by node reads `sandbox_execution` by
  `execution_node_id`, which has no index; the identity table had none on
  `current_node_id` either.
- `pplx-space-direct-store` now writes `sandbox_execution`, which
  `pplx-space-sandbox-store` owns, so `ARCHITECTURE.toml` lists it as a
  co-writer of that table and as a user of `pplx-space-sandbox-execution`.
  Its writes skip any execution with a pod and never set one. The grant is
  temporary: it goes when the Direct route verbs move into sandbox-store.
- The migration is one forward step, listed under
  [Limitations](#limitations).

## One BEFORE UPDATE trigger (P7)

After P5, `sandboxes` still had five `BEFORE UPDATE` triggers, each with a
`WHEN`. At 64 workers the API-shaped A/B put the tip's user-facing p99 above
main's with CPU per op 2.6% higher, and the profile's biggest excess was
trigger `WHEN` evaluation and the per-statement compile of those quals.
`20261226000302_sandboxes_one_before_update_trigger` replaces the five with
one unguarded trigger, `sandboxes_before_update`. Its function runs the five
bodies in the order PostgreSQL fired the triggers (by name), each under its
old `WHEN`, so every block sees `NEW` as the blocks before it left it, as
the triggers did. Each block is labeled with the trigger it replaces, which
code comments still cite. The old functions stay for the down migration.

`tests/trigger_guards_tests.rs` now checks that `sandboxes` has exactly one
`BEFORE UPDATE` row trigger with no `WHEN`, and checks its comparison
against the catalog. The behavior tests are unchanged. A test can no longer
disable only the lifecycle stamp; the one drain test that did only wrote
`lifecycle_changed_at` without a lifecycle change, so it didn't need to.

The CHECK constraints stay: the branch adds three to `sandboxes` (the epoch
floor, the op slot's all-or-none and the outcome pair), and none is implied
by another constraint.

### Performance after P7

An API-shaped A/B of main, the P6 tip and P7 (three interleaved reps per
cell) closed the perf pass:

| Measure, P7 vs main | Result |
|---|---|
| Throughput, closed w16 / w64 | +0.5% / +4.2% |
| Throughput, open loop at 3,900 and 4,735 ops/s | Every build held the rate |
| Pod CPU per op | -0.8% to -1.7% |
| Postgres foreground CPU per op | +0.6% to +1.2% (P6: +4.5% to +5.6%) |
| User-facing p99, open loop at 3,900 ops/s | -2% to -10% on all six ops |
| User-facing p99, open loop at 4,735 ops/s (service time) | -3% to -17% on all six ops |
| User-facing p99, closed w16 | -2% to +2% |
| User-facing p99, closed w64 | create -44%, restore -43%, start +6%, pause +33%, resume +35%, stop +12% |

Main's closed-w64 create and restore p99 was bimodal across sessions (about
20 ms in one, about 39 ms in the next), so that cell is noisy.

Open items:

- Closed-w64 p99 of pause and resume (+33%, +35%), and of start and stop.
- Pod CPU quota burstiness: P7 uses less CPU per op on average but hits the
  pod's quota in more 100 ms periods than main (3.6% vs 0.9% at 3,900
  ops/s, 13.9% vs 0.3% at 4,735, 91% vs 14% at closed w64, where main stays
  below the quota). The cause isn't established yet.
- `CHECK` evaluation. A w64 profile (two reps per build) puts P7's backend
  cycles per op 1.2% below main's and its trigger frames at 442 kcycles per
  op against main's 1,022, with no `WHEN` cost left. `ExecConstraints` is
  671 kcycles per op against main's 504, 386 of them deserializing the
  `CHECK` expressions (main: 286). That's at most about 1.6% of P7's
  cycles, and the three `CHECK`s the branch adds aren't implied by others,
  so they stay. The larger remaining excesses are executor startup (+265)
  and `munmap` (+178).
- After E, the same A/B's closed-w16 stop p99 is 8% above main's (4.5%,
  0.21 ms, above P7's), and every closed-w64 p99 sits 0.3 to 0.6 ms above
  P7's, while w64 throughput stays 3.4% above main's and open-loop p99 stays
  below it. E adds no statement or lock to stop: the control plane's stop
  path is unchanged, and the epoch floor it writes through lost the
  provenance read. What E changes on that path is schema: the nullable
  `execution_node_id` column and a rewritten
  `sandbox_execution_identity_check` (six clauses, as before), both on
  every execution write. The cause isn't established.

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

## Statements per verb

Counted with `pg_stat_statements` (`track = all`, `track_utility = on`, so
`BEGIN` and `COMMIT` count) by the lifecycle perf harness's profile: one
worker, 300 operations per verb on a 10,000-sandbox template, statistics
reset before each verb, foreground role only. That's a unit-level count, not
a perf run. Round trips are top-level calls; statements include nested ones
(a function's own queries, `sandbox_lifecycle_fence_assert`'s lock).

Main is `a229e69e8f`. C1 is `cc47fd54a5` (its `5017deb49c` changes only a
smoke scenario and docs). This branch was counted at `1c62095a02`; the code commits after it add
no statement the profile runs: `82730adb39` (rustfmt, the epoch floor's
move to `direct/epoch_floor.rs`, and a pause or resume check that answers
from a row the harness doesn't pass), `7d483e78fd` (the raced-wake check's
two reads, which only a refused wake makes, and one more column in the
one-statement settle's `SET`) and the takeover's extra column.

| Verb | main round trips | C1 round trips | c2-on-c1 round trips | main statements | C1 statements | c2-on-c1 statements |
|---|---:|---:|---:|---:|---:|---:|
| create | 11 | 11 | 11 | 12 | 13 | 11 |
| pause | 1 | 1 | 1 | 1 | 3 | 1 |
| resume | 1 | 1 | 1 | 1 | 3 | 1 |
| stop | 5 | 3 | 3 | 5 | 5 | 3 |
| start | 12 | 11 | 10 | 13 | 14 | 10 |
| restore | 18 | 19 | 15 | 19 | 23 | 15 |
| suspend | 14 | 19 | 15 | 14 | 22 | 15 |
| delete | 14 | 16 | 15 | 14 | 20 | 15 |

The harness calls the gate without the row it loaded (`guard`), so stop,
start, restore, suspend and delete here pay the gate's peek
(`lifecycle_lease:1318`, one primary-key read). The API's handlers pass the
row they already loaded (`guard_seen`), which skips that read, so in the
service each of those verbs is one round trip lower than the table shows.
That peek is the whole difference where this branch is above main: suspend
(15 against 14) and delete (15 against 14) run main's statements one for
one, folded onto `sandboxes`, plus the peek.

Fewer statements doesn't mean less database time. The same profile's time
in the database per operation (the sum of top-level `mean_ms` times calls)
and the harness's p50 are:

| Verb | main DB ms | C1 DB ms | c2-on-c1 DB ms | main p50 ms | C1 p50 ms | c2-on-c1 p50 ms |
|---|---:|---:|---:|---:|---:|---:|
| create | 1.13 | 1.15 | 1.91 | 9.48 | 9.48 | 10.43 |
| pause | 0.26 | 0.37 | 0.37 | 1.57 | 1.74 | 1.82 |
| resume | 0.23 | 0.33 | 0.35 | 1.47 | 1.62 | 1.74 |
| stop | 0.31 | 0.47 | 0.66 | 3.09 | 3.27 | 3.42 |
| start | 0.66 | 0.78 | 1.66 | 6.63 | 6.98 | 7.90 |
| restore | 1.40 | 1.62 | 2.32 | 10.57 | 11.16 | 11.46 |
| suspend | 1.00 | 1.20 | 1.43 | 6.06 | 7.20 | 6.99 |
| delete | 0.50 | 0.63 | 0.81 | 5.36 | 5.84 | 5.95 |

Every write that used to land on the narrow execution or lease table now
updates `sandboxes`, and each such update averages about 0.3 ms here
against 0.09 to 0.17 ms for main's writes to `sandbox_k8s_executions`
(`sandboxes` carries 20 indexes; main's execution table had seven). Create pays
that on the three writes that moved (the mint and the two materialize
writes), start on four (those plus the epoch bump). That's the tradeoff
above, measured at one worker on an idle box; main and C1 were profiled in
an earlier run on the same box, so the p50 columns carry run-to-run noise.
The perf harness's concurrent runs are the numbers to judge it by.

### What pass 2 folded

1. The open moves into the first write's `SET`. The suspend claim
   (`OPEN_AND_CLAIM_SQL`), the execution mint (`OPEN_AND_MINT_SQL`), the
   delete mark (`OPEN_AND_MARK_DELETING_SQL`) and the user restore claim
   (`OPEN_AND_CLAIM_USER_RESTORE_SQL`) each open the operation and do their
   write in one `UPDATE`. The Kubernetes suspend claim is one autocommit
   statement, not `BEGIN`, open, claim, `COMMIT`.
2. The generation floor is inlined into that `UPDATE` (`epoch_floor!`, and
   `epoch_floor` for statements built at run time, with a test that the two
   agree). `sandbox_lifecycle_generation_floor` had no Rust callers left,
   and G6 drops it.
3. The gate takes its peek from the sandbox row the handler already loaded
   (`Sandbox::seen_lease`, `guard_seen`, `guard_joining_seen`).
4. A fence check right after an open in the same transaction is skipped
   (`open_pending_fenced`, `scope_opened`): the open set the epoch under the
   row lock that transaction holds.
5. Where a row count can refuse, the fence is an inline own-row predicate
   (`fence_row!`) instead of a `sandbox_lifecycle_fence_assert()` call: the
   delete's `DELETE`, the suspend's committed-artifact finalize (in its CTE
   and its outer `UPDATE`) and its missing-pod finalize. No row means
   refused or gone, and `refuse_if_present` tells which.
6. The mint's fence is in its generation read when the operation opened
   earlier: `SELECT ... FOR NO KEY UPDATE` with `fence_row!`, and only on no
   row does it call `assert_fence` to tell a refusal from a gone row.
7. The restore's three window-preserving reverts fence on the row in their
   `UPDATE`. On zero rows they call `assert_fence` and, if it passes, rerun
   the update.
8. A committed top-level restore-claim open records no transaction
   (`note_open_committed`), so the operation's later writes and the gate's
   close don't read that transaction's status (`open_landed`).

Plus C1's raced-wake winner check, ported to the row: a wake that lost its
open answers from the winner only if the winner's operation is the same wake,
it's the last operation that opened (`op_key_epoch`, which only an open
writes), it completed with the row `started`, and nothing is open or held.
C1 also required that no bump had moved the epoch since that open
(`op_key_epoch = lifecycle_epoch`). That loses a race on KinD: the node's
activation receipt for the restored pod is a background write that bumps the
epoch a few tens of milliseconds after the restore closes, and a refused wake
that reads the row after it gets `409` though the restore it lost to did its
work. Here a bump that opens nothing leaves the answer standing; a settle
that opens and closes in one statement clears `op_key_epoch`, so its outcome
isn't credited to the last keyed open.

Semantics notes:

- The fused open has no equality guard on the prior epoch: it opens on
  whatever row its predicate (lifecycle, no open operation, no hold)
  matches, and the origin is the lifecycle of the row it wrote (`SET`
  expressions see the old row).
- A cancelled Kubernetes suspend whose fused claim committed leaves its
  operation open until the reconciler's deadline, as a crash after the open
  did before.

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
(`idx_sandboxes_lifecycle_changed_at` and the other lifecycle indexes from
the baseline). The rest stays HOT once a page has free space; the first update
after a bulk load mostly isn't, since the table has no fillfactor headroom.
C1's lease row had fillfactor 70 and its own HOT ratio; the fold gives that
up.

## No compatibility view

Every statement the perf harness exercises (create, start, stop, pause,
resume, suspend, restore, delete, the claim, materialization, pod tracking
and route reads) is on direct columns, and since G7 so is everything else:
nothing under `crates/`, `scripts/` or `space_smoke/` names
`sandbox_k8s_executions`.

G7 moved the cold remainder off the view and deleted it
(`20261224014312`, and the view, its functions, triggers and grant that
`20261226000300` and `20261226000303` recreated):

- Rust test fixtures mostly insert into `sandboxes` and let its `AFTER INSERT`
  trigger make the child row, then write the execution with one `UPDATE
  sandbox_execution`. `seed_execution` and
  `aged::execution_written_an_hour_ago` keep the claim's supersession and
  residue bookkeeping, which the view's insert trigger used to do, and
  refuse a generation that isn't newer than the current one. The
  bookkeeping is one macro, `execution_replacement_set!`, which the claim
  itself and every fixture that replaces an execution share; two crates the
  sandbox store depends on (the cluster pool and credential injection
  stores) can't reach it and spell it out.
- Tests that seeded several generations seed the newest only; the view only
  ever showed that one.
- `scripts/admin/prune_cluster_artifacts.py` reads the current Kubernetes
  execution through one inline relation under the old column names. Its
  old-generation prune finds nothing on this schema, as it did through the
  view: there's no history to prune.
- The smoke adapters (`withhold_restore_route`, the node-hold and idle-age
  reads) and `scripts/tests/smoke-ecw-byok-sandbox.py` read and write the
  child's columns.

## Lines of code

From `git diff --numstat` at `2247181b5f`. Production is non-test Rust;
test is Rust test files, fixtures and test support; migration is `db/`.

| Category | Against main (`a229e69e8f`) | Against C1 (`5017deb49c`) |
|---|---:|---:|
| Production Rust | +13,740 −6,765 (net +6,975) | +6,736 −4,586 (net +2,150) |
| Test Rust | +15,036 −8,755 (net +6,281) | +7,877 −4,126 (net +3,751) |
| Migrations | +1,832 −0 (net +1,832) | +1,761 −227 (net +1,534) |
| Smoke and admin scripts | +1,358 −134 (net +1,224) | +550 −168 (net +382) |

Since G7 there's no view, so the migrations are one row. Slice G's share is
in [What was removed and why](#what-was-removed-and-why).

The statement folds cost lines. Before pass 2 (`063289a511`), production
Rust was net −12 against C1. Pass 2, the winner check and the row fences
add production +1,128 −140 (net +988) and tests +634 −7. The fused
statements sit beside the plain ones they replace on the first write (an
operation that opened earlier still runs the plain statement), and
`first_write.rs` (358 lines) builds and resolves them.

Deleted against C1: 1,322 lines in six whole files (the two lease
migrations, the schema-variant fixture and its 1,005-line test file), and
52 functions by name (the listed store functions, the view tests and their
helpers, and the tests of removed behavior).

## API behavior changes vs main

This branch answers as C1 does. C1's README lists those answers ("API
behavior changes vs main"): the `409` for an operation that meets another
one open or a hold, a refused pause or resume answering `409` instead of
`200`, the `409` "lease contended, retry" for a wake whose first write lost
its open to a racing opener that then failed (main answers `500`), and the
`409` for a body that succeeded after a takeover. The raced-wake winner check
is C1's, read from the row here.

From G10 the `409` for an operation that meets another one open is the typed
busy result: details reason `sandbox_busy`, a `Retry-After` and
`retryable: true` (see "Concurrent ops on one sandbox" below). A hold's
`409` stays plain.

One difference from C1: a pause or a resume is refused before its node call
when another operation is open, a hold is set, or the row is in a lifecycle
its result mustn't overwrite. Before G13 the gate's first check answered
from the row the handler read, at no extra statement; from G13 the pause or
resume opens its own operation before the node call ("Pause and resume open
first (G13)"). In C1 it reads nothing first, so the node call runs and only
its result write is refused, which can leave the VM paused while the row
says `started`.

From G11 a start, wake, resume, restore or connect of a row still `created`
answers `409` `conflict` with no `Retry-After` ("sandbox never finished being
created; delete it and create a new one"), where main starts it. See
"Golden states without Created (G11)" below.

From G14 every lifecycle request is answered by the admission gate, read off
the operation graph: an operation that doesn't run from the row's lifecycle
is `412`, a legacy `created` row's included, and a refused pause or resume
answers from admission on the row it reads again. "Admission gate (G14)"
lists each code that changes ("API behavior changes vs main (G14)").

## Delete contract vs main

Each change against main's delete:

- Main runs a delete whatever else is in flight; C1's gate refuses it with
  `409` while another operation is open. Here a delete refused by an open
  operation answers `409` with a `Retry-After` until that operation's
  deadline (whole seconds, rounded up, at least one). A hold's `409` has no
  `Retry-After`: only an operator clears it.
- The durable public delete operation requeues that refusal, so an HTTP
  `DELETE` that meets an open operation waits for it rather than answering
  `409`. It checks again every two seconds at most (sooner when the
  deadline is nearer), spending no attempt, rather than sleeping to the
  deadline: the operation usually closes well before it.
- Once a delete is accepted (its `deleting` mark commits, which opens its
  operation), every later or racing operation on the sandbox answers
  not-found, a second delete included. On main a racing operation can still
  run against a `deleting` row.
- The durable delete operation counts that not-found as done, as it counts
  a missing row on main, so the retry of a delete whose teardown failed
  succeeds while the reconciler finishes the teardown.
- User reads and lists leave `deleting` rows out, as they leave out
  `deleted` tombstones: the public by-id read and list, the ECW list, and
  ECW's state (a `deleting` row reads as not found). Main shows them.
- E2B connect to a `deleting` sandbox answers not-found (main: not ready),
  a session command answers not-found (main: not running), and a native
  fork from a `deleting` source answers not-found, as from a tombstone.
  Setting a `deleting` sandbox's timeout still answers `412`, as on main.
  The data-plane grant refresh on a `deleting` sandbox answers not-found
  and stores no grant; on main it has no teardown check and renews it.
- A failed delete never goes back to the previous lifecycle. Main restores
  it when teardown or finalization fails and returns the error. Here the row
  stays `deleting` and the operation stays open; at its deadline the
  reconciler takes it over and runs the teardown and finalization again,
  fenced at its epoch, until the row is gone. A delete still failing past
  its retry window (`SPACE_GOLDEN_LIFECYCLE_DELETE_RETRY_WINDOW_SECS`,
  default 1200) is quarantined: held for an operator, still `deleting`, and
  not-found to users. If the reread after a failed delete can't tell whether
  the mark landed, the operation stays open too; one the mark missed rolls
  back at its deadline.
- Each reconciler retries only the deletes of its own substrate (the row's
  `managed_by`), since the teardown runs through that substrate; its scan
  leaves another substrate's deletes out, so they can't fill its page.
  Delete retries run after the pass's other repairs: up to four per pass,
  at once, each under a two-minute timeout, the rest left for the next
  pass. Each judges its retry window against the database clock at the
  retry, not at the scan. A shutdown ends a pass mid-way.
- A native action other than delete (start, stop, pause, resume, rollback)
  on a `deleting` sandbox fails not-found before any of its own shortcuts
  (pause's not-running conflict, an already-completed answer, rollback's
  runtime call).
- Rollout: the reconciler that retries deletes ships with the gate. Main has
  no reconciler, so a main replica never takes a delete over, but during a
  rolling deploy it still serves reads that show `deleting` rows and runs
  its own delete, with its revert, against them.
- Main checks for a suspend upload in flight before the teardown, in a
  separate read. Here the check runs in the transaction that marks the row,
  under its lock and after the fork check, before the mark. A failing check
  rolls that transaction back, so no operation opens and nothing is marked,
  and the delete answers `409` (the durable operation waits on the upload
  as on main). The fused check and mark is equivalent to "open, check,
  close": nothing outside the transaction sees the open.
- An upload that begins after the mark is still caught by finalize's locked
  check, as on main, but it no longer reverts the mark: the delete waits on
  the upload, and the sandbox stays not-found.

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

`retire_pool_reserved_generation` stays (`k8s_executions/claim.rs`): a
cold create under a pool-reserved ID marks generation 1 replaced on the
row in one update, so the first execution mints generation 2.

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

## Attempt-scoped handles and bounded operations

Two invariants keep a retried start or restore from looping.

Every per-attempt external handle belongs to one attempt. A cross-node
restore's transfer scope is minted fresh for each attempt that pulls, and
the staging directory and the receipts derive from it, so they're per
attempt too. An attempt never pulls into a scope it found on the row: a
newer attempt, or the same attempt running again (sandbox-manager restarted
mid-download and cancelled its scope, and the operation's retry came back
on that attempt), mints a new one before it retires the old. So a cancel or
a retire that names an older scope can't reach the current one, and an
attempt never pulls into a scope volume-manager cancelled, even when the
cancelled scope's row is already gone. A Connect that spans a
sandbox-manager restart still lands, as it does on main
(`golden_lifecycle_interrupted_cross_node_restore`). An older attempt is
refused before any cleanup call: a first materialization or an in-place
restore older than the scope it finds (by execution generation, then
attempt) is refused without retiring it, so a delayed request can't tear
down a newer attempt's transfer. On a route that kept its attempt,
generation and route attempt can't order two operations, so
sandbox-manager's migration `20261226010000` records the operation's
attempt on the scope row
(`sandbox_restore_transfer_scopes.operation_activation_attempt_id`). A
takeover on the same route attempt (`RestoreTransferScopeRow::admits_operation`,
and the claim's and the replacement's conditional `UPDATE`s) needs an
operation no older than the one the scope was minted for, so a delayed
older operation, or one that sends none, leaves a newer operation's scope
and staging alone. A newer operation that reuses a completed preparation
records itself on the row first
(`advance_restore_transfer_scope_operation`), so a delayed operation
between the two can't reuse it after the newer one stops. A retry that
repoints the interrupted restore's durable source claims the scope first,
under the same connection guard
(`claim_restore_scope_then_persist_source`), so a restart after the source
write leaves the newer operation as the owner, and a delayed operation
that's older than it but newer than the scope's first owner can't repoint
the source back
(`a_restart_after_the_source_write_leaves_the_delayed_older_operation_refused`).
A scope minted
without an operation orders by route
alone, as before, and an older sandbox-manager ignores the column, so a
rollback keeps the route-level ordering. volume-manager keeps its
retired-scope registry as the fail-closed check.

A chain of fresh scopes within one attempt runs inside its operation, so
the operation's deadline ends it: the reconciler takes the expired restore
over and quarantines a row still `restoring`, and the attempt's late
completion lands nothing
(`an_expired_restore_that_keeps_retrying_is_quarantined` in the control
plane, `the_same_attempt_pulls_into_a_fresh_scope_each_time_its_scope_is_cancelled`
in sandbox-manager).

Every open operation has a deadline, and a run of failed attempts has one
too. Each attempt is its own operation with its own deadline, so a deadline
alone bounds an attempt, not a client's loop of them. Migration
`20261226000304` adds `sandboxes.failing_run`, a `tstzrange` from the first
close of a run of failed or rolled-back starts and restores to the latest
one. It's kept in two places (`lifecycle_lease::retries`):

- Every close that records an outcome (`close`, `close_at`,
  `close_at_witnessed` and the sweeper's reclaiming roll back, through the
  `failing_run_set!` fragment). A start or restore that
  failed or rolled back extends a current run to its own close, or starts
  one there, so one failure alone spans nothing. Any other close leaves the
  column alone.
- The open of a start or restore (`failing_run_open!` in `acquire_sql!`).
  It drops the run when the last close is older than the operation's own
  deadline, so a run never spans an idle gap, and sets
  `failing_run_vetted`.

A run counts only while its upper bound equals `last_outcome_at`. Every
close moves `last_outcome_at`, so a successful start, a failed suspend or a
close by a writer that doesn't know the column ends the run without writing
it. That provenance check is what makes a stale range harmless. A close
extends a run only when `failing_run_vetted` is set, and clears it: an
older release's open drops nothing and sets nothing, so when this release
closes that operation (the reconciler rolling it back after a takeover,
say) it starts a new run instead of extending one across the gap. The flag
is written at the open and read at the close, so neither a takeover nor a
lease extension in between, by either release, can change what it says.

Two things that aren't failures of the sandbox end a run instead of
extending it. A refusal to admit the attempt (a rate limit, a live cap or
no free slot, an error carrying an activation rejection) closes it through
`close_refused`: nothing ran, so the close moves `last_outcome_at` and
leaves the column, and a healthy sandbox that's only rate limited is never
held for retrying. And a write that lands the sandbox without closing an
operation clears the run (`failing_run_end!`): every closing write's
`close_set!`, which may land with nothing open, ingest converging a
published restore to `started`, the sweeper converging a restore it found
alive (`idle_landing_reclaiming`, even when it reclaims the overdue
restore's operation), and the sweeper's repair of a failed start.
Without that, a sandbox that came up that way and then stopped could be
held on the failures before it came up. The lifecycle alone doesn't end a
run: a start on a row that's still `started` but whose execution is gone
can keep failing, and it stays bounded.

The bound is enforced by the open itself. With it on, the gate's pending
open of a start or restore carries it (`PendingOpen::retry_bound`, one
operation deadline), and the open's guarded `UPDATE` (`acquire_sql!`)
refuses an attempt that would continue an exhausted run
(`failing_run_exhausted!`): a current run that began more than one deadline
ago and whose last failure closed within one deadline of now. The test is on
the row the open locks, so no attempt can open past it, whether it's the
first, a joiner whose wake went away, or one that raced another attempt's
close. The open answers `Acquired::Exhausted`, and the gate then records
the hold `retries_exhausted` (`hold_exhausted_retries`, one conditional
`UPDATE` by key that sets the hold and the outcome `quarantined` and bumps
`lifecycle_epoch`, so a write fenced on the epoch it read before the hold
can't land past it), within
the caller's own deadline. The attempt answers as held (`409`) only once
that write lands; if it fails, times out or loses to another operation, it
answers `503` and the next attempt records the hold. Every later attempt is
refused by the hold until an operator clears it. The attempt is refused
before its operation does any work. A run
that stopped (its last failure a deadline old) isn't held, and the next
failure starts a new one. The bound is measured on the run's closes, not on
any operation's deadline, so a lease extension can't stretch it. A client
that keeps retrying a failing start ends within about two deadlines of its
first failure, in a landed start or a hold.

The check runs only with `SPACE_GOLDEN_LIFECYCLE_RETRY_HOLD` set to `true`
or `1` on the API (off by default, per the mixed-version rule in
`AGENTS.md`). An older writer's close ends a run rather than extending it,
and a close of an operation an older writer opened starts one, so mixing
releases shortens runs. The one exception is a landing outside any
operation by an older writer, which doesn't clear the run; a sandbox that
came up that way and failed again within a deadline could be held early,
which is why the switch stays off until every writer runs this release,
and one operation deadline past that, so a run such a landing left behind
has stopped. A
client retrying through older replicas isn't bounded until every API
replica runs this release. Off, the gate adds no statement. On, a start or
restore opens in a statement of its own instead of inside its first write,
since the fused statements don't bind the bound; that's one more statement
per start and restore, and a refusal adds the hold's.

`local.golden_lifecycle_interrupted_restore_retries_are_bounded` drives it
on KinD with the switch on: the source is cordoned, sandbox-manager on the
destination is killed mid-download so its restart cancels the interrupted
scope, and the client retries Start with a 30-second request timeout until
it connects or finds a hold, inside two attempt deadlines, three reconcile
intervals and a slack for the killed sandbox-manager's restart, timed from
the first attempt so the interrupter's setup and cleanup add nothing. An
attempt's deadline is the longer of the configured one and the 300 seconds
a Kubernetes execution claim renews a restore to
(`RESTORE_EXECUTION_OWNERSHIP_TTL`). Either way no retry may stream into the
interrupted scope. A hold it ends in, the retry bound's or the reconciler's
quarantine of an expired restore, must refuse the next Start and stay as it
was; it's cleared in the scenario's cleanup, so the sandbox can be deleted.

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

Against C1 at `5017deb49c`:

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
- `lock_active_nowait`, `note_failed_cleanup_attempt`, every
  `MAX(generation)` read.
- C1's row-lock step in `open_with`.

## What was removed and why

Slice G was a deletion pass over this branch at F (`85ddf82e0c`), one gated
commit per cut (nextest, clippy, arch, KinD's 7 scenarios). Lines weren't
the target; they're reported below.
At the last cut (`2247181b5f`): nextest 9,148 passed and 3 skipped, clippy
and arch clean, KinD 7 of 7 with a clean teardown.

| Cut | Commit | What went | Why it could go |
|---|---|---|---|
| G0 | `45cfa0c30f` | Nothing; it closes F's open item | An interrupted restore retry claims the transfer scope before it repoints the durable source, so a delayed older operation can't repoint it back. The cuts after it assume that order |
| G1 | `db3b7c26b1` | `open_pending_here` and `open_pending_locked` | With the lease on the row, all three were the same call. `open_pending` now answers whether the open landed in the caller's transaction |
| G2 | `1e58bafd94` | Five of the six restore-claim reverts, and one of the sweeper's two revert-to-suspended queries | They differed only in the placement: retire the execution, clear the placement clock, or keep both. One `revert_restore_claim` takes a `RevertPlacement`, each form still its own whole statement |
| G4 | `ded3210e2d` | The memory-drop seal's own lease shape: `seal_free`, `seal_closing_statement`, `renew_seal`, `release_seal` | The seal is an ordinary suspend operation behind the idle fence, guarded by the epoch like every other one. An expired seal goes through the reconciler's takeover instead of being replaced by a retry |
| G7 | `c19a421bd9` | The `sandbox_k8s_executions` view (migration `20261224014312`) and what `20261226000300` and `20261226000303` recreated of it | No production statement read it. Fixtures, the admin prune script and the smoke adapters read and write `sandbox_execution` directly; the claim and the fixtures share the replacement bookkeeping through `execution_replacement_set!` |
| G8a | `d8dd4b7282` | `delete::restore_lifecycle_from_deleting` | No production caller since the delete contract (an accepted delete finishes or is taken over). It moved a row off `deleting` without bumping the epoch. Tests use the `put_back_from_deleting` fixture, which bumps it |
| G9 | `2247181b5f` | The last closing write that moved lifecycle without an epoch bump | A closing write with no fence (`complete_wake`, `complete_redriven_wake` outside an operation) now bumps the epoch as a background write does: one `SET` item in `close_set!`, no extra statement. A writer fenced at the old epoch is refused (`an_unscoped_closing_write_bumps_the_epoch_past_a_stale_fenced_writer`) |

What stayed, and why:

- G3 (the sweeper's `lifecycle_changed_at` write token becoming the epoch)
  was tried and reverted in G. The epoch is only a stricter witness if every
  write that moves lifecycle bumps it, and plain create didn't: its insert,
  finalize and multi-transaction rollback ran outside any operation. G9
  closed the other gap, and H made create an operation, so G3 landed in H3
  (see [The sweeper's write token (H3)](#the-sweepers-write-token-h3)).
- G5 (the epoch-less evacuation claim) was skipped. Making the drain open a
  restore operation adds an operation and a statement per evacuated
  sandbox, which is new lifecycle surface rather than a deletion.
- G6 (create as an operation) stopped before code. There's no create
  `OperationKind` to fold the open into (every spec starts from a golden
  state with a row), so it needs a new graph edge from `Absent`, a failure
  policy that rolls back to `Absent`, a reconciler takeover and an
  `op_kind` migration. That's its own slice; it would delete the create
  rollback's `xid8`/`xmin` witnesses and then unblock G3.
- G8 (sweeper arms the reconciler covers) has nothing to cut while G5 is
  out: the arms it'd free (`creating` rows and evacuation claims with no
  operation) have no other repair. H didn't free the `creating` arm either
  (see [The sweeper's write token (H3)](#the-sweepers-write-token-h3)).

Lines by cut, from `git diff --numstat` of each commit (the categories of
[Lines of code](#lines-of-code); build files are Cargo and Bazel):

| Cut | Production Rust | Test Rust | Migrations | Scripts | Docs | Build files |
|---|---:|---:|---:|---:|---:|---:|
| G0 | +75 −33 | +82 −0 | 0 | 0 | +9 −7 | 0 |
| G1 | +11 −29 | 0 | 0 | 0 | 0 | 0 |
| G2 | +91 −214 | +138 −53 | 0 | 0 | 0 | 0 |
| G4 | +176 −216 | +197 −83 | 0 | 0 | +10 −2 | 0 |
| G7 | +68 −20 | +1,648 −919 | −602 | +86 −56 | +48 −39 | −1 |
| G8a | +5 −45 | +68 −37 | 0 | 0 | 0 | +4 |
| G9 | +15 −8 | +44 −2 | 0 | 0 | 0 | 0 |
| Slice G | +441 −565 (net −124) | +2,177 −1,094 (net +1,083) | −602 | +86 −56 (net +30) | +67 −48 (net +19) | +4 −1 |

Tests grew because G7 moved fixtures off the view: an execution a test
used to insert through it is now an update of the child row carrying the
claim's bookkeeping, spelled out where two crates the sandbox store depends
on can't reach the macro.

### Stop path at w16 after G

Run on the build box at `2247181b5f` against main `a229e69e8f`, same
session: the lifecycle perf harness (debug build, store verbs, not
API-shaped), 50k rows, closed loop w16 disjoint, 3 interleaved 25 s reps,
plus a sequential profile of 300 stops for the statement list. These
numbers aren't comparable to the API-shaped A/B rows above.

| Build | Statements per stop | Transactions per stop | Stop p50, ms | Stop p99, ms (3 reps) |
|---|---:|---:|---:|---:|
| main | 5 | 1.97 | 5.12 | 6.23 (6.22 to 6.24) |
| G | 3 | 0.97 | 5.08 | 6.07 (6.07 to 6.10), −2.6% |

Per-statement DB time at w16 (mean of the 3 reps' `pg_stat_statements`):

| Build | Statement | Mean, ms |
|---|---|---:|
| main | lifecycle `UPDATE sandboxes` (`action_stamp`) | 0.317 |
| main | retire `UPDATE sandbox_k8s_executions` | 0.083 |
| main | lifecycle check `SELECT` (`action_stamp`), sequential profile | 0.017 |
| G | closing `UPDATE sandboxes` (open and close in one statement) | 0.255 |
| G | retire `UPDATE sandbox_execution` | 0.083 |
| G | lease read `SELECT` | 0.017 |

The retire `UPDATE` costs the same on both (0.083 ms). In the sequential
profile from before the hot/cold split it wrote the wide `sandboxes` row and
took 0.315 ms. The stop's DB
time is about 0.36 ms against main's 0.42 ms, in one transaction instead of
two. In the same runs, total w16 throughput was −0.6% (medians 1,586 vs 1,596
ok/s) and the background suspend and delete p99s were +9% and +11%.

### API-shaped A/B after G

The same API-shaped A/B as P7's, on a perf box, compared main
(`a229e69e8f`), E (`ab367c9f8f`) and G9 (`2247181b5f`):

| Measure, G9 | Closed w16 | Closed w64 | Open loop at 2,450 ops/s | Open loop at 3,900 ops/s |
|---|---:|---:|---:|---:|
| Throughput vs main | +2.8% | +1.7% | Every build held the rate | +0.4% |
| Throughput vs E | -0.1% | -1.5% | Every build held the rate | -3.1% |
| Pod CPU per op vs main | -1.2% | -0.5% | -0.0% | -1.3% |
| Postgres foreground CPU per op vs main | +2.0% | +1.5% | +2.8% | +0.9% |
| Statements per step vs main | -22.8% | -21.1% | -21.7% | -21.0% |

User-facing p99 vs main:

- Closed w16: every verb at parity or better (stop -14%, restore -7%,
  start -2%).
- Closed w64, reps without a tail stall: stop -9%, restore -6%, start -1%,
  create +2%, pause +2%, resume +3%.
- Open loop at 2,450 ops/s: restore -8%, stop -7%, start -3%.

At w16 a stop's DB time is 0.464 ms on main, 0.379 ms on E and 0.380 ms on
G9, and the retire `UPDATE` writes 7.2 KB of WAL against main's 22.4 KB.

Open items from that run:

- Tail stalls the profile doesn't attribute hit 3 of 6 w64 reps on G9 and
  2 of 6 on main. Counting every rep, G9's w64 p99 is +14% for start and +7%
  for restore.
- Failed operations: main 16, E 24, G9 29, of about 1.25 million each. The
  extra ones are lease conflicts an operation meets when it races another
  open operation (`409`); main reports the same races as lost
  compare-and-sets.
- Postgres logged 34 `lifecycle fence refuses a write` errors (E 21, G9 13,
  main 0). All come from the deferred open's refusal when two workers hit
  the same sandbox. They're correct refusals, raised as an exception so
  nothing in the transaction lands, and they surface as that `409`.

## Create as an operation (H)

A create is now a golden-lifecycle operation like start or stop. Absent is
the graph's name for "no row": Create starts there, and delete or a create's
rollback ends there. It's never stored, and no column or CHECK names it.

- The INSERT opens the operation. It writes the row `creating` (or
  `restoring` for a restore-shaped create) with `op_kind` set to `create`
  (or `restore`), in the same statement, so a create still costs no extra
  statement or transaction.
- The claim and the placement are steps at the create's epoch. The finalize
  to `started` is the create's closing write: it lands only while the row is
  still at the epoch the INSERT opened, and closes the operation in the same
  statement.
- A failure after the INSERT discards the create: it deletes the row and
  tears down the pod (Absent). One write marks the row `deleting` under the
  create's operation, then delete's teardown and finalization run once,
  fenced at the create's epoch. The row is deleted only after a confirmed
  teardown, or a node with no such sandbox.
- If the teardown fails, the operation stays open and the row stays
  `deleting`. At the create's deadline the reconciler quarantines it. The
  row is never deleted while a pod may still be on a node, and never goes
  back to `creating`.
- The multi-transaction rollback is gone, along with its `xid8`/`xmin` and
  `created_at` witnesses and its rollback types.

### Incarnation epoch

The INSERT sets `lifecycle_epoch` to `nextval('sandbox_incarnation_seq') <<
20` (migration `20261226000305`). Every incarnation of an ID starts above
any epoch an earlier one reached, up to 2^20 writes each, and execution
generations share that clock. A stale executor from incarnation 1 writing
against incarnation 2 of the same ID is refused by the fence
(`a_stale_incarnation_is_refused_on_a_reinserted_id`). This also closes the
restore-create ABA this branch had before H: a restore-shaped create always
started at epoch 1, so a stale owner of a deleted row could match the
re-inserted one.

### The reconciler's takeover

An expired create is taken over like any other expired operation:

1. Row `started` and the node agrees: converge. The create finished but
   never closed.
2. Row still `creating`: discard. The reconciler runs the same discard as
   one attempt, bounded by the smaller of the create's deadline and the
   delete retry timeout.
3. Anything else, or a discard that fails or outlasts its deadline:
   quarantine.

A create's deadline is twice the operation deadline, since it covers the
pod's first boot. The KinD scenario
`golden_lifecycle_killed_create_is_discarded` kills the public API's pods
while a create's operation is open and its pod exists, then checks that the
reconciler deletes the row and tears down the pod, with no lease left
expired or held.

### Retries

Retries stay above the lifecycle. The queued public `CreateSandbox`
dispatcher retries within its attempt and deadline limits, and each retry
opens a fresh Create operation at a new incarnation for the same planned
sandbox ID.

- A retry that finds the row with its create still open (the previous
  attempt, or its discard, still in flight) is refused with
  `workflow_progress`, the same reason an open lifecycle operation gives.
  It doesn't spend the retry budget, it's bounded by the create's and the
  public operation's deadlines, and it never counts as success.
- The refusal's message carries the earlier attempt's stored reason
  ("waiting for an earlier attempt's create of this sandbox to finish; it
  last reported: ..."), so when the public operation's deadline or attempts
  run out on a refusal, its final failure still records the create's own
  reason. The row is gone by then, so that's the only place it's kept.
- A held (quarantined) row keeps main's retry until the attempts or the
  deadline run out.
- Once the row is gone, the next attempt inserts the same planned ID.

### Paths that failed a creating row

Before H, three paths could fail or delete a `creating` row: the create's
own failure, whose rollback put the row back to `failed` when the teardown
failed; the transient lifecycle sweeper, past
`creating_age`; and the orphan reconciler's `AbandonedCreate` delete. Under
H the open create has one owner, its request or, past its deadline, the
reconciler:

1. The create's own failure discards it (above).
2. The sweeper's writes are idle writes, refused while any operation is
   open. Its reclaiming form takes over only a `restore` or `suspend`
   operation past its deadline, so a restore-shaped create, whose operation
   is a `restore`, keeps the reclaim it had before H. The `creating` arm
   stays (see below).
3. The orphan reconciler defers `AbandonedCreate` with
   `lifecycle_operation_open` while the create is open.
4. The drain doesn't fail a `creating` row; it holds the drain open, as
   before.

### The sweeper's write token (H3)

The transient lifecycle sweeper's fail, revert and reap each return a write
token, and the undo of each lands only while the row still carries it, so an
undo never reverts a write another writer made after it. The token was
`lifecycle_changed_at`, rendered to microseconds. It's now the row's
`lifecycle_epoch`, which every write that moves lifecycle bumps once create
is an operation:

- The writes return `lifecycle_epoch`, and the undos match `lifecycle_epoch
  = $N`, a `BIGINT` instead of a text rendering of a timestamp.
- A timestamp token could repeat: two writes in transactions that started at
  the same `now()` stamp the same value, so an undo could match a write that
  wasn't its own. Epochs don't repeat on a row.
- Deleted with it: the `to_char` token expressions, the
  `lifecycle_stamp_put_back` fixture and the tests that rebuilt a stamp to
  fake a stale token. The three undo tests now relabel the row to every
  stored lifecycle after the write, which bumps the epoch, and check that
  the undo refuses and leaves the row as the relabel left it.

The sweeper's `creating` arm stays. Under H every production `creating` row
is inserted with its create open, and the idle fence keeps the sweeper off
it while it's open. But a quarantine closes the operation and sets a hold
without moving lifecycle, and the reconciler's takeover can quarantine a
create whose row is still `creating`: a takeover that comes later than the
delete retry window after the create opened quarantines instead of
discarding. Once an operator lifts that hold, the row is `creating` with no
operation open, and the arm, which fails it past `creating_age`, is the only
thing that repairs it.

### Behavior changes from H

- A failed create still deletes the row and tears down the pod (Absent),
  now in one fenced discard instead of the multi-transaction rollback, so a
  `GET` of the planned ID answers not found and the create's failure reason
  is on the public operation.
- A discard whose teardown fails no longer puts the row back to `failed`.
  It leaves the row `deleting` with the create's operation open, and the
  reconciler quarantines it at the create's deadline. Before H a node delete the node didn't admit
  (`NodeDeleteNotAdmitted`) was retried inside the request for up to 144 s;
  now it isn't retried in the request, so a transient refusal ends in
  quarantine instead of a delete. That trades a few minutes of retry for one
  owner per row; an operator lifts the hold.
- A discard skips the teardown only when the create's own substrate call
  returned and the row names no node and no execution, as main's failed
  create did. A reconciler takeover can't know the call returned, so it
  always tears down.
- When the substrate call itself failed and the row still names a node or
  an active execution, the request doesn't tear it down. That's work the
  substrate's own cleanup chose to keep: Kubernetes keeps an execution whose
  Kueue timeout delete it couldn't confirm, rather than delete a pod Kueue
  may have just admitted, and Direct records the node when its compensating
  delete fails. The create stays open and the reconciler's takeover
  discards it after the deadline, as main left such a row to its reconcilers
  (`a_failed_create_leaves_a_kept_execution_to_the_reconciler`). A
  restore-shaped create is the exception: its restore gate, not the
  reconciler, closes the operation, so it isn't left open
  (`a_failed_restoring_create_is_closed_by_its_gate`).
- A plain create gives up at its deadline. Its timer starts before the
  INSERT, so it fires before the deadline the INSERT stores, and the
  reconciler can't take over a create whose substrate call is still running
  and then miss a pod that call starts later. The request answers "sandbox
  create reached its deadline; the reconciler discards it; retry", with no
  retry marker. A restore-shaped create keeps its restore lease, as before.
  The timer only drops a create whose operation is still open. Once the
  finalize or a discard has closed it, the request runs on to its result,
  so a late timer can't cancel a closed create halfway through its cleanup
  (`an_open_create_is_dropped_at_its_deadline`,
  `a_closed_create_runs_past_its_deadline_to_its_result`).
- A same-ID retry of a discarded Kubernetes create mints generation 1
  again, so its pod has the name its predecessor's pod had, which may still
  be terminating: the discard's teardown accepts a DELETE the apiserver
  took. Main has the same reuse after a failed create's row delete, and the
  same defense holds: the pod create's conflict recovery reads the pod at
  the name, finds it deleting (`PodDeleting`), deletes it again and answers
  retryably, so the retry never adopts the old pod and succeeds once the
  name is free. Generation 1 stays the first execution's, since the pod
  create context, the shim's teardown and the restore-pod GC read it that
  way.
- A create whose finalize is fenced out because the reconciler took it over
  past its deadline fails with "sandbox create outlived its deadline and was
  discarded; retry", with no retry marker, since the row may still be
  `deleting`.

## Golden states without Created (G11)

The golden states are now Absent, Warm, Started, Paused, Suspended and
Stopped. `Created` is gone from `GoldenState`: no operation ends there, and no
create path ever finalized to it (every substrate's create passes
`initial_lifecycle = "started"`, on main too). A stored `created` row is a
create that never finished.

| Golden state | Row | Evidence |
|---|---|---|
| Absent | None | Nothing exists |
| Warm | None | The pool record: a `ready` `kubernetes_pool_slots` row and its warm pod on Kubernetes, a node's paused pool sandbox on Direct |
| Started, Paused, Suspended, Stopped | Yes | The stored lifecycle, as before |

`GoldenState::has_row()` tells the two row-less states apart from the rest.
`validate` keeps its rule with the row-less states in place of Absent: only
create opens where no row exists, and create opens nowhere else.

### The pooled claim is a create from Warm

Create's origins are Absent (a cold create) and Warm (a claim). The claim's
transaction now opens `op_kind = 'create'`, where it opened `resume` before,
in the same statement, so a claim costs no extra statement or transaction.
The row is still born holding the adopted runtime's `paused` lifecycle, with
the operation's recorded origin `paused`, and the wake's settle to `started`
closes the create.

An expired claim is a create discard, like an expired cold create: the
reconciler deletes the row and tears down the pod, and the delete retires
the claimed slot row with it. The slot never goes back to Warm. Before G11
the classifier saw an expired `resume` from `paused` and rolled it back to a
user-owned Paused that was never handed to anyone. `decide_expired` now
treats a stored `paused` row whose open create recorded origin `paused` as
the claim's transitional and repairs it with `DiscardCreate`.

The discard runs only behind a second default-off switch,
`SPACE_GOLDEN_LIFECYCLE_DISCARD_EXPIRED_CLAIMS`. Off, the reconciler decides
an expired claim with `decide_expired_retaining_claims`: it rolls back to
`paused` when the row and node rest there and is quarantined otherwise,
which is what a release before G11 does with the same persisted `create`
from `paused`. So during a rollout or a rollback, whichever replica takes an
expired claim over decides it the same way. A rollout turns the switch on
once no older reconciler is left. The claim opens `create` either way, so
the switch costs the claim nothing.

A create that doesn't wait for the wake (`wait_until_ready=false`) answers
success only once its close lands. Before, a failed close was logged and the
claim returned anyway; with the expired claim now a discard, that would have
handed out a sandbox the reconciler later deletes. A close that errors or
finds the epoch moved now fails the request, and the reconciler discards the
open claim at its deadline.

### Pool operations

`Refill` (Absent to Warm) and `Evict` (Warm to Absent) are `PoolOperationSpec`s
in `graph.rs` on a new `Machine::PoolSlot`. They never touch a `sandboxes` row
and hold no sandbox lease. The pool manager (Direct) and the warm-pool
controller (Kubernetes) run as before: the specs name what they already do so
the model covers Warm, and the pool manager isn't rewritten. Both share the
step rules with `OperationSpec::validate` through one `validate_steps`.

### Start, wake and delete origins

- Start opens from Stopped only, and `for_wake` maps Stopped to Start,
  Suspended to Restore and Paused to Resume. Created maps to nothing.
- Delete's origins drop Created. A delete of a legacy `created` row still
  works: it's the plain delete path, which doesn't need a golden origin.
- The sandbox-lifecycle activation charge no longer counts a start from
  Created.

### Activation rollback to Created

A node's activation-rollback receipt that targets `created` (the node gave up
the sandbox's first activation) still moves the row to `created`, unplaced,
through `converge_activation_rollback`, as on main. It doesn't delete
anything by itself: the row is then a `created` row like an earlier
release's, which the API refuses (below) and the default-off cleanup switch
discards. Codex's review of a first cut, which wrote an expired create there,
flagged that as customer-affecting automation outside a switch (AGENTS.md):
the receipt alone would have deleted the row on its next reconcile pass, for
any lifecycle the receipt's attempt fence lets through, and also for
receipts from older nodes mid-rollout. Gated, the discard happens one
reconcile pass after the rollback, and only with the switch on. An
activation-completion receipt whose target is `created` still releases its
attempt on a `created` row, as on main: an older node can still send one for
an activation it rolled back across a crash, and without the release the
attempt would pin the row until the cleanup.

### API answers on a legacy created row

These change against main:

| Call on a `created` row | Main | C2-on-C1 at G11 |
|---|---|---|
| Start, wake, resume, restore, connect | Starts the sandbox (a connect on a still-running pod just touches it) | `409` `conflict`, "sandbox never finished being created; delete it and create a new one", no `Retry-After`, no operation opened; connect refuses before its grant renewal and keepalive touch |
| Retried public create of the same sandbox | Confirms the existing row as created | Doesn't confirm it: the operation retries, so it never reports the unfinished create as the sandbox it made |
| Command or process session | `409` with the not-running hint (a wake would start it) | `409` `conflict` with the same message, no not-running hint |
| Implicit wake: spaced access (status and wait_ready included), a port exposure, a control verb's fallback wake | Wakes it, charged as an activation | The same `409`, before any substrate call |
| Pause, suspend, checkpoint, stop, kill, rollback | Runs on the node and settles the row | The same `409`, before the node call: settle no longer matches a `created` row, so the node's result couldn't be recorded |
| A request that read the row before a node's activation rollback moved it to `created` | Brings it up | On Kubernetes, start and wake recovery reread the row and no longer accept `created` (`is_recoverable_live_lifecycle`, `is_wake_recovery_lifecycle`), so no pod is made for it |
| Delete | Deletes | Deletes |
| Read | `Creating` | `Creating`, unchanged |

A Kubernetes start of a `created` row is now refused before the substrate,
so 2 tests that drove that path are deleted:
`lost_lock_race_tests::a_native_start_requeues_an_exhausted_route_publication_race_and_converges`
and `kubernetes::native_start_overwrites_a_stopped_written_mid_flight_without_a_retry`.
The same paths from a `stopped` row keep their coverage. The tests that
seeded a `created` row to drive a start now seed `stopped`, and the ones
that need a legacy row write it raw, as an earlier release left it.

### Legacy created rows and the migration

Main still produces `created` rows, so a database moving to this branch can
hold some. The classifier names one `ProblemKind::LegacyCreated` with the
repair `DiscardLegacyCreated`, the same discard as an unfinished create. It
doesn't treat one as a live sandbox: the API refuses it as above, and nothing
starts it.

The repair runs only behind a default-off switch,
`SPACE_GOLDEN_LIFECYCLE_DISCARD_LEGACY_CREATED`. With it on, each reconcile
pass runs `adopt_legacy_created`, which turns `created` rows with no
operation open and no hold into expired creates from origin `created`,
and the next pass discards them: the row is deleted and the pod torn down.
The adoption leaves the row `created`, so every refusal above still holds
until the discard marks it `deleting`, and the classifier discards a create
whose row still holds its origin `created` as it does one still `creating`. A
pass adopts only as many as the customers' expired deletes and creates and
the adopted rows not yet discarded (those still awaiting a report or taken
over included) leave of the 4 teardown slots, and a pass's batch puts the
customers first. The store counts the outstanding adoptions and adopts
under one advisory lock, so the bound holds across reconciler replicas. It
counts them by origin, which a takeover keeps (it replaces the owner), and
nothing else opens a create from `created`. Adoption runs after the pass's
delete retries, so they never wait on it, and a failed adoption fails only
the cleanup. The cleanup never queues ahead of a customer's delete and
pushes it past its retry window. On Direct, whose teardown goes through the
worker holding the sandbox, a row naming no node (no active or target node)
isn't adopted, since its discard couldn't tear anything down and would
quarantine it; those rows stay `created` and refused, for an operator to
delete. Kubernetes deletes the pod by name, so it adopts them. Each adapter
declares which it is (`SubstrateCapabilities::tears_down_unplaced_execution`). Its scan is unindexed (`lifecycle = 'created'` has no
index), which is fine for a one-off but not for a standing switch: turn it
on, run it until it adopts 0 rows, then turn it off.

Mixed versions, the other way: an older replica can leave an expired
operation it opened from a `created` row (a start, say, with origin
`created`). It rolled that back to Created; this release can't, since
Created isn't a golden state, so it would have quarantined it, needing an
operator. Instead `decide_expired` releases it
(`Repair::ReleaseLegacyCreated`): while the row still holds `created` and
the node reports nothing or `created`, the operation closes as rolled back
and the row stays `created`, which is where the older release left it. From
there it's a legacy row like any other.

One older-replica case isn't recovered: a queued public start that an older
replica already ran on the node but requeued (its route publication lost a
race) still finds the row `created`, and its retry on this release gets the
unfinished-create `409` (no `Retry-After`) instead of publishing. The runtime it started
stays up until the row is deleted or the cleanup discards it. Treating that
row as a live sandbox to publish is what this change refuses, so a rollout
drains the older replicas' queued starts first (or accepts that those
creates fail and get recreated).

Mixed versions: an older reconciler that takes over an expired claim (a
`create` from `paused`, which the new API writes) rolls it back to `paused`,
or quarantines it when the node disagrees. With the claim switch off, the new
reconciler does the same (above), so the replicas agree; the discard waits
for the switch. The fork doesn't run mixed versions.

That's the fork's story, not a rollout plan. A real rollout would need a
one-time cleanup or a reclassification step for the rows main left
`created`, decided per row (a row with a user artifact may deserve a start
rather than a discard), before or alongside turning the switch on.

### What G11 kept, and why

- `release_created_residents_on_gone_node`: it still releases legacy
  `created` residents whose node is gone, so they don't pin a dead node.
- The Kubernetes dormant and recoverable sets, and `SandboxLifecycle::Created`:
  legacy rows still parse and still read.
- The public mapping of `created` to `Creating`.
- The node-local SQLite `Created`: it's the node's own state machine, not the
  cluster's lifecycle, and the drain readiness checks read it.
- The activation rollback's `created` target and the `quarantine_rollback`
  candidate filter that admits it: the rollback still lands, and the switch
  discards what it leaves (see above).

- The `created` branches of `release_completed_activations`: older nodes
  still send that receipt (above).

The terminal-guard allowlists in `lifecycle_lease.rs` drop `created`.

### Tests

- Golden crate: no Created state, Warm has no row, create opens from Absent
  and Warm only, `Refill` and `Evict` validate, a claim's expired create is
  a discard, and a stored `created` is `LegacyCreated` with its repair.
- Store: `unfinished_create_tests` covers the adoption (it skips a row with
  an operation open or a hold, and another substrate's rows, and what it
  adopts classifies as `DiscardCreate`), a rollback to created that deletes
  nothing until it's adopted, and an expired pooled claim classifying as a
  discard.
- Golden crate: an expired operation an earlier release opened from
  `created` is released (`ReleaseLegacyCreated`) while the row and node
  still rest there, converges if it landed, and is quarantined otherwise.
- Golden crate: `decide_expired_retaining_claims` rolls an expired claim
  back to `paused` when it rests there, quarantines it otherwise, and
  leaves every other operation to `decide_expired`.
- Reconciler: with the switch on, a pass whose expired deletes fill the 4
  teardown slots adopts nothing, the next adopts the legacy rows, and the
  one after discards them. Adopted rows not yet discarded hold their slots,
  so a pass with 4 outstanding adopts none, and a customer's expired delete
  takes a slot ahead of them.
- API: spaced access with and without an activity and a control verb's
  runtime client refuse a Kubernetes `created` row with the unfinished
  create's `409` before the limiter, and create no pod.
- API: connect's lifecycle check refuses `created` with a `409`, and a
  retried create doesn't confirm a `created` row.
- API: the wake matrices on both substrates and the command admission
  matrix answer the unfinished-create `409` on `created`.
- KinD: `local.golden_lifecycle_warm_claim_is_a_create` (manual). A
  warm-pool claim settles `started` under a completed `create`, with no row
  left `created`. The scenario then leaves the claimed row `created`, as an
  earlier release did: a connect gets the `409` with no `Retry-After` and
  opens nothing. With the switch on, the reconciler deletes the row and tears
  down its pod, and no lease is left expired or held.

### Follow-ups from the golden-state catalog

G11 closes the catalog's gaps 1 (Created out, Warm in), 2 (rollback to
Created ends in a discard, behind the switch) and 8 (the claim is a create
from Warm). Gap 3 (a
`created` row read as `Creating` forever) goes with gap 1. Still open:

- Gap 4: the classifier reads only the row, the lease and one node report.
  It should also read the artifact pin, S3 durability and registration,
  other-node copies, the network slot, port exposures and facets, joined
  per machine.
- Gap 5: async steps (suspend's upload and register, facets) have no cell
  after the op closes; they need an op-tail deadline or hard steps.
- Gap 6: Warm isn't classified. The specs exist, but the pool slot states
  (warming, claimed, cleanup_pending) still have only their own sweepers.
- Gap 7: Migrate (cross-node restore, evacuation) and Fork aren't operations.
- Gap 9: a local-only stopped disk looks like a durable one to the
  classifier.
- Gap 10: Absent includes the `deleted` tombstone.
- Gap 11: unfenced writers remain (implicit wakes, Kubernetes pod
  recreation, the runtime-upgrade dispatch).
- Gap 12: the Direct pool manager only fills a deficit; it has no trim or
  drain eviction, which `Evict` names but nothing runs.
- Gap 13: `node_local_backup_pending` is written but nothing reads it.
- Gap 14: golden-but-diverged rows get operator holds, not named repairs.

One correction to the catalog's Stopped row: a Stopped row stays `on_node`,
with `active_node_id` set to the node holding the disk.

## Concurrent ops on one sandbox: main vs C2-on-C1

What happens when 2 lifecycle operations hit one sandbox at once. The
evidence is the perf harness's contention cell (harness 954454e545): 2% of
steps are aimed at a sandbox where another worker has a step in flight, on
their own connection pool, with row triggers that record every write an
aimed step commits. It's closed loop, 16 workers, 15 s, 50k sandboxes,
API-shaped, 3 runs of main and C2-on-C1 back to back.

Main has no operation slot, so an aimed step interleaves with the op in
flight and fails at whichever stamp, claim or lock it loses, sometimes after
it already committed part of its work:

| Aimed steps on main | Run 1 | Run 2 | Run 3 |
|---|---:|---:|---:|
| Succeeded over an in-flight op | 131 | 100 | 122 |
| Lost a race | 205 | 185 | 196 |
| Lost after committing writes | 9 | 16 | 7 |

The losses come from 8 different points, each with its own error, so a
caller can't tell another op being busy from a real failure.

C2-on-C1 gives each sandbox 1 operation slot behind its epoch. A second op
is refused up front, before it writes anything, with 1 typed answer:

| Aimed steps on C2-on-C1 | Run 1 | Run 2 | Run 3 |
|---|---:|---:|---:|
| Refused as busy | 256 | 233 | 210 |
| Refusals with writes | 0 | 0 | 0 |
| Refusal p50 (ms) | 0.99 | 1.07 | 0.96 |
| Refusal p99 (ms) | 5.36 | 5.92 | 6.14 |

The write audit checked every refusal: 0 landed writes. About 97% came back
while the other op was still running, so a refusal doesn't wait for it.

### The typed busy result (G10)

A refusal is the client's own: the store answers it without a statement, so
the transaction it ran in stays usable and Postgres logs no `LF001` error.
Before G10 each refusal ran `sandbox_lifecycle_fence_assert` at epoch
`i64::MAX`, which logged an ERROR per refusal.

- A public call refused as busy answers `409` `conflict` with the details
  reason `sandbox_busy`, a `Retry-After` (1 s, or a delete's time to the
  open op's deadline), and `retryable: true`. It's the one retryable
  `conflict`. Every public surface answers it the same way, files included.
  A hold (quarantine) stays a plain, non-retryable `409`, since only an
  operator clears it.
- A queued public op refused as busy waits as `workflow_progress`: it spends
  no retry attempt, polls at the `Retry-After` (capped at the poll interval),
  and its own deadline bounds the wait. A kind with no Native deadline (stop,
  start) is deferred instead (`retry_deferred`), which the deferral window
  bounds. With the retry-deferral switch off, those 2 kinds spend their
  retry budget as before.
- A wake (start, resume, restore) refused because a suspend is open keeps
  the `503` with a `Retry-After` that a wake finding the suspend finalizing
  has always answered, so synchronous callers see no change. Queued, it
  waits for the suspend the same way, without spending its retry budget.
- An operation whose first write met another operation, and that can't run
  again in the same request (a joined wake whose winner failed), answers the
  same busy `409`, since that write landed nothing.
- An E2B resume with a `timeout` or `auto_pause` writes that policy before
  the gate, as on main, so a resume answered busy has already applied it;
  its retry writes the same values again.
- Native lifecycle routes (`:suspend`, `:start` and the rest) answer `202`
  and queue, so a racing native op doesn't see the `409`; it waits its turn
  and runs after the first one closes. The synchronous `409` is what routes
  that run the op in the request answer.

### Stop holds its operation across the node call

Stop and kill now open their operation before the node call, and the result
is the closing write at that epoch. An op racing a stop is refused as busy
instead of opening between the node call and the result.

The gap this closes is main's too. On main the node stop runs with no op
open, so a racing op that moves the row between the node call and the
stop's stamp leaves the VM stopped while the stop's settle loses. The
contention cell showed this as `stop lost(settle) after UPDATE
sandbox_execution` on C2-on-C1 before G10 (5, 7 and 8 per run). That form
is an artifact of the harness's stop model, which retired the execution in
a commit of its own and then settled, with no op open. It isn't what
production's stop does; production's form of the gap is the node call
running with no op open. After G10 the stop's op is open before the node
call, so every write the stop makes runs under it. The harness now models
stop as open, node call, settle.

- After G10, stop-settle losses in the contention cell, on the updated stop
  model (50k ops, 16 workers, 3 interleaved runs against H3): 0 half-landed
  stops in every run, and 0 refusals with landed writes. Busy refusals rose
  from 320 to 365 per run to 386 to 409, with a refusal p99 of 5.6 ms. One
  G10 run also showed 2 resumes that lost their settle with writes to the
  same sandboxes in the window (H3 showed none). The harness attributes by
  sandbox and time window, not by statement, so whose writes those are
  isn't verified yet.
- Cost: 1 more statement and 1 more transaction per stop (the open commits
  on its own before the node call), 3 to 6 statements counting its `BEGIN`
  and `COMMIT`. In an H3-vs-G10 A/B (disjoint cell, 16 workers, 50k
  sandboxes, 3 interleaved runs), stop's p50 went from 3.01 ms to 5.04 ms
  and its p99 from 3.28 ms to 5.66 ms (medians of the runs). The whole disjoint cell's
  throughput, every verb in it, went from about 1,801 to 1,771 ok/s
  (-1.7%). Stop, pause, suspend and delete perf is secondary, since the
  sandbox is going inactive.
- Create and wake don't run this path. In a separate 3-run ABAB against
  `main`, create held 1,186 ok/s against 1,184 at 16 workers and 3,124
  against 3,111 at 64 workers (medians), at 11 statements per create on
  both. The 64-worker p99 was 24.15 ms against 24.57 ms. The 16-worker p99
  was 15.15 ms against 14.83 ms, higher in all 3 runs. An 8-run ABAB of the
  same cell (create, 16 workers) didn't reproduce that gap: p99 13.48 ms
  against 13.59 ms (mean of the runs; difference -0.115 ms, 95% CI -0.224
  to -0.006), p50 12.22 against 12.39 ms, and throughput 1.3% higher. So
  the 3-run gap was run-to-run spread, not a cost of G10. Absolute numbers
  differ between the two A/Bs because they ran on different boxes. The raw
  per-run reports for all three A/Bs are kept outside the fork.
- A stop or kill that opens over a row another op already moved to
  `suspended` now stops it, since it owns the row when it writes. Before,
  its one-write settle kept `suspended` while the node stop had already run.
- Pause, resume and checkpoint kept the earlier shape (their node call ran
  before their open) in G10. G13 moves pause and resume to this shape
  ("Pause and resume open first (G13)"); checkpoint keeps it.

### Tests that pin it

- Store: `golden_lifecycle/busy_tests.rs`, one per caller class (open behind
  another op in a live transaction and again on re-refusal, a held row, a
  late open, a gone gate through the fencing token, a delete intent, a
  suspend claim). Each checks the busy result, a usable transaction
  afterwards and the row byte-identical. The pool's client-raised error has
  its own tests. `a_wake_that_joined_a_failed_wake_after_running_is_busy`
  covers a wake that ran, joined a matching wake at its first write, and
  found it failed: the busy `409`, with no epoch of its own.
- API: `a_busy_sandbox_is_a_retryable_conflict_with_a_retry_after`,
  `a_lease_refusal_answers_the_retryable_sandbox_busy_conflict` and
  `every_public_translator_answers_a_busy_sandbox_alike`.
- Dispatcher: `a_busy_wait_spends_no_attempt_and_ends_at_the_deadline` (3
  busy requeues with a budget of 1, then success; past the deadline a
  suspend fails and a stop is still deferred),
  `a_busy_kind_without_a_native_deadline_is_deferred_instead` and
  `a_start_refused_for_an_open_suspend_waits_as_busy`, with the gate side in
  `a_wake_behind_an_open_suspend_is_the_lease_refusal`.
- Stop: `an_operation_holds_its_open_across_the_node_call` (from G13 an
  `rstest` over stop, pause and resume) stalls the simulated node's stop and checks the row holds the stop's operation, a
  racing suspend gets the busy `409` and doesn't run, the stop settles at its
  epoch, and the refused suspend's retry runs.
- KinD: `local.golden_lifecycle_racing_operations_take_turns` races suspend
  against suspend and start against suspend on one sandbox. One call runs, a
  refused one gets the `409` with a `Retry-After`, its retry is answered and
  isn't busy, and the lease settles with nothing left open. The Postgres log's
  fence refusals over each race are recorded as evidence, not asserted on: 0
  over every race, and 0 over the full KinD pass of 9 scenarios.

### Pause and resume open first (G13)

From G13 pause and resume open their operation before the node call, as stop
and kill have since G10, and their result is the closing write at that
epoch. An operation racing a pause or a resume is refused as busy instead of
opening between the node call and the result, and the node call never runs
for a pause or a resume whose open was refused.

A pause or a resume opens only from a lifecycle its result may be written
over (`Settle::opens_from`: the lifecycles the settle write lands on,
`SETTLES_FROM`, but `restoring`, `suspended` and `stopped`, so never
`failed`, `quarantined` or `deleting`). A test pins `SETTLES_FROM` to the
settle write's own list. One whose open misses is refused before its node call, and the
VM is untouched. From G14 the list is the admission gate's (the operation's
origins, its transitional lifecycle and its target) and a refused open
answers from admission on the row it reads again; see "Admission gate
(G14)". Before G14, what it answered depended on what the lease showed then:

| What the lease shows | Answer |
|---|---|
| Another operation open | The typed busy `409` with a `Retry-After`, as the gate's refused open answers |
| An operator's hold | The plain `409` a hold answers |
| An accepted delete, a retired row or a row that's gone | Not found, as every operation after a delete answers |
| Nothing holds the row, and the request read it `stopped`, `suspended`, `failed` or `quarantined` | `412`, for good: no retry makes the row one the action runs on, so a durable operation fails with `failed_precondition` instead of being requeued until its budget runs out |
| Nothing holds the row, and the request read it in a lifecycle it opens from | Retryable contention (`503`): the row moved after the read, and the retry answers from the row as it is |
| A lease it can't read | Retryable contention (`503`) |

A connect's in-place resume spends at most what's left of its budget on the
way to the node call. Its wait for a connection and its whole open are cut
off at the deadline before anything commits, and each row-lock wait inside
the open is also bounded in the database by a lowered `lock_timeout`. The
commit runs outside the cutoff, so no open is dropped with its commit in
flight. The port reconcile and the refusal's lease read are bounded by the
same deadline.

A connect's resume that its budget cuts off while its resume call is out
leaves its operation open for the reconciler instead of closing it as
failed: the node's work outlives a caller that goes, so the VM may still be
resuming, and closing would let another operation open over it. Until the
operation's deadline, when the reconciler takes it over and repairs it from
what the node reports, other operations on the sandbox get the typed busy
`409`. One cut off before that call (in the runtime client, the capability
check, the state read or the policy reload that come first), or after the
node answered it, closes its operation as failed.

A pause or a resume, a connect's or not, whose node call fails with its
answer lost also leaves its operation for the reconciler, for the same
reason. Sandbox-manager's mark (below) decides first: `unknown` is lost and
`known` isn't, whatever the code, so a resume whose template-policy fetch
timed out before it touched the VM closes as failed. Without a mark, lost
means a deadline or a cancel, a failure the caller's own transport made
(its error in the status's source chain, an HTTP/2 reset tonic reports as
`ResourceExhausted` included) or a relay's lost connection, unless the call never left (its connection never opened) or the
node marked it refused before it started or before its handoff to a
successor. A message that reads like a transport failure proves nothing:
sandbox-manager answers with one when its own dial to the node-manager
fails, before anything runs.

Sandbox-manager marks every pause and resume failure it answers with what
it knows of the VM mutation (`MutationOutcome`, in the status metadata,
which the node API's relay passes through). The relay marks `unknown` a
pause or resume failure its own transport made on the way to
sandbox-manager (a lost connection, an HTTP/2 reset): serializing the
status drops the source that would tell the control plane so. It's `unknown` when a pause or a resume
call to node-manager lost its answer, or when
it couldn't see what the VM did: a pause that ended `quarantined`, a
resume whose follow-up state read failed, or a guest-setup failure whose
rollback didn't see the VM paused. A state probe after a lost answer
doesn't count: node-manager runs the pause or the resume as work it owns,
which goes on after the call that started it is gone, and the probe takes
neither that work's claim nor its VM lock, so it can see the VM as it was
before. Every other failure sandbox-manager answers is `known`, a deadline
or a cancel of its own included. Node-manager marks its own pause and resume
failures the same way: `unknown` after a deadline, a cancel or a
Firecracker API call that lost its answer (a lost connection, an
unreadable response), since the request may have landed, and `known`
otherwise, a refusal before any change or Firecracker's own error answer
included. A Cloud Hypervisor call is `known` only when Cloud Hypervisor
answered it with an error or it never went out
(`ControlError::is_answered`). That lets sandbox-manager tell node-manager's answer from one
tonic makes on the way: a response cut short (headers, then neither a
message nor a status) or an HTTP error status arrives as an `Internal`, an
`Unknown` or an `Unavailable` with no source and no mark. Sandbox-manager
counts a node-manager call's answer as lost when it's marked `unknown`, a
deadline or a cancel, carries a local source (the transport's own error),
or is an unmarked `Unknown`, `Internal` or `Unavailable`, unless the dial never
connected or node-manager refused it before it started. A failure with no mark at all wasn't
sandbox-manager's answer: the node API's connection to it was lost after
the call went out (gRPC drops the transport error's source chain, so it
arrives as a bare `Unknown`), or an HTTP/2 stream was reset mid-call. A
sandbox-manager from before G13 doesn't mark its answers either. So an
unmarked `Unknown`, `Internal` or `Unavailable` counts as lost too, which
during a rollout or a rollback is the conservative reading. So does an
unmarked `Aborted`: a sandbox-manager from before G13 answers one when the
rollback or the quarantine write after a lost node-manager answer is
superseded. So does an unmarked `ResourceExhausted`: a node API from before
G13 relays an HTTP/2 `ENHANCE_YOUR_CALM` reset from sandbox-manager as one,
with nothing left to tell it from an answer.
Any other failure is an answer from the node, whose handler has returned,
so nothing is still changing the VM, and it closes the operation as failed.
That includes an `Unavailable` the node answered, such as a resume's failed
network-policy refresh before it thaws anything, which would otherwise
leave the sandbox busy until the operation's deadline. An answer doesn't
say whether the VM changed before it: sandbox-manager can fail a state
write after it paused or thawed the VM. Closing then leaves the row where
it was, which is what a failed pause or resume left before G13, when it
wrote nothing until its result.

Residuals:

- The closing write and the gate's close aren't cut off at the connect's
  deadline. They wait up to `statement_timeout` for each statement, with a
  settle retry, as stop's do, so a connect whose row is locked after its
  node call can answer after its budget. Answering at the deadline without
  giving up the lease would need the rest of the resume in a task of its
  own, which would lose the request's task-local context (request id,
  native access, wake trace, client id), so G13 leaves it.
- A request dropped after its open leaves the operation open until its
  deadline, as with G10's stop.
- Only pause and resume leave their operation open on a lost answer. Stop
  and kill keep G10's handling, which closes it as failed.
- When the node API's handoff to a restarted sandbox-manager runs out of
  budget after attempts that provably never went out, the caller gets a
  bare `Unavailable`, which counts as lost and leaves the operation open
  until its deadline. Marking it refused in the shared handoff would change
  every verb's answer, and before G13 nothing was held across the
  node call at all, so G13 leaves the conservative reading.
- Behind a node-manager from before G13, sandbox-manager counts the
  node-manager's own `Unknown`, `Internal` or `Unavailable` answer to a
  pause or a resume as lost, so the operation stays open until its
  deadline and the reconciler. That lasts only while an older
  node-manager is on the node.
- Behind a node API from before G13, a pause or resume failure its relay's
  own transport made (a lost connection, an HTTP/2 reset) reaches the
  control plane unmarked. Every code tonic makes from a lost connection or
  a reset counts as lost, so the operation stays open rather than closing
  over a VM change that may still be running. The one exception is
  `PermissionDenied`, which tonic makes from an `INADEQUATE_SECURITY`
  reset, a reason HTTP/2 defines for TLS; the link between them is a
  plaintext Unix socket.
- Behind a sandbox-manager from before G13, an answered `Unknown`,
  `Internal`, `Unavailable`, `Aborted` or `ResourceExhausted` (such as a resume's failed network-policy
  refresh) also leaves its operation open, so the sandbox stays busy until
  the operation's deadline and the reconciler. That lasts only while an
  older sandbox-manager is on the node.
- An open statement a connect drops at its deadline may keep waiting on the
  server until its `lock_timeout`, then rolls back. It commits nothing.

### What G13 costs

The open is a transaction of its own before the node call, the same shape as
G10's stop. On a dedicated perf devbox (disjoint cell, 16 workers, 50k
sandboxes, 25 s cells, 5 interleaved runs of `main`, G12 and G13, medians of
the runs), resume's p50 went from 2.96 ms on G12 to 5.02 ms on G13 (+2.06)
and its p99 from 3.32 ms to 6.08 ms (+2.76). Pause's p50 went from 2.96 ms to
5.02 ms and its p99 from 3.32 ms to 6.13 ms. Stop stayed at 4.97 ms p50. The
whole disjoint cell's throughput, every verb in it, went from 1,638 to 1,594
ok/s (-2.7%). Raw output: `perf-g13/table.txt`, from the JSON under
`perf-g13/raw/` by `perf-g13/table.py`.

Create doesn't run this path. At 16 workers it held 1,243 ok/s against
1,239 on G12 and 1,223 on `main` (+1.6% against `main`), p99 15.12 ms against
15.16 and 15.34. At 64 workers it held 3,178 ok/s against 3,172 and 3,099
(+2.5%), p99 27.33 ms against 24.03 and 27.60. Statements per create are
11.00 on all three, transactions per create 6.96 at 16 workers and 7.01 at 64
on G13, 7.01 on the others (`perf-g13/table.txt`, 3 runs per create cell).
The 64-worker p99 is above G12 in all 3 runs (26.78 to 27.65 ms against
23.85 to 24.20) and within `main`'s spread (25.20 to 41.08), and G13 changes
nothing create runs, so it isn't read as a cost of G13; it wasn't rerun.

The perf run measured the first G13 commit. The later G13 commits change the
connect path (the open's cutoff and lock bound) and the answer when an open
misses, neither of which the harness's resume and pause run, so it wasn't
repeated.

Resume's p50 rose by more than 2 ms, so here's a cheaper fence, proposed and
not built or measured. There's no existing statement before the node call to
fold the open into: the `*_requested` event isn't a database write, and the
only database read before the open is the node's drain check. Two options:

- Send the open outside a connect as one autocommit statement instead of
  `BEGIN`, the open and `COMMIT`, which takes out two of its three round
  trips. A connect's open keeps its transaction, since its lowered
  `lock_timeout` is `SET LOCAL`.
- Fold the drain check into the open, so the open refuses a draining node in
  the same statement and the separate read goes.

### Tests that pin G13

In `controllers/sandbox/lifecycle/characterization_tests/open_before_node_call.rs`:

- `an_operation_holds_its_open_across_the_node_call`, an `rstest` over stop,
  pause and resume: the row holds the operation while the simulated node's
  call is stalled, a racing suspend gets the busy `409` and doesn't run, and
  the action settles at its epoch.
- `an_open_the_row_moved_away_from_answers_with_what_moved_it` (an open
  restore or a hold on a stopped row, for pause and resume) and
  `an_action_on_a_row_it_read_outside_its_origins_fails_for_good` (the
  `412`, for pause and resume of a stopped, a suspended, a failed and a
  quarantined row). The VM and
  the row are untouched in each.
- The connect budget: `a_connect_resume_past_its_budget_leaves_its_operation_for_the_reconciler`,
  `a_connect_resume_cut_off_before_its_resume_call_closes_its_operation`,
  `a_connect_resume_whose_result_write_waits_closes_its_operation`,
  `a_connect_resume_whose_open_waits_past_a_bound_opens_nothing` (over the
  budget, `lock_timeout` and `statement_timeout`),
  `a_connect_resume_whose_lock_waits_add_up_past_its_budget_opens_nothing`
  and `a_connect_resume_without_a_connection_answers_at_its_budget`.
- A lost answer: `a_lost_node_answer_leaves_its_operation_and_a_refusal_closes_it`,
  an `rstest` over pause and resume with the simulated node failing the call
  unmarked, as a transport or a sandbox-manager from before G13 would, with
  `DeadlineExceeded`, `Cancelled`, `Unknown`, `Internal` or `Unavailable`
  (left open, the next operation is busy) or `InvalidArgument` (closed, the
  next operation runs), marked `known` with `DeadlineExceeded` (a resume's
  template-policy timeout), `Unavailable`, `Internal` (one with a transport
  error's text included), `Aborted`, `ResourceExhausted` or
  `InvalidArgument` (closed), unmarked `Aborted` or `ResourceExhausted`
  (left open), and marked `unknown` (left open), and
  `a_connect_resume_whose_answer_is_lost_leaves_its_operation`, and its
  converse, `a_connect_resume_cut_off_after_its_refusal_closes_its_operation`
  (the node refuses the resume and the budget runs out in the state read
  that follows).
- The mark: in sandbox-manager, `mutation_outcome`'s tests (a lost
  connection, a deadline and a cancel, node-manager's own deadline
  included, and an unmarked `Unknown`, `Internal` or `Unavailable` make a
  later failure `unknown`; node-manager's marked `Unavailable`, `Internal`
  and `Unknown`, an unmarked refusal and a refusal before start leave it
  `known`; a handler's own `unknown` is kept), and
  `a_node_mutation_answer_cut_short_is_lost` (a fake node-manager that
  answers with headers and then ends the stream: tonic's `Internal` with no
  source and no mark counts as lost), the pause supersession tests now call pause
  through its gRPC service and check that a rolled-back or rejected pause
  is marked `known` and a quarantined one `unknown`, and
  `resident_resume_rpc_failure_uses_observed_firecracker_state` and
  `resident_resume_env_failure_quarantines_without_confirmed_pause_rollback`
  check `unknown` only where the VM wasn't seen.
  `a_pause_whose_node_answer_was_lost_fails_as_of_unknown_outcome` covers
  the pause path's note of a lost answer, a deadline and an unmarked
  `Unavailable` from a node-manager from before G13; the resume path's two notes (the
  resume call and the guest-setup rollback's pause) have no test of their
  own. In the node API,
  `a_pause_or_resume_cut_after_it_went_out_reaches_the_caller_as_unknown` (a
  sandbox-manager that cuts each connection once the call's headers are in),
  `a_pause_or_resume_reset_on_the_way_reaches_the_caller_as_unknown` (one
  that resets each call with `ENHANCE_YOUR_CALM`, a `ResourceExhausted`)
  and `sandbox_managers_mark_on_a_pause_or_resume_answer_survives_the_relay`.
  In node-manager,
  `node_managers_pause_and_resume_refusals_are_marked_known` (through its
  gRPC service) and
  `a_vm_change_whose_runtime_answer_was_lost_is_of_unknown_outcome` (a lost
  or unreadable Firecracker answer, a deadline and a cancel are `unknown`;
  Firecracker's error answer and a refusal are `known`) and
  `a_runtime_vm_change_that_lost_its_answer_is_of_unknown_outcome`; in the
  runtime core,
  `only_a_runtime_answer_or_a_call_that_never_went_out_is_answered`. In the shared gRPC
  crate, the client transport failure table now also checks
  `is_transport_made` on each row: every real HTTP/2 reset, GOAWAY,
  timeout and failed dial is made by the transport, and a peer's answer
  isn't. In the control plane,
  `a_failure_made_by_the_transport_here_is_a_lost_answer_whatever_its_code`. The fake
  node-manager sandbox-manager's tests use marks its scripted failures
  `known` as node-manager does, unless a test asks for an older one.
  `a_mutation_outcome_mark_survives_the_wire_and_known_keeps_unknown` in the
  shared gRPC crate.
- `settles_from_is_the_settle_filters_list` pins `SETTLES_FROM` to the settle
  write's list, and `a_completed_action_never_brings_back_a_terminal_lifecycle`
  (direct and Kubernetes) checks that a pause or a resume over a row moved to
  `failed`, `quarantined` or `deleting` after the read is refused with the VM
  untouched.

Negative controls, each the new tests run on the box tree with a fix taken
back out:

| Fix taken out | Result |
|---|---|
| The connect's lowered `lock_timeout`, its lock-wait error and the cutoff on its connection wait | 2 of 8 fail (`gates-g13/g13-control2.log`) |
| The cutoffs on the connection wait and the drain read | 1 of 1 fails (`gates-g13/g13-control3.log`) |
| The cutoff on the whole open and the refusal by what the lease shows | 5 of 5 fail (`gates-g13/g13-control4.log`) |
| The `412` for a row read `stopped` or `suspended` | 4 of 4 fail, each with the old `503` (`gates-g13/g13-control5.log`) |
| The leave-open on a connect cut off mid-call, and the not-found answer for a row gone | 5 of 16 fail (`gates-g13/g13-control6.log`) |
| The check for whether the resume call was out, inverted | 2 of 2 fail (`gates-g13/g13-control7.log`) |
| The leave-open on a lost node answer | 3 of 8 fail, the 3 lost-answer cases (`gates-g13/g13-control89.log`) |
| The in-flight flag's reset once the node answers | 1 of 8 fails, the refusal then cutoff case (`gates-g13/g13-control89.log`) |
| An answered `Unavailable` counted as lost again | 2 of 12 fail, the 2 answered `Unavailable` cases (`gates-g13/g13-control10.log`) |
| A transport error's text counted as lost again | 1 of 13 fails, the answered transport-text case (`gates-g13/g13-control11.log`) |
| An unmarked `Unknown`, `Internal` or `Unavailable` counted as lost | 3 of 17 fail, the 3 unmarked cases left open (`gates-g13/g13-control17.log`, part A) |
| A failure marked `unknown` counted as lost | 2 of 17 fail, the 2 `unknown` cases (`gates-g13/g13-control17.log`, part B) |
| A failure marked `known` taken as its answer | 5 of 17 fail, the `known` deadline, `Unavailable` and `Internal` cases (`gates-g13/g13-control17.log`, part C) |
| The `412` for a row read `failed` or `quarantined` | 4 of 8 fail, the 4 `failed` and `quarantined` cases (`gates-g13/g13-control15.log`, part C) |
| Sandbox-manager's `known` mark at its gRPC service | 7 of 9 fail, all 7 pause supersession tests, each on a rejected pause left unmarked (the other 2 the filter matched are unrelated) (`gates-g13/g13-control15.log`, part D) |
| Sandbox-manager's `unknown` mark on a resume it couldn't see | 1 of 1 fails (`gates-g13/g13-control15.log`, part E) |
| Sandbox-manager's lost-answer check (`answer_lost` always false) | 2 of 5 fail (`gates-g13/g13-control16.log`, part A) |
| Sandbox-manager's note of a lost pause answer | 1 of 1 fails (`gates-g13/g13-control16.log`, part B) |
| Sandbox-manager's reading of an unmarked `Unknown`, `Internal` or `Unavailable` as lost | 3 of 7 fail, the unit test, the cut-short answer and the unmarked `Unavailable` pause (`gates-g13/g13-control18.log`, part A) |
| Node-manager's `known` mark on its pause and resume failures | 1 of 1 fails (`gates-g13/g13-control18.log`, part B) |
| An unmarked `ResourceExhausted` counted as lost | 1 of 21 fails, the unmarked `ResourceExhausted` resume case (`gates-g13/g13ap-q.log`, control 21) |
| An unmarked `Aborted` counted as lost | 1 of 18 fails, the unmarked `Aborted` case (`gates-g13/g13-control18.log`, part C) |
| Node-manager's `unknown` mark on a lost Firecracker answer | 1 of 2 fails, the lost-answer unit test (`gates-g13/g13-control19.log`, part A) |
| Cloud Hypervisor's lost answer read as answered | 2 of 2 fail, the node-manager and runtime-core tests (`gates-g13/g13-control20.log`, part A) |
| The node API relay leaving its own transport failures unmarked | 2 of 3 fail, the cut and the reset relay tests (`gates-g13/g13-control20.log`, part B) |
| The control plane's check for a failure its own transport made, back to the retry classifier | 1 of 19 fails, the transport-made unit test (`gates-g13/g13-control19.log`, part B) |
| `opens_from` over every lifecycle instead of `SETTLES_FROM` | 5 of 19 fail (`gates-g13/g13-control14.log`, part B) |

KinD wasn't rerun for G13; no `space_smoke` scenario changed.

## Durable suspend (G12)

Suspended means durable in object storage and registered. Upload and
register are hard steps of a suspend on both substrates, and a row reads
`suspended` only once a `ready` suspend snapshot of its exact capture is
registered. The Degrade policy and the local-only suspended variant are
gone. A suspend may take longer than it did; that's accepted.

### The captured step

A suspend records when its local capture landed: `op_captured_epoch`, set to
the suspend's own epoch and written fenced by it. Direct records it with the
pin write; Kubernetes records it from the node's `Pending` observation that
names the capture. The node names it only once the capture's backup is
handed off (its upload job holds the transfer ids), because until then the
first registration still runs under the suspend's execution, which a newer
one would refuse; a wake before that is busy, as before the capture. From
the capture on, though, its `Pending` answers carry `capture_staged`, so a
suspend that fails between the capture and the handoff (a registration that
stalls, say) is held with the copy pinned rather than closed for a retry
over it. A reconciler takeover carries it to the takeover's epoch,
so a reconciler that takes the suspend over again after a crash still reads
it as captured.

From the captured step on, the sandbox's only consistent copy may be the
local capture, so nothing rolls the row back to where it came from:

| Who | Before the capture | After the capture |
|---|---|---|
| The suspend itself, failing | Closes failed | Retries the upload until its deadline, then quarantines with the local copy pinned (`suspend_not_durable`) |
| The reconciler, on an expired suspend | Rolls back | Quarantines (`expired suspend`) |
| The sweeper's reclaiming writes | May reclaim it | Never take it |
| A restore claim's revert | Writes `suspended` | Keeps the row's lifecycle |

A capture whose record never lands, or one the node reported staged and
never named, fails the suspend as `SuspendCaptureUnrecorded`, and the gate
holds the row outright. If the reconciler took that suspend over before the
hold landed, the gate answers it final as well and leaves the `suspending`
row to the reconciler, which quarantines it. A suspend
whose capture became durable and then failed closes failed. A held suspend,
whether the gate or the reconciler held it, fails for good with a `409` and
no `Retry-After`: the gate reads the hold at the suspend's epoch or a
reconciler takeover's later one (`held_at`), so a retry never runs over the
pinned copy. A hold it can't read is answered the same way and left to the
deadline, never closed over.

### Disk pressure

The pinned capture stays pinned until its register lands or the row is
quarantined. The node's cold-sandbox eviction only takes a suspended sandbox
whose pinned capture is proven backed by a `ready` backup of that exact
artifact and that has no upload in flight, and the snapshot reaper only
deletes unpinned residue, so neither deletes an unbacked pinned capture.
The capture lives on the node's cache filesystem, which the eviction gate
measures with `statvfs`, so it counts toward the node's disk.

A wake mid-upload resumes from the same pinned capture through the node's
ordinary local resume, after the node takes the row over from the
suspend's teardown (below). G12 adds no node-side deletion path, so the
superseded capture's files are subject only to the reaper and eviction rules
above.

### Captures and uploads

Captures stay serialized through the wake lock and the capture lock. Upload
and register run outside the capture lock: Kubernetes teardown backs the
capture up after it releases the lock. Two uploads of one sandbox can run at
once; each suspend attempt has its own UUIDv7 snapshot id with immutable
object keys, and a restore reads a pinned snapshot id.

Direct asks the worker to require an upload (`SUSPEND_REQUIRES_UPLOAD`). A
worker with no upload destination refuses before it touches the runtime, and
a current worker acknowledges in `SuspendResponse.upload_required`. A
retried suspend that already committed joins or enqueues its capture's
upload before it acknowledges.

### A wake during a suspend

This section is the behavior with the supersede switch on
(`SPACE_DURABLE_SUSPEND_SUPERSEDE_ENABLED=true`). It's off by default, and
off, a wake behind an open suspend answers as it did before G12; see
[Mixed versions](#mixed-versions).
G7's release N+1 retires the switch and runs the supersede always
(`docs/transmuter/g7-shared-core/README.md`, "Supersede always on").

A wake that finds a suspend open is answered by where the suspend is:

| Suspend | Wake |
|---|---|
| Hasn't recorded its capture | The typed busy answer from G10: `409` with a `Retry-After`; nothing opens |
| Recorded its capture | Supersedes the suspend: opens a restore at a new epoch and resumes from the local capture on the same node |

Only a wake (an explicit wake or an implicit one, such as a connect)
supersedes. A connect into an open suspend is a wake: it doesn't wait on
a captured suspend's upload, and behind an uncaptured one it gets the busy
answer. A start or an explicit restore behind an open suspend gets the
busy answer whatever the suspend's step, because only the wake's path hands a
superseded suspend's sandbox to its restore.

The supersede is the wake's deferred first write, like every open's: it
runs only after the request passed admission, drain and its own deadline, so
a wake refused before it opens leaves the suspend as it was. A superseding
wake is admitted as a fresh restore from `suspended` is: on Kubernetes it
judges an implicit wake's stored wake policy, reserves the client's live
slot and pays its restore charge before the supersede opens, judges the
policy again in the open's own transaction, and carries
the reservation to the new pod's create, so a wake the cap, the limiter or
the policy refuses leaves the suspend running. It does that only for a
suspend that recorded its capture, so a wake answered busy spends nothing,
and the supersede opens only once that admission passed: without it the
wake is busy. The admission lives in the Kubernetes adapter, not in the
shared lifecycle code the substrate contract asks for it in, a deviation;
only Kubernetes supersedes.

Once the supersede lands, the request no longer owns the rest. The pod's
retirement, the handoff and the restore run on a tracked task that
outlives a disconnected caller, as the restore leader already does, inside
the wake's one timeout. The wake's cancellation shield waits through a
handoff that's still `suspending` under the wake's restore and completes
the restore as it does one from `suspended`. It's one fenced
write (`supersede_captured_suspend`): it opens a
`restore` over the open suspend only while the row is `suspending` and the
suspend recorded its capture at the current epoch, bumps the epoch past the
execution's generation as every open does, and carries the captured step to
the restore's epoch, which is what marks the restore as superseding. Every
later write of the suspend is at a stale epoch and matches nothing, its
result write and its quarantine included. The superseded suspend's
operation fails for good with a `409` and no `Retry-After`, so it isn't
retried over the woken sandbox.

The suspend's upload isn't cancelled. Its objects end up unreferenced, and
the existing snapshot retention cleans them up; there's no new GC path. Its
register can't move the row to `suspended` or replace the restore source:
the supersede also stamps `lifecycle_changed_at`, and a suspended projection
lands only for a capture that first registered no earlier than the row's
last lifecycle change. The superseded capture's backup registered before the
node answered the suspend, so none of its backups, the in-flight upload's
included, passes that check.

On Kubernetes, the superseding wake retires the suspended execution's pod,
confirms the pod is gone, hands the row to `restoring` unplaced, and
restores to a new pod from the source node's local copy.

On the node, that restore's `Start` finds the row still `suspending` under
the old execution while its teardown waits on the upload. The start takes
the row over (`take_over_uploading_teardown`) once it passed the fences any
restore applies (the node and activation claim, the execution's currency,
the lifecycle policy and the node's restore seal), and only for a restore
of the local capture: a suspend checkpoint, on its source node, with the
local copy whole, no replacement pending and the backup handed off. It
takes the wake lock only, never the capture lock the upload runs outside
of, and the cleanup fence, and it's admitted as a state writer before it
changes anything, so a draining manager refuses it and a restart drain
waits for its finalization. It fails the old teardown as `Superseded`, stops
that teardown's driver (which only waits on the upload by then, and would
otherwise hold its admission and keep the restored execution's next suspend
from starting), and
finalizes the old runtime the way the teardown would after its backup, so
the row is `suspended` with the capture still pinned and its backup intent
pending, and the restore proceeds as from any suspended row. The upload
isn't cancelled. The old execution's teardown polls read `Pending` until
that cleanup lands and `Superseded` after it, which releases the old task;
a quarantine or a delete is answered as for any teardown. The finalization
runs on its own task, so a cancelled start doesn't strand it, and a
takeover that closed the teardown but didn't finalize is finished by a
retried start, by the node's teardown resumer, or by startup recovery.

Direct doesn't supersede, a deviation from the spec. A Direct suspend is
synchronous: its row stays in its live lifecycle (`started` or `paused`)
while the call captures, uploads and waits for the register, and never
reads `suspending`, which the supersede requires. A wake during a Direct
suspend's upload gets the typed busy answer instead, and the woken
sandbox's resume waits for the suspend to end. Superseding there needs the
Direct suspend to hand its row to `suspending` once captured, which is
left for a follow-up.

A superseding restore that fails is held, never rolled back:
`superseded_restore_failed` quarantines it with the local copy pinned, and an
expired one is quarantined by the reconciler. Neither moves the row back to
`suspending` or `suspended`, because the suspend it replaced never became
durable under the row.

### Mixed versions

The supersede is behind a deploy-time switch that's off by default (G12e),
as AGENTS.md asks of customer-affecting automation, because a release from
before G12 can't honor it: an older executor's open doesn't read
`op_superseded_keys`, so it can redeliver a superseded suspend over the
woken sandbox, and an older reconciler's takeover drops the suspend's key
the supersede would record. The switch is the
`SPACE_DURABLE_SUSPEND_SUPERSEDE_ENABLED` environment variable, read once
when the API or the cluster controller builds its gate: `true` or `1` turns
it on, and anything else leaves it off. A value that's neither on nor off
logs a warning rather than failing the configuration, so a typo leaves the
supersede off without resetting the gate's other settings to their defaults
(the gate's other switches reset them all). Call sites read it through one
accessor (`Gate::supersedes_captured_suspends`), so another store can back
it later without touching them. The KinD charts set it in their
`durableSuspendSupersede.enabled` values: off in `values.yaml`, on in
`values-kind.yaml`. Builder nodes get no key, so nothing on the node is
gated on it. The node-side takeover runs only for the restore a
superseding wake sends.

Off is the pre-G12 wire for everything an older replica reads:

| Behavior | Off (default) | On |
|---|---|---|
| Wake, start or implicit wake of a `suspending` row | Opens a `start`, as before G12 | A wake or an implicit wake opens the `restore` that supersedes a captured suspend |
| Wake behind an open suspend | `503`, marked as the open suspend's refusal so a queued wake waits without spending its retry budget, as before G12 | `409` with a `Retry-After` before the capture; the supersede after it |
| Connect into a `suspending` row | Waits on the suspend's upload, as before G12 | A wake: supersedes a captured suspend, busy behind an uncaptured one |
| Cancellation shield on a wake of a `suspending` row | Not armed, as before G12 | Armed only while the wake carries a pending supersede |
| Durable suspend (G12a): the captured step, the upload wait and the quarantine of a failed upload | Unchanged | Unchanged |

The captured step isn't gated. It's G12a's durable-suspend contract, which
stays as it is, and it adds nothing an older replica misreads: an older
reconciler ignores `op_captured_epoch` and rolls back an expired suspend
the way it always has, and an older executor never reads it.

New code honors what a supersede already wrote whatever the switch says:
an open whose key is in `op_superseded_keys` is refused as `Superseded`,
a takeover keeps a captured suspend's key, the reconciler quarantines an
expired superseding restore instead of rolling it back, a failed one is
quarantined with its capture pinned, a restore claim's revert never rolls a
superseding restore back to `suspended`, and the shield and the Kubernetes
handoff finish a supersede already open. The switch only decides whether
a new supersede opens.

Flipping it with suspends in flight:

- Off to on: a suspend that recorded its capture while the switch was off
  becomes supersedable at the next wake that reaches an on replica. Until
  then it's still open, an off replica's wake still gets the `503`, and
  the suspend keeps running toward `suspended` as it would have. Nothing
  already written changes.
- On to off: no new supersede opens. A superseding restore already open
  runs to its end: an off replica's wake opens a `start` and is busy
  behind it (`409` with a `Retry-After`) as behind any open restore, the superseded suspend's late writes stay stale,
  and its redelivery is still refused for good (`409` without a
  `Retry-After`) once the restore closes. A wake behind a suspend that
  opens after the flip gets the `503` again.

Residuals: turning the switch on while an older executor or reconciler
still runs reopens the cross-version gap above, so it's turned on only
once every API and cluster-controller replica runs a release that honors a
supersede. An older reconciler or sweeper doesn't know the captured step
either way, and can roll back an expired captured suspend the way it rolls
back any expired operation, as before G12. A Direct worker that predates
`SUSPEND_REQUIRES_UPLOAD` keeps the local-only contract until it's upgraded.
The node's `captured_artifact` and `capture_staged` answers both arrive with
G12, so a control plane from before it reads neither and keeps its old
contract. An sbx-mgr rolled back past the takeover reads a teardown it
closed as an ordinary failure and refuses its polls without release proof;
the row and its pinned capture are kept. A takeover whose finalization
keeps failing past the node's failed-job retention loses its marker, and
the next startup recovery finishes the row.

A suspend's durable operation can be redelivered after a wake superseded
it: its executor dies, and the dispatcher hands the operation out again
once the wake's restore has closed. The supersede gives the open the
wake's key, so the lease alone would read free. It appends the suspend's
key to `op_superseded_keys` instead, which keeps the last 16, and an open
with one of those keys is refused as `Superseded`, whether it's a
standalone open or the suspend's claim that opens in its own write. The
gate answers it with a `409` and no `Retry-After`, so the redelivery fails
for good before it claims the row. A reconciler takeover of a captured
suspend keeps the suspend's key, unbound from the new epoch so no retry
matches it, for the supersede to record. The guard doesn't hold across
versions: an older executor's open doesn't read the list, and an older
reconciler's takeover drops the key, so either can still suspend the woken
sandbox if the switch is on during a rolling upgrade. A redelivery that waits out 16 later
superseded suspends of the same sandbox isn't refused either. A suspend
that completed but whose operation wasn't acknowledged, followed by a wake,
is redelivered the way it is today; that hazard isn't the supersede's.
A suspend whose close was refused at a stale epoch and whose supersede
check can't be read fails for good, the same as a superseded one, and so
does a suspend whose quarantine write failed, which is left to its
deadline: neither is retried over a sandbox a wake may have woken.

Concurrent wakes of the same captured suspend can each pay a restore
charge before one opens the supersede; the others join or get the busy
answer, and only their live-slot reservation is released, since the
limiter has no refund. Closing that needs the admission serialized with the
open.

### Tests

The store tests pin the supersede's preconditions, that it fences the
superseded capture's backups out of the suspended projection, a late
re-registration included, that a restore claim's revert and a reclaiming
sweep never roll back past a capture, and that a takeover keeps a restore
superseding. The gate's tests pin that a wake behind an uncaptured suspend
is busy, that a start behind a captured one is busy too, that a wake after
the capture supersedes it, that a wake refused before it opens leaves the
suspend open, that the superseded suspend fails for good, and that a failed
superseding restore is quarantined. A store test pins that an implicit
wake's stored-policy check judges a supersedable suspend, a gate test that
a supersede the substrate didn't admit is busy and changes nothing, and a
redrive test that the cancellation shield waits out a handoff in flight
without hydrating. The golden-lifecycle classifier's test
pins that an expired superseding restore is converged or quarantined, never
rolled back. A gate test pins that a held suspend fails for good, whether
the gate or a reconciler takeover held it, and a store test that `held_at`
reads a hold at a takeover's epoch. Store tests pin that a superseded
suspend's key never opens again, after a reconciler takeover too, while
another key does, and that a row keeps the last 16 such keys; a gate test
that a redelivered superseded suspend fails for good at its claim without
moving the woken row. The node's takeover tests pin that a
newer execution's start takes over an uploading teardown and leaves the row
`suspended` with its capture pinned and backup pending, that the
teardown's own or an older execution, a held wake lock or cleanup fence, or
a backup not yet handed off takes nothing over, that a retried start or the
resumer finishes a takeover that stopped before its finalization, that the
old execution's polls read `Pending` then `Superseded`, that a poll
reports the capture staged at once and names it only once its backup is
handed off, that a draining manager refuses a takeover before it closes the
teardown, and that a takeover stops the closed teardown's driver and no
other. The Kubernetes adapter's tests pin that a staged capture the node
never named fails the suspend as unrecorded, and a gate test that such a
suspend, taken over by the reconciler first, fails for good.

The switch's tests (G12e, `golden_lifecycle/supersede_switch_tests.rs`) pin
that it's off unless set true and a malformed value leaves it off without
resetting the other settings, that it decides only a wake of a `suspending`
row, that off a wake behind a captured suspend gets the pre-G12 `503` and
leaves the suspend as it was, and the two flips with rows in flight: on to
off with a superseding restore open (the off replica is busy behind it, the
superseded suspend's writes stay stale, and its redelivery is still refused
for good), and off to on with a captured suspend open (an on replica then
supersedes it). `a_wake_behind_an_uncaptured_suspend_is_refused` pins the
`503` off and the `409` on, `a_suspending_wake_is_shielded_only_when_it_supersedes`
the shield, and the pause and resume refusal tests run with the switch both
ways.

New KinD scenarios:

| Scenario | What it shows |
|---|---|
| `golden_lifecycle_suspend_completes_durable` | With uploads blocked the capture lands and the row stays `suspending`, pinned and not backed; it's `suspended` only once storage returns and the copy is backed |
| `golden_lifecycle_failed_upload_quarantines_pinned` | With storage down past the deadline the upload is retried and the row is held with its local copy pinned, unbacked and reported pending by its node, and the suspend operation fails for good; once storage returns, the held copy's upload lands |
| `golden_lifecycle_wake_before_capture_is_busy` | A connect behind an open `suspending` row that recorded no capture is a `409` with a `Retry-After` that leaves the suspend open; the scenario then rests the held row back at `started`, and the reconciler rolls it back |
| `golden_lifecycle_wake_mid_upload_resumes` | A wake after the capture, with uploads blocked, resumes the sandbox with its data under a restore at a newer epoch; once the exact capture registers backed, the suspend operation has failed and the row stays `started` with nothing open at the epoch it had before the register |

The mid-upload scenario takes the row it compares against only after the
node's activation receipt for the restore has been ingested. That ingest
lands after the restore closed, as a background lifecycle write, and every
such write bumps the epoch, so comparing against the restore's own epoch
failed whenever the receipt landed during the watch, with the register
uninvolved.

The failed-upload scenario waits for the held suspend's operation to fail
before it restores the standing env. That restore rolls the control plane;
a suspend operation still running then is requeued, and once the
scenario's cleanup clears the hold, its redelivery takes the `suspending`
row over again and the sandbox's delete queues behind it.
It then restores storage and waits for the held copy's upload to land,
since a delete is refused while a suspend-snapshot upload is in flight; the
row it leaves then is recorded, not judged.

## Admission gate (G14)

G14 completes G2's design: the operation graph is the admission gate. G2
gave every operation its origins (the golden states it opens from) and its
target, and the guarded writes enforced them one statement at a time, while
each verb, the wake path and the Native operations kept checks of their own
in front. G14 answers all of them from the graph, in one place.

### One answer from the graph

`pplx_space_golden_lifecycle::admission::admit(request, facts)` reads
nothing and writes nothing. `facts` is what the `sandboxes` row shows: its
lifecycle, the operation open on it and whether a hold is set. The answer is
one of:

| Admission | When | HTTP |
|---|---|---|
| `Gone` | No live row, a `deleting` row, or a delete open | `404` |
| `Done` | The row rests at the operation's target | No refusal: a repeat runs as on main, or answers already completed where main does (the Native operations) |
| `Busy(Hold)` | An operator hold is set | Plain `409` |
| `Busy(Operation)` | Another operation is open | Typed busy `409` with `Retry-After` |
| `Busy(Converging)` | A transitional lifecycle no open operation guards, which settles where the request runs | Typed busy `409` with `Retry-After` |
| `Invalid` | The operation doesn't run from the lifecycle, or the transitional lifecycle settles where it doesn't | `412` (`failed_precondition`) |
| `Allowed` | The lifecycle is one the operation opens from | No refusal |

In order: gone, then done (a repeat answers before what's open, as on main,
which has no lease), then hold, then open operation, then the graph. An
operation opens from its graph origins and its own transitional lifecycle,
which a retry finds after an attempt that failed before its result. A stop
or a kill runs from any live lifecycle but a legacy `created` row, and a
delete from any live lifecycle, as both do on main: they're how a row the
graph can't move (a `failed` one, one stuck converging) comes to rest. A
start or a restore is a bring-up and a wake is a wake; both resolve through
`OperationKind::for_wake` (resume from paused, restore from suspended, and
for a bring-up start from stopped), and a wake never starts a stopped
sandbox.

What each lifecycle request answers on a row with nothing open and no hold
(`every_request_on_every_resting_lifecycle_answers_its_table_cell`): run is
`Allowed`, done is `Done`, busy is `Busy(Converging)`.

| Stored lifecycle | Pause | Resume | Suspend | Stop, kill | Delete | Start, restore | Wake |
|---|---|---|---|---|---|---|---|
| `created` | 412 | 412 | 412 | 412 | run | 412 | 412 |
| `creating`, `starting` | busy | busy | busy | run | run | busy | busy |
| `started` | run | done | run | run | run | done | done |
| `restoring` | busy | busy | busy | run | run | run | run |
| `pausing` | run | busy | busy | run | run | busy | busy |
| `paused` | done | run | run | run | run | run | run |
| `resuming` | busy | run | busy | run | run | busy | busy |
| `suspending` | 412 | 412 | run | run | run | busy | busy |
| `suspended` | 412 | 412 | done | run | run | run | run |
| `stopping` | 412 | 412 | 412 | run | run | busy | 412 |
| `stopped` | 412 | 412 | 412 | done | run | run | 412 |
| `checkpointing` | busy | busy | busy | run | run | busy | busy |
| `failed`, `quarantined` | 412 | 412 | 412 | run | run | 412 | 412 |
| `deleting` | 404 | 404 | 404 | 404 | 404 | 404 | 404 |

Another operation open or a hold makes every cell busy but the done and the
404 ones (`an_open_operation_makes_every_request_busy_unless_done_or_gone`,
`a_hold_makes_every_request_busy_unless_done_or_gone`).

`admit_access(access, facts)` is the per-state table for what uses a
sandbox without moving its lifecycle (exec, connect, files, ports) and for
a snapshot (a checkpoint or a rollback), from the same facts
(`every_access_on_every_lifecycle_answers_its_table_cell`):

| Stored lifecycle | Exec, connect, files, ports | Snapshot |
|---|---|---|
| `created` | 412 | 412 |
| `started` | Runs | Runs |
| `paused` | Runs after a resume | Runs in place |
| `restoring`, `suspending`, `suspended` | Runs after a restore | Not running |
| `deleting` | 404 | 404 |
| Any other | Not running | Not running |

The public command surface answers the `created` cell with main's `409`,
not `412` ("Deliberate deviations").

### One mapping, every entry

`golden_lifecycle::admission::answer` in the control plane is the only
place an admission becomes an HTTP answer (`each_admission_maps_to_its_answer`).
Every entry uses it:

- The lifecycle verbs and the wake path, explicit and implicit, admit the
  request on the row the caller already read (`admit_entry`), before the
  gate reads anything.
- A pause or a resume admits itself with its guarded open before the node
  call. When the open lands nothing, `refused_open` reads the row once and
  answers from admission on it. That read is the one the refusal made
  before G14 too.
- The gate's own refusals (a refused open, a wake behind an open suspend)
  answer through the same mapping.
- The Native lifecycle operations answer done, not running, `412` and `404`
  from admission on the row the operation read.
- The guest daemon's access (exec and files, which share the table's
  column), the control runtime, ports, a rollback and the E2B connect
  admit through `admit_access`.

None of this adds a statement. Every entry answers from a row it already
read, or from the row a guarded write's refusal reads again, so create and
wake run the statements they ran on G13.

The guarded writes stay as the backstop, and their lists come from the
graph. `lifecycle_lease::opens_from(kind)` is
`admission::guarded_open_from(kind)`: the lifecycles the operation opens
from and its target, where a repeat runs to the node as on main. Tests pin
the lists to the graph from both ends:
`an_operation_opens_from_its_graph_origins_and_its_own_transitional_lifecycle`
and `a_guarded_open_lands_where_admission_allows_or_finds_it_done` in the
domain, and `a_guarded_open_lands_exactly_where_admission_lets_it_run`
against PostgreSQL, which opens a pause and a resume on a row in every
lifecycle and checks the open landed exactly where admission runs or finds
it done, and answered admission's mapping where it didn't.

### What G14 deleted

The checks the gate replaces are gone, not kept beside it:

- The per-verb unfinished-create checks (`refuse_unfinished_create`,
  `refuse_access_to_unfinished_create`): a legacy `created` row is
  `Invalid` (and `Invalid` on the access table).
- The wake entry's terminal-state check and its lifecycle predicates
  (`wake_lifecycle_allows_started_update`,
  `post_wake_lifecycle_allows_started_update`).
- The Native operations' `completed_lifecycle_target_state` and
  `pause_cannot_succeed`: done is `Done` and not running is `Invalid`.
- `missed_open_refusal`, the pause and resume refusal's own lease read and
  classification: `refused_open` answers from admission.
- `Settle::opens_from`, the per-result open lists: the lists are the
  graph's. `SETTLES_FROM` stays only as a test pin of the settle write.
- The gate's own `deleted` answer and its busy `409` construction, now the
  mapping's.

### API behavior changes vs main (G14)

Each of these is a status code that changes:

- A legacy `created` row: a start, wake, resume, restore, connect, file or
  port access, or rollback answers `412` `failed_precondition` where G11
  answered `409` (main starts it). A durable operation fails instead of
  being requeued. A new command or process session still answers `409`,
  since the frozen stable contract declares no `412` for `createCommand`.
- A wake of a `stopping`, `stopped`, `failed` or `quarantined` row answers
  `412` (`sandbox X is L; wake doesn't run from there`) where G13 answered
  `409`. A wake of a `deleting` row answers `404`.
- A pause or a resume whose guarded open lands nothing answers from
  admission on the row as it reads then: `412` on `stopped`, `stopping`,
  `suspended`, `suspending`, `failed` or `quarantined`; the typed busy `409`
  on a row converging (`restoring`, `starting`, `checkpointing` and the
  others) or with an operation open; a plain `409` for a hold; `404` on
  `deleting`. G13 answered the converging and moved-row cases as retryable
  contention (`503`).
- A pause or a resume opens from fewer lifecycles than G13's list (every
  lifecycle a settle lands on but `restoring`, `suspended` and `stopped`):
  its graph origins, its transitional lifecycle and its target. Where G13
  opened one from `creating`, `starting`, `checkpointing` or the other's
  transitional lifecycle and let the node answer, G14 answers busy, and on
  `suspending` or `stopping`, `412`.
- A start or a restore of a `failed` or `quarantined` row answers `412`
  at entry. Main goes on to the substrate, where Kubernetes can't place a
  pod for those lifecycles (`sandbox_allows_fenced_node_placement`); the
  way back is a stop or a delete.
- A Native action on a lifecycle admission finds `Invalid` fails for good
  with `failed_precondition` from the row the operation read, before the
  controller (`an_action_from_a_lifecycle_it_doesnt_run_from_fails_its_precondition`).
  Any lifecycle action's `412`, refused there or by a guarded open that
  lost a race, records the progress message `sandbox lifecycle precondition
  failed`; main recorded `sandbox create precondition failed` for every
  operation's `412`. A Native pause of a row with no resident VM still
  answers `409` `sandbox_not_running`, as on main.
- The busy `409`'s message reads `sandbox X has a K operation open`.

### Deliberate deviations

- An entry refuses only `Gone` and `Invalid` on the row it read. A busy row
  goes on to the gate, which joins a wake to an open wake or hands a
  captured suspend to a wake before it refuses, and to the paths main lets a
  converging row through (an E2B connect of a `starting` row answers `200`
  on main and here).
- The access table decides `404` and `412`. Where it says a wake is needed
  or the sandbox isn't running, each surface's own path answers as on main
  (a stopped sandbox's dormant start, the not-running refusal), since
  answering those from the table would change main's codes for them.
- A stop and a kill open unconditionally before their node call, as on
  G13: a teardown runs from any lifecycle on main, so a guarded list would
  only name every lifecycle.
- During a rolling deploy a row may carry an operation kind a newer
  release opened, which this one can't read. Every admission read (entry,
  access, a refused open and the gate's refusal reread) then reads it as
  none open and admits from the lifecycle and the hold alone, so a
  `deleting` row is still `404` and a `created` one still `412`
  (`an_unreadable_open_kind_keeps_the_lifecycle_refusals`,
  `an_unreadable_open_kind_reads_as_none_open`), and the guarded write
  still refuses the open, as before G14.
- A new command or process session on a legacy `created` row answers `409`
  `conflict`, not the gate's `412`: the stable `createCommand` contract is
  frozen and declares no `412`, and old replicas answer `409` during a
  rollout.
- The reconciler's `decide_expired` isn't routed through `admit`. It doesn't
  admit a request: it takes over an operation whose deadline passed and
  rolls it back to the origin the operation recorded, which may be a
  lifecycle the graph wouldn't open from now.

## Teardown and label GC

Pod names are recorded on the row and derived from the generation, so a
delete or replace tears down the pod by its recorded name. Pods of earlier
generations, which the row no longer names, are found by the
`space.pplx.net/sandbox-id` label and filtered by the
`space.pplx.net/execution-generation` label below the row's
`execution_generation`.

## Results

### G14

The raw output for every number here is in the same evidence tree as G12's
and G13's, each figure naming its file relative to that tree.

Gates on the build devbox at the final G14 tree, with the `kubernetes` and
`test-support` features (`gates-g14/full5/g14-full5.cmd`, output
`gates-g14/full5/g14l.mac.log` and the `gates-g14/full5/g14l-*.log` it
names):

| Gate | Result |
|---|---|
| `cargo fmt --check` | Clean (`g14l.mac.log`) |
| `cargo clippy --all-targets -D warnings` | 0 warnings (`g14l-clippy.log`) |
| `cargo arch` | 0 required findings (`g14l-arch.log`) |
| `cargo nextest run` | 11,954 run: 11,953 passed, 1 failed, 40 skipped (`g14l-nextest.log`) |
| Bazel build of the touched crates and servers | Clean (`g14l-bazel.log`) |
| Bazel test `//space_smoke:all` | 1 of 1 passed (`g14l-bazel-py.log`) |
| Migration version check | Clean (`migration-check.log`) |

The one failure is `ext4_rootfs_grows_without_a_block_device`, which needs
`mkfs.ext4`, which the build box doesn't have, as at G12 and G13. An
earlier full run of G14 (`gates-g14/full3/g14j-nextest.log`, and
`gates-g14/full2/g14h-nextest.log` before it) also failed sandbox-manager's
`wake_completion_record_is_visible_to_next_wake_lock_holder`. G14 doesn't
change sandbox-manager, which reaches the touched crates only through a
transitive dependency; the test passed 10 of 10 alone
(`gates-g14/full2/g14flk-1.log` to `g14flk-10.log`), its whole package
passed 3 of 3 runs (`gates-g14/flake/g14flp-1.log` to `g14flp-3.log`), it
passed in the two full runs after it (`gates-g14/full4/g14k-nextest.log`,
`gates-g14/full5/g14l-nextest.log`), and it failed before G14 too, at G12
(`gates-g12/g12cf3-nextest.log`).

Negative controls, each a one-line patch on the box tree, restored after
(`gates-g14/g14-nc.cmd` with output `gates-g14/g14nc.log`, and
`gates-g14/nc56/g14-nc5.cmd` with output `gates-g14/nc56/g14nc5.mac.log`):

| Control | Patch | Failed |
|---|---|---|
| NC1 | A guarded open's allowed set leaves out the operation's target | 6 of 1,976 (`g14nc-nc1.log`) |
| NC2 | `admit` never answers `Invalid` on a settled lifecycle | 6 of 1,976 (`g14nc-nc2.log`) |
| NC3 | `Invalid` answers `409` instead of `412` | 18 of 1,976 (`g14nc-nc3.log`) |
| NC4 | The access table treats a file access as a snapshot: in place on a paused sandbox, no wake | 1 of 1,976 (`g14nc-nc4.log`) |
| NC5 | An unreadable open kind makes the facts unreadable again | 2 of 1,939 (`nc56/g14nc5-nc5.log`) |
| NC6 | A lifecycle action's `412` goes back to the create progress message | 1 of 1,939 (`nc56/g14nc5-nc6.log`) |

Create and wake add no statement. On a dedicated perf devbox (since
deleted), the same harness as G13's (50k sandboxes, 25 s cells), G13
(`fcc3627646`) against the first G14 commit, interleaved, medians of the
runs (`perf-g14/table.md`, from the JSON under `perf-g14/c2n/` and
`perf-g14/c2o/` by `perf-g14/table.py`; run log `perf-g14/runner-g14.log`):

| Cell | Runs | G13 ok/s | G14 ok/s | G14 vs G13 | Statements/op, both |
|---|---:|---:|---:|---:|---:|
| create, 16 workers | 3 | 1,246 | 1,244 | -0.1% | 11.00 |
| create, 64 workers | 3 | 3,188 | 3,181 | -0.2% | 11.00 |
| disjoint, 16 workers | 5 | 1,612 | 1,607 | -0.3% | 12.19 |

The per-run throughput ranges overlap (disjoint: G13 1,608 to 1,618, G14
1,607 to 1,614), every verb's p50 in the disjoint cell moved by 0.04 ms or
less, and all 22 cells failed 0.00% of their operations, so G14 isn't
slower: the differences are within run-to-run noise. The later G14 commits
change only refusal paths, which the harness doesn't run, so it wasn't
repeated.

KinD on the build devbox at commit 3's code (`0e87bcfd7a`; script
`kind-g14/c2k-g14.sh`, output `kind-g14/kind-g14.mac.log` and the
`kind-g14/scen-*.log` it names), with the durable suspend switch off for
the first 12 scenarios and on for the last 2: all 14 passed, each `rc=0`.
They're 11 `golden_lifecycle_*` scenarios and
`concurrent_restore_converges_to_one_execution` with the switch off, then
`golden_lifecycle_wake_before_capture_is_busy` and
`golden_lifecycle_wake_mid_upload_resumes` with it on.
`golden_lifecycle_warm_claim_is_a_create` now expects the gate's `412` for
a start of a `created` row. The census after each phase printed no
`sandboxes` rows, and the teardown left no kind cluster
(`kind-g14/teardown.log`, and `TEARDOWN_RC=0` in the run log).

A status probe on the same stack, one sandbox through the public API
(`kind-g14/probe.txt`): a wake of a running sandbox, a second pause of a
paused one, a second wake and a second suspend each answered `202` and
their operations succeeded in the state they found, as on main. After the
delete succeeded, a read and a wake both answered `404` `not_found`.

Codex reviewed G14 against the G13 head in five rounds
(`gates-g14/codex/codex-g14a.log` to `codex-g14e.log`). Every finding was
fixed: access on a row with an operation kind this release can't read
(round 1, and the gate's refusal reread in round 2), a Native resume's
error code (round 1), the warm-claim smoke's expected code and the
`createCommand` contract (round 2), and the lifecycle `412`'s progress
message (round 3, and a raced guarded open in round 4). Round 5 found
nothing.

### G12e

The raw output for every number here is in the same evidence tree as G12's,
under `gates-g12e/`.

Gates on the build devbox at the switch's tree, with the `kubernetes` and
`test-support` features (`gates-g12e/g12ef-full.cmd`, output
`gates-g12e/g12ef-full.log` and the `gates-g12e/g12ef-*.log` it names):

| Gate | Result |
|---|---|
| `cargo fmt --check` | Clean (`g12ef-full.log`) |
| `cargo clippy --all-targets -D warnings` | 0 warnings; the same 4 manifest notes as G12 (`g12ef-clippy.log`) |
| `cargo arch` | 0 required findings (`g12ef-arch.log`) |
| `cargo nextest run` | 11,940 run: 11,939 passed, 1 failed, 40 skipped; the failure is the `mkfs.ext4` one (`g12ef-nextest.log`) |
| Bazel build of the touched crates and servers | Clean (`g12ef-bazel.log`) |
| Bazel test `//space_smoke:all` | 1 of 1 passed (`g12ef-bazel-py.log`) |
| Migration version check | Clean (`g12e-migcheck.log`) |

The malformed-value fix (below) reran the control plane's gates
(`gates-g12e/g12e-f2.cmd`, output `g12e-f2.log`): fmt clean, clippy clean
(`g12ef2-clippy.log`), and 1,583 of 1,583 tests passed (`g12ef2-nextest.log`).

Negative controls, each patching the box's copy of the tree and restoring it
after:

| Control | Result |
|---|---|
| The accessor always answers on (`g12e-r.cmd`) | 6 of 10 switch tests fail (`g12er-control1-nextest.log`) |
| The shield arms on any `suspending` row (`g12e-r.cmd`) | The shield test fails (`g12er-control2-nextest.log`) |
| A malformed value fails the configuration again (`g12e-f2.cmd`) | `the_switch_is_off_unless_set_true` fails (`g12ef2-control3-nextest.log`) |

Codex reviewed the switch against the G13 head (`codex-g12e.log`), since
G13 sits on `2ee23bc691` and its changes had their own rounds, then the
whole range from `2ee23bc691` after the fix (`codex-g12e2.log`). The first
round's one finding: a malformed value failed the gate's configuration,
which falls back to every default, so a typo in this switch also reset the
deadlines and the other switches. A malformed value now leaves the switch
off and keeps the rest. The second round found nothing.

KinD, one cluster, the switch's images (`gates-g12e/kind/runner-kind-g12e.log`,
from `kind/c2k-g12e.sh`, logs in `kind/final-g12e/`):

| Phase | Result |
|---|---|
| Switch off on the API and the cluster controller | `golden_lifecycle_suspend_completes_durable`, `golden_lifecycle_failed_upload_quarantines_pinned` and `golden_lifecycle_racing_operations_take_turns`: 3 of 3 passed |
| Mixed versions, switch off | `local.g12e_mixed_version_off` passed (`scen-mixed.log`) |
| Switch on | `golden_lifecycle_wake_before_capture_is_busy` and `golden_lifecycle_wake_mid_upload_resumes`: 2 of 2 passed |

The mixed-version scenario is a box-only driver (`kind/g12e_mixed/`), not
part of `space_smoke`. It runs one sandbox through the API at `f7a50f214e`,
from before G12, built with the same incremental builder
(`kind/final-g12e/old-build.log`) and swapped into the `space-api`
Deployment mid-scenario; the cluster controller stays on the switch's
image, off. The old binary doesn't contain the switch's name and the new
one does (`runner-kind-g12e.log`), and the old API rolled out against the
newer migrations. In `scen-mixed.log`: with the new API, a suspend recorded
its capture with its upload blocked, and a connect behind it got the pre-G12
`503` (`Suspend is still finalizing; retry connect`) and left the lease
where it was, the suspend open at the same epoch. With the API swapped to
the old image, uploads restored, the old API finished that suspend
(`suspended`, backed, the operation closed, no hold), woke the sandbox with
its payload, and ran a suspend and a wake of its own. Swapped back to the
new image, still off, a suspend and a wake over the rows the old one wrote
came back with the payload, and the census found no open, expired or held
row. No row had a superseded key at either swap (`runner-kind-g12e.log`).

### G13

The raw output for every number here is in the same evidence tree as G12's,
each figure naming its file relative to that tree.

Gates on the build devbox at the final G13 tree, with the `kubernetes` and
`test-support` features (`gates-g13/g13am-full.cmd`, output
`gates-g13/g13am-full.log` and the `gates-g13/g13am-*.log` it names):

| Gate | Result |
|---|---|
| `cargo fmt --check` | Clean (`g13am-full.log`) |
| `cargo clippy --all-targets -D warnings` | 0 warnings (`g13am-clippy.log`) |
| `cargo arch` | 0 required findings (`g13am-arch.log`) |
| `cargo nextest run` | 11,933 run: 11,931 passed, 2 failed, 40 skipped (`g13am-nextest.log`) |
| `deadline_clamps_retries`, rerun alone 5 times | 4 of 5 passed (`g13am-flaky-1.log` to `g13am-flaky-5.log`) |
| Bazel build of the touched crates and servers | Clean (`g13am-bazel.log`) |
| Bazel test `//space_smoke:all` | 1 of 1 passed (`g13am-bazel-py.log`) |
| Migration version check | Clean (`g13am-migcheck.log`) |

The 2 nextest failures: `ext4_rootfs_grows_without_a_block_device` needs
`mkfs.ext4`, which the build box doesn't have, as at G12.
`deadline_clamps_retries` is a shared gRPC crate test G13 doesn't change
(G13 only adds `is_transport_made` beside the code it tests); its 1 ms
deadline sometimes runs out before the first attempt, and it failed once
in 5 runs alone too. Two other tests failed once each under an earlier full
run and pass alone: `connect_route_recovers_interrupted_source_pin_after_flag_rollback`
(20 of 20 alone, `g13-control20.log`, with the full run in
`g13ak-full.log`) and `idle_suspend_waits_out_a_slow_source_inspection`
(failed in `g13ai-full.log`, passed in the two full runs after it,
`g13al-nextest.log` and `g13am-nextest.log`).

Codex reviewed G13 round after round, against the G12 head from
`gates-g13/codex-g13g.log` on, through `gates-g13/codex-g13x.log`, the
last. Every finding was fixed but these, declined because none can close an
operation over a VM change that may still be running, and before G13
nothing fenced the node call at all:

- A connect whose budget runs out before its resume went out leaves the
  operation open (`codex-g13j.log`). Telling that apart needs the node call
  moved to a detached task, which loses the task-locals the lease uses.
- A failure the node answered after the VM changed closes the operation
  and leaves the row where it was, as a failed pause or resume did before
  G13 (`codex-g13l.log`).
- The node API's restart handoff exhausting its budget after attempts that
  provably never went out returns a bare `Unavailable` or a
  `DeadlineExceeded`, which leaves the operation open (`codex-g13s.log`,
  `codex-g13w.log`, `codex-g13x.log`).
- A bearer token the control plane couldn't attach before sending returns
  a bare `Unavailable`, which leaves the operation open (`codex-g13x.log`).

### G12

The raw output for every number here is in an evidence tree kept outside
the fork; each figure names its file, relative to that tree.

Gates on the build devbox at the G12c tree, 39 workspace packages with the
`kubernetes` and `test-support` features (`gates-g12/g12c-full3.cmd`, output
`gates-g12/g12c-full3.log` and the `gates-g12/g12cf3-*.log` it names):

| Gate | Result |
|---|---|
| `cargo fmt --check` | Clean (`g12c-full3.log`) |
| `cargo clippy --all-targets -D warnings` | 0 warnings; cargo's manifest check reports 4 unused dependencies in the control plane's `Cargo.toml`, which G12 doesn't touch (`g12cf3-clippy.log`) |
| `cargo arch` | 0 required findings (`g12cf3-arch.log`) |
| `cargo nextest run` | 11,595 run: 11,591 passed, 4 failed, 40 skipped (`g12cf3-nextest.log`) |
| The 3 failures that aren't the `mkfs.ext4` one, rerun alone 3 times | 3 of 3 passed each time (`g12cf3-flaky-1.log` to `g12cf3-flaky-3.log`) |
| Bazel build of the touched crates and the sandbox manager server | Clean (`g12cf3-bazel.log`, `g12cpy-bazel-sbxmgr.log`) |
| Bazel test `//space_smoke:all` | 1 of 1 passed, `inventory_test` (`g12cpy4-bazel-py.log`) |
| Migration version check | Clean (`g12c-migcheck2.log`) |
| Python (`space_smoke` unit tests the KinD runner selects) | 116 passed (`g12cpy4-pytest.log`) |

The 4 nextest failures: `ext4_rootfs_grows_without_a_block_device` needs
`mkfs.ext4`, which the build box doesn't have (`NotFound`), and fails the same
way at G12a and G12b (`g12af2-nextest.log`, `g12bf2-nextest.log`). The other
three, `wake_completion_record_is_visible_to_next_wake_lock_holder`,
`terminal_delete_confirmation_retires_row_on_both_sides_of_early_get_floor` and
`settled_ip_resolution_refuses_pod_when_fenced_metadata_race_loses`, failed only
under the full parallel run.

The redelivery fix (a superseded suspend's key is refused, and a failed
quarantine write fails the suspend for good) reran the same gates on its
tree (`gates-g12/g12d-full.cmd`, output `gates-g12/g12d-full.log` and the
`gates-g12/g12d-*.log` it names):

| Gate | Result |
|---|---|
| `cargo fmt --check` | Clean (`g12d-full.log`) |
| `cargo clippy --all-targets -D warnings` | 0 warnings; the same 4 manifest notes (`g12d-clippy.log`) |
| `cargo arch` | 0 required findings (`g12d-arch.log`) |
| `cargo nextest run` | 11,598 run: 11,597 passed, 1 failed, 40 skipped; the failure is the `mkfs.ext4` one (`g12d-nextest.log`) |
| Bazel build of the touched crates | Clean (`g12d-bazel.log`) |
| Bazel test `//space_smoke:all` | 1 of 1 passed (`g12d-bazel-py.log`) |
| Migration version check | Clean (`g12d-migcheck.log`) |

KinD on the fix's images, with migration `20261226000307` applied, ran the
four new scenarios and `golden_lifecycle_racing_operations_take_turns`: 5 of
5 passed (`kind-g12/runner-kind-g12d.log`, logs in `kind-g12/final-g12d/`).

KinD, same setup as below. The full pass ran on the G12c code
(`kind-g12/runner-kind-g12c2.log`); the later runs changed only the
`space_smoke` scenarios, not the images' code:

| Scenario | Full pass (`runner-kind-g12c2.log`) | Later runs |
|---|---|---|
| `golden_lifecycle_suspend_completes_durable` (new) | PASS | PASS in `final-g12c3`, `final-g12c4` and `final-g12c5` |
| `golden_lifecycle_failed_upload_quarantines_pinned` (new) | PASS | Cleanup failed in `final-g12c3` and twice in `final-g12c4` (scenario fixes below); PASS 2 of 2 in `final-g12c5` |
| `golden_lifecycle_wake_before_capture_is_busy` (new) | PASS | PASS in `final-g12c3` |
| `golden_lifecycle_wake_mid_upload_resumes` (new) | FAIL, scenario baseline | PASS 3 of 3 in `final-g12c3`, PASS in `final-g12c4` and `final-g12c5` |
| `pending_backup_census_reports_blocked_upload` | PASS | PASS in `final-g12c3` |
| `golden_lifecycle_racing_operations_take_turns` | PASS | PASS in `final-g12c3` |
| `golden_lifecycle_interrupted_restore_retries_are_bounded` | PASS | |
| `golden_lifecycle_generation_is_epoch` | PASS | |
| `golden_lifecycle_held_operation_is_repaired` | PASS | |
| `golden_lifecycle_reconnect_after_suspend_rollback` | PASS | |
| `golden_lifecycle_concurrent_restore_converges` | PASS | |
| `golden_lifecycle_interrupted_cross_node_restore` | PASS | |
| `concurrent_restore_converges_to_one_execution` | PASS | |
| `golden_lifecycle_killed_create_is_discarded` | PASS | |
| `golden_lifecycle_warm_claim_is_a_create` | PASS | |

The later runs' directories are under `kind-g12/`, each with a `NOTES.md`.
The mid-upload failure in the full pass was the scenario's: it compared the
row against the restore's own epoch, and the node's activation receipt,
ingested after the restore closed, bumps the epoch (`kind-g12/dbg-wmu/NOTES.md`
has the timestamps). The failed-upload scenario's two cleanup failures
(`final-g12c3/NOTES.md`, `final-g12c4/NOTES.md`) were the scenario's too: once a held
suspend's operation was requeued by the scenario's own control-plane rollout
and its redelivery took the unheld row over again, and then a delete the
control plane refuses while a suspend upload is in flight. Both are
described above under Tests. In `final-g12c5` the held row read after its
copy's upload landed was still held and `suspending`, its copy backed
(`final-g12c5/NOTES.md`).

Create and wake performance against `main`, on a dedicated perf devbox, 50k
sandboxes, 25 s cells, ABAB-interleaved, medians of the runs (create at 64
workers ran 6 times, the rest 3), at the G12b tree
(`perf-g12/create-wake-abab/table.txt`, from the JSON under `main/` and
`c2j/` by `table.py`):

| Cell | main ok/s | G12 ok/s | delta | main p99 ms | G12 p99 ms | main statements/op | G12 statements/op |
|---|---:|---:|---:|---:|---:|---:|---:|
| create, 16 workers | 1,227 | 1,227 | +0.0% | 15.41 | 15.51 | 11.00 | 11.00 |
| create, 64 workers | 3,102 | 3,167 | +2.1% | 26.56 | 24.89 | 11.00 | 11.00 |
| disjoint, 16 workers (every verb) | 1,645 | 1,641 | -0.2% | | | 12.96 | 11.72 |

Transactions per create are 7.01 on both. Wake in the disjoint cell, p50
then p99: start 10.03 and 11.39 ms on `main` against 10.01 and 11.53;
restore 15.26 and 17.38 against 15.01 and 16.86; resume 2.94 and 3.33
against 2.96 and 3.29. The harness's suspend completes in the store with no
node, so it doesn't include the upload and register G12 adds to a real
suspend, and G12c's changes are on the suspend failure path and on the node,
which the harness doesn't drive, so the run wasn't repeated for them
(`perf-g12/README.md`).

### G11

Gates on the build devbox at the G11 commit, 37 workspace packages with the
`kubernetes` and `test-support` features (fmt and clippy also cover the
`sbx-mgr` store):

| Gate | Result |
|---|---|
| `cargo fmt --check` | Clean |
| `cargo clippy --all-targets -D warnings` | 0 warnings (cargo's manifest check reports 4 unused dependencies in the control plane's `Cargo.toml`, which G11 doesn't touch) |
| `cargo arch` | 0 required findings |
| `cargo nextest run` | 9,884 passed, 3 skipped |
| Bazel build of the touched crates (golden lifecycle, sandbox store, control plane, API, cluster controller, the Kubernetes and Direct substrates, `space_smoke`) | Clean |
| Bazel test `//space_smoke:all` | 1 of 1 passed (`inventory_test`) |
| Migration version check | Clean |
| Python (`space_smoke` unit tests the KinD runner selects, now with `test_golden_lifecycle.py`) | 113 passed |

KinD, same setup as below:

| Scenario | Result |
|---|---|
| `golden_lifecycle_racing_operations_take_turns` | PASS |
| `golden_lifecycle_interrupted_restore_retries_are_bounded` | PASS |
| `golden_lifecycle_generation_is_epoch` | PASS |
| `golden_lifecycle_held_operation_is_repaired` | PASS |
| `golden_lifecycle_reconnect_after_suspend_rollback` | PASS |
| `golden_lifecycle_concurrent_restore_converges` | PASS |
| `golden_lifecycle_interrupted_cross_node_restore` | PASS |
| `concurrent_restore_converges_to_one_execution` | PASS |
| `golden_lifecycle_killed_create_is_discarded` | PASS |
| `golden_lifecycle_warm_claim_is_a_create` (new in G11) | PASS |

The warm-claim scenario's first run was inconclusive: the runner didn't set
the durable receipt directory its warm-pool setup needs
(`SPACE_SMOKE_KIND_COLD_RECEIPTS`). It passed on a second stack with that set,
run with the killed-create scenario, which passed again. In that run the claim
closed its lease `completed` with no operation left open, the row it left
`created` got a `409` on wake with no `Retry-After`, and with the cleanup
switch on the reconciler took it over as a `create`, moved it to `deleting`
and removed it; the lease census ended with no row open, held or expired.

Create and wake performance against `main`, on a dedicated perf devbox, 50k
sandboxes, 25 s cells, ABAB-interleaved, medians of the runs (create at 64
workers ran 6 times, the rest 3):

| Cell | main ok/s | G11 ok/s | delta | main p99 ms | G11 p99 ms | main statements/op | G11 statements/op |
|---|---:|---:|---:|---:|---:|---:|---:|
| create, 16 workers | 1,189 | 1,196 | +0.6% | 15.68 | 15.60 | 11.00 | 11.00 |
| create, 64 workers | 2,473 | 2,482 | +0.4% | 32.13 | 31.77 | 11.00 | 11.00 |
| disjoint, 16 workers (every verb) | 1,572 | 1,557 | -1.0% | | | 12.99 | 11.74 |

Transactions per create are 7.01 on both at 16 workers (7.02 and 7.01 at
64). Wake in the disjoint cell, p50 then p99: start 10.16 and 11.96 ms on
`main` against 10.25 and 12.78; restore 16.16 and 18.31 against 15.32 and
18.22; resume 3.00 and 3.37 against 3.00 and 3.38. The first three create
runs at 64 workers gave a p99 of 31.30 ms on `main` against 31.75; three
more runs were added to see whether that held, and over six it doesn't. The
harness drives the store's cold create; the pooled claim isn't in it, and
its cost is unchanged by construction (it opens `create` in the statement
that opened `resume`). Absolute numbers differ from G10's because the box
differs. The raw per-run reports, the run scripts and the table script are
kept outside the fork.

### H3

Gates on the build devbox at the H3 commit (the sweeper's write token is
the epoch), with the same package set as the earlier passes: 29 workspace packages, with the
`kubernetes` and `test-support` features:

| Gate | Result |
|---|---|
| `cargo fmt --check` | Clean |
| `cargo clippy --all-targets -D warnings` | 0 warnings |
| `cargo arch` | 0 required findings |
| `cargo nextest run` | 9,153 passed, 3 skipped (H2 had 9,154; H3 deleted the stamp fixture's test) |
| Bazel build of the sandbox store's `lib` and `unit_test` targets | Clean |
| Migration version check | Clean |
| Python (`space_smoke` unit tests the KinD runner selects: concurrent restore, cross-node restore, drain v2 faults, ECW retry and cleanup) | 98 passed |

KinD (`local.*` on the ECW surface, two API replicas, the golden lifecycle
on with its defaults, the manual scenarios with a shortened deadline and
reconcile interval), at the H3 code:

| Scenario | Result |
|---|---|
| `golden_lifecycle_interrupted_restore_retries_are_bounded` | PASS |
| `golden_lifecycle_generation_is_epoch` | PASS |
| `golden_lifecycle_held_operation_is_repaired` | PASS |
| `golden_lifecycle_reconnect_after_suspend_rollback` | PASS |
| `golden_lifecycle_concurrent_restore_converges` | PASS |
| `golden_lifecycle_interrupted_cross_node_restore` | PASS |
| `concurrent_restore_converges_to_one_execution` | PASS |
| `golden_lifecycle_killed_create_is_discarded` (new in H2) | PASS |

Up to H2 the sandbox store's `BUILD.bazel` didn't list six of its sources
(`lifecycle_lease/first_write.rs`, `lifecycle_lease/refusal.rs` and
`test_support/lifecycle_operation.rs` in the library, and three test files
in `unit_test`), so a Bazel build of the H1 and H2 commits failed. The KinD
runner above builds its images with cargo, which doesn't read that file.
H3 adds them, and every other crate this branch added sources to lists
them.

The killed-create scenario's run at H2: the first attempt's API container was
killed (SIGKILL on its main process, then a forced pod delete) while its
create was open at epoch `9437184` (incarnation 9), with the create's pod
running. The client saw the connection drop. Past the create's deadline the
reconciler took the create over and discarded it: the row was deleted, the
pod (matched by UID) went away, and the lease census showed nothing open,
held or expired. The raw attempt's cleanup was disarmed once its run markers
listed no sandbox, since the discard left nothing to delete. After the run,
the row census showed no row with an execution generation above its epoch,
no open operation and no hold, and teardown was clean.

Create performance at H2: the incarnation epoch rides on the INSERT, and
the finalize's close rides on the write it already made, so a create runs
the same 11 statements as on `main`. H2's own A/B table is dropped here:
its raw per-run output wasn't kept. The G10 section has sourced create
numbers against `main` (H3 and G10 don't change the create path).

Review: `codex review` of the uncommitted H2 work, three rounds. Round 1
and 2 findings are fixed in this commit. Round 3 raised four:

- A failed restore-shaped create left its operation open for the
  reconciler, which its restore gate closes instead. Fixed: only a plain
  create leaves a kept execution open.
- The create's deadline timer could cancel a request after its finalize or
  discard had closed the operation. Fixed: the timer drops only a create
  whose operation is still open.
- A same-ID retry reuses the predecessor's pod name. Not changed, since
  `main` has the same reuse and the same conflict recovery covers it (see
  Behavior changes from H).
- The hard cut. Documented under Limitations.

### Earlier runs

At `82730adb39` the two concurrent-restore scenarios failed in their happy
phase: 18 callers got `200` and 2 got `409 lease contended, retry`, though
one execution and one pod converged. A trigger on the KinD database that
logged every epoch change showed why. The node's activation receipt for the
restored pod (`ingest.rs`, an idle write) bumps the epoch tens of
milliseconds after the restore closes. C1's closed-winner check wanted no
bump since the winner's open, so a refused wake that read the row after the
receipt got `409`. `7d483e78fd` makes the check credit the last keyed open
(see "What pass 2 folded"). The takeover commit after it also clears
`op_key_epoch`, so a reconciler's close isn't credited to the open it took
over. That commit touches only the reconciler's takeover, which
`golden_lifecycle_held_operation_is_repaired` drives, and it ran at
`7d483e78fd`.

The teardown phase of `concurrent_restore_converges_to_one_execution`
deletes while a capped restore's operation is open. Delete refuses that with
`409 ... has a restore operation open at epoch N`, which is C1's delete
contract (the same message comes from C1's `golden_lifecycle.rs`), and the
smoke's `kill` maps it to `EcwSandboxBusy`, an infra error. The delete
contract (slice D: `409` with `Retry-After` while an operation is open, and
every operation not-found once the delete is accepted) addresses it.

Row census after the run: no row has an execution generation above its
epoch, none has an operation open or a hold, and `sandboxes` took 1,016
updates, 299 of them HOT.

Review: `codex review` against the base, then against `1c62095a02` for
pass 2's last commits. The earlier P1s are fixed (a held pause or resume
is refused before its node call) or documented under Limitations
(reconciler on by default, C1's lease-column drop, the missing relation
between `20261224014309` and `20261224014312`, the down migration's lost
residue nodes). Pass 2's review raised two: a takeover left `op_key_epoch`
in place (fixed), and C1's settle doesn't clear it in a mixed fleet
(documented under Limitations).

## Limitations

- Lifecycle fencing shares the row with every other sandbox-row writer (see
  the tradeoff above).
- Execution history is gone. Debug reads, the timeline's pod events and the
  admin prune script see only the current execution.
- The admin prune script reads this branch's schema, and main's script
  reads main's: an operator runs the script from the release that's
  deployed.
- G7 deletes migration `20261224014312` and rewrites `20261226000300` and
  `20261226000303` in place. None of them is in the base, so only a
  database migrated from an earlier revision of this branch sees the
  checksum mismatch; every KinD run starts from a fresh cluster. A branch
  that had shipped them would retire the view in a new migration instead.
- The G6 migration (`20261226000303`) isn't staged either: it drops
  `sandbox_direct_route_identities`, `sandbox_direct_route_provenance` and
  `sandbox_lifecycle_generation_floor` in the transaction that copies the
  identities onto `sandbox_execution`, so a binary from before it fails its
  Direct route writes once it runs. The copy and the epoch lift run in that
  transaction too, holding `SHARE ROW EXCLUSIVE` on `sandboxes` and
  `sandbox_execution`, so a large table blocks lifecycle writes for the
  copy. A real rollout would keep the
  tables in sync, backfill in batches and drop them in a later contract
  migration. Its down migration recreates the identities from the active
  Direct executions and the provenance from each Direct sandbox's epoch.
- A Direct sandbox whose node retains a route generation above the
  sandbox's epoch, which only a sandbox with no provenance row before the G6
  migration can have, gets its activations refused by the node until the
  epoch passes it. Every attempt bumps the epoch by one, so that takes as
  many attempts as the gap. The control plane no longer reads a node's retained
  history before reserving (see [Unified placement (G6)](#unified-placement-g6)).
- `execution_node_id` is Direct-only (see the node-ID seam below).
- The migrations aren't a rolling-upgrade contract. C1's `20261224014308`
  drops the restore lease columns main's binaries still name, and between
  `20261224014309` drops `sandbox_k8s_executions`, which main's binaries
  read and write, and nothing recreates it. A real rollout would ship the
  drops as a later contract migration, once no binary names the table.
- The split isn't staged either. `20261226000300` drops the execution
  columns from `sandboxes` in the transaction that copies them to the child,
  holding `SHARE ROW EXCLUSIVE` on `sandboxes` for the copy, so a replica on
  the previous revision can't read or write executions once it runs, and a
  large table blocks writers for the copy. A real rollout would add the
  child, keep both in sync, backfill in batches and drop the columns in a
  later contract migration.
- The fold's down migration recreates only the current execution, so a
  rolled-back binary loses the residue nodes of earlier executions
  (`stopped_residue_k8s_node_names`) that keep a stopped re-placement off
  them.
- The closed-winner answer relies on every writer that records an outcome
  without a keyed open clearing `op_key_epoch` (the one-statement settle,
  a takeover, the memory drop's seal). C1's binaries don't, so in a mixed
  C1/C2 fleet a C1 replica's resume after a failed keyed wake would be
  credited to that wake. It answers `started` for a row that is `started`,
  but by the wrong operation. Another case for not treating these
  migrations as a rolling upgrade.
- The reconciler starts on every API replica with no switch, as in C1, and
  quarantines an expired operation whose facts settle neither origin nor
  target.
- Since G4 an expired memory-drop seal is closed only by the reconciler; a
  retry no longer replaces it. The seal drops the gone node's last report of
  the row first, so the reconciler reads the row as resting at `suspended`
  and closes the seal there. A seal a replica from before G4 opened didn't
  drop that report, so if its drop dies, the reconciler reads the report as
  stale and quarantines the row after the lag window. Before G4 the same
  quarantine happened whenever the reconciler reached such a seal before a
  retry did. An operator lifts the hold.
- The retry bound is off by default (see above). With it on, the fused
  opens of a start or restore fall back to a standalone open, so turning it
  on costs a statement on those paths until the fused statements bind it.
- The transient lifecycle sweeper's `creating` arm stays. Under H the idle
  fence refuses it on any row whose create is open, so it only reaches a
  `creating` row with no create open: one from before the migration, or a
  quarantined create whose hold an operator lifted. A fresh KinD database
  never has the first; the second is why the arm stays (see
  [The sweeper's write token (H3)](#the-sweepers-write-token-h3)).
- A reconciler takeover of a Direct create that died before the substrate
  recorded a node can't find a node to tear down, so it quarantines the row
  instead of deleting it. An operator lifts the hold.
- Create as an operation is a hard cut, like the rest of this branch. A
  binary from before H doesn't read `op_kind = 'create'` as an operation it
  knows, and its idle writers refuse a row with any operation open, so
  rolling back while a create is open strands that row until an operator
  clears the operation. A real rollout would ship the reader, and the
  reconciler's discard behind a default-off switch, a release before the
  writer.
