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

`SPACE_GOLDEN_LIFECYCLE` on the API, default `off`:

- `off`: no lease is read or written and the reconciler doesn't start. The
  API behaves exactly as it does without the prototype.
- `shadow`: every lifecycle operation opens and closes a lease and the
  reconciler runs, but a refused lease only logs a warning and the
  operation runs anyway.
- `enforce`: a refused lease fails the request with `409 Conflict` before
  the operation starts; a lease store error fails it with `503`.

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

On the KinD stack, set `SPACE_GOLDEN_LIFECYCLE=enforce` (and a short
`SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS` to watch the reconciler) on the API
deployment and grep its logs for `golden lifecycle:`.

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

Stage 2 (the KinD stack) is recorded below once it runs.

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
