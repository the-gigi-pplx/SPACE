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
document has none); a scratch database with only the `sandbox_documents`
migration applied is enough:

```sh
DATABASE_URL=postgres://... cargo run -p pplx-space-sandbox-aggregate-store --example race -- 16
```

Shadow mode on a cluster: set `SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED=true`
on the cluster controller (and optionally
`SPACE_SANDBOX_AGGREGATE_SHADOW_TICK_SECS`), then watch for
`sandbox aggregate shadow tick` log lines and read `sandbox_documents`.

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

Pending.
