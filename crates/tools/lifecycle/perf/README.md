# lifecycle-perf

A database-level load harness for the sandbox lifecycle store paths. It drives
the real `pplx-space-sandbox-store` functions for create, stop, start, pause,
resume, suspend, restore and delete against a Postgres it seeds itself, and
reports throughput, per-transition latency, conflicts, statements, rows, WAL,
transactions, table sizes, dead tuples, autovacuum activity and bloat.

It's built three ways from one source:

- `main`: this tree, as is.
- `c1`: the golden-lifecycle prototype's tree (`C1_TREE` at `C1_COMMIT`)
  with this crate grafted in and the `c1` feature on. Every operation goes
  through the prototype's lease gate (`golden_lifecycle.rs`, copied from the
  control plane with counters added), and the reconciler ticks in the
  background in shadow and enforce.
- `c2`: the sandbox-aggregate prototype's tree (`C2_TREE` at `C2_COMMIT`)
  with the `c2` feature on. Suspend and restore use the enforced store paths
  under `SPACE_SANDBOX_AGGREGATE_ENFORCE`, and the shadow follower ticks in the
  background under `SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED`.

The prototypes' own flags pick the mode at run time, so one binary per tree
covers off, shadow and enforce.

## What a step does

Each worker repeatedly picks a sandbox (its own partition, a small hot set, or
any sandbox), reads it with `sandbox_store::get`, and runs the next legal
operation for its lifecycle through the store calls the control plane and the
Kubernetes substrate make for that operation, in the same order and
transactions, with the node and pod steps (which never touch Postgres) left
out. A lost compare-and-set or claim counts as
`lost`, a lease or document refusal as `conflict`. A janitor deletes rows a
lost race left in a transient lifecycle, so the slot gets recreated.

## Running it

Everything runs on a Linux build host, never on a laptop:

1. `scripts/build-all.sh` (on the workstation) exports the prototype trees,
   grafts this crate in (`scripts/prepare-trees.py`), syncs them to the build
   host and builds the three binaries.
2. `scripts/pg.sh up` starts a dedicated Postgres 16 container with
   `pg_stat_statements` and `pgstattuple`.
3. `scripts/matrix.sh templates 50k` seeds a template database per tree (and a
   primed copy for the prototypes: one closed lease per sandbox for C1, one
   document per sandbox for C2).
4. `scripts/matrix.sh grid 50k 3 "1 16 64 256" "disjoint hot" "main c1-off ..."`
   runs every cell on a fresh copy of its template, rotating the variant
   order each rep. `profile`, `scan` and `cell ... --bloat` cover the
   per-operation profile, the background scan timings and sustained runs.
   `scripts/run-all.sh` runs the whole sequence.
5. `scripts/aggregate.py RESULTS_DIR` takes the median over reps per cell and
   gives a verdict against main with a 5% kill line on throughput and on each
   operation's p99.
6. `scripts/pg.sh down` removes the container and its volume.

## Fix prototypes

`matrix.sh` variants take `+fix` suffixes, measured beside the unmodified
prototypes:

- `+async` (C1): the lease open and close commit with
  `synchronous_commit = off`.
- `+poll` (C1): a wake that joined an open one polls it every 10ms to 50ms
  instead of 50ms to 250ms.
- `+peek` (C1): the lease acquire reads the lease without a lock first and
  reports an open or held lease without its upsert, which locks the row even
  when the update is refused.
- `+plf` (C1): `sandbox_lifecycle_fence_holds` in PL/pgSQL, returning before
  any query for a NULL epoch (`scripts/fixes/c1_plpgsql_fence.sql`).
- `+idx` (C1): an index on `sandboxes (lifecycle_changed_at DESC, id)` for
  the census order.
- `+inc` (C2): a feed-driven follower tick that mirrors only the sandboxes
  the change feed names and walks a bounded slice of the full scan per tick
  (`scripts/fixes/c2_incremental_follower.rs`).
- `+lean` (C2): an enforced step marks its transaction and reads the row
  and its document in one statement, and re-reads the row and
  compare-and-sets the document in one, writing the catch-up and the command
  as one write (`scripts/fixes/c2_lean_enforce.rs`).
