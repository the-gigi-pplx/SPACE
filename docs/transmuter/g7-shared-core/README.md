# G7 shared core

ECW (the E2B compatibility wrapper) and the native API run lifecycle verbs
on one core. ECW `pause`, the wake behind ECW `connect`, and ECW `DELETE`
record the same public lifecycle operation a native caller's would, run it
in this process through the public operation engine, and wait for its
outcome inline before they answer on the E2B wire ("submit, then wait
inline"). That's how ECW delete and fork already worked; this branch moves
pause and connect-wake onto it and gives ECW its own product identity.

It's stacked on `transmuter/c2-on-c1` at `fcc3627646` (G12e) and keeps G13's
and G12e's semantics on the shared path.

## Design

- `SuspendSandbox` is inline-capable. The engine's inline runner claims it
  like `DeleteSandbox` and `WakeSandbox`, so a pause runs in the request's
  process when admission grants a permit, and is waited on from the row
  otherwise.
- `ApiProduct::Ecw` is a product, and `FromStr` parses `ecw`. Readers ship
  tolerant first: this release reads `ecw` rows, and writes them only under
  the switches below. ECW is no longer told apart by a null actor; an
  actorless operation joins only its own product's, and ECW rows carry the
  caller's `client_id` in the payload.
- The shared executor sets the activation and stop stamps once, for every
  product, with the right `ActivationClient` (the caller's `X-Client-ID` for
  ECW) and metric identity (`metric_client_id`, `metric_client_class`). The
  ECW routes stopped stamping on their own.
- Each moved verb has its own default-off deploy-time switch, read once at
  startup behind one accessor, `EcwSharedCore::enabled(EcwVerb)` in
  `routes/e2b/lifecycle/shared_core.rs`:
  - `SPACE_ECW_SHARED_CORE_PAUSE`
  - `SPACE_ECW_SHARED_CORE_CONNECT`
  - `SPACE_ECW_SHARED_CORE_DELETE`

  Off, the verb runs in the request as before. There's no Eppo and no
  flagd; a ConfigMap flag store can replace the env behind the accessor
  without touching the routes.
- `suspend_fence.rs` is gone. The connect fence it implemented (wait for a
  `started` row's suspend upload to prove or release a VM paused in place)
  is now the controller's `settle_connect_suspend` and
  `upload_priority::in_place_proof`, which native resume uses too. No
  ECW-only special case replaces it.
- G12e's `SPACE_DURABLE_SUSPEND_SUPERSEDE_ENABLED` is honored on the shared
  connect-wake path (`connect.rs::suspend_upload_wait`). On, a connect
  supersedes a pending suspend upload as G12e does. Off, the connect waits
  on the upload up to `SUSPEND_FINALIZE_BUDGET` (30 s) and keeps the busy
  503, which is the pre-G12 behavior.
- Refused operations are typed. A controller refusal before dispatch (busy,
  or a 429 that is a cluster admission rejection, live cap refusal or
  refused-before-start) records `refused_before_dispatch`. Only such a
  refusal, with no earlier attempt that may have dispatched, lets the
  waiting owner cancel the operation rather than wait to its budget.
- A connect lands after every ECW pause recorded before it. It holds,
  within its budget, while an ECW suspend on the sandbox is queued or runs
  without having opened its own lease on the row; the lease records the
  operation's ID as its key, which is how an open suspend is matched to its
  operation. Each poll reads the queue, then the row, and a row torn down
  meanwhile is answered as it is. A wait past the budget answers 503, and a
  retry waits again.
- A rolled-back suspend can leave a `started` row whose VM is paused in
  place. The upload the connect or the wake retry saw for that execution is
  carried (pinned) into the settle, since the rollback hides it from a
  fresh lookup, and only the node's proof resumes the VM in place. A ready
  backup no node can speak for releases a podless row as it reads after the
  commit; a pod-backed row stays behind the retryable fence, as the old
  connect fence kept it.
- A settle that ends on a row being deleted answers not found.
- ECW operations stay on the ECW surface: native owner-scoped reads
  (`in_owner_scope`) exclude `api_product = 'ecw'` operations.

## Wire answers

The E2B wire shapes are unchanged. Where the shared path can now tell more
than the old in-request path, it answers as follows:

| Case | Answer |
|---|---|
| A wake past the request's budget | 502 |
| An operation expired past its age deadline | 503 |
| A connect overtaken by a newer restore | 503 |
| A suspend still finalizing (supersede off) | 503, busy, as before |
| An operation that outlasts the wait | it keeps running; a retry joins it (`Retry-After: 1`) |

Additive JSON fields on operation payloads and errors: causes
`rate_limited`, `node_rpc_timeout`, `convergence_timeout`, `lock_contended`,
`lifecycle_busy`, `unavailable` and `internal`, plus `message`,
`retry_after_secs`, `client_id`, `metric_client_id`, `metric_client_class`
and `refused_before_dispatch`.

## Mixed versions and rollback

- Readers ship tolerant first. This release, with every switch off, reads
  `ecw` rows and the new payload fields, and writes none.
- A switch goes on only once every API and dispatcher process runs this
  release.
- This release with its switches off is the rollback floor. A release older
  than it rejects `ecw` rows, so rolling back past it means: switches off,
  drain queued and running `ecw` operations to zero, then delete the
  retained `ecw` rows.
- The mixed-version check runs an old-image API (base `e499e261de`) against
  rows the new release wrote with switches on, then with switches off. See
  [Evidence](#evidence).

## Evidence

Evidence is kept outside this repository, grouped as follows:

- `gates/`: quick gates (fmt, clippy, nextest on the control plane) for each
  fix, and the full gate (fmt, clippy, the arch check, workspace nextest and
  Bazel).
- `codex/`: Codex review rounds against the base, each finding fixed or
  answered.
- `perf/perf-run-12281757/`: the ECW A/B.
- `kind/devbox/`: KinD runs of the SDK suite (`test-ecw-sandbox.py`), the
  reconnect-restore smoke (`smoke-ecw-reconnect-restore.py`) and its loop,
  with the supersede switch on and off; k6 profile 06; and the mixed-version
  check.

The ECW scenarios `ecw_pause_connect`, `ecw_pause_connect_race` and
`ecw_pause_timeout_requires_connect`, the E2B SDK-facing tests and the wire
snapshots are unchanged.

### Perf A/B

A is the base `e499e261de`, B is this branch; six interleaved ABAB pairs on
one KinD devbox, every switch on in B. Green means within
max(x1.10, +50 ms) of A.

| Verb | n A/B | p50 A → B (ms) | p95 A → B (ms) | p99 A → B (ms) | Errors A → B | 429 / >60 s (B) | Verdict |
|---|---|---|---|---|---|---|---|
| create | 300/300 | 1356 → 1402 | 1898 → 1816 | 2298 → 2387 | 0.0% → 0.0% | 0 / 0 | green |
| pause | 600/600 | 3637 → 3661 | 5920 → 6068 | 6619 → 6568 | 0.0% → 0.0% | 0 / 0 | green |
| connect-wake, same node | 300/300 | 1031 → 1031 | 2045 → 2036 | 2609 → 2553 | 0.0% → 0.0% | 0 / 0 | green |
| connect-wake, cross node | 300/300 | 1770 → 1905 | 2143 → 2190 | 2645 → 2675 | 0.0% → 0.0% | 0 / 0 | green |

KinD numbers are relative, never capacity evidence. The A/B ran before the
connect's pending-suspend hold landed; see [Residuals](#residuals).

### KinD runs at the final head

| Run | Supersede on | Supersede off |
|---|---|---|
| Reconnect-restore smokes | 3/3 | 3/3 |
| `test-ecw-sandbox.py`, switches on / off | pass / pass | pass / pass |
| Reconnect-restore loop, switches on | 3/3 | 3/3 |

### k6 profile 06

`06_workload_realistic_suspend` ran 50 minutes per surface at vu-scale
0.02, ECW then native, on the same devbox. Both runs passed every one of the
profile's own thresholds with 0% failed requests and no errors on any
operation (ECW: 3120 operations; `run_command` p95 48 ms; restore p95
about 1.0 s). The profile's ECW-versus-native parity table, a single round, has
native slower than ECW on create (p50 +161 ms), suspend (p50 +424 ms) and
restore (p50 +335 ms); ECW is the faster side there, so it is reported as
measured rather than as an ECW regression.

### Mixed versions

An old-image API (the base) served rows this release wrote with the
switches on, then with them off: it read all 9 injected operation rows of
every cause and state (and an `ecw` row) with 200s and logged no reader
errors, and the new controller logged none either. The SDK suite passed on
the old API over the new rows. The reconnect-restore smoke on the old API
answered one 503 ("sandbox runtime is not currently reachable") in its first
run and passed 3/3 on the rerun; both runs are kept.

## Size

Against `fcc3627646`: 60 files, +6209/−905. Production code is
+3586/−491; tests, docs and build files are +2623/−414. `suspend_fence.rs`
(−191) is deleted. The net growth is real: the shared path carries typed
refusals, joiner waits, the pending-suspend hold, the pinned-upload settle
and the supersede switch, which the in-request ECW path didn't model.

## Residuals

- A connect waits out joiner retries and lock contention rather than
  failing fast.
- The connect fence's wait applies to native resume too.
- Started-row repair and connects to a `suspending` row run the wake in the
  request, not as an operation.
- System wakes skip the connect settle.
- A suspend that lands after the connect read the row can queue the wake.
- The joined stamp is best-effort: `SKIP LOCKED` plus a teardown fence
  within 2 s.
- The full gate's workspace nextest has 8 failures, all node-side tests
  that need a host this devbox lacks (7 `cloud_hypervisor` socket tests and
  `ext4_rootfs_grows_without_a_block_device`); no G7 crate is among them.
- Requeues from older executors lack `refused_before_dispatch`, so they are
  never cancelled by the owner and are observed to the end. An ambiguous
  bare 429 waits to the budget.
- A wake joins an open wake of either kind.
- A gone resident is decided on the row's word.
- A joiner's failed reconnect isn't counted in the reconnect metric.
- The engine's inline "queued" answer is removed; a waiter reads the row.
- The controller re-settles started rows.
- The sweep rotation is per process.
- The waiter's poll backoff adds up to 250 ms; the finalizing wait probes
  and promotes every 3 s.
- ECW lifecycle operations show in native sandbox event streams. The stream
  is authorized by access to the sandbox, not by operation ownership, and
  actorless ECW deletes already showed there.
- Dedicated tests for the woken-connect repair and for overtaken refusals
  are limited.
- Each connect makes one extra queue query and one extra row read for the
  pending-suspend hold, even with every switch off: a mixed rollout means
  another process may have recorded an ECW pause. The perf A/B predates
  the hold, so this cost is unmeasured; it is one indexed query and one
  primary-key read.
- The hold counts every active ECW suspend on the sandbox, so a pause
  recorded after the connect started can extend its wait, up to the
  budget.
- The hold covers ECW suspends only; native suspends are settled from the
  row as before.
- A rollback between the connect's row read and its first upload read
  can't be pinned; the old fence had the same window, and the controller
  re-settles started rows.
- The wake and resume settle runs for every product with the switches
  off. It is the old connect fence's behavior unified across products;
  gating it would need a native-only switch.
