# G7 shared core

ECW (the E2B compatibility wrapper) and the native API run lifecycle verbs
on one core. ECW `pause`, the wake behind ECW `connect`, and ECW `DELETE`
record the same public lifecycle operation a native caller's would, run it
in this process through the public operation engine, and wait for its
outcome inline before they answer on the E2B wire ("submit, then wait
inline"). That's how ECW delete and fork already worked; this branch moves
pause and connect-wake onto it and gives ECW its own product identity.

It's stacked on `transmuter/c2-on-c1` at `907b1f03d0` (G14, the shared
admission gate) and keeps G12e's, G13's and G14's semantics on the shared
path.

## Admission

Every ECW entry asks G14's shared admission (`admit` or `admit_access` over
the row's facts) whether it may run, as a native entry does. Nothing
ECW-only decides admission; `routes/e2b/admission.rs` only maps a refusal
onto the E2B code the wire has always given for it.

| ECW entry | Admission | E2B answer for a refusal |
|---|---|---|
| connect (first read, settle, fresh re-read, routing) | `admit_access(Connect)` | Gone 404; Invalid (unfinished `created` row) 412; Stopping `sandbox_not_ready`; Failed or Quarantined `failed_to_place`; Stopped 404 |
| timeout, refresh, connect keepalive checks | `admit_access(Connect)` over the node-observed view, which carries no lease | Gone 404; at rest as above |
| resume and restore | `admit(BringUp)` at rest | Failed `failed_to_place`; the rest the controller's admission answers |
| connect-wake (shared and in-request) | `admit_entry(Wake)` | as the controller answers it |
| pause, kill, delete, stop | `admit_entry` / `admit(Op)` in the controller delegates and the operation engine | as before |
| files and exec (data plane), native `resolve_session_route` | `admit_access(Files)` over the route row's lifecycle, plus the lease's open delete for the runtime-access decision | as on main; see [API behavior changes vs main](#api-behavior-changes-vs-main) |

Create has no row to admit. Removed: `connect_may_wake`,
`holds_for_pending_suspend` and the executor's connect-only stopped check.

## Design

- `SuspendSandbox` is inline-capable. The engine's inline runner claims it
  like `DeleteSandbox` and `WakeSandbox`, so a pause runs in the request's
  process when admission grants a permit, and is waited on from the row
  otherwise.
- `ApiProduct::Ecw` is a product, and `FromStr` parses `ecw`. Readers ship
  tolerant first in the dispatcher: see
  [Mixed versions and rollback](#mixed-versions-and-rollback). ECW is no longer told apart by a null actor; an
  actorless operation joins only its own product's, and ECW rows carry the
  caller's `client_id` in the payload.
- The shared executor sets the activation and stop stamps once, for every
  product, with the right `ActivationClient` (the caller's `X-Client-ID` for
  ECW) and metric identity (`metric_client_id`, `metric_client_class`). The
  ECW routes stopped stamping on their own.
- The shared core is the only path. There are no switches: ECW pause,
  connect's wake (except the two in-request cases below), delete, and the
  data plane's open-delete rule always run on it. The in-request pause, its
  wait for a pending ECW wake and that wait's 503 are deleted, and so are
  the `SPACE_ECW_SHARED_CORE_*` variables. Rollback is the release.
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
- A connect lands after every pause recorded before it, whatever product
  recorded it. It holds, within its budget, while a suspend on the sandbox
  is queued or runs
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
- A connect that settled re-holds for a suspend recorded meanwhile.
  A resume waits out suspends that ended before it (`await_ended_suspends`),
  and stops waiting once the row is one no bring-up runs from
  (`bring_up_refused`). Superseded suspends, queued or running, are excluded
  from joins and holds; an epoch compare tells a newer restore from the one
  the connect started.
- The client concurrency slot is request-scoped, as on main and the base:
  the connect holds it for the handler and frees it on return, whether its
  wake ran inline or is still running. The kept slot (`ActivationSlot`), its
  admitting and admitted marks, and the refused connect's join of its
  client's outstanding wake are deleted. The limiter stays ECW's fail-open
  outer gate; activations stay bounded by the cluster activation budget and
  the node's activation limiter, which every product shares.
- The connect's wake budget is what's left of the request's
  (`remaining_activation`), so holds and settles don't extend it.
- ECW operations stay on the ECW surface: native owner-scoped reads
  (`in_owner_scope`) exclude `api_product = 'ecw'` operations. See
  [ECW-only rules that remain](#ecw-only-rules-that-remain).
- A user's wake settles a started row's pending suspend upload for every
  product, natively too (the switch that gated it is gone). The rule is the
  wake's kind, not its product: a wake (which may not start a VM paused in
  place) waits out a paused row's upload too; a resume settles only a
  started row's; a system wake settles nothing. A failed activation stamp
  is logged and doesn't fail the operation, for every caller.
- G14's `AccessAdmission::NotRunning` is split. `AtRest` is a sandbox
  nothing runs and no operation is moving (stopped, failed, quarantined; a
  paused or suspended one for a snapshot). `Converging` is one an operation
  is bringing up (starting, resuming, restoring, and a started row still
  within its grace window, `Facts::settling`). `Transitioning` is one an
  operation is moving elsewhere (creating, pausing, suspending, stopping,
  checkpointing). `Invalid` is a legacy `created` row.
- The data plane's `SandboxRuntimeAccessDecision` is derived from
  `admit_access(Files)`: at rest is terminal; a wake or a converging row is
  retryable; anything else is ready, and the runtime's own error decides.
  Route refusals (restoring, and an ingress route on a row not started) are
  derived the same way. The proto is unchanged, the decision table and the
  refuse helpers are deleted, and tests check the derivation against
  main's table for every lifecycle, grace and lease state.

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
| A connect wake that loses the route publication race | requeued and retried within the request, 200 (the in-request wake answered a paced 503) |

Additive JSON fields on operation payloads and errors: causes
`rate_limited`, `node_rpc_timeout`, `convergence_timeout`, `lock_contended`,
`lifecycle_busy`, `unavailable` and `internal`, plus `message`,
`retry_after_secs`, `client_id`, `metric_client_id`, `metric_client_class`
and `refused_before_dispatch`.

## Mixed versions and rollback

There's no switch to turn off: rollback is redeploying the previous
release. This release is the rollback floor once it has written an `ecw`
row.

- A release before this one (`907b1f03d0`) rejects `ecw` rows:
  `ClaimedPublicOperation::try_from` fails on the unknown `api_product`.
- An old dispatcher's claim transaction fails, and rolls back the whole
  tick, when any row it claims is `ecw`. While a due `ecw` operation
  exists, that dispatcher claims nothing at all, for every product.
- So the cluster controller (which runs the dispatcher) rolls out before
  the API, and on rollback the API goes first. Roll the controller back
  only once a query finds no `ecw` operation queued or running. Elapsed
  time doesn't establish that: a waiter that times out leaves its
  operation running, and queued work and deferred retries can live up to
  the operation age deadline (1800 s by default).
- An old admin list whose page holds an `ecw` row answers 500 (it parses
  the product). Retained `ecw` rows age out with operation retention;
  deleting them first gives a full page.
- An old API's operation fetch and event stream don't parse the product,
  so they read retained `ecw` rows as they read any other row.
- `ecw` writes aren't staged behind a switch or a reader-first release:
  rollback is the release, by decision. The cost is the floor above, the
  deploy order and old readers' handling of `ecw` rows; a reader-first
  release (the product parse, the claim's tolerance and the owner exclusion
  first) would remove all three.
- During the API rollout an old replica's in-request pause can race a new
  replica's shared connect-wake on the same sandbox. The row's lifecycle
  lease orders them, as two concurrent pause and connect calls race on
  main, and every answer is one main gives.
- A new API over rows an old API wrote (actorless native deletes, no
  operations for in-request pause and connect) answers as for any native
  row: an actorless delete is joined and waited on as before.

The kill switch for ECW's inline claims is the native one:
`SPACE_NATIVE_INLINE_MAX_CONCURRENT=0` on every API replica stops every
inline claim, ECW's included, and leaves the operations to the dispatcher.

Both directions ran on KinD; see [Mixed versions](#mixed-versions).

## ECW-only rules that remain

- Connect's wake runs in the request for a `started` row it must repair
  (the VM unreachable or not started) and for a `suspending` row
  (`connect_wakes_in_request`), with the controller's finalizing wait
  (`connect_wake`, `SUSPEND_FINALIZING_WAIT`, `reconnect_hold.rs` and the
  pinned upload settle). The shared executor can't take either case:
  admission answers a `started` row's wake Done (its target), so an
  operation can't repair one, and a wake operation queues behind the
  pause's still-running `SuspendSandbox` (the engine runs one operation per
  target at a time), so it never reaches G12e's lease-level supersede.
  Moving either would change engine or native lifecycle semantics for
  every product, which this branch doesn't do. This is an ECW-only fence
  and it trips the G7 kill criterion.
- `in_owner_scope` excludes `ecw` operations from native owner-scoped
  reads. It's product-scoped visibility, the same boundary as the admin
  surface's exclusion (federated ECW sandboxes have no native owner), not a
  lifecycle rule.

## Evidence

Evidence is kept outside this repository, grouped as follows:

- `gates/`: quick gates (fmt, clippy, nextest on the control plane) for each
  fix, and the full gate (fmt, clippy, the arch check, workspace nextest and
  Bazel).
- `codex/`: Codex review rounds against the base, each finding fixed or
  answered.
- `perf/perf-run-12292031/`: the ECW A/B against `907b1f03d0` at the final
  head, with native wake, and `perf/nw-run-12292256/`: the native-wake
  rerun. `perf/perf-run-12281757/` is the earlier A/B against `e499e261de`.
- `gates/g7-full-run25-88604b.out`: the full gate with the switches
  retired.
- `kind/devbox/88604b-final/`: the KinD matrix (`matrix-88604b.out`: the
  three ECW smokes, the seven files/exec smokes, `test-ecw-sandbox.py` and
  the reconnect-restore loop with supersede on and off) and the
  mixed-version run both ways (`mixed-88604b.out` with its per-step logs).
  `kind/devbox/c4a7-final/` is the switch-on matrix; `kind/devbox/` keeps
  the earlier runs and k6 profile 06; `kind/` keeps the scripts.

The ECW scenarios `ecw_pause_connect`, `ecw_pause_connect_race` and
`ecw_pause_timeout_requires_connect`, the E2B SDK-facing tests and the wire
snapshots are unchanged.

### Perf A/B

This A/B was measured at `ce55d2d370`, the switch-on state this release
makes the only path; it isn't rerun here (an all-verbs run against main
follows separately). A is the base `907b1f03d0`, B is `ce55d2d370` with every
switch on (and supersede on in both arms); ten interleaved ABAB pairs of
30 sandboxes on one KinD devbox, 4 workers (`perf/perf-run-12292031/`). Green means within
max(x1.10, +50 ms) of A.

| Verb | n A/B | p50 A → B (ms) | p95 A → B (ms) | p99 A → B (ms) | Errors A → B | 429 / >60 s (B) | Verdict |
|---|---|---|---|---|---|---|---|
| create | 300/300 | 1310 → 1260 | 1746 → 1748 | 1925 → 2038 | 0.0% → 0.0% | 0 / 0 | green |
| pause | 598/600 | 3307 → 3277 | 5970 → 5625 | 6662 → 6027 | 0.0% → 0.0% | 0 / 0 | green |
| connect-wake, same node | 300/300 | 1027 → 1025 | 2042 → 2023 | 2790 → 2098 | 0.0% → 0.0% | 0 / 0 | green |
| connect-wake, cross node | 298/300 | 1791 → 1799 | 2254 → 2268 | 2285 → 2468 | 0.0% → 0.0% | 0 / 0 | green |
| native wake | 298/300 | 1068 → 1064 | 1119 → 1123 | 1246 → 1835 | 0.0% → 0.0% | 0 / 0 | red at p99 |
| native wake, dedicated rerun | 600/600 | 1094 → 1088 | 2107 → 2104 | 2672 → 2612 | 0.0% → 0.0% | 0 / 0 | green |
| connect pending-suspend hold | 300/300 | 3905 → 3888 | 5808 → 5795 | 5885 → 5894 | 0.7% → 0.0% | 0 / 0 | green |
| pause under a held connect | 300/300 | 2044 → 2050 | 2586 → 2557 | 3570 → 3318 | 0.0% → 0.0% | 0 / 0 | green |

- Native wake is the native `:wake` of a sandbox ECW paused, timed to its
  operation's success. Its samples fall in two modes, about 1.1 s and about
  1.85 s, on both arms; in the main run A had 3 slow samples of 298 and B 6
  of 300, which puts the p99 on the mode boundary. The slow mode is in the
  wake's run on the node, not in admission: the wake is claimed 12 to 14 ms
  after its request at p50 (25 ms at p99) on both arms, and the slow samples'
  extra time is between the claim and the completion
  (`perf/native-wake-queue-delay.txt`). A dedicated native-wake A/B (four
  pairs of 150 sandboxes, each created, paused by ECW and woken natively,
  4 at a time; `perf/nw-run-12292256/`) was green at every percentile, with
  150 slow samples on A and 134 on B.
- The held connect is sent 50 ms after a pause. On both arms the suspend has
  usually opened its lease by then, so the first connect answers 409 ("has a
  suspend operation open") as on the base (A 298/300, B 296/300); the client
  retries every 250 ms, and the sample is the wall time to the connect that
  lands (mean attempts: A 2.53, B 2.40). The pause it supersedes answers 409
  on both arms (G12e); that row times the 409.
- Earlier runs are kept: `perf/perf-run-12291318/` (one commit range
  earlier, with its create-only rerun `perf/create-run-12291458/`) and
  `perf/perf-run-12291238-discarded-iam-throttled/`, discarded because the
  KinD object store's IAM caps live STS sessions at 1000 and then throttles
  every AssumeRole, which stalled suspend uploads. Every run since resets
  the sessions before each arm.

KinD numbers are relative, never capacity evidence.

### KinD runs at the final head

With the switches gone, supersede on and off each ran the three ECW smokes,
seven files/exec smokes (command round trip, filesystem mutations, timeout
update, refresh keepalive, native file operations on the data plane, a
command on a stopped sandbox, and access that wakes an idle suspended
sandbox), `test-ecw-sandbox.py` and the reconnect-restore loop (3
iterations, 20 concurrent connects), at `88604bafd6` (`kind/devbox/88604b-final/`; the
commits after it remove dead code and edit docs):

| Supersede | ECW smokes | Files/exec smokes | SDK suite | Reconnect loop |
|---|---|---|---|---|
| on | 3/3 | 7/7 | pass | 3/3 |
| off | 3/3 | 7/7 | pass | 3/3 |

The SDK suite talks to the stack through a host-routing proxy. The stock
SDK's `Sandbox.connect()` builds its envd client without the
`E2b-Sandbox-Id` header, which the proxy routed by, so the proxy falls back
to the last sandbox the API path named.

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

Both directions ran on KinD with supersede on, the base images being
`907b1f03d0` (`kind/devbox/88604b-final/mixed-88604b.out`,
`mixed2b-88604b.out`):

- Old API over new rows. This release wrote rows (121 `ecw` operation
  rows by the end) and prepared sandboxes: two paused, one running, one
  deleted. The base API, admin API and internal API then ran over this
  release's controller and those rows. They reconnected, read, ran
  commands in, paused, reconnected and killed every prepared sandbox,
  answered the deleted one not found, and passed the SDK suite, the
  reconnect loop and the three native files/exec smokes. No API, admin API
  or controller logged a reader error.
- New API over old rows. The base wrote rows and prepared sandboxes the
  same way; the controller went to this release first (the deploy order),
  where the SDK suite, the reconnect loop and the native smokes passed
  under the base API, and then the API did. This release then used every
  prepared sandbox the same way. In the first run the running sandbox's
  300 s timeout expired during the intermediate tests, as designed, so the
  cross-row check was rerun with the tests between prep and use left out
  and a 1800 s timeout (`mixed2b-88604b.out`), and passed.

The typed ECW smokes refuse to run on a mixed stack (their image-provenance
check), so they ran on the uniform stacks only.

## Size

Production code (tests, docs and snapshots excluded):

| Against | Files | Lines |
|---|---|---|
| main `a229e69e8f` | 403 | +30956/−10928 (net +20028) |
| base `907b1f03d0` | 50 | +4080/−659 (net +3421) |
| switch-on state `ce55d2d370` | 14 | +119/−848 (net −729) |

Retiring the switches is a net reduction of 729 production lines against
the switch-on state (+4817/−667 against the base there). It deletes the
legacy in-request pause and its pending-wake wait, the kept client slot
with its marks and renewal, the active and joinable ECW wake queries and
the switch plumbing. Tests, docs and snapshots against the base are
+3823/−562. The remaining growth against the base is the shared path's
typed refusals, joiner waits, the pending-suspend hold and the
pinned-upload settle, which the in-request ECW path didn't model.

## Residuals

- A connect waits out joiner retries and lock contention rather than
  failing fast.
- The connect fence's wait applies to native resume too.
- Started-row repair and connects to a `suspending` row run the wake in the
  request, not as an operation (see "ECW-only rules that remain").
- System wakes skip the connect settle.
- A suspend that lands after the connect read the row can queue the wake.
- The joined stamp is best-effort: `SKIP LOCKED` plus a teardown fence
  within 2 s.
- The full gate (fmt, clippy, the arch check and both Bazel targets pass;
  12222 of 12230 nextest tests pass) has 8 nextest failures, all node-side
  tests that need a host this devbox lacks (7 `cloud_hypervisor` socket
  tests and `ext4_rootfs_grows_without_a_block_device`); no G7 crate is among them.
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
- Each connect and resume makes one extra queue query and one extra row
  read for the pending-suspend hold.
- The client concurrency slot is request-scoped: a connect that outlasts its
  wait releases its slot while the durable wake may still run. Activations
  stay bounded by the cluster activation budget and the node's activation
  limiter.
- The hold counts every active suspend on the sandbox, of any product, so
  a pause recorded after the connect started can extend its wait, up to
  the budget.
- A rollback between the connect's row read and its first upload read
  can't be pinned; the old fence had the same window, and the controller
  re-settles started rows.
- An ambiguous commit (the store's answer lost) is answered as not
  accepted, and a retry joins the wake if it was recorded.

## E2B answers

Every E2B answer is main's, now chosen by shared admission. Wire tests pin
the corners where that took care:

- Timeout and refresh on a row with an accepted delete proceed as on main
  (the check reads the node-observed view, which carries no lease), and so
  do they on a legacy `created` row; connect answers the `created` row 412,
  as on main (`timeout_and_refresh_answer_accepted_deletes_and_created_rows_as_main`,
  which passes on `907b1f03d0` too).
- A shared connect whose fresh re-read of the row fails answers 404, as on
  main (`an_unread_wake_refusal_answers_not_found`).

## API behavior changes vs main

The data plane changes one rule, unconditionally:

- A file or process access to a sandbox whose delete was accepted (an open
  `delete` lease, not yet `deleting`) no longer asks the client to retry.
  Main answers such a row retryable ("Sandbox is waking; retry", E2B 502
  with a 5 s retry) when it is starting, resuming, restoring, pausing,
  paused, suspending, suspended, or started within its 150 s grace window.
  Here it is ready, so the runtime's own error answers, as for a `deleting`
  row. Every other row, at rest ones included, answers as on main.

A second corner was considered and left as on main: an ingress route on a
row with an accepted delete still refuses "not started" (main's answer).
Reading the lease in route resolution would let a `restoring` row with an
accepted delete resolve a route instead of refusing it as restoring, which
would be a regression, so route refusals stay lifecycle-only.
