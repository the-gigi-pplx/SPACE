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
  [Release pair](#release-pair). ECW is no longer told apart by a null actor; an
  actorless operation joins only its own product's, and ECW rows carry the
  caller's `client_id` in the payload.
- The shared executor sets the activation and stop stamps once, for every
  product, with the right `ActivationClient` (the caller's `X-Client-ID` for
  ECW) and metric identity (`metric_client_id`, `metric_client_class`). The
  ECW routes stopped stamping on their own.
- The shared core is the only path. There are no switches: ECW pause,
  connect's wake, delete, and the data plane's open-delete rule always run
  on it. The in-request pause, its wait for a pending ECW wake and that
  wait's 503, the in-request connect wake, and the
  `SPACE_ECW_SHARED_CORE_*` variables are deleted. It ships as a release
  pair (see [Release pair](#release-pair)).
- A wake may run beside a running suspend, for every product. The engine
  runs one operation per sandbox at a time, except that a queued wake whose
  only work ahead is running suspends is claimable (`claim_queue.rs`), so
  it reaches the lifecycle lease while the suspend still holds it. There
  G12e's lease-level supersede decides, now always on (the
  `SPACE_DURABLE_SUSPEND_SUPERSEDE_ENABLED` switch and its off path are
  retired; see [Supersede always on](#supersede-always-on)): the wake
  supersedes a suspend that recorded its capture; before the capture, the
  wake is refused as busy and requeued without spending its retry budget, so it waits out the suspend from the queue (the busy answer
  is marked refused by the open suspend, so the waiter doesn't read it as
  a refusal before dispatch). The wake runs
  beside a suspend only on a row a suspend ahead of it holds open
  (`suspending` under its key, every running one opened):
  a suspend requested ahead of it that went back to the queue, or one
  running on any other row (not yet opened, or committed without its
  outcome recorded, whose redelivery would undo a restore), still holds
  the wake (`suspends_ahead`); a suspend requested after it never does. Native `:wake` and ECW connect take the same
  path; admission allows the wake over a running suspend instead of
  answering busy.
- A wake of a `started` row whose runtime the caller found unreachable or
  not started carries `repair` in its payload; admission answers any other
  wake of a `started` row Done, its target. ECW connect sets it from the
  row it read (a connect wakes a `started` row only when its runtime didn't
  answer), so the executor runs the controller's wake, which repairs the
  runtime, rather than finishing early. A `started` row whose VM a
  rolled-back suspend left paused in place is resumed by that wake, from
  the node's proof (`upload_priority::in_place_proof`), as native resume
  does.
- Deleted with the in-request connect wake: the controller's
  `connect_wake` and `settle_connect_suspend`, `SUSPEND_FINALIZING_WAIT`,
  `reconnect_hold.rs`, the pinned upload carried into the settle, and the
  connect's own holds and re-holds for pending suspends. `suspend_fence.rs`
  was already gone. A wake of a finalizing suspend waits in the operation
  (`settle_finalizing_suspend`) or the queue, not in the request.
- A wake still waiting out a suspend at the request's budget answers 503
  in progress with `Retry-After: 1` (the operation keeps running and a
  retry joins it), not 502, unless the operation records that its current
  attempt passed the suspend fence: the executor stamps
  `fence_passed_generation` with its claim generation once the pending
  suspend settled and the row isn't gone, and the waiter reads that
  record (within 500 ms; an unread record counts as not passed). A wake
  past the fence that still runs at the budget answers 502, as on main;
  progress comes from the operation's own record, not from a snapshot of
  the row.
- Refused operations are typed. A controller refusal before dispatch (busy,
  or a 429 that is a cluster admission rejection, live cap refusal or
  refused-before-start) records `refused_before_dispatch`. Only such a
  refusal, with no earlier attempt that may have dispatched, lets the
  waiting owner cancel the operation rather than wait to its budget. A
  wake requeued to wait out a suspend that refused it before any runtime
  call (the executor's check, or the lease's acquire) records it too,
  under the `lifecycle_wait` cause, which answers nothing: the wait stays a
  wait, and a later typed refusal can still end the operation.
- A suspend, any product's, lands after every wake requested before it, as
  a wake lands after every suspend requested before it: the executor
  requeues it (`lifecycle_wait`) while such a wake is queued or running
  (the operation store's `wakes_ahead`). The keyed claim queue already
  orders them; the check keeps the order without relying on how the
  operation was claimed (inline, or by a base or N dispatcher).
- A connect lands after every pause recorded before it, whatever product
  recorded it. Connect is a read-or-wake verb native doesn't have: it reads
  the row to decide whether to wake, so before that read it holds, within
  its budget, while a suspend on the sandbox is queued or runs without
  having opened its own lease on the row (`await_pending_suspend`); a
  native wake gets the same order from the queue. The lease records the
  operation's ID as its key, which is how an open suspend is matched to
  its operation. A wait past the budget answers 503, and a retry waits
  again. A resume waits out suspends that ended before it
  (`await_ended_suspends`), and stops waiting once the row is one no
  bring-up runs from (`bring_up_refused`). Superseded suspends, queued or
  running, are excluded from joins and holds.
- The client concurrency slot is request-scoped, as on main and the base:
  the connect holds it for the handler and frees it on return, whether its
  wake ran inline or is still running. The kept slot (`ActivationSlot`), its
  admitting and admitted marks, and the refused connect's join of its
  client's outstanding wake are deleted. The limiter stays ECW's fail-open
  outer gate; activations stay bounded by the cluster activation budget and
  the node's activation limiter, which every product shares.
- The connect's wake budget is what's left of the request's
  (`remaining_activation`), so holds don't extend it.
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
| An operation that outlasts the wait | it keeps running; a retry joins it (`Retry-After: 1`) |
| A connect wake that loses the route publication race | requeued and retried within the request, 200 (the in-request wake answered a paced 503) |
| A connect to a `started` row whose runtime is down | the repairing wake runs as an operation; 200 as before |

Additive JSON fields on operation payloads and errors: causes
`rate_limited`, `node_rpc_timeout`, `convergence_timeout`, `lock_contended`,
`lifecycle_busy`, `unavailable` and `internal`, plus `message`,
`retry_after_secs`, `client_id`, `metric_client_id`, `metric_client_class`
and `refused_before_dispatch`.

## Release pair

The pair is two releases, deployed in order. Each branch's history is
linear and fast-forward only, and each release is a commit whose tree is
that release. N moved to its own branch, `transmuter/g7-release-n`, when
review changed it after N+1 had built on it, so N is no longer an
ancestor of N+1:

| Release | Commit | Tree |
|---|---|---|
| N | `d5e8875bf4`, the head of `transmuter/g7-release-n` | the base plus readers, the two new columns, the claim filter and the startup order gate; it records nothing new |
| N+1 | the head of `transmuter/g7-shared-core` | the shared core |

Earlier commits on the branch are superseded cuts of the same pair
(`7d2e5f16c5` and `58d76a0ef2`, then `ae6905fb1d` and `0a0ca9280f`, then
`3961710798` and `c3c0971ef9`, then `ac7a33ac34` and `7db02b1106`, then
`9cf337a499` and `72e9b4b885`, then `acbd13632c` and `40f6df4f47`, then
the N+1 cut `83a42be937` over the N above, then N `ee27a27fb4` under
`5d38893cf5`, then N `3cf86e7f75` and `ae27f352ff` beside `9d40a14ff6`,
then N `759836f234` under `0ce7f46a0b`),
before review added N's caller attribution, its connect, resume and pause
holds, its repair wake and the startup order gate and narrowed the gate to
the pair's services; deploy the two above.

N reads and runs everything N+1 writes:

- `ApiProduct::Ecw` parses (`ecw`), so a dispatcher's claim, the backlog
  and the admin list read `ecw` rows.
- The lifecycle payload reads `client_id`, `metric_client_id`,
  `metric_client_class` and `repair`; absent keys re-encode
  byte-identically.
- A `repair` wake runs the controller's wake on a `started` row, which
  brings its runtime back, as N+1's does.
- The executor runs an `ecw` operation as N+1 does: activated for the
  caller's `X-Client-ID`, reported under ECW's metric identity, and under
  the tenant deadlines.
- `in_owner_scope` excludes `ecw` operations from native owner-scoped
  reads.
- ECW connect, still in the request, holds while a suspend on the sandbox
  is queued or unopened, and ECW resume until none is queued or running,
  as N+1's do, so both land after a pause N+1 queued.
- ECW pause, still in the request, holds while a wake on the sandbox is
  queued or running, so it lands after a connect N+1 queued, as N+1's
  queued pause does.

N+1 is the shared core: ECW routes record `ecw` operations with the new
payload keys, and wakes run beside running suspends.

Deploy order: N everywhere (cluster controller and every API replica),
then N+1. N+1's API may start only once no replica of the base or earlier
remains, because those can't parse an `ecw` row: an old dispatcher's claim
fails, and rolls back the whole tick, when any claimed row is `ecw`, and an
old executor's `deny_unknown_fields` rejects the new payload keys. Within
N the order of controller and API doesn't matter. N+1 goes to the cluster
controller first, then the API: an `ecw` operation an N+1 API queues is
then dispatched only by an N+1 executor, which records the typed refusal
(`refused_before_dispatch`) the N+1 waiter needs to answer an admission
`429` as the `429`, not a wait-budget error.

The deployers take that order from the code, not from this page:
`bazel/systemtest/release_order.json` lists the phases the pair's
services roll in on an upgrade (the cluster controller, then
`space-api`, `space-admin-api` and `space-internal-api`) and on a
rollback (the reverse). The Tiltfile builds those resources'
`resource_deps` from its upgrade order, and the system-test launcher
(`bazel/systemtest/deploy.py`) rolls the charts it puts ahead of the
API's phase before that phase. A control-plane unit test
(`the_deployers_roll_in_the_order_the_rules_derive`) derives both orders
from this release's gate rules and fails if the file differs, and
`deploy_test.py` checks the launcher's order, so an upgrade over N can't
roll the API into a gate that waits on a controller the deployer starts
only after it. The file has the shape the release-compat spec's
`deploy_order` derives (robustness-mechanisms `c9ef50f5c`), so the
spec's own drift test reads the same file.

Rollback: N+1 to N at any time, API first, then the cluster controller,
for the same reason. N+1 marks every operation N's executor can't run
correctly with its level (`requires_level`): a wake or resume, of any
product, since N doesn't settle a pending suspend before a user's wake
or resume, and every `ecw` operation, since N doesn't record the typed
refusal N+1's waiter answers from. A request N+1 admits joins a row N
recorded only on N+1's terms: one still queued is raised to N+1's level
in the same statement, and one N already runs isn't joined, so the
request queues its own marked operation behind it
(`operations::raise_for_join`). N's dispatchers leave marked rows
unclaimed, and an N controller waits before it contends for the lease
until no N+1 API runs and no marked row is queued or running. The chart
rolls the controller with its old replicas leading (`maxUnavailable: 0`),
so the N+1 controller keeps leading and drains that work while the N
replica waits, and the rollout finishes once it has. N's in-request ECW
paths take over new requests behind any queued pause, and owner scope
keeps hiding the `ecw` rows. If the N+1 controller is gone first (its
pods deleted, or a rollout forced past the wait), the marked work has no
executor and the N controller holds and says so (`rollback_work` under
`release_order.held`): deploy the N+1 controller again, which leads and
drains it, then roll it back. Once N runs, no `ecw` operation is queued
or running, so rolling back past N, to the base, needs only retained
`ecw` rows aged out of an admin list page.

### The order is enforced

Both orders are held mechanically, at startup, from positive evidence of
which releases run, and the rollback drain from the operation rows.

Which releases run comes from two sources, and a hold from either holds.
In a pod (every deployment), a replica whose rules read releases lists the
pair's pods in its namespace (`release_order/pods.rs`): every API pod
(`space-api`, `space-admin-api`, `space-internal-api`) and every
`space-cluster-controller` pod, running, pending or terminating, by the
`space.pplx.net/reader-level` label its Deployment's pod template (so its
ReplicaSet) carries. N's charts label `"2"`, N+1's `"3"`, and a pod
without the label, which the base is, reads as level 1, so the oldest
release fails closed. A pod is listed for as long as it runs, connected
to the database or not. The chart passes the two label selectors
(`SPACE_RELEASE_ORDER_API_PODS`, `SPACE_RELEASE_ORDER_CONTROLLER_PODS`)
and the pod's own name (`SPACE_K8S_POD_NAME`); the read-only pods Role
both services already hold in the release namespace covers the list. A
replica that can't list the pods, or doesn't find itself under its own
selector carrying its own level, holds (reason `read_failed`), since then
the list proves nothing: a selector that misses the pair, or a label that
isn't this binary's, can't make a release read as absent. The label and
the image therefore change together: roll forward and back with the
release's chart (an upgrade to it, or a rollback to the previous chart
revision), which sets both. Editing only a Deployment's image leaves its
pod template labelled for the other release, so the new pods hold with
`read_failed` and, under `maxUnavailable: 0`, the old replicas keep
serving until the chart's label matches. That stalls the rollout; it
can't run a binary beside a release it doesn't support. The pods reader is
built into every control-plane binary, not only one with the `kubernetes`
substrate feature: a Direct-substrate replica running in a pod reads the
same list, so no build can hold forever for want of the reader. The
database sessions are read too, but only as an extra hold beside the pods:
every pool stamps `application_name` as `<service>@<level>` (`@2`, `@3`,
the base's bare name as level 1), and the replica reads the pair's
distinct stamps from `pg_stat_activity`. A session missing there (a
disconnected straggler, a database restart) reads as no session, so the
sessions never prove a release absent and are never the only evidence.

Outside a pod a replica whose rules read the releases beside it (both N+1
services, and N's controller) refuses to start with
`release order: ... a mixed-version rollout needs the pair's pods as
evidence` and exits non-zero. A run that is single-version by design (a
developer's processes, a test) declares it with
`SPACE_RELEASE_ORDER_SINGLE_VERSION=true` (or `1`); the replica then logs
a warning and reads the order without the pods. The declaration stands in
for the pod list only (no pod runs beside it, the current controller is
its own release, and there is no floor outside a pod): the sessions and
the rows still hold it, so a declared controller started on a database a
newer release used still waits out that release's marked work. The setting is declared, never
inferred: it is refused in a pod (`DeclaredInPod`) and for any value but
`true`, `1`, `false`, `0` or empty, and a chart test
(`test_no_chart_declares_a_single_version_run` in
`scripts/tests/test_kind_control_plane_ha.py`) fails if any KinD or
cluster chart file, or the rendered API or controller chart, carries it.
N's API holds on nothing, so it starts anywhere without the setting. No
launcher in this fork runs the API or controller as a bare process: KinD,
the Direct lane and Tilt all run them as pods.

Before a replica goes ready (an API before it serves `/readyz`, a
controller before it contends for the lease, so before it runs a
reconciler), it waits while:

| Starting | Waits while |
|---|---|
| N+1, either service | any pair pod or session is below level 2 (the base or earlier) |
| N+1 API | any cluster controller pod or session is below level 3 |
| N cluster controller, always | any newer API pod or session runs, or `SELECT count(*) FROM public_operations WHERE state IN ('queued', 'running') AND requires_level > 2` reads anything but 0 (N+1 marks its wakes, resumes and `ecw` operations) |
| Any gated replica | its level is below the recorded rollback floor (`below_floor`, below) |

The first row is the deploy gate, and it is intended: N+1 requires N
(`d5e8875bf4`) deployed everywhere first, because N is its rollback floor.
A rolling update straight from the base to N+1 therefore stalls with the
base replicas serving (wrong-order case A under
[Mixed versions](#mixed-versions)); that is the designed outcome, not a
bug. N ships and is confirmed deployed as its own release before N+1, as
the release-pair process requires.

The last row reads durable state, not who is connected. N+1 marks every
wake and resume it records `requires_level = 3`, since N's executor
doesn't settle a pending suspend before a wake as the shared core does;
N's own work is never marked, so an N controller restarting beside only N
doesn't wait, and a rollback whose N+1 controller died before the marked
work drained still holds until it drains or ages out at the operation
deadline. N's dispatchers, and N+1's, claim only operations whose
`requires_level` is at most their own level (`claim_queue.rs`), so marked
work queued at any time, after N's check latched included, is never run
by N, and the queue behind it isn't blocked. The row also covers rolling
back past N: once an N controller has started, no `ecw` operation is
queued or running, and nothing in N queues one.

A replica latches on two consecutive clean reads a poll (2 s) apart
(`confirming` counts the first); a held read starts the count over. A
database restart can't hide a running pod, so the old 60 s restart window
(`database_restarted`) and 30 s confirmation, which made an N+1 fresh
install hold about 90 s, are gone. A fresh
install rolls the controller first (the order above), so the N+1 API
finds a Ready controller pod at level 3 and starts at once. The API's
evidence that an executor at its level runs is a Ready controller pod at
that level in its own pod list that runs the dispatcher now: its
dispatcher is on and it runs the reconcilers, as the holder of the
`cluster-controller` `Lease` (which the gate reads beside the pods; only
a gate that judges executors reads it, so no controller and no release
without that rule needs the grant) or
with its election switched off. A warm standby is Ready too but runs
nothing, so it isn't that evidence. The controller's readiness marker is set
only after it passed its own order and reached the `Lease` (won it, or
was validly denied by a peer, which then is also at level 3, since an
older controller holds the API). A connected session is not that
evidence: a controller connects before it campaigns, so one that can't
reach the `Lease` would dispatch nothing. Nor is a Ready controller with
its dispatcher switched off (`SPACE_PUBLIC_OPERATION_DISPATCHER_ENABLED`):
the gate reads the switch from the pod spec's `cluster-controller`
container through the parser the controller's own config uses
(`release_order::dispatcher_enabled`, and `leader_election_enabled` for
`SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_ENABLED`), so the two can't
disagree, and whatever the spec can't show (a `valueFrom`, a `$(...)`
reference, or no entry beside an `envFrom` source) reads as not
executing. The holder is matched on the election's identity, the pod's
hostname (`release_order::pods::executes`), and counts only while its
`Lease` is live on the apiserver's clock: the second the apiserver
stamped on the holder's last renewal plus the `Lease`'s duration must be
ahead of the latest that clock can read, from a dry-run ConfigMap
(`space-release-clock`) the apiserver stamps (`pods::live_holder`). An
expired `Lease` is no evidence that anyone dispatches, and neither is one
whose holder hasn't confirmed its term: every acquisition stamps a fresh
`acquireTime` and only the renewal loop, which runs once an acquisition
was answered, keeps it, so the holder counts only once the `Lease` shows a
renewal after its acquisition (`holder_confirmed`). The controller stays
Ready with its dispatcher off: making it unready would stall, under
`maxUnavailable: 0`, the very rollout that switches the dispatcher off,
so the old dispatching pods would keep running. With no Ready, dispatching controller at its
level (none at all included) the API holds (`no_current_controller`,
"no space-cluster-controller@3 is ready"): a positive read decides it,
never a missing pod or session, so an API can't latch and queue `ecw`
work while the controller Deployment is briefly absent or not Ready. The check then latches. It is
not a readiness probe, so a straggler that starts later can't take live
replicas out of service. While a replica waits, the ones it would
replace keep serving: every Deployment the gate runs in or reads (the
shared and admin APIs and the controller run it; the internal API is
read) rolls with `maxUnavailable: 0` at every
replica count and autoscaling setting, where the single-replica admin API
and a non-autoscaled API used to `Recreate`; a chart render test checks
every Deployment whose pods carry the reader-level label, and
the newer controller a rolled-back one replaces keeps leading and drains
the work it waits on. A held replica logs each reason when the reasons
change and at most every 30 s while they don't, and counts each held poll
in `release_order.held` by `service` and `reason` (`older_peer`,
`no_current_controller`, `older_controller`, `newer_api`, `rollback_work`,
`below_floor`, `floor_unrecorded`, `fencing`, `confirming`, `read_failed`). A held replica is live and unready, and
nothing restarts it for holding: the API answers `/healthz` (and 503
elsewhere) on its listener from the bind until its router serves
(`answer_while_starting`, `crates/l10_foundation/http/server`), its
startup probe checks `/healthz`. With no restart to end a hang, each
bound is the process's own: every read of the hold (its pod lists and
queries together) ends at `READ_BUDGET` (30 s) as a failed read, and from
the end of the hold the rest of the boot, building the state, serving and
warming the pod cache, has `BOOT_BUDGET` (180 s,
`crates/l40_api/api/src/run.rs`): until the router serves, the startup
listener fails `/healthz` past it, so liveness restarts the replica, and
after, the process exits. The controller has no startup or liveness probe. A chart test checks that no reader-level Deployment's
startup or liveness probe reads `/readyz`. Before this, the startup probe
read `/readyz`, so the kubelet restarted a held API replica after 180 s
with a growing backoff, and each restart reset the two clean reads and
delayed the start after the order was fixed by up to the backoff. A wrong order therefore stalls
the rollout with the old replicas serving, and the rollout resumes on its
own once the order is right.

Every controller replica passes the gate before it campaigns, test
contenders included. The KinD leader-election scenario's contenders are
derived from the live controller pod template under other names, so the
fixture extends their release-order controller selector to those names
(a fixture test checks a contender is under its own selector), and the
scenario that takes the election's apiserver away does so only for the
`Lease` client, through the `test-hooks`-only
`SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_APISERVER_URL`: the gate's pod
read and the caches keep the real apiserver.

The deployable chart is the `space-cluster` umbrella
(`infra/space/cluster/chart`), whose subcharts are the KinD charts, so
what the gate needs is one chart test over both:
`scripts/tests/test_release_pair_chart.py` renders the KinD charts
together (with every value mix that changes a pair Deployment's replicas
or strategy) and the umbrella, and holds each render to one assertion
(`release_pair_chart.py`). For every Deployment whose pods carry the
reader level: a rolling update with `maxUnavailable: 0` and a nonzero
surge, a readiness probe, no startup or liveness probe on `/readyz`, and
the API's and admin API's startup probe on `/healthz`. For each gating
Deployment (API, admin API, controller): `SPACE_K8S_POD_NAME` from the
downward API, both selectors, which must select exactly the pair's API
pods and its controller pods, and a ServiceAccount that may list pods and
record the floor in the namespace, may read the controller `Lease` if
its gate judges executors (the API and the admin API), and may read the apiservers' `default/kubernetes` EndpointSlice (resolved
through the rendered Roles and bindings). The controller runs in
the `cluster-controller` container with literal dispatcher and election
switches, every pair Deployment starts a container with its level's flag,
and the floor's admission policy guards every pair pod's creation and
every update that swaps its image or level, every pair Deployment and the
floor's probe, and refuses a labelled pod without its level's flag, which it refuses
with the denial the gate matches. The scripts that
wait for the API before driving it read `/readyz`, not the `/healthz` the
API answers while it starts. A mutation test breaks each of these in turn and checks
the assertion refuses it. The names come from `contract` in
`bazel/systemtest/release_order.json`, which a control-plane test holds
the gate's constants to. Retained `ecw` rows aged out of an admin list
page before rolling back past N stay a runbook step.

### Rollback floor

N is N+1's rollback floor, and the gate enforces it, not only the
process. Before any N+1 replica goes ready it records the floor, level 2,
in the ConfigMap `space-release-floor` in the pair's namespace
(`release_order/floor.rs`): between its two clean reads, so only once no
older release runs (recording it beside the serving base would refuse the
rollback to the base that a held N+1 rollout still allows), and before
the second read, which then sees any older pod created before the floor
took effect. A raise never lowers the floor and always writes a new
version; a replica whose write fails holds (`floor_unrecorded`) and
starts its two reads over. No chart renders the ConfigMap, so no Helm
rollback removes it.

Two readers enforce it. The api chart's `ValidatingAdmissionPolicy`
(`templates/release-floor.yaml`, bound to the release namespace, with the
ConfigMap as its parameter and `failurePolicy: Fail`) refuses every pair
pod created below the floor (or updated in place to another image or
level), the replica of a release before the gate
(the base), which can't check the floor itself, however its creation
comes about: a Deployment rolled back, an old ReplicaSet scaled up, or a
pod made by hand. It also refuses a pair Deployment whose pod template
moves below the floor, so that rollout is refused at once rather than
stalled; a Deployment update that keeps its level (a scale, a restart,
the Deployment controller's writes) passes there, and its pods are judged
as they are created. Without the ConfigMap nothing is refused.

A pod's level is its label, and the label is bound to the binary the pod
runs: each pair chart starts its binary with the level's flag
(`--reader-level=<level>`, `release::READER_LEVEL_FLAG`, named once per
template beside the label), a binary refuses a flag that isn't its own
level's (`release::running_at`, before it does anything else), and the
base binary, which predates the flag, exits on it as an unknown argument.
The api chart's second, param-less pair policy (`release-membership`)
holds that binding whether or not a floor is recorded: it refuses any
creation or update of a labelled pair pod or template whose service
container doesn't carry its level's flag, and any update that moves a pod
or template into or out of the pair, which the gate's selectors and the
floor's clear find pods by. It identifies a member by what it runs as
well as by its label: every pod and Deployment in the namespace is
judged, and one that runs as one of the pair's ServiceAccounts
(`releaseFloor.serviceAccounts`, which hold the pair's grants) or runs a
member's binary in any container must be labelled as a member and run a
binary only as its service container's whole command. It always refuses its own dry-run probe
(`contract.membership_probe`), and a raise holds until every apiserver
refuses that probe with `contract.membership_denial`, as it does the
floor's. So an image-only rollback (`kubectl set image`,
or an in-place pod update) to the base under a chart at or above the floor
admits a pod whose binary never starts; `maxUnavailable: 0` keeps the old
replicas serving, and nothing the base misreads is read. The flag is
optional, so a launch outside the charts (a test, a bare process) claims
no level and runs as before.

The policy and its binding outlive the release that installs them, as the
floor's ConfigMap does: Helm keeps them (`helm.sh/resource-policy: keep`)
on an uninstall and on an upgrade or rollback to a chart that doesn't
render them, so a release reinstalled from a chart before the floor still
meets it. Without the ConfigMap they refuse nothing, and a chart that
renders them again adopts them. And every
gated replica holds while its own level is below the floor
(`below_floor`), which covers a future release's floor over N+1.

Each apiserver reads the ConfigMap through its own cache, so a recorded
floor isn't yet an enforced one. A raise returns only once every
apiserver refuses a dry-run create of the probe ConfigMap
`space-release-floor-probe` one level below the floor, which the same
policy judges against the same cached floor (`FloorStore::enforced`). The
raise reads the apiservers from their own EndpointSlice,
`default/kubernetes`, and asks each at its address (with the
`kubernetes.default.svc` server name its certificate carries), so no
admission path is left unasked; each chart grants its gate `get` on that
slice in a Role in `default`. Only the floor policy's own denial at a
floor at least the one recorded counts (`floor::denial`, the text of the
policy's `messageExpression`, which the contract's `floor_denial` and a
chart test hold together): an RBAC refusal, another admission policy's,
or the floor policy's at a lower floor says nothing about this floor.
Until then the replica holds (`floor_unrecorded`) and reads again, so no
N+1 replica goes ready, and none writes a row the base misreads, before
every apiserver enforces the floor.

A pod creation an apiserver admitted just before it enforced the floor may
still be on its way to storage, so the confirming pod list must come after
every such creation is stored. An apiserver ends every non-watch request
within its request deadline (`--request-timeout`, a minute by default,
which also caps a client's own `timeout`), so a replica waits a fence
(`admission_fence`: the deadline and a margin) past the moment every
apiserver first enforced the floor's level (`fencing`) before that read.
The first replica to see the level enforced records that moment on the
apiserver's clock (the `release-floor-enforced-since` annotation: the
end of the second the apiserver stamped on its write plus everything
that passed since that write was sent, `floor::ServerClock::latest`, so
a slow answer never makes it early), and a later replica waits
only what is left of the fence (`floor::fence_left`), so only the first
rollout after a raise pays it. A raise to a higher level drops the record.
The deadline is the cluster's, not assumed: every gating chart renders
it (`releaseOrder.apiserverRequestTimeoutSeconds`, 60 unless the cluster
sets another, as `SPACE_RELEASE_ORDER_APISERVER_REQUEST_TIMEOUT_SECONDS`,
`contract.apiserver_request_timeout_env`), a chart test holds every gating
pod to a whole number of seconds from 1 to 3600, and a pod without one
refuses to start (`StartRefused::RequestTimeout`). A cluster without the policy never
refuses the probe, so N+1 never goes ready there; the N that N+1 pins
renders it. The contract names that N (`release_n`: its commit and the
digest of the policy it renders); a chart test holds every pin in these
docs to the commit and this tree's policy to the digest, hermetically, and
the pinned commit's policy to the digest wherever it is fetched, and the
KinD lane refuses any other N or any N whose policy has another digest.

The floor comes down only once nothing needs it: N's cluster controller
(the release whose rules drain a rollback), after its own order is met,
deletes it when the floor is at or below level 2, no pair pod or session
runs above 2, no work marked for a newer executor is queued or running,
and no operation row remains, in any state, of a product the base can't
parse (`ecw`; `first_reader` in `release_order.rs` names the first
release that parses each product, so a new product can't be left out):
once the floor is down the base may run, and its admin list or fetch
fails on such a row until retention deletes it. That check reads
`idx_public_operations_product`
(`20261231000002_public_operations_product_index`, which ships in N
first). It reads the floor first and deletes on that version, so a
replica that raises it in between makes the delete fail and the
controller reads again; one that raised it before runs by then, so the
pod list shows it. After that the rollback from N to the base is allowed.
The schema stays at N's through it: N's three migrations only add two
nullable columns and an index the base doesn't read, so the base runs
over them, but the base's migrator refuses a database whose history holds
migrations it doesn't know. So the rollback moves the pair's Deployments
to the base first, without the base's migration Job; once no N pod runs,
N's migrator runs `down` once per N migration, newest first; only then
may the base's migrator run (KinD F14).
Release N+1's rules don't drain, so its controller never clears a floor.

Each chart grants its own gate: the controller chart renders the
controller's Role for what its gate reads and writes (list pods, and the
floor: `get` and `patch`, and `create`; and, in `default`, `get` on the
apiservers' slice), and the api chart the API's. A
grant one chart's gate needs from another chart's Role would be missing
while that chart rolls first, and its replica, held unready, would stall
its own rollout. `test_release_pair_chart.py` resolves each Deployment's
gate grants from its own chart's render in the Kind harness, where each
chart is its own release.

During either rollout an N replica's in-request pause or connect can race
an N+1 replica's shared path on the same sandbox. The row's lifecycle lease
orders them, as two concurrent pause and connect calls race on main, and
every answer is one main gives. N+1 over rows the base or N wrote (actorless
native deletes, no operations for in-request pause and connect) answers as
for any native row.

The kill switch for ECW's inline claims is the native one:
`SPACE_NATIVE_INLINE_MAX_CONCURRENT=0` on every API replica stops every
inline claim, ECW's included, and leaves the operations to the dispatcher;
see [Keyed claim always on](#keyed-claim-always-on).

The upgrade base → N → N+1 (controller first) and the rollback N+1 → N
(API first) ran on KinD, and so did the three wrong orders (base straight
to N+1, the N+1 API before its controller, and the N controller beside a
live N+1 API or a queued wake): each stalled with the old replicas serving
and resumed once the order was right; see
[Mixed versions](#mixed-versions).

## Supersede always on

G12e's `SPACE_DURABLE_SUSPEND_SUPERSEDE_ENABLED` is retired at N+1: a wake
or an implicit wake always supersedes a suspend that recorded its capture,
and the switch, its configuration reader, its off branches (the `503` a
wake got behind an open suspend from the lease, and the requeue that
re-checked it every second) and the KinD charts' `durableSuspendSupersede`
values are deleted. Before the capture, the wake is the typed busy `409`
with `BUSY_RETRY_AFTER`, and a queued wake waits from the queue as busy
without spending its retry budget. The executor's own waits before
dispatch (a wake behind a suspend requested ahead of it, and the reverse)
are unchanged; they apply with the supersede on too.

The release pair stays valid without a reader step. The base already
honors a supersede whatever the switch says (an open whose key is
superseded is refused, a takeover keeps a captured suspend's key, the
reconciler quarantines an expired superseding restore), so N reads
everything N+1 writes, and a rollback to N, whose switch is off by
default, is the documented on-to-off flip: no new supersede opens, and one
already open runs to its end. A memory-drop seal is an open suspend with no
capture, so a wake of a sealed row is now the busy `409` from the gate
(it was the `503`); the substrate's bounded wait on the seal still answers
`503`, and E2B answers are unchanged.

A wake that supersedes the suspend it ran beside records no fence passage
of its own, so the ECW waiter also reads the row: an open `restore` whose
captured epoch is the row's epoch, under the wake's own lease key (the
public operation id), is past the fence. Its timeout is then the
recoverable `502`, as for any wake that got past the fence, not the `503`
of a wake that never did.

## Keyed claim always on

`SPACE_PUBLIC_OPERATION_DISPATCHER_KEYED_CLAIM_ENABLED` is retired at
N+1: the dispatcher always claims keyed, at most one operation per sandbox
under a live claim, under the claim lock. The unkeyed claim, the env read
and its documentation are deleted, and so is the operator step that went
with it (zero `SPACE_NATIVE_INLINE_MAX_CONCURRENT` on every API before
turning the keyed claim off). An inline claim, every product's, admits an
operation only when nothing else on its sandbox is queued or running; it
was sound only while the dispatcher claimed keyed, and the dispatcher now
can't do otherwise, so no switch can break it. An N+1 controller left with
the variable set ignores it.

The only exposure is a base or N controller running with the variable off
beside an N+1 API. Nothing in the deployments this release pair targets sets
it, and the compatibility spec will encode it as a precondition: before
N+1, every controller claims keyed (the default).

ECW's inline pause and connect need only the keyed claim and a free
`SPACE_NATIVE_INLINE_MAX_CONCURRENT` permit; they aren't under native's
`SPACE_NATIVE_INLINE_OPERATIONS_ENABLED` master or its kind allowlist.
That master, off by default, gates native routes that queued for the
dispatcher on main; ECW's pause and connect ran in the request on main, and
running them inline keeps that. `SPACE_NATIVE_INLINE_MAX_CONCURRENT=0` stays
the kill switch for every inline claim.

The lone lease open (pause, resume, stop, kill and the Direct
substrate's opens) stays N's transaction: `BEGIN`, the open, `COMMIT`. Its
deadline is checked after the open has the row, so an open that waited on
a connection or on the row's lock past the caller's deadline rolls back
and lands nothing.

## ECW-only rules that remain

- `in_owner_scope` excludes `ecw` operations from native owner-scoped
  reads. It's product-scoped visibility, the same boundary as the admin
  surface's exclusion (an `ecw` operation has no actor, and federated ECW
  sandboxes have no native owner), not a lifecycle rule.

No ECW-only lifecycle rule remains: connect's wake, a `started` row's
repair and a wake over a running suspend run on the engine and executor
every product uses.

## Evidence

Evidence is kept outside this repository, grouped as follows:

- `gates/`: quick gates (fmt, clippy, nextest on the control plane) for each
  fix, and the full gate (fmt, clippy, the arch check, workspace nextest and
  Bazel).
- `codex/`: Codex review rounds against the base, each finding fixed or
  answered. `round146.txt` (at `0f783d001c`) raised no code defect: its
  P1 asks a maintainer to confirm that N is deployed everywhere and is
  the rollback floor before N+1's unconditional supersede, which is the
  deploy gate's first row and the release-pair process (above), and its
  P2 (scope the pod selectors to a Helm instance) can't arise, because
  the charts' fixed resource names allow one installation per namespace. `round147.txt` (at `9732a85a0c`) raised the same P1 and a P2,
  fixed in `939556fdb6`: with the startup probe on liveness, a read the
  hold never got an answer to stalled the replica for good, so every read
  is bounded and so is the rest of the boot. `round148.txt` (at
  `939556fdb6`) raised a P2, fixed in `f873c738b8`: a connect that
  couldn't read the row again after a refused wake guessed not found from
  the `412`. `round149.txt` (at `f873c738b8`) raised the same P1 and a
  P2 with no code change: an admission or commit that fails answers
  `503` with `Retry-After`, as main's delete does, and a retry joins or
  follows the operation if its commit landed. `round150.txt` (at `3377bdfdd3`) raised two P1s and a P2. The
  controller chart bound the api chart's floor Role, so a controller rolled
  first would hold on a grant only the api chart's new version renders:
  each chart now grants its own gate, and the chart test resolves each
  Deployment's gate grants from its own chart's render. The other P1 takes
  main for the rollback target; the pair's N is the reader release
  (`transmuter/g7-release-n`), which renders the same policy, grants its
  controller the floor and takes it down, so the rollback from N+1 to N
  keeps the policy. The P2 (a dispatching standby counts while a switched-off
  leader still holds the `Lease`) needs the dispatcher switch flipped during
  a rollout and stays a residual. `round151-n.txt` (N at `92021ed034`)
  raised two P1s, fixed on both releases: the floor came down while settled
  rows the base can't parse remained, and a declared single-version run
  skipped the rows as well as the pods. Its P2 (the chart test doesn't
  evaluate the policy's CEL) is covered by the Kind run, whose API server
  evaluates the rendered policy on every move. `round152.txt` (at `9bb5339540`)
  raised two P1s, fixed: the floor's policy judged only Deployment writes,
  so an old ReplicaSet or Deployment scaled back up started a below-floor
  replica (the policy now judges every pair pod's creation, since every
  replica runs in a pod its creation admitted), and a Ready warm standby
  with its dispatcher on counted as the executor while a switched-off
  leader held the `Lease` (the gate now reads the holder). `round153-n.txt`
  (N at `59432f0e9f`) raised a P1, fixed: the apiserver reads the floor
  through a cache, so a recorded floor wasn't yet an enforced one (a raise
  now waits until admission refuses a below-floor probe). Its two P2s are
  fixed too: N's floor clear ran on every replica rather than under the
  `Lease` as every controller loop does, and the smoke runner and stack
  checks waited on `/healthz`, which the API answers while it starts (they
  read `/readyz`, and a chart test holds them to it). `round154.txt` (at
  `ac8056f45e`) raised two P1s, fixed. The pinned N (`b831a755f8`) predated
  the floor policy, so following the upgrade from it would stall N+1's
  controller on a probe nothing refuses: N is now pinned at the N′ head
  that renders it, a chart test holds the pin to one commit everywhere and
  that commit's policy to this tree's, and the KinD lane refuses to run
  any N but the pinned one. And the probe counted any admission policy's
  `403`, so an unrelated policy refusing the probe read as the floor
  enforced: only the floor policy's own denial at the floor counts now.
  `round155-n.txt` (N at `45647ef6a3`) raised two P1s. One apiserver's
  refusal didn't prove another's cache, so the raise now asks every
  apiserver in `default/kubernetes` (fixed). N's clear judged marked work
  against its own level rather than the base's (fixed in N); its premise
  that the base redelivers a superseded suspend is wrong (the base refuses
  an open under a superseded key), and the floor docs that said so are
  corrected.
  `round156.txt` (at `7362da353e`) raised a P1 and a P2, both fixed. The
  api chart granted the API's account `get` on the controller `Lease`, and
  the leader-election smoke ran its refused contender as that account, so
  the contender read the `Lease` and went ready: a gate now reads the
  `Lease` only if it judges executors (the API's), and the smoke's refused
  contender runs as its own account, whose grants are derived from the
  API's live grants minus any `Lease` rule. And the pin test skipped under
  Bazel: the pin and its policy digest are now in the contract, and the
  docs are the test's data. `round157-n.txt` (N at `5a77670403`) raised a
  P1 and a P2, both fixed in N and here: the level label wasn't bound to
  the binary (the level's flag binds it now), and pod updates weren't
  judged (an update that swaps an image or the level is judged now).
  `round158.txt` (at `ca12cdd515`) raised two P1s. A pod creation admitted
  just before the floor took effect could be stored after the confirming
  read: the confirming read now waits out the apiserver's request deadline
  from the moment the floor was first enforced (fixed). The other asks for
  confirmation that N is deployed everywhere and kept as the rollback
  target before this release retires the supersede switch: that is a merge
  prerequisite for a maintainer, not a code change, and stays open until
  one confirms it. `round159-n.txt` (N at `1b0ce13078`) raised a P1 and two
  P2s, fixed in N and here where they apply: Helm now keeps the floor's
  policy and binding, and the liveness-deadline test gives each deadline
  its own socket; the Kubernetes client stays a dependency of every
  control-plane build, since every deployed binary's gate reads its pods.
  `round160.txt` (at `cd8fa28e82`) raised a P1 and a P2, both fixed. The
  fence assumed a minute's request deadline: it is now the deadline the
  gating charts render for their cluster, and a pod without a readable one
  refuses to start. The leader-election smoke applied the refused
  contender's grants in `default` by passing a namespace flag past the
  harness's namespace check: the check now refuses a namespace among the
  arguments, a call names any namespace beyond the smoke's own (only the
  apiserver's `default`), the contender's identity refuses a grant outside
  its two namespaces before anything is applied, and its cleanup deletes
  only there. `round161-n.txt` (N at `059515a036`) raised a P1 and a P2,
  fixed in N and here: the floor policy now holds a pair pod's membership
  while the floor stands, and the service waits for the startup listener
  to stop before it serves. The full gate also found the three service
  binaries reaching the level flag through the storage layer; they reach
  it through their API crate now.
  `round162.txt` (at `563bf50bea`) raised two P1s, both fixed. The
  harness put `-A` before the kubectl subcommand, where kubectl refuses
  it: one function now builds every command line, `-A` after `get`, and a
  test runs both forms through a real kubectl. The contender's namespaces
  left out the sandboxes, where the API's chart also grants its identity:
  they now include them, and a test renders the chart and feeds its grants
  to the contender's identity. `round163-n.txt` (N at `5872c43655`) raised
  a P1 and two P2s, fixed in N and here: the floor binds the level label to
  each member's named service container only, the startup listener owns
  its connections and its stop waits for every one of them, and the
  contract names the level the binaries are built at, held by a unit test
  and by the chart check. `round165-n.txt` (N at `0b39210e7b`) raised a
  P1, fixed in N and here: membership was held by the floor policy, which
  refuses nothing before a floor is recorded, so a pair pod relabelled out
  before the raise ran unseen. Membership is now its own policy with no
  parameter, in force from install, and a raise holds until every
  apiserver refuses its dry-run membership probe with the policy's own
  denial. `round166-n.txt` (N at `bcf664065f`) raised a P1 and a P2, fixed
  in N and here: the label-to-binary binding was the floor policy's too,
  so before a floor a running base pod could take a level label its
  binary doesn't run. The pair policy now holds every invariant that
  needs no floor, the binding included, and the floor policy judges only
  the level against the floor. The rollback past N now takes N's
  migrations down before the base's migrator runs.
  `round167-n.txt` (N at `4c00b0c813`) raised a P1 and two P2s, fixed in
  N and here: the binding now pins the service container's whole command
  and the flag as its first argument, and a floor that isn't an unsigned
  level refuses every judged request. `round168.txt` (at `eb54691bf3`)
  raised two P1s, a P2 and a P3. The first P1 asks that N be confirmed
  deployed everywhere as the rollback target before this ships, which
  is a deployment step the plan already names. The second is fixed: the
  fence's start was the write's server time plus what passed after its
  answer arrived, so a slow answer made it early. Every server-clock
  reading now comes from one helper (`floor::stamped`) that starts the
  local clock before the call is sent, and the fence's start takes the
  latest bound. The P2 is fixed: an expired `Lease` still named its
  holder as an executor; the holder now counts only while the `Lease` is
  live on the apiserver's clock. The P3 is fixed: two patch backups were
  checked in; they are gone, and ports now run with no backups.
  `round169-n.txt` (N at `0042657240`) read the review base `b12a56477b`,
  an unreleased step of N, as a deployed release; the base is
  `907b1f03d0` (`contract.release_base`), whose pair claims no level.
  Both here and in N the chart test now renders every previous release's
  pair charts from the commit itself (the base's and the pinned N's
  here) and holds each Deployment to the binding's admission.
  `round170-n.txt` (N at `74b44b22df`) raised two findings, both
  addressed here and in N. The first asked for identity by what runs: the
  pair policy now judges every pod and Deployment and identifies a member
  by its account and its binaries as well as its label, and the chart
  check holds each rendered pair Deployment to its account and every
  other workload in any render off the pair's accounts and binaries, with
  a mutation per weakened clause. The second: the previous-release check
  read the commits from the checkout, which Bazel's runfiles don't have;
  what each previous release renders of the pair is now declared data
  (`scripts/tests/fixtures/previous_releases.json`, the base's and the
  pinned N's, regenerated on each re-pin) that the check always reads,
  and a second check holds it to each commit's own render wherever the
  checkout has it.
  `round171-n.txt` (N at `7e70ed0391`) and `round171.txt` (at
  `8c998284c8`) asked that the leader-election smoke's contender pods,
  which run the controller's binary, be pods the pair policy admits:
  here and in N they keep the controller's member label, so the release
  gate counts them (never ready, never the holder) under the chart's own
  selector, with no selector override of their own any more, take their
  own `app.kubernetes.io/instance` so neither the Deployment nor its PDB
  selects them, and carry `space.pplx.net/smoke-contender`, which the
  smoke selects them by and keeps out of its view of the healthy
  replicas. A chart check builds each contender from the rendered
  controller Deployment with the smoke's own code and holds it to the
  pair policy and those selectors. Round171-n also asked that a chart's
  `serviceAccount.name` not need a matching policy entry: the pair's
  accounts are now one list, a member may run as any of them, and the
  chart check holds every rendered pair Deployment to that list.
  Round171 also asked that the smoke's kubectl namespace guard take every
  spelling kubectl parses: before `--` it now takes a short option only
  on its own (never `-nother`, `-ojson` or `-wA`) and a namespace flag in
  no form, long ones with a value included. Its other P1 is round158's
  deployment confirmation, a merge prerequisite for a maintainer.
  `round172-n.txt` (N at `c513e9c6da`) asked that the refused
  contender's gate be able to read the floor, which in N the API's
  grants, its identity's source, don't: in both releases the contenders
  now run under the controller's own account, the refused one under a
  copy of every grant the template's ServiceAccount holds but those that
  reach a Lease (a chart test holds the copy to exactly the controller's
  rendered grants, the Lease ones dropped), and the budget one with only
  its election's client pointed away from the apiserver. `round172.txt`
  (at `888dabc167`) asked that a rollback to N keep what this release's
  controllers need to restart while N waits on them to drain: both
  releases now render one grant set for the pair's identities, the
  floor's get, patch, create and delete included, and a chart check holds
  every grant this release renders for them to what the pinned N renders
  (`scripts/tests/fixtures/release_n_grants.json`, regenerated on each
  re-pin and held to the commit's own render where the checkout has it).
  Round172 also asked that the gate not count a Lease holder past its
  renew deadline, since a holder whose renewal hangs stops dispatching
  there while its pod may still read as ready: `live_holder` now counts it
  until the stamped renewal plus the Lease's duration less the election's
  own `RENEW_DEADLINE_MARGIN`, the constant the election stops by.
  `round173-n.txt` (N at `0961a4d867`) raised no P1. Its P2 asked that
  the check of the contender's derived grants run where Bazel runs it: it
  moved to the chart test, whose target declares Helm and the charts, and
  the smoke's kubectl parsing test now has kubectl declared, failing
  rather than skipping under Bazel without it. Its P3 asked that the gate
  read a recorded level as the admission policy does: in both releases
  one `parse_level`, one or more ASCII digits and nothing else, now reads
  both the floor's record and a pod's level label.
  `round173.txt` (at `1eb721e451`) asked that the gate's holder bound
  hold for a renewal the apiserver stamps late in a slow call, since the
  holder's deadline counts from the instant before the call: every call
  that can confirm leadership, renewal or winning acquisition, is now cut
  off at the renew interval, so a stamp lands within that interval of the
  instant the deadline counts from, and the gate counts a holder until
  its stamp plus `acting_past_renewal`, the election's deadline less that
  interval, one function in the election both sides use. The holder's
  evidence is judged against the apiserver's clock after every other
  read, so a holding that ran out while they ran counts for nothing. Its
  P2 asked that a holder whose pod name is over 63 characters still read
  as that pod: the gate now names a pod as the kubelet names its host,
  cut to 63 characters and trimmed of a trailing `-` or `.`. Its other P1
  is round158's deployment confirmation. `round174-n.txt` (N at
  `d5e8875bf4`) asked that the level 2 label not reach the base's pods;
  its base is an intermediate commit of the N branch, not a release: the
  previous releases a deploy or rollback meets are the contract's
  `release_base` and the pinned N, and the chart tests hold both to the
  fixture.
  `round174.txt` (at `2060342c82`) asked that the native recovery smoke
  that kills every API pod with the controller stopped not wait for the
  replacements before it restores the controller, which the gate holds
  until a current controller is Ready: the kill now returns the pods it
  ended, the scenario restores the controller before it awaits their
  replacements, and the recovery control refuses any wait for API
  replicas while it has the controller stopped, so a scenario in that
  order fails at once rather than timing out. Its P2 asked about a
  standby's acquisition the apiserver applies but whose answer is lost:
  the standby's next attempt, within its retry interval, renews as the
  holder and is elected, so the gate's count stands for the holder that
  then dispatches. Its other P1 is round158's deployment confirmation.
  `round175.txt` (at `931d8344e6`) asked that the gate count only a
  holder that confirmed its leadership, since a standby whose winning
  write went unanswered is named on the `Lease` without dispatching: every
  acquisition now stamps a fresh `acquireTime`, the recorded holder's own
  included, only renewals keep it, and the gate counts a holder only once
  the `Lease` is renewed after it was acquired. This also answers
  round174's P2. Its other P1 is round158's deployment confirmation.
  `round145.txt` (at `2331f8e04e`) raised one P1, fixed: the admin API,
  and the shared API with autoscaling off, still rolled with `Recreate`,
  so a held N+1 replica left that surface with none serving; the P2 (a
  controller with its dispatcher switched off reads as an executor) is a
  residual. `round144.txt` (at `51464e4edf`) raised two P1s, fixed: the
  leader-election smoke's contenders couldn't pass the gate (their own
  pod outside the inherited selector, and the whole apiserver taken away
  rather than the election's). `round143.txt` (at `c721d08f0e`) raised one
  P1, fixed: a connected controller session counted as an executor before
  the controller could reach its `Lease`. `round142.txt` (at `1f6862477d`) raised no P1 and two
  P2s, both answered: a connect whose re-read fails answers a wake's `412`
  as not found, as main does, and a requeued or reclaimed wake whose
  restore already superseded the suspend reads as past the fence (both
  answers are retryable; see Residuals). `round141.txt` raised one P1, a
  control plane built without the `kubernetes` feature that never read the
  pods, now fixed by building the reader into every binary. `round134.txt` (at `e67e0c4923`) raised no P1 and two P2s,
  both fixed: the restart check's facts came from separate pool
  connections (now one connection per read), and a TTL test had a 150 ms
  timing margin (it now compares the key's remaining milliseconds).
  `round133.txt` (at `faec8f0e2a`) raised two P1s, both removed
  by construction rather than patched: a one-statement lease open lost
  the deadline check its transaction made after a row-lock wait (the open
  is N's transaction again), and ECW's inline claims relied on the
  dispatcher's keyed claim through an operator step alone (the keyed
  claim can no longer be turned off). `round132.txt` cleared the two P1s
  of `round131.txt` (at `b7e960e782`), which were answered above: that the reader release ship and settle
  before N+1 (it is release N, deployed first), and that a database
  outage can hide a connected older controller from the gate (the
  accepted absence-as-compatible gap). `round127.txt` (at `d145c0d1f9`)
  asked that N+1 gate its `ecw` writes until compatible readers are
  deployed; the startup order gate now enforces that order.
  `round126.txt` also asked to keep the supersede switch, which this
  release retires by decision.
- `perf/perf-run-12292031/`: the ECW A/B against `907b1f03d0` at the final
  head, with native wake, and `perf/nw-run-12292256/`: the native-wake
  rerun. `perf/perf-run-12281757/` is the earlier A/B against `e499e261de`.
- `gates/g7-full-f873c738b8.out`: the full gate at the last code change
  (the commit after it changes a comment and docs), with
  `g7-full-939556fdb6.out`, `g7-full-9732a85a0c.out` and
  `g7-full-0f783d001c.out` before it; `robustness/g7-plan-f873c738b8.log`
  replays the robustness suites there (18/18) and
  `robustness/g7-spec-f873c738b8.log` the release spec.
- `gates/g7-full-release-order-final.out`: the full gate at the N+1 head
  `b7e960e782`; `gates/g7-full-supersede-on-single-open.out` at
  `d145c0d1f9`, `gates/g7-full-7a425e3538.out` before it, and
  `gates/g7-full-run25-88604b.out` with the switches retired.
- `kind/devbox/b7e960e782-order/`: the release pair on KinD at the N+1 head
  `b7e960e782` with N `ee27a27fb4` (`all13b.out`: the N+1 tests, the mixed
  run and the wrong orders; `orderC.out`: the rollback case rerun; per-step
  logs in `g7logs/`).
- `kind/devbox/d145c0d1f9-pair/`: the release pair on KinD at the N+1 head
  `d145c0d1f9` (`all12.out`, with per-step logs in `logs.tgz`).
- `kind/devbox/7a425e3538-pair/`: the release pair on KinD (`all11.out` at
  the N+1 head `7a425e3538`, `all10-9283.out` at `92837914d0`, with
  per-step logs): the uniform N+1 matrix, the wake/delete/suspend scenario
  suite and the mixed-version run base → N → N+1 → N.
- `kind/devbox/88604b-final/`: the earlier KinD matrix (`matrix-88604b.out`: the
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

The last runs cover both substrate lanes. In both, the API, the admin API
and the controller run as pods; the Direct lane sets
`SPACE_K8S_CONTROL_PLANE=false`, so only the gate's pod reader, not a
substrate, lists pods there.

| | Kubernetes lane, at `51464e4edf` | Direct lane, at `0f783d001c` and `9732a85a0c` |
| --- | --- | --- |
| Evidence | `kind/devbox/51464e4edf-podsonly/` | `kind/devbox/0f783d001c-direct/` |
| Bring-up | base → N → N+1, controller first | the same, every `up` clean |
| Pod reader | the substrate's and the gate's | the gate's alone: `list pods` granted to `space-api` and `space-cluster-controller`, pods labelled at level 2 (N) and 3 (N+1), none on the base |
| Correct order | passed; scenario suite 32/32, ECW and files/exec smokes, SDK, reconnect-restore loops | passed; SDK with N+1 |
| A: N+1 over the base | held, then started once fixed | held ("runs a release this one can't run beside"), then started |
| B: the API before its controller | held, then started | held ("no space-cluster-controller@3 is ready"), started 36–42 s after the controller |
| C: rollback, N controller beside N+1 work | held, then started | held ("roll the API back before the controller"), started once the API was N |
| D: a wrong order through a Postgres restart | held, then started | held as B, started 20–24 s after the fix |
| Serving while held | the SDK passed in every held window | the same; with each release's own API strategy applied (`relimg`), the old admin and API replicas stayed Ready while the N+1 ones held |
| A hold past the old startup budget | not run | at `9732a85a0c`: the N+1 APIs held 279 s in one process (no restart), then started once the controller was N+1 |

The Kubernetes-lane run predates two changes: every API Deployment's
rolling strategy (its live admin API still `Recreate`d, as the harness
carried only images, env and labels until `relimg` applied each release's
strategy) and the startup probe on liveness, so held API replicas there
were restarted at the startup budget and then held again.

At the N+1 head `1f6862477d` (`kind/devbox/1f6862477d-posev/all14.out`,
per-step logs in `g7logs.tgz`) a fresh N+1 install started every service
in 2 s; the stack went base → N → N+1, controller first, and the wake,
delete and suspend scenario suite (32/32), the three ECW smokes, the
seven files/exec smokes, the SDK suite and the reconnect-restore loop
passed. Every wrong order held and then cleared once fixed: N+1 straight
over the base (A), the N+1 API before its controller (B), the N controller
beside a queued wake (C), the N+1 API inside a Postgres restart, held by
"no space-cluster-controller@3 runs" with no connected controller session
to prove one (D), the N controller with a marked wake queued, through a
kill of every N+1 controller (E), a marked wake left queued on N while an
unmarked one ran (F), and a base-labelled API pod that never connects (G).

At the N+1 head `b7e960e782` (`kind/devbox/b7e960e782-order/all13b.out`;
the stack brought up base → N → N+1, controller first) the wake, delete and
suspend scenario suite (32/32), the three ECW smokes, the seven files/exec smokes,
the SDK suite and the reconnect-restore loop (3/3) passed.

At `d145c0d1f9` (`kind/devbox/d145c0d1f9-pair/all12.out`;
supersede always on, no switch on any deployment) the stack came up clean,
the wake, delete and suspend scenario suite passed 32/32, and the three ECW
smokes, the seven files/exec smokes, the SDK suite and the
reconnect-restore loop (3/3) passed.

At the previous N+1 head `7a425e3538` (`kind/devbox/7a425e3538-pair/all11.out`; the
commit after it edits docs) the stack came up clean, the wake, delete and
suspend scenario suite (native and ECW, wake during suspend included)
passed 32/32 with supersede on and off, and supersede on and off each
passed the three ECW smokes, the seven files/exec smokes, the SDK suite and
the reconnect-restore loop. `92837914d0` (`all10-9283.out`) passed the same.

Earlier, with the switches gone, supersede on and off each ran the three ECW smokes,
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

At `b7e960e782` with N `ee27a27fb4` (`kind/devbox/b7e960e782-order/`) the
sequence below ran with the startup order gate: base prepared and N used;
N prepared and the N+1 controller, then N+1 everywhere, used; N+1 prepared
and the rollback (API to N, a drain of one 5 s poll, then the controller to
N) used. Every cross-row step, the SDK suite and the reconnect loop passed
at every step, and no replica logged a reader error.

The wrong orders then ran on the same stack, each with the SDK suite
against the replicas still serving:

| Wrong order | Held replicas and the logged reason | SDK while held | Fix | After the fix |
|---|---|---|---|---|
| base everywhere, then N+1 straight over it | the N+1 controller, API and admin API, on `space-api@1` and `space-cluster-controller@1`; base replicas serve | pass | N everywhere, then the N+1 controller, then the API | every rollout completes, SDK passes |
| N everywhere, then the N+1 API first | the N+1 API and admin API, on `space-cluster-controller@2`; N replicas serve | pass | roll the N+1 controller | the held API replicas log "release order met" (36–42 s), SDK passes |
| N+1 everywhere, then the N controller, with a wake queued | the N controller, on the newer `@3` API sessions; the N+1 controllers keep leading | pass | the API back to N: still held, now on "1 wakes or resumes ... queued or running"; then the wake ends | the controller starts 2 s after the wake ends, SDK passes |

Held replicas logged every 30 s with the wait so far. The rollback case's
first run (`all13b.out`) never ended its queued wake (the script's cancel
named a malformed id), and the controller held for its full rollout
deadline as it should; `orderC.out` is the rerun. An in-place bring-up over
a live N, which rolls the API first, stalled the same way (seen live, not
archived): the N+1 API kept restarting through its startup probe while
the N replicas served.

At `d145c0d1f9` (`kind/devbox/d145c0d1f9-pair/`) the same sequence ran with
N at its default (supersede off) and N+1 always on, the flip a real rollout
makes: base prepared and N used; N prepared and the N+1 controller, then
N+1 everywhere, used; N+1 prepared and the rollback (API to N, a drain of
one 5 s poll, then the controller to N) used. Every cross-row step, the SDK
suite and the reconnect loop passed at every step, the N steps after the
rollback included, and no replica logged a reader error. The only failed
`ecw` or native suspends were the ones a wake superseded (`conflict`, "a
wake superseded the suspend").

Earlier, the release pair ran on KinD with supersede on
(`kind/devbox/7a425e3538-pair/`): base `907b1f03d0` prepared sandboxes and
N `9cf337a499` used them; N prepared and the N+1 controller, then N+1
everywhere, used them; N+1 prepared and the rollback (API to N, a drain
until no wake or resume was queued or running, then the controller to N)
used them. Every cross-row step passed at both N+1 cuts, and so did the
SDK suite at each step (base under N, N controller first, N, N+1
controller, N+1, N API over the N+1 controller, N). N+1 wrote `ecw`
deletes, suspends and wakes, and N read them; the drain took one 5 s poll,
and no replica logged a reader error. The reconnect loop passed on every
N+1 step. At `7a425e3538` its second iteration on N after the rollback
(both N API steps) got the `503` "sandbox runtime is not currently
reachable" that the base's in-request connect gets in the earlier
switch-off runs; N keeps that path, and `92837914d0`'s identical N steps
passed.

Before the pair split, both directions ran with the base images being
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

Production code at N+1, as measured at the cut whose N was `b831a755f8` (tests, docs and snapshots excluded; the floor and gate fixes since are not counted here):

| Against | Files | Lines |
|---|---|---|
| main `a229e69e8f` | 442 | +32893/−11804 (net +21089) |
| base `907b1f03d0` | 90 | +5645/−1154 (net +4491) |
| release N `b831a755f8` | 77 | +4679/−1607 (net +3072) |
| the previous N+1 head `0ce7f46a0b` | 32 | +899/−451 (net +448) |

Against the previous N+1 head, the Tiltfile and launcher reading the
spec's order file, the internal API in that order, an 8 MiB stack for
Bazel's Rust tests, one `requires_level` mark for the work an older
executor can't run (its `ecw` operations too), holding on a release
level that can't be read, one claimable predicate for the claim's
scans and its lock step, the controller's rolling strategy at every
replica count, settling a wake from the row as it reads after its
upload lookup, the API's hold on a Ready controller pod at its
level, raising a queued marked row a join takes, the pods reader in every
build, the row's proof of a superseding wake's fence, the refusal to
start without pod evidence (and the sessions-only evidence, restart
window and confirm gap it deletes), the election contenders' selector and
`Lease`-only apiserver hook, every API Deployment's rolling strategy, the
startup listener with the startup probe on liveness and the bounds on each
read and on the boot, and the connect's answer when it can't read the row
again add 448 production lines, and tests +710/−196. Release N
`b831a755f8` is +1464/−45 production lines over the base (net +1419: the
readers, the ecw caller attribution, the connect, resume and pause holds,
the repair wake, the two new columns, the claim filter and the startup
order gate with its pod evidence and its refusal without it, the Bazel
test stack), +101/−19 over the earlier N `b12a56477b` and +720/−93 over
`ee27a27fb4`. Tests against the base are +1185/−3. The charts count as production lines here.

Moving supersede into the engine was a net reduction of 535 production
lines against the switch-free head: it deletes the in-request connect wake, the
controller's `connect_wake` and `settle_connect_suspend`,
`SUSPEND_FINALIZING_WAIT`, `reconnect_hold.rs` and the pinned-upload
settle, and adds the engine's claim rule beside a running suspend and the
dispatcher's matching key exception, the `repair` flag and the waiter's
in-progress answer under a suspend.

## Residuals

- A connect waits out joiner retries and lock contention rather than
  failing fast.
- The in-place proof's wait applies to native resume too.
- A wake behind a suspend that hasn't recorded its capture waits from the
  queue, polling the lease at most `LIFECYCLE_OPERATION_OPEN_POLL` (2 s)
  apart; once the capture is recorded it supersedes the suspend. Its retry
  budget isn't spent.
- A wake claimed beside a running suspend holds an execution slot while the
  lease refuses it and it requeues.
- System wakes skip the connect settle.
- A suspend that lands after the connect read the row can queue the wake.
- The joined stamp is best-effort: `SKIP LOCKED` plus a teardown fence
  within 2 s.
- The full gate (fmt, clippy, the arch check and both Bazel targets pass;
  12239 of 12247 nextest tests pass) has 8 nextest failures, all node-side
  tests that need a host this devbox lacks (7 `cloud_hypervisor` socket
  tests and `ext4_rootfs_grows_without_a_block_device`); no G7 crate is among them.
- Requeues from executors older than N+1 lack `refused_before_dispatch`,
  so they are never cancelled by the owner and are observed to the end;
  the component order above keeps them from an N+1 waiter. An ambiguous
  bare 429 waits to the budget.
- A wake joins an open wake of either kind.
- A gone resident is decided on the row's word.
- A joiner's failed reconnect isn't counted in the reconnect metric.
- The engine's inline "queued" answer is removed; a waiter reads the row.
- The controller re-settles started rows.
- The sweep rotation is per process.
- The waiter's poll backoff adds up to 250 ms.
- ECW lifecycle operations show in native sandbox event streams. The stream
  is authorized by access to the sandbox, not by operation ownership, and
  actorless ECW deletes already showed there.
- Dedicated tests for the woken-connect repair and for overtaken refusals
  are limited.
- Each connect and resume makes one extra queue query and one extra row
  read for the pending-suspend hold, and on N each ECW pause for the
  pending-wake hold.
- The client concurrency slot is request-scoped: a connect that outlasts its
  wait releases its slot while the durable wake may still run. Activations
  stay bounded by the cluster activation budget and the node's activation
  limiter.
- The hold counts every active suspend on the sandbox, of any product, so
  a pause recorded after the connect started can extend its wait, up to
  the budget.
- An ambiguous commit (the store's answer lost) is answered as not
  accepted, and a retry joins the wake if it was recorded.
- A rollback's N controller holds until N+1's marked wakes and resumes
  drain, and only an N+1 controller runs them or ages them out (the
  operation deadline runs in the leading controller's dispatcher). Under
  the rolling update the old ReplicaSet recreates a killed N+1 controller
  pod, which drains them; if every N+1 controller is removed outright, the
  marked work stays queued, unclaimed by N, and the N controller holds
  (the safe outcome) until an N+1 controller runs again.
- A wake's superseding restore is proved from the sandbox row under the
  wake's lease key, not per claim generation, so a wake requeued or
  reclaimed after its restore opened reads as past the fence and its
  timeout answers the recoverable `502` rather than the in-progress `503`.
  Both are retryable, and the restore it reads is the one the next attempt
  continues.
- With every N+1 controller's dispatcher switched off, or while the
  `Lease` holder isn't a dispatching N+1 controller, an N+1 API replica
  that starts then holds (no dispatching controller at its level); the replicas already serving keep serving. That is the switch
  stopping all operation execution, as documented, now also read by the
  gate.
- The rollback floor can't stop what admission doesn't see. A pod that
  puts its level's flag on a container other than the one running the
  pair binary isn't told apart; no chart renders one. A bare process isn't
  covered either; it already needs a declared single-version run. The
  probe asks every apiserver the `default/kubernetes` slice lists, so an
  apiserver missing from that slice (a misconfigured control plane) isn't
  asked. A policy removed after the floor was recorded isn't noticed. N's API runs no
  gate (its rules hold on nothing), so only the policy covers its pods.
- A bare-process API or controller of N+1 (or N's controller) now needs
  `SPACE_RELEASE_ORDER_SINGLE_VERSION=true` to start; without it the
  process refuses, by design, since outside a pod it can't prove which
  releases run beside it.

## E2B answers

Every E2B answer is main's, now chosen by shared admission. Wire tests pin
the corners where that took care:

- Timeout and refresh on a row with an accepted delete proceed as on main
  (the check reads the node-observed view, which carries no lease), and so
  do they on a legacy `created` row; connect answers the `created` row 412,
  as on main (`timeout_and_refresh_answer_accepted_deletes_and_created_rows_as_main`,
  which passes on `907b1f03d0` too).
- A shared connect whose wake is refused reads the row again and answers
  from it, as main's wake answers from its own read of the row (not found
  for a stopped row). When that read fails or runs out of the connect's
  budget, it answers the read's failure (a database error, or `503`
  "connect deadline elapsed"), as main does when its read fails, rather
  than guessing from the refusal: a stopped row and a row missing its
  restore context both refuse as invalid (`412`), so a guessed not found
  would tell a client that an existing sandbox is gone (Codex
  `round148.txt`).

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
