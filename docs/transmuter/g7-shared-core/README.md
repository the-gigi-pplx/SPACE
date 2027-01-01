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
  G12e's lease-level supersede decides, unchanged: with
  `SPACE_DURABLE_SUSPEND_SUPERSEDE_ENABLED` on, the wake supersedes a
  suspend that recorded its capture; off, or before the capture, the wake
  is refused as the suspend in flight and requeued without spending its
  retry budget, so it waits out the suspend from the queue. A suspend that
  is queued, or running without having opened its lease, still holds the
  wake (`suspends_ahead`). Native `:wake` and ECW connect take the same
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
  retry joins it), not 502: the waiter tells a wake requeued only to wait
  (`waited_out`) from one that ran, and reads the row (`under_suspend`,
  within 500 ms) to confirm a suspend still holds it.
- Refused operations are typed. A controller refusal before dispatch (busy,
  or a 429 that is a cluster admission rejection, live cap refusal or
  refused-before-start) records `refused_before_dispatch`. Only such a
  refusal, with no earlier attempt that may have dispatched, lets the
  waiting owner cancel the operation rather than wait to its budget.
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
| A suspend still finalizing (supersede off) | 503 in progress, `Retry-After: 1`; a retry joins the wake |
| An operation that outlasts the wait | it keeps running; a retry joins it (`Retry-After: 1`) |
| A connect wake that loses the route publication race | requeued and retried within the request, 200 (the in-request wake answered a paced 503) |
| A connect to a `started` row whose runtime is down | the repairing wake runs as an operation; 200 as before |

Additive JSON fields on operation payloads and errors: causes
`rate_limited`, `node_rpc_timeout`, `convergence_timeout`, `lock_contended`,
`lifecycle_busy`, `unavailable` and `internal`, plus `message`,
`retry_after_secs`, `client_id`, `metric_client_id`, `metric_client_class`
and `refused_before_dispatch`.

## Release pair

The branch is two releases, deployed in order:

- N (`READERS_SHA`) reads everything N+1 writes and writes nothing new. It
  is the base's behavior plus readers: `ApiProduct::Ecw` parses (`ecw`), so
  a dispatcher's claim and an admin list read `ecw` rows; the lifecycle
  payload reads `client_id`, `metric_client_id`, `metric_client_class` and
  `repair` (absent keys re-encode byte-identically), and a `repair` wake
  runs the controller's wake on a `started` row as N+1's executor does;
  tenant deadlines cover
  `ecw` operations; and `in_owner_scope` excludes them from native
  owner-scoped reads. ECW pause and connect still run in the request; a
  pause holds while a wake on the sandbox is queued or running, so it lands
  after a connect N+1 queued.
- N+1 (`WRITERS_SHA`) is the shared core: ECW routes record `ecw`
  operations with the new payload keys, and wakes run beside running
  suspends.

Deploy order: N everywhere (cluster controller and every API replica),
then N+1. N+1's API may start only once no replica of the base or earlier
remains, because those can't parse an `ecw` row: an old dispatcher's claim
fails, and rolls back the whole tick, when any claimed row is `ecw`, and an
old executor's `deny_unknown_fields` rejects the new payload keys.
Within each release the order of controller and API doesn't matter.

Rollback: N+1 to N at any time, API first, then the cluster controller,
for the same reason. N+1 marks every operation N's executor can't run
correctly with its level (`requires_level`): a wake or resume, of any
product, since N doesn't settle a pending suspend before a user's wake
or resume, and every `ecw` operation, since N doesn't record the typed
refusal N+1's waiter answers from. N's dispatchers leave marked rows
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
`ecw` rows aged out of an admin list page, and the rollback floor down.

### Rollback floor

N+1 records N (level 2) as its rollback floor in the ConfigMap
`space-release-floor` in the pair's namespace before any N+1 replica goes
ready. This release reads and clears it (`release_order/floor.rs`) and
never writes one.

- The api chart renders the floor's `ValidatingAdmissionPolicy`
  (`templates/release-floor.yaml`, `failurePolicy: Fail`, the ConfigMap as
  its parameter), the same policy N+1 renders, so it stays in place across
  the rollback from N+1 to N. It refuses any pair Deployment whose pod
  template moves to a reader level below the floor: the rollback from N to
  the base while the floor stands. A template that keeps its level is
  never refused, and without the ConfigMap nothing is.
- N's cluster controller holds while its own level is below a recorded
  floor (`below_floor`), which only a later release's floor could be.
- After its order is met, the N controller that holds the `Lease` checks every 30 s
  (`clear_floor_once_unneeded`) and deletes the floor, on the version it
  read, once it is at or below level 2, no pair pod or session runs above
  2, no work marked for any executor above the base's level is queued or
  running (the base, which the delete lets run again, is what the check
  judges, so work marked for N's own level counts too), and no
  operation row remains, in any state, of a product the base can't parse
  (`ecw`; `first_reader` names the first release that parses each
  product, so a new one can't be left out). Once the floor is down the
  base may run, and its admin list or fetch fails on such a row until
  retention deletes it. That check reads `idx_public_operations_product`
  (`20261231000002_public_operations_product_index`). A raise in between
  changes the version and fails the delete. From then on the rollback to
  the base is allowed. The schema stays at N's through it: N's three
  migrations only add two nullable columns and an index, none of which
  the base reads, so the base runs over them, but the base's migrator
  refuses a database whose history holds migrations it doesn't know. So
  the rollback moves the pair's Deployments to the base first, without the
  base's migration Job; once no N pod runs, N's migrator runs `down` once
  per N migration, newest first; only then may the base's migrator run.
  The KinD lanes take this path (F14: the base's migrator refused before
  the downs and clean after, then N's `up` forward again).
- The api chart's admission policy refuses every pair pod created below
  the floor (a rolled-back Deployment, an old ReplicaSet scaled up), any
  pair Deployment whose template moves below it, and N+1's dry-run probe
  ConfigMap (`space-release-floor-probe`) below it, by which N+1 learns
  that every apiserver enforces a floor it recorded (N+1 asks each one at
  its address, and counts only this policy's own denial at the floor,
  `contract.floor_denial`, which a chart test holds the policy's message
  to); N renders the same policy, since N+1's controller can roll out
  beside N's api chart.
- Membership of the pair is fixed whether or not a floor is recorded: the
  api chart's second, param-less pair policy (`release-membership`)
  judges an update by its old object as well as its new one, and refuses
  one that moves a pod or Deployment into or out of the pair, so a running
  pair pod can't leave the pods N+1 counts. It knows a member by what it
  runs, not only by its label: every pod and Deployment in the namespace
  is judged, and one that runs as one of the pair's ServiceAccounts
  (`releaseFloor.serviceAccounts`, which hold the pair's grants) or runs a
  member's binary in any container, init containers and wrappers
  included, must be labelled as a member and run a binary only as its
  service container's whole command. It always refuses its own
  dry-run probe (`contract.membership_probe`, with
  `contract.membership_denial`), by which N+1 learns it is in force.
- A pod's level is its label, and the label is bound to the binary the pod
  runs: each pair chart starts its binary with the level's flag
  (`--reader-level=<level>`, `release::READER_LEVEL_FLAG`, named once per
  template beside the label), a binary refuses a flag that isn't its own
  level's (`release::running_at`, before it does anything else), and the
  base binary, which predates the flag, exits on it as an unknown
  argument. The pair policy, with no floor needed, refuses any creation or
  update of a labelled pod or template whose service container doesn't
  run the member's binary as its whole command
  (`releaseFloor.serviceCommands`) with its level's flag first, so no
  wrapper can drop the flag, and the floor policy judges again, against the
  floor, a pod whose update swaps an image or the level label (a status,
  finalizer or owner update isn't judged). So an image-only rollback (`kubectl set image`,
  or an in-place pod update) to the base under a chart at or above the
  floor admits a pod whose binary never starts; `maxUnavailable: 0` keeps
  the old replicas serving, and nothing the base misreads is read.
- The policy and its binding outlive the release that installs them, as
  the floor's ConfigMap does: Helm keeps them (`helm.sh/resource-policy:
  keep`) on an uninstall and on an upgrade or rollback to a chart that
  doesn't render them, so a release reinstalled from a chart before the
  floor still meets it. Without the ConfigMap they refuse nothing, and a
  chart that renders them again adopts them.
- The controller chart grants its own controller what its gate reads and
  writes (list pods, and the floor: `get` and `delete`), in a Role of its
  own, so the controller never waits on a grant only the api chart's new
  version renders; N's API doesn't gate and has no access.
- Outside a pod, `SPACE_RELEASE_ORDER_SINGLE_VERSION` stands in for the
  pod list only: a declared controller still reads the sessions and the
  rows, so one started on a database N+1 used waits out N+1's marked
  work.
  `scripts/tests/test_release_pair_chart.py` holds every render, the Kind
  harness's and the deployable umbrella's, to the grants and the policy
  the release's rules need (`bazel/systemtest/release_order.json`'s
  `contract`, which the release-order tests derive from the rules).

The API's startup probe reads `/healthz`, which the process answers from
its bind (`answer_while_starting`), and a replica whose pod cache doesn't
warm within `BOOT_BUDGET` exits to be restarted, as in N+1. Every pair
Deployment rolls with `maxUnavailable: 0`; the admin API's `Recreate` is
gone.

During either rollout an N replica's in-request pause or connect can race
an N+1 replica's shared path on the same sandbox. The row's lifecycle lease
orders them, as two concurrent pause and connect calls race on main, and
every answer is one main gives. N+1 over rows the base or N wrote (actorless
native deletes, no operations for in-request pause and connect) answers as
for any native row.

The kill switch for ECW's inline claims is the native one:
`SPACE_NATIVE_INLINE_MAX_CONCURRENT=0` on every API replica stops every
inline claim, ECW's included, and leaves the operations to the dispatcher.

The upgrade base → N → N+1 and the rollback N+1 → N ran on KinD; see
[Mixed versions](#mixed-versions).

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
  answered. `round150.txt` (N+1 at `3377bdfdd3`) raised two P1s and a P2. The
  controller chart bound the api chart's floor Role, so a controller rolled
  first would hold on a grant only the api chart's new version renders:
  each chart now grants its own gate, and the chart test resolves each
  Deployment's gate grants from its own chart's render. The other P1 takes
  main for the rollback target; the pair's N is the reader release
  (`transmuter/g7-release-n`), which renders the same policy, grants its
  controller the floor and takes it down, so the rollback from N+1 to N
  keeps the policy. The P2 (a dispatching standby counts while a switched-off
  leader still holds the `Lease`) needs the dispatcher switch flipped during
  a rollout and stays a residual. `round151-n.txt` (at `92021ed034`)
  raised two P1s, fixed on both releases: the floor came down while settled
  rows the base can't parse remained, and a declared single-version run
  skipped the rows as well as the pods. Its P2 (the chart test doesn't
  evaluate the policy's CEL) is covered by the Kind run, whose API server
  evaluates the rendered policy on every move. `round152.txt` (N+1 at `9bb5339540`)
  raised two P1s, fixed: the floor's policy judged only Deployment writes,
  so an old ReplicaSet or Deployment scaled back up started a below-floor
  replica (the policy now judges every pair pod's creation, since every
  replica runs in a pod its creation admitted), and a Ready warm standby
  with its dispatcher on counted as the executor while a switched-off
  leader held the `Lease` (the gate now reads the holder). `round153-n.txt`
  (at `59432f0e9f`) raised a P1, fixed: the apiserver reads the floor
  through a cache, so a recorded floor wasn't yet an enforced one (a raise
  now waits until admission refuses a below-floor probe). Its two P2s are
  fixed too: N's floor clear ran on every replica rather than under the
  `Lease` as every controller loop does, and the smoke runner and stack
  checks waited on `/healthz`, which the API answers while it starts (they
  read `/readyz`, and a chart test holds them to it). `round155-n.txt` (at
  `45647ef6a3`) raised two P1s. The floor clear judged marked work
  against N's own level rather than the base's, which the clear lets run
  again; it now counts all work marked above the base (fixed, with a
  PostgreSQL case). Its premise, that a base executor redelivers a
  suspend a wake superseded, doesn't hold: the base already refuses an
  open under a superseded suspend's key (`Acquired::Superseded`,
  `a_superseded_suspends_key_never_opens_again` at the base), and the
  floor docs that said otherwise are corrected (the floor exists because
  the base has no `requires_level` claim filter and can't parse `ecw`).
  Its second P1, that one apiserver's refusal of the probe doesn't prove
  another's cache, is fixed in N+1, whose raise asks every apiserver.
  `round157-n.txt` (at `5a77670403`) raised a P1 and a P2, both fixed. The
  policy trusted the level label, which the chart renders apart from the
  image, so an image-only rollback to the base passed as level 2: the label
  is now bound to the binary by the level's flag, which the base binary
  refuses and every later binary checks against its own level. And a pod
  updated in place wasn't judged: an update that swaps an image or the
  level is judged as a creation.
  `round159-n.txt` (at `1b0ce13078`) raised a P1 and two P2s. The policy
  and its binding were ordinary Helm resources, so an uninstall and a
  reinstall from a chart before the floor left the floor unenforced: Helm
  now keeps them (fixed). The liveness-deadline test shared a socket
  between two startup handles, so which answered was the scheduler's
  choice: each deadline now has its own socket (fixed). The control plane
  depends on the Kubernetes client in every build, not only under the
  `kubernetes` feature: kept, since every deployed binary of either
  substrate runs in a pod its gate must read, and a build without the
  client would be one whose gate can only refuse.
  `round161-n.txt` (at `059515a036`) raised a P1 and a P2, both fixed. The
  policy matched a pod by its new name label only, so relabelling a running
  pair pod out of the pair dropped it from the pods the floor counts: the
  policy now also matches an update whose old object is a pair member, and
  refuses any change of membership while the floor stands. The startup
  listener's handoff let a request reach it after readiness: the service
  now waits for the startup listener to stop and drop its connections
  before it serves. The full gate on `059515a036` also found the three
  service binaries depending on the storage layer for the level flag: they
  now reach it through their API crate, and the per-change checks run the
  architecture check too.
  `round163-n.txt` (at `5872c43655`) raised a P1 and two P2s, all fixed.
  The policy took the level flag from any container, so a sidecar could
  carry it while the service ran a binary from before the levels: the
  chart now names each pair member's service container
  (`releaseFloor.serviceContainers`) and the policy binds the label to
  that container's flag only. The startup listener's stop aborted the
  server but not its connections: it now runs its own accept loop, owns
  every connection as a task, answers each once and closes it, and stop
  returns only once every connection is answered within its budget or
  dropped. The chart's level was never compared with the level the
  binaries are built at: the contract now names it, a unit test holds it
  to the compiled level, and the chart check holds every pair label to it.
  `round165-n.txt` (at `0b39210e7b`) raised a P1, fixed. Membership was
  held by the floor policy, which reads the floor and so refuses nothing
  before one is recorded: a pair pod relabelled out of the pair before the
  raise ran on unseen by the gate. Membership is now its own policy, with
  no parameter, in force from the moment this chart installs it, and it
  always refuses a dry-run membership probe, so the release that records
  the floor can learn that every apiserver enforces it. The floor policy
  judges a pair object as it is.
  `round166-n.txt` (at `bcf664065f`) raised a P1 and a P2, both fixed. The
  label-to-binary binding was the floor policy's too, so before a floor a
  running base pod could take a level label its binary doesn't run. Every
  pair invariant that needs no floor is now the param-less pair policy's:
  each pair pod or template, created or updated, that carries a level
  label must start its service container with that level's flag, and the
  floor policy judges only the level against the floor. An unlabelled pod
  still runs, as the oldest release. The P2: the rollback past N left the
  base's migrator facing N's migrations; the rollback procedure above now
  takes N's `down` steps before the base's migrator runs, and the KinD
  lanes take that path.
  `round167-n.txt` (at `4c00b0c813`) raised a P1 and two P2s, all fixed.
  The binding read the service container's arguments but not its
  command, so a wrapper could start an older binary without the flag:
  the container's whole command must now be the member's binary, with the
  flag its first argument, and the chart check holds every rendered
  Deployment to both. A floor that isn't an unsigned level (`-1`) let
  every pod through where the gate reads it as unreadable: the floor
  policy now refuses every judged request beside such a floor, as the
  gate holds. And the chart check now pins the floor's predicate itself,
  with mutations for one that always allows and one that reads a negative
  floor; `kind/cel-<sha>/` drives both policies on a real apiserver.
  `round169-n.txt` (at `0042657240`) raised a P1, answered: it reads the
  review base `b12a56477b` as a deployed release whose Deployments claim
  level 2 without the flag. That commit is an unreleased step of N
  itself; the release N is deployed over is `907b1f03d0`
  (`contract.release_base`), whose pair Deployments claim no level and
  so are the oldest release, which the binding admits. The chart test now
  renders every previous release's pair charts from the commit itself and
  holds each Deployment to the binding's admission (the base's here, the
  base's and N's in N+1), so a previous release the policy would refuse
  fails the gate; pointed at `b12a56477b` it refuses all four.
  `round170-n.txt` (at `74b44b22df`) raised two findings, both addressed.
  The first asked for identity by what runs: the pair policy now judges
  every pod and Deployment and identifies a member by its account and its
  binaries as well as its label, and the chart check holds each rendered
  pair Deployment to its account and every other workload in any render
  off the pair's accounts and binaries, with a mutation per weakened
  clause. The second: the previous-release check read the commit from the checkout, which Bazel's
  runfiles don't have, so it always skipped there. What each previous
  release renders of the pair is now declared data
  (`scripts/tests/fixtures/previous_releases.json`, regenerated on each
  re-pin) that the check always reads, and a second check holds the
  fixture to the commit's own render wherever the checkout has it.
  `kind/cel-ident-n/` drives the new cases on a real apiserver.
  `round171-n.txt` (at `7e70ed0391`) raised two findings, both addressed.
  The first asked that the leader-election smoke's contender pods, which
  run the controller's binary, be pods the pair policy admits: they now
  keep the controller's member label, so the release gate counts them
  (never ready, never the holder), take their own
  `app.kubernetes.io/instance` so neither the Deployment nor its PDB
  selects them, and carry `space.pplx.net/smoke-contender`, which the
  smoke selects them by and keeps out of its view of the healthy
  replicas. A chart check builds each contender from the rendered
  controller Deployment with the smoke's own code and holds it to the
  pair policy and those selectors. The second asked that a chart's
  `serviceAccount.name` not need a matching policy entry: the pair's
  accounts are now one list, a member may run as any of them, and the
  chart check holds every rendered pair Deployment to that list.
  `round172-n.txt` (at `c513e9c6da`) raised one P1 and one P2. The P1
  asked that the refused contender's gate be able to read the floor: its
  identity was the API's, which here reads no floor, so its gate waited
  before the election. The contenders now run as N+1's do, under the
  controller's own account: the refused one under a copy of every grant
  the template's ServiceAccount holds but those that reach a Lease, and
  the budget one with only its election's client pointed away from the
  apiserver (`SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_APISERVER_URL`, a
  test hook), so its gate reads the cluster as the controller does. A
  chart test holds the derived identity to exactly the controller's
  rendered grants, the Lease ones dropped. This release also renders the
  same gate grants as N+1 (the floor's get, patch, create and delete, the
  apiservers' EndpointSlice, and the API's read of the controller Lease),
  which N+1's chart check holds to this commit, so whichever chart a
  rollback or a roll leaves installed, a restarted pod of either release
  has what its gate needs. The P2 asked that the pair policy be judged by
  a real CEL evaluator: the chart checks stay contract checks over the
  rendered text, and `kind/cel-ident-n/` drives the policy, the smoke's
  contenders included, on a real apiserver.
  `round173-n.txt` (at `0961a4d867`) raised no P1. Its P2 asked that the
  check of the contender's derived grants run where Bazel runs it: it
  moved to the chart test, whose target declares Helm and the charts, and
  the smoke's kubectl parsing test now has kubectl declared, failing
  rather than skipping under Bazel without it. Its P3 asked that the gate
  read a recorded level as the admission policy does: one `parse_level`,
  one or more ASCII digits and nothing else, now reads both the floor's
  record and a pod's level label, so no sign or whitespace reads as a
  level the policy would refuse.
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
- The in-place proof's wait applies to native resume too.
- A wake that waits out a finalizing suspend (supersede off) waits from the
  queue: each requeue costs a claim cycle, so it lands up to a few seconds
  after the suspend does, where the in-request wait answered as soon as it
  ended. Its retry budget isn't spent.
- A wake claimed beside a running suspend holds an execution slot while the
  lease refuses it and it requeues.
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
- The waiter's poll backoff adds up to 250 ms.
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
- An ambiguous commit (the store's answer lost) is answered as not
  accepted, and a retry joins the wake if it was recorded.
- The rollback floor can't stop what admission doesn't see: a cluster
  without `ValidatingAdmissionPolicy` (Kubernetes before 1.30), or
  processes outside a pod. A pod that puts its level's flag on a container
  other than the one running the pair binary isn't told apart; no chart
  renders one.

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
