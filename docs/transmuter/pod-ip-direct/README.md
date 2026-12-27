# Wake binds the pod address its node reports

A wake waits for kubelet to publish the pod's `status.podIP` before it probes
the pod. Kubelet only writes the status after its next PLEG relist, so the
wake pays up to one relist period (1 s) after the container has started. This
branch lets the wake use the address the pod's node already reports, fenced
by pod UID and execution generation, and keeps `status.podIP` as the
fallback. The change is two files in the Kubernetes substrate (one function
argument and one test), with no new RPC, field, migration or flag.

It's written so it could become an upstream issue against main, which has the
same gap.

## Problem

On a wake (same-node or cross-node), the sandbox's runtime is ready to serve
well before the API returns. The order on the node is:

1. The container starts, and the sandbox manager starts the guest.
2. The guest reports ready (`guest_ready`).
3. Kubelet's next PLEG relist sees the running container and syncs the pod.
4. The status manager patches `status.podIP`, and the reflector sees it.
5. The wake probes the pod's proxy and returns.

Steps 3 and 4 depend only on where the relist tick lands, anywhere from 0 to
about 1 s after step 1. That's why wake latency is bimodal on KinD: a wake
whose container starts just after a tick waits most of a second, and one that
starts just before a tick doesn't.

## The channel already exists

Create doesn't have this wait. `wait_for_pod_ip_assignment` races the
reflector against `node_reported_pod_ip`, which polls the node's
`SandboxState` for the sandbox. The node's sandbox manager fills
`SandboxInfo.external_address` from the node manager's network allocation,
together with `execution_generation` and `pod_uid`, and hides the address for
sandboxes that are stopped, failed, suspended or quarantined. The substrate
takes an address only when the report names the expected generation and pod
UID (`node_reported_address`), confirms it with the strict probe
(`serves_target` requires the generation, the UID and the address to match
for a node-reported address), and records it on the execution row with
`record_confirmed_pod_ip`, which writes only to a row still waiting for its
first address.

The wake never ran that race. `ensure_active_execution_pod_proxy_reachable`
builds its wait target with `pod_uid: None`, so that a pod replaced at the
same name can still bind through kubelet. `node_reported_pod_ip` returns
`None` without a UID, so the race was dead code for every wake.

## Change

The wake passes the UID its execution row recorded to the node-reported race
only:

- `PreIpWaitOptions` gets `node_report_pod_uid`, used when the target names no
  UID. The race waits for the reflector to show that UID's pod scheduled on a
  node, then asks that node.
- When the node-reported address wins, the probe and the row write use a copy
  of the target pinned to that UID, as a create that knows its pod does.
- The wait target itself stays unpinned, so the kubelet path, re-resolution
  after a failed probe (including adopting a replacement pod), the refusal
  fail-fast and the sealed-pod handling behave as before.

## Why it's safe

- A stale pod's address is never used. The node must report the row's pod UID
  and the execution's generation, and the strict probe checks both again
  against the node that answers at that address. An address reported for a
  different pod at the same name is ignored, so that wake waits for kubelet.
- Mixed versions are safe. An older node that reports no address (or no
  generation or UID) never matches, and the wake binds through `status.podIP`
  exactly as before. A control plane without this change never asks.
- The row write can't move a row backwards. `record_confirmed_pod_ip` only
  fills a row of that generation and UID that has no address yet, or confirms
  the same address on a running row.
- If the reported pod is replaced before its probe succeeds, the probe fails,
  re-resolution runs on the unpinned target, and the replacement binds through
  kubelet.

## Paths covered

`ensure_active_execution_pod_proxy_reachable` has one caller,
`drive_prepared_wake`, so the change covers:

- Same-node wake from suspended.
- Cross-node wake (restore onto another node).
- Start on a suspended sandbox, which runs the wake.

Create already passes the UID, so warm and cold creates don't change.

Start after stop doesn't drop the UID in the same way, and it's left alone. It
doesn't wait on this path: `execute_activation_wake_action` picks the address
with `selected_wake_pod_ip`, which takes `status.podIP` or the row's address
for the same UID. It has no node race to enable, and in the earlier
measurements its `guest_ready` lands only about 6 to 117 ms before the relist,
so the gain would be small. Its latency was measured in the A/B to check that
it didn't change.

## Teardown: not done

The question was whether the control plane could treat a container exit that
the node confirms as the end of teardown, before the pod object disappears.
This branch doesn't do it, because it isn't safe with what the node reports
today:

- Until kubelet finishes the pod (`SyncTerminatedPod`, which also waits for a
  relist) and the API deletes the object, the pod still holds its name, its
  IP from the CNI and its node's admitted resources. A new pod at the same
  name can't be created, and the scheduler still counts the old one.
- A suspend or stop that returned at the container exit would let the next
  operation start against a node whose resources haven't been released yet,
  so it would move the wait instead of removing it.
- Doing it safely would need the control plane to account for capacity from
  node reports rather than the pod object, which is a much larger change than
  this one.

## Validation

- Unit tests: `wake_binds_the_node_reported_address_of_its_recorded_pod`
  covers five cases: a node that reports the recorded pod binds before kubelet
  publishes, a node that reports another pod's address and an older node that
  reports nothing both wait for kubelet and bind once it publishes, and both
  time out when it never does. Every case checks the row's recorded address.
  The existing node-reported, sealed-refusal and pod-proxy tests pass
  unchanged.
- The crate's full test suite, rustfmt, clippy with `-D warnings`, the error
  policy, the architecture checks and the Bazel build of the crate pass.

## Measurements

KinD on a KVM host with real Firecracker guests, two workers, one cluster.
The base arm (A) is the fork commit `f7a50f214e`, and the change (B) is this
branch. The arms were swapped in place in the order B, A, B, A, with 20 reps
per path per block: warm create, cold create with a cached template,
cross-node wake (with its suspend), and the same-node cycle (create, pause,
resume, stop, start, suspend, same-node wake). The relist wait is the time
from the container start to that node's next kubelet PLEG relist, from
kubelet's logs at `-v=4`. A wake counts as slow when it takes over 1,200 ms
(same-node) or 1,700 ms (cross-node), which splits the base arm's two modes.

Op latency in ms:

| Block | Arm | Same-node wake p10 / p50 / p90 | Slow | Cross-node wake p10 / p50 / p90 | Slow | Warm create p50 | Cold cached create p50 | Start p50 |
|---|---|---|---|---|---|---|---|---|
| b1 | B | 789 / 843 / 876 | 0/20 | 1,250 / 1,342 / 1,385 | 0/20 | 47 | 1,139 | 2,766 |
| a2 | A | 686 / 1,652 / 1,734 | 11/20 | 1,951 / 2,014 / 2,131 | 19/20 | 53 | 1,116 | 2,942 |
| b2 | B | 764 / 845 / 871 | 0/20 | 1,362 / 1,574 / 1,622 | 1/20 | 50 | 1,142 | 2,795 |
| a3 | A | 738 / 1,236 / 1,732 | 10/20 | 2,068 / 2,175 / 2,302 | 20/20 | 50 | 1,167 | 2,952 |

How much of the relist wait each wake pays (the least-squares slope of op
latency on relist wait; 1 means the wake waits out the whole relist, 0 means
it doesn't wait at all):

| Block | Arm | Same-node slope | Same-node mean relist wait | Cross-node slope | Cross-node mean relist wait |
|---|---|---|---|---|---|
| b1 | B | +0.06 | 468 | +0.05 | 264 |
| a2 | A | +0.84 | 434 | +1.09 | 702 |
| b2 | B | +0.08 | 459 | -0.60 | 257 |
| a3 | A | +1.02 | 485 | +0.29 | 690 |

Pooled over both blocks of each arm (p50 with a bootstrap 95% interval of the
ratio):

| Path | A p50 | B p50 | Change | 95% interval |
|---|---|---|---|---|
| Same-node wake | 1,603 | 843 | -47.4% | -50.8% to +6.5% |
| Cross-node wake | 2,109 | 1,365 | -35.3% | -36.6% to -27.9% |
| Warm create | 51 | 49 | -5.1% | -10.4% to +0.3% |
| Cold cached create | 1,135 | 1,142 | +0.6% | -2.9% to +4.5% |
| Start after stop | 2,947 | 2,795 | -5.2% | -19.4% to -0.6% |

What it shows:

- The wake no longer waits for the relist. Kubelet still relists as often,
  but the slope of wake latency on the relist wait drops from about 1 to about
  0 on the same node.
- The bimodality is gone. No same-node wake on B is slow (0 of 40, against 21
  of 40 on A), and its p10 to p90 spread shrinks from about 1,000 ms to about
  90 ms.
- The drop matches the wait it removes. The same-node mean falls by 425 ms
  (1,245 to 820) against a mean relist wait of 460 ms on A. The cross-node p50
  falls by 744 ms against 696 ms, and its mean by 651 ms. The same-node p50
  falls further (760 ms), because A's median lands in the slow mode, so on
  that path the interval of the p50 ratio is wide and the mean is the better
  measure.
- Creates don't change, as expected, since they already raced the node
  report.
- Start after stop doesn't take this path, but it came out 5% faster, with
  more fast starts in both B blocks (9 and 6 of 20 under 2,500 ms, against 3
  and 2 on A). That isn't explained by this change, and its interval barely
  excludes zero.

## Upstream issue

Title: Wake waits for kubelet's PLEG relist because its readiness wait passes
no pod UID to the node-reported address race.

Body: Wake readiness (`ensure_active_execution_pod_proxy_reachable`) calls
`wait_for_pod_proxy_reachable` with `pod_uid: None`, so
`node_reported_pod_ip` returns early and the wake always waits for kubelet to
publish `status.podIP`. That adds 0 to 1 s per wake depending on where the
container start falls relative to the PLEG relist, which makes same-node and
cross-node wake latency bimodal. Passing the execution row's recorded pod UID
to the node-reported race only, while keeping the wait target unpinned,
removes the wait for nodes that report the address, and leaves older nodes on
the `status.podIP` path. The fix on this branch is a candidate.
