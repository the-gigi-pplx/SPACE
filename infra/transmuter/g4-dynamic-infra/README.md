# G4 Phase A: node-group rollouts reconciled from git intent

A prototype for managing worker node groups outside Terraform without going
back to console changes. A node-group change is still a reviewed git commit;
what moves out of Terraform is only the part Terraform already ignores: the
scaling triple and the launch template of the rollout groups
(`infra/space/aws/eks/modules/rollout-mng/main.tf:138-145` at `a229e69e8`).
Today those fields move through `scripts/space-rollout-mng.py`, a one-shot
process whose progress lives in its own memory. Here the same two-group
process becomes a persistent, restartable reconciler whose every step lands
in a Postgres audit table.

Nothing here touches AWS. The rig is a KinD management cluster running
Cluster API v1.15.1 with the Docker provider (CAPD), one CAPD workload cluster
with two MachineDeployments (`blue` with 3 replicas, `green` with 0 and a
cohort taint), and a Postgres 16 container standing in for the fleet store.

## Who owns what

| Layer | Owner | Where | Changed by |
| --- | --- | --- | --- |
| Spec: template, taints, labels, max size | git manifests (Terraform for EKS, CAPI objects here) | `manifests/g4-w1.yaml` | a reviewed PR |
| Intent: which group is active, its size, rollout knobs `H`, `k`, failure budget | git YAML synced into `node_groups` with the commit SHA | `desired/g4-w1.yaml` | a reviewed PR; `g4.py sync` |
| Trajectory: intermediate sizes, per-node progress | the operator | `node_group_rollouts`, `node_group_rollout_items` | `g4.py run` only |
| Break-glass: pause, resume, abort | a named human, audited | `node_group_events` | `g4.py pause/resume/abort --actor human:NAME` |

Rules that keep it declarative:

- The operator only actuates a MachineDeployment whose `rollout-owner`
  annotation names it (`fleet-operator`, see `manifests/g4-w1.yaml`), so it
  can't fight Terraform or another writer over a group it doesn't own.
- A sync that changes the size or role of a group inside a live rollout is
  rejected: during a rollout the trajectory belongs to the operator, and the
  intent can only change after the rollout is done or aborted.
- A rollout is created in the same transaction as the intent that asks for
  it. If the store rejects it (`CHECK 1 <= k <= H`, at most one live rollout
  per cluster), the intent isn't written either.
- `reconcile` turns any out-of-band resize back into the git intent and
  records the drift. It refuses to converge an intent whose rollout failed
  or was aborted: the way back is a revert commit, not a console change.
- Only one operator acts at a time. It holds a lease on the rollout row. A
  production operator would hold a session advisory lock instead; the
  prototype uses one-shot `psql` calls, so it uses a lease.

## Control law

This is the same two-group process as `space-rollout-mng.py`
(`docs/space/aws/node-update-strategies.md:134-200` at `a229e69e8`): a
target group with `H` headroom nodes, at most `k` source drains at once, a
`1 <= k <= H` precondition, the cohort taint removed from each Ready target
node, terminate-and-decrement per source node, and the drain engine's 409
treated as back-pressure. It differs in two ways:

- The target is held at `min(N, H + removed)` rather than growing to `N + H`,
  so the rollout ends at `N` nodes and the machine count never exceeds
  `N + H`.
- A batch starts only when there are enough spare Ready target nodes
  (`ready_target - removed`) to cover it, so schedulable workers never drop
  below `N`.

`provider_capd.py` is the provider seam: `describe`, `set_size`, and
`remove(node)`. `remove` annotates the Machine behind the node with
`cluster.x-k8s.io/delete-machine` and sets replicas to the number of unmarked
Machines, so it is idempotent across a crash. An EKS provider would
implement the same three verbs with `TerminateInstanceInAutoScalingGroup`
(decrement) and the node-group scaling config.

`fake_drain.py` stands in for the drain v2 admin endpoints. A sandbox is a
durable ConfigMap record plus one pod. `drain` cordons the node, checkpoints
each running sandbox, and restarts it as the next generation on the target
group. Stopped sandboxes are records only and never move. The real drain v2
suspends residents and restores them on wake; the fake restores them at once
so that the invariants can be checked right away.

## Running it

On a Linux host with docker, kind, kubectl, and python3:

```bash
bash infra/transmuter/g4-dynamic-infra/run.sh          # bring up, run 8 scenarios, tear down
KEEP=1 bash infra/transmuter/g4-dynamic-infra/run.sh   # keep the rig for poking at
```

`bringup.sh` is idempotent and installs `clusterctl` into `~/.local/bin`.
State (kubeconfigs, the intent repo, samples) lives in
`~/.cache/g4-dynamic-infra`. Every `kubectl` call passes `--kubeconfig` and
`--context`.

## Scenarios and invariants

`run.sh` uses a throwaway git repo as the reviewed intent repo: each commit
is a merged PR, and its SHA is the actor on every row it causes.

1. Sync: `node_groups` carries the commit SHA and the sync is audited as
   `git:<sha>`. Reconcile on a converged cluster does nothing.
2. Drift: a direct `replicas: 4` on blue is put back to 3 and recorded as
   `drift_corrected 4->3`.
3. Unsafe plan: a commit with `k=2, H=1` is rejected by the store's CHECK,
   and neither intent nor rollout is written.
4. Rollout blue to green (`H=1, k=1`) with 6 running and 2 stopped sandboxes:
   - The operator refuses while green lacks the ownership annotation.
   - A size edit to green mid-rollout is rejected.
   - The rollout finishes with blue at 0 and green at 3 Ready.
   - At most 4 machines (`N + H`) were requested, and Ready schedulable
     workers never dropped below 3.
   - Every running sandbox is on green with exactly one Ready pod, no
     stopped sandbox moved, and there is one removal event per source node.
5. Green to blue (`H=2, k=2`): a human pauses after the first removal. The
   operator stops at a checkpoint with no node mid-drain, `run` does nothing
   while paused, and after resume the rollout finishes with at most 5
   machines and at least 3 schedulable workers.
6. Crash and fencing: another evacuation holds the only slot (cap 1), so the
   operator records 409 back-pressure and waits. It then crashes between a
   drain and the matching remove. A second operator is fenced by the lease.
   After the lease expires, a restarted operator finishes the drained node
   first, and each source node is removed exactly once.
7. Failure and rollback: the drain engine refuses the first source node and
   the failure budget is 0, so the rollout fails with nothing removed.
   `reconcile` refuses the failed intent, a human aborts, and a revert commit
   plans the rollback rollout, which finishes back at green 3, blue 0.
8. Audit: every event row has an actor, and every `git:` actor is a commit
   in the intent repo.

## Not covered

- EKS. The provider seam is exercised only with CAPD.
- Real drain v2 semantics (suspend now, restore on wake) and SPACE node
  registration before the taint is removed.
- Template changes. Both groups share one `DevMachineTemplate`, because the
  rollout mechanics don't depend on what differs between them.
- A long-running operator process with leader election. `run` is a bounded
  loop that any restart can resume.
