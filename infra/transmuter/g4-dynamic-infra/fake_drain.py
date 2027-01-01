"""A stand-in for the drain v2 admin endpoints, run against the rig's workload
cluster.

A sandbox is a ConfigMap `sbx-<id>` in namespace `sbx` (its durable record:
state, node, generation) plus, while running, one pod `sbx-<id>-g<gen>`.

preview(node)  -> "clean" or "not_clean" (a node annotated, or a pod labelled,
                  g4.pplx/pin=true stands in for a sandbox the engine refuses
                  to move).
drain(node)    -> cordon, then for each running sandbox on the node: record
                  state=checkpointed, delete the pod, start generation+1 on the
                  target group, wait for it to run, record state=running on the
                  new node. Stopped sandboxes are records only and never move.
                  Raises EvacuationCapExceeded (the 409) when more than `cap`
                  nodes are draining at once.
"""

import json
import time

from provider_capd import GROUP_LABEL, ProviderError

NS = "sbx"
PAUSE_IMAGE = "registry.k8s.io/pause:3.10.1"
COHORT_TAINT = "space.pplx.net/rollout-cohort"


class EvacuationCapExceeded(Exception):
    """The drain engine's 409: too many concurrent evacuations."""


class DrainFailed(Exception):
    pass


def _pod(sid, gen, node_selector):
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": f"sbx-{sid}-g{gen}", "namespace": NS,
                     "labels": {"g4.pplx/sandbox": sid}},
        "spec": {
            "nodeSelector": node_selector,
            "tolerations": [{"key": COHORT_TAINT, "operator": "Exists", "effect": "NoSchedule"}],
            "terminationGracePeriodSeconds": 0,
            "containers": [{"name": "sandbox", "image": PAUSE_IMAGE,
                            "imagePullPolicy": "IfNotPresent"}],
        },
    }


def _cm(sid, state, node, gen):
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": f"sbx-{sid}", "namespace": NS, "labels": {"g4.pplx/sandbox-record": "true"}},
        "data": {"state": state, "node": node, "gen": str(gen)},
    }


class FakeDrain:
    def __init__(self, workload, cap=2):
        self.k = workload
        self.cap = cap

    # --- sandbox bookkeeping -------------------------------------------------
    def records(self):
        items = self.k.json("-n", NS, "get", "configmaps", "-l", "g4.pplx/sandbox-record=true")["items"]
        return {i["metadata"]["name"][4:]: i["data"] for i in items}

    def pods(self):
        items = self.k.json("-n", NS, "get", "pods")["items"]
        return {i["metadata"]["name"]: i for i in items}

    def _apply(self, obj):
        self.k("apply", "-f", "-", stdin=json.dumps(obj))

    def seed(self, group, running, stopped):
        self.k("create", "namespace", NS, check=False)
        nodes = sorted(n["metadata"]["name"] for n in
                       self.k.json("get", "nodes", "-l", f"{GROUP_LABEL}={group}")["items"])
        for i in range(running + stopped):
            sid = f"{i:02d}"
            node = nodes[i % len(nodes)]
            if i < running:
                self._apply(_pod(sid, 1, {"kubernetes.io/hostname": node}))
                self._apply(_cm(sid, "running", node, 1))
            else:
                self._apply(_cm(sid, "stopped", node, 1))
        self.k("-n", NS, "wait", "--for=condition=Ready", "pod", "--all", "--timeout=180s")

    # --- admin endpoints ----------------------------------------------------
    def preview(self, node):
        ann = self.k.json("get", "node", node)["metadata"].get("annotations", {})
        if ann.get("g4.pplx/pin") == "true":
            return "not_clean"
        pods = self.k.json("-n", NS, "get", "pods", "--field-selector", f"spec.nodeName={node}",
                           "-l", "g4.pplx/pin=true")["items"]
        return "not_clean" if pods else "clean"

    def draining_nodes(self):
        nodes = self.k.json("get", "nodes")["items"]
        return [n["metadata"]["name"] for n in nodes
                if n["metadata"].get("annotations", {}).get("g4.pplx/draining") == "true"]

    def drain(self, node, target_group, timeout=180):
        draining = self.draining_nodes()
        if node not in draining and len(draining) >= self.cap:
            raise EvacuationCapExceeded(f"{len(draining)} nodes draining, cap {self.cap}")
        self.k("annotate", "node", node, "g4.pplx/draining=true", "--overwrite")
        self.k("cordon", node)
        moved = []
        for sid, rec in sorted(self.records().items()):
            if rec["node"] != node or rec["state"] == "stopped":
                continue
            gen = int(rec["gen"])
            if rec["state"] == "running":
                self._apply(_cm(sid, "checkpointed", node, gen))
                self.k("-n", NS, "delete", "pod", f"sbx-{sid}-g{gen}", "--ignore-not-found", "--wait=true")
            # state is checkpointed here, including after a crash mid-move.
            new = f"sbx-{sid}-g{gen + 1}"
            self._apply(_pod(sid, gen + 1, {GROUP_LABEL: target_group}))
            try:
                self.k("-n", NS, "wait", "--for=condition=Ready", "pod", new, f"--timeout={timeout}s")
            except ProviderError as e:
                raise DrainFailed(f"sandbox {sid} did not restart: {e}") from e
            new_node = self.k.json("-n", NS, "get", "pod", new)["spec"]["nodeName"]
            self._apply(_cm(sid, "running", new_node, gen + 1))
            moved.append({"sandbox": sid, "to": new_node})
        self.k("annotate", "node", node, "g4.pplx/draining-", check=False)
        return moved

    def uncordon(self, node):
        self.k("annotate", "node", node, "g4.pplx/draining-", check=False)
        self.k("uncordon", node, check=False)


def wait_until(fn, timeout, every=3):
    end = time.time() + timeout
    while time.time() < end:
        v = fn()
        if v:
            return v
        time.sleep(every)
    return None
