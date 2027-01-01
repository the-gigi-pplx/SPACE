"""NodeGroupProvider for Cluster API MachineDeployments (CAPD in the rig).

The same three verbs an EKS provider would implement against a managed node
group: describe, set_size, and remove(node). remove is the
"terminate-instance-and-decrement" primitive: mark the Machine that backs the
node with cluster.x-k8s.io/delete-machine so the MachineSet deletes that one
first, then lower replicas to the number of unmarked Machines. Both halves are
idempotent, so a crash between them is repaired by calling remove again.
"""

import json
import subprocess

DELETE_ANNOTATION = "cluster.x-k8s.io/delete-machine"
OWNER_ANNOTATION = "space.pplx.net/rollout-owner"
GROUP_LABEL = "space.pplx.net/node-group"


class ProviderError(Exception):
    pass


class Kubectl:
    """kubectl bound to one kubeconfig and one explicit context."""

    def __init__(self, kubeconfig, context):
        self.kubeconfig = kubeconfig
        self.context = context

    def __call__(self, *args, stdin=None, check=True):
        cmd = ["kubectl", "--kubeconfig", self.kubeconfig, "--context", self.context, *args]
        p = subprocess.run(cmd, input=stdin, capture_output=True, text=True)
        if check and p.returncode != 0:
            raise ProviderError(f"{' '.join(args[:3])}: {p.stderr.strip()}")
        return p

    def json(self, *args):
        return json.loads(self(*args, "-o", "json").stdout)


class CapdProvider:
    def __init__(self, mgmt, workload, namespace="default"):
        self.mgmt = mgmt
        self.workload = workload
        self.ns = namespace

    def _md(self, ref):
        return self.mgmt.json("-n", self.ns, "get", "machinedeployment", ref)

    def _machines(self, ref):
        items = self.mgmt.json(
            "-n", self.ns, "get", "machines", "-l", f"cluster.x-k8s.io/deployment-name={ref}"
        )["items"]
        return [m for m in items if not m["metadata"].get("deletionTimestamp")]

    def owner(self, ref):
        return self._md(ref)["metadata"].get("annotations", {}).get(OWNER_ANNOTATION)

    def describe(self, ref, group):
        md = self._md(ref)
        nodes = self.workload.json("get", "nodes", "-l", f"{GROUP_LABEL}={group}")["items"]
        ready = []
        for n in nodes:
            conds = {c["type"]: c["status"] for c in n["status"].get("conditions", [])}
            if conds.get("Ready") == "True":
                ready.append(n["metadata"]["name"])
        return {
            "replicas": md["spec"].get("replicas", 0),
            "nodes": sorted(n["metadata"]["name"] for n in nodes),
            "ready": sorted(ready),
        }

    def set_size(self, ref, size):
        patch = json.dumps({"spec": {"replicas": size}})
        self.mgmt("-n", self.ns, "patch", "machinedeployment", ref, "--type", "merge", "-p", patch)

    def remove(self, ref, node):
        """Delete exactly the Machine behind `node` and shrink by one."""
        machines = self._machines(ref)
        target = [m for m in machines if (m.get("status", {}).get("nodeRef") or {}).get("name") == node]
        for m in target:
            if DELETE_ANNOTATION not in m["metadata"].get("annotations", {}):
                self.mgmt("-n", self.ns, "annotate", "machine", m["metadata"]["name"],
                          f"{DELETE_ANNOTATION}=true", "--overwrite")
        machines = self._machines(ref)
        keep = [m for m in machines if DELETE_ANNOTATION not in m["metadata"].get("annotations", {})]
        self.set_size(ref, len(keep))
        return {"machines": [m["metadata"]["name"] for m in target], "replicas": len(keep)}
