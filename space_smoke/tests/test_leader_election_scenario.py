"""What the leader-election scenario's bench runs only sometimes show.

kubelet can remove an exited container as soon as it starts the next one, so a
bench run only sometimes shows an exit through a container the runtime no
longer lists, and then kubelet reports no last termination for it either.
These pin that such an exit is still read, exactly, from the node's containerd
events, and that those events are parsed as containerd writes them. A request
can also stall right after an outage; these pin that cleanup's restore of the
budget is bounded, survives one stalled read, and looks nothing up.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

from space_smoke.adapters import (
    BUDGET_CONTENDER_SELECTOR,
    CLEANUP_REQUEST_SECONDS,
    KIND_CONTROLLER_SELECTOR,
    LEASE_TTL_ENV,
    LIVENESS_BUDGET_ENV,
    REFUSED_CONTENDER_NAME,
    REFUSED_CONTENDER_NAMESPACES,
    REFUSED_CONTENDER_SELECTOR,
    REFUSED_CONTENDER_SERVICE_ACCOUNT,
    RELEASE_ORDER_CONTROLLER_PODS_ENV,
    SMOKE_CONTENDER_LABEL,
    KindConfig,
    KindHarness,
    _LeaseOwnership,
    budget_contender_pod,
    kubectl_argv,
    kubectl_namespace_guard,
    refused_contender_identity,
    refused_contender_pod,
    task_exit,
    template_service_account,
)
from space_smoke.capabilities import NodeContainer
from space_smoke.leader_election import LeaderElectionAssertions
from space_smoke.runtime import CommandResult, ResourceScope, SmokeConfigurationError

POD = "space-cluster-controller-abc12-xyz34"
NODE = "space-local-worker"
OWN = "a" * 64
EXEC = "e" * 64


def _container(container_id: str, *, running: bool, finished_at: float | None = None,
               exit_code: int | None = None) -> NodeContainer:
    return NodeContainer(
        container_id=container_id,
        attempt=0,
        running=running,
        started_at=10.0,
        finished_at=finished_at,
        exit_code=exit_code,
    )


class _Node:
    """Answers each read with the next listing."""

    def __init__(self, *listings: list[NodeContainer]) -> None:
        self._listings = list(listings)

    def node_controller_containers(self, node_name: str, pod_name: str) -> list[NodeContainer]:
        return self._listings.pop(0)


class _Exits:
    def __init__(self, exits: dict[str, tuple[int, float]]) -> None:
        self._exits = exits

    def exits(self) -> dict[str, tuple[int, float]]:
        return dict(self._exits)

    def diagnostics(self) -> str:
        return "running; stderr: <none>"

    def stop(self) -> None:
        pass


def _assertions(node: _Node, exits: dict[str, tuple[int, float]]) -> LeaderElectionAssertions:
    election = LeaderElectionAssertions(cast(Any, SimpleNamespace()), cast(Any, node), ResourceScope())
    election._nodes[POD] = NODE
    election._exit_watches[NODE] = _Exits(exits)
    return election


class ExitsTests(unittest.TestCase):
    def test_an_exit_the_runtime_lists_is_read_from_the_listing(self) -> None:
        exited = _container(OWN, running=False, finished_at=60.0, exit_code=1)
        election = _assertions(_Node([_container(OWN, running=True)], [exited]), {})
        election._containers(POD)

        self.assertEqual(election._exits(POD), [exited])

    def test_a_removed_container_is_read_from_its_exit_event(self) -> None:
        replacement = _container("b" * 64, running=True)
        election = _assertions(
            _Node([_container(OWN, running=True)], [replacement]), {OWN: (1, 60.5)}
        )
        election._containers(POD)

        [ended] = election._exits(POD)
        self.assertEqual(
            (ended.container_id, ended.running, ended.exit_code, ended.finished_at),
            (OWN, False, 1, 60.5),
        )

    def test_a_container_gone_without_an_exit_event_is_not_an_exit(self) -> None:
        election = _assertions(_Node([_container(OWN, running=True)], []), {})
        election._containers(POD)

        self.assertEqual(election._exits(POD), [])

    def test_an_exit_event_of_another_pods_container_is_not_this_pods(self) -> None:
        election = _assertions(
            _Node([_container(OWN, running=True)], [_container(OWN, running=True)]),
            {"c" * 64: (1, 60.5)},
        )
        election._containers(POD)

        self.assertEqual(election._exits(POD), [])


class TaskExitTests(unittest.TestCase):
    PREFIX = "2026-01-01 00:00:00.000000000 +0000 UTC k8s.io /tasks/exit "

    def test_a_containers_own_exit_carries_its_status_and_time(self) -> None:
        line = self.PREFIX + (
            f'{{"container_id":"{OWN}","id":"{OWN}","pid":7,"exit_status":1,'
            '"exited_at":{"seconds":1700000000,"nanos":500000000}}'
        )
        self.assertEqual(task_exit(line), (OWN, 1, 1700000000.5))

    def test_a_zero_status_is_left_out_of_the_event(self) -> None:
        line = self.PREFIX + (
            f'{{"container_id":"{OWN}","id":"{OWN}","pid":7,"exited_at":{{"seconds":1700000000}}}}'
        )
        self.assertEqual(task_exit(line), (OWN, 0, 1700000000.0))

    def test_an_exec_into_the_container_is_not_its_exit(self) -> None:
        line = self.PREFIX + (
            f'{{"container_id":"{OWN}","id":"{EXEC}","pid":8,"exit_status":1,'
            '"exited_at":{"seconds":1700000000}}'
        )
        self.assertIsNone(task_exit(line))

    def test_a_line_without_an_event_is_ignored(self) -> None:
        self.assertIsNone(task_exit("ctr: failed to dial\n"))


class _Executor:
    """Answers each request with the next result, recording its command and bound."""

    def __init__(self, *results: CommandResult) -> None:
        self._results = list(results)
        self.calls: list[tuple[tuple[str, ...], float | None]] = []

    def run(self, command: Any, *, timeout: float | None = None, **_options: Any) -> CommandResult:
        self.calls.append((tuple(command), timeout))
        return self._results.pop(0)


def _lease() -> str:
    now = datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    return json.dumps(
        {
            "metadata": {"uid": "lease-uid", "resourceVersion": "7"},
            "spec": {"holderIdentity": "me", "leaseDurationSeconds": 3600, "renewTime": now},
        }
    )


class CleanupRestoreTests(unittest.TestCase):
    def test_the_budget_restore_survives_one_stalled_read_within_its_bounds(self) -> None:
        stalled = CommandResult(("kubectl",), 124, "", "command timed out")
        executor = _Executor(
            stalled,
            CommandResult(("kubectl",), 0, _lease(), ""),
            CommandResult(("kubectl",), 0, "deployment.apps/controller env updated", ""),
        )
        harness = KindHarness(cast(Any, executor), KindConfig())
        harness._retention_lease_ownership = _LeaseOwnership(
            name="space-smoke-retention-x", uid="lease-uid", holder="me",
            subject="retention controller mutation",
        )
        harness._liveness_budget_target = ("controller", "cluster-controller")

        harness.restore_controller_liveness_budget_env(None, wait=False)

        commands = [command for command, _ in executor.calls]
        # The stalled ownership read, its retry, and the write: no lookups.
        self.assertEqual(
            [command[5:7] for command in commands],
            [("get", "lease"), ("get", "lease"), ("set", "env")],
        )
        # One write puts the budget back and removes the TTL hook with it.
        self.assertIn(f"{LIVENESS_BUDGET_ENV}-", commands[-1])
        self.assertIn(f"{LEASE_TTL_ENV}-", commands[-1])
        self.assertTrue(
            all(bound is not None and bound <= CLEANUP_REQUEST_SECONDS for _, bound in executor.calls)
        )

    def test_the_budget_restore_writes_nothing_when_setup_never_wrote(self) -> None:
        # A preset TTL key refuses setup before its first write; the restore
        # cleanup armed before that call must then leave the Deployment alone.
        executor = _Executor()
        harness = KindHarness(cast(Any, executor), KindConfig())
        harness._retention_lease_ownership = _LeaseOwnership(
            name="space-smoke-retention-x", uid="lease-uid", holder="me",
            subject="retention controller mutation",
        )

        harness.restore_controller_liveness_budget_env(None, wait=False)

        self.assertEqual(executor.calls, [])

    def test_the_budget_restore_gives_up_after_its_second_try(self) -> None:
        stalled = CommandResult(("kubectl",), 124, "", "command timed out")
        executor = _Executor(stalled, stalled)
        harness = KindHarness(cast(Any, executor), KindConfig())
        harness._retention_lease_ownership = _LeaseOwnership(
            name="space-smoke-retention-x", uid="lease-uid", holder="me",
            subject="retention controller mutation",
        )
        harness._liveness_budget_target = ("controller", "cluster-controller")

        with self.assertRaises(SmokeConfigurationError):
            harness.restore_controller_liveness_budget_env(None, wait=False)
        self.assertEqual(len(executor.calls), 2)


class RefusedContenderPodTest(unittest.TestCase):
    """A derived contender meets the release-order gate's preconditions."""

    def test_the_contender_is_a_member_under_the_charts_own_selector(self) -> None:
        selector = "app.kubernetes.io/name=space-cluster-controller"
        deployment = {"spec": {"template": {
            "metadata": {"labels": {"app.kubernetes.io/name": "space-cluster-controller",
                                    "app.kubernetes.io/instance": "space"}},
            "spec": {"containers": [{"name": "cluster-controller", "image": "i", "env": [
                {"name": RELEASE_ORDER_CONTROLLER_PODS_ENV, "value": selector},
            ]}]},
        }}}
        for pod, contender in (
            (refused_contender_pod(deployment, node=NODE, env={"X": "1"}), "refused"),
            (budget_contender_pod(deployment, node=NODE, env={"X": "1"}), "budget"),
        ):
            labels = pod["metadata"]["labels"]
            # The release-membership policy admits a pod running the
            # controller's binary only under a member label, and the gate's
            # own selector then finds it.
            self.assertEqual(labels["app.kubernetes.io/name"], "space-cluster-controller")
            self.assertEqual(labels["app.kubernetes.io/instance"], pod["metadata"]["name"])
            self.assertEqual(labels[SMOKE_CONTENDER_LABEL], contender)
            env = {e["name"]: e["value"] for e in pod["spec"]["containers"][0]["env"]}
            self.assertEqual(env[RELEASE_ORDER_CONTROLLER_PODS_ENV], selector)
            self.assertEqual(env["X"], "1")
        self.assertEqual(REFUSED_CONTENDER_SELECTOR, f"{SMOKE_CONTENDER_LABEL}=refused")
        self.assertEqual(BUDGET_CONTENDER_SELECTOR, f"{SMOKE_CONTENDER_LABEL}=budget")
        self.assertIn(f"!{SMOKE_CONTENDER_LABEL}", KIND_CONTROLLER_SELECTOR)


class RefusedContenderIdentityTest(unittest.TestCase):
    """The contender's identity has every grant of the API's but any reaching a Lease."""

    SOURCE = "space-cluster-controller"
    API = {"kind": "ServiceAccount", "name": SOURCE, "namespace": "space"}
    LEASE = {"apiGroups": ["coordination.k8s.io"], "resources": ["leases"],
             "resourceNames": ["cluster-controller"], "verbs": ["get"]}
    FLOOR = {"apiGroups": [""], "resources": ["configmaps"], "verbs": ["get", "patch"]}
    PODS = {"apiGroups": [""], "resources": ["pods"], "verbs": ["list"]}

    def binding(self, kind: str, name: str, namespace: str, ref_kind: str, ref: str,
                subject: dict[str, str] | None = None) -> dict[str, Any]:
        return {"kind": kind, "metadata": {"name": name, **({"namespace": namespace} if namespace else {})},
                "subjects": [subject or self.API], "roleRef": {"kind": ref_kind, "name": ref}}

    def identity(self) -> list[dict[str, Any]]:
        bindings = [
            self.binding("RoleBinding", "space-release-floor", "space", "Role", "space-release-floor"),
            self.binding("RoleBinding", "space-api-pods", "space", "Role", "space-api-pods"),
            self.binding("RoleBinding", "apiservers", "default", "Role", "apiservers"),
            self.binding("ClusterRoleBinding", "space-api-nodes", "", "ClusterRole", "space-api-nodes"),
            self.binding("RoleBinding", "lease-only", "space", "Role", "lease-only"),
            self.binding("RoleBinding", "other", "space", "Role", "space-api-pods",
                         {"kind": "ServiceAccount", "name": "other", "namespace": "space"}),
        ]
        roles = {
            ("Role", "space", "space-release-floor"): {"rules": [self.FLOOR, self.LEASE]},
            ("Role", "space", "space-api-pods"): {"rules": [self.PODS]},
            ("Role", "default", "apiservers"): {"rules": [self.FLOOR]},
            ("ClusterRole", "", "space-api-nodes"): {"rules": [self.PODS]},
            ("Role", "space", "lease-only"): {"rules": [self.LEASE]},
        }
        return refused_contender_identity(bindings, roles, self.SOURCE)

    def test_every_grant_but_a_lease_reaches_the_contender(self) -> None:
        documents = self.identity()
        label = dict([REFUSED_CONTENDER_SELECTOR.split("=", 1)])
        for document in documents:
            self.assertEqual(document["metadata"]["labels"], label, document)
        self.assertEqual(documents[0]["kind"], "ServiceAccount")
        self.assertEqual(documents[0]["metadata"]["name"], REFUSED_CONTENDER_SERVICE_ACCOUNT)
        bindings = {(d["metadata"].get("namespace", ""), d["roleRef"]["kind"], d["roleRef"]["name"])
                    for d in documents if d["kind"].endswith("Binding")}
        twin = f"{REFUSED_CONTENDER_NAME}-space-release-floor"
        self.assertEqual(bindings, {
            ("space", "Role", twin),
            ("space", "Role", "space-api-pods"),
            ("default", "Role", "apiservers"),
            ("", "ClusterRole", "space-api-nodes"),
        })
        for document in documents:
            if document["kind"].endswith("Binding"):
                self.assertEqual(document["subjects"], [{
                    "kind": "ServiceAccount", "name": REFUSED_CONTENDER_SERVICE_ACCOUNT, "namespace": "space",
                }])
        copies = [d for d in documents if d["kind"] in ("Role", "ClusterRole")]
        self.assertEqual([(c["metadata"]["name"], c["rules"]) for c in copies], [(twin, [self.FLOOR])])

    def test_a_lease_grant_it_cant_narrow_is_refused(self) -> None:
        wildcard = {"apiGroups": ["*"], "resources": ["*"], "verbs": ["get"]}
        bindings = [self.binding("RoleBinding", "all", "space", "Role", "all")]
        with self.assertRaises(SmokeConfigurationError):
            refused_contender_identity(
                bindings, {("Role", "space", "all"): {"rules": [wildcard]}}, self.SOURCE
            )
        with self.assertRaises(SmokeConfigurationError):
            refused_contender_identity(bindings, {}, self.SOURCE)

    def test_a_grant_outside_its_namespaces_is_refused_before_anything_is_applied(self) -> None:
        bindings = [self.binding("RoleBinding", "elsewhere", "kube-system", "Role", "elsewhere")]
        roles = {("Role", "kube-system", "elsewhere"): {"rules": [self.PODS]}}
        with self.assertRaises(SmokeConfigurationError):
            refused_contender_identity(bindings, roles, self.SOURCE)
        # Through the harness: it reads the grants, then applies nothing.
        listing = CommandResult(("kubectl",), 0, json.dumps({"items": bindings}), "")
        role_list = CommandResult(("kubectl",), 0, json.dumps({"items": [
            {"kind": "Role", "metadata": {"namespace": "kube-system", "name": "elsewhere"},
             "rules": [self.PODS]},
        ]}), "")
        empty = CommandResult(("kubectl",), 0, json.dumps({"items": []}), "")
        executor = _Executor(listing, empty, role_list, empty)
        harness = KindHarness(cast(Any, executor), KindConfig())
        with self.assertRaises(SmokeConfigurationError):
            harness._apply_refused_contender_identity(self.SOURCE)
        self.assertEqual([command[3:6] for command, _ in executor.calls], [
            ("get", "-A", "rolebindings"), ("-n", "space", "get"),
            ("get", "-A", "roles"), ("-n", "space", "get"),
        ])

    def test_cleanup_deletes_only_in_its_namespaces(self) -> None:
        done = CommandResult(("kubectl",), 0, "", "")
        executor = _Executor(*[done] * (3 + len(REFUSED_CONTENDER_NAMESPACES)))
        harness = KindHarness(cast(Any, executor), KindConfig())
        harness.remove_refused_contender(wait=False)
        commands = [command for command, _ in executor.calls]
        self.assertTrue(all(command[3:4] == ("-n",) for command in commands), commands)
        self.assertLessEqual({command[4] for command in commands}, set(REFUSED_CONTENDER_NAMESPACES))
        self.assertTrue(all("-A" not in command for command in commands), commands)
        self.assertEqual(
            sorted((command[4], command[6]) for command in commands if command[6] == "rolebindings,roles"),
            sorted((namespace, "rolebindings,roles") for namespace in REFUSED_CONTENDER_NAMESPACES),
        )


class RefusedContenderChartTest(unittest.TestCase):
    """The contender holds every grant the charts render for the controller but a Lease's."""

    def test_the_controllers_grants_are_all_rendered_for_the_contender(self) -> None:
        if shutil.which("helm") is None:
            self.skipTest("helm renders the chart")
        root = Path(__file__).resolve().parents[2]
        if not (root / "scripts/tests/kind_chart_render.py").exists():
            self.skipTest("the chart renderer is outside this target's runfiles")
        sys.path.insert(0, str(root / "scripts/tests"))
        try:
            from kind_chart_render import render
        finally:
            sys.path.pop(0)
        charts = root / "infra/space/kind/charts"
        # The controller binds roles the api chart renders, so both render.
        documents = [
            *render(charts / "space-api-local", "space"),
            *render(charts / "space-cluster-controller-local", "space"),
        ]
        cluster_kinds = ("ClusterRole", "ClusterRoleBinding")
        for document in documents:
            if document.get("kind") in ("Role", "RoleBinding"):
                document["metadata"].setdefault("namespace", "space")
        controller = next(
            d
            for d in documents
            if d.get("kind") == "Deployment"
            and d["spec"]["template"]["metadata"]["labels"].get(
                "app.kubernetes.io/name"
            )
            == "space-cluster-controller"
        )
        source = template_service_account(controller)
        bindings = [
            d
            for d in documents
            if d.get("kind") in ("RoleBinding", "ClusterRoleBinding")
        ]
        roles = {
            (
                d["kind"],
                "" if d["kind"] in cluster_kinds else d["metadata"]["namespace"],
                d["metadata"]["name"],
            ): d
            for d in documents
            if d.get("kind") in ("Role", "ClusterRole")
        }

        def rules(subject: str, extra: list[dict[str, Any]]) -> set[tuple[str, str]]:
            held = set()
            for b in [*bindings, *extra]:
                if not b["kind"].endswith("Binding") or not any(
                    s.get("kind") == "ServiceAccount" and s.get("name") == subject
                    for s in b.get("subjects") or []
                ):
                    continue
                namespace = b["metadata"].get("namespace", "")
                ref = b["roleRef"]
                key = (
                    ref["kind"],
                    namespace if ref["kind"] == "Role" else "",
                    ref["name"],
                )
                role = roles.get(key) or next(
                    d
                    for d in extra
                    if d["kind"] == ref["kind"]
                    and d["metadata"]["name"] == ref["name"]
                    and d["metadata"].get("namespace", "") == key[1]
                )
                held |= {
                    (namespace, json.dumps(rule, sort_keys=True))
                    for rule in role.get("rules") or []
                }
            return held

        granted = {
            b["metadata"]["namespace"]
            for b in bindings
            if b["kind"] == "RoleBinding"
            and any(
                s.get("kind") == "ServiceAccount" and s.get("name") == source
                for s in b.get("subjects") or []
            )
        }
        self.assertTrue(granted, "the charts grant the controller's identity somewhere")
        self.assertLessEqual(granted, set(REFUSED_CONTENDER_NAMESPACES))
        rendered = refused_contender_identity(bindings, roles, source)
        self.assertEqual(
            {
                d["metadata"]["namespace"]
                for d in rendered
                if d["kind"] == "RoleBinding"
            },
            granted,
        )
        # Exactly the controller's rules, those reaching a Lease dropped: so
        # whatever its gate reads (the pods, the floor) the contender reads.
        leases = {
            (namespace, rule)
            for namespace, rule in rules(source, [])
            if "leases" in json.loads(rule).get("resources", [])
        }
        self.assertTrue(leases, "the controller holds its Lease")
        self.assertEqual(
            rules(REFUSED_CONTENDER_SERVICE_ACCOUNT, rendered),
            rules(source, []) - leases,
        )


class KubectlArgvTest(unittest.TestCase):
    """Every command line the harness builds parses under a real kubectl."""

    def test_both_forms_parse(self) -> None:
        kubectl = shutil.which("kubectl")
        if kubectl is None:
            self.skipTest("a real kubectl parses the command line")
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "config"
            config.write_text(json.dumps({
                "apiVersion": "v1", "kind": "Config", "current-context": "ctx",
                "clusters": [{"name": "c", "cluster": {"server": "https://127.0.0.1:1"}}],
                "users": [{"name": "u", "user": {"token": "t"}}],
                "contexts": [{"name": "ctx", "context": {"cluster": "c", "user": "u"}}],
            }))
            for all_namespaces in (True, False):
                args = ("get", "rolebindings", "-o", "json")
                kubectl_namespace_guard(args, "space", (), all_namespaces)
                argv = kubectl_argv("ctx", args, "space", all_namespaces)
                result = subprocess.run(
                    [kubectl, *argv[1:], "--request-timeout=2s"],
                    env={**os.environ, "KUBECONFIG": str(config)},
                    capture_output=True, text=True, timeout=30, check=False,
                )
                # It got as far as the (absent) apiserver: the line parsed.
                self.assertNotEqual(result.returncode, 0)
                for refusal in ("unknown", "cannot be placed"):
                    self.assertNotIn(refusal, result.stderr.lower(), (argv, result.stderr))
                self.assertIn("127.0.0.1:1", result.stderr, (argv, result.stderr))


class KubectlNamespaceGuardTest(unittest.TestCase):
    """A kubectl call runs only in the namespaces it names and is allowed."""

    def test_the_smokes_namespaces_and_only_a_named_extra(self) -> None:
        kubectl_namespace_guard(("get", "pods"), "space", (), False)
        kubectl_namespace_guard(("get", "pods"), "sandboxes", (), False)
        kubectl_namespace_guard(("apply", "-f", "-"), "default", ("default",), False)
        with self.assertRaises(ValueError):
            kubectl_namespace_guard(("apply", "-f", "-"), "default", (), False)
        with self.assertRaises(ValueError):
            kubectl_namespace_guard(("apply", "-f", "-"), "kube-system", ("default",), False)

    def test_no_namespace_through_the_arguments(self) -> None:
        # Every spelling kubectl parses: separate, `=`-joined, attached and
        # clustered short options, and long ones with a value.
        for args in (("-n", "kube-system", "apply"), ("apply", "--namespace=x"),
                     ("delete", "roles", "-A"), ("delete", "roles", "--all-namespaces"),
                     ("create", "configmap", "p", "-nother"), ("apply", "-n=other"),
                     ("delete", "roles", "-An"), ("delete", "roles", "-wA"),
                     ("delete", "roles", "--all-namespaces=true"), ("get", "pods", "-ojson")):
            with self.assertRaises(ValueError, msg=str(args)):
                kubectl_namespace_guard(args, "space", (), False)
        # After `--` the arguments are the command's own.
        kubectl_namespace_guard(("exec", "pod", "--", "iptables", "-A", "x"), "space", (), False)

    def test_every_namespace_only_to_read(self) -> None:
        kubectl_namespace_guard(("get", "roles"), "space", (), True)
        for verb in ("delete", "apply", "patch"):
            with self.assertRaises(ValueError, msg=verb):
                kubectl_namespace_guard((verb, "roles"), "space", (), True)


if __name__ == "__main__":
    unittest.main()
