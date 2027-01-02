"""What every render of the release pair must hold for its gate to work.

The release-order gate (crates/l40_api/control/plane/src/release_order.rs)
holds a replica unready until the releases beside it are ones it can run
beside, and reads that from the pair's pods. It works
only if the chart that deploys it gives it what it reads and lets it hold:

- every pair Deployment (its pods carry the reader level) rolls with its old
  replicas serving (`maxUnavailable: 0`, a nonzero surge), has a readiness
  probe, and no probe that restarts a container reads readiness;
- the public and admin API answer `/healthz` to their startup probe;
- each gating Deployment (the API, the admin API, the cluster controller)
  gets its pod name and both pod selectors, selectors that reach exactly the
  pair's API and controller pods, and a ServiceAccount that may list pods
  in its namespace;
- the cluster controller runs in the container whose env the gate reads for
  its dispatcher switch, set there as a literal.

`assert_release_pair` checks one render (one install's documents together),
so the Kind harness's charts and the deployable umbrella can't drift apart.
The names come from `bazel/systemtest/release_order.json`'s `contract`,
which the control plane's release-order tests hold its constants to.
"""

from __future__ import annotations

import json
import re

from kind_chart_render import REPO_ROOT

CONTRACT = json.loads((REPO_ROOT / "bazel/systemtest/release_order.json").read_text())[
    "contract"
]
LEVEL_LABEL = CONTRACT["level_label"]
# The values `release_order::dispatcher_enabled` reads as off.
DISPATCHER_OFF = {"0", "false", "False", "FALSE"}
NAME_LABEL = "app.kubernetes.io/name"
PAIR = {
    "space-api",
    "space-admin-api",
    "space-internal-api",
    "space-cluster-controller",
}
API_PAIR = {"space-api", "space-admin-api", "space-internal-api"}
GATING = {"space-api", "space-admin-api", "space-cluster-controller"}
HEALTHZ_STARTUP = {"space-api", "space-admin-api"}
# What each gating Deployment's readiness reads: the APIs' `/readyz`, which
# answers 503 while the release order holds (`/healthz` answers from the
# bind), and the controller's marker, set once it passed its order and
# reached the `Lease` (crates/l40_api/cluster/controller/server).
READINESS = {
    "space-api": {"httpGet": {"path": "/readyz", "port": "http"}},
    "space-admin-api": {"httpGet": {"path": "/readyz", "port": "http"}},
    "space-cluster-controller": {
        "exec": {"command": ["test", "-f", "/tmp/space-cluster-controller-ready"]}
    },
}
# The level labels a selector must see past: every release's and none, so
# it hides no pod of another release.
OTHER_LEVELS = (None, "1", "2", "3", "4")


def _at_levels(labels: list[dict]) -> list[dict]:
    variants = []
    for base in labels:
        for level in OTHER_LEVELS:
            variant = {k: v for k, v in base.items() if k != LEVEL_LABEL}
            if level is not None:
                variant[LEVEL_LABEL] = level
            variants.append(variant)
    return variants


def _template_labels(deployment: dict) -> dict:
    return deployment["spec"]["template"]["metadata"].get("labels") or {}


def _other_pods(documents: list[dict]) -> list[dict]:
    # Every other workload's pod labels, at every level too.
    return _at_levels(
        [
            _template_labels(document)
            for document in documents
            if document.get("kind") in ("Deployment", "StatefulSet", "DaemonSet")
            and _template_labels(document).get(NAME_LABEL) not in PAIR
        ]
    )


def pair_deployments(documents: list[dict]) -> list[dict]:
    return [
        document
        for document in documents
        if document.get("kind") == "Deployment"
        and LEVEL_LABEL in _template_labels(document)
    ]


def _selects(selector: str, labels: dict) -> bool:
    """Whether a label selector in the string form the gate passes to the
    apiserver (`k=v`, `k!=v`, `k in (a,b)`, `k notin (a,b)`, `k`) selects
    `labels`."""
    terms = re.findall(r"[^,(]+(?:\([^)]*\))?", selector)
    # The terms, with the commas between them, are the whole selector, so a
    # stray or trailing separator the apiserver refuses is refused here too.
    if ",".join(terms) != selector:
        raise AssertionError(f"selector {selector!r} isn't one the apiserver parses")
    for term in (term.strip() for term in terms):
        if not term:
            raise AssertionError(f"selector {selector!r} has an empty term")
        if match := re.fullmatch(r"([\w./-]+)\s+(in|notin)\s+\(([^)]*)\)", term):
            key, op, values = match.groups()
            members = {value.strip() for value in values.split(",")}
            if (labels.get(key) in members) != (op == "in"):
                return False
        elif match := re.fullmatch(r"([\w./-]+)\s*(==|=|!=)\s*([\w./-]*)", term):
            key, op, value = match.groups()
            if (labels.get(key) == value) != (op != "!="):
                return False
        elif re.fullmatch(r"[\w./-]+", term):
            if term not in labels:
                return False
        else:
            raise AssertionError(f"selector term {term!r} isn't one the test reads")
    return True


def _grants(documents: list[dict], namespace: str, account: str) -> list[dict]:
    """The rules the ServiceAccount holds in `namespace`, through Roles and
    ClusterRoles bound there or cluster-wide."""
    roles = {
        (document["kind"], document["metadata"]["name"]): document
        for document in documents
        if document.get("kind") == "ClusterRole"
        or (
            document.get("kind") == "Role"
            and document["metadata"].get("namespace", namespace) == namespace
        )
    }
    rules = []
    for binding in documents:
        if binding.get("kind") not in ("RoleBinding", "ClusterRoleBinding"):
            continue
        if (
            binding["kind"] == "RoleBinding"
            and binding["metadata"].get("namespace", namespace) != namespace
        ):
            continue
        if not any(
            subject.get("kind") == "ServiceAccount"
            and subject.get("name") == account
            and subject.get("namespace", namespace) == namespace
            for subject in binding.get("subjects") or []
        ):
            continue
        ref = binding["roleRef"]
        role = roles.get((ref["kind"], ref["name"]))
        if role is not None:
            rules.extend(role.get("rules") or [])
    return rules


def _allowed(
    rules: list[dict], resource: str, verb: str, name: str | None = None
) -> bool:
    return any(
        "" in (rule.get("apiGroups") or [])
        and resource in (rule.get("resources") or [])
        and (verb in rule.get("verbs", []) or "*" in rule.get("verbs", []))
        and (
            not rule.get("resourceNames")
            or (name is not None and name in rule["resourceNames"])
        )
        for rule in rules
    )


def _env(container: dict) -> dict[str, dict]:
    # The kubelet gives the last of two entries with one name.
    return {entry["name"]: entry for entry in container.get("env") or []}


def assert_release_pair(
    documents: list[dict], where: str, namespace: str = "space"
) -> None:
    pair = pair_deployments(documents)
    names = {_template_labels(deployment).get(NAME_LABEL) for deployment in pair}
    assert PAIR <= names, (where, names)
    api_labels = [
        _template_labels(d)
        for d in pair
        if _template_labels(d).get(NAME_LABEL) in API_PAIR
    ]
    controller_labels = [
        _template_labels(d)
        for d in pair
        if _template_labels(d).get(NAME_LABEL) == "space-cluster-controller"
    ]
    for deployment in pair:
        level = _template_labels(deployment)[LEVEL_LABEL]
        assert level == str(CONTRACT["reader_level"]), (
            where,
            deployment["metadata"]["name"],
            level,
        )
    others = _other_pods(documents)
    # Each selector is judged over the pair's pods at every level too.
    api_labels = _at_levels(api_labels)
    controller_labels = _at_levels(controller_labels)
    for deployment in pair:
        name = _template_labels(deployment)[NAME_LABEL]
        at = (where, deployment["metadata"]["name"])
        strategy = deployment["spec"]["strategy"]
        assert strategy["type"] == "RollingUpdate", at
        assert strategy["rollingUpdate"]["maxUnavailable"] in (0, "0", "0%"), at
        assert strategy["rollingUpdate"]["maxSurge"] not in (0, "0", "0%"), at
        pod = deployment["spec"]["template"]["spec"]
        main = pod["containers"][0]
        assert main.get("readinessProbe"), (*at, "no readiness probe")
        if name in READINESS:
            readiness = main["readinessProbe"]
            for kind, want in READINESS[name].items():
                got = readiness.get(kind) or {}
                assert all(got.get(k) == v for k, v in want.items()), (*at, readiness)
        for container in pod["containers"]:
            for probe in ("startupProbe", "livenessProbe"):
                path = ((container.get(probe) or {}).get("httpGet") or {}).get("path")
                assert path != "/readyz", (*at, container["name"], probe)
        if name in HEALTHZ_STARTUP:
            startup = (main.get("startupProbe") or {}).get("httpGet") or {}
            assert startup.get("path") == "/healthz", (*at, main.get("startupProbe"))
        if name not in GATING:
            continue
        env = _env(main)
        pod_name = env.get(CONTRACT["pod_name_env"]) or {}
        assert (pod_name.get("valueFrom") or {}).get("fieldRef", {}).get(
            "fieldPath"
        ) == "metadata.name", at
        api_selector = (env.get(CONTRACT["api_pods_env"]) or {}).get("value")
        controller_selector = (env.get(CONTRACT["controller_pods_env"]) or {}).get(
            "value"
        )
        assert api_selector and controller_selector, (*at, "no pod selectors")
        assert all(_selects(api_selector, labels) for labels in api_labels), (
            *at,
            api_selector,
        )
        assert not any(
            _selects(api_selector, labels) for labels in controller_labels
        ), (*at, api_selector)
        assert all(
            _selects(controller_selector, labels) for labels in controller_labels
        ), (*at, controller_selector)
        assert not any(
            _selects(controller_selector, labels) for labels in api_labels
        ), (*at, controller_selector)
        for selector in (api_selector, controller_selector):
            assert not any(_selects(selector, labels) for labels in others), (
                *at,
                selector,
            )
        account = pod.get("serviceAccountName", "default")
        rules = _grants(
            documents, deployment["metadata"].get("namespace", namespace), account
        )
        assert _allowed(rules, "pods", "list"), (*at, account, "can't list pods")
        if name == "space-cluster-controller":
            containers = {
                container["name"]: container for container in pod["containers"]
            }
            controller = containers.get(CONTRACT["controller_container"])
            assert controller is not None, (*at, sorted(containers))
            switch = _env(controller).get(CONTRACT["dispatcher_enabled_env"])
            # What the spec can't show reads as off to the gate.
            if switch is not None:
                assert "valueFrom" not in switch and "$(" not in switch.get(
                    "value", ""
                ), (*at, switch)
                # Off holds every API (`release_order::dispatcher_enabled`).
                assert switch.get("value") not in DISPATCHER_OFF, (*at, switch)
            else:
                assert not controller.get("envFrom"), (*at, "envFrom may set it")
