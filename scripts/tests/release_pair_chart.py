"""What every render of the release pair must hold for its gate to work.

The release-order gate (crates/l40_api/control/plane/src/release_order.rs)
holds a replica unready until the releases beside it are ones it can run
beside, and reads that from the pair's pods and its rollback floor. It works
only if the chart that deploys it gives it what it reads and lets it hold:

- every pair Deployment (its pods carry the reader level) rolls with its old
  replicas serving (`maxUnavailable: 0`, a nonzero surge), has a readiness
  probe, and no probe that restarts a container reads readiness;
- the public and admin API answer `/healthz` to their startup probe;
- each gating Deployment (`contract.gating`: those whose rules read the
  pods) gets its pod name and both pod selectors, selectors that reach
  exactly the pair's API and controller pods, and a ServiceAccount that may
  list pods in its namespace;
- each Deployment in `contract.floor_grants` has a ServiceAccount that may
  use the floor as its rules do (read it, record it, or take it down), and
  each in `contract.lease_readers` one that may read the controller `Lease`
  whose holder is the controller that dispatches;
- each Deployment that records the floor (`create` among its floor grants)
  has a ServiceAccount that may read the apiservers' own EndpointSlice
  (`contract.apiserver_slice`), since its raise asks every apiserver;
- where the pair installs as several charts (the Kind harness, each chart
  its own release and rollout), each of those grants comes from the
  Deployment's own chart, so a chart that rolls first never waits on a
  grant only another chart's new version renders;
- the cluster controller runs in the container whose env the gate reads for
  its dispatcher and election switches, set there as literals;
- each pair Deployment starts a container with its level's flag
  (`contract.reader_level_flag`), which binds its level label to the binary
  it runs;
- the floor's admission policy guards every pair pod's creation and every
  pair Deployment, judges again a pod whose update swaps its image or level,
  refuses a labelled pod none of whose containers carries the flag, matches
  a pair object as it was and refuses one that leaves the pair, is kept
  by Helm past the release that installs it, judges
  the probe the gate creates to learn that it
  enforces the floor, refuses it with the denial the gate matches
  (`contract.floor_denial`), reads the ConfigMap the gate writes, and fails
  closed.

`assert_release_pair` checks one render (one install's documents together;
a document from a chart of its own carries that chart under `CHART_KEY`),
so the Kind harness's charts and the deployable umbrella can't drift apart.
The names come from `bazel/systemtest/release_order.json`'s `contract`,
which the control plane's release-order tests hold its constants to.
"""

from __future__ import annotations

import json
import re
from typing import NamedTuple

from kind_chart_render import REPO_ROOT

CONTRACT = json.loads((REPO_ROOT / "bazel/systemtest/release_order.json").read_text())[
    "contract"
]
LEVEL_LABEL = CONTRACT["level_label"]
NAME_LABEL = "app.kubernetes.io/name"
PAIR = {
    "space-api",
    "space-admin-api",
    "space-internal-api",
    "space-cluster-controller",
}
API_PAIR = {"space-api", "space-admin-api", "space-internal-api"}
# The Deployments that run the gate on the pods, and the floor verbs each
# Deployment's ServiceAccount needs: this release's, derived from its rules
# by the control plane's release-order tests.
GATING = set(CONTRACT["gating"])
FLOOR_GRANTS = CONTRACT["floor_grants"]
# The flag each pair binary starts with to name the level its pod is
# labelled with; absent in a release before it.
LEVEL_FLAG = CONTRACT.get("reader_level_flag")
LEASE_READERS = set(CONTRACT.get("lease_readers", []))
# The apiservers' own slice, which a replica recording the floor reads to ask
# every apiserver; absent in a release that records none.
APISERVER_SLICE = CONTRACT.get("apiserver_slice")
HEALTHZ_STARTUP = {"space-api", "space-admin-api"}
# The chart a document came from, where the pair installs as several.
CHART_KEY = "__chart__"


def _template_labels(deployment: dict) -> dict:
    return deployment["spec"]["template"]["metadata"].get("labels") or {}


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
    for term in (term.strip() for term in terms):
        if not term:
            continue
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


def _grants(
    documents: list[dict],
    namespace: str,
    account: str,
    account_namespace: str | None = None,
) -> list[dict]:
    """The rules the ServiceAccount `account` of `account_namespace` (by
    default `namespace`) holds in `namespace`, through Roles and
    ClusterRoles bound there or cluster-wide."""
    account_namespace = account_namespace or namespace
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
            and subject.get("namespace", namespace) == account_namespace
            for subject in binding.get("subjects") or []
        ):
            continue
        ref = binding["roleRef"]
        role = roles.get((ref["kind"], ref["name"]))
        if role is not None:
            rules.extend(role.get("rules") or [])
    return rules


def _allowed(
    rules: list[dict],
    resource: str,
    verb: str,
    name: str | None = None,
    group: str = "",
) -> bool:
    return any(
        group in (rule.get("apiGroups") or [])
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


def _service_containers(
    documents: list[dict], variable: str = "serviceContainer"
) -> dict[str, str]:
    """The pair policy's member -> service container (or command) map."""
    policies = [
        d
        for d in documents
        if d.get("kind") == "ValidatingAdmissionPolicy"
        and "release-membership" in d["metadata"]["name"]
    ]
    assert len(policies) == 1, ("one pair policy", len(policies))
    (policy,) = policies
    variables = {v["name"]: v["expression"] for v in policy["spec"]["variables"]}
    maps = re.findall(r"(\{[^}]*\})", variables.get(variable, ""))
    assert len(maps) == 2 and maps[0] == maps[1], maps
    return json.loads(maps[0])


class Binding(NamedTuple):
    """What the pair policy knows a member by: its service container and
    the binary that container runs; and the ServiceAccounts the pair runs
    as, which only a member may run as."""

    containers: dict[str, str]
    commands: dict[str, str]
    accounts: frozenset[str]


POD_SPEC_KINDS = {
    "Pod",
    "Deployment",
    "ReplicaSet",
    "StatefulSet",
    "DaemonSet",
    "Job",
    "CronJob",
}


def _pod_spec(document: dict) -> dict | None:
    """The pod spec a workload starts its pods from (None for no workload)."""
    kind = document.get("kind")
    if kind not in POD_SPEC_KINDS:
        return None
    if kind == "Pod":
        return document.get("spec") or {}
    spec = document.get("spec") or {}
    if kind == "CronJob":
        spec = (spec.get("jobTemplate") or {}).get("spec") or {}
    return (spec.get("template") or {}).get("spec") or {}


def _account(pod: dict) -> str:
    return pod.get("serviceAccountName") or pod.get("serviceAccount") or ""


def runs_binary(pod: dict, binaries: set[str]) -> list[dict]:
    """The containers, init containers included, that name a pair binary
    anywhere in their command or arguments (so a wrapper runs it too)."""
    return [
        c
        for c in (pod.get("containers") or []) + (pod.get("initContainers") or [])
        if any(
            b in a
            for a in (c.get("command") or []) + (c.get("args") or [])
            for b in binaries
        )
    ]


def pair_accounts(documents: list[dict]) -> frozenset[str]:
    """The ServiceAccounts the pair policy reserves for members."""
    policies = [
        d
        for d in documents
        if d.get("kind") == "ValidatingAdmissionPolicy"
        and "release-membership" in d["metadata"]["name"]
    ]
    assert len(policies) == 1, ("one pair policy", len(policies))
    variables = {v["name"]: v["expression"] for v in policies[0]["spec"]["variables"]}
    found = re.match(
        r"\s*\(!\(variables\.account in (\[[^\]]*\])\)",
        variables.get("identified", ""),
    )
    assert found, variables.get("identified")
    return frozenset(json.loads(found.group(1)))


def pair_policy_admits(deployment: dict, binding: Binding) -> bool:
    """What the pair policy admits of a Deployment, on create: what it runs
    agrees with its label (one that runs as a pair account or runs a
    member's binary is a member, and runs a binary only as its service
    container's whole command), and a level it claims is the one that
    container is started with. No level is the oldest release, as the gate
    reads it."""
    labels = _template_labels(deployment)
    name = labels.get(NAME_LABEL) or ""
    pod = deployment["spec"]["template"]["spec"]
    account = _account(pod)
    running = runs_binary(pod, set(binding.commands.values()))
    if account in binding.accounts or running:
        if name not in binding.containers:
            return False
        if any(
            c["name"] != binding.containers[name]
            or c.get("command") != [binding.commands[name]]
            for c in running
        ):
            return False
    level = labels.get(LEVEL_LABEL)
    if level is None or name not in binding.containers:
        return True
    containers = pod["containers"]
    service = {c["name"]: c for c in containers}.get(binding.containers[name])
    return (
        service is not None
        and service.get("command") == [binding.commands[name]]
        and (service.get("args") or [None])[0] == f"{LEVEL_FLAG}={level}"
    )


def service_binding(documents: list[dict]) -> Binding:
    """The pair policy's member -> service container, command and account."""
    return Binding(
        _service_containers(documents),
        _service_containers(documents, "serviceCommand"),
        pair_accounts(documents),
    )


def trimmed(deployment: dict) -> dict:
    """What the pair policy reads of a Deployment, and no more: a previous
    release's pair, kept as a fixture so the check of it is hermetic."""
    labels = _template_labels(deployment)
    pod = deployment["spec"]["template"]["spec"]

    def container(c: dict) -> dict:
        return {k: c[k] for k in ("name", "command", "args") if k in c}

    spec = {"containers": [container(c) for c in pod.get("containers") or []]}
    if pod.get("initContainers"):
        spec["initContainers"] = [container(c) for c in pod["initContainers"]]
    for key in ("serviceAccountName", "serviceAccount"):
        if key in pod:
            spec[key] = pod[key]
    return {
        "kind": "Deployment",
        "metadata": {"name": deployment["metadata"]["name"]},
        "spec": {
            "template": {
                "metadata": {
                    "labels": {
                        k: labels[k] for k in (NAME_LABEL, LEVEL_LABEL) if k in labels
                    }
                },
                "spec": spec,
            }
        },
    }


def assert_release_pair(
    documents: list[dict], where: str, namespace: str = "space"
) -> None:
    pair = pair_deployments(documents)
    names = {_template_labels(deployment).get(NAME_LABEL) for deployment in pair}
    service_containers = _service_containers(documents) if LEVEL_FLAG else {}
    service_commands = (
        _service_containers(documents, "serviceCommand") if LEVEL_FLAG else {}
    )
    service_accounts = pair_accounts(documents) if LEVEL_FLAG else frozenset()
    if LEVEL_FLAG:
        assert set(service_containers) == names, (where, service_containers, names)
        assert set(service_commands) == names, (where, service_commands, names)
        assert service_accounts, (where, "no pair accounts")
        # Nothing else renders a workload that runs as a pair account or
        # runs a member's binary: the pair policy refuses it, for the pair
        # is known by what it runs.
        binaries = set(service_commands.values())
        for document in documents:
            pod = _pod_spec(document)
            if pod is None or any(document is d for d in pair):
                continue
            at = (where, document["kind"], document["metadata"]["name"])
            assert _account(pod) not in service_accounts, (
                *at,
                _account(pod),
            )
            assert not runs_binary(pod, binaries), (*at, "runs a pair binary")
        assert (
            service_containers["space-cluster-controller"]
            == CONTRACT["controller_container"]
        ), (where, service_containers)
    assert PAIR <= names, (where, names)
    assert GATING <= names and set(FLOOR_GRANTS) <= names, (where, GATING, FLOOR_GRANTS)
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
        name = _template_labels(deployment)[NAME_LABEL]
        at = (where, deployment["metadata"]["name"])
        strategy = deployment["spec"]["strategy"]
        assert strategy["type"] == "RollingUpdate", at
        assert strategy["rollingUpdate"]["maxUnavailable"] in (0, "0", "0%"), at
        assert strategy["rollingUpdate"]["maxSurge"] not in (0, "0", "0%"), at
        pod = deployment["spec"]["template"]["spec"]
        main = pod["containers"][0]
        if LEVEL_FLAG:
            # It runs as one of the pair's accounts, and runs a pair binary
            # only as its service container's whole command.
            assert _account(pod) in service_accounts, (
                *at,
                _account(pod),
                sorted(service_accounts),
            )
            assert all(
                c["name"] == service_containers.get(name)
                and c.get("command") == [service_commands.get(name)]
                for c in runs_binary(pod, set(service_commands.values()))
            ), (*at, "a pair binary off the service container")
            # The label names the binary only if the service's own container
            # is started with it: one at another level refuses the flag, one
            # before the levels doesn't know it, and a flag on another
            # container binds nothing. The level is the one this release's
            # binaries are built at, or they refuse their own flag.
            level = _template_labels(deployment).get(CONTRACT["level_label"])
            assert level == str(CONTRACT["reader_level"]), (*at, level)
            claim = f"{LEVEL_FLAG}={level}"
            service = {c["name"]: c for c in pod["containers"]}.get(
                service_containers.get(name, "")
            )
            assert service is not None, (
                *at,
                "no service container",
                service_containers,
            )
            # Its whole command is the member's binary, and the flag is its
            # first argument: a wrapper command could drop it.
            assert service.get("command") == [service_commands.get(name)], (
                *at,
                service["name"],
                service.get("command"),
                service_commands.get(name),
            )
            assert (service.get("args") or [None])[0] == claim, (
                *at,
                service["name"],
                "doesn't start with",
                claim,
            )
        assert main.get("readinessProbe"), (*at, "no readiness probe")
        for container in pod["containers"]:
            for probe in ("startupProbe", "livenessProbe"):
                path = ((container.get(probe) or {}).get("httpGet") or {}).get("path")
                assert path != "/readyz", (*at, container["name"], probe)
        if name in HEALTHZ_STARTUP:
            startup = (main.get("startupProbe") or {}).get("httpGet") or {}
            assert startup.get("path") == "/healthz", (*at, main.get("startupProbe"))
        account = pod.get("serviceAccountName", "default")
        # Only what the Deployment's own chart renders.
        own = [d for d in documents if d.get(CHART_KEY) == deployment.get(CHART_KEY)]
        rules = _grants(
            own, deployment["metadata"].get("namespace", namespace), account
        )
        floor = CONTRACT["floor_config_map"]
        for verb in FLOOR_GRANTS.get(name, []):
            assert _allowed(rules, "configmaps", verb, floor), (
                *at,
                account,
                f"can't {verb} the floor",
            )
        if APISERVER_SLICE and "create" in FLOOR_GRANTS.get(name, []):
            slice_rules = _grants(
                own,
                APISERVER_SLICE["namespace"],
                account,
                deployment["metadata"].get("namespace", namespace),
            )
            assert _allowed(
                slice_rules,
                "endpointslices",
                "get",
                APISERVER_SLICE["name"],
                "discovery.k8s.io",
            ), (*at, account, "can't read the apiservers")
        if name in LEASE_READERS:
            assert _allowed(
                rules,
                "leases",
                "get",
                CONTRACT["controller_lease"],
                "coordination.k8s.io",
            ), (*at, account, "can't read the controller Lease")
        if name == "space-cluster-controller":
            containers = {
                container["name"]: container for container in pod["containers"]
            }
            controller = containers.get(CONTRACT["controller_container"])
            assert controller is not None, (*at, sorted(containers))
            for key in ("dispatcher_enabled_env", "leader_election_enabled_env"):
                switch = _env(controller).get(CONTRACT.get(key, ""))
                if switch is not None:
                    # What the spec can't show reads as not executing.
                    assert "valueFrom" not in switch and "$(" not in switch.get(
                        "value", ""
                    ), (*at, switch)
        if name not in GATING:
            continue
        assert _allowed(rules, "pods", "list"), (*at, account, "can't list pods")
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
        # The admission fence is the cluster's request deadline, which the
        # chart sets; the gate refuses anything but whole seconds in 1..3600.
        timeout_env = CONTRACT.get("apiserver_request_timeout_env")
        if timeout_env:
            timeout = (env.get(timeout_env) or {}).get("value", "")
            assert timeout.isdigit() and 1 <= int(timeout) <= 3600, (
                *at,
                timeout_env,
                timeout,
            )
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
    _assert_floor_policy(documents, where, names, namespace)


def _assert_membership_policy(
    documents: list[dict], where: str, names: set[str], namespace: str
) -> None:
    """No update moves a pod or template into or out of the pair, floor or not."""
    policies = [
        d
        for d in documents
        if d.get("kind") == "ValidatingAdmissionPolicy"
        and "release-membership" in d["metadata"]["name"]
    ]
    assert len(policies) == 1, (where, [p["metadata"]["name"] for p in policies])
    policy = policies[0]["spec"]
    assert policy["failurePolicy"] == "Fail", where
    # It reads no floor, so it holds before one is recorded.
    assert "paramKind" not in policy, where
    rules = policy["matchConstraints"]["resourceRules"]
    # Every pair pod or template it admits, created or updated, is bound.
    for group, resource, operation in (
        ("apps", "deployments", "CREATE"),
        ("apps", "deployments", "UPDATE"),
        ("", "pods", "CREATE"),
        ("", "pods", "UPDATE"),
        ("", "configmaps", "CREATE"),
    ):
        assert any(
            group in rule["apiGroups"]
            and resource in rule["resources"]
            and operation in rule["operations"]
            for rule in rules
        ), (where, resource, operation)
    # Every pod and Deployment is judged, labelled or not (a member is known
    # by what it runs), and of ConfigMaps only the probe.
    (condition,) = policy["matchConditions"]
    expression = " ".join(condition["expression"].split())
    assert expression == (
        "object.kind != 'ConfigMap' || object.metadata.name == "
        f"'{CONTRACT['membership_probe']}'"
    ), (where, expression)
    validations = [
        (" ".join(v["expression"].split()), " ".join(v.get("message", "").split()))
        for v in policy["validations"]
    ]
    assert (
        "object.kind != 'ConfigMap'",
        CONTRACT["membership_denial"],
    ) in validations, (
        where,
        validations,
    )
    guarded = json.dumps(sorted(names))
    held = [
        expression
        for expression, _ in validations
        if expression.startswith(
            "object.kind == 'ConfigMap' || variables.member == variables.oldMember"
        )
    ]
    assert len(held) == 1, (where, validations)
    lists = re.findall(r"in (\[[^\]]*\])", held[0])
    assert (
        held[0]
        == (
            "object.kind == 'ConfigMap' || variables.member == variables.oldMember"
            f" || (!(variables.member in {lists[0] if lists else ''})"
            f" && !(variables.oldMember in {lists[0] if lists else ''}))"
        )
        and len(lists) == 2
    ), (where, held[0])
    assert all(json.dumps(sorted(json.loads(found))) == guarded for found in lists), (
        where,
        lists,
        names,
    )
    # A claimed level is bound to the service container's flag, judged on
    # the object as it is, so no floor and no earlier state is needed.
    variables = {
        v["name"]: " ".join(v["expression"].split()) for v in policy["variables"]
    }
    bound = variables.get("bound", "")
    prefix = re.match(
        r"variables\.levelLabel == '' \|\| !\(variables\.member in (\[[^\]]*\])\) \|\|",
        bound,
    )
    assert prefix and set(json.loads(prefix.group(1))) == names, (where, bound)
    # What a pod runs names its member: the account it runs as (either
    # field) and every container, init containers too, that names a pair
    # binary in its command or arguments; exactly these, so no weaker form
    # passes.
    accounts = pair_accounts(documents)
    compact = {"separators": (",", ":"), "sort_keys": True}
    binaries = json.dumps(
        sorted(set(_service_containers(documents, "serviceCommand").values())),
        **compact,
    )

    def of_pod(field: str, pod: str) -> str:
        return (
            f"(has({pod}.{field}Name) ? {pod}.{field}Name"
            f" : has({pod}.{field}) ? {pod}.{field} : '')"
        )

    def every(pod: str) -> str:
        return (
            f"{pod}.containers + (has({pod}.initContainers)"
            f" ? {pod}.initContainers : [])"
        )

    names_binary = "c.{0}.exists(a, " + binaries + ".exists(b, a.contains(b)))"
    for variable, expected in (
        (
            "account",
            "object.kind == 'Pod' ? "
            + of_pod("serviceAccount", "object.spec")
            + " : object.kind == 'Deployment' ? "
            + of_pod("serviceAccount", "object.spec.template.spec")
            + " : ''",
        ),
        (
            "everyContainer",
            "object.kind == 'Pod' ? "
            + every("object.spec")
            + " : object.kind == 'Deployment' ? "
            + every("object.spec.template.spec")
            + " : []",
        ),
        (
            "runsBinary",
            "variables.everyContainer.filter(c, (has(c.command) && "
            + names_binary.format("command")
            + ") || (has(c.args) && "
            + names_binary.format("args")
            + "))",
        ),
    ):
        assert variables.get(variable) == expected, (
            where,
            variable,
            variables.get(variable),
        )
    # One that runs as a pair account or runs a member's binary is a
    # member, and runs a binary only as its service container's whole
    # command: exactly that, so no weaker form passes.
    members = re.search(
        r"\|\| \(variables\.member in (\[[^\]]*\])", variables.get("identified", "")
    )
    assert members and set(json.loads(members.group(1))) == names, (where, names)
    assert variables.get("identified") == (
        f"(!(variables.account in {json.dumps(sorted(accounts), **compact)})"
        " && size(variables.runsBinary) == 0)"
        f" || (variables.member in {members.group(1)}"
        " && variables.runsBinary.all(c, c.name == variables.serviceContainer"
        " && has(c.command) && c.command == [variables.serviceCommand]))"
    ), (where, variables.get("identified"))
    assert any(
        expression == "object.kind == 'ConfigMap' || variables.identified"
        for expression, _ in validations
    ), (where, validations)
    for clause in (
        "c.name == variables.serviceContainer",
        "has(c.command) && c.command == [variables.serviceCommand]",
        "has(c.args) && size(c.args) > 0",
        f"c.args[0] == '{LEVEL_FLAG}=' + variables.levelLabel",
    ):
        assert clause in bound, (where, clause, bound)
    assert f"'{CONTRACT['level_label']}'" in variables.get("levelLabel", ""), where
    assert variables.get("oldMember", "").startswith(
        "oldObject == null ? variables.member"
    ), (where, variables.get("oldMember"))
    assert any(
        expression == "object.kind == 'ConfigMap' || variables.bound"
        for expression, _ in validations
    ), (where, validations)
    bindings = [
        d
        for d in documents
        if d.get("kind") == "ValidatingAdmissionPolicyBinding"
        and d["spec"]["policyName"] == policies[0]["metadata"]["name"]
    ]
    assert len(bindings) == 1, where
    for kept in (policies[0], bindings[0]):
        annotations = kept["metadata"].get("annotations") or {}
        assert annotations.get("helm.sh/resource-policy") == "keep", (
            where,
            kept["kind"],
        )
    binding = bindings[0]["spec"]
    assert "paramRef" not in binding, where
    assert binding["validationActions"] == ["Deny"], where
    assert binding["matchResources"]["namespaceSelector"]["matchLabels"] == {
        "kubernetes.io/metadata.name": namespace
    }, where


def _assert_floor_policy(
    documents: list[dict], where: str, names: set[str], namespace: str
) -> None:
    policies = [
        d
        for d in documents
        if d.get("kind") == "ValidatingAdmissionPolicy"
        and "release-floor" in d["metadata"]["name"]
    ]
    assert len(policies) == 1, (where, [p["metadata"]["name"] for p in policies])
    policy = policies[0]["spec"]
    assert policy["failurePolicy"] == "Fail", where
    assert policy["paramKind"] == {"apiVersion": "v1", "kind": "ConfigMap"}, where
    rules = policy["matchConstraints"]["resourceRules"]

    def guards(group: str, resource: str, operations: set[str]) -> bool:
        return any(
            group in rule["apiGroups"]
            and resource in rule["resources"]
            and operations <= set(rule["operations"])
            for rule in rules
        )

    assert guards("apps", "deployments", {"CREATE", "UPDATE"}), where
    # Every replica runs in a pod its creation admitted, and, where the
    # label is bound to the binary, one whose image or level an update
    # swaps is judged again.
    assert guards("", "pods", {"CREATE", "UPDATE"} if LEVEL_FLAG else {"CREATE"}), where
    (condition,) = policy["matchConditions"]
    lists = re.findall(r"in (\[[^\]]*\])", condition["expression"])
    assert len(lists) >= 2, (where, condition)
    for guarded in (set(json.loads(found)) for found in lists):
        assert guarded == names, (where, guarded, names)
    if "floor_probe" in CONTRACT:
        assert guards("", "configmaps", {"CREATE"}), where
        assert f"'{CONTRACT['floor_probe']}'" in condition["expression"], where
    if LEVEL_FLAG:
        variables = {
            v["name"]: " ".join(v["expression"].split()) for v in policy["variables"]
        }
        assert "oldObject.spec.containers.map(c, c.image)" in variables.get(
            "judged", ""
        ), where
        # The floor judges a pair object as it is, and only its level: the
        # pair policy holds every object's place in the pair and binds its
        # label to its binary, with no floor recorded.
        assert "oldObject" not in condition["expression"], where
        _assert_membership_policy(documents, where, names, namespace)
    if "floor_denial" in CONTRACT:
        validation = policy["validations"][0]
        # The floor refuses a judged request below it, and a floor that
        # isn't an unsigned level (as the gate reads it) refuses every one.
        key = CONTRACT["floor_level_key"]
        judged = "!variables.judged || " if LEVEL_FLAG else ""
        predicate = (
            f"{judged}(has(params.data) && '{key}' in params.data"
            f" && params.data['{key}'].matches('^[0-9]+$')"
            f" && variables.level >= int(params.data['{key}']))"
        )
        assert " ".join(validation["expression"].split()) == predicate, (
            where,
            validation["expression"],
            predicate,
        )
        template = CONTRACT["floor_denial"].replace(
            "{config_map}", CONTRACT["floor_config_map"]
        )
        cel = {
            "{floor}": f"params.data['{CONTRACT['floor_level_key']}']",
            "{kind}": "object.kind",
            "{level}": "string(variables.level)",
        }
        denial = " + ".join(
            cel[part] if part in cel else f"'{part}'"
            for part in re.split(r"(\{\w+\})", template)
            if part
        )
        message = " ".join(validation["messageExpression"].split())
        assert message == denial or message.startswith(denial + " + '"), (
            where,
            message,
            denial,
        )
    text = json.dumps(policy)
    assert (
        CONTRACT["level_label"] in text
        and f"params.data['{CONTRACT['floor_level_key']}']" in text
    ), where
    bindings = [
        d
        for d in documents
        if d.get("kind") == "ValidatingAdmissionPolicyBinding"
        and d["spec"]["policyName"] == policies[0]["metadata"]["name"]
    ]
    assert len(bindings) == 1, where
    # The policy and its binding outlive the release that installs them, as
    # the floor does, where the level is bound to the binary.
    if LEVEL_FLAG:
        for kept in (policies[0], bindings[0]):
            annotations = kept["metadata"].get("annotations") or {}
            assert annotations.get("helm.sh/resource-policy") == "keep", (
                where,
                kept["kind"],
            )
    binding = bindings[0]["spec"]
    assert binding["validationActions"] == ["Deny"], where
    assert binding["paramRef"] == {
        "name": CONTRACT["floor_config_map"],
        "namespace": namespace,
        "parameterNotFoundAction": "Allow",
    }, where
    assert binding["matchResources"]["namespaceSelector"]["matchLabels"] == {
        "kubernetes.io/metadata.name": namespace
    }, where
