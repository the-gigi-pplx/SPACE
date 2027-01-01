"""Every render of the release pair holds what its gate needs.

One assertion (`release_pair_chart.assert_release_pair`) over the Kind
harness's charts, installed together as the harness installs them and with
the value mixes that change a pair Deployment's replicas or strategy, and
over the deployable `space-cluster` umbrella: the two can't drift apart.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from kind_chart_render import (
    API_CHART,
    CLUSTER_CONTROLLER_CHART,
    HELM_BIN,
    KIND_DIR,
    REPO_ROOT,
    render,
)
from release_pair_chart import (
    CHART_KEY,
    CONTRACT,
    FLOOR_GRANTS,
    LEASE_READERS,
    LEVEL_FLAG,
    NAME_LABEL,
    PAIR,
    assert_release_pair,
    pair_deployments,
    pair_policy_admits,
    service_binding,
    trimmed,
)


# Bazel puts space_smoke on the path; a run from this directory needs the
# repository root.
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
from space_smoke.adapters import (  # noqa: E402
    BUDGET_CONTENDER_SELECTOR,
    KIND_CONTROLLER_SELECTOR,
    REFUSED_CONTENDER_NAMESPACES,
    REFUSED_CONTENDER_SELECTOR,
    REFUSED_CONTENDER_SERVICE_ACCOUNT,
    budget_contender_pod,
    refused_contender_identity,
    refused_contender_pod,
    template_service_account,
)

INTERNAL_API_CHART = KIND_DIR / "charts/space-internal-api-local"
CLUSTER_DIR = REPO_ROOT / "infra/space/cluster"


def _kind_values(chart) -> tuple[str, ...]:
    kind = chart / "values-kind.yaml"
    return ("-f", str(kind)) if kind.exists() else ()


# Per chart, the value mixes that change its Deployments' replicas or
# strategy; each is rendered beside the other charts' defaults.
KIND_MIXES = {
    API_CHART: [
        (),
        ("--set", "autoscaling.enabled=false"),
        ("--set", "admin.replicas=2"),
    ],
    INTERNAL_API_CHART: [(), ("--set", "replicas=1")],
    CLUSTER_CONTROLLER_CHART: [
        (),
        ("--set", "replicaCount=1"),
        ("--set", "replicaCount=2"),
    ],
}

KIND_RENDERS = [
    (chart, mix, kind)
    for chart, mixes in KIND_MIXES.items()
    for mix in mixes
    for kind in (False, True)
]


@pytest.mark.parametrize(
    ("varied", "mix", "kind"),
    KIND_RENDERS,
    ids=[
        f"{chart.name}:{' '.join(mix) or 'default'}:{'kind' if kind else 'base'}"
        for chart, mix, kind in KIND_RENDERS
    ],
)
def test_the_kind_pair_holds_what_its_gate_needs(varied, mix, kind):
    assert_release_pair(
        _kind_pair(varied, mix, kind), f"kind {varied.name} {mix} kind={kind}"
    )


def _kind_pair(varied=None, mix=(), kind=True) -> list[dict]:
    # Each chart is its own release and rollout, so each document carries
    # its chart.
    documents = []
    for chart in KIND_MIXES:
        args = (
            *(_kind_values(chart) if kind else ()),
            *(mix if chart == varied else ()),
        )
        documents.extend(
            {**document, CHART_KEY: chart.name}
            for document in render(chart, "space", *args)
        )
    return documents


def test_a_gate_grant_from_another_chart_is_refused():
    # The controller's gate grants, rendered by the api chart instead: the
    # controller, rolled first, would wait on the api chart's new version.
    documents = _kind_pair()
    for document in documents:
        if document.get("kind") in ("Role", "RoleBinding") and document["metadata"][
            "name"
        ].endswith("cluster-controller-release-order"):
            document[CHART_KEY] = API_CHART.name
    with pytest.raises(AssertionError):
        assert_release_pair(documents, "grant from the api chart")


def test_the_controller_lists_pods_through_its_own_chart():
    # Without its own chart's pods rule, the controller's other pods grant
    # is the api chart's Role, which the check doesn't count.
    documents = _kind_pair()
    assert_release_pair(documents, "kind")
    role = next(
        d
        for d in documents
        if d.get("kind") == "Role"
        and d["metadata"]["name"].endswith("cluster-controller-release-order")
    )
    role["rules"] = [r for r in role["rules"] if "pods" not in r.get("resources", [])]
    with pytest.raises(AssertionError, match="can't list pods"):
        assert_release_pair(documents, "no own pods rule")


def _umbrella(release: str, *extra: str) -> list[dict]:
    if HELM_BIN is None:
        raise AssertionError("helm is required to render the cluster chart")
    manifest = subprocess.run(
        [
            HELM_BIN,
            "template",
            release,
            str(CLUSTER_DIR / "chart"),
            "--namespace",
            "space",
            "-f",
            str(CLUSTER_DIR / "values.example.yaml"),
            *extra,
        ],
        cwd=REPO_ROOT,
        check=True,
        text=True,
        capture_output=True,
    ).stdout
    return [document for document in yaml.safe_load_all(manifest) if document]


def test_the_deployable_pair_holds_what_its_gate_needs():
    assert_release_pair(_umbrella("space"), "space-cluster")


def test_the_builder_release_runs_no_pair():
    # The builder release deploys no control plane, so nothing of the pair
    # (and no second floor policy) renders there.
    documents = _umbrella(
        "space-builder", "-f", str(CLUSTER_DIR / "chart/values-builder.yaml")
    )
    assert pair_deployments(documents) == []
    assert not [
        d
        for d in documents
        if d.get("kind") == "ValidatingAdmissionPolicy"
        and any(
            part in d["metadata"]["name"]
            for part in ("release-floor", "release-membership")
        )
    ]


def _deployment(documents, name):
    return next(d for d in pair_deployments(documents) if d["metadata"]["name"] == name)


def _policy(
    docs: list[dict],
    which: str = "release-floor",
    kind: str = "ValidatingAdmissionPolicy",
) -> dict:
    return next(
        d for d in docs if d.get("kind") == kind and which in d["metadata"]["name"]
    )


def _drop_validation(
    docs: list[dict], needle: str, which: str = "release-floor"
) -> None:
    validations = _policy(docs, which)["spec"]["validations"]
    validations[:] = [v for v in validations if needle not in v["expression"]]


def _membership_variable(docs, name, old, new):
    (variable,) = [
        v
        for v in _policy(docs, "release-membership")["spec"]["variables"]
        if v["name"] == name
    ]
    assert old in " ".join(variable["expression"].split()), (name, old)
    variable["expression"] = " ".join(variable["expression"].split()).replace(old, new)


def _outsider(**pod) -> dict:
    spec = {"containers": [{"name": "c", "image": "busybox"}], **pod}
    return {
        "kind": "Job",
        "metadata": {"name": "outsider", "namespace": "space"},
        "spec": {"template": {"spec": spec}},
    }


def _main(documents, name):
    return _deployment(documents, name)["spec"]["template"]["spec"]["containers"][0]


def _drop(kind, fragment):
    def mutate(documents):
        documents[:] = [
            d
            for d in documents
            if not (d.get("kind") == kind and fragment in d["metadata"]["name"])
        ]

    return mutate


def _env_set(deployment, name, entry):
    def mutate(documents):
        env = _main(documents, deployment)["env"]
        env[:] = [e for e in env if e["name"] != name] + ([entry] if entry else [])

    return mutate


def _no_floor_binding(deployment):
    def mutate(documents):
        spec = _deployment(documents, deployment)["spec"]["template"]["spec"]
        account = spec.get("serviceAccountName", "default")
        documents[:] = [
            d
            for d in documents
            if not (
                d.get("kind") == "RoleBinding"
                and d["roleRef"]["name"].endswith(("release-floor", "release-order"))
                and any(s.get("name") == account for s in d.get("subjects") or [])
            )
        ]

    return mutate


def _no_floor_verb(verb):
    def mutate(documents):
        for d in documents:
            if d.get("kind") in ("Role", "ClusterRole"):
                for rule in d.get("rules") or []:
                    if "configmaps" in rule.get("resources", []):
                        rule["verbs"] = [v for v in rule["verbs"] if v != verb]

    return mutate


def _no_lease_read(documents):
    for d in documents:
        if d.get("kind") in ("Role", "ClusterRole"):
            d["rules"] = [
                rule
                for rule in d.get("rules") or []
                if not (
                    "leases" in rule.get("resources", [])
                    and "get" in rule.get("verbs", [])
                )
            ]


def _policy_without(resource):
    def mutate(documents):
        policy = _policy(documents)["spec"]
        rules = policy["matchConstraints"]["resourceRules"]
        rules[:] = [rule for rule in rules if resource not in rule["resources"]]

    return mutate


def _flag_on_a_sidecar(documents):
    # The service container runs without the flag; a sidecar carries it.
    spec = _deployment(documents, "space-cluster-controller")["spec"]["template"][
        "spec"
    ]
    flag = CONTRACT["reader_level_flag"] + "="
    claims = []
    for container in spec["containers"]:
        claims += [a for a in container.get("args") or [] if a.startswith(flag)]
        container["args"] = [
            a for a in container.get("args") or [] if not a.startswith(flag)
        ]
    spec["containers"].append({"name": "sidecar", "image": "busybox", "args": claims})


def _level_off_the_build(documents):
    # Label and flag agree, but at a level no binary of this release runs.
    deployment = _deployment(documents, "space-internal-api")
    template = deployment["spec"]["template"]
    template["metadata"]["labels"][CONTRACT["level_label"]] = "9"
    flag = CONTRACT["reader_level_flag"] + "="
    for container in template["spec"]["containers"]:
        container["args"] = [
            flag + "9" if a.startswith(flag) else a for a in container.get("args") or []
        ]


# This release's floor grants, each taken away: derived from the contract,
# so the same cases hold whichever release's chart this is.
FLOOR_MUTATIONS = {
    **{
        f"no floor grant for {deployment}": _no_floor_binding(deployment)
        for deployment in FLOOR_GRANTS
    },
    **{
        f"floor can't {verb}": _no_floor_verb(verb)
        for verb in sorted({verb for verbs in FLOOR_GRANTS.values() for verb in verbs})
    },
}

MUTATIONS = {
    **FLOOR_MUTATIONS,
    **({"no lease read": _no_lease_read} if LEASE_READERS else {}),
    **(
        {"policy misses the probe": _policy_without("configmaps")}
        if "floor_probe" in CONTRACT
        else {}
    ),
    "policy misses pods": _policy_without("pods"),
    **(
        {
            "no apiserver read": lambda docs: [
                d["rules"].__setitem__(
                    slice(None),
                    [
                        rule
                        for rule in d.get("rules") or []
                        if "endpointslices" not in rule.get("resources", [])
                    ],
                )
                for d in docs
                if d.get("kind") in ("Role", "ClusterRole") and d.get("rules")
            ],
            "apiserver read in the pair's namespace": lambda docs: [
                d["metadata"].update(namespace="space")
                for d in docs
                if d.get("kind") in ("Role", "RoleBinding")
                and d["metadata"].get("namespace") == "default"
            ],
        }
        if "apiserver_slice" in CONTRACT
        else {}
    ),
    **(
        {
            "denial without the floor": lambda docs: _policy(docs)["spec"][
                "validations"
            ][0].update(
                messageExpression="'the release floor refuses this ' + object.kind"
            )
        }
        if "floor_denial" in CONTRACT
        else {}
    ),
    # Only a release that binds its label to its binary.
    **(
        {
            "no level flag": lambda docs: [
                container.update(
                    args=[
                        arg
                        for arg in container.get("args") or []
                        if not arg.startswith(CONTRACT["reader_level_flag"] + "=")
                    ]
                )
                for container in _deployment(docs, "space-cluster-controller")["spec"][
                    "template"
                ]["spec"]["containers"]
            ],
            "flag at another level": lambda docs: [
                container.update(
                    args=[
                        CONTRACT["reader_level_flag"] + "=9"
                        if arg.startswith(CONTRACT["reader_level_flag"] + "=")
                        else arg
                        for arg in container.get("args") or []
                    ]
                )
                for container in _deployment(docs, "space-internal-api")["spec"][
                    "template"
                ]["spec"]["containers"]
            ],
            "pod updates unjudged": lambda docs: [
                rule.update(operations=["CREATE"])
                for rule in _policy(docs)["spec"]["matchConstraints"]["resourceRules"]
                if "pods" in rule["resources"]
            ],
            "binding ignores the command": lambda docs: [
                v.update(
                    expression=v["expression"].replace(
                        "has(c.command) && c.command == [variables.serviceCommand]",
                        "true",
                    )
                )
                for v in _policy(docs, "release-membership")["spec"]["variables"]
                if v["name"] == "bound"
            ],
            "binding takes the flag anywhere": lambda docs: [
                v.update(
                    expression=v["expression"]
                    .replace(
                        "c.args[0] == ",
                        "c.args.exists(a, a == ",
                    )
                    .replace("variables.levelLabel)", "variables.levelLabel))")
                )
                for v in _policy(docs, "release-membership")["spec"]["variables"]
                if v["name"] == "bound"
            ],
            "service run by a wrapper": lambda docs: _main(
                docs, "space-internal-api"
            ).update(
                command=["sh", "-c", "exec /opt/space/bin/space-internal-api-svc"]
            ),
            "flag not first": lambda docs: _main(docs, "space-internal-api").update(
                args=_main(docs, "space-internal-api")["args"][1:]
                + _main(docs, "space-internal-api")["args"][:1]
            ),
            "floor always allows": lambda docs: _policy(docs)["spec"]["validations"][
                0
            ].update(expression="true"),
            "floor reads a negative level": lambda docs: _policy(docs)["spec"][
                "validations"
            ][0].update(
                expression=_policy(docs)["spec"]["validations"][0][
                    "expression"
                ].replace("params.data['level'].matches('^[0-9]+$')", "true")
            ),
            "binding unchecked": lambda docs: _drop_validation(
                docs, "variables.bound", "release-membership"
            ),
            "binding waits for the floor": lambda docs: [
                rule.update(operations=["UPDATE"])
                for rule in _policy(docs, "release-membership")["spec"][
                    "matchConstraints"
                ]["resourceRules"]
                if "pods" in rule["resources"]
            ],
            "binding of unlabelled pods": lambda docs: [
                v.update(
                    expression=v["expression"].replace(
                        "variables.levelLabel == ''", "false"
                    )
                )
                for v in _policy(docs, "release-membership")["spec"]["variables"]
                if v["name"] == "bound"
            ],
            "flag on a sidecar": _flag_on_a_sidecar,
            "binding by any container": lambda docs: [
                v.update(
                    expression=v["expression"].replace(
                        "c.name == variables.serviceContainer", "true"
                    )
                )
                for v in _policy(docs, "release-membership")["spec"]["variables"]
                if v["name"] == "bound"
            ],
            "level off the build": _level_off_the_build,
            "membership unchecked": lambda docs: _drop_validation(
                docs, "variables.oldMember", "release-membership"
            ),
            "membership probe admitted": lambda docs: _drop_validation(
                docs, "object.kind != 'ConfigMap'", "release-membership"
            ),
            "membership reads the floor": lambda docs: _policy(
                docs, "release-membership", "ValidatingAdmissionPolicyBinding"
            )["spec"].update(
                paramRef={
                    "name": CONTRACT["floor_config_map"],
                    "parameterNotFoundAction": "Allow",
                }
            ),
            "membership policy not kept": lambda docs: _policy(
                docs, "release-membership"
            )["metadata"].pop("annotations"),
            "membership binding not kept": lambda docs: _policy(
                docs, "release-membership", "ValidatingAdmissionPolicyBinding"
            )["metadata"].pop("annotations"),
            "no membership policy": _drop(
                "ValidatingAdmissionPolicy", "release-membership"
            ),
            "membership of pods unjudged": lambda docs: [
                rule.update(operations=["CREATE"])
                for rule in _policy(docs, "release-membership")["spec"][
                    "matchConstraints"
                ]["resourceRules"]
                if "pods" in rule["resources"]
            ],
            "membership matched by label": lambda docs: [
                condition.update(
                    expression=condition["expression"]
                    + " && has(object.metadata.labels)"
                )
                for condition in _policy(docs, "release-membership")["spec"][
                    "matchConditions"
                ]
            ],
            "identity unchecked": lambda docs: _drop_validation(
                docs, "variables.identified", "release-membership"
            ),
            "identity ignores the account": lambda docs: _membership_variable(
                docs,
                "identified",
                "!(variables.account in",
                "!(false && variables.account in",
            ),
            "identity ignores the binary": lambda docs: _membership_variable(
                docs, "identified", "size(variables.runsBinary) == 0", "true"
            ),
            "identity ignores the arguments": lambda docs: _membership_variable(
                docs, "runsBinary", "|| (has(c.args)", "&& (has(c.args)"
            ),
            "identity ignores init containers": lambda docs: _membership_variable(
                docs,
                "everyContainer",
                "+ (has(object.spec.initContainers)",
                "+ [] + (false && has(object.spec.initContainers)",
            ),
            "identity ignores the old account field": lambda docs: _membership_variable(
                docs, "account", ": has(object.spec.serviceAccount) ?", ": false ?"
            ),
            "a member outside the pair accounts": lambda docs: _deployment(
                docs, "space-internal-api"
            )["spec"]["template"]["spec"].update(serviceAccountName="default"),
            "a pair binary on a sidecar": lambda docs: _deployment(
                docs, "space-internal-api"
            )["spec"]["template"]["spec"]["containers"].append(
                {"name": "copy", "command": ["/space/bin/space-cluster-controller"]}
            ),
            "an outsider runs as a pair account": lambda docs: docs.append(
                _outsider(serviceAccountName="space-cluster-controller")
            ),
            "an outsider runs a pair binary": lambda docs: docs.append(
                _outsider(
                    containers=[
                        {
                            "name": "c",
                            "command": [
                                "sh",
                                "-c",
                                "/opt/space/bin/space-internal-api-svc",
                            ],
                        }
                    ]
                )
            ),
            "membership left unmatched": lambda docs: [
                condition.update(
                    expression=condition["expression"].replace(
                        "object.kind != 'ConfigMap'", "object.kind == 'Pod'"
                    )
                )
                for condition in _policy(docs, "release-membership")["spec"][
                    "matchConditions"
                ]
            ],
            "policy not kept": lambda docs: _policy(docs)["metadata"].pop(
                "annotations"
            ),
            "policy binding not kept": lambda docs: _policy(
                docs, kind="ValidatingAdmissionPolicyBinding"
            )["metadata"].pop("annotations"),
        }
        if "reader_level_flag" in CONTRACT
        else {}
    ),
    # Only a release whose fence is its cluster's request deadline.
    **(
        {
            "no request deadline": _env_set(
                "space-admin-api", CONTRACT["apiserver_request_timeout_env"], None
            ),
            "request deadline past an hour": _env_set(
                "space-cluster-controller",
                CONTRACT["apiserver_request_timeout_env"],
                {"name": CONTRACT["apiserver_request_timeout_env"], "value": "3601"},
            ),
        }
        if "apiserver_request_timeout_env" in CONTRACT
        else {}
    ),
    # Only a release whose gate reads the election counts on it.
    **(
        {
            "election from a ref": lambda docs: _main(docs, "space-cluster-controller")[
                "env"
            ].append(
                {
                    "name": CONTRACT["leader_election_enabled_env"],
                    "valueFrom": {"configMapKeyRef": {"name": "x", "key": "y"}},
                }
            )
        }
        if "leader_election_enabled_env" in CONTRACT
        else {}
    ),
    "recreate": lambda docs: _deployment(docs, "space-internal-api")["spec"].update(
        strategy={"type": "Recreate"}
    ),
    "unavailable": lambda docs: _deployment(docs, "space-cluster-controller")["spec"][
        "strategy"
    ]["rollingUpdate"].update(maxUnavailable=1),
    "no surge": lambda docs: _deployment(docs, "space-admin-api")["spec"]["strategy"][
        "rollingUpdate"
    ].update(maxSurge=0),
    "no readiness": lambda docs: _main(docs, "space-internal-api").pop(
        "readinessProbe"
    ),
    "startup on readyz": lambda docs: _main(docs, "space-api")["startupProbe"][
        "httpGet"
    ].update(path="/readyz"),
    "liveness on readyz": lambda docs: _main(docs, "space-cluster-controller").update(
        livenessProbe={"httpGet": {"path": "/readyz", "port": 1}}
    ),
    "no pod name": _env_set("space-cluster-controller", "SPACE_K8S_POD_NAME", None),
    "selector misses admin": _env_set(
        "space-cluster-controller",
        "SPACE_RELEASE_ORDER_API_PODS",
        {
            "name": "SPACE_RELEASE_ORDER_API_PODS",
            "value": "app.kubernetes.io/name in (space-api,space-internal-api)",
        },
    ),
    "selector reaches the api": _env_set(
        "space-cluster-controller",
        "SPACE_RELEASE_ORDER_CONTROLLER_PODS",
        {
            "name": "SPACE_RELEASE_ORDER_CONTROLLER_PODS",
            "value": "app.kubernetes.io/instance=space",
        },
    ),
    "dispatcher from a ref": lambda docs: _main(docs, "space-cluster-controller")[
        "env"
    ].append(
        {
            "name": "SPACE_PUBLIC_OPERATION_DISPATCHER_ENABLED",
            "valueFrom": {"configMapKeyRef": {"name": "x", "key": "y"}},
        }
    ),
    "controller container renamed": lambda docs: _main(
        docs, "space-cluster-controller"
    ).update(name="controller"),
    "no pods list for the controller": lambda docs: [
        _drop("RoleBinding", name)(docs)
        for name in (
            "cluster-controller-node-service-pods",
            "cluster-controller-release-order",
        )
    ],
    "no floor policy": _drop("ValidatingAdmissionPolicy", "release-floor"),
    "no floor binding": _drop("ValidatingAdmissionPolicyBinding", "release-floor"),
    "policy fails open": lambda docs: _policy(docs)["spec"].update(
        failurePolicy="Ignore"
    ),
}


# The scripts that wait for the API before they drive it.
API_WAITS = [
    "scripts/tests/run-local-smokes.sh",
    "scripts/tests/lib/bootstrap-kind-stack.sh",
    "bazel/systemtest/verify-stack.sh",
]


def test_every_wait_for_the_api_reads_readiness():
    # The API answers `/healthz` from its bind while it starts (its startup
    # probe's path) and every other route `503` until it is ready, so a wait
    # that reads `/healthz` would drive an API that isn't serving yet.
    for path in API_WAITS:
        text = (REPO_ROOT / path).read_text()
        waits = re.findall(r"(?:API_URL[^\s\"]*|:80[89]0)/healthz", text)
        assert not waits, (path, waits)


@pytest.mark.parametrize("mutation", sorted(MUTATIONS))
def test_the_pair_check_refuses_each_broken_render(mutation):
    documents = _umbrella("space")
    MUTATIONS[mutation](documents)
    with pytest.raises(AssertionError):
        assert_release_pair(documents, mutation)


README = REPO_ROOT / "docs/transmuter/g7-shared-core/README.md"
RELEASE_ORDER = REPO_ROOT / "crates/l40_api/control/plane/src/release_order.rs"
FLOOR_POLICY = "infra/space/kind/charts/space-api-local/templates/release-floor.yaml"


def _policy_of(text: str) -> str:
    # The policy and its binding: what N+1's probe is judged by.
    return text.split("\n---\n# What this chart's release-order gate", 1)[0].rstrip()


def _digest(text: str) -> str:
    return hashlib.sha256(_policy_of(text).encode()).hexdigest()


# The release N this release pins (`contract.release_n`, N+1 only): the
# commit deployed everywhere first, and the digest of the floor policy it
# renders, which N+1's probe is judged by.
RELEASE_N = CONTRACT.get("release_n")


@pytest.mark.skipif(not RELEASE_N, reason="only N+1 pins a release N")
def test_the_pinned_release_n_is_one_commit_that_renders_this_floor_policy():
    # N+1 goes ready only once N's api chart's policy refuses its probe, so
    # the N it names must be one commit everywhere, and the policy that
    # commit renders must be this tree's. Hermetic: the contract carries the
    # pin and the policy's digest, and the docs that name the pin are this
    # test's data.
    pin = RELEASE_N["commit"]
    readme = README.read_text()
    named = re.findall(r"^\| N \| `([0-9a-f]{10,40})`", readme, re.M)
    named += re.findall(r"`([0-9a-f]{10})`\) deployed everywhere first", readme)
    named += re.findall(
        r"requires release N \(`([0-9a-f]{10})`", RELEASE_ORDER.read_text()
    )
    assert len(named) >= 3 and set(named) == {pin}, (pin, named)
    ours = (REPO_ROOT / FLOOR_POLICY).read_text()
    assert _digest(ours) == RELEASE_N["floor_policy_sha256"], pin


@pytest.mark.skipif(not RELEASE_N, reason="only N+1 pins a release N")
def test_the_pinned_commit_renders_the_policy_its_digest_names():
    # Where the pinned commit is at hand (a checkout that fetched N's
    # branch; the KinD lane checks the same of the N it deploys), what it
    # renders must be what the digest names. A commit that is there but
    # doesn't render the policy fails.
    pin = RELEASE_N["commit"]
    if not (REPO_ROOT / ".git").exists():
        pytest.skip("no checkout to read the pinned commit from")
    present = subprocess.run(
        ["git", "cat-file", "-e", f"{pin}^{{commit}}"],
        cwd=REPO_ROOT,
        capture_output=True,
    )
    if present.returncode != 0:
        pytest.skip(f"the pinned commit {pin} isn't fetched into this checkout")
    git = subprocess.run(
        ["git", "show", f"{pin}:{FLOOR_POLICY}"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert git.returncode == 0, (pin, git.stderr)
    assert _digest(git.stdout) == RELEASE_N["floor_policy_sha256"], pin


# The releases this one must admit the pods of, rolled back to or still
# running beside it: the release it is deployed over (`release_base`), and
# for N+1 the pinned N.
PREVIOUS = [
    release["commit"]
    for release in (CONTRACT.get("release_base"), CONTRACT.get("release_n"))
    if release
]


# What each previous release renders of the pair, as the pair policy reads
# it (`trimmed`): declared data, so the check of it holds without a
# checkout (Bazel's runfiles have none). Regenerate it on each re-pin; the
# check below holds it to each commit where the checkout has one.
PREVIOUS_RELEASES = Path(__file__).parent / "fixtures/previous_releases.json"


def _previous_pair(commit: str) -> list[dict]:
    return json.loads(PREVIOUS_RELEASES.read_text())[commit]


def _render_at(commit: str, tmp_path) -> list[dict] | None:
    """The Kind pair's charts as `commit` renders them, where the checkout has it."""
    if not (REPO_ROOT / ".git").exists():
        return None
    present = subprocess.run(
        ["git", "cat-file", "-e", f"{commit}^{{commit}}"],
        cwd=REPO_ROOT,
        capture_output=True,
    )
    if present.returncode != 0:
        return None
    archive = subprocess.run(
        ["git", "archive", commit, "infra/space/kind/charts"],
        cwd=REPO_ROOT,
        capture_output=True,
        check=True,
    )
    subprocess.run(["tar", "-x", "-C", str(tmp_path)], input=archive.stdout, check=True)
    charts = tmp_path / "infra/space/kind/charts"
    return [
        document
        for chart in KIND_MIXES
        for document in render(charts / chart.name, "space")
    ]


def _render_previous(commit: str, tmp_path) -> list[dict] | None:
    rendered = _render_at(commit, tmp_path)
    if rendered is None:
        return None
    return [
        trimmed(d)
        for d in rendered
        if d.get("kind") == "Deployment"
        and (d["spec"]["template"]["metadata"].get("labels") or {}).get(NAME_LABEL)
        in PAIR
    ]


@pytest.mark.skipif(not (PREVIOUS and LEVEL_FLAG), reason="no binding to hold")
def test_the_previous_releases_are_the_ones_the_fixture_holds():
    assert set(json.loads(PREVIOUS_RELEASES.read_text())) == set(PREVIOUS)


@pytest.mark.skipif(not (PREVIOUS and LEVEL_FLAG), reason="no binding to hold")
@pytest.mark.parametrize("commit", PREVIOUS)
def test_every_previous_release_renders_pods_the_pair_policy_admits(commit):
    # The pair policy stays installed (Helm keeps it) under a rollback and
    # beside an older chart still rolling, so every pair Deployment a
    # previous release renders must be one it admits, or that release could
    # never replace a pod again.
    deployments = _previous_pair(commit)
    names = {
        d["spec"]["template"]["metadata"]["labels"][NAME_LABEL] for d in deployments
    }
    assert names == PAIR, (commit, names)
    binding = service_binding(_kind_pair())
    refused = [
        d["metadata"]["name"] for d in deployments if not pair_policy_admits(d, binding)
    ]
    assert not refused, (commit, refused)


@pytest.mark.skipif(not (PREVIOUS and LEVEL_FLAG), reason="no binding to hold")
@pytest.mark.parametrize("commit", PREVIOUS)
def test_the_fixture_is_what_each_previous_release_renders(commit, tmp_path):
    # Where the checkout has the commit, the fixture is its render.
    rendered = _render_previous(commit, tmp_path)
    if rendered is None:
        pytest.skip(f"the previous release {commit} isn't in this checkout")
    key = lambda d: d["metadata"]["name"]  # noqa: E731
    assert sorted(rendered, key=key) == sorted(_previous_pair(commit), key=key), commit


def test_the_pair_policy_model_refuses_what_it_does_not_know_by_what_it_runs():
    # The model the previous-release check applies, against this release's
    # own pair: it admits each as rendered, and refuses each once its flag
    # is dropped or a wrapper runs its binary, once its label is dropped or
    # changed while it runs its binary, or once a sidecar runs a pair
    # binary; without a level, it admits it, and it admits a member under
    # another pair account. An outsider running as a pair account is
    # refused too.
    documents = _kind_pair()
    binding = service_binding(documents)
    for deployment in pair_deployments(documents):
        assert pair_policy_admits(deployment, binding)
        name = deployment["spec"]["template"]["metadata"]["labels"][NAME_LABEL]
        for broken in ("flag", "wrapper", "unlabelled", "relabelled", "sidecar"):
            copy = yaml.safe_load(yaml.safe_dump(deployment))
            labels = copy["spec"]["template"]["metadata"]["labels"]
            pod = copy["spec"]["template"]["spec"]
            if broken == "unlabelled":
                del labels[NAME_LABEL]
                labels.pop(CONTRACT["level_label"], None)
            elif broken == "relabelled":
                labels[NAME_LABEL] = "a-copy"
            elif broken == "sidecar":
                pod["containers"].append(
                    {"name": "copy", "command": [binding.commands[name]]}
                )
            for container in pod["containers"]:
                if container["name"] != binding.containers[name]:
                    continue
                if broken == "flag":
                    container["args"] = container["args"][1:]
                elif broken == "wrapper":
                    container["command"] = ["/bin/sh", "-c", *container["command"]]
            assert not pair_policy_admits(copy, binding), (name, broken)
        unlabelled = yaml.safe_load(yaml.safe_dump(deployment))
        del unlabelled["spec"]["template"]["metadata"]["labels"][
            CONTRACT["level_label"]
        ]
        for container in unlabelled["spec"]["template"]["spec"]["containers"]:
            container.pop("args", None)
        assert pair_policy_admits(unlabelled, binding), name
        swapped = yaml.safe_load(yaml.safe_dump(deployment))
        pod = swapped["spec"]["template"]["spec"]
        pod["serviceAccountName"] = sorted(
            binding.accounts - {pod.get("serviceAccountName")}
        )[0]
        assert pair_policy_admits(swapped, binding), name
        outsider = {
            "kind": "Deployment",
            "metadata": {"name": "outsider"},
            "spec": {
                "template": {
                    "metadata": {"labels": {NAME_LABEL: "outsider"}},
                    "spec": {
                        "serviceAccountName": pod["serviceAccountName"],
                        "containers": [{"name": "c"}],
                    },
                }
            },
        }
        assert not pair_policy_admits(outsider, binding), name


def _selects(selector, labels) -> bool:
    # The equality and not-exists terms the smoke's selectors use.
    for term in selector.split(","):
        if term.startswith("!"):
            if term[1:] in labels:
                return False
        else:
            key, _, value = term.partition("=")
            if labels.get(key) != value:
                return False
    return True


def test_the_smoke_contenders_are_members_the_pair_policy_admits():
    # The leader-election smoke derives its contender pods from the live
    # controller Deployment; each must be a pod the pair policy admits, and
    # none may be adopted by the Deployment, its PDB or the smoke's view of
    # the healthy replicas.
    documents = _kind_pair()
    binding = service_binding(documents)
    controller = next(
        d
        for d in pair_deployments(documents)
        if d["spec"]["template"]["metadata"]["labels"].get(NAME_LABEL)
        == "space-cluster-controller"
    )
    selectors = [
        d["spec"]["selector"]["matchLabels"]
        for d in documents
        if d.get("kind") in ("Deployment", "PodDisruptionBudget")
        and d.get("spec", {}).get("selector", {}).get("matchLabels", {}).get(NAME_LABEL)
        == "space-cluster-controller"
    ]
    assert len(selectors) >= 2, selectors
    env = {"SPACE_SMOKE_PROBE": "1"}
    for pod, own in (
        (
            refused_contender_pod(controller, node="n", env=env),
            REFUSED_CONTENDER_SELECTOR,
        ),
        (
            budget_contender_pod(controller, node="n", env=env),
            BUDGET_CONTENDER_SELECTOR,
        ),
    ):
        as_deployment = {
            "kind": "Deployment",
            "metadata": {"name": pod["metadata"]["name"]},
            "spec": {"template": {"metadata": pod["metadata"], "spec": pod["spec"]}},
        }
        labels = pod["metadata"]["labels"]
        assert pair_policy_admits(as_deployment, binding), pod["metadata"]["name"]
        assert _selects(own, labels), (own, labels)
        assert not _selects(KIND_CONTROLLER_SELECTOR, labels), labels
        for match in selectors:
            assert any(labels.get(k) != v for k, v in match.items()), (match, labels)
    healthy = controller["spec"]["template"]["metadata"]["labels"]
    assert _selects(KIND_CONTROLLER_SELECTOR, healthy), healthy


# What the pinned release N's charts grant each identity of the pair, as
# `pair_grants` reads them: declared data, regenerated on each re-pin and
# held to the commit below where the checkout has it.
RELEASE_N_GRANTS = Path(__file__).parent / "fixtures/release_n_grants.json"


def _namespace(document: dict) -> str:
    return document["metadata"].get("namespace") or "space"


def _roles(documents: list[dict]) -> dict[tuple[str, str, str], dict]:
    # Keyed as the smoke's refused_contender_identity reads them: kind,
    # namespace ("" for a ClusterRole) and name.
    return {
        (
            d["kind"],
            _namespace(d) if d["kind"] == "Role" else "",
            d["metadata"]["name"],
        ): d
        for d in documents
        if d.get("kind") in ("Role", "ClusterRole")
    }


def grants_of(documents: list[dict], subjects: set[str]) -> dict[str, list[list[str]]]:
    """Every grant the rendered RBAC gives each of `subjects`, ServiceAccounts.

    One entry per namespace ("" for a ClusterRole's), API group, resource,
    name ("*" for any) and verb, sorted.
    """
    roles = _roles(documents)
    grants: dict[str, set[tuple[str, ...]]] = {subject: set() for subject in subjects}
    for binding in documents:
        if binding.get("kind") not in ("RoleBinding", "ClusterRoleBinding"):
            continue
        where = _namespace(binding) if binding["kind"] == "RoleBinding" else ""
        ref = binding["roleRef"]
        role = roles[(ref["kind"], where if ref["kind"] == "Role" else "", ref["name"])]
        for subject in binding.get("subjects") or []:
            if (
                subject.get("kind") != "ServiceAccount"
                or subject.get("name") not in subjects
            ):
                continue
            grants[subject["name"]] |= {
                (where, group, resource, name, verb)
                for rule in role.get("rules") or []
                for group in rule.get("apiGroups") or [""]
                for resource in rule.get("resources") or []
                for name in rule.get("resourceNames") or ["*"]
                for verb in rule.get("verbs") or []
            }
    return {
        subject: sorted(map(list, held)) for subject, held in sorted(grants.items())
    }


def pair_grants(documents: list[dict]) -> dict[str, list[list[str]]]:
    """Every grant the rendered RBAC gives each pair Deployment's ServiceAccount."""
    return grants_of(
        documents,
        {
            template_service_account(d)
            for d in documents
            if d.get("kind") == "Deployment"
            and (d["spec"]["template"]["metadata"].get("labels") or {}).get(NAME_LABEL)
            in PAIR
        },
    )


@pytest.mark.skipif(not RELEASE_N, reason="only N+1 pins a release N")
def test_the_pinned_release_n_grants_the_pair_what_this_release_grants():
    # A rollback to N replaces this release's Roles with N's while N+1's
    # pods still run (and N's wait on them to drain what they marked), and
    # a roll to N+1 replaces N's while N's still run: so a pod of either
    # release that restarts under either chart holds what its gate needs
    # only if both charts grant the pair the same.
    fixture = json.loads(RELEASE_N_GRANTS.read_text())
    assert fixture["commit"] == RELEASE_N["commit"]
    assert pair_grants(_kind_pair()) == fixture["grants"]


@pytest.mark.skipif(not RELEASE_N, reason="only N+1 pins a release N")
def test_the_grants_fixture_is_what_the_pinned_release_renders(tmp_path):
    rendered = _render_at(RELEASE_N["commit"], tmp_path)
    if rendered is None:
        pytest.skip(f"the pinned commit {RELEASE_N['commit']} isn't in this checkout")
    assert pair_grants(rendered) == json.loads(RELEASE_N_GRANTS.read_text())["grants"]


def test_a_grant_one_release_drops_is_one_the_pair_check_sees():
    # The check compares every grant: a verb gone from one Role is a
    # difference.
    documents = _kind_pair()
    held = pair_grants(documents)
    for document in documents:
        if document.get("kind") == "Role" and document["metadata"]["name"].endswith(
            "cluster-controller-release-order"
        ):
            for rule in document["rules"]:
                if "space-release-floor" in (rule.get("resourceNames") or []):
                    rule["verbs"] = [v for v in rule["verbs"] if v != "delete"]
    assert pair_grants(documents) != held


def test_the_refused_contender_holds_every_controller_grant_but_a_leases():
    # The leader-election smoke's refused contender runs the controller's
    # template under a copy of the controller's grants, those that reach a
    # Lease dropped (refused_contender_identity): so its gate reads what the
    # controller's reads, the floor and the pods, and its election can't.
    documents = _kind_pair()
    controller = next(
        d
        for d in pair_deployments(documents)
        if d["spec"]["template"]["metadata"]["labels"][NAME_LABEL]
        == "space-cluster-controller"
    )
    source = template_service_account(controller)
    bindings = [
        {**d, "metadata": {**d["metadata"], "namespace": _namespace(d)}}
        if d["kind"] == "RoleBinding"
        else d
        for d in documents
        if d.get("kind") in ("RoleBinding", "ClusterRoleBinding")
    ]
    identity = refused_contender_identity(bindings, _roles(documents), source)
    granted = {
        _namespace(b)
        for b in bindings
        if b["kind"] == "RoleBinding"
        and any(
            s.get("kind") == "ServiceAccount" and s.get("name") == source
            for s in b.get("subjects") or []
        )
    }
    assert granted <= set(REFUSED_CONTENDER_NAMESPACES), granted
    assert {
        d["metadata"]["namespace"] for d in identity if d["kind"] == "RoleBinding"
    } == granted
    held = grants_of(documents, {source})[source]
    contender = grants_of([*documents, *identity], {REFUSED_CONTENDER_SERVICE_ACCOUNT})[
        REFUSED_CONTENDER_SERVICE_ACCOUNT
    ]
    assert any(grant[2] == "leases" for grant in held), "the controller holds its Lease"
    assert contender == [grant for grant in held if grant[2] != "leases"]
    for needed in (
        ["space", "", "configmaps", "space-release-floor", "get"],
        ["space", "", "pods", "*", "list"],
    ):
        assert needed in contender, needed
