"""Every render of the release pair holds what its gate needs.

One assertion (`release_pair_chart.assert_release_pair`) over the Kind
harness's charts, installed together as the harness installs them and with
the value mixes that change a pair Deployment's replicas or strategy, and
over the deployable `space-cluster` umbrella: the two can't drift apart.
"""

from __future__ import annotations

import re
import subprocess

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
from release_pair_chart import assert_release_pair, pair_deployments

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
    documents = []
    for chart in KIND_MIXES:
        args = (
            *(_kind_values(chart) if kind else ()),
            *(mix if chart == varied else ()),
        )
        documents.extend(render(chart, "space", *args))
    assert_release_pair(documents, f"kind {varied.name} {mix} kind={kind}")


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
    # renders there.
    documents = _umbrella(
        "space-builder", "-f", str(CLUSTER_DIR / "chart/values-builder.yaml")
    )
    assert pair_deployments(documents) == []


def _deployment(documents, name):
    return next(d for d in pair_deployments(documents) if d["metadata"]["name"] == name)


def _labels(documents, name):
    return next(
        d["spec"]["template"]["metadata"]["labels"]
        for d in documents
        if d.get("kind") == "Deployment"
        and d["spec"]["template"]["metadata"]
        .get("labels", {})
        .get("app.kubernetes.io/name")
        == name
    )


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


MUTATIONS = {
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
    "api ready on healthz": lambda docs: _main(docs, "space-api")["readinessProbe"][
        "httpGet"
    ].update(path="/healthz"),
    "admin ready on healthz": lambda docs: _main(docs, "space-admin-api")[
        "readinessProbe"
    ]["httpGet"].update(path="/healthz"),
    "controller ready on its process": lambda docs: _main(
        docs, "space-cluster-controller"
    ).update(readinessProbe={"exec": {"command": ["true"]}}),
    "selector hides older apis": lambda docs: _main(docs, "space-cluster-controller")[
        "env"
    ].append(
        {
            "name": "SPACE_RELEASE_ORDER_API_PODS",
            "value": next(
                e["value"]
                for e in _main(docs, "space-cluster-controller")["env"]
                if e["name"] == "SPACE_RELEASE_ORDER_API_PODS"
            )
            + ",space.pplx.net/reader-level",
        }
    ),
    "api level behind": lambda docs: _labels(docs, "space-api").update(
        {"space.pplx.net/reader-level": "2"}
    ),
    "controller level malformed": lambda docs: _labels(
        docs, "space-cluster-controller"
    ).update({"space.pplx.net/reader-level": "bad"}),
    "controller selector too broad": lambda docs: _main(docs, "space-api")[
        "env"
    ].append(
        {
            "name": "SPACE_RELEASE_ORDER_CONTROLLER_PODS",
            "value": "app.kubernetes.io/name notin "
            "(space-api,space-admin-api,space-internal-api)",
        }
    ),
    "startup on readyz": lambda docs: _main(docs, "space-api")["startupProbe"][
        "httpGet"
    ].update(path="/readyz"),
    "liveness on readyz": lambda docs: _main(docs, "space-cluster-controller").update(
        livenessProbe={"httpGet": {"path": "/readyz", "port": 1}}
    ),
    "no pod name": _env_set("space-api", "SPACE_K8S_POD_NAME", None),
    "selector misses admin": _env_set(
        "space-cluster-controller",
        "SPACE_RELEASE_ORDER_API_PODS",
        {
            "name": "SPACE_RELEASE_ORDER_API_PODS",
            "value": "app.kubernetes.io/name in (space-api,space-internal-api)",
        },
    ),
    "selector reaches the controller": _env_set(
        "space-admin-api",
        "SPACE_RELEASE_ORDER_API_PODS",
        {
            "name": "SPACE_RELEASE_ORDER_API_PODS",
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
    "dispatcher through envFrom": lambda docs: _main(
        docs, "space-cluster-controller"
    ).update(
        env=[
            e
            for e in _main(docs, "space-cluster-controller")["env"]
            if e["name"] != "SPACE_PUBLIC_OPERATION_DISPATCHER_ENABLED"
        ],
        envFrom=[{"configMapRef": {"name": "x"}}],
    ),
    "controller container renamed": lambda docs: _main(
        docs, "space-cluster-controller"
    ).update(name="controller"),
    "no pods list for the controller": _drop(
        "RoleBinding", "cluster-controller-node-service-pods"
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
