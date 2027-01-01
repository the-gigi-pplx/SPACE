"""Cross-resource API isolation and autoscaler ownership boundaries."""

from kind_chart_render import (
    API_CHART,
    CLUSTER_CONTROLLER_CHART,
    KIND_DIR,
    REPO_ROOT,
    env_by_name,
    object_named,
    render,
)

DATA_PLANE_CHART = KIND_DIR / "charts/space-data-plane-local"
INTERNAL_API_CHART = KIND_DIR / "charts/space-internal-api-local"


def test_autoscalers_own_the_replica_counts():
    for chart in (API_CHART, DATA_PLANE_CHART):
        documents = render(chart, "space")
        autoscalers = [doc for doc in documents if doc.get("kind") == "HorizontalPodAutoscaler"]
        assert autoscalers, f"{chart.name} renders no autoscaler"
        for autoscaler in autoscalers:
            target = autoscaler["spec"]["scaleTargetRef"]
            assert target["kind"] == "Deployment"
            deployment = object_named(documents, target["kind"], target["name"])
            assert "replicas" not in deployment["spec"], target["name"]


def test_the_admin_surface_runs_apart_from_the_shared_service():
    documents = render(API_CHART, "space")
    admin = object_named(documents, "Deployment", "space-admin-api")
    container = admin["spec"]["template"]["spec"]["containers"][0]
    args = container["args"]
    assert args[args.index("--surface") + 1] == "admin"
    assert "SPACE_INGRESS_ACTIVATION_LISTEN" not in env_by_name(admin)
    labels = admin["spec"]["template"]["metadata"]["labels"]
    for service in ("space-api", "space-api-entry"):
        selector = object_named(documents, "Service", service)["spec"]["selector"]
        assert not all(labels.get(key) == value for key, value in selector.items()), service


# The label every release-order-gated replica carries
# (crates/l40_api/control/plane/src/release_order/pods.rs).
READER_LEVEL_LABEL = "space.pplx.net/reader-level"

# Value mixes that change a gated Deployment's replica count or strategy.
GATED_RENDERS = (
    (API_CHART, ()),
    (API_CHART, ("--set", "autoscaling.enabled=false")),
    (API_CHART, ("--set", "admin.replicas=2")),
    (INTERNAL_API_CHART, ("--set", "replicas=1")),
    (INTERNAL_API_CHART, ()),
    (CLUSTER_CONTROLLER_CHART, ("--set", "replicaCount=1")),
    (CLUSTER_CONTROLLER_CHART, ("--set", "replicaCount=2")),
)


def test_every_gated_deployment_rolls_with_its_old_replicas_serving():
    # A gated replica is Ready only once its release order is met, so the
    # replicas it replaces must stay until then: with one replica as with
    # several, on every surface. Every Deployment whose pods carry the reader
    # level runs the gate or is read by it, so none can Recreate.
    gated = set()
    for chart, args in GATED_RENDERS:
        for document in render(chart, "space", *args):
            if document.get("kind") != "Deployment":
                continue
            labels = document["spec"]["template"]["metadata"].get("labels") or {}
            if READER_LEVEL_LABEL not in labels:
                continue
            name = document["metadata"]["name"]
            gated.add(name)
            strategy = document["spec"]["strategy"]
            assert strategy["type"] == "RollingUpdate", (name, args)
            assert strategy["rollingUpdate"]["maxUnavailable"] == 0, (name, args)
            assert strategy["rollingUpdate"]["maxSurge"] not in (0, "0", "0%"), (name, args)
    assert {"space-api", "space-admin-api", "space-internal-api", "space-cluster-controller"} <= gated, gated


def test_no_gated_replica_is_restarted_for_holding():
    # A gated replica holds unready for as long as its release order is unmet,
    # so nothing that restarts a container may read readiness: no startup or
    # liveness probe on /readyz. The API answers /healthz from its bind and
    # bounds its own boot after the hold (BOOT_BUDGET,
    # crates/l40_api/api/src/run.rs).
    probed = set()
    for chart, args in GATED_RENDERS:
        for document in render(chart, "space", *args):
            if document.get("kind") != "Deployment":
                continue
            labels = document["spec"]["template"]["metadata"].get("labels") or {}
            if READER_LEVEL_LABEL not in labels:
                continue
            for container in document["spec"]["template"]["spec"]["containers"]:
                for probe in ("startupProbe", "livenessProbe"):
                    spec = container.get(probe)
                    if spec is None:
                        continue
                    probed.add((document["metadata"]["name"], probe))
                    path = (spec.get("httpGet") or {}).get("path")
                    assert path != "/readyz", (document["metadata"]["name"], probe, args)
    assert ("space-api", "startupProbe") in probed, probed


# The release-order gate's declared single-version mode
# (crates/l40_api/control/plane/src/release_order.rs): it lets a replica start
# outside a pod without the pair's pods as evidence. A rollout runs under a
# chart, so no chart may set it; a replica refuses it in a pod as well.
SINGLE_VERSION_ENV = "SPACE_RELEASE_ORDER_SINGLE_VERSION"

CHART_DIRS = (KIND_DIR / "charts", REPO_ROOT / "infra/space/cluster")


def test_no_chart_declares_a_single_version_run():
    scanned = 0
    for chart_dir in CHART_DIRS:
        assert chart_dir.is_dir(), chart_dir
        for path in chart_dir.rglob("*"):
            if not path.is_file():
                continue
            scanned += 1
            text = path.read_bytes().decode("utf-8", errors="replace")
            assert SINGLE_VERSION_ENV not in text, path.relative_to(REPO_ROOT)
    assert scanned > 0
    for chart in (API_CHART, CLUSTER_CONTROLLER_CHART):
        for document in render(chart, "space"):
            assert SINGLE_VERSION_ENV not in str(document), chart.name
