"""Cross-resource API isolation and autoscaler ownership boundaries."""

from kind_chart_render import (
    API_CHART,
    CLUSTER_CONTROLLER_CHART,
    KIND_DIR,
    env_by_name,
    object_named,
    render,
)

DATA_PLANE_CHART = KIND_DIR / "charts/space-data-plane-local"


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


def test_the_controller_rolls_with_its_old_replicas_leading_at_any_count():
    # A replica is Ready only once its release order is met, so the old
    # replicas must stay until then: with one replica as with several.
    for replicas in ("1", "2"):
        documents = render(
            CLUSTER_CONTROLLER_CHART, "space", "--set", f"replicaCount={replicas}"
        )
        controller = object_named(documents, "Deployment", "space-cluster-controller")
        strategy = controller["spec"]["strategy"]
        assert strategy == {
            "type": "RollingUpdate",
            "rollingUpdate": {"maxUnavailable": 0, "maxSurge": 1},
        }, replicas
