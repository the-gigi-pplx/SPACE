#!/usr/bin/env bash
# Bring up the G4 Phase A rig on a Linux docker host: a KinD management
# cluster running Cluster API + CAPD, a Postgres container standing in for the
# fleet store, and one CAPD workload cluster with blue and green
# MachineDeployments. Idempotent: rerunning skips what already exists.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
STATE="${G4_STATE:-$HOME/.cache/g4-dynamic-infra}"
mkdir -p "$STATE" "$HOME/.local/bin"
export PATH="$HOME/.local/bin:$PATH"

CAPI_VERSION="${CAPI_VERSION:-v1.15.1}"
KIND_NODE_IMAGE="${KIND_NODE_IMAGE:-kindest/node:v1.34.0}"
MGMT=g4-mgmt
MGMT_CTX="kind-$MGMT"
MGMT_KC="$STATE/$MGMT.kubeconfig"
km() { kubectl --kubeconfig "$MGMT_KC" --context "$MGMT_CTX" "$@"; }
W1=g4-w1
W1_KUBECONFIG="$STATE/$W1.kubeconfig"

if ! command -v clusterctl >/dev/null || [[ "$(clusterctl version -o short 2>/dev/null)" != "$CAPI_VERSION" ]]; then
  curl -sSfL -o "$HOME/.local/bin/clusterctl" \
    "https://github.com/kubernetes-sigs/cluster-api/releases/download/$CAPI_VERSION/clusterctl-linux-amd64"
  chmod +x "$HOME/.local/bin/clusterctl"
fi

if ! kind get clusters | grep -qx "$MGMT"; then
  cat >"$STATE/mgmt-kind.yaml" <<EOF
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
networking:
  ipFamily: ipv4
nodes:
  - role: control-plane
    image: $KIND_NODE_IMAGE
    extraMounts:
      - hostPath: /var/run/docker.sock
        containerPath: /var/run/docker.sock
EOF
  kind create cluster --name "$MGMT" --kubeconfig "$MGMT_KC" --config "$STATE/mgmt-kind.yaml" --wait 120s
fi

if ! km get ns capd-system >/dev/null 2>&1; then
  CLUSTER_TOPOLOGY=true clusterctl init --kubeconfig "$MGMT_KC" --kubeconfig-context "$MGMT_CTX" \
    --core "cluster-api:$CAPI_VERSION" \
    --bootstrap "kubeadm:$CAPI_VERSION" \
    --control-plane "kubeadm:$CAPI_VERSION" \
    --infrastructure "docker:$CAPI_VERSION" \
    --wait-providers
fi

if ! docker inspect g4-pg >/dev/null 2>&1; then
  docker run -d --name g4-pg --network kind -e POSTGRES_PASSWORD=g4 -e POSTGRES_DB=fleet \
    -p 127.0.0.1:55432:5432 postgres:16-alpine >/dev/null
fi
for _ in $(seq 60); do
  docker exec g4-pg pg_isready -U postgres -d fleet >/dev/null 2>&1 && break
  sleep 1
done
docker exec -i -e PGOPTIONS="-c client_min_messages=warning" g4-pg psql -q -v ON_ERROR_STOP=1 -U postgres -d fleet <"$HERE/schema.sql"

km apply -f "$HERE/manifests/g4-w1.yaml" >/dev/null
echo "waiting for the g4-w1 control plane"
km wait --for=jsonpath='{.status.initialization.controlPlaneInitialized}'=true \
  --timeout=600s "cluster/$W1"
clusterctl get kubeconfig "$W1" --kubeconfig "$MGMT_KC" --kubeconfig-context "$MGMT_CTX" >"$W1_KUBECONFIG"
# The kubeconfig points at the CAPD load balancer's address on the kind
# docker network, which only this host can reach.
W1_CTX="$W1-admin@$W1"
kw() { kubectl --kubeconfig "$W1_KUBECONFIG" --context "$W1_CTX" "$@"; }

if ! kw get ds -n kube-system kindnet >/dev/null 2>&1; then
  kw apply -f "$HERE/manifests/kindnet.yaml" >/dev/null
fi
echo "waiting for blue nodes"
for _ in $(seq 120); do
  ready=$(kw get nodes -l space.pplx.net/node-group=blue \
    -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' | grep -c True || true)
  [[ "$ready" -ge 3 ]] && break
  sleep 5
done
kw get nodes -o wide
echo "rig up: mgmt context $MGMT_CTX, workload kubeconfig $W1_KUBECONFIG, pg 127.0.0.1:55432"
