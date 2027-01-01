#!/usr/bin/env bash
# G4 Phase A end to end: git intent -> Postgres -> operator -> CAPD node groups.
# Runs eight scenarios against the rig from bringup.sh and asserts invariants
# after each. KEEP=1 leaves the rig up; otherwise it is torn down at the end.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
STATE="${G4_STATE:-$HOME/.cache/g4-dynamic-infra}"
export PATH="$HOME/.local/bin:$PATH" G4_STATE="$STATE" PYTHONDONTWRITEBYTECODE=1
LOG="$STATE/run.log"
mkdir -p "$STATE"

bash "$HERE/bringup.sh"

MGMT_KC="$STATE/g4-mgmt.kubeconfig"; MGMT_CTX=kind-g4-mgmt
W1_KC="$STATE/g4-w1.kubeconfig"; W1_CTX=g4-w1-admin@g4-w1
km() { kubectl --kubeconfig "$MGMT_KC" --context "$MGMT_CTX" "$@"; }
kw() { kubectl --kubeconfig "$W1_KC" --context "$W1_CTX" "$@"; }
g4() { python3 "$HERE/g4.py" "$@"; }
pg() { docker exec -i g4-pg psql -X -q -At -v ON_ERROR_STOP=1 -U postgres -d fleet -c "$1"; }
pass=0
ok() { pass=$((pass + 1)); echo "  PASS $*"; }
die() { echo "  FAIL $*" >&2; g4 status g4-w1 >&2 || true; exit 1; }
expect() { [[ "$2" == "$3" ]] && ok "$1 ($2)" || die "$1: got '$2', want '$3'"; }
scenario() { echo; echo "== $*"; }

replicas() { km -n default get machinedeployment "g4-w1-$1" -o jsonpath='{.spec.replicas}'; }
ready_nodes() {
  kw get nodes -l "space.pplx.net/node-group=$1" \
    -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' | grep -c True || true
}
wait_replicas_settled() {  # group count: wait until the MD has exactly count nodes
  for _ in $(seq 120); do
    [[ "$(kw get nodes -l "space.pplx.net/node-group=$1" --no-headers 2>/dev/null | wc -l)" -eq "$2" ]] && return 0
    sleep 5
  done
  die "$1 never settled at $2 nodes"
}

# Sandbox invariants: every running record has exactly one Ready pod on the
# node it names; stopped records never move.
check_sandboxes() {  # expected_group
  python3 - "$W1_KC" "$W1_CTX" "$1" <<'EOF'
import json, subprocess, sys
kc, ctx, group = sys.argv[1:]
k = lambda *a: json.loads(subprocess.check_output(["kubectl", "--kubeconfig", kc, "--context", ctx, *a, "-o", "json"]))
cms = {c["metadata"]["name"][4:]: c["data"] for c in k("-n", "sbx", "get", "cm", "-l", "g4.pplx/sandbox-record=true")["items"]}
pods = [p for p in k("-n", "sbx", "get", "pods")["items"] if not p["metadata"].get("deletionTimestamp")]
nodes = {n["metadata"]["name"]: n["metadata"]["labels"].get("space.pplx.net/node-group") for n in k("get", "nodes")["items"]}
bad = []
for sid, rec in cms.items():
    mine = [p for p in pods if p["metadata"]["labels"].get("g4.pplx/sandbox") == sid]
    if rec["state"] == "stopped":
        if mine: bad.append(f"stopped {sid} has pods")
        continue
    if rec["state"] != "running": bad.append(f"{sid} state {rec['state']}")
    if len(mine) != 1: bad.append(f"{sid} has {len(mine)} pods")
    for p in mine:
        ready = any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))
        if not ready: bad.append(f"{sid} pod not ready")
        if p["spec"].get("nodeName") != rec["node"]: bad.append(f"{sid} record says {rec['node']}, pod on {p['spec'].get('nodeName')}")
        if p["metadata"]["name"] != f"sbx-{sid}-g{rec['gen']}": bad.append(f"{sid} pod/gen mismatch")
    if group and nodes.get(rec["node"]) != group: bad.append(f"{sid} on {nodes.get(rec['node'])}, want {group}")
running = sum(r["state"] == "running" for r in cms.values())
stopped = {s: r for s, r in cms.items() if r["state"] == "stopped"}
print(json.dumps({"running": running, "stopped": len(stopped), "stopped_gen": sorted({r["gen"] for r in stopped.values()}), "bad": bad}))
sys.exit(1 if bad else 0)
EOF
}

# While a rollout runs, sample (a) the machines asked for, sum of both
# MachineDeployments' replicas, which must stay <= N + H, and (b) Ready,
# schedulable worker nodes, which must never drop below N.
sampler_start() {
  ( while :; do
      r=$(km -n default get machinedeployment -o jsonpath='{range .items[*]}{.spec.replicas}{"+"}{end}' 2>/dev/null)0
      s=$(kw get nodes -l space.pplx.net/node-group \
            -o jsonpath='{range .items[*]}{.spec.unschedulable}{"|"}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' 2>/dev/null | grep -c '^|True' || true)
      echo "$((r)) $s"; sleep 2
    done ) >"$STATE/samples" & SAMPLER=$!
}
sampler_stop() { kill "$SAMPLER" 2>/dev/null || true; wait "$SAMPLER" 2>/dev/null || true; }
peak_replicas() { awk '{print $1}' "$STATE/samples" | sort -n | tail -1; }
min_schedulable() { awk '{print $2}' "$STATE/samples" | sort -n | head -1; }

# The intent repo stands in for the reviewed git repo: each commit is a merged PR.
INTENT="$STATE/intent"
rm -rf "$INTENT"; mkdir -p "$INTENT"
git -C "$INTENT" init -q -b main
git -C "$INTENT" config user.email g4@example.invalid; git -C "$INTENT" config user.name g4-rig
intent() {  # active rollout_json message [green_size]
  python3 - "$INTENT/g4-w1.yaml" "$1" "$2" "${4:-}" <<'EOF'
import json, sys
path, active, rollout, override = sys.argv[1:]
g = lambda name, ref: {"provider": "capd", "provider_ref": ref, "role": "active" if name == active else "standby",
                       "desired_size": 3 if name == active else 0, "min_size": 0, "max_size": 6, "spec_version": "v1.34.0"}
d = {"cluster": "g4-w1", "node_groups": {"blue": g("blue", "g4-w1-blue"), "green": g("green", "g4-w1-green")}}
if override: d["node_groups"]["green"]["desired_size"] = int(override)
if rollout != "null": d["rollout"] = json.loads(rollout)
open(path, "w").write(json.dumps(d, indent=2) + "\n")
EOF
  git -C "$INTENT" add g4-w1.yaml && git -C "$INTENT" commit -q -m "$3"
  git -C "$INTENT" rev-parse HEAD
}
events() { pg "SELECT count(*) FROM node_group_events WHERE action = '$1'${2:+ AND rollout_id = $2};"; }
last_rollout() { pg "SELECT id FROM node_group_rollouts ORDER BY id DESC LIMIT 1;"; }
rollout_state() { pg "SELECT state FROM node_group_rollouts WHERE id = $1;"; }

# Fresh store every run.
pg "DROP TABLE IF EXISTS node_group_events, node_group_rollout_items, node_group_rollouts, node_groups CASCADE;" >/dev/null
docker exec -i g4-pg psql -X -q -v ON_ERROR_STOP=1 -U postgres -d fleet <"$HERE/schema.sql"
kw delete namespace sbx --ignore-not-found --wait=true >/dev/null
# A rerun on a kept rig starts from blue=3, green=0.
km -n default patch machinedeployment g4-w1-green --type merge -p '{"spec":{"replicas":0}}' >/dev/null
km -n default patch machinedeployment g4-w1-blue --type merge -p '{"spec":{"replicas":3}}' >/dev/null
wait_replicas_settled green 0; wait_replicas_settled blue 3

scenario "1. git intent syncs into the fleet store with its commit SHA"
SHA1=$(intent blue null "intent: g4-w1 blue active at 3")
g4 sync "$INTENT/g4-w1.yaml"
expect "node_groups rows carry the commit" "$(pg "SELECT string_agg(DISTINCT source_sha, ',') FROM node_groups;")" "$SHA1"
expect "sync audited as git actor" "$(pg "SELECT actor FROM node_group_events WHERE action='synced' ORDER BY id DESC LIMIT 1;")" "git:$SHA1"
g4 reconcile g4-w1
expect "reconcile is a no-op on a converged cluster" "$(events drift_corrected)" 0

scenario "2. an out-of-band (console) resize is reverted to git intent and audited"
km -n default patch machinedeployment g4-w1-blue --type merge -p '{"spec":{"replicas":4}}' >/dev/null
g4 reconcile g4-w1
expect "blue replicas back at intent" "$(replicas blue)" 3
expect "drift correction audited" "$(pg "SELECT detail->>'observed' || '->' || (detail->>'desired') FROM node_group_events WHERE action='drift_corrected';")" "4->3"
wait_replicas_settled blue 3

scenario "3. the store rejects an unsafe plan (k > H) and keeps the old intent"
intent green '{"from":"blue","to":"green","headroom":1,"batch_size":2}' "bad: k > H" >/dev/null
if g4 sync "$INTENT/g4-w1.yaml"; then die "k > H was accepted"; fi
expect "intent unchanged" "$(pg "SELECT source_sha FROM node_groups WHERE name='blue';")" "$SHA1"
expect "no rollout created" "$(pg "SELECT count(*) FROM node_group_rollouts;")" 0
git -C "$INTENT" revert --no-edit HEAD >/dev/null

echo "seeding 6 running and 2 stopped sandboxes on blue"
python3 -c "import sys; sys.path.insert(0, '$HERE'); from provider_capd import Kubectl; from fake_drain import FakeDrain; FakeDrain(Kubectl('$W1_KC', '$W1_CTX')).seed('blue', 6, 2)"
check_sandboxes blue >/dev/null && ok "seeded sandboxes healthy"
STOPPED_BEFORE=$(kw -n sbx get cm -l g4.pplx/sandbox-record=true -o jsonpath='{range .items[?(@.data.state=="stopped")]}{.metadata.name}={.data.node}/{.data.gen}{"\n"}{end}')

scenario "4. one PR flips blue -> green; the operator rolls it out (H=1, k=1)"
km -n default annotate machinedeployment g4-w1-green space.pplx.net/rollout-owner- >/dev/null
SHA4=$(intent green '{"from":"blue","to":"green","headroom":1,"batch_size":1}' "rollout: g4-w1 blue -> green")
g4 sync "$INTENT/g4-w1.yaml"
R=$(last_rollout)
if g4 run g4-w1; then die "operator acted on a group it does not own"; fi
expect "refusal audited" "$(events refused_not_owner)" 1
expect "nothing moved without ownership" "$(replicas green)" 0
km -n default annotate machinedeployment g4-w1-green space.pplx.net/rollout-owner=fleet-operator >/dev/null
intent green '{"from":"blue","to":"green","headroom":1,"batch_size":1}' "edit green size mid-rollout" 5 >/dev/null
if g4 sync "$INTENT/g4-w1.yaml"; then die "a size edit mid-rollout was accepted"; fi
ok "size edit to an in-rollout group rejected"
git -C "$INTENT" revert --no-edit HEAD >/dev/null
sampler_start
g4 run g4-w1
sampler_stop
expect "rollout done" "$(rollout_state "$R")" done
expect "blue drained to 0" "$(replicas blue)" 0
wait_replicas_settled blue 0
expect "green carries the fleet" "$(ready_nodes green)" 3
P=$(peak_replicas); [[ "$P" -le 4 ]] && ok "peak machines $P <= N+H=4" || die "peak machines $P > 4"
M=$(min_schedulable); [[ "$M" -ge 3 ]] && ok "schedulable workers never below N=3 (min $M)" || die "schedulable workers fell to $M"
check_sandboxes green && ok "all running sandboxes moved to green, none lost"
STOPPED_AFTER=$(kw -n sbx get cm -l g4.pplx/sandbox-record=true -o jsonpath='{range .items[?(@.data.state=="stopped")]}{.metadata.name}={.data.node}/{.data.gen}{"\n"}{end}')
expect "stopped sandboxes untouched" "$STOPPED_AFTER" "$STOPPED_BEFORE"
expect "one removal event per source node" "$(events source_node_removed "$R")" 3
expect "every rollout event names the operator or git" \
  "$(pg "SELECT count(*) FROM node_group_events WHERE rollout_id = $R AND actor NOT LIKE 'system:%' AND actor NOT LIKE 'git:%';")" 0

scenario "5. green -> blue (H=2, k=2) paused by a human mid-way, then resumed"
intent blue '{"from":"green","to":"blue","headroom":2,"batch_size":2}' "rollout: g4-w1 green -> blue" >/dev/null
g4 sync "$INTENT/g4-w1.yaml"
R=$(last_rollout)
sampler_start
g4 run g4-w1 >"$STATE/run5.log" 2>&1 & RUN=$!
for _ in $(seq 180); do [[ "$(events source_node_removed "$R")" -ge 1 ]] && break; sleep 2; done
G4_ACTOR=human:oncall g4 pause g4-w1
set +e; wait "$RUN"; rc=$?; set -e
expect "operator stopped at a checkpoint" "$rc" 3
expect "state paused" "$(rollout_state "$R")" paused
expect "no node left mid-drain" "$(pg "SELECT count(*) FROM node_group_rollout_items WHERE rollout_id=$R AND state='draining';")" 0
expect "pause audited with the human actor" "$(pg "SELECT actor FROM node_group_events WHERE rollout_id=$R AND action='rollout_paused';")" human:oncall
check_sandboxes "" >/dev/null && ok "sandboxes healthy while paused"
g4 run g4-w1 >/dev/null || [[ $? -eq 3 ]]
expect "run does nothing while paused" "$(rollout_state "$R")" paused
G4_ACTOR=human:oncall g4 resume g4-w1
g4 run g4-w1
sampler_stop
expect "rollout done" "$(rollout_state "$R")" done
wait_replicas_settled green 0
P=$(peak_replicas); [[ "$P" -le 5 ]] && ok "peak machines $P <= N+H=5" || die "peak machines $P > 5"
M=$(min_schedulable); [[ "$M" -ge 3 ]] && ok "schedulable workers never below N=3 (min $M)" || die "schedulable workers fell to $M"
check_sandboxes blue && ok "all running sandboxes on blue, none lost"

scenario "6. crash between drain and remove; a second operator is fenced; restart resumes; 409 is back-pressure"
intent green '{"from":"blue","to":"green","headroom":1,"batch_size":1}' "rollout: g4-w1 blue -> green again" >/dev/null
g4 sync "$INTENT/g4-w1.yaml"
R=$(last_rollout)
CP=$(kw get nodes -l node-role.kubernetes.io/control-plane -o jsonpath='{.items[0].metadata.name}')
kw annotate node "$CP" g4.pplx/draining=true --overwrite >/dev/null   # someone else's evacuation holds the only slot
( sleep 40; kw annotate node "$CP" g4.pplx/draining- >/dev/null ) & FREE=$!
set +e; G4_EVAC_CAP=1 G4_LEASE_S=30 G4_CRASH_AFTER=drain g4 run g4-w1; rc=$?; set -e
wait "$FREE" || true
expect "operator crashed after a drain" "$rc" 137
[[ "$(events drain_backpressure "$R")" -ge 1 ]] && ok "evacuation-cap 409 treated as back-pressure" || die "no back-pressure event"
expect "one node drained, not yet removed" "$(pg "SELECT count(*) FROM node_group_rollout_items WHERE rollout_id=$R AND state='drained';")" 1
if G4_OPERATOR_ID=system:g4-operator@second g4 run g4-w1; then die "second operator ran inside the lease"; fi
expect "second writer fenced by the lease" "$(events lease_denied "$R")" 1
sleep 31
G4_OPERATOR_ID=system:g4-operator@restarted g4 run g4-w1
expect "rollout done after restart" "$(rollout_state "$R")" done
expect "each source node removed exactly once" "$(events source_node_removed "$R")" 3
wait_replicas_settled blue 0
check_sandboxes green && ok "no sandbox lost across the crash"

scenario "7. a not-clean preview with failure budget 0 fails the rollout; reconcile refuses; abort; revert PR"
intent blue '{"from":"green","to":"blue","headroom":1,"batch_size":1,"failure_budget":0}' "rollout: g4-w1 green -> blue (pinned)" >/dev/null
g4 sync "$INTENT/g4-w1.yaml"
R=$(last_rollout)
FIRST=$(pg "SELECT node FROM node_group_rollout_items WHERE rollout_id=$R ORDER BY node LIMIT 1;")
kw annotate node "$FIRST" g4.pplx/pin=true --overwrite >/dev/null   # the drain engine will refuse this node
set +e; g4 run g4-w1; rc=$?; set -e
expect "operator stops on budget exhaustion" "$rc" 2
expect "rollout failed" "$(rollout_state "$R")" failed
expect "no green node removed" "$(events source_node_removed "$R")" 0
if g4 reconcile g4-w1; then die "reconcile converged a failed intent"; fi
ok "reconcile refuses to converge the failed intent"
G4_ACTOR=human:oncall g4 abort g4-w1
expect "rollout aborted" "$(rollout_state "$R")" aborted
expect "no cordoned green node" "$(kw get nodes -l space.pplx.net/node-group=green -o jsonpath='{.items[*].spec.unschedulable}')" ""
git -C "$INTENT" revert --no-edit HEAD >/dev/null
kw annotate node "$FIRST" g4.pplx/pin- >/dev/null
g4 sync "$INTENT/g4-w1.yaml"
R=$(last_rollout)
g4 run g4-w1
expect "revert rollout done" "$(rollout_state "$R")" done
g4 reconcile g4-w1
wait_replicas_settled blue 0
expect "back at the pre-incident shape: green" "$(replicas green)" 3
check_sandboxes green && ok "no sandbox lost through fail, abort and revert"

scenario "8. audit trail"
pg "SELECT actor, action, count(*) FROM node_group_events GROUP BY 1, 2 ORDER BY 1, 2;" | sed 's/^/  /'
expect "every row has an actor" "$(pg "SELECT count(*) FROM node_group_events WHERE actor IS NULL OR actor = '';")" 0
expect "every synced intent is a commit in the intent repo" \
  "$(for s in $(pg "SELECT DISTINCT substr(actor, 5) FROM node_group_events WHERE actor LIKE 'git:%';"); do git -C "$INTENT" cat-file -e "$s^{commit}" 2>/dev/null || echo "$s"; done)" ""

echo
echo "ALL $pass CHECKS PASSED"
if [[ "${KEEP:-0}" != 1 ]]; then
  kind delete cluster --name g4-mgmt >/dev/null 2>&1 || true
  docker rm -f g4-pg >/dev/null 2>&1 || true
  docker ps -aq --filter name=g4-w1 | xargs -r docker rm -f >/dev/null
fi
