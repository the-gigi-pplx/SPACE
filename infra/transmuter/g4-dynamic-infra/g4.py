#!/usr/bin/env python3
"""G4 Phase A operator: node-group intent from git, trajectory in Postgres.

    g4.py sync DESIRED.yaml      upsert git intent (actor git:<sha>); plan a rollout when the active role moves
    g4.py reconcile CLUSTER      converge provider sizes to intent when no rollout is live
    g4.py run CLUSTER            drive the live rollout to done, paused, failed or aborted
    g4.py pause|resume|abort CLUSTER [--actor human:NAME]
    g4.py status CLUSTER

Three owners, one writer each: the node-group spec (template) is declared in
git manifests; intent (which group is active, its size, the rollout
parameters) is a git YAML synced into Postgres with its commit SHA; the
trajectory (intermediate sizes, per-node progress) belongs to this operator.
Every actuation appends a node_group_events row. The operator only touches a
MachineDeployment annotated space.pplx.net/rollout-owner=fleet-operator.

The rollout loop is the drain v2 two-group process: hold target at
min(N, H + (N - source)), drain at most k source nodes per step once the
target has capacity for them, remove each drained node with
terminate-and-decrement, and treat the drain engine's 409 as back-pressure.

Stdlib only. Postgres via `docker exec g4-pg psql`; kubectl always with an
explicit --kubeconfig and --context.
"""

import argparse
import json
import os
import socket
import subprocess
import sys
import time

from fake_drain import EvacuationCapExceeded, DrainFailed, FakeDrain, COHORT_TAINT
from provider_capd import CapdProvider, Kubectl, ProviderError

STATE = os.environ.get("G4_STATE", os.path.expanduser("~/.cache/g4-dynamic-infra"))
OWNER = "fleet-operator"
ME = os.environ.get("G4_OPERATOR_ID", f"system:g4-operator@{socket.gethostname()}:{os.getpid()}")
LEASE_S = int(os.environ.get("G4_LEASE_S", "20"))
CRASH_AFTER = os.environ.get("G4_CRASH_AFTER")  # test hook: "drain" -> exit after a drain


# --- Postgres ----------------------------------------------------------------
def q(v):
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return str(v)
    if isinstance(v, (dict, list)):
        v = json.dumps(v, sort_keys=True)
    return "'" + str(v).replace("'", "''") + "'"


def sql(stmt, check=True):
    p = subprocess.run(
        ["docker", "exec", "-i", "-e", "PGOPTIONS=-c client_min_messages=warning", "g4-pg",
         "psql", "-X", "-q", "-At", "-F", "\t", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "fleet"],
        input=stmt, capture_output=True, text=True)
    if check and p.returncode != 0:
        raise SystemExit(f"sql failed: {p.stderr.strip()}\n{stmt}")
    if p.returncode != 0:
        return None
    return [line.split("\t") for line in p.stdout.splitlines() if line]


def event(actor, cluster, action, rollout_id=None, **detail):
    sql(f"INSERT INTO node_group_events (actor, cluster, rollout_id, action, detail) VALUES "
        f"({q(actor)}, {q(cluster)}, {q(rollout_id)}, {q(action)}, {q(detail)});")


# --- desired-state file --------------------------------------------------------
def load_desired(path):
    """A deliberately tiny YAML subset: the file is JSON-compatible YAML."""
    with open(path) as f:
        text = f.read()
    body = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))
    return json.loads(body)


def source_sha(path):
    sha = os.environ.get("G4_SOURCE_SHA")
    if sha:
        return sha
    p = subprocess.run(["git", "-C", os.path.dirname(os.path.abspath(path)), "log", "-1",
                        "--format=%H", "--", os.path.basename(path)], capture_output=True, text=True)
    sha = p.stdout.strip()
    dirty = subprocess.run(["git", "-C", os.path.dirname(os.path.abspath(path)), "diff", "--quiet",
                            "HEAD", "--", os.path.basename(path)]).returncode
    if not sha:
        return "uncommitted"
    return sha + ("+dirty" if dirty else "")


# --- wiring -------------------------------------------------------------------
def wiring(cluster):
    mgmt = Kubectl(os.path.join(STATE, "g4-mgmt.kubeconfig"), "kind-g4-mgmt")
    wl = Kubectl(os.path.join(STATE, f"{cluster}.kubeconfig"), f"{cluster}-admin@{cluster}")
    return CapdProvider(mgmt, wl), FakeDrain(wl, cap=int(os.environ.get("G4_EVAC_CAP", "2"))), wl


def groups(cluster):
    rows = sql(f"SELECT name, provider_ref, role, desired_size, min_size, max_size, spec_version, source_sha "
               f"FROM node_groups WHERE cluster = {q(cluster)} ORDER BY name;")
    keys = ["name", "ref", "role", "desired", "min", "max", "spec", "sha"]
    out = {}
    for r in rows:
        g = dict(zip(keys, r))
        for k in ("desired", "min", "max"):
            g[k] = int(g[k])
        out[g["name"]] = g
    return out


def live_rollout(cluster):
    rows = sql(f"SELECT id, source_group, target_group, state, headroom, batch_size, failure_budget, "
               f"failures, source_sha FROM node_group_rollouts WHERE cluster = {q(cluster)} "
               f"AND state IN ('planned','running','paused') ORDER BY id DESC LIMIT 1;")
    if not rows:
        return None
    keys = ["id", "source", "target", "state", "H", "k", "budget", "failures", "sha"]
    r = dict(zip(keys, rows[0]))
    for k in ("id", "H", "k", "budget", "failures"):
        r[k] = int(r[k])
    return r


def require_owner(provider, cluster, refs):
    for ref in refs:
        owner = provider.owner(ref)
        if owner != OWNER:
            event(ME, cluster, "refused_not_owner", ref=ref, owner=owner)
            raise SystemExit(f"{ref}: rollout-owner is {owner!r}, not {OWNER!r}; refusing to actuate")


# --- commands -----------------------------------------------------------------
def latest_rollout(cluster):
    rows = sql(f"SELECT id, state, source_sha FROM node_group_rollouts WHERE cluster = {q(cluster)} "
               "ORDER BY id DESC LIMIT 1;")
    return {"id": int(rows[0][0]), "state": rows[0][1], "sha": rows[0][2]} if rows else None


def cmd_sync(args):
    """Upsert git intent; when the file moves the active role, plan the rollout.

    One transaction: if the store rejects the rollout (k > H, a second live
    rollout), the intent is not written either.
    """
    d = load_desired(args.file)
    cluster, sha = d["cluster"], source_sha(args.file)
    actor = f"git:{sha}"
    live = live_rollout(cluster)
    current = groups(cluster)
    for name, g in d["node_groups"].items():
        cur = current.get(name)
        if live and cur and name in (live["source"], live["target"]) and \
                (cur["desired"] != g["desired_size"] or cur["role"] != g["role"]):
            event(actor, cluster, "sync_rejected", live["id"], group=name,
                  reason="operator owns size and role of groups in a live rollout")
            raise SystemExit(f"sync rejected: rollout {live['id']} is {live['state']}; "
                             f"{name} size/role is operator-owned until it finishes or is aborted")
    stmts = []
    for name, g in d["node_groups"].items():
        stmts.append(
            "INSERT INTO node_groups (cluster, name, provider, provider_ref, role, desired_size, min_size, "
            "max_size, spec_version, source_sha) VALUES "
            f"({q(cluster)}, {q(name)}, {q(g['provider'])}, {q(g['provider_ref'])}, {q(g['role'])}, "
            f"{g['desired_size']}, {g['min_size']}, {g['max_size']}, {q(g['spec_version'])}, {q(sha)}) "
            "ON CONFLICT (cluster, name) DO UPDATE SET provider = EXCLUDED.provider, "
            "provider_ref = EXCLUDED.provider_ref, role = EXCLUDED.role, desired_size = EXCLUDED.desired_size, "
            "min_size = EXCLUDED.min_size, max_size = EXCLUDED.max_size, spec_version = EXCLUDED.spec_version, "
            "source_sha = EXCLUDED.source_sha, updated_at = now();")
    r = d.get("rollout")
    plan = None
    if r and not live:
        to_cur = current.get(r["to"])
        flips = d["node_groups"][r["to"]]["role"] == "active" and (to_cur is None or to_cur["role"] != "active")
        if flips:
            last = latest_rollout(cluster)
            if last and last["state"] == "failed":
                event(actor, cluster, "sync_rejected", last["id"], reason="previous rollout failed; abort it first")
                raise SystemExit(f"sync rejected: rollout {last['id']} failed; abort it before planning another")
            provider, _, _ = wiring(cluster)
            src = d["node_groups"][r["from"]]
            nodes = provider.describe(src["provider_ref"], r["from"])["nodes"]
            arr = "ARRAY[" + ", ".join(q(n) for n in nodes) + "]::text[]"
            stmts.append(
                "WITH r AS (INSERT INTO node_group_rollouts (cluster, source_group, target_group, headroom, "
                f"batch_size, failure_budget, source_sha) VALUES ({q(cluster)}, {q(r['from'])}, {q(r['to'])}, "
                f"{r['headroom']}, {r['batch_size']}, {r.get('failure_budget', 0)}, {q(sha)}) RETURNING id) "
                f"INSERT INTO node_group_rollout_items (rollout_id, node) SELECT r.id, n FROM r, unnest({arr}) n;")
            plan = {"source": r["from"], "target": r["to"], "N": len(nodes), "H": r["headroom"],
                    "k": r["batch_size"], "nodes": nodes}
    if sql("BEGIN;\n" + "\n".join(stmts) + "\nCOMMIT;", check=False) is None:
        event(actor, cluster, "sync_rejected", reason="store constraint (1 <= k <= H, one live rollout)")
        raise SystemExit("sync rejected by the store: CHECK 1 <= k <= H or one live rollout per cluster")
    event(actor, cluster, "synced", groups=sorted(d["node_groups"]))
    if plan:
        rid = live_rollout(cluster)["id"]
        event(actor, cluster, "rollout_planned", rid, **plan)
        print(f"synced {cluster} from {sha}; planned rollout {rid}")
    else:
        print(f"synced {cluster} from {sha}")


def cmd_reconcile(args):
    cluster = args.cluster
    provider, _, _ = wiring(cluster)
    live = live_rollout(cluster)
    if live:
        print(f"rollout {live['id']} is {live['state']}; reconcile defers to it")
        return
    gs = groups(cluster)
    last = latest_rollout(cluster)
    if last and last["state"] in ("failed", "aborted") and any(g["sha"] == last["sha"] for g in gs.values()):
        event(ME, cluster, "reconcile_refused", last["id"], reason=f"intent {last['sha']} was {last['state']}")
        raise SystemExit(f"reconcile refused: the intent at {last['sha'][:12]} belongs to rollout "
                         f"{last['id']} ({last['state']}); land a revert in git")
    require_owner(provider, cluster, [g["ref"] for g in gs.values()])
    for g in gs.values():
        have = provider.describe(g["ref"], g["name"])["replicas"]
        if have != g["desired"]:
            provider.set_size(g["ref"], g["desired"])
            event(ME, cluster, "drift_corrected", group=g["name"], observed=have,
                  desired=g["desired"], intent_sha=g["sha"])
            print(f"{g['name']}: {have} -> {g['desired']} (intent {g['sha'][:12]})")


def set_state(cluster, rid, state, actor, frm, **detail):
    rows = sql(f"UPDATE node_group_rollouts SET state = {q(state)}, updated_at = now() "
               f"WHERE id = {rid} AND state IN ({', '.join(q(s) for s in frm)}) RETURNING id;")
    if rows:
        event(actor, cluster, f"rollout_{state}", rid, **detail)
    return bool(rows)


def cmd_control(args):
    live = latest_rollout(args.cluster)
    if not live or live["state"] in ("done", "aborted"):
        raise SystemExit("no live or failed rollout")
    rid, actor = live["id"], args.actor
    if args.cmd == "pause":
        ok = set_state(args.cluster, rid, "paused", actor, ["planned", "running"])
    elif args.cmd == "resume":
        ok = set_state(args.cluster, rid, "running", actor, ["paused"])
    else:
        ok = set_state(args.cluster, rid, "aborted", actor, ["planned", "running", "paused", "failed"])
        if ok:
            _, drain, _ = wiring(args.cluster)
            for (node,) in sql(f"SELECT node FROM node_group_rollout_items WHERE rollout_id = {rid} "
                               "AND state IN ('pending','draining','failed');"):
                drain.uncordon(node)
            sql(f"UPDATE node_group_rollout_items SET state = 'skipped', lease_owner = NULL, "
                f"updated_at = now() WHERE rollout_id = {rid} AND state IN ('pending','draining','failed');")
    print(f"rollout {rid}: {args.cmd} {'ok' if ok else 'no-op'}")


def acquire(rid):
    rows = sql(f"UPDATE node_group_rollouts SET owner = {q(ME)}, owner_until = now() + interval '{LEASE_S} seconds' "
               f"WHERE id = {rid} AND (owner IS NULL OR owner = {q(ME)} OR owner_until < now()) RETURNING id;")
    return bool(rows)


def rollout_state(rid):
    return sql(f"SELECT state FROM node_group_rollouts WHERE id = {rid};")[0][0]


def items(rid):
    rows = sql(f"SELECT node, state, attempts FROM node_group_rollout_items WHERE rollout_id = {rid} ORDER BY node;")
    return [{"node": n, "state": s, "attempts": int(a)} for n, s, a in rows]


def set_item(rid, node, state, detail=None):
    sql(f"UPDATE node_group_rollout_items SET state = {q(state)}, detail = {q(detail)}, "
        f"lease_owner = {q(ME if state == 'draining' else None)}, "
        f"lease_until = {'now() + interval ' + q(str(LEASE_S) + ' seconds') if state == 'draining' else 'NULL'}, "
        f"attempts = attempts + {1 if state == 'draining' else 0}, updated_at = now() "
        f"WHERE rollout_id = {rid} AND node = {q(node)};")


def untaint(wl, nodes, cluster, rid):
    for n in nodes:
        p = wl("taint", "nodes", n, f"{COHORT_TAINT}-", check=False)
        if p.returncode == 0:
            event(ME, cluster, "target_activated", rid, node=n)


def cmd_run(args):
    cluster = args.cluster
    provider, drain, wl = wiring(cluster)
    live = live_rollout(cluster)
    if not live:
        raise SystemExit("no live rollout")
    rid = live["id"]
    if live["state"] == "paused":
        print(f"rollout {rid} is paused")
        return 3
    if not acquire(rid):
        event(ME, cluster, "lease_denied", rid)
        raise SystemExit(f"rollout {rid} is leased by another operator")
    try:
        return drive(cluster, provider, drain, wl, live, args.timeout)
    finally:  # a crash (os._exit) skips this, so its lease must expire
        sql(f"UPDATE node_group_rollouts SET owner = NULL, owner_until = NULL "
            f"WHERE id = {rid} AND owner = {q(ME)};")


def drive(cluster, provider, drain, wl, live, timeout):
    rid = live["id"]
    gs = groups(cluster)
    src, tgt = gs[live["source"]], gs[live["target"]]
    require_owner(provider, cluster, [src["ref"], tgt["ref"]])
    set_state(cluster, rid, "running", ME, ["planned"])
    H, k = live["H"], live["k"]
    N = len(items(rid))
    event(ME, cluster, "operator_started", rid, N=N, H=H, k=k)
    deadline = time.time() + timeout

    while time.time() < deadline:
        if not acquire(rid):
            raise SystemExit("lost the rollout lease")
        state = rollout_state(rid)
        if state != "running":
            event(ME, cluster, "operator_stopped", rid, state=state)
            print(f"rollout {rid}: {state}")
            return 0 if state == "done" else 3

        its = items(rid)
        removed = sum(i["state"] in ("removed", "skipped") for i in its)
        # A drained-but-not-removed node (crash between drain and remove) is finished first.
        for i in its:
            if i["state"] == "drained":
                res = provider.remove(src["ref"], i["node"])
                set_item(rid, i["node"], "removed", json.dumps(res))
                event(ME, cluster, "source_node_removed", rid, node=i["node"], **res)
        its = items(rid)
        removed = sum(i["state"] in ("removed", "skipped") for i in its)
        pending = [i for i in its if i["state"] in ("pending", "draining")]

        want_target = min(N, H + removed)
        tdesc = provider.describe(tgt["ref"], tgt["name"])
        if tdesc["replicas"] < want_target:
            provider.set_size(tgt["ref"], want_target)
            event(ME, cluster, "target_resized", rid, frm=tdesc["replicas"], to=want_target,
                  rule="min(N, H + (N - source))")
        untaint(wl, tdesc["ready"], cluster, rid)

        if not pending:
            if len(tdesc["ready"]) >= N:
                set_state(cluster, rid, "done", ME, ["running"], target_ready=len(tdesc["ready"]))
                print(f"rollout {rid}: done")
                return 0
            time.sleep(3)
            continue

        # Capacity before draining: schedulable target nodes not yet carrying a
        # drained node's load must cover the batch, so the fleet never drops
        # below N schedulable nodes.
        spare = len(tdesc["ready"]) - removed
        batch = pending[:min(k, spare)]
        if not batch:
            time.sleep(3)
            continue

        for i in batch:
            node = i["node"]
            verdict = drain.preview(node)
            if verdict != "clean":
                fails = int(sql(f"UPDATE node_group_rollouts SET failures = failures + 1 WHERE id = {rid} "
                                "RETURNING failures;")[0][0])
                event(ME, cluster, "preview_not_clean", rid, node=node, failures=fails, budget=live["budget"])
                if fails > live["budget"]:
                    set_item(rid, node, "failed", verdict)
                    set_state(cluster, rid, "failed", ME, ["running"], reason="failure budget exceeded",
                              failures=fails, budget=live["budget"])
                    print(f"rollout {rid}: failed on {node} ({verdict})")
                    return 2
                time.sleep(5)  # within budget: retry this node later
                continue
            set_item(rid, node, "draining")
            try:
                moved = drain.drain(node, tgt["name"])
            except EvacuationCapExceeded as e:
                set_item(rid, node, "pending", str(e))
                event(ME, cluster, "drain_backpressure", rid, node=node, reason=str(e))
                time.sleep(5)
                break
            except DrainFailed as e:
                set_item(rid, node, "pending", str(e))
                event(ME, cluster, "drain_retry", rid, node=node, reason=str(e))
                break
            set_item(rid, node, "drained", json.dumps(moved))
            event(ME, cluster, "source_node_drained", rid, node=node, moved=moved)
            if CRASH_AFTER == "drain":
                print(f"G4_CRASH_AFTER=drain: exiting after draining {node}", flush=True)
                os._exit(137)
            res = provider.remove(src["ref"], node)
            set_item(rid, node, "removed", json.dumps(res))
            event(ME, cluster, "source_node_removed", rid, node=node, **res)
            if rollout_state(rid) != "running":
                break
    raise SystemExit(f"rollout {rid}: timed out after {timeout}s")


def cmd_status(args):
    live = live_rollout(args.cluster)
    print(json.dumps({"groups": groups(args.cluster), "rollout": live,
                      "items": items(live["id"]) if live else []}, indent=2))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("sync").add_argument("file")
    for name in ("reconcile", "status"):
        sub.add_parser(name).add_argument("cluster")
    r = sub.add_parser("run")
    r.add_argument("cluster")
    r.add_argument("--timeout", type=int, default=1800)
    for name in ("pause", "resume", "abort"):
        c = sub.add_parser(name)
        c.add_argument("cluster")
        c.add_argument("--actor", default=os.environ.get("G4_ACTOR", "human:" + os.environ.get("USER", "unknown")))
    args = ap.parse_args()
    fn = {"sync": cmd_sync, "reconcile": cmd_reconcile, "run": cmd_run,
          "status": cmd_status, "pause": cmd_control, "resume": cmd_control, "abort": cmd_control}[args.cmd]
    try:
        sys.exit(fn(args) or 0)
    except ProviderError as e:
        raise SystemExit(f"provider: {e}")


if __name__ == "__main__":
    main()
