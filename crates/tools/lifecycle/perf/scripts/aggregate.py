#!/usr/bin/env python3
"""Summarize lifecycle-perf results against main.

    aggregate.py RESULTS_DIR [--out SUMMARY.json] [--md SUMMARY.md]

Reads every `<scale>_<mix>_w<workers>_<variant>_s<secs>_r<rep>.json` load
cell, `profile_<scale>_<variant>_r<rep>.json` and `scan_<scale>_<variant>.json`
in RESULTS_DIR. For each load cell it takes the median over reps (with the
min and max as the spread) and compares it with main's cell at the same
scale, mix, workers and duration. The kill line: a throughput drop over 5%,
or a p99 over 5% worse on any operation that completed at least MIN_OPS
times in every rep, is a regression; with none, a gain over 5% (a p99 gain
counts only when throughput didn't fall) is an improvement; anything else
is parity.
"""

import argparse
import collections
import json
import pathlib
import re
import statistics

KILL = 0.05
MIN_OPS = 200
OPS = ["create", "stop", "start", "pause", "resume", "suspend", "restore", "delete"]
CELL = re.compile(r"^(?P<scale>\w+?)_(?P<mix>disjoint|hot)_w(?P<w>\d+)_(?P<variant>.+)_s(?P<secs>\d+)_r(?P<rep>\d+)\.json$")
PROFILE = re.compile(r"^profile_(?P<scale>\w+?)_(?P<variant>.+)_r(?P<rep>\d+)\.json$")
SCAN = re.compile(r"^scan_(?P<scale>\w+?)_(?P<variant>.+)\.json$")


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def spread(xs):
    xs = [x for x in xs if x is not None]
    return [min(xs), max(xs)] if xs else None


def pct(new, old):
    if new is None or old is None or old == 0:
        return None
    return (new - old) / old


def load(results):
    cells = collections.defaultdict(list)
    profiles = collections.defaultdict(list)
    scans = {}
    for path in sorted(pathlib.Path(results).glob("*.json")):
        name = path.name
        try:
            data = json.loads(path.read_text())
        except json.JSONDecodeError:
            continue
        if m := PROFILE.match(name):
            profiles[(m["scale"], m["variant"])].append(data)
        elif m := SCAN.match(name):
            scans[(m["scale"], m["variant"])] = data
        elif m := CELL.match(name):
            key = (m["scale"], m["mix"], int(m["w"]), int(m["secs"]), m["variant"])
            cells[key].append(data)
    return cells, profiles, scans


def errors_by_label(runs):
    """Median per-step share of each outcome label other than ok."""
    out = collections.defaultdict(list)
    for run in runs:
        steps = sum(sum(op.get("outcomes", {}).values()) for op in run["per_op"].values()) or 1
        labels = collections.Counter()
        for op in run["per_op"].values():
            for label, n in op.get("outcomes", {}).items():
                if label != "ok":
                    labels[label] += n
        for label in set(labels) | set(out):
            out[label].append(labels.get(label, 0) / steps)
    return {k: med(v) for k, v in out.items()}


def summarize_cell(runs):
    s = {
        "reps": len(runs),
        "ok_ops_per_s": med([r["throughput"]["ok_ops_per_s"] for r in runs]),
        "ok_ops_per_s_spread": spread([r["throughput"]["ok_ops_per_s"] for r in runs]),
        "attempted_ops_per_s": med([r["throughput"]["attempted_ops_per_s"] for r in runs]),
        "failure_rate": med([r["throughput"]["failure_rate"] for r in runs]),
        "outcomes": errors_by_label(runs),
        "per_step": {
            k: med([r["per_step"].get(k) for r in runs])
            for k in ["fg_statements", "fg_round_trips", "fg_rows", "fg_wal_bytes", "wal_bytes_all", "xacts"]
        },
        "c1_counters": {
            k: med([r["c1_counters"].get(k, 0) for r in runs])
            for k in sorted({k for r in runs for k in r["c1_counters"]})
        },
        "ops": {},
    }
    steps_per_s = med([r["throughput"]["steps_per_s"] for r in runs]) or 1
    for k in ["c1_counters"]:
        s[k + "_per_step"] = {
            name: (v / (steps_per_s * runs[0]["duration_s"])) if v is not None else None
            for name, v in s[k].items()
        }
    for op in OPS:
        per = [r["per_op"].get(op) for r in runs]
        if any(p is None for p in per):
            continue
        s["ops"][op] = {
            "ok_min": min(p["ok"] for p in per),
            "p50_ms": med([p["p50_ms"] for p in per]),
            "p99_ms": med([p["p99_ms"] for p in per]),
            "p99_ms_spread": spread([p["p99_ms"] for p in per]),
            "p999_ms": med([p["p999_ms"] for p in per]),
            "ok_per_s": med([p["ok_per_s"] for p in per]),
        }
    bg = [r.get("background", {}) for r in runs]
    s["background"] = {
        "follower_tick_ms_p50": med([(b.get("follower_ms") or {}).get("p50") for b in bg]),
        "follower_tick_ms_max": med([(b.get("follower_ms") or {}).get("max") for b in bg]),
        "follower_ticks": med([b.get("follower_ticks") for b in bg]),
        "reconciler_tick_ms_p50": med([(b.get("reconciler_ms") or {}).get("p50") for b in bg]),
        "reconciler_tick_ms_max": med([(b.get("reconciler_ms") or {}).get("max") for b in bg]),
        "janitor_repairs": med([b.get("janitor_repairs") for b in bg]),
    }
    samples = [r.get("samples") or [] for r in runs]
    s["feed_backlog_end"] = med([x[-1].get("feed_backlog") if x else None for x in samples])
    s["lock_waits_max"] = med([max((y.get("lock_waits") or 0) for y in x) if x else None for x in samples])
    return s


def verdict(v, base):
    """Kill-line verdict of summary v against main's summary base."""
    reasons, gains = [], []
    d = pct(v["ok_ops_per_s"], base["ok_ops_per_s"])
    if d is not None:
        if d < -KILL:
            reasons.append(f"throughput {d:+.1%}")
        elif d > KILL:
            gains.append(f"throughput {d:+.1%}")
    for op, o in v["ops"].items():
        b = base["ops"].get(op)
        if not b or o["ok_min"] < MIN_OPS or b["ok_min"] < MIN_OPS:
            continue
        dp = pct(o["p99_ms"], b["p99_ms"])
        if dp is None:
            continue
        if dp > KILL:
            reasons.append(f"{op} p99 {dp:+.1%}")
        elif dp < -KILL:
            gains.append(f"{op} p99 {dp:+.1%}")
    if reasons:
        return "regress", reasons, gains
    # A p99 gain alone doesn't make an improvement while throughput fell.
    if gains and (d is None or d >= 0):
        return "improve", reasons, gains
    return "parity", reasons, gains


def summarize_profiles(profiles):
    out = {}
    for (scale, variant), runs in sorted(profiles.items()):
        ops = {}
        for op in OPS:
            per = [r["ops"].get(op) for r in runs if r["ops"].get(op)]
            if not per:
                continue
            ops[op] = {
                k: med([p.get(k) for p in per])
                for k in ["round_trips_per_op", "statements_per_op", "rows_per_op", "xacts_per_op",
                          "wal_bytes_per_op", "p50_ms", "p99_ms"]
            }
            ops[op]["reps"] = len(per)
        out[f"{scale}/{variant}"] = ops
    return out


def fmt(x, nd=1):
    if x is None:
        return "-"
    if isinstance(x, float):
        return f"{x:.{nd}f}"
    return str(x)


def markdown(summary):
    lines = []
    lines.append("## Load cells\n")
    lines.append("| Cell | Variant | ok ops/s (min-max) | vs main | Verdict | Worst p99 change | Round trips/step | WAL B/step | Conflict-type outcomes/step |")
    lines.append("|---|---|---|---|---|---|---|---|---|")
    for cell in summary["cells"]:
        for v in cell["variants"]:
            s = v["summary"]
            sp = s["ok_ops_per_s_spread"]
            worst = None
            for op, d in (v.get("p99_change") or {}).items():
                if d is not None and (worst is None or d > worst[1]):
                    worst = (op, d)
            other = sum(x for x in s["outcomes"].values() if x) if s["outcomes"] else 0
            lines.append(
                f"| {cell['cell']} | {v['variant']} | {fmt(s['ok_ops_per_s'], 0)} ({fmt(sp[0], 0)}-{fmt(sp[1], 0)}) | "
                f"{fmt(v['throughput_change'] * 100 if v['throughput_change'] is not None else None)}% | {v['verdict']} | "
                f"{(worst[0] + ' ' + format(worst[1], '+.1%')) if worst else '-'} | "
                f"{fmt(s['per_step'].get('fg_round_trips'), 2)} | {fmt(s['per_step'].get('wal_bytes_all'), 0)} | {fmt(other, 3)} |"
            )
    return "\n".join(lines) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("results")
    ap.add_argument("--out")
    ap.add_argument("--md")
    args = ap.parse_args()
    cells, profiles, scans = load(args.results)
    grouped = collections.defaultdict(dict)
    for (scale, mix, w, secs, variant), runs in cells.items():
        grouped[(scale, mix, w, secs)][variant] = summarize_cell(runs)
    out_cells = []
    for key in sorted(grouped, key=lambda k: (k[0], k[3], k[1], k[2])):
        scale, mix, w, secs = key
        variants = grouped[key]
        base = variants.get("main")
        rows = []
        for variant in sorted(variants, key=lambda v: (v != "main", v)):
            s = variants[variant]
            row = {"variant": variant, "summary": s}
            if base and variant != "main":
                row["verdict"], row["reasons"], row["gains"] = verdict(s, base)
                row["throughput_change"] = pct(s["ok_ops_per_s"], base["ok_ops_per_s"])
                row["p99_change"] = {
                    op: pct(o["p99_ms"], base["ops"][op]["p99_ms"])
                    for op, o in s["ops"].items()
                    if op in base["ops"] and o["ok_min"] >= MIN_OPS and base["ops"][op]["ok_min"] >= MIN_OPS
                }
            else:
                row["verdict"], row["reasons"], row["gains"] = "baseline", [], []
                row["throughput_change"] = None
                row["p99_change"] = {}
            rows.append(row)
        out_cells.append({"cell": f"{scale} {mix} w={w} {secs}s", "variants": rows})
    summary = {
        "kill_line": KILL,
        "min_ops_for_p99": MIN_OPS,
        "cells": out_cells,
        "profiles": summarize_profiles(profiles),
        "scans": {f"{s}/{v}": d for (s, v), d in sorted(scans.items())},
    }
    if args.out:
        pathlib.Path(args.out).write_text(json.dumps(summary, indent=1))
    md = markdown(summary)
    if args.md:
        pathlib.Path(args.md).write_text(md)
    else:
        print(md)


if __name__ == "__main__":
    main()
