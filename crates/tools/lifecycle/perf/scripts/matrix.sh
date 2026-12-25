#!/usr/bin/env bash
# Benchmark driver, run on the build box beside pg.sh's Postgres.
#
#   matrix.sh templates SCALE              seed t_{main,c1,c1p,c2,c2p}_SCALE
#   matrix.sh templates-fix SCALE          the fix templates (t_c1px, t_c1f, t_c1pf, t_c1pxf)
#   matrix.sh cell VARIANT SCALE WORKERS MIX REP [SECONDS] [WARMUP] [--bloat]
#   matrix.sh grid SCALE REPS "WORKERS..." "MIXES..." "VARIANTS..." [SECONDS]
#   matrix.sh profile VARIANT SCALE REP
#   matrix.sh scan VARIANT SCALE
#
# PERF_BIN picks the binaries' directory and PERF_TEMPLATE_SUFFIX the
# templates' suffix (with PERF_TEMPLATE_VARIANTS for `templates`), to
# measure another build of the prototypes beside these.
#
# VARIANT is main, c1-off, c1-shadow, c1-enforce, c2-off, c2-shadow or
# c2-enforce, optionally with fix prototypes appended: +async (C1 lease
# open and close commit asynchronously), +poll (C1: a joined wake polls at
# 10ms to 50ms, not 50ms to 250ms), +idx (C1: an index for the census
# order), +plf (C1: the fence check in PL/pgSQL), +peek (C1: acquire reads
# the lease before its locking upsert), +inc (C2: the feed-driven
# follower tick), +lean (C2: an enforced step in fewer round trips),
# e.g. c1-enforce+async+idx.
# MIX is disjoint or hot. Each cell runs on a fresh copy of the variant's
# template, so every cell starts from the same rows.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
BIN=${PERF_BIN:-/home/dev/perf-work/bin}
OUT=${PERF_OUT:-/home/dev/perf-work/results}
PORT=${PERF_PG_PORT:-55432}
PG="$HERE/pg.sh"
# Templates for another build of the prototypes (other commits, other
# migrations) take a suffix: t_c1h_50k with PERF_TEMPLATE_SUFFIX=h.
TSUF=${PERF_TEMPLATE_SUFFIX:-}
TVARIANTS=${PERF_TEMPLATE_VARIANTS:-main c1 c2}
mkdir -p "$OUT"

url() { echo "postgres://$1:perf@127.0.0.1:$PORT/$2"; }
sql() { "$PG" psql -qtA -c "$1"; }

base() { echo "${1%%+*}"; }
fixes() { case $1 in *+*) echo "+${1#*+}+" ;; *) echo "" ;; esac; }
binary() { local b; b=$(base "$1"); echo "$BIN/${b%%-*}"; }

# The prototype flags for VARIANT, as env assignments.
flags() {
  local f
  f=$(fixes "$1")
  case $f in *+async+*) echo -n "PERF_C1_LEASE_ASYNC_COMMIT=1 " ;; esac
  case $f in *+inc+*) echo -n "PERF_C2_FOLLOWER=incremental " ;; esac
  case $f in *+peek+*) echo -n "PERF_C1_LEASE_PEEK=1 " ;; esac
  case $f in *+lean+*) echo -n "PERF_C2_LEAN=1 " ;; esac
  case $f in *+poll+*) echo -n "PERF_C1_JOIN_POLL_FIRST_MS=10 PERF_C1_JOIN_POLL_MAX_MS=50 " ;; esac
  case $(base "$1") in
  main) echo "" ;;
  c1-off) echo "SPACE_GOLDEN_LIFECYCLE=off" ;;
  c1-shadow) echo "SPACE_GOLDEN_LIFECYCLE=shadow" ;;
  c1-enforce) echo "SPACE_GOLDEN_LIFECYCLE=enforce" ;;
  c2-off) echo "SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED=false SPACE_SANDBOX_AGGREGATE_ENFORCE=false" ;;
  c2-shadow) echo "SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED=true SPACE_SANDBOX_AGGREGATE_ENFORCE=false" ;;
  c2-enforce) echo "SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED=true SPACE_SANDBOX_AGGREGATE_ENFORCE=true" ;;
  *) echo "unknown variant $1" >&2; exit 2 ;;
  esac
}

template() {
  local t f
  f=$(fixes "$1")
  case $(base "$1") in
  main) t=t_main ;;
  c1-off) t=t_c1 ;;
  c1-*) t=t_c1p ;;
  c2-off) t=t_c2 ;;
  c2-*) t=t_c2p ;;
  esac
  # Fixes that change the schema have their own templates (templates-fix).
  case $f in *+idx+*) t=${t}x ;; esac
  case $f in *+plf+*) t=${t}f ;; esac
  echo "${t}${TSUF}_$2"
}

# Runs the variant's binary against database $2 with the variant's flags.
harness() {
  local variant=$1 db=$2
  shift 2
  env $(flags "$variant") RUST_LOG=off \
    PERF_URL="$(url perf_fg "$db")" PERF_BG_URL="$(url perf_bg "$db")" \
    PERF_ADMIN_URL="$(url postgres "$db")" "$(binary "$variant")" "$@"
}

fresh() {  # fresh DB TEMPLATE
  sql "DROP DATABASE IF EXISTS $1 WITH (FORCE)"
  sql "CREATE DATABASE $1 TEMPLATE $2 STRATEGY FILE_COPY"
  sql "CHECKPOINT"
}

cmd=${1:-}
shift || true
case $cmd in
templates)
  scale=$1
  rows=$scale
  case $scale in *k) rows=$((${scale%k} * 1000)) ;; *m) rows=$((${scale%m} * 1000000)) ;; esac
  for v in $TVARIANTS; do
    db=t_${v}${TSUF}_$scale
    sql "DROP DATABASE IF EXISTS $db WITH (FORCE)"
    sql "CREATE DATABASE $db"
    variant=$v; [ "$v" = main ] || variant=$v-off
    harness "$variant" "$db" migrate
    harness "$variant" "$db" seed --rows "$rows" --concurrency 64 2>&1 | tail -3
    "$PG" psql -d "$db" -qc "VACUUM (ANALYZE)"
  done
  for v in $TVARIANTS; do
    [ "$v" = main ] && continue
    db=t_${v}p${TSUF}_$scale
    sql "DROP DATABASE IF EXISTS $db WITH (FORCE)"
    sql "CREATE DATABASE $db TEMPLATE t_${v}${TSUF}_$scale STRATEGY FILE_COPY"
    harness "$v-shadow" "$db" prime 2>&1 | tail -3
    "$PG" psql -d "$db" -qc "VACUUM (ANALYZE)"
  done
  ;;
templates-fix)
  # Templates for the schema-changing fixes: t_c1px (t_c1p plus +idx's
  # index), and t_c1f, t_c1pf, t_c1pxf (+plf's PL/pgSQL fence).
  scale=$1
  copy() {  # copy NEW FROM
    sql "DROP DATABASE IF EXISTS $1 WITH (FORCE)"
    sql "CREATE DATABASE $1 TEMPLATE $2 STRATEGY FILE_COPY"
  }
  copy "t_c1px_$scale" "t_c1p_$scale"
  "$PG" psql -d "t_c1px_$scale" -qc "CREATE INDEX sandboxes_lifecycle_changed_at_id_idx ON sandboxes (lifecycle_changed_at DESC, id)"
  for pair in "t_c1f t_c1" "t_c1pf t_c1p" "t_c1pxf t_c1px"; do
    read -r new from <<<"$pair"
    copy "${new}_$scale" "${from}_$scale"
    "$PG" psql -d "${new}_$scale" -q <"$HERE/fixes/c1_plpgsql_fence.sql"
  done
  for db in t_c1px t_c1f t_c1pf t_c1pxf; do
    "$PG" psql -d "${db}_$scale" -qc "VACUUM (ANALYZE)"
  done
  ;;
cell)
  variant=$1 scale=$2 workers=$3 mix=$4 rep=$5 seconds=${6:-25} warmup=${7:-8}
  extra=()
  [ "${8:-}" = --bloat ] && extra=(--bloat)
  case $mix in
  disjoint) mixargs=(--hot-fraction 0 --global-fraction 0.02) ;;
  hot) mixargs=(--hot-fraction 0.5 --hot-count 16 --global-fraction 0.02) ;;
  *) echo "unknown mix $mix" >&2; exit 2 ;;
  esac
  label=${scale}_${mix}_w${workers}_${variant}_s${seconds}_r${rep}
  db=cell_$$
  fresh "$db" "$(template "$variant" "$scale")"
  harness "$variant" "$db" run --workers "$workers" --warmup "$warmup" --duration "$seconds" \
    --seed "$rep" "${mixargs[@]}" "${extra[@]}" --label "$label" --out "$OUT/$label.json" \
    2>"$OUT/$label.log" || { echo "FAILED $label"; tail -5 "$OUT/$label.log"; }
  tail -1 "$OUT/$label.log"
  sql "DROP DATABASE $db WITH (FORCE)"
  ;;
grid)
  scale=$1 reps=$2 workers_list=$3 mixes=$4 variants=$5 seconds=${6:-25}
  read -r -a vs <<<"$variants"
  for rep in $(seq 1 "$reps"); do
    for w in $workers_list; do
      for mix in $mixes; do
        # Rotate the variant order each rep so drift spreads evenly.
        n=${#vs[@]}
        for i in $(seq 0 $((n - 1))); do
          v=${vs[$(((i + rep) % n))]}
          "$0" cell "$v" "$scale" "$w" "$mix" "$rep" "$seconds"
        done
      done
    done
  done
  ;;
profile)
  variant=$1 scale=$2 rep=$3
  db=prof_$$
  fresh "$db" "$(template "$variant" "$scale")"
  harness "$variant" "$db" profile --seed "$rep" --out "$OUT/profile_${scale}_${variant}_r$rep.json" 2>&1 | tail -2
  sql "DROP DATABASE $db WITH (FORCE)"
  ;;
scan)
  variant=$1 scale=$2
  db=scan_$$
  fresh "$db" "$(template "$variant" "$scale")"
  harness "$variant" "$db" scan --reps 5 --out "$OUT/scan_${scale}_${variant}.json"
  sql "DROP DATABASE $db WITH (FORCE)"
  ;;
*)
  sed -n '2,24p' "$0"
  exit 2
  ;;
esac
