#!/usr/bin/env bash
# The full benchmark sequence, one phase at a time so phases never overlap.
# Run detached on the build box:
#   setsid nohup scripts/run-all.sh PHASES... >LOG 2>&1 </dev/null &
# PHASES default to all of: seed200k grid50k grid200k profile scan sustained.
# The fix phases (gridfix, gridfix2, gridfix3, profilefix, profilefix3,
# scanfix, sustainedfix) need
# `matrix.sh templates-fix` for 50k and 200k first.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
M="$HERE/matrix.sh"
export PERF_OUT=${PERF_OUT:-/home/dev/perf-work/results}
VARIANTS="main c1-off c1-shadow c1-enforce c2-off c2-shadow c2-enforce"
# Fix prototypes, run beside main and the unmodified enforce modes.
FIXES2="main c1-off c1-off+plf c1-enforce+plf c1-enforce+peek c1-enforce+async+poll+idx+plf+peek"
FIXES3="main c2-enforce c2-enforce+lean c1-enforce+async+plf+peek"
FIXES="main c1-enforce c1-enforce+async c1-enforce+poll c1-enforce+async+poll+idx c1-shadow+async c2-enforce c2-enforce+inc"
phases=("$@")
[ ${#phases[@]} -eq 0 ] && phases=(seed200k grid50k grid200k profile scan sustained)

stamp() { echo "== $(date -u +%FT%TZ) $*"; }

for phase in "${phases[@]}"; do
  stamp "start $phase"
  case $phase in
  seed200k) timeout 3600 "$M" templates 200k ;;
  grid50k) "$M" grid 50k 3 "1 16 64 256" "disjoint hot" "$VARIANTS" 25 ;;
  grid200k) "$M" grid 200k 3 "16 64 256" "disjoint hot" "$VARIANTS" 25 ;;
  profile) for r in 1 2 3; do for v in $VARIANTS; do timeout 900 "$M" profile "$v" 50k "$r"; done; done ;;
  scan) for s in 50k 200k; do for v in c1-enforce c2-enforce; do timeout 1800 "$M" scan "$v" "$s"; done; done ;;
  sustained) for v in $VARIANTS; do timeout 1200 "$M" cell "$v" 50k 64 disjoint 1 600 8 --bloat; done ;;
  # Their main and baseline cells share labels with grid50k's: keep them apart.
  gridfix) PERF_OUT=${PERF_OUT}-fix "$M" grid 50k 3 "16 64 256" "disjoint hot" "$FIXES" 25 ;;
  gridfix2) PERF_OUT=${PERF_OUT}-fix2 "$M" grid 50k 3 "16 64 256" "disjoint hot" "$FIXES2" 25 ;;
  profilefix) for r in 1 2 3; do for v in c1-off+plf c1-enforce+plf c1-enforce+async c1-enforce+poll c1-enforce+peek c1-enforce+async+poll+idx+plf+peek c2-enforce+inc; do timeout 900 "$M" profile "$v" 50k "$r"; done; done ;;
  scanfix) for s in 50k 200k; do for v in c1-enforce+idx c2-enforce+inc; do timeout 1800 "$M" scan "$v" "$s"; done; done ;;
  gridfix3) PERF_OUT=${PERF_OUT}-fix3 "$M" grid 50k 3 "16 64 256" "disjoint hot" "$FIXES3" 25 ;;
  profilefix3) for r in 1 2 3; do for v in c2-enforce+lean c1-enforce+async+plf+peek; do timeout 900 "$M" profile "$v" 50k "$r"; done; done ;;
  sustainedfix) for v in c1-enforce+async+poll+idx+plf+peek c2-enforce+inc; do timeout 1200 "$M" cell "$v" 50k 64 disjoint 1 600 8 --bloat; done ;;
  *) echo "unknown phase $phase" ;;
  esac
  stamp "end $phase"
done
stamp done
