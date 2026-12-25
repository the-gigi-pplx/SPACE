#!/usr/bin/env bash
# Run on the Mac: export the prototype trees, graft the harness, sync all
# three trees to the build box and build the three binaries there, one after
# another, into /home/dev/perf-work/bin/{main,c1,c2}.
#
#   build-all.sh [main|c1|c2 ...]
#
# PERF_BIN_DIR (default /home/dev/perf-work/bin) and PERF_TREE_SUFFIX pick
# where the binaries and trees go, e.g. for other prototype commits
# (C1_COMMIT, C2_COMMIT).
#
# Each tree gets its own cargo target dir under PERF_TARGET_ROOT: cargo keys
# workspace path crates by their path relative to the workspace root and
# checks freshness by mtime, and git archive stamps files with the commit
# time, so a shared target dir can hand one tree's build of a crate to
# another tree whose copy is older.
set -euo pipefail

PERF=$(cd "$(dirname "$0")/../../../../.." && pwd)
# PERF_BOX is the remote runner: `$PERF_BOX sync` mirrors the current tree to
# the box at the same path and `$PERF_BOX sh SCRIPT ARGS...` runs a script there.
BOX=${PERF_BOX:?set PERF_BOX to the remote runner}
TREES=$(git -C "$PERF" rev-parse --absolute-git-dir)/perf-trees
C1_TREE=${C1_TREE:?set C1_TREE to a checkout of the C1 prototype}
C1_COMMIT=${C1_COMMIT:-85a21c653c}
C2_TREE=${C2_TREE:?set C2_TREE to a checkout of the C2 prototype}
C2_COMMIT=${C2_COMMIT:-8b11f4223b}
PREPARE=$PERF/crates/tools/lifecycle/perf/scripts/prepare-trees.py
BIN_DIR=${PERF_BIN_DIR:-/home/dev/perf-work/bin}
SUFFIX=${PERF_TREE_SUFFIX:-}
TARGET_ROOT=${PERF_TARGET_ROOT:-/home/dev/perf-target}

variants=("$@")
[ ${#variants[@]} -gt 0 ] || variants=(main c1 c2)

for v in "${variants[@]}"; do
  case $v in
  main) dir=$PERF ;;
  c1) dir=$TREES/c1$SUFFIX; python3 "$PREPARE" c1 "$C1_TREE" "$C1_COMMIT" "$dir" ;;
  c2) dir=$TREES/c2$SUFFIX; python3 "$PREPARE" c2 "$C2_TREE" "$C2_COMMIT" "$dir" ;;
  esac
  (cd "$dir" && $BOX sync >/dev/null)
  $BOX sh '
    set -o pipefail
    cd "$1" && mkdir -p "$3" &&
    CARGO_TARGET_DIR="$4" timeout 3000 nice \
      cargo build --release -p pplx-space-lifecycle-perf -j 14 >"/home/dev/perf-work/build-$2.log" 2>&1
    rc=$?
    if [ $rc = 0 ]; then
      cp "$4/release/lifecycle-perf" "$3/$2" && echo "built $2 in $3"
    else
      grep -E "^error" -A14 "/home/dev/perf-work/build-$2.log" | head -80; echo "build $2 failed"
    fi
    exit $rc' "$dir" "$v" "$BIN_DIR" "$TARGET_ROOT/$v$SUFFIX" </dev/null
done
