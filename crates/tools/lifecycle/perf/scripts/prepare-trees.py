#!/usr/bin/env python3
"""Export a prototype branch's tree and graft this harness into it.

    prepare-trees.py VARIANT SOURCE_WORKTREE COMMIT DEST

VARIANT is c1 or c2. The tree at COMMIT is exported with `git archive`
(the source worktree is only read), this crate is copied in, added to the
workspace, built with the variant's feature by default, and given the
prototype's own background loop, copied from the branch: C1's lease gate and
reconciler (`crates/l40_api/control/plane/src/golden_lifecycle*`), C2's
follower (`crates/l40_api/cluster/controller/server/src/sandbox_aggregate_shadow.rs`).
The copies change only what ties them to their crate (the error type, the env
parsing) and add counters; the logic and SQL are the branch's.
"""

import pathlib
import shutil
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent.parent  # the crate
CRATE_REL = pathlib.Path("crates/tools/lifecycle/perf")


def replace_once(text: str, old: str, new: str, what: str) -> str:
    n = text.count(old)
    if n != 1:
        sys.exit(f"{what}: expected one {old!r}, found {n}")
    return text.replace(old, new)


def bump(name: str) -> str:
    return f"crate::controllers::bump(&crate::controllers::counters::{name});"


def main() -> None:
    variant, source, commit, dest = sys.argv[1:5]
    dest = pathlib.Path(dest)
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    archive = subprocess.run(
        ["git", "-C", source, "archive", commit], check=True, capture_output=True
    ).stdout
    subprocess.run(["tar", "-x", "-C", str(dest)], input=archive, check=True)
    (dest / ".perf-commit").write_text(commit + "\n")

    crate = dest / CRATE_REL
    shutil.copytree(HERE, crate, ignore=shutil.ignore_patterns("target", "*.json"))

    root = dest / "Cargo.toml"
    text = root.read_text()
    anchor = '    "crates/tools/net/gateway/bench",\n'
    text = replace_once(text, anchor, anchor + f'    "{CRATE_REL}",\n', "members")
    root.write_text(text)

    manifest = crate / "Cargo.toml"
    text = manifest.read_text()
    features = [variant]
    if variant == "c2":
        # The head commits added the restore's execution generation to the
        # enforced completion; build against whichever signature the tree has.
        lease = (dest / "crates/l30_storage/sandbox/store/src/restore_lease.rs").read_text()
        if "restore_lease_token: Uuid,\n    execution: Option<i64>,\n) -> Result<bool, EnforceError>" in lease:
            features.append("c2-head")
    listed = ", ".join(f'"{f}"' for f in features)
    text = replace_once(text, "default = []", f"default = [{listed}]", "features")
    marker = "# prototype deps (added by scripts/prepare-trees.sh)\n"
    if variant == "c1":
        deps = (
            "pplx-space-fencing-token = { workspace = true }\n"
            "pplx-space-golden-lifecycle = { workspace = true }\n"
            "pplx-space-sandbox-lifecycle = { workspace = true }\n"
        )
    else:
        deps = (
            "pplx-space-sandbox-aggregate-model = { workspace = true }\n"
            "pplx-space-sandbox-aggregate-store = { workspace = true }\n"
        )
    text = replace_once(text, marker, marker + deps, "deps")
    manifest.write_text(text)

    src = crate / "src"
    if variant == "c1":
        plane = dest / "crates/l40_api/control/plane/src"
        gate = (plane / "golden_lifecycle.rs").read_text()
        gate = replace_once(
            gate,
            '"golden lifecycle: lease opened"\n                    );\n',
            '"golden lifecycle: lease opened"\n                    );\n'
            f"                    {bump('C1_OPENED')}\n",
            "opened",
        )
        gate = replace_once(
            gate,
            "contended += 1;\n",
            f"contended += 1;\n                    {bump('C1_CONTENDED')}\n",
            "contended",
        )
        gate = replace_once(
            gate,
            '"golden lifecycle: joined the open wake"\n                            );\n',
            '"golden lifecycle: joined the open wake"\n                            );\n'
            f"                            {bump('C1_JOINED')}\n",
            "joined",
        )
        gate = replace_once(
            gate,
            '"golden lifecycle: lease refused"\n        );\n',
            f'"golden lifecycle: lease refused"\n        );\n        {bump("C1_REFUSED")}\n',
            "refused",
        )
        gate = replace_once(gate, "#[cfg(test)]\nmod tests;\n", "", "tests")
        (src / "golden_lifecycle.rs").write_text(gate)
        (src / "golden_lifecycle").mkdir()
        reconciler = (plane / "golden_lifecycle/reconciler.rs").read_text()
        reconciler = reconciler.replace("#[cfg(test)]\nmod tests;\n", "")
        (src / "golden_lifecycle/reconciler.rs").write_text(reconciler)
    else:
        server = dest / "crates/l40_api/cluster/controller/server/src"
        follower = (server / "sandbox_aggregate_shadow.rs").read_text()
        follower = replace_once(
            follower, "use crate::env_config::EnvConfig;\n", "", "env import"
        )
        start = follower.index("impl Config {\n")
        end = follower.index("\n}\n", start) + 3
        if "from_environment" not in follower[start:end]:
            sys.exit("follower: Config impl moved")
        follower = follower[:start] + follower[end:]
        follower = replace_once(follower, "#[cfg(test)]\nmod tests;\n", "", "tests")
        (src / "sandbox_aggregate_shadow.rs").write_text(follower)


if __name__ == "__main__":
    main()
