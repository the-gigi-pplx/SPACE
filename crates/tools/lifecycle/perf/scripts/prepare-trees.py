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
        # Fix prototype (off unless PERF_C1_LEASE_ASYNC_COMMIT=1): the lease
        # open and close run on a pool that commits asynchronously.
        gate = replace_once(
            gate,
            "lease::acquire(\n                db,\n",
            "lease::acquire(\n                crate::controllers::lease_db(db),\n",
            "acquire db",
        )
        gate = replace_once(
            gate,
            "lease::close(db, sandbox_id, epoch, outcome)",
            "lease::close(crate::controllers::lease_db(db), sandbox_id, epoch, outcome)",
            "close db",
        )
        # Fix prototype (off unless PERF_C1_JOIN_POLL_*_MS are set): a joined
        # wake polls the open one at a shorter interval.
        gate = replace_once(
            gate,
            "let mut poll = JOIN_POLL_FIRST;\n",
            "let mut poll = crate::controllers::env_ms(\"PERF_C1_JOIN_POLL_FIRST_MS\", JOIN_POLL_FIRST);\n",
            "poll first",
        )
        gate = replace_once(
            gate,
            "poll = (poll * 2).min(JOIN_POLL_MAX);\n",
            "poll = (poll * 2).min(crate::controllers::env_ms(\"PERF_C1_JOIN_POLL_MAX_MS\", JOIN_POLL_MAX));\n",
            "poll max",
        )
        (src / "golden_lifecycle.rs").write_text(gate)
        # Fix prototype (off unless PERF_C1_LEASE_PEEK=1): the lease store's
        # acquire reads the lease without a lock first and reports an open
        # or held lease without the upsert, which locks the row even when
        # its WHERE refuses the update.
        store = dest / "crates/l30_storage/sandbox/store/src/lifecycle_lease.rs"
        lease_src = store.read_text()
        lease_src = replace_once(
            lease_src,
            ") -> Result<Acquired, LeaseError> {\n    let opened: Option<(i64, String, bool)> =",
            ") -> Result<Acquired, LeaseError> {\n"
            "    static PEEK: std::sync::OnceLock<bool> = std::sync::OnceLock::new();\n"
            "    if *PEEK.get_or_init(|| std::env::var(\"PERF_C1_LEASE_PEEK\").as_deref() == Ok(\"1\")) {\n"
            "        if let Some(lease) = read(executor, sandbox_id).await? {\n"
            "            match (lease.hold, lease.open) {\n"
            "                (Some(reason), _) => return Ok(Acquired::Held { reason }),\n"
            "                (None, Some(open)) => {\n"
            "                    return Ok(Acquired::Busy {\n"
            "                        kind: open.kind,\n"
            "                        epoch: open.epoch,\n"
            "                    });\n"
            "                }\n"
            "                (None, None) => {}\n"
            "            }\n"
            "        }\n"
            "    }\n"
            "    let opened: Option<(i64, String, bool)> =",
            "lease peek",
        )
        store.write_text(lease_src)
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
        # Fix prototype (used only with PERF_C2_FOLLOWER=incremental).
        follower += (HERE / "scripts/fixes/c2_incremental_follower.rs").read_text()
        (src / "sandbox_aggregate_shadow.rs").write_text(follower)
        # Fix prototype (off unless PERF_C2_LEAN=1): an enforced step in
        # fewer round trips; see scripts/fixes/c2_lean_enforce.rs.
        docs = dest / "crates/l30_storage/sandbox/aggregate/store/src/lib.rs"
        docs_src = docs.read_text()
        docs_src = replace_once(
            docs_src,
            "fn encode(document: &SandboxDocument)",
            "/// Decode one stored row (perf harness fix prototype).\n"
            "pub fn perf_decode(version: i64, doc: &str) -> StoredDocument {\n"
            "    decode(version, doc)\n"
            "}\n\n"
            "fn encode(document: &SandboxDocument)",
            "perf_decode",
        )
        docs.write_text(docs_src)
        enforce = dest / "crates/l30_storage/sandbox/store/src/aggregate_enforce.rs"
        enforce_src = enforce.read_text()
        enforce_src = replace_once(
            enforce_src,
            "    sqlx::query(sql!(\"SELECT set_config($1, 'enforce', TRUE)\"))\n"
            "        .bind(WRITER_SETTING)\n"
            "        .execute(Executor::into_sqlx(&mut *tx))\n"
            "        .await\n"
            "        .map_err(DbError::from)?;\n"
            "    // The document before the row: see the module docs.\n"
            "    let read = document_by_id(&mut *tx, sandbox_id).await?;\n"
            "    let row: Option<RowTuple> = if read.is_some() {\n",
            "    let lean = if perf_lean() {\n"
            "        perf_lean_read(&mut *tx, sandbox_id).await?\n"
            "    } else {\n"
            "        None\n"
            "    };\n"
            "    let (read, lean_row) = match lean {\n"
            "        Some((read, row)) => (Some(read), Some(row)),\n"
            "        None => {\n"
            "            sqlx::query(sql!(\"SELECT set_config($1, 'enforce', TRUE)\"))\n"
            "                .bind(WRITER_SETTING)\n"
            "                .execute(Executor::into_sqlx(&mut *tx))\n"
            "                .await\n"
            "                .map_err(DbError::from)?;\n"
            "            // The document before the row: see the module docs.\n"
            "            (document_by_id(&mut *tx, sandbox_id).await?, None)\n"
            "        }\n"
            "    };\n"
            "    let row: Option<RowTuple> = if lean_row.is_some() {\n"
            "        lean_row\n"
            "    } else if read.is_some() {\n",
            "lean plan",
        )
        enforce_src = replace_once(
            enforce_src,
            "    if plan.writes.is_empty() {\n        return Ok(plan.document);\n    }\n",
            "    if plan.writes.is_empty() {\n        return Ok(plan.document);\n    }\n"
            "    if let (true, Base::At(expected)) = (perf_lean(), plan.base) {\n"
            "        if let Some(document) = perf_lean_commit(tx, &mut plan, expected).await? {\n"
            "            return Ok(document);\n"
            "        }\n"
            "    }\n",
            "lean commit",
        )
        enforce_src += (HERE / "scripts/fixes/c2_lean_enforce.rs").read_text()
        enforce.write_text(enforce_src)


if __name__ == "__main__":
    main()
