"""An execution's generation is the lease epoch that created it, gaps included."""

import space_smoke as smoke

CYCLES = 2


# One clock: with the gate enforcing, a new execution's generation is the
# epoch of the lifecycle operation that created it, not one past the last
# generation. The create's execution, minted before any lease exists, stays
# generation 1. Each suspend opens an epoch and mints nothing, so the restore
# after it opens a later epoch and its execution skips at least one
# generation, where a release without the lease leaves 1, 2 and 3. Background
# writes (node reports, sweepers) take epochs too, so the lease can move past
# the restore's epoch once it closes: the generation lies after the suspend's
# epoch and no later than the lease's epoch after the restore. The database
# tests pin the exact equality. The sandbox row holds only its current
# execution, so the scenario keeps the generations it saw across the cycles
# instead of reading them back at the end.
@smoke.scenario(
    "local.golden_lifecycle_generation_is_epoch",
    sandbox=smoke.SandboxConfig(timeout=900),
    tier="manual",
    manual_reason="shortens the lifecycle lease's deadline and reconcile interval, which only the replacement branch ships",
)
def golden_lifecycle_generation_is_epoch(test: smoke.KindEcw) -> None:
    """Two suspend and restore cycles with the lifecycle lease enforced: each
    restore's execution takes the restore's lease epoch as its generation,
    after the epoch its suspend used, and the create's execution stays
    generation 1."""

    sid = test.sandbox.sandbox_id
    executions = test.concurrent_restore
    restore = test.cross_node_restore

    with test.phase("the create's execution is generation 1"):
        ready = test.run_command_when_ready("true")
        test.verify(ready.exit_code == 0, "the sandbox never ran a command", command_stderr=ready.stderr)
        created = executions.executions()
        test.verify(
            [r.generation for r in created] == [1],
            "the create's execution isn't generation 1",
            executions=[(r.generation, r.state, r.active) for r in created],
        )

    seen = [r.generation for r in created]
    with test.golden_lifecycle.configured() as lease:
        settled = 0
        for cycle in range(1, CYCLES + 1):
            with test.phase(f"cycle {cycle}: the restore's execution is the restore's epoch"):
                before = max(r.generation for r in executions.executions())
                test.pause()
                restore.wait_until_restore_portable()
                suspended = lease.expect_settled(sid, label=f"suspend_{cycle}", after_epoch=settled)
                test.reconnect_by_id()
                woke = test.run_command_when_ready("true")
                test.verify(woke.exit_code == 0, "the restored sandbox never ran a command", command_stderr=woke.stderr)
                restored = lease.expect_settled(sid, label=f"restore_{cycle}", after_epoch=suspended.epoch)
                rows = executions.executions()
                active = [r for r in rows if r.active]
                view = [(r.generation, r.state, r.active) for r in rows]
                test.verify(len(active) == 1, "the restore didn't leave exactly one active execution", executions=view)
                test.verify(
                    suspended.epoch < active[0].generation <= restored.epoch,
                    "the restored execution's generation isn't an epoch between its suspend and the lease after it",
                    generation=active[0].generation,
                    suspend_epoch=suspended.epoch,
                    epoch=restored.epoch,
                    executions=view,
                )
                test.verify(
                    active[0].generation > before + 1,
                    "the restore took the next generation instead of its epoch",
                    before=before,
                    generation=active[0].generation,
                    suspend_epoch=suspended.epoch,
                )
                test.record(
                    f"cycle_{cycle}",
                    {"suspend_epoch": suspended.epoch, "restore_epoch": restored.epoch, "generation": active[0].generation},
                )
                seen.append(active[0].generation)
                settled = restored.epoch

        with test.phase("generations never repeat and nothing is left open"):
            generations = seen
            test.verify(
                generations[0] == 1 and all(a < b for a, b in zip(generations, generations[1:])),
                "generations repeat or don't start at 1",
                generations=generations,
            )
            test.record("generations", generations)
            lease.expect_no_strays(label="generations")
