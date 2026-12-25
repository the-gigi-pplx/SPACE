"""Racing restores and a lost pod converge to one execution under the enforced lease."""

import shlex

import space_smoke as smoke

PATH = "/tmp/space-smoke-golden-lifecycle-race.txt"
CALLERS = 20


# Two lifecycle races the lease exists for, on real contention: twenty
# connects to a suspended sandbox spread over two or more API replicas (many
# resumes racing one restore), and the same twenty after the running pod is
# deleted (a recovery racing its callers). With the lease gating the operations, each must
# still produce exactly one new execution with every caller landing on it, as
# `local.concurrent_restore_converges_to_one_execution` proves with the gate
# off; and each race leaves the lease settled at a later epoch, so the
# operations that took it closed it.
@smoke.scenario(
    "local.golden_lifecycle_concurrent_restore_converges",
    sandbox=smoke.SandboxConfig(timeout=1200),
    tier="manual",
    manual_reason="shortens the lifecycle lease's deadline and reconcile interval, which only the replacement branch ships",
)
def golden_lifecycle_concurrent_restore_converges(test: smoke.KindEcw) -> None:
    """Twenty concurrent connects to a suspended sandbox, then twenty after its
    pod is deleted, each converge on one new execution with the lifecycle
    lease enforced, and the lease settles after each race."""

    sid = test.sandbox.sandbox_id
    marker = f"golden-lifecycle-race-{sid}"
    race = test.concurrent_restore
    restore = test.cross_node_restore

    with test.phase("write state and hold the public API at two or more replicas"):
        written = test.run_command_when_ready(f"printf %s {shlex.quote(marker)} > {shlex.quote(PATH)}")
        test.verify(written.exit_code == 0, "failed to write state", command_stderr=written.stderr)
        race.pin_api_for_contention()

    with test.golden_lifecycle.configured() as lease:
        with test.phase("suspend, then twenty concurrent connects"):
            test.pause()
            restore.wait_until_restore_portable()
            suspended = lease.expect_settled(sid, label="suspend")
            before = len(race.executions())
            outcomes = race.race_connects(CALLERS)
            race.expect_converged(outcomes, executions_total=before + 1, label="resume_race")
            lease.expect_settled(sid, label="resume_race", after_epoch=suspended.epoch)
            test.reconnect_by_id()
            observed = test.run_command_when_ready(f"cat {shlex.quote(PATH)}")
            test.expect_command(observed, stdout=marker)

        with test.phase("the running pod vanishes; twenty connects recover one generation"):
            settled = lease.expect_settled(sid, label="before_handoff")
            before_rows = race.executions()
            race.delete_current_pod()
            race.wait_until_runtime_gone()
            outcomes = race.race_connects(CALLERS)
            race.expect_converged(outcomes, executions_total=len(before_rows) + 1, label="handoff_race")
            after = lease.expect_settled(sid, label="handoff_race")
            test.record("handoff_epochs", {"before": settled.epoch, "after": after.epoch})
            test.reconnect_by_id()
            observed = test.run_command_when_ready(f"cat {shlex.quote(PATH)}")
            test.expect_command(observed, stdout=marker)

        with test.phase("nothing is left open, expired or held"):
            lease.expect_no_strays(label="races")

    with test.phase("release the public API's replica count"):
        race.restore_api_scale()
