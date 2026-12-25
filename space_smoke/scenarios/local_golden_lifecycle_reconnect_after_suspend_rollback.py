"""Reconnects across rolled-back idle suspends hold under the enforced lifecycle lease."""

import space_smoke as smoke
from space_smoke.scenarios.local_ecw_reconnect_after_suspend_rollback import (
    ecw_reconnect_after_suspend_rollback as base,
)


# `local.ecw_reconnect_after_suspend_rollback` with the lifecycle lease
# gating them: an idle suspend whose acknowledgement is lost, then one that fails
# before it registers a capture, each rolled back on the worker, and a
# reconnect after each that must resume the same guest. The lease adds two
# claims: every reconnect gets through (no lifecycle operation is left open
# for it to collide with), and when the cycles end the sandbox's lease is
# settled and no operation on the stack is past its deadline or held.
@smoke.scenario(
    "local.golden_lifecycle_reconnect_after_suspend_rollback",
    sandbox=smoke.SandboxConfig(timeout=120),
    test_hooks="sandbox-manager per-sandbox suspend handoff fault",
    tier="manual",
    manual_reason="shortens the lifecycle lease's deadline and reconcile interval, which only the replacement branch ships",
)
def golden_lifecycle_reconnect_after_suspend_rollback(test: smoke.KindEcw) -> None:
    """Two rolled-back idle suspends, each followed by a reconnect to the same
    guest, with the lifecycle lease enforced: every reconnect succeeds and the
    lease settles with nothing left open, expired or held."""

    sid = test.sandbox.sandbox_id
    with test.golden_lifecycle.configured() as lease:
        base.verify(test)
        with test.phase("the lease settled behind the reconnects"):
            settled = lease.expect_settled(sid, label="reconnects")
            test.verify(settled.epoch >= 1, "no lifecycle operation took the lease", lease=settled.__dict__)
            lease.expect_no_strays(label="reconnects")
