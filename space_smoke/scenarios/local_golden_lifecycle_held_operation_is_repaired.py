"""An operation left open on the lifecycle lease fences out a suspend until the reconciler repairs it."""

import time

import space_smoke as smoke
from space_smoke.golden_lifecycle import REPAIRED_OUTCOMES

# Long enough to try an operation against it, short against the scenario.
HOLD_SECONDS = 60


# The lease is the only lifecycle serialization, so an operation whose actor
# died stays open on the sandbox's lease (`hold`, the one direct write) until
# its deadline. While it's open, a suspend of that sandbox (the SDK's pause)
# can't take the lease and doesn't apply. Once the deadline passes, the
# reconciler repairs the operation without a hold, and a suspend and the
# restore after it each take a new epoch.
@smoke.scenario(
    "local.golden_lifecycle_held_operation_is_repaired",
    sandbox=smoke.SandboxConfig(timeout=900),
    tier="manual",
    manual_reason="shortens the lifecycle lease's deadline and reconcile interval, which only the replacement branch ships",
)
def golden_lifecycle_held_operation_is_repaired(test: smoke.KindEcw) -> None:
    """With an operation left open on its lease, a suspend doesn't apply until
    the reconciler repairs the operation; after the repair, a suspend and a
    restore each take a new epoch and the lease settles."""

    sid = test.sandbox.sandbox_id
    control = test.suspend_handoff

    def lifecycle() -> str | None:
        return control.sandbox_lifecycle(sid)

    with test.golden_lifecycle.configured(deadline_seconds=HOLD_SECONDS) as gate:
        with test.phase("an operation left open fences out a suspend"):
            test.run_command_when_ready("true")
            test.verify(lifecycle() == "started", "the sandbox didn't start", lifecycle=lifecycle())
            held = gate.hold(sid, op_kind="stop", origin="started", seconds=HOLD_SECONDS)
            hold_ends = time.monotonic() + HOLD_SECONDS
            refused = None
            try:
                test.sandbox.pause()
            except Exception as error:  # noqa: BLE001 - the refusal's shape isn't the claim
                refused = f"{type(error).__name__}: {error}"[:300]
            lease = gate.lease(sid)
            assert lease is not None
            applied_early = lifecycle() == "suspended" and time.monotonic() < hold_ends
            test.record("held_suspend", {"refused": refused, "lease": lease.__dict__, "lifecycle": lifecycle()})
            test.verify(
                not applied_early,
                "a suspend applied while another operation held the lease",
                lease=lease.__dict__,
            )
            test.verify(
                (lease.epoch == held and lease.op_owner is not None) or lease.epoch > held,
                "the lease moved without a takeover",
                held=held,
                lease=lease.__dict__,
            )

        with test.phase("the reconciler repairs the open operation; new ones take new epochs"):
            # The takeover bumps the epoch past the held one, which fences the
            # held owner out, and closes the operation as a repair.
            repaired = gate.expect_settled(sid, label="repair", after_epoch=held, timeout=HOLD_SECONDS + 120)
            test.verify(
                repaired.last_outcome in REPAIRED_OUTCOMES,
                "the held operation settled without a reconciler repair",
                held=held,
                lease=repaired.__dict__,
            )
            if lifecycle() != "started":
                test.reconnect_by_id(timeout=120)
                repaired = gate.expect_settled(sid, label="repair_reconnect", after_epoch=repaired.epoch)
            test.pause()
            suspended = gate.expect_settled(sid, label="suspend", after_epoch=repaired.epoch)
            test.reconnect_by_id(timeout=120)
            restored = gate.expect_settled(sid, label="restore", after_epoch=suspended.epoch)
            test.verify(lifecycle() == "started", "the sandbox didn't come back", lifecycle=lifecycle())
            test.record(
                "epochs",
                {"held": held, "repaired": repaired.epoch, "suspended": suspended.epoch, "restored": restored.epoch},
            )
            gate.expect_no_strays(label="repair")
