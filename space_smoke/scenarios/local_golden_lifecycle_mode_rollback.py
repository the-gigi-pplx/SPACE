"""The lease gate moves off, shadow, enforce and back to off with an operation left open."""

import time

import space_smoke as smoke

# Long enough to try an operation against it, short against the scenario.
HOLD_SECONDS = 60


# The mixed-version and rollback contract of the golden-lifecycle flag. An
# operation whose actor died is left open on the sandbox's lease (`hold`, the
# one direct write). With the gate enforcing, a pause of that sandbox can't
# take the lease while the operation is open. Rolled back to off, with the
# operation still open, pause and resume work as they do without the
# prototype and leave the lease untouched; in shadow they also work, the gate
# only observing. Back on enforce, the reconciler repairs the expired
# operation without a hold, and a pause and a resume each take a new epoch.
@smoke.scenario(
    "local.golden_lifecycle_mode_rollback",
    sandbox=smoke.SandboxConfig(timeout=900),
    tier="manual",
    manual_reason="turns on the golden-lifecycle prototype's lease gate, which only the prototype branch ships",
)
def golden_lifecycle_mode_rollback(test: smoke.KindEcw) -> None:
    """With an operation left open on its lease, an enforcing gate keeps a
    pause from applying until the operation is repaired; off and shadow let
    pause and resume through and leave the lease as it was; enforce again
    repairs the open operation and fences new ones at new epochs."""

    sid = test.sandbox.sandbox_id
    control = test.suspend_handoff

    def lifecycle() -> str | None:
        return control.sandbox_lifecycle(sid)

    with test.golden_lifecycle.mode("enforce", deadline_seconds=HOLD_SECONDS) as gate:
        with test.phase("enforce: an operation left open fences out a pause"):
            test.run_command_when_ready("true")
            test.verify(lifecycle() == "started", "the sandbox didn't start", lifecycle=lifecycle())
            held = gate.hold(sid, op_kind="pause", origin="started", seconds=HOLD_SECONDS)
            hold_ends = time.monotonic() + HOLD_SECONDS
            refused = None
            try:
                test.sandbox.pause()
            except Exception as error:  # noqa: BLE001 - the refusal's shape isn't the claim
                refused = f"{type(error).__name__}: {error}"[:300]
            lease = gate.lease(sid)
            assert lease is not None
            applied_early = lifecycle() == "paused" and time.monotonic() < hold_ends
            test.record("enforce_pause", {"refused": refused, "lease": lease.__dict__, "lifecycle": lifecycle()})
            test.verify(
                not applied_early,
                "a pause applied while another operation held the lease",
                lease=lease.__dict__,
            )
            test.verify(
                (lease.epoch == held and lease.op_owner is not None) or lease.epoch > held,
                "the lease moved without a takeover",
                held=held,
                lease=lease.__dict__,
            )
            if lifecycle() == "paused":
                test.reconnect_by_id(timeout=120)
            gate.expect_settled(sid, label="enforce_repair", after_epoch=held - 1, timeout=HOLD_SECONDS + 120)
            held = gate.hold(sid, op_kind="pause", origin="started", seconds=HOLD_SECONDS * 5)

        with test.phase("off with the operation still open: pause and resume work"):
            gate.switch("off")
            test.pause()
            test.reconnect_by_id(timeout=120)
            test.run_command_when_ready("true")
            lease = gate.lease(sid)
            test.verify(
                lease is not None and lease.epoch == held and lease.open,
                "the gate wrote the lease while off",
                held=held,
                lease=None if lease is None else lease.__dict__,
            )

        with test.phase("shadow: pause and resume still work"):
            gate.switch("shadow")
            test.pause()
            test.reconnect_by_id(timeout=120)
            test.run_command_when_ready("true")

        with test.phase("enforce again: the open operation is repaired; new ones take new epochs"):
            gate.switch("enforce")
            repaired = gate.expect_settled(sid, label="re_enforce_repair", after_epoch=held, timeout=HOLD_SECONDS * 5 + 120)
            test.pause()
            paused = gate.expect_settled(sid, label="re_enforce_pause", after_epoch=repaired.epoch)
            test.reconnect_by_id(timeout=120)
            resumed = gate.expect_settled(sid, label="re_enforce_resume", after_epoch=paused.epoch)
            test.verify(lifecycle() == "started", "the sandbox didn't come back", lifecycle=lifecycle())
            test.record("epochs", {"held": held, "repaired": repaired.epoch, "paused": paused.epoch, "resumed": resumed.epoch})
            gate.expect_no_strays(label="rollback")
