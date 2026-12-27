"""A wake of a sandbox whose suspend hasn't captured yet is answered busy and opens nothing."""

import time
from typing import cast

import space_smoke as smoke
from space_smoke.capabilities import LifecycleRacer

# Long enough to try a wake against it, short against the scenario.
HOLD_SECONDS = 60
REQUEST_TIMEOUT_SECONDS = 120


# A wake may supersede a suspend only once the suspend's capture landed;
# before that it's the typed busy answer, a `409` with a `Retry-After`, and
# the suspend keeps the lease. The capture window of a real suspend is too
# short to aim a request at, so the scenario opens a suspend on the lease
# directly (`hold`, a direct write) with the row at `suspending`, as a
# suspend that's still capturing leaves it, with no capture recorded. A
# connect into it is a wake, and it's refused busy without moving the lease.
# The scenario then writes the row back to `started` at the hold's epoch
# (`rest_held`, the second direct write), as the owner's compensation would,
# so once the hold's deadline passes the reconciler rolls the uncaptured
# suspend back and the sandbox answers a command again.
@smoke.scenario(
    "local.golden_lifecycle_wake_before_capture_is_busy",
    sandbox=smoke.SandboxConfig(timeout=900),
    tier="manual",
    manual_reason="durable suspend and its supersede ship only on the replacement branch",
)
def golden_lifecycle_wake_before_capture_is_busy(test: smoke.KindEcw) -> None:
    """With a suspend open that recorded no capture, a wake is a `409` with a
    `Retry-After` that leaves the suspend open at its epoch; after the
    reconciler repairs it the sandbox runs a command."""

    sid = test.sandbox.sandbox_id
    control = test.suspend_handoff
    racer = cast(LifecycleRacer, test.sandbox)

    with test.golden_lifecycle.configured(deadline_seconds=HOLD_SECONDS) as gate:
        with test.phase("a wake behind an uncaptured suspend is answered busy"):
            test.run_command_when_ready("true")
            held = gate.hold(sid, op_kind="suspend", origin="started", seconds=HOLD_SECONDS, lifecycle="suspending")
            # A transitional row that expires is quarantined, not rolled back,
            # so the row rests back at `started` however the checks end.
            try:
                hold_ends = time.monotonic() + HOLD_SECONDS
                outcome = racer.race_lifecycle("connect", timeout=REQUEST_TIMEOUT_SECONDS)
                lease = gate.lease(sid)
                durability = gate.durability(sid)
                lifecycle = control.sandbox_lifecycle(sid)
                record = {
                    "lifecycle": lifecycle,
                    "status": outcome.status,
                    "retry_after": outcome.retry_after,
                    "detail": outcome.detail[:300],
                    "lease": None if lease is None else lease.__dict__,
                    "durability": None if durability is None else durability.__dict__,
                    "answered_before_hold_ended": time.monotonic() < hold_ends,
                }
                test.record("wake_before_capture", record)
                test.verify(
                    record["answered_before_hold_ended"],
                    "the wake wasn't answered while the suspend was open",
                    **record,
                )
                test.verify(
                    outcome.status == 409 and outcome.retry_after is not None and outcome.retry_after.isdigit(),
                    "a wake behind an uncaptured suspend wasn't a 409 with a whole-seconds Retry-After",
                    **record,
                )
                test.verify(
                    lease is not None and lease.epoch == held and lease.op_kind == "suspend",
                    "the busy wake moved the lease off the open suspend",
                    held=held,
                    **record,
                )
                test.verify(
                    lifecycle == "suspending",
                    "the busy wake moved the row off suspending",
                    **record,
                )
                test.verify(
                    durability is not None and not durability.captured,
                    "the held suspend reads as captured",
                    **record,
                )
            finally:
                rested = gate.rest_held(sid, epoch=held)
            test.verify(rested, "the held suspend didn't rest back at started", held=held)

        with test.phase("the reconciler repairs the uncaptured suspend; the sandbox answers"):
            repaired = gate.expect_settled(sid, label="repair", after_epoch=held, timeout=HOLD_SECONDS + 120)
            if control.sandbox_lifecycle(sid) != "started":
                test.reconnect_by_id(timeout=120)
                repaired = gate.expect_settled(sid, label="repair_reconnect", after_epoch=repaired.epoch)
            test.run_command_when_ready("true")
            test.verify(
                control.sandbox_lifecycle(sid) == "started",
                "the sandbox didn't come back started",
                lifecycle=control.sandbox_lifecycle(sid),
            )
            test.record("epochs", {"held": held, "repaired": repaired.epoch})
            gate.expect_no_strays(label="repair")
