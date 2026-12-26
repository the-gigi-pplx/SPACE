"""A create whose process is killed mid-flight is discarded by the reconciler once its deadline passes."""

import threading
import time

import space_smoke as smoke
from space_smoke.golden_lifecycle import OpenCreate

# The operation deadline; a create's is twice it. Long against a cold create
# on Kind, short against the scenario.
DEADLINE_SECONDS = 45
# Creates tried until one is still open when its process dies.
KILL_ATTEMPTS = 5


# A create is an operation the insert opens, at a fresh incarnation epoch, and
# the finalize closes. When the process running it dies in between, nothing
# closes it: the row stays `creating` with the create open, and no other
# writer may move it. Past the create's deadline the reconciler takes it over
# and discards it, which deletes the row and tears down the pod (Absent). A
# retry of the same public operation, refused while the earlier create is
# open, may then create the sandbox again at a new incarnation, which the
# epoch's high bits tell apart.
@smoke.scenario(
    "local.golden_lifecycle_killed_create_is_discarded",
    sandbox=smoke.SandboxConfig(timeout=900),
    tier="manual",
    manual_reason="shortens the lifecycle lease's deadline and reconcile interval, which only the replacement branch ships",
)
def golden_lifecycle_killed_create_is_discarded(test: smoke.KindEcw) -> None:
    """A create whose API pods are killed while its create operation is open
    is discarded by the reconciler past the create's deadline: the row is
    deleted (or a retry made it again at a new incarnation), the killed
    create's pods are torn down, and no lease is left expired or held."""

    with test.golden_lifecycle.configured(deadline_seconds=DEADLINE_SECONDS) as gate:
        killed: OpenCreate | None = None
        pods: list[str] = []
        with test.phase("kill the API while a create's operation is open"):
            before = {create.sandbox_id for create in gate.open_creates()}
            for attempt in range(KILL_ATTEMPTS):
                outcome: dict[str, str] = {}

                def create(outcome: dict[str, str] = outcome) -> None:
                    # One raw attempt: the collection's retrying create would
                    # answer a dropped connection with a second sandbox.
                    # Cleanup stays armed by the attempt's metadata.
                    try:
                        attempt = test.sandboxes.attempt_create()
                        outcome["status"] = str(attempt.status_code)
                        if attempt.sandbox_id is not None:
                            outcome["sandbox_id"] = attempt.sandbox_id
                    except Exception as error:  # noqa: BLE001 - a killed request's error shape isn't the claim
                        outcome["error"] = f"{type(error).__name__}: {error}"[:300]

                creator = threading.Thread(target=create, daemon=True)
                creator.start()
                # Kill once the create's pod exists, so the discard has a
                # teardown to do, while the create is still open.
                seen = None
                did_kill = False
                watch_until = time.monotonic() + 90
                while creator.is_alive() and time.monotonic() < watch_until:
                    if seen is None:
                        seen = next((c for c in gate.open_creates() if c.sandbox_id not in before), None)
                    if seen is not None:
                        pods = gate.sandbox_pod_uids(seen.sandbox_id)
                        if pods:
                            break
                    time.sleep(0.2)
                if seen is not None and pods and creator.is_alive():
                    gate.kill_api(seen)
                    did_kill = True
                creator.join(timeout=180)
                lease = gate.lease(seen.sandbox_id) if seen is not None else None
                still_open = lease is not None and lease.op_kind == "create" and lease.epoch == seen.epoch
                test.record(
                    f"kill_attempt_{attempt}",
                    {
                        "seen": None if seen is None else seen.__dict__,
                        "killed": did_kill,
                        "pod_uids": pods,
                        "outcome": dict(outcome),
                        "lease_after_kill": None if lease is None else lease.__dict__,
                    },
                )
                if seen is not None and did_kill and still_open:
                    killed = seen
                    break
                if seen is not None:
                    before.add(seen.sandbox_id)
                pods = []
            test.verify(killed is not None, "no create was still open when its process died")
            assert killed is not None

        with test.phase("the reconciler discards the killed create"):
            give_up = time.monotonic() + 2 * DEADLINE_SECONDS + 240
            lease = gate.lease(killed.sandbox_id)
            while lease is not None and lease.epoch >> 20 == killed.incarnation:
                test.verify(
                    lease.hold_reason is None,
                    "the killed create was quarantined instead of discarded",
                    lease=lease.__dict__,
                )
                test.verify(
                    time.monotonic() < give_up,
                    "the killed create outlived its deadline undiscarded",
                    lease=lease.__dict__,
                )
                test.wait(2)
                lease = gate.lease(killed.sandbox_id)
            test.record("after_discard", None if lease is None else lease.__dict__)
            # A retry's new incarnation runs its own create, not the killed
            # one; its pod may reuse a name, never a UID, and a pod stuck
            # terminating still counts.
            remaining = [uid for uid in gate.sandbox_pod_uids(killed.sandbox_id) if uid in pods]
            while remaining:
                test.verify(
                    time.monotonic() < give_up,
                    "the killed create's pods outlived its discard",
                    pod_uids=remaining,
                )
                test.wait(2)
                remaining = [uid for uid in gate.sandbox_pod_uids(killed.sandbox_id) if uid in pods]
            gate.expect_no_strays(label="discard")
            # The discarded create left no sandbox, so its armed cleanup's
            # lookup would find nothing; one a retry made again still lists.
            test.record("unlisted_attempts_disarmed", test.sandboxes.disarm_unlisted_attempts())
