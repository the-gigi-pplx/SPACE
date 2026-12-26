"""A client that keeps retrying an interrupted cross-node restore ends in a landed restore or a hold."""

import shlex
import time

import space_smoke as smoke
from space_smoke.golden_lifecycle import RETRIES_EXHAUSTED, LifecycleLease
from space_smoke.runtime import ScenarioTimedOut, SmokeConfigurationError

PAYLOAD = "/var/tmp/space-smoke-golden-lifecycle-bounded-retries.bin"
PAYLOAD_MIB = 32
SANDBOX_TIMEOUT_SECONDS = 1200
# Each client attempt gives up well inside one operation deadline, so the
# client keeps retrying while the platform's own attempt may still run.
CONNECT_REQUEST_TIMEOUT_SECONDS = 30
RETRY_PAUSE_SECONDS = 2
# Past the bound: the destination's sandbox-manager restart, which runs
# inside the retry window. The interrupter's own setup and cleanup aren't
# timed; they run under their own timeouts.
SLACK_SECONDS = 180
# A Kubernetes execution claim renews a restore's deadline to at least its
# ownership TTL (`RESTORE_EXECUTION_OWNERSHIP_TTL`), so one attempt can
# outlast the configured deadline by that much.
RESTORE_EXECUTION_OWNERSHIP_TTL_SECONDS = 300
# The reconciler quarantines a restore that outlived its deadline still
# `restoring`; that's the other hold the retries may end in.
EXPIRED_RESTORE = "expired restore"


# Every per-attempt handle of a restore (its transfer scope, the staging
# directory under it, its receipts) is minted fresh for each attempt, so a
# retry never reuses the one the interrupted attempt held, and an open start
# or restore can't retry without bound: each operation has a deadline, and,
# with the retry bound switched on, a run of failed ones is held once it
# outlasts one deadline.
#
# Forcing, kind-only: the source worker is cordoned and sandbox-manager on
# the destination is killed mid-download (`interrupting_streamed_restore`).
# Its restart cancels the interrupted attempt's transfer scope, and
# volume-manager refuses that scope from then on. Meanwhile the client
# retries Start with a short timeout, again and again. The retries must end
# in one of two ways, timed from the first attempt, within twice the deadline,
# three reconcile intervals and a restart slack (an attempt's deadline being
# the longer of the configured one and the execution claim's renewal): the
# restore lands on the destination under a newer scope with the data intact
# and the lease settled, or the sandbox is held, by the retry bound or as an
# expired restore, and the next retry is refused. They never keep failing.
@smoke.scenario(
    "local.golden_lifecycle_interrupted_restore_retries_are_bounded",
    sandbox=smoke.SandboxConfig(timeout=SANDBOX_TIMEOUT_SECONDS),
    tier="manual",
    manual_reason="shortens the lifecycle lease's deadline and reconcile interval, which only the replacement branch ships",
)
def golden_lifecycle_interrupted_restore_retries_are_bounded(test: smoke.KindEcw) -> None:
    """A client retrying Start through an interrupted cross-node restore whose
    transfer scope was cancelled either wakes the sandbox under a fresh scope
    with its data intact, or finds it held, within the lease's bound."""

    sid = test.sandbox.sandbox_id
    codec = test.suspend_codec
    restore = test.cross_node_restore

    with test.phase("write a payload and record its digest"):
        written = test.run_command_when_ready(
            f"head -c {PAYLOAD_MIB}M /dev/urandom > {shlex.quote(PAYLOAD)} && sync "
            f"&& sha256sum {shlex.quote(PAYLOAD)} | cut -d' ' -f1",
            timeout=300,
        )
        test.verify(
            written.exit_code == 0 and len(written.stdout.strip()) == 64,
            "failed to write the payload",
            command_stderr=written.stderr,
        )
        digest = written.stdout.strip()
        source = restore.current_placement()
        destination = codec.other_sandbox_worker(source.node_name)

    with test.golden_lifecycle.configured(retry_hold=True) as lease:
        attempt_seconds = max(lease.deadline_seconds, RESTORE_EXECUTION_OWNERSHIP_TTL_SECONDS)
        bound = 2 * attempt_seconds + 3 * lease.reconcile_seconds + SLACK_SECONDS
        with test.phase("suspend and wait for the backup"):
            test.pause()
            restore.wait_until_restore_portable(timeout=900)
            codec.expect_streamed_upload(source.node_name)
            suspended = lease.expect_settled(sid, label="suspend")

        attempts: list[str] = []
        held: list[LifecycleLease] = []
        # A hold the retries end in would refuse the sandbox's delete; it's
        # cleared first (cleanup runs in reverse).
        lease.clear_retry_hold_in_cleanup(sid)
        with restore.cordoned(source.node_name):
            with test.phase("kill sandbox-manager mid-download while the client keeps retrying"):
                with codec.interrupting_streamed_restore(
                    destination, payload_bytes=PAYLOAD_MIB << 20, retried=lambda: not held
                ):
                    # Timed from the first attempt to the outcome, so neither
                    # setup nor cleanup adds retry time.
                    started = time.monotonic()
                    while True:
                        try:
                            test.sandbox.connect(
                                timeout=SANDBOX_TIMEOUT_SECONDS, request_timeout=CONNECT_REQUEST_TIMEOUT_SECONDS
                            )
                            attempts.append("connected")
                            break
                        except (ScenarioTimedOut, SmokeConfigurationError):
                            raise
                        except Exception as error:  # noqa: BLE001 - each refusal is one more retry
                            attempts.append(f"{type(error).__name__}: {str(error)[:200]}")
                        current = lease.lease(sid)
                        if current is not None and current.hold_reason:
                            held.append(current)
                            break
                        test.verify(
                            time.monotonic() - started < bound,
                            "the client's retries outlasted the lease's bound without landing or a hold",
                            attempts=attempts,
                            bound_seconds=bound,
                            lease=None if current is None else current.__dict__,
                        )
                        time.sleep(RETRY_PAUSE_SECONDS)
                    elapsed = time.monotonic() - started
                test.record("retry_attempts", attempts)
                test.record("retry_seconds", round(elapsed, 1))
                test.verify(
                    elapsed < bound,
                    "the retries ended past the lease's bound",
                    elapsed_seconds=elapsed,
                    bound_seconds=bound,
                )

            if held:
                with test.phase("the gate held the sandbox"):
                    test.record("held", held[0].hold_reason)
                    reason = held[0].hold_reason
                    test.verify(
                        reason == RETRIES_EXHAUSTED or EXPIRED_RESTORE in reason,
                        "the sandbox is held, but neither by the retry bound nor for an expired restore",
                        lease=held[0].__dict__,
                    )
                    test.verify(
                        not held[0].open,
                        "a held sandbox still has an operation open",
                        lease=held[0].__dict__,
                    )
                with test.phase("the gate refuses the next retry"):
                    refusal = None
                    try:
                        test.sandbox.connect(
                            timeout=SANDBOX_TIMEOUT_SECONDS, request_timeout=CONNECT_REQUEST_TIMEOUT_SECONDS
                        )
                    except (ScenarioTimedOut, SmokeConfigurationError):
                        raise
                    except Exception as error:  # noqa: BLE001 - the refusal is the expected outcome
                        refusal = f"{type(error).__name__}: {error}"
                    test.record("held_refusal", None if refusal is None else refusal[:300])
                    test.verify(
                        refusal is not None and "held for an operator" in refusal,
                        "a retry of a held sandbox wasn't refused by the hold",
                        refusal=refusal,
                    )
                    after = lease.lease(sid)
                    test.verify(
                        after is not None and after.hold_reason == reason and not after.open,
                        "the refused retry changed the hold",
                        lease=None if after is None else after.__dict__,
                    )
                return

            with test.phase("the retry landed on the destination under a fresh scope"):
                landed = restore.current_placement()
                test.verify(
                    landed.node_name == destination,
                    "the retry landed on a worker other than the one interrupted",
                    landed=landed.node_name,
                    destination=destination,
                )
                restore.expect_restored_from_object_storage(source=source, landed=landed)

        with test.phase("the payload survives and the lease settled"):
            observed = test.run_command_when_ready(f"sha256sum {shlex.quote(PAYLOAD)} | cut -d' ' -f1", timeout=120)
            test.expect_command(observed, stdout=f"{digest}\n")
            settled = lease.expect_settled(sid, label="restore", after_epoch=suspended.epoch)
            test.verify(settled.hold_reason is None, "the landed restore left a hold", lease=settled.__dict__)
            lease.expect_no_strays(label="restore")
            codec.expect_no_restore_remnants(destination)
