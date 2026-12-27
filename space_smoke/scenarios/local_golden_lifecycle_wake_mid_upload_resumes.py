"""A wake after a suspend's capture resumes from the local copy, and the superseded upload's late register moves nothing."""

import shlex
from typing import cast

import space_smoke as smoke
from space_smoke.capabilities import LifecycleRacer

PAYLOAD = "/var/tmp/space-smoke-golden-lifecycle-wake-mid-upload.txt"
# Long enough that the suspend (twice the deadline) is still open, waiting on
# its blocked upload, when the wake arrives.
DEADLINE_SECONDS = 300
REQUEST_TIMEOUT_SECONDS = 300
# How long the superseded upload gets to land once the store is back.
UPLOAD_LANDS_SECONDS = 600
# How long the node's activation receipt for the restore gets to be ingested.
ACTIVATION_RECEIPT_SECONDS = 180
# How long the row is watched after that upload landed.
SETTLED_WATCH_SECONDS = 30
# The states a public operation ends in.
TERMINAL_OPERATION_STATES = ("succeeded", "failed", "canceled", "expired")


# Once a suspend's capture landed, a wake supersedes it: the wake opens a
# restore at a new epoch and resumes from the local copy on the node, while
# the suspend's upload goes on. Forcing, kind-only: the object store is
# scaled to zero (`test.pending_backup.block_uploads`, its scale-back armed
# first), so the upload can't land, and the suspend is started as an
# operation. With the capture recorded, a connect resumes the sandbox: the
# restore settles at an epoch past the suspend's and the payload written
# before the suspend reads back. Then the store comes back and the
# superseded upload lands, and the exact capture registers backed; its
# register carries the suspend's capture, which the supersede fenced out, so
# the row stays `started` with nothing open, at the epoch it had once the
# restore's activation receipt was ingested, and the sandbox still runs
# commands. The suspend operation ends failed for good rather than retrying
# over the woken sandbox. Scaling the object store to zero stops every
# suspend upload on the stack, so this must not run concurrently with
# another suspend-bearing smoke.
@smoke.scenario(
    "local.golden_lifecycle_wake_mid_upload_resumes",
    sandbox=smoke.SandboxConfig(timeout=1800),
    tier="manual",
    manual_reason="durable suspend and its supersede ship only on the replacement branch",
)
def golden_lifecycle_wake_mid_upload_resumes(test: smoke.KindEcw) -> None:
    """With uploads blocked and a suspend's capture recorded, a connect
    resumes the sandbox under a restore at a newer epoch with its payload;
    once storage returns and the superseded capture registers backed, the
    suspend operation has failed for good and the row stays `started` with
    nothing open, at the epoch it had once the restore's activation receipt
    was ingested."""

    sid = test.sandbox.sandbox_id
    census = test.pending_backup
    control = test.suspend_handoff
    codec = test.suspend_codec
    racer = cast(LifecycleRacer, test.sandbox)

    with test.phase("write a payload"):
        written = test.run_command_when_ready(
            f"echo mid-upload-{sid} > {shlex.quote(PAYLOAD)} && sync && cat {shlex.quote(PAYLOAD)}",
            timeout=300,
        )
        test.expect_command(written, stdout=f"mid-upload-{sid}\n")

    with test.golden_lifecycle.configured(deadline_seconds=DEADLINE_SECONDS) as lease:
        with test.phase("block uploads: scale the object store to zero"):
            census.block_uploads()

        with test.phase("suspend as an operation; the capture lands"):
            census.suspend_async()
            captured = lease.wait_durability(
                sid,
                lambda row: row.captured and row.local_artifact_id is not None,
                message="the suspend's capture never landed on the row with its local copy pinned",
                timeout=300,
            )
            suspend = lease.lease(sid)
            test.record("captured", captured.__dict__)
            test.record("suspend_lease", None if suspend is None else suspend.__dict__)
            test.verify(
                suspend is not None and suspend.op_kind == "suspend" and captured.lifecycle == "suspending",
                "the captured suspend isn't open on a suspending row",
                lease=None if suspend is None else suspend.__dict__,
                captured=captured.__dict__,
            )
            assert suspend is not None
            node_name = census.node_name

        with test.phase("a wake after the capture resumes from the local copy"):
            outcome = racer.race_lifecycle("connect", timeout=REQUEST_TIMEOUT_SECONDS)
            test.record(
                "wake",
                {"status": outcome.status, "retry_after": outcome.retry_after, "detail": outcome.detail[:300]},
            )
            test.verify(
                200 <= outcome.status < 300,
                "a wake after the capture wasn't answered with a success",
                status=outcome.status,
                detail=outcome.detail[:300],
            )
            restored = lease.expect_settled(sid, label="wake", after_epoch=suspend.epoch, timeout=REQUEST_TIMEOUT_SECONDS)
            test.verify(
                restored.last_outcome == "completed" and control.sandbox_lifecycle(sid) == "started",
                "the superseding restore didn't complete started",
                lease=restored.__dict__,
                lifecycle=control.sandbox_lifecycle(sid),
            )
            read = test.run_command_when_ready(f"cat {shlex.quote(PAYLOAD)}", timeout=300)
            test.expect_command(read, stdout=f"mid-upload-{sid}\n")
            test.verify(
                not census.artifact_backed(captured.local_artifact_id or ""),
                "the superseded capture was backed with uploads blocked",
            )
            # The node's activation receipt for the restore is ingested after
            # the restore closed, as a background write that bumps the epoch,
            # so the row the register must leave alone is the one after it.
            lease.wait_durability(
                sid,
                lambda row: not row.activation_pending,
                message="the restore's activation receipt was never ingested",
                timeout=ACTIVATION_RECEIPT_SECONDS,
            )
            restored = lease.expect_settled(sid, label="activation_ingested", after_epoch=suspend.epoch)

        with test.phase("the superseded upload lands; its register moves nothing"):
            census.restore_uploads()
            artifact = captured.local_artifact_id or ""
            backed = False
            for _ in range(UPLOAD_LANDS_SECONDS // 3):
                backed = census.artifact_backed(artifact)
                if backed:
                    break
                test.wait(3)
            test.record("superseded_capture_backed", backed)
            test.verify(
                backed,
                "the superseded capture never registered backed once the store was back",
                artifact=artifact,
                jobs=[(job.kind, job.status, job.attempts) for job in codec.upload_jobs(node_name)],
            )
            state = census.suspend_operation_state()
            for _ in range(UPLOAD_LANDS_SECONDS // 3):
                if state in TERMINAL_OPERATION_STATES:
                    break
                test.wait(3)
                state = census.suspend_operation_state()
            test.record("suspend_operation_state", state)
            test.verify(
                state == "failed",
                "the superseded suspend operation didn't end failed for good",
                state=state,
            )
            for _ in range(SETTLED_WATCH_SECONDS // 3):
                now = lease.lease(sid)
                lifecycle = control.sandbox_lifecycle(sid)
                test.verify(
                    lifecycle == "started"
                    and now is not None
                    and not now.open
                    and now.hold_reason is None
                    and now.epoch == restored.epoch,
                    "the superseded upload's register moved the row",
                    lifecycle=lifecycle,
                    lease=None if now is None else now.__dict__,
                    restored_epoch=restored.epoch,
                )
                test.wait(3)
            test.record(
                "after_upload",
                {
                    "suspend_operation_state": census.suspend_operation_state(),
                    "durability": (lambda row: None if row is None else row.__dict__)(lease.durability(sid)),
                },
            )
            test.run_command_when_ready("true")
            lease.expect_no_strays(label="mid_upload")
