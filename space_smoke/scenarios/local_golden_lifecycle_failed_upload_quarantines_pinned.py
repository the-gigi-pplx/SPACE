"""A suspend whose upload keeps failing retries, then quarantines with its local copy pinned."""

import space_smoke as smoke

DEADLINE_SECONDS = 60
# The reconciler quarantines a suspend that outlived its deadline (twice the
# operation deadline for a suspend); the suspend's own durability wait gives
# up at 300 s and quarantines it too. Either is the hold this ends in.
SUSPEND_NOT_DURABLE = "suspend_not_durable"
EXPIRED_SUSPEND = "expired suspend"
DURABILITY_BUDGET_SECONDS = 300
SLACK_SECONDS = 120


# A failed upload retries until the suspend's deadline and then quarantines
# with the local copy pinned. Forcing, kind-only: the object store is scaled
# to zero (`test.pending_backup.block_uploads`, its scale-back armed first)
# and kept down past the suspend's deadline. The capture lands and the row
# records it; volume-manager retries the upload (its job counts a second
# attempt); the sandbox never becomes `suspended`; and once the deadline
# passes it's held, with no operation open, still pinning the same local
# copy, which no snapshot backs, and the node still reports that copy as
# pending backup. The store comes back only after, in cleanup. Scaling the
# object store to zero stops every suspend upload on the stack, so this must
# not run concurrently with another suspend-bearing smoke.
@smoke.scenario(
    "local.golden_lifecycle_failed_upload_quarantines_pinned",
    sandbox=smoke.SandboxConfig(timeout=1500),
    tier="manual",
    manual_reason="durable suspend ships only on the replacement branch",
)
def golden_lifecycle_failed_upload_quarantines_pinned(test: smoke.KindEcw) -> None:
    """With object storage down past the suspend's deadline, the capture lands,
    the upload is retried, the sandbox is never `suspended`, and it's held
    with no operation open and its local copy still pinned, unbacked and
    reported pending by its node."""

    sid = test.sandbox.sandbox_id
    census = test.pending_backup
    codec = test.suspend_codec

    with test.golden_lifecycle.configured(deadline_seconds=DEADLINE_SECONDS) as lease:
        # The hold this ends in would refuse the sandbox's delete; it's
        # cleared first (cleanup runs in reverse).
        lease.clear_retry_hold_in_cleanup(sid)
        bound = max(2 * lease.deadline_seconds, DURABILITY_BUDGET_SECONDS) + 3 * lease.reconcile_seconds + SLACK_SECONDS

        with test.phase("block uploads: scale the object store to zero"):
            census.block_uploads()

        with test.phase("suspend as an operation; the capture lands"):
            census.suspend_async()
            captured = lease.wait_durability(
                sid,
                lambda row: row.captured,
                message="the suspend's capture never landed on the row",
                timeout=300,
            )
            test.record("captured", captured.__dict__)

        with test.phase("the upload is retried while the store is down"):
            node_name = census.node_name
            retried = None
            for _ in range(90):
                jobs = codec.upload_jobs(node_name)
                retried = next((job for job in jobs if job.kind.startswith("push") and job.attempts >= 2), None)
                if retried is not None:
                    break
                row = lease.durability(sid)
                test.verify(
                    row is not None and row.lifecycle != "suspended",
                    "the sandbox became suspended with uploads blocked",
                    row=None if row is None else row.__dict__,
                )
                test.wait(2)
            test.verify(
                retried is not None,
                "volume-manager never retried the suspend's upload",
                jobs=[(job.kind, job.status, job.attempts) for job in codec.upload_jobs(node_name)],
            )
            test.record("retried_upload", {"kind": retried.kind, "attempts": retried.attempts, "status": retried.status})

        with test.phase("past the deadline the sandbox is held with its copy pinned"):
            held = lease.wait_durability(
                sid,
                lambda row: row.hold_reason is not None or row.lifecycle == "suspended",
                message="the suspend neither held nor completed within its bound",
                timeout=bound,
                interval=3,
            )
            test.record("held", held.__dict__)
            test.verify(
                held.lifecycle != "suspended"
                and not held.backed
                and held.local_artifact_id == captured.local_artifact_id
                and held.hold_reason is not None
                and (held.hold_reason == SUSPEND_NOT_DURABLE or EXPIRED_SUSPEND in held.hold_reason),
                "the failed suspend didn't hold with its local copy pinned and unbacked",
                row=held.__dict__,
                captured=captured.__dict__,
            )
            settled = lease.lease(sid)
            test.verify(
                settled is not None and not settled.open,
                "a held sandbox still has an operation open",
                lease=None if settled is None else settled.__dict__,
            )

        with test.phase("the node still reports the pinned copy pending backup"):
            pending = census.expect_queue_names_this_sandbox()
            test.verify(
                pending.artifact_id == captured.local_artifact_id,
                "the node's pending copy isn't the one the row pins",
                pending=pending.artifact_id,
                pinned=captured.local_artifact_id,
            )
