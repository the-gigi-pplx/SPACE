"""A suspend completes only once its capture is durable in object storage and registered."""

import shlex

import space_smoke as smoke

PAYLOAD = "/var/tmp/space-smoke-golden-lifecycle-durable-suspend.txt"
# Long enough that a suspend (twice the deadline) outlasts the object store's
# downtime and the transfer's first retries (5 s, then 30 s later).
DEADLINE_SECONDS = 300
# How long the row is watched with its capture landed and uploads blocked.
BLOCKED_WATCH_SECONDS = 20


# Suspended means durable in S3 and registered: upload and register are hard
# steps of the suspend. Forcing, kind-only: the object store is scaled to zero
# (`test.pending_backup.block_uploads`, its scale-back armed first) and the
# suspend is started as an operation. The capture lands on the node and the
# row records it, but the row stays `suspending`, with the local copy pinned
# and not backed, for as long as uploads are blocked. Once the store is back,
# the upload lands and registers, and only then is the row `suspended`, its
# pinned copy backed by a `ready` snapshot with a storage location. The
# suspend operation succeeds, the lease settles, and a reconnect returns the
# payload. Scaling the object store to zero stops every suspend upload on the
# stack, so this must not run concurrently with another suspend-bearing smoke.
@smoke.scenario(
    "local.golden_lifecycle_suspend_completes_durable",
    sandbox=smoke.SandboxConfig(timeout=1500),
    tier="manual",
    manual_reason="durable suspend ships only on the replacement branch",
)
def golden_lifecycle_suspend_completes_durable(test: smoke.KindEcw) -> None:
    """With object storage blocked, a suspend's capture lands but the sandbox
    stays `suspending` with its local copy pinned and not backed; once storage
    returns, it's `suspended` only with that copy backed by a `ready` snapshot,
    the suspend succeeds, the lease settles, and a reconnect keeps the data."""

    sid = test.sandbox.sandbox_id
    census = test.pending_backup

    with test.phase("write a payload"):
        written = test.run_command_when_ready(
            f"echo durable-{sid} > {shlex.quote(PAYLOAD)} && sync && cat {shlex.quote(PAYLOAD)}",
            timeout=300,
        )
        test.expect_command(written, stdout=f"durable-{sid}\n")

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
            test.record("captured", captured.__dict__)

        with test.phase("with uploads blocked, the sandbox stays suspending"):
            for _ in range(BLOCKED_WATCH_SECONDS // 2):
                row = lease.durability(sid)
                test.verify(
                    row is not None
                    and row.lifecycle == "suspending"
                    and not row.backed
                    and row.local_artifact_id == captured.local_artifact_id
                    and row.hold_reason is None,
                    "the sandbox left suspending, or its copy was backed or unpinned, with uploads blocked",
                    row=None if row is None else row.__dict__,
                )
                test.wait(2)

        with test.phase("restore uploads; suspended only once durable"):
            census.restore_uploads()
            suspended = lease.wait_durability(
                sid,
                lambda row: row.lifecycle != "suspending",
                message="the sandbox never left suspending once uploads were restored",
                timeout=900,
            )
            test.record("suspended", suspended.__dict__)
            test.verify(
                suspended.lifecycle == "suspended"
                and suspended.backed
                and suspended.local_artifact_id == captured.local_artifact_id,
                "the sandbox left suspending, but not as suspended with its pinned copy backed",
                row=suspended.__dict__,
                captured=captured.__dict__,
            )
            census.expect_suspend_succeeded()
            lease.expect_settled(sid, label="suspend")
            lease.expect_no_strays(label="suspend")

    with test.phase("a reconnect keeps the payload"):
        test.sandbox.connect(timeout=600)
        observed = test.run_command_when_ready(f"cat {shlex.quote(PAYLOAD)}", timeout=300)
        test.expect_command(observed, stdout=f"durable-{sid}\n")

