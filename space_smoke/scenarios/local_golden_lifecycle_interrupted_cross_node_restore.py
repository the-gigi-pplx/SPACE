"""A cross-node restore interrupted midway retries and settles under the enforced lease."""

import shlex

import space_smoke as smoke

PAYLOAD = "/var/tmp/space-smoke-golden-lifecycle-restore.bin"
PAYLOAD_MIB = 32


# A restore onto a different node cut off midway, as a node drain's
# evacuation can leave one: the source worker is cordoned, and on the
# destination sandbox-manager is killed while the streamed rootfs download is
# in flight (`local.interrupted_streamed_restore_retries_with_new_scope`'s
# fault). With the lease gating the operations, the interrupted restore's operation must
# not strand the sandbox: the retry gets the lease, lands on the destination,
# and the data survives; afterwards the lease is settled at a later epoch, so
# the interrupted attempt either closed its own operation or the reconciler
# repaired it, and nothing is left past its deadline or held.
@smoke.scenario(
    "local.golden_lifecycle_interrupted_cross_node_restore",
    sandbox=smoke.SandboxConfig(timeout=1200),
    tier="manual",
    manual_reason="shortens the lifecycle lease's deadline and reconcile interval, which only the replacement branch ships",
)
def golden_lifecycle_interrupted_cross_node_restore(test: smoke.KindEcw) -> None:
    """A cross-node restore whose sandbox-manager is killed mid-download
    retries, wakes the sandbox on the destination with its data intact, and
    leaves the lifecycle lease settled with nothing expired or held."""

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

    with test.golden_lifecycle.configured() as lease:
        with test.phase("suspend and wait for the backup"):
            test.pause()
            restore.wait_until_restore_portable(timeout=900)
            codec.expect_streamed_upload(source.node_name)
            suspended = lease.expect_settled(sid, label="suspend")

        with restore.cordoned(source.node_name):
            with test.phase("kill sandbox-manager mid-download and let the restore retry"):
                with codec.interrupting_streamed_restore(destination, payload_bytes=PAYLOAD_MIB << 20):
                    test.reconnect_by_id()
            with test.phase("the retry landed on the destination"):
                landed = restore.current_placement()
                test.verify(
                    landed.node_name == destination,
                    "the retry landed on a worker other than the one interrupted",
                    landed=landed.node_name,
                    destination=destination,
                )

        with test.phase("the payload survives and the lease settled"):
            observed = test.run_command_when_ready(f"sha256sum {shlex.quote(PAYLOAD)} | cut -d' ' -f1", timeout=120)
            test.expect_command(observed, stdout=f"{digest}\n")
            lease.expect_settled(sid, label="restore", after_epoch=suspended.epoch)
            lease.expect_no_strays(label="restore")
            codec.expect_no_restore_remnants(destination)
