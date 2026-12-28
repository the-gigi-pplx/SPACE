"""A warm-pool claim is a create from Warm, and a legacy `created` row is refused a wake and discarded by the cleanup switch."""

import json
import time
from typing import cast

import space_smoke as smoke
from space_smoke.capabilities import LifecycleRacer

VCPU = 2
MEMORY_MIB = 1024
# What the API answers a wake of a row an earlier release left `created`.
UNFINISHED_CREATE = "never finished being created"
REQUEST_TIMEOUT_SECONDS = 120


# Warm is a golden state with no row: the evidence is the pool slot. A claim
# is a create from Warm that opens with the row it inserts and closes when
# the claimed runtime settles `started`, so no row ever rests `created`.
# `created` isn't a golden state any more. A row an earlier release left
# there, or a node's rollback of a first activation, is an unfinished create:
# the API refuses to wake it (a `409` with no `Retry-After`), and the
# default-off cleanup switch adopts it as an expired create the reconciler
# discards, deleting the row and tearing down its pod. The scenario leaves
# its own claimed sandbox `created` the way that rollback does, a direct
# write no API call can make.
@smoke.scenario(
    "local.golden_lifecycle_warm_claim_is_a_create",
    sandbox=smoke.SandboxConfig(
        timeout=900,
        metadata={
            "space.resources": json.dumps({"vcpu": VCPU, "memory_mib": MEMORY_MIB})
        },
        kind_warm_pool=smoke.KindWarmPoolConfig(vcpu=VCPU, memory_mib=MEMORY_MIB),
    ),
    tier="manual",
    manual_reason="Warm, the create from Warm and the legacy-created discard ship only on the replacement branch",
)
def golden_lifecycle_warm_claim_is_a_create(test: smoke.KindEcw) -> None:
    """A create that claims a warm-pool slot settles `started` under a
    completed operation, and no row rests `created`. The claimed sandbox,
    then left `created` as an earlier release did, is refused a wake with a
    `412` and no `Retry-After`, opening nothing, and once the cleanup switch
    is on the reconciler deletes the row and tears down its pod, leaving no
    lease expired or held."""

    sid = test.sandbox.sandbox_id
    control = test.suspend_handoff
    racer = cast(LifecycleRacer, test.sandbox)

    with test.golden_lifecycle.configured() as gate:
        with test.phase("the warm claim settles started under its create"):
            test.expect_warm_pool_claim()
            claimed = gate.expect_settled(sid, label="claim")
            test.verify(
                control.sandbox_lifecycle(sid) == "started",
                "the warm claim didn't settle started",
                lifecycle=control.sandbox_lifecycle(sid),
            )
            test.verify(
                claimed.last_outcome == "completed",
                "the warm claim's operation didn't complete",
                lease=claimed.__dict__,
            )
            test.verify(
                gate.legacy_created_rows() == 0,
                "a row rests created",
                created=gate.legacy_created_rows(),
            )
            pods = gate.sandbox_pod_uids(sid)
            test.verify(pods, "the claimed sandbox has no pod", sandbox_id=sid)

        with test.phase("a legacy created row is refused a wake"):
            epoch = gate.leave_legacy_created(sid)
            outcome = racer.race_lifecycle("connect", timeout=REQUEST_TIMEOUT_SECONDS)
            lease = gate.lease(sid)
            record = {
                "status": outcome.status,
                "retry_after": outcome.retry_after,
                "detail": outcome.detail,
                "lease": None if lease is None else lease.__dict__,
                "lifecycle": control.sandbox_lifecycle(sid),
            }
            test.record("legacy_created_wake", record)
            test.verify(
                outcome.status == 412 and outcome.retry_after is None,
                "a wake of a legacy created row wasn't a 412 without a Retry-After",
                **record,
            )
            test.verify(
                UNFINISHED_CREATE in (outcome.detail or ""),
                "the refusal doesn't say the create never finished",
                **record,
            )
            test.verify(
                lease is not None and not lease.open and lease.epoch == epoch,
                "the refused wake opened an operation",
                **record,
            )
            test.verify(
                control.sandbox_lifecycle(sid) == "created",
                "the refused wake moved the row",
                **record,
            )

        with test.phase("the cleanup switch discards it"):
            gate.discard_legacy_created()
            give_up = time.monotonic() + 3 * gate.deadline_seconds + 240
            lease = gate.lease(sid)
            while lease is not None:
                test.verify(
                    lease.hold_reason is None,
                    "the legacy created row was quarantined instead of discarded",
                    lease=lease.__dict__,
                )
                test.verify(
                    time.monotonic() < give_up,
                    "the legacy created row outlived the cleanup switch",
                    lease=lease.__dict__,
                    lifecycle=control.sandbox_lifecycle(sid),
                )
                test.wait(2)
                lease = gate.lease(sid)
            remaining = [uid for uid in gate.sandbox_pod_uids(sid) if uid in pods]
            while remaining:
                test.verify(
                    time.monotonic() < give_up,
                    "the legacy created row's pod outlived its discard",
                    pod_uids=remaining,
                )
                test.wait(2)
                remaining = [uid for uid in gate.sandbox_pod_uids(sid) if uid in pods]
            test.verify(
                gate.legacy_created_rows() == 0,
                "a row still rests created",
                created=gate.legacy_created_rows(),
            )
            gate.expect_no_strays(label="legacy_created_discard")
