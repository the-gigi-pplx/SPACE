"""Run a Kind scenario with a short lifecycle-lease deadline and reconcile interval.

The lifecycle lease always gates the lifecycle operations
(docs/transmuter/c1-golden-lifecycle/README.md). Its operation deadline and
reconcile interval are read by the public API, which runs the lease
reconciler, and by the cluster controller, whose public-operation executor
runs the operations. The two copies must agree, so this writes both, short
enough that a scenario can watch an expired operation get repaired.

`configured()` captures the standing literals, writes the short ones, and
puts the standing ones back when the block ends, inside the scenario body so
the rollout wait doesn't spend the cleanup budget. `lease()` and `census()` read
the sandbox rows' lifecycle columns through named fixture operations. The
direct writes (listed in `space_smoke/AGENTS.md`) are `hold()`, an open
operation for a scenario-owned sandbox, standing in for an actor that died
with its lease open, which no API can leave behind on purpose,
`leave_legacy_created()`, a scenario-owned sandbox left `created` as an
earlier release's activation rollback left it, which no API writes now,
and `clear_retry_hold_in_cleanup()`, whose cleanup clears the hold the retry
bound leaves, so the sandbox can be deleted.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from space_smoke.fixtures import KindAdmin
    from space_smoke.runtime import ResourceScope

DEADLINE_ENV = "SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS"
RECONCILE_ENV = "SPACE_GOLDEN_LIFECYCLE_RECONCILE_INTERVAL_SECS"
# The retry bound's switch (off unless set): the gate holds a sandbox whose
# starts and restores have kept failing past one deadline.
RETRY_HOLD_ENV = "SPACE_GOLDEN_LIFECYCLE_RETRY_HOLD"
# The hold the retry bound sets (`lifecycle_lease::retries`).
RETRIES_EXHAUSTED = "retries_exhausted"
# The legacy-created cleanup switch (off unless set): the reconciler adopts
# each row an earlier release left `created` as an expired create, which it
# discards.
DISCARD_LEGACY_CREATED_ENV = "SPACE_GOLDEN_LIFECYCLE_DISCARD_LEGACY_CREATED"
ENV_KEYS = (DEADLINE_ENV, RECONCILE_ENV, RETRY_HOLD_ENV, DISCARD_LEGACY_CREATED_ENV)
# The switches the settings write as `1` when they're on.
SWITCH_ENV_KEYS = (RETRY_HOLD_ENV, DISCARD_LEGACY_CREATED_ENV)
# Outcomes the gate and the reconciler write (`pplx-space-golden-lifecycle`'s
# `lease::Outcome`).
SETTLED_OUTCOMES = frozenset({"completed", "failed", "converged", "rolled_back"})
REPAIRED_OUTCOMES = frozenset({"converged", "rolled_back"})
# The owner `hold()` writes, so a scenario can tell its hold from a real one.
HOLD_OWNER = "space-smoke-hold"
# What Postgres logs for `sandbox_lifecycle_fence_assert`'s refusal (`LF001`).
FENCE_REFUSAL_LOG_TEXT = "lifecycle fence refuses"
# The public-API mutation Lease a settings write holds; a scenario that waits out
# an operation deadline under it runs well inside an hour.
MUTATION_LEASE_SECONDS = 3600


@dataclass(frozen=True)
class LifecycleLease:
    """The lifecycle columns of one `sandboxes` row."""

    epoch: int
    op_kind: str | None
    op_owner: str | None
    last_outcome: str | None
    hold_reason: str | None
    # Seconds to the open operation's deadline; negative once it has passed.
    deadline_in_seconds: float | None

    @property
    def open(self) -> bool:
        return self.op_kind is not None


@dataclass(frozen=True)
class OpenCreate:
    """A `sandboxes` row with its create operation open and no hold."""

    sandbox_id: str
    epoch: int
    # `create:<id>`: a create's owner names the sandbox, not the process.
    op_owner: str

    @property
    def incarnation(self) -> int:
        """The insert's sequence draw: the epoch's high bits, which every later epoch of the row keeps."""

        return self.epoch >> 20


@dataclass(frozen=True)
class SuspendDurability:
    """A suspend's durability, as the sandbox's row records it."""

    lifecycle: str
    # The local copy the row pins, NULL once nothing is pinned.
    local_artifact_id: str | None
    hold_reason: str | None
    # The open suspend recorded its capture under the current epoch.
    captured: bool
    # A `ready` snapshot of exactly the pinned copy has a live storage location.
    backed: bool
    # The active execution still holds an activation attempt: its node's
    # activation receipt hasn't been ingested yet. That ingest is a background
    # write, which bumps the epoch when it lands.
    activation_pending: bool


@dataclass(frozen=True)
class LeaseCensus:
    """Counts over every lease row on the stack."""

    rows: int
    open: int
    expired: int
    held: int


class GoldenLifecycleControl(Protocol):
    def acquire_public_api_mutation(self, *, duration_seconds: int) -> Callable[[], None]: ...

    def golden_lifecycle_env(self) -> dict[str, str | None]: ...

    def set_golden_lifecycle_env(self, values: Mapping[str, str | None]) -> None: ...

    def lifecycle_lease(self, sandbox_id: str) -> LifecycleLease | None: ...

    def suspend_durability(self, sandbox_id: str) -> SuspendDurability | None: ...

    def lifecycle_lease_census(self) -> LeaseCensus: ...

    def clear_retry_hold(self, sandbox_id: str) -> str | None: ...

    def hold_lifecycle_lease(
        self, sandbox_id: str, *, op_kind: str, origin: str, seconds: int, lifecycle: str | None = None
    ) -> int: ...

    def rest_held_lifecycle(self, sandbox_id: str, *, epoch: int) -> bool: ...

    def open_creates(self) -> list[OpenCreate]: ...

    def kill_public_api_pods(self) -> list[str]: ...

    def public_api_pod_names(self) -> list[str]: ...

    def sandbox_pod_uids(self, sandbox_id: str) -> list[str]: ...

    def leave_legacy_created(self, sandbox_id: str) -> int: ...

    def legacy_created_rows(self) -> int: ...

    def postgres_log_matches(self, text: str) -> int: ...


def settings_values(
    *,
    deadline_seconds: int,
    reconcile_seconds: int,
    retry_hold: bool = False,
    discard_legacy_created: bool = False,
) -> dict[str, str | None]:
    """The `api:` and `controller:` literals for one deadline and interval,
    and each switch that's on."""

    literals = {
        DEADLINE_ENV: str(deadline_seconds),
        RECONCILE_ENV: str(reconcile_seconds),
    }
    if retry_hold:
        literals[RETRY_HOLD_ENV] = "1"
    if discard_legacy_created:
        literals[DISCARD_LEGACY_CREATED_ENV] = "1"
    return {f"{target}:{key}": value for target in ("api", "controller") for key, value in literals.items()}


class GoldenLifecycle:
    """The lease gate's settings for one scenario, and reads of what it wrote."""

    def __init__(
        self, fixture: KindAdmin, control: GoldenLifecycleControl, scope: ResourceScope | None = None
    ) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self.deadline_seconds = 60
        self.reconcile_seconds = 5
        self.retry_hold = False
        self.legacy_created_cleanup = False

    @contextlib.contextmanager
    def configured(
        self, *, deadline_seconds: int = 60, reconcile_seconds: int = 5, retry_hold: bool = False
    ) -> Iterator[GoldenLifecycle]:
        """Run the block with the short settings, then put the standing literals back.

        The block runs under the public-API mutation Lease, which the
        harness requires for every Deployment env write (the settings and
        the restore), and which keeps a concurrent run from rolling the same
        Deployments. It's released only
        after the restore.
        """

        release = self._control.acquire_public_api_mutation(duration_seconds=MUTATION_LEASE_SECONDS)
        try:
            standing = self._control.golden_lifecycle_env()
            self._fixture.record("golden_lifecycle_env_before", dict(standing))
            self.deadline_seconds = deadline_seconds
            self.reconcile_seconds = reconcile_seconds
            self.retry_hold = retry_hold
            self.legacy_created_cleanup = False
            try:
                with self._fixture.phase("golden lifecycle: short deadline and reconcile interval"):
                    self.apply()
                yield self
            finally:
                with self._fixture.phase("golden lifecycle: restore the standing env"):
                    self._control.set_golden_lifecycle_env(standing)
        finally:
            release()

    def apply(self) -> None:
        """Write the settings to both Deployments and wait for the rollouts."""

        started = time.monotonic()
        self._control.set_golden_lifecycle_env(
            settings_values(
                deadline_seconds=self.deadline_seconds,
                reconcile_seconds=self.reconcile_seconds,
                retry_hold=self.retry_hold,
                discard_legacy_created=self.legacy_created_cleanup,
            )
        )
        self._fixture.record("golden_lifecycle_apply_seconds", round(time.monotonic() - started, 1))

    def lease(self, sandbox_id: str) -> LifecycleLease | None:
        return self._control.lifecycle_lease(sandbox_id)

    def census(self) -> LeaseCensus:
        return self._control.lifecycle_lease_census()

    def durability(self, sandbox_id: str) -> SuspendDurability | None:
        return self._control.suspend_durability(sandbox_id)

    def wait_durability(
        self,
        sandbox_id: str,
        until: Callable[[SuspendDurability], bool],
        *,
        message: str,
        timeout: float,
        interval: float = 2,
    ) -> SuspendDurability:
        """Poll the sandbox's durability row until `until` holds; fail with `message` past `timeout`."""

        deadline = time.monotonic() + timeout
        while True:
            row = self.durability(sandbox_id)
            if row is not None and until(row):
                return row
            self._fixture.verify(
                time.monotonic() < deadline,
                message,
                row=None if row is None else row.__dict__,
                timeout_seconds=timeout,
            )
            self._fixture.wait(interval)

    def clear_retry_hold_in_cleanup(self, sandbox_id: str) -> None:
        """Arm a cleanup that clears the hold the retry bound may leave on the
        sandbox (any hold, so a failed run still deletes it); armed after the
        sandbox, it runs before its delete."""

        if self._scope is None:
            raise RuntimeError("the golden lifecycle has no cleanup scope")

        def clear() -> None:
            self._fixture.record("golden_lifecycle_retry_hold_cleared", self._control.clear_retry_hold(sandbox_id))

        self._scope.defer("clear the retry bound's hold", clear, critical=True)

    def hold(
        self, sandbox_id: str, *, op_kind: str, origin: str, seconds: int, lifecycle: str | None = None
    ) -> int:
        """Leave an open `op_kind` operation on the sandbox's lease, writing
        `lifecycle` too if given; its epoch."""

        epoch = self._control.hold_lifecycle_lease(
            sandbox_id, op_kind=op_kind, origin=origin, seconds=seconds, lifecycle=lifecycle
        )
        self._fixture.record(
            "golden_lifecycle_hold",
            {"op_kind": op_kind, "epoch": epoch, "seconds": seconds, "lifecycle": lifecycle},
        )
        return epoch

    def rest_held(self, sandbox_id: str, *, epoch: int) -> bool:
        """Write the hold at `epoch` back to its origin, as its owner's
        compensation does; whether it landed."""

        rested = self._control.rest_held_lifecycle(sandbox_id, epoch=epoch)
        self._fixture.record("golden_lifecycle_rest_held", {"epoch": epoch, "rested": rested})
        return rested

    def open_creates(self) -> list[OpenCreate]:
        return self._control.open_creates()

    def leave_legacy_created(self, sandbox_id: str) -> int:
        """Leave the settled sandbox `created` and unplaced, as an earlier release's
        activation rollback did; its new epoch."""

        epoch = self._control.leave_legacy_created(sandbox_id)
        self._fixture.record("golden_lifecycle_legacy_created", {"sandbox_id": sandbox_id, "epoch": epoch})
        return epoch

    def legacy_created_rows(self) -> int:
        """Rows on the stack that rest `created`."""

        return self._control.legacy_created_rows()

    def discard_legacy_created(self) -> None:
        """Turn the legacy-created cleanup switch on for the rest of the block."""

        self.legacy_created_cleanup = True
        with self._fixture.phase("golden lifecycle: the legacy-created cleanup switch on"):
            self.apply()

    def kill_api(self, create: OpenCreate, *, timeout: float = 300) -> list[str]:
        """Kill every public API pod with no grace period, so `create`'s request dies
        mid-create (its owner names the sandbox, not the pod), then wait for as many
        new pods to be ready."""

        killed = self._control.kill_public_api_pods()
        self._fixture.record("golden_lifecycle_killed_create", {**create.__dict__, "killed_pods": killed})
        give_up = time.monotonic() + timeout
        while True:
            fresh = [pod for pod in self._control.public_api_pod_names() if pod not in killed]
            if len(fresh) >= len(killed):
                return killed
            if time.monotonic() >= give_up:
                raise AssertionError(f"the public API didn't come back after its pods were killed: {fresh}")
            self._fixture.wait(2)

    def sandbox_pod_uids(self, sandbox_id: str) -> list[str]:
        """UIDs of the sandbox's pods, terminating ones too: a retry's pod
        can reuse a killed create's pod name, never its UID."""

        return self._control.sandbox_pod_uids(sandbox_id)

    def fence_refusals_logged(self) -> int:
        """`LF001` lines in the Postgres log: the fence's own refusal, which a
        busy answer never raises."""

        return self._control.postgres_log_matches(FENCE_REFUSAL_LOG_TEXT)

    def expect_settled(self, sandbox_id: str, *, label: str, after_epoch: int = 0, timeout: float = 180) -> LifecycleLease:
        """Wait until the sandbox's lease has no open operation and no hold."""

        deadline = time.monotonic() + timeout
        lease = self.lease(sandbox_id)
        while lease is None or lease.open or lease.epoch <= after_epoch:
            self._fixture.verify(
                time.monotonic() < deadline,
                f"{label}: the lifecycle lease did not settle",
                lease=_view(lease),
                after_epoch=after_epoch,
            )
            self._fixture.wait(1)
            lease = self.lease(sandbox_id)
        self._fixture.verify(
            lease.hold_reason is None and lease.last_outcome in SETTLED_OUTCOMES,
            f"{label}: the lifecycle lease settled on a hold or an unknown outcome",
            lease=_view(lease),
        )
        self._fixture.record(f"golden_lifecycle_{label}_lease", _view(lease))
        return lease

    def expect_no_strays(self, *, label: str) -> LeaseCensus:
        """No operation is left past its deadline once the reconciler has had its ticks, and none is held."""

        deadline = time.monotonic() + 3 * self.reconcile_seconds + 30
        census = self.census()
        while census.expired:
            self._fixture.verify(
                time.monotonic() < deadline,
                f"{label}: an operation outlived its deadline unrepaired",
                census=census.__dict__,
            )
            self._fixture.wait(1)
            census = self.census()
        self._fixture.verify(census.held == 0, f"{label}: a lease was quarantined", census=census.__dict__)
        self._fixture.record(f"golden_lifecycle_{label}_census", census.__dict__)
        return census


def _view(lease: LifecycleLease | None) -> dict[str, object] | None:
    return None if lease is None else lease.__dict__
