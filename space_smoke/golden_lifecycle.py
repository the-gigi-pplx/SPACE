"""Run a Kind scenario under the golden-lifecycle prototype's lease gate.

`SPACE_GOLDEN_LIFECYCLE` (`off`, the default, `shadow` or `enforce`) is read by
the public API, which runs the lease reconciler, and by the cluster
controller, whose public-operation executor runs the lifecycle operations
(docs/transmuter/c1-golden-lifecycle/README.md). The two copies must agree, so
this writes both, with a short operation deadline and reconcile interval so a
scenario can watch an expired operation get repaired.

`mode()` captures the standing literals, writes the requested mode, and puts
the literals back when the block ends, inside the scenario body so the
rollout wait doesn't spend the cleanup budget. `lease()` and `census()` read
`sandbox_lifecycle_leases` through named fixture operations; `hold()` is the
one direct write (listed in `space_smoke/AGENTS.md`): an open operation for a
scenario-owned sandbox, standing in for an actor that died with its lease
open, which no API can leave behind on purpose.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from space_smoke.fixtures import KindAdmin

MODE_ENV = "SPACE_GOLDEN_LIFECYCLE"
DEADLINE_ENV = "SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS"
RECONCILE_ENV = "SPACE_GOLDEN_LIFECYCLE_RECONCILE_INTERVAL_SECS"
ENV_KEYS = (MODE_ENV, DEADLINE_ENV, RECONCILE_ENV)
MODES = ("off", "shadow", "enforce")
# Outcomes the gate and the reconciler write (`pplx-space-golden-lifecycle`'s
# `lease::Outcome`).
SETTLED_OUTCOMES = frozenset({"completed", "failed", "converged", "rolled_back"})
REPAIRED_OUTCOMES = frozenset({"converged", "rolled_back"})
# The owner `hold()` writes, so a scenario can tell its hold from a real one.
HOLD_OWNER = "space-smoke-hold"
# The public-API mutation Lease a mode switch holds; a scenario that waits out
# an operation deadline under it runs well inside an hour.
MUTATION_LEASE_SECONDS = 3600


@dataclass(frozen=True)
class LifecycleLease:
    """One `sandbox_lifecycle_leases` row."""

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

    def lifecycle_lease_census(self) -> LeaseCensus: ...

    def hold_lifecycle_lease(self, sandbox_id: str, *, op_kind: str, origin: str, seconds: int) -> int: ...


def mode_values(mode: str, *, deadline_seconds: int, reconcile_seconds: int) -> dict[str, str | None]:
    """The `api:` and `controller:` literals for one mode."""

    if mode not in MODES:
        raise ValueError(f"refusing golden-lifecycle mode {mode!r}")
    literals = {
        MODE_ENV: mode,
        DEADLINE_ENV: str(deadline_seconds),
        RECONCILE_ENV: str(reconcile_seconds),
    }
    return {f"{target}:{key}": value for target in ("api", "controller") for key, value in literals.items()}


class GoldenLifecycle:
    """The lease gate's mode for one scenario, and reads of what it wrote."""

    def __init__(self, fixture: KindAdmin, control: GoldenLifecycleControl) -> None:
        self._fixture = fixture
        self._control = control
        self.deadline_seconds = 60
        self.reconcile_seconds = 5

    @contextlib.contextmanager
    def mode(self, mode: str, *, deadline_seconds: int = 60, reconcile_seconds: int = 5) -> Iterator[GoldenLifecycle]:
        """Run the block with the gate in `mode`, then put the standing literals back.

        The block runs under the public-API mutation Lease, which the
        harness requires for every Deployment env write (the switch, any
        `switch()` inside the block, and the restore), and which keeps a
        concurrent run from rolling the same Deployments. It's released only
        after the restore.
        """

        release = self._control.acquire_public_api_mutation(duration_seconds=MUTATION_LEASE_SECONDS)
        try:
            standing = self._control.golden_lifecycle_env()
            self._fixture.record("golden_lifecycle_env_before", dict(standing))
            self.deadline_seconds = deadline_seconds
            self.reconcile_seconds = reconcile_seconds
            try:
                with self._fixture.phase(f"golden lifecycle: {mode}"):
                    self.switch(mode)
                yield self
            finally:
                with self._fixture.phase("golden lifecycle: restore the standing env"):
                    self._control.set_golden_lifecycle_env(standing)
        finally:
            release()

    def switch(self, mode: str) -> None:
        """Move both Deployments to `mode` and wait for the rollouts."""

        started = time.monotonic()
        self._control.set_golden_lifecycle_env(
            mode_values(mode, deadline_seconds=self.deadline_seconds, reconcile_seconds=self.reconcile_seconds)
        )
        self._fixture.record(f"golden_lifecycle_switch_{mode}_seconds", round(time.monotonic() - started, 1))

    def lease(self, sandbox_id: str) -> LifecycleLease | None:
        return self._control.lifecycle_lease(sandbox_id)

    def census(self) -> LeaseCensus:
        return self._control.lifecycle_lease_census()

    def hold(self, sandbox_id: str, *, op_kind: str, origin: str, seconds: int) -> int:
        """Leave an open `op_kind` operation on the sandbox's lease; its epoch."""

        epoch = self._control.hold_lifecycle_lease(sandbox_id, op_kind=op_kind, origin=origin, seconds=seconds)
        self._fixture.record("golden_lifecycle_hold", {"op_kind": op_kind, "epoch": epoch, "seconds": seconds})
        return epoch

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
