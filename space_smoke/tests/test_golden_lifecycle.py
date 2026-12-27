"""Contracts of the golden-lifecycle helpers the bench cannot exercise.

A live run proves the lease's behaviour; these pin what a passing run can't:
the literals the settings write to both Deployments, the refusal of anything
else, and the lease row parser's reading of empty columns.
"""

from __future__ import annotations

import contextlib
import unittest
from collections.abc import Iterator
from unittest import mock

from space_smoke.adapters import (
    HOLD_LIFECYCLE_LEASE_SQL,
    LEAVE_LEGACY_CREATED_SQL,
    KindHarness,
)
from space_smoke.runtime import SmokeConfigurationError
from space_smoke.golden_lifecycle import (
    DEADLINE_ENV,
    DISCARD_LEGACY_CREATED_ENV,
    RETRY_HOLD_ENV,
    GoldenLifecycle,
    LifecycleLease,
    SuspendDurability,
    settings_values,
)


class SettingsValuesTest(unittest.TestCase):
    def test_both_deployments_get_the_same_literals(self) -> None:
        values = settings_values(deadline_seconds=60, reconcile_seconds=5)
        self.assertEqual(values[f"api:{DEADLINE_ENV}"], "60")
        self.assertEqual(values[f"controller:{DEADLINE_ENV}"], "60")
        self.assertEqual(len(values), 4)

    def test_the_retry_bound_is_switched_on_only_when_asked(self) -> None:
        self.assertNotIn(f"api:{RETRY_HOLD_ENV}", settings_values(deadline_seconds=60, reconcile_seconds=5))
        values = settings_values(deadline_seconds=60, reconcile_seconds=5, retry_hold=True)
        self.assertEqual(values[f"api:{RETRY_HOLD_ENV}"], "1")
        self.assertEqual(values[f"controller:{RETRY_HOLD_ENV}"], "1")

    def test_no_mode_literal_is_written(self) -> None:
        values = settings_values(deadline_seconds=60, reconcile_seconds=5)
        self.assertFalse(any(key.endswith(":SPACE_GOLDEN_LIFECYCLE") for key in values))


class HarnessTest(unittest.TestCase):
    def _harness(self) -> KindHarness:
        return KindHarness.__new__(KindHarness)

    def test_a_settled_row_parses_its_empty_columns_as_none(self) -> None:
        harness = self._harness()
        with mock.patch.object(KindHarness, "_psql", return_value="row:3|||completed||"):
            lease = harness.lifecycle_lease("00000000-0000-4000-8000-000000000001")
        self.assertEqual(
            lease,
            LifecycleLease(
                epoch=3,
                op_kind=None,
                op_owner=None,
                last_outcome="completed",
                hold_reason=None,
                deadline_in_seconds=None,
            ),
        )
        self.assertFalse(lease.open)

    def test_a_durability_row_parses_its_pin_and_flags(self) -> None:
        harness = self._harness()
        artifact = "00000000-0000-4000-8000-0000000000aa"
        with mock.patch.object(KindHarness, "_psql", return_value=f"row:suspending|{artifact}||true|false|true"):
            row = harness.suspend_durability("00000000-0000-4000-8000-000000000001")
        self.assertEqual(
            row,
            SuspendDurability(
                lifecycle="suspending",
                local_artifact_id=artifact,
                hold_reason=None,
                captured=True,
                backed=False,
                activation_pending=True,
            ),
        )
        with mock.patch.object(KindHarness, "_psql", return_value="row:suspended||suspend_not_durable|false|true|false"):
            row = harness.suspend_durability("00000000-0000-4000-8000-000000000001")
        self.assertEqual(
            row,
            SuspendDurability(
                lifecycle="suspended",
                local_artifact_id=None,
                hold_reason="suspend_not_durable",
                captured=False,
                backed=True,
                activation_pending=False,
            ),
        )
        with mock.patch.object(KindHarness, "_psql", return_value=""):
            self.assertIsNone(harness.suspend_durability("00000000-0000-4000-8000-000000000001"))

    def test_no_row_reads_as_none(self) -> None:
        harness = self._harness()
        with mock.patch.object(KindHarness, "_psql", return_value=""):
            self.assertIsNone(harness.lifecycle_lease("00000000-0000-4000-8000-000000000001"))

    def test_a_hold_reads_its_epoch_before_the_command_tag(self) -> None:
        harness = self._harness()
        with (
            mock.patch.object(KindHarness, "_require_isolated_kind"),
            mock.patch.object(KindHarness, "_psql", return_value="row:2\nUPDATE 1") as psql,
        ):
            epoch = harness.hold_lifecycle_lease(
                "00000000-0000-4000-8000-000000000001", op_kind="stop", origin="started", seconds=60
            )
        self.assertEqual(epoch, 2)
        self.assertIn("interval '60 seconds'", psql.call_args.args[0])

    def test_a_hold_refuses_an_unknown_operation_or_a_long_deadline(self) -> None:
        harness = self._harness()
        with mock.patch.object(KindHarness, "_require_isolated_kind"):
            for op_kind in ("delete", "pause", "resume"):
                with self.assertRaises(ValueError):
                    harness.hold_lifecycle_lease(
                        "00000000-0000-4000-8000-000000000001", op_kind=op_kind, origin="started", seconds=60
                    )
            with self.assertRaises(ValueError):
                harness.hold_lifecycle_lease(
                    "00000000-0000-4000-8000-000000000001", op_kind="stop", origin="started", seconds=3600
                )

    def test_a_suspend_hold_may_write_suspending_and_nothing_else(self) -> None:
        harness = self._harness()
        with (
            mock.patch.object(KindHarness, "_require_isolated_kind"),
            mock.patch.object(KindHarness, "_psql", return_value="row:3\nUPDATE 1") as psql,
        ):
            epoch = harness.hold_lifecycle_lease(
                "00000000-0000-4000-8000-000000000001",
                op_kind="suspend",
                origin="started",
                seconds=60,
                lifecycle="suspending",
            )
            self.assertEqual(epoch, 3)
            self.assertIn("lifecycle = 'suspending'", psql.call_args.args[0])
            harness.hold_lifecycle_lease(
                "00000000-0000-4000-8000-000000000001", op_kind="stop", origin="started", seconds=60
            )
            self.assertIn("lifecycle = l.lifecycle", psql.call_args.args[0])
            for op_kind, lifecycle in (("stop", "suspending"), ("suspend", "suspended")):
                with self.assertRaises(ValueError):
                    harness.hold_lifecycle_lease(
                        "00000000-0000-4000-8000-000000000001",
                        op_kind=op_kind,
                        origin="started",
                        seconds=60,
                        lifecycle=lifecycle,
                    )

    def test_resting_a_hold_reports_whether_its_epoch_matched(self) -> None:
        harness = self._harness()
        with (
            mock.patch.object(KindHarness, "_require_isolated_kind"),
            mock.patch.object(KindHarness, "_psql", return_value="row:3\nUPDATE 1") as psql,
        ):
            self.assertTrue(harness.rest_held_lifecycle("00000000-0000-4000-8000-000000000001", epoch=3))
            self.assertIn("lifecycle_epoch = 3", psql.call_args.args[0])
        with (
            mock.patch.object(KindHarness, "_require_isolated_kind"),
            mock.patch.object(KindHarness, "_psql", return_value="UPDATE 0"),
        ):
            self.assertFalse(harness.rest_held_lifecycle("00000000-0000-4000-8000-000000000001", epoch=3))

    def test_a_hold_never_claims_the_created_origin(self) -> None:
        harness = self._harness()
        with mock.patch.object(KindHarness, "_require_isolated_kind"), self.assertRaises(ValueError):
            harness.hold_lifecycle_lease(
                "00000000-0000-4000-8000-000000000001", op_kind="start", origin="created", seconds=60
            )

    def test_a_legacy_created_row_reads_its_epoch_and_refuses_an_unsettled_row(self) -> None:
        harness = self._harness()
        with (
            mock.patch.object(KindHarness, "_require_isolated_kind"),
            mock.patch.object(KindHarness, "_psql", return_value="row:7\nUPDATE 1"),
        ):
            self.assertEqual(harness.leave_legacy_created("00000000-0000-4000-8000-000000000001"), 7)
        with (
            mock.patch.object(KindHarness, "_require_isolated_kind"),
            mock.patch.object(KindHarness, "_psql", return_value="UPDATE 0"),
            self.assertRaises(SmokeConfigurationError),
        ):
            harness.leave_legacy_created("00000000-0000-4000-8000-000000000001")
        self.assertIn("AND l.op_kind IS NULL AND l.hold_reason IS NULL", LEAVE_LEGACY_CREATED_SQL)
        self.assertIn("AND l.lifecycle = 'started'", LEAVE_LEGACY_CREATED_SQL)

    def test_the_cleanup_switch_writes_one_on_both_deployments(self) -> None:
        values = settings_values(deadline_seconds=60, reconcile_seconds=5, discard_legacy_created=True)
        self.assertEqual(values[f"api:{DISCARD_LEGACY_CREATED_ENV}"], "1")
        self.assertEqual(values[f"controller:{DISCARD_LEGACY_CREATED_ENV}"], "1")
        self.assertNotIn(f"api:{DISCARD_LEGACY_CREATED_ENV}", settings_values(deadline_seconds=60, reconcile_seconds=5))

    def test_the_hold_never_opens_over_an_open_operation_or_a_hold(self) -> None:
        self.assertIn("AND l.op_kind IS NULL AND l.hold_reason IS NULL", HOLD_LIFECYCLE_LEASE_SQL)
        self.assertNotIn("INSERT", HOLD_LIFECYCLE_LEASE_SQL)

    def test_the_env_write_refuses_a_non_numeric_setting(self) -> None:
        harness = self._harness()
        with mock.patch.object(KindHarness, "_apply_renderer_env") as apply:
            with self.assertRaises(ValueError):
                harness.set_golden_lifecycle_env({f"api:{DEADLINE_ENV}": "enforce"})
            apply.assert_not_called()


class _Fixture:
    def record(self, key: str, value: object) -> None:
        pass

    @contextlib.contextmanager
    def phase(self, name: str) -> Iterator[None]:
        yield


class _Control:
    def __init__(self, events: list[str]) -> None:
        self.events = events

    def acquire_public_api_mutation(self, *, duration_seconds: int) -> object:
        self.events.append("acquire")
        return lambda: self.events.append("release")

    def golden_lifecycle_env(self) -> dict[str, str | None]:
        self.events.append("read")
        return {f"api:{DEADLINE_ENV}": None}

    def set_golden_lifecycle_env(self, values: dict[str, str | None]) -> None:
        self.events.append(f"write:{values.get(f'api:{DEADLINE_ENV}')}")
        if values.get(f"api:{DISCARD_LEGACY_CREATED_ENV}") is not None:
            self.events.append("cleanup:on")


class ConfiguredTest(unittest.TestCase):
    def test_every_env_write_runs_under_the_mutation_lease(self) -> None:
        events: list[str] = []
        gate = GoldenLifecycle(_Fixture(), _Control(events))  # type: ignore[arg-type]
        with gate.configured(deadline_seconds=30):
            pass
        self.assertEqual(events, ["acquire", "read", "write:30", "write:None", "release"])

    def test_the_cleanup_switch_turns_on_inside_the_block_and_off_after(self) -> None:
        events: list[str] = []
        gate = GoldenLifecycle(_Fixture(), _Control(events))  # type: ignore[arg-type]
        with gate.configured(deadline_seconds=30):
            gate.discard_legacy_created()
        self.assertEqual(
            events, ["acquire", "read", "write:30", "write:30", "cleanup:on", "write:None", "release"]
        )
        with gate.configured(deadline_seconds=30):
            pass
        self.assertNotIn("cleanup:on", events[7:])

    def test_the_lease_is_released_when_the_block_fails(self) -> None:
        events: list[str] = []
        gate = GoldenLifecycle(_Fixture(), _Control(events))  # type: ignore[arg-type]
        with self.assertRaises(RuntimeError):
            with gate.configured():
                raise RuntimeError("body")
        self.assertEqual(events[-2:], ["write:None", "release"])


if __name__ == "__main__":
    unittest.main()
