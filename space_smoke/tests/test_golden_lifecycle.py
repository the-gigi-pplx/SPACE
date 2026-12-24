"""Contracts of the golden-lifecycle helpers the bench cannot exercise.

A live run proves the gate's behaviour; these pin what a passing run can't:
the literals each mode writes to both Deployments, the refusal of anything
else, and the lease row parser's reading of empty columns.
"""

from __future__ import annotations

import unittest
from unittest import mock

from space_smoke.adapters import (
    HOLD_LIFECYCLE_LEASE_SQL,
    KindHarness,
)
from space_smoke.golden_lifecycle import MODE_ENV, LifecycleLease, mode_values


class ModeValuesTest(unittest.TestCase):
    def test_both_deployments_get_the_same_literals(self) -> None:
        values = mode_values("enforce", deadline_seconds=60, reconcile_seconds=5)
        self.assertEqual(values[f"api:{MODE_ENV}"], "enforce")
        self.assertEqual(values[f"controller:{MODE_ENV}"], "enforce")
        self.assertEqual(len(values), 6)

    def test_an_unknown_mode_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            mode_values("on", deadline_seconds=60, reconcile_seconds=5)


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

    def test_no_row_reads_as_none(self) -> None:
        harness = self._harness()
        with mock.patch.object(KindHarness, "_psql", return_value=""):
            self.assertIsNone(harness.lifecycle_lease("00000000-0000-4000-8000-000000000001"))

    def test_a_hold_reads_its_epoch_before_the_command_tag(self) -> None:
        harness = self._harness()
        with (
            mock.patch.object(KindHarness, "_require_isolated_kind"),
            mock.patch.object(KindHarness, "_psql", return_value="row:2\nINSERT 0 1") as psql,
        ):
            epoch = harness.hold_lifecycle_lease(
                "00000000-0000-4000-8000-000000000001", op_kind="pause", origin="started", seconds=60
            )
        self.assertEqual(epoch, 2)
        self.assertIn("interval '60 seconds'", psql.call_args.args[0])

    def test_a_hold_refuses_an_unknown_operation_or_a_long_deadline(self) -> None:
        harness = self._harness()
        with mock.patch.object(KindHarness, "_require_isolated_kind"):
            with self.assertRaises(ValueError):
                harness.hold_lifecycle_lease(
                    "00000000-0000-4000-8000-000000000001", op_kind="delete", origin="started", seconds=60
                )
            with self.assertRaises(ValueError):
                harness.hold_lifecycle_lease(
                    "00000000-0000-4000-8000-000000000001", op_kind="pause", origin="started", seconds=3600
                )

    def test_the_hold_never_opens_over_an_open_operation_or_a_hold(self) -> None:
        self.assertIn("WHERE l.op_kind IS NULL AND l.hold_reason IS NULL", HOLD_LIFECYCLE_LEASE_SQL)

    def test_the_env_write_refuses_a_bad_mode(self) -> None:
        harness = self._harness()
        with mock.patch.object(KindHarness, "_apply_renderer_env") as apply:
            with self.assertRaises(ValueError):
                harness.set_golden_lifecycle_env({f"api:{MODE_ENV}": "on"})
            apply.assert_not_called()


if __name__ == "__main__":
    unittest.main()
