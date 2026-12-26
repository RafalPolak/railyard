"""Logic of ``ry10_wagon_fleet_scd2``."""

from __future__ import annotations

from datetime import datetime

SUNDAY = 6
QUIET_HOUR = 3


def reconciliation_is_due(run_after: datetime, asked_for: bool) -> bool:
    """Comparing all wagon numbers is the only way to notice deletions. Once a week is enough."""
    return asked_for or (run_after.weekday() == SUNDAY and run_after.hour == QUIET_HOUR)
