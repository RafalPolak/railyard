"""Logic of ``ry10_wagon_fleet_scd2``."""

from __future__ import annotations

import logging
from datetime import datetime

log = logging.getLogger(__name__)

SUNDAY = 6
#: UTC. The legacy database has hardly anything else to do then.
QUIET_HOUR = 3


def reconciliation_is_due(run_after: datetime, asked_for: bool) -> bool:
    """Comparing all wagon numbers is the only way to notice deletions. Once a week is enough."""
    due = asked_for or (run_after.weekday() == SUNDAY and run_after.hour == QUIET_HOUR)
    log.info("comparing all wagon numbers: %s", "yes" if due else "not today")
    return due
