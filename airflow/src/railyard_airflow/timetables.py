"""When partners expect their reports: on working days, at the same time on their clocks.

Registered with Airflow by ``airflow/plugins/railyard_plugin.py``.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, time, timedelta
from typing import Any

import pendulum
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable
from pendulum import DateTime


class FreightWorkingDayTimetable(Timetable):  # type: ignore[misc]
    """One run per working day. Its interval begins where that of the working day before has ended.

    So the run of Monday covers Friday, Saturday and Sunday, and after a holiday nothing is missing.
    """

    def __init__(self, *, timezone: str, at: time, holidays: Iterable[date] = ()) -> None:
        self.timezone = timezone
        self.at = at
        self.holidays = frozenset(holidays)
        self.description = f"At {at:%H:%M} ({timezone}) on working days"

    @property
    def summary(self) -> str:
        """What the UI shows as the schedule."""
        return f"working days {self.at:%H:%M}"

    # --- The calendar --------------------------------------------------------------------------

    def is_working_day(self, day: date) -> bool:
        """Monday to Friday, except holidays."""
        return day.weekday() < 5 and day not in self.holidays

    def _on(self, day: date) -> DateTime:
        """The clocks change, the hour on the wall does not."""
        local = pendulum.datetime(
            day.year, day.month, day.day, self.at.hour, self.at.minute, tz=self.timezone
        )
        return local.in_timezone("UTC")

    def _next(self, after: DateTime) -> DateTime:
        """The first one that is later than ``after``."""
        day = after.in_timezone(self.timezone).date()
        while not (self.is_working_day(day) and self._on(day) > after):
            day += timedelta(days=1)
        return self._on(day)

    def _last(self, until: DateTime) -> DateTime:
        """The latest one that is not after ``until``."""
        day = until.in_timezone(self.timezone).date()
        while not (self.is_working_day(day) and self._on(day) <= until):
            day -= timedelta(days=1)
        return self._on(day)

    def interval_until(self, moment: DateTime) -> DataInterval:
        """The last interval that is over at this moment."""
        end = self._last(moment)
        return DataInterval(start=self._last(end - timedelta(seconds=1)), end=end)

    # --- What Airflow asks ---------------------------------------------------------------------

    def infer_manual_data_interval(self, *, run_after: DateTime) -> DataInterval:
        """Somebody has pressed the button: the last interval that is complete."""
        return self.interval_until(run_after)

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        """The interval after the last one. Without catchup, old ones are left out."""
        if last_automated_data_interval is not None:
            start = last_automated_data_interval.end
        elif restriction.earliest is not None:
            start = self._next(restriction.earliest - timedelta(seconds=1))
        else:
            return None
        if not restriction.catchup:
            start = max(start, self.interval_until(pendulum.now("UTC")).start)
        if restriction.latest is not None and start > restriction.latest:
            return None
        return DagRunInfo.interval(start=start, end=self._next(start))

    # --- Airflow stores DAGs as JSON -----------------------------------------------------------

    def serialize(self) -> dict[str, Any]:
        """Everything that ``__init__`` needs, as plain JSON."""
        return {
            "timezone": self.timezone,
            "at": self.at.isoformat(),
            "holidays": sorted(day.isoformat() for day in self.holidays),
        }

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> FreightWorkingDayTimetable:
        """The reverse of ``serialize``."""
        return cls(
            timezone=data["timezone"],
            at=time.fromisoformat(data["at"]),
            holidays=[date.fromisoformat(day) for day in data["holidays"]],
        )
