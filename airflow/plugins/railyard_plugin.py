"""Tells Airflow about our timetable. The scheduler only creates timetables that it knows."""

from __future__ import annotations

from airflow.plugins_manager import AirflowPlugin

from railyard_airflow.timetables import FreightWorkingDayTimetable


class RailyardPlugin(AirflowPlugin):
    """What Airflow finds in the plugins folder."""

    name = "railyard"
    timetables = (FreightWorkingDayTimetable,)
