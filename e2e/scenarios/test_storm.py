"""Snow in the east from the second evening. Trains are late, and the platform knows why."""

from datetime import datetime

import pytest

from conftest import mails
from journey import DAYS, succeed, travel, truth

SNOWED_IN = {2, 3, 8, 9, 10, 11, 15}
#: The first twelve hours of the snow, which falls from 18:00 local time on
FIRST, LAST = "2026-03-28T17", "2026-03-29T04"


@pytest.fixture(scope="module")
def storm(airflow):
    succeed(airflow, "ry03_scenario_dispatcher", scenario="storm")


def test_the_storm_reaches_the_marts(storm, airflow, warehouse):
    # Without the places there would be no weather to ask for.
    succeed(airflow, "ry02_reference_data")
    airflow.backfill("ry09_weather_enrichment", f"{FIRST}:05:00Z", f"{LAST}:05:00Z")
    travel(airflow, warehouse)
    # What was computed before the weather was known, once more
    succeed(airflow, "ry12_yard_dwell_mart", dates=DAYS)
    succeed(airflow, "ry13_delay_attribution_otp", dates=DAYS)


def test_delays_in_the_snow_are_marked_and_no_others(storm, warehouse):
    seen_at: dict[tuple[str, int], set[str]] = {}
    for row in truth("storm", "train_running"):
        hour = row["actual_ts"][:13]
        seen_at.setdefault((row["train_uid"], int(row["location_id"])), set()).add(hour)
    warehouse.execute(
        "SELECT train_uid, location_id, bad_weather FROM mart.delay_cause "
        "WHERE kind = 'PRIMARY' AND service_date = ANY(%s::date[])",
        (DAYS,),
    )
    in_the_snow, elsewhere = [], []
    for train, location, bad_weather in warehouse.fetchall():
        hours = seen_at[train, location]
        if all(FIRST <= hour <= LAST for hour in hours):
            (in_the_snow if location in SNOWED_IN else elsewhere).append(bad_weather)
    assert len(in_the_snow) >= 10
    assert set(in_the_snow) == {True}
    assert set(elsewhere) <= {False}


def test_the_figures_show_the_storm(storm, warehouse):
    warehouse.execute(
        "SELECT sum(bad_weather_minutes), sum(minutes) FROM mart.delay_attribution_daily "
        "WHERE service_date = ANY(%s::date[])",
        (DAYS,),
    )
    snow, everything = warehouse.fetchone()
    assert 0.2 < snow / everything < 0.9


def test_somebody_is_told_about_late_trains(storm):
    [newest, *_] = sorted(mails("trains with a sudden delay"), key=lambda mail: mail["Created"])
    assert datetime.fromisoformat(newest["Created"])
