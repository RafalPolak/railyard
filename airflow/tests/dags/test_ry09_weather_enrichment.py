"""ry09: the whole DAG with a real Postgres, a fake object store and a fake weather service."""

import json
from datetime import timedelta
from types import SimpleNamespace
from unittest import mock

import pendulum
import pytest

from railyard_airflow import weather

DAG_ID = "ry09_weather_enrichment"
LOCATIONS = 10


class WeatherService:
    """Answers with what it was asked. Some latitudes are always down."""

    def __init__(self):
        self.asked = []
        self.down = set()

    def run(self, path, data, extra_options):
        self.asked.append(data)
        if data["latitude"] in self.down:
            raise ConnectionError("503")
        return SimpleNamespace(json=lambda: {"hourly": {"time": [data["start_hour"]]}})


@pytest.fixture
def service():
    fake = WeatherService()
    with mock.patch("airflow.providers.http.hooks.http.HttpHook", return_value=fake):
        yield fake


@pytest.fixture
def places(warehouse):
    insert = "INSERT INTO ref.locations VALUES (%s, %s, 'XA', 'YARD', 'UTC', %s, 20, 5, %s, now())"
    for number in range(LOCATIONS):
        warehouse(insert, (number, f"Yard {number}", 50 + number, True))
    warehouse(insert, (99, "Closed", 1, False))


@pytest.fixture
def run_hour(run_dag, dagbag, monkeypatch):
    # The pauses between attempts are the point of retries, but not of these tests.
    fetch = dagbag.dags[DAG_ID].get_task("fetch_weather")
    monkeypatch.setitem(fetch.partial_kwargs, "retry_delay", timedelta(0))
    monkeypatch.setitem(fetch.partial_kwargs, "retry_exponential_backoff", 0)
    # The run at 02:05 covers the interval that began at 01:05
    return lambda: run_dag(DAG_ID, logical_date=pendulum.datetime(2026, 3, 29, 2, 5, tz="UTC"))


def test_one_hour_of_weather_for_every_location(run_hour, places, service, s3, containers):
    state, tasks = run_hour()
    assert (state, set(tasks.values())) == ("success", {"success"})
    assert len(service.asked) == LOCATIONS
    assert {(q["start_hour"], q["end_hour"], q["timezone"]) for q in service.asked} == {
        ("2026-03-29T01:00", "2026-03-29T01:00", "UTC")
    }
    assert "weather/dt=2026-03-29/hour=01/3.json" in s3.objects
    [(job, params)] = containers.runs
    assert job == "weather-silver"
    work = json.loads(s3.objects[params["work"].removeprefix("s3://railyard-landing/")])
    assert [file["location_id"] for file in work["files"]] == list(range(LOCATIONS))


def test_one_missing_answer_is_tolerated(run_hour, places, service, s3, containers):
    service.down = {50.0}
    state, tasks = run_hour()
    assert (state, tasks["fetch_weather"], tasks["load_silver"]) == (
        "success",
        "failed/success",
        "success",
    )
    assert len(service.asked) == LOCATIONS - 1 + 6  # one try and five more for the one that is down


def test_two_missing_answers_of_ten_are_too_many(run_hour, places, service, containers):
    service.down = {50.0, 51.0}
    state, tasks = run_hour()
    assert (state, tasks["check_partial_success"]) == ("failed", "failed")
    assert containers.runs == []


def test_without_reference_data_the_dag_rests(run_hour, service, containers):
    state, tasks = run_hour()
    assert (state, tasks["check_partial_success"], tasks["load_silver"]) == (
        "success",
        "skipped",
        "skipped",
    )
    assert service.asked == containers.runs == []


def test_a_warehouse_that_is_down_is_a_failure(run_hour, service, containers, monkeypatch):
    monkeypatch.setenv("AIRFLOW_CONN_WAREHOUSE", "postgresql://x:x@127.0.0.1:1/none")
    state, tasks = run_hour()
    assert (state, tasks["locations_to_fetch"], tasks["check_partial_success"]) == (
        "failed",
        "failed",
        "failed",
    )


def test_a_run_stands_for_the_hour_in_which_its_interval_began(dagbag):
    began = pendulum.datetime(2026, 3, 29, 1, 5, tz="UTC")
    assert weather.hour_of(began) == pendulum.datetime(2026, 3, 29, 1, 0, tz="UTC")
    dag = dagbag.dags[DAG_ID]
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"
    assert dag.catchup is False
