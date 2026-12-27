"""Many times the usual number of wagons (VOLUME, usually ten). Fast enough, and does it fit?

`just volume 1` gives the figures to compare with. docs/performance.md has both.
"""

import os
import time

import pytest

from conftest import read_s3
from containers import Scales, Yard
from journey import DAYS, FOLLOWERS, succeed, travel

VOLUME = int(os.environ["VOLUME"])
#: From the first file on the server to the last figure, for three days of data at once
ALL_IN = 45 * 60
ONE_JOB = 5 * 60
SERVICES_MIB = 8 * 1024


@pytest.fixture(scope="module")
def scales():
    scales = Scales(Yard())
    scales.start()
    yield scales
    scales.done.set()
    scales.join()


@pytest.fixture(scope="module")
def published_at(airflow, scales) -> float:
    order = {"volume": VOLUME, "fault_profile": "mild"}
    succeed(airflow, "ry03_scenario_dispatcher", timeout=1200, **order)
    return time.monotonic()


def test_everything_arrives_in_time(published_at, airflow, warehouse):
    travel(airflow, warehouse)
    for dag_id in ("ry12_yard_dwell_mart", "ry13_delay_attribution_otp"):
        succeed(airflow, dag_id, dates=DAYS)
    succeed(airflow, "ry14_wagon_eta_planner", at="2026-03-28T10:00:00Z")
    took = time.monotonic() - published_at
    print(f"\nVOLUME {VOLUME}: from the servers to the marts in {took / 60:.1f} min")
    assert took < ALL_IN


def test_there_really_was_that_much(published_at, warehouse):
    path = "dst_weekend/wagon_events.csv"
    events = read_s3("railyard-truth", [path])[path].count(b"\n") - 1
    assert events > 20_000 * VOLUME
    warehouse.execute(
        "SELECT sum(rows_out) FROM ops.job_runs WHERE job = 'wagon-events-silver' AND exit_code = 0"
    )
    assert warehouse.fetchone()[0] > 0.98 * events


def test_no_job_is_slow_or_had_to_be_repeated(published_at, scales, warehouse):
    warehouse.execute(
        "SELECT job, count(*), max(rows_in), max(duration_ms) / 1000.0, "
        "bool_and(exit_code IN (0, 10)) FROM ops.job_runs GROUP BY job ORDER BY 4 DESC NULLS LAST"
    )
    rows = warehouse.fetchall()
    print(f"\n{'job':24}{'runs':>5}{'most rows':>11}{'longest':>9}{'memory':>15}")
    for job, runs, most, longest, _ in rows:
        used, limit = scales.jobs.get(job, (0, 0))
        memory = f"{used:.0f} of {limit:.0f} MiB" if limit else "too short"
        print(f"{job:24}{runs:5}{most or 0:11,}{longest or 0:8.1f}s{memory:>19}")
    assert [job for job, _, _, _, good in rows if not good] == []
    assert [job for job, _, _, longest, _ in rows if longest and longest > ONE_JOB] == []


def test_the_memory_is_enough(published_at, scales):
    print(f"\nall services together: {scales.services / 1024:.1f} GiB at most")
    tight = {job: use for job, use in scales.jobs.items() if use[1] and use[0] > 0.9 * use[1]}
    assert tight == {}
    assert scales.services < SERVICES_MIB


def test_nothing_failed(published_at, airflow):
    failed = airflow.call("GET", "dags/~/dagRuns", params={"state": "failed", "limit": 100})
    assert [run["dag_run_id"] for run in failed["dag_runs"] if run["dag_id"] in FOLLOWERS] == []
