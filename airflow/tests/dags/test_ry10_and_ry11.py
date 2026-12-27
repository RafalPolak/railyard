"""ry10 and ry11: whole DAGs with played containers and a real Postgres."""

from datetime import UTC, datetime
from types import SimpleNamespace

import pendulum
import pytest

from railyard_airflow import assets, fleet, running

FLEET = "ry10_wagon_fleet_scd2"
RUNNING = "ry11_train_running_stream"
FIRST = {"wagon": "2026-03-27T10:00:00Z"}
SECOND = {"wagon": "2026-03-28T10:00:00Z"}
OFFSETS = {"topic_id": "abc", "next_offsets": {"0": 7}}
ANOMALY = {"train_uid": "60100/2026-03-27", "location_id": 1, "minutes": 34}


def jobs(containers):
    """Without the consignments, which go their own way at the same time."""
    names = [name for name, _ in containers.runs if name != "consignments-silver"]
    containers.runs.clear()
    return names


def fleet_runs(containers):
    return [run for run in containers.runs if run[0] != "consignments-silver"]


@pytest.fixture
def run_fleet(run_dag, containers):
    """On a day of its own choice: on Sundays at three the DAG does more than usual."""
    monday = pendulum.datetime(2026, 3, 30, 12, 0, tz="UTC")

    # Consignments have nothing to do with most of these tests.
    containers.idle.add("consignments-silver")

    def run(**conf):
        # Said explicitly, because dag.test() keeps the parameters of the run before.
        conf = {"reconcile": False} | conf
        return run_dag(FLEET, logical_date=monday.add(minutes=next(minutes)), run_conf=conf)

    minutes = iter(range(60))
    return run


@pytest.fixture
def watermarks(warehouse):
    return lambda: dict(warehouse("SELECT pipeline, value FROM ops.watermarks"))


# --- ry10 ------------------------------------------------------------------------------------


def test_the_watermark_moves_only_after_everything_has_worked(run_fleet, containers, watermarks):
    containers.reports["fleet-extract"] = {"watermark": FIRST}
    state, tasks = run_fleet()
    assert (state, tasks["commit_watermark"], tasks["reconcile_deletes"]) == (
        "success",
        "success",
        "skipped",
    )
    assert [params.get("watermark") for name, params in fleet_runs(containers)] == [{}, {}, None]
    assert jobs(containers) == ["fleet-extract", "fleet-scd2", "dq-audit"]
    assert watermarks() == {"ry10_wagon_fleet": FIRST}

    containers.reports["fleet-extract"] = {"watermark": SECOND}
    containers.failing = "dq-audit"
    state, tasks = run_fleet()
    assert (state, tasks["commit_watermark"]) == ("failed", "upstream_failed")
    assert fleet_runs(containers)[0][1] == {"watermark": FIRST}
    assert fleet_runs(containers)[1][1] == {"watermark": FIRST}
    assert watermarks() == {"ry10_wagon_fleet": FIRST}

    containers.failing = None
    assert run_fleet()[0] == "success"
    assert watermarks() == {"ry10_wagon_fleet": SECOND}


def test_deletions_are_looked_for_even_when_nothing_has_changed(run_fleet, containers, watermarks):
    containers.idle.add("fleet-extract")
    state, tasks = run_fleet(reconcile=True)
    assert (state, tasks["scd2_merge"], tasks["commit_watermark"]) == (
        "success",
        "skipped",
        "skipped",
    )
    assert tasks["reconcile_deletes"] == "success"
    assert jobs(containers) == ["fleet-extract", "fleet-reconcile"]
    assert watermarks() == {}
    state, tasks = run_fleet()
    assert (state, tasks["reconcile_deletes"]) == ("success", "skipped")


@pytest.mark.parametrize(
    ("moment", "asked_for", "due"),
    [
        (datetime(2026, 3, 29, 3, 0, tzinfo=UTC), False, True),  # a Sunday
        (datetime(2026, 3, 29, 4, 0, tzinfo=UTC), False, False),
        (datetime(2026, 3, 30, 3, 0, tzinfo=UTC), False, False),
        (datetime(2026, 3, 30, 12, 0, tzinfo=UTC), True, True),
    ],
)
def test_reconciliation_is_weekly_or_on_demand(moment, asked_for, due):
    assert fleet.reconciliation_is_due(moment, asked_for) is due


def test_consignments_have_their_own_watermark(run_fleet, containers, watermarks):
    containers.reports["consignments-silver"] = {"watermark": "2026-03-27T10:00:00Z"}
    containers.idle = {"fleet-extract"}
    state, tasks = run_fleet()
    assert (state, tasks["commit_consignment_watermark"]) == ("success", "success")
    assert watermarks() == {"ry10_consignments": {"updated_at": "2026-03-27T10:00:00Z"}}
    containers.idle.add("consignments-silver")
    assert run_fleet()[1]["commit_consignment_watermark"] == "skipped"
    asked = [params for name, params in containers.runs if name == "consignments-silver"]
    assert asked == [{"watermark": ""}, {"watermark": "2026-03-27T10:00:00Z"}]


# --- ry11 ------------------------------------------------------------------------------------


def test_messages_become_passings_and_the_offsets_are_kept(run_dag, containers, watermarks, mails):
    containers.reports = {
        "train-running-stream": {"watermark": OFFSETS},
        "train-running-silver": {"anomalies": [ANOMALY], "replanned": []},
    }
    state, tasks = run_dag(RUNNING)
    assert (state, tasks.pop("announce_late_timetable")) == ("success", "skipped")
    assert set(tasks.values()) == {"success"}
    stream, silver, audit = (params for _, params in containers.runs)
    assert stream == {
        "topic": "train-running.v1",
        "dead_letters": "train-running.dlq",
        "watermark": {},
    }
    assert silver == {"affected_dates": ["2026-03-27", "2026-03-28"]}
    assert audit["affected_dates"] == ["2026-03-27", "2026-03-28"]
    assert watermarks() == {"ry11_train_running": OFFSETS}
    assert mails.call_args.kwargs["subject"] == "[railyard] 1 trains with a sudden delay"

    containers.reports["train-running-silver"] = {"anomalies": []}
    _, tasks = run_dag(RUNNING)
    assert tasks["notify"] == "skipped"
    assert mails.call_count == 1


def test_a_timetable_that_comes_late_changes_the_past(run_dag, containers, watermarks, dagbag):
    """Nothing else would start ry13 before the next delay reports, a day later."""
    containers.reports = {
        "train-running-stream": {"watermark": OFFSETS, "affected_dates": []},
        "train-running-silver": {"anomalies": [], "replanned": ["2026-03-27"]},
    }
    state, tasks = run_dag(RUNNING)
    assert (state, tasks["announce_late_timetable"]) == ("success", "success")
    announce = dagbag.dags[RUNNING].get_task("announce_late_timetable")
    assert announce.outlets == [assets.REPROCESSED]
    event = SimpleNamespace(extra=None)
    announce.python_callable(["2026-03-27"], outlet_events={assets.REPROCESSED: event})
    assert event.extra == {"domain": "train_running", "affected_dates": ["2026-03-27"]}


def test_without_new_messages_nothing_else_runs(run_dag, containers, watermarks):
    containers.idle = {"train-running-stream"}
    state, tasks = run_dag(RUNNING)
    assert (state, tasks["silver_running"], tasks["commit_watermark"]) == (
        "success",
        "skipped",
        "skipped",
    )
    assert jobs(containers) == ["train-running-stream"]
    assert watermarks() == {}


def test_without_kafka_the_dag_rests(run_dag, containers, monkeypatch):
    monkeypatch.setenv("RAILYARD_STREAMING_ENABLED", "false")
    state, tasks = run_dag(RUNNING)
    assert (state, set(tasks.values())) == ("success", {"skipped"})
    assert containers.runs == []


def test_the_mail_about_sudden_delays():
    subject, body = running.alert([ANOMALY, ANOMALY | {"train_uid": "<b>"}])
    assert subject == "[railyard] 2 trains with a sudden delay"
    assert "<td>60100/2026-03-27</td><td>1</td><td>34</td>" in body
    assert "&lt;b&gt;" in body
