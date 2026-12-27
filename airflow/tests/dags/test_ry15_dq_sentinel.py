"""ry15: the whole DAG with a real Postgres and a played Airflow API."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

import pendulum
import pytest

from railyard_airflow import sentinel
from railyard_airflow.logic import slo

SENTINEL = "ry15_dq_sentinel"
START = pendulum.datetime(2026, 3, 30, 12, 0, tz="UTC")


@pytest.fixture
def api(monkeypatch):
    """Airflow's API: `runs` is what it answers."""
    monkeypatch.setenv("AIRFLOW_CONN_AIRFLOW_API", "http://sentinel:secret@apiserver:8080")
    with mock.patch("requests.post") as post, mock.patch("requests.get") as get:
        post.return_value.json.return_value = {"access_token": "token"}
        get.return_value.json.return_value = {"dag_runs": []}
        get.post = post
        yield get


@pytest.fixture
def watch(run_dag, api):
    minutes = iter(range(60))
    return lambda: run_dag(SENTINEL, logical_date=START.add(minutes=next(minutes)))


@pytest.fixture
def scores(warehouse):
    def latest():
        rows = warehouse(
            "SELECT kind, subject, status, observed FROM mart.dq_scorecard "
            "WHERE checked_at = (SELECT max(checked_at) FROM mart.dq_scorecard)"
        )
        return {(kind, subject): (status, observed) for kind, subject, status, observed in rows}

    return latest


def book(warehouse, check, passed, severity="BLOCKING", minutes_ago=0, dag="ry07"):
    run = f"{dag}/{check}/{passed}/{minutes_ago}"
    warehouse(
        "INSERT INTO ops.job_runs "
        "(job_run_id, job, exit_code, rows_in, rows_rejected, finished_at) "
        "VALUES (%s, 'bronze-load', 0, 100, 30, now())",
        (run,),
    )
    warehouse(
        "INSERT INTO ops.dq_results VALUES (%s, 'silver.t', %s, %s, %s, 'seen', 'wanted', "
        "now() - %s * interval '1 minute')",
        (run, check, severity, passed, minutes_ago),
    )


def test_a_quiet_hour(watch, scores, mails, api):
    state, tasks = watch()
    assert (state, tasks["page"], tasks["digest"]) == ("success", "skipped", "skipped")
    assert scores()["runs", "all runs"] == ("OK", "nothing is stuck")
    assert scores()["volume", "planned trains"][0] == "UNKNOWN"
    assert api.call_args.kwargs["headers"] == {"Authorization": "Bearer token"}
    assert api.post.call_args.kwargs["json"] == {"username": "sentinel", "password": "secret"}
    mails.assert_not_called()


def test_an_alarm_rings_once_until_it_is_over(watch, scores, mails, warehouse):
    book(warehouse, "unique", passed=False)
    book(warehouse, "in_range", passed=False, severity="WARN")
    state, tasks = watch()
    assert (state, tasks["page"], tasks["digest"]) == ("success", "success", "skipped")
    assert scores()["quality", "silver.t"] == ("CRITICAL", "in_range: seen; unique: seen")
    assert scores()["quarantine", "records in ry07"] == ("CRITICAL", "30.0% (60 of 200)")
    assert mails.call_count == 1
    assert "ALARM: records in ry07 and 1 more" in mails.call_args.kwargs["subject"]

    assert watch()[1]["page"] == "skipped"
    assert mails.call_count == 1

    # Repaired, and then broken again: that is news
    warehouse("UPDATE ops.dq_results SET passed = true")
    watch()
    assert dict(warehouse("SELECT kind, status FROM ops.alert_state")) == {"quarantine": "CRITICAL"}
    warehouse("UPDATE ops.dq_results SET passed = false")
    assert watch()[1]["page"] == "success"
    assert mails.call_count == 2


def test_a_later_success_replaces_an_old_failure(watch, scores, warehouse):
    book(warehouse, "unique", passed=False, minutes_ago=60)
    book(warehouse, "unique", passed=True)
    watch()
    assert scores()["quality", "silver.t"] == ("OK", "all 1 checks passed")


def test_warnings_go_into_the_digest(watch, mails, api, scores):
    long_ago = (datetime.now(UTC) - timedelta(hours=5)).isoformat()
    api.return_value.json.return_value = {
        "dag_runs": [
            {"dag_id": "ry99", "dag_run_id": "r1", "start_date": long_ago, "run_after": long_ago}
        ]
    }
    _, tasks = watch()
    assert (tasks["page"], tasks["digest"]) == ("skipped", "success")
    assert scores()["runs", "ry99"] == ("WARN", "1 open, e.g. r1")
    assert mails.call_args.kwargs["subject"] == "[railyard] Data quality: ry99"


def test_one_blind_eye_does_not_close_the_others(watch, scores, mails, api, warehouse):
    warehouse("INSERT INTO ops.alert_state VALUES ('runs', 'ry99', 'WARN', now(), 'r')")
    api.side_effect = OSError("no route to host")
    state, tasks = watch()
    assert (state, tasks["check_runs"], tasks["page"]) == ("success", "failed", "success")
    assert scores()["runs", "the runs check"] == ("CRITICAL", "could not be done")
    assert ("volume", "planned trains") in scores()
    # Nobody knows whether that run is still stuck
    assert ("ry99",) in warehouse("SELECT subject FROM ops.alert_state")


def test_new_data_is_fresh(watch, run_dag, scores):
    assert (
        run_dag("ry12_yard_dwell_mart", logical_date=START, run_conf={"dates": ["2026-03-29"]})[0]
        == "success"
    )
    watch()
    assert scores()["freshness", "gold.yard_dwell"][0] == "OK"


def test_a_silent_partner_is_missed_although_the_other_one_reports(watch, scores, mails, warehouse):
    for source, hours in (("ftp_partner_a", 7), ("ftp_partner_b", 1)):
        sha256 = f"{hours:064}"
        warehouse(
            "INSERT INTO ops.file_registry (sha256, source, remote_path, size_bytes, landing_uri, "
            "status, received_at, dag_id, run_id) "
            "VALUES (%s, %s, 'f', 1, 'u', 'PARSED', now(), 'd', 'r')",
            (sha256, source),
        )
        warehouse(
            "INSERT INTO ops.file_receipt VALUES "
            "(%s, 'f', 1, now(), %s, false, now() - %s * interval '1 hour', 'r')",
            (source, sha256, hours),
        )
    assert watch()[1]["page"] == "success"
    assert scores()["freshness", "files from ftp_partner_a"] == ("CRITICAL", "7 h 00 min old")
    assert scores()["freshness", "files from ftp_partner_b"][0] == "OK"
    assert scores()["freshness", "files from sftp_infra_manager"] == ("UNKNOWN", "never updated")
    assert "ALARM: files from ftp_partner_a" in mails.call_args.kwargs["subject"]


def test_volumes_come_from_the_marts(warehouse, api):
    today = datetime.now(UTC).date()
    for week in range(6):
        warehouse(
            "INSERT INTO mart.train_otp_daily (service_date, origin_id, terminus_id, planned, ran, "
            "cancelled, on_time_5, on_time_15) VALUES (%s, 1, 2, %s, 0, 0, 0, 0)",
            (today - timedelta(days=1 + 7 * week), 10 if week == 0 else 60),
        )
    slos = slo.load(Path(__file__).parents[2] / "dags/config/slos.yaml")
    (trains,) = (f for f in sentinel.volumes(slos) if f["subject"] == "planned trains")
    assert (trains["status"], trains["expected"]) == ("WARN", "50 to 70")


def test_a_run_that_waited_long_but_has_just_begun_is_not_stuck():
    now = datetime(2026, 3, 30, 12, 0, tzinfo=UTC)
    slos = slo.load(Path(__file__).parents[2] / "dags/config/slos.yaml")
    run = {
        "dag_id": "d",
        "dag_run_id": "r",
        "run_after": "2026-03-30T06:00:00Z",
        "start_date": "2026-03-30T11:59:00Z",
    }
    assert sentinel.judge_runs([run], slos, now)[0].status == "OK"
    assert sentinel.judge_runs([run | {"start_date": None}], slos, now)[0].status == "WARN"


def test_the_mail_is_safe_to_read():
    finding = slo.Finding("quality", "<b>", "WARN", "x", "y").as_dict()
    assert "<td>&lt;b&gt;</td>" in sentinel.table([finding])
    assert sentinel.summary([finding]) == "<b>"
