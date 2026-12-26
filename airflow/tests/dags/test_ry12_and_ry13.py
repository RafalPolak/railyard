"""ry12 and ry13: write, audit, publish, with played containers."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pendulum
import pytest

from conftest import DATES
from railyard_airflow import gold

DWELL = "ry12_yard_dwell_mart"
DELAYS = "ry13_delay_attribution_otp"
NOW = datetime(2026, 3, 30, 2, 0, tzinfo=UTC)
NIGHT = pendulum.datetime(2026, 3, 30, 2, 0, tz="UTC")


def event(*dates):
    return SimpleNamespace(extra={"affected_dates": list(dates)} if dates else None)


@pytest.mark.parametrize(
    ("events", "asked_for", "expected"),
    [
        (
            {"a": [event("2026-03-28"), event()], "b": [event("2026-03-27", "2026-03-28")]},
            [],
            DATES,
        ),
        (
            {"a": [event("2026-03-28")]},
            ["2026-01-02", "2026-01-01", "2026-01-02"],
            ["2026-01-01", "2026-01-02"],
        ),
        ({}, [], ["2026-03-29"]),
        ({"a": [event()]}, [], ["2026-03-29"]),
    ],
)
def test_which_days_a_run_is_about(events, asked_for, expected):
    assert gold.affected_dates(events, asked_for, NOW, ["wagon_events"]) == expected


def test_the_past_of_other_domains_does_not_matter():
    def changed(domain):
        event = SimpleNamespace(extra={"domain": domain, "affected_dates": ["2026-03-27"]})
        return gold.affected_dates({"a": [event]}, [], NOW, ["wagon_events"])

    assert changed("wagon_events") == ["2026-03-27"]
    assert changed("timetables") == []


def test_a_draft_is_audited_before_it_is_published(run_dag, containers):
    state, tasks = run_dag(DWELL, logical_date=NIGHT, run_conf={"dates": []})
    assert (state, set(tasks.values())) == ("success", {"success"})
    assert [name for name, _ in containers.runs] == [
        "yard-dwell-gold",
        "dq-audit",
        "publish",
        "mart-export",
    ]
    yesterday = (datetime.now(UTC) - timedelta(days=1)).date().isoformat()
    assert containers.runs[0][1] == {"affected_dates": [yesterday]}
    # What the job has computed, not what it was asked for: the stock of later days changes too
    assert all(params["affected_dates"] == DATES for _, params in containers.runs[1:])


def test_a_failed_audit_keeps_the_draft_away_from_everybody(run_dag, containers, mails):
    containers.failing = "dq-audit"
    state, tasks = run_dag(DWELL, logical_date=NIGHT.add(minutes=1), run_conf={"dates": DATES})
    assert (state, tasks["publish"], tasks["export_mart"]) == (
        "failed",
        "upstream_failed",
        "upstream_failed",
    )
    assert containers.runs[0][1] == {"affected_dates": DATES}


def test_a_day_without_events_is_not_a_failure(run_dag, containers):
    containers.idle = {"yard-dwell-gold"}
    state, tasks = run_dag(DWELL, logical_date=NIGHT.add(minutes=2), run_conf={"dates": []})
    assert (state, tasks["export_mart"]) == ("success", "skipped")


def test_punctuality_and_causes_are_published_together(run_dag, containers):
    state, tasks = run_dag(DELAYS, logical_date=NIGHT, run_conf={"dates": DATES})
    assert (state, set(tasks.values())) == ("success", {"success"})
    runs = dict(containers.runs)
    assert len(runs["publish"]["tables"]) == 4
    assert "gold.train_punctuality" not in runs["mart-export"]["tables"]
    audited = [
        t for name, params in containers.runs if name == "dq-audit" for t in params["datasets"]
    ]
    assert sorted(audited) == sorted(runs["publish"]["tables"])


@pytest.mark.parametrize("broken", ["gold.train_otp_daily", "gold.delay_cause"])
def test_one_failed_audit_stops_both(run_dag, containers, monkeypatch, broken):
    play = containers.execute

    def execute(operator, context):
        containers.failing = "dq-audit" if broken in operator.command[-1] else None
        return play(operator, context)

    monkeypatch.setattr(containers, "execute", execute)
    monkeypatch.setattr(
        "airflow.providers.docker.operators.docker.DockerOperator.execute",
        lambda operator, context: execute(operator, context),
    )
    minute = 1 if "otp" in broken else 2
    state, tasks = run_dag(
        DELAYS, logical_date=NIGHT.add(minutes=minute), run_conf={"dates": DATES}
    )
    assert (state, tasks["publish_all"]) == ("failed", "upstream_failed")
    assert "publish" not in dict(containers.runs)


def test_somebody_hears_of_a_run_that_does_not_end(dagbag):
    (deadline,) = dagbag.dags[DELAYS].deadline
    assert deadline.interval.total_seconds() == 90 * 60
    assert "is late" in str(deadline.callback.kwargs["subject"])
