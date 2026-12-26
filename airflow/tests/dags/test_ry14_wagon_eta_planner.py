"""ry14: forecasts, and a mail only about news."""

import pendulum

from railyard_airflow import forecasts

FORECAST = "ry14_wagon_eta_planner"
NOON = pendulum.datetime(2026, 3, 28, 12, 0, tz="UTC")
RISK = {
    "wagon_no": "310453753397",
    "consignment_no": "CN1",
    "risk_reason": "NO_ROOM",
    "eta_ts": "2026-03-29T10:00:00Z",
}


def test_a_forecast_is_audited_published_and_mailed_if_it_is_bad(run_dag, containers, mails):
    containers.reports["wagon-eta-gold"] = {"new_at_risk": [RISK]}
    state, tasks = run_dag(FORECAST, logical_date=NOON, run_conf={"at": None})
    assert (state, set(tasks.values())) == ("success", {"success"})
    assert [name for name, _ in containers.runs] == [
        "wagon-eta-gold",
        "dq-audit",
        "publish",
        "mart-export",
    ]
    assert containers.runs[0][1] == {"at": ""}
    assert mails.call_args.kwargs["subject"] == "[railyard] 1 more wagons at risk"

    containers.reports["wagon-eta-gold"] = {"new_at_risk": []}
    moment = "2026-03-28T10:00:00Z"
    state, tasks = run_dag(FORECAST, logical_date=NOON.add(minutes=1), run_conf={"at": moment})
    assert (state, tasks["export_mart"], tasks["mail_digest"]) == ("success", "success", "skipped")
    assert containers.runs[4][1] == {"at": moment}
    assert mails.call_count == 1


def test_no_wagon_on_the_way(run_dag, containers):
    containers.idle = {"wagon-eta-gold"}
    state, tasks = run_dag(FORECAST, logical_date=NOON.add(minutes=2), run_conf={"at": None})
    assert (state, set(tasks.values())) == ("success", {"skipped"})


def test_the_digest():
    _, body = forecasts.digest([RISK, RISK | {"risk_reason": "NO_ROUTE", "consignment_no": "<i>"}])
    assert "finds no room on its train" in body
    assert "<td>unknown</td>" in body
    assert "&lt;i&gt;" in body
