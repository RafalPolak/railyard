"""ry16: every way through the DAG, with a real log table and played containers."""

import pendulum
import pytest

from conftest import DATES

CONTROLLER = "ry16_reprocessing_controller"
START = pendulum.datetime(2026, 4, 1, 12, 0, tz="UTC")
SNAPSHOTS = {"silver.wagon_event": {"before": "1", "after": "2"}}
CHANGE = {"table": "t", "day": DATES[1], "before": 1, "after": 2, "added": 1, "removed": 0}


@pytest.fixture
def reprocess(run_dag, containers):
    containers.reports = {
        "reprocess-prepare": {"snapshots": SNAPSHOTS},
        "reprocess-compare": {"changes": [CHANGE], "problems": [], "affected_dates": [DATES[1]]},
        "reprocess-finish": {"snapshots": SNAPSHOTS},
    }
    minutes = iter(range(60))

    def run(**conf):
        everything = {
            "domain": "wagon_events",
            "mode": "rebuild_silver",
            "date_from": DATES[0],
            "date_to": DATES[1],
            "dry_run": False,
            "reason": "the parser was wrong",
            "max_loss_percent": 5,
            "undo_run": "",
        }
        containers.runs.clear()
        return run_dag(
            CONTROLLER, logical_date=START.add(minutes=next(minutes)), run_conf=everything | conf
        )

    return run


@pytest.fixture
def records(warehouse):
    sql = "SELECT run_id, status, changes, snapshots FROM ops.reprocessing_log ORDER BY started_at"
    return lambda: warehouse(sql)


def names(containers):
    return [name for name, _ in containers.runs]


def test_a_repaired_past_is_published_and_announced(reprocess, containers, records, mails):
    state, tasks = reprocess()
    assert (state, tasks["announce"], tasks["discard"], tasks["undo"], tasks["replay_files"]) == (
        "success",
        "success",
        "skipped",
        "skipped",
        "skipped",
    )
    assert names(containers) == [
        "reprocess-prepare",
        "reprocess-day",
        "reprocess-day",
        "reprocess-compare",
        "reprocess-finish",
    ]
    days = [params["date"] for name, params in containers.runs if name == "reprocess-day"]
    assert sorted(days) == DATES
    assert containers.runs[-1][1] == {
        "domain": "wagon_events",
        "publish": True,
        "snapshots": SNAPSHOTS,
    }
    [(_, status, changes, snapshots)] = records()
    assert (status, changes, snapshots) == ("COMMITTED", [CHANGE], SNAPSHOTS)
    assert "committed" in mails.call_args.kwargs["subject"]


def test_a_dry_run_changes_nothing(reprocess, containers, records):
    state, tasks = reprocess(dry_run=True, mode="replay_from_landing")
    assert (state, tasks["publish"], tasks["announce"]) == ("success", "skipped", "skipped")
    assert "reprocess-replay" in names(containers)
    assert containers.runs[-1][1]["publish"] is False
    [(_, status, changes, snapshots)] = records()
    assert (status, changes, snapshots) == ("DRY_RUN", [CHANGE], None)


def test_an_implausible_result_is_dropped(reprocess, containers, records, mails):
    containers.reports["reprocess-compare"]["problems"] = ["0 rows instead of 9"]
    state, tasks = reprocess()
    assert (state, tasks["publish"], tasks["discard"]) == ("success", "skipped", "success")
    assert records()[0][1] == "REJECTED"
    assert "0 rows instead of 9" in mails.call_args.kwargs["html_content"]


def test_only_the_results(reprocess, containers, records):
    state, tasks = reprocess(mode="rebuild_gold")
    assert (state, tasks["announce"], tasks["open_branches"]) == ("success", "success", "skipped")
    assert tasks["compare"] == "skipped"
    assert names(containers) == []
    assert records()[0][1] == "COMMITTED"


def test_and_back_again(reprocess, containers, records):
    reprocess()
    first = records()[0][0]
    state, tasks = reprocess(mode="undo", undo_run=first)
    assert (state, tasks["undo"], tasks["announce"], tasks["compare"]) == (
        "success",
        "success",
        "success",
        "skipped",
    )
    assert containers.runs == [
        ("reprocess-undo", {"domain": "wagon_events", "snapshots": SNAPSHOTS})
    ]
    assert [status for _, status, _, _ in records()] == ["UNDONE", "UNDONE"]
    # Neither the undone run nor the undo itself can be undone
    for run in (first, records()[1][0], "never"):
        state, tasks = reprocess(mode="undo", undo_run=run)
        assert (state, tasks["validate_request"]) == ("failed", "failed")


def test_a_failure_is_on_the_record_and_not_announced(reprocess, containers, records, mails):
    containers.failing = "reprocess-finish"
    state, tasks = reprocess()
    assert (state, tasks["publish"], tasks["announce"]) == ("failed", "failed", "upstream_failed")
    assert records()[0][1] == "FAILED"
    assert "failed" in mails.call_args.kwargs["subject"]


def test_a_refused_request_leaves_no_record(reprocess, containers, records):
    state, tasks = reprocess(reason="because")
    assert (state, tasks["validate_request"]) == ("failed", "failed")
    assert (records(), containers.runs) == ([], [])
