from datetime import date

import pytest
from airflow.sdk.exceptions import AirflowFailException

from railyard_airflow import reprocessing

TODAY = date(2026, 4, 1)
VALUES = {
    "domain": "wagon_events",
    "mode": "rebuild_silver",
    "date_from": "2026-03-27",
    "date_to": "2026-03-29",
    "dry_run": False,
    "reason": "the parser was wrong",
    "max_loss_percent": 5,
}
CHANGE = {"table": "t", "day": "2026-03-28", "before": 1, "after": 2, "added": 1, "removed": 0}
GOOD = {"changes": [CHANGE], "problems": []}


def test_a_good_request():
    request = reprocessing.validate(VALUES, TODAY)
    assert request["days"] == ["2026-03-27", "2026-03-28", "2026-03-29"]


@pytest.mark.parametrize(
    ("wrong", "message"),
    [
        ({"reason": "because"}, "ten characters"),
        ({"date_to": "2026-03-26"}, "before the first"),
        ({"date_to": "2026-04-27"}, "at most 31 days.*future"),
        ({"date_to": "2026-02-30"}, "day is out of range"),
        ({"mode": "replay_from_landing", "domain": "train_running"}, "Kafka"),
    ],
)
def test_a_bad_request_is_refused_with_all_its_problems(wrong, message):
    with pytest.raises(AirflowFailException, match=message):
        reprocessing.validate(VALUES | wrong, TODAY)


@pytest.mark.parametrize(
    ("dry_run", "comparison", "expected"),
    [
        (False, GOOD, "COMMITTED"),
        (True, GOOD, "DRY_RUN"),
        (False, {"changes": [], "problems": []}, "NO_CHANGE"),
        (False, GOOD | {"problems": ["lost"]}, "REJECTED"),
        (True, GOOD | {"problems": ["lost"]}, "REJECTED"),
    ],
)
def test_the_verdict(dry_run, comparison, expected):
    request = reprocessing.validate(VALUES | {"dry_run": dry_run}, TODAY)
    assert reprocessing.verdict(request, comparison) == expected


@pytest.mark.parametrize(
    ("mode", "comparison", "closed", "announced", "expected"),
    [
        ("rebuild_silver", GOOD, {"snapshots": {}}, ["d"], "COMMITTED"),
        ("rebuild_silver", GOOD, {"snapshots": {}}, None, "FAILED"),
        ("rebuild_silver", GOOD, None, None, "FAILED"),
        ("rebuild_silver", None, None, None, "FAILED"),
        ("rebuild_silver", {"changes": [], "problems": []}, {"status": "OK"}, None, "NO_CHANGE"),
        ("rebuild_gold", None, None, ["d"], "COMMITTED"),
        ("rebuild_gold", None, None, None, "FAILED"),
        ("undo", None, {"status": "OK"}, ["d"], "UNDONE"),
        ("undo", None, None, None, "FAILED"),
    ],
)
def test_how_it_ended(mode, comparison, closed, announced, expected):
    request = reprocessing.validate(VALUES, TODAY) | {"mode": mode}
    assert reprocessing.outcome(request, comparison, closed, announced) == expected


def test_the_mail_says_what_would_change():
    request = reprocessing.validate(VALUES | {"reason": "<b>bold</b> reason"}, TODAY)
    subject, body = reprocessing.mail(request, GOOD, "DRY_RUN", "run-1")
    assert subject == "[railyard] Reprocessing wagon_events: dry run"
    assert "<td>2026-03-28</td><td>1</td><td>2</td>" in body
    assert "&lt;b&gt;bold" in body
    rejected = reprocessing.mail(request, {"changes": [], "problems": ["a < b"]}, "REJECTED", "r")
    assert "a &lt; b" in rejected[1]
    assert "<table>" not in rejected[1]
