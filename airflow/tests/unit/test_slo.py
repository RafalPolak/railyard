from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from railyard_airflow import assets
from railyard_airflow.logic import slo

NOW = datetime(2026, 3, 27, 10, 0, tzinfo=UTC)
CONFIG = Path(__file__).parents[2] / "dags/config/slos.yaml"
HOURLY = slo.Freshness(asset="a", max_age=timedelta(hours=1), critical=True)
MORNING = slo.Freshness(asset="a", daily_by=time(6), critical=True)
SHARES = slo.Quarantine(days=7, at_least=20, warn=0.05, critical=0.2)


def test_the_real_configuration():
    slos = slo.load(CONFIG)
    assert {rule.asset for rule in slos.freshness} <= set(assets.ALL)
    assert slos.repeat_page < slos.repeat_digest


@pytest.mark.parametrize("rule", [{}, {"max_age": "PT1H", "daily_by": "06:00"}, {"max_agee": 1}])
def test_a_rule_without_a_clear_meaning_is_refused(rule):
    with pytest.raises(ValidationError):
        slo.Freshness(asset="a", **rule)


def test_no_sql_in_the_configuration():
    with pytest.raises(ValidationError):
        slo.Volume(subject="s", table="mart.t; DROP TABLE x", date="d", columns=["c"])


@pytest.mark.parametrize(
    ("rule", "hours_ago", "status", "observed"),
    [
        (HOURLY, 0.5, "OK", "30 min old"),
        (HOURLY, 1.5, "WARN", "1 h 30 min old"),
        (HOURLY, 72, "CRITICAL", "3 days old"),
        (HOURLY.model_copy(update={"critical": False}), 72, "WARN", "3 days old"),
        (HOURLY, None, "UNKNOWN", "never updated"),
        # Due at 06:00, now it is 10:00
        (MORNING, 5, "OK", "5 h 00 min old"),
        (MORNING, 27, "OK", "27 h 00 min old"),
        (MORNING, 29, "CRITICAL", "29 h 00 min old"),
    ],
)
def test_freshness(rule, hours_ago, status, observed):
    latest = None if hours_ago is None else NOW - timedelta(hours=hours_ago)
    finding = slo.freshness(rule, latest, NOW)
    assert (finding.status, finding.observed) == (status, observed)


def test_before_the_deadline_yesterday_counts():
    early = NOW.replace(hour=5)
    yesterday, before = early - timedelta(hours=20), early - timedelta(hours=48)
    assert slo.freshness(MORNING, yesterday, early).status == "OK"
    assert slo.freshness(MORNING, before, early).status == "CRITICAL"
    assert slo.freshness(MORNING, before, early).expected == "every day by 06:00 UTC"


def weeks(*values, today=date(2026, 3, 28)):
    """One value per week, the last one on the day before `today`. Other weekdays are nonsense."""
    days = {today - timedelta(days=1 + 7 * n): v for n, v in enumerate(reversed(values))}
    return days | {day - timedelta(days=1): 1e6 for day in days} | {today: 3}


@pytest.mark.parametrize(
    ("values", "status"),
    [
        ((100, 104, 96, 100, 103), "OK"),
        ((100, 104, 96, 100, 50), "WARN"),
        ((100, 104, 96, 100, 0), "WARN"),
        ((100, 104, 96, 100, 190), "WARN"),
        # One odd week must not hide the next one, and weeks that are all alike must not be a trap
        ((100, 104, 5000, 100, 98, 50), "WARN"),
        ((100, 100, 100, 100, 101), "OK"),
        ((0, 0, 0, 0, 1), "OK"),
        ((100, 104, 96, 50), "UNKNOWN"),
    ],
)
def test_volume(values, status):
    finding = slo.volume("wagons", weeks(*values), date(2026, 3, 28))
    assert finding.status == status
    assert "Friday, 27 March" in finding.observed


def test_volume_without_a_complete_day():
    assert slo.volume("wagons", {date(2026, 3, 28): 5}, date(2026, 3, 28)).status == "UNKNOWN"


@pytest.mark.parametrize(
    ("refused", "total", "status"), [(1, 100, "OK"), (6, 100, "WARN"), (21, 100, "CRITICAL")]
)
def test_share(refused, total, status):
    assert slo.share(SHARES, "files", refused, total).status == status


def test_a_few_files_say_nothing():
    assert slo.share(SHARES, "files", 19, 19) is None


def finding(status, subject="a"):
    return slo.Finding("freshness", subject, status, "x", "y").as_dict()


@pytest.mark.parametrize(
    ("status", "told", "page", "digest"),
    [
        ("OK", None, 0, 0),
        ("UNKNOWN", None, 0, 0),
        ("CRITICAL", None, 1, 0),
        ("WARN", None, 0, 1),
        ("CRITICAL", ("CRITICAL", 1), 0, 0),
        ("CRITICAL", ("CRITICAL", 12), 1, 0),
        ("CRITICAL", ("WARN", 1), 1, 0),  # It got worse
        ("WARN", ("CRITICAL", 13), 0, 0),  # It got better, but it is not over
        ("WARN", ("WARN", 24), 0, 1),
    ],
)
def test_nobody_hears_the_same_thing_every_hour(status, told, page, digest):
    before = {("freshness", "a"): (told[0], NOW - timedelta(hours=told[1]))} if told else {}
    alerts = slo.alerts([finding(status)], before, slo.load(CONFIG), NOW)
    assert (len(alerts.page), len(alerts.digest)) == (page, digest)


def test_a_question_without_an_answer_is_an_alarm():
    found = slo.unanswered({"runs": None, "freshness": [finding("OK")], "volume": []})
    assert [(f["kind"], f["status"]) for f in found] == [("runs", "CRITICAL"), ("freshness", "OK")]
