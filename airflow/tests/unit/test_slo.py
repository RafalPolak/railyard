from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from railyard_airflow import assets
from railyard_airflow.logic import slo, sources

NOW = datetime(2026, 3, 27, 10, 0, tzinfo=UTC)
CONFIG = Path(__file__).parents[2] / "dags/config/slos.yaml"
HOURLY = slo.Freshness(asset="a", max_age=timedelta(hours=1), critical=True)
MORNING = slo.Freshness(asset="a", daily_by=time(6), critical=True)
SHARES = slo.Quarantine(days=7, at_least=20, warn=0.05, critical=0.2)


def test_the_real_configuration():
    slos = slo.load(CONFIG)
    assert {rule.asset for rule in slos.freshness if rule.asset} <= set(assets.ALL)
    # Nobody may go silent without being missed
    configured = {source.name for source in sources.load(CONFIG.with_name("sources.yaml"))}
    assert {rule.source for rule in slos.freshness if rule.source} == configured
    assert slos.repeat_page < slos.repeat_digest


@pytest.mark.parametrize(
    "rule",
    [
        {"asset": "a"},
        {"asset": "a", "max_age": "PT1H", "daily_by": "06:00"},
        {"asset": "a", "max_agee": 1},
        {"max_age": "PT1H"},
        {"asset": "a", "source": "s", "max_age": "PT1H"},
    ],
)
def test_a_rule_without_a_clear_meaning_is_refused(rule):
    with pytest.raises(ValidationError):
        slo.Freshness(**rule)


def test_no_sql_in_the_configuration():
    with pytest.raises(ValidationError):
        slo.Volume(subject="s", table="mart.t; DROP TABLE x", date="d", columns=["c"])


@pytest.mark.parametrize(
    ("rule", "hours_ago", "status", "observed"),
    [
        (HOURLY, 0.5, "OK", "30 min old"),
        (HOURLY, 1.5, "WARN", "1 h 30 min old"),
        # At the limit is still in time
        (HOURLY, 1, "OK", "1 h 00 min old"),
        (HOURLY, 2, "WARN", "2 h 00 min old"),
        (HOURLY, 2.5, "CRITICAL", "2 h 30 min old"),
        (HOURLY, 48, "CRITICAL", "2 days old"),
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
    expected = "at most 1 h 00 min old" if rule.max_age else "every day by 06:00 UTC"
    assert slo.freshness(rule, latest, NOW) == slo.Finding(
        "freshness", "a", status, observed, expected
    )


def test_before_the_deadline_yesterday_counts():
    early = NOW.replace(hour=5)
    yesterday, before = early - timedelta(hours=20), early - timedelta(hours=48)
    assert slo.freshness(MORNING, yesterday, early).status == "OK"
    assert slo.freshness(MORNING, before, early).status == "CRITICAL"
    # From the minute of the deadline on, yesterday is not enough
    deadline = NOW.replace(hour=6)
    assert slo.freshness(MORNING, deadline - timedelta(days=1), deadline).status == "CRITICAL"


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


@pytest.mark.parametrize(
    ("before", "last", "status", "normal"),
    [
        # Median distance 2, times 1.4826. That is less than 5 % of 100, so 100 +- 3.5 * 5
        ((100, 104, 96, 100), 82.5, "OK", "82 to 118"),
        ((100, 104, 96, 100), 82, "WARN", "82 to 118"),
        ((100, 104, 96, 100), 117.5, "OK", "82 to 118"),
        # Median 105, median distance 15: 105 +- 3.5 * 22.239
        ((100, 130, 70, 110), 28, "OK", "27 to 183"),
        ((100, 130, 70, 110), 184, "WARN", "27 to 183"),
        # Small numbers: at least 1 up or down, times 3.5. And never less than nothing
        ((10, 10, 10, 10), 14, "WARN", "6 to 14"),
        ((2, 2, 2, 2), 0, "OK", "0 to 6"),
        # Only the last eight weeks count
        ((500, 100, 100, 100, 100, 200, 200, 200, 200), 150, "OK", "0 to 409"),
    ],
)
def test_what_is_normal(before, last, status, normal):
    today = date(2026, 3, 28)
    assert slo.volume("wagons", weeks(*before, last), today) == slo.Finding(
        "volume", "wagons", status, f"{last:g} on Friday, 27 March", normal
    )


def test_volume_without_a_history():
    today = date(2026, 3, 28)
    nothing = slo.Finding("volume", "wagons", "UNKNOWN", "no complete day yet", "a normal day")
    assert slo.volume("wagons", {today: 5}, today) == nothing
    short = slo.volume("wagons", weeks(1, 2, 3), today)
    assert (short.kind, short.subject) == ("volume", "wagons")
    assert short.expected == "unknown, only 2 such days before"


@pytest.mark.parametrize(
    ("refused", "status", "observed"),
    [
        (5, "OK", "5.0% (5 of 100)"),
        (6, "WARN", "6.0% (6 of 100)"),
        (20, "WARN", "20.0% (20 of 100)"),
        (21, "CRITICAL", "21.0% (21 of 100)"),
    ],
)
def test_share(refused, status, observed):
    assert slo.share(SHARES, "files", refused, 100) == slo.Finding(
        "quarantine", "files", status, observed, "at most 5%"
    )


def test_a_few_files_say_nothing():
    assert slo.share(SHARES, "files", 19, 19) is None
    assert slo.share(SHARES, "files", 20, 20).status == "CRITICAL"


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
    blind = slo.Finding("runs", "the runs check", "CRITICAL", "could not be done", "an answer")
    assert found == [blind.as_dict(), finding("OK")]
