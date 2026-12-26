from datetime import date, time

import pendulum
import pytest
from airflow.timetables.base import DataInterval, TimeRestriction

from railyard_airflow.timetables import FreightWorkingDayTimetable

HOLIDAYS = [date(2026, 4, 6), date(2026, 12, 25), date(2027, 1, 1)]
TIMETABLE = FreightWorkingDayTimetable(timezone="Europe/Warsaw", at=time(6), holidays=HOLIDAYS)


def utc(text):
    return pendulum.parse(text, tz="UTC")


def following(start, catchup=True, latest=None):
    """The run after an interval that ended at ``start``."""
    last = DataInterval(start=utc(start).subtract(days=1), end=utc(start))
    restriction = TimeRestriction(earliest=utc("2026-01-01"), latest=latest, catchup=catchup)
    return TIMETABLE.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2026-03-24T05:00", "2026-03-25T05:00"),  # Tuesday to Wednesday
        ("2026-03-20T05:00", "2026-03-23T05:00"),  # over a weekend
        ("2026-03-27T05:00", "2026-03-30T04:00"),  # the clocks go forward: still six o'clock there
        ("2026-04-03T04:00", "2026-04-07T04:00"),  # Easter Monday
        ("2026-10-23T04:00", "2026-10-26T05:00"),  # the clocks go back
        ("2026-12-24T05:00", "2026-12-28T05:00"),  # Christmas Day is a Friday
        ("2026-12-31T05:00", "2027-01-04T05:00"),  # over New Year
    ],
)
def test_the_next_run_begins_where_the_last_has_ended(start, end):
    info = following(start)
    assert (info.data_interval.start, info.data_interval.end) == (utc(start), utc(end))
    assert info.run_after == utc(end)


def test_no_day_is_missing_and_none_comes_twice():
    ends = [utc("2026-01-01T05:00")]
    while ends[-1] < utc("2027-02-01"):
        info = following(ends[-1].to_iso8601_string())
        assert info.data_interval.start == ends[-1]
        ends.append(info.data_interval.end)
    days = [end.in_timezone("Europe/Warsaw") for end in ends[1:]]
    assert all(TIMETABLE.is_working_day(day.date()) and day.hour == 6 for day in days)
    assert len(days) == len(set(days)) > 270


def test_the_first_run():
    restriction = TimeRestriction(earliest=utc("2026-03-28T12:00"), latest=None, catchup=True)
    info = TIMETABLE.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
    assert info.data_interval.start == utc("2026-03-30T04:00")
    nobody = TimeRestriction(earliest=None, latest=None, catchup=True)
    assert TIMETABLE.next_dagrun_info(last_automated_data_interval=None, restriction=nobody) is None


def test_without_catchup_old_days_are_left_out(monkeypatch):
    monkeypatch.setattr(pendulum, "now", lambda tz: utc("2026-03-31T12:00"))
    assert following("2026-01-05T05:00", catchup=False).data_interval.end == utc("2026-03-31T04:00")
    # The normal case: the last run was the one before
    assert following("2026-03-31T04:00", catchup=False).run_after == utc("2026-04-01T04:00")


def test_it_ends_with_the_dag():
    assert following("2026-03-24T05:00", latest=utc("2026-03-23")) is None


@pytest.mark.parametrize(
    ("moment", "start", "end"),
    [
        ("2026-03-30T04:00", "2026-03-27T05:00", "2026-03-30T04:00"),
        ("2026-03-30T03:59", "2026-03-26T05:00", "2026-03-27T05:00"),
        ("2026-03-29T12:00", "2026-03-26T05:00", "2026-03-27T05:00"),
    ],
)
def test_a_run_by_hand_is_about_the_last_working_day(moment, start, end):
    interval = TIMETABLE.infer_manual_data_interval(run_after=utc(moment))
    assert (interval.start, interval.end) == (utc(start), utc(end))


def test_it_survives_being_stored():
    copy = FreightWorkingDayTimetable.deserialize(TIMETABLE.serialize())
    assert copy.serialize() == TIMETABLE.serialize()
    assert copy.summary == "working days 06:00"
    assert "Europe/Warsaw" in copy.description
    last = DataInterval(start=utc("2026-04-02T04:00"), end=utc("2026-04-03T04:00"))
    restriction = TimeRestriction(earliest=None, latest=None, catchup=True)
    info = copy.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
    assert info.data_interval.end == utc("2026-04-07T04:00")
