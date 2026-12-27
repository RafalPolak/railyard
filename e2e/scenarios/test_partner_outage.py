"""Partner A is silent, the others go on. Then everything arrives at once and corrects the past.

The scenario itself has twelve hours of silence. On top of that, all of partner A's files come only
after the figures have been computed without them.
"""

import pytest

from journey import DAYS, receive, succeed, travel, wait_until_quiet, wait_until_sorted

#: Only partner A reports what happens at Northgate Yard.
NORTHGATE = 1
FLOW = (
    "SELECT coalesce(sum(wagons_in), 0), coalesce(sum(wagons_out), 0) FROM mart.yard_dwell_daily "
    "WHERE location_id = %s AND day = ANY(%s::date[])"
)
EVERYBODY_ELSE = ["registry", "ftp_b", "sftp", "kafka", "tms", "weather"]


@pytest.fixture(scope="module")
def silence(airflow):
    succeed(airflow, "ry03_scenario_dispatcher", scenario="partner_outage", targets=EVERYBODY_ELSE)


def test_the_others_are_not_held_up(silence, airflow, warehouse):
    travel(airflow, warehouse)
    warehouse.execute(FLOW, (NORTHGATE, DAYS))
    assert warehouse.fetchone() == (0, 0)
    warehouse.execute(
        "SELECT count(*) FROM mart.yard_dwell_daily WHERE wagons_in > 0 AND day = ANY(%s::date[])",
        (DAYS,),
    )
    assert warehouse.fetchone()[0] >= 4  # two yards, two days or more


def test_the_silence_is_noticed(silence, airflow, warehouse):
    run_id, state, _ = airflow.run("ry15_dq_sentinel")
    assert state == "success"
    warehouse.execute(
        "SELECT subject, status FROM mart.dq_scorecard "
        "WHERE run_id = %s AND kind = 'freshness' AND subject LIKE %s",
        (run_id, "files from%"),
    )
    verdicts = dict(warehouse.fetchall())
    # Unknown, because on this stack they have never sent anything
    assert verdicts["files from ftp_partner_a"] == "UNKNOWN"
    assert verdicts["files from ftp_partner_b"] == "OK"


def test_late_reports_correct_the_figures_by_themselves(silence, airflow, warehouse):
    succeed(airflow, "ry03_scenario_dispatcher", scenario="partner_outage", targets=["ftp_a"])
    receive(airflow, ["ry04_receiving__ftp_partner_a"])
    wait_until_sorted(warehouse)
    wait_until_quiet(airflow)
    # Nobody has asked for these days again. The lake check compares them with the truth.
    warehouse.execute(FLOW, (NORTHGATE, DAYS))
    wagons_in, wagons_out = warehouse.fetchone()
    assert wagons_in > 500
    assert wagons_out > 500


def test_punctuality_was_never_affected(silence, warehouse):
    """It comes from other sources. The lake check looks at each train."""
    warehouse.execute(
        "SELECT sum(planned) FROM mart.train_otp_daily WHERE service_date = ANY(%s::date[])",
        (DAYS,),
    )
    assert warehouse.fetchone() == (180,)
