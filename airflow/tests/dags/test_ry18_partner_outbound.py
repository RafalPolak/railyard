"""ry18: from an extract to the partner's mailbox, exactly once."""

import io
import json
import zipfile
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import pendulum
import pytest
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk.exceptions import AirflowSkipException

from railyard_airflow import outbound
from railyard_airflow.logic import partners

OUTBOUND = "ry18_partner_outbound"
CONFIG = partners.load(Path(__file__).parents[2] / "dags/config/partners.yaml")
MONDAY = "2026-03-30"
MORNING = pendulum.datetime(2026, 3, 30, 4, 0, tz="UTC")


@pytest.fixture
def figures(warehouse):
    def publish(day):
        warehouse(
            "INSERT INTO mart.yard_dwell_daily VALUES (1, %s, 1, 1, 0, 0, NULL, NULL, 0, 0, 0)",
            (day,),
        )

    return publish


@pytest.fixture
def extracts(containers, s3, monkeypatch):
    """The job leaves a file in the bucket, as the real one does."""
    played = containers.execute

    def execute(operator, context):
        result = played(operator, context)
        if operator.command[0] != "outbound-extract":
            return result
        order = json.loads(operator.command[-1])
        uri = f"{order['target']}/movements.csv"
        content = extracts.content + order["partner"]
        s3.objects[uri.removeprefix("s3://railyard-outbound/")] = content.encode()
        files = [{"name": "movements.csv", "rows": 3, "uri": uri}]
        return [json.dumps({"status": "OK", "files": files})]

    extracts.content = "wagons of "
    monkeypatch.setattr(
        DockerOperator, "execute", lambda operator, context: execute(operator, context)
    )
    return extracts


def deliver(run_dag, minute):
    return run_dag(OUTBOUND, logical_date=MORNING.add(minutes=minute), run_conf={"day": MONDAY})


def test_everybody_gets_a_report_and_nobody_gets_it_twice(
    run_dag, containers, figures, extracts, server, warehouse, mails
):
    figures("2026-03-29")
    state, tasks = deliver(run_dag, 0)
    assert (state, set(tasks.values())) == ("success", {"success"})
    orders = [params for name, params in containers.runs if name == "outbound-extract"]
    assert sorted(order["partner"] for order in orders) == ["RA", "RB", "RC"]
    # Friday six o'clock to Monday six o'clock, with the change of the clocks in between
    assert {(order["from"], order["to"]) for order in orders} == {
        ("2026-03-27T05:00:00Z", "2026-03-30T04:00:00Z")
    }
    assert set(server.files) == {f"inbox/railyard_{c}_20260330.zip" for c in ("RA", "RB", "RC")}
    ledger = "SELECT partner, remote_path FROM ops.delivery_ledger ORDER BY 1, 2"
    assert len(warehouse(ledger)) == 3
    assert mails.call_count == 3

    # Again: the same bytes, so nothing is sent
    state, tasks = deliver(run_dag, 1)
    assert (state, tasks["deliver"], tasks["tell_partner"]) == ("success", "skipped", "skipped")
    assert mails.call_count == 3

    # A late report has changed the day: a new version, and the old one stays
    extracts.content = "more wagons of "
    assert deliver(run_dag, 2)[1]["deliver"] == "success"
    assert "inbox/railyard_RA_20260330_R1.zip" in server.files
    assert len(warehouse(ledger)) == 6

    # The change was a mistake and is taken back. The partner must not go on believing it.
    extracts.content = "wagons of "
    assert deliver(run_dag, 3)[1]["deliver"] == "success"
    first, last = (server.files[f"inbox/railyard_RA_20260330{v}.zip"][0] for v in ("", "_R2"))
    assert first == last
    assert deliver(run_dag, 4)[1]["deliver"] == "skipped"
    assert len(warehouse(ledger)) == 9


def test_the_package_explains_itself(s3):
    partner = CONFIG.partners[0]
    s3.objects["a/movements.csv"] = b"one"
    extract = {
        "files": [
            {"name": "movements.csv", "rows": 1, "uri": "s3://railyard-outbound/a/movements.csv"}
        ]
    }
    parcel = outbound.package(partner, extract, date(2026, 3, 30))
    assert outbound.package(partner, extract, date(2026, 3, 30)) == parcel
    with zipfile.ZipFile(io.BytesIO(s3.objects[parcel["key"]])) as archive:
        assert archive.read("movements.csv") == b"one"
        manifest = json.loads(archive.read("manifest.json"))
    assert (manifest["partner"], manifest["files"][0]["rows"]) == ("RA", 1)


def test_waiting_for_the_figures(warehouse, figures):
    end = datetime(2026, 3, 30, 4, 0, tzinfo=UTC)
    with pytest.raises(AirflowSkipException, match="no figures at all"):
        outbound.completeness(end)
    figures("2026-03-28")
    assert not outbound.completeness(end).is_done
    figures("2026-03-29")
    assert outbound.completeness(end).is_done


def test_the_period_is_that_of_the_run_or_of_a_day_that_somebody_names(dagbag):
    timetable = dagbag.dags[OUTBOUND].timetable
    run = SimpleNamespace(data_interval_start=MORNING.subtract(days=3), data_interval_end=MORNING)
    assert outbound.period(timetable, None, run)["end"] == MORNING.isoformat()
    # Six o'clock in Warsaw, before and after the clocks have changed
    assert outbound.period(timetable, MONDAY, run) == {
        "start": "2026-03-27T05:00:00+00:00",
        "end": "2026-03-30T04:00:00+00:00",
    }


def test_no_trains_no_report(run_dag, containers, warehouse):
    state, tasks = deliver(run_dag, 5)
    assert (state, tasks["figures_are_complete"]) == ("success", "skipped")
    assert containers.runs == []


def test_the_timetable_is_known_to_airflow(dagbag):
    dag = dagbag.dags[OUTBOUND]
    assert dag.timetable.summary == "working days 06:00"
    assert dag.deadline
