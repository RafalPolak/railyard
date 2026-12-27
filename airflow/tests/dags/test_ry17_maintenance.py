"""ry17: what is thrown away, and what is not."""

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pendulum
import pytest

from railyard_airflow import maintenance
from railyard_airflow.logic import retention, sources
from railyard_airflow.operators.airflow_cli import AirflowCliOperator

MAINTENANCE = "ry17_lakehouse_maintenance"
CONFIG = Path(__file__).parents[2] / "dags/config"
RULES = retention.load(CONFIG / "retention.yaml")
NOW = datetime.now(UTC)


@pytest.fixture
def house(containers, server, monkeypatch):
    """One of the containers is not a job of ours but Airflow's command line."""
    monkeypatch.setattr(maintenance, "airflow_database", lambda: {"X": "secret"})
    played = containers.execute

    def execute(operator, context):
        if operator.task_id == "clean_airflow_database":
            assert operator._private_environment == {"X": "secret"}
            containers.runs.append(("airflow", operator.command))
            return []
        return played(operator, context)

    monkeypatch.setattr(
        "airflow.providers.docker.operators.docker.DockerOperator.execute",
        lambda operator, context: execute(operator, context),
    )
    return containers


def test_the_whole_house(run_dag, house, warehouse, monkeypatch):
    monkeypatch.setattr(maintenance, "lake_tables", lambda: ["gold.wagon_eta", "silver.schedule"])
    warehouse(
        "INSERT INTO ops.health_check VALUES ('old', 's', 'UP', '', 1, now() - interval '91 days'),"
        "('new', 's', 'UP', '', 1, now())"
    )
    night = pendulum.datetime(2026, 4, 1, 3, 40, tz="UTC")
    state, tasks = run_dag(MAINTENANCE, logical_date=night, run_conf={"thoroughly": True})
    assert (state, set(tasks.values())) == ("success", {"success"})
    maintained = [params["table"] for name, params in house.runs if name == "maintain-table"]
    assert sorted(maintained) == ["gold.wagon_eta", "silver.schedule"]
    assert all("orphans_after_days" in params for name, params in house.runs if name != "airflow")
    [command] = [params for name, params in house.runs if name == "airflow"]
    assert command[:3] == ["airflow", "db", "clean"]
    before = pendulum.parse(command[-1])
    assert 59 < (pendulum.now("UTC") - before).in_days() <= 60
    assert warehouse("SELECT run_id FROM ops.health_check") == [("new",)]


def test_the_landing_zone(s3):
    for key, age in {"work/a": 8, "work/b": 6, "quarantine/a": 31, "timetables/a": 31}.items():
        s3.objects[key], s3.stored[key] = b"", NOW - timedelta(days=age)
    deleted = maintenance.clean_landing(RULES.landing)
    assert (deleted["work/"], deleted["quarantine/"], deleted["timetables/"]) == (1, 1, 0)
    assert set(s3.objects) == {"work/b", "timetables/a"}


def test_the_archives_of_the_partners(server):
    [source] = [s for s in sources.load(CONFIG / "sources.yaml") if s.name == "ftp_partner_a"]
    folders = {age: f"outbox/archive/{NOW - timedelta(days=age):%Y/%m/%d}" for age in (29, 30, 50)}
    for folder in folders.values():
        server.upload(f"{folder}/a.xml", "x")
    server.upload("outbox/new.xml", "x")
    assert maintenance.clean_archive(source, 30) == 2
    assert set(server.files) == {f"{folders[29]}/a.xml", "outbox/new.xml"}


def test_the_catalog_knows_all_tables(warehouse, monkeypatch):
    monkeypatch.setenv("AIRFLOW_CONN_LAKE_CATALOG", os.environ["AIRFLOW_CONN_WAREHOUSE"])
    warehouse("DROP TABLE IF EXISTS iceberg_tables")
    # A new stack: no job has written to the lake yet
    assert maintenance.lake_tables() == []
    warehouse("CREATE TABLE iceberg_tables (table_namespace text, table_name text)")
    warehouse("INSERT INTO iceberg_tables VALUES ('silver', 'a'), ('gold', 'b')")
    assert maintenance.lake_tables() == ["gold.b", "silver.a"]
    warehouse("DROP TABLE iceberg_tables")


def test_a_house_without_rooms_is_clean(run_dag, house, warehouse, monkeypatch):
    monkeypatch.setattr(maintenance, "lake_tables", list)
    state, tasks = run_dag(MAINTENANCE)
    assert (state, tasks["maintain_table"]) == ("success", "skipped")


def test_only_the_container_gets_the_password(monkeypatch):
    # As a connection URI, and with characters that mean something in a URL
    connection = "postgresql://airflow:s%40crt%2F1@db:5432/airflow"
    monkeypatch.setenv("AIRFLOW_CONN_AIRFLOW_DB", connection)
    [url] = maintenance.airflow_database().values()
    assert url == "postgresql+psycopg2://airflow:s%40crt%2F1@db:5432/airflow"
    task = AirflowCliOperator(task_id="t", command=["airflow", "version"])
    assert (task.image, task.network_mode) == ("railyard/airflow:dev", "railyard_platform")
    assert "s%40crt" not in str(vars(task))


def test_the_books_of_the_jobs_are_cleaned_in_the_right_order(warehouse):
    """The results of checks point to the run of a job, so Postgres would refuse the other order."""
    job = (
        "INSERT INTO ops.job_runs (job_run_id, job, exit_code, finished_at) VALUES (%s, 'j', 0, %s)"
    )
    check = "INSERT INTO ops.dq_results VALUES (%s, 't', 'c', 'WARN', true, '', '', %s)"
    for name, age in {"ancient": 400, "old": 200, "new": 1}.items():
        warehouse(job, (name, NOW - timedelta(days=age)))
        warehouse(check, (name, NOW - timedelta(days=age)))
    deleted = maintenance.clean_warehouse(RULES.warehouse)
    assert (deleted["ops.dq_results"], deleted["ops.job_runs"]) == (2, 1)
    assert warehouse("SELECT job_run_id FROM ops.dq_results") == [("new",)]
    assert sorted(warehouse("SELECT job_run_id FROM ops.job_runs")) == [("new",), ("old",)]
