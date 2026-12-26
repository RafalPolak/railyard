"""ry17: what is thrown away, and what is not."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

import pendulum

from railyard_airflow import maintenance
from railyard_airflow.logic import retention, sources

MAINTENANCE = "ry17_lakehouse_maintenance"
CONFIG = Path(__file__).parents[2] / "dags/config"
RULES = retention.load(CONFIG / "retention.yaml")
NOW = datetime.now(UTC)


def test_the_whole_house(run_dag, containers, warehouse, server, monkeypatch):
    monkeypatch.setattr(maintenance, "lake_tables", lambda: ["gold.wagon_eta", "silver.schedule"])
    monkeypatch.setattr(maintenance, "airflow_database", lambda: {"X": "secret"})
    warehouse(
        "INSERT INTO ops.health_check VALUES ('old', 's', 'UP', '', 1, now() - interval '91 days'),"
        "('new', 's', 'UP', '', 1, now())"
    )
    night = pendulum.datetime(2026, 4, 1, 3, 40, tz="UTC")
    played = containers.execute

    # One of the containers is not a job of ours but Airflow's command line.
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
    state, tasks = run_dag(MAINTENANCE, logical_date=night, run_conf={"thoroughly": True})
    assert (state, set(tasks.values())) == ("success", {"success"})
    maintained = [params["table"] for name, params in containers.runs if name == "maintain-table"]
    assert sorted(maintained) == ["gold.wagon_eta", "silver.schedule"]
    assert all(
        "orphans_after_days" in params for name, params in containers.runs if name != "airflow"
    )
    [command] = [params for name, params in containers.runs if name == "airflow"]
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


def test_the_catalog_knows_all_tables():
    hook = mock.Mock()
    hook.get_records.return_value = [("silver.a",)]
    with mock.patch(
        "airflow.providers.postgres.hooks.postgres.PostgresHook", return_value=hook
    ) as made:
        assert maintenance.lake_tables() == ["silver.a"]
    made.assert_called_with(postgres_conn_id="lake_catalog")


def test_only_the_container_gets_the_password(monkeypatch):
    monkeypatch.setenv("AIRFLOW_CONN_AIRFLOW_DB", "postgresql://airflow:secret@db:5432/airflow")
    [url] = maintenance.airflow_database().values()
    assert url == "postgresql+psycopg2://airflow:secret@db:5432/airflow"
    assert maintenance.container()["network_mode"] == "railyard_platform"
