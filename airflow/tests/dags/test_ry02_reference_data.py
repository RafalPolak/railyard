"""The whole DAG with the real migrations and a real Postgres. Only FTP and S3 are fakes."""

import hashlib
import json
from ftplib import error_perm
from pathlib import Path
from unittest import mock

import pytest

from railyard_airflow import reference_data

DAG_ID = "ry02_reference_data"
MIGRATIONS = Path(__file__).parents[3] / "jvm/db-migrations/warehouse"

FILES = {
    "locations": "location_id,name,country,kind,timezone,latitude,longitude,classification_tracks\n"
    "1,Northgate Yard,XA,YARD,Europe/Warsaw,52.41,16.92,24\n"
    "9,Dębowa Chemical Works,XB,TERMINAL,Europe/Vilnius,55.73,24.36,\n",
    "location_xref": "code_system,code,location_id\n"
    "TAF,XA10010,1\nTAF,XB20130,9\nTIPLOC,NRTHGTY,1\n",
    "wagon_types": "type_code,description,tare_t,payload_t,length_m\n"
    "Eanos,Open wagon,23.5,66.5,15.74\n",
    "railway_undertakings": "ru_code,name,country\nRA,Aurora Rail Freight,XA\n",
    "delay_codes": "cause_code,cause_group,description,responsible_party\n"
    "21,INFRASTRUCTURE,Signalling fault,IM\n",
}


@pytest.fixture(scope="module")
def metadata_db():
    from airflow.utils.db import initdb

    initdb()


@pytest.fixture
def warehouse():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    connection = PostgresHook(postgres_conn_id="warehouse").get_conn()
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute("DROP SCHEMA IF EXISTS ops, ref CASCADE; CREATE SCHEMA ops")
        for path in sorted(MIGRATIONS.glob("V*.sql"), key=lambda p: int(p.name[1:].split("__")[0])):
            cursor.execute(path.read_text(encoding="utf-8"))

        def query(sql):
            cursor.execute(sql)
            return cursor.fetchall()

        yield query
    connection.close()


class Registry:
    """The registry's FTP account: file names to content."""

    def __init__(self):
        self.files = {}

    def publish(self, **changes):
        entries = []
        for table, text in (FILES | changes).items():
            content = text.encode()
            self.files[f"ref/{table}.csv"] = content
            digest = hashlib.sha256(content).hexdigest()
            rows = text.count("\n") - 1
            entry = {"table": table, "path": f"{table}.csv", "sha256": digest}
            entries.append(entry | {"bytes": len(content), "rows": rows})
        manifest = {"schema_version": 1, "files": entries}
        self.files["ref/manifest.json"] = json.dumps(manifest).encode()

    def retrieve_file(self, path, buffer):
        if path not in self.files:
            raise error_perm("550 Failed to open file.")
        buffer.write(self.files[path])


@pytest.fixture
def registry():
    return Registry()


@pytest.fixture
def run_dag(metadata_db, dagbag, warehouse, registry):
    def run():
        with (
            mock.patch("airflow.providers.ftp.hooks.ftp.FTPHook") as ftp,
            mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook") as s3,
        ):
            ftp.return_value.__enter__.return_value = registry
            dag_run = dagbag.dags[DAG_ID].test()
        states = {ti.task_id: str(ti.state) for ti in dag_run.get_task_instances()}
        return str(dag_run.state), states, s3.return_value.load_bytes

    return run


def snapshot(query):
    """Everything in schema ref, including updated_at."""
    return {table: sorted(query(f"SELECT * FROM ref.{table}")) for table in FILES}  # noqa: S608


def test_shape(dagbag):
    dag = dagbag.dags[DAG_ID]
    loads = {f"load_{table}" for table in reference_data.TABLES}
    assert {task.task_id: task.downstream_task_ids for task in dag.tasks} == {
        load: {"validate_integrity"} for load in loads
    } | {
        "fetch_manifest": {"detect_changes"},
        "detect_changes": loads,
        "validate_integrity": {"mark_loaded"},
        "mark_loaded": set(),
    }
    assert {asset.name for asset in dag.get_task("mark_loaded").outlets} == {
        f"ref.{table}" for table in reference_data.TABLES
    }


def test_first_load(run_dag, registry, warehouse):
    registry.publish()
    state, _, landed = run_dag()
    assert state == "success"
    assert warehouse("SELECT name, active FROM ref.locations ORDER BY location_id") == [
        ("Northgate Yard", True),
        ("Dębowa Chemical Works", True),
    ]
    assert warehouse("SELECT DISTINCT status FROM ops.file_registry") == [("PARSED",)]
    # The raw bytes are in the landing zone, where the registry says they are.
    keys = {f"s3://{bucket}/{key}" for (_, key, bucket), _ in landed.call_args_list}
    assert {uri for (uri,) in warehouse("SELECT landing_uri FROM ops.file_registry")} == keys
    assert {content for (content, *_), _ in landed.call_args_list} == {
        text.encode() for text in FILES.values()
    }


def test_nothing_new_stops_the_run(run_dag, registry, warehouse):
    registry.publish()
    run_dag()
    before = snapshot(warehouse)
    state, tasks, landed = run_dag()
    assert (state, tasks["load_locations"], tasks["mark_loaded"]) == (
        "success",
        "skipped",
        "skipped",
    )
    landed.assert_not_called()
    assert snapshot(warehouse) == before


def test_loading_the_same_file_again_changes_nothing(run_dag, registry, warehouse):
    registry.publish()
    run_dag()
    before = snapshot(warehouse)
    warehouse("UPDATE ops.file_registry SET status = 'RECEIVED' RETURNING 1")
    state, tasks, _ = run_dag()
    assert (state, tasks["load_locations"]) == ("success", "success")
    assert snapshot(warehouse) == before


def test_only_what_changed_is_touched(run_dag, registry, warehouse):
    registry.publish()
    run_dag()
    before = snapshot(warehouse)
    registry.publish(
        location_xref="code_system,code,location_id\nTAF,XA10010,1\nTAF,XB20130,9\nTIPLOC,NEWNAME,1\n"
    )
    _, tasks, _ = run_dag()
    assert (tasks["load_location_xref"], tasks["load_locations"]) == ("success", "skipped")
    assert (tasks["validate_integrity"], tasks["mark_loaded"]) == ("success", "success")
    after = snapshot(warehouse)
    assert warehouse("SELECT code, active FROM ref.location_xref ORDER BY code") == [
        ("NEWNAME", True),
        ("NRTHGTY", False),
        ("XA10010", True),
        ("XB20130", True),
    ]
    unchanged = [row for row in before["location_xref"] if row[1].startswith("X")]
    assert all(row in after["location_xref"] for row in unchanged)
    assert after["locations"] == before["locations"]


def test_going_back_to_an_older_version_is_a_change(run_dag, registry, warehouse):
    renamed = FILES["railway_undertakings"].replace("Aurora", "Borealis")
    names = []
    for undertakings in (FILES["railway_undertakings"], renamed, FILES["railway_undertakings"]):
        registry.publish(railway_undertakings=undertakings)
        run_dag()
        names += [name for (name,) in warehouse("SELECT name FROM ref.railway_undertakings")]
    assert names == ["Aurora Rail Freight", "Borealis Rail Freight", "Aurora Rail Freight"]


def test_a_broken_reference_is_not_released_and_stays_loud(run_dag, registry, warehouse):
    registry.publish(location_xref=FILES["location_xref"] + "TAF,XA99999,77\n")
    for _ in range(2):  # the second run must not say "nothing new"
        state, tasks, _ = run_dag()
        assert (state, tasks["validate_integrity"]) == ("failed", "failed")
        assert tasks["mark_loaded"] == "upstream_failed"
    registry.publish()
    assert run_dag()[0] == "success"


def test_a_bad_row_rejects_its_whole_file(run_dag, registry, warehouse):
    registry.publish(delay_codes=FILES["delay_codes"] + "99,SECONDARY,Knock-on,NOBODY\n")
    state, tasks, _ = run_dag()
    assert (state, tasks["load_delay_codes"]) == ("failed", "failed")
    assert (tasks["load_locations"], tasks["mark_loaded"]) == ("success", "upstream_failed")
    assert warehouse("SELECT count(*) FROM ref.delay_codes") == [(0,)]


def test_an_empty_registry_is_not_a_failure(run_dag, warehouse):
    state, tasks, _ = run_dag()
    assert state == "success"
    assert set(tasks.values()) == {"skipped"}
