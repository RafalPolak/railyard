"""The golden scenario on the real stack: ordered through ry03, received, routed, loaded and judged.

What the lake contains is compared with the truth afterwards, by lake_vs_truth.scala.
"""

import csv
import hashlib
import io
import json
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg2
import pytest
import requests

from conftest import mails, read_ftp, read_s3, read_sftp

GOLDEN = Path("/golden/dst_weekend")
READERS = {
    "registry": lambda paths: read_ftp("registry", "FTP_REGISTRY_PASSWORD", paths),
    "ftp_a": lambda paths: read_ftp("partner_a", "FTP_PARTNER_A_PASSWORD", paths),
    "ftp_b": lambda paths: read_ftp("partner_b", "FTP_PARTNER_B_PASSWORD", paths),
    "sftp": read_sftp,
    "truth": lambda paths: read_s3("railyard-truth", paths),
}


RECEIVING = [
    f"ry04_receiving__{source}"
    for source in ("ftp_partner_a", "ftp_partner_b", "sftp_infra_manager")
]
DAYS = ["2026-03-27", "2026-03-28", "2026-03-29"]
SOURCES = {"ftp_a": "ftp_partner_a", "ftp_b": "ftp_partner_b", "sftp": "sftp_infra_manager"}


def golden_checksums() -> dict[str, dict[str, str]]:
    """Target -> path -> SHA-256."""
    sums: dict[str, dict[str, str]] = {}
    for line in (GOLDEN / "SHA256SUMS").read_text(encoding="utf-8").splitlines():
        digest, path = line.split("  ")
        target, _, rest = path.partition("/")
        sums.setdefault(target, {})[rest] = digest
    return sums


@pytest.fixture(scope="module")
def golden_scenario(airflow, kafka):
    """The golden scenario, published through ry03. Yields how many messages arrived in Kafka."""
    # Otherwise the files could be on their way to the archive while we compare them.
    airflow.pause_when_idle(RECEIVING)
    before = kafka.messages("train-running.v1")
    _, state, tasks = airflow.run("ry03_scenario_dispatcher", timeout=300)
    assert (state, set(tasks.values())) == ("success", {"success"})
    yield kafka.messages("train-running.v1") - before
    for dag_id in RECEIVING:
        airflow.pause(dag_id, False)


@pytest.mark.parametrize("target", READERS)
def test_every_file_arrives_byte_for_byte(golden_scenario, target):
    expected = golden_checksums()[target]
    arrived = READERS[target](list(expected))
    assert {path: hashlib.sha256(data).hexdigest() for path, data in arrived.items()} == expected


def test_every_message_arrives(golden_scenario):
    summary = json.loads((GOLDEN / "summary.json").read_text(encoding="utf-8"))
    assert golden_scenario == summary["published"]["kafka"]


def test_reference_data_is_loaded_once(golden_scenario, airflow, warehouse):
    # Make the platform forget the files, so that this also works on a stack that has run before.
    warehouse.execute("DELETE FROM ops.file_registry WHERE source = 'ftp_registry'")
    run_id, state, tasks = airflow.run("ry02_reference_data")
    assert (state, set(tasks.values())) == ("success", {"success"})

    manifest = json.loads(READERS["registry"](["ref/manifest.json"])["ref/manifest.json"])
    for file in manifest["files"]:
        warehouse.execute(f"SELECT count(*) FROM ref.{file['table']} WHERE active")  # noqa: S608
        assert warehouse.fetchone() == (file["rows"],), file["table"]
    warehouse.execute("SELECT name FROM ref.locations WHERE location_id = 9")
    assert warehouse.fetchone() == ("Dębowa Chemical Works",)

    warehouse.execute(
        "SELECT sha256, landing_uri FROM ops.file_registry WHERE run_id = %s AND status = 'PARSED'",
        (run_id,),
    )
    landed = {uri.removeprefix("s3://railyard-landing/"): sha for sha, uri in warehouse.fetchall()}
    assert len(landed) == 5
    stored = read_s3("railyard-landing", list(landed))
    assert {key: hashlib.sha256(data).hexdigest() for key, data in stored.items()} == landed

    _, state, tasks = airflow.run("ry02_reference_data")
    assert (state, tasks["detect_changes"]) == ("success", "success")
    assert {tasks[task] for task in tasks if task.startswith(("load_", "mark_"))} == {"skipped"}


def test_a_bad_order_does_not_even_start(airflow):
    with pytest.raises(requests.HTTPError) as error:
        airflow.run("ry03_scenario_dispatcher", days=99)
    assert error.value.response.status_code == 400


def injected_faults() -> list[dict[str, str]]:
    truth = read_s3("railyard-truth", ["dst_weekend/faults.csv"])["dst_weekend/faults.csv"]
    return list(csv.DictReader(io.StringIO(truth.decode())))


def broken_files() -> set[tuple[str, str]]:
    """Source and path of the files that the simulator has spoiled on purpose."""
    faults = injected_faults()
    broken = {
        (SOURCES[row["target"]], row["subject"])
        for row in faults
        if row["fault"] in ("TRUNCATED_FILE", "WRONG_ENCODING")
    }
    empty = {
        (SOURCES[row["target"]], row["subject"].replace(".", "_empty."))
        for row in faults
        if row["fault"] == "EMPTY_FILE"
    }
    return broken | empty


def test_every_file_ends_where_it_belongs(golden_scenario, airflow, warehouse):
    """Received, classified, checked, and then either in silver or in quarantine."""
    for dag_id in RECEIVING:
        airflow.pause(dag_id, False)
    for dag_id in RECEIVING:
        assert airflow.run(dag_id)[1] == "success", dag_id

    # From here on, assets drive the DAGs. Nobody triggers anything.
    waiting = "SELECT count(*) FROM ops.file_registry WHERE status IN ('RECEIVED', 'CLASSIFIED')"
    deadline = time.monotonic() + 600
    while True:
        warehouse.execute(waiting)
        [count] = warehouse.fetchone()
        if count == 0:
            break
        assert time.monotonic() < deadline, f"{count} files are still waiting"
        time.sleep(3)

    golden = {
        digest
        for target, files in golden_checksums().items()
        if target in SOURCES
        for path, digest in files.items()
        if not path.endswith(".done")
    }
    warehouse.execute(
        "SELECT sha256, status FROM ops.file_registry WHERE sha256 = ANY(%s)", ([*golden],)
    )
    status = dict(warehouse.fetchall())
    assert status.keys() == golden

    # A quarantined file is known under the name of its first delivery.
    warehouse.execute(
        "SELECT DISTINCT source, remote_path FROM ops.file_receipt WHERE sha256 = ANY(%s)",
        ([sha for sha, state in status.items() if state == "QUARANTINED"],),
    )
    refused = {(source, path) for source, path in warehouse.fetchall() if "_resent" not in path}
    assert refused == broken_files()
    warehouse.execute(
        "SELECT count(*) FROM ops.dq_results WHERE NOT passed AND severity = 'BLOCKING'"
    )
    assert warehouse.fetchone() == (0,)


def test_the_partner_hears_about_broken_files(golden_scenario):
    assert mails("files refused")


def watermark(warehouse, pipeline: str) -> dict:
    warehouse.execute("SELECT value FROM ops.watermarks WHERE pipeline = %s", (pipeline,))
    row = warehouse.fetchone()
    return row[0] if row else {}


def test_every_train_running_message_is_read(golden_scenario, airflow, warehouse, kafka):
    dead = kafka.messages("train-running.dlq")
    kafka.send("train-running.v1", b'{"message_id": "cut off', schema_version=1)
    # A scheduled run may have been here first, so only the result counts.
    assert airflow.run("ry11_train_running_stream", timeout=400)[1] == "success"
    read = watermark(warehouse, "ry11_train_running")["next_offsets"]
    assert sum(read.values()) == kafka.messages("train-running.v1")
    assert kafka.messages("train-running.dlq") > dead
    assert mails("trains with a sudden delay")

    _, state, tasks = airflow.run("ry11_train_running_stream", timeout=300)
    assert (state, tasks["stream_to_bronze"], tasks["dq"]) == ("success", "skipped", "skipped")


def test_a_wagon_comes_and_goes(golden_scenario, airflow, warehouse, fleet_database):
    """First the fleet plus one more wagon, then the look for wagons that have disappeared."""
    dag_id = "ry10_wagon_fleet_scd2"
    wagon = str(time.time_ns())[:12]
    fleet_database.execute(
        "INSERT INTO tms.wagon VALUES (%s, 'Eanos', 66.5, '2026-01-01T00:00:00Z', now())", (wagon,)
    )
    _, state, tasks = airflow.run(dag_id, timeout=400)
    assert (state, tasks["commit_watermark"]) == ("success", "success")
    assert set(watermark(warehouse, "ry10_wagon_fleet")) == {
        "wagon",
        "wagon_keeper",
        "maintenance_status",
    }

    fleet_database.execute("DELETE FROM tms.wagon WHERE wagon_no = %s", (wagon,))
    run_id, state, tasks = airflow.run(dag_id, timeout=400, reconcile=True)
    assert (state, tasks["reconcile_deletes"]) == ("success", "success")
    warehouse.execute(
        "SELECT rows_out FROM ops.job_runs WHERE job = 'fleet-reconcile' AND job_run_id LIKE %s",
        (f"{dag_id}/{run_id}/%",),
    )
    assert warehouse.fetchone()[0] >= 1


def test_past_weather_is_loaded_with_a_backfill(golden_scenario, airflow, warehouse):
    """Three hours around the clock change of the golden scenario."""
    dag_id = "ry09_weather_enrichment"
    window = {"from_date": "2026-03-29T00:05:00Z", "to_date": "2026-03-29T02:05:00Z"}
    order = {"dag_id": dag_id, "max_active_runs": 3, "reprocess_behavior": "completed", **window}
    backfill = airflow.call("POST", "backfills", json=order)["id"]
    deadline = time.monotonic() + 400
    while airflow.call("GET", f"backfills/{backfill}")["completed_at"] is None:
        assert time.monotonic() < deadline, "the backfill does not end"
        time.sleep(3)
    runs = airflow.call("GET", f"dags/{dag_id}/dagRuns", params={"run_type": "backfill"})[
        "dag_runs"
    ]
    mine = [
        run
        for run in runs
        if run["logical_date"][:13] in ("2026-03-29T00", "2026-03-29T01", "2026-03-29T02")
    ]
    assert [run["state"] for run in mine] == ["success"] * 3
    warehouse.execute(
        "SELECT sum(rows_out) FROM ops.job_runs "
        "WHERE job = 'weather-silver' AND job_run_id LIKE ANY(%s)",
        ([f"{dag_id}/{run['dag_run_id']}/%" for run in mine],),
    )
    assert warehouse.fetchone()[0] >= 3 * 14  # 15 locations, one of which may be missing


def test_the_weather_service_knows_about_the_storm(golden_scenario, airflow):
    """The same place and hour, in the storm and after the next scenario has ended it."""

    def snowfall() -> float:
        # Eastfield Yard, on the second evening
        [place] = [row for row in reference("locations") if row["location_id"] == "2"]
        question = {
            "latitude": float(place["latitude"]),
            "longitude": float(place["longitude"]),
            "start_hour": "2026-03-28T20:00",
        }
        url = f"{os.environ['WIREMOCK_URL']}/v1/forecast"
        return requests.get(url, params=question, timeout=10).json()["hourly"]["snowfall"][0]

    def play(scenario: str) -> None:
        order = {"scenario": scenario, "targets": ["weather"]}
        assert airflow.run("ry03_scenario_dispatcher", timeout=300, **order)[1] == "success"

    play("storm")
    assert snowfall() > 1
    play("dst_weekend")
    assert snowfall() == 0


def reference(table: str) -> list[dict[str, str]]:
    path = f"ref/{table}.csv"
    return list(csv.DictReader(io.StringIO(READERS["registry"]([path])[path].decode())))


GOLD = {"ry12_yard_dwell_mart": "export_mart", "ry13_delay_attribution_otp": "export_marts"}


@pytest.mark.parametrize("dag_id", GOLD)
def test_new_data_reaches_the_marts_by_itself(golden_scenario, airflow, dag_id):
    """Nobody has triggered these runs: the events of the silver tables did."""
    airflow.wait_until_idle([dag_id])
    runs = airflow.call(
        "GET", f"dags/{dag_id}/dagRuns", params={"run_type": "asset_triggered", "state": "success"}
    )["dag_runs"]
    states = set()
    for run in runs:
        path = f"dags/{dag_id}/dagRuns/{run['dag_run_id']}/taskInstances/{GOLD[dag_id]}"
        states.add(airflow.call("GET", path)["state"])
    assert "success" in states


def test_the_weekend_in_figures(golden_scenario, airflow, warehouse):
    """All days once more, now that everything has arrived. The lake check compares them later."""
    for dag_id in GOLD:
        run_id, state, tasks = airflow.run(dag_id, timeout=900, dates=DAYS)
        assert (state, set(tasks.values())) == ("success", {"success"})
        warehouse.execute(
            "SELECT dataset, check_name, observed FROM ops.dq_results "
            "WHERE NOT passed AND job_run_id LIKE %s",
            (f"{dag_id}/{run_id}/%",),
        )
        assert warehouse.fetchall() == []
    truth = json.loads((GOLDEN / "summary.json").read_text(encoding="utf-8"))["truth"]
    warehouse.execute(
        "SELECT sum(planned) FROM mart.train_otp_daily WHERE service_date = ANY(%s::date[])",
        (DAYS,),
    )
    assert warehouse.fetchone() == (truth["trains"],)
    warehouse.execute(
        "SELECT count(*), bool_and(stock_start + wagons_in - wagons_out = stock_end) "
        "FROM mart.yard_dwell_daily WHERE day = ANY(%s::date[])",
        (DAYS,),
    )
    assert warehouse.fetchone() == (9, True)  # three yards, three days
    warehouse.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE 'staging%'"
    )
    assert warehouse.fetchone() == (0,)


def test_the_sentinel_has_an_opinion_on_everything(golden_scenario, airflow, warehouse):
    run_id, state, tasks = airflow.run("ry15_dq_sentinel")
    checks = {task: state for task, state in tasks.items() if task.startswith("check_")}
    assert (state, len(checks), set(checks.values())) == ("success", 5, {"success"})
    warehouse.execute(
        "SELECT kind, subject, status FROM mart.dq_scorecard WHERE run_id = %s", (run_id,)
    )
    verdicts = {(kind, subject): status for kind, subject, status in warehouse.fetchall()}
    assert {kind for kind, _ in verdicts} == {
        "freshness",
        "volume",
        "quarantine",
        "quality",
        "runs",
    }
    assert verdicts["freshness", "gold.yard_dwell"] == "OK"
    assert verdicts["freshness", "silver.wagon_events"] == "OK"
    assert verdicts["runs", "all runs"] == "OK"
    # Three days are no history
    assert verdicts["volume", "planned trains"] == "UNKNOWN"


def test_dashboards_can_read_and_nothing_else(golden_scenario):
    dsn = os.environ["DASHBOARDS_DSN"]
    with psycopg2.connect(dsn) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM mart.yard_dwell_daily")
        assert cursor.fetchone()[0] > 0
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            cursor.execute("DELETE FROM mart.yard_dwell_daily")


def test_nothing_failed_on_the_way(airflow):
    """Also the runs that nobody has asked for, such as those right after the stack has started."""
    since = datetime.now(UTC) - timedelta(minutes=40)
    failed = airflow.call(
        "GET", "dags/~/dagRuns", params={"state": "failed", "start_date_gte": since.isoformat()}
    )
    assert [run["dag_run_id"] for run in failed["dag_runs"]] == []
