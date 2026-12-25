"""The golden scenario on the real stack: ordered through ry03, received, routed and loaded.

What silver contains is compared with the truth afterwards, by silver_vs_truth.scala.
"""

import csv
import hashlib
import io
import json
import time
from pathlib import Path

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


def broken_files() -> set[tuple[str, str]]:
    """Source and path of the files that the simulator has spoiled on purpose."""
    truth = read_s3("railyard-truth", ["dst_weekend/faults.csv"])["dst_weekend/faults.csv"]
    faults = list(csv.DictReader(io.StringIO(truth.decode())))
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
