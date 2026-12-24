"""ry03 and ry02 against the real servers: from an order in Airflow to data in the warehouse."""

import hashlib
import json
from pathlib import Path

import pytest
import requests

from conftest import read_ftp, read_s3, read_sftp

GOLDEN = Path("/golden/dst_weekend")
READERS = {
    "registry": lambda paths: read_ftp("registry", "FTP_REGISTRY_PASSWORD", paths),
    "ftp_a": lambda paths: read_ftp("partner_a", "FTP_PARTNER_A_PASSWORD", paths),
    "ftp_b": lambda paths: read_ftp("partner_b", "FTP_PARTNER_B_PASSWORD", paths),
    "sftp": read_sftp,
    "truth": lambda paths: read_s3("railyard-truth", paths),
}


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
    """The golden scenario, published through ry03. Returns how many messages arrived in Kafka."""
    before = kafka.messages("train-running.v1")
    _, state, tasks = airflow.run("ry03_scenario_dispatcher", timeout=300)
    assert (state, set(tasks.values())) == ("success", {"success"})
    return kafka.messages("train-running.v1") - before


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
