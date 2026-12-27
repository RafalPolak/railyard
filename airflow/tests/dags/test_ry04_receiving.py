"""ry04: whole DAGs, with a fake partner server and a real Postgres."""

import hashlib
import json
import re
from datetime import date
from pathlib import Path
from unittest import mock

from airflow.sdk.exceptions import AirflowSkipException

from railyard_airflow import receiving
from railyard_airflow.logic import sources
from railyard_airflow.operators.remote_files import RemoteFilesSensor

DAGS = Path(__file__).parents[2] / "dags"
PARTNER_A = "ry04_receiving__ftp_partner_a"
PARTNER_B = "ry04_receiving__ftp_partner_b"


def test_new_files_are_landed_booked_and_archived(run_dag, server, warehouse, s3):
    server.upload("outbox/a.xml", "wagons 1")
    server.upload("outbox/a.xml.done", "")
    server.upload("outbox/unfinished.xml", "wagons")
    state, tasks = run_dag(PARTNER_A)
    assert (state, set(tasks.values())) == ("success", {"success"})

    sha256 = hashlib.sha256(b"wagons 1").hexdigest()
    [(uri, status, run_id)] = warehouse("SELECT landing_uri, status, run_id FROM ops.file_registry")
    key = uri.removeprefix("s3://railyard-landing/")
    assert key.startswith("inbox/source=ftp_partner_a/dt=")
    assert key.endswith(f"/{sha256}__a.xml")
    assert s3.objects[key] == b"wagons 1"
    assert status == "RECEIVED"
    waybill = json.loads(s3.objects[f"manifests/{sha256}.json"])
    assert (waybill["source"], waybill["path"], waybill["uri"]) == (
        "ftp_partner_a",
        "outbox/a.xml",
        uri,
    )
    assert warehouse("SELECT remote_path, duplicate, run_id FROM ops.file_receipt") == [
        ("outbox/a.xml", False, run_id)
    ]
    archived, unfinished = sorted(server.files)
    assert unfinished == "outbox/unfinished.xml"
    assert re.fullmatch(r"outbox/archive/\d{4}/\d\d/\d\d/a\.xml", archived)


def test_a_server_we_may_not_touch_is_read_only_once(run_dag, server, warehouse):
    for number in range(45):
        server.upload(f"export/{number}.csv", f"wagons {number}")
    state, tasks = run_dag(PARTNER_B)
    assert (state, tasks["register_files"], "archive_remote" in tasks) == (
        "success",
        "success",
        False,
    )
    assert len(server.files) == 45
    state, tasks = run_dag(PARTNER_B)
    assert (state, tasks["list_new_files"], tasks["register_files"]) == (
        "success",
        "success",
        "skipped",
    )

    # The same name with new content is a new file
    server.upload("export/7.csv", "wagons 7 corrected", modified="2026-03-27T11:00:00+00:00")
    assert run_dag(PARTNER_B)[1]["register_files"] == "success"
    assert warehouse("SELECT count(*) FROM ops.file_registry") == [(46,)]
    assert warehouse(
        "SELECT count(*) FROM ops.file_receipt WHERE remote_path = 'export/7.csv'"
    ) == [(2,)]


def test_a_resent_file_is_booked_as_a_duplicate_and_wakes_nobody(run_dag, server, warehouse):
    for name in ("a", "a_resent"):
        server.upload(f"outbox/{name}.xml", "wagons 1")
        server.upload(f"outbox/{name}.xml.done", "")
        _, tasks = run_dag(PARTNER_A)
    assert (tasks["transfer"], tasks["register_files"]) == ("success", "skipped")
    assert tasks["archive_remote"] == "success"
    assert all(path.startswith("outbox/archive/") for path in server.files)
    assert warehouse("SELECT count(*) FROM ops.file_registry") == [(1,)]
    assert warehouse("SELECT remote_path, duplicate FROM ops.file_receipt ORDER BY 1") == [
        ("outbox/a.xml", False),
        ("outbox/a_resent.xml", True),
    ]


def test_an_empty_server_is_a_quiet_run(run_dag, server, warehouse):
    # What a soft-failing sensor does when its time is up
    with mock.patch.object(RemoteFilesSensor, "execute", side_effect=AirflowSkipException("empty")):
        state, tasks = run_dag(PARTNER_A)
    assert (state, set(tasks.values())) == ("success", {"skipped"})
    assert warehouse("SELECT count(*) FROM ops.file_receipt") == [(0,)]


def test_every_source_has_its_dag_and_pool(dagbag):
    generated = {dag_id: dag for dag_id, dag in dagbag.dags.items() if dag_id.startswith("ry04")}
    assert set(generated) == {PARTNER_A, PARTNER_B, "ry04_receiving__sftp_infra_manager"}
    for dag_id, dag in generated.items():
        assert dag.get_task("transfer").pool == dag_id.split("__")[1]
        assert dag.get_task("wait_for_files").soft_fail is True


def test_a_file_that_changes_while_we_read_it_is_left_for_the_next_run(
    run_dag, server, warehouse, monkeypatch
):
    """Half of the old content and half of the new one could look like a complete file."""
    for name in ("a", "b"):
        server.upload(f"outbox/{name}.xml", f"wagons {name}")
        server.upload(f"outbox/{name}.xml.done", "")
    read = server.read

    def replaced_meanwhile(path, sink):
        if path == "outbox/a.xml":
            server.upload(path, "wagons a, and more", modified="2026-03-27T11:00:00+00:00")
        read(path, sink)

    monkeypatch.setattr(server, "read", replaced_meanwhile)
    state, tasks = run_dag(PARTNER_A)
    assert (state, tasks["archive_remote"]) == ("success", "success")
    assert warehouse("SELECT remote_path FROM ops.file_receipt") == [("outbox/b.xml",)]
    # Neither received nor hidden in the archive
    assert {"outbox/a.xml", "outbox/a.xml.done"} <= set(server.files)

    monkeypatch.setattr(server, "read", read)
    assert run_dag(PARTNER_A)[1]["register_files"] == "success"
    assert warehouse("SELECT count(*) FROM ops.file_receipt") == [(2,)]
    assert all(path.startswith("outbox/archive/") for path in server.files)


def test_a_file_that_is_replaced_before_it_is_archived_stays(run_dag, server, warehouse, s3):
    server.upload("outbox/a.xml", "wagons 1")
    server.upload("outbox/a.xml.done", "")
    store = s3.load_string

    def replaced_afterwards(text, key, bucket, replace=False):
        """The waybill is the last thing that `transfer` writes."""
        store(text, key, bucket, replace)
        server.upload("outbox/a.xml", "wagons 2", modified="2026-03-27T11:00:00+00:00")

    s3.load_string = replaced_afterwards
    run_dag(PARTNER_A)
    assert "outbox/a.xml" in server.files
    s3.load_string = store
    run_dag(PARTNER_A)
    assert warehouse("SELECT count(*) FROM ops.file_registry") == [(2,)]


def test_clearing_the_outbox_twice_is_harmless(server):
    """After a crash in the middle, the marker or the file may be gone already."""
    [source] = [s for s in sources.load(DAGS / "config/sources.yaml") if s.name == "ftp_partner_a"]
    server.upload("outbox/a.xml", "wagons 1")
    server.upload("outbox/b.xml", "wagons 2")
    server.upload("outbox/b.xml.done", "")
    listed = [f.as_dict() for f in server.list("outbox") if not f.name.endswith(".done")]
    assert receiving.archive(source, listed, date(2026, 3, 27)) == 2
    assert receiving.archive(source, listed, date(2026, 3, 27)) == 0
    assert all(path.startswith("outbox/archive/2026/03/27/") for path in server.files)
