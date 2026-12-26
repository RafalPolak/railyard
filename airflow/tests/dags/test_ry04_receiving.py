"""ry04: whole DAGs, with a fake partner server and a real Postgres."""

import hashlib
import json
import re
from unittest import mock

from airflow.sdk.exceptions import AirflowSkipException

from railyard_airflow.operators.remote_files import RemoteFilesSensor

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
