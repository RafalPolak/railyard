"""The way of a simulated scenario through the platform, step by step. Shared by all suites."""

import csv
import io
import time
from collections.abc import Iterable

from conftest import Airflow, read_s3

DAYS = ["2026-03-27", "2026-03-28", "2026-03-29"]
#: What the simulator calls a server, and what we call it
SOURCES = {"ftp_a": "ftp_partner_a", "ftp_b": "ftp_partner_b", "sftp": "sftp_infra_manager"}
RECEIVING = [f"ry04_receiving__{source}" for source in SOURCES.values()]
#: Everything that starts by itself when files have arrived
FOLLOWERS = [
    "ry05_hump_router",
    "ry06_timetable_ingest",
    "ry07_wagon_events_ingest",
    "ry08_delay_reports",
    "ry12_yard_dwell_mart",
    "ry13_delay_attribution_otp",
]


def succeed(airflow: Airflow, dag_id: str, timeout: int = 1800, **conf) -> dict[str, str]:
    """Run the DAG. Returns the state of each task."""
    run_id, state, tasks = airflow.run(dag_id, timeout=timeout, **conf)
    assert state == "success", (run_id, tasks)
    return tasks


def receive(airflow: Airflow, dag_ids: Iterable[str] = RECEIVING) -> None:
    for dag_id in dag_ids:
        succeed(airflow, dag_id, timeout=300)


def wait_until_sorted(warehouse, timeout: int = 1800) -> None:
    """Until every file is in silver or in quarantine."""
    waiting = "SELECT count(*) FROM ops.file_registry WHERE status IN ('RECEIVED', 'CLASSIFIED')"
    deadline = time.monotonic() + timeout
    while True:
        warehouse.execute(waiting)
        [count] = warehouse.fetchone()
        if count == 0:
            return
        assert time.monotonic() < deadline, f"{count} files are still waiting"
        time.sleep(3)


def wait_until_quiet(airflow: Airflow, timeout: int = 1800) -> None:
    """Until no file event is on its way any more. An event takes a moment to become a run."""
    deadline = time.monotonic() + timeout
    calm = 0
    while calm < 5:
        assert time.monotonic() < deadline, "the platform does not come to rest"
        calm = calm + 1 if airflow.idle(FOLLOWERS) else 0
        time.sleep(2)


def travel(airflow: Airflow, warehouse) -> None:
    """From the partners' servers to the marts, for everything that was published."""
    succeed(airflow, "ry02_reference_data")
    receive(airflow)
    wait_until_sorted(warehouse)
    # With the look for wagons that are gone, which is usually for Sundays: a scheduled run may have
    # read the database while the simulator was still writing, and some wagons are scrapped later.
    succeed(airflow, "ry10_wagon_fleet_scd2", reconcile=True)
    succeed(airflow, "ry11_train_running_stream")
    wait_until_quiet(airflow)


def truth(scenario: str, name: str) -> list[dict[str, str]]:
    path = f"{scenario}/{name}.csv"
    return list(csv.DictReader(io.StringIO(read_s3("railyard-truth", [path])[path].decode())))


def broken_files(scenario: str) -> set[tuple[str, str]]:
    """Source and path of the files that the simulator has spoiled on purpose."""
    faults = truth(scenario, "faults")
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


def quarantined_files(warehouse) -> set[tuple[str, str]]:
    """Source and path of every refused file, without those that were only sent once more."""
    warehouse.execute(
        "SELECT DISTINCT receipt.source, receipt.remote_path FROM ops.file_receipt AS receipt "
        "JOIN ops.file_registry AS file USING (sha256) WHERE file.status = 'QUARANTINED'"
    )
    return {(source, path) for source, path in warehouse.fetchall() if "_resent" not in path}


def watermark(warehouse, pipeline: str) -> dict:
    warehouse.execute("SELECT value FROM ops.watermarks WHERE pipeline = %s", (pipeline,))
    row = warehouse.fetchone()
    return row[0] if row else {}
