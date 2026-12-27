"""Services die while they are needed. Afterwards the lake has to look as if nothing had happened.

The golden scenario with the worst fault profile. Every test breaks one thing in the middle of the
work that needs it, repairs it, and waits. Nobody helps the platform in any other way. In the end,
lake_vs_truth.scala compares the tables with the truth.
"""

import hashlib
import json
import os
import time

import boto3
import pytest

from containers import DOWN_FOR_S, Yard, wait_for
from journey import (
    DAYS,
    FOLLOWERS,
    RECEIVING,
    broken_files,
    quarantined_files,
    succeed,
    wait_until_quiet,
    wait_until_sorted,
    watermark,
)


@pytest.fixture(scope="module")
def yard() -> Yard:
    return Yard()


@pytest.fixture(scope="module")
def harsh_weekend(airflow) -> dict:
    """Published and not yet received. Only the tests start what they want to disturb."""
    airflow.pause_when_idle([*RECEIVING, "ry11_train_running_stream", "ry13_delay_attribution_otp"])
    succeed(airflow, "ry03_scenario_dispatcher", fault_profile="harsh")
    succeed(airflow, "ry02_reference_data")


def start(airflow, dag_id: str, **conf) -> str:
    airflow.pause(dag_id, False)
    order = {"logical_date": None, "conf": conf}
    return airflow.call("POST", f"dags/{dag_id}/dagRuns", json=order)["dag_run_id"]


def finish(airflow, dag_id: str, run_id: str, timeout: int = 1800) -> list[dict]:
    """Wait for the run and expect success. Returns all attempts of all its tasks."""
    path = f"dags/{dag_id}/dagRuns/{run_id}"
    wait_for(
        lambda: airflow.call("GET", path)["state"] in ("success", "failed"),
        f"{run_id} does not end",
        timeout,
        every=2,
    )
    tasks = airflow.call("GET", f"{path}/taskInstances")["task_instances"]
    states = {task["task_id"]: (task["state"], task["try_number"]) for task in tasks}
    assert airflow.call("GET", path)["state"] == "success", states
    return tasks


def exit_codes(warehouse, job: str) -> list[int]:
    warehouse.execute(
        "SELECT exit_code FROM ops.job_runs WHERE job = %s ORDER BY finished_at", (job,)
    )
    return [code for (code,) in warehouse.fetchall()]


def test_the_ftp_server_dies_in_the_middle_of_a_transfer(harsh_weekend, airflow, warehouse, yard):
    """Partner B, because its 300 files take longest and stay on the server."""
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_URL"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )

    def landed() -> list[dict]:
        pages = s3.get_paginator("list_objects_v2").paginate(
            Bucket="railyard-landing", Prefix="inbox/source=ftp_partner_b/"
        )
        return [file for page in pages for file in page.get("Contents", [])]

    dag_id = "ry04_receiving__ftp_partner_b"
    run_id = start(airflow, dag_id)
    wait_for(lambda: len(landed()) >= 20, "nothing arrives", 120, every=0.1)
    with yard.without("ftp"):
        before = len(landed())
    tasks = finish(airflow, dag_id, run_id)

    transfers = [task for task in tasks if task["task_id"] == "transfer"]
    assert max(task["try_number"] for task in transfers) > 1, "the server died too late"
    assert before < len(landed())
    # Every file is what its name says: no half files.
    for file in landed():
        name = file["Key"].rsplit("/", 1)[-1]
        body = s3.get_object(Bucket="railyard-landing", Key=file["Key"])["Body"].read()
        assert hashlib.sha256(body).hexdigest() == name.split("__")[0], name
    # And every file is in the books once.
    warehouse.execute(
        "SELECT count(*), count(DISTINCT remote_path) FROM ops.file_receipt WHERE source = %s",
        ("ftp_partner_b",),
    )
    receipts, files = warehouse.fetchone()
    assert receipts == files > 300


def test_a_job_is_shot_while_it_writes(harsh_weekend, warehouse, yard):
    """What the kernel does to a container that takes too much memory."""
    job = "wagon-events-silver"
    container = yard.wait_for_job(job)
    # Long enough to be in the middle of its work, which begins after about five seconds
    time.sleep(10)
    container.kill()
    wait_for(lambda: 0 in exit_codes(warehouse, job), f"{job} was not repeated", 400)
    assert 137 in exit_codes(warehouse, job)


def test_the_object_store_dies_under_a_running_job(harsh_weekend, airflow, warehouse, yard):
    start(airflow, "ry04_receiving__sftp_infra_manager")
    yard.wait_for_job("bronze-load")
    time.sleep(5)
    with yard.without("seaweedfs"):
        pass
    wait_until_sorted(warehouse)


def test_the_warehouse_dies_under_a_running_job(harsh_weekend, airflow, new_warehouse, yard):
    """It holds the catalog of the lake and the books of the yard, so everything stops."""
    start(airflow, "ry04_receiving__ftp_partner_a")
    yard.wait_for_job("wagon-events-silver")
    time.sleep(8)
    with yard.without("warehouse-postgres"):
        pass
    with new_warehouse() as warehouse:
        wait_until_sorted(warehouse)


def test_kafka_dies_while_it_is_read(harsh_weekend, airflow, new_warehouse, kafka, yard):
    dag_id = "ry11_train_running_stream"
    run_id = start(airflow, dag_id)
    yard.wait_for_job("train-running-stream")
    time.sleep(4)
    with yard.without("kafka"):
        pass
    finish(airflow, dag_id, run_id)
    with new_warehouse() as warehouse:
        read = watermark(warehouse, "ry11_train_running")["next_offsets"]
    assert sum(read.values()) == kafka.messages("train-running.v1")


def test_the_scheduler_dies_and_leaves_a_job_behind(harsh_weekend, airflow, new_warehouse, yard):
    """The container goes on without anybody who waits for it. As soon as the scheduler is back,
    it starts the next attempt, which must not write to the same tables at the same time."""
    dag_id = "ry13_delay_attribution_otp"
    airflow.pause("ry13_delay_attribution_otp", False)
    wait_until_quiet(airflow)
    run_id = start(airflow, dag_id, dates=DAYS)
    orphan = yard.wait_for_job("delay-attribution-gold")
    with yard.without("airflow-scheduler"):
        assert yard.job("delay-attribution-gold").id == orphan.id
    tasks = finish(airflow, dag_id, run_id, timeout=1200)
    assert max(task["try_number"] for task in tasks) > 1
    task = f"{yard.project}_jobs/{dag_id}/{run_id}/attribution.attribute_delays"
    left_behind = yard.find(label=f"railyard.task={task}")
    assert left_behind == []


def test_airflows_own_database_hangs(harsh_weekend, airflow, yard):
    """Not dead, just silent, which is worse: nobody gets an error."""
    dag_id = "ry12_yard_dwell_mart"
    run_id = start(airflow, dag_id, dates=DAYS)
    yard.wait_for_job("yard-dwell-gold")
    database = yard.service("airflow-postgres")
    database.pause()
    try:
        time.sleep(2 * DOWN_FOR_S)
    finally:
        database.unpause()
    finish(airflow, dag_id, run_id)


def test_nothing_is_lost_and_nothing_is_there_twice(harsh_weekend, airflow, new_warehouse):
    """The rest of the way, undisturbed. The lake check looks at every row."""
    succeed(airflow, "ry10_wagon_fleet_scd2", reconcile=True)
    wait_until_quiet(airflow)
    for dag_id in ("ry12_yard_dwell_mart", "ry13_delay_attribution_otp"):
        succeed(airflow, dag_id, dates=DAYS)
    with new_warehouse() as warehouse:
        assert quarantined_files(warehouse) == broken_files("dst_weekend")
        warehouse.execute("SELECT status, count(*) FROM ops.file_registry GROUP BY 1")
        assert set(dict(warehouse.fetchall())) == {"PARSED", "QUARANTINED"}


def test_no_run_was_given_up(harsh_weekend, airflow):
    """Retries were enough for all of it."""
    failed = airflow.call("GET", "dags/~/dagRuns", params={"state": "failed", "limit": 100})
    disturbed = [*RECEIVING, *FOLLOWERS, "ry10_wagon_fleet_scd2", "ry11_train_running_stream"]
    runs = [run["dag_run_id"] for run in failed["dag_runs"] if run["dag_id"] in disturbed]
    assert runs == [], json.dumps(runs)
