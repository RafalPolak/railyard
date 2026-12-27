import json
import re
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
from airflow.providers.docker.exceptions import (
    DockerContainerFailedException,
    DockerContainerFailedSkipException,
)
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import Asset
from airflow.sdk.exceptions import AirflowException, AirflowFailException
from docker.errors import APIError

from railyard_airflow import jobs
from railyard_airflow.operators import job
from railyard_airflow.operators.job import RailyardJobOperator

OK = '{"status":"OK","job":"bronze-load","rows_in":3,"rows_out":2,"rows_rejected":1}'
FAILED_CHECK = {
    "dataset": "silver.t",
    "check": "unique",
    "severity": "BLOCKING",
    "passed": False,
    "observed": "2 of 9 rows",
    "expected": "0 rows",
}
DQ_FAILED = json.dumps(
    {"status": "DQ_FAILED", "dq": {"results": [FAILED_CHECK, FAILED_CHECK | {"passed": True}]}}
)
CONTEXT = {
    "ti": SimpleNamespace(dag_id="d", run_id="r", task_id="g.t", try_number=2, map_index=-1),
    "dag_run": SimpleNamespace(run_after=datetime(2026, 3, 30, 6, 0, tzinfo=UTC)),
}


@pytest.fixture(autouse=True)
def connections(monkeypatch):
    postgres = "postgresql://{0}:{0}-secret@warehouse-postgres:5432/{1}"
    monkeypatch.setenv("AIRFLOW_CONN_LAKE_CATALOG", postgres.format("iceberg", "iceberg_catalog"))
    monkeypatch.setenv("AIRFLOW_CONN_WAREHOUSE", postgres.format("warehouse", "warehouse"))
    store = {"endpoint_url": "http://seaweedfs:8333", "region_name": "us-east-1"}
    monkeypatch.setenv("AIRFLOW_CONN_LEGACY_TMS", postgres.format("tms", "tms"))
    kafka = {"conn_type": "kafka", "extra": {"bootstrap.servers": "kafka:9092"}}
    monkeypatch.setenv("AIRFLOW_CONN_KAFKA_DEFAULT", json.dumps(kafka))
    monkeypatch.setenv(
        "AIRFLOW_CONN_OBJECT_STORE",
        json.dumps({"conn_type": "aws", "login": "key", "password": "s3-secret", "extra": store}),
    )


@pytest.fixture(autouse=True)
def docker_client():
    with mock.patch.object(DockerOperator, "cli", new_callable=mock.PropertyMock) as base:
        base.return_value.containers.return_value = []
        yield base.return_value


def operator(**kwargs):
    return RailyardJobOperator(
        task_id="t",
        job="bronze-load",
        image_name="spark-jobs",
        params_for_job={"work": "s3://x"},
        **kwargs,
    )


def run(outcome, **kwargs):
    """Runs the operator with a container that prints lines or fails."""
    raises = isinstance(outcome, Exception)
    behaviour = {"side_effect": outcome} if raises else {"return_value": outcome}
    task = operator(**kwargs)
    with (
        mock.patch.object(DockerOperator, "execute", **behaviour),
        mock.patch.object(job, "Registry") as registry,
    ):
        try:
            result = task.execute(CONTEXT)
        except Exception as error:
            result = error
    return task, result, registry.return_value.save_job_run


def test_the_job_gets_its_orders_and_secrets_separately():
    task, result, booked = run(["starting", OK, "a late word from Spark"])
    assert task.command == [
        "bronze-load",
        *("--run-id", "d/r/g.t/2"),
        *("--as-of", "2026-03-30T06:00:00Z"),
        *("--params", '{"work": "s3://x"}'),
    ]
    secrets = task._private_environment
    assert (
        secrets["LAKE_CATALOG_URI"] == "jdbc:postgresql://warehouse-postgres:5432/iceberg_catalog"
    )
    assert secrets["LAKE_CATALOG_PASSWORD"] == "iceberg-secret"
    assert secrets["AWS_SECRET_ACCESS_KEY"] == "s3-secret"
    assert secrets["LAKE_S3_ENDPOINT"] == "http://seaweedfs:8333"
    assert "secret" not in str(task.command) + str(task.environment)
    assert result["rows_out"] == 2
    booked.assert_called_once_with("d/r/g.t/2", "bronze-load", 0, json.loads(OK))


def test_every_mapped_task_is_booked_for_itself(monkeypatch):
    ti = SimpleNamespace(**{**vars(CONTEXT["ti"]), "map_index": 3})
    monkeypatch.setitem(CONTEXT, "ti", ti)
    task, _, booked = run([OK])
    assert booked.call_args.args[0] == "d/r/g.t[3]/2"
    assert "d/r/g.t[3]/2" in task.command


def test_only_a_job_that_reads_a_source_gets_its_secrets():
    assert not [
        name for name in run([OK])[0]._private_environment if name.startswith(("TMS", "KAFKA"))
    ]
    fleet = run([OK], source="legacy_tms")[0]._private_environment
    assert fleet["TMS_JDBC_URL"] == "jdbc:postgresql://warehouse-postgres:5432/tms"
    assert fleet["TMS_PASSWORD"] == "tms-secret"
    assert (
        run([OK], source="kafka_default")[0]._private_environment["KAFKA_BOOTSTRAP"] == "kafka:9092"
    )
    assert isinstance(run([OK], source="ftp_partner_a")[1], Exception)


def test_whoever_listens_to_an_asset_learns_which_days_have_changed(monkeypatch):
    asset = Asset(name="gold.x", uri="s3://x")
    events = {asset: SimpleNamespace(extra=None)}
    monkeypatch.setitem(CONTEXT, "outlet_events", events)
    run(['{"status":"OK","affected_dates":["2026-03-27"]}'], outlets=[asset])
    assert events[asset].extra == {"affected_dates": ["2026-03-27"]}


@pytest.mark.parametrize(
    ("outcome", "end"),
    [
        ([OK], "COMPLETE"),
        (DockerContainerFailedSkipException("Skipping."), "ABORT"),
        (DockerContainerFailedException("{'StatusCode': 20}", logs=[DQ_FAILED]), "FAIL"),
    ],
)
def test_every_start_has_an_end_in_the_lineage(outcome, end):
    with mock.patch.object(job.lineage, "report") as report:
        run(outcome)
    assert [call.args[:2] for call in report.call_args_list] == [
        ("START", "d/r/g.t/2"),
        (end, "d/r/g.t/2"),
    ]


def test_the_result_is_found_in_any_kind_of_output():
    assert job.last_result([b"x\n" + OK.encode() + b"\ny"])["rows_in"] == 3
    assert job.last_result(["{not json", '{"other": 1}']) is None
    assert job.last_result([]) is None


def test_a_job_without_a_result_has_failed():
    _, error, booked = run(["done, I think"])
    assert isinstance(error, AirflowException)
    assert "without a result line" in str(error)
    booked.assert_not_called()


@pytest.mark.parametrize(
    ("code", "logs", "expected", "message"),
    [
        (20, [DQ_FAILED], AirflowFailException, "silver.t unique: 2 of 9 rows, expected 0 rows"),
        (30, None, AirflowFailException, "breaks its contract"),
        (1, ["boom"], AirflowException, "exit code 1"),
        (137, [], AirflowException, "exit code 137"),
    ],
)
def test_exit_codes_decide_whether_a_retry_makes_sense(code, logs, expected, message):
    failure = DockerContainerFailedException(
        f"Docker container failed: {{'StatusCode': {code}}}", logs=logs
    )
    _, error, booked = run(failure)
    assert type(error) is expected
    assert message in str(error)
    assert booked.call_args.args[:3] == ("d/r/g.t/2", "bronze-load", code)


def test_nothing_to_do_is_booked_and_skipped():
    _, error, booked = run(DockerContainerFailedSkipException("Skipping."))
    assert isinstance(error, DockerContainerFailedSkipException)
    assert booked.call_args.args[2] == 10


def test_a_failure_without_a_code_counts_as_1():
    assert job.exit_code(RuntimeError("the daemon is gone")) == 1


def test_defaults_that_the_platform_relies_on(monkeypatch):
    monkeypatch.setenv("RAILYARD_JOB_IMAGE_TAG", "abc123")
    monkeypatch.setenv("RAILYARD_DOCKER_NETWORK", "ci_platform")
    task = operator()
    assert task.image == "railyard/spark-jobs:abc123"
    assert (task.network_mode, task.mount_tmp_dir, task.auto_remove) == (
        "ci_platform",
        False,
        "force",
    )
    assert "params_for_job" in task.template_fields


def test_a_new_attempt_removes_the_container_of_the_one_before(docker_client, monkeypatch):
    monkeypatch.setenv("RAILYARD_DOCKER_NETWORK", "here_jobs")
    docker_client.containers.return_value = [{"Id": "still running"}, {"Id": "just gone"}]
    docker_client.remove_container.side_effect = [None, APIError("no such container")]
    task, result, _ = run([OK])
    assert result["status"] == "OK"
    docker_client.containers.assert_called_once_with(
        all=True, filters={"label": "railyard.task=here_jobs/d/r/g.t"}
    )
    assert docker_client.remove_container.mock_calls == [
        mock.call("still running", force=True),
        mock.call("just gone", force=True),
    ]
    # The same run of another stack on this machine has another label, and is left alone.
    assert task.labels == {"railyard.task": "here_jobs/d/r/g.t"}


def test_the_container_gets_no_rights_that_it_does_not_need(docker_client):
    plain = docker_client.create_host_config
    operator(mem_limit="3g").cli.create_host_config(mem_limit="3g")
    plain.assert_called_once_with(
        mem_limit="3g",
        cap_drop=["ALL"],
        security_opt=["no-new-privileges:true"],
        pids_limit=2048,
    )


def test_every_task_that_runs_a_job_says_what_the_job_does():
    assert operator().doc_md == jobs.WHAT_IT_DOES["bronze-load"]
    with pytest.raises(KeyError, match="bronze-laod"):
        RailyardJobOperator(task_id="t", job="bronze-laod", image_name="x", params_for_job={})


def test_the_jobs_are_those_that_exist():
    """In Java they are commands of the CLI, in Scala objects with a name."""
    jvm = Path(__file__).parents[3] / "jvm"
    cli = (jvm / "ingest-cli/src/main/java/io/railyard/ingest/Main.java").read_text("utf-8")
    spark = (jvm / "spark-jobs/src/main/scala").rglob("*.scala")
    names = set(re.findall(r'@Command\(name = "([a-z]+)"', cli))
    for path in spark:
        names |= set(re.findall(r'override val name = "([a-z0-9-]+)"', path.read_text("utf-8")))
    assert set(jobs.WHAT_IT_DOES) == names


def test_jobs_write_their_logs_as_the_platform_wants_them(monkeypatch):
    assert run([OK])[0]._private_environment["RAILYARD_LOG_FORMAT"] == "text"
    monkeypatch.setenv("RAILYARD_LOG_FORMAT", "json")
    assert run([OK])[0]._private_environment["RAILYARD_LOG_FORMAT"] == "json"
