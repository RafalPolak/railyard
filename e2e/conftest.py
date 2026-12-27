"""Clients for the running stack. Everything goes through public interfaces, as a user would."""

import io
import os
import time
from collections import Counter
from contextlib import contextmanager

import psycopg2
import pytest
import requests

TERMINAL = {"success", "failed"}


class Airflow:
    """Just enough of the REST API v2 to run a DAG and look at the result."""

    def __init__(self) -> None:
        self.url = os.environ["AIRFLOW_URL"]
        self.http = requests.Session()
        token = self.http.post(
            f"{self.url}/auth/token",
            json={"username": "admin", "password": os.environ["AIRFLOW_ADMIN_PASSWORD"]},
            timeout=10,
        )
        token.raise_for_status()
        self.http.headers["Authorization"] = f"Bearer {token.json()['access_token']}"

    def call(self, method: str, path: str, **kwargs) -> dict:
        response = self.http.request(method, f"{self.url}/api/v2/{path}", timeout=10, **kwargs)
        response.raise_for_status()
        return response.json()

    def run(
        self, dag_id: str, timeout: int = 120, **conf: object
    ) -> tuple[str, str, dict[str, str]]:
        """Trigger the DAG, wait for it, and return (run id, run state, state per task)."""
        order = {"logical_date": None, "conf": conf}
        run_id = self.call("POST", f"dags/{dag_id}/dagRuns", json=order)["dag_run_id"]
        path = f"dags/{dag_id}/dagRuns/{run_id}"
        deadline = time.monotonic() + timeout
        while (state := self.call("GET", path)["state"]) not in TERMINAL:
            assert time.monotonic() < deadline, f"{run_id} still {state} after {timeout}s"
            time.sleep(1)
        tasks = self.call("GET", f"{path}/taskInstances")["task_instances"]
        return run_id, state, {task["task_id"]: task["state"] for task in tasks}

    def backfill(self, dag_id: str, first: str, last: str, timeout: int = 2400) -> None:
        window = {"from_date": first, "to_date": last}
        order = {
            "dag_id": dag_id,
            "max_active_runs": 3,
            "reprocess_behavior": "completed",
            **window,
        }
        backfill = self.call("POST", "backfills", json=order)["id"]
        deadline = time.monotonic() + timeout
        while self.call("GET", f"backfills/{backfill}")["completed_at"] is None:
            assert time.monotonic() < deadline, "the backfill does not end"
            time.sleep(3)

    def pause(self, dag_id: str, paused: bool) -> None:
        self.call("PATCH", f"dags/{dag_id}", json={"is_paused": paused})

    def idle(self, dag_ids: list[str]) -> bool:
        return not any(
            self.call("GET", f"dags/{dag_id}/dagRuns", params={"state": state})["total_entries"]
            for dag_id in dag_ids
            for state in ("running", "queued")
        )

    def wait_until_idle(self, dag_ids: list[str], timeout: int = 600) -> None:
        deadline = time.monotonic() + timeout
        while not self.idle(dag_ids):
            assert time.monotonic() < deadline, f"{dag_ids} still busy after {timeout}s"
            time.sleep(3)

    def pause_when_idle(self, dag_ids: list[str], timeout: int = 180) -> None:
        """A paused DAG does not finish its runs either, so wait for the right moment."""
        deadline = time.monotonic() + timeout
        while True:
            if self.idle(dag_ids):
                for dag_id in dag_ids:
                    self.pause(dag_id, True)
                if self.idle(dag_ids):
                    return
                for dag_id in dag_ids:  # a run has started in between
                    self.pause(dag_id, False)
            assert time.monotonic() < deadline, f"{dag_ids} still busy after {timeout}s"
            time.sleep(1)


@pytest.fixture(scope="session")
def airflow() -> Airflow:
    return Airflow()


@contextmanager
def _cursor(dsn: str):
    connection = psycopg2.connect(dsn)
    connection.autocommit = True
    with connection.cursor() as cursor:
        yield cursor
    connection.close()


@pytest.fixture
def warehouse():
    with _cursor(os.environ["WAREHOUSE_DSN"]) as cursor:
        yield cursor


@pytest.fixture
def new_warehouse():
    """A new connection whenever it is called, for tests that the old one would not survive."""
    return lambda: _cursor(os.environ["WAREHOUSE_DSN"])


@pytest.fixture
def fleet_database():
    with _cursor(os.environ["LEGACY_TMS_DSN"]) as cursor:
        yield cursor


class Kafka:
    """Sends messages, and counts them by their offsets without consuming anything."""

    def __init__(self) -> None:
        from confluent_kafka import Consumer

        self.consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "e2e"})

    def messages(self, topic: str) -> int:
        from confluent_kafka import TopicPartition

        partitions = self.consumer.list_topics(topic, timeout=10).topics[topic].partitions
        offsets = [
            self.consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            for p in partitions
        ]
        return sum(high for _, high in offsets)

    def send(self, topic: str, value: bytes, schema_version: int, times: int = 1) -> None:
        from confluent_kafka import Producer

        producer = Producer({"bootstrap.servers": "kafka:9092"})
        for _ in range(times):
            producer.produce(topic, value, headers={"schema-version": str(schema_version)})
        assert producer.flush(10) == 0

    def read(self, topic: str) -> list[tuple[bytes, dict[str, str]]]:
        """Value and headers of every message, partition by partition."""
        from confluent_kafka import OFFSET_BEGINNING, TopicPartition

        partitions = self.consumer.list_topics(topic, timeout=10).topics[topic].partitions
        self.consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions])
        found, expected = [], self.messages(topic)
        while len(found) < expected:
            batch = self.consumer.consume(expected - len(found), timeout=20)
            assert batch, f"{topic}: {len(found)} of {expected} messages"
            for message in batch:
                headers = {key: value.decode() for key, value in message.headers() or []}
                found.append((message.value(), headers))
        self.consumer.unassign()
        return found

    def versions(self, topic: str) -> Counter:
        return Counter(headers["schema-version"] for _, headers in self.read(topic))

    def last(self, topic: str) -> tuple[bytes, dict[str, str]]:
        return self.read(topic)[-1]


@pytest.fixture(scope="session")
def kafka() -> Kafka:
    return Kafka()


def read_ftp(user: str, password_setting: str, paths: list[str]) -> dict[str, bytes]:
    from ftplib import FTP

    found = {}
    with FTP("ftp", user, os.environ[password_setting], timeout=20) as ftp:
        for path in paths:
            buffer = io.BytesIO()
            ftp.retrbinary(f"RETR {path}", buffer.write)
            found[path] = buffer.getvalue()
    return found


def read_sftp(
    paths: list[str], user: str = "infra_manager", setting: str = "SFTP_INFRA_MANAGER_PASSWORD"
) -> dict[str, bytes]:
    import paramiko

    with paramiko.SSHClient() as ssh:
        ssh.load_host_keys("/known-hosts/known_hosts")
        ssh.connect("sftp", username=user, password=os.environ[setting])
        sftp = ssh.open_sftp()
        return {path: sftp.open(path).read() for path in paths}


def read_s3(bucket: str, keys: list[str]) -> dict[str, bytes]:
    import boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_URL"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )
    return {key: s3.get_object(Bucket=bucket, Key=key)["Body"].read() for key in keys}


@pytest.fixture
def broken_weather_api():
    """The weather API answers 503 for the duration of one test."""
    mappings = f"{os.environ['WIREMOCK_URL']}/__admin/mappings"
    stub = requests.post(
        mappings,
        json={
            "priority": 1,
            "request": {"method": "GET", "urlPath": "/v1/forecast"},
            "response": {"status": 503},
        },
        timeout=10,
    ).json()
    yield
    requests.delete(f"{mappings}/{stub['id']}", timeout=10).raise_for_status()


def mails(subject: str) -> list[dict]:
    response = requests.get(
        f"{os.environ['MAILPIT_URL']}/api/v1/search",
        params={"query": f'subject:"{subject}"'},
        timeout=10,
    )
    response.raise_for_status()
    return response.json()["messages"]
