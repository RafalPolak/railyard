"""Fakes for DAGs that talk to partners and start containers. The database is a real Postgres."""

import hashlib
import json
from contextlib import contextmanager
from unittest import mock

import pytest
from airflow.providers.docker.exceptions import (
    DockerContainerFailedException,
    DockerContainerFailedSkipException,
)
from airflow.providers.docker.operators.docker import DockerOperator

from railyard_airflow.hooks import remote
from railyard_airflow.logic.completeness import RemoteFile

#: What every silver job reports as changed.
DATES = ["2026-03-27", "2026-03-28"]


class PartnerServer:
    """Path to content and time of change."""

    def __init__(self):
        self.files = {}

    def upload(self, path, text, modified="2026-03-27T10:00:00+00:00"):
        self.files[path] = (text.encode(), modified)

    def list(self, directory):
        return [
            RemoteFile(path, len(content), modified)
            for path, (content, modified) in self.files.items()
            if path.rpartition("/")[0] == directory
        ]

    def read(self, path, sink):
        sink(self.files[path][0])

    def move(self, path, directory):
        self.files[f"{directory}/{path.rpartition('/')[2]}"] = self.files.pop(path)

    def delete(self, path):
        del self.files[path]

    def write(self, path, file):
        self.upload(path, file.read().decode("latin-1"))


@pytest.fixture
def server(monkeypatch):
    partner = PartnerServer()

    @contextmanager
    def connect(_):
        yield partner

    monkeypatch.setattr(remote, "connect", connect)
    monkeypatch.setattr("railyard_airflow.triggers.stable_files.asyncio.sleep", _no_sleep)
    return partner


async def _no_sleep(_):
    pass


class Containers:
    """Plays the jobs. The first word of a file says what it is: wagons, trains, delays or junk."""

    def __init__(self, s3):
        self.s3 = s3
        self.runs = []
        self.failing = None
        #: Jobs that find nothing to do, and what jobs report beyond the usual.
        self.idle = set()
        self.reports = {}

    def execute(self, operator, context):
        name, params = operator.command[0], json.loads(operator.command[-1])
        self.runs.append((name, params))
        if name == self.failing:
            raise DockerContainerFailedException(
                "Docker container failed: {'StatusCode': 20}", logs=[]
            )
        if name in self.idle:
            raise DockerContainerFailedSkipException("Docker container returned exit code 10.")
        result = {"status": "OK", "job": name, "rows_in": 1, "rows_out": 1}
        if name in ("classify", "validate"):
            result["counts"] = self.check(name, params)
        else:
            result["affected_dates"] = DATES
        result |= self.reports.get(name, {})
        return ["log line", json.dumps(result)]

    def check(self, name, params):
        prefix = "s3://railyard-landing/"
        work = json.loads(self.s3.objects[params["work"].removeprefix(prefix)])
        counts = {}
        for file in work["files"]:
            text = self.s3.objects[file["uri"].removeprefix(prefix)].decode()
            domain = {
                "wagons": "wagon_events",
                "trains": "timetables",
                "delays": "delay_reports",
            }.get(text.split()[0])
            if domain is None or (name == "validate" and "truncated" in text):
                file |= {"reason": "TRUNCATED" if domain else "UNRECOGNISED", "detail": text}
            else:
                file |= {"domain": domain, "format": "taf_xml", "schema_version": "1.0"}
            outcome = "rejected" if "reason" in file else domain
            counts[outcome] = counts.get(outcome, 0) + 1
        self.s3.objects[params["out"].removeprefix(prefix)] = json.dumps(work).encode()
        return counts


@pytest.fixture
def containers(s3):
    fake = Containers(s3)
    with (
        mock.patch.object(DockerOperator, "execute", autospec=True, side_effect=fake.execute),
        mock.patch.object(DockerOperator, "cli", new_callable=mock.PropertyMock) as client,
        mock.patch("railyard_airflow.operators.job.job_environment", return_value={}),
        mock.patch("railyard_airflow.operators.job.source_environment", return_value={}),
    ):
        client.return_value.containers.return_value = []
        yield fake


@pytest.fixture
def mails():
    with mock.patch("airflow.providers.smtp.hooks.smtp.SmtpHook") as hook:
        yield hook.return_value.__enter__.return_value.send_email_smtp


@pytest.fixture
def run_dag(metadata_db, dagbag, warehouse, s3, containers, mails):
    def run(dag_id, **test_options):
        """State of the run, and per task its state(s): mapped tasks have several instances."""
        dag_run = dagbag.dags[dag_id].test(**test_options)
        states = {}
        for ti in dag_run.get_task_instances():
            states.setdefault(ti.task_id.split(".")[-1], set()).add(str(ti.state))
        return str(dag_run.state), {task: "/".join(sorted(found)) for task, found in states.items()}

    return run


@pytest.fixture
def landed(warehouse, s3):
    """Puts a file into the inbox (or on a track) without going through ry04."""

    def put(text, name="a.xml", status="RECEIVED", domain=None):
        sha256 = hashlib.sha256(text.encode()).hexdigest()
        key = f"inbox/source=ftp_partner_a/dt=2026-03-27/{sha256}__{name}"
        s3.objects[key] = text.encode()
        row = (sha256, name, f"s3://railyard-landing/{key}", status, domain)
        warehouse(
            "INSERT INTO ops.file_registry (sha256, source, remote_path, size_bytes, landing_uri, "
            "status, domain, format, schema_version, received_at, dag_id, run_id) VALUES "
            "(%s, 'ftp_partner_a', %s, 1, %s, %s, %s, 'taf_xml', '1.0', now(), 'd', 'r')",
            row,
        )
        return sha256

    return put


@pytest.fixture
def statuses(warehouse):
    return lambda: dict(warehouse("SELECT remote_path, status FROM ops.file_registry"))
