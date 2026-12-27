"""Point Airflow at a throwaway home before anything imports it."""

import io
import json
import os
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

_home = Path(tempfile.mkdtemp(prefix="airflow-test-"))
DAGS_DIR = Path(__file__).parents[1] / "dags"
os.environ |= {
    "AIRFLOW_HOME": str(_home),
    "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS_DIR),
    "AIRFLOW__CORE__PLUGINS_FOLDER": str(DAGS_DIR.parent / "plugins"),
    "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
    "AIRFLOW__CORE__UNIT_TEST_MODE": "true",
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{_home / 'airflow.db'}",
}


@pytest.fixture(scope="session")
def dagbag():
    from airflow.dag_processing.dagbag import DagBag

    pools = json.loads((DAGS_DIR.parents[1] / "infra/airflow/pools.json").read_text())
    bag = DagBag(dag_folder=DAGS_DIR, known_pools={"default_pool", *pools})
    # The pauses between attempts are the point of retries, but not of our tests.
    no_pause = {"retry_delay": timedelta(0), "retry_exponential_backoff": 0}
    for task in (task for dag in bag.dags.values() for task in dag.tasks):
        for name, value in no_pause.items():
            if task.is_mapped:
                task.partial_kwargs[name] = value
            else:
                setattr(task, name, value)
    return bag


@pytest.fixture(scope="session")
def metadata_db():
    """Airflow's own database, for tests that run a whole DAG."""
    from airflow.models.pool import Pool
    from airflow.utils.db import initdb

    initdb()
    for name in json.loads((DAGS_DIR.parents[1] / "infra/airflow/pools.json").read_text()):
        Pool.create_or_update_pool(name, slots=4, description="", include_deferred=False)


@pytest.fixture
def warehouse():
    """An empty warehouse, built from the real migrations. Yields a function that runs SQL."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    migrations = DAGS_DIR.parents[1] / "jvm/db-migrations/warehouse"
    connection = PostgresHook(postgres_conn_id="warehouse").get_conn()
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute("DROP SCHEMA IF EXISTS ops, ref, mart CASCADE; CREATE SCHEMA ops")
        for path in sorted(migrations.glob("V*.sql"), key=lambda p: int(p.name[1:].split("__")[0])):
            cursor.execute(path.read_text(encoding="utf-8"))

        def query(sql, parameters=None):
            cursor.execute(sql, parameters)
            return cursor.fetchall() if cursor.description else []

        yield query
    connection.close()


class FakeS3:
    """The calls of S3Hook that we use, on a dictionary."""

    def __init__(self):
        self.objects = {}
        #: When a file was stored, if that matters
        self.stored = {}

    def load_file_obj(self, file, key, bucket, replace=False):
        self.objects[key] = file.read()
        file.close()

    def load_bytes(self, content, key, bucket, replace=False):
        self.objects[key] = content

    def load_string(self, text, key, bucket, replace=False):
        self.objects[key] = text.encode()

    def copy_object(self, source_key, target_key, source_bucket, target_bucket):
        self.objects[target_key] = self.objects[source_key]

    def read_key(self, key, bucket):
        return self.objects[key].decode()

    def get_key(self, key, bucket):
        return SimpleNamespace(get=lambda: {"Body": io.BytesIO(self.objects[key])})

    def get_file_metadata(self, prefix, bucket):
        keys = [key for key in self.objects if key.startswith(prefix)]
        return [{"Key": k, "LastModified": self.stored.get(k, datetime.now(UTC))} for k in keys]

    def delete_objects(self, bucket, keys):
        for key in keys:
            del self.objects[key]


@pytest.fixture
def s3():
    fake = FakeS3()
    with mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook", return_value=fake):
        yield fake
