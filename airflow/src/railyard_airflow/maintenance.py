"""Logic of ``ry17_lakehouse_maintenance``: throwing away in time, and nothing too early."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Any

from railyard_airflow import settings
from railyard_airflow.hooks import remote
from railyard_airflow.hooks.landing import BUCKET
from railyard_airflow.logic.retention import Files, Rows
from railyard_airflow.logic.sources import Source

#: How many days to look back for forgotten archive folders. The DAG runs daily, a month is plenty.
CATCH_UP = 30

EVERYTHING = "SELECT schemaname, tablename FROM pg_tables WHERE schemaname IN ('mart', 'ops')"


def lake_tables() -> list[str]:
    """All tables of the lake, from the catalog itself, so that nobody has to keep a list."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    catalog = PostgresHook(postgres_conn_id="lake_catalog")
    # The first job that writes to the lake creates the catalog. On a new stack we can be earlier.
    if catalog.get_first("SELECT to_regclass('iceberg_tables')") == (None,):
        return []
    rows = catalog.get_records(
        "SELECT table_namespace || '.' || table_name FROM iceberg_tables ORDER BY 1"
    )
    return [name for (name,) in rows]


def clean_landing(rules: Iterable[Files]) -> dict[str, int]:
    """Deletes files that were stored too long ago. Returns how many, by folder."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    storage = S3Hook(aws_conn_id="object_store")
    now, deleted = datetime.now(UTC), {}
    for rule in rules:
        limit = now - timedelta(days=rule.days)
        files = storage.get_file_metadata(rule.prefix, BUCKET)
        old = [file["Key"] for file in files if file["LastModified"] < limit]
        if old:
            storage.delete_objects(BUCKET, old)
        deleted[rule.prefix] = len(old)
    return deleted


def clean_archive(source: Source, days: int) -> int:
    """Deletes what ry04 has moved into the archive folders of a partner's server."""
    now, deleted = datetime.now(UTC), 0
    with remote.connect(source) as server:
        for age in range(days, days + CATCH_UP):
            folder = f"{source.remote_dir}/archive/{now - timedelta(days=age):%Y/%m/%d}"
            for file in server.list(folder):
                server.delete(file.path)
                deleted += 1
    return deleted


def clean_warehouse(rules: Iterable[Rows]) -> dict[str, int]:
    """Deletes old rows, and gives Postgres fresh statistics about what dashboards read."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg import sql

    hook = PostgresHook(postgres_conn_id="warehouse")
    deleted = {}
    with hook.get_conn() as connection:
        connection.autocommit = True  # VACUUM refuses to run in a transaction
        with connection.cursor() as cursor:
            for rule in rules:
                query = sql.SQL("DELETE FROM {} WHERE {} < now() - %s * interval '1 day'")
                table, column = sql.Identifier(*rule.table.split(".")), sql.Identifier(rule.column)
                cursor.execute(query.format(table, column), (rule.days,))
                deleted[rule.table] = cursor.rowcount
            cursor.execute(EVERYTHING)
            for schema, name in cursor.fetchall():
                cursor.execute(sql.SQL("VACUUM (ANALYZE) {}").format(sql.Identifier(schema, name)))
    return deleted


def airflow_database() -> dict[str, str]:
    """The environment of a container that may touch Airflow's own database. Tasks may not."""
    from airflow.sdk import BaseHook

    db = BaseHook.get_connection("airflow_db")
    url = f"postgresql+psycopg2://{db.login}:{db.password}@{db.host}:{db.port}/{db.schema}"
    return {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": url}


def container() -> dict[str, Any]:
    """How to start a container of our own Airflow image."""
    return {
        "docker_url": settings.docker_url(),
        "network_mode": settings.platform_network(),
        "image": settings.job_image("airflow"),
        "mount_tmp_dir": False,
        "auto_remove": "force",
        "mem_limit": "1g",
    }
