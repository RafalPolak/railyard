"""Logic of ``ry17_lakehouse_maintenance``: throwing away in time, and nothing too early."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from urllib.parse import quote

from railyard_airflow.hooks import remote, stores
from railyard_airflow.hooks.landing import BUCKET
from railyard_airflow.logic.retention import Files, Rows
from railyard_airflow.logic.sources import Source

log = logging.getLogger(__name__)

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
    storage = stores.object_store()
    now, deleted = datetime.now(UTC), {}
    for rule in rules:
        limit = now - timedelta(days=rule.days)
        files = storage.get_file_metadata(rule.prefix, BUCKET)
        old = [file["Key"] for file in files if file["LastModified"] < limit]
        if old:
            storage.delete_objects(BUCKET, old)
        deleted[rule.prefix] = len(old)
        log.info(
            "%s: %s of %s files are older than %s days",
            rule.prefix,
            len(old),
            len(files),
            rule.days,
        )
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
    log.info("%s files older than %s days deleted on %s", deleted, days, source.name)
    return deleted


def clean_warehouse(rules: Iterable[Rows]) -> dict[str, int]:
    """Deletes old rows, and gives Postgres fresh statistics about what dashboards read."""
    from psycopg import sql

    deleted = {}
    with stores.warehouse().get_conn() as connection:
        connection.autocommit = True  # VACUUM refuses to run in a transaction
        with connection.cursor() as cursor:
            for rule in rules:
                query = sql.SQL("DELETE FROM {} WHERE {} < now() - %s * interval '1 day'")
                table, column = sql.Identifier(*rule.table.split(".")), sql.Identifier(rule.column)
                cursor.execute(query.format(table, column), (rule.days,))
                deleted[rule.table] = cursor.rowcount
                log.info("%s: %s rows older than %s days", rule.table, cursor.rowcount, rule.days)
            cursor.execute(EVERYTHING)
            for schema, name in cursor.fetchall():
                cursor.execute(sql.SQL("VACUUM (ANALYZE) {}").format(sql.Identifier(schema, name)))
    return deleted


def airflow_database() -> dict[str, str]:
    """The environment of a container that may touch Airflow's own database. Tasks may not."""
    from airflow.sdk import BaseHook

    db = BaseHook.get_connection("airflow_db")
    # A password may contain characters that mean something in a URL.
    login = f"{quote(db.login, safe='')}:{quote(db.password, safe='')}"
    url = f"postgresql+psycopg2://{login}@{db.host}:{db.port}/{db.schema}"
    return {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": url}
