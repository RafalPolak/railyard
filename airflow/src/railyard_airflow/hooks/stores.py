"""The two stores that everything works with: the warehouse and the object store.

The hooks are imported when somebody needs them. The DAG processor imports our modules on every
parse, and importing a provider takes longer than parsing a DAG.
"""

from __future__ import annotations

from typing import Any


def warehouse() -> Any:
    """Postgres, with our books (``ops``), the master data (``ref``) and the marts (``mart``)."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="warehouse")


def object_store() -> Any:
    """S3, with a bucket each for landed files, the lake and what partners get."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id="object_store")
