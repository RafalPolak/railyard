"""One cheap, read-only probe per external system.

A probe returns ``(ok, detail)`` or raises. Hooks are imported inside the probes because the
DAG processor imports this module on every parse and provider imports are slow.
"""

from __future__ import annotations

from collections.abc import Callable

#: Whether the system answers, and a few words about how
Probe = Callable[[], tuple[bool, str]]


def ftp(conn_id: str) -> Probe:
    """Logs in and lists a directory."""

    def probe() -> tuple[bool, str]:
        from airflow.providers.ftp.hooks.ftp import FTPHook

        with FTPHook(ftp_conn_id=conn_id) as hook:
            return hook.test_connection()

    return probe


def sftp(conn_id: str) -> Probe:
    """Logs in, which includes checking who the server is."""

    def probe() -> tuple[bool, str]:
        from airflow.providers.sftp.hooks.sftp import SFTPHook

        return SFTPHook(ssh_conn_id=conn_id).test_connection()

    return probe


def bucket(conn_id: str, name: str) -> Probe:
    """Asks for a bucket: proves the address, the credentials and that the bucket exists."""

    def probe() -> tuple[bool, str]:
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        S3Hook(aws_conn_id=conn_id).get_conn().head_bucket(Bucket=name)
        return True, f"bucket {name} is reachable"

    return probe


def postgres(conn_id: str) -> Probe:
    """The cheapest query there is."""

    def probe() -> tuple[bool, str]:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        PostgresHook(postgres_conn_id=conn_id).get_first("SELECT 1")
        return True, "query answered"

    return probe


def kafka(conn_id: str) -> Probe:
    """Asks the broker for its topics."""

    def probe() -> tuple[bool, str]:
        from airflow.providers.apache.kafka.hooks.client import KafkaAdminClientHook

        return KafkaAdminClientHook(kafka_config_id=conn_id).test_connection()

    return probe


def http_get(conn_id: str, path: str, params: dict[str, str]) -> Probe:
    """A real question to the service. Anything but a 2xx or 3xx raises."""

    def probe() -> tuple[bool, str]:
        from airflow.providers.http.hooks.http import HttpHook

        response = HttpHook(method="GET", http_conn_id=conn_id).run(path, data=params)
        return True, f"HTTP {response.status_code}"

    return probe
