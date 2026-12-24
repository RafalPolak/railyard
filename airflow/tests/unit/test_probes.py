"""Each probe asks the right hook the right question. The hooks themselves are Airflow's."""

from unittest import mock

import pytest

from railyard_airflow import probes

PROVIDERS = "airflow.providers"


@pytest.mark.parametrize(
    ("probe", "hook", "conn"),
    [
        (probes.sftp("c1"), "sftp.hooks.sftp.SFTPHook", {"ssh_conn_id": "c1"}),
        (
            probes.kafka("c1"),
            "apache.kafka.hooks.client.KafkaAdminClientHook",
            {"kafka_config_id": "c1"},
        ),
    ],
)
def test_connection_probes(probe, hook, conn):
    with mock.patch(f"{PROVIDERS}.{hook}") as cls:
        cls.return_value.test_connection.return_value = (True, "fine")
        assert probe() == (True, "fine")
    cls.assert_called_once_with(**conn)


def test_ftp_closes_its_session():
    with mock.patch(f"{PROVIDERS}.ftp.hooks.ftp.FTPHook") as cls:
        cls.return_value.__enter__.return_value.test_connection.return_value = (False, "530")
        assert probes.ftp("c1")() == (False, "530")
    cls.assert_called_once_with(ftp_conn_id="c1")
    cls.return_value.__exit__.assert_called_once()


def test_bucket():
    with mock.patch(f"{PROVIDERS}.amazon.aws.hooks.s3.S3Hook") as cls:
        assert probes.bucket("c1", "landing")() == (True, "bucket landing is reachable")
        cls.return_value.get_conn.return_value.head_bucket.assert_called_once_with(Bucket="landing")


def test_postgres():
    with mock.patch(f"{PROVIDERS}.postgres.hooks.postgres.PostgresHook") as cls:
        assert probes.postgres("c1")() == (True, "query answered")
    cls.assert_called_once_with(postgres_conn_id="c1")


def test_http_get():
    with mock.patch(f"{PROVIDERS}.http.hooks.http.HttpHook") as cls:
        cls.return_value.run.return_value.status_code = 200
        assert probes.http_get("c1", "/x", {"a": "1"})() == (True, "HTTP 200")
        cls.return_value.run.assert_called_once_with("/x", data={"a": "1"})
