import asyncio
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

import pytest
from airflow.sdk.exceptions import TaskDeferred

from railyard_airflow.hooks import remote
from railyard_airflow.logic import sources
from railyard_airflow.logic.completeness import RemoteFile
from railyard_airflow.operators.remote_files import RemoteFilesSensor
from railyard_airflow.triggers.stable_files import StableRemoteFileTrigger

SOURCES = {
    source.name: source
    for source in sources.load(Path(__file__).parents[2] / "dags/config/sources.yaml")
}


def file(name, size=1):
    return RemoteFile(name, size, "2026-03-27T10:00:00+00:00")


def fire(source, *listings):
    """Runs the trigger against a server that shows one listing after the other."""
    looks = iter(listings)
    waits = []

    @contextmanager
    def connect(_):
        yield mock.Mock(list=lambda directory: next(looks))

    async def sleep(seconds):
        waits.append(seconds)

    async def first_event():
        trigger = StableRemoteFileTrigger(SOURCES[source].model_dump(mode="json"), poll_interval=20)
        return await anext(aiter(trigger.run()))

    with (
        mock.patch.object(remote, "connect", connect),
        mock.patch("railyard_airflow.triggers.stable_files.asyncio.sleep", sleep),
    ):
        event = asyncio.run(first_event())
    return event.payload, waits


def test_it_looks_until_a_file_is_complete():
    half = [file("export/a.csv", 10)]
    whole = [file("export/a.csv", 20)]
    payload, waits = fire("ftp_partner_b", [], half, whole, whole)
    assert payload == {"files": [whole[0].as_dict()], "orphan_markers": []}
    # The configured distance between two looks, not the poll interval of the sensor
    assert waits == [10, 10, 10]


def test_it_reports_orphans_along_the_way():
    listing = [file("outbox/a.xml"), file("outbox/a.xml.done"), file("outbox/b.xml.done")]
    payload, waits = fire("ftp_partner_a", [file("outbox/a.xml")], listing)
    assert [f["path"] for f in payload["files"]] == ["outbox/a.xml"]
    assert payload["orphan_markers"] == ["b.xml.done"]
    assert waits == [20]


def test_it_survives_a_trip_through_the_metadata_database():
    source = SOURCES["sftp_infra_manager"].model_dump(mode="json")
    path, kwargs = StableRemoteFileTrigger(source, 5.0).serialize()
    assert path == "railyard_airflow.triggers.stable_files.StableRemoteFileTrigger"
    assert StableRemoteFileTrigger(**kwargs).serialize() == (path, kwargs)


def test_the_sensor_defers_and_hands_over_the_files():
    sensor = RemoteFilesSensor(
        task_id="wait", source=SOURCES["ftp_partner_a"], poke_interval=20, timeout=60
    )
    assert sensor.soft_fail is True
    with pytest.raises(TaskDeferred) as deferred:
        sensor.execute({})
    assert isinstance(deferred.value.trigger, StableRemoteFileTrigger)
    assert deferred.value.timeout.total_seconds() == 60
    event = {"files": [{"path": "outbox/a.xml"}], "orphan_markers": ["b.xml.done"]}
    assert sensor.execute_complete({}, event) == event["files"]
