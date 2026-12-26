from unittest import mock

import pytest
import requests

from railyard_airflow import lineage

RUN = "ry13/manual__2026-03-27T10:00:00+00:00/attribution.attribute_delays/1"
RESULT = {
    "inputs": ["lake:silver.train_running", "kafka:a:b"],
    "outputs": ["lake:gold.delay_cause"],
}


@pytest.fixture
def marquez(monkeypatch):
    monkeypatch.setenv("RAILYARD_LINEAGE_URL", "http://marquez:5000")
    with mock.patch("requests.post") as post:
        yield post


def test_a_task_is_a_job_and_its_tables_are_datasets(marquez):
    lineage.report("COMPLETE", RUN, RESULT)
    assert marquez.call_args.args == ("http://marquez:5000/api/v1/lineage",)
    event = marquez.call_args.kwargs["json"]
    assert event["eventType"] == "COMPLETE"
    assert event["job"] == {"namespace": "railyard", "name": "ry13.attribution.attribute_delays"}
    assert event["inputs"] == [
        {"namespace": "lake", "name": "silver.train_running"},
        {"namespace": "kafka", "name": "a:b"},
    ]
    assert event["outputs"] == [{"namespace": "lake", "name": "gold.delay_cause"}]
    assert event["run"]["facets"]["parent"]["job"]["name"] == "ry13"


def test_events_of_one_attempt_belong_together():
    start, end = lineage.event("START", RUN, {}), lineage.event("FAIL", RUN, {})
    retry = lineage.event("START", RUN[:-1] + "2", {})
    assert start["run"]["runId"] == end["run"]["runId"] != retry["run"]["runId"]
    parents = {e["run"]["facets"]["parent"]["run"]["runId"] for e in (start, end, retry)}
    assert len(parents) == 1


def test_mapped_tasks_are_runs_of_one_job():
    first, second = (lineage.event("START", f"ry17/r/maintain_table[{n}]/1", {}) for n in range(2))
    assert first["job"] == second["job"] == {"namespace": "railyard", "name": "ry17.maintain_table"}
    assert first["run"]["runId"] != second["run"]["runId"]


def test_without_marquez_nothing_is_sent(marquez, monkeypatch):
    monkeypatch.setenv("RAILYARD_LINEAGE_URL", "")
    lineage.report("START", RUN)
    marquez.assert_not_called()


def test_trouble_with_marquez_is_not_trouble_with_the_task(marquez, caplog):
    marquez.side_effect = requests.ConnectionError("no route to host")
    lineage.report("START", RUN)
    assert "lineage was not reported: no route to host" in caplog.text
