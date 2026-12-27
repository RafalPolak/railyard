"""The train describer changes its message format without asking. Then it does it again."""

import json

import pytest

from journey import succeed, travel, truth, wait_until_quiet, watermark

TOPIC, DEAD = "train-running.v1", "train-running.dlq"


@pytest.fixture(scope="module")
def drift(airflow):
    succeed(airflow, "ry03_scenario_dispatcher", scenario="schema_drift")


def test_both_formats_are_understood(drift, airflow, warehouse, kafka):
    """The lake check knows that each train passed when and where it really did."""
    assert set(kafka.versions(TOPIC)) == {"1", "2"}
    travel(airflow, warehouse)
    poison = [row for row in truth("schema_drift", "faults") if row["fault"] == "POISON_MESSAGE"]
    assert kafka.messages(DEAD) == len(poison)


def test_a_format_that_nobody_knows_is_set_aside_and_reported(drift, airflow, warehouse, kafka):
    dead = kafka.messages(DEAD)
    message = json.dumps({"id": "from the future", "where": "XA10010"}).encode()
    kafka.send(TOPIC, message, schema_version=3, times=60)
    succeed(airflow, "ry11_train_running_stream")
    # A scheduled run may have been here first, so only the result counts.
    assert kafka.messages(DEAD) == dead + 60
    [value, headers] = kafka.last(DEAD)
    assert value == message
    assert headers["error"] == "unknown schema version 3"
    # The good messages have not waited for them, and nothing is read a second time.
    read = watermark(warehouse, "ry11_train_running")["next_offsets"]
    assert sum(read.values()) == kafka.messages(TOPIC)

    run_id, state, _ = airflow.run("ry15_dq_sentinel")
    assert state == "success"
    warehouse.execute(
        "SELECT status FROM mart.dq_scorecard WHERE run_id = %s AND subject = %s",
        (run_id, "records in ry11_train_running_stream"),
    )
    assert warehouse.fetchone() == ("WARN",)
    wait_until_quiet(airflow)  # the lake check comes next
