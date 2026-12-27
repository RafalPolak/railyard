"""Dashboards, metrics and lineage. Only on a stack that runs with everything (`just up-all`).

Runs after test_simulated_feeds.py (by its name), which gives them something to show.
"""

import json
import os
import time
from pathlib import Path

import pytest
import requests

pytestmark = pytest.mark.skipif(
    os.environ.get("RAILYARD_LINEAGE_URL", "") == "", reason="needs `just up-all`"
)
DASHBOARDS = sorted(Path("/dashboards").glob("*.json"))
GRAFANA = "http://grafana:3000"
PROMETHEUS = "http://prometheus:9090"
RANGE = {"from": "2026-03-26T00:00:00Z", "to": "2027-12-31T00:00:00Z"}


@pytest.fixture(scope="module")
def grafana():
    session = requests.Session()
    session.auth = ("admin", os.environ["GRAFANA_ADMIN_PASSWORD"])
    return session


@pytest.mark.parametrize("path", DASHBOARDS, ids=lambda path: path.stem)
def test_every_panel_gets_an_answer(grafana, path):
    """As Grafana asks: through its own data sources, with its macros filled in."""
    expected = json.loads(path.read_text(encoding="utf-8"))
    served = grafana.get(f"{GRAFANA}/api/dashboards/uid/{path.stem}", timeout=10).json()
    assert served["dashboard"]["title"] == expected["title"]
    for panel in expected["panels"]:
        queries = [
            json.loads(json.dumps(target).replace("$yard", "1"))
            | {"intervalMs": 60000, "maxDataPoints": 100}
            for target in panel["targets"]
        ]
        answer = grafana.post(
            f"{GRAFANA}/api/ds/query", json={"queries": queries, **RANGE}, timeout=30
        )
        assert answer.status_code == 200, (panel["title"], answer.text[:300])


def test_airflow_reports_its_pools():
    """The queue in front of Spark is what somebody would look at first."""
    question = {"query": 'airflow_pool_open_slots{pool_name="spark_jobs"}'}
    deadline = time.monotonic() + 60
    while True:
        answer = requests.get(f"{PROMETHEUS}/api/v1/query", params=question, timeout=10).json()
        if answer["data"]["result"]:
            return
        assert time.monotonic() < deadline, "no metrics from Airflow"
        time.sleep(3)


def test_the_way_from_the_reports_to_the_answer_is_known():
    """What were the causes of delay computed from, by which task, and where did they go?"""
    graph = requests.get(
        f"{os.environ['RAILYARD_LINEAGE_URL']}/api/v1/lineage",
        params={"nodeId": "dataset:lake:gold.delay_cause", "depth": 3},
        timeout=10,
    ).json()["graph"]
    nodes = {node["id"] for node in graph}
    assert {
        "dataset:lake:silver.delay_report",
        "dataset:lake:silver.train_running",
        "job:railyard:ry13_delay_attribution_otp.attribution.attribute_delays",
        "dataset:warehouse:mart.delay_cause",
    } <= nodes
