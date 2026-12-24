"""Clients for the running stack. Everything goes through public interfaces, as a user would."""

import os
import time

import psycopg2
import pytest
import requests

TERMINAL = {"success", "failed"}


class Airflow:
    """Just enough of the REST API v2 to run a DAG and look at the result."""

    def __init__(self) -> None:
        self.url = os.environ["AIRFLOW_URL"]
        self.http = requests.Session()
        token = self.http.post(
            f"{self.url}/auth/token",
            json={"username": "admin", "password": os.environ["AIRFLOW_ADMIN_PASSWORD"]},
            timeout=10,
        )
        token.raise_for_status()
        self.http.headers["Authorization"] = f"Bearer {token.json()['access_token']}"

    def call(self, method: str, path: str, **kwargs) -> dict:
        response = self.http.request(method, f"{self.url}/api/v2/{path}", timeout=10, **kwargs)
        response.raise_for_status()
        return response.json()

    def run(self, dag_id: str, timeout: int = 120) -> tuple[str, str, dict[str, str]]:
        """Trigger the DAG, wait for it, and return (run id, run state, state per task)."""
        run_id = self.call("POST", f"dags/{dag_id}/dagRuns", json={"logical_date": None})[
            "dag_run_id"
        ]
        path = f"dags/{dag_id}/dagRuns/{run_id}"
        deadline = time.monotonic() + timeout
        while (state := self.call("GET", path)["state"]) not in TERMINAL:
            assert time.monotonic() < deadline, f"{run_id} still {state} after {timeout}s"
            time.sleep(1)
        tasks = self.call("GET", f"{path}/taskInstances")["task_instances"]
        return run_id, state, {task["task_id"]: task["state"] for task in tasks}


@pytest.fixture(scope="session")
def airflow() -> Airflow:
    return Airflow()


@pytest.fixture
def warehouse():
    connection = psycopg2.connect(os.environ["WAREHOUSE_DSN"])
    connection.autocommit = True
    with connection.cursor() as cursor:
        yield cursor
    connection.close()


@pytest.fixture
def broken_weather_api():
    """The weather API answers 503 for the duration of one test."""
    mappings = f"{os.environ['WIREMOCK_URL']}/__admin/mappings"
    stub = requests.post(
        mappings,
        json={
            "priority": 1,
            "request": {"method": "GET", "urlPath": "/v1/forecast"},
            "response": {"status": 503},
        },
        timeout=10,
    ).json()
    yield
    requests.delete(f"{mappings}/{stub['id']}", timeout=10).raise_for_status()


def mails(subject: str) -> list[dict]:
    response = requests.get(
        f"{os.environ['MAILPIT_URL']}/api/v1/search",
        params={"query": f'subject:"{subject}"'},
        timeout=10,
    )
    response.raise_for_status()
    return response.json()["messages"]
