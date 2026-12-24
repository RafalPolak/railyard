"""The whole DAG against a small fake of the simulator's admin API."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

DAG_ID = "ry03_scenario_dispatcher"
SUMMARY = {
    "scenario": "storm",
    "start_date": "2026-03-27",
    "days": 1,
    "seed": 42,
    "published": {"sftp": 5},
    "truth": {"trains": 60, "wagon_events": 9000},
    "faults": {},
}


@pytest.fixture(scope="module")
def metadata_db():
    from airflow.utils.db import initdb

    initdb()


@pytest.fixture
def simulator(monkeypatch):
    """Answers POST /runs with `reply`, and GET /runs/<id> with one of `states` after the other."""

    class Handler(BaseHTTPRequestHandler):
        reply = (202, {"run_id": "abc", "status": "QUEUED"})
        states = [{"status": "SUCCEEDED", "summary": SUMMARY}]  # noqa: RUF012
        orders: list[dict] = []  # noqa: RUF012
        polled: list[str] = []  # noqa: RUF012

        def answer(self, status, body):
            content = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def do_POST(self):
            length = int(self.headers["Content-Length"])
            assert self.headers["Content-Type"] == "application/json"
            Handler.orders.append(json.loads(self.rfile.read(length)))
            self.answer(*Handler.reply)

        def do_GET(self):
            Handler.polled.append(self.path)
            self.answer(200, Handler.states.pop(0))

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("AIRFLOW_CONN_SIM_ADMIN", f"http://127.0.0.1:{server.server_port}")
    yield Handler
    server.shutdown()


@pytest.fixture
def run_dag(metadata_db, dagbag):
    def run(**conf):
        dag_run = dagbag.dags[DAG_ID].test(run_conf=conf)
        instances = {ti.task_id: ti for ti in dag_run.get_task_instances()}
        states = {task_id: str(ti.state) for task_id, ti in instances.items()}
        return str(dag_run.state), states, dag_run

    return run


def test_shape(dagbag):
    dag = dagbag.dags[DAG_ID]
    assert {task.task_id: task.downstream_task_ids for task in dag.tasks} == {
        "validate_params": {"post_scenario"},
        "post_scenario": {"wait_until_done"},
        "wait_until_done": {"report"},
        "report": set(),
    }
    assert dag.timetable.can_be_scheduled is False
    assert dag.get_task("wait_until_done").reschedule is True


def test_a_scenario_is_ordered_and_reported(run_dag, simulator):
    state, tasks, dag_run = run_dag(scenario="storm", days=1, targets=["sftp"])
    assert (state, set(tasks.values())) == ("success", {"success"})
    [order] = simulator.orders
    assert (order["scenario"], order["days"], order["targets"]) == ("storm", 1, ["sftp"])
    assert order["request_id"].replace("_", "") in "".join(
        c for c in dag_run.run_id if c not in ":+_"
    )
    assert simulator.polled == ["/runs/abc"]


def test_a_refused_order_fails_without_waiting(run_dag, simulator):
    simulator.reply = (400, {"error": "days must be between 1 and 14"})
    state, tasks, _ = run_dag()
    assert (state, tasks["post_scenario"]) == ("failed", "failed")
    assert tasks["wait_until_done"] == "upstream_failed"
    assert simulator.polled == []


def test_a_failed_simulation_fails_the_run(run_dag, simulator):
    simulator.states[:] = [{"status": "FAILED", "error": "sftp is down"}]
    state, tasks, _ = run_dag()
    assert (state, tasks["wait_until_done"], tasks["report"]) == (
        "failed",
        "failed",
        "upstream_failed",
    )
