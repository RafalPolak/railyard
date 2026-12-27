"""ry03: order a scenario from the simulator. See docs/dags/ry03_scenario_dispatcher.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.sdk import dag, task

from railyard_airflow import notifiers, scenarios, settings


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    default_args=settings.DEFAULT_ARGS,
    params=scenarios.params(),
    tags=["tier:1", "domain:simulation"],
    doc_md=settings.load_doc("ry03_scenario_dispatcher"),
    on_failure_callback=notifiers.run_failed(
        "The feeds of this scenario are missing or incomplete."
    ),
)
def ry03_scenario_dispatcher():
    """Order, wait, report."""

    @task
    def validate_params(params=None, run_id=None) -> dict:
        """Turns the form into an order for the simulator."""
        return scenarios.build_order(params, run_id)

    @task
    def report(summary: dict) -> str:
        """What was published, in one line."""
        return scenarios.report(summary)

    post_scenario = HttpOperator(
        task_id="post_scenario",
        doc_md="Sends the order. Repeating it is harmless, because its id comes from this run.",
        http_conn_id="sim_admin",
        method="POST",
        endpoint="runs",
        data="{{ ti.xcom_pull(task_ids='validate_params') | tojson }}",
        headers={"Content-Type": "application/json"},
        # The status code is judged by `accepted`, which can tell "refused" from "try again".
        extra_options={"check_response": False},
        response_check=scenarios.accepted,
        response_filter=lambda response: response.json()["run_id"],
    )
    wait_until_done = HttpSensor(
        task_id="wait_until_done",
        doc_md="Asks every few seconds how far the simulator is, without keeping a worker busy.",
        http_conn_id="sim_admin",
        endpoint="runs/{{ ti.xcom_pull(task_ids='post_scenario') }}",
        response_check=scenarios.finished,
        # By default 404 means "wait". Here the simulator has restarted and forgot the run.
        response_error_codes_allowlist=[],
        mode="reschedule",
        poke_interval=5,
        timeout=timedelta(minutes=15).total_seconds(),
    )
    validate_params() >> post_scenario >> wait_until_done
    report(wait_until_done.output)


ry03_scenario_dispatcher()
