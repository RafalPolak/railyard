"""ry14: when will each wagon arrive? See docs/dags/ry14_wagon_eta_planner.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, task

from railyard_airflow import assets, forecasts, notifiers, settings
from railyard_airflow.operators.job import RailyardJobOperator
from railyard_airflow.task_groups.ingest import SPARK

TABLES = ["gold.wagon_eta"]


@dag(
    schedule="*/30 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    # Nobody needs the forecast of an hour ago.
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=25),
    default_args=settings.DEFAULT_ARGS,
    params={
        "at": Param(
            None,
            type=["null", "string"],
            format="date-time",
            title="Moment of the forecast",
            description="Empty = now. In the past, only what was reported by then is used.",
        )
    },
    tags=["tier:4", "domain:forecast"],
    doc_md=settings.load_doc("ry14_wagon_eta_planner"),
    on_failure_callback=notifiers.run_failed(
        "Dashboards show the forecast of an earlier run. The next one is due within half an hour."
    ),
)
def ry14_wagon_eta_planner():
    def job(task_id, name, outlets=(), **params) -> RailyardJobOperator:
        return RailyardJobOperator(
            task_id=task_id, job=name, params_for_job=params, outlets=list(outlets), **SPARK
        )

    @task.short_circuit
    def is_news(wagons: list[dict]) -> bool:
        return bool(wagons)

    @task
    def mail_digest(wagons: list[dict]) -> None:
        from airflow.providers.smtp.hooks.smtp import SmtpHook

        subject, body = forecasts.digest(wagons)
        with SmtpHook() as hook:
            hook.send_email_smtp(to=settings.alert_email(), subject=subject, html_content=body)

    # Reads every table as it was at the time of the run, so clearing it gives the same result.
    plan = job("plan_routes", "wagon-eta-gold", at="{{ params.at or '' }}")
    dates = plan.output["affected_dates"]
    audit = job("audit", "dq-audit", datasets=TABLES, affected_dates=dates)
    publish = job("publish", "publish", tables=TABLES, affected_dates=dates)
    export = job(
        "export_mart",
        "mart-export",
        outlets=[assets.GOLD["wagon_eta"]],
        tables=TABLES,
        affected_dates=dates,
    )
    risks = plan.output["new_at_risk"]
    plan >> audit >> publish >> export >> is_news(risks) >> mail_digest(risks)


ry14_wagon_eta_planner()
