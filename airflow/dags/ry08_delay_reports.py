"""ry08: who made which train late. See docs/dags/ry08_delay_reports.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag

from railyard_airflow import assets, notifiers, settings
from railyard_airflow.task_groups.ingest import ingest_pipeline


@dag(
    schedule=[assets.LANDING["delay_reports"]],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=settings.DEFAULT_ARGS,
    tags=["tier:2", "domain:delay_reports"],
    doc_md=settings.load_doc("ry08_delay_reports"),
    on_failure_callback=notifiers.run_failed(
        "New delay reports were not released. The next run takes the same files again."
    ),
)
def ry08_delay_reports():
    """The common way of a file."""
    ingest_pipeline(
        "delay_reports",
        silver_jobs={"silver_versioned": "delay-reports-silver"},
        datasets=["bronze.delay_reports", "silver.delay_report"],
        outlets=[assets.SILVER["delay_reports"]],
    )


ry08_delay_reports()
