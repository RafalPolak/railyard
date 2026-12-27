"""ry07: what happened to which wagon. See docs/dags/ry07_wagon_events_ingest.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag

from railyard_airflow import assets, notifiers, settings
from railyard_airflow.task_groups.ingest import ingest_pipeline


@dag(
    schedule=[assets.LANDING["wagon_events"]],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=settings.DEFAULT_ARGS,
    tags=["tier:2", "domain:wagon_events"],
    doc_md=settings.load_doc("ry07_wagon_events_ingest"),
    on_failure_callback=notifiers.run_failed(
        "New wagon events were not released. The next run takes the same files again."
    ),
)
def ry07_wagon_events_ingest():
    """The common way of a file."""
    ingest_pipeline(
        "wagon_events",
        silver_jobs={"silver_merge": "wagon-events-silver"},
        datasets=["bronze.wagon_events", "silver.wagon_event"],
        outlets=[assets.SILVER["wagon_events"]],
    )


ry07_wagon_events_ingest()
