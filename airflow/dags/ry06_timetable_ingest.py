"""ry06: which trains run when. See docs/dags/ry06_timetable_ingest.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag

from railyard_airflow import assets, notifiers, settings
from railyard_airflow.task_groups.ingest import ingest_pipeline


@dag(
    schedule=[assets.LANDING["timetables"]],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=settings.DEFAULT_ARGS,
    tags=["tier:2", "domain:timetables"],
    doc_md=settings.load_doc("ry06_timetable_ingest"),
    on_failure_callback=notifiers.run_failed(
        "The new timetable is not in force. The next run takes the same files again."
    ),
)
def ry06_timetable_ingest():
    """The common way of a file, with two steps to silver."""
    ingest_pipeline(
        "timetables",
        silver_jobs={
            "silver_schedule": "timetable-silver",
            "resolve_effective": "schedule-effective",
        },
        datasets=["bronze.timetable_records", "silver.schedule_effective"],
        outlets=[assets.SILVER["schedule"], assets.SILVER["schedule_effective"]],
    )


ry06_timetable_ingest()
