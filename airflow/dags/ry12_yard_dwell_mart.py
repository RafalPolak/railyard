"""ry12: how long wagons wait in the yards. See docs/dags/ry12_yard_dwell_mart.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import AssetOrTimeSchedule, CronTriggerTimetable, dag, task

from railyard_airflow import assets, gold, notifiers, settings
from railyard_airflow.operators.job import RailyardJobOperator
from railyard_airflow.task_groups.ingest import SPARK

TABLES = ["gold.yard_dwell_daily", "gold.yard_track_occupancy_hourly"]

#: The domains whose past matters here
MADE_OF = ["wagon_events"]


@dag(
    # On new wagon events, and at least once a day
    schedule=AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("0 2 * * *", timezone="UTC"),
        assets=assets.SILVER["wagon_events"] | assets.REPROCESSED,
    ),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    # Also because a draft can only be published if nobody else has published in the meantime.
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=settings.DEFAULT_ARGS,
    params=gold.params(),
    tags=["tier:3", "domain:yards"],
    doc_md=settings.load_doc("ry12_yard_dwell_mart"),
    on_failure_callback=notifiers.run_failed(
        "The yard figures are not up to date. Dashboards still show the last audited ones."
    ),
)
def ry12_yard_dwell_mart():
    """Write, audit, publish (ADR-0008), then copy for the dashboards."""

    @task.short_circuit
    def affected_dates(triggering_asset_events=None, params=None, dag_run=None) -> list[str]:
        """Which days to compute: asked for, changed, or yesterday."""
        return gold.affected_dates(
            triggering_asset_events, params["dates"], dag_run.run_after, MADE_OF
        )

    def job(task_id, name, outlets=(), **params) -> RailyardJobOperator:
        """A Spark job whose parameters are the remaining arguments."""
        return RailyardJobOperator(
            task_id=task_id, job=name, params_for_job=params, outlets=list(outlets), **SPARK
        )

    build = job("build_dwell", "yard-dwell-gold", affected_dates=affected_dates())
    dates = build.output["affected_dates"]
    # Until `publish` nobody can see what `build_dwell` has written (ADR-0008).
    audit = job("audit", "dq-audit", datasets=TABLES, affected_dates=dates)
    publish = job("publish", "publish", tables=TABLES, affected_dates=dates)
    export = job(
        "export_mart",
        "mart-export",
        outlets=[assets.GOLD["yard_dwell"]],
        tables=TABLES,
        affected_dates=dates,
    )
    build >> audit >> publish >> export


ry12_yard_dwell_mart()
