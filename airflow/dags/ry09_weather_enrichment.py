"""ry09: the weather at every location, hour by hour. See docs/dags/ry09_weather_enrichment.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import CronDataIntervalTimetable, dag, task

from railyard_airflow import assets, notifiers, settings, weather
from railyard_airflow.operators.job import RailyardJobOperator
from railyard_airflow.task_groups.ingest import SPARK


@dag(
    # Every run stands for one hour, so any hour of the past can be loaded with a backfill.
    schedule=CronDataIntervalTimetable("5 * * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    # Not True: after a holiday the laptop would first of all work off hundreds of hours.
    catchup=False,
    max_active_runs=3,
    dagrun_timeout=timedelta(minutes=30),
    default_args=settings.DEFAULT_ARGS,
    tags=["tier:2", "domain:weather"],
    doc_md=settings.load_doc("ry09_weather_enrichment"),
    on_failure_callback=notifiers.run_failed(
        "The weather of one hour is missing. Clear the run to try again."
    ),
)
def ry09_weather_enrichment():
    """One question per location, and one load for all answers."""
    # A short circuit skips everything behind it, also the task that runs whatever happened before.
    locations_to_fetch = task.short_circuit(task_id="locations_to_fetch")(weather.locations)

    @task(
        pool="weather_api",
        map_index_template="{{ map_label }}",
        doc_md="Asks for the hour of this run at one location, and keeps the raw answer.",
        retries=5,
        retry_delay=timedelta(seconds=5),
    )
    def fetch_weather(location: dict, data_interval_start=None) -> dict:
        from airflow.sdk import get_current_context

        get_current_context()["map_label"] = location["name"]
        return weather.fetch(location, weather.hour_of(data_interval_start))

    @task(trigger_rule="all_done")
    def check_partial_success(places: list[dict] | None, ti=None, dag_run=None) -> str:
        """Are there enough answers to go on? One in ten may be missing."""
        # Only the answers of the mapped tasks that worked are there.
        answers = ti.xcom_pull(task_ids="fetch_weather") or []
        return weather.work_list(places, answers, dag_run)

    places = locations_to_fetch()
    work = check_partial_success(places)
    fetch_weather.expand(location=places) >> work
    RailyardJobOperator(
        task_id="load_silver",
        job="weather-silver",
        params_for_job={"work": work},
        outlets=[assets.SILVER["weather_hourly"]],
        **SPARK,
    )


ry09_weather_enrichment()
