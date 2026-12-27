"""ry11: where the trains are, from Kafka. See docs/dags/ry11_train_running_stream.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowSkipException

from railyard_airflow import assets, mails, notifiers, running, settings
from railyard_airflow.hooks.registry import Registry
from railyard_airflow.operators.job import RailyardJobOperator
from railyard_airflow.task_groups.ingest import SPARK

PIPELINE = "ry11_train_running"
TRAIN_RUNNING = assets.SILVER["train_running"]


@dag(
    # Micro-batches. One run per message would never catch up (ADR-0012).
    schedule="*/10 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=settings.DEFAULT_ARGS,
    tags=["tier:3", "domain:train_running"],
    doc_md=settings.load_doc("ry11_train_running_stream"),
    on_failure_callback=notifiers.run_failed(
        "Train running data is not up to date. The next run reads the same messages again."
    ),
)
def ry11_train_running_stream():
    """Read, compare with the plan, check, and only then move the watermark."""

    @task(multiple_outputs=False)
    def read_watermark() -> dict:
        """The offsets up to which everything has been worked on."""
        if not settings.streaming_enabled():
            raise AirflowSkipException("the streaming profile is not running")
        return Registry().watermark(PIPELINE)

    @task(outlets=[TRAIN_RUNNING])
    def commit_watermark(watermark: dict, affected, run_id=None, outlet_events=None) -> None:
        """Only now does the next run start behind these messages."""
        Registry().save_watermark(PIPELINE, watermark, run_id)
        outlet_events[TRAIN_RUNNING].extra = {"affected_dates": affected}

    # ry13 waits for news about trains and about delays, and the delay reports of these days may
    # have come long ago. So say what has happened: the past was worked out again (as after ry16).
    @task(outlets=[assets.REPROCESSED])
    def announce_late_timetable(days: list[str] | None, outlet_events=None) -> None:
        """Tells `ry13` about days whose trains have only now got a plan, and so a delay."""
        if not days:
            raise AirflowSkipException("all trains had their timetable in time")
        outlet_events[assets.REPROCESSED].extra = {
            "domain": "train_running",
            "affected_dates": days,
        }

    @task.short_circuit
    def detect_running_anomalies(anomalies: list[dict]) -> bool:
        """Goes on only if a train has suddenly lost much time."""
        return bool(anomalies)

    @task
    def notify(anomalies: list[dict]) -> None:
        """One mail for the dispatchers about all of these trains."""
        mails.send(*running.alert(anomalies))

    stream = RailyardJobOperator(
        task_id="stream_to_bronze",
        job="train-running-stream",
        source="kafka_default",
        params_for_job={
            "topic": "train-running.v1",
            "dead_letters": "train-running.dlq",
            "watermark": read_watermark(),
        },
        **SPARK,
    )
    silver = RailyardJobOperator(
        task_id="silver_running",
        job="train-running-silver",
        params_for_job={"affected_dates": stream.output["affected_dates"]},
        **SPARK,
    )
    affected = silver.output["affected_dates"]
    dq = RailyardJobOperator(
        task_id="dq",
        job="dq-audit",
        params_for_job={"datasets": ["silver.train_running"], "affected_dates": affected},
        **SPARK,
    )
    anomalies = silver.output["anomalies"]
    committed = commit_watermark(stream.output["watermark"], affected)
    dq >> committed >> announce_late_timetable(silver.output["replanned"])
    detect_running_anomalies(anomalies) >> notify(anomalies)


ry11_train_running_stream()
