"""ry13: were the trains on time, and if not, why? See docs/dags/ry13_delay_attribution_otp.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task, task_group

from railyard_airflow import assets, gold, notifiers, settings
from railyard_airflow.operators.job import RailyardJobOperator
from railyard_airflow.task_groups.ingest import SPARK

PUNCTUALITY = ["gold.train_punctuality", "gold.train_otp_daily"]
CAUSES = ["gold.delay_cause", "gold.delay_attribution_daily"]
#: The table with one row per train stays in the lake.
MARTS = ["gold.train_otp_daily", *CAUSES]

#: The domains whose past matters here
MADE_OF = ["train_running", "delay_reports", "timetables", "wagon_events"]


@dag(
    # Both, because the trains alone do not know why they were late, and the reports not how late.
    schedule=(assets.SILVER["train_running"] & assets.SILVER["delay_reports"]) | assets.REPROCESSED,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args=settings.DEFAULT_ARGS,
    params=gold.params(),
    tags=["tier:3", "domain:punctuality"],
    doc_md=settings.load_doc("ry13_delay_attribution_otp"),
    on_failure_callback=notifiers.run_failed(
        "Punctuality and causes of delay are not up to date. "
        "Dashboards still show the last audited figures, and these fit together."
    ),
    deadline=notifiers.deadline(
        timedelta(minutes=90), "The morning meeting will look at yesterday's figures."
    ),
)
def ry13_delay_attribution_otp():
    """Punctuality and causes side by side, and one gate that publishes both or neither."""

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

    dates = affected_dates()

    @task_group
    def otp():
        """Were the trains on time?"""
        build = job("compute_train_otp", "otp-gold", affected_dates=dates)
        audit = job(
            "audit_otp",
            "dq-audit",
            datasets=PUNCTUALITY,
            affected_dates=build.output["affected_dates"],
        )
        build >> audit
        return audit

    @task_group
    def attribution():
        """And if not, why?"""
        build = job("attribute_delays", "delay-attribution-gold", affected_dates=dates)
        audit = job(
            "audit_attribution",
            "dq-audit",
            datasets=CAUSES,
            affected_dates=build.output["affected_dates"],
        )
        build >> audit
        return audit, build.output["affected_dates"]

    # The causes also touch the day after, so their days include those of the punctuality.
    audit_attribution, all_dates = attribution()
    publish = job(
        "publish_all", "publish", tables=[*PUNCTUALITY, *CAUSES], affected_dates=all_dates
    )
    # One gate for both: if either audit fails, nothing is published.
    [otp(), audit_attribution] >> publish
    publish >> job(
        "export_marts",
        "mart-export",
        outlets=[assets.GOLD["train_otp"], assets.GOLD["delay_attribution"]],
        tables=MARTS,
        affected_dates=all_dates,
    )


ry13_delay_attribution_otp()
