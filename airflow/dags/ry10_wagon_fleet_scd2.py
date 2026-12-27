"""ry10: the history of the wagon fleet. See docs/dags/ry10_wagon_fleet_scd2.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, task

from railyard_airflow import assets, fleet, notifiers, settings
from railyard_airflow.hooks.registry import Registry
from railyard_airflow.operators.job import RailyardJobOperator
from railyard_airflow.task_groups.ingest import SPARK

PIPELINE = "ry10_wagon_fleet"
CONSIGNMENTS = "ry10_consignments"
DIM_WAGON = assets.SILVER["dim_wagon"]
CONSIGNMENT = assets.SILVER["consignment"]


@dag(
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    # Missed hours need no catching up: the next run reads everything since the watermark.
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
    default_args=settings.DEFAULT_ARGS,
    params={
        "reconcile": Param(
            False,
            type="boolean",
            title="Look for deleted wagons",
            description="Compares all wagon numbers. Happens by itself on Sundays at 03:00 UTC.",
        )
    },
    tags=["tier:3", "domain:fleet"],
    doc_md=settings.load_doc("ry10_wagon_fleet_scd2"),
    on_failure_callback=notifiers.run_failed(
        "The fleet history is not up to date. The next run reads the same changes again."
    ),
)
def ry10_wagon_fleet_scd2():
    """Two pipelines from the same database: the fleet, and the consignment notes."""

    @task(multiple_outputs=False)
    def read_watermark() -> dict:
        """How far the last good run has read, per table."""
        return Registry().watermark(PIPELINE)

    @task(outlets=[DIM_WAGON])
    def commit_watermark(watermark: dict, run_id=None) -> None:
        """Only now, when the history has passed its checks, does the next run start from here."""
        Registry().save_watermark(PIPELINE, watermark, run_id)

    # Also when nothing has changed: a deletion is exactly what the extract cannot see.
    @task.branch(trigger_rule="none_failed")
    def is_reconciliation_day(params=None, dag_run=None) -> list[str]:
        """Sunday at 03:00 UTC, or asked for in the trigger form."""
        due = fleet.reconciliation_is_due(dag_run.run_after, params["reconcile"])
        return ["reconcile_deletes"] if due else []

    watermark = read_watermark()
    extract = RailyardJobOperator(
        task_id="extract_increment",
        job="fleet-extract",
        source="legacy_tms",
        params_for_job={"watermark": watermark},
        **SPARK,
    )
    merge = RailyardJobOperator(
        task_id="scd2_merge",
        job="fleet-scd2",
        params_for_job={"watermark": watermark},
        **SPARK,
    )
    dq = RailyardJobOperator(
        task_id="dq_scd2",
        job="dq-audit",
        params_for_job={"datasets": ["silver.dim_wagon"]},
        **SPARK,
    )
    reconcile = RailyardJobOperator(
        task_id="reconcile_deletes",
        job="fleet-reconcile",
        source="legacy_tms",
        params_for_job={},
        outlets=[DIM_WAGON],
        **SPARK,
    )
    commit = commit_watermark(extract.output["watermark"])
    extract >> merge >> dq >> commit >> is_reconciliation_day() >> reconcile

    # The same database, but it has nothing to do with the rest: trouble there does not stop this.
    @task(multiple_outputs=False)
    def read_consignment_watermark() -> str:
        """How far the last good run has read the consignment notes."""
        return Registry().watermark(CONSIGNMENTS).get("updated_at", "")

    @task(outlets=[CONSIGNMENT])
    def commit_consignment_watermark(updated_at: str, run_id=None) -> None:
        """The next run starts from here."""
        Registry().save_watermark(CONSIGNMENTS, {"updated_at": updated_at}, run_id)

    notes = RailyardJobOperator(
        task_id="load_consignments",
        job="consignments-silver",
        source="legacy_tms",
        params_for_job={"watermark": read_consignment_watermark()},
        **SPARK,
    )
    commit_consignment_watermark(notes.output["watermark"])


ry10_wagon_fleet_scd2()
