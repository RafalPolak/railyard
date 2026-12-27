"""ry02: keep master data in step with the registry. See docs/dags/ry02_reference_data.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.sdk import dag, task

from railyard_airflow import assets, notifiers, reference_data, settings


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=settings.DEFAULT_ARGS,
    tags=["tier:1", "domain:reference"],
    doc_md=settings.load_doc("ry02_reference_data"),
    on_failure_callback=notifiers.run_failed(
        "New reference data was not released. The next run tries again."
    ),
)
def ry02_reference_data():
    """Manifest, changes, one load per table, one check over all, and only then the release."""
    fetch_manifest = task(reference_data.fetch_manifest)
    detect_changes = task.short_circuit(reference_data.detect_changes)

    @task
    def load(table: str, changed: dict, dag_run=None) -> int:
        """Loads one file, or nothing of it if a row is wrong. Skipped if it has not changed."""
        return reference_data.load(table, changed, dag_run)

    changed = detect_changes(fetch_manifest())
    # A fixed set of tables, so the fan-out is known when the file is parsed. ry04 maps at runtime.
    loads = [
        load.override(task_id=f"load_{table}")(table, changed) for table in reference_data.TABLES
    ]
    validate_integrity = SQLCheckOperator(
        task_id="validate_integrity",
        doc_md="Do the tables fit together? One row of answers, and every one has to be yes.",
        conn_id="warehouse",
        sql="sql/ry02_reference_data/integrity.sql",
        trigger_rule="none_failed_min_one_success",
    )
    mark_loaded = SQLExecuteQueryOperator(
        task_id="mark_loaded",
        doc_md="Books the files as loaded, and tells everybody that there is new reference data.",
        conn_id="warehouse",
        sql="sql/ry02_reference_data/mark_loaded.sql",
        parameters={"dag_id": "{{ dag.dag_id }}", "run_id": "{{ run_id }}"},
        # Released here and not by the loads: consumers must never see data that failed the check.
        outlets=list(assets.REFERENCE.values()),
    )
    loads >> validate_integrity >> mark_loaded


ry02_reference_data()
