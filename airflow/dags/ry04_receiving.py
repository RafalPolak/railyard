"""ry04: one DAG per source in config/sources.yaml. See docs/dags/ry04_receiving.md."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

from railyard_airflow import assets, notifiers, receiving, settings
from railyard_airflow.logic import sources
from railyard_airflow.logic.sources import Source
from railyard_airflow.operators.remote_files import RemoteFilesSensor


def receiving_dag(source: Source) -> None:
    @dag(
        dag_id=f"ry04_receiving__{source.name}",
        schedule=source.schedule,
        start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
        catchup=False,
        max_active_runs=1,
        dagrun_timeout=timedelta(minutes=30),
        default_args=settings.DEFAULT_ARGS | {"retries": 3},
        tags=["tier:2", "domain:receiving"],
        doc_md=settings.load_doc("ry04_receiving"),
        on_failure_callback=notifiers.run_failed(
            f"Files from {source.name} stay on the partner's server until a later run succeeds."
        ),
    )
    def pipeline():
        @task.short_circuit
        def list_new_files(files: list[dict]) -> list[list[dict]]:
            return receiving.new_batches(source, files)

        @task(pool=source.name, map_index_template="{{ map_label }}")
        def transfer(batch: list[dict], dag_run=None) -> list[dict]:
            from airflow.sdk import get_current_context

            get_current_context()["map_label"] = f"{len(batch)} files from {batch[0]['path']}"
            return receiving.transfer(source, batch, dag_run.run_after.date())

        @task(outlets=[assets.INBOX])
        def register_files(deliveries, dag_run=None, outlet_events=None) -> int:
            new = receiving.register(source, deliveries, dag_run)
            outlet_events[assets.INBOX].extra = {"source": source.name, "new_files": new}
            return new

        # Also after pure duplicates, when register_files is skipped: the outbox has to be cleared.
        # But not after an empty server, when everything before is skipped.
        @task(pool=source.name, trigger_rule="none_failed_min_one_success")
        def archive_remote(files: list[dict], dag_run=None) -> int:
            return receiving.archive(source, files, dag_run.run_after.date())

        files = RemoteFilesSensor(
            task_id="wait_for_files", source=source, poke_interval=10, timeout=30
        ).output
        registered = register_files(transfer.expand(batch=list_new_files(files)))
        if source.post_action == "archive":
            registered >> archive_remote(files)

    pipeline()


for _source in sources.load(Path(__file__).parent / "config" / "sources.yaml"):
    receiving_dag(_source)
