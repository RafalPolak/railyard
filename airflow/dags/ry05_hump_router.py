"""ry05: what is each file, and where does it go? See docs/dags/ry05_hump_router.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from railyard_airflow import assets, notifiers, routing, settings
from railyard_airflow.operators.job import RailyardJobOperator


@dag(
    schedule=[assets.INBOX],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=settings.DEFAULT_ARGS,
    tags=["tier:2", "domain:routing"],
    doc_md=settings.load_doc("ry05_hump_router"),
    on_failure_callback=notifiers.run_failed(
        "Received files are not routed. They wait in the inbox for the next run."
    ),
)
def ry05_hump_router():
    """Classify everything in one go, then one track per domain."""

    @task.short_circuit(multiple_outputs=True)
    def collect_pending(dag_run=None) -> dict | None:
        """Lists the files that nobody has looked at yet."""
        return routing.collect("RECEIVED", None, dag_run)

    @task.branch
    def route(counts: dict[str, int]) -> list[str]:
        """Chooses the tracks that have got files."""
        return routing.tracks(counts)

    @task
    def rip_track(checked: str, dag_run=None) -> int:
        """Sets files aside that nobody recognises, and tells the partner."""
        return routing.quarantine(checked, dag_run)[0]

    @task(trigger_rule="none_failed_min_one_success")
    def finalize(counts: dict[str, int]) -> str:
        """How many files went where, in one line."""
        return ", ".join(f"{count} {track}" for track, count in counts.items())

    pending = collect_pending()
    classify = RailyardJobOperator(
        task_id="classify",
        job="classify",
        image_name="ingest-cli",
        mem_limit="512m",
        params_for_job={"work": pending["work"], "out": pending["out"]},
    )
    counts = classify.output["counts"]
    choice = route(counts)

    # A track that got no files is skipped, and a skipped task sends no asset event: only the DAGs
    # with something to do wake up.
    tracks = []
    for domain, asset in assets.LANDING.items():

        @task(task_id=f"promote_{domain}", outlets=[asset])
        def promote(domain: str, checked: str, dag_run=None) -> int:
            """Copies the files to the track of their domain, and wakes the DAG that waits there."""
            return routing.promote(domain, checked, dag_run)

        tracks.append(promote(domain, pending["out"]))
    choice >> [*tracks, rip_track(pending["out"])] >> finalize(counts)


ry05_hump_router()
