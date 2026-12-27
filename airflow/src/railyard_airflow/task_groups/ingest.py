"""The way of a file from its landing track to silver. The same for every domain (ry06 to ry08)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Any

from airflow.sdk import Asset, task, task_group

from railyard_airflow import routing
from railyard_airflow.operators.job import RailyardJobOperator

#: Spark containers are heavy, so they share a pool, and they get more time between attempts.
SPARK: dict[str, Any] = {
    "image_name": "spark-jobs",
    "pool": "spark_jobs",
    "mem_limit": "3g",
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=20),
}


def ingest_pipeline(
    domain: str, silver_jobs: dict[str, str], datasets: Sequence[str], outlets: Sequence[Asset]
) -> None:
    """collect → validate → quarantine_broken → parse_to_bronze → silver jobs → dq → mark_parsed.

    :param silver_jobs: task id to job name, in order. The last one reports the affected dates.
    :param datasets: what the data quality job looks at
    """

    @task_group(group_id=domain)  # type: ignore[untyped-decorator]
    def pipeline() -> None:
        @task.short_circuit(multiple_outputs=True)  # type: ignore[untyped-decorator]
        def collect(dag_run: Any = None) -> dict[str, Any] | None:
            """Lists the files of this domain that nobody has loaded yet. None: skip the rest."""
            return routing.collect("CLASSIFIED", domain, dag_run)

        @task.short_circuit
        def quarantine_broken(checked: str, dag_run: Any = None) -> bool:
            """Sets aside what `validate` has refused, and goes on if good files are left."""
            _, whole = routing.quarantine(checked, dag_run)
            return whole > 0

        @task(outlets=list(outlets))  # type: ignore[untyped-decorator]
        def mark_parsed(checked: str, affected: Any, outlet_events: Any = None) -> int:
            """Books the files as done, and tells the DAGs that listen which days have changed."""
            count = routing.mark_parsed(checked)
            for asset in outlets:
                outlet_events[asset].extra = {"affected_dates": affected}
            return count

        files = collect()
        checked = files["out"]
        validate = RailyardJobOperator(
            task_id="validate",
            job="validate",
            image_name="ingest-cli",
            mem_limit="512m",
            params_for_job={"work": files["work"], "out": checked},
        )
        parse = RailyardJobOperator(
            task_id="parse_to_bronze",
            job="bronze-load",
            params_for_job={"work": checked, "domain": domain},
            **SPARK,
        )
        steps = [
            RailyardJobOperator(task_id=task_id, job=job, params_for_job={"work": checked}, **SPARK)
            for task_id, job in silver_jobs.items()
        ]
        affected = steps[-1].output["affected_dates"]
        dq = RailyardJobOperator(
            task_id="dq",
            job="dq-audit",
            params_for_job={
                "work": checked,
                "datasets": list(datasets),
                "affected_dates": affected,
            },
            **SPARK,
        )
        parsed = mark_parsed(checked, affected)

        previous = quarantine_broken(checked)
        validate >> previous
        for step in (parse, *steps, dq, parsed):
            previous >> step
            previous = step

    pipeline()
