"""ry17: keep everything small and fast. See docs/dags/ry17_lakehouse_maintenance.md."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import CronTriggerTimetable, Param, dag, task

from railyard_airflow import maintenance, notifiers, settings
from railyard_airflow.logic import retention, sources
from railyard_airflow.operators.job import RailyardJobOperator
from railyard_airflow.task_groups.ingest import SPARK

CONFIG = Path(__file__).parent / "config"
RULES = retention.load(CONFIG / "retention.yaml")
ARCHIVES = [s for s in sources.load(CONFIG / "sources.yaml") if s.post_action == "archive"]


class CleanAirflowDatabase(DockerOperator):
    """`airflow db clean` in a container: tasks have no access to Airflow's own database."""

    def execute(self, context):
        self._private_environment = maintenance.airflow_database()
        return super().execute(context)


@dag(
    # Between two forecasts (ry14 runs at :00 and :30), when hardly any data arrives.
    schedule=CronTriggerTimetable("40 3 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args=settings.DEFAULT_ARGS,
    params={
        "thoroughly": Param(
            False,
            type="boolean",
            title="Also what is usually done on Sundays",
            description="Rewrites manifests and looks for files that belong to no table.",
        )
    },
    tags=["tier:4", "domain:operations"],
    doc_md=settings.load_doc("ry17_lakehouse_maintenance"),
    on_failure_callback=notifiers.run_failed(
        "Nothing is lost and nothing is wrong, but tables and folders keep growing."
    ),
)
def ry17_lakehouse_maintenance():
    @task
    def list_tables(params=None, dag_run=None) -> list[dict]:
        thoroughly = params["thoroughly"] or dag_run.run_after.weekday() == retention.SUNDAY
        return RULES.lake.orders(maintenance.lake_tables(), thoroughly)

    @task
    def clean_landing() -> dict:
        return maintenance.clean_landing(RULES.landing)

    @task
    def clean_archive(name: str) -> int:
        source = next(source for source in ARCHIVES if source.name == name)
        return maintenance.clean_archive(source, RULES.remote_archive_days)

    @task
    def clean_warehouse() -> dict:
        return maintenance.clean_warehouse(RULES.warehouse)

    RailyardJobOperator.partial(
        task_id="maintain_table",
        job="maintain-table",
        map_index_template="{{ task.params_for_job['table'] }}",
        **(SPARK | {"pool": "maintenance"}),
    ).expand(params_for_job=list_tables())
    clean_landing()
    clean_archive.override(map_index_template="{{ task.op_kwargs['name'] }}").expand(
        name=[source.name for source in ARCHIVES]
    )
    clean_warehouse()
    CleanAirflowDatabase(
        task_id="clean_airflow_database",
        command=[
            *("airflow", "db", "clean", "--yes", "--skip-archive"),
            "--clean-before-timestamp",
            f"{{{{ dag_run.run_after - macros.timedelta(days={RULES.airflow_runs_days}) }}}}",
        ],
        **maintenance.container(),
    )


ry17_lakehouse_maintenance()
