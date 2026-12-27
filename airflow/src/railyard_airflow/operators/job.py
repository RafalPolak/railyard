"""Runs our JVM jobs in containers and speaks their contract (ADR-0007)."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from datetime import UTC
from typing import Any

from airflow.providers.docker.exceptions import (
    DockerContainerFailedException,
    DockerContainerFailedSkipException,
)
from airflow.sdk.exceptions import AirflowException, AirflowFailException
from docker.errors import APIError

from railyard_airflow import jobs, lineage, settings
from railyard_airflow.hooks.registry import Registry
from railyard_airflow.operators.containers import LockedDockerOperator

NO_NEW_DATA = 10
#: On every job container: whose it is, without the number of the attempt. It begins with the
#: network, because scheduled runs have the same names in every stack on this machine.
TASK_LABEL = "railyard.task"
#: Exit codes that no retry can help, and what they mean.
FINAL = {20: "data quality checks failed", 30: "the input breaks its contract"}


def last_result(lines: Iterable[Any]) -> dict[str, Any] | None:
    """The result line. Logs go to the same stream, so it is not always the very last one."""
    text = "\n".join(line.decode() if isinstance(line, bytes) else str(line) for line in lines)
    for line in reversed(text.splitlines()):
        if line.startswith('{"status"'):
            return dict(json.loads(line))
    return None


def exit_code(error: Exception) -> int:
    """The Docker provider mentions the code only in its message."""
    found = re.search(r"'StatusCode': (\d+)", str(error))
    return int(found.group(1)) if found else 1


def source_environment(conn_id: str) -> dict[str, str]:
    """What a job needs to read from one of the source systems."""
    from airflow.sdk import BaseHook

    connection = BaseHook.get_connection(conn_id)
    if conn_id == "kafka_default":
        return {"KAFKA_BOOTSTRAP": connection.extra_dejson["bootstrap.servers"]}
    if conn_id == "legacy_tms":
        address = f"{connection.host}:{connection.port}/{connection.schema}"
        return {
            "TMS_JDBC_URL": f"jdbc:postgresql://{address}",
            "TMS_USER": connection.login,
            "TMS_PASSWORD": connection.password,
        }
    raise ValueError(f"no job reads from {conn_id}")


def job_environment() -> dict[str, str]:
    """What every job needs: the lake, the landing zone and the reference data."""
    from airflow.sdk import BaseHook

    lake = BaseHook.get_connection("lake_catalog")
    warehouse = BaseHook.get_connection("warehouse")
    store = BaseHook.get_connection("object_store")
    return {
        "LAKE_CATALOG_URI": f"jdbc:postgresql://{lake.host}:{lake.port}/{lake.schema}",
        "LAKE_CATALOG_USER": lake.login,
        "LAKE_CATALOG_PASSWORD": lake.password,
        "LAKE_WAREHOUSE": settings.lake_warehouse(),
        "LAKE_S3_ENDPOINT": store.extra_dejson["endpoint_url"],
        "AWS_ACCESS_KEY_ID": store.login,
        "AWS_SECRET_ACCESS_KEY": store.password,
        "AWS_REGION": store.extra_dejson["region_name"],
        "WAREHOUSE_JDBC_URL": (
            f"jdbc:postgresql://{warehouse.host}:{warehouse.port}/{warehouse.schema}"
        ),
        "WAREHOUSE_USER": warehouse.login,
        "WAREHOUSE_PASSWORD": warehouse.password,
        "RAILYARD_LOG_FORMAT": settings.log_format(),
    }


class RailyardJobOperator(LockedDockerOperator):
    """One job, one container.

    Exit codes decide what Airflow does next: 0 success, 10 skip, 20 and 30 fail for good, anything
    else is retried. The result line becomes the XCom, and every run is booked in ``ops.job_runs``.
    """

    template_fields = (*LockedDockerOperator.template_fields, "params_for_job")

    def __init__(
        self,
        *,
        job: str,
        image_name: str,
        params_for_job: dict[str, Any],
        source: str | None = None,
        **kwargs: Any,
    ) -> None:
        """Prepares the container. It starts in ``execute``.

        :param job: one of the jobs in ``jobs.py``. Its description there becomes that of the task
        :param image_name: ``ingest-cli`` or ``spark-jobs``
        :param params_for_job: what only this job has to know. Can contain templates and XComs
        :param source: connection of a source system. Only jobs that name it get its secrets.
        """
        defaults = {
            "doc_md": jobs.WHAT_IT_DOES[job],
            "network_mode": settings.docker_network(),
            "skip_on_exit_code": NO_NEW_DATA,
            "xcom_all": True,
            # One XCom per field of the result, so that DAGs can use job.output["affected_dates"].
            "multiple_outputs": True,
        }
        super().__init__(image=settings.job_image(image_name), **(defaults | kwargs))
        self.job = job
        self.params_for_job = params_for_job
        self.source = source

    def execute(self, context: Any) -> dict[str, Any] | None:
        """Starts the container, waits for it, and tells Airflow in its own words how it ended."""
        ti, dag_run = context["ti"], context["dag_run"]
        # Mapped tasks have the same name, and each of them is a run of its own.
        task_id = ti.task_id if ti.map_index < 0 else f"{ti.task_id}[{ti.map_index}]"
        task = f"{ti.dag_id}/{ti.run_id}/{task_id}"
        job_run_id = f"{task}/{ti.try_number}"
        self.labels = {TASK_LABEL: f"{settings.docker_network()}/{task}"}
        self._clear_the_track()
        as_of = dag_run.run_after.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.command = [
            self.job,
            *("--run-id", job_run_id),
            *("--as-of", as_of),
            *("--params", json.dumps(self.params_for_job)),
        ]
        # The private environment does not show up in the rendered fields of the UI.
        self._private_environment = job_environment()
        if self.source:
            self._private_environment |= source_environment(self.source)
        self.log.info("job %s as %s, for %s: %s", self.job, job_run_id, as_of, self.command[-1])
        lineage.report("START", job_run_id)
        try:
            lines = super().execute(context)
        except DockerContainerFailedSkipException:
            self.log.info("%s has found nothing to do", self.job)
            Registry().save_job_run(job_run_id, self.job, NO_NEW_DATA, None)
            lineage.report("ABORT", job_run_id)
            raise
        except DockerContainerFailedException as error:
            code, result = exit_code(error), last_result(error.logs or [])
            self.log.error("%s has ended with exit code %s", self.job, code)
            Registry().save_job_run(job_run_id, self.job, code, result)
            lineage.report("FAIL", job_run_id, result)
            if code in FINAL:
                raise AirflowFailException(
                    f"{self.job}: {FINAL[code]}. {_failures(result)}"
                ) from error
            raise AirflowException(f"{self.job} failed with exit code {code}, see above") from error
        result = last_result(lines or [])
        if result is None:
            raise AirflowException(f"{self.job} ended without a result line")
        self.log.info(
            "%s is done after %s ms: %s rows in, %s out, %s rejected, days %s",
            self.job,
            *(result.get(name) for name in ("duration_ms", "rows_in", "rows_out", "rows_rejected")),
            ", ".join(result.get("affected_dates", [])) or "none",
        )
        Registry().save_job_run(job_run_id, self.job, 0, result)
        lineage.report("COMPLETE", job_run_id, result)
        for asset in self.outlets:
            # Whoever listens to the asset learns which days to compute again.
            context["outlet_events"][asset].extra = {
                "affected_dates": result.get("affected_dates", [])
            }
        return result

    def _clear_the_track(self) -> None:
        """Removes what an earlier attempt has left behind.

        If the scheduler dies, its containers go on without anybody waiting for them. Airflow starts
        the next attempt within seconds, and then two containers would write to the same tables.
        """
        mine = f"{TASK_LABEL}={self.labels[TASK_LABEL]}"
        for container in self.cli.containers(all=True, filters={"label": mine}):
            self.log.warning("removing container %s of an earlier attempt", container["Id"][:12])
            try:
                self.cli.remove_container(container["Id"], force=True)
            except APIError as gone:
                self.log.info("it has gone by itself: %s", gone)


def _failures(result: dict[str, Any] | None) -> str:
    """The checks that have failed, for the message that ends in the mail."""
    checks = (result or {}).get("dq", {}).get("results", [])
    return "; ".join(
        f"{check['dataset']} {check['check']}: {check['observed']}, expected {check['expected']}"
        for check in checks
        if not check["passed"]
    )
