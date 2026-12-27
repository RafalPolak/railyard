"""Tells Marquez which task has made which tables from what, as OpenLineage events (ADR-0015).

Jobs say in their result line what they have read and written. Nothing here may fail a task: lineage
is about the work, it is not the work.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from railyard_airflow import settings

log = logging.getLogger(__name__)

NAMESPACE = "railyard"
PRODUCER = "https://railyard.test/airflow"
SPEC = "https://openlineage.io/spec"


def report(state: str, job_run_id: str, result: Mapping[str, Any] | None = None) -> None:
    """Sends one event about one attempt of a job, if there is somebody to send it to.

    :param state: START, COMPLETE, ABORT (there was nothing to do) or FAIL
    """
    url = settings.lineage_url()
    if not url:
        return
    import requests

    try:
        requests.post(
            f"{url}/api/v1/lineage", json=event(state, job_run_id, result or {}), timeout=5
        ).raise_for_status()
    except requests.RequestException as problem:
        log.warning("lineage was not reported: %s", problem)


def event(state: str, job_run_id: str, result: Mapping[str, Any]) -> dict[str, Any]:
    """The event in OpenLineage's words.

    The same attempt of the same task always gets the same run id. That is how its START and its
    COMPLETE belong together.
    """
    dag_id, rest = job_run_id.split("/", 1)
    run_id, task_id, _ = rest.rsplit("/", 2)
    # The runs of a mapped task are runs of one job
    task_id = re.sub(r"\[\d+\]$", "", task_id)
    parent = {
        "_producer": PRODUCER,
        "_schemaURL": f"{SPEC}/facets/1-1-0/ParentRunFacet.json#/$defs/ParentRunFacet",
        "run": {"runId": _uuid(f"{dag_id}/{run_id}")},
        "job": {"namespace": NAMESPACE, "name": dag_id},
    }
    return {
        "eventType": state,
        "eventTime": datetime.now(UTC).isoformat(),
        "producer": PRODUCER,
        "schemaURL": f"{SPEC}/2-0-2/OpenLineage.json#/$defs/RunEvent",
        "run": {"runId": _uuid(job_run_id), "facets": {"parent": parent}},
        "job": {"namespace": NAMESPACE, "name": f"{dag_id}.{task_id}"},
        "inputs": _datasets(result.get("inputs", [])),
        "outputs": _datasets(result.get("outputs", [])),
    }


def _datasets(names: Sequence[str]) -> list[dict[str, str]]:
    """``lake:silver.wagon_event`` is the table silver.wagon_event in the lake."""
    pairs = (name.split(":", 1) for name in names)
    return [{"namespace": system, "name": table} for system, table in pairs]


def _uuid(name: str) -> str:
    """OpenLineage wants UUIDs. One that is made from a name is the same every time."""
    return str(uuid5(NAMESPACE_URL, name))
