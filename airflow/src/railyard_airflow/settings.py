"""Deployment settings, read from the environment when asked for (never at import time)."""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path
from typing import Any

#: Baseline for every task. DAGs override single values, never the whole dictionary.
DEFAULT_ARGS: dict[str, Any] = {
    "owner": "railyard",
    # After 10, 20, 40 and 80 seconds. A service that restarts must not cost us a run (e2e/chaos).
    "retries": 4,
    "retry_delay": timedelta(seconds=10),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=5),
}


def streaming_enabled() -> bool:
    """Whether the stack runs with the optional `streaming` Compose profile."""
    return os.environ.get("RAILYARD_STREAMING_ENABLED", "true").strip().lower() == "true"


def alert_email() -> str:
    """Who gets the mails about trouble."""
    return os.environ.get("RAILYARD_ALERT_EMAIL", "yardmaster@railyard.test")


def docker_url() -> str:
    """The Docker API, behind a proxy that lets only a part of it through (ADR-0002)."""
    return os.environ.get("RAILYARD_DOCKER_URL", "tcp://docker-socket-proxy:2375")


def docker_network() -> str:
    """The Compose network that job containers join. Compose names it after the project."""
    return os.environ.get("RAILYARD_DOCKER_NETWORK", "railyard_jobs")


def platform_network() -> str:
    """The network of the platform itself. Only for containers of our own Airflow image."""
    return os.environ.get("RAILYARD_PLATFORM_NETWORK", "railyard_platform")


def job_image(name: str) -> str:
    """A DAG and the jobs it starts are deployed together, so one tag covers all job images."""
    return f"railyard/{name}:{os.environ.get('RAILYARD_JOB_IMAGE_TAG', 'dev')}"


def lake_warehouse() -> str:
    """Where Iceberg keeps the files of its tables."""
    return os.environ.get("RAILYARD_LAKE_WAREHOUSE", "s3://railyard-lake/warehouse")


def log_format() -> str:
    """How jobs write their logs: ``text`` for people, ``json`` for a log collector (ADR-0020)."""
    chosen = os.environ.get("RAILYARD_LOG_FORMAT", "text")
    if chosen not in ("text", "json"):
        # The job itself would find no such format, and run without a single line in its log.
        raise ValueError(f"RAILYARD_LOG_FORMAT has to be text or json, not {chosen!r}")
    return chosen


def lineage_url() -> str:
    """Where jobs report what they read and write. Empty without the `lineage` profile."""
    return os.environ.get("RAILYARD_LINEAGE_URL", "")


def load_doc(dag_id: str) -> str:
    """The DAG's page in docs/dags. A missing page is an import error on purpose."""
    docs = Path(os.environ.get("RAILYARD_DOCS_DIR", "/opt/railyard/docs/dags"))
    return (docs / f"{dag_id}.md").read_text(encoding="utf-8")
