"""Deployment settings, read from the environment when asked for (never at import time)."""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path
from typing import Any

#: Baseline for every task. DAGs override single values, never the whole dictionary.
DEFAULT_ARGS: dict[str, Any] = {
    "owner": "railyard",
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
    "execution_timeout": timedelta(minutes=5),
}


def streaming_enabled() -> bool:
    """Whether the stack runs with the optional `streaming` Compose profile."""
    return os.environ.get("RAILYARD_STREAMING_ENABLED", "true").strip().lower() == "true"


def alert_email() -> str:
    return os.environ.get("RAILYARD_ALERT_EMAIL", "yardmaster@railyard.test")


def load_doc(dag_id: str) -> str:
    """The DAG's page in docs/dags. A missing page is an import error on purpose."""
    docs = Path(os.environ.get("RAILYARD_DOCS_DIR", "/opt/railyard/docs/dags"))
    return (docs / f"{dag_id}.md").read_text(encoding="utf-8")
