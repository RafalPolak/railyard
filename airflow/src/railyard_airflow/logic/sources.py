"""The configuration of ry04: which servers, and what each of them promises."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

from railyard_airflow.logic.completeness import Completeness


class Source(BaseModel):
    """One remote server. Its name is also its connection id, its pool and the suffix of its DAG."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str
    protocol: Literal["ftp", "sftp"]
    remote_dir: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_/]*$")]
    patterns: Annotated[tuple[str, ...], Field(min_length=1)]
    completeness: Completeness
    schedule: str
    post_action: Literal["archive", "none"]


def load(path: Path) -> list[Source]:
    """A mistake in the file is an import error of the DAG and names the wrong field."""
    entries: dict[str, dict[str, Any]] = yaml.safe_load(path.read_text(encoding="utf-8"))["sources"]
    return [Source(name=name, **entry) for name, entry in entries.items()]
