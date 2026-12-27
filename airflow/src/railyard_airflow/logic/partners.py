"""The configuration of ry18: who gets reports, where, and on which days."""

from __future__ import annotations

from datetime import date, time
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field


class _Config(BaseModel):
    """Unknown keys are mistakes, and nobody changes the configuration at runtime."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class Partner(_Config):
    """A company and its mailbox. The name is also the id of the connection."""

    name: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]*$")]
    #: Its code as a railway undertaking: it sees the wagons that it keeps.
    company: Annotated[str, Field(pattern=r"^[A-Z]{2}$")]
    protocol: Literal["ftp", "sftp"]
    remote_dir: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_/]*$")]
    contact: str


class Calendar(_Config):
    """When reports are due: at this local time, on every day that is no weekend and no holiday."""

    timezone: str
    at: time
    holidays: tuple[date, ...]


class Outbound(_Config):
    """The whole file."""

    calendar: Calendar
    partners: Annotated[tuple[Partner, ...], Field(min_length=1)]


def load(path: Path) -> Outbound:
    """A mistake in the file is an import error of the DAG and names the wrong field."""
    return Outbound.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
