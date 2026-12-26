"""The configuration of ry18: who gets reports, where, and on which days."""

from __future__ import annotations

from datetime import date, time
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field


class _Config(BaseModel):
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
    timezone: str
    at: time
    holidays: tuple[date, ...]


class Outbound(_Config):
    calendar: Calendar
    partners: Annotated[tuple[Partner, ...], Field(min_length=1)]


def load(path: Path) -> Outbound:
    return Outbound.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
