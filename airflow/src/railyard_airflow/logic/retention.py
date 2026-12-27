"""The configuration of ry17: how long what is kept."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any

import yaml
from pydantic import BaseModel, ConfigDict, Field

SUNDAY = 6
Days = Annotated[int, Field(ge=1)]
Name = Annotated[str, Field(pattern=r"^[a-z_]+\.[a-z_0-9]+$")]
Column = Annotated[str, Field(pattern=r"^[a-z_]+$")]


class _Config(BaseModel):
    """Unknown keys are mistakes, and nobody changes the configuration at runtime."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class Rows(_Config):
    """Old rows of a table that grows without anybody needing its past."""

    table: Name
    column: Column
    days: Days


class Lake(_Config):
    """The tables of the lake: how far back one can go, and what is deleted."""

    #: Forecasts can be repeated and reprocessings undone for as long (ry14, ry16).
    keep_days: Annotated[int, Field(ge=7)]
    keep_snapshots: Annotated[int, Field(ge=10)]
    orphans_after_days: Annotated[int, Field(ge=2)]
    rows: tuple[Rows, ...]

    def orders(self, tables: list[str], thoroughly: bool) -> list[dict[str, Any]]:
        """What to do with each table. The heavy work is for Sundays."""
        old = {rule.table: rule for rule in self.rows}
        found = []
        for table in sorted(tables):
            order: dict[str, Any] = {
                "table": table,
                "compact": True,
                "keep_days": self.keep_days,
                "keep_snapshots": self.keep_snapshots,
            }
            if rule := old.get(table):
                order["delete_rows"] = {"column": rule.column, "older_than_days": rule.days}
            if thoroughly:
                order |= {"manifests": True, "orphans_after_days": self.orphans_after_days}
            found.append(order)
        return found


class Files(_Config):
    """A folder of the landing zone."""

    prefix: Annotated[str, Field(pattern=r"^[a-z_]+/$")]
    days: Days


class Retention(_Config):
    """The whole file."""

    lake: Lake
    landing: tuple[Files, ...]
    warehouse: tuple[Rows, ...]
    remote_archive_days: Days
    airflow_runs_days: Days


def load(path: Path) -> Retention:
    """A mistake in the file is an import error of the DAG and names the wrong field."""
    return Retention.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
