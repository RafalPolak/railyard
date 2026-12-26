"""Logic of the DAGs that compute gold tables (``ry12``, ``ry13``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any

from airflow.sdk import Param


def params() -> dict[str, Param]:
    """For runs by hand. Runs that somebody else starts know their days."""
    return {
        "dates": Param(
            [],
            type="array",
            items={"type": "string", "format": "date"},
            title="Days to compute again",
            description="One per line, like 2026-03-27. Empty = yesterday.",
        )
    }


def affected_dates(
    triggering: Mapping[Any, Iterable[Any]],
    asked_for: Sequence[str],
    run_after: datetime,
    domains: Iterable[str],
) -> list[str]:
    """The days this run is about: asked for by somebody, changed by an event, or yesterday.

    :param domains: what the results are made of. The past of other domains (ry16) does not matter
    :return: nothing if the run was started by a change that does not matter
    """
    if asked_for:
        return sorted(set(asked_for))
    changed = {
        date
        for events in triggering.values()
        for event in events
        if (event.extra or {}).get("domain") in (None, *domains)
        for date in (event.extra or {}).get("affected_dates") or []
    }
    others = [e for events in triggering.values() for e in events if "domain" in (e.extra or {})]
    if others and not changed:
        return []
    return sorted(changed) or [(run_after - timedelta(days=1)).date().isoformat()]
