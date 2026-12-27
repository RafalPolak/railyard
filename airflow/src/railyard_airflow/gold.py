"""Logic of the DAGs that compute gold tables (``ry12``, ``ry13``)."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any

from airflow.sdk import Param

log = logging.getLogger(__name__)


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
        log.info("days asked for by hand: %s", ", ".join(sorted(set(asked_for))))
        return sorted(set(asked_for))
    # An event of ry16 names its domain. Those of silver tables do not: they always count.
    changed = {
        date
        for events in triggering.values()
        for event in events
        if (event.extra or {}).get("domain") in (None, *domains)
        for date in (event.extra or {}).get("affected_dates") or []
    }
    others = [e for events in triggering.values() for e in events if "domain" in (e.extra or {})]
    if others and not changed:
        log.info("only the past of other domains has changed, there is nothing to do")
        return []
    if changed:
        log.info("days that have changed: %s", ", ".join(sorted(changed)))
        return sorted(changed)
    yesterday = (run_after - timedelta(days=1)).date().isoformat()
    log.info("nobody names a day, so it is yesterday: %s", yesterday)
    return [yesterday]
