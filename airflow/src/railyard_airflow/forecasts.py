"""Logic of ``ry14_wagon_eta_planner``: the mail about wagons that will be late."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from railyard_airflow import mails

#: The reasons of the job ``wagon-eta-gold``, in words for dispatchers
REASONS = {
    "MISSED_CONNECTION": "misses a connection",
    "TIGHT_CONNECTION": "may miss a connection",
    "NO_ROOM": "finds no room on its train",
    "BAD_ORDER": "waits for repair",
    "NO_ROUTE": "no train leads there",
}


def digest(wagons: Sequence[Mapping[str, Any]]) -> tuple[str, str]:
    """Subject and body of the mail. The job has chosen the wagons, those with most delay first."""
    rows = [
        (
            wagon["wagon_no"],
            wagon["consignment_no"],
            REASONS[wagon["risk_reason"]],
            # Spark leaves out what is missing: no train leads there, so there is no arrival.
            wagon.get("eta_ts", "unknown"),
            wagon.get("planned_eta_ts", "unknown"),
        )
        for wagon in wagons
    ]
    columns = ("Wagon", "Consignment", "What", "Expected", "Without the trouble")
    return f"[railyard] {len(wagons)} more wagons at risk", mails.table(columns, rows)
