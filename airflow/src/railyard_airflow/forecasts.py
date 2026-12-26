"""Logic of ``ry14_wagon_eta_planner``: the mail about wagons that will be late."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from html import escape
from typing import Any

REASONS = {
    "MISSED_CONNECTION": "misses a connection",
    "TIGHT_CONNECTION": "may miss a connection",
    "NO_ROOM": "finds no room on its train",
    "BAD_ORDER": "waits for repair",
    "NO_ROUTE": "no train leads there",
}


def digest(wagons: Sequence[Mapping[str, Any]]) -> tuple[str, str]:
    rows = "".join(
        "<tr>"
        + "".join(
            f"<td>{escape(str(value))}</td>"
            for value in (
                wagon["wagon_no"],
                wagon["consignment_no"],
                REASONS[wagon["risk_reason"]],
                wagon.get("eta_ts", "unknown"),
                wagon.get("planned_eta_ts", "unknown"),
            )
        )
        + "</tr>"
        for wagon in wagons
    )
    names = ("Wagon", "Consignment", "What", "Expected", "Without the trouble")
    header = "".join(f"<th>{name}</th>" for name in names)
    subject = f"[railyard] {len(wagons)} more wagons at risk"
    return subject, f"<table><tr>{header}</tr>{rows}</table>"
