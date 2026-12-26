"""Logic of ``ry11_train_running_stream``."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from html import escape
from typing import Any


def alert(anomalies: Sequence[Mapping[str, Any]]) -> tuple[str, str]:
    """Subject and body of the mail about trains that have suddenly lost much time."""
    rows = "".join(
        f"<tr><td>{escape(a['train_uid'])}</td><td>{a['location_id']}</td><td>{a['minutes']}</td></tr>"
        for a in anomalies
    )
    header = "<tr><th>Train</th><th>Location</th><th>Minutes lost since the last point</th></tr>"
    return (
        f"[railyard] {len(anomalies)} trains with a sudden delay",
        f"<table>{header}{rows}</table>",
    )
