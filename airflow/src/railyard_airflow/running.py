"""Logic of ``ry11_train_running_stream``."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from railyard_airflow import mails


def alert(anomalies: Sequence[Mapping[str, Any]]) -> tuple[str, str]:
    """Subject and body of the mail about trains that have suddenly lost much time."""
    columns = ("Train", "Location", "Minutes lost since the last point")
    rows = [(a["train_uid"], a["location_id"], a["minutes"]) for a in anomalies]
    subject = f"[railyard] {len(anomalies)} trains with a sudden delay"
    return subject, mails.table(columns, rows)
