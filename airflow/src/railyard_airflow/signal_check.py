"""Logic of ``ry01_signal_check``: which signals exist, how to read one, how to judge them all."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from enum import StrEnum
from typing import TypedDict

from airflow.sdk.exceptions import AirflowException, AirflowSkipException

from railyard_airflow import mails, probes, settings

log = logging.getLogger(__name__)

XCOM_KEY = "health"

#: Columns of ops.health_check, in the order `rows` fills them.
COLUMNS = ["run_id", "system", "status", "detail", "latency_ms", "checked_at"]

#: Task suffix -> probe. The order is the order in the graph and in the alert.
SIGNALS: dict[str, probes.Probe] = {
    "ftp_partner_a": probes.ftp("ftp_partner_a"),
    "ftp_partner_b": probes.ftp("ftp_partner_b"),
    "sftp_infra_manager": probes.sftp("sftp_infra_manager"),
    "object_store": probes.bucket("object_store", "railyard-landing"),
    "warehouse": probes.postgres("warehouse"),
    "legacy_tms": probes.postgres("legacy_tms"),
    "kafka": probes.kafka("kafka_default"),
    "weather_api": probes.http_get(
        "weather_api",
        "/v1/forecast",
        {"latitude": "52.0", "longitude": "19.0", "hourly": "temperature_2m"},
    ),
}


class Status(StrEnum):
    """What a signal shows. SKIPPED means that the system is not part of this stack."""

    UP = "UP"
    DOWN = "DOWN"
    SKIPPED = "SKIPPED"


class Health(TypedDict):
    """One reading, in a shape that travels through XCom as plain JSON."""

    system: str
    status: str
    detail: str
    latency_ms: int | None
    checked_at: str


def _health(system: str, status: Status, detail: str, latency_ms: int | None = None) -> Health:
    """A reading, taken now."""
    return Health(
        system=system,
        status=status.value,
        detail=detail,
        latency_ms=latency_ms,
        checked_at=datetime.now(UTC).isoformat(),
    )


def read_signal(system: str) -> Health:
    """Probe one system. A probe that raises is a DOWN reading, not a crash."""
    if system == "kafka" and not settings.streaming_enabled():
        return _health(system, Status.SKIPPED, "streaming profile is not running")
    started = time.perf_counter()
    try:
        ok, detail = SIGNALS[system]()
    except Exception as error:
        # Whatever it is: whoever looks into this log wants to know where it came from.
        log.warning("%s does not answer", system, exc_info=True)
        ok, detail = False, f"{type(error).__name__}: {error}"
    latency_ms = round((time.perf_counter() - started) * 1000)
    log.info("%s: %s after %s ms, %s", system, "UP" if ok else "DOWN", latency_ms, detail)
    return _health(system, Status.UP if ok else Status.DOWN, detail, latency_ms)


def set_task_state(health: Health) -> None:
    """Show the reading in the grid: a DOWN signal is retried and then red, SKIPPED is pink."""
    if health["status"] == Status.SKIPPED:
        raise AirflowSkipException(health["detail"])
    if health["status"] == Status.DOWN:
        raise AirflowException(f"{health['system']} is DOWN: {health['detail']}")


def summarize(readings: Mapping[str, Health | None]) -> list[Health]:
    """A check that never reported (crash, timeout) counts as DOWN: silence is not health."""
    return [
        reading or _health(system, Status.DOWN, "check crashed or timed out: see its log")
        for system, reading in readings.items()
    ]


def down(summary: list[Health]) -> list[Health]:
    """The readings that somebody has to hear about."""
    return [health for health in summary if health["status"] == Status.DOWN]


def rows(run_id: str, summary: list[Health]) -> list[tuple[str | int | None, ...]]:
    """For ``ops.health_check``, in the order of ``COLUMNS``."""
    return [
        (run_id, h["system"], h["status"], h["detail"], h["latency_ms"], h["checked_at"])
        for h in summary
    ]


def alert(summary: list[Health]) -> tuple[str, str]:
    """Subject and HTML body of the degradation mail."""
    failed = down(summary)
    names = ", ".join(health["system"] for health in failed)
    subject = f"[railyard] {len(failed)} of {len(summary)} signals DOWN: {names}"
    rows = [(health["system"], health["detail"]) for health in failed]
    return subject, mails.table(("System", "Detail"), rows)
