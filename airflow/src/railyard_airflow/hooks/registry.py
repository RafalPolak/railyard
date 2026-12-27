"""The books of the yard: which files came, what they are and how far they have got (schema ops)."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from typing import Any

from railyard_airflow.hooks import stores
from railyard_airflow.logic.completeness import RemoteFile

log = logging.getLogger(__name__)

#: Columns of a file as jobs see it in a work list.
WORK_COLUMNS = ("sha256", "uri", "source", "domain", "format", "schema_version")

SEEN = """
    SELECT remote_path, size_bytes, modified_at FROM ops.file_receipt WHERE source = %s
"""

REGISTER = """
    INSERT INTO ops.file_registry
        (sha256, source, remote_path, size_bytes, landing_uri, status, received_at, dag_id, run_id)
    VALUES (%(sha256)s, %(source)s, %(path)s, %(size)s, %(uri)s, 'RECEIVED', now(), %(dag_id)s,
            %(run_id)s)
    ON CONFLICT (sha256) DO NOTHING
"""

# A duplicate is a file whose hash an earlier delivery has registered. A retried task finds its own.
RECEIPT = """
    INSERT INTO ops.file_receipt
        (source, remote_path, size_bytes, modified_at, sha256, duplicate, received_at, run_id)
    SELECT %(source)s, %(path)s, %(size)s, %(modified)s, sha256,
           (source, remote_path, run_id) <> (%(source)s, %(path)s, %(run_id)s), now(), %(run_id)s
    FROM ops.file_registry WHERE sha256 = %(sha256)s
    ON CONFLICT DO NOTHING
"""

NEW_FILES = """
    SELECT count(*) FROM ops.file_receipt WHERE source = %s AND run_id = %s AND NOT duplicate
"""

# Reference data has its own way in (ry02).
PENDING = """
    SELECT sha256, landing_uri, source, domain, format, schema_version FROM ops.file_registry
    WHERE status = %s AND domain IS NOT DISTINCT FROM %s
    ORDER BY file_id
"""

CLASSIFIED = """
    UPDATE ops.file_registry
    SET status = 'CLASSIFIED', domain = %(domain)s, format = %(format)s,
        schema_version = %(schema_version)s, landing_uri = %(uri)s
    WHERE sha256 = %(sha256)s
"""

QUARANTINED = """
    UPDATE ops.file_registry SET status = 'QUARANTINED', processed_at = now()
    WHERE sha256 = %(sha256)s
"""

QUARANTINE = """
    INSERT INTO ops.quarantine_file
        (sha256, reason, detail, quarantine_uri, quarantined_at, dag_id, run_id)
    VALUES (%(sha256)s, %(reason)s, %(detail)s, %(uri)s, now(), %(dag_id)s, %(run_id)s)
    ON CONFLICT (sha256) DO UPDATE SET reason = excluded.reason, detail = excluded.detail
"""

PARSED = """
    UPDATE ops.file_registry SET status = 'PARSED', processed_at = now() WHERE sha256 = ANY(%s)
"""

JOB_RUN = """
    INSERT INTO ops.job_runs
        (job_run_id, job, exit_code, rows_in, rows_out, rows_rejected, duration_ms, result,
         finished_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())
    ON CONFLICT (job_run_id) DO NOTHING
"""

# Repeating a task must not book its checks twice.
DQ_RESULT = """
    INSERT INTO ops.dq_results
        (job_run_id, dataset, check_name, severity, passed, observed, expected, checked_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, now())
    ON CONFLICT DO NOTHING
"""

WATERMARK = """
    INSERT INTO ops.watermarks (pipeline, value, updated_at, run_id) VALUES (%s, %s, now(), %s)
    ON CONFLICT (pipeline) DO UPDATE SET
        value = excluded.value, updated_at = excluded.updated_at, run_id = excluded.run_id
"""


class Registry:
    """The only place that writes these tables. Every method is one transaction and repeatable."""

    def __init__(self) -> None:
        self.hook = stores.warehouse()

    def _write(self, statements: Iterable[tuple[str, Sequence[Any]]]) -> None:
        """All statements in one transaction."""
        with self.hook.get_conn() as connection, connection.cursor() as cursor:
            for sql, rows in statements:
                if rows:
                    cursor.executemany(sql, rows)

    # --- Receiving (ry04) ----------------------------------------------------------------------

    def unseen(self, source: str, files: Iterable[RemoteFile]) -> list[RemoteFile]:
        """Files that were not received yet in exactly this version."""
        seen = {
            (path, size, modified)
            for path, size, modified in self.hook.get_records(SEEN, (source,))
        }
        return [
            file
            for file in files
            if (file.path, file.size, datetime.fromisoformat(file.modified)) not in seen
        ]

    def register(
        self, source: str, dag_id: str, run_id: str, deliveries: Iterable[Mapping[str, Any]]
    ) -> int:
        """Book deliveries. Returns how many of this run brought a file we did not have."""
        rows = [{**d, "source": source, "dag_id": dag_id, "run_id": run_id} for d in deliveries]
        self._write([(REGISTER, rows), (RECEIPT, rows)])
        new = int(self.hook.get_first(NEW_FILES, (source, run_id))[0])
        log.info("%s deliveries booked for %s, %s of them new", len(rows), source, new)
        return new

    # --- Routing and ingestion (ry05 to ry08) --------------------------------------------------

    def pending(self, status: str, domain: str | None = None) -> list[dict[str, Any]]:
        """Files that wait for the next step, oldest first. This, not an event, says what to do."""
        rows = self.hook.get_records(PENDING, (status, domain))
        return [dict(zip(WORK_COLUMNS, row, strict=True)) for row in rows]

    def classified(self, files: Sequence[Mapping[str, Any]]) -> None:
        """These files are on the track of their domain now."""
        self._write([(CLASSIFIED, files)])

    def quarantine(self, files: Iterable[Mapping[str, Any]], dag_id: str, run_id: str) -> None:
        """These files are set aside, with the reason. Nobody takes them again by himself."""
        rows = [{**file, "dag_id": dag_id, "run_id": run_id} for file in files]
        self._write([(QUARANTINE, rows), (QUARANTINED, rows)])

    def parsed(self, hashes: Sequence[str]) -> None:
        """These files are in silver, and have passed the checks there."""
        self._write([(PARSED, [(list(hashes),)])])

    # --- Watermarks (ry10, ry11) ---------------------------------------------------------------

    def watermark(self, pipeline: str) -> dict[str, Any]:
        """How far the pipeline has read. Empty before the first good run."""
        row = self.hook.get_first(
            "SELECT value FROM ops.watermarks WHERE pipeline = %s", (pipeline,)
        )
        return dict(row[0]) if row else {}

    def save_watermark(self, pipeline: str, value: Mapping[str, Any], run_id: str) -> None:
        """Call this last: from here on, nobody reads again what lies before the watermark."""
        self._write([(WATERMARK, [(pipeline, json.dumps(value), run_id)])])
        log.info("the watermark of %s is now %s", pipeline, json.dumps(value))

    # --- Jobs ----------------------------------------------------------------------------------

    def save_job_run(
        self, job_run_id: str, job: str, exit_code: int, result: Mapping[str, Any] | None
    ) -> None:
        """Books one attempt of a job, together with its data quality checks.

        :param result: the result line of the job, if it has got that far
        """
        result = result or {}
        columns = ("rows_in", "rows_out", "rows_rejected", "duration_ms")
        run = (
            job_run_id,
            job,
            exit_code,
            *(result.get(column) for column in columns),
            json.dumps(result) if result else None,
        )
        names = ("dataset", "check", "severity", "passed", "observed", "expected")
        checks = [
            (job_run_id, *(check[name] for name in names))
            for check in result.get("dq", {}).get("results", [])
        ]
        self._write([(JOB_RUN, [run]), (DQ_RESULT, checks)])
