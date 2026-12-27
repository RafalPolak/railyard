"""Logic of ``ry16_reprocessing_controller``: requests to change the past, and their record."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from html import escape
from typing import Any

from airflow.sdk import Param
from airflow.sdk.exceptions import AirflowFailException

from railyard_airflow import mails
from railyard_airflow.hooks import stores

log = logging.getLogger(__name__)

DOMAINS = ["wagon_events", "delay_reports", "timetables", "train_running"]
REBUILD, REPLAY, GOLD, UNDO = "rebuild_silver", "replay_from_landing", "rebuild_gold", "undo"
MODES = [REBUILD, REPLAY, GOLD, UNDO]
#: More at once would block the other pipelines for hours. Ask twice.
MOST_DAYS = 31

BEGIN = """
    INSERT INTO ops.reprocessing_log
        (run_id, domain, mode, date_from, date_to, reason, status, started_at)
    VALUES (%(run_id)s, %(domain)s, %(mode)s, %(first)s, %(last)s, %(reason)s, 'RUNNING', now())
    ON CONFLICT (run_id) DO UPDATE SET status = 'RUNNING', finished_at = NULL
"""

END = """
    UPDATE ops.reprocessing_log
    SET status = %s, changes = %s, snapshots = %s, finished_at = now() WHERE run_id = %s
"""

#: It cannot be undone twice.
TAKEN_BACK = """
    UPDATE ops.reprocessing_log SET status = 'UNDONE', snapshots = NULL WHERE run_id = %s
"""

EARLIER = """
    SELECT domain, status, date_from, date_to, snapshots FROM ops.reprocessing_log WHERE run_id = %s
"""


def params() -> dict[str, Param]:
    """The trigger form. What does not fit is refused before a run even exists."""
    day = {"type": "string", "format": "date"}
    return {
        "domain": Param("wagon_events", type="string", enum=DOMAINS, title="What"),
        "mode": Param(
            REBUILD,
            type="string",
            enum=MODES,
            title="How",
            description=(
                "rebuild_silver: from bronze. replay_from_landing: parse the files again first. "
                "rebuild_gold: silver is fine, only compute the results again. "
                "undo: take an earlier run of this DAG back."
            ),
        ),
        "date_from": Param("2026-03-27", **day, title="First day"),
        "date_to": Param("2026-03-27", **day, title="Last day"),
        "dry_run": Param(
            True,
            type="boolean",
            title="Only show what would change",
            description="Look at the mail first, then run it again without this.",
        ),
        "reason": Param(
            "", type="string", title="Why", description="At least ten characters, for the record."
        ),
        "max_loss_percent": Param(
            5,
            type="integer",
            minimum=0,
            maximum=100,
            title="Loss that is plausible",
            description="If a day loses more of its rows than this, nothing is published.",
        ),
        "undo_run": Param(
            "", type="string", title="Run to undo", description="Its run id, only for undo."
        ),
    }


def open_request(values: Mapping[str, Any], run_id: str) -> dict[str, Any]:
    """Checks the request and opens its record. A wrong request leaves no record."""
    request = (
        _undo(values) if values["mode"] == UNDO else validate(values, datetime.now(UTC).date())
    )
    record = {**request, "run_id": run_id, "first": request["days"][0], "last": request["days"][-1]}
    stores.warehouse().run(BEGIN, parameters=record)
    log.info(
        "%s of %s for %s to %s, dry run: %s. Reason: %s",
        request["mode"],
        request["domain"],
        record["first"],
        record["last"],
        request["dry_run"],
        request["reason"],
    )
    return request


def validate(values: Mapping[str, Any], today: date) -> dict[str, Any]:
    """The request with its days spelled out. Names all mistakes at once."""
    problems = []
    if len(values["reason"].strip()) < 10:
        problems.append("say why, in at least ten characters")
    if values["mode"] == REPLAY and values["domain"] == "train_running":
        problems.append("train running comes from Kafka, there are no files to replay")
    try:
        first, last = (date.fromisoformat(values[name]) for name in ("date_from", "date_to"))
    except ValueError as error:
        raise AirflowFailException(str(error)) from None
    if last < first:
        problems.append("the last day is before the first")
    if (last - first).days >= MOST_DAYS:
        problems.append(f"at most {MOST_DAYS} days at once")
    if last > today:
        problems.append("the future cannot be worked out again")
    if problems:
        raise AirflowFailException("; ".join(problems))
    days = [(first + timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]
    names = ("domain", "mode", "dry_run", "reason", "max_loss_percent")
    return {**{name: values[name] for name in names}, "days": days, "snapshots": None}


def _undo(values: Mapping[str, Any]) -> dict[str, Any]:
    """The request to take an earlier run back: its domain and days, and the snapshots before it."""
    row = stores.warehouse().get_first(EARLIER, (values["undo_run"],))
    if row is None:
        raise AirflowFailException(f"there is no reprocessing {values['undo_run']!r}")
    domain, status, first, last, snapshots = row
    if status != "COMMITTED" or not snapshots:
        raise AirflowFailException(f"{values['undo_run']} is {status}, there is nothing to undo")
    dates = {"date_from": first.isoformat(), "date_to": last.isoformat(), "domain": domain}
    request = validate({**values, **dates}, date.max)
    return {**request, "snapshots": snapshots, "undone": values["undo_run"]}


def verdict(request: Mapping[str, Any], comparison: Mapping[str, Any]) -> str:
    """What to do with the draft."""
    if comparison["problems"]:
        return "REJECTED"
    if not comparison["changes"]:
        return "NO_CHANGE"
    return "DRY_RUN" if request["dry_run"] else "COMMITTED"


def outcome(
    request: Mapping[str, Any],
    comparison: Mapping[str, Any] | None,
    closed: Mapping[str, Any] | None,
    announced: Any,
) -> str:
    """How it ended, from what the tasks have left behind. Nothing means that a task has failed.

    :param closed: the result of publishing or discarding the draft, or of the undo
    """
    if request["mode"] == GOLD:
        return "COMMITTED" if announced else "FAILED"
    if closed is None:
        return "FAILED"
    if request["mode"] == UNDO:
        return "UNDONE" if announced else "FAILED"
    decision = verdict(request, comparison or {"problems": ["it was not compared"], "changes": []})
    return "FAILED" if decision == "COMMITTED" and not announced else decision


def close_record(
    run_id: str,
    request: Mapping[str, Any],
    comparison: Mapping[str, Any] | None,
    closed: Mapping[str, Any] | None,
    announced: Any,
) -> str:
    """Writes down how the request has ended. Returns the status, also for the mail."""
    status = outcome(request, comparison, closed, announced)
    changes = json.dumps((comparison or {}).get("changes"))
    # Only what was published can be undone
    snapshots = (closed or {}).get("snapshots") if status == "COMMITTED" else None
    hook = stores.warehouse()
    hook.run(END, parameters=(status, changes, json.dumps(snapshots), run_id))
    if status == "UNDONE":
        hook.run(TAKEN_BACK, parameters=(request["undone"],))
    log.info("%s has ended as %s", run_id, status)
    return status


def mail(
    request: Mapping[str, Any], comparison: Mapping[str, Any] | None, status: str, run_id: str
) -> tuple[str, str]:
    """Subject and body for whoever has asked."""
    changes: Sequence[Mapping[str, Any]] = (comparison or {}).get("changes") or []
    problems: Sequence[str] = (comparison or {}).get("problems") or []
    columns = ("table", "day", "before", "after", "added", "removed")
    meaning = {
        "COMMITTED": "Published. Results are being computed again.",
        "UNDONE": "The earlier state is back. Results are being computed again.",
        "NO_CHANGE": "The past is as it was, nothing had to be published.",
        "DRY_RUN": "Nothing was published. Run it again without dry_run if this is what you want.",
        "REJECTED": "Nothing was published, because the result is not plausible:",
        "FAILED": "Something went wrong, look at the red task. Nothing half-done was announced.",
    }[status]
    body = f"<p>{request['mode']} of {request['domain']}, {request['days'][0]} to "
    body += f"{request['days'][-1]}: {escape(request['reason'])}</p><p>{meaning}</p>"
    body += "".join(f"<p>{escape(problem)}</p>" for problem in problems)
    if changes:
        titles = [name.capitalize() for name in columns]
        body += mails.table(titles, [[row[name] for name in columns] for row in changes])
    subject = f"[railyard] Reprocessing {request['domain']}: {status.replace('_', ' ').lower()}"
    return subject, body + f"<p>Run id: {escape(run_id)}</p>"
