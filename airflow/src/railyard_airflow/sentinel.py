"""Logic of ``ry15_dq_sentinel``: where the answers come from and where they go."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any

from railyard_airflow import mails
from railyard_airflow.hooks import stores
from railyard_airflow.logic import slo
from railyard_airflow.logic.slo import Finding, Slos

log = logging.getLogger(__name__)

#: A finding as it travels between tasks
Row = dict[str, str]

LAST_FILES = "SELECT source, max(received_at) FROM ops.file_receipt GROUP BY source"

FILES = """
    SELECT 'files from ' || source, count(*) FILTER (WHERE status = 'QUARANTINED'), count(*)
    FROM ops.file_registry WHERE received_at > now() - %s * interval '1 day' GROUP BY source
"""

# The first step of a job run id is its DAG
RECORDS = """
    SELECT 'records in ' || split_part(job_run_id, '/', 1), sum(rows_rejected), sum(rows_in)
    FROM ops.job_runs
    WHERE job IN ('bronze-load', 'train-running-stream') AND exit_code = 0
        AND finished_at > now() - %s * interval '1 day'
    GROUP BY 1
"""

#: The last verdict on every check. An old failure that has been repaired since is no news.
QUALITY = """
    SELECT dataset, check_name, severity, passed, observed, expected FROM (
        SELECT DISTINCT ON (dataset, check_name) * FROM ops.dq_results
        ORDER BY dataset, check_name, checked_at DESC
    ) latest ORDER BY dataset, check_name
"""

SCORE = """
    INSERT INTO mart.dq_scorecard (checked_at, kind, subject, status, observed, expected, run_id)
    VALUES (%(checked_at)s, %(kind)s, %(subject)s, %(status)s, %(observed)s, %(expected)s,
            %(run_id)s)
    ON CONFLICT (kind, subject, checked_at) DO UPDATE SET
        status = excluded.status, observed = excluded.observed, expected = excluded.expected
"""

TOLD = """
    INSERT INTO ops.alert_state (kind, subject, status, alerted_at, run_id)
    VALUES (%(kind)s, %(subject)s, %(status)s, %(at)s, %(run_id)s)
    ON CONFLICT (kind, subject) DO UPDATE SET
        status = excluded.status, alerted_at = excluded.alerted_at, run_id = excluded.run_id
"""


def _many(hook: Any, sql: str, rows: Sequence[Mapping[str, Any]]) -> None:
    """The same statement for many rows, in one transaction."""
    with hook.get_conn() as connection, connection.cursor() as cursor:
        cursor.executemany(sql, rows)


# --- Questions -------------------------------------------------------------------------------


def freshness(slos: Slos, events: Mapping[Any, Any], inlets: Mapping[str, Any]) -> list[Row]:
    """When did each asset change last, and when did we hear from each partner?

    Airflow knows about assets, because every change is an event. A table stays fresh as long as one
    of several partners reports, so partners have rules of their own.

    :param events: the ``inlet_events`` of the task
    :param inlets: asset name to asset
    """
    now, found = datetime.now(UTC), []
    heard: dict[str | None, datetime] = dict(stores.warehouse().get_records(LAST_FILES))
    for rule in slos.freshness:
        latest = heard.get(rule.source)
        if rule.asset:
            event = list(events[inlets[rule.asset]].ascending(False).limit(1))
            latest = event[0].timestamp if event else None
        found.append(slo.freshness(rule, latest, now))
    return _answers(found)


def volumes(slos: Slos) -> list[Row]:
    """Was yesterday like other days? Tables and columns come from ``slos.yaml``."""
    from psycopg import sql

    hook, today = stores.warehouse(), datetime.now(UTC).date()
    found = []
    for rule in slos.volumes:
        query = sql.SQL("SELECT {day}, sum({value}) FROM {table} GROUP BY 1").format(
            day=sql.Identifier(rule.date),
            value=sql.SQL(" + ").join(map(sql.Identifier, rule.columns)),
            table=sql.Identifier(*rule.table.split(".")),
        )
        with hook.get_conn() as connection:
            values: dict[date, float] = {
                day: float(value) for day, value in connection.execute(query).fetchall()
            }
        found.append(slo.volume(rule.subject, values, today))
    return _answers(found)


def quarantine(slos: Slos) -> list[Row]:
    """How much of what partners send is unusable? Whole files, and single records."""
    hook, rule = stores.warehouse(), slos.quarantine
    rows = [row for query in (FILES, RECORDS) for row in hook.get_records(query, (rule.days,))]
    found = [
        slo.share(rule, name, int(refused or 0), int(total or 0)) for name, refused, total in rows
    ]
    return _answers(finding for finding in found if finding)


def quality() -> list[Row]:
    """One finding per dataset: its worst check."""
    datasets: dict[str, list[tuple[Any, ...]]] = {}
    for dataset, *check in stores.warehouse().get_records(QUALITY):
        datasets.setdefault(dataset, []).append(tuple(check))
    found = []
    for dataset, checks in datasets.items():
        broken = [check for check in checks if not check[2]]
        blocking = [check for check in broken if check[1] == "BLOCKING"]
        status = slo.CRITICAL if blocking else slo.WARN if broken else slo.OK
        observed = "; ".join(f"{name}: {seen}" for name, _, _, seen, _ in broken)
        expected = "; ".join(f"{name}: {wanted}" for name, _, _, _, wanted in broken)
        good = f"all {len(checks)} checks passed"
        found.append(Finding("quality", dataset, status, observed or good, expected or good))
    return _answers(found)


def stuck_runs(slos: Slos) -> list[Row]:
    """Asks Airflow's own API, with an account that can only read."""
    import requests
    from airflow.sdk import BaseHook

    connection = BaseHook.get_connection("airflow_api")
    base = f"http://{connection.host}:{connection.port}"
    login = {"username": connection.login, "password": connection.password}
    token = requests.post(f"{base}/auth/token", json=login, timeout=10)
    token.raise_for_status()
    now = datetime.now(UTC)
    old: dict[str, Any] = {
        "state": ["running", "queued"],
        "run_after_lte": (now - slos.stuck_after).isoformat(),
        "limit": 100,
    }
    answer = requests.get(
        f"{base}/api/v2/dags/~/dagRuns",
        params=old,
        headers={"Authorization": f"Bearer {token.json()['access_token']}"},
        timeout=30,
    )
    answer.raise_for_status()
    return _answers(judge_runs(answer.json()["dag_runs"], slos, now))


def judge_runs(runs: Iterable[Mapping[str, Any]], slos: Slos, now: datetime) -> list[Finding]:
    """One finding per DAG with stuck runs, or a single good one."""
    hours = f"{slos.stuck_after / timedelta(hours=1):g} h"
    expected = f"over within {hours}"
    by_dag: dict[str, list[Mapping[str, Any]]] = {}
    for run in runs:
        # A run that waited long but has only just begun is not stuck.
        began = run["start_date"] or run["run_after"]
        if now - datetime.fromisoformat(began) > slos.stuck_after:
            by_dag.setdefault(run["dag_id"], []).append(run)
    if not by_dag:
        return [Finding("runs", "all runs", slo.OK, "nothing is stuck", expected)]
    return [
        Finding(
            "runs", dag_id, slo.WARN, f"{len(stuck)} open, e.g. {stuck[0]['dag_run_id']}", expected
        )
        for dag_id, stuck in sorted(by_dag.items())
    ]


def _answers(findings: Iterable[Finding]) -> list[Row]:
    """As plain data for the next task. The log of a check shows what it has seen."""
    rows = [finding.as_dict() for finding in findings]
    for row in rows:
        level = logging.INFO if row["status"] in (slo.OK, slo.UNKNOWN) else logging.WARNING
        log.log(level, "%(status)s: %(subject)s is %(observed)s, expected %(expected)s", row)
    return rows


# --- Answers ---------------------------------------------------------------------------------


def score(results: Mapping[str, Sequence[Row] | None], dag_run: Any) -> list[Row]:
    """Writes the scorecard, and forgets alarms whose reason is gone."""
    findings = slo.unanswered(results)
    hook = stores.warehouse()
    stamp = {"checked_at": dag_run.run_after, "run_id": dag_run.run_id}
    _many(hook, SCORE, [{**finding, **stamp} for finding in findings])
    # A check that could not be done says nothing about its old alarms.
    blind = [kind for kind, found in results.items() if found is None]
    trouble = [f"{f['kind']}/{f['subject']}" for f in findings if f["status"] != slo.OK]
    hook.run(
        "DELETE FROM ops.alert_state "
        "WHERE NOT kind = ANY(%s) AND NOT kind || '/' || subject = ANY(%s)",
        parameters=(blind, trouble),
    )
    return findings


def route(findings: Sequence[Row], slos: Slos) -> dict[str, list[Row]]:
    """What somebody has to hear about: at once (``page``) or when there is time (``digest``)."""
    known = "SELECT kind, subject, status, alerted_at FROM ops.alert_state"
    rows = stores.warehouse().get_records(known)
    told = {(kind, subject): (status, at) for kind, subject, status, at in rows}
    alerts = slo.alerts(findings, told, slos, datetime.now(UTC))
    log.info(
        "%s findings, %s reported before. To be told now: %s at once, %s in the digest",
        len(findings),
        len(told),
        len(alerts.page),
        len(alerts.digest),
    )
    return {"page": alerts.page, "digest": alerts.digest}


def tell(subject: str, findings: Sequence[Row], run_id: str) -> None:
    """Sends the mail first. If booking it fails, somebody hears it twice: better than never."""
    mails.send(f"[railyard] {subject}: {summary(findings)}", table(findings))
    now = datetime.now(UTC)
    _many(stores.warehouse(), TOLD, [{**f, "at": now, "run_id": run_id} for f in findings])


def summary(findings: Sequence[Row]) -> str:
    """For the subject of the mail, which is all that people see on their phone."""
    first = findings[0]["subject"]
    return first if len(findings) == 1 else f"{first} and {len(findings) - 1} more"


def table(findings: Sequence[Row]) -> str:
    """All findings, one per line."""
    columns = ("status", "kind", "subject", "observed", "expected")
    titles = [column.capitalize() for column in columns]
    return mails.table(titles, [[finding[column] for column in columns] for finding in findings])
