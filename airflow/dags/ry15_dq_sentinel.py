"""ry15: watches the data, not the pipelines. See docs/dags/ry15_dq_sentinel.md."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

from railyard_airflow import assets, notifiers, sentinel, settings
from railyard_airflow.logic import slo

SLOS = slo.load(Path(__file__).parent / "config" / "slos.yaml")
WATCHED = {rule.asset: assets.ALL[rule.asset] for rule in SLOS.freshness if rule.asset}


@dag(
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    default_args=settings.DEFAULT_ARGS,
    tags=["tier:4", "domain:quality"],
    doc_md=settings.load_doc("ry15_dq_sentinel"),
    on_failure_callback=notifiers.run_failed("Nobody is watching the data at the moment."),
)
def ry15_dq_sentinel():
    """Five questions side by side, one scorecard, and a mail only if there is news."""

    @task(inlets=list(WATCHED.values()))
    def check_freshness(inlet_events=None) -> list[dict]:
        """Is there new data, in every table and from every partner?"""
        return sentinel.freshness(SLOS, inlet_events, WATCHED)

    @task
    def check_volumes() -> list[dict]:
        """Were there about as many wagons and trains as on this weekday before?"""
        return sentinel.volumes(SLOS)

    @task
    def check_quarantine() -> list[dict]:
        """How much of what partners send cannot be used?"""
        return sentinel.quarantine(SLOS)

    @task
    def check_quality() -> list[dict]:
        """Has any data quality check failed, and has nobody repaired it since?"""
        return sentinel.quality()

    @task
    def check_runs() -> list[dict]:
        """Is a run stuck? Asks Airflow's API, with an account that can only read."""
        return sentinel.stuck_runs(SLOS)

    # Whatever happened before: one blind eye must not close the others.
    @task(trigger_rule="all_done")
    def scorecard(freshness, volume, quarantine, quality, runs, dag_run=None) -> list[dict]:
        """Writes all answers to `mart.dq_scorecard`. No answer is an alarm too."""
        results = {
            "freshness": freshness,
            "volume": volume,
            "quarantine": quarantine,
            "quality": quality,
            "runs": runs,
        }
        return sentinel.score(results, dag_run)

    @task
    def select_news(findings: list[dict]) -> dict:
        """Leaves out what somebody has heard about already."""
        return sentinel.route(findings, SLOS)

    @task.branch
    def route_alerts(news: dict) -> list[str]:
        """An alarm, a digest, or silence."""
        return ["page"] if news["page"] else ["digest"] if news["digest"] else []

    @task
    def page(news: dict, run_id=None) -> None:
        """The mail that somebody has to read now."""
        # Whoever is disturbed anyway can hear the small things too.
        sentinel.tell("ALARM", news["page"] + news["digest"], run_id)

    @task
    def digest(news: dict, run_id=None) -> None:
        """The mail that can wait."""
        sentinel.tell("Data quality", news["digest"], run_id)

    findings = scorecard(
        check_freshness(), check_volumes(), check_quarantine(), check_quality(), check_runs()
    )
    news = select_news(findings)
    route_alerts(news) >> [page(news), digest(news)]


ry15_dq_sentinel()
