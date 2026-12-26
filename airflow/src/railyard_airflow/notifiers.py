"""Mails about runs that failed."""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.sdk import AsyncCallback, DeadlineAlert, DeadlineReference

from railyard_airflow import settings


def run_failed(meaning: str) -> SmtpNotifier:
    """For a DAG's ``on_failure_callback``: a mail that says what the failure means."""
    return SmtpNotifier(
        to=settings.alert_email(),
        subject="[railyard] {{ dag.dag_id }} failed",
        html_content=f"Run {{{{ run_id }}}} failed. {meaning}",
    )


def deadline(limit: timedelta, meaning: str) -> DeadlineAlert:
    """For a DAG's ``deadline``: a mail if a run is not over in time. The run goes on.

    A failure is reported by ``run_failed``. This is for runs that wait, or crawl.
    """
    minutes = int(limit.total_seconds() // 60)
    return DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=limit,
        callback=AsyncCallback(
            SmtpNotifier,
            kwargs={
                "to": settings.alert_email(),
                "subject": "[railyard] {{ dag_run.dag_id }} is late",
                "html_content": (
                    f"Run {{{{ dag_run.run_id }}}} is not over after {minutes} minutes. {meaning}"
                ),
            },
        ),
    )
