"""Mails about runs that failed."""

from __future__ import annotations

from airflow.providers.smtp.notifications.smtp import SmtpNotifier

from railyard_airflow import settings


def run_failed(meaning: str) -> SmtpNotifier:
    """For a DAG's ``on_failure_callback``: a mail that says what the failure means."""
    return SmtpNotifier(
        to=settings.alert_email(),
        subject="[railyard] {{ dag.dag_id }} failed",
        html_content=f"Run {{{{ run_id }}}} failed. {meaning}",
    )
