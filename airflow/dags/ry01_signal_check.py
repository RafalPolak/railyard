"""ry01: is every arrival track open? See docs/dags/ry01_signal_check.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.sdk import dag, task

from railyard_airflow import settings, signal_check


@dag(
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    default_args=settings.DEFAULT_ARGS | {"execution_timeout": timedelta(minutes=1)},
    tags=["tier:1", "domain:platform"],
    doc_md=settings.load_doc("ry01_signal_check"),
    # The run fails only if the signal box itself breaks. DOWN signals go through send_alert.
    on_failure_callback=SmtpNotifier(
        to=settings.alert_email(),
        subject="[railyard] {{ dag.dag_id }} failed",
        html_content="Run {{ run_id }} could not complete: the signal box itself is broken.",
    ),
)
def ry01_signal_check():
    @task
    def check(system: str, ti=None) -> None:
        health = signal_check.read_signal(system)
        # Pushed before the task fails or skips, so summarize still sees the reason.
        ti.xcom_push(key=signal_check.XCOM_KEY, value=health)
        signal_check.set_task_state(health)

    @task(trigger_rule="all_done")
    def summarize(ti=None) -> list[signal_check.Health]:
        return signal_check.summarize(
            {
                system: ti.xcom_pull(task_ids=f"check_{system}", key=signal_check.XCOM_KEY)
                for system in signal_check.SIGNALS
            }
        )

    @task
    def record_health(summary: list[signal_check.Health], run_id=None) -> None:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        PostgresHook(postgres_conn_id="warehouse").insert_rows(
            "ops.health_check",
            signal_check.rows(run_id, summary),
            target_fields=signal_check.COLUMNS,
            replace=True,
            replace_index=["run_id", "system"],
        )

    @task.short_circuit
    def alert_if_degraded(summary: list[signal_check.Health]) -> bool:
        return bool(signal_check.down(summary))

    @task
    def send_alert(summary: list[signal_check.Health]) -> None:
        from airflow.providers.smtp.hooks.smtp import SmtpHook

        subject, body = signal_check.alert(summary)
        with SmtpHook() as hook:
            hook.send_email_smtp(to=settings.alert_email(), subject=subject, html_content=body)

    checks = [check.override(task_id=f"check_{system}")(system) for system in signal_check.SIGNALS]
    summary = summarize()
    checks >> summary
    # Siblings, not a chain: a dead warehouse must not silence the alert about itself.
    record_health(summary)
    alert_if_degraded(summary) >> send_alert(summary)


ry01_signal_check()
