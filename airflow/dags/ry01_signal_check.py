"""ry01: is every arrival track open? See docs/dags/ry01_signal_check.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from railyard_airflow import mails, notifiers, settings, signal_check
from railyard_airflow.hooks import stores


@dag(
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    # One more try is enough: whoever asks how things are does not want to wait for better times.
    default_args=settings.DEFAULT_ARGS | {"retries": 1, "execution_timeout": timedelta(minutes=1)},
    tags=["tier:1", "domain:platform"],
    doc_md=settings.load_doc("ry01_signal_check"),
    # The run fails only if the signal box itself breaks. DOWN signals go through send_alert.
    on_failure_callback=notifiers.run_failed(
        "The signal box itself is broken, so nobody is watching."
    ),
)
def ry01_signal_check():
    """Eight probes side by side, then one summary, one record and perhaps one mail."""

    @task
    def check(system: str, ti=None) -> None:
        """Asks one system for a sign of life. Red = it does not answer."""
        health = signal_check.read_signal(system)
        # Pushed before the task fails or skips, so summarize still sees the reason.
        ti.xcom_push(key=signal_check.XCOM_KEY, value=health)
        signal_check.set_task_state(health)

    @task(trigger_rule="all_done")
    def summarize(ti=None) -> list[signal_check.Health]:
        """Collects all readings, also those of checks that have failed or crashed."""
        return signal_check.summarize(
            {
                system: ti.xcom_pull(task_ids=f"check_{system}", key=signal_check.XCOM_KEY)
                for system in signal_check.SIGNALS
            }
        )

    @task
    def record_health(summary: list[signal_check.Health], run_id=None) -> None:
        """Writes the readings to `ops.health_check`, for the dashboard."""
        stores.warehouse().insert_rows(
            "ops.health_check",
            signal_check.rows(run_id, summary),
            target_fields=signal_check.COLUMNS,
            replace=True,
            replace_index=["run_id", "system"],
        )

    @task.short_circuit
    def alert_if_degraded(summary: list[signal_check.Health]) -> bool:
        """Goes on only if something is down."""
        return bool(signal_check.down(summary))

    @task
    def send_alert(summary: list[signal_check.Health]) -> None:
        """One mail that names everything that is down."""
        mails.send(*signal_check.alert(summary))

    checks = [check.override(task_id=f"check_{system}")(system) for system in signal_check.SIGNALS]
    summary = summarize()
    checks >> summary
    # Siblings, not a chain: a dead warehouse must not silence the alert about itself.
    record_health(summary)
    alert_if_degraded(summary) >> send_alert(summary)


ry01_signal_check()
