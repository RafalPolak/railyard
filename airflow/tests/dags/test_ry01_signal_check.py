"""Run the whole DAG in process, with fake signals, database and mail server."""

from unittest import mock

import pytest

from railyard_airflow import signal_check

DAG_ID = "ry01_signal_check"


@pytest.fixture(scope="module")
def metadata_db():
    from airflow.utils.db import initdb

    initdb()


@pytest.fixture
def run_dag(metadata_db, dagbag, monkeypatch):
    def run(**overrides):
        for system in signal_check.SIGNALS:
            probe = overrides.get(system, lambda: (True, "ok"))
            monkeypatch.setitem(signal_check.SIGNALS, system, probe)
        with (
            mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook") as warehouse,
            mock.patch("airflow.providers.smtp.hooks.smtp.SmtpHook") as smtp,
        ):
            dag_run = dagbag.dags[DAG_ID].test()
        states = {ti.task_id: str(ti.state) for ti in dag_run.get_task_instances()}
        mail = smtp.return_value.__enter__.return_value.send_email_smtp
        return str(dag_run.state), states, warehouse.return_value.insert_rows, mail

    return run


def test_shape(dagbag):
    dag = dagbag.dags[DAG_ID]
    checks = {f"check_{system}" for system in signal_check.SIGNALS}
    edges = {task.task_id: task.downstream_task_ids for task in dag.tasks}
    assert edges == {check: {"summarize"} for check in checks} | {
        "summarize": {"record_health", "alert_if_degraded", "send_alert"},
        "alert_if_degraded": {"send_alert"},
        "record_health": set(),
        "send_alert": set(),
    }


def test_all_up_sends_no_mail(run_dag):
    state, tasks, insert_rows, mail = run_dag()
    assert state == "success"
    assert tasks["send_alert"] == "skipped"
    rows = insert_rows.call_args.args[1]
    assert [row[1] for row in rows] == list(signal_check.SIGNALS)
    assert insert_rows.call_args.kwargs["replace_index"] == ["run_id", "system"]
    mail.assert_not_called()


def test_one_down_and_one_skipped(run_dag, monkeypatch):
    monkeypatch.setenv("RAILYARD_STREAMING_ENABLED", "false")
    state, tasks, insert_rows, mail = run_dag(warehouse=lambda: (False, "refused"))
    assert state == "success"
    assert tasks["check_warehouse"] == "failed"
    assert tasks["check_kafka"] == "skipped"
    assert tasks["send_alert"] == "success"
    status = {row[1]: row[2] for row in insert_rows.call_args.args[1]}
    assert (status["warehouse"], status["kafka"], status["legacy_tms"]) == ("DOWN", "SKIPPED", "UP")
    assert mail.call_args.kwargs["subject"] == "[railyard] 1 of 8 signals DOWN: warehouse"
