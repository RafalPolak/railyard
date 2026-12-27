"""ry01 against the real FTP, SFTP, S3, Postgres, Kafka and HTTP services."""

from conftest import mails

DAG_ID = "ry01_signal_check"
READINGS = "SELECT system, status, detail FROM ops.health_check WHERE run_id = %s"


def test_no_dag_fails_to_import(airflow):
    assert airflow.call("GET", "importErrors")["import_errors"] == []


def test_every_signal_is_up(airflow, warehouse):
    run_id, state, tasks = airflow.run(DAG_ID)
    warehouse.execute(READINGS, (run_id,))
    readings = {system: (status, detail) for system, status, detail in warehouse.fetchall()}
    assert {s: r for s, r in readings.items() if r[0] != "UP"} == {}
    assert len(readings) == 8
    assert state == "success"
    assert tasks["send_alert"] == "skipped"


def test_an_outage_is_recorded_and_mailed_once(airflow, warehouse, broken_weather_api):
    subject = "1 of 8 signals DOWN: weather_api"
    before = len(mails(subject))
    run_id, state, tasks = airflow.run(DAG_ID)
    warehouse.execute(READINGS + " AND status = 'DOWN'", (run_id,))
    [(system, _, detail)] = warehouse.fetchall()
    assert (system, "503" in detail) == ("weather_api", True)
    assert (state, tasks["check_weather_api"], tasks["send_alert"]) == (
        "success",
        "failed",
        "success",
    )
    assert len(mails(subject)) == before + 1
