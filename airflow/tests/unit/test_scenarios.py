from pathlib import Path
from types import SimpleNamespace

import jsonschema
import pytest
from airflow.sdk.exceptions import AirflowException, AirflowFailException

from railyard_airflow import scenarios

REPO = Path(__file__).parents[3]
FORM = {name: param.value for name, param in scenarios.params().items()}


def response(status_code=200, **body):
    return SimpleNamespace(status_code=status_code, json=lambda: body, text=str(body))


def test_the_form_offers_what_the_simulator_knows():
    files = {path.stem for path in (REPO / "sim/scenarios").glob("*.yaml")}
    assert set(scenarios.SCENARIOS) == files
    profiles = [
        line.split(":")[0]
        for line in (REPO / "sim/faults.yaml").read_text().splitlines()
        if line[:1].isalpha()
    ]
    assert profiles == scenarios.FAULT_PROFILES


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("scenario", "holiday"),
        ("days", 0),
        ("days", 15),
        ("seed", -1),
        ("volume", 21),
        ("targets", []),
        ("targets", ["moon"]),
        ("targets", ["sftp", "sftp"]),
        ("fault_profile", "chaos"),
    ],
)
def test_the_form_rejects(field, bad):
    param = scenarios.params()[field]
    jsonschema.validate(param.value, param.schema)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(bad, param.schema)


def test_the_order_repeats_the_form():
    assert scenarios.build_order(FORM, "manual__2026-12-24T10:00:00+00:00") == {
        "request_id": "manual__2026-12-24T10_00_00_00_00",
        "scenario": "dst_weekend",
        "start_date": "2026-03-27",
        "days": 3,
        "seed": 42,
        "targets": ["registry", "ftp_a", "ftp_b", "sftp", "kafka", "tms", "weather"],
        "volume": 1,
    }
    assert scenarios.build_order(FORM | {"fault_profile": "none"}, "r")["fault_profile"] == "none"


def test_an_impossible_date_is_not_retried():
    with pytest.raises(AirflowFailException, match="start_date"):
        scenarios.build_order(FORM | {"start_date": "2026-02-30"}, "r")


def test_accepted():
    assert scenarios.accepted(response(202))
    with pytest.raises(AirflowFailException, match="refused: days must be"):
        scenarios.accepted(response(400, error="days must be between 1 and 14"))
    with pytest.raises(AirflowException, match="HTTP 503") as error:
        scenarios.accepted(response(503))
    assert not isinstance(error.value, AirflowFailException)


def test_finished():
    assert not scenarios.finished(response(status="RUNNING"))
    done = scenarios.finished(response(status="SUCCEEDED", summary={"days": 3}))
    assert done
    assert done.xcom_value == {"days": 3}
    with pytest.raises(AirflowFailException, match="sftp is down"):
        scenarios.finished(response(status="FAILED", error="sftp is down"))


def test_report():
    line = scenarios.report(
        {
            "scenario": "storm",
            "start_date": "2026-03-27",
            "days": 3,
            "seed": 42,
            "published": {"ftp_a": 90, "kafka": 650},
            "truth": {"trains": 180, "wagon_events": 26396},
            "faults": {"LATE": 3, "DUPLICATE": 2},
        }
    )
    assert "90 to ftp_a, 650 to kafka" in line
    assert "5 injected faults" in line
