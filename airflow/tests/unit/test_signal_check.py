import pytest
from airflow.sdk.exceptions import AirflowException, AirflowSkipException

from railyard_airflow import signal_check
from railyard_airflow.signal_check import Status, read_signal


@pytest.fixture
def signal(monkeypatch):
    """Replace all signals with one, called `s`."""

    def install(probe, system="s"):
        monkeypatch.setattr(signal_check, "SIGNALS", {system: probe})

    return install


def reading(system="s", status=Status.UP, detail="ok"):
    return signal_check._health(system, status, detail, 5)


def test_up(signal):
    signal(lambda: (True, "fine"))
    health = read_signal("s")
    assert (health["system"], health["status"], health["detail"]) == ("s", "UP", "fine")
    assert health["latency_ms"] >= 0
    assert health["checked_at"].endswith("+00:00")


def test_down_when_the_probe_says_so(signal):
    signal(lambda: (False, "530 Login incorrect"))
    assert read_signal("s")["status"] == "DOWN"


def test_down_when_the_probe_raises(signal):
    def boom():
        raise ConnectionRefusedError("no route")

    signal(boom)
    assert read_signal("s")["detail"] == "ConnectionRefusedError: no route"
    assert read_signal("s")["status"] == "DOWN"


def test_kafka_is_skipped_without_the_streaming_profile(signal, monkeypatch):
    signal(lambda: (True, "fine"), system="kafka")
    monkeypatch.setenv("RAILYARD_STREAMING_ENABLED", "false")
    assert read_signal("kafka")["status"] == "SKIPPED"
    monkeypatch.setenv("RAILYARD_STREAMING_ENABLED", "true")
    assert read_signal("kafka")["status"] == "UP"


def test_task_state():
    signal_check.set_task_state(reading())
    with pytest.raises(AirflowSkipException, match="not running"):
        signal_check.set_task_state(reading(status=Status.SKIPPED, detail="not running"))
    with pytest.raises(AirflowException, match="s is DOWN: gone"):
        signal_check.set_task_state(reading(status=Status.DOWN, detail="gone"))


def test_silence_counts_as_down():
    summary = signal_check.summarize({"a": reading("a"), "b": None})
    assert [h["status"] for h in summary] == ["UP", "DOWN"]
    assert "timed out" in summary[1]["detail"]
    assert signal_check.down(summary) == [summary[1]]


def test_alert_names_what_is_down_and_escapes_details():
    subject, body = signal_check.alert(
        [reading("a"), reading("b", Status.DOWN, "<b>x</b>"), reading("c", Status.SKIPPED)]
    )
    assert subject == "[railyard] 1 of 3 signals DOWN: b"
    assert "&lt;b&gt;x&lt;/b&gt;" in body
    assert "<td>a</td>" not in body
