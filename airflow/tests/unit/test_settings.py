import pytest

from railyard_airflow import settings


@pytest.mark.parametrize(
    ("value", "expected"), [("true", True), (" TRUE ", True), ("false", False), ("", False)]
)
def test_streaming_switch(monkeypatch, value, expected):
    monkeypatch.setenv("RAILYARD_STREAMING_ENABLED", value)
    assert settings.streaming_enabled() is expected


def test_defaults(monkeypatch):
    monkeypatch.delenv("RAILYARD_STREAMING_ENABLED", raising=False)
    monkeypatch.delenv("RAILYARD_ALERT_EMAIL", raising=False)
    assert settings.streaming_enabled() is True
    assert settings.alert_email().endswith("@railyard.test")


def test_load_doc(monkeypatch, tmp_path):
    monkeypatch.setenv("RAILYARD_DOCS_DIR", str(tmp_path))
    (tmp_path / "ry99_x.md").write_text("### Überholgleis", encoding="utf-8")
    assert settings.load_doc("ry99_x") == "### Überholgleis"
    with pytest.raises(FileNotFoundError):
        settings.load_doc("ry98_undocumented")


def test_a_job_never_runs_without_a_log(monkeypatch):
    monkeypatch.setenv("RAILYARD_LOG_FORMAT", "xml")
    with pytest.raises(ValueError, match="text or json, not 'xml'"):
        settings.log_format()
