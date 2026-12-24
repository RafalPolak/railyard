from railyard_airflow import notifiers


def test_the_mail_says_what_the_failure_means(monkeypatch):
    monkeypatch.setenv("RAILYARD_ALERT_EMAIL", "me@railyard.test")
    mail = notifiers.run_failed("Nobody is watching.")
    assert mail.to == "me@railyard.test"
    assert mail.html_content == "Run {{ run_id }} failed. Nobody is watching."
