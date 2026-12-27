from unittest import mock

from railyard_airflow import mails
from railyard_airflow.hooks import landing


def test_a_table_shows_what_partners_have_written_but_does_not_run_it():
    html = mails.table(("File", "Rows"), [("<script>alert(1)</script>", 3)])
    assert html == (
        "<table><tr><th>File</th><th>Rows</th></tr>"
        "<tr><td>&lt;script&gt;alert(1)&lt;/script&gt;</td><td>3</td></tr></table>"
    )


def test_a_mail_goes_to_us_unless_somebody_else_is_meant(monkeypatch):
    monkeypatch.setenv("RAILYARD_ALERT_EMAIL", "me@railyard.test")
    with mock.patch("airflow.providers.smtp.hooks.smtp.SmtpHook") as hook:
        mails.send("subject", "body")
        mails.send("subject", "body", to="partner@railyard.test")
    send = hook.return_value.__enter__.return_value.send_email_smtp
    assert [call.kwargs["to"] for call in send.call_args_list] == [
        "me@railyard.test",
        "partner@railyard.test",
    ]


def test_the_partners_name_of_a_file_is_complete():
    uri = "s3://railyard-landing/inbox/source=a/dt=2026-03-27/0123__wagons__final.xml"
    assert landing.original_name(uri) == "wagons__final.xml"
