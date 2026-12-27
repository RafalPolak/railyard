"""Mails to people: one way to write them, and one way to send them."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from html import escape
from typing import Any

from railyard_airflow import settings

log = logging.getLogger(__name__)


def table(columns: Sequence[str], rows: Iterable[Sequence[Any]]) -> str:
    """An HTML table. Every cell is escaped, because some of them say what a partner has written."""

    def line(tag: str, cells: Iterable[Any]) -> str:
        return "<tr>" + "".join(f"<{tag}>{escape(str(cell))}</{tag}>" for cell in cells) + "</tr>"

    return f"<table>{line('th', columns)}{''.join(line('td', row) for row in rows)}</table>"


def send(subject: str, html: str, to: str | None = None) -> None:
    """Sends a mail, to ``ALERT_EMAIL`` if nobody else is named."""
    from airflow.providers.smtp.hooks.smtp import SmtpHook

    receiver = to or settings.alert_email()
    with SmtpHook() as hook:
        hook.send_email_smtp(to=receiver, subject=subject, html_content=html)
    log.info("mail sent to %s: %s", receiver, subject)
