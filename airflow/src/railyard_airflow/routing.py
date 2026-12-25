"""Logic of ``ry05_hump_router`` and of the file handling in ry06 to ry08."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from html import escape
from typing import Any

from railyard_airflow import assets, settings
from railyard_airflow.hooks.landing import Landing, name_of, work_key
from railyard_airflow.hooks.registry import WORK_COLUMNS, Registry

COPIES_AT_ONCE = 8
RIP_TRACK = "rip_track"


def collect(status: str, domain: str | None, dag_run: Any) -> dict[str, Any] | None:
    """Writes a work list of all files that wait for this step. None if there are none.

    An asset event only says that it is worth looking. Several events can end in one run, and one
    can be missed, so the registry decides what there is to do.
    """
    files = Registry().pending(status, domain)
    if not files:
        return None

    def key(name: str) -> str:
        return work_key(dag_run.dag_id, dag_run.run_id, name)

    landing = Landing()
    work = landing.write_json({"files": files}, key("pending"))
    out = work.replace("/pending.json", "/checked.json")
    return {"work": work, "out": out, "count": len(files)}


def tracks(counts: Mapping[str, int]) -> list[str]:
    """The tasks that have something to do after classification."""
    known = [f"promote_{domain}" for domain in assets.LANDING if counts.get(domain)]
    return known + ([RIP_TRACK] if counts.get("rejected") else [])


def promote(domain: str, checked: str, dag_run: Any) -> int:
    """Copies files to the track of their domain. The inbox itself never changes."""
    landing = Landing()
    files = [file for file in _files(landing, checked) if file.get("domain") == domain]
    folder = f"{domain}/dt={dag_run.run_after.date()}"
    uris = _copy(landing, files, lambda _: folder)
    columns = [name for name in WORK_COLUMNS if name != "uri"]
    Registry().classified(
        [{name: f[name] for name in columns} | {"uri": u} for f, u in zip(files, uris, strict=True)]
    )
    return len(files)


def quarantine(checked: str, dag_run: Any) -> tuple[int, int]:
    """Sets broken files aside and tells the partner. Returns the number of broken and good."""
    landing = Landing()
    files = _files(landing, checked)
    broken = [file for file in files if "reason" in file]
    if broken:
        day = dag_run.run_after.date()
        uris = _copy(landing, broken, lambda file: f"quarantine/reason={file['reason']}/dt={day}")
        rows = [
            {name: f[name] for name in ("sha256", "reason", "detail")} | {"uri": u}
            for f, u in zip(broken, uris, strict=True)
        ]
        Registry().quarantine(rows, dag_run.dag_id, dag_run.run_id)
        _send_mail(broken)
    return len(broken), len(files) - len(broken)


def mark_parsed(checked: str) -> int:
    """The last step of an ingestion. Until here, the next run would take the same files again."""
    hashes = [file["sha256"] for file in _files(Landing(), checked) if "reason" not in file]
    Registry().parsed(hashes)
    return len(hashes)


def complaint(broken: Iterable[Mapping[str, Any]]) -> tuple[str, str]:
    """Subject and body of the mail about broken files."""
    files = list(broken)
    sources = ", ".join(sorted({file["source"] for file in files}))
    rows = "".join(
        f"<tr><td>{escape(file['source'])}</td><td>{escape(name_of(file['uri']).split('__')[1])}</td>"
        f"<td>{escape(file['reason'])}</td><td>{escape(file['detail'])}</td></tr>"
        for file in files
    )
    header = "<tr><th>From</th><th>File</th><th>Problem</th><th>Detail</th></tr>"
    return (
        f"[railyard] {len(files)} files refused: {sources}",
        f"<p>Please send these files again.</p><table>{header}{rows}</table>",
    )


def _files(landing: Landing, checked: str) -> list[dict[str, Any]]:
    return list(landing.read_json(checked)["files"])


def _copy(landing: Landing, files: list[dict[str, Any]], folder: Any) -> list[str]:
    with ThreadPoolExecutor(COPIES_AT_ONCE) as threads:
        return list(threads.map(lambda file: landing.copy(file["uri"], folder(file)), files))


def _send_mail(broken: list[dict[str, Any]]) -> None:
    from airflow.providers.smtp.hooks.smtp import SmtpHook

    subject, body = complaint(broken)
    with SmtpHook() as hook:
        hook.send_email_smtp(to=settings.alert_email(), subject=subject, html_content=body)
