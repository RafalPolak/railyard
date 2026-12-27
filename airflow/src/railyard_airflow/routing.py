"""Logic of ``ry05_hump_router`` and of the file handling in ry06 to ry08."""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from railyard_airflow import assets, mails
from railyard_airflow.hooks.landing import Landing, original_name, work_key
from railyard_airflow.hooks.registry import WORK_COLUMNS, Registry

log = logging.getLogger(__name__)

#: S3 copies on its side, so this costs us nothing but waiting.
COPIES_AT_ONCE = 8
#: The task for files that nobody can use. In a yard, broken wagons stand on this track.
RIP_TRACK = "rip_track"


def collect(status: str, domain: str | None, dag_run: Any) -> dict[str, Any] | None:
    """Writes a work list of all files that wait for this step. None if there are none.

    An asset event only says that it is worth looking. Several events can end in one run, and one
    can be missed, so the registry decides what there is to do.
    """
    files = Registry().pending(status, domain)
    log.info("%s files are waiting as %s, domain %s", len(files), status, domain or "unknown")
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
    log.info("%s files are on the track %s", len(files), folder)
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
        reasons = Counter(file["reason"] for file in broken)
        log.warning("%s of %s files are set aside: %s", len(broken), len(files), dict(reasons))
        mails.send(*complaint(broken))
    return len(broken), len(files) - len(broken)


def mark_parsed(checked: str) -> int:
    """The last step of an ingestion. Until here, the next run would take the same files again."""
    hashes = [file["sha256"] for file in _files(Landing(), checked) if "reason" not in file]
    Registry().parsed(hashes)
    log.info("%s files are in silver", len(hashes))
    return len(hashes)


def complaint(broken: Iterable[Mapping[str, Any]]) -> tuple[str, str]:
    """Subject and body of the mail about broken files."""
    files = list(broken)
    sources = ", ".join(sorted({file["source"] for file in files}))
    rows = [(f["source"], original_name(f["uri"]), f["reason"], f["detail"]) for f in files]
    table = mails.table(("From", "File", "Problem", "Detail"), rows)
    subject = f"[railyard] {len(files)} files refused: {sources}"
    return subject, f"<p>Please send these files again.</p>{table}"


def _files(landing: Landing, checked: str) -> list[dict[str, Any]]:
    """The work list, with what the job has found out. Broken files have a ``reason``."""
    return list(landing.read_json(checked)["files"])


def _copy(
    landing: Landing, files: list[dict[str, Any]], folder: Callable[[dict[str, Any]], str]
) -> list[str]:
    """Copies files side by side. Returns their new URIs, in the same order."""
    with ThreadPoolExecutor(COPIES_AT_ONCE) as threads:
        return list(threads.map(lambda file: landing.copy(file["uri"], folder(file)), files))
