"""Logic of ``ry18_partner_outbound``: from our tables into a partner's mailbox, exactly once."""

from __future__ import annotations

import hashlib
import io
import json
import logging
import zipfile
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

import pendulum
from airflow.sdk import PokeReturnValue
from airflow.sdk.exceptions import AirflowSkipException

from railyard_airflow import mails
from railyard_airflow.hooks import remote, stores
from railyard_airflow.logic.partners import Partner
from railyard_airflow.timetables import FreightWorkingDayTimetable

log = logging.getLogger(__name__)

BUCKET = "railyard-outbound"
#: Zip files carry times. A fixed one keeps the same content the same bytes.
EPOCH = (1980, 1, 1, 0, 0, 0)

# A day counts if its figures are published. Dashboards and partners read the same ones.
PUBLISHED = "SELECT max(day) FROM mart.yard_dwell_daily WHERE day >= %s"

#: What a partner has got for one day, in this order
VERSIONS = """
    SELECT sha256 FROM ops.delivery_ledger
    WHERE partner = %s AND package = %s ORDER BY delivered_at
"""

DELIVERED = """
    INSERT INTO ops.delivery_ledger
        (partner, package, sha256, size_bytes, remote_path, delivered_at, run_id)
    VALUES (%s, %s, %s, %s, %s, now(), %s) ON CONFLICT DO NOTHING
"""


def period(timetable: FreightWorkingDayTimetable, day: str | None, dag_run: Any) -> dict[str, str]:
    """The time that a report covers, as ISO texts for XCom.

    :param day: a working day whose report somebody wants again, or None for that of this run
    """
    start, end = dag_run.data_interval_start, dag_run.data_interval_end
    if day:
        # At noon the reports of the day are due, wherever the clocks stand.
        noon = datetime.combine(date.fromisoformat(day), time(12))
        start, end = timetable.interval_until(pendulum.instance(noon, tz=timetable.timezone))
    log.info("the report covers %s to %s", start, end)
    return {"start": start.isoformat(), "end": end.isoformat()}


def completeness(until: datetime) -> PokeReturnValue:
    """Are the figures of the last day before ``until`` there?

    If there was nothing for a week either, no trains are running, and there is nothing to wait for.
    """
    last = until.date() - timedelta(days=1)
    (newest,) = stores.warehouse().get_first(PUBLISHED, (last - timedelta(days=7),))
    log.info("the newest figures are of %s, needed are those of %s", newest, last)
    if newest is None:
        raise AirflowSkipException(f"no figures at all for the week before {until:%Y-%m-%d}")
    return PokeReturnValue(is_done=newest >= last, xcom_value=newest.isoformat())


def orders(partners: Sequence[Partner], start: datetime, end: datetime) -> list[dict[str, str]]:
    """What the job has to extract, one order per partner."""
    return [
        {
            "partner": partner.company,
            "from": _utc(start),
            "to": _utc(end),
            "target": f"s3://{BUCKET}/{partner.name}/{end:%Y-%m-%d}",
        }
        for partner in partners
    ]


def _utc(moment: datetime) -> str:
    """A point in time as jobs expect it."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def package(partner: Partner, extract: Mapping[str, Any], day: date) -> dict[str, Any]:
    """One zip with a manifest, so that the partner can check what has arrived."""
    storage = stores.object_store()
    manifest: list[dict[str, Any]] = []
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for file in sorted(extract["files"], key=lambda file: str(file["name"])):
            content = storage.get_key(_key(file["uri"]), BUCKET).get()["Body"].read()
            sha256 = hashlib.sha256(content).hexdigest()
            manifest.append({"name": file["name"], "rows": file["rows"], "sha256": sha256})
            _add(archive, file["name"], content)
        about = {"partner": partner.company, "date": day.isoformat(), "files": manifest}
        _add(archive, "manifest.json", json.dumps(about, indent=2).encode())
    content = buffer.getvalue()
    name = f"railyard_{partner.company}_{day:%Y%m%d}"
    key = f"{partner.name}/{day}/{name}.zip"
    storage.load_bytes(content, key, BUCKET, replace=True)
    sha256 = hashlib.sha256(content).hexdigest()
    rows = sum(file["rows"] for file in manifest)
    log.info(
        "%s: %s files, %s rows, %s bytes, SHA-256 %s",
        name,
        len(manifest),
        rows,
        len(content),
        sha256,
    )
    return {"name": name, "key": key, "sha256": sha256, "size": len(content), "rows": rows}


def _key(uri: str) -> str:
    """The part of a URI that S3 calls the key."""
    return uri.removeprefix(f"s3://{BUCKET}/")


def _add(archive: zipfile.ZipFile, name: str, content: bytes) -> None:
    """One file, without anything in it that depends on when or where the package was made."""
    entry = zipfile.ZipInfo(name, EPOCH)
    entry.compress_type = zipfile.ZIP_DEFLATED
    archive.writestr(entry, content)


def deliver(partner: Partner, parcel: Mapping[str, Any], run_id: str) -> str:
    """Uploads a package unless it is the last one that the partner has got. Returns where it is.

    A package that has changed since, because late reports have come in, goes out as a new version.
    Only the last version counts: if a day is corrected and the correction is taken back, the
    partner has to get the first content again, or they would go on believing the one in between.
    """
    hook = stores.warehouse()
    versions = [sha256 for (sha256,) in hook.get_records(VERSIONS, (partner.name, parcel["name"]))]
    if versions and versions[-1] == parcel["sha256"]:
        raise AirflowSkipException(f"{partner.name} has had this since before: {parcel['name']}")
    suffix = f"_R{len(versions)}" if versions else ""
    path = f"{partner.remote_dir}/{parcel['name']}{suffix}.zip"
    content = stores.object_store().get_key(parcel["key"], BUCKET).get()["Body"].read()
    with remote.connect(partner) as server:
        server.write(path, io.BytesIO(content))
    # If this fails, the next attempt uploads the same bytes to the same name.
    entry = (partner.name, parcel["name"], parcel["sha256"], parcel["size"], path, run_id)
    hook.run(DELIVERED, parameters=entry)
    log.info("%s has got %s, version %s of this day", partner.name, path, len(versions) + 1)
    return path


def notify(partner: Partner, parcel: Mapping[str, Any], path: str) -> None:
    """Tells the partner where the report is, and how to check that it has arrived complete."""
    mails.send(
        f"[railyard] Your report {parcel['name']} is there",
        f"<p>{path}: {parcel['rows']} rows, {parcel['size']} bytes.</p>"
        f"<p>SHA-256: {parcel['sha256']}</p>",
        to=partner.contact,
    )
