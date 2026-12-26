"""Logic of ``ry18_partner_outbound``: from our tables into a partner's mailbox, exactly once."""

from __future__ import annotations

import hashlib
import io
import json
import zipfile
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta
from typing import Any

from airflow.sdk import PokeReturnValue
from airflow.sdk.exceptions import AirflowSkipException

from railyard_airflow.hooks import remote
from railyard_airflow.logic.partners import Partner

BUCKET = "railyard-outbound"
#: Zip files carry times. A fixed one keeps the same content the same bytes.
EPOCH = (1980, 1, 1, 0, 0, 0)

# A day counts if its figures are published. Dashboards and partners read the same ones.
PUBLISHED = "SELECT max(day) FROM mart.yard_dwell_daily WHERE day >= %s"

VERSIONS = """
    SELECT sha256, remote_path FROM ops.delivery_ledger
    WHERE partner = %s AND package = %s ORDER BY delivered_at
"""

DELIVERED = """
    INSERT INTO ops.delivery_ledger
        (partner, package, sha256, size_bytes, remote_path, delivered_at, run_id)
    VALUES (%s, %s, %s, %s, %s, now(), %s) ON CONFLICT DO NOTHING
"""


def _warehouse() -> Any:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="warehouse")


def _storage() -> Any:
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id="object_store")


def completeness(until: datetime) -> PokeReturnValue:
    """Are the figures of the last day before ``until`` there?

    If there was nothing for a week either, no trains are running, and there is nothing to wait for.
    """
    last = until.date() - timedelta(days=1)
    (newest,) = _warehouse().get_first(PUBLISHED, (last - timedelta(days=7),))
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
    from datetime import UTC

    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def package(partner: Partner, extract: Mapping[str, Any], day: date) -> dict[str, Any]:
    """One zip with a manifest, so that the partner can check what has arrived."""
    storage = _storage()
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
    return {"name": name, "key": key, "sha256": sha256, "size": len(content), "rows": rows}


def _key(uri: str) -> str:
    return uri.removeprefix(f"s3://{BUCKET}/")


def _add(archive: zipfile.ZipFile, name: str, content: bytes) -> None:
    entry = zipfile.ZipInfo(name, EPOCH)
    entry.compress_type = zipfile.ZIP_DEFLATED
    archive.writestr(entry, content)


def deliver(partner: Partner, parcel: Mapping[str, Any], run_id: str) -> str:
    """Uploads a package unless the partner has it. Returns where it is.

    A package that has changed since, because late reports have come in, is sent as a new version.
    """
    hook = _warehouse()
    versions = dict(hook.get_records(VERSIONS, (partner.name, parcel["name"])))
    if parcel["sha256"] in versions:
        raise AirflowSkipException(f"{partner.name} has had this since before: {parcel['name']}")
    suffix = f"_R{len(versions)}" if versions else ""
    path = f"{partner.remote_dir}/{parcel['name']}{suffix}.zip"
    content = _storage().get_key(parcel["key"], BUCKET).get()["Body"].read()
    with remote.connect(partner) as server:
        server.write(path, io.BytesIO(content))
    # If this fails, the next attempt uploads the same bytes to the same name.
    entry = (partner.name, parcel["name"], parcel["sha256"], parcel["size"], path, run_id)
    hook.run(DELIVERED, parameters=entry)
    return path


def notify(partner: Partner, parcel: Mapping[str, Any], path: str) -> None:
    from airflow.providers.smtp.hooks.smtp import SmtpHook

    with SmtpHook() as hook:
        hook.send_email_smtp(
            to=partner.contact,
            subject=f"[railyard] Your report {parcel['name']} is there",
            html_content=(
                f"<p>{path}: {parcel['rows']} rows, {parcel['size']} bytes.</p>"
                f"<p>SHA-256: {parcel['sha256']}</p>"
            ),
        )
