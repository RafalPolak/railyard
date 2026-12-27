"""Logic of ``ry02_reference_data``: from the registry's FTP server into schema ``ref``.

Reference data is all or nothing per file. One wrong location would silently spoil everything that
refers to it, so a bad row rejects its file, unlike the feeds where only the bad record goes.
"""

from __future__ import annotations

import csv
import hashlib
import io
import logging
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from ftplib import error_perm
from typing import Annotated, Any, Literal
from zoneinfo import available_timezones

from airflow.sdk.exceptions import (
    AirflowException,
    AirflowFailException,
    AirflowSkipException,
)
from psycopg import sql
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, ValidationError

from railyard_airflow.hooks import stores
from railyard_airflow.hooks.landing import Landing

log = logging.getLogger(__name__)

SOURCE = "ftp_registry"
MAX_REPORTED_ERRORS = 10


# --- The contract, as in contracts/csv/ref-*.schema.json ---------------------------------------


def _known_timezone(name: str) -> str:
    """A wrong time zone would shift every local time of a place, and nobody would notice."""
    if name not in available_timezones():
        raise ValueError("not an IANA time zone")
    return name


Text = Annotated[str, Field(min_length=1)]
Country = Annotated[str, Field(pattern="^[A-Z]{2}$")]
Positive = Annotated[float, Field(gt=0)]


class Row(BaseModel):
    """A row of any reference file. A column that nobody knows is a mistake."""

    model_config = ConfigDict(extra="forbid")


class Location(Row):
    """A place on the network, with our own number for it."""

    location_id: Annotated[int, Field(gt=0)]
    name: Text
    country: Country
    kind: Literal["YARD", "TERMINAL", "BORDER", "JUNCTION"]
    timezone: Annotated[str, AfterValidator(_known_timezone)]
    latitude: Annotated[float, Field(ge=-90, le=90)]
    longitude: Annotated[float, Field(ge=-180, le=180)]
    classification_tracks: Annotated[int, Field(gt=0)] | None


class LocationXref(Row):
    """What others call a place. Every code system has a name of its own for it."""

    code_system: Literal["TAF", "TIPLOC", "PARTNER_B"]
    code: Text
    location_id: Annotated[int, Field(gt=0)]


class WagonType(Row):
    """A kind of wagon: how heavy and how long it is, and what it can carry."""

    type_code: Text
    description: Text
    tare_t: Positive
    payload_t: Positive
    length_m: Positive


class RailwayUndertaking(Row):
    """A company that runs trains or keeps wagons."""

    ru_code: Annotated[str, Field(pattern="^[A-Z]{2}$")]
    name: Text
    country: Country


class DelayCode(Row):
    """A cause of delay, and who has to answer for it."""

    cause_code: Annotated[str, Field(pattern="^[1235689][0-9]$")]
    cause_group: Literal["OPERATIONS", "INFRASTRUCTURE", "ROLLING_STOCK", "EXTERNAL", "SECONDARY"]
    description: Text
    responsible_party: Literal["IM", "RU", "EXTERNAL"]


@dataclass(frozen=True)
class Table:
    """A table in schema ``ref``, and what a row of its file has to look like."""

    name: str
    model: type[Row]
    key: tuple[str, ...]

    @property
    def columns(self) -> list[str]:
        """In the order of the file, which is also that of the table."""
        return list(self.model.model_fields)


#: One load task each. The names are also the names in the manifest and of the Assets.
TABLES: dict[str, Table] = {
    table.name: table
    for table in (
        Table("locations", Location, ("location_id",)),
        Table("location_xref", LocationXref, ("code_system", "code")),
        Table("wagon_types", WagonType, ("type_code",)),
        Table("railway_undertakings", RailwayUndertaking, ("ru_code",)),
        Table("delay_codes", DelayCode, ("cause_code",)),
    )
}


class RefFile(BaseModel):
    """What the manifest says about one file."""

    table: str
    path: Annotated[str, Field(pattern=r"^[a-z_]+\.csv$")]
    sha256: Annotated[str, Field(pattern="^[0-9a-f]{64}$")]
    bytes: int
    rows: Annotated[int, Field(gt=0)]


class Manifest(BaseModel):
    """The list of files. The registry writes it last, so what it names is there."""

    schema_version: Literal[1]
    files: list[RefFile]


# --- Pure functions ----------------------------------------------------------------------------


def parse_manifest(content: bytes) -> list[RefFile]:
    """The files in the manifest. Each table has to be there once."""
    try:
        files = Manifest.model_validate_json(content).files
    except ValidationError as error:
        raise AirflowFailException(f"manifest.json breaks its contract: {error}") from None
    listed = sorted(file.table for file in files)
    if listed != sorted(TABLES):
        raise AirflowFailException(f"expected each of {sorted(TABLES)} once, got {listed}")
    return files


def changed_files(files: Iterable[RefFile], loaded: Mapping[str, str]) -> dict[str, dict[str, Any]]:
    """The files whose content differs from what is loaded, by table, as plain data for XCom."""
    return {file.table: file.model_dump() for file in files if loaded.get(file.path) != file.sha256}


def parse_rows(table: Table, file: RefFile, content: bytes) -> list[Row]:
    """The validated rows of one file."""
    if hashlib.sha256(content).hexdigest() != file.sha256:
        # The registry is probably replacing its files right now, so this is worth a retry.
        raise AirflowException(f"{file.path} is not the file the manifest announces")
    reader = csv.DictReader(io.StringIO(content.decode("utf-8")), strict=True)
    if reader.fieldnames != table.columns:
        raise AirflowFailException(f"{file.path}: columns are {reader.fieldnames}")
    rows, errors = [], []
    for raw in reader:
        try:
            rows.append(table.model.model_validate({k: v or None for k, v in raw.items()}))
        except ValidationError as error:
            errors += [
                f"line {reader.line_num}, {'.'.join(map(str, e['loc']))}: {e['msg']}"
                for e in error.errors()
            ]
    keys = Counter(tuple(getattr(row, column) for column in table.key) for row in rows)
    errors += [f"{key} appears {count} times" for key, count in keys.items() if count > 1]
    if not errors and len(rows) != file.rows:
        errors.append(f"{len(rows)} rows, but the manifest says {file.rows}")
    if errors:
        shown = "\n".join(errors[:MAX_REPORTED_ERRORS])
        raise AirflowFailException(
            f"{file.path} has {len(errors)} errors, nothing loaded:\n{shown}"
        )
    return rows


def landing_key(file: RefFile, received: date) -> str:
    """The same place as for all other files that come in, see ``receiving.transfer``."""
    return f"inbox/source={SOURCE}/dt={received.isoformat()}/{file.sha256}__{file.path}"


def staging_sql(table: Table) -> sql.Composed:
    """An empty copy of the table that lives as long as the transaction."""
    return sql.SQL(
        "CREATE TEMP TABLE staging ON COMMIT DROP AS SELECT {columns} FROM ref.{table} WITH NO DATA"
    ).format(columns=_identifiers(table.columns), table=sql.Identifier(table.name))


def upsert_sql(table: Table) -> sql.Composed:
    """Insert or update from staging, touching only rows that really differ."""
    columns = table.columns
    return sql.SQL(
        "INSERT INTO ref.{table} AS live ({columns}, active, updated_at) "
        "SELECT {columns}, true, now() FROM staging "
        "ON CONFLICT ({key}) DO UPDATE SET ({columns}, active, updated_at) "
        "= ROW({excluded}, true, now()) "
        "WHERE ({live}, live.active) IS DISTINCT FROM ({excluded}, true)"
    ).format(
        table=sql.Identifier(table.name),
        columns=_identifiers(columns),
        key=_identifiers(table.key),
        live=_identifiers(columns, "live"),
        excluded=_identifiers(columns, "excluded"),
    )


def deactivate_sql(table: Table) -> sql.Composed:
    """What the registry no longer lists stays, because history refers to it, but inactive."""
    return sql.SQL(
        "UPDATE ref.{table} AS live SET active = false, updated_at = now() WHERE active "
        "AND NOT EXISTS (SELECT FROM staging WHERE ({staged}) = ({live}))"
    ).format(
        table=sql.Identifier(table.name),
        staged=_identifiers(table.key, "staging"),
        live=_identifiers(table.key, "live"),
    )


def _identifiers(names: Iterable[str], relation: str | None = None) -> sql.Composed:
    """Column names for SQL, properly quoted: ``"live"."name", "live"."country"``."""
    prefix = (relation,) if relation else ()
    return sql.SQL(", ").join(sql.Identifier(*prefix, name) for name in names)


# --- Input and output --------------------------------------------------------------------------

#: The newest file per path counts, and only if its run got to the end. Looking for the hash alone
#: would call it "unchanged" when the registry goes back to an older version.
LOADED = """
    SELECT DISTINCT ON (remote_path) remote_path, CASE status WHEN 'PARSED' THEN sha256 END
    FROM ops.file_registry WHERE source = %s
    ORDER BY remote_path, received_at DESC
"""

REGISTER = """
    INSERT INTO ops.file_registry
        (sha256, source, remote_path, size_bytes, landing_uri, domain, status, received_at,
         dag_id, run_id)
    VALUES (%s, %s, %s, %s, %s, 'reference', 'RECEIVED', now(), %s, %s)
    ON CONFLICT (sha256) DO UPDATE SET
        status = 'RECEIVED', received_at = now(), processed_at = NULL,
        landing_uri = excluded.landing_uri, dag_id = excluded.dag_id, run_id = excluded.run_id
"""


def download(path: str) -> bytes:
    """One small file from the registry's folder."""
    from airflow.providers.ftp.hooks.ftp import FTPHook

    buffer = io.BytesIO()
    with FTPHook(ftp_conn_id=SOURCE) as hook:
        hook.retrieve_file(f"ref/{path}", buffer)
    log.info("ref/%s: %s bytes from %s", path, len(buffer.getvalue()), SOURCE)
    return buffer.getvalue()


def fetch_manifest() -> list[dict[str, Any]]:
    """What the registry offers today. Nothing at all is normal on a brand-new stack."""
    try:
        content = download("manifest.json")
    except error_perm as error:
        if str(error).startswith("550"):
            raise AirflowSkipException("the registry has not published anything yet") from None
        raise
    return [file.model_dump() for file in parse_manifest(content)]


def detect_changes(files: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """The files that differ from what is loaded. Nothing skips the rest of the DAG."""
    loaded = dict(stores.warehouse().get_records(LOADED, (SOURCE,)))
    changed = changed_files((RefFile(**file) for file in files), loaded)
    log.info("changed since the last load: %s", ", ".join(sorted(changed)) or "nothing")
    return changed


def load(name: str, changed: Mapping[str, Mapping[str, Any]], dag_run: Any) -> int:
    """Land and load one file. The table and its registry entry change together or not at all."""
    if name not in changed:
        raise AirflowSkipException(f"{name} has not changed")
    table, file = TABLES[name], RefFile(**changed[name])
    content = download(file.path)
    rows = parse_rows(table, file, content)

    key = landing_key(file, dag_run.run_after.date())
    uri = Landing().store(io.BytesIO(content), key)

    registry_entry = (
        file.sha256,
        SOURCE,
        file.path,
        len(content),
        uri,
        dag_run.dag_id,
        dag_run.run_id,
    )
    # Leaving the connection's block commits, or rolls back after an error.
    with stores.warehouse().get_conn() as connection, connection.cursor() as cursor:
        cursor.execute(staging_sql(table))
        with cursor.copy("COPY staging FROM STDIN") as copy:
            for row in rows:
                copy.write_row(tuple(row.model_dump().values()))
        cursor.execute(upsert_sql(table))
        written = cursor.rowcount
        cursor.execute(deactivate_sql(table))
        retired = cursor.rowcount
        cursor.execute(REGISTER, registry_entry)
    log.info(
        "ref.%s: %s rows in %s, %s new or changed, %s retired",
        name,
        len(rows),
        file.path,
        written,
        retired,
    )
    return len(rows)
