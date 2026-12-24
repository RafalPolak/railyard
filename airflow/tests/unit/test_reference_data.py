import hashlib
import json
from ftplib import error_perm, error_temp
from pathlib import Path
from unittest import mock

import pytest
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowFailException,
    AirflowSkipException,
)

from railyard_airflow import assets
from railyard_airflow import reference_data as ref

CONTRACTS = Path(__file__).parents[3] / "contracts/csv"
XREF = ref.TABLES["location_xref"]


def ref_file(content: bytes, rows: int, table="location_xref", sha256=None):
    digest = sha256 or hashlib.sha256(content).hexdigest()
    return ref.RefFile(
        table=table, path=f"{table}.csv", sha256=digest, bytes=len(content), rows=rows
    )


def test_every_table_has_an_asset_and_a_contract():
    assert list(assets.REFERENCE) == list(ref.TABLES)
    for table in ref.TABLES.values():
        contract = json.loads((CONTRACTS / f"ref-{table.name}.schema.json").read_text())
        assert contract["x-csv"]["columns"] == table.columns


def test_changed_files():
    files = [ref_file(b"a", 1, "locations"), ref_file(b"b", 1), ref_file(b"c", 1, "wagon_types")]
    loaded = {
        "locations.csv": files[0].sha256,
        "location_xref.csv": "0" * 64,
        "wagon_types.csv": None,
    }
    assert set(ref.changed_files(files, loaded)) == {"location_xref", "wagon_types"}
    assert ref.changed_files(files, {file.path: file.sha256 for file in files}) == {}


def test_rows_are_typed_and_empty_cells_are_null():
    content = (
        b"location_id,name,country,kind,timezone,latitude,longitude,classification_tracks\n"
        b"4,Port G\xc5\x82\xc3\xb3wny,XA,TERMINAL,Europe/Warsaw,53.43,14.55,\n"
    )
    [row] = ref.parse_rows(ref.TABLES["locations"], ref_file(content, 1, "locations"), content)
    assert (row.location_id, row.name, row.classification_tracks) == (4, "Port Główny", None)


def test_a_file_in_flux_is_worth_a_retry():
    with pytest.raises(AirflowException, match="not the file") as error:
        ref.parse_rows(XREF, ref_file(b"x", 1, sha256="0" * 64), b"x")
    assert not isinstance(error.value, AirflowFailException)


HEADER = b"code_system,code,location_id\n"


@pytest.mark.parametrize(
    ("content", "rows", "expected"),
    [
        (b"system,code\nTAF,X\n", 1, "columns are ['system', 'code']"),
        (HEADER + b"TAF,XA1,1\nMORSE,X,0\n", 2, "2 errors"),
        (HEADER + b"TAF,XA1,1\nMORSE,X,0\n", 2, "line 3, location_id"),
        (HEADER + b"TAF,,1\n", 1, "line 2, code"),
        (HEADER + b"TAF,XA1,1\nTAF,XA1,2\n", 2, "('TAF', 'XA1') appears 2 times"),
        (HEADER + b"TAF,XA1,1\n", 2, "1 rows, but the manifest says 2"),
        (HEADER + b"TAF,XA1\n", 1, "line 2, location_id"),
    ],
)
def test_a_bad_row_rejects_the_file(content, rows, expected):
    with pytest.raises(AirflowFailException) as error:
        ref.parse_rows(XREF, ref_file(content, rows), content)
    assert expected in str(error.value)


def test_an_unknown_time_zone_is_an_error():
    with pytest.raises(ValueError, match="not an IANA time zone"):
        ref.Location(
            location_id=1,
            name="x",
            country="XA",
            kind="YARD",
            timezone="Mars/Olympus",
            latitude=0,
            longitude=0,
            classification_tracks=1,
        )


def manifest(*tables):
    files = [ref_file(b"x", 1, table).model_dump() for table in tables]
    return json.dumps({"schema_version": 1, "files": files}).encode()


def test_the_manifest_lists_every_table_once():
    assert [file.table for file in ref.parse_manifest(manifest(*ref.TABLES))] == list(ref.TABLES)
    for bad in (manifest("locations"), manifest(*ref.TABLES, "locations")):
        with pytest.raises(AirflowFailException, match="once"):
            ref.parse_manifest(bad)


def test_the_manifest_cannot_point_outside_its_directory():
    bad = manifest(*ref.TABLES).replace(b'"locations.csv"', b'"../../etc/passwd"')
    with pytest.raises(AirflowFailException, match="breaks its contract"):
        ref.parse_manifest(bad)


@pytest.mark.parametrize(
    ("problem", "expected"),
    [
        (error_perm("550 no such file"), AirflowSkipException),
        (error_perm("530 login"), error_perm),
        (error_temp("421 busy"), error_temp),
    ],
)
def test_only_a_missing_manifest_means_nothing_to_do(problem, expected):
    with mock.patch.object(ref, "download", side_effect=problem), pytest.raises(expected):
        ref.fetch_manifest()
