from pathlib import Path

import pytest
from pydantic import ValidationError

from railyard_airflow.logic import sources
from railyard_airflow.logic.completeness import (
    Marker,
    RemoteFile,
    SizeStable,
    TempRename,
    complete,
    orphan_markers,
)

DAGS = Path(__file__).parents[2] / "dags"


def file(name, size=1, modified="2026-03-27T10:00:00+00:00"):
    return RemoteFile(f"outbox/{name}", size, modified)


def names(files):
    return [f.name for f in files]


def test_a_marker_announces_its_file():
    rule = Marker(strategy="marker", suffix=".done")
    listing = [file("a.xml"), file("a.xml.done"), file("b.xml"), file("c.xml.done"), file("d.txt")]
    assert names(complete(rule, ["*.xml"], listing, None)) == ["a.xml"]
    assert orphan_markers(rule, listing) == ["c.xml.done"]


def test_a_temporary_name_means_not_yet():
    rule = TempRename(strategy="temp_rename", suffix=".part")
    listing = [file("a.cif"), file("b.cif.part"), file("c.csv")]
    assert names(complete(rule, ["*.cif", "*.csv", "*.part"], listing, None)) == ["a.cif", "c.csv"]
    assert orphan_markers(rule, listing) == []


def test_a_size_that_still_changes_means_not_yet():
    rule = SizeStable(strategy="size_stable", interval_s=1)
    first = [file("steady.csv"), file("growing.csv", 10), file("touched.csv", modified="09:00")]
    second = [file("steady.csv"), file("growing.csv", 20), file("touched.csv"), file("new.csv")]
    assert complete(rule, ["*.csv"], first, None) == []
    assert names(complete(rule, ["*.csv"], second, first)) == ["steady.csv"]
    # The race: an upload that pauses looks finished. Once it goes on, it is a new version.
    assert names(complete(rule, ["*.csv"], second, second)) == [f.name for f in second]


def test_the_sources_of_the_project_are_valid():
    loaded = {source.name: source for source in sources.load(DAGS / "config/sources.yaml")}
    assert set(loaded) == {"ftp_partner_a", "ftp_partner_b", "sftp_infra_manager"}
    assert isinstance(loaded["ftp_partner_b"].completeness, SizeStable)


@pytest.mark.parametrize(
    ("good", "bad", "message"),
    [
        ("strategy: marker", "strategy: hope", "strategy"),
        ("post_action: archive", "post_action: burn", "post_action"),
        ("remote_dir: outbox", "remote_dir: ../secrets", "remote_dir"),
        ('patterns: ["*.xml"]', "patterns: []", "patterns"),
        ("schedule:", "scheduel:", "scheduel"),
    ],
)
def test_a_mistake_in_the_configuration_names_the_field(tmp_path, good, bad, message):
    text = (DAGS / "config/sources.yaml").read_text(encoding="utf-8")
    assert good in text
    path = tmp_path / "sources.yaml"
    path.write_text(text.replace(good, bad), encoding="utf-8")
    with pytest.raises(ValidationError, match=message):
        sources.load(path)
