"""The queries of the Grafana dashboards, against the schema that the migrations create."""

import json
import re
from pathlib import Path

import pytest

DASHBOARDS = sorted((Path(__file__).parents[3] / "infra/grafana/dashboards").glob("*.json"))


def queries(dashboard):
    for panel in dashboard["panels"]:
        for target in panel["targets"]:
            if "rawSql" in target:
                yield panel["title"], target["rawSql"]
    for variable in dashboard["templating"]["list"]:
        yield variable["name"], variable["query"]


@pytest.mark.parametrize("path", DASHBOARDS, ids=lambda path: path.stem)
def test_every_query_fits_the_warehouse(path, warehouse):
    dashboard = json.loads(path.read_text(encoding="utf-8"))
    assert dashboard["uid"] == path.stem
    found = list(queries(dashboard))
    assert found
    for title, sql in found:
        sql = re.sub(r"\$__timeFilter\((.+?)\)", r"\1 BETWEEN '2026-01-01' AND '2027-01-01'", sql)
        try:
            warehouse(sql.replace("$yard", "1"))
        except Exception as error:
            pytest.fail(f"{title}: {error}")


def test_there_are_dashboards():
    assert {path.stem for path in DASHBOARDS} == {"signal-box", "inspection", "yard", "network"}
