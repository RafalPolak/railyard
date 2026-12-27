from pathlib import Path

import pytest
from pydantic import ValidationError

from railyard_airflow.logic import retention

CONFIG = Path(__file__).parents[2] / "dags/config/retention.yaml"


def test_heavy_work_is_for_sundays():
    """The names are those that the job `maintain-table` reads."""
    rows = [{"table": "gold.wagon_eta", "column": "as_of", "days": 30}]
    lake = retention.Lake(keep_days=7, keep_snapshots=10, orphans_after_days=3, rows=rows)
    always = {"compact": True, "keep_days": 7, "keep_snapshots": 10}
    old = {"delete_rows": {"column": "as_of", "older_than_days": 30}}
    assert lake.orders(["silver.b", "gold.wagon_eta"], thoroughly=False) == [
        {"table": "gold.wagon_eta", **always, **old},
        {"table": "silver.b", **always},
    ]
    assert lake.orders(["silver.b"], thoroughly=True) == [
        {"table": "silver.b", **always, "manifests": True, "orphans_after_days": 3}
    ]


def test_the_real_configuration():
    rules = retention.load(CONFIG)
    assert "gold.wagon_eta" in {rule.table for rule in rules.lake.rows}
    assert "work/" in {rule.prefix for rule in rules.landing}


@pytest.mark.parametrize(
    "wrong", [{"keep_days": 1}, {"keep_snapshots": 1}, {"orphans_after_days": 1}]
)
def test_what_others_rely_on_cannot_be_switched_off(wrong):
    good = {"keep_days": 7, "keep_snapshots": 10, "orphans_after_days": 3, "rows": []}
    retention.Lake(**good)
    with pytest.raises(ValidationError):
        retention.Lake(**(good | wrong))


def test_no_sql_in_the_configuration():
    with pytest.raises(ValidationError):
        retention.Rows(table="ops.x; DROP TABLE y", column="at", days=1)
