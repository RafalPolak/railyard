from pathlib import Path

import pytest
from pydantic import ValidationError

from railyard_airflow.logic import retention

CONFIG = Path(__file__).parents[2] / "dags/config/retention.yaml"


def test_heavy_work_is_for_sundays():
    lake = retention.load(CONFIG).lake
    usual = lake.orders(["silver.b", "gold.wagon_eta"], thoroughly=False)
    assert [order["table"] for order in usual] == ["gold.wagon_eta", "silver.b"]
    assert usual[0]["delete_rows"] == {"column": "as_of", "older_than_days": 30}
    assert "delete_rows" not in usual[1]
    assert not any("orphans_after_days" in order or "manifests" in order for order in usual)
    assert all(order["manifests"] for order in lake.orders(["silver.b"], thoroughly=True))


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
