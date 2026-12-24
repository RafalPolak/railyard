"""Every Asset, in one place. DAGs import them from here, so a typo cannot create a new one."""

from __future__ import annotations

from airflow.sdk import Asset

WAREHOUSE = "postgres://warehouse-postgres:5432/warehouse"

#: Master data in the warehouse, by table.
REFERENCE: dict[str, Asset] = {
    table: Asset(name=f"ref.{table}", uri=f"{WAREHOUSE}/ref/{table}")
    for table in (
        "locations",
        "location_xref",
        "wagon_types",
        "railway_undertakings",
        "delay_codes",
    )
}

ALL: dict[str, Asset] = {asset.name: asset for asset in REFERENCE.values()}
