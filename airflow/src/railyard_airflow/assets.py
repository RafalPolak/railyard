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

#: Files that ry04 has received and nobody has looked at yet.
INBOX = Asset(name="landing.inbox", uri="s3://railyard-landing/inbox")

#: Classified files, by domain: the classification tracks behind the hump.
LANDING: dict[str, Asset] = {
    domain: Asset(name=f"landing.{domain}", uri=f"s3://railyard-landing/{domain}")
    for domain in ("timetables", "wagon_events", "delay_reports")
}

#: Conformed tables in the lake. The events carry ``affected_dates`` in their extra.
SILVER: dict[str, Asset] = {
    name: Asset(name=f"silver.{name}", uri=f"s3://railyard-lake/warehouse/silver/{table}")
    for name, table in {
        "schedule": "schedule",
        "schedule_effective": "schedule_effective",
        "wagon_events": "wagon_event",
        "delay_reports": "delay_report",
        "weather_hourly": "weather_hourly",
        "dim_wagon": "dim_wagon",
        "train_running": "train_running",
        "consignment": "consignment",
    }.items()
}

#: Somebody has changed the past (ry16, or ry11 after a late timetable). Its events say which
#: ``domain`` and which days. Not one of the assets above: these also say how fresh the data is, and
#: old days are not fresh data.
REPROCESSED = Asset(name="silver.reprocessed", uri="s3://railyard-lake/warehouse/silver")

#: Audited results. Their events carry ``affected_dates`` too.
GOLD: dict[str, Asset] = {
    name: Asset(name=f"gold.{name}", uri=f"s3://railyard-lake/warehouse/gold/{table}")
    for name, table in {
        "yard_dwell": "yard_dwell_daily",
        "train_otp": "train_otp_daily",
        "delay_attribution": "delay_attribution_daily",
        "wagon_eta": "wagon_eta",
    }.items()
}

ALL: dict[str, Asset] = {
    asset.name: asset
    for asset in (
        *REFERENCE.values(),
        INBOX,
        *LANDING.values(),
        *SILVER.values(),
        REPROCESSED,
        *GOLD.values(),
    )
}
