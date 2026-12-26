"""ry18: reports for the partners about their own wagons. See docs/dags/ry18_partner_outbound.md."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.sdk import Param, dag, task, task_group

from railyard_airflow import notifiers, outbound, settings
from railyard_airflow.logic import partners
from railyard_airflow.operators.job import RailyardJobOperator
from railyard_airflow.task_groups.ingest import SPARK
from railyard_airflow.timetables import FreightWorkingDayTimetable

CONFIG = partners.load(Path(__file__).parent / "config" / "partners.yaml")
PARTNERS = {partner.name: partner for partner in CONFIG.partners}
WORKING_DAYS = FreightWorkingDayTimetable(
    timezone=CONFIG.calendar.timezone, at=CONFIG.calendar.at, holidays=CONFIG.calendar.holidays
)


@dag(
    schedule=WORKING_DAYS,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args=settings.DEFAULT_ARGS,
    params={
        "day": Param(
            None,
            type=["null", "string"],
            format="date",
            title="Report of this working day",
            description="Empty = the last one. Partners get nothing that they have already.",
        )
    },
    tags=["tier:4", "domain:outbound"],
    doc_md=settings.load_doc("ry18_partner_outbound"),
    on_failure_callback=notifiers.run_failed("At least one partner has not received its report."),
    deadline=notifiers.deadline(timedelta(hours=2), "Partners expect their reports by eight."),
)
def ry18_partner_outbound():
    @task(multiple_outputs=True)
    def choose_period(params=None, dag_run=None) -> dict[str, str]:
        if params["day"]:
            noon = pendulum.parse(params["day"], tz=WORKING_DAYS.timezone).add(hours=12)
            period = WORKING_DAYS.interval_until(noon)
        else:
            period = dag_run.data_interval_start, dag_run.data_interval_end
        start, end = period
        return {"start": start.isoformat(), "end": end.isoformat()}

    # Waits without keeping a worker busy. If the figures do not come at all, somebody has to know.
    @task.sensor(poke_interval=300, timeout=7200, mode="reschedule")
    def figures_are_complete(end: str):
        return outbound.completeness(pendulum.parse(end))

    @task
    def orders(start: str, end: str) -> list[dict]:
        return outbound.orders(CONFIG.partners, pendulum.parse(start), pendulum.parse(end))

    @task_group
    def report(name: str, order: dict):
        @task(map_index_template="{{ task.op_kwargs['name'] }}")
        def package(name: str, extract: dict, end: str) -> dict:
            return outbound.package(PARTNERS[name], extract, date.fromisoformat(end[:10]))

        @task(retries=3, retry_delay=timedelta(minutes=2))
        def deliver(name: str, parcel: dict, run_id=None) -> str:
            return outbound.deliver(PARTNERS[name], parcel, run_id)

        @task
        def tell_partner(name: str, parcel: dict, path: str) -> None:
            outbound.notify(PARTNERS[name], parcel, path)

        extract = RailyardJobOperator(
            task_id="extract", job="outbound-extract", params_for_job=order, **SPARK
        )
        parcel = package(name=name, extract=extract.output, end=period["end"])
        tell_partner(name, parcel, deliver(name, parcel))

    period = choose_period()
    due = orders(period["start"], period["end"])
    figures_are_complete(period["end"]) >> due
    report.expand_kwargs(due.map(lambda order: {"name": NAMES[order["partner"]], "order": order}))


#: Company to mailbox
NAMES = {partner.company: partner.name for partner in CONFIG.partners}

ry18_partner_outbound()
