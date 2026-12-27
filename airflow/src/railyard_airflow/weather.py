"""Logic of ``ry09_weather_enrichment``: one hour of weather for every location."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from typing import Any

from airflow.sdk.exceptions import AirflowFailException

from railyard_airflow.hooks import stores
from railyard_airflow.hooks.landing import Landing, work_key

log = logging.getLogger(__name__)

#: What we ask for, in the words of Open-Meteo
VARIABLES = ("temperature_2m", "precipitation", "snowfall", "wind_speed_10m")
#: The weather at one place may be missing for an hour. If more is missing, something else is wrong.
ENOUGH = 0.9


def locations() -> list[dict[str, Any]]:
    """All active locations. None before ry02 has run for the first time: then there is no work."""
    rows = stores.warehouse().get_records(
        "SELECT location_id, name, latitude, longitude FROM ref.locations WHERE active ORDER BY 1"
    )
    names = ("location_id", "name", "latitude", "longitude")
    log.info("%s active locations", len(rows))
    return [dict(zip(names, row, strict=True)) for row in rows]


def hour_of(interval_start: datetime) -> datetime:
    """The interval from 10:05 to 11:05 stands for the hour that began at 10:00 and is now over."""
    return interval_start.replace(minute=0, second=0, microsecond=0)


def fetch(location: Mapping[str, Any], hour: datetime) -> dict[str, Any]:
    """Asks for one hour and keeps the answer as it is, so that it can be loaded again later."""
    from airflow.providers.http.hooks.http import HttpHook

    moment = hour.strftime("%Y-%m-%dT%H:00")
    response = HttpHook(method="GET", http_conn_id="weather_api").run(
        "/v1/forecast",
        data={
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "hourly": ",".join(VARIABLES),
            "start_hour": moment,
            "end_hour": moment,
            "timezone": "UTC",
        },
        extra_options={"timeout": 30},
    )
    key = f"weather/dt={hour:%Y-%m-%d}/hour={hour:%H}/{location['location_id']}.json"
    uri = Landing().write_json(response.json(), key)
    log.info("%s at %s: answer kept as %s", location["name"], moment, uri)
    return {"location_id": location["location_id"], "uri": uri}


def work_list(
    places: Sequence[Any] | None, answers: Iterable[Mapping[str, Any]], dag_run: Any
) -> str:
    """The answers that did arrive, if they are enough. Returns the URI of the list."""
    if places is None:
        raise AirflowFailException("the locations could not be read")
    files = [dict(answer) for answer in answers]
    log.info("%s of %s locations have an answer", len(files), len(places))
    if len(files) < ENOUGH * len(places):
        raise AirflowFailException(f"only {len(files)} of {len(places)} locations have an answer")
    key = work_key(dag_run.dag_id, dag_run.run_id, "answers")
    return Landing().write_json({"files": files}, key)
