### Weather enrichment

The weather at every location, one row per hour in `silver.weather_hourly`.

```
locations_to_fetch → fetch_weather (mapped, one per location) → check_partial_success → load_silver
```

**Every run stands for one hour.** The run at 11:05 loads the hour from 10:00 to 11:00. That is why past hours can be
loaded at any time:

```
just backfill ry09_weather_enrichment 2026-03-27T00:05 2026-03-29T23:05
```

Missed hours are not caught up by themselves. After a week off, the first thing your machine did would be 168 runs.

**Some answers may be missing.** Each request is tried six times, two at a time. If at least 90 % of the locations have
an answer, the hour is loaded without the rest. Otherwise the run fails.

**Offline or live** is only a matter of the connection `weather_api`. By default WireMock answers. It knows the snow of the
last scenario that was played, because the simulator tells it (target `weather`). For real weather set
it to `https://api.open-meteo.com`; it knows about the last three months.

**When it fails.** Clear the run. The raw answers are in `landing/weather/`, and loading an hour again replaces it.
