### Wagon arrival forecast

When will each loaded wagon arrive, and which of them are in trouble? Every half hour, in `gold.wagon_eta` with all earlier
forecasts, and in `mart.wagon_eta` with the newest one.

```
plan_routes → audit → publish → export_mart → is_news → mail_digest
```

`plan_routes` takes the destination from the consignment note, the place from the last event, and the trains from the
timetable, as late as they are at the moment. Then it lets all wagons compete for the places on the trains: first ready, first
served. How long a yard needs and how many wagons a train takes is learned from the last thirty days.

| Risk | Meaning |
|---|---|
| `MISSED_CONNECTION` | At least an hour later than if all trains were on time |
| `NO_ROOM` | The train is on time, but full |
| `TIGHT_CONNECTION` | Less than 15 minutes to spare at a change |
| `BAD_ORDER` | Waits for repair, which usually takes two days |
| `NO_ROUTE` | No train of the next ten days leads there |

**How good is it?** In the simulated weekend half of the forecasts are exact, and about 85 % are right about the train. The rest
are wagons on a train that was cancelled later, and trains that waited for late wagons.

**Repeating a run gives the same forecast**, also a week later: it reads every table as it was at the time of the run. After
seven days the old states expire (ry17).

**A forecast of the past.** Trigger the DAG with *Moment of the forecast*. Only what had been reported by then is used. If the
moment is more than a month ago, the forecast is deleted with all the other old ones in the next night (ry17).

**When it fails.** Dashboards show the forecast before, with its time. If no wagon is on its way, the DAG skips itself.
