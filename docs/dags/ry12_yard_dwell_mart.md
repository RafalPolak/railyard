### Yard dwell times

How long wagons wait in each yard, how many come and go, and how full the classification tracks are. Results are in
`gold.yard_dwell_daily` and `gold.yard_track_occupancy_hourly`, and for dashboards in the schema `mart` of the warehouse.

```
affected_dates → build_dwell → audit → publish → export_mart
```

Runs when `silver.wagon_events` has changed, when somebody has worked out wagon events of the past again (`ry16`), and at
02:00 UTC in any case.

| Step | Worth knowing |
|---|---|
| `affected_dates` | The days that the new events are about. A run at 02:00 without news takes yesterday |
| `build_dwell` | Computes everything from the first affected day on, because a wagon that came on Monday is still there on Tuesday. Writes to a branch of the tables that nobody reads |
| `audit` | Wagons are conserved: stock in the morning + in − out = stock in the evening. If not, nothing is published |
| `publish` | The branch becomes the table, in one step |
| `export_mart` | Replaces the days in Postgres, all tables in one transaction |

**Lost reports.** A wagon whose departure nobody reported would stay in the yard for ever. If it is seen somewhere else
later, its last sign of life counts as the departure. The column `inferred` says how often that was necessary.

**Compute days again.** Trigger the DAG with *Days to compute again*.

**When it fails.** Dashboards keep the last audited figures. If `audit` has failed, the task says which check and how many
rows, and the draft can be looked at for a week: `SELECT * FROM lake.gold.yard_dwell_daily.branch_audit_…`. Clear the run
from `build_dwell` once the cause is repaired.
