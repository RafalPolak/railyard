### Reports for partners

Every partner gets a report about its own wagons, at 06:00 on working days: movements, arrival forecasts, and how long the wagons
waited in the yards.

```
choose_period → figures_are_complete → orders → for each partner: extract → package → deliver → tell_partner
```

**When.** The network has its own timetable: no weekends and no holidays (`airflow/dags/config/partners.yaml`). The report of
Monday covers everything since Friday 06:00.

| Step | Worth knowing |
|---|---|
| `figures_are_complete` | Waits up to two hours for the yard figures of the day before. If there was nothing for a week, no trains are running and the DAG skips itself |
| `extract` | A wagon belongs to whoever kept it at the time of each event. Wagons that were sold are split at the moment of the sale |
| `package` | A zip with a `manifest.json`: rows and checksum of each file. The same data gives the same bytes |
| `deliver` | FTP or SFTP, under the name `.part` until it is complete. `ops.delivery_ledger` knows what was sent, so nothing is sent twice |

**Corrections.** If late reports have changed a day, running it again sends a new version with `_R1`, `_R2` and so on. If a
correction is taken back, the first content goes out once more as the newest version, so that the last file is always right.

**An old report again.** Trigger the DAG with *Report of this working day*.

**When it fails.** Clear the red task. The other partners have their reports already and get nothing twice.
