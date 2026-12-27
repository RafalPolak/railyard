### Housekeeping

Keeps tables and folders small. Every night at 03:40 UTC, between two forecasts. On Sundays it also cleans up what is expensive
to find.

| Task | Does |
|---|---|
| `list_tables` | Asks the catalog, so new tables need no entry anywhere |
| `maintain_table` | One per table: deletes old rows, joins small files, expires old states. On Sundays also manifests and files that nobody knows |
| `clean_landing` | Raw files after 90 days, quarantine after 30, work lists after 7 |
| `clean_archive` | What `ry04` has moved to the archive folders on the partners' servers |
| `clean_warehouse` | Old health checks and scorecards, results of checks after half a year, runs of jobs after a year, then `VACUUM (ANALYZE)` |
| `clean_airflow_database` | Runs, tasks and logs older than 60 days. In a container, because tasks may not touch that database |

To do Sunday's work on another day, trigger the DAG with *Also what is usually done on Sundays*.

How long what is kept is in `airflow/dags/config/retention.yaml`.

**Seven days** are the way back: forecasts can be repeated (`ry14`) and reprocessings undone (`ry16`) as long as the old states
of the tables exist.

**A table with an open draft is skipped** until the next night, because changing it would make the draft impossible to publish.

**When it fails.** Nothing is lost. The next night does the same work.
