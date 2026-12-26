# 0016. The past is changed on branches, and a change can be taken back

**Status:** accepted, 2026-12-26 (Phase 5). Replaces "write, then roll back if it is wrong" in the first plan of `ry16`.

## Context
After a parser or a rule was repaired, days of the past have to be worked out again. The plan was to rewrite the tables, compare
them with before, and roll back if the result is implausible. In between, everybody would read unchecked data. And a rollback
to a snapshot also undoes what other DAGs have written since: `ry07` writes to the same tables.

## Decision
- **All work happens on branches**, one per table and DAG run, as for gold (ADR-0008). `compare` counts per day what would be
  added and removed and runs the blocking checks. Then the branches are published, or dropped. A dry run always drops them.
- **The daily jobs are reused.** Iceberg redirects a Spark session with `spark.wap.branch` to its branch, so there is no second
  implementation of any rule. The jobs have one more entry point: one day from *all* its records.
- **Nobody overwrites the work of others.** `publish` compares the state of each table with the one that the branch began from.
  If it has moved, it refuses, and the request starts again.
- **Undo** goes back to the snapshots before, under the same condition: only if nothing has been written since.
- **Consumers learn about it by an event** of the asset `silver.reprocessed`, with domain and days. Not by an event of the
  silver asset itself: `ry15` reads from those how fresh the data is, and old days are not fresh data.

## Consequences
- Readers never see a half-done change.
- Several tables are published one after the other. The check for all of them comes first, and a retry publishes the rest.
- A busy table can make `publish` refuse. That is rare: a request takes minutes, and most tables are written once an hour.
- Undo works for seven days, until the old snapshots expire (`ry17`).
- Files in quarantine are not replayed. They were never part of the data.
