# 0013. Silver is computed again, not patched

**Status:** accepted, 2026-12-25 (Phase 2)

## Context
Partners send the same event twice, late, in any order, and correct themselves. A `MERGE` of each new batch into the
result would make the result depend on the order in which files happened to arrive.

## Decision
A silver table is a pure function of everything received so far. A job works out which days a new file can have
changed, and computes these days again from all their records:

| Table | Computed from | Days |
|---|---|---|
| `schedule_effective` | all timetable records, ordered by when they were *extracted* | from the day after the oldest new file to two weeks after the newest |
| `wagon_event` | `wagon_event_report`: every conformed report, once | the days of the new reports, plus the neighbour when a report is within two minutes of midnight |
| `delay_report` | its own rows: all versions are kept | the service dates of the new reports |

The days are replaced in one Iceberg commit (`overwrite` by filter).

## Consequences
- Running a job twice, or feeding it files in another order or in other portions, gives identical tables. Tests do all
  three with the faulty golden scenario.
- A failed run needs no clean-up. Files are marked as parsed only at the very end, so the next run takes them again.
- It reads more than a patch would. Partitions by day keep that small, and `ry17` will compact the files.
- `wagon_event_report` is an extra table. It also answers the question of who reported what.
