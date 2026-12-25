### Timetable ingest

Timetable files to `silver.schedule`, `silver.schedule_stop` and `silver.schedule_effective`: which
train runs on which day, and when, in UTC.

```
collect → validate → quarantine_broken → parse_to_bronze → silver_schedule → resolve_effective → dq → mark_parsed
```

| Step | Worth knowing |
|---|---|
| `validate` | A file without its `ZZ` record is truncated and refused |
| `silver_schedule` | The timetable after the newest file. Files count in the order in which they were *extracted*, whenever they arrive |
| `resolve_effective` | For every day: a cancellation beats an overlay, which beats the permanent schedule. Recomputes from the day after the oldest new file to two weeks after the newest |
| `dq` | Blocks if a stop is doubled, has no time or a location nobody knows |

**Clock changes.** Only the departure at the origin is converted from local time; later times are
elapsed time (ADR-0011).

**When it fails.** Files are marked as parsed only at the very end, so the next run takes them again,
and every step can be repeated. `ops.dq_results` says which check failed.
