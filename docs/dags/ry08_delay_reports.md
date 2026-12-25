### Delay reports ingest

Who made which train late, in `silver.delay_report`. The report for a day comes the next morning, and
corrections follow for up to a week in `_R<n>` files.

```
collect → validate → quarantine_broken → parse_to_bronze → silver_versioned → dq → mark_parsed
```

**Every statement is kept.** `is_latest` is what counts today. `recorded_at` and `superseded_at` tell
what was believed at any other time:

```sql
SELECT * FROM lake.silver.delay_report
WHERE recorded_at <= :then AND (superseded_at > :then OR superseded_at IS NULL)
```

**When it fails.** As in `ry07`: nothing is marked, and the next run takes the same files again.
