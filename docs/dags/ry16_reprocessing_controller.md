### Reprocessing

Works out days of the past again, after a parser or a rule was repaired. Only by hand. **Start with a dry run**: it does all the
work and sends a mail with what would change.

```
validate_request → choose_way ─┬→ open_branches → (replay_files) → rebuild_day (one per day) → compare → decide ─┬→ publish ─┐
                               ├→ undo ──────────────────────────────────────────────────────────┐            └→ discard  │
                               └→ (rebuild_gold) ────────────────────────────────────────────────┴→ announce ←────────────┘
                                                                                       close_record (always)
```

| Mode | Does |
|---|---|
| `rebuild_silver` | Computes the silver rows of these days again from bronze |
| `replay_from_landing` | Parses the files again first. Not for train running, which comes from Kafka |
| `rebuild_gold` | Silver is fine: only makes `ry12` and `ry13` compute these days again |
| `undo` | Takes an earlier run back. Needs its run id |

**Nobody sees anything before `publish`.** All jobs write to hidden branches of the tables (ADR-0016). If a day loses more
rows than *Loss that is plausible*, or breaks a blocking check, the branches are dropped.

**Wagon movements that came too late** for the daily run (more than seven days) count here. So the first reprocessing of a day
can add a few, although nothing else has changed.

**The results follow by themselves.** `announce` tells which days have changed, and the gold DAGs compute these again.

**If somebody else has written** to one of the tables in the meantime, `publish` refuses: the draft does not know about it. Start
again, best at a time when little data arrives. `undo` refuses for the same reason, and after seven days because the old state
has expired.

**The record** of who changed what and why is in `ops.reprocessing_log`.
