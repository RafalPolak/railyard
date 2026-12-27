### Wagon events ingest

Partner A sends XML, partner B sends CSV with local times. Both end as one event in
`silver.wagon_event`.

```
collect → validate → quarantine_broken → parse_to_bronze → silver_merge → dq → mark_parsed
```

| Step | Worth knowing |
|---|---|
| `quarantine_broken` | A broken *file* is set aside as a whole and the partner gets a mail |
| `silver_merge` | A bad *record* (check digit, unknown location, more than 7 days late) goes to `bronze.wagon_events_rejects`, the rest continues |
| `dq` | Blocks on doubled events or unknown locations; warns if more than 5 % of the records were refused |

**Two reports, one event.** Reports of the same event within two minutes are one event, and partner A
is believed. All reports stay in `silver.wagon_event_report`.

**Late data.** The days that got new reports are computed again from all their reports, so order and
repetition make no difference. The asset event names these days in `affected_dates`.

**Too late.** What was reported more than seven days after it happened is refused, or old files that somebody sends again
would make every run compute the past. Whoever wants these reports asks for their days with `ry16`, which takes them all.
