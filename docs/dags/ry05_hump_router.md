### Hump router

Looks at every received file and rolls it onto the track of its domain, or onto the rip track.
Runs when `landing.inbox` is updated.

```
collect_pending → classify → route ─┬→ promote_timetables ─────┐
                                    ├→ promote_wagon_events ───┤
                                    ├→ promote_delay_reports ──┼→ finalize
                                    └→ rip_track ──────────────┘
```

**Content decides, not the name.** `classify` reads the first 4 KB of each file. What it does not
recognise goes to `quarantine/reason=<code>/`, is booked in `ops.quarantine_file`, and the partner gets
a mail.

**Events wake it up, the registry tells it what to do.** It takes all files with status `RECEIVED`, so
events that were merged or missed make no difference.

**When it fails.** The files keep their status and the next run takes them. To run it without waiting
for new files, trigger it by hand.
