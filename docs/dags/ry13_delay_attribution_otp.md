### Punctuality and causes of delay

Were the trains on time (`gold.train_otp_daily`), and if not, whose fault was it (`gold.delay_attribution_daily`)? The
details are in `gold.train_punctuality`, one row per train, and `gold.delay_cause`, one row per part of a delay.

```
affected_dates ─┬→ otp:         compute_train_otp → audit_otp ─────────┬→ publish_all → export_marts
                └→ attribution: attribute_delays → audit_attribution ──┘
```

Runs when both `silver.train_running` and `silver.delay_reports` have changed, or when somebody has worked out the past again
(`ry16`, or `ry11` after a late timetable). A correction of an old report alone waits for
the next message about a train, which is a matter of minutes as long as trains are running.

| Step | Worth knowing |
|---|---|
| `compute_train_otp` | Starts from the timetable, so a train that never showed up is counted. On time = at most 5 (or 15) minutes late at the terminus |
| `attribute_delays` | Where did the train lose time, what does the infrastructure manager say about it, and if it waited for another train: what had delayed that one? Follows up to five trains. Marks what happened in snow, storm or hard frost |
| `audit_attribution` | The parts of a delay add up to the delay, give or take a minute per train |
| `publish_all` | Only if both audits have passed, so the figures always fit together |

**Unattributed** is what nobody has explained. Reports leave out everything below three minutes.

**Late.** If a run is not over 90 minutes after it was due, there is a mail. The run goes on.

**When it fails.** As in ry12: dashboards keep the last audited figures. Clear the run from the failed task, or from
`compute_train_otp` and `attribute_delays` if the draft itself was wrong.
