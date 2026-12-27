### Data sentinel

Pipelines report when they fail. Nobody reports when nothing happens: no files, no messages, half as many wagons as usual.
Once an hour this DAG asks five questions about the data and writes the answers to `mart.dq_scorecard`.

```
check_freshness, check_volumes, check_quarantine, check_quality, check_runs
  → scorecard → select_news → route_alerts → page | digest | nothing
```

| Question | How |
|---|---|
| Is the data fresh? | The last event of each asset, and the last file of each partner: a table stays fresh as long as one of two partners reports. Either a maximum age or a daily deadline |
| Is it as much as usual? | The last complete day against the same weekday of the weeks before, by median and median distance. Unknown until there are four of them |
| Is it usable? | Share of quarantined files, rejected records and dead letters per source, last seven days |
| Are the checks green? | The last result of every data quality check |
| Is anything stuck? | Runs that have been open for hours, from Airflow's own API |

The expectations are in `airflow/dags/config/slos.yaml`.

**Mails.** `CRITICAL` sends a mail at once, `WARN` goes into a daily digest. The same trouble is repeated after twelve hours,
or a day for warnings, and not every hour. `ops.alert_state` remembers what has been said, and forgets it when the trouble is over.

**A question that cannot be answered** is an alarm of its own. The other four are answered all the same.

**With simulated feeds** everything arrives at once and then nothing more, so half an hour later the trains are out of date.
That is correct: play a scenario with `just live` to see it green.
