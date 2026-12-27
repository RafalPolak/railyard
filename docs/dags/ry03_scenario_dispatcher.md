### Scenario dispatcher

Orders a simulated scenario. The simulator publishes all feeds at once to FTP, SFTP and Kafka, and
the true answers to `s3://railyard-truth/<scenario>/`.

```
validate_params → post_scenario → wait_until_done → report
```

Trigger it with the form. The same scenario, dates, seed and faults always give the same bytes.

| Scenario | What is special |
|---|---|
| `normal_week` | Nothing, apart from the usual small faults |
| `dst_weekend` | Clocks go forward on 2026-03-29. The golden scenario, with the default values |
| `storm` | Snow in the east from the second evening, also for whoever asks the weather service |
| `partner_outage` | Partner A is silent for twelve hours, then catches up |
| `schema_drift` | Train running messages switch to schema v2 on the second day |

**Volume** multiplies the wagons, for load tests: at 10, the same trains carry ten times as many, and the yards sort them
ten times as fast.

**Repeating is safe.** The run id is the request id, so a retried POST does not start a second
simulation. Files are replaced by identical ones; Kafka messages are sent again.

**When it fails.** `post_scenario` says why an order was refused. `wait_until_done` shows the
simulator's error, usually a target that is down: check `ry01_signal_check`. A 404 means the
simulator restarted: trigger again. Without the `streaming` profile, remove `kafka` from the targets.
