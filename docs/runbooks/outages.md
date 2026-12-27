# Runbook: outages

What happens by itself when something is away, and what is left for you. `just chaos` and `just scenario` play this on a stack
of their own, so the middle column is tested and not hoped. Only the row with a star is not.

## A service is down

`just ps` shows which. `docker compose up -d --wait` starts what is missing.

| Away | What happens by itself | What you may have to do |
|---|---|---|
| FTP or SFTP server | Transfers are repeated. No half file gets in: a file counts only when all of it has landed under its checksum | Nothing. The next run takes what is left |
| Object store | Spark jobs fail and are repeated. A table changes completely or not at all | Clear runs that were given up |
| `warehouse-postgres` | Nearly everything stops, because it holds the catalog of the lake and the books. Tasks are repeated | Clear runs that were given up. `ry15` cannot warn you in the meantime, `ry01` does as soon as it can write again |
| Kafka | `ry11` fails and reads the same messages again later | Nothing for up to seven days, which is how long Kafka keeps them |
| Airflow's scheduler | Job containers go on without it. When it is back, it repeats their tasks within seconds, and each new attempt first removes the container of the one before | Nothing. `docker compose up -d` if it does not come back |
| Airflow's database, for a minute | Everything stands still, and goes on afterwards | Nothing |
| Mail server * | A run that wants to send a mail fails after its data is stored | Clear the red task. The mail goes out then |

Simple tasks try for about two and a half minutes, Spark jobs for about four. Longer outages leave red runs behind.

**After a longer outage**, in this order:

1. Trigger `ry01_signal_check`. Everything green?
2. In Airflow, filter the runs by *failed* and clear them, oldest first. `ry05` before `ry06` to `ry08`, these before `ry12`
   and `ry13`. It does no harm if you mix them up: it only takes longer.
3. `SELECT status, count(*) FROM ops.file_registry GROUP BY 1`. Files that stay `RECEIVED` need `ry05`, files that stay
   `CLASSIFIED` need the DAG of their domain.
4. Missed hours of weather are not caught up by themselves:
   `just backfill ry09_weather_enrichment <from> <to>`, then `ry13` with *Days to compute again*.

## A partner is silent

The sentinel mails *files from … * after some hours. The other partners are not held up, and the figures are computed from
what is there.

1. Is it us? `ry01` tests the login. In the last run of `ry04_receiving__<partner>`, `wait_for_files` says what it has seen. Files
   without their `.done` marker, or still called `.part`, are not finished uploads.
2. If the server is reachable and empty, it is them. Call.
3. **When they are back**, do nothing. Everything arrives at once, the affected days are computed again, and dashboards follow
   within minutes. Yards that only this partner reports show no traffic until then.

Wagon movements that are more than seven days late are refused at first (`LATE_BEYOND_WINDOW`). After such a long silence, run
`ry16` for the days of the silence, domain `wagon_events`, mode `rebuild_silver`: it takes them all.

## A partner has changed its format

The sentinel mails that many files, records or messages of one source cannot be used.

| Seen | Meaning |
|---|---|
| `ops.quarantine_file` is filling up with the same reason | The files are different as a whole |
| `bronze.*_rejects` is filling up: `just sql "SELECT reason_code, detail, count(*) FROM lake.bronze.wagon_events_rejects GROUP BY 1, 2"` | A field is different |
| *unknown schema version* in the topic `train-running.dlq` | The train describer has a new version of its messages |

Additional fields are no problem, they are ignored. For everything else:

1. Save an example in `contracts/samples` and describe it in `contracts/`.
2. Teach the parser. New message versions are translated into the newest one, in one place: `TrainRunningMessage.upcast`.
3. `just build`. Then set the refused files back to `CLASSIFIED` (see [Refused files](alarms.md#refused-files)). For messages
   from Kafka: `DELETE FROM ops.watermarks WHERE pipeline = 'ry11_train_running'` reads the topic again. Nothing is doubled.

## A storm

Many trains are late and `ry11` sends more mails than usual. Nothing is broken. On the *Network* dashboard, the share of delays
in bad weather shows how much of it is the weather. If that share is missing, the weather of these hours was not loaded: see
step 4 above.

## The machine is out of memory

Containers disappear, jobs end with exit code 137. In this order:

1. `docker stats --no-stream`: is it us? A stack from `just scenario`, `just chaos` or `just volume` that has failed is still
   there on purpose. `docker compose ls` lists it, and `docker compose -p <name> down --volumes` removes it.
2. `just down`, then `just up` instead of `just up-all`: 1.5 GB less.
3. Only one Spark job at a time: in Airflow, *Admin → Pools*, set `spark_jobs` to 1.

[How much memory is normal](../performance.md)
