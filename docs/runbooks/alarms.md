# Runbook: a mail has arrived

All mails go to `ALERT_EMAIL`. On your machine they end in Mailpit, <http://localhost:8025>. Each kind of mail has one sender,
and most of them need nothing from you.

| Subject | From | How urgent | What to do |
|---|---|---|---|
| *N of 8 signals DOWN: …* | `ry01` | Now, if it comes twice | [A service is down](outages.md#a-service-is-down) |
| *ry… failed* | any DAG | Today | [A run has failed](#a-run-has-failed) |
| *ry… is late* | `ry12`, `ry13` | Today | [A run is late](#a-run-is-late) |
| *ALARM: …* | `ry15` | Now | [An alarm of the sentinel](#an-alarm-of-the-sentinel) |
| *Data quality: …* | `ry15` | This week | The same table. It is a warning, once a day |
| *N files refused: …* | `ry05` to `ry08` | None | [Refused files](#refused-files) |
| *N trains with a sudden delay* | `ry11` | For the dispatchers | Nothing is broken here |
| *N more wagons at risk* | `ry14` | For the dispatchers | Nothing is broken here |
| *Reprocessing …* | `ry16` | None | The result of what you have ordered. `rejected` and `failed` have changed nothing |

## A run has failed

It has tried for some minutes: simple tasks five times with growing pauses, Spark jobs four times. So whatever it is, it did
not go away by itself.

1. The mail says what the failure means for others.
2. Open the run in Airflow. The first red task is the cause, `upstream_failed` tasks are only its victims.
3. Look at the end of its log.

| The log says | Meaning | Then |
|---|---|---|
| `Connection refused`, `timed out`, `could not translate host name` | A service was away for longer than the retries last | Trigger `ry01_signal_check`. When it is green, clear the red task |
| `exit code 20`: *data quality checks failed* | The data contradicts itself. Nothing was published | `SELECT * FROM ops.dq_results WHERE NOT passed ORDER BY checked_at DESC`. Find the cause first: clearing gives the same result |
| `exit code 30`: *the input breaks its contract* | The work list itself is broken, not a single file | Clear the run from its first task |
| `exit code 137` | The container needed more memory than it may have | Fewer days at once, or raise `mem_limit` in `task_groups/ingest.py` |
| anything else | A bug | The stack trace names the line. Everything can be repeated, so experiment |

**Clearing is always safe.** Every task writes the same result when it runs again. That is tested: each Spark job runs twice
in its tests, and `just chaos` kills them in the middle of their work.

**Files are never lost.** What a failed run has not finished stays `RECEIVED` or `CLASSIFIED` in `ops.file_registry`, and the
next run takes it. If no new file is expected, trigger the DAG yourself.

## A run is late

It was due 90 minutes ago and goes on. Usually it is waiting, not working.

1. In Airflow, are its tasks `queued` or `scheduled`? Then the pool is full: *Admin → Pools*, `spark_jobs`. Something else is
   using both places, often a large reprocessing (`ry16`) or a backfill.
2. Is a task `running` for more than ten minutes? `docker stats` shows whether its container works. If not, mark the task as
   failed. It is repeated.

## An alarm of the sentinel

`ry15` asks questions about the data itself. The table in the mail has one line per finding, and
`SELECT * FROM mart.dq_scorecard ORDER BY checked_at DESC` has them all.

| Kind | Meaning | Then |
|---|---|---|
| `freshness`, a table | Nothing new for too long | Is the DAG that fills it red, paused or waiting? If everything is green, the source sends nothing |
| `freshness`, *files from …* | One partner is silent, although the others report | [A partner is silent](outages.md#a-partner-is-silent) |
| `volume` | Far more or fewer wagons or trains than on this weekday | A holiday? Then nothing. Otherwise look for a partner whose files are missing or came twice under new names |
| `quarantine` | Many files, records or messages of one source cannot be used | [A partner has changed its format](outages.md#a-partner-has-changed-its-format) |
| `quality` | A check of a table fails, and nobody has repaired it | As for `exit code 20` above |
| `runs` | A run has been open for hours | As for a late run |
| *could not be done* | The sentinel cannot see | Look at the red `check_*` task of `ry15` |

The same alarm comes again after twelve hours, until its cause is gone. If the expectation is wrong and not the data, change
`airflow/dags/config/slos.yaml`. On a machine that only plays scenarios, nothing new arrives after them: pause `ry15` if that
bothers you.

## Refused files

A partner has sent something that nobody can read: cut off, in the wrong encoding, or empty. The mail names file and reason.
The rest of the delivery has gone through.

- Forward the mail to the partner. The corrected file comes under any name, and goes its normal way.
- The original is in `s3://railyard-landing/quarantine/`, for 30 days. `ops.quarantine_file` has the details.
- **We were wrong,** and the file is fine? Correct the parser, then
  `UPDATE ops.file_registry SET status = 'CLASSIFIED' WHERE sha256 = '…'` and trigger the DAG of its domain. If the file has no
  domain in this table, nobody knew what it was: set `RECEIVED` and trigger `ry05`.
