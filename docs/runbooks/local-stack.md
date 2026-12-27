# Runbook: local stack

For everything that has to do with starting and stopping. [A mail has arrived](alarms.md) and [something is away](outages.md)
have pages of their own.

## Where things are

| What | Address | Login |
|---|---|---|
| Airflow | <http://localhost:8080> | `admin`, `AIRFLOW_ADMIN_PASSWORD` in `.env` |
| Dashboards (Grafana, only with `just up-all`) | <http://localhost:3000> | `admin`, `GRAFANA_ADMIN_PASSWORD` |
| Lineage (Marquez, only with `just up-all`) | <http://localhost:3001> | none |
| Alert mails (Mailpit) | <http://localhost:8025> | none |
| Warehouse (Postgres) | `localhost:15432/warehouse` | `warehouse`, `WAREHOUSE_PASSWORD` |
| Object store (S3) | <http://localhost:8333> | `S3_ACCESS_KEY`, `S3_SECRET_KEY` |
| FTP / SFTP | `localhost:2121` / `localhost:2222` | users in `compose.yaml`, passwords in `.env` |

Ports listen on 127.0.0.1 only. Change them in `.env`.

## Something is wrong

1. `just ps` shows what is not healthy, `just logs <service>` shows why.
2. In Airflow, open the latest `ry01_signal_check` run. A red `check_*` task names the system that is down.
3. Is a DAG missing? Look for import errors in the Airflow UI, or run `just test-py`.

**What has happened in a run?** Open the task in Airflow and its log. The first lines of a job name its parameters, the last one
says how much it has read, written and refused, and in between is one line for every table, with the time it took. `WARN` means
that something was left out, with the reason. In numbers: `SELECT * FROM ops.job_runs ORDER BY finished_at DESC`.

**Logs for a log collector?** Set `RAILYARD_LOG_FORMAT=json` in `.env`, then `just up`. Every line of a job then has the id of its
run (`dag/run/task/try`). The logs of the other services: `just logs <service>`.

| Symptom | Cause and fix |
|---|---|
| `run "just init" first` | There is no `.env`. Run `just init` |
| `port is already allocated` | Change the port in `.env`, then `just up` |
| Password errors after editing `.env` | Databases keep the password they were created with. Restore it, or `just reset` (**deletes all data**) |
| `kafka` is DOWN | You started without the `streaming` profile. Use `just up`, or set `RAILYARD_STREAMING_ENABLED=false` |
| Certificate errors (`UnknownIssuer`, `unable to get local issuer certificate`) in uv, git, pip or Gradle | See *Antivirus HTTPS scanning* below |
| Docker disappears about 5 minutes after Rancher Desktop starts | See *Antivirus HTTPS scanning* below |
| `ry03` fails: *the simulation failed: …* | The message names the target. Check it with `ry01`, then trigger again. Without the `streaming` profile, remove `kafka` from the targets |
| Files stay `RECEIVED` or `CLASSIFIED` in `ops.file_registry` | The DAG that should take them has failed. Fix the cause and trigger it: `ry05` for `RECEIVED`, `ry06` to `ry08` for `CLASSIFIED`. Nothing is lost and nothing is loaded twice |
| `ry10` or `ry11` read the same again and again | Something behind the reading fails, so the watermark stays. Look at the red task, not at the first one |
| `ry10`: *this looks like a broken source* | More than a fifth of the wagons are missing in the legacy database. Nothing was deleted. Check the database |
| You want to read everything again | `DELETE FROM ops.watermarks WHERE pipeline = '...'`. Nothing is doubled |
| A Spark task fails with *there are no locations yet* | Trigger `ry02_reference_data` first |
| A `dq` task is red | `SELECT * FROM ops.dq_results WHERE NOT passed ORDER BY checked_at DESC`. The data is in silver, but consumers were not told |
| An `audit` task is red | Nothing wrong was published, dashboards show the last good figures. The task names the check. The draft is still there: `SELECT * FROM lake.gold.<table>.refs` shows its name, `lake.gold.<table>.branch_<name>` its rows |
| `publish` fails: *not an ancestor* | Something else has changed the table since the draft was made. Clear the run from its first job |
| `ry14` always skips itself | No loaded wagon is on its way at this moment. Simulated days are in the past: use *Moment of the forecast*, or `just live` |
| `load_consignments` fails: *relation "tms.consignment" does not exist* | Your legacy database is older than Phase 5. Play any scenario once (`ry03`), which creates what is missing |
| `ry11`: *the broker has lost messages* | Kafka has started with an older disk. New messages now get offsets that old ones had, so nobody can tell them apart. Create the topic again, which gives it a new id: `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic train-running.v1`, then `docker compose --profile streaming up kafka-init`. Ask the sender to repeat what came since the loss, for simulated days with `ry03` |
| `ry16`: *has changed in the meantime* | Another DAG has written to the table while the past was worked out. Run it again |
| `ry16` undo: *has been written since*, or *has expired* | The old state would undo the work of others, or is older than seven days. Reprocess the days again instead |
| `ry18` skips itself | There were no figures for a week, so there is nothing to report. For simulated days, use *Report of this working day* |
| A partner says a report is missing | `SELECT * FROM ops.delivery_ledger WHERE partner = '...'` says what was sent and where. To send it again, delete its row and run `ry18` for that day |
| Dashboards show nothing | *Yard* and *Network* open on the days of the default scenario. Choose your days at the top right |
| Dashboards show wrong or old figures, gold is right | They are copies. Trigger `ry12` or `ry13` with *Days to compute again* |
| An alarm of `ry15` every twelve hours | It is still true. Repair the cause, or correct the expectation in `airflow/dags/config/slos.yaml`. After a simulated scenario nothing new arrives, so the data gets old: pause `ry15` if that bothers you |
| `run "just init" again` | A new version needs new passwords. `just init` adds them and leaves the others alone |
| `marquez` does not start: *password authentication failed* | Its database is older than its password. It only holds the lineage, which fills up again: `docker compose --profile lineage rm -sf marquez-db`, `docker volume rm railyard_marquez-db`, `just up-all` |
| A job fails with exit code 137 | The container ran out of memory: raise `mem_limit` in `task_groups/ingest.py`, or give WSL more memory |
| `lake-check` fails on a stack you have played with | It expects only the golden scenario for its days. `just scenario` and `just chaos` bring their own stack. For `just e2e`: `just reset` (**deletes all data**), `just up` |
| `just scenario`, `chaos` or `volume` has failed | Its stack is still there: `docker compose -p railyard-<name> logs <service>`. The next attempt starts with an empty one. To remove it: `docker compose -p railyard-<name> down --volumes` |
| `just scan` is red, and nobody has changed anything | Somebody has found a hole in something we use. If there is a new version, take it. If it cannot hurt us, write down why in `.trivyignore.yaml`, with a date |
| `just scan` cannot download its database | See *Antivirus HTTPS scanning* below |
| `theGoldenScenarioIsStillTheSame` fails | The simulator's output changed. If you meant it: `just golden`, and commit the new checksums |
| Gradle: `Timeout waiting to lock journal cache` | Another Gradle container is still running. Wait for it, or find it with `docker ps` |
| SFTP `Server 'sftp' not found in known_hosts` | The `sftp` container has not published its host key yet. Run `docker compose up -d --wait` |

## Antivirus HTTPS scanning

Norton (Web/Mail Shield) and similar products re-sign HTTPS traffic with their own certificate. Windows trusts it, but
tools with their own certificate list refuse it, and so does everything inside containers. Never answer this by
switching certificate verification off.

| Affected | Effect | Fix |
|---|---|---|
| Rancher Desktop | Its Kubernetes check on `127.0.0.1:6443` fails, and after 5 minutes it shuts Docker down | Exclude `127.0.0.1` from the scanning, or switch Kubernetes off in Rancher Desktop. Railyard does not need it |
| Image builds, Gradle in a container | Downloads fail unless they are already cached | Exclude the package hosts, or turn HTTPS scanning off in the antivirus |
| `just scan` | The list of known holes cannot be downloaded | Export the certificate of the antivirus as a PEM file, and set `TOOLS_CA_FILE=C:/path/to/it.pem` in `.env` |
| `uv` on Windows | `UnknownIssuer` | `uv --system-certs` |
| Git on Windows | `unable to get local issuer certificate` | `git config --global http.sslBackend schannel` |

To check, look at who issued a certificate:

```
openssl s_client -connect pypi.org:443 </dev/null | openssl x509 -noout -issuer
```
