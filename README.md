# Railyard

A rail freight data platform that runs on your machine. It pulls timetables, wagon movements and delay reports from
FTP, SFTP, Kafka, a database and HTTP APIs, and routes them through a lakehouse the way a rail yard sorts wagons.

**Stack:** Airflow 3 · Java 21 · Scala 2.13 on Spark 4.1 · Apache Iceberg · PostgreSQL · Docker Compose

**Status:** Phases 0 to 3 of the [plan](docs/PLAN.md) work: the stack, a simulator that produces the feeds, and eleven DAGs
that bring them from FTP, SFTP, Kafka, a database and an HTTP API into silver tables. The business marts come next.

## Quick start

You need Docker with Compose (Docker Desktop or Rancher Desktop), Python 3, and `just`:

```
uv tool install rust-just
just up
```

`just up` creates `.env` with random passwords, builds the images, starts the stack and waits until it is healthy.
Then open Airflow at <http://localhost:8080>. The user is `admin`; the password is `AIRFLOW_ADMIN_PASSWORD` in `.env`.

## Try it

1. In Airflow, trigger `ry03_scenario_dispatcher` and keep the default values. It publishes three simulated days: 180
   trains, 26,000 wagon events and a clock change, with the mistakes that real partners make.
2. Trigger `ry02_reference_data`. It loads the master data from FTP into the warehouse. Trigger it again: nothing is new,
   so it stops early.
3. Trigger the three `ry04_receiving__*` DAGs, or wait: they run every 10 to 60 minutes. Everything else follows by
   itself. `ry05` sorts the files, and `ry06` to `ry08` load timetables, wagon events and delay reports. It takes about
   four minutes, mostly for starting Spark containers.
4. Trigger `ry10_wagon_fleet_scd2` for the history of the fleet and `ry11_train_running_stream` for the messages from Kafka,
   or wait for their next hour or ten minutes.
5. See what came out: `ops.file_registry` and `ops.job_runs` in the warehouse, broken files in the mails, and the silver
   tables with `just sql`. The [runbook](docs/runbooks/local-stack.md) has the addresses.

## Everyday commands

| Command | Does |
|---|---|
| `just test` | All tests, with the 95 % coverage gates |
| `just e2e` | End-to-end tests against the running stack |
| `just sim --scenario=storm` | Publish a scenario from the command line |
| `just live --speed=60` | Play a scenario that starts today, an hour per minute |
| `just backfill <dag> <from> <to>` | Load past intervals, for example of `ry09_weather_enrichment` |
| `just sql "SELECT ..."` | Query the lake, for example `lake.silver.wagon_event` |
| `just lint` / `just fmt` | Check / fix style and types |
| `just logs <service>` | Follow logs |
| `just down` / `just reset` | Stop, keeping / **deleting** the data |

## Find your way

| Path | Content |
|---|---|
| `airflow/dags` | DAGs. They only wire tasks together |
| `airflow/src/railyard_airflow` | The logic behind the DAGs |
| `jvm` | Java and Scala modules, Spark image, database migrations |
| `contracts` | What every feed looks like, with samples |
| `sim` | The simulated network, the scenarios and the fault rates |
| `data/golden` | Checksums of the golden scenario |
| `e2e` | Tests that drive the running stack through its public APIs |
| `infra` | Configuration of the services |
| `spikes` | Proofs of the risky integrations, with results |
| `docs/adr` | Why things are the way they are |
| `docs/runbooks` | What to do when something breaks |
