# Railyard

A rail freight data platform that runs on your machine. It pulls timetables, wagon movements and delay reports from
FTP, SFTP, Kafka, a database and HTTP APIs, and routes them through a lakehouse the way a rail yard sorts wagons.

**Stack:** Airflow 3 · Java 21 · Scala 2.13 on Spark 4.1 · Apache Iceberg · PostgreSQL · Docker Compose

**Version:** 1.0.1. The [changelog](CHANGELOG.md) says what is in it, and the [plan](docs/PLAN.md) why it is built this way.

A simulator produces the feeds, and eighteen DAGs bring them from FTP, SFTP, Kafka, a database and an HTTP API to
audited results: how long wagons wait in the yards, which trains were late and why, and when each wagon will arrive.
Partners get reports, the past can be corrected, and the platform cleans up after itself. A nightly workflow plays
storms and partner outages, kills services in the middle of their work, and compares the result with what the simulator
knows. All of it runs on your machine too.

## Quick start

You need Docker with Compose (Docker Desktop or Rancher Desktop), Python 3, and `just`:

```
uv tool install rust-just
just up
```

`just up` creates `.env` with random passwords, builds the images, starts the stack and waits until it is healthy.
Then open Airflow at <http://localhost:8080>. The user is `admin`; the password is `AIRFLOW_ADMIN_PASSWORD` in `.env`.

## A walk through the yard

Half an hour, most of it waiting for Spark. Start with `just up-all` instead of `just up` if you want to see the dashboards.

### 1. Let the partners send something

In Airflow, trigger `ry03_scenario_dispatcher` and keep the default values. That is three simulated days with 180 trains,
26,396 wagon movements and a clock change, with the mistakes that real partners make. Then trigger `ry02_reference_data`, which
loads the master data: places, codes, wagon types.

### 2. Watch the files being sorted

Trigger the three `ry04_receiving__*` DAGs, or wait: they run every 10 to 60 minutes. From here on nobody has to do anything.
Finished files are fetched, `ry05_hump_router` looks *into* each one to find out what it is, and `ry06` to `ry08` load timetables,
wagon movements and delay reports. After about five minutes, the books are closed:

```
docker compose exec warehouse-postgres psql -U warehouse -c "SELECT status, count(*) FROM ops.file_registry GROUP BY 1"

   status    | count
-------------+-------
 PARSED      |   408
 QUARANTINED |    11
```

Eleven files were broken on purpose: cut off, in the wrong encoding, or empty. The partners were told, in the mails at
<http://localhost:8025>. The corrected files are among the 408.

### 3. Ask how it went

`ry12_yard_dwell_mart` and `ry13_delay_attribution_otp` have started by themselves. Trigger `ry11_train_running_stream` if you do
not want to wait ten minutes for the messages from Kafka. In Grafana (<http://localhost:3000>) or in the schema `mart`:

- **Were the trains on time?** 132 of 170 arrivals were at most five minutes late. Two trains were cancelled, and eight were still
  on their way at the end.
- **Whose fault was it?** Of about 1,300 minutes, rolling stock caused 560 and the infrastructure 510. That includes what
  delays did to other trains: `62007` waited twelve minutes at Stara Wólka for wagons of a train that had broken down.
- **How long do wagons wait?** Half of them less than four hours in Eastfield, but five in Stara Wólka.

### 4. Look ahead

Trigger `ry10_wagon_fleet_scd2`, which also brings the consignment notes, and then `ry14_wagon_eta_planner` with *Moment of the
forecast* `2026-03-28T10:00:00Z`. It forecasts 1,032 loaded wagons as if it were that Saturday morning. 380 are at risk, nearly
all because their trains are full.

### 5. Make a mistake, and take it back

Retire the code of Quarry Hill, as somebody might do in the master data:

```
docker compose exec warehouse-postgres psql -U warehouse -c "UPDATE ref.location_xref SET active = false WHERE code = 'XA10130'"
```

Trigger `ry16_reprocessing_controller` for `2026-03-27` and keep *Only show what would change*. The mail says how many movements
would disappear. Run it again without that: a day that loses more than 5 % of its rows is not plausible, so it refuses. Repair
the code (`active = true`), and the same order reports that nothing would change. The page of the DAG describes how to publish a
change and how to undo it.

### 6. Break something

```
docker compose kill ftp
```

Trigger `ry01_signal_check`: a red square, and a mail. `docker compose start ftp`, and the next run is green. What happens in
less friendly moments is what `just chaos` plays, on a stack of its own.

### 7. Send the reports

Trigger `ry18_partner_outbound` with the day `2026-03-30`. Three partners get a ZIP file with the movements of their own wagons.
Trigger it again: nothing is sent twice.

**When something does not look like this,** start with [the local stack](docs/runbooks/local-stack.md).

## Everyday commands

| Command | Does |
|---|---|
| `just test` | All tests, with the 95 % coverage gates |
| `just up-all` | The stack with dashboards (Grafana) and lineage (Marquez), about 1.5 GB more |
| `just e2e` / `just e2e-all` | End-to-end tests against the running stack / against one from `up-all` |
| `just scenario storm` | Play a scenario on a stack of its own and judge the result: `storm`, `partner_outage`, `schema_drift` |
| `just chaos` / `just volume` | Kill services in the middle of their work / ten times the wagons, each on a stack of its own |
| `just mutation` / `just scan` | Would the tests notice a mistake? / known holes in our images |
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
| `CHANGELOG.md` | What has changed from version to version |
| `docs/adr` | Why things are the way they are |
| `docs/runbooks` | What to do when [a mail has arrived](docs/runbooks/alarms.md), [something is away](docs/runbooks/outages.md) or [the stack does not start](docs/runbooks/local-stack.md) |
| `docs/performance.md` | How long everything takes, and how much memory |
| `docs/security.md` | What is protected, and what has to change before others may use it |
