# Railyard

A rail freight data platform that runs on your machine. It pulls timetables, wagon movements and delay reports from
FTP, SFTP, Kafka, a database and HTTP APIs, and routes them through a lakehouse the way a rail yard sorts wagons.

**Stack:** Airflow 3 · Java 21 · Scala 2.13 on Spark 4.1 · Apache Iceberg · PostgreSQL · Docker Compose

**Status:** Phase 0 (foundations) of the [plan](docs/PLAN.md). The stack, the quality gates and the first DAG work.
The simulator and the data pipelines come next.

## Quick start

You need Docker with Compose (Docker Desktop or Rancher Desktop), Python 3, and `just`:

```
uv tool install rust-just
just up
```

`just up` creates `.env` with random passwords, builds the images, starts the stack and waits until it is healthy.
Then open Airflow at <http://localhost:8080>. The user is `admin`; the password is `AIRFLOW_ADMIN_PASSWORD` in `.env`.

## Everyday commands

| Command | Does |
|---|---|
| `just test` | All tests, with the 95 % coverage gates |
| `just e2e` | End-to-end tests against the running stack |
| `just lint` / `just fmt` | Check / fix style and types |
| `just logs <service>` | Follow logs |
| `just down` / `just reset` | Stop, keeping / **deleting** the data |

## Find your way

| Path | Content |
|---|---|
| `airflow/dags` | DAGs. They only wire tasks together |
| `airflow/src/railyard_airflow` | The logic behind the DAGs |
| `jvm` | Java and Scala modules, Spark image, database migrations |
| `e2e` | Tests that drive the running stack through its public APIs |
| `infra` | Configuration of the services |
| `spikes` | Proofs of the risky integrations, with results |
| `docs/adr` | Why things are the way they are |
| `docs/runbooks` | What to do when something breaks |
