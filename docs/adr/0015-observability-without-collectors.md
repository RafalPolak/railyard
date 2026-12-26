# 0015. Metrics by OpenTelemetry, lineage from the job contract, results straight from the warehouse

**Status:** accepted, 2026-12-26 (Phase 4). Replaces the StatsD path and both OpenLineage integrations of the first plan.

## Context
The plan was Airflow → StatsD → statsd-exporter → Prometheus, and lineage from Airflow's OpenLineage provider together with
the Spark listener.

- StatsD and the provider need Python packages that the Airflow image does not have, and StatsD needs a service in between
  that translates names.
- The provider cannot look into a container, and all our data is moved in containers.
- The Spark listener (1.56.0) was tried. It supports many Iceberg catalogs, but not the JDBC catalog that we use (ADR-0003):
  it reported jobs without any tables. It also turns every statement into a job of its own, and the name of the audit branch
  (ADR-0008) is part of that job's name, so every run would have added new jobs.

## Decision
- **Metrics.** Airflow already contains the OpenTelemetry exporter, and Prometheus can receive OTLP. Airflow sends its metrics
  directly to Prometheus: no exporter, no collector, no mapping of names.
- **Lineage.** A job knows which tables it reads and writes. It says so in its result line (`inputs`, `outputs`, see ADR-0007),
  and `RailyardJobOperator` passes that on to Marquez as OpenLineage events. One task is one job, its DAG run is its parent.
- **Results of jobs** are not metrics. Rows, durations and data quality are in the warehouse (`ops.job_runs`, `ops.dq_results`,
  `mart.dq_scorecard`), where Grafana reads them with an account that can do nothing else.
- Dashboards and lineage are optional (`just up-all`). Without them nothing is sent anywhere, and trouble with Marquez is a
  warning in the log, never a failed task.

## Consequences
- One service less, no new Python packages, and job containers do not need to reach Marquez.
- What a job has read and written is also in `ops.job_runs`, with or without Marquez.
- Lineage ends at tables. There is none for columns, which the listener would have given us with another catalog.
- Every Airflow process reports its metrics for itself. Counters of short-lived task processes are therefore not reliable; the
  dashboards use only gauges from the scheduler, and count jobs in the warehouse.
- Steps that move no data (listing files, mails) do not appear in the lineage.
