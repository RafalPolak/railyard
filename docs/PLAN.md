# Railyard — Rail Freight Data Platform

## Architecture & Delivery Plan

| | |
|---|---|
| **Status** | Version 1.0.1 of 2026-12-31, see the [changelog](../CHANGELOG.md). Accepted on 2026-12-24 with the defaults of §17. All phases are implemented; what they changed is marked *(Phase 0)* to *(Phase 6)*, and what a review of everything changed afterwards is marked *(review)*. [What was planned and not built](#19-what-was-planned-and-not-built) |
| **Date** | 2026-12-18 |
| **Scope** | Batch and micro-batch data platform for rail freight data (timetables, wagon movements, train running, delays) |
| **Stack** | Apache Airflow 3.4 · Java 21 · Scala 2.13 / Apache Spark 4.1 · Apache Iceberg · FTP/SFTP · Kafka · PostgreSQL · Docker Compose |
| **Quality bar** | ≥ 95 % line **and** branch coverage per module (Python, Java, Scala), enforced in CI |

---

## Table of contents

1. [Goals, non-goals, success criteria](#1-goals-non-goals-success-criteria)
2. [The rail yard as the design metaphor](#2-the-rail-yard-as-the-design-metaphor)
3. [Domain primer](#3-domain-primer)
4. [Architecture](#4-architecture)
5. [Sources, ingestion and the simulator](#5-sources-ingestion-and-the-simulator)
6. [Storage and data model](#6-storage-and-data-model)
7. [Processing layer (JVM)](#7-processing-layer-jvm)
8. [Orchestration layer (Airflow)](#8-orchestration-layer-airflow)
9. [DAG catalog (18 DAGs, simple to expert)](#9-dag-catalog-18-dags-simple-to-expert)
10. [Cross-cutting concerns](#10-cross-cutting-concerns)
11. [Testing strategy and the 95 % coverage gate](#11-testing-strategy-and-the-95--coverage-gate)
12. [Docker Compose design](#12-docker-compose-design)
13. [Repository layout](#13-repository-layout)
14. [Developer workflow and CI/CD](#14-developer-workflow-and-cicd)
15. [Delivery roadmap](#15-delivery-roadmap)
16. [Risks and mitigations](#16-risks-and-mitigations)
17. [Decisions needed (with recommended defaults)](#17-decisions-needed-with-recommended-defaults)
18. [What a review of everything has changed](#18-what-a-review-of-everything-has-changed)
19. [What was planned and not built](#19-what-was-planned-and-not-built)
20. [Appendix A: pattern catalog](#appendix-a-pattern-catalog)
21. [Appendix B: glossary](#appendix-b-glossary)

---

## 1. Goals, non-goals, success criteria

### Goals

1. A complete, **locally runnable** rail freight data platform: one `just up` starts everything in Docker Compose.
2. Ingest from **FTP** (primary) and from **SFTP, Kafka, a legacy relational database and HTTP APIs**.
3. Process with **Java** (domain model, parsers, CLI tools, simulator) and **Scala on Spark** (transformations, marts, route planning).
4. Orchestrate with **Airflow 3** through **18 DAGs** (the minimum asked was 10) that build up from basic to expert. Each DAG demonstrates specific Airflow features and data-engineering patterns.
5. Be **reproducible and testable**. A deterministic, seeded simulator produces realistic feeds plus a *ground truth*, so end-to-end tests can check the business outputs as well as "did it run".
6. Be **production-shaped**. Every local choice has a direct production counterpart: DockerOperator to KubernetesPodOperator, SeaweedFS to S3, JDBC catalog to REST catalog, Compose to Helm.

### Non-goals (v1)

- No safety-critical or real-time train control functionality.
- No HA production deployment (Compose only, with notes on Kubernetes).
- No machine-learning ETA model. ETA is algorithmic (Connection Scan Algorithm); ML is a stretch goal.
- No custom UI beyond Airflow, Grafana and Marquez. A read API is a stretch goal.

### Success criteria (measurable)

| # | Criterion | How it is verified | Result *(Phase 6)* |
|---|---|---|---|
| S1 | `just up` reaches all-healthy in < 5 min. The core profile uses ≤ 8 GB RAM | `just volume` measures the memory of all services | 40 to 89 seconds once the images are there. 3.1 GB with Kafka and work to do, see [performance](performance.md) |
| S2 | All 18 DAGs pass the integrity rules (§8.5) and parse in < 200 ms each | `tests/dags/test_integrity.py` | Every commit |
| S3 | ≥ 95 % line + branch coverage for **each** module | CI gates (§11.3) | 97 to 100 % |
| S4 | A 3-day golden scenario runs landing → gold, and the marts match simulator ground truth within tolerance | `e2e/golden` | So do the storm, the partner outage and the schema drift (`e2e/scenarios`) |
| S5 | Every task is idempotent: re-running the same interval gives identical table state | The test harness runs every Spark job twice (§10.1) | All 27 jobs |
| S6 | Injected faults are handled correctly: quarantine, retry, skip or alert, as §10.4 specifies | `e2e/chaos`: the worst fault profile and seven outages | The lake matches the truth afterwards |

---

## 2. The rail yard as the design metaphor

A classification (marshalling) yard receives mixed trains, inspects every wagon, pushes them over a **hump** and lets gravity sort them onto **classification tracks** by destination. It then assembles outbound trains in the **departure yard**. Damaged wagons are set aside on the **rip track**. That is almost exactly what this platform does with files and records. We use the metaphor as the **naming convention**, so the architecture can be read from the names alone.

| Rail yard | Platform concept | Implementation |
|---|---|---|
| Receiving (arrival) tracks | Landing zone per source | `ry04_receiving__<source>` DAGs → `s3://railyard-landing/inbox/` |
| Waybill | File manifest: provenance + checksum | `manifest.json` per file + `ops.file_registry` |
| Car inspection | Contract / schema validation | `ingest-cli validate` |
| Hump | Content-based router | `ry05_hump_router` (`@task.branch`) |
| Classification tracks | Domain queues | Assets `landing.timetables`, `landing.wagon_events`, … |
| Rip track (bad-order track) | Quarantine / dead-letter | `s3://railyard-landing/quarantine/` + `*_rejects` tables |
| Retarders | Back-pressure / rate limiting | Airflow pools, `max_active_tis_per_dagrun` |
| Interlocking | Prevent conflicting moves | `max_active_runs=1`, Iceberg optimistic concurrency |
| Signals | Wait conditions | Deferrable sensors / triggers, asset watchers |
| Yardmaster | Orchestrator | Airflow scheduler + dag-processor |
| Consist (a train) | One batch / data interval | One DAG run |
| Departure yard | Publish to consumers | Write-Audit-Publish fast-forward, mart export, outbound delivery |
| Shunting | Reprocessing | `ry16_reprocessing_controller` |
| Track maintenance | Compaction / retention | `ry17_lakehouse_maintenance` |

**Naming rules.** DAG ids are `ryNN_<name>`. Task ids are verb phrases (`parse_to_bronze`). Assets are named `<zone>.<domain>[.<entity>]`; an asset names a domain dataset, which may span several tables, and its URI points at the primary table. Iceberg namespaces are `bronze`, `silver`, `gold`, `audit`. Postgres schemas are `ops`, `ref`, `mart`.

---

## 3. Domain primer

### 3.1 Core entities and identifiers

| Entity | Identifier | Notes |
|---|---|---|
| **Wagon** | UIC 12-digit wagon number, e.g. `21 81 2471 217-3` | The last digit is a Luhn-style self-check digit. Multiply the first 11 digits alternately by 2,1,2,1… from the left, add up the *digits* of the products, then check digit = `(10 − sum mod 10) mod 10`. Worked example: sum 37 → check digit 3. |
| **Location** | Several code systems. TAF TSI: country + 5-digit primary location code. GB CIF: TIPLOC. ERA RINF: operational point ID | We hold a **crosswalk** (`ref.location_xref`) that maps every external code to one surrogate `location_id`. Unmapped codes are a data-quality finding. |
| **Train** | Operational train number, **unique per day only** | Natural key = `(train_number, origin_departure_date)`, exposed as `train_uid`. Reusing a number on another day is a classic bug source. |
| **Schedule / path** | `(train_uid, valid_from, stp_indicator)` | Ordered stops, days-run bitmap (`1111100`), validity window and STP overlay semantics (P/O/N/C). |
| **Wagon event** | `(wagon_no, event_type, location_id, event_ts)` | Yard arrival, inspection, humped, classified (track), assembled (train), departed, released, delivered, bad-order. |
| **Train running event** | `(train_uid, location_id, event_type, event_ts)` | Arrival / departure / pass with planned vs actual time. Delay = actual − planned. |
| **Delay report** | `(train_uid, location_id, cause_seq, version)` | Minutes, cause code (scheme inspired by UIC leaflet 450-2, grouped by responsibility: infrastructure, operations, rolling stock, external, secondary/knock-on), responsible party (IM/RU). Can be **restated** for several days while attribution is disputed. |

### 3.2 Feeds (standards-inspired, synthetic by default)

Real freight movement data is proprietary, so every feed is produced by the **simulator** (§5.3). Formats are modelled on real standards, so the parsing problems are real too.

| Feed | Format | Transport | Cadence | Producer (fictional) |
|---|---|---|---|---|
| Reference data (locations, crosswalk, wagon types, RUs, delay codes) | CSV (UTF-8) | FTP `/ref/` (registry account) | monthly + ad hoc | Network registry |
| Timetables | **CIF-inspired** fixed-width 80-column records (`HD`, `BS`, `BX`, `LO`, `LI`, `LT`, `ZZ`) | SFTP (IM account) | weekly full + daily updates | Infrastructure manager |
| Wagon movements (partner A) | **TAF TSI-inspired** XML (we define a subset XSD) | FTP partner A | hourly | Railway undertaking A |
| Wagon movements (partner B) | CSV with different column names, **ISO-8859-2**, CRLF | FTP partner B | every 15 min | Railway undertaking B |
| Delay reports + restatements | CSV | SFTP | daily (T+1), corrections up to T+7 | Infrastructure manager |
| Train running events | JSON, schema-versioned | Kafka `train-running.v1` | continuous | Train describer gateway |
| Wagon fleet master | Relational tables | Legacy TMS (Postgres) | changes continuously | Operator's legacy system |
| Weather | JSON REST | Open-Meteo (live) or WireMock (offline) | hourly | Public API |
| Operational points (optional) | SPARQL / JSON | ERA RINF knowledge graph (live) or snapshot fixture | monthly | Public registry |

**Optional real-data adapters** (off by default, behind configuration): Open-Meteo weather, ERA RINF operational points, Network Rail open data (CIF/JSON schedule, free registration needed). Never commit credentials. Tests always use recorded snapshots.

All simulated locations, companies and yards are **fictional**, e.g. "Northgate Yard" and "Eastfield Yard".

*(Phase 1)* `contracts/` describes every simulated feed in machine-readable form, with hand-written valid and invalid samples. The fleet master and the weather followed with their sources in Phase 3.

### 3.3 Domain pitfalls the design and tests target

| # | Pitfall | Handling |
|---|---|---|
| P1 | A train crosses midnight (dep 23:50, arr 00:20) | Day offset per stop in the parser; tests at stop level |
| P2 | DST transitions (non-existent or ambiguous local times) | Store UTC; convert with the location's zone ID; in a timetable only the origin departure is converted, later times are elapsed time from it (ADR-0011, *Phase 1*); the golden scenario spans 2026-03-29 (EU DST start) on purpose |
| P3 | Half-minute timings (CIF `H` suffix) | Store seconds, never minutes |
| P4 | STP overlays and cancellations | Resolve the effective schedule per date with precedence C > O/N > P |
| P5 | Train numbers reused daily | Composite `train_uid` |
| P6 | Duplicate wagon events from several reporters | Survivorship dedup: source priority + time tolerance |
| P7 | Late and out-of-order events (hours to days) | Event-time processing, recompute of affected partitions, lateness policy (§10.2) |
| P8 | Invalid UIC check digits (gate OCR errors) | **Record-level** quarantine; never fail the whole file over one wagon |
| P9 | Delay restatements | Bitemporal, versioned facts |
| P10 | Encoding, BOM, CRLF, truncated or partial FTP uploads | Declared encoding per source, completeness strategies (§5.1), contract validation |
| P11 | Clock skew between reporters | Tolerance windows; keep event time and received time separately |
| P12 | Incomplete location crosswalk | `UNRESOLVED_LOCATION` quarantine + data-stewardship report |

---

## 4. Architecture

### 4.1 Architectural principles

1. **Orchestrate, don't compute, in Airflow.** Airflow schedules work. Heavy compute runs in versioned JVM containers.
2. **Raw data is immutable and everything can be replayed.** Landed bytes are never modified, so any table can be rebuilt from them.
3. **Tasks are idempotent and deterministic**, keyed by data interval or as-of time. No wall-clock reads in business logic.
4. **Contracts at every boundary**: file schemas, message schemas, job CLI contract, table schemas.
5. **Quarantine at record level, fail loud at system level.** One bad wagon does not stop a train; a broken feed does.
6. **Pass references, not data** (claim check). XCom carries URIs, ids and counts, never payloads.
7. **Data-aware scheduling.** Assets link producers to consumers. No sensor chains or time-coupling.
8. **Functional core, imperative shell.** Transformations are pure functions; I/O stays at the edges (hexagonal architecture).
9. **Observable by default**: correlated logs, metrics, lineage and data-quality results for every run.
10. **Parity.** The same images run in unit-integration tests, Compose, CI and production.

### 4.2 System context

```mermaid
flowchart LR
    subgraph SRC["Sources (simulated by default)"]
        FTPA[("FTP - partner RU A")]
        FTPB[("FTP - partner RU B")]
        SFTP[("SFTP - infrastructure manager")]
        KAF[["Kafka - train-running.v1"]]
        TMS[("Legacy TMS - Postgres")]
        API[/"HTTP APIs - weather, RINF"/]
    end
    SIM["railyard-sim (synthetic network)"] --> FTPA & FTPB & SFTP & KAF & TMS
    subgraph PLAT["Railyard platform (docker compose)"]
        AF["Airflow 3: api-server, scheduler, dag-processor, triggerer"]
        PROXY["docker-socket-proxy"]
        JOBS["JVM job containers: ingest-cli, spark-jobs, planner"]
        S3[("SeaweedFS S3: landing, lake, outbound")]
        WH[("Warehouse Postgres: ops, ref, mart, Iceberg catalog")]
    end
    SRC --> AF
    AF --> PROXY --> JOBS
    JOBS --> S3
    JOBS --> WH
    AF --> WH
    WH --> GRAF["Grafana"]
    AF --> MAIL["Mailpit (alerts)"]
    AF -.-> LIN["Marquez (OpenLineage)"]
    AF -->|"outbound reports"| SFTP
```

### 4.3 Data zones (medallion)

```mermaid
flowchart LR
    R["remote file / message / row"] --> L["landing/inbox: raw, immutable, content-addressed"]
    L --> C["landing/{domain}: classified"]
    L --> Q["quarantine (rip track)"]
    C --> B["bronze: parsed, typed, ingestion metadata"]
    B --> Q
    B --> S["silver: conformed, deduped, keyed, UTC, SCD2"]
    S --> G["gold: business marts"]
    G --> M["mart (Postgres): serving for dashboards"]
```

| Zone | Content | Write mode | Retention |
|---|---|---|---|
| landing | Exact bytes as received, plus manifest | Write-once, content-addressed key | 90 days (configurable) |
| quarantine | Rejected files, with reason | Write-once | 30 days |
| bronze | One row per source record, typed, plus `_source`, `_file_sha256`, `_record_offset`, `_ingested_at`, `_schema_version` | Append, deduplicated on `(_file_sha256, _record_offset)` | 1 year |
| silver | Conformed entities and events on canonical keys | MERGE / dynamic partition overwrite | 3 years |
| gold | Marts and KPIs | Write-Audit-Publish | 3 years |
| mart (Postgres) | Serving copies of gold for Grafana | Atomic staging swap | rolling |

### 4.4 Technology choices

| Concern | Choice | Why | Alternatives considered |
|---|---|---|---|
| Orchestration | **Apache Airflow 3.x**, LocalExecutor | Assets and asset expressions, event-driven scheduling, DAG versioning, Task SDK isolation, deferrable operators | Dagster, Prefect |
| Batch compute | **Apache Spark 4.x, Scala 2.13**, `local[*]` inside a container per task | Scala requirement; best Iceberg integration; same code scales to a cluster | Flink, plain Scala with fs2 |
| Parsing, CLI, simulator | **Java 21 LTS**: picocli, StAX, Jackson | Streaming XML; records and sealed types for a precise domain model; fast-starting CLI | Scala everywhere |
| Table format | **Apache Iceberg** with a JDBC catalog on Postgres | ACID, MERGE, **branches for Write-Audit-Publish**, time travel for reproducible runs, schema evolution | Delta Lake, Hudi, plain Parquet |
| Object storage | **SeaweedFS** S3 gateway (Apache-2.0) | S3 API locally, lightweight; production swaps to real S3 | MinIO: avoided because its community edition's licensing and distribution changed in 2025. Garage, LocalStack |
| Serving and metadata DB | **PostgreSQL** | Ops metadata, reference master data, marts for Grafana | DuckDB, ClickHouse |
| Streaming | **Apache Kafka 4.x** (KRaft, official image) | Standard; native Spark connector | Redpanda |
| FTP / SFTP | vsftpd (`delfer/alpine-ftp-server`, fixed passive port range) / atmoz-sftp | Light, several accounts from one setting *(Phase 0)* | pure-ftpd |
| HTTP mocks | **WireMock** | Offline, reproducible external APIs | MockServer |
| Lineage | **OpenLineage + Marquez** | Reported by our job operator *(Phase 4: neither the Airflow provider nor the Spark listener, ADR-0015)* | DataHub |
| Metrics | StatsD exporter → Prometheus → Grafana | Airflow emits StatsD; Grafana also serves business dashboards | OpenTelemetry collector |
| JVM build | **Gradle (Kotlin DSL)**, version catalog, convention plugins | One tool for Java + Scala; JaCoCo + scoverage gates | sbt, Maven |
| Python tooling | **uv** with Airflow's constraints file, ruff (incl. `AIR` rules), mypy, pytest | The constraints file is the only set Airflow tests, so no lock file of our own *(Phase 0)*; ruff flags Airflow 3 anti-patterns | Poetry |
| Task runner | **just** | Cross-platform (Windows host + Linux CI) | make, Taskfile |
| CI | GitHub Actions | Widely used; Testcontainers works on hosted runners | GitLab CI |

### 4.5 Version matrix (pinned in Phase 0)

Versions are pinned where they are used: `compose.yaml`, `airflow/Dockerfile`, `jvm/docker/spark-base.Dockerfile` and `gradle/libs.versions.toml`. They are not in `.env`, which is git-ignored and holds only secrets and local settings.

| Component | Pinned | Finding |
|---|---|---|
| Airflow | 3.4.1, Python 3.12 | Installs cleanly under the official constraints file |
| Providers | standard, docker, ftp, sftp, http, postgres, common-sql, smtp, openlineage, apache-kafka, common-messaging, amazon | Kafka `AssetWatcher` works, but starts one run per message (Spike D). SFTP 7.0 verifies host keys by default; we publish a real `known_hosts` |
| Java | 21 LTS | Works with Spark 4.1 (Spike A) |
| Scala | 2.13.18 | Spark 4 is Scala 2.13 only |
| Spark | **4.1.4** | 4.2 and 4.3 exist, but Iceberg has no runtime for them yet |
| Iceberg | 1.12.0 | Branches, `fast_forward`, JDBC catalog and S3FileIO on SeaweedFS all verified (Spike A) |
| PostgreSQL | 17.12 | — |
| Kafka | 4.4.0 (KRaft) | — |
| Gradle | 9.9.4 | scoverage plugin 9.1 works; both JVM gates were seen failing on uncovered code |
| PIT, mutmut, Trivy *(Phase 6)* | 1.31.1, 3.10.0, 0.77.0 | PIT works with JUnit 6 through its JUnit 5 plugin 1.2.3. mutmut does not run on Windows, so it runs in the test container |

The Spark 3.5 fallback was not needed.

### 4.6 Architecture Decision Records (created in Phase 0, MADR format)

| ADR | Decision |
|---|---|
| 0001 | Airflow 3, LocalExecutor |
| 0002 | Compute runs in containers via DockerOperator + socket proxy (KubernetesPodOperator in production) |
| 0003 | Medallion zones on Iceberg with JDBC catalog |
| 0004 | SeaweedFS as the S3-compatible store |
| 0005 | Java for domain, parsers, CLI and simulator; Scala for Spark jobs and planner |
| 0006 | Gradle multi-project with convention plugins |
| 0007 | Job contract: CLI arguments, result JSON, exit codes |
| 0008 | Write-Audit-Publish with Iceberg branches |
| 0009 | Synthetic-first data strategy with ground truth |
| 0010 | Coverage policy: 95 % line + branch per module; exclusion rules |
| 0011 | Time handling: UTC storage, `java.time`, DST rules |
| 0012 | Asset-driven scheduling instead of sensors or `TriggerDagRunOperator` chains |
| 0013 | Silver is computed again for affected days, not patched *(Phase 2)* |
| 0014 | Watermarks that the DAG commits, instead of streaming checkpoints *(Phase 3)* |
| 0015 | Metrics by OpenTelemetry, lineage from the job contract, results straight from the warehouse *(Phase 4)* |
| 0016 | The past is changed on branches, and a change can be taken back *(Phase 5)* |
| 0017 | Forecasts read the lake as it was, and let wagons compete for trains *(Phase 5)* |
| 0018 | An outage of a minute costs no run, and tests cause outages to prove it *(Phase 6)* |
| 0019 | Everything is pinned, one scanner looks at the finished images *(Phase 6)* |
| 0020 | One line per decision in the log, one sentence per name in the code *(review)* |

---

## 5. Sources, ingestion and the simulator

### 5.1 The FTP/SFTP receiving protocol (the "arrival track contract")

FTP has no transactions, so the receiving process must make it safe:

1. **Discover.** List the remote directory with the configured patterns. Pre-filter on `(path, size, mtime)` against `ops.file_registry`.
2. **Completeness check.** Never download a file that is still being written. One strategy per source (Strategy pattern):
   - `marker`: process `X` only when `X.done` exists;
   - `temp_rename`: the producer uploads `X.part` and renames it; process only final names;
   - `size_stable`: size and mtime unchanged across two polls N seconds apart.
3. **Transfer.** Stream download, compute SHA-256 on the fly, upload to `landing/inbox/source=<src>/dt=<received-date>/<sha256>__<name>`, and write the manifest (waybill). Download and upload happen **in the same task**, because Airflow workers share no local disk.
4. **Register.** `INSERT … ON CONFLICT (sha256)` into `ops.file_registry`. A resent identical file is marked `DUPLICATE` and processed no further (idempotent receiver).
5. **Post-process remote.** Move the file to `/archive/YYYY/MM/DD/` or leave it, per source. The registry is the source of truth either way.
6. **Signal.** Emit asset event `landing.inbox` with `extra={"source": …, "file_ids": […]}`.

*(review)* A file that has another size than in the listing has been replaced while we read it, so it is left for the next run. And only what still looks as it did in the listing is archived, or a new version would disappear unread.

Retries are safe: the landing key is content-addressed, so a retried upload writes the same bytes to the same key, and registration happens only after the upload succeeds.

Operational details: passive FTP with a fixed passive port range published by Compose; optional FTPS; a **pool per remote server** sized to its connection limit.

### 5.2 Other source patterns

| Source | Pattern | Details |
|---|---|---|
| **Kafka** | Micro-batches of offsets *(Phase 3)* | The DAG commits the offsets after silver has worked, and messages are recognised by their offset: exactly-once effect without a streaming checkpoint (ADR-0014). JSON messages carry a schema-version header and are upcast v1 → v2. Poison messages go to `train-running.dlq`, also those without any content. If the broker has lost messages, the job stops: new ones would get offsets that we believe to have read *(review)*. |
| **Legacy DB** | High-watermark incremental extract | Watermark `updated_at` with a 5-minute overlap window *(Phase 3: the overlap makes the id unnecessary)*, then dedup, to cover in-flight transactions and clock skew. Weekly full key snapshot reconciles hard deletes. Upgrade path: Debezium CDC. |
| **HTTP APIs** | Resilient pull | Timeouts, exponential backoff, a rate-limit pool, and the raw response stored in landing so it can be replayed. WireMock serves recorded responses in offline and CI mode. |
| **Object storage drop** (optional) | Same receiving pipeline | Deferrable S3 key sensor → the same register/manifest flow. |

### 5.3 The simulator (`railyard-sim`, Java)

The simulator is the most important testing asset. It is a **seeded discrete-event simulation** of a small freight network.

- **Network** (`sim/network.yaml`): about 15 locations, of which 3 are hump yards, 6 terminals and 2 border points; ~60 freight trains a day; ~1,500 wagons; 3 railway undertakings. All fictional.
- **Yard process model:** arrival → inspection (log-normal duration) → hump queue (capacity N wagons/hour) → classification track by destination block → assembly onto a scheduled departure → departure. About 0.5 % of wagons go bad-order to the rip track for 1–3 days of repair.
- **Delays:** primary delays sampled per cause group, multiplied up in bad weather (snow raises infrastructure faults). Knock-on delays propagate when wagons miss their outbound connection.
- **Outputs:** the reference, timetable, wagon, delay, train running and fleet feeds of §3.2, in every completeness mode, plus **ground truth** (true dwell times, true delay attribution, true wagon itineraries) written to `s3://railyard-truth/`. Pipelines never read it; only E2E tests do.
- **Fault injection** (rates set per profile): invalid check digits, unknown locations, duplicate events, late events (log-normal lag), out-of-order events, truncated files, wrong encoding, empty files, orphan markers, resent identical files, schema v2 drift from day N, delay restatements, a partner outage window.
- **Modes:**
  - `generate --scenario dst_weekend --start 2026-03-27 --days 3 --seed 42`: batch, used for golden datasets and E2E;
  - `run --speed 60`: plays a scenario that starts today on the wall clock, or faster, for demos; it ends with the scenario;
  - `serve`: a small HTTP admin API used by `ry03_scenario_dispatcher`. The caller chooses the request id, so a repeated POST is harmless.
- **Start:** *(Phase 1)* the world is empty and wagons enter it over the first 40 hours. So every wagon's story is complete, and tests need no exceptions for visits that began before the data.
- **Broken files are followed by a corrected one** *(Phase 1)*, as a partner would do after a complaint. So the truth stays reachable even with faults.
- **Independence rule:** the simulator's writers do **not** reuse the parsers' code. Otherwise a shared bug would pass both sides. The simulator's output is validated against the XSD and JSON Schemas in `contracts/`.

---

## 6. Storage and data model

### 6.1 Object storage layout

```
s3://railyard-landing/inbox/source=<src>/dt=<YYYY-MM-DD>/<sha256>__<original-name>
s3://railyard-landing/manifests/<sha256>.json
s3://railyard-landing/<domain>/dt=<YYYY-MM-DD>/...           (after classification)
s3://railyard-landing/quarantine/reason=<code>/dt=<YYYY-MM-DD>/...
s3://railyard-lake/warehouse/<namespace>/<table>/             (Iceberg managed)
s3://railyard-lake/checkpoints/<stream>/
s3://railyard-outbound/<partner>/<YYYY-MM-DD>/...
s3://railyard-truth/<scenario>/...                            (simulator ground truth, tests only)
```

Buckets are split by access policy: receivers write only to landing, jobs write to the lake, and only the outbound DAG writes to outbound.

### 6.2 Operational metadata (Postgres schema `ops`, Flyway-managed)

*(Phase 1)* A table is migrated in together with the first DAG that uses it, so no table exists without a writer. So far: `health_check`, `file_registry`, `file_receipt`, `quarantine_file`, `job_runs`, `dq_results`, `watermarks` and the `ref` schema.

*(Phase 2)* `file_receipt` is new: one row per *delivery*, while `file_registry` has one row per *content*. Without it, a duplicate on a server where we may not move files would be downloaded again every few minutes. The status `DUPLICATE` is gone for the same reason.

| Table | Purpose |
|---|---|
| `file_registry` | One row per received file: `sha256` (unique), source, remote path, size, received_at, landing URI, classified domain, status (`RECEIVED` / `CLASSIFIED` / `PARSED` / `QUARANTINED` / `DUPLICATE`), schema version, dag_run |
| `quarantine_file` | File-level rejects, with reason code and detail (record-level rejects live in Iceberg `*_rejects` tables) |
| `watermarks` | Incremental-extract state: pipeline, key, value, updated_at. **Not** Airflow Variables |
| `job_runs` | One row per JVM job execution: run id, job, rows in/out/rejected, exit code, result JSON, duration |
| `dq_results` | Each data-quality check: dataset, check, severity, observed, expected, status |
| `alert_state` | Alert dedup and cooldown |
| `delivery_ledger` | Outbound deliveries, one row per version, so delivery is idempotent |
| `health_check` | Results of `ry01_signal_check` |
| `reprocessing_log` | Audit trail of `ry16` requests |

Reference master data lives in schema `ref` (locations, crosswalk, wagon types, RUs, delay codes). The tables are small, and Spark reads them over JDBC and broadcasts them.

### 6.3 Iceberg tables

**bronze** (append-only, partitioned by `days(_ingested_at)`): `timetable_records`, `wagon_events`, `delay_reports`, `train_running`, `wagon_master_changes`, `weather_raw`, each with a sibling `*_rejects` table (`reason_code`, `detail`, raw record).

**silver**

| Table | Grain / key | Notes |
|---|---|---|
| `schedule`, `schedule_stop` | `(train_uid, valid_from, stp)` / `+ seq` | CIF transaction types N/D/R applied |
| `schedule_effective` | `(service_date, train_uid, seq)` | Rolling 14-day horizon, STP resolved, planned times in UTC |
| `wagon_event_report` *(Phase 2)* | `(source, wagon_no, event_type, location_id, event_ts)` | What each partner said. `wagon_event` is computed from it (ADR-0013) |
| `wagon_event` | `(wagon_no, event_type, location_id, event_ts)` | Canonical across partners, survivorship-deduped, `days(event_ts)` |
| `train_running` | `(train_uid, location_id, event_type)` | planned_ts, actual_ts, delay_s |
| `delay_report` | `(train_uid, location_id, cause_seq, version)` | Bitemporal; `is_latest` |
| `dim_wagon` | `(wagon_no, valid_from)` | **SCD2**: `valid_to`, `is_current`, `hash_diff` |
| `weather_hourly` | `(location_id, hour_utc)` | Loaded from the raw answers in landing; there is no bronze table *(Phase 3)* |

**gold**

| Table | Grain | Key measures |
|---|---|---|
| `yard_dwell_daily` | yard × date | wagons in/out, stock at midnight, dwell p50/p90 (h), peak hump rate (wagons/h), bad-order count, inferred movements |
| `yard_track_occupancy_hourly` | yard × track × hour | average number of wagons *(Phase 4: no utilisation, nobody tells us how long the tracks are)* |
| `train_punctuality` | train × date | outcome and delay at the terminus *(Phase 4)*; the source of the next table |
| `train_otp_daily` | date × RU × route | trains, % on time ≤ 5 min / ≤ 15 min, mean and p90 delay, cancellations |
| `delay_cause` | part of a delay | cause, root cause, culprit train, bad weather *(Phase 4)*; the source of the next table |
| `delay_attribution_daily` | date × kind × cause group × responsible party | primary and secondary minutes, weather-flagged minutes |
| `wagon_eta` | wagon × forecast | current location, next train, ETA, ETA without the trouble, confidence, risk and its reason *(Phase 5: all forecasts; the newest one is in `mart.wagon_eta`)* |
| `mart.dq_scorecard` | question × hour | status, observed, expected *(Phase 4: only in Postgres, where its inputs are)* |

*(Phase 5)* `wagon_trip` and `wagon_utilisation_weekly` were not built: no DAG and no dashboard asks for them.

**Partitioning:** event tables by `days(event_ts)`, sorted by `(location_id, train_uid)` for pruning. Hourly writes produce small files; `ry17` compacts them.

---

## 7. Processing layer (JVM)

### 7.1 Modules (Gradle multi-project)

```mermaid
flowchart BT
    domain["domain (Java): value objects, sealed events, validation"]
    contracts["contracts: XSD, JSON Schema, samples"]
    parsers["parsers (Java): CIF, TAF XML (StAX), CSV"]
    cli["ingest-cli (Java, picocli): classify, validate"]
    sim["simulator (Java): discrete-event sim, admin API"]
    sparkcommon["spark-common (Scala): job framework, IcebergIO, DQ, WAP"]
    jobs["spark-jobs (Scala): bronze, silver, gold jobs"]
    planner["planner (Scala, no Spark): Connection Scan Algorithm"]
    db["db-migrations: Flyway SQL for ops, ref, mart"]
    parsers --> domain
    parsers --> contracts
    cli --> parsers
    sim --> domain
    sim --> contracts
    sparkcommon --> domain
    jobs --> sparkcommon
    jobs --> parsers
    jobs --> planner
    planner --> domain
```

| Module | Language | Responsibilities | Key design |
|---|---|---|---|
| `domain` | Java | `WagonNumber` (with check digit), `LocationCode`, `TrainUid`, `DelayCause`; `sealed interface WagonEvent` with record subtypes; `Validation<E, T>` that accumulates errors | No dependencies. Data errors are **values, not exceptions** |
| `contracts` | resources | Versioned XSD subset, JSON Schemas, sample files | Shared by simulator, parsers and contract tests |
| `parsers` | Java | `CifParser` (record-type state machine `BS → LO → LI* → LT`), `TafXmlParser` (StAX streaming, constant memory), `CsvParser` (encoding declared per source, never guessed) | Return a stream of `ParseResult = Ok(record) \| Reject(offset, reason)` |
| `ingest-cli` | Java | `classify` (sniffers in a chain of responsibility), `validate` (structural + schema) | A plain JVM CLI that starts in seconds, so the hump does not pay Spark start-up cost |
| `simulator` | Java | §5.3 | Virtual threads for real-time publishing; seeded `RandomGenerator` |
| `spark-common` | Scala | `SparkJob` template, `JobContext` (run id, interval, as-of, injected `Clock`), `IcebergIO` (read, merge, overwrite, branch, fast-forward), DQ DSL, structured logging | Template Method: `parseArgs → session → run(ctx) → result → exit code` |
| `spark-jobs` | Scala | One object per job (table below) | Each job = **pure** `transform(inputs): outputs` on DataFrames + a thin `run` for I/O |
| `planner` | Scala | CSA earliest-arrival over a time-dependent connection list, with minimum connection time per yard | Pure; property- and oracle-tested; used on the driver, because wagons compete for places *(Phase 5)* |
| `db-migrations` | SQL | Flyway migrations, run by a one-shot `db-migrate` container | Versioned schema |

**Java/Scala interop:** Scala Spark jobs call the Java parsers inside `mapPartitions` over `binaryFile` input, and use `WagonNumber` validation from `domain`. One implementation of the domain rules serves the CLI, the simulator's contract tests and Spark.

### 7.2 Spark jobs

| Job | Input → output | Used by |
|---|---|---|
| `bronze-load --domain <d>` | landing/{d} → bronze.{d} + rejects | ry06, ry07, ry08 |
| `timetable-silver` | bronze.timetable_records → silver.schedule(_stop) | ry06 |
| `schedule-effective` | silver.schedule → silver.schedule_effective | ry06 |
| `wagon-events-silver` | bronze.wagon_events → silver.wagon_event | ry07 |
| `delay-reports-silver` | bronze.delay_reports → silver.delay_report | ry08 |
| `weather-silver` | landing/weather → silver.weather_hourly | ry09 |
| `fleet-extract`, `fleet-scd2`, `fleet-reconcile` | TMS (JDBC) → bronze → silver.dim_wagon | ry10 |
| `train-running-stream` | Kafka → bronze.train_running | ry11 |
| `train-running-silver` | bronze + schedule_effective → silver.train_running | ry11 |
| `yard-dwell-gold` | silver.wagon_event → gold.yard_* | ry12 |
| `otp-gold`, `delay-attribution-gold` | silver.* → gold.train_otp_daily, gold.delay_attribution_daily | ry13 |
| `consignments-silver` | legacy database → silver.consignment *(Phase 5)* | ry10 |
| `wagon-eta-gold` | silver.* (as-of) + planner → gold.wagon_eta | ry14 |
| `dq-audit --dataset <t> --branch <b>` | runs DQ rules against a branch | WAP DAGs |
| `publish --tables … --branch <b>` | fast-forward main, drop branch | WAP DAGs |
| `mart-export --table <t>` | gold → Postgres mart (staging + swap) | ry12, ry13, ry14, ry15 |
| `reprocess-prepare`, `-replay`, `-day`, `-compare`, `-finish`, `-undo` | rebuild on branches, publish or drop, rollback *(Phase 5)* | ry16 |
| `maintain-table` | old rows, compaction, expiry, orphan removal, for one table | ry17 |
| `outbound-extract --partner <p>` | gold → outbound files | ry18 |

### 7.3 The job contract (ADR-0007)

Every JVM job, CLI or Spark, follows one contract. That keeps Airflow generic and makes the jobs runnable and testable on their own.

**Invocation**

```text
<image>:<git-sha> <job-name>
  --run-id        <dag_id>/<run_id>/<task_id>/<try_number>
  --interval-start 2026-03-28T00:00:00Z  --interval-end 2026-03-29T00:00:00Z
  --as-of          2026-03-29T06:00:00Z          (optional, for time-travel reads)
  --params         '{"affected_dates":["2026-03-27","2026-03-28"]}'
```

*(Phase 2)* `--interval-start` and `--interval-end` come with the first job that needs an interval (ry09). Lists of files do not fit on a command line or in a result line, so jobs read and write them as JSON under `s3://railyard-landing/work/<dag>/<run>/`, and the parameters carry only the URIs.

Credentials arrive as environment variables. The custom operator injects them from Airflow connections at runtime. They are never baked into images and never logged.

**Result:** the last stdout line is one JSON object. DockerOperator pushes it to XCom, and the operator also persists it to `ops.job_runs`.

```json
{"status":"OK","job":"yard-dwell-gold","rows_in":182344,"rows_out":4211,"rows_rejected":0,
 "inputs":["lake:silver.wagon_event","warehouse:ref.locations"],
 "outputs":["lake:gold.yard_dwell_daily","lake:gold.yard_track_occupancy_hourly"],
 "dq":{"blocking_failures":0,"warnings":1},"affected_dates":["2026-03-28"],"duration_ms":41234}
```

**Exit codes**, which `RailyardJobOperator` turns into Airflow semantics:

| Code | Meaning | Airflow behaviour |
|---|---|---|
| 0 | OK | success |
| 10 | No new data | `AirflowSkipException` → task skipped, downstream follows trigger rules |
| 20 | Blocking DQ failure | `AirflowFailException` → **no retry**, alert, audit branch kept for forensics |
| 30 | Input contract violation | `AirflowFailException` → no retry, file quarantined, partner notified |
| 1 / other | Unexpected or transient | `AirflowException` → retried with exponential backoff |

### 7.4 Data-quality framework (in `spark-common`)

- Checks are a Scala ADT: `NotNull`, `Unique(keys)`, `InRange`, `Matches(regex)`, `References(dim)`, `Holds(sql)` *(Phase 2)*; `Conservation(key, sum, equals, within)` *(Phase 4)*. Freshness and volume are not checks of a job: when data is missing, no job runs. `ry15` asks these questions from outside *(Phase 4)*.
- Thresholds and severities (`BLOCKING`, `WARN`, `INFO`) live in `spark-jobs/src/main/resources/dq/<dataset>.yaml`, so they are tuned without touching code. All rules about single rows are evaluated in one pass over the data.
- Results go to `audit.dq_results` (Iceberg) and `ops.dq_results` (Postgres) and are summarised in the job result JSON.
- **Domain invariants** are the most valuable checks:
  - flow conservation per yard and day: `wagons_in = wagons_out + Δ stock`;
  - delay allocation: `Σ attributed minutes = Σ delay minutes` per train, ± 1 min;
  - SCD2: exactly one current row per wagon, no overlapping validity;
  - schedule: at most one effective schedule per train and service date.

### 7.5 Write-Audit-Publish (ADR-0008)

Gold tables are published through Iceberg branches *(Phase 4: silver is protected by asset events instead, ADR-0008)*:

1. Write to branch `audit_<hash of DAG and run>`. A retry drops and recreates the same branch, so retries are idempotent.
2. Run DQ against the branch.
3. If there are no BLOCKING failures, `CALL system.fast_forward('<table>', 'main', '<branch>')` and drop the branch. Otherwise exit with 20 and keep the branch, with a time-to-live, for investigation.

Consumers only ever see audited data. For multi-table publishes (ry13), all audits must pass before any fast-forward.

---

## 8. Orchestration layer (Airflow)

### 8.1 Airflow 3 conventions

- Import authoring APIs from **`airflow.sdk`** (`dag`, `task`, `Asset`, `AssetWatcher`, `Param`, `TaskGroup`). Ruff's `AIR` rules enforce this.
- Task code **never touches the metadata DB**: the Task SDK and Execution API forbid it in Airflow 3. Anything that needs Airflow state uses the public REST API (v2).
- Cron strings in Airflow 3 default to trigger semantics, with no data interval. DAGs that process **intervals** (`ry09`) declare `CronDataIntervalTimetable` explicitly. DAGs that are watermark- or as-of-driven use trigger timetables.
- SLAs no longer exist in Airflow 3. Time objectives use **Deadline Alerts** (Airflow ≥ 3.1) for pipelines and `ry15` freshness SLOs for data.
- DAG bundles: a local bundle (mounted folder) in Compose; a Git bundle in production for DAG versioning.

### 8.2 "Thin DAGs, thick library"

DAG files only wire tasks together. All logic lives in an installable, independently tested package, `railyard_airflow` (src layout, built into the Airflow image):

```
airflow/src/railyard_airflow/
├── assets.py            # single source of truth for every Asset (name + URI)
├── jobs.py              # every job that a DAG can start, and what it does in one sentence (review)
├── settings.py          # settings of the deployment, from the environment
├── <topic>.py           # the logic of one DAG each: receiving, routing, gold, sentinel, outbound, ...
├── timetables.py        # FreightWorkingDayTimetable (registered in airflow/plugins)
├── mails.py, notifiers.py  # mails that tasks send, and mails about runs that fail or are late
├── hooks/               # stores (warehouse, S3), landing, registry (ops.*), remote (FTP/SFTP)
├── operators/           # RailyardJobOperator (job contract), AirflowCliOperator, both on LockedDockerOperator
├── triggers/            # StableRemoteFileTrigger (async, deferrable)
├── task_groups/         # ingest_pipeline(domain)
└── logic/               # pure functions and typed configuration (pydantic, dags/config/*.yaml): completeness, SLOs, ...
```

**`RailyardJobOperator`** wraps DockerOperator with project defaults:

- `docker_url` points at the socket proxy; `network_mode` is the fixed Compose network (`railyard_platform`);
- `mount_tmp_dir=False` (avoids host-path mounts, which break when Airflow runs in a container);
- `auto_remove="force"`; a memory limit per job class;
- standard arguments from the data interval; credentials injected from connections and masked;
- `do_xcom_push=True` for the result line; exit-code mapping as in §7.3;
- writes to `ops.job_runs`; puts the affected dates into the events of its outlets; reports what the job has read and written to Marquez *(Phase 4)*.

### 8.3 Connections, pools, configuration

| Connection id | Type | Local target |
|---|---|---|
| `ftp_partner_a`, `ftp_partner_b`, `ftp_registry` | ftp | `ftp` container (one account each) |
| `sftp_infra_manager`, `sftp_partner_c` | sftp | `sftp` container (one account each; partner C only receives, *Phase 5*) |
| `object_store` | aws (with `endpoint_url` extra) | `seaweedfs:8333` |
| `warehouse` | postgres | `warehouse-postgres` |
| `lake_catalog` | postgres | `warehouse-postgres`, database `iceberg_catalog` *(Phase 2)* |
| `legacy_tms` | postgres | `legacy-tms-postgres` |
| `kafka_default` | kafka | `kafka:9092` |
| `weather_api`, `rinf_api` | http | WireMock (offline) or the live API |
| `sim_admin` | http | `simulator:8080` |
| `smtp_default` | smtp | `mailpit:1025` |
| `airflow_api` | http | `airflow-apiserver:8080`, an account that can only read *(Phase 4)* |
| `airflow_db` | postgres | `airflow-postgres`, only passed on to the container that cleans it *(Phase 5)* |

Locally, connections come from `AIRFLOW_CONN_*` variables in a git-ignored `.env`, generated from `.env.example` by `just init`. In production a secrets backend replaces them, with no code change.

| Pool | Slots | Protects |
|---|---|---|
| `ftp_partner_a`, `ftp_partner_b` | 2 each | FTP server connection limits |
| `sftp_infra_manager` | 1 | SFTP server |
| `weather_api` | 2 | API rate limit |
| `spark_jobs` | 2 *(Phase 2)* | Laptop RAM/CPU: concurrent Spark containers |
| `reprocessing` | 2 | Reprocessing blast radius |
| `maintenance` | 1 | Housekeeping, one table after the other *(Phase 5)* |

Pools are imported from `pools.json` by `airflow-init`.

### 8.4 Scheduling vocabulary used across the catalog

| Mechanism | Used in |
|---|---|
| Cron, trigger semantics | ry01, ry02, ry10, ry11, ry14, ry15, ry17 |
| Cron **with data intervals** + backfill | ry09 |
| Manual with validated Params form | ry03, ry16 |
| Asset-triggered (single asset) | ry05, ry06, ry07, ry08 |
| Asset **AND** expression | ry13 (`train_running & delay_reports`) |
| `AssetOrTimeSchedule` (new data or at least daily) | ry12 |
| Event-driven (`AssetWatcher` + Kafka trigger) | none: rejected for ry11 after Spike D (ADR-0012) |
| **Custom Timetable** plugin | ry18 (freight working days) |

### 8.5 DAG integrity rules (enforced by tests)

Every DAG:

- imports with no errors and does its own parsing work in < 200 ms (provider imports not counted);
- has `owner`, a `tier:N` tag and a `domain:*` tag, and a `doc_md` loaded from `docs/dags/<dag_id>.md`;
- has a static `start_date`, an explicit `catchup` (true only for allow-listed interval DAGs) and `max_active_runs` set;
- sets `retries ≥ 1` and `execution_timeout` on every task (ops checks are allow-listed);
- explains every task: the docstring of its function or `doc_md`, which Airflow shows next to it *(review)*;
- has a `dag_id` equal to its file name stem;
- contains no `datetime.now()` / `time.time()` and no top-level `Variable.get` or connection access (AST check);
- references only assets that exist in `assets.py` and pools that exist in `pools.json`.

Across all DAGs, the asset graph must be acyclic, and every consumed asset must have a producer.

---

## 9. DAG catalog (18 DAGs, simple to expert)

`ry04` is a **factory** that generates one DAG per configured source (3 by default), so the Airflow UI shows 20 DAGs.

### 9.1 Summary

| # | DAG id | Tier | Schedule / trigger | Main Airflow features | Main patterns |
|---|---|---|---|---|---|
| 01 | `ry01_signal_check` | 1 Basic | `*/15` cron | TaskFlow, fan-out/fan-in, trigger rules, short-circuit, notifier | Health aggregation, fail-soft |
| 02 | `ry02_reference_data` | 1 Basic | `@daily` | Hooks, templated SQL, first **Asset producer**, static fan-out | Idempotent upsert, change detection |
| 03 | `ry03_scenario_dispatcher` | 1 Basic | manual | **Params UI form**, HttpOperator, HttpSensor (reschedule) | Test-harness-as-DAG |
| 04 | `ry04_receiving__{source}` | 2 Intermediate | per-source cron | **DAG factory**, **dynamic task mapping**, **custom deferrable trigger**, pools, asset `extra` | Idempotent receiver, content-addressed storage, claim check |
| 05 | `ry05_hump_router` | 2 Intermediate | asset `landing.inbox` | **Branching**, trigger rules, first **RailyardJobOperator**, conditional asset emission | Content-based router, dead-letter channel |
| 06 | `ry06_timetable_ingest` | 2 Intermediate | asset `landing.timetables` | Reusable **TaskGroup template**, multiple outlets | State-machine parser, STP overlay resolution |
| 07 | `ry07_wagon_events_ingest` | 2 Intermediate | asset `landing.wagon_events` | XCom → outlet extras, Spark pool | Canonical model, survivorship, record quarantine |
| 08 | `ry08_delay_reports` | 2 Intermediate | asset `landing.delay_reports` | Template reuse, exponential backoff | Bitemporal facts, restatements |
| 09 | `ry09_weather_enrichment` | 2 Intermediate | hourly **interval** timetable | **Backfill/catchup**, runtime mapping, `map_index_template`, rate-limit pool | API resilience, partial-failure tolerance |
| 10 | `ry10_wagon_fleet_scd2` | 3 Advanced | `@hourly` | Weekday branch on `logical_date`, external state | High-watermark, **SCD2**, effectively-once |
| 11 | `ry11_train_running_stream` | 3 Advanced | `*/10` cron | Streaming inside batch, `dagrun_timeout`, skip on no data | Micro-batch, checkpointed exactly-once, DLQ, upcasting |
| 12 | `ry12_yard_dwell_mart` | 3 Advanced | `AssetOrTimeSchedule` | Asset-or-time, explicit WAP tasks | **WAP**, sessionization, conservation DQ |
| 13 | `ry13_delay_attribution_otp` | 3 Advanced | asset **AND** expression | Nested TaskGroups, multi-table publish gate, OpenLineage | Allocation invariant, graph propagation |
| 14 | `ry14_wagon_eta_planner` | 4 Expert | `*/30` cron | Time-travel reproducibility, short-circuit digest | **Connection Scan Algorithm**, as-of snapshot isolation |
| 15 | `ry15_dq_sentinel` | 4 Expert | `@hourly` | **Deadline Alerts**, REST API v2, alert routing | Data SLOs, robust anomaly detection |
| 16 | `ry16_reprocessing_controller` | 4 Expert | manual + Params | Manual asset events with extras, mapped reprocessing, dry run | Replay from raw, compensating rollback |
| 17 | `ry17_lakehouse_maintenance` | 4 Expert | daily 03:30 UTC | Mapping over the catalog, CLI tasks | Retention as config, compaction |
| 18 | `ry18_partner_outbound` | 4 Expert | **custom Timetable** | Timetable plugin, completeness sensor, mapping per partner | Delivery ledger, atomic remote publish |

### 9.2 Asset graph

Solid arrows are scheduling dependencies (asset events). Dotted arrows are reads that do not trigger runs.

```mermaid
flowchart LR
    classDef dag fill:#e8f0fe,stroke:#4a6fa5,color:#000
    classDef asset fill:#fff4e5,stroke:#c77700,color:#000
    ry02["ry02 reference_data"]:::dag --> aref(["ref.*"]):::asset
    ry04["ry04 receiving x3"]:::dag --> ainbox(["landing.inbox"]):::asset
    ainbox --> ry05["ry05 hump_router"]:::dag
    ry05 --> alt(["landing.timetables"]):::asset
    ry05 --> alw(["landing.wagon_events"]):::asset
    ry05 --> ald(["landing.delay_reports"]):::asset
    alt --> ry06["ry06 timetable_ingest"]:::dag --> ssch(["silver.schedule_effective"]):::asset
    alw --> ry07["ry07 wagon_events_ingest"]:::dag --> swe(["silver.wagon_events"]):::asset
    ald --> ry08["ry08 delay_reports"]:::dag --> sdr(["silver.delay_reports"]):::asset
    ry09["ry09 weather (hourly)"]:::dag --> swx(["silver.weather_hourly"]):::asset
    ry10["ry10 fleet_scd2 (hourly)"]:::dag --> sdw(["silver.dim_wagon"]):::asset
    ry11["ry11 train_running (10 min)"]:::dag --> str(["silver.train_running"]):::asset
    swe --> ry12["ry12 yard_dwell_mart"]:::dag --> gyd(["gold.yard_dwell"]):::asset
    str --> ry13["ry13 delay_attribution_otp"]:::dag
    sdr --> ry13
    ry13 --> gda(["gold.train_otp + gold.delay_attribution"]):::asset
    ry14["ry14 wagon_eta (30 min)"]:::dag --> geta(["gold.wagon_eta"]):::asset
    ssch -.-> ry11
    swx -.-> ry13
    ssch -.-> ry14
    str -.-> ry14
    swe -.-> ry14
    sdw -.-> ry14
    aref -.-> ry07
    gyd -.-> ry18["ry18 partner_outbound"]:::dag
    gda -.-> ry18
    geta -.-> ry18
```

### 9.3 DAG details

Every DAG follows a common Definition of Done: `doc_md`, unit tests for every task callable, a structure snapshot test, runbook entry, ≥ 95 % coverage, and a Grafana panel where it produces gold data.

---

#### ry01 — `ry01_signal_check` · Tier 1

**Purpose.** Checks that every arrival track is open: FTP ×2, SFTP, object store, warehouse, legacy TMS, Kafka and the weather API.
**Schedule.** `*/15 * * * *`, `catchup=False`, `max_active_runs=1`.

```
[check_ftp_a, check_ftp_b, check_sftp, check_object_store, check_warehouse, check_tms, check_kafka, check_weather]
      └──► summarize (trigger_rule=all_done) ─┬─► record_health
                                              └─► alert_if_degraded (short_circuit) ──► send_alert
```

*(Phase 0)* The alert does not wait for `record_health`. In a chain, a dead warehouse would silence the alert about itself.
**Shows.** TaskFlow `@task`; hooks' `test_connection()`; `all_done` aggregation; `@task.short_circuit`; SMTP notifier → Mailpit. A check is skipped (`AirflowSkipException`) when its optional Compose profile is not running.
**Tests.** Each check runs against a mocked hook (ok / error / timeout); `summarize` is table-driven; DAG structure snapshot.

---

#### ry02 — `ry02_reference_data` · Tier 1

**Purpose.** *(Phase 1: implemented.)* Loads reference master data (locations + code crosswalk, wagon types, railway undertakings, delay cause codes) from FTP `/ref/` into schema `ref`.
**Schedule.** `@daily` and manual.

```
fetch_manifest ──► detect_changes (short_circuit: sha256 vs registry)
   ──► load_<table> × 5 (static fan-out from config: COPY → staging → INSERT … ON CONFLICT, one tx per table)
   ──► validate_integrity (SQL: every xref maps to a location; every location has a TAF code)
   ──► mark_loaded (registry → PARSED)
   ──► outlets: ref.locations, ref.location_xref, ref.wagon_types, ref.railway_undertakings, ref.delay_codes
```

*(Phase 1)* `mark_loaded` is a task of its own. If the loads marked the files, a run that failed the integrity check would look like "nothing new" the next day, and the broken data would stay without a sound. Change detection compares with the *latest* file per path, not with all known hashes, so going back to an older version counts as a change.

**Shows.** The first Asset producer; `SQLExecuteQueryOperator` with templated `.sql` files (`template_searchpath`); static fan-out at parse time, set against dynamic mapping in ry04.
**Patterns.** Idempotent upsert, checksum change detection.
**Tests.** pydantic row validation; change detection; the whole DAG against a real Postgres built from the migrations, including: loading twice leaves the same state.

---

#### ry03 — `ry03_scenario_dispatcher` · Tier 1

**Purpose.** *(Phase 1: implemented.)* Drives the simulator for demos and E2E ("dispatch a scenario onto the network").
**Schedule.** `None` (manual).
**Params** (JSON-schema validated UI form): `scenario` ∈ {`normal_week`, `storm`, `partner_outage`, `schema_drift`, `dst_weekend`}, `start_date`, `days` (1–14), `seed`, `fault_profile`, `targets` (multi-select: registry, ftp_a, ftp_b, sftp, kafka; tms from Phase 3, weather from Phase 4), `volume` (1–20 times the usual wagons, Phase 6).

```
validate_params ──► post_scenario (HttpOperator → sim admin API) ──► wait_until_done (HttpSensor, reschedule) ──► report
```

**Shows.** Params UI, `HttpOperator` with `response_check` and `response_filter`, sensor in reschedule mode that hands its result on (`PokeReturnValue`).
**Tests.** Valid and invalid params against the schema; `response_check` functions; `schedule is None`.

---

#### ry04 — `ry04_receiving__{source}` (factory) · Tier 2

**Purpose.** Moves files from remote servers into landing reliably (§5.1).
**Config** (`dags/config/sources.yaml`, validated by pydantic):

```yaml
sources:
  ftp_partner_a:
    protocol: ftp
    conn_id: ftp_partner_a
    remote_dir: outbox            # relative to the login directory
    patterns: ["*.xml"]
    completeness: { strategy: marker, marker_suffix: ".done" }
    schedule: "*/10 * * * *"
    pool: ftp_partner_a
    post_action: archive          # archive | delete | none
  ftp_partner_b:
    protocol: ftp
    conn_id: ftp_partner_b
    remote_dir: export
    patterns: ["*.csv"]
    completeness: { strategy: size_stable, interval_s: 30 }
    encoding: ISO-8859-2
    schedule: "*/15 * * * *"
    pool: ftp_partner_b
    post_action: none
  sftp_infra_manager:
    protocol: sftp
    conn_id: sftp_infra_manager
    remote_dir: outbox
    patterns: ["*.cif", "*.csv"]        # timetables + delay reports
    completeness: { strategy: temp_rename, temp_suffix: ".part" }
    schedule: "0 * * * *"
    pool: sftp_infra_manager
    post_action: archive
```

```
wait_for_files (deferrable: StableRemoteFileTrigger; soft_fail → run skipped when empty)
  ──► list_new_files (short circuit; compares with ops.file_receipt)
  ──► transfer.expand(batch)  [pool, map_index_template; stream → sha256 → landing + manifest]
  ──► register_files          [outlet landing.inbox; skipped if everything was a duplicate]
  ──► archive_remote          [only where we may move files]
```

*(Phase 2)* One mapped task takes up to 40 files. With one task per file, starting the tasks took far longer than the transfers. The archive is a folder *inside* the outbox: on an SFTP server the login directory itself is read-only.

**Shows.** DAG factory from YAML; dynamic task mapping; a **custom async trigger** running in the triggerer; pools; `max_active_tis_per_dagrun`; asset events with `extra`.
**Failure handling.** A disconnect mid-transfer is retried and rewrites the same key. A partial upload is never registered. A resent file becomes `DUPLICATE`.
**Tests.** The factory builds N DAGs with the right ids; invalid YAML fails at import with a clear message; trigger tests with pytest-asyncio against an in-process **pyftpdlib** server; one test per completeness strategy, including the race of a file growing between polls.

---

#### ry05 — `ry05_hump_router` · Tier 2

**Purpose.** The hump: classifies every received file and routes it to its domain track, or to the rip track.
**Schedule.** `[landing.inbox]`.

```
collect_pending (registry status=RECEIVED; asset events are only a wake-up signal)
  ──► classify (RailyardJobOperator → ingest-cli classify → per-file {domain, format, schema_version})
  ──► route (@task.branch, may pick several) ─┬─► promote_timetables    ──► outlet landing.timetables
                                              ├─► promote_wagon_events  ──► outlet landing.wagon_events
                                              ├─► promote_delay_reports ──► outlet landing.delay_reports
                                              └─► rip_track (quarantine + notify partner contact)
  ──► finalize (trigger_rule=none_failed_min_one_success)
```

**Classifier** (Java, chain of responsibility): CIF if the first record is `HD`; TAF XML by root element, namespace and message type; partner-B CSV by header signature; otherwise `UNKNOWN` (empty, binary, unrecognised).
**Shows.** Multi-branch `@task.branch`; trigger rules; the job contract via DockerOperator for the first time; skipped branches emit no asset events, so downstream DAGs run only for domains that received files.
**Key pattern: events wake you up, state tells you what to do.** Several asset events can be merged into one run, and events can be missed after an outage. The DAG therefore always reads pending work from the registry instead of trusting event payloads.

---

#### ry06 — `ry06_timetable_ingest` · Tier 2

**Schedule.** `[landing.timetables]`.

```
ingest_pipeline("timetables"):          (Phase 2: the same frame in ry06, ry07 and ry08)
  collect ──► validate (ingest-cli) ──► quarantine_broken ──► parse_to_bronze (Spark + Java CifParser) ──► silver_schedule (MERGE; N/D/R; full vs update)
  ──► resolve_effective (14-day horizon; STP precedence; local → UTC; midnight; DST) ──► dq ──► mark_parsed
outlets: silver.schedule, silver.schedule_effective
```

**Shows.** The `ingest_pipeline` TaskGroup template (Template Method), the Java parser running inside Scala Spark, multiple outlets.
**Tests.** CIF fixtures for P1–P4; property test: at most one effective schedule per `train_uid` and date; DST spring-forward and fall-back dates.

---

#### ry07 — `ry07_wagon_events_ingest` · Tier 2

**Schedule.** `[landing.wagon_events]`.

```
ingest_pipeline("wagon_events"):
  validate ──► parse_to_bronze (TAF XML via StAX; partner-B CSV in ISO-8859-2)
  ──► silver_merge (one Spark job: conform = UIC check digit, crosswalk, UTC, record rejects;
                    then survivorship: source priority + ±2 min tolerance; computes affected_dates)
  ──► dq
outlet: silver.wagon_events (extra: affected_dates)
```

**Patterns.** Normalizer / canonical data model (two partner formats, one event model); record-level quarantine; recompute of affected partitions for late data.
**Tests.** Survivorship tables; late event lands in the right partition; reject-rate threshold triggers a WARN.

---

#### ry08 — `ry08_delay_reports` · Tier 2

**Source.** SFTP, daily CSV (T+1) plus restatement files `*_R<n>.csv` up to T+7.
**Schedule.** `[landing.delay_reports]`.

```
ingest_pipeline("delay_reports"):
  validate ──► parse_to_bronze ──► silver_versioned (bitemporal: event time + recorded time; version; is_latest) ──► dq
outlet: silver.delay_reports (extra: affected_dates)
```

**Shows.** The third use of the same template, which proves the abstraction; `retry_exponential_backoff`.
**Patterns.** Bitemporal facts; corrections flow downstream through `affected_dates`, so ry13 recomputes only the touched days.

---

#### ry09 — `ry09_weather_enrichment` · Tier 2

**Schedule.** `CronDataIntervalTimetable("5 * * * *")`, `max_active_runs=3`. *(Phase 3)* `catchup=False`: with catchup, a laptop that was off for a week would first of all start 168 runs. Past hours are loaded with a backfill (`just backfill`), limited by the provider's history.

```
locations_to_fetch (ref.locations: yards + timing points with lat/lon)
  ──► fetch_weather.expand(location)   [HttpHook; pool weather_api; 5 retries, exponential backoff;
                                        map_index_template = location name; raw JSON → landing/weather]
  ──► check_partial_success (trigger_rule=all_done; fail if < 90 % of locations succeeded)
  ──► load_silver (weather-silver; upsert by location and hour, and the DQ rules in the same container)
outlet: silver.weather_hourly
```

**Shows.** Interval semantics and backfill (`{{ data_interval_start }}`), runtime-sized mapping, rate limiting with a pool, partial-failure tolerance. Live vs offline is a connection change only (WireMock vs Open-Meteo). *(Phase 3)* The mock answers for any hour, but it does not know the snow of the `storm` scenario yet. That comes with ry13, the first to use it.

---

#### ry10 — `ry10_wagon_fleet_scd2` · Tier 3

**Source.** Legacy TMS Postgres (`tms.wagon`, `tms.wagon_keeper`, `tms.maintenance_status`).
**Schedule.** `@hourly`, trigger semantics. Watermark-driven, so missed runs heal themselves.

```
read_watermark ──► extract_increment (Spark JDBC; updated_at > wm − 5 min; appends to bronze)
  ──► scd2_merge (hash_diff; the history of the changed wagons, computed again from all changes; MERGE)
  ──► dq_scd2 (one current row per wagon; no overlap; no gaps)
  ──► commit_watermark (only after DQ passes)
  ──► is_reconciliation_day (@task.branch on logical_date weekday) ─► reconcile_deletes | skip
```

*(Phase 3)* `reconcile_deletes` also finds wagons that have come back, and refuses to work if more than a fifth of the fleet is missing. It runs on Sundays at 03:00 UTC or on demand (`reconcile` in the trigger form).
**Patterns.** High-watermark with overlap; SCD2; at-least-once extraction + idempotent MERGE = effectively-once; commit after success; periodic reconciliation for hard deletes.
**Tests.** SCD2 matrix: new key, no-op change, attribute change, two changes in one batch, late older change, delete. Watermark tie on equal timestamps.

---

#### ry11 — `ry11_train_running_stream` · Tier 3

**Source.** Kafka `train-running.v1` (key = `train_uid`, schema-version header), DLQ `train-running.dlq`.
**Schedule.** `*/10 * * * *` micro-batches. *(Phase 0)* Not event-driven: an `AssetWatcher` starts one DAG run per message, about 12 a minute in Spike D, which cannot keep up with this topic (ADR-0012).

```
read_watermark ──► stream_to_bronze (offsets from the watermark to the end; upcast v1 → v2; poison → DLQ; exit 10 if nothing is new)
  ──► silver_running (event-time dedup; join schedule_effective → planned vs actual, delay_s) ─┬─► dq ──► commit_watermark
                                                    └─► detect_running_anomalies (jump > 20 min) ──► notify (short_circuit)
outlet: silver.train_running
```

**Shows.** Streaming semantics under batch orchestration; `max_active_runs=1`; `dagrun_timeout`; skip on no data.
**Patterns.** Kappa-lite micro-batching, commit after success, idempotent sink, schema upcasting, dead-letter topic.

---

#### ry12 — `ry12_yard_dwell_mart` · Tier 3

**Schedule.** `AssetOrTimeSchedule(timetable=CronTriggerTimetable("0 2 * * *"), assets=[silver.wagon_events])`: runs on new data, and at least daily.

```
affected_dates (union of triggering events' extra ∪ D-1)
  ──► build_dwell (yard-dwell-gold → branch audit_<run>)
  ──► audit (DQ: dwell ≥ 0; conservation in = out + Δstock per yard/day; p99 sanity)
  ──► publish (fast-forward) ──► export_mart (Postgres staging → swap in one transaction)
outlet: gold.yard_dwell
```

*(Phase 4)* A wagon that came on Monday changes the stock of Tuesday, so everything from the first affected day on is computed again. Lost arrivals and departures are inferred from other signs of the wagon and counted (`inferred`), otherwise one lost report would keep a wagon in the yard for ever.

**Logic.** Sessionize wagon visits per `(wagon, yard)` with window functions (arrival → departure; an open visit means the wagon is still in the yard); hump throughput per hour; classification-track occupancy; rip-track (bad-order) counts and repair times.
**Patterns.** Write-Audit-Publish as visible tasks; conservation-law DQ; atomic serving swap.

---

#### ry13 — `ry13_delay_attribution_otp` · Tier 3

**Schedule.** `silver.train_running & silver.delay_reports`. Both must have new events, which in practice means daily, after the IM report arrives.

```
affected_dates
  ├─► [otp]         compute_train_otp ──► audit_otp
  └─► [attribution] segment_delays (delay increments between consecutive timing points)
                    ──► allocate_primary (match IM reports; unexplained → UNATTRIBUTED)
                    ──► propagate_secondary (knock-on via wagon connections at yards; depth ≤ 5; cycle guard)
                    ──► flag_weather (join silver.weather_hourly)
                    ──► audit_attribution (Σ attributed = Σ delay per train ± 1 min)
  ──► publish_all (fast-forward both tables only if both audits pass) ──► export_marts
outlets: gold.train_otp, gold.delay_attribution
```

*(Phase 4)* The four steps from `segment_delays` to `flag_weather` are functions of one Spark job, `attribute_delays`: as tasks they would need three intermediate tables and three more container starts. A waiting train is linked to the late train that brought the last of its wagons. If that one was late for several reasons, the minutes are shared in the same proportions. The snow of the `storm` scenario is in the mocked weather too: the simulator teaches WireMock (target `weather`).

**Shows.** AND asset condition; nested TaskGroups; parallel branches joined by one publish gate; lineage in Marquez.
**Patterns.** Allocation with a conservation invariant; bounded graph propagation; all-or-nothing multi-table publish.

---

#### ry14 — `ry14_wagon_eta_planner` · Tier 4

**Schedule.** `*/30 * * * *`, `max_active_runs=1`. The as-of time is the run's `logical_date`.

```
pin_snapshots (Iceberg snapshot ids as of logical_date: schedule_effective, train_running, wagon_events, dim_wagon)
  ──► build_connections (predicted legs = plan + propagated current delay)
  ──► plan_routes (mapPartitions → Scala planner: CSA with per-yard minimum connection time = classification + assembly)
  ──► detect_missed_connections ──► audit ──► publish gold.wagon_eta
  ──► new_at_risk? (short_circuit) ──► email_digest
```

*(Phase 5)* The steps from `pin_snapshots` to `detect_missed_connections` are one Spark job. It finds the snapshots of the run's time itself and names them in its result. Destinations come from consignment notes, a new table of the legacy database. Trains have room for only so many wagons, and wagons take the places in the order in which they are ready: without that, every fourth forecast named the wrong train. The DAG can also forecast from a moment in the past (`at`).

**Key pattern: reproducible runs.** Every read uses `TIMESTAMP AS OF` (pinned snapshot ids), so a rerun next week gives the same answer as the original run. `ry17` snapshot retention must exceed this window.
**Tests.** Planner oracle test: CSA must equal brute-force Dijkstra on thousands of random small networks (ScalaCheck). Monotonicity: adding a connection never makes the earliest arrival later. No-route case.

---

#### ry15 — `ry15_dq_sentinel` · Tier 4

**Schedule.** `@hourly`.

```
[freshness_checks, volume_anomaly_checks, quarantine_rate_checks, stuck_run_checks (REST API v2, read-only token)]
  ──► scorecard (mart.dq_scorecard)
  ──► route_alerts (@task.branch: page | digest | none; cooldown via ops.alert_state)
  ──► notify
```

*(Phase 4)* A fifth question, `check_quality`, reads the last result of every data quality check. A question that cannot be answered is an alarm of its own. Freshness comes from the events of the assets, which tasks can read without the API; the API is only needed for runs that are stuck, with an account that can only read.

**Config.** `config/slos.yaml`: freshness per asset with business-hours windows (`silver.train_running` < 30 min, `silver.delay_reports` by 06:00 UTC, timetables weekly), and per partner *(Phase 6)*: a table stays fresh as long as one of two partners reports. Plus volume baselines.
**Also.** Business-critical DAGs declare **Deadline Alerts**, e.g. ry18 must finish within 2 h of its scheduled time and ry13 within 90 min of being queued. The sentinel covers what Deadline Alerts cannot see: data that never arrived, so no run was ever created.
**Patterns.** Data SLOs, which differ from pipeline success; robust anomaly detection (median/MAD over a same-weekday baseline); alert dedup with cooldown.

---

#### ry16 — `ry16_reprocessing_controller` · Tier 4

**Schedule.** `None`. **Params:** `domain` (enum), `date_from`, `date_to`, `mode` ∈ {`replay_from_landing`, `rebuild_silver`, `rebuild_gold`}, `dry_run`, `reason` (required, audited).

```
validate_request (≤ 31 days; no future dates; domain/mode compatible) ──► plan_partitions ──► snapshot_before
  ──► reprocess_day.expand(day)  [pool reprocessing]
  ──► verify (counts / checksums / DQ vs before)
  ──► decide (@task.branch) ─┬─► commit   (emit silver.<domain> with extra affected_dates → gold DAGs recompute on their own)
                             └─► rollback (Iceberg rollback_to_snapshot on touched tables)
  ──► audit_log (ops.reprocessing_log) ──► notify
```

*(Phase 5, ADR-0016)* The work is done on branches, so nothing has to be rolled back if it is implausible: the branches are dropped. A dry run does all the work and shows what would change. A published reprocessing can be taken back with the mode `undo`. The event is one of its own, `silver.reprocessed`, because the silver assets also say how fresh the data is. `reprocess_day` for all days and `verify` (`compare`) run after an optional `replay_files`.

**Shows.** Params forms; emitting asset events by hand so recomputation propagates through the normal graph without hard-wired triggers; dry-run mode.
**Patterns.** Replay from immutable raw; compensating rollback; limited blast radius; audit trail.

---

#### ry17 — `ry17_lakehouse_maintenance` · Tier 4

**Schedule.** Daily 03:30 UTC; heavier operations on Sundays via a branch.

```
tables_from_catalog ──► rewrite_data_files.expand(table) ──► rewrite_manifests.expand(table)
  ──► expire_snapshots.expand(table)  (retain ≥ 7 days and ≥ 10 snapshots: must cover ry14/ry16 time travel)
  ──► remove_orphan_files (older than 3 days, so in-flight writes are never deleted)
  ──► landing_retention (raw 90 d, quarantine 30 d) ──► remote_archive_cleanup (> 30 d)
  ──► airflow_db_clean (Airflow image container running `airflow db clean`) ──► vacuum_analyze_marts
```

*(Phase 5)* One container per table does everything for it, instead of one per table and action: a hundred container starts would take longer than the work. It starts at 03:40, between two forecasts, and leaves tables with an open draft alone.

**Shows.** Operations as code; mapping over a runtime list; CLI tools in containers (tasks cannot touch the metadata DB directly); a pool so maintenance never competes with ry12–ry14.

---

#### ry18 — `ry18_partner_outbound` · Tier 4

**Schedule.** Custom **`FreightWorkingDayTimetable`** plugin: 06:00 local on network working days, skipping weekends and holidays (calendar from config). Monday's data interval covers Friday 06:00 → Monday 06:00.

```
completeness_gate (@task.sensor, reschedule: D-1 gold partitions published and DQ green)
  ──► partners (config) ──► render_extract.expand(partner) (partner-scoped movements, ETAs, dwell KPIs; CSV + XML)
  ──► package.expand (zip + manifest.json: sha256, row counts; deterministic names)
  ──► deliver.expand (SFTP upload as *.part, then rename; skip if already in ops.delivery_ledger)
  ──► notify_partners (email)
```

*(Phase 5)* The third partner has an SFTP mailbox of its own. A wagon belongs to whoever kept it at the time of the event (SCD2). If a day has changed since the delivery, the partner gets a new version (`_R1`). If there were no figures for a week, the DAG skips itself instead of waiting.

**Shows.** Custom timetable (`next_dagrun_info`, `infer_manual_data_interval`, serialization); completeness sensor; mapping per partner.
**Patterns.** Delivery ledger (outbox); atomic, idempotent remote publish.
**Tests.** Timetable across weekends, holidays and year boundaries; serialization round-trip; redelivery is a no-op.

---

## 10. Cross-cutting concerns

### 10.1 Idempotency and determinism

- No wall clock in business logic. Python uses `logical_date`, the data interval or an explicit as-of time; JVM code takes an injected `java.time.Clock`.
- Landing is content-addressed. Output file names are deterministic.
- Writes are MERGE on natural keys or dynamic overwrite of the interval's partitions, never a blind append (bronze is deduplicated on `(_file_sha256, _record_offset)`).
- WAP branches are named after the run, so a retry replaces its own branch.
- **Idempotency test:** every job runs twice in a test against the same input, and the resulting table data must be identical. *(Phase 6)* The test harness does that by itself the first time a suite uses a job, and it compares all rows of all tables and unpublished drafts.

### 10.2 Late and out-of-order data policy

| Domain | Allowed lateness | Within window | Beyond window |
|---|---|---|---|
| Wagon events | 7 days | Recompute affected dates (silver → gold through asset extras) | `LATE_BEYOND_WINDOW` in the rejects; any reprocessing with ry16 takes them *(review: until then it refused them again)* |
| Train running | Any *(Phase 3)* | The affected days are computed again from all their messages (ADR-0014) | — |
| Delay reports | Restatements to T+7 | New version supersedes | Accepted as a version and flagged |
| Fleet master | n/a | Watermark + overlap | Weekly reconciliation |

### 10.3 Time

- All timestamps are stored in UTC (Spark session time zone forced to UTC, `-Duser.timezone=UTC`, containers `TZ=UTC`, Postgres `timestamptz`).
- Local time appears only where business needs it (timetable display), as an extra column with the location's zone ID.
- Only `java.time` / `zoneinfo`. No `java.util.Date`, no naive datetimes in Python (ruff `DTZ` rules).

### 10.4 Error taxonomy

| Class | Example | Detection | Action | Retry |
|---|---|---|---|---|
| Transient infrastructure | FTP timeout, S3 503 | Exception | Retry with exponential backoff | Yes |
| No data | Empty inbox | Sensor soft-fail / exit 10 | Skip | No |
| Record-level data error | Bad check digit | Validation | Quarantine the record, continue; alert if the rate exceeds the threshold | No |
| File-level contract violation | Truncated XML, missing trailer | `validate` / exit 30 | Quarantine the file, notify the partner | No |
| Blocking DQ | Conservation violated | Audit / exit 20 | Don't publish; keep the audit branch; alert | No |
| Bug | Unexpected exception | Exit 1 | Limited retries, then fail + alert | Limited |

### 10.5 Observability

- **Logs** *(review, ADR-0020)*: every decision with its reason, and every change that others can see. Jobs write text for people or JSON for a log collector (`RAILYARD_LOG_FORMAT`), with the id of the job run on each line. They end in the task log of Airflow, which is JSON itself.
- **Metrics:** Airflow → OpenTelemetry → Prometheus, with nothing in between *(Phase 4, ADR-0015)*. Job metrics (rows in/out/rejected, duration) come from the result JSON into `ops.job_runs`, which Grafana reads directly. That is simpler than a Pushgateway.
- **Lineage:** jobs name the tables they read and write in their result line, and `RailyardJobOperator` sends that to Marquez *(Phase 4, ADR-0015)*. Table level, not columns.
- **Dashboards** (provisioned as code):
  - *Signal box*: platform health, DAG success and duration, pool usage;
  - *Inspection*: DQ scorecard, quarantine rates per partner;
  - *Yard*: dwell, hump throughput, track occupancy;
  - *Network*: OTP, delay attribution, wagons at risk.

### 10.6 Security

- [What is protected and what is not](security.md) *(review)*.
- No secrets in git: `.env.example` only, `gitleaks` in pre-commit and CI. `zizmor` looks at the workflows *(review)*.
- DockerOperator talks to **docker-socket-proxy**, which allows only the API endpoints it needs. No container mounts the raw socket. Production replaces this with KubernetesPodOperator and namespaced RBAC.
- All services run with `no-new-privileges`, and most without Linux capabilities *(review: ours alone before)*. Custom images and job containers also run as non-root, job containers with memory and process limits *(Phase 6)*. Root file systems stay writable, because Spark spills to disk.
- All images are pinned by digest, all actions and pre-commit hooks by commit; Trivy scans the finished images and writes a CycloneDX SBOM for each; Renovate proposes updates *(Phase 6, ADR-0019)*.
- Airflow: SimpleAuthManager locally; FAB or OIDC (Keycloak) in production. Fernet key and JWT secret are generated by `just init`.
- Network segmentation in Compose: a `sources` network (FTP, SFTP, Kafka, TMS) and a `platform` network. *(Phase 3)* Job containers join a network of their own, `jobs`, with the lake, the warehouse and the two sources they read directly. A job gets the password of a source only if it names the source.

### 10.7 Configuration

- What differs between machines comes from environment variables, with defaults in `compose.yaml`. What describes the business is in YAML files next to the code that uses it: `dags/config`, `dq/`, `sim/`.
- Every such file is checked when it is read: pydantic (Python), records with validation (Java), typed rules (Scala). An unknown key is an error.
- One switch for an optional part: `RAILYARD_STREAMING_ENABLED`. Live weather is another connection, not a switch.

---

## 11. Testing strategy and the 95 % coverage gate

### 11.1 Test pyramid

| Layer | Python (Airflow) | Java | Scala / Spark | When |
|---|---|---|---|---|
| **Unit** | pytest; task callables via `.function`; pure `logic/` | JUnit Jupiter + AssertJ + Mockito; **jqwik** property tests | ScalaTest + **ScalaCheck**; shared local SparkSession | every commit (< 3 min) |
| **Component** | A real Postgres next to the test container; pyftpdlib (in-process FTP) for hooks and triggers | In-process FTP, SFTP and S3 servers *(Phase 1)*: the toolchain container has no Docker socket, so no Testcontainers | Spark + Iceberg on a Hadoop catalog in a temp dir | every PR |
| **DAG integrity** | DagBag + AST rules (§8.5) | — | — | every commit |
| **Contract** | Job result JSON schema; sources.yaml schema | Simulator output vs XSD / JSON Schema; parsers accept all `contracts/samples` | Job CLI contract (args, exit codes, result line) | every PR |
| **Integration** | `dag.test()` with real containers for selected DAGs | — | Spark + Iceberg JDBC catalog + SeaweedFS (Testcontainers) | every PR |
| **End-to-end** | `e2e/`: Compose stack → simulator `dst_weekend` scenario (seed 42) → drive DAGs via REST API v2 (backfill + asset cascade) → compare with ground truth. *(Phase 2)* `just e2e` drives the DAGs with pytest, then compares silver with the truth in a Spark shell (`lake-check`) | | | PR (short) / nightly (full) |
| **Non-functional** | Chaos: seven outages in the middle of the work, with the worst fault profile. Performance: ten times the wagons *(Phase 6)* | — | Idempotency: the harness runs every job twice and compares all tables *(Phase 6)* | nightly; idempotency every commit |

### 11.2 Key test suites

| Area | Cases |
|---|---|
| `WagonNumber` | Known valid `21 81 2471 217-3`; property: computed check digit always validates; property: **every single-digit substitution is detected**; formatting/normalisation (spaces, dashes) |
| CIF parser | P1–P4; transaction types N/D/R; unknown record types; missing `ZZ` → contract violation |
| TAF XML parser | Namespace/version variants; unknown elements tolerated (forward compatibility); 100 MB file under a capped heap (streaming proof) |
| Effective schedule | Table-driven STP precedence; DST dates; validity edges |
| Survivorship / dedup | Source priority, tolerance window, identical duplicates, near-duplicates |
| SCD2 | §9.3 ry10 matrix |
| Dwell | Conservation; open visits; rip-track exclusion |
| Attribution | Allocation sums; bounded propagation; cycle guard |
| Planner | Oracle vs Dijkstra; monotonicity; minimum connection times; no route |
| Airflow package | Exit-code mapping in `RailyardJobOperator` (mocked Docker client); secret masking; trigger behaviour; factory; Params schemas; timetable maths and serialization; branch callables |
| Simulator | Same seed → byte-identical output (golden hash); fault rates within statistical tolerance |

### 11.3 Coverage enforcement (ADR-0010)

| Stack | Tool | Gate |
|---|---|---|
| Python | `pytest-cov` with branch coverage | One combined line-and-branch figure ≥ 95 % for `railyard_airflow` and `dags` (coverage.py cannot gate them separately); `diff-cover --fail-under=95` on PRs, so new code cannot dilute the total |
| Java | JaCoCo `jacocoTestCoverageVerification` | Per module: LINE ≥ 0.95 **and** BRANCH ≥ 0.95 |
| Scala | scoverage (Gradle plugin) | Per module: statement ≥ 95 % **and** branch ≥ 95 % |
| Aggregate | Cobertura merge → CI summary (Codecov optional) | Informational |

**Rules that keep 95 % honest:**

- **Exclusions only for:** generated sources, `if TYPE_CHECKING:` blocks, abstract `raise NotImplementedError`. Every new exclusion needs a comment and reviewer sign-off.
- Entry points stay thin and testable. `main(args)` delegates to `Cli.run(args): Int`, which is tested through picocli `CommandLine.execute`. Spark `run` delegates to a pure `transform`.
- DAG files hold no logic, so importing them covers them, and the task callables are tested in the library.
- Gates are on **from Phase 0** and are never lowered (ratchet).
- Coverage is not quality, so we add: **mutation testing** (PIT for `domain` and `parsers`, mutmut for `logic/`, nightly, at least 75 % for each), property-based testing, and oracle testing. *(Phase 6)* The first run showed that nobody checked the statistics behind the volume alarm; now 97 % of the changes to `logic/` are noticed.

### 11.4 Test data

- `data/golden/<scenario>/`: checksums of every generated file and a summary *(Phase 1)*. The files themselves take seconds to generate. `just golden` accepts an intended change.
- Larger datasets are generated on demand from a seed and never committed.
- No real partner data in the repository, ever.
- Spark test defaults: `local[2]`, `spark.sql.shuffle.partitions=2`, UI disabled, one session per test JVM, a DataFrame equality helper that ignores row order but checks the schema.

---

## 12. Docker Compose design

### 12.1 Files and profiles

- `compose.yaml`: all services with profiles, `name: railyard` (fixed project name, so the network name `railyard_platform` is deterministic for DockerOperator).
- `compose.override.yaml`: development (bind-mounted DAGs and package, published ports).
- `compose.ci.yaml`: no host ports, no source mounts, databases in memory.
- `compose.tools.yaml`: the toolchain (Python tests and linters, Gradle) as containers *(Phase 0)*.

| Profile | Services | Approx. RAM |
|---|---|---|
| *(core, default)* | `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer`, `airflow-init`¹, `airflow-postgres`, `warehouse-postgres`, `legacy-tms-postgres`, `seaweedfs` (creates its buckets itself), `db-migrate`¹, `ftp`, `sftp`, `wiremock`, `mailpit`, `simulator`, `docker-socket-proxy` | ~2.3 GB measured |
| `streaming` | `kafka` (KRaft), `kafka-init`¹ (topics) | +0.4 GB measured |
| `observability` | `prometheus`, `grafana` | +0.5 GB |
| `lineage` | `marquez`, `marquez-db`, `marquez-web` | +1 GB |
| `e2e` | The containers of the end-to-end tests, never started by themselves | — |

¹ one-shot init container. Each needs a dependant with `depends_on: condition: service_completed_successfully`; without one, `docker compose up --wait` reports it as a failure *(Phase 0)*.

`just up` starts core + streaming. `just up-all` starts everything.

### 12.2 Practices

- A health check on every long-running service, and `depends_on: condition: service_healthy`.
- All image versions pinned in `compose.yaml`; images that only publish a moving tag are pinned by digest. A YAML anchor (`x-airflow`) avoids repetition.
- **Job containers get no bind mounts.** DockerOperator mount paths are resolved on the *Docker host*, not inside the Airflow container, a classic pitfall. Jobs receive configuration through arguments and environment variables, and data only through object storage.
- Job image tags are configuration (`RAILYARD_JOB_IMAGE_TAG`), so tests and production pin exact versions, and a DAG and its job contract upgrade together.
- Named volumes; `just reset` wipes all state.
- FTP passive ports: a fixed range (e.g. 30000–30009), published and announced.

### 12.3 Windows host notes (your environment)

- Your machine runs **Rancher Desktop** with the WSL2 backend; everything here is verified on it *(Phase 0)*. Docker Desktop should work the same way. WSL2 needs ≥ 10 GB RAM once the Spark jobs arrive.
- For bind-mount performance, consider cloning the repository inside the WSL2 filesystem. The Windows path works but DAG reloads are slower.
- `.gitattributes`: `* text=auto eol=lf`, with explicit `eol=lf` for `*.sh`, `Dockerfile` and `*.yaml`, so containers never see CRLF scripts.
- **Toolchain in containers:** `just build` / `just test` can run Gradle and uv inside builder containers, so the host needs only Docker, Python 3 and `just`.

---

## 13. Repository layout

```
railyard/
├── README.md  CHANGELOG.md        # quickstart and guided tour; what has changed
├── justfile
├── .env.example
├── .gitattributes  .gitignore  .editorconfig  .pre-commit-config.yaml
├── .github/                       # workflows: ci.yml, nightly.yml; pull request template
├── ruff.toml                      # one Python lint config for the whole repository
├── compose.yaml  compose.override.yaml  compose.ci.yaml  compose.tools.yaml
├── infra/                         # config mounted into services
│   ├── sftp/  postgres/  wiremock/mappings/  grafana/{dashboards,provisioning}/
│   ├── prometheus/  marquez/  full.env  airflow/{pools.json}
├── airflow/
│   ├── Dockerfile                 # FROM apache/airflow:<ver>-python3.12 + providers (constraints) + railyard_airflow
│   ├── pyproject.toml  requirements.txt  requirements-dev.txt
│   ├── dags/
│   │   ├── ry01_signal_check.py … ry18_partner_outbound.py
│   │   └── config/{sources.yaml, slos.yaml, partners.yaml (with the calendar), retention.yaml}
│   ├── src/railyard_airflow/      # §8.2
│   └── tests/{unit,dags}/
├── jvm/
│   ├── settings.gradle.kts  build.gradle.kts  gradle/libs.versions.toml  gradlew(.bat)
│   ├── build-logic/               # convention plugins: java, scala, spark, mutation
│   ├── domain/  contracts/  parsers/  ingest-cli/  simulator/
│   ├── spark-common/  spark-jobs/  planner/  db-migrations/
│   └── config/checkstyle/         # one rule: everything is explained
├── contracts/                     # XSD, JSON Schema, samples (versioned; also packaged by jvm/contracts)
├── data/golden/<scenario>/        # small fixtures + expected outputs
├── sim/network.yaml  sim/scenarios/*.yaml
├── e2e/                           # pytest suite driving the Compose stack via REST API v2
├── spikes/                        # repeatable proofs of the risky integrations
└── docs/
    ├── PLAN.md                    # this document
    ├── security.md  performance.md
    ├── adr/  dags/<dag_id>.md  runbooks/
```

---

## 14. Developer workflow and CI/CD

### 14.1 `just` recipes

| Recipe | Does |
|---|---|
| `init` | Create `.env` from the example, generate Fernet/JWT keys, check prerequisites |
| `up` / `up-all` / `down` / `reset` | Stack lifecycle |
| `build` | Gradle build + Jib or Docker image builds + Airflow image |
| `test`, `test-py`, `test-jvm` | Unit + component tests with coverage gates |
| `lint` / `fmt` | ruff, mypy, spotless (palantir-java-format, scalafmt), Checkstyle. hadolint, yamllint, actionlint, zizmor and gitleaks run with pre-commit |
| `sim --scenario=… --days=… --seed=…` | Publish a scenario to the sources |
| `live --speed=60` | Play a scenario that starts today |
| `golden` | Accept a changed simulator output |
| `trigger dag=…` | Trigger a DAG through the REST API |
| `e2e` / `e2e-all` | Golden scenario against the running stack |
| `scenario <name>` / `chaos` / `volume` | Other scenarios, outages and ten times the wagons, each on a stack of its own *(Phase 6)* |
| `mutation` / `scan` | Mutation tests / known holes in the images and their SBOMs *(Phase 6)* |
| `logs svc=…` | Tail service logs |

### 14.2 Conventions

- Trunk-based development, short-lived branches, Conventional Commits, PR template (tests, coverage, docs, ADR if a decision changed).
- Pre-commit: ruff (lint + format), gitleaks, zizmor, actionlint, yamllint, hadolint, end-of-file, large-file guard. mypy, Gradle and its format checks run in CI (too slow for a hook).
- Each DAG's `doc_md` is rendered from `docs/dags/<dag_id>.md`, so the docs have a single source.
- **Versions** follow Semantic Versioning. What others rely on, and what a new major version may therefore break: the feeds in `contracts/`, the tables in `silver`, `gold` and `mart`, the job contract (ADR-0007), the settings in `.env`, and the files that partners receive. New DAGs, columns and settings with a default are a minor version, everything else is a patch.
- **A release** is a commit on `main` that sets the version in `airflow/pyproject.toml` and names it in `CHANGELOG.md`. A test compares the two. When CI is green for this commit, it gets the tag: `git tag -a v1.0.0 -m "Railyard 1.0.0"`, then `git push origin v1.0.0`. A tag is never moved: whatever is wrong with a version is repaired in the next one.

### 14.3 CI pipeline (GitHub Actions)

```mermaid
flowchart LR
    lint["lint: ruff, mypy, spotless, scalafmt, hadolint, compose config -q"] --> py["test-python + 95% gate"]
    lint --> jvm["test-jvm (Gradle check) + JaCoCo/scoverage 95% gates"]
    py --> e2e["e2e: build images, compose ci, dst_weekend scenario, assertions"]
    jvm --> e2e
```

Nightly *(Phase 6)* runs the scenarios, chaos and ten times the volume, each on a stack of its own, the golden scenario with dashboards and lineage, the mutation tests, and the security scan. The scan is not part of the pull request pipeline, because new findings appear without anybody having changed anything.

---

## 15. Delivery roadmap

Vertical slices: every phase ends with something runnable and with all coverage gates green. Sizes are relative: S < M < L.

| Phase | Size | Deliverables | Definition of Done |
|---|---|---|---|
| **0 Foundations & spikes** ✅ | M | Repo skeleton, tooling, CI with gates, `justfile`, `.env.example`, Compose core, ADRs 0001–0012. **Spike A:** Spark 4 + Iceberg + SeaweedFS + JDBC catalog (write, MERGE, branch, fast-forward). **Spike B:** DockerOperator via socket proxy on the Compose network (logs, XCom last line, exit codes). **Spike C:** FTP passive mode on Docker Desktop/Windows. **Spike D:** Kafka `AssetWatcher` support. **ry01** | `just up` healthy; ry01 green; CI green; version matrix pinned |
| **1 Domain, contracts, simulator** ✅ | M | `domain`, `contracts`, `simulator` (batch, real-time, admin API; all five scenarios), golden `dst_weekend` scenario, `db-migrations`. **ry02, ry03** | Simulator output passes contract tests; golden hash stable |
| **2 Receiving & ingestion** ✅ | L | `parsers`, `ingest-cli`, `spark-common` (job framework, IcebergIO, DQ v1), bronze + silver jobs; plugin package (operator, trigger, factory, task-group template, registry hook). **ry04–ry08** | First E2E: landing → silver for the golden scenario |
| **3 Enrichment & advanced sources** ✅ | M | WireMock mappings, TMS seed + change generator, Kafka streaming job. **ry09–ry11** | Backfill of ry09 over the scenario; SCD2 and streaming idempotency tests |
| **4 Gold & quality** ✅ | L | WAP, DQ v2 (invariants), mart export, Grafana dashboards, OpenLineage + Marquez. **ry12, ry13, ry15** | Gold vs ground truth within tolerance; DQ scorecard live |
| **5 Expert** ✅ | L | `planner` (CSA), **ry14, ry16, ry17, ry18**, custom timetable plugin | Reproducible ETA reruns; reprocess + rollback demo; outbound delivered idempotently |
| **6 Hardening** ✅ | M | End-to-end runs of the scenarios `storm`, `partner_outage`, `schema_drift`; 10× performance run; chaos tests; mutation testing; security scans; runbooks; README walkthrough | All success criteria S1–S6 met |

**Suggested implementation order within each phase:** contract → domain/pure logic (test-first) → job → DAG wiring → E2E assertion → docs.

---

## 16. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Airflow 3 API and provider churn | Broken DAGs on upgrade | Pin with the constraints file; ruff `AIR` rules; integrity tests; upgrade behind CI |
| Spark 4 / Iceberg / Java compatibility gaps | Blocks the processing layer | Phase 0 Spike A first; documented fallback to Spark 3.5 |
| Docker socket = host root | Security | Socket proxy with minimal API surface; KubernetesPodOperator in production |
| Spark container start-up (~10–20 s per task) | Slow E2E, long DAGs | Light work in `ingest-cli` (plain JVM); combine steps where visibility isn't needed |
| Laptop resources | Stack won't start | Profiles; `spark_jobs` pool; memory limits; core profile ≤ 8 GB |
| Windows specifics (CRLF, bind-mount speed, FTP passive mode) | Confusing failures | `.gitattributes`, WSL2 guidance, Spike C, containerised toolchain |
| Event-driven Kafka scheduling is slow | Backlog on busy topics | Settled in Phase 0: ry11 uses cron micro-batches (ADR-0012) |
| Coverage gaming | False confidence | Thin entry points, an exclusion policy, mutation and property tests, ground-truth E2E |
| Synthetic data that is too clean | Pipelines unprepared for reality | Fault injection profiles; optional real-data adapters; chaos scenario |
| Scope creep (18 DAGs + 9 JVM modules) | Delivery slips | Strict phase gates; tiers 1–3 (13 DAGs) are the core commitment, tier 4 can slip without breaking the platform |

---

## 17. Decisions needed (with recommended defaults)

All defaults were accepted on 2026-12-24.

| # | Decision | Recommended default | Alternative |
|---|---|---|---|
| D1 | Data sources | **Synthetic-first** + WireMock; live Open-Meteo/RINF optional | Include Network Rail open data from the start (needs registration) |
| D2 | Spark deployment | **Container per task, `local[*]`** | Standalone cluster as default |
| D3 | Table format | **Iceberg** (JDBC catalog) | Plain Parquet + Postgres (simpler, no WAP or time travel) |
| D4 | JVM build tool | **Gradle** (Kotlin DSL) | sbt (more idiomatic for Scala-only) |
| D5 | Executor | **LocalExecutor** (Celery as a profile, not built: §19) | CeleryExecutor by default |
| D6 | CI platform | **GitHub Actions** | GitLab CI / none for now |
| D7 | Simulator language | **Java 21** | Scala |
| D8 | Object storage | **SeaweedFS** | Garage; MinIO if your organization licenses it |
| D9 | Coverage scope | **95 % line + branch, per module** | 95 % line only / aggregate only |

---

## 18. What a review of everything has changed

After Phase 6, all code was read once more against this plan *(review, 2026-12-27)*. It changed how the platform explains itself
([ADR-0020](adr/0020-logs-and-comments.md)) and what it protects ([security](security.md)), and it found these faults:

| Fault | Now |
|---|---|
| One message without content stopped `ry11` for good | It is a dead letter like any other |
| A correction that was taken back never reached the partner | The last delivery counts, not whether these bytes were ever sent |
| A file that was replaced during a transfer could arrive half old and half new, or be archived unread | It is left for the next run |
| `ry16` refused wagon reports that were too late for the daily run, although it is the way to load them | It takes them all |
| Endless lines or values in a partner's file could fill the memory, and block all other files | They are refused |
| The container that cleans Airflow's database had more rights than all others | It has none, like them |
| Every task that read landed files left a connection to the object store open | It closes it |
| `ry10` failed on a brand-new stack if it ran before `ry02` | Consignment notes wait for the next run |

---

## 19. What was planned and not built

Everything else in this document exists. These parts do not, and nothing depends on them *(review)*:

| Planned | Why it is missing | When it would make sense |
|---|---|---|
| Profile `celery`: a queue and several workers | On one machine it only adds containers. Tasks launch work and do not do it, so one process can look after all of them | More than one machine for Airflow. With Kubernetes, rather its own executor |
| Profile `spark-cluster` | The largest job takes 15 seconds in one container ([performance](performance.md)). On the same machine a cluster would be slower | Jobs that need more memory than one machine has |
| `.devcontainer` | All tools run in containers already (`compose.tools.yaml`) | Somebody who wants to work inside VS Code's container |
| Operational points from ERA RINF, files from an S3 bucket of a partner | Optional from the start, and no DAG needs them | A real network, or a partner who offers it |
| FTPS | The FTP server of the simulation does not offer it | Before a real partner uses FTP ([security](security.md)) |
| `gold.wagon_trip`, `gold.wagon_utilisation_weekly` | No DAG and no dashboard asks for them | Somebody who does |
| A read API, a learned arrival forecast | Named as stretch goals in §1 | — |

---

## Appendix A: pattern catalog

| Category | Pattern | Where |
|---|---|---|
| Integration (EIP) | Content-based router | ry05 |
| | Dead-letter channel / quarantine | ry05, ry07, ry11 (DLQ topic) |
| | Normalizer / canonical data model | ry07 |
| | Claim check | All DAGs (XCom carries references only) |
| | Idempotent receiver | ry04 (sha256 registry) |
| | Message store / waybill | Manifests + `ops.file_registry` |
| | Wire tap | OpenLineage events |
| Data engineering | Medallion zones | §4.3 |
| | Write-Audit-Publish | ry12, ry13, ry14 |
| | SCD Type 2 | ry10 |
| | Bitemporal facts | ry08 |
| | High-watermark incremental with overlap | ry10 |
| | Affected-partition recompute | ry07 → ry12, ry08 → ry13 |
| | Survivorship deduplication | ry07 |
| | As-of snapshot isolation (time travel) | ry14 |
| | Replay from immutable raw | ry16 |
| | Delivery ledger (outbox) | ry18 |
| | Compaction and retention | ry17 |
| | Conservation-law data-quality checks | ry12, ry13 |
| Software design | Hexagonal / ports and adapters | JVM modules |
| | Functional core, imperative shell | Spark `transform` vs `run`; planner |
| | Template Method | `SparkJob`, `ingest_pipeline` TaskGroup |
| | Factory | ry04 DAG factory |
| | Strategy | Completeness strategies, parsers per format |
| | Chain of responsibility | Classifier sniffers |
| | Value object | `WagonNumber`, `TrainUid`, `LocationCode` |
| | Sealed ADT + accumulated validation | Domain events, `Validation` |
| | Dependency injection of `Clock` | All JVM jobs |
| Airflow | TaskFlow, Assets, asset expressions, AssetOrTimeSchedule | §8.4 |
| | Dynamic task mapping + `map_index_template` | ry04, ry09, ry16, ry17, ry18 |
| | Deferrable operators + custom trigger | ry04 |
| | Pools, branching, trigger rules, TaskGroups | throughout |
| | Params forms | ry03, ry16 |
| | Custom Timetable plugin | ry18 |
| | Notifiers, Deadline Alerts | ry01, ry15 |
| Testing | Test pyramid, contract tests | §11 |
| | Fault injection at the right moment (chaos) | `e2e/chaos` |
| | Property-based and oracle testing | domain, planner |
| | Golden datasets with ground truth | simulator + e2e |
| | Mutation, idempotency, chaos tests | nightly |

## Appendix B: glossary

| Term | Meaning |
|---|---|
| **RU** | Railway undertaking: the operator that runs trains and owns or leases wagons |
| **IM** | Infrastructure manager: owns the network, allocates paths, reports delays |
| **TAF TSI** | EU Technical Specification for Interoperability, Telematics Applications for Freight: standard messages for train and wagon data exchange |
| **UIC wagon number** | 12-digit European wagon identifier with a self-check digit |
| **CIF** | Common Interface File: the fixed-width timetable format used in Great Britain |
| **TIPLOC** | Timing point location code (GB) |
| **STP** | Short-term planning indicator: Permanent, Overlay, New, Cancellation |
| **Hump** | Raised track in a classification yard; wagons roll by gravity onto sorting tracks |
| **Rip track** | Track where defective (bad-order) wagons are set aside for repair |
| **Dwell time** | Time a wagon spends in a yard between arrival and departure |
| **OTP** | On-time performance |
| **WAP** | Write-Audit-Publish |
| **SCD2** | Slowly changing dimension type 2: full history with validity intervals |
| **CSA** | Connection Scan Algorithm: earliest-arrival routing over timetable connections |
| **Asset** | Airflow 3's data-aware scheduling unit (previously called "Dataset") |
