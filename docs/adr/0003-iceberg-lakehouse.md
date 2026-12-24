# 0003. Medallion zones on Iceberg with a JDBC catalog; Spark 4.1

**Status:** accepted, 2026-12-24. Verified by Spike A.

## Context
We need idempotent upserts, audited publishing, time travel and rollback on plain object storage.

## Decision
Iceberg tables in namespaces `bronze`, `silver`, `gold` and `audit`, with a JDBC catalog in its own Postgres database.

| Component | Version | Why this one |
|---|---|---|
| Spark | 4.1.4, Scala 2.13, Java 21 | Newest minor that Iceberg supports. 4.2 and 4.3 exist, but have no Iceberg runtime |
| Iceberg | 1.12.0 | Newest, and ships `iceberg-spark-runtime-4.1_2.13` |
| PostgreSQL JDBC | 42.7.15 | |

**Upgrade rule:** Spark moves only when `iceberg-spark-runtime-<minor>_2.13` exists. CI re-runs Spike A on every push.

## Consequences
- Spike A proves write, idempotent MERGE, branch isolation, `fast_forward` and snapshot history.
- Pass fully qualified names to Iceberg procedures (`lake.spike.t`). Otherwise Iceberg first looks for a catalog named
  after the schema and logs a stack trace.
- Upgrade path: a REST catalog, without changing any job.
