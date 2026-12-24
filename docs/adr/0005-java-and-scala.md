# 0005. Java for domain, parsers, CLI and simulator; Scala for Spark and the planner

**Status:** accepted, 2026-12-24

## Decision
- **Java 21:** `domain`, `parsers`, `ingest-cli`, `simulator`. Records and sealed types fit the domain, StAX streams
  large XML, and a plain JVM starts much faster than Spark.
- **Scala 2.13:** `spark-common`, `spark-jobs`, `planner`. It is Spark's native API.

Scala may depend on Java modules, never the other way round.

## Consequences
One implementation of rules such as the UIC check digit serves the CLI, the tests and Spark.
