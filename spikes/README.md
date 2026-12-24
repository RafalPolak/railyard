# Phase 0 spikes

Small, repeatable proofs of the risky integrations. Run them against a running stack (`just up`).

| Spike | Question | Result (2026-12-24) |
|---|---|---|
| [A](a-spark-iceberg/run.sh) | Do Spark 4.1, Iceberg 1.12, SeaweedFS and the JDBC catalog work together? | **Yes.** Write, MERGE, audit branch, fast-forward, history. CI runs it on every push. → ADR 0003, 0008 |
| [B](b-docker-operator/run.sh) | Can Airflow launch jobs through the socket proxy and follow the job contract? | **Yes**, but exit codes 20 and 30 need our own operator to prevent retries. → ADR 0002, 0007 |
| [C](c-ftp-passive/run.sh) | Does passive FTP work from Windows and inside the network? | **Yes**, for clients that ignore the address in the PASV reply. Python does. The server advertises its container address. |
| [D](d-kafka-asset-watcher/run.sh) | Can a Kafka message start a DAG run, and at what rate? | **Yes, but slowly:** one run per message, about 12 a minute. ry11 keeps micro-batches. → ADR 0012 |

The scripts need bash. On Windows, use Git Bash with `MSYS_NO_PATHCONV=1`.
