# 0007. One contract for every JVM job

**Status:** accepted, 2026-12-24. The Airflow side is verified by Spike B; the operator follows in Phase 2.

## Decision
Arguments in, one JSON line out (the last line on stdout), and an exit code that says what to do next:

| Exit code | Meaning | Airflow |
|---|---|---|
| 0 | OK | success, JSON line goes to XCom |
| 10 | No new data | skip |
| 20 | Blocking data-quality failure | fail, **no retry** |
| 30 | Input contract violation | fail, **no retry** |
| other | Transient or unexpected | retry with backoff |

## Consequences
- `DockerOperator` covers 0 and 10 (`skip_on_exit_code`). For 20 and 30 it raises a retryable
  `DockerContainerFailedException` that carries the code only in its message, so `RailyardJobOperator` must map them
  to `AirflowFailException`.
- Jobs run and test without Airflow.
