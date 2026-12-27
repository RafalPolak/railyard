# 0007. One contract for every JVM job

**Status:** accepted, 2026-12-24. Implemented in Phase 2 by `RailyardJobOperator`, `ingest-cli` and `JobRunner`.

## Decision
Arguments in, one JSON line out (the last line on stdout), and an exit code that says what to do next:

| Exit code | Meaning | Airflow |
|---|---|---|
| 0 | OK | success, JSON line goes to XCom |
| 10 | No new data | skip |
| 20 | Blocking data-quality failure | fail, **no retry** |
| 30 | Input contract violation | fail, **no retry** |
| other | Transient or unexpected | retry with backoff, after removing what the attempt before has left behind (ADR-0018) |

```
<image> <job> --run-id dag/run/task/try --as-of 2026-03-30T06:00:00Z --params '{"work": "s3://..."}'
```

- `--as-of` is the time the run stands for. Jobs use it instead of the clock.
- Lists of files travel through object storage. A command line and a result line have room for a URI, not for hundreds.
- The result is the last line that starts with `{"status"`. Logs share the stream, and Spark sometimes has a last word.
- *(Phase 4)* `inputs` and `outputs` in the result name the tables that the job has read and written, as `system:table`
  (`lake:silver.wagon_event`, `warehouse:mart.delay_cause`). They are the source of the lineage (ADR-0015).
- *(review)* Logs go to stderr and say what happened on the way (ADR-0020). `railyard_airflow/jobs.py` names every job and what
  it does; a DAG that asks for another one does not even load.
- Every started container is one row in `ops.job_runs`, whatever its exit code. Mapped tasks add their index to the task,
  `dag/run/task[3]/1`, or only the first of them would be on record *(Phase 5)*.

## Consequences
- `DockerOperator` covers 0 and 10 (`skip_on_exit_code`). For 20 and 30 it raises a retryable
  `DockerContainerFailedException` that carries the code only in its message, so `RailyardJobOperator` must map them
  to `AirflowFailException`.
- Jobs run and test without Airflow.
