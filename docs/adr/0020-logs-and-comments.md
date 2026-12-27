# 0020. One line per decision in the log, one sentence per name in the code

**Status:** accepted, 2026-12-27 (review after Phase 6)

## Context
After a run one could see what had come out (`ops.job_runs`, `ops.dq_results`, the lineage), but not what had happened on the way.
Python logged next to nothing. A Spark job logged its start and its failures. Nobody could tell why a day was computed, why a file
was left out, or where the time went.

## Decision
**What is logged**

- *Decisions, with their reason*: which days and why, which files are new, what was refused and why, what was not sent.
- *Every change that others can see*: files stored, moved or booked, tables written, drafts published, watermarks moved, mails
  sent. With numbers.
- *Not* passwords, connection strings or the content of records. Rejected records are in `bronze.*_rejects`, with the reason.
- `INFO` is the normal course of things. `WARNING` means that something was refused, left out or is not as expected, and the work
  goes on. `ERROR` means that the task has failed or data is lost.

**Where**

- What all jobs have in common is logged in one place: `JobRunner` (arguments, result, duration), `LakeTable` (every write, with
  its duration), `DataQuality` (every check that fails), `Outcome` (refused records by reason), `RailyardJobOperator` (the
  container, its exit code). A new job logs all that without a line of its own.
- Everything goes to stderr and ends in the log of the task in Airflow. stdout belongs to the result line (ADR-0007).

**For whom**

- `RAILYARD_LOG_FORMAT=text` is for people and the default. `json` is for a log collector: one object per line, with the id of the
  job run (`dag/run/task/try`) as a field, so that the lines of one run can be found again. Airflow's own logs are JSON already.
- Log4j in Spark jobs, because Spark brings it. Logback in the other Java programs, because it writes JSON by itself.

**Comments**

- Whatever others can use has a sentence that says what it is *for*, or what one has to know that the name does not say. That is
  checked: ruff (`D1`) for Python, Checkstyle for Java, `scripts/test_comments.py` for Scala, `test_integrity.py` for tasks.
- The docstring of a task is also what Airflow shows next to it. Jobs have theirs in `railyard_airflow/jobs.py`.
- Tests are the exception: their names are sentences.

## Consequences
- An unknown value of `RAILYARD_LOG_FORMAT` is an error before the job starts. Otherwise the job would run without any log.
- Forcing a comment does not force a good one. That is left to whoever reads the change.
- The plan wanted JSON only. In the task log of Airflow, where these lines are read nine times out of ten, that is hard to read.
