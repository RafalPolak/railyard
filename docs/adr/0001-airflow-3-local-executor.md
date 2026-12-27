# 0001. Airflow 3 with LocalExecutor by default

**Status:** accepted, 2026-12-24

## Context
We need asset-driven scheduling, deferrable waits and dynamic mapping on one laptop, with a path to production.

## Decision
Airflow 3.4 on Python 3.12, LocalExecutor. Tasks run in the scheduler container, which only launches work: compute
runs in job containers (0002). CeleryExecutor was meant to arrive later as an optional Compose profile. It did not: with one
machine and tasks that only launch work, it would add containers and nothing else (plan §19).

The image is built from the *slim* Airflow image plus the providers in `airflow/requirements.txt`. Versions come from
Airflow's official constraints file, not from a lock file of our own, because that is the only set Airflow tests.

## Consequences
- Fewer containers: the core and streaming profiles together use about 2.5 GB.
- Airflow does not run on Windows, so tests, mypy and coverage run in the `test` stage of the same image.
- The simple auth manager stores its password in plain text. It is for local use only.
