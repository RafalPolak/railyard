# 0018. An outage of a minute costs no run, and tests cause outages to prove it

**Status:** accepted, 2026-12-27 (Phase 6)

## Context
Everything was tested with services that work, and in one order: the one in which the tests happened to run. The first runs of
other scenarios and the first chaos runs found five faults:

- Trains whose messages came before their timetable never learned how late they were, if no further messages followed.
- And if they did learn it, `ry13` heard about it only with the next day's delay reports.
- One retry after ten seconds does not outlast a database that restarts, so the run was lost.
- After the death of the scheduler, two containers did the same work at the same time. It went well, by luck.
- On a brand-new stack `ry17` failed, because the lake had no catalog yet.

## Decision
- **Retries grow.** Simple tasks try five times within two and a half minutes, Spark jobs four times within four. `ry01` keeps
  one retry: who asks how things are does not want to wait until they are better.
- **"No new data" means nothing to do**, not only "no new messages". A job that has other work, such as trains whose timetable
  has arrived in the meantime, must not skip what comes after it.
- **Whoever changes the past says so** with the asset `silver.reprocessed`: `ry16` when somebody asks for it, and `ry11` after a
  late timetable. Everything built on silver follows at once.
- **A new attempt clears the track first.** When the scheduler dies, its job containers go on, and Airflow repeats their tasks within
  seconds of its return. Two containers would then write to the same tables. So every job container has the name of its task as
  a label, and the operator removes what it finds under this name. The name begins with the network of the stack: scheduled runs
  have the same names in every stack on a machine, and in the first version two stacks removed each other's containers.
- **Every Spark job runs twice in its tests.** The harness does that by itself and compares all tables and drafts, so new jobs
  are covered without anybody thinking of it.
- **`just chaos` kills services in the middle of their work**, with the worst fault profile, and then compares the lake with the
  truth. It finds the right moment by watching: files that have landed, or a job container that has started. Where nothing but a
  retry can help, the test checks that there was one, so an outage that comes too late does not count as survived.
- **Each scenario has a stack of its own**, with its own project name and no ports. So they can run side by side, next to the
  stack that you use, and every one starts empty. That is how the fault in `ry17` was found.

## Consequences
- A real bug is reported a few minutes later than before.
- The chaos container may use the Docker API, as the scheduler does. No other test container can.
- Scenarios take a quarter of an hour each, so they run every night and not for every change.
