# How long it takes, and how much memory

`just volume` plays the golden scenario with ten times the wagons on a stack of its own, and `just volume 1` with the usual
number. Both compare the lake with the truth afterwards. Measured on 2026-12-27: Windows 11 with Rancher Desktop, 24 cores,
64 GB, next to a second stack without work.

| | Usual | Ten times |
|---|---|---|
| Wagons | 1,500 | 15,000 |
| Wagon movements in three days | 26,396 | 265,551 |
| Changes in the fleet database | 6,759 | 67,537 |
| **From the partners' servers to the last figure** | **8.7 min** | **8.9 min** |
| Longest single job | 12.5 s | 15.5 s |
| Most memory that a job used, of 3 GB | 1.0 GB | 1.2 GB |
| All services together, at most | 3.1 GB | 3.6 GB |

From nothing to a healthy stack takes 40 to 90 seconds once the images are there.

## What that means

**The time goes into starting, not into computing.** More than sixty Spark containers start, two at a time. Even `publish`, which
only moves a few pointers, takes five seconds. The largest job, `wagon-events-silver`, takes 12 seconds for 17,582 lines and
15.5 seconds for 176,895.

| Job | Usual | Ten times |
|---|---|---|
| `wagon-events-silver`: two partners' reports become events | 12.1 s | 15.5 s |
| `yard-dwell-gold`: how long wagons waited | 12.4 s | 14.0 s |
| `fleet-scd2`: the history of the fleet | 12.5 s | 13.8 s |
| `wagon-eta-gold`: forecasts with wagons that compete for trains | 11.3 s | 12.5 s |
| `bronze-load`: from files to tables | 10.1 s | 11.5 s |

So on a machine like this one there is room for more than ten times the wagons before anything has to change.

**If it ever gets slow**, this is the order:

1. More Spark jobs at the same time: the pool `spark_jobs` has two places, so that a laptop can do it. Each takes about 1 GB, and
   may take 3.
2. Fewer containers: jobs that always follow each other could share one. `ry14` does that already.
3. More memory per job: `mem_limit` in `task_groups/ingest.py`. Nothing comes close to the limit today.

The test fails if the whole way takes more than 45 minutes, a job more than five, a job needs more than 90 % of its memory, or
the services more than 8 GB. These limits are for a small CI machine, not for this one.

**What was not measured:** more *files* instead of larger ones, months of history, and several scenarios at once. Tables are
split by day and only the affected days are computed again, so history should not matter much. That is an expectation, not a
result.
