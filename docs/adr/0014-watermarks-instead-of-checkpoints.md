# 0014. Kafka offsets are a watermark that the DAG commits, not a streaming checkpoint

**Status:** accepted, 2026-12-25 (Phase 3). Replaces the part of ADR-0012 that names `Trigger.AvailableNow`.

## Context
The plan was Structured Streaming with `Trigger.AvailableNow` and a checkpoint in object storage. Two problems:

- A checkpoint needs a Hadoop file system. For S3 that means `hadoop-aws` and the full AWS SDK bundle, several hundred
  megabytes next to Iceberg's own S3 client that we already have.
- The checkpoint moves on when *bronze* is written. If silver fails afterwards, the next run sees no new messages and
  nobody works out the affected days.

## Decision
`ry11` reads a range of offsets as an ordinary batch. The range starts at a watermark in `ops.watermarks`, which the DAG
writes only after silver and its checks have worked. `ry10` does the same with `updated_at`.

- Reading again is normal, so writing has to be repeatable: a message is recognised by topic id, partition and offset.
- The watermark holds the topic *id*, not only its name. After a topic has been deleted and created again, the old
  offsets mean nothing, and reading starts from the beginning.
- One run takes at most 200,000 messages per partition. A long backlog is worked off in portions.
- If messages have expired before we read them, the job says how many and goes on.

## Consequences
- One mechanism for both incremental sources, visible in one table, and reset with one `DELETE`.
- The effect is exactly once in bronze and silver. Dead letters are sent *at least* once; their headers carry the original
  offset, so that a reader can tell.
- Lower latency than a few minutes would need real streaming, and then this decision has to be looked at again.
