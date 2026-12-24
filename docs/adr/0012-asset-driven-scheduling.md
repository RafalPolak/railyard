# 0012. Assets link DAGs; Kafka stays on micro-batches

**Status:** accepted, 2026-12-24. The Kafka part was decided by Spike D.

## Decision
Producers emit asset events, consumers schedule on them. No `ExternalTaskSensor` and no `TriggerDagRunOperator` chains.
An event is a wake-up signal: consumers read pending work from the registry, never from the event alone.

`ry11` consumes Kafka every 10 minutes with `Trigger.AvailableNow`. It does **not** use an `AssetWatcher`.

## Why not event-driven Kafka
It works in Airflow 3.4 with `KafkaMessageQueueTrigger`, but each message becomes its own asset event and its own DAG
run. Spike D measured about **12 messages per minute** on one topic. The simulated network emits thousands of events a
day in bursts, so the backlog would never clear.

## Consequences
Event-driven Kafka remains a good fit for rare control messages, for example "partner feed closed".
