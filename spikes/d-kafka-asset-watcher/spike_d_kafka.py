"""Spike D: does a Kafka message start a DAG run, and what does a burst of messages do?"""

import pendulum
from airflow.providers.apache.kafka.triggers.msg_queue import KafkaMessageQueueTrigger
from airflow.sdk import Asset, AssetWatcher, dag, task

SPIKE_TOPIC = Asset(
    "spike.kafka",
    watchers=[
        AssetWatcher(
            name="spike_topic",
            trigger=KafkaMessageQueueTrigger(
                topics=["spike-d"],
                kafka_config_id="kafka_spike",
                apply_function="builtins.str",
                poll_interval=1,
            ),
        )
    ],
)


@dag(
    schedule=[SPIKE_TOPIC],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
)
def spike_d_kafka():
    @task
    def count_events(triggering_asset_events=None) -> int:
        return sum(len(events) for events in triggering_asset_events.values())

    count_events()


spike_d_kafka()
