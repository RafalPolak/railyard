#!/usr/bin/env bash
# Spike D: copies the DAG into the live DAG folder, sends a burst, reports, and cleans up.
set -euo pipefail
cd "$(dirname "$0")/../.."
compose() { docker compose --profile streaming "$@"; }
sql() { compose exec -T airflow-postgres psql -qtAX -U airflow -c "$1"; }
topic() { compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --topic spike-d "$@"; }
cleanup() {
  rm -f airflow/dags/spike_d_kafka.py
  compose exec -T airflow-scheduler sh -c \
    'airflow dags delete -y spike_d_kafka; airflow connections delete kafka_spike' >/dev/null 2>&1 || true
  topic --delete >/dev/null 2>&1 || true
}
trap cleanup EXIT
topic --create --if-not-exists --partitions 1 >/dev/null
compose exec -T airflow-scheduler airflow connections add kafka_spike --conn-json \
  '{"conn_type":"kafka","extra":{"bootstrap.servers":"kafka:9092","group.id":"spike-d","auto.offset.reset":"earliest"}}' >/dev/null
cp spikes/d-kafka-asset-watcher/spike_d_kafka.py airflow/dags/
compose exec -T airflow-dag-processor airflow dags reserialize >/dev/null 2>&1

# Passes when a message starts a run. The number to read is the rate: it decides whether
# event-driven scheduling can replace micro-batches for a high-volume topic (ADR-0012).
messages=200
seq "$messages" | compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic spike-d
sleep 45
stats=$(sql "select count(*), coalesce(round(60 * (count(*) - 1) / nullif(extract(epoch from
  max(e.timestamp) - min(e.timestamp)), 0), 1), 0) from asset_event e
  join asset a on a.id = e.asset_id where a.name = 'spike.kafka'")
runs=$(sql "select count(*) from dag_run where dag_id = 'spike_d_kafka' and state = 'success'")
echo "messages=$messages asset_events=${stats%|*} events_per_minute=${stats#*|} successful_runs=$runs"
if (( runs > 0 )); then echo "SPIKE D PASSED"; else echo "SPIKE D FAILED"; exit 1; fi
