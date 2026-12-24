#!/usr/bin/env bash
# Spike B: run inside the scheduler, the only service that can reach the Docker proxy.
set -euo pipefail
cd "$(dirname "$0")/../.."
docker compose exec -T airflow-scheduler python - < spikes/b-docker-operator/spike.py
