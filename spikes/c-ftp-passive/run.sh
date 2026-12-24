#!/usr/bin/env bash
# Spike C: the same client from the host (through published ports) and from inside the network.
set -euo pipefail
cd "$(dirname "$0")/../.."
set -a; . ./.env; set +a
export FTP_PARTNER_A_PASSWORD
"${PYTHON:-python}" spikes/c-ftp-passive/spike.py 127.0.0.1 "$FTP_PORT"
docker compose exec -T -e FTP_PARTNER_A_PASSWORD airflow-scheduler \
  python - ftp 21 < spikes/c-ftp-passive/spike.py
