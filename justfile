# Railyard tasks. The host needs Docker, Python 3 and just (`uv tool install rust-just`).
# Recipes stay free of shell tricks because they run in PowerShell on Windows and sh elsewhere.
set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]

python := if os_family() == "windows" { "python" } else { "python3" }
stack := "docker compose --profile streaming"
tools := "docker compose -f compose.tools.yaml"

# On Linux, files that tools write to the checkout should belong to you.
export TOOLS_UID := if os() == "linux" { `id -u` } else { "50000" }

# List the recipes
default:
    @just --list

# Create .env with fresh secrets (keeps existing values)
init:
    {{python}} scripts/init_env.py

# Build the runtime images
build:
    {{tools}} run --rm jvm gradle --console=plain :simulator:installDist :ingest-cli:installDist :spark-jobs:installDist
    docker compose build airflow-init simulator
    docker build -t railyard/ingest-cli:dev jvm/ingest-cli/build/install/ingest-cli
    docker build -t railyard/spark-base:dev -f jvm/docker/spark-base.Dockerfile jvm/docker
    docker build -t railyard/spark-jobs:dev jvm/spark-jobs/build/install/spark-jobs

# Build the image that tests and linters run in
build-test:
    {{tools}} build py

# Start the stack and wait until it is healthy
up: init build
    {{stack}} up -d --wait

# Stop the stack, keep the data
down:
    {{stack}} --profile e2e down
    {{tools}} down

# Stop the stack and DELETE all its data
[confirm("Delete every railyard volume (databases, lake, logs)? [y/N]")]
reset:
    {{stack}} --profile e2e down --volumes

# Show service status
ps:
    {{stack}} ps -a

# Follow logs, of all services or one: just logs airflow-scheduler
logs svc="":
    {{stack}} logs -f --tail 100 {{svc}}

# Trigger a DAG: just trigger ry01_signal_check
trigger dag:
    {{stack}} exec airflow-scheduler airflow dags trigger {{dag}}

# Publish a scenario from the command line: just sim --scenario=storm --days=2 (--help lists the options)
sim *options:
    {{stack}} run --rm simulator generate {{options}}

# Play a scenario that starts today: just live --speed=60 plays an hour per minute
live *options:
    {{stack}} run --rm simulator run {{options}}

# Query the lake: just sql "SELECT count(*) FROM lake.silver.wagon_event"
sql query:
    {{stack}} --profile e2e run --rm --entrypoint bash lake-check /e2e/sql.sh "{{query}}"

# Accept a changed simulator output as the new golden data
golden:
    {{tools}} run --rm jvm gradle --console=plain :simulator:updateGolden

# Load past intervals of a DAG: just backfill ry09_weather_enrichment 2026-03-27T00:05 2026-03-29T23:05
backfill dag from to:
    {{stack}} exec airflow-scheduler airflow backfill create --dag-id {{dag}} --from-date {{from}} --to-date {{to}} --max-active-runs 3

# All unit and DAG tests with their coverage gates
test: test-scripts test-py test-jvm

test-scripts:
    {{python}} -m unittest discover -s scripts -p "test_*.py"

# Python tests with the 95 % gate; HTML report in airflow/reports
test-py: build-test
    {{tools}} run --rm pytest pytest --cov --cov-report=term-missing --cov-report=xml:reports/coverage.xml --cov-report=html:reports/html

# JVM tests with the 95 % gates; reports in jvm/*/build/reports
test-jvm:
    {{tools}} run --rm jvm gradle --console=plain check

# End-to-end tests against the running stack
e2e: build-test
    {{stack}} run --rm e2e
    {{stack}} run --rm lake-check

# Lint and type-check
lint: build-test
    {{tools}} run --rm py ruff check /repo
    {{tools}} run --rm py ruff format --check /repo
    {{tools}} run --rm py mypy
    {{tools}} run --rm jvm gradle --console=plain spotlessCheck

# Format everything
fmt: build-test
    {{tools}} run --rm py ruff format /repo
    {{tools}} run --rm py ruff check --fix /repo
    {{tools}} run --rm jvm gradle --console=plain spotlessApply
