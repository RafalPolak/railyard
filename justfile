# Railyard tasks. The host needs Docker, Python 3 and just (`uv tool install rust-just`).
# Recipes stay free of shell tricks because they run in PowerShell on Windows and sh elsewhere.
set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]

python := if os_family() == "windows" { "python" } else { "python3" }
stack := "docker compose --profile streaming"
# With dashboards and lineage, about 1.5 GB more
full := "docker compose --env-file .env --env-file infra/full.env --profile streaming --profile observability --profile lineage"
every := "docker compose --profile streaming --profile observability --profile lineage --profile e2e"
tools := "docker compose -f compose.tools.yaml"
# Stacks for tests: no host ports, databases in memory, and a name of their own, so that yours is left alone
lab := "docker compose -f compose.yaml -f compose.ci.yaml --profile streaming --profile e2e"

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

# Like `up`, with dashboards (Grafana, http://localhost:3000) and lineage (Marquez, http://localhost:3001)
up-all: init build
    {{full}} up -d --wait

# Stop the stack, keep the data
down:
    {{every}} down
    {{tools}} down

# Stop the stack and DELETE all its data
[confirm("Delete every railyard volume (databases, lake, logs)? [y/N]")]
reset:
    {{every}} down --volumes

# Show service status
ps:
    {{every}} ps -a

# Follow logs, of all services or one: just logs airflow-scheduler
logs svc="":
    {{every}} logs -f --tail 100 {{svc}}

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

# The same against a stack from `up-all`, including dashboards, metrics and lineage
e2e-all: build-test
    {{full}} run --rm e2e
    {{full}} run --rm lake-check

# Would the tests notice if the rules were wrong? PIT for Java, mutmut for Python; 75 % of all changes have to be noticed
mutation: build-test
    {{tools}} run --rm mutmut
    {{tools}} run --rm jvm gradle --console=plain :domain:pitest :parsers:pitest

# Known holes in our images, and a list of all their parts (SBOM) in build/security
scan: init build
    {{tools}} run --rm trivy

# Play a scenario on a fresh stack, judge the result, and throw the stack away: storm, partner_outage or schema_drift
scenario name: init build build-test (_lab-up name)
    {{lab}} -p railyard-{{name}} run --rm e2e /e2e/scenarios/test_{{name}}.py
    {{lab}} -p railyard-{{name}} run --rm lake-check {{name}}
    {{lab}} -p railyard-{{name}} down --volumes

# Kill services in the middle of their work, on a fresh stack
chaos: init build build-test (_lab-up "chaos")
    {{lab}} -p railyard-chaos run --rm chaos /e2e/chaos
    {{lab}} -p railyard-chaos run --rm lake-check chaos
    {{lab}} -p railyard-chaos down --volumes

# Ten times the wagons on a fresh stack: how long, and how much memory? Another factor: just volume 5
volume $VOLUME="10": init build build-test (_lab-up "volume")
    {{lab}} -p railyard-volume run --rm chaos /e2e/volume -s
    {{lab}} -p railyard-volume run --rm lake-check volume
    {{lab}} -p railyard-volume down --volumes

# After a failure the stack stays, so that you can look at it. The next attempt starts with an empty one.
_lab-up name: (_lab-down name)
    {{lab}} -p railyard-{{name}} up -d --wait --scale e2e=0 --scale chaos=0 --scale lake-check=0

_lab-down name:
    {{lab}} -p railyard-{{name}} down --volumes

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
