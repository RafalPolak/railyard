#!/usr/bin/env bash
# Changes the rules in railyard_airflow/logic in small ways and counts the changes that no test notices (just mutation).
# Works on a copy, because it really does change the code. The tool is no part of the test image: nobody else needs it.
set -euo pipefail
readonly GOAL=75

uv pip install --quiet mutmut==3.10.0
rm -rf /tmp/work && mkdir -p /tmp/work
cp -r /repo/airflow /tmp/work/airflow
cd /tmp/work/airflow
export PYTHONPATH=$PWD/src
python -m mutmut run >/tmp/mutmut.log 2>&1 || { tail -c 3000 /tmp/mutmut.log; exit 1; }
echo "Not noticed:"
python -m mutmut results | sed 's/^ *//'
python -m mutmut export-cicd-stats >/dev/null
python - "$GOAL" <<'END'
import json, pathlib, sys

stats = json.loads(pathlib.Path("mutants/mutmut-cicd-stats.json").read_text())
score = 100 * stats["killed"] / stats["total"]
print(f"{stats['killed']} of {stats['total']} changes noticed: {score:.0f} %, the goal is {sys.argv[1]} %")
sys.exit(score < int(sys.argv[1]))
END
