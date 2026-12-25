#!/usr/bin/env bash
# Runs silver_vs_truth.scala in the Spark shell of the job image. The shell exits with 0 even after a
# compile error, so only the final word of the script counts.
set -uo pipefail
spark-shell --master "local[2]" --driver-class-path "/opt/railyard/lib/*" \
  --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=2 --conf spark.log.level=ERROR \
  -i /e2e/silver_vs_truth.scala </dev/null 2>&1 | tee /tmp/lake-check.log | grep -vE '^(scala>|import |val |def |type |$)'
grep -q '^LAKE CHECK PASSED' /tmp/lake-check.log
