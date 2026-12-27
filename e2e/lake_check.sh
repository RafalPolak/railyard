#!/usr/bin/env bash
# Runs lake_vs_truth.scala in the Spark shell of the job image: lake_check.sh <scenario>. The shell exits with 0 even
# after a compile error, so only the final word of the script counts.
set -uo pipefail
export SCENARIO="${1:-dst_weekend}" DAMAGE=mild FORECASTS=no
# These two play the golden scenario, one with many more faults, one with many more wagons.
case "$SCENARIO" in
  dst_weekend) FORECASTS=yes ;;
  chaos) SCENARIO=dst_weekend DAMAGE=harsh ;;
  volume) SCENARIO=dst_weekend ;;
esac
spark-shell --master "local[2]" --driver-memory 2g --driver-class-path "/opt/railyard/lib/*" \
  --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=2 --conf spark.log.level=ERROR \
  -i /e2e/lake_vs_truth.scala </dev/null 2>&1 | tee /tmp/lake-check.log | grep -vE '^(scala>|import |val |def |type |$)'
grep -q '^LAKE CHECK PASSED' /tmp/lake-check.log
