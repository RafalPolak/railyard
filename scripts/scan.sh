#!/bin/sh
# Known holes in our images, and mistakes in our Dockerfiles (just scan). Runs inside the Trivy image.
# Fails on what is severe and could be repaired today. Exceptions, each with a reason: .trivyignore.yaml, scan-ignore.rego
set -u
out=/repo/build/security
work=$(mktemp -d)
mkdir -p "$out"
trivy image --quiet --download-db-only && trivy image --quiet --download-java-db-only || exit 2

# Side by side. The shared cache allows only one at a time, so each keeps its own in memory.
scan() {
  name=$1 image=$2
  shift 2
  trivy image --quiet --cache-backend memory --skip-db-update --skip-java-db-update --timeout 15m "$@" \
    "railyard/$image:dev" >"$work/$name.txt" 2>&1
  echo $? >"$work/$name.exit"
}
severe="--scanners vuln --severity HIGH,CRITICAL --ignore-unfixed --ignorefile /repo/.trivyignore.yaml
  --ignore-policy /repo/scripts/scan-ignore.rego --table-mode detailed"

for image in airflow simulator ingest-cli spark-jobs; do
  # Nobody but the Spark project can repair what is inside Spark. That is reported below, but it is not our gate.
  # shellcheck disable=SC2086 # several options on purpose
  scan "gate-$image" $image $severe --skip-dirs opt/spark --exit-code 1 &
  # The list of everything that is inside, for the day when somebody asks "are we affected?"
  scan "sbom-$image" $image --format cyclonedx --output "$out/$image.cdx.json" &
done
# shellcheck disable=SC2086
scan spark spark-jobs $severe --output "$out/spark-distribution.txt" &
trivy config --quiet --severity HIGH,CRITICAL --exit-code 1 --skip-dirs '**/build' --skip-dirs spikes /repo \
  >"$work/gate-config.txt" 2>&1
echo $? >"$work/gate-config.exit"
wait

status=0
for file in "$work"/*.exit; do
  [ "$(cat "$file")" = 0 ] && continue
  status=1
  echo "=== $(basename "$file" .exit)"
  cat "${file%.exit}.txt"
done
echo "Inside the Spark distribution, to be repaired by a new Spark version: $(grep -c CVE- "$out/spark-distribution.txt")" \
  "lines in build/security/spark-distribution.txt"
[ $status = 0 ] && echo "Nothing severe that could be repaired today."
exit $status
