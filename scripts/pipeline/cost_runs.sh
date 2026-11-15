#!/bin/bash
# Cost-test series: N full-profile runs of the combined pipeline on the current cluster.
# Run as the hadoop user from the unzipped repository on the primary node:
#   nohup bash scripts/pipeline/cost_runs.sh "$COMMIT" cost-spot '{}' > cost-runs.out 2>&1 &
# Unlike timed_runs.sh, a failed run does not stop the series: on Spot nodes a failure is a result,
# recorded honestly. Each run uploads its own evidence to s3://<bucket>/evidence/project/<run-id>/.
set -uo pipefail
COMMIT="${1:?pass the source commit}"
PREFIX="${2:?pass the series prefix, e.g. cost-spot}"
DEFAULT_RESOURCES='{}'
RESOURCES="${3:-$DEFAULT_RESOURCES}"
REPEATS="${4:-3}"
BUCKET="${BUCKET:-quant-kings-corpus-043472819396-ap-southeast-2-an}"
LOG="$PREFIX-runs.log"

for i in $(seq 1 "$REPEATS"); do
  id="$PREFIX-$i"
  echo "$(date -u +%FT%TZ) START $id resources=$RESOURCES" | tee -a "$LOG"
  if /opt/qk-nb/bin/python scripts/pipeline/execute_project.py --run-id "$id" --profile full \
       --source-commit "$COMMIT" --resources "$RESOURCES" > "$id.out" 2>&1; then
    echo "$(date -u +%FT%TZ) DONE  $id" | tee -a "$LOG"
  else
    echo "$(date -u +%FT%TZ) FAIL  $id (see $id.out; series continues)" | tee -a "$LOG"
    aws s3 cp --quiet "$id.out" "s3://$BUCKET/evidence/cost/$id.out"
  fi
done
echo "$(date -u +%FT%TZ) SERIES $PREFIX COMPLETE" | tee -a "$LOG"
aws s3 cp --quiet "$LOG" "s3://$BUCKET/evidence/cost/$LOG"
