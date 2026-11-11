#!/bin/bash
# Scaling series: the reference configuration at two intermediate GDELT volumes, 3 repeats each.
# Together with the dev (42) and full (731) reference runs of the t4 series this gives four input sizes
# for the fixed-plus-variable cost fit in scripts/pipeline/scaling_summary.py.
#   quarter = first 183 of the 731 sorted archives, half = first 365
# quarter and half alternate inside each repeat, so slow drift on the cluster affects both alike.
# Usage, as the hadoop user from the unzipped repository on the primary node, AFTER the fresh full run:
#   nohup bash scripts/pipeline/scaling_runs.sh "$COMMIT" > scaling-runs.out 2>&1 &
# Each run writes its own evidence to s3://<bucket>/evidence/project/sc-<profile>-ref-<n>/.
# The series stops at the first failed run.
set -euo pipefail
COMMIT="${1:?pass the source commit}"
LOG=scaling-runs.log

run() {
  local id="$1" profile="$2"
  echo "$(date -u +%FT%TZ) START $id $profile" | tee -a "$LOG"
  if /opt/qk-nb/bin/python scripts/pipeline/execute_project.py --run-id "$id" --profile "$profile" \
       --source-commit "$COMMIT" --resources '{}' > "$id.out" 2>&1; then
    echo "$(date -u +%FT%TZ) DONE  $id" | tee -a "$LOG"
  else
    echo "$(date -u +%FT%TZ) FAIL  $id (see $id.out)" | tee -a "$LOG"
    exit 1
  fi
}

for i in 1 2 3; do
  run "sc-quarter-ref-$i" quarter
  run "sc-half-ref-$i" half
done
echo "$(date -u +%FT%TZ) ALL 6 SCALING RUNS COMPLETE" | tee -a "$LOG"
