#!/bin/bash
# Assessed timing series for the combined pipeline (Tasks 2, 3A, 3B and 4), run on one reference cluster.
# 3 repeats x {dev, full} x {reference, alternative}. Reference and alternative alternate inside
# each repeat, so slow drift on the cluster affects both configurations alike.
#   reference   = the professor's reference resources (DEFAULT_RESOURCES)
#   alternative = Hadoop Streaming map concurrency 8 instead of 4 (Streaming is ~64% of full processing)
# Usage, as the hadoop user from the unzipped repository on the primary node:
#   nohup bash scripts/pipeline/timed_runs.sh "$COMMIT" > timed-runs.out 2>&1 &
# Each run writes its own evidence to s3://<bucket>/evidence/project/<run-id>/. The series stops at
# the first failed run so a systematic fault does not burn hours of cluster time.
set -euo pipefail
COMMIT="${1:?pass the source commit}"
PREFIX="${2:-t4}"
ALT='{"streaming_map_limit": 8}'
LOG=timed-runs.log

run() {
  local id="$1" profile="$2" resources="$3"
  echo "$(date -u +%FT%TZ) START $id $profile $resources" | tee -a "$LOG"
  if /opt/qk-nb/bin/python scripts/pipeline/execute_project.py --run-id "$id" --profile "$profile" \
       --source-commit "$COMMIT" --resources "$resources" > "$id.out" 2>&1; then
    echo "$(date -u +%FT%TZ) DONE  $id" | tee -a "$LOG"
  else
    echo "$(date -u +%FT%TZ) FAIL  $id (see $id.out)" | tee -a "$LOG"
    exit 1
  fi
}

for profile in dev full; do
  for i in 1 2 3; do
    run "$PREFIX-$profile-ref-$i" "$profile" '{}'
    run "$PREFIX-$profile-alt-$i" "$profile" "$ALT"
  done
done
echo "$(date -u +%FT%TZ) ALL 12 RUNS COMPLETE" | tee -a "$LOG"
