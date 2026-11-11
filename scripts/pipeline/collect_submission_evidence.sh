#!/bin/bash
# Gather the EMR run evidence and the saved models from S3 into one zip for the submission.
# Run in AWS CloudShell (or anywhere with the AWS CLI and read access to the bucket); no cluster needed.
#   bash collect_submission_evidence.sh [model-run-id]
# The model run defaults to final-full-ref-1, the dated fresh-session submission run.
# Result: s3://$BUCKET/submission/qk-evidence-bundle.zip, unzipped later into the repository root:
#   evidence/project/<run>/...       run.json, logs, resources, reproduction, Task 3B/4 outputs, executed notebook
#   evidence/project/timing-summary-*/
#   models/downside/S0_risk_only/     Spark ML PipelineModel (complete, with learned preprocessing)
#   models/task3b/<candidate>/        Task 3B Spark ML PipelineModels
set -euo pipefail
BUCKET=quant-kings-corpus-043472819396-ap-southeast-2-an
MODEL_RUN="${1:-final-full-ref-1}"
OUT="$HOME/qk-evidence-bundle"
rm -rf "$OUT" "$HOME/qk-evidence-bundle.zip"
mkdir -p "$OUT"

RUNS="combined-dev-01 combined-full-01 $(aws s3 ls s3://$BUCKET/evidence/project/ | awk '{print $2}' | tr -d / | grep -E '^(t4|final|sc|fresh)-' | tr '\n' ' ')"
for r in $RUNS timing-summary-t4 timing-summary-final; do
  aws s3 sync --only-show-errors "s3://$BUCKET/evidence/project/$r" "$OUT/evidence/project/$r"
done
aws s3 sync --only-show-errors "s3://$BUCKET/outputs/project/$MODEL_RUN/downside/models" "$OUT/models/downside"
aws s3 sync --only-show-errors "s3://$BUCKET/outputs/project/$MODEL_RUN/task3b/models" "$OUT/models/task3b"
printf 'model_run=%s\ncollected_utc=%s\nbucket=%s\n' "$MODEL_RUN" "$(date -u +%FT%TZ)" "$BUCKET" > "$OUT/COLLECTED.txt"

(cd "$OUT" && zip -qr "$HOME/qk-evidence-bundle.zip" .)
aws s3 cp --only-show-errors --sse AES256 "$HOME/qk-evidence-bundle.zip" "s3://$BUCKET/submission/qk-evidence-bundle.zip"
du -sh "$OUT"/evidence "$OUT"/models
find "$OUT/evidence/project" -maxdepth 1 -mindepth 1 -type d | wc -l | xargs echo "run folders:"
ls "$OUT/models/downside" "$OUT/models/task3b"
echo "Uploaded s3://$BUCKET/submission/qk-evidence-bundle.zip"
