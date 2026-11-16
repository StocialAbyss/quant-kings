#!/bin/bash
# Collect saved evidence/models without starting a cluster. Default run: config/submission.json.
# Set QK_BUCKET and optionally QK_REGION. A positional run ID overrides the manifest.
set -euo pipefail
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
exec python3 "$SCRIPT_DIR/collect_submission_evidence.py" "$@"
