#!/bin/bash
set -euo pipefail

BUCKET_NAME="${1:?Error: Missing required first argument, bucket name}"
TARGET_REPO="${2:?Error: Please required second argument, repo (owner/name)}"
SESSION_ID="${3:?Error: Missing required third argument, session_id}"

BUCKET="gs://${BUCKET_NAME#gs://}"
KEY="sessions/$SESSION_ID/metadata.json"

gcloud storage cp "$BUCKET/$KEY" /tmp/metadata.json
jq --arg repo "$TARGET_REPO" '.repo = $repo' /tmp/metadata.json > /tmp/metadata.fixed.json
# diff exits 1 when the files differ, which is expected here (repo is rewritten).
diff -u /tmp/metadata.json /tmp/metadata.fixed.json || true

while true; do
    read -r -p "Type 'ok' to continue: " input
    if [[ "$input" == "ok" ]]; then
        break
    fi
    echo "Invalid input. Please type 'ok'."
done

gcloud storage cp --content-type=application/json /tmp/metadata.fixed.json "$BUCKET/$KEY"
kubectl -n session-system rollout restart deploy/session-hub
