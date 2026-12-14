#!/bin/bash
set -euo pipefail

BUCKET="gs://agentrunner-515823-agentreview-sessions"

for SID in 01a2686c-e1c3-74c3-b5e4-a4ccf479e4b1 01a267c6-23a7-77d6-b71c-f2ba8c3fc5cd; do

  kubectl -n session-system exec session-hub-db-1 -- \
    psql -U postgres -d sessionhub -At -c \
    "SELECT jsonb_pretty(metadata) FROM sessions WHERE session_id = '$SID';" \
    > "/tmp/$SID.metadata.json"

   gcloud storage cp "$BUCKET/sessions/$SID/metadata.json" "/tmp/$SID.old.json" \
     && diff -u <(jq -S . "/tmp/$SID.old.json") <(jq -S . "/tmp/$SID.metadata.json") \
     || true
  
    read -r -p "Type 'ok' to continue: " input
    if [[ "$input" == "ok" ]]; then
        gcloud storage cp --content-type=application/json \
            "/tmp/$SID.metadata.json" \
            "$BUCKET/sessions/$SID/metadata.json"
    fi

done

