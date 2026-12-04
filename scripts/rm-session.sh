#!/bin/bash

set -euo pipefail

ASSUME_YES=0
SESSION_ID=""
for arg in "$@"; do
    case "$arg" in
        --yes|-y) ASSUME_YES=1 ;;
        *) SESSION_ID="$arg" ;;
    esac
done
SESSION_ID="${SESSION_ID:?Error: Missing required first argument, session_id}"

BUCKET="gs://agentrunner-515823-agentreview-sessions"
KEY="sessions/$SESSION_ID/"

mkdir -p ./backup/sessions/
gcloud storage cp -r "$BUCKET/$KEY" ./backup/sessions/

if [[ "$ASSUME_YES" != "1" ]]; then
    read -r -p "Type 'yes' to REMOVE session $SESSION_ID from $BUCKET (backup saved under ./backup/sessions/): " input
    if [[ "$input" != "yes" ]]; then
        echo "Aborted. Session data kept on remote." >&2
        exit 1
    fi
fi

gcloud storage rm -r "$BUCKET/$KEY"
