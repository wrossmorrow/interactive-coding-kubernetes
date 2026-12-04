#!/bin/bash

set -euo pipefail

SESSION_ID="${1:?Error: Missing required first argument, session_id}"

BUCKET="gs://agentrunner-515823-agentreview-sessions"
KEY="sessions/$SESSION_ID/"

mkdir -p ./backup/sessions/
gcloud storage cp -r "$BUCKET/$KEY" ./backup/sessions/
gcloud storage rm -r "$BUCKET/$KEY"
