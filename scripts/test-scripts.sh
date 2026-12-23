#!/bin/bash
# Behavioral tests for the operator scripts in this directory.
# Stubs gcloud/kubectl/curl/base64/jq-adjacent tooling so no real cloud
# operations happen. Run: bash scripts/test-scripts.sh
set -u

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PARENT="$(cd "$HERE/.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
BIN="$WORK/bin"
LOG="$WORK/calls.log"
FAKE_ID="test-session-123"
FAKE_BUCKET="test-sessions-bucket"

mkdir -p "$BIN"
: > "$LOG"

# --- gcloud stub ---------------------------------------------------------
cat > "$BIN/gcloud" << 'STUB'
#!/bin/bash
echo "gcloud $*" >> "$LOG"
# Copy -r (backup): no-op log only.
for arg in "$@"; do
    if [[ "$arg" == "-r" ]]; then exit 0; fi
    if [[ "$arg" == "--content-type=application/json" ]]; then exit 0; fi
done
# Download (cp <src> <dest>): materialize a fake metadata.json.
dest="${@: -1}"
printf '{"repo":"old/repo","session_id":"test-session-123","state":"closed"}' > "$dest"
STUB

# --- kubectl stub --------------------------------------------------------
cat > "$BIN/kubectl" << 'STUB'
#!/bin/bash
echo "kubectl $*" >> "$LOG"
# Return a fake base64-encoded token on get secret.
if [[ "$*" == *"get secret"* ]]; then
    base64 -w0 <<< "fake-token"
fi
STUB

# --- base64 stub is unnecessary; real base64 works. curl stub:
cat > "$BIN/curl" << 'STUB'
#!/bin/bash
echo "curl $*" >> "$LOG"
if [[ "$*" == *"tools/list"* ]]; then
    echo '{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"a"},{"name":"b"},{"name":"c"},{"name":"d"}]}}'
elif [[ "$*" == *"list_sessions"*"interactive-coding-kubernetes"* ]]; then
    echo '{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"{\"sessions\":[]}"}]}}'
elif [[ "$*" == *"list_sessions"* ]]; then
    echo '{"jsonrpc":"2.0","id":3,"result":{"isError":true}}'
fi
STUB

for f in "$BIN/gcloud" "$BIN/kubectl" "$BIN/curl"; do chmod +x "$f"; done

export PATH="$BIN:$PATH"
export LOG

pass=0
fail=0
ok()   { pass=$((pass+1)); echo "PASS: $1"; }
bad()  { fail=$((fail+1)); echo "FAIL: $1"; }

# --- fix-session.sh ------------------------------------------------------
OUT=$( env -i PATH="$PATH" LOG="$LOG" HOME="$HOME" bash "$HERE/fix-session.sh" "$FAKE_BUCKET" 2>&1 )
rc=$?
if [[ $rc -ne 0 ]] && [[ "$OUT" == *"Error:"* ]]; then
    grep -q "gcloud" "$LOG" && bad "fix-session: missing args attempted gcloud call" || ok "fix-session: refuses to run without required args"
else
    bad "fix-session: missing arg guard failed (rc=$rc got: $OUT)"
fi
: > "$LOG"

# gcloud failure must abort before upload (strict mode).
cat > "$BIN/gcloud" << 'STUB'
#!/bin/bash
echo "gcloud $*" >> "$LOG"
exit 1
STUB
chmod +x "$BIN/gcloud"
OUT=$( env -i PATH="$PATH" LOG="$LOG" HOME="$HOME" bash "$HERE/fix-session.sh" "$FAKE_BUCKET" "owner/repo" "$FAKE_ID" 2>&1 <<< "ok" )
rc=$?
if [[ $rc -ne 0 ]] && ! grep -q -- "--content-type" "$LOG"; then
    ok "fix-session: aborts when download fails (no upload)"
else
    bad "fix-session: strict mode did not abort on gcloud failure (rc=$rc): $OUT"
fi

# happy path: downloads, shows diff, prompts, uploads fixed repo.
cat > "$BIN/gcloud" << 'STUB'
#!/bin/bash
echo "gcloud $*" >> "$LOG"
for arg in "$@"; do
    if [[ "$arg" == "-r" ]]; then exit 0; fi
    if [[ "$arg" == "--content-type=application/json" ]]; then exit 0; fi
done
dest="${@: -1}"
printf '{"repo":"old/repo","session_id":"test-session-123","state":"closed"}' > "$dest"
STUB
chmod +x "$BIN/gcloud"
: > "$LOG"
OUT=$( env -i PATH="$PATH" LOG="$LOG" HOME="$HOME" bash "$HERE/fix-session.sh" "$FAKE_BUCKET" "owner/repo" "$FAKE_ID" 2>&1 <<< "ok" )
if [[ -f /tmp/metadata.fixed.json ]] && jq -e '.repo == "owner/repo"' /tmp/metadata.fixed.json > /dev/null \
   && grep -q -- "gs://$FAKE_BUCKET/sessions/$FAKE_ID/metadata.json" "$LOG" \
   && grep -q -- "--content-type" "$LOG"; then
    ok "fix-session: uploads repo rewritten to target repo"
else
    bad "fix-session: happy path incomplete: $OUT"
fi

# --- rm-session.sh -------------------------------------------------------
: > "$LOG"
OUT=$( cd "$WORK" && env -i PATH="$PATH" LOG="$LOG" HOME="$HOME" bash "$HERE/rm-session.sh" "$FAKE_BUCKET" 2>&1 )
rc=$?
if [[ $rc -ne 0 ]] && ! grep -q "gcloud" "$LOG"; then
    ok "rm-session: refuses to run without required args"
else
    bad "rm-session: missing arg guard failed (rc=$rc got: $OUT)"
fi

: > "$LOG"
OUT=$( cd "$WORK" && env -i PATH="$PATH" LOG="$LOG" HOME="$HOME" bash "$HERE/rm-session.sh" "$FAKE_BUCKET" "$FAKE_ID" <<< "no" 2>&1 )
rc=$?
if [[ $rc -ne 0 ]] && ! grep -q -- "storage rm" "$LOG"; then
    ok "rm-session: aborts without confirmation (no remote delete)"
else
    bad "rm-session: proceed-to-delete without confirmation (rc=$rc)"
fi

: > "$LOG"
OUT=$( cd "$WORK" && env -i PATH="$PATH" LOG="$LOG" HOME="$HOME" bash "$HERE/rm-session.sh" --yes "$FAKE_BUCKET" "$FAKE_ID" 2>&1 )
rc=$?
if [[ $rc -eq 0 ]] && grep -q -- "storage rm -r gs://$FAKE_BUCKET/sessions/$FAKE_ID/" "$LOG"; then
    ok "rm-session: --yes skips prompt and deletes"
else
    bad "rm-session: --yes did not delete (rc=$rc): $OUT"
fi

: > "$LOG"
OUT=$( cd "$WORK" && env -i PATH="$PATH" LOG="$LOG" HOME="$HOME" bash "$HERE/rm-session.sh" --yes "gs://$FAKE_BUCKET" "$FAKE_ID" 2>&1 )
rc=$?
if [[ $rc -eq 0 ]] && grep -q -- "storage rm -r gs://$FAKE_BUCKET/sessions/$FAKE_ID/" "$LOG" && ! grep -q "gs://gs://" "$LOG"; then
    ok "rm-session: strips gs:// prefix from bucket argument"
else
    bad "rm-session: gs:// prefix handling failed (rc=$rc): $OUT"
fi

# --- no hardcoded secrets/prod identifiers in operator scripts -----------
# Regression guard for issue #485: scripts must not embed literal GCS buckets
# or session UUIDs.
HARD=$(grep -rlE 'gs://[a-z0-9-]+|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}' "$HERE" --include='*.sh' | grep -v test-scripts.sh || true)
if [[ -z "$HARD" ]]; then
    ok "scripts: no hardcoded buckets or session UUIDs"
else
    bad "scripts: hardcoded identifiers found in: $HARD"
fi

# --- check-mcp.sh --------------------------------------------------------
cat > "$BIN/kubectl" << 'STUB'
#!/bin/bash
echo "kubectl $*" >> "$LOG"
exit 1
STUB
chmod +x "$BIN/kubectl"
: > "$LOG"
OUT=$( env -i PATH="$PATH" LOG="$LOG" HOME="$HOME" bash "$HERE/check-mcp.sh" 2>&1 )
rc=$?
if [[ $rc -ne 0 ]]; then
    ok "check-mcp: fails when kubectl get secret fails"
else
    bad "check-mcp: kubectl failure exited 0"
fi

cat > "$BIN/kubectl" << 'STUB'
#!/bin/bash
echo "kubectl $*" >> "$LOG"
if [[ "$*" == *"get secret"* ]]; then
    base64 -w0 <<< "fake-token"
fi
STUB
chmod +x "$BIN/kubectl"
: > "$LOG"
OUT=$( env -i PATH="$PATH" LOG="$LOG" HOME="$HOME" bash "$HERE/check-mcp.sh" 2>&1 )
rc=$?
if [[ $rc -eq 0 ]] && grep -q "tools/list" "$LOG"; then
    ok "check-mcp: happy path exits 0"
else
    bad "check-mcp: happy path failed (rc=$rc): $OUT"
fi

# --- go-test-retry.py ----------------------------------------------------
if OUT=$(PYTHONDONTWRITEBYTECODE=1 python3 -m unittest "$HERE/test_go_test_retry.py" 2>&1); then
    ok "go-test-retry: unit tests pass"
else
    bad "go-test-retry: unit tests failed: $OUT"
fi

echo
echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
