package hub

import (
	"bytes"
	"log"
	"strings"
	"testing"
)

// TestIssuePlannerMCPTokenLogsRefusals covers the PR #688 review warning that
// IssueMCPToken failures were silently swallowed on the create/rejoin paths:
// issuance must never fail the spawn, but a refusal for a planner with a
// concrete repo would leave it without the session-hub MCP tools its prompt
// advertises, so that refusal must at least be logged.
func TestIssuePlannerMCPTokenLogsRefusals(t *testing.T) {
	// Not parallel: log.SetOutput redirects the process-global stdlib log.
	signKey := []byte("issue-planner-mcp-token-internal-test-key")
	tm, err := NewTokenManagerWithSigningKey(signKey)
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{tokens: tm}

	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(oldLog)

	// Happy path: signing-key mode + concrete repo → derived token, no log.
	tok := srv.issuePlannerMCPToken("sess-1", "wrossmorrow/k8s-agents")
	if tok == "" || !strings.HasPrefix(tok, "pmcp_sess-1.") {
		t.Fatalf("issuePlannerMCPToken = %q, want a derived pmcp_ token", tok)
	}
	if logBuf.Len() != 0 {
		t.Fatalf("unexpected log output on successful issuance: %q", logBuf.String())
	}

	// Refusal with a concrete repo (a sessionID containing '.' cannot
	// round-trip the wire format): the spawn proceeds without the token,
	// but the misdelivery must be diagnosable.
	logBuf.Reset()
	if got := srv.issuePlannerMCPToken("sess.bad", "wrossmorrow/k8s-agents"); got != "" {
		t.Fatalf("issuePlannerMCPToken with '.' sessionID = %q, want \"\"", got)
	}
	if out := logBuf.String(); !strings.Contains(out, "sess.bad") || !strings.Contains(out, "wrossmorrow/k8s-agents") {
		t.Fatalf("issuance refusal with a concrete repo was not logged: %q", out)
	}

	// Repo-less planner: the create handler explicitly allows these, so the
	// refusal is expected and stays silent (legacy mode legitimately returns
	// ok=false the same way).
	logBuf.Reset()
	if got := srv.issuePlannerMCPToken("sess-2", "  "); got != "" {
		t.Fatalf("issuePlannerMCPToken with empty repo = %q, want \"\"", got)
	}
	if logBuf.Len() != 0 {
		t.Fatalf("repo-less planner refusal should stay silent, logged: %q", logBuf.String())
	}
}
