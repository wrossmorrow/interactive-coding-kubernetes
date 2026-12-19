package piconfig

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWriteConfigDirWritesModelsAndAgents(t *testing.T) {
	dir := t.TempDir()
	cat := DefaultCatalog()
	err := WriteConfigDir(dir, WriteOptions{
		Catalog:      cat,
		GatewayToken: "gw-secret",
		AgentsMD:     "# Rules\nBe concise.",
		Attribution: Attribution{
			SessionID:   "sess-123",
			SessionName: "fix-bug",
			SessionKind: "interactive",
			GitHubRepo:  "org/repo",
			GitHubPR:    42,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(filepath.Join(dir, "models.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc piModelsFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	p, ok := doc.Providers["gateway"]
	if !ok {
		t.Fatalf("missing gateway provider: %+v", doc.Providers)
	}
	if p.BaseURL != cat.GatewayEndpoint {
		t.Fatalf("baseUrl = %q, want %q", p.BaseURL, cat.GatewayEndpoint)
	}
	if len(p.Models) != 2 {
		t.Fatalf("models len = %d, want 2", len(p.Models))
	}
	if p.Headers["x-session-id"] != "sess-123" || p.Headers["x-session-kind"] != "interactive" || p.Headers["x-github-pr"] != "42" {
		t.Fatalf("unexpected headers: %+v", p.Headers)
	}
	if p.Headers["Authorization"] != "Bearer gw-secret" {
		t.Fatalf("missing auth header")
	}

	agents, err := os.ReadFile(filepath.Join(dir, "AGENTS.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(agents), "Be concise.") {
		t.Fatalf("unexpected AGENTS.md: %q", string(agents))
	}
}

// TestWriteConfigDirTokenlessGatewayShape pins the EGR-14a (issue #406)
// fallback: with the gateway bearer moved to the in-pod Envoy credential
// proxy, AGENT_GATEWAY_TOKEN is unset and WriteConfigDir must write the
// tokenless shape — apiKey "local", no Authorization header — while
// attribution headers ride unchanged (the credential_injector hop adds the
// real bearer upstream).
func TestWriteConfigDirTokenlessGatewayShape(t *testing.T) {
	dir := t.TempDir()
	cat := DefaultCatalog()
	err := WriteConfigDir(dir, WriteOptions{
		Catalog:      cat,
		GatewayToken: "",
		Attribution: Attribution{
			SessionID:   "sess-123",
			SessionKind: "interactive",
			GitHubRepo:  "org/repo",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "models.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc piModelsFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	p, ok := doc.Providers["gateway"]
	if !ok {
		t.Fatalf("missing gateway provider: %+v", doc.Providers)
	}
	if p.APIKey != "local" {
		t.Errorf("apiKey = %q, want %q (tokenless shape)", p.APIKey, "local")
	}
	if p.AuthHeader {
		t.Errorf("authHeader must be false in the tokenless shape")
	}
	if _, has := p.Headers["Authorization"]; has {
		t.Errorf("tokenless shape must not carry an Authorization header: %+v", p.Headers)
	}
	if p.Headers["x-session-id"] != "sess-123" || p.Headers["x-github-repo"] != "org/repo" {
		t.Errorf("attribution headers must ride unchanged: %+v", p.Headers)
	}
	if strings.Contains(string(raw), "Bearer") {
		t.Errorf("tokenless models.json must not mention any bearer token: %s", raw)
	}
}

// TestWriteConfigDirSanitizesAttributionHeaders pins issue #547: session
// names can carry non-ASCII codepoints (smart quotes, ellipsis) from prompt
// text or UI renames; JS fetch rejects header values with codepoints > 0xFF,
// so provider headers must carry a sanitized, printable-ASCII value.
func TestWriteConfigDirSanitizesAttributionHeaders(t *testing.T) {
	dir := t.TempDir()
	cat := DefaultCatalog()
	err := WriteConfigDir(dir, WriteOptions{
		Catalog:      cat,
		GatewayToken: "gw-secret",
		Attribution: Attribution{
			SessionID:   "sess-\u201c123\u201d",
			SessionName: "fix \u201csmart\u201d issue \u2026",
			SessionKind: "interactive\n",
			GitHubRepo:  "org/repo",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "models.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc piModelsFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	p, ok := doc.Providers["gateway"]
	if !ok {
		t.Fatalf("missing gateway provider: %+v", doc.Providers)
	}
	if got := p.Headers["x-session-name"]; got != "fix smart issue" {
		t.Fatalf("x-session-name = %q, want %q", got, "fix smart issue")
	}
	if got := p.Headers["x-session-id"]; got != "sess-123" {
		t.Fatalf("x-session-id = %q, want %q", got, "sess-123")
	}
	if got := p.Headers["x-session-kind"]; got != "interactive" {
		t.Fatalf("x-session-kind = %q, want %q", got, "interactive")
	}
	for k, v := range p.Headers {
		for i := 0; i < len(v); i++ {
			if v[i] < 0x20 || v[i] > 0x7E {
				t.Fatalf("header %s = %q contains non-printable-ASCII byte %d", k, v, v[i])
			}
		}
	}
}

func TestScrubEnvRemovesSecrets(t *testing.T) {
	in := []string{
		"PATH=/usr/bin",
		"HOME=/home/node",
		"SESSION_HUB_TOKEN=super-secret",
		"DEPLOYMENT_INGEST_TOKEN=deploy-secret",
		"AGENT_GATEWAY_TOKEN=gw-secret",
		"AWS_SECRET_ACCESS_KEY=aws-secret",
		"GOOGLE_APPLICATION_CREDENTIALS=/etc/gcp.json",
		"MOTHERDUCK_TOKEN=md-secret",
	}
	out := ScrubEnv(in, map[string]string{
		"PI_CODING_AGENT_DIR": "/tmp/pi",
		"SESSION_KIND":        "interactive",
	})
	joined := strings.Join(out, "\n")
	for _, forbidden := range []string{"SESSION_HUB_TOKEN", "DEPLOYMENT_INGEST_TOKEN", "AGENT_GATEWAY_TOKEN", "AWS_SECRET_ACCESS_KEY", "GOOGLE_APPLICATION_CREDENTIALS", "MOTHERDUCK_TOKEN"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("env still contains %s: %v", forbidden, out)
		}
	}
	if !strings.Contains(joined, "PATH=/usr/bin") || !strings.Contains(joined, "PI_CODING_AGENT_DIR=/tmp/pi") {
		t.Fatalf("expected safe/extra env vars preserved: %v", out)
	}
}

// TestScrubEnvRemovesHubMCPToken pins issue #683: the per-session MCP bearer
// is scrubbed from the inherited env (mirroring SESSION_ANALYST_TOKEN) so
// ambient inheritance cannot leak it into tool calls.
func TestScrubEnvRemovesHubMCPToken(t *testing.T) {
	out := ScrubEnv([]string{
		"PATH=/usr/bin",
		"SESSION_HUB_MCP_TOKEN=pmcp_sess-1.deadbeef",
		"SESSION_HUB_MCP_TOKENS=[{\"token\":\"t\"}]",
	}, nil)
	joined := strings.Join(out, "\n")
	for _, forbidden := range []string{"SESSION_HUB_MCP_TOKEN=", "SESSION_HUB_MCP_TOKENS"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("env still contains %s: %v", forbidden, out)
		}
	}
	if !strings.Contains(joined, "PATH=/usr/bin") {
		t.Fatalf("safe env dropped: %v", out)
	}
}

// TestWriteConfigDirPlannerMCPRegistration pins issue #683: the planner
// provisioning path emits the session-hub streamable-HTTP MCP entry
// (url = <hub>/mcp, env-expanded Authorization header) into mcp.json,
// and non-planner kinds (empty MCPServerURL) get no mcp.json.
func TestWriteConfigDirPlannerMCPRegistration(t *testing.T) {
	dir := t.TempDir()
	err := WriteConfigDir(dir, WriteOptions{
		Catalog:      DefaultCatalog(),
		AgentsMD:     "# Planner",
		MCPServerURL: "http://session-hub.session-system.svc.cluster.local:8787",
		Attribution:  Attribution{SessionID: "sess-1", SessionKind: "planner"},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "mcp.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		MCPServers map[string]struct {
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal mcp.json: %v; body=%s", err, raw)
	}
	srv, ok := doc.MCPServers["session-hub"]
	if !ok {
		t.Fatalf("missing session-hub MCP server: %s", raw)
	}
	if srv.URL != "http://session-hub.session-system.svc.cluster.local:8787/mcp" {
		t.Fatalf("url = %q", srv.URL)
	}
	if got := srv.Headers["Authorization"]; got != "Bearer ${SESSION_HUB_MCP_TOKEN}" {
		t.Fatalf("Authorization header = %q; the raw token must never be written to disk", got)
	}

	// A trailing slash on the hub URL must not produce a double slash.
	dir2 := t.TempDir()
	if err := WriteConfigDir(dir2, WriteOptions{MCPServerURL: "http://hub:8787/"}); err != nil {
		t.Fatal(err)
	}
	raw2, err := os.ReadFile(filepath.Join(dir2, "mcp.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw2), "http://hub:8787/mcp") {
		t.Fatalf("unexpected url in %s", raw2)
	}

	// Non-planner kinds (no MCPServerURL) must not get an mcp.json.
	dir3 := t.TempDir()
	if err := WriteConfigDir(dir3, WriteOptions{Catalog: DefaultCatalog()}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir3, "mcp.json")); !os.IsNotExist(err) {
		t.Fatalf("non-planner WriteConfigDir must not write mcp.json (err=%v)", err)
	}
}
