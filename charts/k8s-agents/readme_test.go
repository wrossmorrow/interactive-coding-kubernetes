package k8sagents

import (
	"os"
	"strings"
	"testing"
)

// TestReadmeSlimFrontDoor (issue #466) asserts README.md stays a concise
// front door: the local-dev quickstart and the minimal Helm OCI install stay
// in the README, the heavy operator prose lives in docs/ and on the site, and
// the README links out to all of it.
func TestReadmeSlimFrontDoor(t *testing.T) {
	data, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	readme := string(data)

	// Slim guard: the pre-#466 README was ~49 KB of dense operator prose.
	if len(readme) > 12000 {
		t.Errorf("README.md is %d bytes; issue #466 asks for a slim front door (target <= ~8 KB)", len(readme))
	}

	for _, want := range []string{
		// local-dev quickstart block
		"just check",
		"just dev",
		"node --test ui/app.test.mjs",
		"helm lint charts/k8s-agents",
		// zero-ingress UI tunnel
		"just ui",
		// minimal Helm OCI install
		"oci://ghcr.io/wrossmorrow/charts/k8s-agents",
		// links out to the reference docs and the site
		"docs/ARCHITECTURE.md",
		"docs/SECURITY.md",
		"docs/OPERATIONS.md",
		"https://ick.wrossmorrow.org",
	} {
		if !strings.Contains(readme, want) {
			t.Errorf("README.md missing %q", want)
		}
	}
}

// TestRelocatedReadmeContentHasAHome guards issue #466's "no content
// silently dropped" requirement: every heavy README block that moved out
// must still exist in docs/ or on the site.
func TestRelocatedReadmeContentHasAHome(t *testing.T) {
	repoRoot := "../.."
	checks := []struct {
		name   string
		path   string
		needle string
	}{
		{"architecture diagram + components", "docs/ARCHITECTURE.md", "session-hub (cmd/session-hub)"},
		{"hub endpoint table", "docs/ARCHITECTURE.md", "/internal/analyst/*"},
		{"lifecycle state machine", "docs/ARCHITECTURE.md", "needs_attention"},
		{"split internal listener", "charts/k8s-agents/values.yaml", "internalPort"},
		{"threat model", "docs/SECURITY.md", "Threat model"},
		{"sandbox-isolation NetworkPolicy", "docs/SECURITY.md", "sandbox-isolation"},
		{"egress controls (EGR matrix)", "docs/SECURITY.md", "Egress posture"},
		{"credential proxy detail", "docs/SECURITY.md", "Credential proxy detail"},
		{"env scrubbing list", "docs/SECURITY.md", "Env scrubbing"},
		{"OAuth trusted-proxy contract", "docs/OPERATIONS.md", "proxy-headers"},
		{"identity-header strip prerequisite (operations)", "docs/OPERATIONS.md", "never forward client-supplied"},
		{"deferred value groups have a reference home", "docs/OPERATIONS.md", "publicIngressNamespaces"},
		{"storage-backend matrix (issue #481)", "docs/OPERATIONS.md", "SESSION_S3_FORCE_PATH_STYLE"},
		{"ABS container value reference (issue #481)", "docs/OPERATIONS.md", "abs.container"},
		{"wakeup value reference", "docs/OPERATIONS.md", "intervalSeconds"},
		{"modelCatalog value reference", "docs/OPERATIONS.md", "modelCatalog"},
		{"egress-gate value family", "docs/OPERATIONS.md", "gateDNSServers"},
		{"proctor upgrade runbook", "docs/OPERATIONS.md", "Migration order"},
		{"metrics schema + DuckDB query", "site/guide/mcp-and-telemetry.md", "DuckDB"},
		{"OAuth ingress recipe", "site/tutorials/02-ha-and-oauth.md", "X-Forwarded-User"},
		{"identity-header strip prerequisite (tutorial)", "site/tutorials/02-ha-and-oauth.md", "strip or override"},
		{"never-forward-verbatim warning (tutorial)", "site/tutorials/02-ha-and-oauth.md", "Never forward a client-supplied value verbatim"},
		{"egress-gate rollout prerequisites", "site/tutorials/03-sandbox-security.md", "gateAddress"},
	}
	for _, c := range checks {
		data, err := os.ReadFile(repoRoot + "/" + c.path)
		if err != nil {
			t.Errorf("%s: read %s: %v", c.name, c.path, err)
			continue
		}
		if !strings.Contains(string(data), c.needle) {
			t.Errorf("%s: %s no longer contains %q (content silently dropped?)", c.name, c.path, c.needle)
		}
	}
}
