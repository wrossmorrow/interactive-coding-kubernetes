package k8sagents

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// extractYamlBlocks returns the contents of fenced ```yaml code blocks in markdown.
func extractYamlBlocks(t *testing.T, markdown string) []string {
	t.Helper()
	var blocks []string
	var inBlock bool
	var cur []string
	for _, line := range strings.Split(markdown, "\n") {
		trimmed := strings.TrimSpace(line)
		if !inBlock && strings.HasPrefix(trimmed, "```") {
			if trimmed == "```yaml" {
				inBlock = true
				cur = nil
			}
			continue
		}
		if inBlock && trimmed == "```" {
			blocks = append(blocks, strings.Join(cur, "\n"))
			inBlock = false
			continue
		}
		if inBlock {
			cur = append(cur, line)
		}
	}
	if inBlock {
		t.Errorf("unterminated ```yaml block in README.md")
	}
	return blocks
}

var topLevelKeyRe = regexp.MustCompile(`^([A-Za-z][A-Za-z0-9_.-]*):`)

// topLevelKeys returns the top-level mapping keys of a YAML-ish document
// (lines starting at column 0 with a key followed by a colon).
func topLevelKeys(doc string) map[string]bool {
	keys := map[string]bool{}
	for _, line := range strings.Split(doc, "\n") {
		if m := topLevelKeyRe.FindStringSubmatch(line); m != nil {
			keys[m[1]] = true
		}
	}
	return keys
}

// TestReadmeOAuthRecipeMatchesChart verifies that the copy-paste values.yaml
// recipe in the README's "Deploying behind OAuth-ready ingress" section is
// consistent with charts/k8s-agents/values.yaml: every top-level key it uses
// must exist in the chart defaults, and every nested key it sets must appear
// there too.
func TestReadmeOAuthRecipeMatchesChart(t *testing.T) {
	readmeData, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	readme := string(readmeData)

	valuesData, err := os.ReadFile("values.yaml")
	if err != nil {
		t.Fatalf("read values.yaml: %v", err)
	}
	values := string(valuesData)

	blocks := extractYamlBlocks(t, readme)
	var recipe string
	for _, block := range blocks {
		if strings.Contains(block, "auth:") && strings.Contains(block, "proxy-headers") {
			if recipe != "" {
				t.Fatalf("expected exactly one OAuth recipe yaml block in README.md, found multiple")
			}
			recipe = block
		}
	}
	if recipe == "" {
		t.Fatalf("no fenced ```yaml block containing auth:/proxy-headers found in README.md")
	}

	for _, want := range []string{
		"mode: proxy-headers",
		"userHeader:",
		"emailHeader:",
		"allowedUsers:",
		"logoutUrl:",
		"publicUrl: https://",
		"enabled: true",
		"publicIngressNamespaces:",
		"internalIngressNamespaces:",
		"internalPort:",
	} {
		if !strings.Contains(recipe, want) {
			t.Errorf("OAuth recipe missing %q; got:\n%s", want, recipe)
		}
	}

	valuesTop := topLevelKeys(values)
	for key := range topLevelKeys(recipe) {
		if !valuesTop[key] {
			t.Errorf("recipe top-level key %q not present in charts/k8s-agents/values.yaml (top-level keys: %v)", key, keysSorted(valuesTop))
		}
	}

	// Every nested key the recipe sets must appear in values.yaml.
	for _, key := range []string{
		"userHeader:", "emailHeader:", "allowedUsers:", "logoutUrl:",
		"enabled:", "publicIngressNamespaces:", "internalIngressNamespaces:",
		"internalPort:", "mode:", "publicUrl:",
	} {
		if !strings.Contains(values, key) {
			t.Errorf("values.yaml missing nested key %q (recipe sets it)", key)
		}
	}
}

// TestReadmeOAuthGuidePrereqs asserts the operator guide covers the critical
// gateway prerequisite and the auto-include contract.
func TestReadmeOAuthGuidePrereqs(t *testing.T) {
	readmeData, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	readme := string(readmeData)
	for _, want := range []string{
		"strip",                 // gateway must strip/override client-supplied identity headers
		"X-Forwarded-User",      // the default user header contract
		"trust",                 // fail-closed trust-the-proxy contract
		"auto-added",            // sandbox namespace auto-include in the internal rule
		"logoutUrl",             // sign-out link via /api/me
		"networkPolicy.enabled", // fail-closed NetworkPolicy opt-in
	} {
		if !strings.Contains(readme, want) {
			t.Errorf("README.md OAuth guide missing %q", want)
		}
	}
}

func keysSorted(keys map[string]bool) []string {
	sorted := []string{}
	for k := range keys {
		sorted = append(sorted, k)
	}
	return sorted
}

// TestReadmeEgressGateDocs asserts the README documents the issue-#394
// egress-gate value family and its rollout prerequisites (the way the
// proctorCAConfigMap prerequisites are documented).
func TestReadmeEgressGateDocs(t *testing.T) {
	readmeData, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	readme := string(readmeData)
	for _, want := range []string{
		"gateAddress",      // the address value that flips gating on
		"gateCAConfigMap",  // the gate CA ConfigMap value
		"gateAudience",     // the gate token audience value
		"gateDNSServers",   // the pinned resolver value
		"egress-gate-ca",   // the documented CA ConfigMap default
		"K8S_EGRESS_GATE_", // the hub flag/env family is discoverable
		"dnsPolicy",        // the resolver-pinning prerequisite
		"TokenReview",      // the audience must match the gate's TokenReview
	} {
		if !strings.Contains(readme, want) {
			t.Errorf("README.md egress-gate docs missing %q", want)
		}
	}
	// The gate values must also be listed in the chart values table row.
	valuesData, err := os.ReadFile("values.yaml")
	if err != nil {
		t.Fatalf("read values.yaml: %v", err)
	}
	for _, want := range []string{
		"gateAddress:", "gateCAConfigMap:", "gateAudience:", "gateDNSServers:",
	} {
		if !strings.Contains(string(valuesData), want) {
			t.Errorf("values.yaml missing egress-gate key %q", want)
		}
	}
}
