package piconfig

import "strings"

var scrubbedExact = map[string]bool{
	"SESSION_HUB_TOKEN":              true,
	"SESSION_SINK_TOKEN":             true,
	"DEPLOYMENT_INGEST_TOKEN":        true,
	"SESSION_ANALYST_TOKEN":          true,
	"SESSION_HUB_MCP_TOKENS":         true,
	"SESSION_HUB_MCP_TOKEN":          true,
	"MCP_TOKENS_FILE":                true,
	"AGENT_GATEWAY_TOKEN":            true,
	"MOTHERDUCK_TOKEN":               true,
	"GOOGLE_APPLICATION_CREDENTIALS": true,
	"PI_SESSIOND_TOKEN":              true,
	"GITHUB_TOKEN":                   true,
	"GH_TOKEN":                       true,
	"GITHUB_APP_ID":                  true,
	"GITHUB_APP_INSTALLATION_ID":     true,
	"GITHUB_APP_PRIVATE_KEY_PATH":    true,
}

var scrubbedPrefixes = []string{
	"AWS_",
	"WEB_AWS_",
	"GCP_",
	"CLOUDSDK_",
	"INFISICAL_",
}

// ScrubEnv returns a copy of env with hub tokens, gateway tokens, and cloud
// credentials removed so tool calls executed by pi cannot read them.
// EGR-14a (issue #407) note: SESSION_HUB_TOKEN / SESSION_ANALYST_TOKEN no
// longer ride the sandbox env at all on the envoy backend (they live in the
// envoy sidecar's SDS files), and the daemon RPC bearer moved to
// PI_SESSIOND_TOKEN (also scrubbed here). Accepted residual: PI_SESSIOND_TOKEN
// stays readable via /proc/1/environ, but it only grants control of the
// agent's own daemon — closing that fully is EGR-14b territory.
func ScrubEnv(env []string, extra map[string]string) []string {
	out := make([]string, 0, len(env)+len(extra))
	seen := make(map[string]bool, len(extra))
	for _, kv := range env {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if shouldScrub(k) {
			continue
		}
		if _, override := extra[k]; override {
			continue
		}
		out = append(out, kv)
	}
	for k, v := range extra {
		if seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, k+"="+v)
	}
	return out
}

func shouldScrub(key string) bool {
	if scrubbedExact[key] {
		return true
	}
	for _, p := range scrubbedPrefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}
