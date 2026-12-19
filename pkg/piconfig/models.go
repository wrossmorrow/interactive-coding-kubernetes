// Package piconfig writes model-agnostic Agent Router models.json catalogs and
// AGENTS.md files for pi, and scrubs sensitive credentials from the pi child
// process environment.
package piconfig

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ModelSpec describes a single model exposed through an OpenAI-compatible
// Agent Router endpoint.
type ModelSpec struct {
	Provider      string   `json:"provider"`
	ID            string   `json:"id"`
	Name          string   `json:"name,omitempty"`
	Reasoning     bool     `json:"reasoning,omitempty"`
	Input         []string `json:"input,omitempty"`
	ContextWindow int      `json:"contextWindow,omitempty"`
	MaxTokens     int      `json:"maxTokens,omitempty"`
}

// Catalog holds the set of models available for dynamic /model switching.
type Catalog struct {
	GatewayEndpoint string      `json:"gatewayEndpoint"`
	DefaultProvider string      `json:"defaultProvider,omitempty"`
	DefaultModel    string      `json:"defaultModel,omitempty"`
	Models          []ModelSpec `json:"models"`
}

// DefaultCatalog returns a neutral development catalog used when no explicit
// catalog file is configured.
func DefaultCatalog() Catalog {
	return Catalog{
		GatewayEndpoint: "http://agent-router.ai-gateway.svc.cluster.local:8080/v1",
		DefaultProvider: "gateway",
		DefaultModel:    "model-alpha",
		Models: []ModelSpec{
			{
				Provider:      "gateway",
				ID:            "model-alpha",
				Name:          "Alpha 27B",
				Reasoning:     true,
				Input:         []string{"text"},
				ContextWindow: 131072,
				MaxTokens:     32768,
			},
			{
				Provider:      "gateway",
				ID:            "model-beta",
				Name:          "Beta Mini",
				Reasoning:     false,
				Input:         []string{"text", "image"},
				ContextWindow: 131072,
				MaxTokens:     16384,
			},
		},
	}
}

// LoadCatalog reads a JSON model catalog from path.
func LoadCatalog(path string) (Catalog, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Catalog{}, fmt.Errorf("read model catalog %s: %w", path, err)
	}
	var cat Catalog
	if err := json.Unmarshal(b, &cat); err != nil {
		return Catalog{}, fmt.Errorf("parse model catalog %s: %w", path, err)
	}
	return cat, nil
}

// Attribution carries per-session headers stamped onto models.json providers.
type Attribution struct {
	SessionID   string
	SessionName string
	SessionKind string
	GitHubRepo  string
	GitHubPR    int
}

// WriteOptions configures WriteConfigDir.
type WriteOptions struct {
	Catalog      Catalog
	GatewayToken string
	AgentsMD     string
	Attribution  Attribution
	// MCPServerURL, when non-empty (planner sessions only, issue #683), is
	// the hub base URL serving POST /mcp. WriteConfigDir registers it as the
	// streamable-HTTP "session-hub" MCP server in mcp.json; the bearer rides
	// the environment-expanded Authorization header (pi resolves
	// ${SESSION_HUB_MCP_TOKEN} at config level), so no token is written here.
	MCPServerURL string
}

// piMCPFile is the subset of pi's mcp.json this writer emits: a single
// streamable-HTTP server entry (docs/mcp.md: HTTP servers use url + headers;
// header values expand ${ENV} references from the environment).
type piMCPFile struct {
	MCPServers map[string]piMCPServerConfig `json:"mcpServers"`
}

type piMCPServerConfig struct {
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
}

type piModelsFile struct {
	Providers map[string]piProviderConfig `json:"providers"`
}

type piProviderConfig struct {
	BaseURL    string            `json:"baseUrl"`
	API        string            `json:"api"`
	APIKey     string            `json:"apiKey"`
	AuthHeader bool              `json:"authHeader,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	Models     []piModelConfig   `json:"models"`
}

type piModelConfig struct {
	ID            string        `json:"id"`
	Name          string        `json:"name,omitempty"`
	Reasoning     bool          `json:"reasoning"`
	Input         []string      `json:"input,omitempty"`
	ContextWindow int           `json:"contextWindow,omitempty"`
	MaxTokens     int           `json:"maxTokens,omitempty"`
	Cost          piModelCost   `json:"cost"`
	Compat        piModelCompat `json:"compat"`
}

type piModelCost struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cacheRead"`
	CacheWrite float64 `json:"cacheWrite"`
}

type piModelCompat struct {
	SupportsStore         bool   `json:"supportsStore"`
	SupportsDeveloperRole bool   `json:"supportsDeveloperRole"`
	SupportsStrictMode    bool   `json:"supportsStrictMode"`
	MaxTokensField        string `json:"maxTokensField,omitempty"`
}

// writeMCPConfig emits mcp.json registering the hub's read-only MCP endpoint
// as the "session-hub" streamable-HTTP server (issue #683). The bearer is
// never written to disk: pi expands ${SESSION_HUB_MCP_TOKEN} in header values
// from its environment at config level, and the daemon scrubs the raw token
// out of inherited tool-call env.
func writeMCPConfig(path, hubURL string) error {
	url := strings.TrimRight(strings.TrimSpace(hubURL), "/") + "/mcp"
	raw, err := json.MarshalIndent(piMCPFile{
		MCPServers: map[string]piMCPServerConfig{
			"session-hub": {
				URL: url,
				Headers: map[string]string{
					"Authorization": "Bearer ${SESSION_HUB_MCP_TOKEN}",
				},
			},
		},
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal mcp.json: %w", err)
	}
	if err := os.WriteFile(path, append(raw, '\n'), 0o600); err != nil {
		return fmt.Errorf("write mcp.json: %w", err)
	}
	return nil
}

// WriteConfigDir populates dir (intended as $PI_CODING_AGENT_DIR) with
// models.json, optional AGENTS.md, and — for planner sessions — mcp.json. All models route through the OpenAI-
// compatible Agent Router endpoint with mode 0600 permissions.
func WriteConfigDir(dir string, opts WriteOptions) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create pi config dir: %w", err)
	}

	if strings.TrimSpace(opts.AgentsMD) != "" {
		if err := os.WriteFile(filepath.Join(dir, "AGENTS.md"), []byte(strings.TrimRight(opts.AgentsMD, "\n")+"\n"), 0o600); err != nil {
			return fmt.Errorf("write AGENTS.md: %w", err)
		}
	}

	if u := strings.TrimSpace(opts.MCPServerURL); u != "" {
		if err := writeMCPConfig(filepath.Join(dir, "mcp.json"), u); err != nil {
			return err
		}
	}

	if opts.Catalog.GatewayEndpoint == "" || len(opts.Catalog.Models) == 0 {
		return nil
	}

	token := strings.TrimSpace(opts.GatewayToken)
	apiKey := "local"
	authHeader := false
	baseHeaders := map[string]string{}
	if token != "" {
		apiKey = token
		authHeader = true
		baseHeaders["Authorization"] = "Bearer " + token
	}
	// Attribution values can carry user-influenced Unicode (session names
	// come from prompt text or UI renames). JS fetch rejects header values
	// containing codepoints > 0xFF, so sanitize at the header boundary and
	// omit the header entirely if nothing printable-ASCII survives.
	setHeader := func(key, value string) {
		if v := sessions.SanitizeHTTPHeaderValue(value); v != "" {
			baseHeaders[key] = v
		}
	}
	setHeader("x-session-id", opts.Attribution.SessionID)
	setHeader("x-session-name", opts.Attribution.SessionName)
	setHeader("x-session-kind", opts.Attribution.SessionKind)
	setHeader("x-github-repo", opts.Attribution.GitHubRepo)
	if opts.Attribution.GitHubPR > 0 {
		baseHeaders["x-github-pr"] = strconv.Itoa(opts.Attribution.GitHubPR)
	}

	providers := map[string]piProviderConfig{}
	for _, m := range opts.Catalog.Models {
		pname := strings.TrimSpace(m.Provider)
		if pname == "" {
			pname = "gateway"
		}
		p, exists := providers[pname]
		if !exists {
			hdrs := make(map[string]string, len(baseHeaders))
			for k, v := range baseHeaders {
				hdrs[k] = v
			}
			p = piProviderConfig{
				BaseURL:    opts.Catalog.GatewayEndpoint,
				API:        "openai-completions",
				APIKey:     apiKey,
				AuthHeader: authHeader,
				Headers:    hdrs,
			}
		}
		input := m.Input
		if len(input) == 0 {
			input = []string{"text"}
		}
		name := m.Name
		if name == "" {
			name = m.ID
		}
		p.Models = append(p.Models, piModelConfig{
			ID:            m.ID,
			Name:          name,
			Reasoning:     m.Reasoning,
			Input:         input,
			ContextWindow: m.ContextWindow,
			MaxTokens:     m.MaxTokens,
			Compat: piModelCompat{
				SupportsStore:         false,
				SupportsDeveloperRole: false,
				SupportsStrictMode:    false,
				MaxTokensField:        "max_tokens",
			},
		})
		providers[pname] = p
	}

	raw, err := json.MarshalIndent(piModelsFile{Providers: providers}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal models.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "models.json"), append(raw, '\n'), 0o600); err != nil {
		return fmt.Errorf("write models.json: %w", err)
	}
	return nil
}
