package hub

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const (
	mcpProtocolVersion   = "2025-03-26"
	mcpMaxBodyBytes      = 1 << 20 // 1 MiB
	mcpMaxResponseBytes  = 16 * 1024
	mcpMaxSummaryField   = 2048
	mcpDefaultListLimit  = 10
	mcpMaxListLimit      = 25
	mcpDefaultTurnsLimit = 10
	mcpMaxTurnsLimit     = 20
	mcpDefaultToolChars  = 1500
	mcpMaxToolChars      = 8000
	mcpDefaultSearchHits = 10
	mcpMaxSearchHits     = 25
	mcpSnippetRadius     = 150
	mcpDefaultPatchChars = 12000
	mcpMaxPatchChars     = 14000
)

// MCPToken represents a static read-only bearer token scoped to a set of
// GitHub repositories ("owner/repo", or "*" for all repos) for POST /mcp.
type MCPToken struct {
	ID    string   `json:"id"`
	Token string   `json:"token"`
	Repos []string `json:"repos"`
}

// LoadMCPTokens parses read-only MCP token configs from an optional JSON file
// path (MCP_TOKENS_FILE) and/or an inline JSON string (SESSION_HUB_MCP_TOKENS).
// Both sources may be provided and are merged.
func LoadMCPTokens(filePath, rawJSON string) ([]MCPToken, error) {
	var all []MCPToken
	parse := func(src string, data []byte) error {
		trimmed := strings.TrimSpace(string(data))
		if trimmed == "" {
			return nil
		}
		var list []MCPToken
		if err := json.Unmarshal([]byte(trimmed), &list); err != nil {
			return fmt.Errorf("parse %s: %w", src, err)
		}
		for i, t := range list {
			t.ID = strings.TrimSpace(t.ID)
			t.Token = strings.TrimSpace(t.Token)
			if t.Token == "" {
				return fmt.Errorf("%s[%d]: token must not be empty", src, i)
			}
			repos := make([]string, 0, len(t.Repos))
			for _, r := range t.Repos {
				if r = strings.ToLower(strings.TrimSpace(r)); r != "" {
					repos = append(repos, r)
				}
			}
			if len(repos) == 0 {
				return fmt.Errorf("%s[%d] (%s): repos allowlist must not be empty", src, i, t.ID)
			}
			t.Repos = repos
			all = append(all, t)
		}
		return nil
	}

	if p := strings.TrimSpace(filePath); p != "" {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("read mcp tokens file %s: %w", p, err)
		}
		if err := parse(p, b); err != nil {
			return nil, err
		}
	}
	if s := strings.TrimSpace(rawJSON); s != "" {
		if err := parse("SESSION_HUB_MCP_TOKENS", []byte(s)); err != nil {
			return nil, err
		}
	}
	return all, nil
}

func normalizeMCPTokens(in []MCPToken) []MCPToken {
	if len(in) == 0 {
		return nil
	}
	out := make([]MCPToken, 0, len(in))
	for _, t := range in {
		tok := strings.TrimSpace(t.Token)
		if tok == "" {
			continue
		}
		repos := make([]string, 0, len(t.Repos))
		for _, r := range t.Repos {
			if r = strings.ToLower(strings.TrimSpace(r)); r != "" {
				repos = append(repos, r)
			}
		}
		if len(repos) == 0 {
			continue
		}
		out = append(out, MCPToken{
			ID:    strings.TrimSpace(t.ID),
			Token: tok,
			Repos: repos,
		})
	}
	return out
}

// authenticateMCP resolves a bearer from POST /mcp against two sources:
//   - derived per-session MCP tokens (issue #682):
//     "pmcp_<sessionID>.<b64url(repo)>.<mac>" HMAC-verified under
//     SESSION_TOKEN_SIGNING_KEY and scoped strictly to the repo claim signed
//     into the token at issuance (signing-key mode only; nothing mints these
//     tokens in this repo yet — the #682 delivery follow-up wires
//     IssueMCPToken into sandbox token delivery);
//   - the statically configured repo-scoped allowlist (MCPToken records).
//
// Every derived-token failure (missing signing key / legacy mode, malformed
// token, bad MAC) falls through to the static allowlist and ultimately the
// caller's 401; the derived path never broadens the scope it synthesizes.
func (s *Server) authenticateMCP(r *http.Request) (*MCPToken, bool) {
	auth := r.Header.Get("Authorization")
	tok, ok := strings.CutPrefix(auth, "Bearer ")
	if !ok || tok == "" {
		return nil, false
	}
	if derived, ok := s.derivedMCPToken(tok); ok {
		return derived, true
	}
	var matched *MCPToken
	for i := range s.mcpTokens {
		if subtle.ConstantTimeCompare([]byte(s.mcpTokens[i].Token), []byte(tok)) == 1 {
			matched = &s.mcpTokens[i]
		}
	}
	return matched, matched != nil
}

// derivedMCPToken verifies a derived per-session MCP token and synthesizes a
// read-only scope limited to the repo claim signed into the token:
// ID "session:<id>", Repos = [signed repo] (issue #682 review). The repo is
// deliberately taken from the signed material, NOT from meta.Repo: metadata
// is daemon-writable when --auth-repo-scope is off (the default), so
// re-reading it at request time would let a sandbox re-home its own scope by
// rewriting its git remote. The scope is therefore pinned at issuance time.
// Because the synthesized allowlist is exactly one concrete repo, the token
// is strictly single-repo and not wildcard-capable. Missing signing key
// (legacy mode) or malformed / MAC-invalid tokens fail closed — the caller
// answers 401; there is no broader fallback.
func (s *Server) derivedMCPToken(bearer string) (*MCPToken, bool) {
	sessionID, repo, ok := s.tokens.VerifyMCPToken(bearer)
	if !ok {
		return nil, false
	}
	return &MCPToken{
		ID:    "session:" + sessionID,
		Token: bearer,
		Repos: []string{repo},
	}, true
}

func mcpTokenAllowsRepo(tok *MCPToken, repo string) bool {
	if tok == nil {
		return false
	}
	target := strings.ToLower(strings.TrimSpace(repo))
	for _, allowed := range tok.Repos {
		if allowed == "*" {
			return true
		}
		if target != "" && allowed == target {
			return true
		}
	}
	return false
}

// mcpTokenHasWildcardRepo reports whether the token's repo allowlist covers
// every repo ("*" scope). EgressGrant objects carry no repo attribution, so
// unfiltered egress-grant listings are only offered to wildcard-scoped
// tokens — a concrete repo allowlist cannot scope them (PR #467 review).
func mcpTokenHasWildcardRepo(tok *MCPToken) bool {
	if tok == nil {
		return false
	}
	for _, allowed := range tok.Repos {
		if allowed == "*" {
			return true
		}
	}
	return false
}

// JSON-RPC 2.0 wire types for Streamable-HTTP MCP.
type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type mcpResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *mcpRPCError    `json:"error,omitempty"`
}

type mcpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type mcpToolCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

type mcpToolResult struct {
	Content []mcpTextContent `json:"content"`
	IsError bool             `json:"isError,omitempty"`
}

type mcpTextContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// handleMCP serves the read-only Streamable-HTTP MCP endpoint at /mcp.
func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	tok, ok := s.authenticateMCP(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", `Bearer realm="session-hub-mcp"`)
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized mcp token"})
		return
	}

	switch r.Method {
	case http.MethodGet:
		w.Header().Set("Allow", "POST, DELETE")
		http.Error(w, "method not allowed: stateless MCP endpoint does not support GET SSE stream", http.StatusMethodNotAllowed)
		return
	case http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
		return
	case http.MethodPost:
	default:
		w.Header().Set("Allow", "POST, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, mcpMaxBodyBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, mcpResponse{
			JSONRPC: "2.0",
			Error:   &mcpRPCError{Code: -32700, Message: "read body: " + err.Error()},
		})
		return
	}
	if len(body) > mcpMaxBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, mcpResponse{
			JSONRPC: "2.0",
			Error:   &mcpRPCError{Code: -32600, Message: "request body too large"},
		})
		return
	}

	var req mcpRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, mcpResponse{
			JSONRPC: "2.0",
			Error:   &mcpRPCError{Code: -32700, Message: "parse error: " + err.Error()},
		})
		return
	}
	if req.JSONRPC != "2.0" || req.Method == "" {
		writeJSON(w, http.StatusBadRequest, mcpResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &mcpRPCError{Code: -32600, Message: "invalid JSON-RPC 2.0 request"},
		})
		return
	}

	// JSON-RPC notifications (no id, or notifications/*) return 202 Accepted.
	if len(req.ID) == 0 || string(req.ID) == "null" || strings.HasPrefix(req.Method, "notifications/") {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	switch req.Method {
	case "initialize":
		proto := mcpProtocolVersion
		var initParams struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		if len(req.Params) > 0 && json.Unmarshal(req.Params, &initParams) == nil && initParams.ProtocolVersion != "" {
			switch initParams.ProtocolVersion {
			case "2024-11-05", "2025-03-26", "2025-06-18":
				proto = initParams.ProtocolVersion
			}
		}
		writeJSON(w, http.StatusOK, mcpResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": proto,
				"capabilities": map[string]any{
					"tools": map[string]any{"listChanged": false},
				},
				"serverInfo": map[string]any{
					"name":    "session-hub",
					"version": "1.0.0",
				},
			},
		})
	case "ping":
		writeJSON(w, http.StatusOK, mcpResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{},
		})
	case "tools/list":
		writeJSON(w, http.StatusOK, mcpResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"tools": mcpToolDefinitions(),
			},
		})
	case "tools/call":
		var params mcpToolCallParams
		if err := json.Unmarshal(req.Params, &params); err != nil || params.Name == "" {
			writeJSON(w, http.StatusOK, mcpResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &mcpRPCError{Code: -32602, Message: "invalid tools/call params"},
			})
			return
		}
		res := s.dispatchMCPTool(r.Context(), tok, params.Name, params.Arguments)
		writeJSON(w, http.StatusOK, mcpResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  res,
		})
	default:
		writeJSON(w, http.StatusOK, mcpResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &mcpRPCError{Code: -32601, Message: "method not found: " + req.Method},
		})
	}
}

func mcpToolDefinitions() []map[string]any {
	roAnnot := map[string]any{
		"readOnlyHint":    true,
		"destructiveHint": false,
		"idempotentHint":  true,
		"openWorldHint":   false,
	}
	return []map[string]any{
		{
			"name":        "list_sessions",
			"description": "List archived and active agent sessions for a repository, newest first, with optional PR, issue, and session_kind filters.",
			"annotations": roAnnot,
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"repo"},
				"properties": map[string]any{
					"repo":         map[string]any{"type": "string", "description": "GitHub repository (owner/name)"},
					"pr_number":    map[string]any{"type": "integer", "description": "Optional pull request number filter"},
					"issue_number": map[string]any{"type": "integer", "description": "Optional issue number filter"},
					"session_kind": map[string]any{"type": "string", "enum": []string{"review", "write-branch", "suggest", "release-draft", "interactive", "analyst", "planner"}, "description": "Optional session kind filter"},
					"limit":        map[string]any{"type": "integer", "default": mcpDefaultListLimit, "minimum": 1, "maximum": mcpMaxListLimit},
				},
			},
		},
		{
			"name":        "get_session_summary",
			"description": "Return a compact structured digest (~2-4 KB) of a prior session: metadata header, initial task prompt, files read/edited, final assistant message, and tool execution errors.",
			"annotations": roAnnot,
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"session_id"},
				"properties": map[string]any{
					"session_id": map[string]any{"type": "string", "description": "Session ID from list_sessions"},
				},
			},
		},
		{
			"name":        "get_session_turns",
			"description": "Fetch paginated transcript turns for a session with truncated tool outputs (capped at ~16 KB total per response).",
			"annotations": roAnnot,
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"session_id"},
				"properties": map[string]any{
					"session_id":     map[string]any{"type": "string", "description": "Session ID from list_sessions"},
					"start_turn":     map[string]any{"type": "integer", "default": 0, "minimum": 0},
					"limit":          map[string]any{"type": "integer", "default": mcpDefaultTurnsLimit, "minimum": 1, "maximum": mcpMaxTurnsLimit},
					"max_tool_chars": map[string]any{"type": "integer", "default": mcpDefaultToolChars, "minimum": 100, "maximum": mcpMaxToolChars},
				},
			},
		},
		{
			"name":        "get_session_patch",
			"description": "Return the gunzipped rescued WIP git patch for a failed write-branch session (e.g. maxTurns / maxDuration), or an error when no patch exists. Output is capped and truncated with a marker.",
			"annotations": roAnnot,
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"session_id"},
				"properties": map[string]any{
					"session_id": map[string]any{"type": "string", "description": "Session ID from list_sessions"},
					"max_chars":  map[string]any{"type": "integer", "default": mcpDefaultPatchChars, "minimum": 100, "maximum": mcpMaxPatchChars, "description": "Maximum patch text size (bytes) to return; the remainder is truncated"},
				},
			},
		},
		{
			"name":        "search_session_transcript",
			"description": "Case-insensitive substring search across a session's transcript turns, returning matching turn indices and ~300-char snippets.",
			"annotations": roAnnot,
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"session_id", "query"},
				"properties": map[string]any{
					"session_id":  map[string]any{"type": "string", "description": "Session ID from list_sessions"},
					"query":       map[string]any{"type": "string", "description": "Case-insensitive search query"},
					"max_matches": map[string]any{"type": "integer", "default": mcpDefaultSearchHits, "minimum": 1, "maximum": mcpMaxSearchHits},
				},
			},
		},
		{
			"name":        "list_egress_grants",
			"description": "Read-only view of egress escalation grants (EgressGrant CRs) so a session can re-evaluate a blocked egress from enforced hub state instead of transcript prose. Pass session_id to scope results to the session's own escalation: its live EgressEscalationRef, or — once a human has decided — its sticky last-escalation ref so the approved/denied outcome stays visible. Note: the session's escalation ref is derived from transcript headers (only full envoy denial envelopes carry one) and is not verified proof of grant ownership, so this listing is not a tenant isolation boundary; per-session MCP tokens are deliverable to sandbox pods (issue #682), so a prompt-injected session holding one could still read another session's escalation state this way. A repo argument is only accepted for the unfiltered listing and requires a wildcard (\"*\") token scope, because EgressGrant objects carry no repo attribution and a concrete repo allowlist cannot scope them; the unfiltered listing is capped (newest-first, default 10, max 25) and reports total/truncated. Each grant reports namespace/name, state (pending/approved/denied), approved_by, hosts, and timestamps. Read-only: this tool never approves or denies; decisions stay on the hub's authenticated /api/egress-grants/{ns}/{name}/approve|deny surface.",
			"annotations": roAnnot,
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"session_id": map[string]any{"type": "string", "description": "Optional session ID from list_sessions; when set, results are filtered to the session's own escalation grant (live EgressEscalationRef, falling back to the sticky last-escalation ref after a decision). The ref is hub-recorded from transcript headers (full envoy denial envelopes only), not verified ownership, so this scoping is a convenience, not a security boundary"},
					"repo":       map[string]any{"type": "string", "description": "Optional GitHub repository (owner/name) for the unfiltered listing; grants carry no repo attribution, so this requires a wildcard (\"*\") token scope — a concrete repo allowlist cannot scope the result"},
					"limit":      map[string]any{"type": "integer", "default": mcpDefaultListLimit, "minimum": 1, "maximum": mcpMaxListLimit, "description": "Unfiltered listing only: max grants returned, newest-first (clamped to 25); the response reports the full total and a truncated flag"},
				},
			},
		},
		{
			"name":        "list_linked_issues",
			"description": "List the GitHub issues linked to a session from hub-authoritative metadata: repo-qualified IssueRefs, legacy IssueNumbers, the singular hub-preserved issue_number (set by the Settings \"Link Issue\" path and used by list_linked_prs matching), and the hub-owned SubmittedDrafts ledger (planner !submit issues with title, issue_number, html_url, solve_dispatched, queued_dispatched). These fields survive daemon flushes, so they are the source of truth for issue linkage.",
			"annotations": roAnnot,
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"session_id"},
				"properties": map[string]any{
					"session_id": map[string]any{"type": "string", "description": "Session ID from list_sessions"},
				},
			},
		},
		{
			"name":        "list_linked_prs",
			"description": "List the PRs derived from a session's linked GitHub issues: sessions in repos the caller token covers whose IssueNumbers/IssueRefs overlap the session's linked issues (including its own PR, with the PRAutoLinked flag). Returns compact per-session fields (each entry reports its repo, so multi-repo results are unambiguous) newest-first, capped at 25.",
			"annotations": roAnnot,
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"session_id"},
				"properties": map[string]any{
					"session_id": map[string]any{"type": "string", "description": "Session ID from list_sessions"},
					"limit":      map[string]any{"type": "integer", "default": mcpDefaultListLimit, "minimum": 1, "maximum": mcpMaxListLimit, "description": "Max sessions returned, newest-first (clamped to 25); the response reports the full total and a truncated flag"},
				},
			},
		},
	}
}

func mcpJSONResult(v any) mcpToolResult {
	b, err := json.Marshal(v)
	if err != nil {
		return mcpErrorResult("marshal response: " + err.Error())
	}
	if len(b) > mcpMaxResponseBytes {
		return mcpErrorResult(fmt.Sprintf("response exceeded %d-byte cap (%d bytes); request a smaller limit or narrower range", mcpMaxResponseBytes, len(b)))
	}
	return mcpToolResult{
		Content: []mcpTextContent{{Type: "text", Text: string(b)}},
	}
}

func mcpErrorResult(msg string) mcpToolResult {
	return mcpToolResult{
		Content: []mcpTextContent{{Type: "text", Text: msg}},
		IsError: true,
	}
}

func (s *Server) dispatchMCPTool(ctx context.Context, tok *MCPToken, name string, rawArgs json.RawMessage) mcpToolResult {
	switch name {
	case "list_sessions":
		return s.mcpListSessions(ctx, tok, rawArgs)
	case "get_session_summary":
		return s.mcpGetSessionSummary(ctx, tok, rawArgs)
	case "get_session_turns":
		return s.mcpGetSessionTurns(ctx, tok, rawArgs)
	case "get_session_patch":
		return s.mcpGetSessionPatch(ctx, tok, rawArgs)
	case "search_session_transcript":
		return s.mcpSearchSessionTranscript(ctx, tok, rawArgs)
	case "list_egress_grants":
		return s.mcpListEgressGrants(ctx, tok, rawArgs)
	case "list_linked_issues":
		return s.mcpListLinkedIssues(ctx, tok, rawArgs)
	case "list_linked_prs":
		return s.mcpListLinkedPRs(ctx, tok, rawArgs)
	default:
		return mcpErrorResult("unknown tool: " + name)
	}
}

func (s *Server) loadAuthorizedMCPMeta(ctx context.Context, tok *MCPToken, sessionID string) (*sessions.Metadata, mcpToolResult, bool) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, mcpErrorResult("session_id is required"), false
	}
	meta, err := s.loadMetadata(ctx, sessionID)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			return nil, mcpErrorResult("session not found or access denied"), false
		}
		return nil, mcpErrorResult("load session metadata: " + err.Error()), false
	}
	if !mcpTokenAllowsRepo(tok, meta.Repo) {
		return nil, mcpErrorResult("session not found or access denied"), false
	}
	return meta, mcpToolResult{}, true
}

func (s *Server) mcpListSessions(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	var args struct {
		Repo        string `json:"repo"`
		PRNumber    int    `json:"pr_number"`
		IssueNumber int    `json:"issue_number"`
		SessionKind string `json:"session_kind"`
		Limit       int    `json:"limit"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	args.Repo = strings.TrimSpace(args.Repo)
	if args.Repo == "" {
		return mcpErrorResult("repo is required")
	}
	if !mcpTokenAllowsRepo(tok, args.Repo) {
		return mcpErrorResult("access denied for repo: " + args.Repo)
	}
	if args.Limit <= 0 {
		args.Limit = mcpDefaultListLimit
	}
	if args.Limit > mcpMaxListLimit {
		args.Limit = mcpMaxListLimit
	}
	kindFilter := strings.TrimSpace(args.SessionKind)

	metas := s.listSessionMetas(ctx)
	if metas == nil {
		return mcpErrorResult("failed to list sessions")
	}

	type compactSession struct {
		SessionID       string        `json:"session_id"`
		SessionKind     sessions.Kind `json:"session_kind,omitempty"`
		Repo            string        `json:"repo,omitempty"`
		PRNumber        int           `json:"pr_number,omitempty"`
		IssueNumber     int           `json:"issue_number,omitempty"`
		HeadSHA         string        `json:"head_sha,omitempty"`
		Status          string        `json:"status,omitempty"`
		Verdict         string        `json:"verdict,omitempty"`
		Findings        int           `json:"findings,omitempty"`
		Turns           int           `json:"turns,omitempty"`
		EndReason       string        `json:"end_reason,omitempty"`
		StartedAt       string        `json:"started_at,omitempty"`
		EndedAt         string        `json:"ended_at,omitempty"`
		HasWipPatch     bool          `json:"has_wip_patch"`
		WipPatchBaseSHA string        `json:"wip_patch_base_sha,omitempty"`
	}

	filtered := make([]sessions.Metadata, 0)
	for i := range metas {
		m := metas[i]
		if !strings.EqualFold(m.Repo, args.Repo) {
			continue
		}
		if args.PRNumber > 0 && m.PRNumber != args.PRNumber {
			continue
		}
		if args.IssueNumber > 0 && m.IssueNumber != args.IssueNumber {
			continue
		}
		if kindFilter != "" && string(m.SessionKind) != kindFilter {
			continue
		}
		filtered = append(filtered, m)
	}

	sort.Slice(filtered, func(i, j int) bool {
		ti := filtered[i].UpdatedAt
		if ti == "" {
			ti = filtered[i].StartedAt
		}
		tj := filtered[j].UpdatedAt
		if tj == "" {
			tj = filtered[j].StartedAt
		}
		return ti > tj
	})
	if len(filtered) > args.Limit {
		filtered = filtered[:args.Limit]
	}

	out := make([]compactSession, 0, len(filtered))
	for _, m := range filtered {
		out = append(out, compactSession{
			SessionID:       m.SessionID,
			SessionKind:     m.SessionKind,
			Repo:            m.Repo,
			PRNumber:        m.PRNumber,
			IssueNumber:     m.IssueNumber,
			HeadSHA:         m.HeadSHA,
			Status:          string(m.Status),
			Verdict:         m.Verdict,
			Findings:        m.Findings,
			Turns:           m.Turns,
			EndReason:       m.EndReason,
			StartedAt:       m.StartedAt,
			EndedAt:         m.EndedAt,
			HasWipPatch:     m.HasWipPatch,
			WipPatchBaseSHA: m.WipPatchBaseSHA,
		})
	}
	return mcpJSONResult(map[string]any{"sessions": out})
}

func (s *Server) mcpGetSessionSummary(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	var args struct {
		SessionID string `json:"session_id"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	meta, errRes, ok := s.loadAuthorizedMCPMeta(ctx, tok, args.SessionID)
	if !ok {
		return errRes
	}

	msgs, err := sessions.ReadTranscript(ctx, s.store, meta.SessionID)
	if err != nil {
		return mcpErrorResult("read transcript: " + err.Error())
	}

	var initialPrompt string
	var finalAssistant string
	filesReadSet := map[string]struct{}{}
	filesEditedSet := map[string]struct{}{}
	toolErrors := make([]string, 0)

	for idx, msg := range msgs {
		role, _ := msg["role"].(string)
		switch role {
		case "user":
			if initialPrompt == "" {
				if txt := strings.TrimSpace(extractMessageText(msg)); txt != "" {
					initialPrompt = truncateUTF8(txt, mcpMaxSummaryField)
				}
			}
		case "assistant":
			if txt := strings.TrimSpace(extractMessageText(msg)); txt != "" {
				finalAssistant = txt
			}
			for _, tc := range extractToolCalls(msg) {
				name := strings.ToLower(tc.name)
				p := strings.TrimSpace(tc.path)
				if p == "" {
					continue
				}
				switch name {
				case "read", "read_file", "view_file":
					filesReadSet[p] = struct{}{}
				case "edit", "write", "edit_file", "write_file", "multi_edit", "patch":
					filesEditedSet[p] = struct{}{}
				}
			}
		case "toolResult":
			if isErr, _ := msg["isError"].(bool); isErr && len(toolErrors) < 10 {
				toolName, _ := msg["toolName"].(string)
				txt := strings.TrimSpace(extractMessageText(msg))
				if txt != "" {
					entry := fmt.Sprintf("turn %d (%s): %s", idx, toolName, truncateUTF8(txt, 300))
					toolErrors = append(toolErrors, entry)
				}
			}
		}
	}

	filesRead := sortedKeys(filesReadSet, 50)
	filesEdited := sortedKeys(filesEditedSet, 50)
	if finalAssistant != "" {
		finalAssistant = truncateUTF8(finalAssistant, mcpMaxSummaryField)
	}

	summary := map[string]any{
		"session_id":      meta.SessionID,
		"repo":            meta.Repo,
		"pr_number":       meta.PRNumber,
		"issue_number":    meta.IssueNumber,
		"session_kind":    meta.SessionKind,
		"head_sha":        meta.HeadSHA,
		"status":          meta.Status,
		"verdict":         meta.Verdict,
		"findings":        meta.Findings,
		"turns":           meta.Turns,
		"total_messages":  len(msgs),
		"end_reason":      meta.EndReason,
		"started_at":      meta.StartedAt,
		"ended_at":        meta.EndedAt,
		"has_wip_patch":   meta.HasWipPatch,
		"initial_prompt":  initialPrompt,
		"files_read":      filesRead,
		"files_edited":    filesEdited,
		"final_assistant": finalAssistant,
		"tool_errors":     toolErrors,
	}
	if meta.WipPatchBaseSHA != "" {
		summary["wip_patch_base_sha"] = meta.WipPatchBaseSHA
	}
	return mcpJSONResult(summary)
}

func (s *Server) mcpGetSessionTurns(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	var args struct {
		SessionID    string `json:"session_id"`
		StartTurn    int    `json:"start_turn"`
		Limit        int    `json:"limit"`
		MaxToolChars int    `json:"max_tool_chars"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	meta, errRes, ok := s.loadAuthorizedMCPMeta(ctx, tok, args.SessionID)
	if !ok {
		return errRes
	}
	if args.StartTurn < 0 {
		args.StartTurn = 0
	}
	if args.Limit <= 0 {
		args.Limit = mcpDefaultTurnsLimit
	}
	if args.Limit > mcpMaxTurnsLimit {
		args.Limit = mcpMaxTurnsLimit
	}
	if args.MaxToolChars <= 0 {
		args.MaxToolChars = mcpDefaultToolChars
	}
	if args.MaxToolChars > mcpMaxToolChars {
		args.MaxToolChars = mcpMaxToolChars
	}

	msgs, err := sessions.ReadTranscript(ctx, s.store, meta.SessionID)
	if err != nil {
		return mcpErrorResult("read transcript: " + err.Error())
	}

	type turnItem struct {
		Turn     int      `json:"turn"`
		Role     string   `json:"role"`
		ToolName string   `json:"tool_name,omitempty"`
		IsError  bool     `json:"is_error,omitempty"`
		Tools    []string `json:"tool_calls,omitempty"`
		Text     string   `json:"text,omitempty"`
	}

	turns := make([]turnItem, 0)
	truncated := false
	totalBytes := 256 // envelope overhead
	end := args.StartTurn + args.Limit
	if end > len(msgs) {
		end = len(msgs)
	}
	nextTurn := end

	for i := args.StartTurn; i < end; i++ {
		msg := msgs[i]
		role, _ := msg["role"].(string)
		toolName, _ := msg["toolName"].(string)
		isErr, _ := msg["isError"].(bool)

		textLimit := args.MaxToolChars
		if role == "user" || role == "assistant" {
			if textLimit < 2000 {
				textLimit = 2000
			}
		}
		txt := truncateUTF8(strings.TrimSpace(extractMessageText(msg)), textLimit)

		var calls []string
		for _, tc := range extractToolCalls(msg) {
			if tc.summary != "" && len(calls) < 20 {
				calls = append(calls, truncateUTF8(tc.summary, 200))
			}
		}

		item := turnItem{
			Turn:     i,
			Role:     role,
			ToolName: toolName,
			IsError:  isErr,
			Tools:    calls,
			Text:     txt,
		}
		itemBytes, _ := json.Marshal(item)
		if len(turns) > 0 && totalBytes+len(itemBytes)+2 > mcpMaxResponseBytes {
			truncated = true
			nextTurn = i
			break
		}
		if len(turns) == 0 && totalBytes+len(itemBytes)+2 > mcpMaxResponseBytes {
			// Shrink Text (and Tools if needed) until the marshaled turn fits within the cap.
			maxItemBytes := mcpMaxResponseBytes - totalBytes - 2
			for len(itemBytes) > maxItemBytes && len(item.Text) > 0 {
				nextLen := len(item.Text) / 2
				if nextLen < 32 {
					nextLen = 0
				}
				if nextLen == 0 {
					item.Text = ""
				} else {
					item.Text = truncateUTF8(item.Text, nextLen)
				}
				itemBytes, _ = json.Marshal(item)
			}
			for len(itemBytes) > maxItemBytes && len(item.Tools) > 0 {
				item.Tools = item.Tools[:len(item.Tools)/2]
				itemBytes, _ = json.Marshal(item)
			}
		}
		totalBytes += len(itemBytes) + 2
		turns = append(turns, item)
	}
	if !truncated && nextTurn < len(msgs) {
		truncated = true
	}

	return mcpJSONResult(map[string]any{
		"session_id":  meta.SessionID,
		"total_turns": len(msgs),
		"start_turn":  args.StartTurn,
		"next_turn":   nextTurn,
		"truncated":   truncated,
		"turns":       turns,
	})
}

func (s *Server) mcpGetSessionPatch(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	var args struct {
		SessionID string `json:"session_id"`
		MaxChars  int    `json:"max_chars"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	meta, errRes, ok := s.loadAuthorizedMCPMeta(ctx, tok, args.SessionID)
	if !ok {
		return errRes
	}
	if args.MaxChars <= 0 {
		args.MaxChars = mcpDefaultPatchChars
	}
	if args.MaxChars > mcpMaxPatchChars {
		args.MaxChars = mcpMaxPatchChars
	}

	data, err := s.store.Get(ctx, sessions.WipPatchKey(meta.SessionID))
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			return mcpErrorResult("no wip patch for session " + meta.SessionID)
		}
		return mcpErrorResult("read wip patch: " + err.Error())
	}
	raw, err := sessions.GunzipBytes(data, maxWipPatchDecompressed)
	if err != nil {
		return mcpErrorResult("read wip patch: " + err.Error())
	}
	// mcpGetSessionPatch must live inside the MCP hard envelope cap
	// (mcpMaxResponseBytes). Patch content may expand under JSON escaping,
	// so shrink the text budget until the marshaled envelope fits.
	text := string(raw)
	budget := args.MaxChars
	for budget > 0 {
		out := text
		truncated := false
		if len(out) > budget {
			out = truncateUTF8(out, budget)
			truncated = true
		}
		resp := map[string]any{
			"session_id":  meta.SessionID,
			"truncated":   truncated,
			"patch_bytes": len(raw),
			"patch":       out,
		}
		if meta.WipPatchBaseSHA != "" {
			resp["base_sha"] = meta.WipPatchBaseSHA
		}
		if b, err := json.Marshal(resp); err == nil && len(b) <= mcpMaxResponseBytes {
			return mcpToolResult{
				Content: []mcpTextContent{{Type: "text", Text: string(b)}},
			}
		}
		if budget <= 512 {
			return mcpErrorResult("patch response unexpectedly too large")
		}
		budget = budget / 2
	}
	return mcpErrorResult("patch response unexpectedly too large")
}

func (s *Server) mcpSearchSessionTranscript(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	var args struct {
		SessionID  string `json:"session_id"`
		Query      string `json:"query"`
		MaxMatches int    `json:"max_matches"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	meta, errRes, ok := s.loadAuthorizedMCPMeta(ctx, tok, args.SessionID)
	if !ok {
		return errRes
	}
	query := strings.TrimSpace(args.Query)
	if query == "" {
		return mcpErrorResult("query is required")
	}
	if args.MaxMatches <= 0 {
		args.MaxMatches = mcpDefaultSearchHits
	}
	if args.MaxMatches > mcpMaxSearchHits {
		args.MaxMatches = mcpMaxSearchHits
	}

	msgs, err := sessions.ReadTranscript(ctx, s.store, meta.SessionID)
	if err != nil {
		return mcpErrorResult("read transcript: " + err.Error())
	}

	re, err := regexp.Compile("(?i)" + regexp.QuoteMeta(query))
	if err != nil {
		return mcpErrorResult("invalid query: " + err.Error())
	}
	type matchItem struct {
		Turn     int    `json:"turn"`
		Role     string `json:"role"`
		ToolName string `json:"tool_name,omitempty"`
		Snippet  string `json:"snippet"`
	}
	matches := make([]matchItem, 0)
	totalBytes := 256

	for i, msg := range msgs {
		if len(matches) >= args.MaxMatches {
			break
		}
		role, _ := msg["role"].(string)
		toolName, _ := msg["toolName"].(string)
		rawText := extractSearchableTurnText(msg)
		if rawText == "" {
			continue
		}
		loc := re.FindStringIndex(rawText)
		if loc == nil {
			continue
		}
		start := loc[0] - mcpSnippetRadius
		if start < 0 {
			start = 0
		}
		for start > 0 && !utf8.RuneStart(rawText[start]) {
			start--
		}
		end := loc[1] + mcpSnippetRadius
		if end > len(rawText) {
			end = len(rawText)
		}
		for end < len(rawText) && !utf8.RuneStart(rawText[end]) {
			end++
		}
		item := matchItem{
			Turn:     i,
			Role:     role,
			ToolName: toolName,
			Snippet:  strings.TrimSpace(rawText[start:end]),
		}
		b, _ := json.Marshal(item)
		if len(matches) > 0 && totalBytes+len(b)+2 > mcpMaxResponseBytes {
			break
		}
		totalBytes += len(b) + 2
		matches = append(matches, item)
	}

	return mcpJSONResult(map[string]any{
		"session_id": meta.SessionID,
		"query":      query,
		"matches":    matches,
	})
}

// mcpListEgressGrants answers the read-only list_egress_grants tool
// (issue #460): a structured, enforced-state view of the EgressGrant CRs so
// a session can distinguish "still pending" / "denied" / "approved — retry
// now" without trusting untrusted prose. Read-only by construction: it
// reuses the UI panel's listing helper (listEgressGrantsSnapshot) and has
// no approve/deny path — decisions stay on the hub's authenticated
// /api/egress-grants surface. When session_id is given, the listing is
// scoped to that session's own escalation: its live EgressEscalationRef,
// falling back to the sticky LastEgressEscalationRef once a decision has
// cleared the live ref, so an "approved — retry now" outcome remains
// observable after the human decides (PR #467 review). The unfiltered
// listing requires a wildcard ("*") repo token: EgressGrant objects carry
// no repo attribution, so a concrete repo allowlist cannot scope them and
// every repo-scoped token would otherwise see every tenant's escalations.
//
// Known limitation (PR #467 review): EgressEscalationRef is hub-derived
// from transcript text (recordEgressDenials scans for the
// x-agentrunner-egress-escalation header, but egressdetect only emits a ref
// from a full envoy denial envelope — reason + host headers — so a lone
// echoed header never pins one), not a verified attestation of grant
// ownership. A sandbox (or prompt-injected agent) that can reproduce the
// full envoy denial envelope can still forge a ref naming any
// namespace/name and then read that grant's state through this tool.
// Per-session MCP tokens (issue #682) can now be delivered to sandbox pods,
// so this forgery path is live: session-scoped results remain a convenience
// for the token's own session, not isolation from other tenants' grants.
// Binding the ref to a verified provenance source (e.g. the grant's
// scope.serviceAccount / requestedBy) is tracked future work. It is no longer
// latent: per-session MCP tokens (issue #682) are derivable for sandbox pods
// from SESSION_TOKEN_SIGNING_KEY, so a sandbox now demonstrably holds an
// MCP token. The limitation is documented on the tool accordingly: the
// session-scoped listing is a convenience, not a tenant isolation boundary.
func (s *Server) mcpListEgressGrants(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	var args struct {
		SessionID string `json:"session_id"`
		Repo      string `json:"repo"`
		Limit     int    `json:"limit"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	var ref string
	scoped := false // session-scoped mode: only the session's own escalation
	if sessionID := strings.TrimSpace(args.SessionID); sessionID != "" {
		meta, errRes, ok := s.loadAuthorizedMCPMeta(ctx, tok, sessionID)
		if !ok {
			return errRes
		}
		ref = strings.TrimSpace(meta.EgressEscalationRef)
		if ref == "" {
			// Decisions clear EgressEscalationRef (retiring the pending
			// badge); fall back to the sticky last-escalation ref so the
			// decided "approved — retry now" / "denied" state stays
			// visible instead of collapsing into "never escalated".
			ref = strings.TrimSpace(meta.LastEgressEscalationRef)
		}
		scoped = true
	} else if repo := strings.TrimSpace(args.Repo); repo != "" {
		if !mcpTokenAllowsRepo(tok, repo) {
			return mcpErrorResult("access denied for repo: " + repo)
		}
		if !mcpTokenHasWildcardRepo(tok) {
			// Grants carry no repo attribution, so a concrete repo
			// allowlist cannot scope the listing: only wildcard-scoped
			// tokens may see the unfiltered inventory (PR #467 review).
			return mcpErrorResult("unfiltered egress grant listing requires a wildcard (\"*\") repo scope: EgressGrant objects carry no repo attribution, so pass session_id to scope to a session's own escalation")
		}
	} else {
		return mcpErrorResult("session_id or repo is required")
	}

	res, err := s.listEgressGrantsSnapshot(ctx)
	if err != nil {
		return mcpErrorResult("list egress grants: " + err.Error())
	}
	// Soft-disabled (unconfigured surface or missing CRD, issue #381):
	// answer with an empty, enabled=false result — never an error.
	if !res.Enabled {
		return mcpJSONResult(map[string]any{"enabled": false, "grants": []any{}})
	}

	type compactGrant struct {
		Namespace  string   `json:"namespace"`
		Name       string   `json:"name"`
		State      string   `json:"state"`
		ApprovedBy string   `json:"approved_by,omitempty"`
		Hosts      []string `json:"hosts,omitempty"`
		CreatedAt  string   `json:"created_at,omitempty"`
		ApprovedAt string   `json:"approved_at,omitempty"`
		ExpiresAt  string   `json:"expires_at,omitempty"`
	}
	out := make([]compactGrant, 0, len(res.Grants))
	for _, g := range res.Grants {
		if scoped && (ref == "" || g.Namespace+"/"+g.Name != ref) {
			// Session-scoped view: only the session's own escalation (empty
			// when it has none), so a session never sees (or infers) another
			// session's grants.
			continue
		}
		out = append(out, compactGrant{
			Namespace:  g.Namespace,
			Name:       g.Name,
			State:      g.State,
			ApprovedBy: g.ApprovedBy,
			Hosts:      g.Hosts,
			CreatedAt:  g.CreatedAt,
			ApprovedAt: g.ApprovedAt,
			ExpiresAt:  g.ExpiresAt,
		})
	}
	resp := map[string]any{"enabled": true, "grants": out}
	if !scoped {
		// The unfiltered inventory is capped (newest-first, like the other
		// listing tools): grants are terminal CRs that never get deleted, so
		// serializing all of them would eventually exceed mcpMaxResponseBytes
		// and hard-fail the tool (PR #467 review). Degrade gracefully instead:
		// report the total and a truncated flag.
		sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt > out[j].CreatedAt })
		total := len(out)
		limit := args.Limit
		if limit > mcpMaxListLimit {
			limit = mcpMaxListLimit
		}
		if limit <= 0 {
			limit = mcpDefaultListLimit
		}
		if total > limit {
			out = out[:limit]
			resp["grants"] = out
			resp["truncated"] = true
		}
		resp["total"] = total
	}
	if ref != "" {
		resp["escalation_ref"] = ref
	}
	// Partial failure indicator (same shape as the UI panel's
	// namespaceErrors): which configured namespaces could not be listed.
	if len(res.Errors) > 0 {
		resp["namespace_errors"] = res.Errors
	}
	return mcpJSONResult(resp)
}

// mcpListLinkedIssues answers the read-only list_linked_issues tool
// (issue #680): the session's GitHub issue linkage from hub-authoritative
// metadata — repo-qualified IssueRefs, legacy IssueNumbers, the singular
// hub-preserved IssueNumber (the key mcpLinkedIssueKeys matches PRs on),
// and the SubmittedDrafts planner ledger. All fields are hub-owned and
// preserved across daemon flushes by mergeHubMetadata, so the listing
// reflects the source of truth. Authorization goes through
// loadAuthorizedMCPMeta, so a session in a repo the token does not cover
// yields the generic "session not found or access denied" error.
func (s *Server) mcpListLinkedIssues(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	var args struct {
		SessionID string `json:"session_id"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	meta, errRes, ok := s.loadAuthorizedMCPMeta(ctx, tok, args.SessionID)
	if !ok {
		return errRes
	}
	issueRefs := meta.IssueRefs
	if issueRefs == nil {
		issueRefs = []sessions.IssueRef{}
	}
	issueNumbers := meta.IssueNumbers
	if issueNumbers == nil {
		issueNumbers = []int{}
	}
	drafts := meta.SubmittedDrafts
	if drafts == nil {
		drafts = []sessions.SubmittedDraft{}
	}
	return mcpJSONResult(map[string]any{
		"session_id":       meta.SessionID,
		"repo":             meta.Repo,
		"issue_refs":       issueRefs,
		"issue_numbers":    issueNumbers,
		"issue_number":     meta.IssueNumber,
		"submitted_drafts": drafts,
	})
}

// mcpLinkedIssueKeys builds the set of repo-qualified "repo|number" issue
// keys linked to a session: IssueRefs (as recorded), legacy IssueNumbers and
// SubmittedDrafts entries (assumed to live on the session's own repo, the
// same assumption mergeHubMetadata and the draft chain make).
func mcpLinkedIssueKeys(meta sessions.Metadata) map[string]struct{} {
	keys := make(map[string]struct{}, len(meta.IssueRefs)+len(meta.IssueNumbers)+len(meta.SubmittedDrafts)+1)
	add := func(repo string, number int) {
		if number > 0 {
			keys[strings.ToLower(strings.TrimSpace(repo))+"|"+strconv.Itoa(number)] = struct{}{}
		}
	}
	for _, ref := range meta.IssueRefs {
		add(ref.Repo, ref.Number)
	}
	for _, n := range meta.IssueNumbers {
		add(meta.Repo, n)
	}
	for _, d := range meta.SubmittedDrafts {
		add(meta.Repo, d.IssueNumber)
	}
	if meta.IssueNumber > 0 {
		add(meta.Repo, meta.IssueNumber)
	}
	return keys
}

// mcpListLinkedPRs answers the read-only list_linked_prs tool (issue #680):
// PRs derived from the session's linked issue(s). It scans every indexed
// session for repo-qualified issue overlap with the caller's linked issues
// (IssueNumbers/IssueRefs/SubmittedDrafts), always includes the caller's own
// PR (with the PRAutoLinked flag), and filters candidates through
// mcpTokenAllowsRepo so sessions in repos the token does not cover are never
// enumerated. Only sessions actually linked to a PR are reported. Like
// list_sessions, results are compact, newest-first, capped at
// mcpMaxListLimit, and hard-enveloped by mcpJSONResult.
func (s *Server) mcpListLinkedPRs(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	var args struct {
		SessionID string `json:"session_id"`
		Limit     int    `json:"limit"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	meta, errRes, ok := s.loadAuthorizedMCPMeta(ctx, tok, args.SessionID)
	if !ok {
		return errRes
	}
	if args.Limit <= 0 {
		args.Limit = mcpDefaultListLimit
	}
	if args.Limit > mcpMaxListLimit {
		args.Limit = mcpMaxListLimit
	}

	linked := mcpLinkedIssueKeys(*meta)

	type compactPR struct {
		SessionID    string        `json:"session_id"`
		SessionKind  sessions.Kind `json:"session_kind,omitempty"`
		Repo         string        `json:"repo,omitempty"`
		PRNumber     int           `json:"pr_number,omitempty"`
		PRAutoLinked bool          `json:"pr_auto_linked,omitempty"`
		HeadSHA      string        `json:"head_sha,omitempty"`
		Status       string        `json:"status,omitempty"`
		Verdict      string        `json:"verdict,omitempty"`
		Findings     int           `json:"findings,omitempty"`
		EndReason    string        `json:"end_reason,omitempty"`
		StartedAt    string        `json:"started_at,omitempty"`
		UpdatedAt    string        `json:"updated_at,omitempty"`
	}

	metas := s.listSessionMetas(ctx)
	if metas == nil {
		return mcpErrorResult("failed to list sessions")
	}
	matched := make([]compactPR, 0)
	seen := make(map[string]struct{})
	for i := range metas {
		m := metas[i]
		if !mcpTokenAllowsRepo(tok, m.Repo) {
			// Strictly repo-scoped: never enumerate sessions whose repo the
			// caller token does not cover, even when they share an issue.
			continue
		}
		sharesIssue := false
		for k := range mcpLinkedIssueKeys(m) {
			if _, ok := linked[k]; ok {
				sharesIssue = true
				break
			}
		}
		isCaller := m.SessionID == meta.SessionID
		if !isCaller && !sharesIssue {
			continue
		}
		if m.PRNumber <= 0 {
			// Not a PR: report only sessions actually linked to a pull request.
			continue
		}
		if _, dup := seen[m.SessionID]; dup {
			continue
		}
		seen[m.SessionID] = struct{}{}
		matched = append(matched, compactPR{
			SessionID:    m.SessionID,
			SessionKind:  m.SessionKind,
			Repo:         m.Repo,
			PRNumber:     m.PRNumber,
			PRAutoLinked: m.PRAutoLinked,
			HeadSHA:      m.HeadSHA,
			Status:       string(m.Status),
			Verdict:      m.Verdict,
			Findings:     m.Findings,
			EndReason:    m.EndReason,
			StartedAt:    m.StartedAt,
			UpdatedAt:    m.UpdatedAt,
		})
	}

	sort.Slice(matched, func(i, j int) bool {
		ti := matched[i].UpdatedAt
		if ti == "" {
			ti = matched[i].StartedAt
		}
		tj := matched[j].UpdatedAt
		if tj == "" {
			tj = matched[j].StartedAt
		}
		return ti > tj
	})
	resp := map[string]any{
		"session_id": meta.SessionID,
		"prs":        matched,
		"total":      len(matched),
	}
	if len(matched) > args.Limit {
		resp["prs"] = matched[:args.Limit]
		resp["truncated"] = true
	}
	return mcpJSONResult(resp)
}

type parsedToolCall struct {
	name    string
	path    string
	summary string
}

func extractToolCalls(msg map[string]any) []parsedToolCall {
	content, ok := msg["content"].([]any)
	if !ok {
		return nil
	}
	var calls []parsedToolCall
	for _, raw := range content {
		blk, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if t, _ := blk["type"].(string); t != "toolCall" {
			continue
		}
		name, _ := blk["name"].(string)
		var path string
		var summary string
		if args, ok := blk["arguments"].(map[string]any); ok {
			for _, k := range []string{"path", "file_path", "filePath"} {
				if v, ok := args[k].(string); ok && strings.TrimSpace(v) != "" {
					path = strings.TrimSpace(v)
					break
				}
			}
			if cmd, ok := args["command"].(string); ok && strings.TrimSpace(cmd) != "" {
				summary = name + ": " + strings.TrimSpace(cmd)
			} else if path != "" {
				summary = name + ": " + path
			} else {
				summary = name
			}
		} else {
			summary = name
		}
		calls = append(calls, parsedToolCall{name: name, path: path, summary: summary})
	}
	return calls
}

func extractMessageText(msg map[string]any) string {
	switch c := msg["content"].(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, raw := range c {
			blk, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			if t, _ := blk["type"].(string); t == "text" {
				if txt, ok := blk["text"].(string); ok && txt != "" {
					parts = append(parts, txt)
				}
			}
		}
		return strings.Join(parts, "\n")
	}
	if sum, ok := msg["summary"].(string); ok {
		return sum
	}
	return ""
}

func extractSearchableTurnText(msg map[string]any) string {
	var parts []string
	if txt := extractMessageText(msg); txt != "" {
		parts = append(parts, txt)
	}
	for _, tc := range extractToolCalls(msg) {
		if tc.summary != "" {
			parts = append(parts, tc.summary)
		}
	}
	return strings.Join(parts, "\n")
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	i := maxBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i] + "…"
}

func sortedKeys(m map[string]struct{}, limit int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, truncateUTF8(k, 256))
	}
	sort.Strings(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}
