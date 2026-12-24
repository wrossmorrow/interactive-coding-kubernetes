package hub

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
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
	// mcpProgress* bound the per-card lists (checks/reviews/sessions) of the
	// get_session_progress tool so one busy card cannot blow the
	// mcpMaxResponseBytes envelope; overflow is reported via per-list
	// truncated flags (issue #681).
	mcpProgressMaxChecks   = 10
	mcpProgressMaxReviews  = 10
	mcpProgressMaxSessions = 10
	// mcpProgressMaxItems caps the number of emitted progress items (one per
	// linked issue key + one per carried PR) with an items_truncated flag.
	// Even capped, fully-populated worst-case items can still overflow the
	// mcpMaxResponseBytes envelope, so emission additionally trims trailing
	// items until the payload fits rather than hard-erroring.
	mcpProgressMaxItems = 5
	// mcpProgressMaxTasks caps the planner session's Task list in the
	// progress response (newest-first, tasks_truncated flag on overflow).
	// Task titles are uncapped, so the trim-to-fit loop additionally drops
	// trailing tasks (oldest first) when the envelope still overflows, keeping
	// the fallback a degraded response rather than a hard byte-cap error.
	mcpProgressMaxTasks = 50
)

// MCPToken represents a static read-only bearer token scoped to a set of
// GitHub repositories ("owner/repo", or "*" for all repos) for POST /mcp.
type MCPToken struct {
	ID    string   `json:"id"`
	Token string   `json:"token"`
	Repos []string `json:"repos"`
	// SessionOwnerID, when non-empty, marks the token as a derived
	// per-session planner MCP token (issue #697): the planner draft write
	// tools (create_draft/update_draft/abandon_draft/list_drafts) accept
	// only tokens carrying it. Set exclusively by derivedMCPToken;
	// json:"-" keeps statically configured (read-only) tokens unable to
	// carry it.
	SessionOwnerID string `json:"-"`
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
//     into the token at issuance (signing-key mode only; the hub mints these
//     via TokenManager.IssueMCPToken and hands the bearer to planner sandboxes
//     at spawn — legacy/default-chart and repo-less spawns get none);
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
	if derived, ok := s.derivedMCPToken(r.Context(), tok); ok {
		return derived, true
	}
	var matched *MCPToken
	for i := range s.mcpTokens {
		if subtle.ConstantTimeCompare([]byte(s.mcpTokens[i].Token), []byte(tok)) == 1 {
			matched = &s.mcpTokens[i]
		}
	}
	if matched != nil {
		return matched, true
	}
	return nil, false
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
// answers 401; there is no broader fallback. Because derived tokens are
// stateless and unrevocable, a closed-status gate is their only expiry: if
// the session's metadata is known to be closed, its bearer stops
// authenticating instead of retaining repo read access forever. The gate
// fails open on a metadata lookup error or an unknown session — closing there
// would drop MCP for live planners during a transient store outage — but the
// fail-open is never silent: each path logs (distinguishing sessions.ErrNotFound
// from transient errors) so a closed-session token authenticating during
// control-plane trouble is observable (PR #688 review).
func (s *Server) derivedMCPToken(ctx context.Context, bearer string) (*MCPToken, bool) {
	sessionID, repo, ok := s.tokens.VerifyMCPToken(bearer)
	if !ok {
		return nil, false
	}
	meta, err := s.loadMetadata(ctx, sessionID)
	switch {
	case err != nil:
		if errors.Is(err, sessions.ErrNotFound) {
			log.Printf("mcp: derived token presented for unknown session %s; closed-gate check skipped, bearer allowed (stateless)", sessionID)
		} else {
			log.Printf("mcp: derived token for session %s: metadata lookup failed (%v); closed-gate check failed open, bearer allowed", sessionID, err)
		}
	case meta != nil && meta.Status == sessions.StatusClosed:
		return nil, false
	}
	return &MCPToken{
		ID:             "session:" + sessionID,
		Token:          bearer,
		Repos:          []string{repo},
		SessionOwnerID: sessionID,
	}, true
}

// issuePlannerMCPToken issues the derived per-session read-only MCP bearer
// for a planner sandbox (issue #683). Issuance must never fail the spawn —
// legacy mode legitimately disables derived tokens, and the create handler
// explicitly allows repo-less planners — so this returns "" on refusal. But a
// planner with a concrete repo that ends up with no token would spawn
// without the session-hub MCP tools its prompt advertises, so that refusal is
// logged to keep the misdelivery diagnosable (PR #688 review).
func (s *Server) issuePlannerMCPToken(sessionID, repo string) string {
	tok, ok := s.tokens.IssueMCPToken(sessionID, repo)
	if !ok && strings.TrimSpace(repo) != "" {
		log.Printf("session %s: planner MCP token issuance declined for repo=%q; spawning without session-hub MCP token", sessionID, repo)
	}
	return tok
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
				"tools": mcpToolDefinitions(tok),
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

func mcpToolDefinitions(tok *MCPToken) []map[string]any {
	roAnnot := map[string]any{
		"readOnlyHint":    true,
		"destructiveHint": false,
		"idempotentHint":  true,
		"openWorldHint":   false,
	}
	defs := []map[string]any{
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
		{
			"name":        "get_session_progress",
			"description": "Return the pipeline outcome for a session: for every issue/PR linked to it (IssueRefs, legacy IssueNumbers, the hub-preserved issue_number, SubmittedDrafts, and same-issue/PR session joins), the board status stitched from the hub's board cache — issue state/labels, PR state/merged/review_state/reviews, check-run name/status/conclusion, automerge-policy verdict (within_files/within_lines/blocked_path_hits/blocked_paths_truncated/counted_lines/maintainer_approved/blocked_labels), main_build run status — plus the linked review/fix sessions (newest-first, capped with a truncated flag) and a live-session buildStats-style rollup (review_sessions, fix_sessions, last_review_session_id). Each item additionally pivots on its Task when one is linked (task_id, task_status, and external_ref carrying the issue and PR number, resolved from the session's task stamp or the issue's task reverse lookup), and a planner session's response lists its Tasks newest-first (id, title, status, external_ref, capped with a tasks_truncated flag); task fields are omitted fail-open when no task store is configured or no task matches. The number of items and tasks is capped (items_truncated/tasks_truncated flags), and both payload lists trim-to-fit the response envelope instead of hard-erroring. Mirrors GET /api/board: when the board surface is unconfigured (no poller and no board cache), the tool fails open with board_available=false and session-only data instead of an error. Additionally, when the hub's JobStore is configured and the session carries a run id, the response includes a jobs array (kind, status, 1-based attempt, conclusion, summary, error per row, attempt-ascending) with the execution history for the session's run — every attempt of a re-run, so attempt/retry counts come straight from the hub-owned ledger with no GitHub REST calls; the key is omitted fail-open when no job rows match. Strictly read-only and repo-scoped: only sessions and cards whose repo is in the caller token's allowlist may appear.",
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
			"name":        "get_release_status",
			"description": "Read-only release-artifact status for a repository tag, from hub-owned state only (zero GitHub REST calls). jobs: JobStore rows of kind release/deploy/ci for the repo, newest-first, when the JobStore is configured, each with its git ref (ref) and a tag_matched flag when the row's trigger carried a git ref equal to the requested tag (job rows carry only workflow/URL/head SHA/ref: tag-triggered rows are tag-attributable, older rows and branch-triggered rows are not, so the listing stays repo+kind+cutoff scoped); jobs_tag_matched counts the tag-matched rows; the kind and optional RFC3339 since cutoff filter the query before the row limit (busy-repo release rows are never starved by rows of other kinds), and the jobs key is omitted fail-open when the JobStore is unconfigured or no rows match; per-row summary/error are capped. deployments: post-release deployment records whose tag or version equals the requested tag, when the DeploymentStore is configured, each with its live workload overlay (namespace/kind/name/health/ready_replicas/desired_replicas) when a WorkloadSource observes the workload; the key is omitted fail-open when the store is unconfigured. latest_tag: the newest known tag for the repo from the board cache, omitted when the tag source is unconfigured or the tag is unknown. The response trim-to-fits the byte envelope by shedding trailing deployment then job rows (jobs_truncated/deployments_truncated flags) instead of hard-erroring.",
			"annotations": roAnnot,
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"repo", "tag"},
				"properties": map[string]any{
					"repo":  map[string]any{"type": "string", "description": "GitHub repository (owner/name)"},
					"tag":   map[string]any{"type": "string", "description": "Release tag (e.g. v0.0.74)"},
					"since": map[string]any{"type": "string", "description": "Optional RFC3339 cutoff: only job rows with created_at >= since are reported"},
					"limit": map[string]any{"type": "integer", "default": mcpDefaultListLimit, "minimum": 1, "maximum": mcpMaxListLimit, "description": "Max release/deploy/ci job rows returned (the kind/since filters apply before the limit, so busy-repo release rows are never starved by rows of other kinds; clamped to 25)"},
				},
			},
		},
	}
	// Planner draft write tools (issue #697): listed only for the derived
	// per-session planner MCP token (single repo, session-bound); static
	// multi-repo tokens stay strictly read-only and never see them. The
	// repo comes from the token's signed claim, never from tool arguments;
	// these tools manage hub-side draft Task rows only and never write to
	// GitHub — issue submission stays on the user's submit path.
	if tok != nil && strings.TrimSpace(tok.SessionOwnerID) != "" {
		writeAnnot := map[string]any{
			"readOnlyHint":    false,
			"destructiveHint": false,
			"idempotentHint":  false,
			"openWorldHint":   false,
		}
		defs = append(defs,
			map[string]any{
				"name":        "create_draft",
				"description": "Create a hub-side issue draft (Task, status draft) for this planner session's repo. The body must follow the drafted-issue layout and include the required '## Problem' section (## Problem, ## Requested Changes, ## Verification). depends_on_task_ids must reference existing draft tasks in the same session and repo (no cycles, no self-dependency). Never creates a GitHub issue: submission stays on the user's submit path.",
				"annotations": writeAnnot,
				"inputSchema": map[string]any{
					"type":     "object",
					"required": []string{"title", "body"},
					"properties": map[string]any{
						"title":               map[string]any{"type": "string", "description": "Issue draft title (non-empty)"},
						"body":                map[string]any{"type": "string", "description": "Issue draft body; must include a '## Problem' section (drafted-issue layout)"},
						"depends_on_task_ids": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Optional ids of existing tasks in this session this draft depends on"},
					},
				},
			},
			map[string]any{
				"name":        "update_draft",
				"description": "Revise a draft task this session created (draft status only; edits to submitted/queued/solving/in_review/done/abandoned tasks are rejected). Provide title, body, and/or depends_on_task_ids; a provided body must include the '## Problem' section.",
				"annotations": writeAnnot,
				"inputSchema": map[string]any{
					"type":     "object",
					"required": []string{"task_id"},
					"properties": map[string]any{
						"task_id":             map[string]any{"type": "string", "description": "Task id from list_drafts"},
						"title":               map[string]any{"type": "string", "description": "New title (non-empty)"},
						"body":                map[string]any{"type": "string", "description": "New body; must include a '## Problem' section"},
						"depends_on_task_ids": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Replacement dependency set (same session and repo, no cycles, no self-dependency)"},
					},
				},
			},
			map[string]any{
				"name":        "abandon_draft",
				"description": "Mark a draft task this session created as abandoned (draft status only). Abandoned drafts are excluded from submission: they are never filed as GitHub issues.",
				"annotations": writeAnnot,
				"inputSchema": map[string]any{
					"type":     "object",
					"required": []string{"task_id"},
					"properties": map[string]any{
						"task_id": map[string]any{"type": "string", "description": "Task id from list_drafts"},
					},
				},
			},
			map[string]any{
				"name":        "list_drafts",
				"description": "List this planner session's tasks (all statuses, newest first) with id, title, status, and external_ref (the linked GitHub issue/PR, once submitted).",
				"annotations": writeAnnot,
				"inputSchema": map[string]any{
					"type":       "object",
					"properties": map[string]any{},
				},
			},
		)
	}
	return defs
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
	case "get_session_progress":
		return s.mcpGetSessionProgress(ctx, tok, rawArgs)
	case "get_release_status":
		return s.mcpGetReleaseStatus(ctx, tok, rawArgs)
	case "create_draft":
		return s.mcpCreateDraft(ctx, tok, rawArgs)
	case "update_draft":
		return s.mcpUpdateDraft(ctx, tok, rawArgs)
	case "abandon_draft":
		return s.mcpAbandonDraft(ctx, tok, rawArgs)
	case "list_drafts":
		return s.mcpListDrafts(ctx, tok, rawArgs)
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

// mcpReleaseJob is one JobStore row projected into a get_release_status
// response (issue #849). A row carries the run's git ref (ExternalRef.Ref:
// the tag on tag-triggered runs, the branch otherwise, empty when unknown —
// issue #927), so it is tag-attributable: TagMatched marks rows whose Ref
// equals the requested tag. Rows whose trigger carried no ref (older rows,
// branch-triggered runs) are not tag-attributable, so the listing stays
// repo+kind+cutoff scoped — the tool description says so.
type mcpReleaseJob struct {
	Kind       state.JobKind   `json:"kind"`
	Workflow   string          `json:"workflow,omitempty"`
	Status     state.JobStatus `json:"status,omitempty"`
	Conclusion string          `json:"conclusion,omitempty"`
	Attempt    int             `json:"attempt,omitempty"`
	URL        string          `json:"url,omitempty"`
	Ref        string          `json:"ref,omitempty"`
	TagMatched bool            `json:"tag_matched,omitempty"`
	Error      string          `json:"error,omitempty"`
	Summary    string          `json:"summary,omitempty"`
	StartedAt  string          `json:"started_at,omitempty"`
	EndedAt    string          `json:"ended_at,omitempty"`
}

// mcpReleaseWorkload is one live workload overlay projected into a
// get_release_status deployment (issue #849): rollout health of the
// workload observed for the deployment's (repo, environment).
type mcpReleaseWorkload struct {
	Namespace       string `json:"namespace,omitempty"`
	Kind            string `json:"kind,omitempty"`
	Name            string `json:"name,omitempty"`
	Health          string `json:"health,omitempty"`
	ReadyReplicas   int32  `json:"ready_replicas"`
	DesiredReplicas int32  `json:"desired_replicas"`
}

// mcpReleaseDeployment is one deployment record projected into a
// get_release_status response (issue #849): the top-level record fields
// plus the live workload overlay. The health/replica fields live in the
// overlay (WorkloadSource), not in DeploymentRecord itself.
type mcpReleaseDeployment struct {
	Tag         string               `json:"tag"`
	Version     string               `json:"version,omitempty"`
	Environment string               `json:"environment,omitempty"`
	Status      string               `json:"status,omitempty"`
	RunURL      string               `json:"run_url,omitempty"`
	UpdatedAt   string               `json:"updated_at,omitempty"`
	Workloads   []mcpReleaseWorkload `json:"workloads,omitempty"`
}

// mcpReleaseKinds are the JobKinds a get_release_status jobs listing
// reports: the release pipeline plus CI (a tag cut's check runs). The
// listing is queried through ListJobsByRepoKinds so the row limit applies
// after this kind filter (busy-repo release rows are never starved by
// newer solve/review/fix rows of the same repo).
var mcpReleaseKinds = []state.JobKind{state.JobKindRelease, state.JobKindDeploy, state.JobKindCI}

// mcpGetReleaseStatus answers the read-only get_release_status tool
// (issue #849): what the hub observed for a repo+tag, from hub-owned state
// only — zero GitHub REST calls. Repo scope is fail-closed like the other
// repo-scoped tools (no fallback listing). Fail-open omissions: jobs when
// the JobStore is nil or empty (get_session_progress precedent),
// deployments when the DeploymentStore is nil or no record matches the
// tag, latest_tag when the tag source is unconfigured/unknown.
func (s *Server) mcpGetReleaseStatus(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	var args struct {
		Repo  string `json:"repo"`
		Tag   string `json:"tag"`
		Since string `json:"since"`
		Limit int    `json:"limit"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	args.Repo = strings.TrimSpace(args.Repo)
	args.Tag = strings.TrimSpace(args.Tag)
	if args.Repo == "" {
		return mcpErrorResult("repo is required")
	}
	if args.Tag == "" {
		return mcpErrorResult("tag is required")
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
	var since time.Time
	if cutoff := strings.TrimSpace(args.Since); cutoff != "" {
		parsed, err := time.Parse(time.RFC3339, cutoff)
		if err != nil {
			return mcpErrorResult("invalid since (want RFC3339): " + err.Error())
		}
		since = parsed
	}

	out := map[string]any{"repo": args.Repo, "tag": args.Tag}

	// jobs: repo+kind+cutoff scoped with per-row tag attribution (issue
	// #927): a row whose ExternalRef.Ref equals the requested tag is
	// tag_matched; rows whose trigger carried no ref are unattributable.
	// The kind/cutoff filters and the row limit are applied by the store
	// query (ListJobsByRepoKinds), so release rows are never starved out by
	// newer rows of other kinds. Omitted fail-open when the JobStore is nil
	// (unconfigured local/dev mode), the store read fails (logged), or no
	// row matches the kind/cutoff filters.
	if s.jobs != nil {
		rows, err := s.jobs.ListJobsByRepoKinds(ctx, args.Repo, mcpReleaseKinds, since, args.Limit)
		if err != nil {
			log.Printf("mcp: get_release_status list jobs for %s: %v", args.Repo, err)
		} else {
			jobs := make([]mcpReleaseJob, 0, len(rows))
			for _, j := range rows {
				// Cap the free-text fields per row (mcpMaxSummaryField): Job.Error
				// is uncapped in the store (it can carry err.Error() text), so
				// without this a handful of rows could blow the response envelope
				// before the trim-to-fit loop below ever sees them.
				row := mcpReleaseJob{
					Kind:       j.Kind,
					Status:     j.Status,
					Conclusion: j.Conclusion,
					Error:      truncateUTF8(j.Error, mcpMaxSummaryField),
					Summary:    truncateUTF8(j.Summary, mcpMaxSummaryField),
				}
				if j.ExternalRef != nil {
					row.Workflow = j.ExternalRef.Workflow
					row.Attempt = j.ExternalRef.Attempt
					row.URL = j.ExternalRef.URL
					row.Ref = j.ExternalRef.Ref
					if strings.TrimSpace(j.ExternalRef.Ref) == args.Tag {
						row.TagMatched = true
					}
				}
				if j.StartedAt != nil {
					row.StartedAt = j.StartedAt.UTC().Format(time.RFC3339)
				}
				if j.EndedAt != nil {
					row.EndedAt = j.EndedAt.UTC().Format(time.RFC3339)
				}
				jobs = append(jobs, row)
			}
			if len(jobs) > 0 {
				out["jobs"] = jobs
			}
		}
	}

	// deployments: records whose Tag or Version equals the requested tag,
	// each overlaid with the live workload observed for its
	// (repo, environment) when that workload runs the tag (issue #549).
	// Omitted fail-open when the DeploymentStore is nil or no record
	// matches.
	if s.deployments != nil {
		records, err := s.listDeploymentRecords(ctx, args.Repo)
		if err != nil {
			log.Printf("mcp: get_release_status list deployments for %s: %v", args.Repo, err)
		} else {
			workloadIdx := map[string]WorkloadStatus{}
			if s.workloadSource != nil {
				workloadIdx = indexWorkloads(s.workloadSource.Workloads())
			}
			deployments := make([]mcpReleaseDeployment, 0, len(records))
			for _, rec := range records {
				if rec.Tag != args.Tag && rec.Version != args.Tag {
					continue
				}
				dep := mcpReleaseDeployment{
					Tag:         rec.Tag,
					Version:     rec.Version,
					Environment: rec.Environment,
					Status:      rec.Status,
					RunURL:      rec.RunURL,
					UpdatedAt:   rec.UpdatedAt,
				}
				if wl, ok := workloadIdx[workloadMergeKey(rec.Repo, rec.Environment)]; ok && workloadMatchesTag(wl, rec.Tag) {
					dep.Workloads = []mcpReleaseWorkload{{
						Namespace:       wl.Namespace,
						Kind:            wl.Kind,
						Name:            wl.Name,
						Health:          wl.Health,
						ReadyReplicas:   wl.ReadyReplicas,
						DesiredReplicas: wl.DesiredReplicas,
					}}
				}
				deployments = append(deployments, dep)
			}
			if len(deployments) > 0 {
				out["deployments"] = deployments
			}
		}
	}

	// latest_tag: the board cache's newest known tag for the repo; omitted
	// when the tag source is unconfigured (role=web: nil taskWatcher) or
	// the repo's tag is unknown.
	if latest, ok := s.LatestTag(args.Repo); ok {
		out["latest_tag"] = latest
	}

	trimReleaseStatusToFit(out)
	return mcpJSONResult(out)
}

// trimReleaseStatusToFit sheds trailing deployment rows from out and then
// trailing job rows until the marshaled get_release_status payload fits the
// mcpMaxResponseBytes envelope (get_session_progress precedent), so the tool
// degrades rows instead of letting mcpJSONResult hard-error the whole call.
// Deployments go first, then jobs, so the most query-relevant rows degrade
// last. A *_truncated flag is emitted whenever rows were shed but at least
// one row survives; when a listing is shed entirely its key is dropped
// (indistinguishable from the fail-open omission above).
//
// The fit check reserves headroom (mcpReleaseStatusFlagReserve) for the
// post-trim flags it emits (jobs_truncated / deployments_truncated /
// jobs_tag_matched): without the reserve, a payload landing within a few
// dozen bytes of the cap could be pushed over it by a flag and hard-error
// in mcpJSONResult — the exact failure the trim pass exists to avoid.
// jobs_tag_matched fires on every jobs-present response, including the
// untruncated common path, so the reserve applies even when nothing is shed.
func trimReleaseStatusToFit(out map[string]any) {
	// Largest flag combination reachable: jobs are only shed after
	// deployments are shed entirely (key dropped, deployments_truncated not
	// emitted), so jobs_truncated + jobs_tag_matched (~42 bytes) is the worst
	// case; 64 bytes covers it with margin.
	const mcpReleaseStatusFlagReserve = 64
	jobsTruncated, deploymentsTruncated := false, false
	for {
		if b, err := json.Marshal(out); err == nil && len(b) <= mcpMaxResponseBytes-mcpReleaseStatusFlagReserve {
			break
		}
		if deps, ok := out["deployments"].([]mcpReleaseDeployment); ok && len(deps) > 0 {
			deps = deps[:len(deps)-1]
			deploymentsTruncated = true
			if len(deps) == 0 {
				delete(out, "deployments")
			} else {
				out["deployments"] = deps
			}
			continue
		}
		if jobList, ok := out["jobs"].([]mcpReleaseJob); ok && len(jobList) > 0 {
			jobList = jobList[:len(jobList)-1]
			jobsTruncated = true
			if len(jobList) == 0 {
				delete(out, "jobs")
			} else {
				out["jobs"] = jobList
			}
			continue
		}
		break
	}
	if jobList, ok := out["jobs"].([]mcpReleaseJob); ok && len(jobList) > 0 && jobsTruncated {
		out["jobs_truncated"] = true
	}
	// jobs_tag_matched counts the tag-matched rows that survived the trim
	// (computed here, not during row projection, so a shed tag-matched row
	// can never leave a stale count).
	if jobList, ok := out["jobs"].([]mcpReleaseJob); ok && len(jobList) > 0 {
		n := 0
		for _, j := range jobList {
			if j.TagMatched {
				n++
			}
		}
		out["jobs_tag_matched"] = n
	}
	if deps, ok := out["deployments"].([]mcpReleaseDeployment); ok && len(deps) > 0 && deploymentsTruncated {
		out["deployments_truncated"] = true
	}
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

// ---------- get_session_progress (issue #681) ----------

// mcpProgressIssue is the compact issue-side status of a progress item.
type mcpProgressIssue struct {
	Number int      `json:"number"`
	State  string   `json:"state,omitempty"`
	Title  string   `json:"title,omitempty"`
	Labels []string `json:"labels,omitempty"`
}

// mcpProgressReview is one PR review summary (the body behind ReviewState).
type mcpProgressReview struct {
	ID          int64  `json:"id,omitempty"`
	State       string `json:"state,omitempty"`
	User        string `json:"user,omitempty"`
	SubmittedAt string `json:"submitted_at,omitempty"`
	HTMLURL     string `json:"html_url,omitempty"`
}

// mcpProgressPR is the compact PR-side status of a progress item.
type mcpProgressPR struct {
	Number           int                 `json:"number"`
	State            string              `json:"state,omitempty"`
	Merged           bool                `json:"merged"`
	MergedAt         string              `json:"merged_at,omitempty"`
	ReviewState      string              `json:"review_state,omitempty"`
	Reviews          []mcpProgressReview `json:"reviews,omitempty"`
	ReviewsTruncated bool                `json:"reviews_truncated,omitempty"`
}

// mcpProgressCheck is one check-run on the merge (or head) commit.
type mcpProgressCheck struct {
	Name       string `json:"name"`
	Status     string `json:"status,omitempty"`
	Conclusion string `json:"conclusion,omitempty"`
}

// mcpProgressPolicy is the automerge-policy verdict for the card's PR.
type mcpProgressPolicy struct {
	Present         bool     `json:"present"`
	MaxChangedFiles int      `json:"max_changed_files"`
	MaxChangedLines int      `json:"max_changed_lines"`
	WithinFiles     bool     `json:"within_files"`
	WithinLines     bool     `json:"within_lines"`
	BlockedPathHits []string `json:"blocked_path_hits"`
	// CountedLines mirrors BoardPolicy.CountedLines: the effective
	// maxChangedLines comparison total when the policy applies line
	// exclusions; omitted otherwise, so unchanged cards serialize
	// byte-identically.
	CountedLines int `json:"counted_lines,omitempty"`
	// MaintainerApproved mirrors BoardPolicy.MaintainerApproved: the
	// gar automergeOnMaintainerApproval fast path is ACTIVE for this PR.
	// Omitted otherwise.
	MaintainerApproved bool `json:"maintainer_approved,omitempty"`
	// BlockedLabels mirrors BoardPolicy.BlockedLabels: the policy block
	// labels present on the PR. Omitted when none apply.
	BlockedLabels []string `json:"blocked_labels,omitempty"`
	// BlockedPathsTruncated marks the blocked-path outcome as evaluated on
	// a truncated (100-record capped) file list: an empty hit list then
	// does not mean the PR is blocked-path clean.
	BlockedPathsTruncated bool `json:"blocked_paths_truncated,omitempty"`
}

// mcpProgressSession is one linked pipeline session.
type mcpProgressSession struct {
	SessionID   string        `json:"session_id"`
	SessionKind sessions.Kind `json:"session_kind,omitempty"`
	Status      string        `json:"status,omitempty"`
	Verdict     string        `json:"verdict,omitempty"`
	Findings    int           `json:"findings,omitempty"`
	EndReason   string        `json:"end_reason,omitempty"`
}

// mcpProgressJob is one JobStore row enriched into a get_session_progress
// response (issue #795, Phase 2.1): the compact execution-history projection
// of one attempt of the caller session's run — kind, status, 1-based
// attempt, and the bottom-line conclusion/summary/failure-reason — so MCP
// consumers see the execution history plus attempt/retry counts without
// transcript spelunking.
type mcpProgressJob struct {
	Kind       state.JobKind   `json:"kind,omitempty"`
	Status     state.JobStatus `json:"status,omitempty"`
	Attempt    int             `json:"attempt,omitempty"`
	Conclusion string          `json:"conclusion,omitempty"`
	Summary    string          `json:"summary,omitempty"`
	Error      string          `json:"error,omitempty"`
}

const (
	// mcpProgressMaxJobs caps the job rows in a progress response (re-runs
	// per run are few; the cap only bounds pathological rows). When the cap
	// bites, the NEWEST attempts survive (see mcpSessionJobs).
	mcpProgressMaxJobs = 10
)

// mcpProgressStats is the buildStats-style rollup for one item.
type mcpProgressStats struct {
	ReviewSessions      int    `json:"review_sessions"`
	FixSessions         int    `json:"fix_sessions"`
	LastReviewSessionID string `json:"last_review_session_id,omitempty"`
}

// mcpProgressItem is one linked issue/PR with its stitched board status.
type mcpProgressItem struct {
	Repo              string                 `json:"repo,omitempty"`
	IssueNumber       int                    `json:"issue_number,omitempty"`
	PRNumber          int                    `json:"pr_number,omitempty"`
	TaskID            string                 `json:"task_id,omitempty"`
	TaskStatus        string                 `json:"task_status,omitempty"`
	ExternalRef       *state.TaskExternalRef `json:"external_ref,omitempty"`
	Issue             *mcpProgressIssue      `json:"issue,omitempty"`
	PR                *mcpProgressPR         `json:"pr,omitempty"`
	Checks            []mcpProgressCheck     `json:"checks,omitempty"`
	ChecksTruncated   bool                   `json:"checks_truncated,omitempty"`
	Policy            *mcpProgressPolicy     `json:"policy,omitempty"`
	MainBuild         *BoardRun              `json:"main_build,omitempty"`
	Sessions          []mcpProgressSession   `json:"sessions,omitempty"`
	SessionsTruncated bool                   `json:"sessions_truncated,omitempty"`
	Stats             mcpProgressStats       `json:"stats"`
}

// mcpProgressTask resolves the Task the given issue item pivots on
// (issue #731), or nil when none is found. Resolution order: a TaskID
// stamped on the caller session or one of the item's sessions (the hub
// stamps it from the same reverse lookup, so a stamped task always
// carries ExternalRef.Number == the issue it was stamped for — accept it
// only when that matches this item's issue, since a session linking
// multiple issues would otherwise report its stamp on every item), then
// the (repo, issue) reverse lookup itself. Fail-open by contract: no task store, a store error, a
// missing task, or a task in a repo the caller token does not cover all
// yield nil — the progress item simply carries no task fields.
func (s *Server) mcpProgressTask(ctx context.Context, tok *MCPToken, taskID string, metas []sessions.Metadata, repo string, issueNumber int) *state.Task {
	if s.tasks == nil || issueNumber <= 0 {
		return nil
	}
	// 1. TaskID stamped on the caller or an item session (hub-owned; only
	//    accepted when the task lives in the item's repo and belongs to this
	//    item's issue — a stamp covers exactly one issue, so it must never be
	//    reported on a sibling item's row).
	stampMatches := func(t *state.Task) bool {
		return t != nil && strings.EqualFold(strings.TrimSpace(t.Repo), repo) &&
			mcpTokenAllowsRepo(tok, t.Repo) &&
			t.ExternalRef != nil && t.ExternalRef.Number == issueNumber
	}
	if id := strings.TrimSpace(taskID); id != "" {
		if t, err := s.tasks.GetTask(ctx, id); err == nil && stampMatches(t) {
			return t
		}
	}
	for i := range metas {
		id := strings.TrimSpace(metas[i].TaskID)
		if id == "" {
			continue
		}
		if t, err := s.tasks.GetTask(ctx, id); err == nil && stampMatches(t) {
			return t
		}
	}
	// 2. Reverse lookup from the linked issue (repo-scoped by construction,
	//    and the caller's repo was already authorization-checked).
	t, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, issueNumber)
	if err != nil || t == nil || !mcpTokenAllowsRepo(tok, t.Repo) {
		return nil
	}
	return t
}

// mcpProgressTaskSummary renders a Task compactly for the planner session's
// task list in a progress response: id, title, status, external_ref
// (nil-valued fields omitted, the mcpDraftSummary-style compact shape).
func mcpProgressTaskSummary(t state.Task) map[string]any {
	out := map[string]any{
		"id":     t.ID,
		"title":  t.Title,
		"status": string(t.Status),
	}
	if t.ExternalRef != nil {
		out["external_ref"] = t.ExternalRef
	}
	return out
}

// mcpProgressKey builds the repo-qualified "repo|number" join key used by
// mcpLinkedIssueKeys and the progress item indexes.
func mcpProgressKey(repo string, number int) string {
	return strings.ToLower(strings.TrimSpace(repo)) + "|" + strconv.Itoa(number)
}

// mcpProgressMergeMetas dedupes session metas by SessionID across the given
// groups, preserving group order.
func mcpProgressMergeMetas(groups ...[]sessions.Metadata) []sessions.Metadata {
	seen := make(map[string]struct{})
	out := make([]sessions.Metadata, 0)
	for _, g := range groups {
		for _, m := range g {
			if _, dup := seen[m.SessionID]; dup {
				continue
			}
			seen[m.SessionID] = struct{}{}
			out = append(out, m)
		}
	}
	return out
}

// mcpProgressSessions renders session metas newest-first, capped at
// mcpProgressMaxSessions with a truncated flag.
func mcpProgressSessions(ms []sessions.Metadata) ([]mcpProgressSession, bool) {
	sorted := make([]sessions.Metadata, len(ms))
	copy(sorted, ms)
	sort.Slice(sorted, func(i, j int) bool {
		ti := sorted[i].UpdatedAt
		if ti == "" {
			ti = sorted[i].StartedAt
		}
		tj := sorted[j].UpdatedAt
		if tj == "" {
			tj = sorted[j].StartedAt
		}
		return ti > tj
	})
	truncated := len(sorted) > mcpProgressMaxSessions
	if truncated {
		sorted = sorted[:mcpProgressMaxSessions]
	}
	out := make([]mcpProgressSession, 0, len(sorted))
	for _, m := range sorted {
		out = append(out, mcpProgressSession{
			SessionID:   m.SessionID,
			SessionKind: m.SessionKind,
			Status:      string(m.Status),
			Verdict:     m.Verdict,
			Findings:    m.Findings,
			EndReason:   m.EndReason,
		})
	}
	return out, truncated
}

// mcpSessionJobs returns the JobStore rows for the caller session's run
// (issue #795, Phase 2.1): every attempt of the session's RunID in the
// session's repo, attempt-ascending. Rows come from the hub-owned JobStore
// only — zero GitHub REST calls. Source: the run-scoped ListJobsByRun for
// the session's RunID, UNIONED with every job of the session's TaskID via
// ListJobsByTask when the session carries a task stamp (task_id is only
// stamped on some attempts — e.g. archive enrichment stamps only the latest
// attempt — so the task query is a union member, never the sole source).
// The union is then filtered to the github_actions natural key matching
// meta.RunID. The mcpProgressMaxJobs cap keeps the NEWEST attempts (out is
// attempt-ascending, so the cap drops the low end): the newest rows carry
// the current status and final conclusion. Fail-open: a nil store, a
// missing run id/repo, a store error on every source, or no matching rows
// return nil (the response omits the jobs key entirely — legacy payloads
// stay byte-identical).
func (s *Server) mcpSessionJobs(ctx context.Context, meta *sessions.Metadata) []mcpProgressJob {
	if s.jobs == nil || meta == nil {
		return nil
	}
	runID := strings.TrimSpace(meta.RunID)
	repo := strings.TrimSpace(meta.Repo)
	if runID == "" || repo == "" {
		return nil
	}
	// Run-scoped query (not a bounded repo window): every attempt of the run
	// resolves even on repos whose newer rows would push the session's own
	// attempts past a newest-first scan window, and even when earlier attempts
	// never got a task_id stamp (the hub stamps task_id only on branch-stitched
	// rows and on the latest attempt during archive enrichment).
	runRows, runErr := s.jobs.ListJobsByRun(ctx, string(state.JobProviderGitHubActions), repo, runID)
	if runErr != nil {
		log.Printf("mcp: job history for session %s: %v", meta.SessionID, runErr)
	}
	// Task-scoped union member: ListJobsByTask adds rows the run-scoped query
	// would miss only if a row's repo casing drifted (this filter is
	// EqualFold; ListJobsByRun's repo match is exact). Dedup by job id keeps
	// the union idempotent.
	var taskRows []state.Job
	if taskID := strings.TrimSpace(meta.TaskID); taskID != "" {
		var taskErr error
		taskRows, taskErr = s.jobs.ListJobsByTask(ctx, taskID)
		if taskErr != nil {
			log.Printf("mcp: job history for session %s: %v", meta.SessionID, taskErr)
		}
	}
	if runErr != nil && len(taskRows) == 0 {
		// Neither source contributed rows: fail open rather than report a
		// partial history.
		return nil
	}
	rows := runRows
	if len(taskRows) > 0 {
		seen := make(map[string]bool, len(rows))
		for _, j := range rows {
			seen[j.ID] = true
		}
		for _, j := range taskRows {
			if seen[j.ID] {
				continue
			}
			seen[j.ID] = true
			rows = append(rows, j)
		}
	}
	out := make([]mcpProgressJob, 0)
	for i := range rows {
		j := &rows[i]
		if j.ExternalRef == nil ||
			j.ExternalRef.Provider != string(state.JobProviderGitHubActions) ||
			j.ExternalRef.RunID != runID ||
			!strings.EqualFold(strings.TrimSpace(j.Repo), repo) {
			continue
		}
		out = append(out, mcpProgressJob{
			Kind:       j.Kind,
			Status:     j.Status,
			Attempt:    j.ExternalRef.Attempt,
			Conclusion: j.Conclusion,
			Summary:    j.Summary,
			Error:      j.Error,
		})
	}
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Attempt < out[j].Attempt })
	if len(out) > mcpProgressMaxJobs {
		// Keep the NEWEST attempts (out is attempt-ascending): the low end
		// carries the stale re-runs, the tail carries the current status and
		// final conclusion.
		out = out[len(out)-mcpProgressMaxJobs:]
	}
	return out
}

// mcpProgressStatsOf computes the buildStats-style rollup (review =
// review/suggest kinds, fix = write-branch, mirroring buildStats) over the
// given sessions without the token/tool-call inflation of the full BoardStats.
// Archived metas are skipped: the board's equivalent rollup is built over
// live sessions only (boardViewFromCards filters !Archived before buildStats),
// so review/fix counts and last_review_session_id must not inflate with
// archived sessions relative to GET /api/board.
func mcpProgressStatsOf(ms []sessions.Metadata) mcpProgressStats {
	var st mcpProgressStats
	for i := range ms {
		m := &ms[i]
		if m.Archived {
			continue
		}
		switch m.SessionKind {
		case sessions.KindReview, sessions.KindSuggest:
			st.ReviewSessions++
		case sessions.KindWriteBranch:
			st.FixSessions++
		}
		if id := strings.TrimSpace(m.LastReviewSessionID); id != "" {
			st.LastReviewSessionID = id
		}
	}
	return st
}

// mcpProgressChecks compacts the card's check runs, capped newest-as-cached
// with a truncated flag.
func mcpProgressChecks(checks []BoardCheck) ([]mcpProgressCheck, bool) {
	truncated := len(checks) > mcpProgressMaxChecks
	if truncated {
		checks = checks[:mcpProgressMaxChecks]
	}
	out := make([]mcpProgressCheck, 0, len(checks))
	for _, ch := range checks {
		out = append(out, mcpProgressCheck{Name: ch.Name, Status: ch.Status, Conclusion: ch.Conclusion})
	}
	return out, truncated
}

// mcpProgressReviews compacts the PR's reviews newest-first (by GitHub's
// submitted_at), capped with a truncated flag.
func mcpProgressReviews(reviews []PullReview) ([]mcpProgressReview, bool) {
	sorted := make([]PullReview, len(reviews))
	copy(sorted, reviews)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].SubmittedAt > sorted[j].SubmittedAt })
	truncated := len(sorted) > mcpProgressMaxReviews
	if truncated {
		sorted = sorted[:mcpProgressMaxReviews]
	}
	out := make([]mcpProgressReview, 0, len(sorted))
	for _, r := range sorted {
		out = append(out, mcpProgressReview{
			ID:          r.ID,
			State:       r.State,
			User:        r.User.Login,
			SubmittedAt: r.SubmittedAt,
			HTMLURL:     r.HTMLURL,
		})
	}
	return out, truncated
}

// mcpProgressPRFrom compacts a board PR for the progress item.
func mcpProgressPRFrom(pr *BoardPR) *mcpProgressPR {
	out := &mcpProgressPR{
		Number:      pr.Number,
		State:       pr.State,
		Merged:      pr.Merged,
		MergedAt:    pr.MergedAt,
		ReviewState: pr.ReviewState,
	}
	if len(pr.Reviews) > 0 {
		out.Reviews, out.ReviewsTruncated = mcpProgressReviews(pr.Reviews)
	}
	return out
}

// mcpGetSessionProgress answers the read-only get_session_progress tool
// (issue #681): the pipeline outcome for a session. Linked issues/PRs are
// gathered from the same hub-authoritative fields list_linked_issues
// exposes (mcpLinkedIssueKeys: IssueRefs, legacy IssueNumbers,
// SubmittedDrafts, singular IssueNumber), joined with same-issue/PR
// sessions over the indexed metas, then each linked issue/PR gets its board
// status from the hub's board cache, mirroring handleBoard's two read paths
// (poller-backed RAM mirror or store-backed reader). When neither board path
// is configured, the tool fails open with board_available=false and
// session-only data — never an error — matching handleBoard's fail-open
// behavior. Strictly repo-scoped: sessions and cards whose repo the token
// does not cover never appear.
func (s *Server) mcpGetSessionProgress(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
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
	linked := mcpLinkedIssueKeys(*meta)

	metas := s.listSessionMetas(ctx)
	if metas == nil {
		return mcpErrorResult("failed to list sessions")
	}
	// Strictly repo-scoped: never enumerate sessions whose repo the caller
	// token does not cover (same rule as list_linked_prs).
	scoped := make([]sessions.Metadata, 0, len(metas))
	for i := range metas {
		if mcpTokenAllowsRepo(tok, metas[i].Repo) {
			scoped = append(scoped, metas[i])
		}
	}
	normalized := s.normalizeSessions(ctx, scoped)

	// Board read paths, mirroring handleBoard: the poller-backed RAM mirror
	// or the stateless store-backed reader. Fail open (board_available=false,
	// session-only data) when neither is configured or the store read fails
	// transiently — never a hard error.
	boardAvailable := false
	var cards []BoardCard
	switch {
	case s.taskWatcher != nil:
		cards = s.taskWatcher.BoardCards(normalized)
		boardAvailable = true
	case s.boardReader != nil:
		if view, rerr := s.boardReader.View(ctx); rerr != nil {
			log.Printf("mcp: board store read failed (%v); serving session-only progress", rerr)
		} else {
			cards = view.BoardCards(normalized)
			boardAvailable = true
		}
	}

	byIssue := make(map[string]*BoardCard, len(cards))
	byPR := make(map[string]*BoardCard, len(cards))
	for i := range cards {
		c := &cards[i]
		if c.IssueNumber > 0 {
			byIssue[mcpProgressKey(c.Repo, c.IssueNumber)] = c
		}
		if c.PRNumber > 0 {
			byPR[mcpProgressKey(c.Repo, c.PRNumber)] = c
		}
	}

	// Sessions sharing a linked issue, grouped per issue key.
	byIssueSessions := make(map[string][]sessions.Metadata)
	for i := range normalized {
		for k := range mcpLinkedIssueKeys(normalized[i]) {
			if _, ok := linked[k]; ok {
				byIssueSessions[k] = append(byIssueSessions[k], normalized[i])
			}
		}
	}

	emitted := make(map[string]bool)
	items := make([]mcpProgressItem, 0)

	// 1. One item per linked issue key (deterministic order).
	issueKeys := make([]string, 0, len(linked))
	for k := range linked {
		issueKeys = append(issueKeys, k)
	}
	sort.Strings(issueKeys)
	for _, k := range issueKeys {
		repo, numStr, ok := strings.Cut(k, "|")
		if !ok || !mcpTokenAllowsRepo(tok, repo) {
			continue
		}
		num, err := strconv.Atoi(numStr)
		if err != nil || num <= 0 {
			continue
		}
		emitted["i:"+k] = true
		item := mcpProgressItem{Repo: repo, IssueNumber: num}
		var cardSessions []sessions.Metadata
		if card := byIssue[k]; card != nil {
			if card.Issue != nil {
				item.Issue = &mcpProgressIssue{
					Number: card.Issue.Number,
					State:  card.Issue.State,
					Title:  card.Issue.Title,
					Labels: card.Issue.Labels,
				}
			}
			if card.PR != nil {
				item.PR = mcpProgressPRFrom(card.PR)
				if item.PR.Number > 0 {
					item.PRNumber = item.PR.Number
					emitted["p:"+mcpProgressKey(repo, item.PR.Number)] = true
				}
			}
			item.Checks, item.ChecksTruncated = mcpProgressChecks(card.Checks)
			if card.Policy != nil {
				item.Policy = &mcpProgressPolicy{
					Present:         card.Policy.Present,
					MaxChangedFiles: card.Policy.MaxChangedFiles,
					MaxChangedLines: card.Policy.MaxChangedLines,
					WithinFiles:     card.Policy.WithinFiles,
					WithinLines:     card.Policy.WithinLines,
					BlockedPathHits: card.Policy.BlockedPathHits,

					BlockedPathsTruncated: card.Policy.BlockedPathsTruncated,
					CountedLines:          card.Policy.CountedLines,
					MaintainerApproved:    card.Policy.MaintainerApproved,
					BlockedLabels:         card.Policy.BlockedLabels,
				}
			}
			item.MainBuild = card.MainBuild
			cardSessions = card.Sessions
		}
		all := mcpProgressMergeMetas(byIssueSessions[k], cardSessions)
		item.Sessions, item.SessionsTruncated = mcpProgressSessions(all)
		item.Stats = mcpProgressStatsOf(all)
		// Task pivot (issue #731): the task this issue belongs to, when a
		// task store is configured and one matches (TaskID stamp on the
		// caller/item sessions first, then the (repo, issue) reverse lookup).
		// Fail-open: absent tasks leave the item's task fields omitted.
		if task := s.mcpProgressTask(ctx, tok, meta.TaskID, append([]sessions.Metadata{*meta}, all...), repo, num); task != nil {
			item.TaskID = task.ID
			item.TaskStatus = string(task.Status)
			item.ExternalRef = task.ExternalRef
		}
		items = append(items, item)
	}

	// 2. One item per linked PR the caller session or a same-issue session
	//    carries, when not already consumed by an issue item above.
	prKeys := make(map[string]struct{})
	if meta.PRNumber > 0 {
		prKeys[mcpProgressKey(meta.Repo, meta.PRNumber)] = struct{}{}
	}
	for i := range normalized {
		m := &normalized[i]
		if m.PRNumber <= 0 {
			continue
		}
		for k := range mcpLinkedIssueKeys(*m) {
			if _, ok := linked[k]; ok {
				prKeys[mcpProgressKey(m.Repo, m.PRNumber)] = struct{}{}
				break
			}
		}
	}
	prSorted := make([]string, 0, len(prKeys))
	for k := range prKeys {
		prSorted = append(prSorted, k)
	}
	sort.Strings(prSorted)
	for _, k := range prSorted {
		if emitted["p:"+k] {
			continue
		}
		repo, numStr, _ := strings.Cut(k, "|")
		num, err := strconv.Atoi(numStr)
		if err != nil || num <= 0 {
			continue
		}
		emitted["p:"+k] = true
		item := mcpProgressItem{Repo: repo, PRNumber: num}
		var cardSessions []sessions.Metadata
		if card := byPR[k]; card != nil {
			if card.PR != nil {
				item.PR = mcpProgressPRFrom(card.PR)
			}
			item.Checks, item.ChecksTruncated = mcpProgressChecks(card.Checks)
			if card.Policy != nil {
				item.Policy = &mcpProgressPolicy{
					Present:         card.Policy.Present,
					MaxChangedFiles: card.Policy.MaxChangedFiles,
					MaxChangedLines: card.Policy.MaxChangedLines,
					WithinFiles:     card.Policy.WithinFiles,
					WithinLines:     card.Policy.WithinLines,
					BlockedPathHits: card.Policy.BlockedPathHits,

					BlockedPathsTruncated: card.Policy.BlockedPathsTruncated,
					CountedLines:          card.Policy.CountedLines,
					MaintainerApproved:    card.Policy.MaintainerApproved,
					BlockedLabels:         card.Policy.BlockedLabels,
				}
			}
			item.MainBuild = card.MainBuild
			cardSessions = card.Sessions
		}
		// Sessions carrying this PR in an allowed repo.
		var prSessions []sessions.Metadata
		for i := range normalized {
			m := &normalized[i]
			if m.PRNumber == num && strings.EqualFold(strings.TrimSpace(m.Repo), repo) {
				prSessions = append(prSessions, *m)
			}
		}
		all := mcpProgressMergeMetas(prSessions, cardSessions)
		item.Sessions, item.SessionsTruncated = mcpProgressSessions(all)
		item.Stats = mcpProgressStatsOf(all)
		items = append(items, item)
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].Repo != items[j].Repo {
			return items[i].Repo < items[j].Repo
		}
		if items[i].IssueNumber != items[j].IssueNumber {
			return items[i].IssueNumber > items[j].IssueNumber
		}
		return items[i].PRNumber > items[j].PRNumber
	})

	// Cap the emitted items to mcpProgressMaxItems with an items_truncated
	// flag (the trim-to-fit loop below handles residual envelope overflow).
	itemsTruncated := len(items) > mcpProgressMaxItems
	if itemsTruncated {
		items = items[:mcpProgressMaxItems]
	}
	resp := map[string]any{
		"session_id":      meta.SessionID,
		"repo":            meta.Repo,
		"board_available": boardAvailable,
		"items":           items,
		"items_truncated": itemsTruncated,
	}
	// Job-history enrichment (issue #795, Phase 2.1): the JobStore rows
	// for the caller session's run (every attempt of its RunID, kind /
	// status / attempt / conclusion / summary / error), so MCP consumers get the
	// execution history plus attempt/retry counts without transcript
	// spelunking and without any GitHub REST call. Fail-open: no store,
	// no run id, or no matching rows omit the key entirely.
	jobRows := s.mcpSessionJobs(ctx, meta)
	if len(jobRows) > 0 {
		resp["jobs"] = jobRows
	}
	// Planner sessions carry their own Task list (issue #731): id, title,
	// status, external_ref per task, newest-first (ListTasks is created_at
	// ASC; flip it like list_drafts) and repo-filtered to the caller token's
	// allowlist, capped at mcpProgressMaxTasks with a tasks_truncated flag.
	// Fail-open: no store, a store error, or no tasks all omit the keys
	// entirely (legacy/taskless payloads stay byte-identical).
	taskSummaries := make([]map[string]any, 0)
	tasksTruncated := false
	if s.tasks != nil && meta.SessionKind == sessions.KindPlanner {
		if tasks, terr := s.tasks.ListTasks(ctx, meta.SessionID); terr == nil {
			summaries := make([]map[string]any, 0, len(tasks))
			for i := len(tasks) - 1; i >= 0; i-- {
				if mcpTokenAllowsRepo(tok, tasks[i].Repo) {
					summaries = append(summaries, mcpProgressTaskSummary(tasks[i]))
				}
			}
			tasksTruncated = len(summaries) > mcpProgressMaxTasks
			if tasksTruncated {
				summaries = summaries[:mcpProgressMaxTasks]
			}
			if len(summaries) > 0 {
				resp["tasks"] = summaries
				resp["tasks_truncated"] = tasksTruncated
				taskSummaries = summaries
			}
		} else {
			log.Printf("mcp: task list for progress session %s failed: %v", meta.SessionID, terr)
		}
	}
	// Trim-to-fit: drop trailing items (deterministic sorted order), then —
	// only once items are exhausted — leading job rows (oldest attempt first,
	// keeping the newest attempts that carry the current status/conclusion)
	// and trailing tasks, so a long-lived planner's task list can degrade the
	// response instead of hard-erroring past the byte cap.
	for {
		if b, err := json.Marshal(resp); err == nil && len(b) <= mcpMaxResponseBytes {
			break
		}
		if len(items) > 0 {
			items = items[:len(items)-1]
			itemsTruncated = true
			resp["items"] = items
			resp["items_truncated"] = itemsTruncated
			continue
		}
		if len(jobRows) > 0 {
			// jobRows is attempt-ascending: drop from the front (oldest attempt
			// first), keeping the highest attempts that carry the current
			// status/conclusion.
			jobRows = jobRows[1:]
			if len(jobRows) == 0 {
				delete(resp, "jobs")
			} else {
				resp["jobs"] = jobRows
			}
			continue
		}
		if len(taskSummaries) == 0 {
			break
		}
		taskSummaries = taskSummaries[:len(taskSummaries)-1]
		tasksTruncated = true
		if len(taskSummaries) == 0 {
			delete(resp, "tasks")
			delete(resp, "tasks_truncated")
		} else {
			resp["tasks"] = taskSummaries
			resp["tasks_truncated"] = tasksTruncated
		}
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
