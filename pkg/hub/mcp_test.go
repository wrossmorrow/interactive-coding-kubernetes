package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	k8stesting "k8s.io/client-go/testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func mcpPost(t *testing.T, h http.Handler, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeMCPToolText(t *testing.T, rec *httptest.ResponseRecorder) (string, bool) {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Error  any `json:"error"`
		Result struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal rpc response: %v; body=%s", err, rec.Body.String())
	}
	if resp.Error != nil {
		t.Fatalf("unexpected rpc error: %+v", resp.Error)
	}
	if len(resp.Result.Content) == 0 {
		t.Fatalf("empty content in tool result: %s", rec.Body.String())
	}
	return resp.Result.Content[0].Text, resp.Result.IsError
}

func TestLoadMCPTokensFileAndInline(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	f := filepath.Join(dir, "mcp-tokens.json")
	if err := os.WriteFile(f, []byte(`[{"id":"repo-a","token":"tok-a","repos":["WrossMorrow/Repo-A"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	toks, err := hub.LoadMCPTokens(f, `[{"id":"repo-b","token":"tok-b","repos":["wrossmorrow/repo-b"]}]`)
	if err != nil {
		t.Fatalf("LoadMCPTokens failed: %v", err)
	}
	if len(toks) != 2 || toks[0].Repos[0] != "wrossmorrow/repo-a" || toks[1].Repos[0] != "wrossmorrow/repo-b" {
		t.Fatalf("unexpected loaded tokens: %+v", toks)
	}

	// Reject empty repos allowlist.
	if _, err := hub.LoadMCPTokens("", `[{"id":"bad","token":"tok-x","repos":[]}]`); err == nil {
		t.Fatal("expected error for empty repos allowlist")
	}
	// Reject empty token.
	if _, err := hub.LoadMCPTokens("", `[{"id":"bad","token":"","repos":["a/b"]}]`); err == nil {
		t.Fatal("expected error for empty token")
	}
}

func TestMCPAuthRepoScopeAndReadOnlyTools(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}

	const (
		tokRepoA = "mcp_ro_token_repo_a_secret"
		tokSink  = "sink_ingest_token_secret"
	)

	srv := hub.NewServer(hub.Config{
		Store:            store,
		Spawner:          spawner,
		ArchiveSinkToken: tokSink,
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: tokRepoA, Repos: []string{"wrossmorrow/github-agent-runner"}},
		},
	})
	ctx := context.Background()

	// Seed two sessions for repo A (PR #43 review + write-branch) and one for repo B.
	seed := func(meta sessions.Metadata, lines []string) {
		b, _ := json.Marshal(meta)
		_ = store.Put(ctx, sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType)
		gz, _ := sessions.GzipBytes([]byte(strings.Join(lines, "\n") + "\n"))
		_ = store.Put(ctx, sessions.CompactedKey(meta.SessionID), gz, sessions.PartContentType)
	}

	bigOut := strings.Repeat("x", 6000)
	seed(sessions.Metadata{
		SessionID:   "sess-a-review",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/github-agent-runner",
		PRNumber:    43,
		HeadSHA:     "abc1234",
		Verdict:     "REQUEST_CHANGES",
		Findings:    2,
		Turns:       5,
		EndReason:   "completed",
		StartedAt:   "2026-11-28T10:00:00Z",
		UpdatedAt:   "2026-11-28T10:05:00Z",
		EndedAt:     "2026-11-28T10:05:00Z",
	}, []string{
		`{"type":"message","message":{"role":"user","content":[{"type":"text","text":"Review PR #43 for MCP token scoping and İstanbul İ edge cases."}]}}`,
		`{"type":"message","message":{"role":"assistant","content":[{"type":"toolCall","name":"read","arguments":{"path":"pkg/hub/mcp.go"}},{"type":"toolCall","name":"edit","arguments":{"path":"pkg/hub/server.go"}}]}}`,
		`{"type":"message","message":{"role":"toolResult","toolName":"bash","isError":true,"content":[{"type":"text","text":"go test failed: ` + bigOut + `"}]}}`,
		`{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"Found two issues in pkg/hub/mcp.go; requesting changes."}]}}`,
	})

	seed(sessions.Metadata{
		SessionID:   "sess-a-author",
		SessionKind: sessions.KindWriteBranch,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/github-agent-runner",
		PRNumber:    43,
		IssueNumber: 19,
		HeadSHA:     "def5678",
		Turns:       8,
		StartedAt:   "2026-11-28T11:00:00Z",
		UpdatedAt:   "2026-11-28T11:10:00Z",
	}, []string{
		`{"type":"message","message":{"role":"user","content":[{"type":"text","text":"Implement issue #19"}]}}`,
	})

	seed(sessions.Metadata{
		SessionID:   "sess-b-secret",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/other-private-repo",
		PRNumber:    99,
		Verdict:     "APPROVE",
		StartedAt:   "2026-11-28T12:00:00Z",
		UpdatedAt:   "2026-11-28T12:05:00Z",
	}, []string{
		`{"type":"message","message":{"role":"user","content":[{"type":"text","text":"top secret repo B content"}]}}`,
	})

	h := srv.Routes()

	// 1. Auth: missing token, wrong token, and ingest sink token all rejected with 401.
	for _, tok := range []string{"", "wrong-token", tokSink} {
		rec := mcpPost(t, h, tok, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("token %q on /mcp = %d, want 401", tok, rec.Code)
		}
	}

	// 2. Security: RO MCP token must NOT work on write ingest endpoint /internal/archive.
	rArchive := httptest.NewRequest(http.MethodPost, "/internal/archive", strings.NewReader(""))
	rArchive.Header.Set("Authorization", "Bearer "+tokRepoA)
	wArchive := httptest.NewRecorder()
	h.ServeHTTP(wArchive, rArchive)
	if wArchive.Code != http.StatusUnauthorized {
		t.Fatalf("MCP RO token on /internal/archive = %d, want 401", wArchive.Code)
	}

	// 3. Protocol handshake: initialize, notifications/initialized (202), tools/list (all read-only tools).
	recInit := mcpPost(t, h, tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": "2025-03-26"},
	})
	if recInit.Code != http.StatusOK || !strings.Contains(recInit.Body.String(), `"session-hub"`) {
		t.Fatalf("initialize failed: %d %s", recInit.Code, recInit.Body.String())
	}

	recNotif := mcpPost(t, h, tokRepoA, map[string]any{
		"jsonrpc": "2.0", "method": "notifications/initialized",
	})
	if recNotif.Code != http.StatusAccepted {
		t.Fatalf("notifications/initialized = %d, want 202", recNotif.Code)
	}

	recTools := mcpPost(t, h, tokRepoA, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
	if recTools.Code != http.StatusOK {
		t.Fatalf("tools/list = %d: %s", recTools.Code, recTools.Body.String())
	}
	var tl struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	_ = json.Unmarshal(recTools.Body.Bytes(), &tl)
	if len(tl.Result.Tools) != 10 {
		t.Fatalf("expected 10 MCP tools, got %d", len(tl.Result.Tools))
	}

	// 4. list_sessions: allowed repo succeeds & sorts newest-first; cross-repo is denied.
	recList := mcpPost(t, h, tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{
			"name":      "list_sessions",
			"arguments": map[string]any{"repo": "wrossmorrow/github-agent-runner", "pr_number": 43},
		},
	})
	txt, isErr := decodeMCPToolText(t, recList)
	if isErr {
		t.Fatalf("list_sessions unexpected error: %s", txt)
	}
	var listed struct {
		Sessions []struct {
			SessionID string `json:"session_id"`
		} `json:"sessions"`
	}
	_ = json.Unmarshal([]byte(txt), &listed)
	if len(listed.Sessions) != 2 || listed.Sessions[0].SessionID != "sess-a-author" || listed.Sessions[1].SessionID != "sess-a-review" {
		t.Fatalf("unexpected list_sessions result: %s", txt)
	}

	recCrossList := mcpPost(t, h, tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{
			"name":      "list_sessions",
			"arguments": map[string]any{"repo": "wrossmorrow/other-private-repo"},
		},
	})
	txtCross, isErrCross := decodeMCPToolText(t, recCrossList)
	if !isErrCross || !strings.Contains(txtCross, "access denied") {
		t.Fatalf("cross-repo list_sessions should fail: isErr=%v text=%s", isErrCross, txtCross)
	}

	// 5. get_session_summary: extracts prompt, files_read, files_edited, final_assistant, tool_errors; blocks repo B.
	recSum := mcpPost(t, h, tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{
			"name":      "get_session_summary",
			"arguments": map[string]any{"session_id": "sess-a-review"},
		},
	})
	sumTxt, sumErr := decodeMCPToolText(t, recSum)
	if sumErr {
		t.Fatalf("get_session_summary error: %s", sumTxt)
	}
	var sum struct {
		FilesRead      []string `json:"files_read"`
		FilesEdited    []string `json:"files_edited"`
		FinalAssistant string   `json:"final_assistant"`
		ToolErrors     []string `json:"tool_errors"`
		InitialPrompt  string   `json:"initial_prompt"`
	}
	_ = json.Unmarshal([]byte(sumTxt), &sum)
	if len(sum.FilesRead) != 1 || sum.FilesRead[0] != "pkg/hub/mcp.go" {
		t.Fatalf("files_read = %+v, want [pkg/hub/mcp.go]", sum.FilesRead)
	}
	if len(sum.FilesEdited) != 1 || sum.FilesEdited[0] != "pkg/hub/server.go" {
		t.Fatalf("files_edited = %+v, want [pkg/hub/server.go]", sum.FilesEdited)
	}
	if len(sum.ToolErrors) != 1 || !strings.Contains(sum.ToolErrors[0], "go test failed") {
		t.Fatalf("tool_errors = %+v, want 1 error", sum.ToolErrors)
	}
	if !strings.Contains(sum.FinalAssistant, "requesting changes") {
		t.Fatalf("final_assistant = %q", sum.FinalAssistant)
	}

	// Cross-repo get_session_summary, get_session_turns, search_session_transcript must all be denied.
	for _, tool := range []string{"get_session_summary", "get_session_turns", "search_session_transcript"} {
		args := map[string]any{"session_id": "sess-b-secret"}
		if tool == "search_session_transcript" {
			args["query"] = "secret"
		}
		rec := mcpPost(t, h, tokRepoA, map[string]any{
			"jsonrpc": "2.0", "id": 6, "method": "tools/call",
			"params": map[string]any{"name": tool, "arguments": args},
		})
		tOut, tErr := decodeMCPToolText(t, rec)
		if !tErr || strings.Contains(tOut, "top secret") {
			t.Fatalf("cross-repo %s must be denied: isErr=%v text=%s", tool, tErr, tOut)
		}
	}

	// 6. get_session_turns: truncates large tool output to max_tool_chars and respects pagination.
	recTurns := mcpPost(t, h, tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 7, "method": "tools/call",
		"params": map[string]any{
			"name":      "get_session_turns",
			"arguments": map[string]any{"session_id": "sess-a-review", "start_turn": 2, "limit": 2, "max_tool_chars": 200},
		},
	})
	turnsTxt, turnsErr := decodeMCPToolText(t, recTurns)
	if turnsErr {
		t.Fatalf("get_session_turns error: %s", turnsTxt)
	}
	if len(turnsTxt) > 16*1024 {
		t.Fatalf("get_session_turns exceeded 16KB cap: %d bytes", len(turnsTxt))
	}
	var turnsResp struct {
		TotalTurns int `json:"total_turns"`
		Turns      []struct {
			Turn int    `json:"turn"`
			Role string `json:"role"`
			Text string `json:"text"`
		} `json:"turns"`
	}
	_ = json.Unmarshal([]byte(turnsTxt), &turnsResp)
	if turnsResp.TotalTurns != 4 || len(turnsResp.Turns) != 2 || turnsResp.Turns[0].Turn != 2 {
		t.Fatalf("unexpected turns response: %s", turnsTxt)
	}
	if len(turnsResp.Turns[0].Text) > 210 {
		t.Fatalf("expected truncated tool output <= 210 bytes, got %d", len(turnsResp.Turns[0].Text))
	}

	// 7. search_session_transcript: case-insensitive & Unicode-safe (e.g. 'İstanbul İ').
	recSearch := mcpPost(t, h, tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 8, "method": "tools/call",
		"params": map[string]any{
			"name":      "search_session_transcript",
			"arguments": map[string]any{"session_id": "sess-a-review", "query": "İstanbul İ"},
		},
	})
	searchTxt, searchErr := decodeMCPToolText(t, recSearch)
	if searchErr {
		t.Fatalf("search_session_transcript error: %s", searchTxt)
	}
	var searchResp struct {
		Matches []struct {
			Turn    int    `json:"turn"`
			Snippet string `json:"snippet"`
		} `json:"matches"`
	}
	_ = json.Unmarshal([]byte(searchTxt), &searchResp)
	if len(searchResp.Matches) != 1 || searchResp.Matches[0].Turn != 0 {
		t.Fatalf("unexpected search matches: %s", searchTxt)
	}
}

func TestMCPLinkedEntityTools(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	const (
		tokRepoA = "mcp_ro_linked_token_secret"
		repoA    = "wrossmorrow/github-agent-runner"
		repoB    = "wrossmorrow/other-private-repo"
	)
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: tokRepoA, Repos: []string{repoA}},
		},
	})
	ctx := context.Background()

	seed := func(meta sessions.Metadata) {
		b, _ := json.Marshal(meta)
		_ = store.Put(ctx, sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType)
	}

	// Planner session with rich hub-owned linkage: IssueRefs, legacy
	// IssueNumbers, and the SubmittedDrafts ledger.
	seed(sessions.Metadata{
		SessionID:   "sess-a-planner",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        repoA,
		IssueRefs: []sessions.IssueRef{
			{Repo: repoA, Number: 500},
			{Repo: repoA, Number: 501},
		},
		IssueNumbers: []int{502},
		IssueNumber:  499, // singular hub-preserved field (Settings "Link Issue" path)
		SubmittedDrafts: []sessions.SubmittedDraft{
			{Title: "Draft A", IssueNumber: 500, HTMLURL: "https://github.com/wrossmorrow/github-agent-runner/issues/500", SolveDispatched: true},
			{Title: "Draft B", IssueNumber: 501, HTMLURL: "https://github.com/wrossmorrow/github-agent-runner/issues/501", QueuedDispatched: true},
		},
		StartedAt: "2026-12-01T10:00:00Z",
		UpdatedAt: "2026-12-01T10:30:00Z",
	})
	// Derived write-branch session for issue 500 (auto-linked PR).
	seed(sessions.Metadata{
		SessionID:    "sess-a-write-500",
		SessionKind:  sessions.KindWriteBranch,
		Status:       sessions.StatusClosed,
		Repo:         repoA,
		IssueNumbers: []int{500},
		PRNumber:     610,
		PRAutoLinked: true,
		HeadSHA:      "aaa1111",
		Findings:     3,
		StartedAt:    "2026-12-01T11:00:00Z",
		UpdatedAt:    "2026-12-01T11:40:00Z",
	})
	// Derived review session for legacy issue 502; no PR number.
	seed(sessions.Metadata{
		SessionID:    "sess-a-review-502",
		SessionKind:  sessions.KindReview,
		Status:       sessions.StatusClosed,
		Repo:         repoA,
		IssueNumbers: []int{502},
		Verdict:      "APPROVE",
		StartedAt:    "2026-12-01T12:00:00Z",
		UpdatedAt:    "2026-12-01T12:05:00Z",
	})
	// Session for the same issue number but in a repo the token cannot cover.
	seed(sessions.Metadata{
		SessionID:    "sess-b-write-500",
		SessionKind:  sessions.KindWriteBranch,
		Status:       sessions.StatusClosed,
		Repo:         repoB,
		IssueNumbers: []int{500},
		PRNumber:     777,
		StartedAt:    "2026-12-01T13:00:00Z",
		UpdatedAt:    "2026-12-01T13:30:00Z",
	})
	// Session with an oversized hub-owned field to trip the hard envelope
	// (mcpMaxResponseBytes is 16 KiB).
	seed(sessions.Metadata{
		SessionID: "sess-a-huge",
		Status:    sessions.StatusClosed,
		Repo:      repoA,
		SubmittedDrafts: []sessions.SubmittedDraft{
			{Title: strings.Repeat("y", 20*1024), IssueNumber: 999},
		},
		StartedAt: "2026-12-01T14:00:00Z",
		UpdatedAt: "2026-12-01T14:05:00Z",
	})

	h := srv.Routes()
	call := func(id int, tool string, args map[string]any) (string, bool) {
		rec := mcpPost(t, h, tokRepoA, map[string]any{
			"jsonrpc": "2.0", "id": id, "method": "tools/call",
			"params": map[string]any{"name": tool, "arguments": args},
		})
		return decodeMCPToolText(t, rec)
	}

	// 1. Both tools registered in tools/list with read-only annotations.
	recTools := mcpPost(t, h, tokRepoA, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
	if recTools.Code != http.StatusOK {
		t.Fatalf("tools/list = %d: %s", recTools.Code, recTools.Body.String())
	}
	var tl struct {
		Result struct {
			Tools []struct {
				Name        string `json:"name"`
				Annotations struct {
					ReadOnlyHint bool `json:"readOnlyHint"`
				} `json:"annotations"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(recTools.Body.Bytes(), &tl); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	registered := map[string]bool{}
	for _, tool := range tl.Result.Tools {
		if tool.Name == "list_linked_issues" || tool.Name == "list_linked_prs" {
			if !tool.Annotations.ReadOnlyHint {
				t.Fatalf("%s missing readOnlyHint annotation", tool.Name)
			}
			registered[tool.Name] = true
		}
	}
	if !registered["list_linked_issues"] || !registered["list_linked_prs"] {
		t.Fatalf("linked-entity tools not registered: %+v", registered)
	}

	// 2. list_linked_issues happy path: IssueRefs + legacy numbers + drafts ledger.
	txt, isErr := call(2, "list_linked_issues", map[string]any{"session_id": "sess-a-planner"})
	if isErr {
		t.Fatalf("list_linked_issues unexpected error: %s", txt)
	}
	var linked struct {
		SessionID       string                    `json:"session_id"`
		Repo            string                    `json:"repo"`
		IssueRefs       []sessions.IssueRef       `json:"issue_refs"`
		IssueNumbers    []int                     `json:"issue_numbers"`
		IssueNumber     int                       `json:"issue_number"`
		SubmittedDrafts []sessions.SubmittedDraft `json:"submitted_drafts"`
	}
	if err := json.Unmarshal([]byte(txt), &linked); err != nil {
		t.Fatalf("unmarshal list_linked_issues: %v; text=%s", err, txt)
	}
	if linked.SessionID != "sess-a-planner" || linked.Repo != repoA {
		t.Fatalf("unexpected session identity: %s", txt)
	}
	if len(linked.IssueRefs) != 2 || linked.IssueRefs[1].Number != 501 {
		t.Fatalf("issue_refs = %+v", linked.IssueRefs)
	}
	if len(linked.IssueNumbers) != 1 || linked.IssueNumbers[0] != 502 {
		t.Fatalf("issue_numbers = %+v", linked.IssueNumbers)
	}
	if linked.IssueNumber != 499 {
		t.Fatalf("issue_number = %d (want 499): %s", linked.IssueNumber, txt)
	}
	if len(linked.SubmittedDrafts) != 2 || !linked.SubmittedDrafts[0].SolveDispatched || !linked.SubmittedDrafts[1].QueuedDispatched {
		t.Fatalf("submitted_drafts = %+v", linked.SubmittedDrafts)
	}

	// 3. list_linked_prs: derived sessions with PRs, caller-scope exclusion,
	// newest-first, cross-repo session never enumerated.
	txt, isErr = call(3, "list_linked_prs", map[string]any{"session_id": "sess-a-planner"})
	if isErr {
		t.Fatalf("list_linked_prs unexpected error: %s", txt)
	}
	var prs struct {
		SessionID string `json:"session_id"`
		Total     int    `json:"total"`
		Truncated bool   `json:"truncated"`
		PRs       []struct {
			SessionID    string `json:"session_id"`
			Repo         string `json:"repo"`
			PRNumber     int    `json:"pr_number"`
			PRAutoLinked bool   `json:"pr_auto_linked"`
			HeadSHA      string `json:"head_sha"`
			Verdict      string `json:"verdict"`
		} `json:"prs"`
	}
	if err := json.Unmarshal([]byte(txt), &prs); err != nil {
		t.Fatalf("unmarshal list_linked_prs: %v; text=%s", err, txt)
	}
	if prs.SessionID != "sess-a-planner" || prs.Total != 1 || prs.Truncated {
		t.Fatalf("unexpected totals: %s", txt)
	}
	if len(prs.PRs) != 1 || prs.PRs[0].SessionID != "sess-a-write-500" || prs.PRs[0].PRNumber != 610 || !prs.PRs[0].PRAutoLinked {
		t.Fatalf("prs = %+v", prs.PRs)
	}
	if prs.PRs[0].Repo != repoA {
		t.Fatalf("pr repo attribution = %q (want %q): %s", prs.PRs[0].Repo, repoA, txt)
	}
	if strings.Contains(txt, "sess-b-write-500") || strings.Contains(txt, "777") {
		t.Fatalf("cross-repo session leaked: %s", txt)
	}

	// 4. list_linked_prs includes the caller's own PR (with PRAutoLinked) when set.
	seed(sessions.Metadata{
		SessionID:    "sess-a-write-501",
		SessionKind:  sessions.KindWriteBranch,
		Status:       sessions.StatusClosed,
		Repo:         repoA,
		IssueNumbers: []int{501},
		PRNumber:     620,
		PRAutoLinked: true,
		StartedAt:    "2026-12-01T11:50:00Z",
		UpdatedAt:    "2026-12-01T11:55:00Z",
	})
	txt, isErr = call(4, "list_linked_prs", map[string]any{"session_id": "sess-a-write-501"})
	if isErr {
		t.Fatalf("list_linked_prs (own PR) unexpected error: %s", txt)
	}
	if !strings.Contains(txt, `"pr_number":620`) || !strings.Contains(txt, `"pr_auto_linked":true`) {
		t.Fatalf("own PR missing from result: %s", txt)
	}
	// Newest-first: 620 session (11:55) precedes the 610 session (11:40).
	if !strings.Contains(txt, `"session_id":"sess-a-write-501","session_kind":"write-branch"`) {
		t.Fatalf("expected caller session first: %s", txt)
	}

	// 5. Missing and unknown session_id.
	if txt, isErr = call(5, "list_linked_issues", map[string]any{}); !isErr || !strings.Contains(txt, "session_id is required") {
		t.Fatalf("missing session_id: isErr=%v text=%s", isErr, txt)
	}
	if txt, isErr = call(6, "list_linked_issues", map[string]any{"session_id": "sess-does-not-exist"}); !isErr || !strings.Contains(txt, "session not found or access denied") {
		t.Fatalf("unknown session_id: isErr=%v text=%s", isErr, txt)
	}
	if txt, isErr = call(7, "list_linked_prs", map[string]any{"session_id": "sess-does-not-exist"}); !isErr || !strings.Contains(txt, "session not found or access denied") {
		t.Fatalf("unknown session_id (list_linked_prs): isErr=%v text=%s", isErr, txt)
	}

	// 6. Repo-scope denial: a session whose meta.Repo is not in the allowlist.
	if txt, isErr = call(8, "list_linked_issues", map[string]any{"session_id": "sess-b-write-500"}); !isErr || !strings.Contains(txt, "session not found or access denied") {
		t.Fatalf("cross-repo list_linked_issues must be denied: isErr=%v text=%s", isErr, txt)
	}
	if txt, isErr = call(9, "list_linked_prs", map[string]any{"session_id": "sess-b-write-500"}); !isErr || !strings.Contains(txt, "session not found or access denied") {
		t.Fatalf("cross-repo list_linked_prs must be denied: isErr=%v text=%s", isErr, txt)
	}

	// 7. Hard envelope: an oversized hub-owned field fails the response cap.
	if txt, isErr = call(10, "list_linked_issues", map[string]any{"session_id": "sess-a-huge"}); !isErr || !strings.Contains(txt, "byte cap") {
		t.Fatalf("oversized response must fail cap: isErr=%v text=%s", isErr, txt)
	}
}

func TestMCPGetSessionProgress(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	const (
		tokRepoA = "mcp_progress_token_secret"
		repoA    = "wrossmorrow/github-agent-runner"
		repoB    = "wrossmorrow/other-private-repo"
	)
	newSrv := func(cfg hub.Config) *hub.Server {
		cfg.Store = store
		cfg.Spawner = spawner
		cfg.MCPTokens = []hub.MCPToken{
			{ID: "repo-a-ro", Token: tokRepoA, Repos: []string{repoA}},
		}
		return hub.NewServer(cfg)
	}
	ctx := context.Background()
	// Timestamps must stay within the board poller's 14-day eligibility
	// window so PollOnce fetches GitHub state for the seeded cards.
	now := time.Now()
	ts := func(d time.Duration) string { return now.Add(d).UTC().Format(time.RFC3339) }

	seed := func(meta sessions.Metadata) {
		b, _ := json.Marshal(meta)
		_ = store.Put(ctx, sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType)
	}

	// Caller planner linked to issues 700 (merged PR 800), 701 (open PR 801),
	// 702 (maintainer-approved open PR 802) and 703 (block-labeled open PR 803).
	seed(sessions.Metadata{
		SessionID: "sess-progress-planner", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{700, 701, 702, 703},
		StartedAt: ts(-3 * time.Hour), UpdatedAt: ts(-3 * time.Hour),
	})
	// Issue 700: write-branch (PR 800) + review session. Board cards stitch
	// on the singular hub-preserved IssueNumber.
	seed(sessions.Metadata{
		SessionID: "sess-progress-write", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{700}, IssueNumber: 700, PRNumber: 800,
		StartedAt: ts(-2 * time.Hour), UpdatedAt: ts(-2 * time.Hour),
	})
	seed(sessions.Metadata{
		SessionID: "sess-progress-review", SessionKind: sessions.KindReview,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{700}, IssueNumber: 700,
		Verdict: "APPROVE", StartedAt: ts(-90 * time.Minute), UpdatedAt: ts(-90 * time.Minute),
	})
	// Archived review session on issue 700: must not inflate the
	// buildStats-style rollup (the board's rollup covers live sessions only).
	seed(sessions.Metadata{
		SessionID: "sess-progress-archived-review", SessionKind: sessions.KindReview,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{700}, IssueNumber: 700,
		Verdict: "COMMENT", Archived: true, LastReviewSessionID: "sess-progress-archived-review",
		StartedAt: ts(-100 * time.Minute), UpdatedAt: ts(-100 * time.Minute),
	})
	// Issue 701: fix session (PR 801) + 12 extra write sessions to trip the
	// per-card session cap (mcpProgressMaxSessions).
	seed(sessions.Metadata{
		SessionID: "sess-progress-fix", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{701}, IssueNumber: 701, PRNumber: 801,
		StartedAt: ts(-45 * time.Minute), UpdatedAt: ts(-45 * time.Minute),
	})
	for i := range 12 {
		seed(sessions.Metadata{
			SessionID: fmt.Sprintf("sess-extra-%02d", i), SessionKind: sessions.KindWriteBranch,
			Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{701}, IssueNumber: 701,
			StartedAt: ts(-50 * time.Minute), UpdatedAt: ts(-50 * time.Minute),
		})
	}
	// Issue 702: write-branch carrying the maintainer-approved PR 802.
	seed(sessions.Metadata{
		SessionID: "sess-progress-approved", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{702}, IssueNumber: 702, PRNumber: 802,
		StartedAt: ts(-45 * time.Minute), UpdatedAt: ts(-45 * time.Minute),
	})
	// Issue 703: write-branch carrying the block-labeled PR 803.
	seed(sessions.Metadata{
		SessionID: "sess-progress-donotmerge", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{703}, IssueNumber: 703, PRNumber: 803,
		StartedAt: ts(-40 * time.Minute), UpdatedAt: ts(-40 * time.Minute),
	})
	// Cross-repo session sharing issue 700: must never appear in the output.
	seed(sessions.Metadata{
		SessionID: "sess-progress-b", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoB, IssueNumbers: []int{700}, PRNumber: 800,
		StartedAt: ts(-40 * time.Minute), UpdatedAt: ts(-40 * time.Minute),
	})
	// Planner linked to 10 issues: exercises the mcpProgressMaxItems cap and
	// the items_truncated flag (the response must stay under the byte cap).
	seed(sessions.Metadata{
		SessionID: "sess-progress-many", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusClosed, Repo: repoA,
		IssueNumbers: []int{710, 711, 712, 713, 714, 715, 716, 717, 718, 719},
		StartedAt:    ts(-3 * time.Hour), UpdatedAt: ts(-3 * time.Hour),
	})

	// Seed the board cache: issue 700 has merged PR 800 with a successful
	// merge-commit main build; issue 701 has open PR 801 with a
	// changes_requested review, failing checks (over the per-card cap), and
	// an automerge-policy verdict hitting a blocked path; issue 702 has an
	// open PR 802 on the maintainer-approval fast path; issue 703 has an
	// open PR 803 carrying a policy block label.
	fetcher := newFakeBoardFetcher()
	fetcher.pulls[repoA+"#800"] = &hub.PullInfo{Number: 800, Title: "Merged PR", State: "closed", Merged: true, MergedAt: "2026-12-01T13:00:00Z", MergeCommitSHA: "m800", HeadSHA: "h800", Base: "main"}
	fetcher.runs[repoA+"#m800"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", HTMLURL: "https://example.com/run/1"}}
	fetcher.pulls[repoA+"#801"] = &hub.PullInfo{Number: 801, Title: "Open PR", State: "open", HeadSHA: "h801", Base: "main", ChangedFiles: 3, Additions: 10, Deletions: 2}
	fetcher.issues[repoA+"#700"] = &hub.IssueInfo{Number: 700, Title: "Issue 700", State: "closed"}
	fetcher.issues[repoA+"#701"] = &hub.IssueInfo{Number: 701, Title: "Issue 701", State: "open", Labels: []string{"bug"}}
	rev := hub.PullReview{ID: 2, State: "CHANGES_REQUESTED", SubmittedAt: "2026-12-01T14:00:00Z", HTMLURL: "https://example.com/pr/801#r2"}
	rev.User.Login = "reviewer"
	fetcher.reviews[repoA+"#801"] = []hub.PullReview{rev}
	checks := []hub.CheckRunInfo{{Name: "ci-check-0", Status: "completed", Conclusion: "failure"}}
	for i := 1; i < 12; i++ {
		checks = append(checks, hub.CheckRunInfo{Name: fmt.Sprintf("ci-check-%d", i), Status: "completed", Conclusion: "success"})
	}
	fetcher.checks[repoA+"#h801"] = checks
	// Per-file counts let PR 801 exercise the line-exclusion counted total:
	// the test file (50+20) is excluded, so counted_lines = 15 while the raw
	// additions+deletions (85) exceed the max_changed_lines cap.
	fetcher.files[repoA+"#801"] = []hub.PullFileDetail{
		{Filename: ".github/workflows/ci.yml", Additions: 10, Deletions: 2},
		{Filename: "pkg/hub/mcp.go", Additions: 3},
		{Filename: "pkg/hub/mcp_test.go", Additions: 50, Deletions: 20},
	}
	maxFiles := 2
	maxLines := 20
	excludeTests := true
	approvable := true
	fetcher.policies[repoA] = &hub.AutomergePolicy{
		MaxChangedFiles:               &maxFiles,
		MaxChangedLines:               &maxLines,
		ExcludeTestsInChangedLines:    &excludeTests,
		BlockedPaths:                  []string{".github/**"},
		BlockLabels:                   []string{"do-not-merge"},
		AutomergeOnMaintainerApproval: &approvable,
	}
	// PR 802: open, mergeable, with a qualifying verified-human APPROVED
	// review on the head SHA (no per-file data, so counted_lines stays
	// unstamped).
	fetcher.pulls[repoA+"#802"] = &hub.PullInfo{Number: 802, Title: "Approved PR", State: "open", HeadSHA: "h802", Base: "main", Author: "pr-author-802", Mergeable: &approvable}
	fetcher.issues[repoA+"#702"] = &hub.IssueInfo{Number: 702, Title: "Issue 702", State: "open"}
	var maintainerReview hub.PullReview
	maintainerReview = hub.PullReview{ID: 3, State: "APPROVED", CommitID: "h802", AuthorAssociation: "MEMBER", SubmittedAt: "2026-12-01T15:00:00Z", HTMLURL: "https://example.com/pr/802#r3"}
	maintainerReview.User.Login = "maintainer"
	fetcher.reviews[repoA+"#802"] = []hub.PullReview{maintainerReview}
	// PR 803: open, carrying the policy block label.
	fetcher.pulls[repoA+"#803"] = &hub.PullInfo{Number: 803, Title: "Blocked-label PR", State: "open", HeadSHA: "h803", Base: "main", Labels: []string{"do-not-merge"}}
	fetcher.issues[repoA+"#703"] = &hub.IssueInfo{Number: 703, Title: "Issue 703", State: "open"}

	srv := newSrv(hub.Config{})
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(ctx)

	h := srv.Routes()
	call := func(id int, args map[string]any) (string, bool) {
		rec := mcpPost(t, h, tokRepoA, map[string]any{
			"jsonrpc": "2.0", "id": id, "method": "tools/call",
			"params": map[string]any{"name": "get_session_progress", "arguments": args},
		})
		return decodeMCPToolText(t, rec)
	}

	// 1. Tool registered with a read-only annotation.
	recTools := mcpPost(t, h, tokRepoA, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
	var tl struct {
		Result struct {
			Tools []struct {
				Name        string `json:"name"`
				Annotations struct {
					ReadOnlyHint bool `json:"readOnlyHint"`
				} `json:"annotations"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(recTools.Body.Bytes(), &tl); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	found := false
	for _, tool := range tl.Result.Tools {
		if tool.Name == "get_session_progress" {
			found = true
			if !tool.Annotations.ReadOnlyHint {
				t.Fatal("get_session_progress missing readOnlyHint annotation")
			}
		}
	}
	if !found {
		t.Fatal("get_session_progress not registered")
	}

	// 2. Happy path: open+merged PRs, failing checks, review_state, policy
	//    verdict, and the linked pipeline sessions.
	txt, isErr := call(2, map[string]any{"session_id": "sess-progress-planner"})
	if isErr {
		t.Fatalf("get_session_progress unexpected error: %s", txt)
	}
	var resp struct {
		SessionID      string `json:"session_id"`
		Repo           string `json:"repo"`
		BoardAvailable bool   `json:"board_available"`
		ItemsTruncated bool   `json:"items_truncated"`
		Items          []struct {
			Repo        string `json:"repo"`
			IssueNumber int    `json:"issue_number"`
			PRNumber    int    `json:"pr_number"`
			Issue       *struct {
				Number int      `json:"number"`
				State  string   `json:"state"`
				Labels []string `json:"labels"`
			} `json:"issue"`
			PR *struct {
				Number      int    `json:"number"`
				State       string `json:"state"`
				Merged      bool   `json:"merged"`
				MergedAt    string `json:"merged_at"`
				ReviewState string `json:"review_state"`
				Reviews     []struct {
					ID    int64  `json:"id"`
					State string `json:"state"`
					User  string `json:"user"`
				} `json:"reviews"`
			} `json:"pr"`
			Checks []struct {
				Name       string `json:"name"`
				Status     string `json:"status"`
				Conclusion string `json:"conclusion"`
			} `json:"checks"`
			ChecksTruncated bool `json:"checks_truncated"`
			Policy          *struct {
				Present               bool     `json:"present"`
				MaxChangedLines       int      `json:"max_changed_lines"`
				WithinFiles           bool     `json:"within_files"`
				WithinLines           bool     `json:"within_lines"`
				BlockedPathHits       []string `json:"blocked_path_hits"`
				CountedLines          int      `json:"counted_lines"`
				MaintainerApproved    bool     `json:"maintainer_approved"`
				BlockedLabels         []string `json:"blocked_labels"`
				BlockedPathsTruncated bool     `json:"blocked_paths_truncated"`
			} `json:"policy"`
			MainBuild *struct {
				Status     string `json:"status"`
				Conclusion string `json:"conclusion"`
			} `json:"main_build"`
			Sessions []struct {
				SessionID   string `json:"session_id"`
				SessionKind string `json:"session_kind"`
				Status      string `json:"status"`
				Verdict     string `json:"verdict"`
				Findings    int    `json:"findings"`
				EndReason   string `json:"end_reason"`
			} `json:"sessions"`
			SessionsTruncated bool `json:"sessions_truncated"`
			Stats             struct {
				ReviewSessions      int    `json:"review_sessions"`
				FixSessions         int    `json:"fix_sessions"`
				LastReviewSessionID string `json:"last_review_session_id"`
			} `json:"stats"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal get_session_progress: %v; text=%s", err, txt)
	}
	if resp.SessionID != "sess-progress-planner" || resp.Repo != repoA || !resp.BoardAvailable {
		t.Fatalf("unexpected progress header: %s", txt)
	}
	if resp.ItemsTruncated {
		t.Fatalf("4-item response must not report items_truncated: %s", txt)
	}
	if len(resp.Items) != 4 {
		t.Fatalf("items = %d, want 4: %s", len(resp.Items), txt)
	}
	byIssue := map[int]int{}
	for i, item := range resp.Items {
		byIssue[item.IssueNumber] = i
	}
	// Issue 701 (open PR, failing checks, review, policy) sorts first.
	open := resp.Items[byIssue[701]]
	if open.Issue == nil || open.Issue.State != "open" || len(open.Issue.Labels) != 1 || open.Issue.Labels[0] != "bug" {
		t.Fatalf("issue 701 status = %+v", open.Issue)
	}
	if open.PR == nil || open.PR.Number != 801 || open.PR.State != "open" || open.PR.Merged || open.PR.ReviewState != "changes_requested" {
		t.Fatalf("pr 801 status = %+v", open.PR)
	}
	if len(open.PR.Reviews) != 1 || open.PR.Reviews[0].State != "CHANGES_REQUESTED" || open.PR.Reviews[0].User != "reviewer" {
		t.Fatalf("reviews = %+v", open.PR.Reviews)
	}
	if !open.ChecksTruncated || len(open.Checks) != 10 {
		t.Fatalf("checks truncation = %d (truncated=%v), want 10 truncated: %s", len(open.Checks), open.ChecksTruncated, txt)
	}
	sawFailure := false
	for _, ch := range open.Checks {
		if ch.Conclusion == "failure" {
			sawFailure = true
		}
	}
	if !sawFailure {
		t.Fatalf("failing check missing from %d checks: %s", len(open.Checks), txt)
	}
	if open.Policy == nil || open.Policy.WithinFiles || !open.Policy.WithinLines {
		t.Fatalf("policy verdict = %+v", open.Policy)
	}
	if open.Policy == nil || !slices.Contains(open.Policy.BlockedPathHits, ".github/workflows/ci.yml") {
		t.Fatalf("blocked path hits = %+v", open.Policy)
	}
	// Wave fields (#907): counted_lines reflects the test-excluded per-file
	// total (15), not the raw 85; the fast path and block-label stamp stay
	// off for this PR.
	if open.Policy == nil || open.Policy.CountedLines != 15 || open.Policy.MaxChangedLines != 20 {
		t.Fatalf("counted_lines/max_changed_lines = %+v (want counted=15 max=20)", open.Policy)
	}
	if open.Policy == nil || open.Policy.MaintainerApproved || len(open.Policy.BlockedLabels) != 0 {
		t.Fatalf("wave stamps must stay off for pr 801: %+v", open.Policy)
	}
	if open.MainBuild != nil {
		t.Fatalf("open PR must not carry a main_build: %+v", open.MainBuild)
	}
	if !open.SessionsTruncated || len(open.Sessions) != 10 {
		t.Fatalf("sessions truncation = %d (truncated=%v), want 10 truncated: %s", len(open.Sessions), open.SessionsTruncated, txt)
	}
	if open.Stats.FixSessions != 13 || open.Stats.ReviewSessions != 0 {
		t.Fatalf("issue 701 stats = %+v (want fix=13)", open.Stats)
	}
	sawFix := false
	for _, sess := range open.Sessions {
		if sess.SessionID == "sess-progress-fix" {
			sawFix = true
		}
	}
	if !sawFix || open.Sessions[0].SessionID != "sess-progress-fix" {
		t.Fatalf("fix session missing from issue 701 sessions (want newest-first): %s", txt)
	}

	// Issue 700 (merged PR 800, main build, review rollup).
	merged := resp.Items[byIssue[700]]
	if merged.Issue == nil || merged.Issue.State != "closed" {
		t.Fatalf("issue 700 status = %+v", merged.Issue)
	}
	if merged.PR == nil || !merged.PR.Merged || merged.PR.MergedAt != "2026-12-01T13:00:00Z" {
		t.Fatalf("pr 800 status = %+v", merged.PR)
	}
	if merged.MainBuild == nil || merged.MainBuild.Status != "completed" || merged.MainBuild.Conclusion != "success" {
		t.Fatalf("main_build = %+v", merged.MainBuild)
	}
	if merged.Stats.ReviewSessions != 1 || merged.Stats.FixSessions != 1 {
		t.Fatalf("issue 700 stats = %+v (want review=1 fix=1, archived review excluded)", merged.Stats)
	}
	if merged.Stats.LastReviewSessionID == "sess-progress-archived-review" {
		t.Fatalf("last_review_session_id must not point at an archived session: %+v", merged.Stats)
	}
	// The archived review session stays in the sessions list (the board also
	// ships archived sessions in card.Sessions) but is older than the live
	// review session, so newest-first ordering is unchanged.
	if len(merged.Sessions) != 4 || merged.Sessions[0].SessionID != "sess-progress-review" || merged.Sessions[0].Verdict != "APPROVE" {
		t.Fatalf("issue 700 sessions (want newest-first, review first) = %+v", merged.Sessions)
	}
	sawArchived := false
	for _, sess := range merged.Sessions {
		if sess.SessionID == "sess-progress-archived-review" {
			sawArchived = true
		}
	}
	if !sawArchived {
		t.Fatalf("archived session missing from issue 700 sessions list: %+v", merged.Sessions)
	}
	if strings.Contains(txt, "sess-progress-b") || strings.Contains(txt, "other-private-repo") {
		t.Fatalf("cross-repo session leaked: %s", txt)
	}

	// 2a. Wave fields (#907) on the maintainer-approved and block-labeled
	//     cards, including omitempty omission of the unused keys.
	var rawResp struct {
		Items []struct {
			IssueNumber int                        `json:"issue_number"`
			Policy      map[string]json.RawMessage `json:"policy"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(txt), &rawResp); err != nil {
		t.Fatalf("unmarshal raw items: %v; text=%s", err, txt)
	}
	rawPolicy := func(issue int) map[string]json.RawMessage {
		for _, it := range rawResp.Items {
			if it.IssueNumber == issue {
				return it.Policy
			}
		}
		t.Fatalf("item for issue %d missing: %s", issue, txt)
		return nil
	}
	approved := resp.Items[byIssue[702]]
	if approved.Policy == nil || !approved.Policy.Present || !approved.Policy.MaintainerApproved {
		t.Fatalf("issue 702 policy = %+v (want maintainer_approved)", approved.Policy)
	}
	if _, ok := rawPolicy(702)["counted_lines"]; ok {
		t.Fatalf("counted_lines must be omitted when unused: %s", txt)
	}
	if _, ok := rawPolicy(702)["blocked_labels"]; ok {
		t.Fatalf("blocked_labels must be omitted when unused: %s", txt)
	}
	if _, ok := rawPolicy(702)["maintainer_approved"]; !ok {
		t.Fatalf("maintainer_approved must be present when active: %s", txt)
	}
	blockedItem := resp.Items[byIssue[703]]
	if blockedItem.Policy == nil || !slices.Equal(blockedItem.Policy.BlockedLabels, []string{"do-not-merge"}) {
		t.Fatalf("issue 703 blocked_labels = %+v", blockedItem.Policy)
	}
	if blockedItem.Policy == nil || blockedItem.Policy.MaintainerApproved {
		t.Fatalf("block-label card must not carry the fast path: %+v", blockedItem.Policy)
	}
	if _, ok := rawPolicy(703)["maintainer_approved"]; ok {
		t.Fatalf("maintainer_approved must be omitted when unused: %s", txt)
	}
	if _, ok := rawPolicy(703)["counted_lines"]; ok {
		t.Fatalf("counted_lines must be omitted when unused: %s", txt)
	}
	if _, ok := rawPolicy(703)["blocked_labels"]; !ok {
		t.Fatalf("blocked_labels must be present when non-empty: %s", txt)
	}

	// 2b. Item cap: a session linked to 10 issues is truncated to
	//     mcpProgressMaxItems (5) with items_truncated=true, staying within
	//     the mcpMaxResponseBytes envelope (no hard error).
	txtMany, isErrMany := call(8, map[string]any{"session_id": "sess-progress-many"})
	if isErrMany {
		t.Fatalf("get_session_progress (10 linked issues) unexpected error: %s", txtMany)
	}
	var respMany struct {
		ItemsTruncated bool `json:"items_truncated"`
		Items          []struct {
			IssueNumber int `json:"issue_number"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(txtMany), &respMany); err != nil {
		t.Fatalf("unmarshal 10-issue progress: %v; text=%s", err, txtMany)
	}
	if !respMany.ItemsTruncated || len(respMany.Items) != 5 {
		t.Fatalf("items cap: len=%d truncated=%v, want 5 truncated: %s", len(respMany.Items), respMany.ItemsTruncated, txtMany)
	}

	// 3. Repo-scope denial: a session whose repo the token does not cover.
	if txt, isErr = call(3, map[string]any{"session_id": "sess-progress-b"}); !isErr || !strings.Contains(txt, "session not found or access denied") {
		t.Fatalf("cross-repo get_session_progress must be denied: isErr=%v text=%s", isErr, txt)
	}
	if txt, isErr = call(4, map[string]any{}); !isErr || !strings.Contains(txt, "session_id is required") {
		t.Fatalf("missing session_id: isErr=%v text=%s", isErr, txt)
	}
	if txt, isErr = call(5, map[string]any{"session_id": "sess-does-not-exist"}); !isErr || !strings.Contains(txt, "session not found or access denied") {
		t.Fatalf("unknown session_id: isErr=%v text=%s", isErr, txt)
	}

	// 4. Fail-open: with no taskWatcher and no boardReader configured, the
	//    tool reports board_available=false with session-only data (never an
	//    error), matching handleBoard's fail-open behavior.
	srvNoBoard := newSrv(hub.Config{})
	rec := mcpPost(t, srvNoBoard.Routes(), tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 6, "method": "tools/call",
		"params": map[string]any{"name": "get_session_progress", "arguments": map[string]any{"session_id": "sess-progress-planner"}},
	})
	txtNoBoard, isErrNoBoard := decodeMCPToolText(t, rec)
	if isErrNoBoard {
		t.Fatalf("fail-open get_session_progress unexpected error: %s", txtNoBoard)
	}
	if !strings.Contains(txtNoBoard, `"board_available":false`) || !strings.Contains(txtNoBoard, "sess-progress-fix") {
		t.Fatalf("fail-open response must carry board_available=false + session-only data: %s", txtNoBoard)
	}

	// 5. Store-backed reader path (boardReader): board_available=true even
	//    without a poller — cards are built from the shared BoardCacheStore
	//    snapshot (empty here, so session-only card data, no GitHub state).
	srvReader := newSrv(hub.Config{BoardCache: state.NewMemoryBoardCacheStore()})
	rec = mcpPost(t, srvReader.Routes(), tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 7, "method": "tools/call",
		"params": map[string]any{"name": "get_session_progress", "arguments": map[string]any{"session_id": "sess-progress-planner"}},
	})
	txtReader, isErrReader := decodeMCPToolText(t, rec)
	if isErrReader {
		t.Fatalf("boardReader get_session_progress unexpected error: %s", txtReader)
	}
	if !strings.Contains(txtReader, `"board_available":true`) || !strings.Contains(txtReader, "sess-progress-fix") {
		t.Fatalf("boardReader response = %s", txtReader)
	}
}

// TestMCPGetSessionProgressTaskPivot covers issue #731: get_session_progress
// pivots progress items on their Task (task_id, task_status, external_ref via
// the session's TaskID stamp or the (repo, issue) reverse lookup), includes a
// planner session's compact Task list, fails open for taskless/legacy
// sessions and stores, and never surfaces tasks from repos outside the
// caller token's allowlist.
func TestMCPGetSessionProgressTaskPivot(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	const (
		tokRepoA = "mcp_progress_task_token_secret"
		repoA    = "wrossmorrow/github-agent-runner"
		repoB    = "wrossmorrow/other-private-repo"
	)
	tasks := state.NewMemoryTaskStore()
	ctx := context.Background()
	create := func(t2 *state.Task) {
		if err := tasks.CreateTask(ctx, t2); err != nil {
			t.Fatal(err)
		}
	}
	create(&state.Task{
		ID: "task-done-1", Repo: repoA, Title: "Done task",
		Status: state.TaskStatusDone, PlannerSessionID: "sess-task-caller",
		ExternalRef: &state.TaskExternalRef{Provider: "github", Number: 700, URL: "https://github.com/wrossmorrow/github-agent-runner/issues/700", PRNumber: 800},
	})
	create(&state.Task{
		ID: "task-live-1", Repo: repoA, Title: "In review task",
		Status: state.TaskStatusInReview, PlannerSessionID: "sess-task-caller",
		ExternalRef: &state.TaskExternalRef{Provider: "github", Number: 701, URL: "https://github.com/wrossmorrow/github-agent-runner/issues/701", PRNumber: 801},
	})
	// Resubmission history on issue 701: an abandoned task (stamp target)
	// plus the live task the reverse lookup must prefer without a stamp.
	create(&state.Task{
		ID: "task-stale-1", Repo: repoA, Title: "Abandoned task",
		Status: state.TaskStatusAbandoned, PlannerSessionID: "sess-task-caller",
		ExternalRef: &state.TaskExternalRef{Provider: "github", Number: 701, URL: "https://github.com/wrossmorrow/github-agent-runner/issues/701"},
	})
	create(&state.Task{
		ID: "task-b-1", Repo: repoB, Title: "cross-repo task",
		Status: state.TaskStatusSolving, PlannerSessionID: "sess-task-caller",
	})

	seed := func(meta sessions.Metadata) {
		b, _ := json.Marshal(meta)
		_ = store.Put(ctx, sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType)
	}
	// Planner caller: issue 700 resolves via the (repo, issue) reverse lookup.
	seed(sessions.Metadata{
		SessionID: "sess-task-caller", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{700},
	})
	// Stamped session: TaskID wins over the reverse lookup even when a
	// non-terminal task also owns the issue.
	seed(sessions.Metadata{
		SessionID: "sess-task-stamped", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumber: 701, TaskID: "task-stale-1",
	})
	// Legacy session: issue with no task of its own.
	seed(sessions.Metadata{
		SessionID: "sess-task-legacy", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumber: 702,
	})
	// Cross-repo stamp: a task-id from repoB stamped on a repoA session must
	// never surface the task.
	seed(sessions.Metadata{
		SessionID: "sess-task-crossrepo", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumber: 703, TaskID: "task-b-1",
	})

	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		Tasks:   tasks,
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: tokRepoA, Repos: []string{repoA}},
		},
	})
	h := srv.Routes()
	call := func(id int, sessionID string) (string, bool) {
		rec := mcpPost(t, h, tokRepoA, map[string]any{
			"jsonrpc": "2.0", "id": id, "method": "tools/call",
			"params": map[string]any{"name": "get_session_progress", "arguments": map[string]any{"session_id": sessionID}},
		})
		return decodeMCPToolText(t, rec)
	}
	type taskFields struct {
		TaskID      string                 `json:"task_id"`
		TaskStatus  string                 `json:"task_status"`
		ExternalRef *state.TaskExternalRef `json:"external_ref"`
	}
	type respShape struct {
		Items []struct {
			IssueNumber int `json:"issue_number"`
			taskFields
		} `json:"items"`
	}

	// 1. Reverse-lookup pivot: issue 700 reports the done task with its
	//    issue + PR external_ref; the planner caller also carries the compact
	//    task list (its own repo's tasks only).
	txt, isErr := call(1, "sess-task-caller")
	if isErr {
		t.Fatalf("get_session_progress unexpected error: %s", txt)
	}
	var resp respShape
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal: %v; text=%s", err, txt)
	}
	if len(resp.Items) != 1 {
		t.Fatalf("items = %d, want 1: %s", len(resp.Items), txt)
	}
	item := resp.Items[0]
	if item.TaskID != "task-done-1" || item.TaskStatus != "done" {
		t.Fatalf("task pivot = %+v (want task-done-1/done): %s", item.taskFields, txt)
	}
	if item.ExternalRef == nil || item.ExternalRef.Number != 700 || item.ExternalRef.PRNumber != 800 {
		t.Fatalf("external_ref = %+v: %s", item.ExternalRef, txt)
	}
	if !strings.Contains(txt, `"tasks":[`) || !strings.Contains(txt, `"task-live-1"`) ||
		!strings.Contains(txt, `"task-stale-1"`) || strings.Contains(txt, "cross-repo task") || strings.Contains(txt, repoB) {
		t.Fatalf("planner task list wrong or cross-repo task leaked: %s", txt)
	}
	// Planner task list is newest-first (ListTasks is created_at ASC; the
	// handler flips it like list_drafts): task-stale-1 was created after
	// task-live-1, so it must appear first.
	iStale := strings.Index(txt, `"task-stale-1"`)
	iLive := strings.Index(txt, `"task-live-1"`)
	if iStale > iLive {
		t.Fatalf("planner task list must be newest-first (task-stale-1 before task-live-1): %s", txt)
	}

	// 2. TaskID stamp wins over the reverse lookup (task-stale-1, not the
	//    non-terminal task-live-1 the lookup would prefer).
	txt, isErr = call(2, "sess-task-stamped")
	if isErr {
		t.Fatalf("stamped get_session_progress unexpected error: %s", txt)
	}
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal: %v; text=%s", err, txt)
	}
	if len(resp.Items) != 1 || resp.Items[0].TaskID != "task-stale-1" || resp.Items[0].TaskStatus != "abandoned" {
		t.Fatalf("TaskID stamp must win: %s", txt)
	}

	// 3. Legacy session: issue with no task → no task fields, identical shape.
	txt, isErr = call(3, "sess-task-legacy")
	if isErr {
		t.Fatalf("legacy get_session_progress unexpected error: %s", txt)
	}
	var resp2 respShape
	if err := json.Unmarshal([]byte(txt), &resp2); err != nil {
		t.Fatalf("unmarshal: %v; text=%s", err, txt)
	}
	if len(resp2.Items) != 1 || resp2.Items[0].TaskID != "" || resp2.Items[0].TaskStatus != "" || resp2.Items[0].ExternalRef != nil {
		t.Fatalf("taskless item must omit task fields: %s", txt)
	}
	if strings.Contains(txt, "task_id") || strings.Contains(txt, "task_status") || strings.Contains(txt, "external_ref") || strings.Contains(txt, `"tasks"`) {
		t.Fatalf("taskless payload must not carry task keys: %s", txt)
	}

	// 4. Cross-repo stamp: a repoB task stamped on a repoA session is never
	//    surfaced (repo-scoped authorization).
	txt, isErr = call(4, "sess-task-crossrepo")
	if isErr {
		t.Fatalf("cross-repo stamp get_session_progress unexpected error: %s", txt)
	}
	if strings.Contains(txt, "task-b-1") || strings.Contains(txt, "cross-repo task") {
		t.Fatalf("cross-repo task leaked: %s", txt)
	}

	// 5. Fail-open: without a task store the same call keeps today's shape
	//    (no task fields, no tasks key) and never errors.
	srvNoTasks := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: tokRepoA, Repos: []string{repoA}},
		},
	})
	rec := mcpPost(t, srvNoTasks.Routes(), tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{"name": "get_session_progress", "arguments": map[string]any{"session_id": "sess-task-caller"}},
	})
	txtNoTasks, isErrNoTasks := decodeMCPToolText(t, rec)
	if isErrNoTasks {
		t.Fatalf("no-task-store get_session_progress unexpected error: %s", txtNoTasks)
	}
	if strings.Contains(txtNoTasks, "task_id") || strings.Contains(txtNoTasks, "task_status") ||
		strings.Contains(txtNoTasks, "external_ref") || strings.Contains(txtNoTasks, `"tasks"`) {
		t.Fatalf("no-task-store payload must omit task keys: %s", txtNoTasks)
	}

	// 6. Planner task-list cap: ListTasks has no limit and titles are
	//    uncapped, so 60 tasks are emitted newest-first capped at
	//    mcpProgressMaxTasks (50) with tasks_truncated=true — a degraded
	//    response, never a hard byte-cap error.
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range 60 {
		create(&state.Task{
			ID: fmt.Sprintf("task-y-%02d", i), Repo: repoA,
			Title: fmt.Sprintf("task %02d", i), Status: state.TaskStatusDraft,
			PlannerSessionID: "sess-tasky", CreatedAt: base.Add(time.Duration(i) * time.Minute),
		})
	}
	seed(sessions.Metadata{
		SessionID: "sess-tasky", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusClosed, Repo: repoA,
	})
	txt, isErr = call(6, "sess-tasky")
	if isErr {
		t.Fatalf("capped task list get_session_progress unexpected error: %s", txt)
	}
	var respTasks struct {
		Items []json.RawMessage `json:"items"`
		Tasks []struct {
			ID string `json:"id"`
		} `json:"tasks"`
		TasksTruncated bool `json:"tasks_truncated"`
	}
	if err := json.Unmarshal([]byte(txt), &respTasks); err != nil {
		t.Fatalf("unmarshal capped task list: %v; text=%s", err, txt)
	}
	if len(respTasks.Tasks) != 50 || !respTasks.TasksTruncated {
		t.Fatalf("task cap: len=%d truncated=%v, want 50 truncated: %s", len(respTasks.Tasks), respTasks.TasksTruncated, txt)
	}
	if respTasks.Tasks[0].ID != "task-y-59" || respTasks.Tasks[49].ID != "task-y-10" {
		t.Fatalf("task list must be newest-first capped at 50: first=%s last=%s: %s", respTasks.Tasks[0].ID, respTasks.Tasks[49].ID, txt)
	}

	// 7. Trim-to-fit: even a capped task list of oversized titles must trim
	//    tasks (oldest first) to fit the response envelope instead of
	//    hard-erroring past the byte cap.
	for i := range 50 {
		create(&state.Task{
			ID: fmt.Sprintf("task-huge-%02d", i), Repo: repoA,
			Title: strings.Repeat("x", 2000), Status: state.TaskStatusDraft,
			PlannerSessionID: "sess-task-huge", CreatedAt: base.Add(time.Duration(i) * time.Minute),
		})
	}
	seed(sessions.Metadata{
		SessionID: "sess-task-huge", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusClosed, Repo: repoA,
	})
	txt, isErr = call(7, "sess-task-huge")
	if isErr {
		t.Fatalf("oversized task list get_session_progress unexpected error: %s", txt)
	}
	var respHuge struct {
		Tasks []struct {
			ID string `json:"id"`
		} `json:"tasks"`
		TasksTruncated bool `json:"tasks_truncated"`
	}
	if err := json.Unmarshal([]byte(txt), &respHuge); err != nil {
		t.Fatalf("unmarshal oversized task list: %v; text=%s", err, txt)
	}
	if len(respHuge.Tasks) == 0 || len(respHuge.Tasks) == 50 || !respHuge.TasksTruncated {
		t.Fatalf("trim-to-fit tasks: len=%d truncated=%v, want a trimmed non-empty list: %s", len(respHuge.Tasks), respHuge.TasksTruncated, txt)
	}
	// Oldest tasks drop first: the newest task must survive.
	if respHuge.Tasks[0].ID != "task-huge-49" {
		t.Fatalf("trim-to-fit must drop oldest tasks first: first=%s: %s", respHuge.Tasks[0].ID, txt)
	}

	// 8. Multi-issue attribution: a TaskID stamp covers exactly one issue
	//    (task-stale-1 is stamped for #701), so a session linking #701 and
	//    #702 must report the stamp only on the #701 row — the #702 row must
	//    not inherit it and fall through to the reverse lookup instead.
	seed(sessions.Metadata{
		SessionID: "sess-task-multi", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{701, 702},
		TaskID: "task-stale-1",
	})
	txt, isErr = call(8, "sess-task-multi")
	if isErr {
		t.Fatalf("multi-issue get_session_progress unexpected error: %s", txt)
	}
	var respMulti respShape
	if err := json.Unmarshal([]byte(txt), &respMulti); err != nil {
		t.Fatalf("unmarshal multi-issue response: %v; text=%s", err, txt)
	}
	byIssue := map[int]taskFields{}
	for _, it := range respMulti.Items {
		byIssue[it.IssueNumber] = it.taskFields
	}
	if tf, ok := byIssue[701]; !ok || tf.TaskID != "task-stale-1" || tf.TaskStatus != "abandoned" {
		t.Fatalf("issue 701 must keep the stamped task %+v: %s", byIssue[701], txt)
	}
	if tf, ok := byIssue[702]; !ok || tf.TaskID != "" || tf.TaskStatus != "" || tf.ExternalRef != nil {
		t.Fatalf("issue 702 must not inherit the #701 stamp: %+v: %s", byIssue[702], txt)
	}
}

func TestMCPListSessionsEnumIncludesPlanner(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: "mcp_ro_token_secret", Repos: []string{"wrossmorrow/k8s-agents"}},
		},
	})
	h := srv.Routes()

	rec := mcpPost(t, h, "mcp_ro_token_secret", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
	if rec.Code != http.StatusOK {
		t.Fatalf("tools/list = %d: %s", rec.Code, rec.Body.String())
	}
	var payload struct {
		Result struct {
			Tools []struct {
				Name        string `json:"name"`
				InputSchema struct {
					Properties map[string]struct {
						Enum []string `json:"enum"`
					} `json:"properties"`
				} `json:"inputSchema"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal tools/list: %v; body=%s", err, rec.Body.String())
	}
	var enum []string
	for _, tool := range payload.Result.Tools {
		if tool.Name != "list_sessions" {
			continue
		}
		props, ok := tool.InputSchema.Properties["session_kind"]
		if !ok {
			t.Fatal("list_sessions inputSchema missing session_kind property")
		}
		enum = props.Enum
		break
	}
	if enum == nil {
		t.Fatal("tools/list did not return a list_sessions tool with a session_kind enum")
	}
	want := []string{"review", "write-branch", "suggest", "release-draft", "interactive", "analyst", "planner"}
	if len(enum) != len(want) {
		t.Fatalf("session_kind enum = %v, want %v", enum, want)
	}
	for _, kind := range want {
		found := false
		for _, got := range enum {
			if got == kind {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("session_kind enum missing %q: %v", kind, enum)
		}
	}
}

// ── issue #460: read-only list_egress_grants MCP tool ──

// mcpSeededGrantServer builds a hub server with an MCP RO token, a fake
// dynamic client over EgressGrant CRs, and seeded session metadata.
func mcpSeededGrantServer(t *testing.T, dyn dynamic.Interface, toks []hub.MCPToken, store sessions.Store) *hub.Server {
	t.Helper()
	seed := func(meta sessions.Metadata) {
		b, _ := json.Marshal(meta)
		if err := store.Put(context.Background(), sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
	}
	seed(sessions.Metadata{
		SessionID:           "sess-a-escalated",
		Repo:                "wrossmorrow/github-agent-runner",
		EgressEscalationRef: "agentrun/escalation-1",
	})
	seed(sessions.Metadata{
		SessionID: "sess-a-plain",
		Repo:      "wrossmorrow/github-agent-runner",
	})
	// Decided escalation: the hub clears EgressEscalationRef on
	// approve/deny but stamps the sticky LastEgressEscalationRef (PR #467
	// review), so the session-scoped view must still surface the outcome.
	seed(sessions.Metadata{
		SessionID:               "sess-a-decided",
		Repo:                    "wrossmorrow/github-agent-runner",
		LastEgressEscalationRef: "agentrun/escalation-2",
	})
	seed(sessions.Metadata{
		SessionID:           "sess-b-secret",
		Repo:                "wrossmorrow/other-private-repo",
		EgressEscalationRef: "agentrun/escalation-1",
	})
	return hub.NewServer(hub.Config{
		Store:                 store,
		MCPTokens:             toks,
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun"},
	})
}

func mcpCallEgressGrants(t *testing.T, h http.Handler, token string, args map[string]any) (string, bool) {
	t.Helper()
	rec := mcpPost(t, h, token, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": "list_egress_grants", "arguments": args},
	})
	return decodeMCPToolText(t, rec)
}

// TestMCPListEgressGrants covers the issue #460 tool: registered in
// tools/list with a read-only annotation, session-scoped via
// EgressEscalationRef (with the sticky last-escalation fallback after a
// decision), unfiltered listing restricted to wildcard ("*") repo tokens,
// cross-repo denial, and no mutation surface.
func TestMCPListEgressGrants(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(
		grantObj("agentrun", "escalation-1", nil, nil),
		grantObj("agentrun", "escalation-2", func(spec map[string]any) {
			spec["state"] = "approved"
			spec["approvedBy"] = "alice"
			spec["approvedAt"] = "2026-12-09T11:00:00Z"
		}, nil),
	)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const tok = "mcp_egress_grants_token_secret"
	const tokWild = "mcp_egress_grants_wildcard_token"
	srv := mcpSeededGrantServer(t, dyn, []hub.MCPToken{
		{ID: "repo-a-ro", Token: tok, Repos: []string{"wrossmorrow/github-agent-runner"}},
		{ID: "wild-ro", Token: tokWild, Repos: []string{"*"}},
	}, store)
	h := srv.Routes()

	// 1. Registered in tools/list, read-only annotated.
	rec := mcpPost(t, h, tok, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
	var tl struct {
		Result struct {
			Tools []struct {
				Name        string         `json:"name"`
				Annotations map[string]any `json:"annotations"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &tl); err != nil {
		t.Fatalf("unmarshal tools/list: %v; body=%s", err, rec.Body.String())
	}
	var found bool
	for _, tool := range tl.Result.Tools {
		if tool.Name != "list_egress_grants" {
			continue
		}
		found = true
		if tool.Annotations["readOnlyHint"] != true || tool.Annotations["destructiveHint"] != false {
			t.Fatalf("list_egress_grants annotations = %v, want readOnly+non-destructive", tool.Annotations)
		}
	}
	if !found {
		t.Fatal("tools/list is missing list_egress_grants")
	}

	// 2. Session scope: only the session's own escalation, pending with hosts.
	txt, isErr := mcpCallEgressGrants(t, h, tok, map[string]any{"session_id": "sess-a-escalated"})
	if isErr {
		t.Fatalf("list_egress_grants(session_id) unexpected error: %s", txt)
	}
	var scoped struct {
		Enabled       bool   `json:"enabled"`
		EscalationRef string `json:"escalation_ref"`
		Grants        []struct {
			Namespace string   `json:"namespace"`
			Name      string   `json:"name"`
			State     string   `json:"state"`
			Hosts     []string `json:"hosts"`
			CreatedAt string   `json:"created_at"`
		} `json:"grants"`
	}
	if err := json.Unmarshal([]byte(txt), &scoped); err != nil {
		t.Fatalf("unmarshal list_egress_grants result: %v; text=%s", err, txt)
	}
	if !scoped.Enabled || scoped.EscalationRef != "agentrun/escalation-1" || len(scoped.Grants) != 1 {
		t.Fatalf("unexpected session-scoped result: %s", txt)
	}
	g := scoped.Grants[0]
	if g.Namespace != "agentrun" || g.Name != "escalation-1" || g.State != "pending" || g.CreatedAt == "" {
		t.Fatalf("unexpected grant view: %+v", g)
	}
	if len(g.Hosts) != 1 || g.Hosts[0] != "registry.npmjs.org" {
		t.Fatalf("grant hosts = %v, want [registry.npmjs.org]", g.Hosts)
	}

	// 3. Session scope after a decision: EgressEscalationRef is cleared but
	// the sticky LastEgressEscalationRef keeps the approved outcome visible
	// ("approved — retry now" must not collapse into "never escalated").
	txt, isErr = mcpCallEgressGrants(t, h, tok, map[string]any{"session_id": "sess-a-decided"})
	if isErr {
		t.Fatalf("list_egress_grants(session_id, decided) unexpected error: %s", txt)
	}
	var decided struct {
		Enabled       bool   `json:"enabled"`
		EscalationRef string `json:"escalation_ref"`
		Grants        []struct {
			Name       string `json:"name"`
			State      string `json:"state"`
			ApprovedBy string `json:"approved_by"`
		} `json:"grants"`
	}
	if err := json.Unmarshal([]byte(txt), &decided); err != nil {
		t.Fatalf("unmarshal decided session result: %v; text=%s", err, txt)
	}
	if !decided.Enabled || decided.EscalationRef != "agentrun/escalation-2" || len(decided.Grants) != 1 {
		t.Fatalf("unexpected decided session result: %s", txt)
	}
	if decided.Grants[0].Name != "escalation-2" || decided.Grants[0].State != "approved" || decided.Grants[0].ApprovedBy != "alice" {
		t.Fatalf("decided grant view = %+v", decided.Grants[0])
	}

	// 4. Repo scope: unfiltered listing requires a wildcard ("*") token —
	// EgressGrant objects carry no repo attribution, so a concrete repo
	// allowlist cannot scope the result (PR #467 review).
	txt, isErr = mcpCallEgressGrants(t, h, tok, map[string]any{"repo": "wrossmorrow/github-agent-runner"})
	if !isErr || !strings.Contains(txt, "wildcard") {
		t.Fatalf("repo mode with a concrete-repo token must require wildcard scope: isErr=%v text=%s", isErr, txt)
	}
	txt, isErr = mcpCallEgressGrants(t, h, tokWild, map[string]any{"repo": "wrossmorrow/github-agent-runner"})
	if isErr {
		t.Fatalf("list_egress_grants(repo) with wildcard token unexpected error: %s", txt)
	}
	var unfiltered struct {
		Enabled bool `json:"enabled"`
		Grants  []struct {
			Name       string `json:"name"`
			State      string `json:"state"`
			ApprovedBy string `json:"approved_by"`
			ApprovedAt string `json:"approved_at"`
			ExpiresAt  string `json:"expires_at"`
		} `json:"grants"`
	}
	if err := json.Unmarshal([]byte(txt), &unfiltered); err != nil {
		t.Fatalf("unmarshal list_egress_grants result: %v; text=%s", err, txt)
	}
	if !unfiltered.Enabled || len(unfiltered.Grants) != 2 {
		t.Fatalf("unexpected unfiltered result: %s", txt)
	}
	type approvedView struct {
		State      string `json:"state"`
		ApprovedBy string `json:"approved_by"`
		ApprovedAt string `json:"approved_at"`
		ExpiresAt  string `json:"expires_at"`
	}
	views := map[string]approvedView{}
	for _, gr := range unfiltered.Grants {
		views[gr.Name] = approvedView{gr.State, gr.ApprovedBy, gr.ApprovedAt, gr.ExpiresAt}
	}
	if views["escalation-1"].State != "pending" {
		t.Fatalf("escalation-1 state = %q, want pending", views["escalation-1"].State)
	}
	if views["escalation-2"].State != "approved" || views["escalation-2"].ApprovedBy != "alice" || views["escalation-2"].ApprovedAt == "" || views["escalation-2"].ExpiresAt == "" {
		t.Fatalf("escalation-2 approved view = %+v", views["escalation-2"])
	}

	// 5. Session without any escalation: empty grant list, not an error.
	txt, isErr = mcpCallEgressGrants(t, h, tok, map[string]any{"session_id": "sess-a-plain"})
	if isErr {
		t.Fatalf("list_egress_grants(session without ref) unexpected error: %s", txt)
	}
	var empty struct {
		Enabled bool       `json:"enabled"`
		Grants  []struct{} `json:"grants"`
	}
	if err := json.Unmarshal([]byte(txt), &empty); err != nil || !empty.Enabled || len(empty.Grants) != 0 {
		t.Fatalf("expected empty grants for session without ref: err=%v text=%s", err, txt)
	}

	// 6. Cross-repo session and repo are both denied by the token allowlist.
	txtCross, isErrCross := mcpCallEgressGrants(t, h, tok, map[string]any{"session_id": "sess-b-secret"})
	if !isErrCross || !strings.Contains(txtCross, "access denied") {
		t.Fatalf("cross-repo session list_egress_grants must be denied: isErr=%v text=%s", isErrCross, txtCross)
	}
	txtRepo, isErrRepo := mcpCallEgressGrants(t, h, tok, map[string]any{"repo": "wrossmorrow/other-private-repo"})
	if !isErrRepo || !strings.Contains(txtRepo, "access denied") {
		t.Fatalf("cross-repo repo list_egress_grants must be denied: isErr=%v text=%s", isErrRepo, txtRepo)
	}

	// 7. Neither scope argument: explicit usage error.
	txtNone, isErrNone := mcpCallEgressGrants(t, h, tok, nil)
	if !isErrNone || !strings.Contains(txtNone, "session_id or repo is required") {
		t.Fatalf("missing scope args must error: isErr=%v text=%s", isErrNone, txtNone)
	}

	// 8. No MCP mutation surface: approve/deny tool names are unknown tools.
	for _, name := range []string{"approve_egress_grant", "deny_egress_grant", "approve_egress_grants", "egress_grant_decision"} {
		rec := mcpPost(t, h, tok, map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{"name": name, "arguments": map[string]any{"namespace": "agentrun", "name": "escalation-1"}},
		})
		out, errFlag := decodeMCPToolText(t, rec)
		if !errFlag || !strings.Contains(out, "unknown tool") {
			t.Fatalf("tool %q must be rejected as unknown: isErr=%v text=%s", name, errFlag, out)
		}
	}

	// 9. Read-only proof: every dynamic-client action issued by the tool
	// calls was a list/get — never a create/update/patch/delete.
	for _, a := range dyn.Actions() {
		if verb := a.GetVerb(); verb != "list" && verb != "get" {
			t.Fatalf("list_egress_grants issued mutating verb %q: %+v", verb, a)
		}
	}
}

// TestMCPListEgressGrantsWildcardCap covers the PR #467 review: the
// unfiltered (wildcard) listing is capped newest-first (default 10, max 25)
// and reports total/truncated, so a growing grant inventory (terminal CRs
// that are never deleted) degrades gracefully instead of eventually
// hard-failing on the mcpMaxResponseBytes cap.
func TestMCPListEgressGrantsWildcardCap(t *testing.T) {
	t.Parallel()
	objs := make([]runtime.Object, 0, 30)
	for i := range 30 {
		ts := fmt.Sprintf("2026-01-%02dT10:00:00Z", i+1)
		objs = append(objs, grantObj("agentrun", fmt.Sprintf("escalation-%02d", i), nil, func(meta map[string]any) {
			meta["creationTimestamp"] = ts
		}))
	}
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const tokWild = "mcp_egress_grants_wildcard_cap_token"
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		MCPTokens:             []hub.MCPToken{{ID: "wild-ro", Token: tokWild, Repos: []string{"*"}}},
		EgressGrantClient:     newGrantFakeClient(objs...),
		EgressGrantNamespaces: []string{"agentrun"},
	})
	h := srv.Routes()

	type capRes struct {
		Enabled   bool `json:"enabled"`
		Total     int  `json:"total"`
		Truncated bool `json:"truncated"`
		Grants    []struct {
			Name string `json:"name"`
		} `json:"grants"`
	}
	call := func(limit any) capRes {
		t.Helper()
		args := map[string]any{"repo": "wrossmorrow/github-agent-runner"}
		if limit != nil {
			args["limit"] = limit
		}
		txt, isErr := mcpCallEgressGrants(t, h, tokWild, args)
		if isErr {
			t.Fatalf("list_egress_grants(repo) unexpected error: %s", txt)
		}
		var res capRes
		if err := json.Unmarshal([]byte(txt), &res); err != nil {
			t.Fatalf("unmarshal list_egress_grants result: %v; text=%s", err, txt)
		}
		return res
	}

	// Default cap: 10 newest-first, total 30, truncated flag set.
	res := call(nil)
	if !res.Enabled || res.Total != 30 || !res.Truncated || len(res.Grants) != 10 {
		t.Fatalf("default unfiltered listing: %+v (want total=30, truncated, 10 grants)", res)
	}
	if res.Grants[0].Name != "escalation-29" || res.Grants[9].Name != "escalation-20" {
		t.Fatalf("unfiltered listing not newest-first: first=%s last=%s", res.Grants[0].Name, res.Grants[9].Name)
	}

	// Explicit limit wins.
	res = call(3)
	if res.Total != 30 || !res.Truncated || len(res.Grants) != 3 || res.Grants[2].Name != "escalation-27" {
		t.Fatalf("limit=3 result: %+v", res)
	}

	// Limit clamps to the max (25).
	res = call(99)
	if res.Total != 30 || !res.Truncated || len(res.Grants) != 25 {
		t.Fatalf("limit=99 must clamp to 25: %+v", res)
	}

	// Under the cap: everything listed, not truncated, total == len(grants).
	store2, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv2 := hub.NewServer(hub.Config{
		Store:                 store2,
		MCPTokens:             []hub.MCPToken{{ID: "wild-ro", Token: tokWild, Repos: []string{"*"}}},
		EgressGrantClient:     newGrantFakeClient(objs[28], objs[29]),
		EgressGrantNamespaces: []string{"agentrun"},
	})
	txt, isErr := mcpCallEgressGrants(t, srv2.Routes(), tokWild, map[string]any{"repo": "wrossmorrow/github-agent-runner"})
	if isErr {
		t.Fatalf("list_egress_grants(repo) unexpected error: %s", txt)
	}
	var full capRes
	if err := json.Unmarshal([]byte(txt), &full); err != nil {
		t.Fatalf("unmarshal list_egress_grants result: %v; text=%s", err, txt)
	}
	if full.Total != 2 || full.Truncated || len(full.Grants) != 2 {
		t.Fatalf("under-cap result: %+v (want full listing, not truncated)", full)
	}
}

// TestMCPListEgressGrantsSoftDisabled covers both soft-disable shapes the
// UI panel already handles (issue #381/#460): an unconfigured surface (nil
// dynamic client) and a missing CRD (all-namespaces NotFound) answer an
// enabled=false result, never a tool error.
func TestMCPListEgressGrantsSoftDisabled(t *testing.T) {
	t.Parallel()
	const tok = "mcp_egress_grants_token_secret"
	toks := []hub.MCPToken{{ID: "wild-ro", Token: tok, Repos: []string{"*"}}}

	// 1. No EgressGrantClient (local spawner / no envoy egress stack).
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, MCPTokens: toks})
	b, _ := json.Marshal(sessions.Metadata{SessionID: "sess-a-plain", Repo: "wrossmorrow/github-agent-runner"})
	if err := store.Put(context.Background(), sessions.MetadataKey("sess-a-plain"), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	for _, args := range []map[string]any{{"session_id": "sess-a-plain"}, {"repo": "wrossmorrow/github-agent-runner"}} {
		txt, isErr := mcpCallEgressGrants(t, srv.Routes(), tok, args)
		if isErr {
			t.Fatalf("list_egress_grants on unconfigured surface must not error: %s", txt)
		}
		var res struct {
			Enabled bool `json:"enabled"`
		}
		if err := json.Unmarshal([]byte(txt), &res); err != nil || res.Enabled {
			t.Fatalf("expected enabled=false for unconfigured surface: err=%v text=%s", err, txt)
		}
	}

	// 2. CRD not installed: every namespace fails with the API server's
	// NotFound shape → soft-disable, not an error.
	dyn := newGrantFakeClient()
	dyn.PrependReactor("list", "egressgrants", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "agentrunner.wrossmorrow.org", Resource: "egressgrants"}, "")
	})
	srv = hub.NewServer(hub.Config{
		Store:                 store,
		MCPTokens:             toks,
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun"},
	})
	txt, isErr := mcpCallEgressGrants(t, srv.Routes(), tok, map[string]any{"repo": "wrossmorrow/github-agent-runner"})
	if isErr {
		t.Fatalf("list_egress_grants on missing-CRD cluster must not error: %s", txt)
	}
	var res struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.Unmarshal([]byte(txt), &res); err != nil || res.Enabled {
		t.Fatalf("expected enabled=false when the CRD is missing: err=%v text=%s", err, txt)
	}
}

// TestMCPDerivedSessionTokenScope covers the derived per-session MCP tokens
// of issue #682: HMAC-derived "pmcp_<sessionID>.<b64url(repo)>.<mac>" tokens
// are accepted only in signing-key mode, authenticate read-only access
// scoped strictly to the repo claim signed into the token at issuance (never
// to daemon-writable meta.Repo), and every failure mode (empty repo at
// issuance, bad MAC, legacy mode, cross-domain session tokens) lands on the
// existing 401 path.
func TestMCPDerivedSessionTokenScope(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}

	const (
		signKeyStr = "derived-mcp-scope-test-signing-key-material"
		tokStatic  = "mcp_static_token_derived_test"
	)
	signKey := []byte(signKeyStr)
	tm, err := hub.NewTokenManagerWithSigningKey(signKey)
	if err != nil {
		t.Fatal(err)
	}

	srv := hub.NewServer(hub.Config{
		Store:           store,
		Spawner:         spawner,
		TokenSigningKey: signKey,
		MCPTokens: []hub.MCPToken{
			{ID: "static-a", Token: tokStatic, Repos: []string{"wrossmorrow/github-agent-runner"}},
		},
	})
	ctx := context.Background()

	seedMeta := func(meta sessions.Metadata) {
		b, _ := json.Marshal(meta)
		_ = store.Put(ctx, sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType)
	}
	seedMeta(sessions.Metadata{
		SessionID: "sess-a-derived",
		Status:    sessions.StatusActive,
		Repo:      "wrossmorrow/github-agent-runner",
		PRNumber:  43,
	})
	seedMeta(sessions.Metadata{
		SessionID: "sess-b-derived",
		Status:    sessions.StatusActive,
		Repo:      "wrossmorrow/other-private-repo",
	})

	h := srv.Routes()
	ping := func(tok string) *httptest.ResponseRecorder {
		return mcpPost(t, h, tok, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
	}
	call := func(tok, tool string, args map[string]any) (string, bool) {
		b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": tool, "arguments": args}})
		req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return decodeMCPToolText(t, rec)
	}

	tokA, ok := tm.IssueMCPToken("sess-a-derived", "wrossmorrow/github-agent-runner")
	if !ok || !strings.HasPrefix(tokA, "pmcp_sess-a-derived.") {
		t.Fatalf("IssueMCPToken = %q, %v; want pmcp_-prefixed derived token", tokA, ok)
	}

	// 1. Derived token authenticates and sees only its own session's repo.
	if rec := ping(tokA); rec.Code != http.StatusOK {
		t.Fatalf("derived token ping = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	txt, isErr := call(tokA, "list_sessions", map[string]any{"repo": "wrossmorrow/github-agent-runner"})
	if isErr || !strings.Contains(txt, "sess-a-derived") {
		t.Fatalf("derived token list_sessions own repo = (%q, %v), want own sessions", txt, isErr)
	}
	if _, isErr = call(tokA, "list_sessions", map[string]any{"repo": "wrossmorrow/other-private-repo"}); !isErr {
		t.Fatal("derived token listed a foreign repo, want access denied")
	}
	txt, isErr = call(tokA, "get_session_summary", map[string]any{"session_id": "sess-a-derived"})
	if isErr || !strings.Contains(txt, "sess-a-derived") {
		t.Fatalf("derived token get_session_summary own session = (%q, %v), want ok", txt, isErr)
	}
	if _, isErr = call(tokA, "get_session_summary", map[string]any{"session_id": "sess-b-derived"}); !isErr {
		t.Fatal("derived token read another session's summary, want denied")
	}

	// 2. The scope is pinned at issuance: a later metadata flush that
	// re-homes meta.Repo (daemon-writable when --auth-repo-scope is off)
	// must not widen or move the token's scope. A prompt-injected sandbox
	// rewriting its git remote must gain nothing.
	reseed, _ := json.Marshal(sessions.Metadata{
		SessionID: "sess-a-derived",
		Status:    sessions.StatusActive,
		Repo:      "wrossmorrow/other-private-repo",
		PRNumber:  43,
	})
	if err := store.Put(ctx, sessions.MetadataKey("sess-a-derived"), reseed, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	if _, isErr = call(tokA, "list_sessions", map[string]any{"repo": "wrossmorrow/other-private-repo"}); !isErr {
		t.Fatal("re-homed meta.Repo widened the derived token's scope, want denial")
	}

	// 3. Fail-closed 401 paths: empty repo at issuance, bad MAC, truncated
	// token.
	if tokNoRepo, ok := tm.IssueMCPToken("sess-norepo-derived", "  "); ok || tokNoRepo != "" {
		t.Fatalf("IssueMCPToken with empty repo = (%q, %v), want (\"\", false)", tokNoRepo, ok)
	}
	if rec := ping(""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("empty bearer = %d, want 401", rec.Code)
	}
	bad := tokA[:len(tokA)-1] + string(map[byte]byte{'A': 'B', 'B': 'A'}[tokA[len(tokA)-1]])
	if rec := ping(bad); rec.Code != http.StatusUnauthorized {
		t.Fatalf("tampered derived token = %d, want 401", rec.Code)
	}
	if rec := ping(tokA[:len(tokA)-8]); rec.Code != http.StatusUnauthorized {
		t.Fatalf("truncated derived token = %d, want 401", rec.Code)
	}

	// 4. Domain separation over HTTP: a session upload token (different
	// derivation prefix, same key) must never authenticate on /mcp.
	upTok := tm.Issue("sess-a-derived")
	if rec := ping(upTok); rec.Code != http.StatusUnauthorized {
		t.Fatalf("session upload token on /mcp = %d, want 401", rec.Code)
	}

	// 5. Static token behavior is unchanged alongside derived tokens.
	if rec := ping(tokStatic); rec.Code != http.StatusOK {
		t.Fatalf("static token ping = %d, want 200", rec.Code)
	}

	// 6. Legacy mode (no signing key): derived-format tokens are rejected and
	// static tokens keep working.
	legacy := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		MCPTokens: []hub.MCPToken{
			{ID: "static-a", Token: tokStatic, Repos: []string{"wrossmorrow/github-agent-runner"}},
		},
	})
	hLegacy := legacy.Routes()
	if rec := mcpPost(t, hLegacy, tokA, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("derived token on legacy-mode hub = %d, want 401", rec.Code)
	}
	if rec := mcpPost(t, hLegacy, tokStatic, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}); rec.Code != http.StatusOK {
		t.Fatalf("static token on legacy-mode hub = %d, want 200", rec.Code)
	}

	// 4. Closed session: derived tokens are stateless and unrevocable, so the
	// closed-status gate is their only expiry — a closed session's bearer must
	// stop authenticating instead of retaining repo-wide read access forever.
	seedMeta(sessions.Metadata{
		SessionID:   "sess-pl-closed",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8s-agents",
	})
	tokClosed, _ := tm.IssueMCPToken("sess-pl-closed", "wrossmorrow/k8s-agents")
	if rec := mcpPost(t, h, tokClosed, map[string]any{"jsonrpc": "2.0", "id": 6, "method": "ping"}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("closed-session derived token = %d, want 401", rec.Code)
	}
	// A derived token for a live session in the same repo keeps working, so
	// the gate rejects closed sessions only, not the whole repo.
	seedMeta(sessions.Metadata{
		SessionID:   "sess-pl-open",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
	})
	tokOpen, _ := tm.IssueMCPToken("sess-pl-open", "wrossmorrow/k8s-agents")
	if rec := mcpPost(t, h, tokOpen, map[string]any{
		"jsonrpc": "2.0", "id": 7, "method": "tools/call",
		"params": map[string]any{"name": "list_sessions", "arguments": map[string]any{"repo": "wrossmorrow/k8s-agents"}},
	}); rec.Code != http.StatusOK {
		t.Fatalf("open-session derived token = %d, want 200: %s", rec.Code, rec.Body.String())
	}
}

// mcpErrStateStore injects a Get failure into the session-metadata state
// layer, standing in for a transient store/GCS outage while the
// closed-session gate looks up a derived token's session (PR #688 review).
type mcpErrStateStore struct {
	inner state.SessionStateStore
	err   error
}

func (e *mcpErrStateStore) Get(context.Context, string) (*sessions.Metadata, error) {
	return nil, e.err
}
func (e *mcpErrStateStore) List(ctx context.Context) ([]sessions.Metadata, error) {
	return e.inner.List(ctx)
}
func (e *mcpErrStateStore) Save(ctx context.Context, meta *sessions.Metadata) error {
	return e.inner.Save(ctx, meta)
}
func (e *mcpErrStateStore) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	return e.inner.Update(ctx, id, fn)
}
func (e *mcpErrStateStore) Close() error { return e.inner.Close() }

// TestMCPDerivedTokenClosedGateFailsOpenObservably pins the PR #688 review
// fix for the closed-session gate failing open: the availability call is
// kept (a live planner's MCP must not die during a store blip), but the
// gate must not be silent — a transient lookup error and an unknown
// session are each logged (distinguished from one another) when a derived
// bearer keeps authenticating.
func TestMCPDerivedTokenClosedGateFailsOpenObservably(t *testing.T) {
	// Not parallel: log.SetOutput redirects the process-global stdlib log.
	const signKeyStr = "mcp-closed-gate-fail-open-test-signing-key"
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mem := newMemSessionState()
	signKey := []byte(signKeyStr)
	tm, err := hub.NewTokenManagerWithSigningKey(signKey)
	if err != nil {
		t.Fatal(err)
	}

	newServer := func(stateStore state.SessionStateStore) *hub.Server {
		return hub.NewServer(hub.Config{
			Store:           store,
			StateStore:      stateStore,
			Spawner:         &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
			TokenSigningKey: signKey,
		})
	}

	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(oldLog)

	// 1. Transient store failure on the gate lookup: the bearer still
	// authenticates (fail open), but the lookup failure is logged.
	boom := errors.New("simulated store outage")
	srvErr := newServer(&mcpErrStateStore{inner: mem, err: boom})
	tokTransient, ok := tm.IssueMCPToken("sess-transient", "wrossmorrow/k8s-agents")
	if !ok {
		t.Fatal("IssueMCPToken refused in signing-key mode")
	}
	if rec := mcpPost(t, srvErr.Routes(), tokTransient, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}); rec.Code != http.StatusOK {
		t.Fatalf("derived token during store outage = %d, want 200 (fail open): %s", rec.Code, rec.Body.String())
	}
	out := logBuf.String()
	if !strings.Contains(out, "sess-transient") || !strings.Contains(out, "metadata lookup failed") || !strings.Contains(out, boom.Error()) {
		t.Fatalf("transient gate-lookup failure was not logged observably: %q", out)
	}

	// 2. Unknown session (sessions.ErrNotFound): the bearer still
	// authenticates, and the log distinguishes this from the transient case.
	logBuf.Reset()
	srvOK := newServer(mem)
	tokUnknown, _ := tm.IssueMCPToken("sess-never-seen", "wrossmorrow/k8s-agents")
	if rec := mcpPost(t, srvOK.Routes(), tokUnknown, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "ping"}); rec.Code != http.StatusOK {
		t.Fatalf("derived token for unknown session = %d, want 200 (fail open): %s", rec.Code, rec.Body.String())
	}
	out = logBuf.String()
	if !strings.Contains(out, "sess-never-seen") || !strings.Contains(out, "unknown session") {
		t.Fatalf("unknown-session gate miss was not logged observably: %q", out)
	}
	if strings.Contains(out, "metadata lookup failed") {
		t.Fatalf("ErrNotFound must not be reported as a lookup failure: %q", out)
	}
}

// TestMCPGetSessionProgressJobs pins the JobStore enrichment of
// get_session_progress (issue #795, Phase 2.1): the response carries the
// hub-owned job rows for the caller session's RunID (kind, status, 1-based
// attempt, conclusion, summary, error — attempt-ascending across re-runs), both
// through the task-stamped caller path (run-scoped ListJobsByRun unioned
// with ListJobsByTask) and the run-scoped path for untasked callers, while
// rows from other runs/tasks/repos stay out. Unstamped earlier attempts of
// a task-stamped run resolve via the run-scoped query. Fail-open: no
// JobStore, no run id, or no matching rows omit the jobs key.
func TestMCPGetSessionProgressJobs(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	const (
		tokRepoA = "mcp_progress_jobs_token_secret"
		repoA    = "wrossmorrow/github-agent-runner"
	)
	ctx := context.Background()
	jobs := state.NewMemoryJobStore()
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	if err := tasks.CreateTask(ctx, &state.Task{
		ID: "t-prog-jobs", Repo: repoA, Title: "Jobs task", Status: state.TaskStatusSolving,
	}); err != nil {
		t.Fatal(err)
	}

	seed := func(meta sessions.Metadata) {
		b, _ := json.Marshal(meta)
		_ = store.Put(ctx, sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType)
	}
	// Task-stamped caller: RunID 9001, task t-prog-jobs.
	seed(sessions.Metadata{
		SessionID: "sess-jobs-task", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{900},
		RunID: "9001", TaskID: "t-prog-jobs",
	})
	// Repo-window caller: no task stamp, RunID 9100.
	seed(sessions.Metadata{
		SessionID: "sess-jobs-run", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{901},
		RunID: "9100",
	})
	// Task-stamped caller with 12 attempts of run 9500 (cap exercise).
	seed(sessions.Metadata{
		SessionID: "sess-jobs-cap", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{903},
		RunID: "9500", TaskID: "t-prog-jobs",
	})
	// Task-stamped caller whose earlier attempts carry NO task stamp (only
	// the latest attempt is stamped, as in archive enrichment): the
	// run-scoped ListJobsByRun must still resolve every attempt.
	seed(sessions.Metadata{
		SessionID: "sess-jobs-drift", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{905},
		RunID: "9200", TaskID: "t-prog-jobs",
	})
	// Repo-window caller whose run row is older than 100 newer repo rows
	// (busy-repo window exercise).
	seed(sessions.Metadata{
		SessionID: "sess-jobs-old", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{904},
		RunID: "9600",
	})
	// Runless caller: fail-open (no jobs key).
	seed(sessions.Metadata{
		SessionID: "sess-jobs-none", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{902},
	})

	seedJob := func(taskID, runID string, attempt int, kind state.JobKind, status state.JobStatus, conclusion, summary, errMsg string) {
		if _, err := jobs.CreateJob(ctx, &state.Job{
			Repo: repoA, TaskID: taskID, Kind: kind, Status: status,
			Conclusion: conclusion, Summary: summary, Error: errMsg,
			ExternalRef: &state.JobExternalRef{
				Provider: "github_actions", RunID: runID, Attempt: attempt,
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Attempt 2 seeded first: the response must still sort attempt-ascending.
	seedJob("t-prog-jobs", "9001", 2, state.JobKindSolve, state.JobStatusSucceeded, "success", "flake recovered", "")
	seedJob("t-prog-jobs", "9001", 1, state.JobKindSolve, state.JobStatusFailed, "failure", "flaked", "exit status 137: OOM")
	// A different run of the same task must not appear in the session's history.
	seedJob("t-prog-jobs", "9002", 1, state.JobKindReview, state.JobStatusRunning, "", "", "")
	// The repo-window caller's row (no task stamp).
	seedJob("", "9100", 1, state.JobKindFix, state.JobStatusFailed, "failure", "compile error", "")
	// 12 attempts of run 9500 (task-stamped cap exercise): the response cap
	// must keep the NEWEST 10 attempts.
	seedJobWith := func(createdAt time.Time, taskID, runID string, attempt int, kind state.JobKind, status state.JobStatus, conclusion, summary, errMsg string) {
		if _, err := jobs.CreateJob(ctx, &state.Job{
			Repo: repoA, TaskID: taskID, Kind: kind, Status: status,
			Conclusion: conclusion, Summary: summary, Error: errMsg, CreatedAt: createdAt, UpdatedAt: createdAt,
			ExternalRef: &state.JobExternalRef{
				Provider: "github_actions", RunID: runID, Attempt: attempt,
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Unstamped earlier attempts of run 9200: attempts 1-2 keep task_id
	// empty; only the latest attempt carries the task stamp.
	seedJob("", "9200", 1, state.JobKindSolve, state.JobStatusFailed, "failure", "unstamped flake", "")
	seedJob("", "9200", 2, state.JobKindSolve, state.JobStatusFailed, "failure", "unstamped flake 2", "")
	seedJob("t-prog-jobs", "9200", 3, state.JobKindSolve, state.JobStatusSucceeded, "success", "stamped recovery", "")
	capBase := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for attempt := 1; attempt <= 12; attempt++ {
		seedJobWith(capBase.Add(time.Duration(attempt)*time.Minute), "t-prog-jobs", "9500", attempt, state.JobKindSolve, state.JobStatusSucceeded, "success", fmt.Sprintf("attempt %d", attempt), "")
	}
	// 100 newer filler rows of another run, plus the old caller's row
	// (created earlier): a newest-100 repo window would miss the old row.
	fillerBase := capBase.Add(time.Hour)
	for attempt := 1; attempt <= 100; attempt++ {
		seedJobWith(fillerBase.Add(time.Duration(attempt)*time.Second), "", "9700", attempt, state.JobKindCI, state.JobStatusSucceeded, "success", "filler", "")
	}
	seedJobWith(capBase, "", "9600", 1, state.JobKindFix, state.JobStatusSucceeded, "success", "old but mine", "")

	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		Jobs:    jobs,
		Tasks:   tasks,
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: tokRepoA, Repos: []string{repoA}},
		},
	})
	h := srv.Routes()
	call := func(id int, sessionID string) (string, bool) {
		rec := mcpPost(t, h, tokRepoA, map[string]any{
			"jsonrpc": "2.0", "id": id, "method": "tools/call",
			"params": map[string]any{"name": "get_session_progress", "arguments": map[string]any{"session_id": sessionID}},
		})
		return decodeMCPToolText(t, rec)
	}

	var resp struct {
		Jobs []struct {
			Kind       string `json:"kind"`
			Status     string `json:"status"`
			Attempt    int    `json:"attempt"`
			Conclusion string `json:"conclusion"`
			Summary    string `json:"summary"`
			Error      string `json:"error"`
		} `json:"jobs"`
	}

	// Task-stamped path: both attempts of run 9001, attempt-ascending, and
	// nothing from other runs or tasks.
	txt, isErr := call(1, "sess-jobs-task")
	if isErr {
		t.Fatalf("get_session_progress (task-stamped) unexpected error: %s", txt)
	}
	resp.Jobs = nil
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal task-stamped progress: %v; text=%s", err, txt)
	}
	if len(resp.Jobs) != 2 {
		t.Fatalf("task-stamped jobs = %+v, want the 2 attempts of run 9001", resp.Jobs)
	}
	if resp.Jobs[0].Attempt != 1 || resp.Jobs[0].Status != "failed" || resp.Jobs[0].Conclusion != "failure" || resp.Jobs[0].Summary != "flaked" || resp.Jobs[0].Error != "exit status 137: OOM" {
		t.Errorf("attempt 1 row = %+v", resp.Jobs[0])
	}
	if resp.Jobs[1].Attempt != 2 || resp.Jobs[1].Status != "succeeded" || resp.Jobs[1].Conclusion != "success" || resp.Jobs[1].Error != "" {
		t.Errorf("attempt 2 row = %+v", resp.Jobs[1])
	}
	if strings.Contains(txt, "9002") || strings.Contains(txt, "compile error") {
		t.Fatalf("rows from other runs/tasks leaked: %s", txt)
	}

	// Task-stamped path with unstamped earlier attempts: every attempt of
	// run 9200 must resolve (ListJobsByRun covers the attempts that never
	// got a task_id stamp), attempt-ascending.
	txt, isErr = call(7, "sess-jobs-drift")
	if isErr {
		t.Fatalf("get_session_progress (task-stamped, unstamped attempts) unexpected error: %s", txt)
	}
	resp.Jobs = nil
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal drift progress: %v; text=%s", err, txt)
	}
	if len(resp.Jobs) != 3 {
		t.Fatalf("drift jobs = %+v, want all 3 attempts of run 9200 including the unstamped ones", resp.Jobs)
	}
	if resp.Jobs[0].Attempt != 1 || resp.Jobs[0].Summary != "unstamped flake" ||
		resp.Jobs[1].Attempt != 2 || resp.Jobs[2].Attempt != 3 || resp.Jobs[2].Summary != "stamped recovery" {
		t.Errorf("drift jobs = %+v, want attempts 1..3 ascending", resp.Jobs)
	}

	// Repo-window path (no task stamp): the session's run row appears.
	txt, isErr = call(2, "sess-jobs-run")
	if isErr {
		t.Fatalf("get_session_progress (repo-window) unexpected error: %s", txt)
	}
	resp.Jobs = nil
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal repo-window progress: %v; text=%s", err, txt)
	}
	if len(resp.Jobs) != 1 || resp.Jobs[0].Kind != "fix" || resp.Jobs[0].Attempt != 1 {
		t.Fatalf("repo-window jobs = %+v, want the single attempt of run 9100", resp.Jobs)
	}

	// Busy-repo window: the old row (older than 100 newer repo rows) must
	// still resolve — the run-scoped query has no scan window to fall out
	// of.
	txt, isErr = call(5, "sess-jobs-old")
	if isErr {
		t.Fatalf("get_session_progress (busy repo) unexpected error: %s", txt)
	}
	resp.Jobs = nil
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal busy-repo progress: %v; text=%s", err, txt)
	}
	if len(resp.Jobs) != 1 || resp.Jobs[0].Summary != "old but mine" || resp.Jobs[0].Attempt != 1 {
		t.Fatalf("busy-repo jobs = %+v, want the old attempt of run 9600 beyond a newest-100 window", resp.Jobs)
	}

	// Cap: 12 attempts of run 9500 truncate to the NEWEST 10 (attempts
	// 3..12), keeping the rows that carry the current status/conclusion.
	txt, isErr = call(6, "sess-jobs-cap")
	if isErr {
		t.Fatalf("get_session_progress (cap) unexpected error: %s", txt)
	}
	resp.Jobs = nil
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal cap progress: %v; text=%s", err, txt)
	}
	if len(resp.Jobs) != 10 || resp.Jobs[0].Attempt != 3 || resp.Jobs[0].Summary != "attempt 3" || resp.Jobs[9].Attempt != 12 || resp.Jobs[9].Summary != "attempt 12" {
		t.Fatalf("capped jobs = %+v, want attempts 3..12 (keep newest)", resp.Jobs)
	}

	// Fail-open: runless session and unconfigured JobStore omit the key.
	txt, isErr = call(3, "sess-jobs-none")
	if isErr {
		t.Fatalf("get_session_progress (runless) unexpected error: %s", txt)
	}
	if strings.Contains(txt, `"jobs"`) {
		t.Fatalf("runless session must omit jobs: %s", txt)
	}
	srvNoJobs := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: tokRepoA, Repos: []string{repoA}},
		},
	})
	txt, isErr = decodeMCPToolText(t, mcpPost(t, srvNoJobs.Routes(), tokRepoA, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "get_session_progress", "arguments": map[string]any{"session_id": "sess-jobs-task"}},
	}))
	if isErr {
		t.Fatalf("get_session_progress (no job store) unexpected error: %s", txt)
	}
	if strings.Contains(txt, `"jobs"`) {
		t.Fatalf("unconfigured JobStore must omit jobs: %s", txt)
	}
}

// TestMCPGetSessionProgressJobsTrimToFit pins the jobs trim-to-fit
// invariant of the envelope trim loop: jobRows is attempt-ascending, and
// overflow trimming must drop from the FRONT (oldest attempt first) so the
// highest attempt — the row carrying the current status/conclusion — is
// the last one standing, never the first casualty.
func TestMCPGetSessionProgressJobsTrimToFit(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	const (
		tokRepo = "mcp_progress_jobs_trim_token_secret"
		repoA   = "wrossmorrow/jobs-trim"
	)
	ctx := context.Background()
	jobs := state.NewMemoryJobStore()
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	if err := tasks.CreateTask(ctx, &state.Task{
		ID: "t-trim", Repo: repoA, Title: "Trim task", Status: state.TaskStatusSolving,
	}); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(sessions.Metadata{
		SessionID: "sess-jobs-trim", SessionKind: sessions.KindWriteBranch,
		Status: sessions.StatusClosed, Repo: repoA, IssueNumbers: []int{905},
		RunID: "9900", TaskID: "t-trim",
	})
	if err := store.Put(ctx, sessions.MetadataKey("sess-jobs-trim"), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	// 10 attempts of run 9900 with oversized summaries so the response
	// exceeds the envelope cap and the trim loop must shed job rows.
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for attempt := 1; attempt <= 10; attempt++ {
		if _, err := jobs.CreateJob(ctx, &state.Job{
			Repo: repoA, TaskID: "t-trim", Kind: state.JobKindSolve, Status: state.JobStatusSucceeded,
			Conclusion: "success", Summary: strings.Repeat("x", 4096),
			CreatedAt: base.Add(time.Duration(attempt) * time.Minute),
			UpdatedAt: base.Add(time.Duration(attempt) * time.Minute),
			ExternalRef: &state.JobExternalRef{
				Provider: "github_actions", RunID: "9900", Attempt: attempt,
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		Jobs:    jobs,
		Tasks:   tasks,
		MCPTokens: []hub.MCPToken{
			{ID: "trim-ro", Token: tokRepo, Repos: []string{repoA}},
		},
	})
	rec := mcpPost(t, srv.Routes(), tokRepo, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": "get_session_progress", "arguments": map[string]any{"session_id": "sess-jobs-trim"}},
	})
	txt, isErr := decodeMCPToolText(t, rec)
	if isErr {
		t.Fatalf("get_session_progress (trim) unexpected error: %s", txt)
	}
	var resp struct {
		Items []map[string]any `json:"items"`
		Jobs  []struct {
			Attempt int    `json:"attempt"`
			Summary string `json:"summary"`
		} `json:"jobs"`
	}
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal trim progress: %v; text=%s", err, txt)
	}
	if len(resp.Jobs) == 0 {
		t.Fatalf("trim shed every job row; response must degrade to fitting rows: %s", txt)
	}
	if resp.Jobs[0].Attempt == 1 {
		t.Errorf("trim dropped from the back: oldest attempt 1 survived while newer attempts were shed: %+v", resp.Jobs)
	}
	last := resp.Jobs[len(resp.Jobs)-1]
	if last.Attempt != 10 {
		t.Errorf("highest attempt 10 must survive trimming, got last attempt = %d", last.Attempt)
	}
	if len(resp.Jobs) == 10 {
		t.Fatalf("oversized summaries (40KB of job rows) should force at least one trim under the envelope cap")
	}
}

// TestMCPGetReleaseStatus pins the read-only get_release_status tool
// (issue #849): registered with read-only annotations, fail-closed on
// cross-repo requests, hub-owned-state-only shaping (jobs from the
// JobStore filtered to release/deploy/ci kinds and an optional RFC3339
// since cutoff; deployments from the DeploymentStore matched on Tag or
// Version with the live workload overlay; latest_tag omitted when the tag
// source is unconfigured), and fail-open omission of the jobs/deployments
// keys when their stores are nil.
func TestMCPGetReleaseStatus(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	const (
		tokRepo = "mcp_release_status_token_secret"
		repoA   = "wrossmorrow/release-status"
	)
	ctx := context.Background()
	jobs := state.NewMemoryJobStore()
	deps, err := state.NewFileDeploymentStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	seedJob := func(runID string, kind state.JobKind, status state.JobStatus, createdAt time.Time, workflow, ref string) {
		if _, err := jobs.CreateJob(ctx, &state.Job{
			Repo: repoA, Kind: kind, Status: status, Conclusion: "success",
			CreatedAt: createdAt, UpdatedAt: createdAt, StartedAt: &createdAt,
			ExternalRef: &state.JobExternalRef{
				Provider: "github_actions", RunID: runID, Attempt: 2,
				Workflow: workflow, URL: "https://github.com/runs/" + runID,
				Ref: ref,
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	seedJob("8001", state.JobKindRelease, state.JobStatusSucceeded, base.Add(2*time.Hour), ".github/workflows/release.yml", "v1.2.3")
	// Branch-triggered row: Ref carries the branch, so it is not tag-matched.
	seedJob("8002", state.JobKindCI, state.JobStatusSucceeded, base.Add(time.Hour), ".github/workflows/ci.yml", "main")
	// Before the since cutoff below: excluded when since is given.
	seedJob("8003", state.JobKindDeploy, state.JobStatusSucceeded, base.Add(10*time.Minute), ".github/workflows/deploy.yml", "v1.2.3")
	// Non-release kind: never reported.
	seedJob("8004", state.JobKindSolve, state.JobStatusSucceeded, base.Add(3*time.Hour), ".github/workflows/agent-solve-issue.yml", "main")

	seedDeployment := func(tag, version, environment, status string) {
		doc, _ := json.Marshal(hub.DeploymentRecord{
			Repo: repoA, Tag: tag, Version: version, Environment: environment,
			Status: status, RunURL: "https://github.com/runs/deploy-" + environment,
			UpdatedAt: base.Add(time.Hour).Format(time.RFC3339),
		})
		if err := deps.Save(ctx, repoA, tag, environment, doc); err != nil {
			t.Fatal(err)
		}
	}
	seedDeployment("v1.2.3", "", "prod", hub.DeploymentStatusVerified)
	// Matched by Version rather than Tag.
	seedDeployment("v1.3.0", "v1.2.3", "staging", hub.DeploymentStatusVerified)
	// Neither Tag nor Version matches the requested tag: excluded.
	seedDeployment("v9.9.9", "", "prod", hub.DeploymentStatusFailed)

	srv := hub.NewServer(hub.Config{
		Store:           store,
		Spawner:         spawner,
		Jobs:            jobs,
		DeploymentStore: deps,
		WorkloadSource: fakeWorkloadSource{workloads: []hub.WorkloadStatus{
			{
				Repo: repoA, Environment: "prod", Namespace: "apps", Kind: "deployment", Name: "release-status",
				RunningVersion: "v1.2.3", Health: hub.WorkloadHealthHealthy,
				ReadyReplicas: 2, DesiredReplicas: 2, ObservedAt: base.Add(3 * time.Hour).Format(time.RFC3339),
			},
		}},
		MCPTokens: []hub.MCPToken{
			{ID: "release-ro", Token: tokRepo, Repos: []string{repoA}},
		},
	})
	h := srv.Routes()
	call := func(id int, args map[string]any) (string, bool) {
		rec := mcpPost(t, h, tokRepo, map[string]any{
			"jsonrpc": "2.0", "id": id, "method": "tools/call",
			"params": map[string]any{"name": "get_release_status", "arguments": args},
		})
		return decodeMCPToolText(t, rec)
	}

	// 1. Registered in tools/list with a read-only annotation.
	recTools := mcpPost(t, h, tokRepo, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
	if recTools.Code != http.StatusOK {
		t.Fatalf("tools/list = %d: %s", recTools.Code, recTools.Body.String())
	}
	var tl struct {
		Result struct {
			Tools []struct {
				Name        string `json:"name"`
				Annotations struct {
					ReadOnlyHint bool `json:"readOnlyHint"`
				} `json:"annotations"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(recTools.Body.Bytes(), &tl); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	registered := false
	for _, tool := range tl.Result.Tools {
		if tool.Name == "get_release_status" {
			registered = true
			if !tool.Annotations.ReadOnlyHint {
				t.Fatal("get_release_status missing readOnlyHint annotation")
			}
		}
	}
	if !registered {
		t.Fatal("get_release_status not registered in tools/list")
	}

	// 2. Cross-repo request fails closed.
	txt, isErr := call(2, map[string]any{"repo": "wrossmorrow/someone-else", "tag": "v1.2.3"})
	if !isErr || !strings.Contains(txt, "access denied") {
		t.Fatalf("cross-repo get_release_status = (isErr=%v, text=%s), want a fail-closed error", isErr, txt)
	}

	// 3. Happy path with a since cutoff: jobs are kind+cutoff scoped (the
	// deploy row predates the cutoff, the solve row is not a release kind),
	// deployments match on Tag or Version, the prod record carries the
	// live workload overlay, and latest_tag is omitted (no task watcher).
	txt, isErr = call(3, map[string]any{
		"repo": repoA, "tag": "v1.2.3", "since": base.Add(30 * time.Minute).Format(time.RFC3339),
	})
	if isErr {
		t.Fatalf("get_release_status unexpected error: %s", txt)
	}
	var resp struct {
		Repo           string `json:"repo"`
		Tag            string `json:"tag"`
		JobsTagMatched int    `json:"jobs_tag_matched"`
		Jobs           []struct {
			Kind       string `json:"kind"`
			Workflow   string `json:"workflow"`
			Status     string `json:"status"`
			Attempt    int    `json:"attempt"`
			URL        string `json:"url"`
			Ref        string `json:"ref"`
			TagMatched bool   `json:"tag_matched"`
			StartedAt  string `json:"started_at"`
		} `json:"jobs"`
		Deployments []struct {
			Tag         string `json:"tag"`
			Version     string `json:"version"`
			Environment string `json:"environment"`
			Status      string `json:"status"`
			RunURL      string `json:"run_url"`
			UpdatedAt   string `json:"updated_at"`
			Workloads   []struct {
				Namespace       string `json:"namespace"`
				Kind            string `json:"kind"`
				Name            string `json:"name"`
				Health          string `json:"health"`
				ReadyReplicas   int32  `json:"ready_replicas"`
				DesiredReplicas int32  `json:"desired_replicas"`
			} `json:"workloads"`
		} `json:"deployments"`
		LatestTag string `json:"latest_tag"`
	}
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal get_release_status: %v; text=%s", err, txt)
	}
	if resp.Repo != repoA || resp.Tag != "v1.2.3" {
		t.Fatalf("unexpected echo of repo/tag: %s", txt)
	}
	if len(resp.Jobs) != 2 {
		t.Fatalf("want 2 job rows (release + ci; deploy pre-cutoff, solve wrong kind), got %d: %s", len(resp.Jobs), txt)
	}
	for _, j := range resp.Jobs {
		if j.Workflow == "" || j.Status == "" || j.Attempt != 2 || j.URL == "" || j.StartedAt == "" {
			t.Errorf("job row missing projected field: %+v", j)
		}
		// Tag attribution (issue #927): only the release row carries the
		// requested tag as its git ref; the branch-triggered ci row does not.
		switch j.Kind {
		case "release":
			if j.Ref != "v1.2.3" || !j.TagMatched {
				t.Errorf("tag-triggered release row must be tag_matched with ref v1.2.3: %+v", j)
			}
		case "ci":
			if j.Ref != "main" || j.TagMatched {
				t.Errorf("branch-triggered ci row must not be tag_matched: %+v", j)
			}
		}
	}
	if resp.JobsTagMatched != 1 {
		t.Errorf("jobs_tag_matched = %d, want 1 (only the release row carries ref v1.2.3): %s", resp.JobsTagMatched, txt)
	}
	if len(resp.Deployments) != 2 {
		t.Fatalf("want 2 deployment records (tag match + version match), got %d: %s", len(resp.Deployments), txt)
	}
	seenProd, seenVersion := false, false
	for _, d := range resp.Deployments {
		if d.Status != hub.DeploymentStatusVerified || d.RunURL == "" || d.UpdatedAt == "" {
			t.Errorf("deployment record missing projected field: %+v", d)
		}
		switch d.Environment {
		case "prod":
			seenProd = true
			if d.Tag != "v1.2.3" {
				t.Errorf("prod record tag = %q, want v1.2.3", d.Tag)
			}
			if len(d.Workloads) != 1 || d.Workloads[0].Namespace != "apps" ||
				d.Workloads[0].Kind != "deployment" || d.Workloads[0].Name != "release-status" ||
				d.Workloads[0].Health != hub.WorkloadHealthHealthy ||
				d.Workloads[0].ReadyReplicas != 2 || d.Workloads[0].DesiredReplicas != 2 {
				t.Errorf("prod record missing the live workload overlay: %+v", d)
			}
		case "staging":
			seenVersion = true
			if d.Version != "v1.2.3" {
				t.Errorf("version-match record version = %q, want v1.2.3", d.Version)
			}
			if len(d.Workloads) != 0 {
				t.Errorf("staging record must not carry the prod workload overlay: %+v", d)
			}
		default:
			t.Errorf("unexpected deployment environment %q in response: %s", d.Environment, txt)
		}
	}
	if !seenProd || !seenVersion {
		t.Fatalf("missing expected deployment records: %+v", resp.Deployments)
	}
	if resp.LatestTag != "" {
		t.Errorf("latest_tag must be omitted when the tag source is unconfigured, got %q", resp.LatestTag)
	}

	// 4. Without since, the pre-cutoff deploy row is included.
	txt, isErr = call(4, map[string]any{"repo": repoA, "tag": "v1.2.3"})
	if isErr {
		t.Fatalf("get_release_status (no since) unexpected error: %s", txt)
	}
	var noSince struct {
		Jobs []struct {
			Kind string `json:"kind"`
		} `json:"jobs"`
	}
	if err := json.Unmarshal([]byte(txt), &noSince); err != nil {
		t.Fatalf("unmarshal get_release_status (no since): %v; text=%s", err, txt)
	}
	if len(noSince.Jobs) != 3 {
		t.Fatalf("want 3 job rows without since (deploy now included), got %d: %s", len(noSince.Jobs), txt)
	}

	// 5. Invalid since is rejected.
	_, isErr = call(5, map[string]any{"repo": repoA, "tag": "v1.2.3", "since": "not-an-rfc3339"})
	if !isErr {
		t.Fatal("invalid since must fail closed")
	}

	// 6. Busy-repo starvation guard (review feedback on #851): the kind
	// filter applies BEFORE the row limit, so release rows must still be
	// reported when the repo's newest rows are all non-release kinds (the
	// old ListJobsByRepo-then-filter path dropped them from the window on a
	// repo busy enough to push them past the newest-limit rows).
	for i := 0; i < 30; i++ {
		seedJob(fmt.Sprintf("81%02d", i), state.JobKindSolve, state.JobStatusSucceeded,
			base.Add(6*time.Hour), ".github/workflows/agent-solve-issue.yml", "main")
	}
	txt, isErr = call(6, map[string]any{"repo": repoA, "tag": "v1.2.3"})
	if isErr {
		t.Fatalf("get_release_status (busy repo) unexpected error: %s", txt)
	}
	var busy struct {
		Jobs []struct {
			Kind string `json:"kind"`
		} `json:"jobs"`
	}
	if err := json.Unmarshal([]byte(txt), &busy); err != nil {
		t.Fatalf("unmarshal get_release_status (busy repo): %v; text=%s", err, txt)
	}
	if len(busy.Jobs) != 3 {
		t.Fatalf("busy repo must still report the release/ci/deploy rows, got %d job rows: %s", len(busy.Jobs), txt)
	}
	kindsSeen := map[string]bool{}
	for _, j := range busy.Jobs {
		kindsSeen[j.Kind] = true
	}
	for _, want := range []string{"release", "deploy", "ci"} {
		if !kindsSeen[want] {
			t.Errorf("busy repo response missing %s job row: %s", want, txt)
		}
	}
	if kindsSeen["solve"] {
		t.Errorf("busy repo response must not report solve rows: %s", txt)
	}
}

// TestMCPGetReleaseStatusNilStoresFailOpen pins the fail-open omission of
// the jobs/deployments/latest_tag keys when the JobStore and
// DeploymentStore are unconfigured (issue #849): the tool still answers
// with the repo/tag echo instead of erroring.
func TestMCPGetReleaseStatusNilStoresFailOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	const (
		tokRepo = "mcp_release_status_nils_token_secret"
		repoA   = "wrossmorrow/release-status-nil"
	)
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		MCPTokens: []hub.MCPToken{
			{ID: "release-ro-nil", Token: tokRepo, Repos: []string{repoA}},
		},
	})
	txt, isErr := decodeMCPToolText(t, mcpPost(t, srv.Routes(), tokRepo, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{
			"name":      "get_release_status",
			"arguments": map[string]any{"repo": repoA, "tag": "v0.0.1"},
		},
	}))
	if isErr {
		t.Fatalf("get_release_status with nil stores unexpected error: %s", txt)
	}
	var resp map[string]any
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal get_release_status: %v; text=%s", err, txt)
	}
	for _, key := range []string{"jobs", "deployments", "latest_tag"} {
		if _, ok := resp[key]; ok {
			t.Errorf("%s key must be omitted fail-open when its store is nil: %s", key, txt)
		}
	}
	if resp["repo"] != repoA || resp["tag"] != "v0.0.1" {
		t.Errorf("unexpected response shape: %s", txt)
	}
}

// TestMCPGetReleaseStatusTrimToFit pins the trim-to-fit pass of
// get_release_status (review feedback on #851): oversized job
// summary/error rows are capped per row (mcpMaxSummaryField), and when
// the aggregate still crosses the 16KB envelope cap the response sheds
// trailing deployment rows then trailing job rows with
// deployments_truncated/jobs_truncated flags instead of hard-erroring
// (get_session_progress precedent).
func TestMCPGetReleaseStatusTrimToFit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("job summary and error are capped per row", func(t *testing.T) {
		t.Parallel()
		store := newStore(t)
		spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
		const (
			tokRepo = "mcp_release_status_jobcap_token_secret"
			repoA   = "wrossmorrow/release-status-jobcap"
		)
		jobs := state.NewMemoryJobStore()
		base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		if _, err := jobs.CreateJob(ctx, &state.Job{
			Repo: repoA, Kind: state.JobKindRelease, Status: state.JobStatusSucceeded,
			Conclusion: "success", CreatedAt: base, UpdatedAt: base,
			Summary: strings.Repeat("y", 8192), Error: strings.Repeat("e", 8192),
		}); err != nil {
			t.Fatal(err)
		}
		srv := hub.NewServer(hub.Config{
			Store: store, Spawner: spawner, Jobs: jobs,
			MCPTokens: []hub.MCPToken{{ID: "jobcap-ro", Token: tokRepo, Repos: []string{repoA}}},
		})
		txt, isErr := decodeMCPToolText(t, mcpPost(t, srv.Routes(), tokRepo, map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{
				"name":      "get_release_status",
				"arguments": map[string]any{"repo": repoA, "tag": "v1.0.0"},
			},
		}))
		if isErr {
			t.Fatalf("get_release_status (job cap) unexpected error: %s", txt)
		}
		var resp struct {
			Jobs []struct {
				Summary string `json:"summary"`
				Error   string `json:"error"`
			} `json:"jobs"`
		}
		if err := json.Unmarshal([]byte(txt), &resp); err != nil {
			t.Fatalf("unmarshal get_release_status (job cap): %v; text=%s", err, txt)
		}
		if len(resp.Jobs) != 1 {
			t.Fatalf("want 1 job row, got %d: %s", len(resp.Jobs), txt)
		}
		// truncateUTF8 caps at mcpMaxSummaryField (2048) plus the ellipsis (3 bytes).
		for name, field := range map[string]string{"summary": resp.Jobs[0].Summary, "error": resp.Jobs[0].Error} {
			if len(field) > 2048+3 {
				t.Errorf("job %s not capped per row: %d bytes", name, len(field))
			}
			if !strings.HasSuffix(field, "…") {
				t.Errorf("job %s not truncated (no ellipsis suffix): %d bytes", name, len(field))
			}
		}
	})

	t.Run("deployments and jobs shed trailing rows instead of hard-erroring", func(t *testing.T) {
		t.Parallel()
		store := newStore(t)
		spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
		const (
			tokRepo = "mcp_release_status_trim_token_secret"
			repoA   = "wrossmorrow/release-status-trim"
		)
		jobs := state.NewMemoryJobStore()
		deps, err := state.NewFileDeploymentStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		// 8 deployments matching the tag with ~2KB run URLs: the aggregate
		// crosses the 16KB cap, so the trim loop must shed trailing rows.
		for i := 0; i < 8; i++ {
			env := fmt.Sprintf("env%d", i)
			doc, _ := json.Marshal(hub.DeploymentRecord{
				Repo: repoA, Tag: "v1.0.0", Environment: env, Status: hub.DeploymentStatusVerified,
				RunURL:    "https://github.com/runs/" + env + "/" + strings.Repeat("r", 2048),
				UpdatedAt: base.Format(time.RFC3339),
			})
			if err := deps.Save(ctx, repoA, "v1.0.0", env, doc); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := jobs.CreateJob(ctx, &state.Job{
			Repo: repoA, Kind: state.JobKindRelease, Status: state.JobStatusSucceeded,
			Conclusion: "success", CreatedAt: base, UpdatedAt: base,
			Summary: strings.Repeat("s", 4096),
		}); err != nil {
			t.Fatal(err)
		}
		srv := hub.NewServer(hub.Config{
			Store: store, Spawner: spawner, Jobs: jobs, DeploymentStore: deps,
			MCPTokens: []hub.MCPToken{{ID: "trim-ro", Token: tokRepo, Repos: []string{repoA}}},
		})
		txt, isErr := decodeMCPToolText(t, mcpPost(t, srv.Routes(), tokRepo, map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{
				"name":      "get_release_status",
				"arguments": map[string]any{"repo": repoA, "tag": "v1.0.0"},
			},
		}))
		if isErr {
			t.Fatalf("get_release_status (trim) unexpected error: %s", txt)
		}
		if len(txt) > 16*1024 {
			t.Errorf("response %d bytes exceeds the 16KB envelope cap", len(txt))
		}
		var resp struct {
			Jobs                 []map[string]any `json:"jobs"`
			JobsTruncated        bool             `json:"jobs_truncated"`
			Deployments          []map[string]any `json:"deployments"`
			DeploymentsTruncated bool             `json:"deployments_truncated"`
		}
		if err := json.Unmarshal([]byte(txt), &resp); err != nil {
			t.Fatalf("unmarshal get_release_status (trim): %v; text=%s", err, txt)
		}
		if len(resp.Deployments) >= 8 && len(resp.Jobs) >= 1 ||
			!resp.DeploymentsTruncated && !resp.JobsTruncated {
			t.Fatalf("oversized payload (8x2KB deployments + 4KB job summary) must shed rows under the cap: deployments=%d jobs=%d", len(resp.Deployments), len(resp.Jobs))
		}
		if len(resp.Jobs) > 0 && len(resp.Jobs[0]["summary"].(string)) > 2048+3 {
			t.Errorf("surviving job summary not capped per row: %s", txt)
		}
	})
}
