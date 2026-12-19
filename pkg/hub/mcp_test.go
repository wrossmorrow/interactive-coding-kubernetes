package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	k8stesting "k8s.io/client-go/testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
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

	// 3. Protocol handshake: initialize, notifications/initialized (202), tools/list (8 tools).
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
	if len(tl.Result.Tools) != 8 {
		t.Fatalf("expected 8 MCP tools, got %d", len(tl.Result.Tools))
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
		Status:    sessions.StatusClosed,
		Repo:      "wrossmorrow/github-agent-runner",
		PRNumber:  43,
	})
	seedMeta(sessions.Metadata{
		SessionID: "sess-b-derived",
		Status:    sessions.StatusClosed,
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
		Status:    sessions.StatusClosed,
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
}
