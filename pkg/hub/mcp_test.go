package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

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

	// 3. Protocol handshake: initialize, notifications/initialized (202), tools/list (4 tools).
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
	if len(tl.Result.Tools) != 5 {
		t.Fatalf("expected 5 MCP tools, got %d", len(tl.Result.Tools))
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
