package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Issue #697: structured planner-draft MCP write tools (create_draft /
// update_draft / abandon_draft / list_drafts) gated to derived per-session
// planner MCP bearer tokens.

const (
	mcpDraftRepoA = "wrossmorrow/repo-a"
	mcpDraftRepoB = "wrossmorrow/repo-b"
	mcpDraftKey   = "mcp-draft-tools-test-signing-key-material"
)

func mcpDraftCall(t *testing.T, h http.Handler, token, tool string, args map[string]any) (string, bool) {
	t.Helper()
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{"name": tool, "arguments": args}})
	req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return decodeMCPToolText(t, rec)
}

type mcpDraftTaskOut struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Status      string `json:"status"`
	ExternalRef any    `json:"external_ref"`
}

func mcpDraftFromResult(t *testing.T, txt string) mcpDraftTaskOut {
	t.Helper()
	var resp struct {
		Task mcpDraftTaskOut `json:"task"`
	}
	if err := json.Unmarshal([]byte(txt), &resp); err != nil {
		t.Fatalf("unmarshal draft result %q: %v", txt, err)
	}
	if resp.Task.ID == "" {
		t.Fatalf("draft result has no task id: %q", txt)
	}
	return resp.Task
}

const mcpDraftBody = "## Problem\nSomething is broken.\n\n## Requested Changes\nFix it.\n\n## Verification\njust check\n"

func TestMCPSessionPlannerDraftToolLifecycle(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tasks := state.NewMemoryTaskStore()
	signKey := []byte(mcpDraftKey)
	tm, err := hub.NewTokenManagerWithSigningKey(signKey)
	if err != nil {
		t.Fatal(err)
	}
	const tokStatic = "mcp_static_token_draft_lifecycle_test"
	srv := hub.NewServer(hub.Config{
		Store:           store,
		Spawner:         &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		TokenSigningKey: signKey,
		Tasks:           tasks,
		MCPTokens:       []hub.MCPToken{{ID: "static-multi", Token: tokStatic, Repos: []string{mcpDraftRepoA, mcpDraftRepoB}}},
	})
	ctx := context.Background()
	seed := func(meta sessions.Metadata) {
		b, _ := json.Marshal(meta)
		_ = store.Put(ctx, sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType)
	}
	seed(sessions.Metadata{SessionID: "sess-pl-a", SessionKind: sessions.KindPlanner, Status: sessions.StatusActive, Repo: mcpDraftRepoA})
	seed(sessions.Metadata{SessionID: "sess-pl-b", SessionKind: sessions.KindPlanner, Status: sessions.StatusActive, Repo: mcpDraftRepoA})

	h := srv.Routes()
	tokA, ok := tm.IssueMCPToken("sess-pl-a", mcpDraftRepoA)
	if !ok {
		t.Fatal("IssueMCPToken declined")
	}

	// 1. Tool visibility: the derived per-session token lists the four draft
	// write tools; the static multi-repo token stays read-only and never
	// sees them (planner.md instructs "only use tools your session lists").
	listTools := func(token string) []string {
		rec := mcpPost(t, h, token, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
		if rec.Code != http.StatusOK {
			t.Fatalf("tools/list = %d: %s", rec.Code, rec.Body.String())
		}
		var tl struct {
			Result struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"tools"`
			} `json:"result"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &tl); err != nil {
			t.Fatalf("unmarshal tools/list: %v", err)
		}
		out := make([]string, 0, len(tl.Result.Tools))
		for _, tool := range tl.Result.Tools {
			out = append(out, tool.Name)
		}
		return out
	}
	hasTool := func(tools []string, name string) bool {
		for _, n := range tools {
			if n == name {
				return true
			}
		}
		return false
	}
	for _, name := range []string{"create_draft", "update_draft", "abandon_draft", "list_drafts"} {
		if !hasTool(listTools(tokA), name) {
			t.Fatalf("derived per-session token tools/list is missing %q", name)
		}
		if hasTool(listTools(tokStatic), name) {
			t.Fatalf("static multi-repo token tools/list must not list write tool %q", name)
		}
	}

	// 2. create_draft: repo comes from the signed token claim, never from
	// arguments — a hostile "repo" argument must not re-home the task.
	txt, isErr := mcpDraftCall(t, h, tokA, "create_draft", map[string]any{
		"title": "Draft A", "body": mcpDraftBody, "repo": mcpDraftRepoB,
	})
	if isErr {
		t.Fatalf("create_draft failed: %s", txt)
	}
	taskA := mcpDraftFromResult(t, txt)
	if taskA.Status != "draft" {
		t.Fatalf("created task status = %q, want draft", taskA.Status)
	}
	if stored, err := tasks.GetTask(ctx, taskA.ID); err != nil || stored.Repo != mcpDraftRepoA || stored.PlannerSessionID != "sess-pl-a" {
		t.Fatalf("stored task = %+v, %v; want repo=%s session=sess-pl-a", stored, err, mcpDraftRepoA)
	}

	// create_draft with a dependency on the first task.
	txt, isErr = mcpDraftCall(t, h, tokA, "create_draft", map[string]any{
		"title": "Draft B", "body": mcpDraftBody, "depends_on_task_ids": []string{taskA.ID},
	})
	if isErr {
		t.Fatalf("create_draft with dependency failed: %s", txt)
	}
	taskB := mcpDraftFromResult(t, txt)

	// 3. update_draft: title and body revisions of a draft.
	txt, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": taskA.ID, "title": "Draft A (revised)"})
	if isErr {
		t.Fatalf("update_draft title failed: %s", txt)
	}
	if got := mcpDraftFromResult(t, txt); got.Title != "Draft A (revised)" {
		t.Fatalf("updated title = %q", got.Title)
	}
	newBody := "## Problem\nEven more broken.\n\n## Verification\njust check\n"
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": taskA.ID, "body": newBody}); isErr {
		t.Fatalf("update_draft body failed: %s", txt)
	}

	// 4. list_drafts: session tasks, all statuses, newest first.
	txt, isErr = mcpDraftCall(t, h, tokA, "list_drafts", map[string]any{})
	if isErr {
		t.Fatalf("list_drafts failed: %s", txt)
	}
	var listing struct {
		Tasks []mcpDraftTaskOut `json:"tasks"`
	}
	if err := json.Unmarshal([]byte(txt), &listing); err != nil {
		t.Fatalf("unmarshal list_drafts %q: %v", txt, err)
	}
	if len(listing.Tasks) != 2 {
		t.Fatalf("list_drafts = %d tasks, want 2 (%s)", len(listing.Tasks), txt)
	}
	if listing.Tasks[0].ID != taskB.ID || listing.Tasks[1].ID != taskA.ID {
		t.Fatalf("list_drafts not newest-first: %+v", listing.Tasks)
	}
	if listing.Tasks[0].ExternalRef != nil {
		t.Fatal("draft task reports an external_ref before submission")
	}
	// A foreign session never sees this session's drafts.
	tokB, ok := tm.IssueMCPToken("sess-pl-b", mcpDraftRepoA)
	if !ok {
		t.Fatal("IssueMCPToken for sess-pl-b declined")
	}
	txt, isErr = mcpDraftCall(t, h, tokB, "list_drafts", map[string]any{})
	if isErr {
		t.Fatalf("list_drafts for other session failed: %s", txt)
	}
	if strings.Contains(txt, taskA.ID) {
		t.Fatal("list_drafts leaked another session's tasks")
	}

	// 5. abandon_draft: draft → abandoned; it is terminal for edits.
	txt, isErr = mcpDraftCall(t, h, tokA, "abandon_draft", map[string]any{"task_id": taskA.ID})
	if isErr {
		t.Fatalf("abandon_draft failed: %s", txt)
	}
	if got := mcpDraftFromResult(t, txt); got.Status != "abandoned" {
		t.Fatalf("abandoned task status = %q", got.Status)
	}
	if _, isErr = mcpDraftCall(t, h, tokA, "abandon_draft", map[string]any{"task_id": taskA.ID}); !isErr {
		t.Fatal("abandon_draft accepted an already-abandoned task")
	}
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": taskA.ID, "title": "nope"}); !isErr {
		t.Fatal("update_draft edited an abandoned task")
	}
	// Tasks of other sessions answer the generic not-found/denied error.
	if _, isErr = mcpDraftCall(t, h, tokB, "abandon_draft", map[string]any{"task_id": taskA.ID}); !isErr {
		t.Fatal("abandon_draft touched another session's task")
	}
	// list_drafts still reports the abandoned task (all statuses).
	txt, _ = mcpDraftCall(t, h, tokA, "list_drafts", map[string]any{})
	if !strings.Contains(txt, `"abandoned"`) {
		t.Fatalf("list_drafts omits abandoned tasks: %s", txt)
	}
}

func TestMCPSessionPlannerDraftToolGatingAndValidation(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tasks := state.NewMemoryTaskStore()
	signKey := []byte(mcpDraftKey)
	tm, err := hub.NewTokenManagerWithSigningKey(signKey)
	if err != nil {
		t.Fatal(err)
	}
	const tokStatic = "mcp_static_token_draft_gating_test"
	srv := hub.NewServer(hub.Config{
		Store:           store,
		Spawner:         &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		TokenSigningKey: signKey,
		Tasks:           tasks,
		MCPTokens:       []hub.MCPToken{{ID: "static-multi", Token: tokStatic, Repos: []string{mcpDraftRepoA, mcpDraftRepoB}}},
	})
	ctx := context.Background()
	seed := func(meta sessions.Metadata) {
		b, _ := json.Marshal(meta)
		_ = store.Put(ctx, sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType)
	}
	seed(sessions.Metadata{SessionID: "sess-pl-a", SessionKind: sessions.KindPlanner, Status: sessions.StatusActive, Repo: mcpDraftRepoA})

	h := srv.Routes()
	tokA, _ := tm.IssueMCPToken("sess-pl-a", mcpDraftRepoA)

	// 1. Static multi-repo tokens are strictly read-only: every write tool
	// is rejected with a clear MCP error.
	for _, tool := range []string{"create_draft", "update_draft", "abandon_draft", "list_drafts"} {
		args := map[string]any{"title": "x", "body": mcpDraftBody}
		if tool == "update_draft" || tool == "abandon_draft" {
			args = map[string]any{"task_id": "does-not-matter"}
		}
		txt, isErr := mcpDraftCall(t, h, tokStatic, tool, args)
		if !isErr || !strings.Contains(txt, "read-only") {
			t.Fatalf("static token on %s = (%q, %v); want rejection mentioning read-only", tool, txt, isErr)
		}
	}

	// 2. A hub without a task store answers unavailable (fail-closed), not
	// a panic.
	noStore := hub.NewServer(hub.Config{
		Store:           store,
		Spawner:         &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		TokenSigningKey: signKey,
	})
	hNoStore := noStore.Routes()
	if txt, isErr := mcpDraftCall(t, hNoStore, tokA, "create_draft", map[string]any{"title": "x", "body": mcpDraftBody}); !isErr || !strings.Contains(txt, "unavailable") {
		t.Fatalf("create_draft without task store = (%q, %v); want unavailable", txt, isErr)
	}

	// 3. Field validation: empty title / empty body / body without the
	// required "## Problem" section are rejected on create…
	for _, bad := range []map[string]any{
		{"title": "  ", "body": mcpDraftBody},
		{"title": "ok", "body": "  "},
		{"title": "ok", "body": "no sections here at all"},
		{"title": "ok", "body": "## Problems\nwrong heading"},
	} {
		if txt, isErr := mcpDraftCall(t, h, tokA, "create_draft", bad); !isErr {
			t.Fatalf("create_draft accepted %+v: %s", bad, txt)
		}
	}

	// …and on update.
	txt, isErr := mcpDraftCall(t, h, tokA, "create_draft", map[string]any{"title": "Draft A", "body": mcpDraftBody})
	if isErr {
		t.Fatalf("create_draft baseline failed: %s", txt)
	}
	idA := mcpDraftFromResult(t, txt).ID
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idA, "title": " "}); !isErr {
		t.Fatal("update_draft accepted an empty title")
	}
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idA, "body": "no problem section"}); !isErr {
		t.Fatal("update_draft accepted a body without ## Problem")
	}
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idA}); !isErr {
		t.Fatal("update_draft accepted an empty update")
	}
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{}); !isErr {
		t.Fatal("update_draft accepted a missing task_id")
	}

	// 4. Dependency validation: cross-session and cross-repo references,
	// self-dependency, and cycles are all rejected.
	otherSession := &state.Task{Repo: mcpDraftRepoA, Title: "other", Body: mcpDraftBody, Status: state.TaskStatusDraft, PlannerSessionID: "sess-pl-other"}
	if err := tasks.CreateTask(ctx, otherSession); err != nil {
		t.Fatal(err)
	}
	otherRepo := &state.Task{Repo: mcpDraftRepoB, Title: "other-repo", Body: mcpDraftBody, Status: state.TaskStatusDraft, PlannerSessionID: "sess-pl-a"}
	if err := tasks.CreateTask(ctx, otherRepo); err != nil {
		t.Fatal(err)
	}
	crossSession, _ := json.Marshal(otherSession.ID)
	crossRepo, _ := json.Marshal(otherRepo.ID)
	for _, dep := range [][]string{
		{string(crossSession)},
		{string(crossRepo)},
		{""},
		{"nonexistent-task-id"},
	} {
		args := map[string]any{"title": "x", "body": mcpDraftBody, "depends_on_task_ids": dep}
		if txt, isErr := mcpDraftCall(t, h, tokA, "create_draft", args); !isErr {
			t.Fatalf("create_draft accepted depends_on_task_ids %s: %s", dep, txt)
		}
	}
	if _, isErr := mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idA, "depends_on_task_ids": []string{idA}}); !isErr {
		t.Fatal("update_draft accepted a self-dependency")
	}

	// Cycle: Draft B depends on Draft A, then Draft A must not be allowed
	// to depend back on Draft B.
	txt, isErr = mcpDraftCall(t, h, tokA, "create_draft", map[string]any{"title": "Draft B", "body": mcpDraftBody, "depends_on_task_ids": []string{idA}})
	if isErr {
		t.Fatalf("create_draft with dependency failed: %s", txt)
	}
	idB := mcpDraftFromResult(t, txt).ID
	txt, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idA, "depends_on_task_ids": []string{idB}})
	if !isErr || !strings.Contains(txt, "cycle") {
		t.Fatalf("update_draft did not reject a closed dependency cycle: (%q, %v)", txt, isErr)
	}

	// A diamond (W → Y and W → Z, with Y → X and Z → X) is not a cycle and
	// stays accepted, including duplicate ids in the replacement set.
	createDraft := func(title string) string {
		txt, isErr := mcpDraftCall(t, h, tokA, "create_draft", map[string]any{"title": title, "body": mcpDraftBody})
		if isErr {
			t.Fatalf("create %s failed: %s", title, txt)
		}
		return mcpDraftFromResult(t, txt).ID
	}
	idX := createDraft("Draft X")
	idY := createDraft("Draft Y")
	idZ := createDraft("Draft Z")
	idW := createDraft("Draft W")
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idW, "depends_on_task_ids": []string{idZ, idW}}); !isErr {
		t.Fatal("update_draft accepted a self-dependency on Draft W")
	}
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idY, "depends_on_task_ids": []string{idX}}); isErr {
		t.Fatalf("update_draft rejected a legitimate dependency on Draft X: %s", txt)
	}
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idZ, "depends_on_task_ids": []string{idX, idX}}); isErr {
		t.Fatalf("update_draft rejected a duplicate dep id: %s", txt)
	}
	if _, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idW, "depends_on_task_ids": []string{idY, idZ, idX, idY}}); isErr {
		t.Fatalf("update_draft rejected a legitimate diamond dependency set: %s", txt)
	}
}
