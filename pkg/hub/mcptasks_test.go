package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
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
	// Raw IDs (not json.Marshal'd — that would embed literal quotes and
	// make every case fall into the "unknown task" branch): the
	// cross-session and cross-repo cases must reach their dedicated
	// rejection branches, asserted via the error text.
	for _, tc := range []struct {
		dep  []string
		want string
	}{
		{[]string{otherSession.ID}, "another session"}, // same repo, different session
		{[]string{otherRepo.ID}, "another repo"},       // same session, different repo
		{[]string{""}, "empty task ids"},
		{[]string{"nonexistent-task-id"}, "unknown task"},
	} {
		args := map[string]any{"title": "x", "body": mcpDraftBody, "depends_on_task_ids": tc.dep}
		txt, isErr := mcpDraftCall(t, h, tokA, "create_draft", args)
		if !isErr || !strings.Contains(txt, tc.want) {
			t.Fatalf("create_draft depends_on_task_ids %s = (%q, %v); want rejection mentioning %q", tc.dep, txt, isErr, tc.want)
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

// mcpDraftBlockedUpdateStore delays the first UpdateTask call so a test can
// deterministically interleave two update_draft calls against the same
// task: the first caller has already run its pre-read (GetTask) and blocks
// inside UpdateTask while the second caller fully commits its edit.
type mcpDraftBlockedUpdateStore struct {
	state.TaskStore
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (s *mcpDraftBlockedUpdateStore) UpdateTask(ctx context.Context, id string, fn func(*state.Task) (*state.Task, error)) (*state.Task, error) {
	if s.calls.Add(1) == 1 {
		close(s.entered)
		<-s.release
	}
	return s.TaskStore.UpdateTask(ctx, id, fn)
}

// mcpDraftSetup builds a hub server with a task store and a derived
// per-session planner token for a seeded planner session.
func mcpDraftSetup(t *testing.T, tasks state.TaskStore) (http.Handler, string, context.Context) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	signKey := []byte(mcpDraftKey)
	tm, err := hub.NewTokenManagerWithSigningKey(signKey)
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:           store,
		Spawner:         &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		TokenSigningKey: signKey,
		Tasks:           tasks,
	})
	ctx := context.Background()
	meta, _ := json.Marshal(sessions.Metadata{SessionID: "sess-pl-a", SessionKind: sessions.KindPlanner, Status: sessions.StatusActive, Repo: mcpDraftRepoA})
	if err := store.Put(ctx, sessions.MetadataKey("sess-pl-a"), meta, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	tok, ok := tm.IssueMCPToken("sess-pl-a", mcpDraftRepoA)
	if !ok {
		t.Fatal("IssueMCPToken declined")
	}
	return srv.Routes(), tok, ctx
}

// Regression for the concurrent lost-update: update_draft must mutate the
// fresh row the store hands to its mutation fn, not a pre-read snapshot,
// so a second edit committing after the first caller's pre-read is not
// silently reverted.
func TestMCPSessionPlannerDraftConcurrentEditNotLost(t *testing.T) {
	t.Parallel()
	inner := state.NewMemoryTaskStore()
	tasks := &mcpDraftBlockedUpdateStore{TaskStore: inner, entered: make(chan struct{}), release: make(chan struct{})}
	h, tokA, ctx := mcpDraftSetup(t, tasks)

	txt, isErr := mcpDraftCall(t, h, tokA, "create_draft", map[string]any{"title": "Draft A", "body": mcpDraftBody})
	if isErr {
		t.Fatalf("create_draft failed: %s", txt)
	}
	idA := mcpDraftFromResult(t, txt).ID

	// Caller 1 pre-reads the task, then blocks inside UpdateTask.
	const concurrentBody = "## Problem\nBroken twice over.\n\n## Verification\njust check\n"
	type draftResult struct {
		txt   string
		isErr bool
	}
	first := make(chan draftResult, 1)
	go func() {
		txt, isErr := mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idA, "body": concurrentBody})
		first <- draftResult{txt, isErr}
	}()
	<-tasks.entered

	// Caller 2 fully commits a title edit while caller 1 waits.
	txt, isErr = mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": idA, "title": "Concurrent Title"})
	if isErr {
		t.Fatalf("update_draft title failed: %s", txt)
	}
	close(tasks.release)
	if r := <-first; r.isErr {
		t.Fatalf("first update_draft failed: %s", r.txt)
	}

	stored, err := inner.GetTask(ctx, idA)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Title != "Concurrent Title" || stored.Body != concurrentBody {
		t.Fatalf("concurrent edits lost: title=%q body=%q; want title=%q body=%q", stored.Title, stored.Body, "Concurrent Title", concurrentBody)
	}
}

// Regression for the dependency TOCTOU: two concurrent update_draft calls
// closing a cycle from opposite ends (X -> deps [Y] and Y -> deps [X]) must
// not both commit. The cycle walk and dependency replace are serialized by
// TaskStore.SetDependenciesChecked's store-level lock (a process mutex
// here; a graph-wide advisory-lock transaction under Postgres), so exactly
// one edge commits and the other call is rejected as a cycle.
func TestMCPSessionPlannerDraftConcurrentCycleRejected(t *testing.T) {
	t.Parallel()
	tasks := state.NewMemoryTaskStore()
	h, tokA, ctx := mcpDraftSetup(t, tasks)

	createDraft := func(title string) string {
		t.Helper()
		txt, isErr := mcpDraftCall(t, h, tokA, "create_draft", map[string]any{"title": title, "body": mcpDraftBody})
		if isErr {
			t.Fatalf("create %s failed: %s", title, txt)
		}
		return mcpDraftFromResult(t, txt).ID
	}
	idX := createDraft("Draft X")
	idY := createDraft("Draft Y")

	type draftResult struct {
		txt   string
		isErr bool
	}
	results := make([]draftResult, 2)
	var wg sync.WaitGroup
	for i, tc := range [][2]string{{idX, idY}, {idY, idX}} {
		wg.Add(1)
		go func(i int, task, dep string) {
			defer wg.Done()
			txt, isErr := mcpDraftCall(t, h, tokA, "update_draft", map[string]any{"task_id": task, "depends_on_task_ids": []string{dep}})
			results[i] = draftResult{txt, isErr}
		}(i, tc[0], tc[1])
	}
	wg.Wait()

	rejected := 0
	for _, r := range results {
		if r.isErr {
			rejected++
			if !strings.Contains(r.txt, "cycle") {
				t.Fatalf("concurrent dependency rejection was not a cycle error: %s", r.txt)
			}
		}
	}
	if rejected != 1 {
		t.Fatalf("exactly one concurrent edge must be rejected as a cycle, got %d errors: %+v", rejected, results)
	}
	// The winner's edge committed; the loser's did not.
	dependentsOfY, err := tasks.ListDependents(ctx, idY)
	if err != nil {
		t.Fatal(err)
	}
	dependentsOfX, err := tasks.ListDependents(ctx, idX)
	if err != nil {
		t.Fatal(err)
	}
	if len(dependentsOfY) == len(dependentsOfX) {
		t.Fatalf("committed edge set ambiguous: dependentsOfY=%d dependentsOfX=%d", len(dependentsOfY), len(dependentsOfX))
	}
}

// Issue #873 (Users & Settings Phase 4): create_draft stamps the planner
// session's Author onto the Task's CreatedBy — the resolved creator the
// session's creation path recorded (browser creates carry the proxy-headers
// principal; Slack /plan creates carry the static-map/LookupBySlack-resolved
// login). A session with no Author keeps the "" sentinel.
func TestMCPCreateDraftStampsCreatedByFromSessionAuthor(t *testing.T) {
	t.Parallel()
	tasks := state.NewMemoryTaskStore()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	signKey := []byte(mcpDraftKey)
	tm, err := hub.NewTokenManagerWithSigningKey(signKey)
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:           store,
		Spawner:         &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		TokenSigningKey: signKey,
		Tasks:           tasks,
	})
	ctx := context.Background()
	seedMeta := func(id, author string) {
		t.Helper()
		b, _ := json.Marshal(sessions.Metadata{SessionID: id, SessionKind: sessions.KindPlanner, Status: sessions.StatusActive, Repo: mcpDraftRepoA, Author: author})
		if err := store.Put(ctx, sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
	}
	// Author-bearing session (browser or Slack-resolved creator) and an
	// author-less one (legacy/no-identity creation path).
	seedMeta("sess-pl-authored", "octocat")
	seedMeta("sess-pl-plain", "")

	tokAuthored, ok := tm.IssueMCPToken("sess-pl-authored", mcpDraftRepoA)
	if !ok {
		t.Fatal("IssueMCPToken(sess-pl-authored) declined")
	}
	tokPlain, ok := tm.IssueMCPToken("sess-pl-plain", mcpDraftRepoA)
	if !ok {
		t.Fatal("IssueMCPToken(sess-pl-plain) declined")
	}

	txt, isErr := mcpDraftCall(t, srv.Routes(), tokAuthored, "create_draft", map[string]any{"title": "Attributed", "body": mcpDraftBody})
	if isErr {
		t.Fatalf("create_draft (authored) failed: %s", txt)
	}
	created := mcpDraftFromResult(t, txt)
	stored, err := tasks.GetTask(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CreatedBy != "octocat" {
		t.Errorf("authored session task CreatedBy = %q, want %q", stored.CreatedBy, "octocat")
	}

	txt, isErr = mcpDraftCall(t, srv.Routes(), tokPlain, "create_draft", map[string]any{"title": "Unattributed", "body": mcpDraftBody})
	if isErr {
		t.Fatalf("create_draft (plain) failed: %s", txt)
	}
	created = mcpDraftFromResult(t, txt)
	stored, err = tasks.GetTask(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CreatedBy != "" {
		t.Errorf("author-less session task CreatedBy = %q, want the %q sentinel", stored.CreatedBy, "")
	}
}
