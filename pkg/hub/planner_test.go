package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func TestKindPlannerIsNotAutomated(t *testing.T) {
	t.Parallel()
	if sessions.KindPlanner.IsAutomated() {
		t.Fatal("KindPlanner.IsAutomated() = true, want false (planner must be created, paused, rejoined, and closed interactively)")
	}
	if !sessions.KindReview.IsAutomated() {
		t.Fatal("KindReview.IsAutomated() = false, want true (regression guard)")
	}
}

func TestPlannerSessionCreationDefaults(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
	})
	h := srv.Routes()

	r := httptest.NewRequest(http.MethodPost, "/api/sessions", strings.NewReader(`{"kind":"planner","name":"plan-issue","repo":"wrossmorrow/k8s-agents","branch":"main"}`))
	r.Host = "127.0.0.1:8787"
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusCreated {
		t.Fatalf("create planner session = %d: %s", w.Code, w.Body.String())
	}
	var created sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}

	if created.SessionKind != sessions.KindPlanner {
		t.Fatalf("session_kind = %q, want %q", created.SessionKind, sessions.KindPlanner)
	}
	if created.Toolchain != "agent" {
		t.Fatalf("toolchain = %q, want agent", created.Toolchain)
	}
	if created.WakePolicy != sessions.WakePolicyOff {
		t.Fatalf("wake_policy = %q, want off", created.WakePolicy)
	}
	if created.Repo != "wrossmorrow/k8s-agents" {
		t.Fatalf("repo = %q, want wrossmorrow/k8s-agents", created.Repo)
	}
	if created.Branch != "main" {
		t.Fatalf("branch = %q, want main", created.Branch)
	}

	if spawner.lastSpec.SessionKind != sessions.KindPlanner {
		t.Fatalf("spawned kind = %q, want %q", spawner.lastSpec.SessionKind, sessions.KindPlanner)
	}
	if spawner.lastSpec.Toolchain != "agent" {
		t.Fatalf("spawned toolchain = %q, want agent", spawner.lastSpec.Toolchain)
	}
	if spawner.lastSpec.Repo != "wrossmorrow/k8s-agents" {
		t.Fatalf("spawned repo = %q, want wrossmorrow/k8s-agents", spawner.lastSpec.Repo)
	}
	// Planner sessions carry no analyst token / analyst metadata.
	if spawner.lastSpec.AnalystToken != "" {
		t.Fatalf("planner spawn got analyst token %q, want empty", spawner.lastSpec.AnalystToken)
	}
}

func TestPlannerSessionCreationKeepsExplicitToolchain(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	h := srv.Routes()

	r := httptest.NewRequest(http.MethodPost, "/api/sessions", strings.NewReader(`{"kind":"planner","repo":"wrossmorrow/k8s-agents","toolchain":"golang"}`))
	r.Host = "127.0.0.1:8787"
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusCreated {
		t.Fatalf("create planner session = %d: %s", w.Code, w.Body.String())
	}
	var created sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Toolchain != "golang" {
		t.Fatalf("explicit toolchain = %q, want golang (explicit choice must win)", created.Toolchain)
	}
}

// ── issue_number settings (issue #94) ──

func TestIssueNumberSettingsOnPlannerAndInteractive(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	h := srv.Routes()

	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-issue-planner-open",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusPaused,
		Repo:        "wrossmorrow/k8s-agents",
	})
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-issue-planner-closed",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8s-agents",
	})
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-issue-interactive-open",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "wrossmorrow/k8s-agents",
	})
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-issue-interactive-closed",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8s-agents",
	})

	postSettings := func(id, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/sessions/"+id+"/settings", strings.NewReader(body))
		req.Host = "localhost"
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	assertIssue := func(w *httptest.ResponseRecorder, want int) {
		t.Helper()
		if w.Code != http.StatusOK {
			t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
		}
		var got sessions.Metadata
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.IssueNumber != want {
			t.Fatalf("issue_number = %d, want %d", got.IssueNumber, want)
		}
	}

	evCh := waitForHubEvents(t, srv)
	postSettings("sess-issue-planner-open", `{"issue_number":74}`)
	waitForBroadcast(t, evCh, `"issue_number":74`)

	for _, id := range []string{
		"sess-issue-planner-open",
		"sess-issue-planner-closed",
		"sess-issue-interactive-open",
		"sess-issue-interactive-closed",
	} {
		w := postSettings(id, `{"issue_number":74}`)
		assertIssue(w, 74)
		b, err := store.Get(context.Background(), sessions.MetadataKey(id))
		if err != nil {
			t.Fatal(err)
		}
		var persisted sessions.Metadata
		if err := json.Unmarshal(b, &persisted); err != nil {
			t.Fatal(err)
		}
		if persisted.IssueNumber != 74 {
			t.Fatalf("persisted issue_number = %d, want 74 (session %s)", persisted.IssueNumber, id)
		}
		// Unlinking with 0 persists 0.
		w = postSettings(id, `{"issue_number":0}`)
		assertIssue(w, 0)
		b, err = store.Get(context.Background(), sessions.MetadataKey(id))
		if err != nil {
			t.Fatal(err)
		}
		var unlinked sessions.Metadata
		if err := json.Unmarshal(b, &unlinked); err != nil {
			t.Fatal(err)
		}
		if unlinked.IssueNumber != 0 {
			t.Fatalf("persisted issue_number = %d, want 0 (session %s)", unlinked.IssueNumber, id)
		}
	}

	// Closed sessions are left closed by the issue-only path.
	b, err := store.Get(context.Background(), sessions.MetadataKey("sess-issue-planner-closed"))
	if err != nil {
		t.Fatal(err)
	}
	var closedMeta sessions.Metadata
	if err := json.Unmarshal(b, &closedMeta); err != nil {
		t.Fatal(err)
	}
	if closedMeta.Status != sessions.StatusClosed {
		t.Fatalf("closed planner status = %q, want closed", closedMeta.Status)
	}
}

func TestIssueNumberSettingsRejectsBadInputAndKinds(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	h := srv.Routes()

	for _, meta := range []sessions.Metadata{
		{SessionID: "sess-neg", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused},
		{SessionID: "sess-analyst", SessionKind: sessions.KindAnalyst, Status: sessions.StatusPaused},
		{SessionID: "sess-ci", SessionKind: sessions.KindReview, Status: sessions.StatusPaused},
		{SessionID: "sess-planner-pr", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused},
		{SessionID: "sess-closed-pr", SessionKind: sessions.KindInteractive, Status: sessions.StatusClosed},
		{SessionID: "sess-planner-closed-wake", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed},
	} {
		seedSessionMeta(t, store, meta)
	}

	postSettings := func(id, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/sessions/"+id+"/settings", strings.NewReader(body))
		req.Host = "localhost"
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	// Negative issue_number → 400.
	if w := postSettings("sess-neg", `{"issue_number":-1}`); w.Code != http.StatusBadRequest {
		t.Fatalf("negative issue_number status = %d, want 400", w.Code)
	}
	// Analyst and automated CI sessions → 409.
	if w := postSettings("sess-analyst", `{"issue_number":7}`); w.Code != http.StatusConflict {
		t.Fatalf("analyst issue_number status = %d, want 409", w.Code)
	}
	if w := postSettings("sess-ci", `{"issue_number":7}`); w.Code != http.StatusConflict {
		t.Fatalf("CI issue_number status = %d, want 409", w.Code)
	}
	// PR/wake-up guards unchanged: planner rejected for pr_number/wake_policy,
	// closed sessions rejected for pr_number/wake_policy.
	if w := postSettings("sess-planner-pr", `{"pr_number":5}`); w.Code != http.StatusConflict {
		t.Fatalf("planner pr_number status = %d, want 409", w.Code)
	}
	if w := postSettings("sess-planner-pr", `{"wake_policy":"off"}`); w.Code != http.StatusConflict {
		t.Fatalf("planner wake_policy status = %d, want 409", w.Code)
	}
	if w := postSettings("sess-closed-pr", `{"pr_number":5}`); w.Code != http.StatusConflict {
		t.Fatalf("closed pr_number status = %d, want 409", w.Code)
	}
	if w := postSettings("sess-closed-pr", `{"wake_policy":"off"}`); w.Code != http.StatusConflict {
		t.Fatalf("closed wake_policy status = %d, want 409", w.Code)
	}
	if w := postSettings("sess-planner-closed-wake", `{"wake_policy":"off"}`); w.Code != http.StatusConflict {
		t.Fatalf("closed planner wake_policy status = %d, want 409", w.Code)
	}
	// Mixed issue_number + wake_policy is not an issue-only update: on a
	// planner session the PR/wake-up guards still apply.
	if w := postSettings("sess-planner-pr", `{"issue_number":3,"wake_policy":"off"}`); w.Code != http.StatusConflict {
		t.Fatalf("mixed issue+wake_policy on planner status = %d, want 409", w.Code)
	}
	// Closed planner session: mixed issue+wake_policy stays rejected (existing
	// closed-session guard), while a pure issue_number update is allowed.
	if w := postSettings("sess-planner-closed-wake", `{"issue_number":3,"wake_policy":"off"}`); w.Code != http.StatusConflict {
		t.Fatalf("mixed issue+wake_policy on closed planner status = %d, want 409", w.Code)
	}
	if w := postSettings("sess-planner-closed-wake", `{"issue_number":11}`); w.Code != http.StatusOK {
		t.Fatalf("issue-only on closed planner status = %d: %s", w.Code, w.Body.String())
	}
	// In the full (non-issue-only) path a combined issue_number is applied too.
	w := postSettings("sess-neg", `{"issue_number":9,"wake_policy":"off"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("combined issue+wake_policy on interactive status = %d: %s", w.Code, w.Body.String())
	}
	var combined sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &combined); err != nil {
		t.Fatal(err)
	}
	if combined.IssueNumber != 9 || combined.WakePolicy != sessions.WakePolicyOff {
		t.Fatalf("combined update = issue %d / policy %q, want 9 / off", combined.IssueNumber, combined.WakePolicy)
	}
}
