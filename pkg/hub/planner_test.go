package hub_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func TestKindPlannerIsNotAutomated(t *testing.T) {
	if sessions.KindPlanner.IsAutomated() {
		t.Fatal("KindPlanner.IsAutomated() = true, want false (planner must be created, paused, rejoined, and closed interactively)")
	}
	if !sessions.KindReview.IsAutomated() {
		t.Fatal("KindReview.IsAutomated() = false, want true (regression guard)")
	}
}

func TestPlannerSessionCreationDefaults(t *testing.T) {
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
