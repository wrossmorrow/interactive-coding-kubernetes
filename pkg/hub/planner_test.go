package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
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

	// Create is request-detached (issue #348): poll until the spawn recorded.
	spec := spawner.waitSpawned(t, created.SessionID)
	if spec.SessionKind != sessions.KindPlanner {
		t.Fatalf("spawned kind = %q, want %q", spec.SessionKind, sessions.KindPlanner)
	}
	if spec.Toolchain != "agent" {
		t.Fatalf("spawned toolchain = %q, want agent", spec.Toolchain)
	}
	if spec.Repo != "wrossmorrow/k8s-agents" {
		t.Fatalf("spawned repo = %q, want wrossmorrow/k8s-agents", spec.Repo)
	}
	// Planner sessions carry no analyst token / analyst metadata.
	if spec.AnalystToken != "" {
		t.Fatalf("planner spawn got analyst token %q, want empty", spec.AnalystToken)
	}

	// Let the detached provisioning settle before the test ends (issue #348).
	waitForProvisioned(t, h, created.SessionID, sessions.StatusActive)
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
	// Let the detached provisioning settle before the test ends (issue #348).
	waitForProvisioned(t, h, created.SessionID, sessions.StatusActive)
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

// TestIssueLinkSettingsRecordsHomeRepoIssueRef verifies the issue-#399
// follow-up: a manual "Link Issue" settings PATCH on a planner session that
// already carries cross-repo IssueRefs also records a home-repo IssueRef for
// the linked number. Without it, the board's refs-confirmation gate silently
// detaches the session from the manually linked issue's card and flow edge.
func TestIssueLinkSettingsRecordsHomeRepoIssueRef(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	h := srv.Routes()

	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-manual-link-planner",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusPaused,
		Repo:        "o/a",
		IssueRefs: []sessions.IssueRef{
			{Repo: "o/b", Number: 305},
		},
	})
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-manual-link-interactive",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "o/a",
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
	getStored := func(id string) sessions.Metadata {
		t.Helper()
		b, err := store.Get(context.Background(), sessions.MetadataKey(id))
		if err != nil {
			t.Fatal(err)
		}
		var meta sessions.Metadata
		if err := json.Unmarshal(b, &meta); err != nil {
			t.Fatal(err)
		}
		return meta
	}

	// Linking issue 74 on the planner records a home-repo ref alongside the
	// existing cross-repo ref.
	w := postSettings("sess-manual-link-planner", `{"issue_number":74}`)
	if w.Code != http.StatusOK {
		t.Fatalf("planner link status = %d: %s", w.Code, w.Body.String())
	}
	meta := getStored("sess-manual-link-planner")
	if meta.IssueNumber != 74 {
		t.Fatalf("issue_number = %d, want 74", meta.IssueNumber)
	}
	want := []sessions.IssueRef{{Repo: "o/b", Number: 305}, {Repo: "o/a", Number: 74}}
	if len(meta.IssueRefs) != len(want) || meta.IssueRefs[0] != want[0] || meta.IssueRefs[1] != want[1] {
		t.Fatalf("issue_refs = %+v, want %+v", meta.IssueRefs, want)
	}

	// Re-linking the same issue does not duplicate the ref.
	w = postSettings("sess-manual-link-planner", `{"issue_number":74}`)
	if w.Code != http.StatusOK {
		t.Fatalf("planner re-link status = %d: %s", w.Code, w.Body.String())
	}
	meta = getStored("sess-manual-link-planner")
	if len(meta.IssueRefs) != 2 {
		t.Fatalf("issue_refs = %+v, want no duplicate of {o/a 74}", meta.IssueRefs)
	}

	// Unlinking (0) persists issue_number 0 and drops the matching home-repo
	// ref ({o/a 74}) so the planner actually detaches from that card and flow
	// edge, while leaving unrelated/cross-repo refs ({o/b 305}) intact.
	w = postSettings("sess-manual-link-planner", `{"issue_number":0}`)
	if w.Code != http.StatusOK {
		t.Fatalf("planner unlink status = %d: %s", w.Code, w.Body.String())
	}
	meta = getStored("sess-manual-link-planner")
	if meta.IssueNumber != 0 {
		t.Fatalf("issue_number = %d, want 0", meta.IssueNumber)
	}
	if len(meta.IssueRefs) != 1 || meta.IssueRefs[0] != (sessions.IssueRef{Repo: "o/b", Number: 305}) {
		t.Fatalf("issue_refs = %+v, want [{o/b 305}] after unlinking home issue 74", meta.IssueRefs)
	}

	// Interactive sessions never gain refs from the link path (the board's
	// refs gate only applies to planners).
	w = postSettings("sess-manual-link-interactive", `{"issue_number":74}`)
	if w.Code != http.StatusOK {
		t.Fatalf("interactive link status = %d: %s", w.Code, w.Body.String())
	}
	imeta := getStored("sess-manual-link-interactive")
	if imeta.IssueNumber != 74 {
		t.Fatalf("interactive issue_number = %d, want 74", imeta.IssueNumber)
	}
	if len(imeta.IssueRefs) != 0 {
		t.Fatalf("interactive issue_refs = %+v, want none", imeta.IssueRefs)
	}
}

// ── repo linkage settings (issue #165) ──

func TestRepoSettingsOnClosedAndPlannerSessions(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	h := srv.Routes()

	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-repo-planner-closed",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8sgents",
	})
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-repo-interactive-closed",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8sgents",
	})
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-repo-interactive-paused",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "wrossmorrow/k8sgents",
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
	getStored := func(id string) sessions.Metadata {
		t.Helper()
		b, err := store.Get(context.Background(), sessions.MetadataKey(id))
		if err != nil {
			t.Fatal(err)
		}
		var meta sessions.Metadata
		if err := json.Unmarshal(b, &meta); err != nil {
			t.Fatal(err)
		}
		return meta
	}

	// A typo'd repo can be fixed on a closed planner session; closed status wins.
	for _, id := range []string{
		"sess-repo-planner-closed",
		"sess-repo-interactive-closed",
		"sess-repo-interactive-paused",
	} {
		w := postSettings(id, `{"repo":"wrossmorrow/k8s-agents"}`)
		if w.Code != http.StatusOK {
			t.Fatalf("repo-only update on %s status = %d: %s", id, w.Code, w.Body.String())
		}
		var got sessions.Metadata
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.Repo != "wrossmorrow/k8s-agents" {
			t.Fatalf("repo = %q, want wrossmorrow/k8s-agents (session %s)", got.Repo, id)
		}
		persisted := getStored(id)
		if persisted.Repo != "wrossmorrow/k8s-agents" {
			t.Fatalf("persisted repo = %q, want wrossmorrow/k8s-agents (session %s)", persisted.Repo, id)
		}
		if persisted.Status == sessions.StatusActive {
			t.Fatalf("status = %q after repo-only update; closed/paused status must be left alone (session %s)", persisted.Status, id)
		}
	}

	// Combined issue_number + repo in one linkage-only update applies both.
	w := postSettings("sess-repo-planner-closed", `{"issue_number":42,"repo":"wrossmorrow/k8s-agents"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("combined issue+repo status = %d: %s", w.Code, w.Body.String())
	}
	combined := getStored("sess-repo-planner-closed")
	if combined.IssueNumber != 42 || combined.Repo != "wrossmorrow/k8s-agents" {
		t.Fatalf("combined update = issue %d / repo %q, want 42 / wrossmorrow/k8s-agents", combined.IssueNumber, combined.Repo)
	}
	if combined.Status != sessions.StatusClosed {
		t.Fatalf("closed status after combined linkage = %q, want closed", combined.Status)
	}
}

func TestRepoSettingsLinkageSemantics(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{"sess-repo-active": true}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	h := srv.Routes()

	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:              "sess-repo-reset",
		SessionKind:            sessions.KindInteractive,
		Status:                 sessions.StatusNeedsAttention,
		Repo:                   "wrossmorrow/k8sgents",
		WakeupsSinceHumanTurn:  3,
		LastWakeAt:             "2026-01-01T00:00:00Z",
		WakeSummary:            "stale",
		LastProcessedReviewID:  99,
		MaxWakeupsPerHumanTurn: 5,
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
	getStored := func(id string) sessions.Metadata {
		t.Helper()
		b, err := store.Get(context.Background(), sessions.MetadataKey(id))
		if err != nil {
			t.Fatal(err)
		}
		var meta sessions.Metadata
		if err := json.Unmarshal(b, &meta); err != nil {
			t.Fatal(err)
		}
		return meta
	}

	// Changing the repo clears stale review/wake-up state, mirroring the
	// full-path retarget semantics.
	w := postSettings("sess-repo-reset", `{"repo":"wrossmorrow/k8s-agents"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("repo retarget status = %d: %s", w.Code, w.Body.String())
	}
	meta := getStored("sess-repo-reset")
	if meta.Repo != "wrossmorrow/k8s-agents" {
		t.Fatalf("repo = %q, want wrossmorrow/k8s-agents", meta.Repo)
	}
	if meta.WakeupsSinceHumanTurn != 0 || meta.LastWakeAt != "" || meta.WakeSummary != "" || meta.LastProcessedReviewID != 0 {
		t.Fatalf("retarget left stale wake-up state: %+v", meta)
	}
	// The stale needs-attention badge flips to paused/active like the full
	// path (this session is not running per the fake spawner).
	if meta.Status != sessions.StatusPaused {
		t.Fatalf("status = %q after retarget, want %q", meta.Status, sessions.StatusPaused)
	}

	// A running needs-attention session flips to active on repo retarget.
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:             "sess-repo-active",
		SessionKind:           sessions.KindInteractive,
		Status:                sessions.StatusNeedsAttention,
		Repo:                  "wrossmorrow/k8sgents",
		WakeupsSinceHumanTurn: 2,
		LastWakeAt:            "2026-01-01T00:00:00Z",
	})
	w = postSettings("sess-repo-active", `{"repo":"wrossmorrow/k8s-agents"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("running retarget status = %d: %s", w.Code, w.Body.String())
	}
	if meta = getStored("sess-repo-active"); meta.Status != sessions.StatusActive {
		t.Fatalf("status = %q after retarget of running session, want %q", meta.Status, sessions.StatusActive)
	}

	// A closed session keeps its closed status; only needs-attention flips.
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-repo-closed",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8sgents",
	})
	w = postSettings("sess-repo-closed", `{"repo":"wrossmorrow/k8s-agents"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("closed retarget status = %d: %s", w.Code, w.Body.String())
	}
	if meta = getStored("sess-repo-closed"); meta.Status != sessions.StatusClosed {
		t.Fatalf("status = %q after retarget of closed session, want %q", meta.Status, sessions.StatusClosed)
	}

	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:             "sess-repo-noop",
		SessionKind:           sessions.KindInteractive,
		Status:                sessions.StatusNeedsAttention,
		Repo:                  "wrossmorrow/k8s-agents",
		IssueNumber:           7,
		WakeupsSinceHumanTurn: 3,
		LastWakeAt:            "2026-01-01T00:00:00Z",
		WakeSummary:           "stale",
	})

	// Re-posting the same repo (or an equivalent trimmed one) is a no-op:
	// wake-up state and unrelated linkage survive.
	w = postSettings("sess-repo-noop", `{"repo":"  wrossmorrow/k8s-agents  "}`)
	if w.Code != http.StatusOK {
		t.Fatalf("trimmed same-repo update status = %d: %s", w.Code, w.Body.String())
	}
	meta = getStored("sess-repo-noop")
	if meta.Repo != "wrossmorrow/k8s-agents" {
		t.Fatalf("repo = %q, want trimmed wrossmorrow/k8s-agents", meta.Repo)
	}
	if meta.WakeupsSinceHumanTurn != 3 || meta.LastWakeAt != "2026-01-01T00:00:00Z" || meta.WakeSummary != "stale" {
		t.Fatalf("no-op repo update cleared wake-up state: %+v", meta)
	}
	if meta.IssueNumber != 7 {
		t.Fatalf("issue_number = %d, want 7 (unrelated linkage must survive a repo-only update)", meta.IssueNumber)
	}
	if meta.Status != sessions.StatusNeedsAttention {
		t.Fatalf("status = %q after no-op repo update, want %q unchanged", meta.Status, sessions.StatusNeedsAttention)
	}
}

func TestRepoSettingsRejectsBadInputAndKinds(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	h := srv.Routes()

	for _, meta := range []sessions.Metadata{
		{SessionID: "sess-repo-analyst", SessionKind: sessions.KindAnalyst, Status: sessions.StatusPaused},
		{SessionID: "sess-repo-ci", SessionKind: sessions.KindReview, Status: sessions.StatusPaused},
		{SessionID: "sess-repo-planner-mixed", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused},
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

	// Analyst and automated CI sessions stay rejected for repo-only updates.
	if w := postSettings("sess-repo-analyst", `{"repo":"owner/name"}`); w.Code != http.StatusConflict {
		t.Fatalf("analyst repo-only status = %d, want 409", w.Code)
	}
	if w := postSettings("sess-repo-ci", `{"repo":"owner/name"}`); w.Code != http.StatusConflict {
		t.Fatalf("CI repo-only status = %d, want 409", w.Code)
	}
	// Mixed repo + pr_number is not linkage-only: the PR/wake-up guards still
	// apply, so planner sessions stay rejected.
	if w := postSettings("sess-repo-planner-mixed", `{"repo":"owner/name","pr_number":5}`); w.Code != http.StatusConflict {
		t.Fatalf("mixed repo+pr_number on planner status = %d, want 409", w.Code)
	}
	// Mixed repo + wake_policy on a planner session: full path, rejected.
	if w := postSettings("sess-repo-planner-mixed", `{"repo":"owner/name","wake_policy":"off"}`); w.Code != http.StatusConflict {
		t.Fatalf("mixed repo+wake_policy on planner status = %d, want 409", w.Code)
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

// TestPlannerSessionStartedEventEmitted: creating a planner session (the
// UI's new-session dialog, including its pre-release-audit modal) publishes
// a planner_session_started event carrying session id, name, repo, kind,
// and the explicit origin marker so the Slack notifier can auto-root
// UI-created sessions and deterministically skip Slack-originated ones
// (issues #586/#589, #591 review). Interactive sessions emit no such event.
func TestPlannerSessionStartedEventEmitted(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	log := events.NewMemoryEventLog(64)
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, EventLog: log})
	// Drain every detached provisioning goroutine (including the interactive
	// create below and its post-Spawn settle write) before t.TempDir removes
	// the store — issue #602; runs before the TempDir cleanup (LIFO).
	t.Cleanup(srv.WaitProvisions)
	h := srv.Routes()

	// Interactive creates must never emit planner_session_started.
	ir := httptest.NewRequest(http.MethodPost, "/api/sessions", strings.NewReader(`{"kind":"interactive","name":"chat"}`))
	ir.Host = "127.0.0.1:8787"
	ir.Header.Set("Content-Type", "application/json")
	iw := httptest.NewRecorder()
	h.ServeHTTP(iw, ir)
	if iw.Code != http.StatusCreated {
		t.Fatalf("create interactive session = %d: %s", iw.Code, iw.Body.String())
	}
	var interactive sessions.Metadata
	if err := json.Unmarshal(iw.Body.Bytes(), &interactive); err != nil {
		t.Fatal(err)
	}

	// Subscribe before the planner create so the event cannot be missed.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ch, err := log.Subscribe(ctx, "")
	if err != nil {
		t.Fatal(err)
	}

	r := httptest.NewRequest(http.MethodPost, "/api/sessions", strings.NewReader(`{"kind":"planner","name":"Pre-release audit (v1.2.3..HEAD)","repo":"o/r"}`))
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

	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-ch:
			if ev.Type != "planner_session_started" {
				continue
			}
			var p struct {
				Type        string `json:"type"`
				SessionID   string `json:"session_id"`
				SessionName string `json:"session_name"`
				SessionKind string `json:"session_kind"`
				Repo        string `json:"repo"`
				Origin      string `json:"origin"`
			}
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				t.Fatalf("planner_session_started payload: %v", err)
			}
			if p.SessionID != created.SessionID || p.SessionName != "Pre-release audit (v1.2.3..HEAD)" ||
				p.SessionKind != "planner" || p.Repo != "o/r" {
				t.Fatalf("planner_session_started payload = %+v, want session %s (planner, Pre-release audit…, o/r)", p, created.SessionID)
			}
			if ev.SessionID != created.SessionID || ev.Repo != "o/r" {
				t.Fatalf("event envelope = (%q, %q), want (%q, %q)", ev.SessionID, ev.Repo, created.SessionID, "o/r")
			}
			if p.Origin != "" {
				t.Fatalf("UI create origin = %q, want empty", p.Origin)
			}
			// Let the detached provisioning settle before the test ends.
			waitForProvisioned(t, h, created.SessionID, sessions.StatusActive)
			return
		case <-deadline:
			t.Fatal("timed out waiting for planner_session_started event")
		}
	}
}

// TestPlannerSessionStartedOriginSurfaced: the origin marker on a planner
// create surfaces in the planner_session_started payload — the notifier's
// deterministic origin-skip signal — only on the authenticated internal
// dispatch path (slackbot's DispatchCreateRequest.Origin, issue #591
// review). The public /api/sessions route strips a browser-supplied origin
// (issue #586 review) so a client cannot self-suppress the notifier's
// planner root: both halves are pinned here.
func TestPlannerSessionStartedOriginSurfaced(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	log := events.NewMemoryEventLog(64)
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, EventLog: log, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ch, err := log.Subscribe(ctx, "")
	if err != nil {
		t.Fatal(err)
	}

	body, err := json.Marshal(hub.DispatchCreateRequest{Name: "Pre-release audit (HEAD)", Repo: "o/r", Kind: "planner", Origin: hub.DispatchOriginSlack})
	if err != nil {
		t.Fatal(err)
	}

	// Browser-supplied origin on the public route: stripped (the notifier
	// still roots this session).
	w := dispatchPost(t, h, "/api/sessions", "", string(body))
	if w.Code != http.StatusCreated {
		t.Fatalf("create browser planner session = %d: %s", w.Code, w.Body.String())
	}
	var browser sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &browser); err != nil {
		t.Fatal(err)
	}
	waitForOrigin(t, ch, browser.SessionID, "")
	waitForProvisioned(t, h, browser.SessionID, sessions.StatusActive)

	// The internal dispatch path (bearer-gated, as slackbot drives it):
	// the marker threads verbatim.
	w = dispatchPost(t, h, "/internal/sessions", "dispatch-secret", string(body))
	if w.Code != http.StatusCreated {
		t.Fatalf("create slack-originated planner session = %d: %s", w.Code, w.Body.String())
	}
	var created sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	waitForOrigin(t, ch, created.SessionID, hub.DispatchOriginSlack)
	waitForProvisioned(t, h, created.SessionID, sessions.StatusActive)
}

// waitForOrigin waits for the planner_session_started event of one session
// and asserts its origin field equals want.
func waitForOrigin(t *testing.T, ch <-chan events.Event, sessionID, want string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-ch:
			if ev.Type != "planner_session_started" || ev.SessionID != sessionID {
				continue
			}
			var p struct {
				Origin string `json:"origin"`
			}
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				t.Fatalf("planner_session_started payload: %v", err)
			}
			if p.Origin != want {
				t.Fatalf("planner_session_started origin for %s = %q, want %q", sessionID, p.Origin, want)
			}
			return
		case <-deadline:
			t.Fatalf("timed out waiting for the planner_session_started event of %s", sessionID)
		}
	}
}

// Issue #683: planner sessions get the derived per-session MCP bearer for
// POST /mcp in signing-key mode (pmcp_… wire format, session-recoverable),
// and none in legacy random-token mode.
func TestPlannerSpawnMCPTokenIssuedOnlyInSigningKeyMode(t *testing.T) {
	t.Parallel()
	newServer := func(cfg hub.Config) (*hub.Server, *fakeSpawner) {
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
		cfg.Store = store
		cfg.Spawner = spawner
		return hub.NewServer(cfg), spawner
	}
	createPlanner := func(h http.Handler) string {
		r := httptest.NewRequest(http.MethodPost, "/api/sessions", strings.NewReader(`{"kind":"planner","name":"plan-issue","repo":"wrossmorrow/k8s-agents"}`))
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
		return created.SessionID
	}

	// Signing-key mode: the spawn spec carries a derived MCP token.
	key := bytes.Repeat([]byte("k"), 32)
	srv, spawner := newServer(hub.Config{TokenSigningKey: key})
	id := createPlanner(srv.Routes())
	spec := spawner.waitSpawned(t, id)
	if !strings.HasPrefix(spec.McpToken, "pmcp_"+id+".") {
		t.Fatalf("planner spawn McpToken = %q, want pmcp_%s.<mac>", spec.McpToken, id)
	}
	tm, err := hub.NewTokenManagerWithSigningKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if sid, repo, ok := tm.VerifyMCPToken(spec.McpToken); !ok || sid != id || repo != "wrossmorrow/k8s-agents" {
		t.Fatalf("planner spawn McpToken does not verify to (%q, %q): ok=%v", sid, repo, ok)
	}
	waitForProvisioned(t, srv.Routes(), id, sessions.StatusActive)

	// Legacy mode: derived issuance is disabled, spawn spec carries no token.
	srv2, spawner2 := newServer(hub.Config{})
	id2 := createPlanner(srv2.Routes())
	spec2 := spawner2.waitSpawned(t, id2)
	if spec2.McpToken != "" {
		t.Fatalf("legacy planner spawn McpToken = %q, want empty", spec2.McpToken)
	}
	waitForProvisioned(t, srv2.Routes(), id2, sessions.StatusActive)
}

// Issue #683 (spawner parity): LocalSpawner hands the planner child process
// SESSION_HUB_MCP_URL + SESSION_HUB_MCP_TOKEN — the same env the k8s render
// injects — and never leaks them when no MCP token was issued.
func TestLocalSpawnerPlannerMCPEnvParity(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not available in PATH")
	}
	outDir := t.TempDir()
	envFile := filepath.Join(outDir, "child-env.txt")
	script := filepath.Join(outDir, "fake-sessiond.mjs")
	src := "#!/usr/bin/env node\n" +
		"import {writeFileSync, renameSync} from 'node:fs';\n" +
		"import {createServer} from 'node:http';\n" +
		"writeFileSync(" + fmt.Sprintf("%q", envFile) + ", Object.entries(process.env).map(([k, v]) => k + '=' + v).join('\\n') + '\\n');\n" +
		"const [host, port] = (process.env.PI_SESSIOND_ADDR || '127.0.0.1:0').split(':');\n" +
		// Honor the issue #706 bind-then-report contract: on port 0, bind an
		// ephemeral port, publish the REAL address via PI_SESSIOND_ADDR_FILE
		// (atomic temp + rename), then serve.
		"const server = createServer((_req, res) => { res.writeHead(200); res.end('ok'); });\n" +
		"server.listen(Number(port) || 0, host, () => {\n" +
		"  const addrFile = process.env.PI_SESSIOND_ADDR_FILE;\n" +
		"  if (addrFile) {\n" +
		"    const a = server.address();\n" +
		"    writeFileSync(addrFile + '.tmp', a.address + ':' + a.port);\n" +
		"    renameSync(addrFile + '.tmp', addrFile);\n" +
		"  }\n" +
		"});\n"
	if err := os.WriteFile(script, []byte(src), 0o755); err != nil {
		t.Fatal(err)
	}
	spawner := hub.NewLocalSpawner(hub.LocalSpawnerConfig{
		SessiondBin: script,
		WorkRoot:    t.TempDir(),
	})
	defer func() { _ = spawner.CloseAll() }()

	readEnv := func(id string) string {
		if _, err := spawner.Spawn(context.Background(), hub.SpawnSpec{
			SessionID:   id,
			SessionName: "plan",
			SessionKind: sessions.KindPlanner,
			HubURL:      "http://127.0.0.1:9999",
			HubToken:    "tok",
			McpToken:    "pmcp_" + id + ".deadbeef",
		}); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if b, err := os.ReadFile(envFile); err == nil && len(b) > 0 {
				return string(b)
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("timed out waiting for child env dump")
		return ""
	}

	env := readEnv("sess-pl-local")
	if !strings.Contains(env, "SESSION_HUB_MCP_URL=http://127.0.0.1:9999") {
		t.Fatalf("planner child env missing SESSION_HUB_MCP_URL: %q", env)
	}
	if !strings.Contains(env, "SESSION_HUB_MCP_TOKEN=pmcp_sess-pl-local.deadbeef") {
		t.Fatalf("planner child env missing SESSION_HUB_MCP_TOKEN: %q", env)
	}
}
