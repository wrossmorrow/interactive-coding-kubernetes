package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// seedActiveSession persists a session row with the given status/kind and
// UpdatedAt, so the reconcile sweeps have something to work on without going
// through the provisioning path.
func seedActiveSession(t *testing.T, srv *Server, id string, status sessions.Status, kind sessions.Kind, updatedAt string) {
	t.Helper()
	meta := &sessions.Metadata{
		SessionID:   id,
		Status:      status,
		SessionKind: kind,
		StartedAt:   updatedAt,
		UpdatedAt:   updatedAt,
	}
	if err := srv.state.Save(context.Background(), meta); err != nil {
		t.Fatal(err)
	}
}

// runningSetSpawner reports sandbox liveness through RunningSet only; its
// per-session Running is deliberately pessimistic (always false) so a test can
// prove the sweep consults the cluster-wide set (one pod List) instead of the
// per-replica view a crashed/rolled replica would have.
type runningSetSpawner struct{ *gatedSpawner }

func (r *runningSetSpawner) Running(string) bool { return false }

func (r *runningSetSpawner) RunningSet(context.Context) (map[string]bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]bool, len(r.running))
	for id, ok := range r.running {
		out[id] = ok
	}
	return out, nil
}

// TestReconcileActiveSandboxes covers the live-session half of the reconcile
// sweep (issue #525 review): an interactive session left at "active" because
// the replica that spawned it (and ran its exit watcher) is gone must be
// downgraded in the shared store and broadcast, while live sandboxes,
// in-grace sessions, automated (ARC) runs and closed sessions are untouched.
// The downgrade also revokes this replica's session token, mirroring
// NotifyExit.
func TestReconcileActiveSandboxes(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	log := events.NewMemoryEventLog(events.DefaultCapacity)
	sp := newGatedSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp, EventLog: log})

	ctx := context.Background()
	now := time.Now().UTC().Format(time.RFC3339)
	old := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)

	seedActiveSession(t, srv, "gone-active", sessions.StatusActive, sessions.KindInteractive, old)
	seedActiveSession(t, srv, "live-active", sessions.StatusActive, sessions.KindInteractive, old)
	sp.setRunning("live-active")
	seedActiveSession(t, srv, "fresh-active", sessions.StatusActive, sessions.KindInteractive, now)
	seedActiveSession(t, srv, "arc-active", sessions.StatusActive, sessions.KindWriteBranch, old)
	seedActiveSession(t, srv, "closed-active", sessions.StatusClosed, sessions.KindInteractive, old)

	srv.tokens.Issue("gone-active")
	srv.tokens.Issue("live-active")

	// The grace window protects the just-spawned row from a restarting peer.
	srv.ReconcileActiveSandboxes(time.Minute)

	for id, want := range map[string]sessions.Status{
		"gone-active":   sessions.StatusPaused,
		"live-active":   sessions.StatusActive,
		"fresh-active":  sessions.StatusActive,
		"arc-active":    sessions.StatusActive,
		"closed-active": sessions.StatusClosed,
	} {
		meta, err := srv.state.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if meta.Status != want {
			t.Fatalf("%s reconciled to %q, want %q", id, meta.Status, want)
		}
	}
	if meta, _ := srv.tokens.Get("gone-active"); meta != "" {
		t.Fatalf("downgraded session kept a live token (%q)", meta)
	}
	if _, ok := srv.tokens.Get("live-active"); !ok {
		t.Fatal("live session lost its token during the sweep")
	}

	// Subscribers must hear about the transition: the persisted downgrade is
	// published to the shared event log, not just the read-path response copy.
	evs, err := log.List(ctx, events.EventFilter{SessionID: "gone-active", Type: "session_updated"})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("session_updated events for the downgraded session = %d, want 1", len(evs))
	}
	var payload struct {
		Type    string            `json:"type"`
		Session sessions.Metadata `json:"session"`
	}
	if err := json.Unmarshal(evs[0].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Session.Status != sessions.StatusPaused || payload.Session.Running {
		t.Fatalf("broadcast payload = %+v, want paused/running=false", payload.Session)
	}

	// minAge = 0 is the immediate single-process sweep: the in-grace row is
	// settled too.
	srv.ReconcileActiveSandboxes(0)
	fresh, err := srv.state.Get(ctx, "fresh-active")
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Status != sessions.StatusPaused {
		t.Fatalf("in-grace active session with minAge=0 reconciled to %q, want paused", fresh.Status)
	}
	// The live sandbox is still never downgraded.
	live, err := srv.state.Get(ctx, "live-active")
	if err != nil {
		t.Fatal(err)
	}
	if live.Status != sessions.StatusActive {
		t.Fatalf("live sandbox reconciled to %q, want active", live.Status)
	}
}

// TestReconcileActiveSandboxesUsesRunningSet pins the cluster-wide liveness
// probe: with the k8s PodSpawner every replica sees every sandbox pod, so a
// peer must resolve liveness via RunningSet rather than its own (stale, always
// false here) per-session view. A sandbox present in the RunningSet is left
// alone; one absent from it is downgraded.
func TestReconcileActiveSandboxesUsesRunningSet(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := &runningSetSpawner{gatedSpawner: newGatedSpawner()}
	srv := NewServer(Config{Store: store, Spawner: sp})

	ctx := context.Background()
	old := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)
	seedActiveSession(t, srv, "cluster-live", sessions.StatusActive, sessions.KindInteractive, old)
	seedActiveSession(t, srv, "cluster-gone", sessions.StatusActive, sessions.KindInteractive, old)
	sp.setRunning("cluster-live")

	srv.ReconcileActiveSandboxes(0)

	live, err := srv.state.Get(ctx, "cluster-live")
	if err != nil {
		t.Fatal(err)
	}
	if live.Status != sessions.StatusActive {
		t.Fatalf("RunningSet-reported sandbox reconciled to %q, want active", live.Status)
	}
	gone, err := srv.state.Get(ctx, "cluster-gone")
	if err != nil {
		t.Fatal(err)
	}
	if gone.Status != sessions.StatusPaused {
		t.Fatalf("session with no sandbox pod reconciled to %q, want paused", gone.Status)
	}
}

// errRunningSetSpawner simulates the apiserver brownout case: the
// cluster-wide liveness List fails, and (like the real k8s probes) a
// per-session probe against the same failing API would also read false.
type errRunningSetSpawner struct{ *gatedSpawner }

func (e *errRunningSetSpawner) Running(string) bool { return false }

func (e *errRunningSetSpawner) RunningSet(context.Context) (map[string]bool, error) {
	return nil, errors.New("Get \"https://apiserver:6443/api/v1/pods\": connection refused")
}

// TestReconcileActiveSandboxesSkipsOnLivenessError pins the fail-open sweep
// behavior (issue #526 review): when RunningSet fails, the sweep must skip
// the tick rather than fall back to per-session probes that read false on the
// same transient API error — otherwise an apiserver brownout would persist+
// broadcast a mass active→paused downgrade and revoke tokens for live
// sessions.
func TestReconcileActiveSandboxesSkipsOnLivenessError(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	log := events.NewMemoryEventLog(events.DefaultCapacity)
	sp := &errRunningSetSpawner{gatedSpawner: newGatedSpawner()}
	srv := NewServer(Config{Store: store, Spawner: sp, EventLog: log})

	ctx := context.Background()
	old := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)
	seedActiveSession(t, srv, "brownout-active", sessions.StatusActive, sessions.KindInteractive, old)
	srv.tokens.Issue("brownout-active")

	srv.ReconcileActiveSandboxes(0)

	meta, err := srv.state.Get(ctx, "brownout-active")
	if err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusActive {
		t.Fatalf("session reconciled to %q during liveness-probe failure, want active (sweep must fail open)", meta.Status)
	}
	if _, ok := srv.tokens.Get("brownout-active"); !ok {
		t.Fatal("session token revoked during liveness-probe failure")
	}
	evs, err := log.List(ctx, events.EventFilter{SessionID: "brownout-active", Type: "session_updated"})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("session_updated events during liveness-probe failure = %d, want 0", len(evs))
	}
}

// TestReconcileActiveSandboxesNoSpawner pins the ingestor behavior: a replica
// with no Spawner cannot tell "gone" from "not mine", so the sweep is inert.
func TestReconcileActiveSandboxesNoSpawner(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store})

	ctx := context.Background()
	old := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)
	seedActiveSession(t, srv, "spawnerless", sessions.StatusActive, sessions.KindInteractive, old)

	srv.ReconcileActiveSandboxes(0)

	meta, err := srv.state.Get(ctx, "spawnerless")
	if err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusActive {
		t.Fatalf("spawnerless replica downgraded to %q, want active", meta.Status)
	}
}

// TestReconcileActiveSandboxesSurvivesReadPath pins the user-visible payoff:
// after the sweep the persisted status is paused, so even a fresh read (which
// only downgrades its own response copy) reports paused rather than relying on
// the render-time downgrade.
func TestReconcileActiveSandboxesSurvivesReadPath(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newGatedSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp})

	old := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)
	seedActiveSession(t, srv, "orphaned", sessions.StatusActive, sessions.KindInteractive, old)

	srv.ReconcileActiveSandboxes(0)

	req := httptest.NewRequest(http.MethodGet, "/api/sessions/orphaned", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET session status = %d, want 200", rec.Code)
	}
	var got sessions.Metadata
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status != sessions.StatusPaused || got.Running {
		t.Fatalf("GET session = %+v, want paused/running=false", got)
	}
}
