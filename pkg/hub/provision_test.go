package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// gatedSpawner blocks every Spawn until release, then either fails (err set)
// or marks the session running. done is closed when the blocked Spawn returns
// (including the ctx-cancelled path) so tests can synchronize with the
// request-detached provisioning goroutine. Stop records the stopped session
// so tests can assert that a closed-during-provisioning spawn is cleaned up.
type gatedSpawner struct {
	mu          sync.Mutex
	release     chan struct{}
	releaseOnce sync.Once
	err         error
	specs       []SpawnSpec
	running     map[string]bool
	stopped     []string
	done        chan struct{}
}

func newGatedSpawner() *gatedSpawner {
	return &gatedSpawner{
		release: make(chan struct{}),
		running: map[string]bool{},
		done:    make(chan struct{}),
	}
}

func (g *gatedSpawner) Spawn(ctx context.Context, spec SpawnSpec) (string, error) {
	g.mu.Lock()
	g.specs = append(g.specs, spec)
	g.mu.Unlock()
	defer close(g.done)
	select {
	case <-g.release:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	if g.err != nil {
		return "", g.err
	}
	g.mu.Lock()
	g.running[spec.SessionID] = true
	g.mu.Unlock()
	return "http://127.0.0.1:9", nil
}

func (g *gatedSpawner) Endpoint(id string) (string, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.running[id] {
		return "http://127.0.0.1:9", true
	}
	return "", false
}

func (g *gatedSpawner) Running(id string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.running[id]
}

func (g *gatedSpawner) WaitExit(context.Context, string) {}

func (g *gatedSpawner) Stop(_ context.Context, id string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stopped = append(g.stopped, id)
	delete(g.running, id)
	return nil
}

func (g *gatedSpawner) CloseAll() error { return nil }

// setRunning marks a session as having a live sandbox without going through
// Spawn (used by the boot-reconcile test).
func (g *gatedSpawner) setRunning(id string) {
	g.mu.Lock()
	g.running[id] = true
	g.mu.Unlock()
}

// waitStopped polls until the provisioning path has called Stop for id.
func (g *gatedSpawner) waitStopped(t *testing.T, id string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		g.mu.Lock()
		for _, s := range g.stopped {
			if s == id {
				g.mu.Unlock()
				return
			}
		}
		g.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("spawner.Stop was never called for %s", id)
}

// releaseSpawn unblocks the gated Spawn. Idempotent (sync.Once) so cleanup
// paths can release defensively without racing a test-side release.
func (g *gatedSpawner) releaseSpawn() { g.releaseOnce.Do(func() { close(g.release) }) }

func (g *gatedSpawner) specCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.specs)
}

// waitSpawnBlocked polls until the detached spawn has begun (the stub has
// recorded the spec and is blocked on release).
func (g *gatedSpawner) waitSpawnBlocked(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if g.specCount() > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for the detached spawn to start")
}

func (g *gatedSpawner) waitDone(t *testing.T) {
	t.Helper()
	select {
	case <-g.done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the gated spawn to return")
	}
}

func getSessionJSONByID(t *testing.T, url, id string) sessions.Metadata {
	t.Helper()
	resp, err := http.Get(url + "/api/sessions/" + id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET /api/sessions/%s = %d: %s", id, resp.StatusCode, string(b))
	}
	var m sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		t.Fatal(err)
	}
	return m
}

func waitSessionStatus(t *testing.T, url, id string, want sessions.Status) sessions.Metadata {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var m sessions.Metadata
	for time.Now().Before(deadline) {
		m = getSessionJSONByID(t, url, id)
		if m.Status == want {
			return m
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for session %s status %q (last: %q)", id, want, m.Status)
	return m
}

// newGatedTestServer wires a DirStore-backed hub behind a gated spawner.
// Cleanup drains the detached provisioning goroutines (issue #602) BEFORE
// t.TempDir removes the store directory, so the post-Spawn settle write
// cannot race directory removal.
func newGatedTestServer(t *testing.T) (*Server, *httptest.Server, *gatedSpawner) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newGatedSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(func() {
		// Release defensively before draining: a test that fails before its
		// own releaseSpawn (e.g. waitSpawnBlocked's deadline fires) would
		// otherwise leave WaitProvisions blocked for up to the full
		// provisionTimeout (5 minutes), stalling the test binary.
		sp.releaseSpawn()
		srv.WaitProvisions()
		ts.Close()
	})
	return srv, ts, sp
}

// TestProvisionCreateDetachesSpawnFromRequest verifies the core of issue
// #348: create answers 201 with status "starting" while the spawn is still
// in flight, and the spawn survives cancellation of the create request's
// context, flipping the session to active once the sandbox is up.
func TestProvisionCreateDetachesSpawnFromRequest(t *testing.T) {
	t.Parallel()
	_, ts, sp := newGatedTestServer(t)

	ctx, cancelReq := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/api/sessions",
		strings.NewReader(`{"repo":"wrossmorrow/k8s-agents","branch":"main"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}
	if created.SessionID == "" || created.Status != sessions.StatusStarting || created.Running {
		t.Fatalf("created = %+v, want status starting, running false", created)
	}

	// The 201 arrived while the spawn was still blocked; wait until the
	// detached spawn is provably in flight, then hang up the client.
	sp.waitSpawnBlocked(t)
	cancelReq()

	sp.releaseSpawn()
	sp.waitDone(t)

	m := waitSessionStatus(t, ts.URL, created.SessionID, sessions.StatusActive)
	if !m.Running {
		t.Fatalf("active session after detached spawn should report running=true: %+v", m)
	}
	if m.Error != "" {
		t.Fatalf("successful spawn left error %q", m.Error)
	}
}

// TestProvisionSpawnFailureMarksPaused verifies a failed detached spawn is
// observed via the session record (starting → paused with Error set) instead
// of a 502 on the create request.
func TestProvisionSpawnFailureMarksPaused(t *testing.T) {
	t.Parallel()
	_, ts, sp := newGatedTestServer(t)
	sp.err = errors.New("image pull failed")

	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"repo": "wrossmorrow/k8s-agents"})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create status = %d: %s", resp.StatusCode, string(b))
	}
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if created.Status != sessions.StatusStarting {
		t.Fatalf("created status = %q, want starting", created.Status)
	}

	sp.waitSpawnBlocked(t)
	sp.releaseSpawn()
	sp.waitDone(t)

	m := waitSessionStatus(t, ts.URL, created.SessionID, sessions.StatusPaused)
	if !strings.Contains(m.Error, "image pull failed") {
		t.Fatalf("failed spawn metadata error = %q, want it to contain the spawn error", m.Error)
	}
	if m.Running {
		t.Fatalf("paused-after-failure session reports running=true: %+v", m)
	}
}

// TestProvisionCloseDuringProvisioningWins verifies a close that lands while
// the spawn is in flight is not resurrected by the spawn's success transition.
func TestProvisionCloseDuringProvisioningWins(t *testing.T) {
	t.Parallel()
	_, ts, sp := newGatedTestServer(t)

	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"repo": "wrossmorrow/k8s-agents"})
	var created sessions.Metadata
	_ = json.NewDecoder(resp.Body).Decode(&created)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}

	sp.waitSpawnBlocked(t)
	closeResp := postJSONRaw(t, ts.URL+"/api/sessions/"+created.SessionID+"/close", map[string]any{})
	if closeResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(closeResp.Body)
		t.Fatalf("close status = %d: %s", closeResp.StatusCode, string(b))
	}
	_ = closeResp.Body.Close()

	sp.releaseSpawn()
	sp.waitDone(t)

	m := getSessionJSONByID(t, ts.URL, created.SessionID)
	if m.Status != sessions.StatusClosed {
		t.Fatalf("status after close-during-provisioning = %q, want closed (no resurrection)", m.Status)
	}
	// The spawn succeeded after the close landed; the successfully started
	// sandbox must be stopped so a closed session does not leak a process/pod.
	sp.waitStopped(t, created.SessionID)
	if sp.Running(created.SessionID) {
		t.Fatalf("session %s still reports a running sandbox after close-during-provisioning", created.SessionID)
	}
}

// TestProvisionRejoinWhileStartingConflicts verifies the (still-blocking)
// rejoin path refuses a session whose detached create-spawn is in flight, so
// it cannot double-spawn.
func TestProvisionRejoinWhileStartingConflicts(t *testing.T) {
	t.Parallel()
	srv, ts, sp := newGatedTestServer(t)

	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"repo": "wrossmorrow/k8s-agents"})
	var created sessions.Metadata
	_ = json.NewDecoder(resp.Body).Decode(&created)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}

	sp.waitSpawnBlocked(t)
	rejoin := postJSONRaw(t, ts.URL+"/api/sessions/"+created.SessionID+"/rejoin", map[string]any{})
	b, _ := io.ReadAll(rejoin.Body)
	_ = rejoin.Body.Close()
	if rejoin.StatusCode != http.StatusConflict {
		t.Fatalf("rejoin-while-starting status = %d, want 409: %s", rejoin.StatusCode, string(b))
	}
	if !strings.Contains(string(b), "provisioning") {
		t.Fatalf("rejoin-while-starting error = %s, want a provisioning message", string(b))
	}
	if n := sp.specCount(); n != 1 {
		t.Fatalf("spawner recorded %d spawns, want 1 (rejoin must not double-spawn)", n)
	}

	sp.releaseSpawn()
	sp.waitDone(t)
	// Drain the settle write explicitly (the cleanup drain covers the
	// race, but this test's assertion is about the settled path being
	// fully quiescent here).
	srv.WaitProvisions()
}

// TestGatedServerCleanupReleasesUnreleasedSpawn pins the failure-path fix:
// if a test ends (or fails) without calling releaseSpawn, the t.Cleanup in
// newGatedTestServer must release the gate itself before draining, so
// WaitProvisions cannot block until the provisionTimeout (5 minutes) and
// the test binary never stalls. This test simply never releases: with the
// defensive release in cleanup it completes promptly, and the settle write
// is drained before t.TempDir removal.
func TestGatedServerCleanupReleasesUnreleasedSpawn(t *testing.T) {
	t.Parallel()
	_, ts, sp := newGatedTestServer(t)

	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"repo": "wrossmorrow/k8s-agents"})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}
	sp.waitSpawnBlocked(t)
	// Deliberately no sp.releaseSpawn(): cleanup must handle it.
}

// TestWaitProvisionsDrainsSettleWrite pins the issue #602 drain: after
// WaitProvisions returns, the detached provisioning goroutine's guarded
// settle write has committed to the store — a direct state read sees the
// settled status with no polling and no in-flight write to race cleanup.
func TestWaitProvisionsDrainsSettleWrite(t *testing.T) {
	t.Parallel()
	srv, ts, sp := newGatedTestServer(t)

	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"repo": "wrossmorrow/k8s-agents"})
	var created sessions.Metadata
	_ = json.NewDecoder(resp.Body).Decode(&created)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}

	sp.waitSpawnBlocked(t)
	sp.releaseSpawn()
	sp.waitDone(t)

	srv.WaitProvisions()
	m, err := srv.state.Get(context.Background(), created.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if m.Status != sessions.StatusActive {
		t.Fatalf("session after WaitProvisions = status %q, want active (settle write must be committed)", m.Status)
	}
}

// TestProvisionReadPathsReportStarting pins that read paths never downgrade a
// starting session to paused while running == false (the active&&!running
// downgrade must not touch it).
func TestProvisionReadPathsReportStarting(t *testing.T) {
	t.Parallel()
	_, ts, sp := newGatedTestServer(t)

	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"repo": "wrossmorrow/k8s-agents"})
	var created sessions.Metadata
	_ = json.NewDecoder(resp.Body).Decode(&created)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}
	sp.waitSpawnBlocked(t)

	m := getSessionJSONByID(t, ts.URL, created.SessionID)
	if m.Status != sessions.StatusStarting || m.Running {
		t.Fatalf("GET session while provisioning = status %q running %v, want starting/false", m.Status, m.Running)
	}

	list := getSessions(t, ts.URL+"/api/sessions")
	lm, ok := findSession(list, created.SessionID)
	if !ok {
		t.Fatalf("provisioning session missing from list: %+v", list)
	}
	if lm.Status != sessions.StatusStarting || lm.Running {
		t.Fatalf("GET list while provisioning = status %q running %v, want starting/false", lm.Status, lm.Running)
	}

	// Release and wait for the success transition to persist (the poll only
	// observes active once the guarded state update has committed), so no
	// detached store write races TempDir cleanup.
	sp.releaseSpawn()
	sp.waitDone(t)
	waitSessionStatus(t, ts.URL, created.SessionID, sessions.StatusActive)
}

// ctxStrictStateStore simulates a ctx-aware store backend (PostgresStateStore
// begins its transaction with the caller's ctx): an already-cancelled ctx
// aborts the update instead of succeeding like the blob store does.
type ctxStrictStateStore struct {
	state.SessionStateStore
}

func (c ctxStrictStateStore) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.SessionStateStore.Update(ctx, id, fn)
}

// TestProvisionTimeoutStillSettlesSession verifies the guarded starting →
// paused transition runs on a context that outlives the spawn: when the
// wedged-spawn timeout fires (the very budget this timeout exists for), the
// update ctx is already cancelled, and a ctx-aware store would fail the
// update and strand the session at "starting".
func TestProvisionTimeoutStillSettlesSession(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newGatedSpawner()
	srv := NewServer(Config{
		Store:            store,
		Spawner:          sp,
		StateStore:       ctxStrictStateStore{state.NewBlobStateStore(store)},
		ProvisionTimeout: 100 * time.Millisecond,
	})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(func() {
		sp.releaseSpawn() // defensive; the spawn may already have settled via the timeout
		srv.WaitProvisions()
		ts.Close()
	})

	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"repo": "wrossmorrow/k8s-agents"})
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}

	sp.waitSpawnBlocked(t)
	// Never release: the spawn stays wedged until the bounded ctx fires.
	m := waitSessionStatus(t, ts.URL, created.SessionID, sessions.StatusPaused)
	if !strings.Contains(m.Error, "context deadline exceeded") {
		t.Fatalf("wedged spawn settled with error %q, want the deadline error", m.Error)
	}
	sp.waitDone(t)
}

// TestBootReconcileStartingSessions verifies the startup sweep re-settles
// sessions stranded at "starting" by a previous hub run: a surviving live
// sandbox becomes active, an orphaned session becomes paused with Error set.
// It also pins the issue-#525 grace window: with minAge > 0, a starting
// session whose UpdatedAt is inside the window is left untouched (a
// restarting web replica must not race a peer's in-flight provisioning).
func TestBootReconcileStartingSessions(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newGatedSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp})

	ctx := context.Background()
	now := time.Now().UTC().Format(time.RFC3339)
	old := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)
	for _, id := range []string{"orphan-starting", "survivor-starting"} {
		meta := &sessions.Metadata{SessionID: id, Status: sessions.StatusStarting, StartedAt: old, UpdatedAt: old}
		if err := srv.state.Save(ctx, meta); err != nil {
			t.Fatal(err)
		}
	}
	sp.setRunning("survivor-starting")
	// A session updated within the grace window must survive a minAge sweep.
	fresh := &sessions.Metadata{SessionID: "fresh-starting", Status: sessions.StatusStarting, StartedAt: now, UpdatedAt: now}
	if err := srv.state.Save(ctx, fresh); err != nil {
		t.Fatal(err)
	}

	srv.ReconcileStartingSessions(time.Minute)

	freshMeta, err := srv.state.Get(ctx, "fresh-starting")
	if err != nil {
		t.Fatal(err)
	}
	if freshMeta.Status != sessions.StatusStarting {
		t.Fatalf("fresh starting session was settled to %q inside the grace window, want starting", freshMeta.Status)
	}

	orphan, err := srv.state.Get(ctx, "orphan-starting")
	if err != nil {
		t.Fatal(err)
	}
	if orphan.Status != sessions.StatusPaused {
		t.Fatalf("orphaned starting session reconciled to %q, want paused", orphan.Status)
	}
	if orphan.Error == "" {
		t.Fatal("orphaned starting session reconciled to paused without an Error")
	}
	survivor, err := srv.state.Get(ctx, "survivor-starting")
	if err != nil {
		t.Fatal(err)
	}
	if survivor.Status != sessions.StatusActive {
		t.Fatalf("surviving starting session reconciled to %q, want active", survivor.Status)
	}

	// minAge = 0 is the immediate single-process sweep: the fresh session is
	// settled too (orphaned — the gated spawner reports nothing running).
	srv.ReconcileStartingSessions(0)
	freshMeta, err = srv.state.Get(ctx, "fresh-starting")
	if err != nil {
		t.Fatal(err)
	}
	if freshMeta.Status != sessions.StatusPaused {
		t.Fatalf("fresh starting session with minAge=0 reconciled to %q, want paused", freshMeta.Status)
	}
}

// stoppedIDs snapshots the spawner's Stop log.
func (g *gatedSpawner) stoppedIDs() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.stopped...)
}

// settleSignalStateStore signals once the settle guard's guarded state
// Update commits a non-nil result, so tests can synchronize with the
// request-detached provisioning goroutine after Spawn has returned (the
// spawner's done channel closes before the settle update runs).
type settleSignalStateStore struct {
	state.SessionStateStore
	settled chan struct{}
	once    sync.Once
}

func (s *settleSignalStateStore) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	out, err := s.SessionStateStore.Update(ctx, id, fn)
	if err == nil && out != nil {
		s.once.Do(func() { close(s.settled) })
	}
	return out, err
}

// TestProvisionDaemonFlushDuringStartingDoesNotStop reproduces issue #355:
// the sandbox daemon's periodic uploader unconditionally re-asserts status
// "active" on every flush (pkg/sessions/uploader.go). A flush ingested while
// the detached create-spawn is still in flight must not settle the session
// out from under the settle guard: the hub-owned "starting" state survives
// the flush, and the healthy, just-provisioned sandbox is never stopped.
func TestProvisionDaemonFlushDuringStartingDoesNotStop(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newGatedSpawner()
	srv := NewServer(Config{
		Store:   store,
		Spawner: sp,
	})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(func() {
		sp.releaseSpawn()
		srv.WaitProvisions()
		ts.Close()
	})

	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"repo": "wrossmorrow/k8s-agents"})
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}

	sp.waitSpawnBlocked(t)

	// The scoped session token the daemon holds (issued at create).
	sessTok, ok := srv.tokens.Get(created.SessionID)
	if !ok {
		t.Fatal("no session token issued for the created session")
	}

	// Simulate the daemon's periodic flush: an unconditional "active"
	// re-assertion for a session the hub still owns as starting.
	body, _ := json.Marshal(map[string]any{
		"session_id": created.SessionID,
		"status":     "active",
	})
	req, err := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+created.SessionID+"/objects/metadata.json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+sessTok)
	req.Header.Set("Content-Type", "application/json")
	flushResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = flushResp.Body.Close()
	if flushResp.StatusCode != http.StatusOK {
		t.Fatalf("daemon flush status = %d, want 200", flushResp.StatusCode)
	}

	// The flush must not settle the hub-owned in-flight state.
	if m := getSessionJSONByID(t, ts.URL, created.SessionID); m.Status != sessions.StatusStarting {
		t.Fatalf("status after daemon flush during starting = %q, want starting preserved", m.Status)
	}

	sp.releaseSpawn()
	sp.waitDone(t)

	// "active" now appears only via the settle guard's guarded transition;
	// the healthy sandbox must survive it.
	m := waitSessionStatus(t, ts.URL, created.SessionID, sessions.StatusActive)
	if !m.Running {
		t.Fatalf("settled session active but running=false: %+v", m)
	}
	// Grace period for any (incorrect) Stop to land before asserting none.
	time.Sleep(100 * time.Millisecond)
	if stopped := sp.stoppedIDs(); len(stopped) != 0 {
		t.Fatalf("spawner stopped %v for a healthy starting session", stopped)
	}
}

// TestProvisionActiveFlipDuringStartingDoesNotStop pins the settle-guard
// contract of issue #355 directly: if the persisted status flips to "active"
// while the spawner reports a live sandbox (e.g. a flush ingested by a
// replica running pre-fix merge rules), the settle treats the session as
// already settled — broadcast active, never Stop the healthy sandbox.
func TestProvisionActiveFlipDuringStartingDoesNotStop(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newGatedSpawner()
	blob := state.NewBlobStateStore(store)
	st := &settleSignalStateStore{
		SessionStateStore: blob,
		settled:           make(chan struct{}),
	}
	srv := NewServer(Config{Store: store, Spawner: sp, StateStore: st})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(func() {
		sp.releaseSpawn()
		srv.WaitProvisions()
		ts.Close()
	})

	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"repo": "wrossmorrow/k8s-agents"})
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}

	sp.waitSpawnBlocked(t)

	// Flip the persisted status to active and mark the sandbox live while
	// the spawn is still gated, simulating a daemon-flip landing mid-settle.
	// Bypass the signal wrapper so only the settle guard's update signals.
	_, uerr := blob.Update(context.Background(), created.SessionID, func(m *sessions.Metadata) (*sessions.Metadata, error) {
		m.Status = sessions.StatusActive
		return m, nil
	})
	if uerr != nil {
		t.Fatal(uerr)
	}
	sp.setRunning(created.SessionID)

	sp.releaseSpawn()
	sp.waitDone(t)

	select {
	case <-st.settled:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for the settle to commit; stops recorded: %v", sp.stoppedIDs())
	}

	if stopped := sp.stoppedIDs(); len(stopped) != 0 {
		t.Fatalf("spawner stopped %v for an active+running session", stopped)
	}
	m := getSessionJSONByID(t, ts.URL, created.SessionID)
	if m.Status != sessions.StatusActive || !m.Running {
		t.Fatalf("session after settle = status %q running %v, want active/true", m.Status, m.Running)
	}
}
