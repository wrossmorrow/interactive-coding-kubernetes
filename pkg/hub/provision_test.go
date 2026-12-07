package hub

import (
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

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// gatedSpawner blocks every Spawn until release, then either fails (err set)
// or marks the session running. done is closed when the blocked Spawn returns
// so tests can synchronize with the request-detached provisioning goroutine.
type gatedSpawner struct {
	mu      sync.Mutex
	release chan struct{}
	err     error
	specs   []SpawnSpec
	running map[string]bool
	done    chan struct{}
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
	select {
	case <-g.release:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	defer close(g.done)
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

func (g *gatedSpawner) WaitExit(context.Context, string)   {}
func (g *gatedSpawner) Stop(context.Context, string) error { return nil }
func (g *gatedSpawner) CloseAll() error                    { return nil }

func (g *gatedSpawner) releaseSpawn() { close(g.release) }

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

func newGatedTestServer(t *testing.T) (*httptest.Server, *gatedSpawner) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newGatedSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	return ts, sp
}

// TestProvisionCreateDetachesSpawnFromRequest verifies the core of issue
// #348: create answers 201 with status "starting" while the spawn is still
// in flight, and the spawn survives cancellation of the create request's
// context, flipping the session to active once the sandbox is up.
func TestProvisionCreateDetachesSpawnFromRequest(t *testing.T) {
	t.Parallel()
	ts, sp := newGatedTestServer(t)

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
	ts, sp := newGatedTestServer(t)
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
	ts, sp := newGatedTestServer(t)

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
}

// TestProvisionRejoinWhileStartingConflicts verifies the (still-blocking)
// rejoin path refuses a session whose detached create-spawn is in flight, so
// it cannot double-spawn.
func TestProvisionRejoinWhileStartingConflicts(t *testing.T) {
	t.Parallel()
	ts, sp := newGatedTestServer(t)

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
}

// TestProvisionReadPathsReportStarting pins that read paths never downgrade a
// starting session to paused while running == false (the active&&!running
// downgrade must not touch it).
func TestProvisionReadPathsReportStarting(t *testing.T) {
	t.Parallel()
	ts, sp := newGatedTestServer(t)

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
