package hub_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func dispatchRequest(t *testing.T, h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Host = "127.0.0.1:8787"
	if body != "" || method == http.MethodPost {
		r.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// dispatchAuth posts a JSON body to the internal dispatch surface with the
// given bearer token.
func dispatchPost(t *testing.T, h http.Handler, path, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	r.Host = "127.0.0.1:8787"
	r.Header.Set("Content-Type", "application/json")
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// TestInternalDispatchInertWithoutToken pins the issue #532 inert default:
// with no --internal-dispatch-token configured, all dispatch routes answer
// 404 (as if not mounted) even with a plausible bearer, and no session is
// created.
func TestInternalDispatchInertWithoutToken(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	h := srv.Routes()

	if w := dispatchPost(t, h, "/internal/sessions", "", `{"size":"small"}`); w.Code != http.StatusNotFound {
		t.Fatalf("create without token = %d, want 404 (inert)", w.Code)
	}
	if w := dispatchPost(t, h, "/internal/sessions/whatever/prompt", "anything", `{"prompt":"hi"}`); w.Code != http.StatusNotFound {
		t.Fatalf("prompt without token = %d, want 404 (inert)", w.Code)
	}
	if w := dispatchPost(t, h, "/internal/sessions/whatever/rejoin", "anything", ``); w.Code != http.StatusNotFound {
		t.Fatalf("rejoin without token = %d, want 404 (inert)", w.Code)
	}
	if w := dispatchRequest(t, h, http.MethodGet, "/internal/sessions/whatever/drafts", "anything", ``); w.Code != http.StatusNotFound {
		t.Fatalf("drafts without token = %d, want 404 (inert)", w.Code)
	}
	if w := dispatchPost(t, h, "/internal/sessions/whatever/submit-drafts", "anything", `{}`); w.Code != http.StatusNotFound {
		t.Fatalf("submit-drafts without token = %d, want 404 (inert)", w.Code)
	}
	spawner.mu.Lock()
	spawns := spawner.spawns
	spawner.mu.Unlock()
	if spawns != 0 {
		t.Fatalf("spawns = %d, want 0 (dispatch routes must stay inert)", spawns)
	}
}

// TestInternalDispatchUnauthorized pins the bearer gate: with a token
// configured, a missing or wrong bearer answers 401 (fail-closed, constant-
// time compare per the --deployment-ingest-token precedent).
func TestInternalDispatchUnauthorized(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	for _, tc := range []struct {
		name, method, path, token string
		body                      string
	}{
		{"create without bearer", http.MethodPost, "/internal/sessions", "", `{"size":"small"}`},
		{"create wrong bearer", http.MethodPost, "/internal/sessions", "wrong", `{"size":"small"}`},
		{"prompt without bearer", http.MethodPost, "/internal/sessions/x/prompt", "", `{"prompt":"hi"}`},
		{"prompt wrong bearer", http.MethodPost, "/internal/sessions/x/prompt", "wrong", `{"prompt":"hi"}`},
		{"rejoin without bearer", http.MethodPost, "/internal/sessions/x/rejoin", "", ``},
		{"rejoin wrong bearer", http.MethodPost, "/internal/sessions/x/rejoin", "wrong", ``},
		{"pause without bearer", http.MethodPost, "/internal/sessions/x/pause", "", ``},
		{"pause wrong bearer", http.MethodPost, "/internal/sessions/x/pause", "wrong", ``},
		{"fork without bearer", http.MethodPost, "/internal/sessions/x/fork", "", ``},
		{"fork wrong bearer", http.MethodPost, "/internal/sessions/x/fork", "wrong", ``},
		{"drafts without bearer", http.MethodGet, "/internal/sessions/x/drafts", "", ``},
		{"drafts wrong bearer", http.MethodGet, "/internal/sessions/x/drafts", "wrong", ``},
		{"submit-drafts without bearer", http.MethodPost, "/internal/sessions/x/submit-drafts", "", `{}`},
		{"submit-drafts wrong bearer", http.MethodPost, "/internal/sessions/x/submit-drafts", "wrong", `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if w := dispatchRequest(t, h, tc.method, tc.path, tc.token, tc.body); w.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", w.Code)
			}
		})
	}
}

// TestInternalDispatchCreateHappyPath drives the authorized create endpoint:
// same validation and 201+metadata response as POST /api/sessions, backed by
// the fake Spawner (issue #532 web/ingestor split dispatch).
func TestInternalDispatchCreateHappyPath(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	w := dispatchPost(t, h, "/internal/sessions", "dispatch-secret", `{"name":"slack-follow-up","repo":"o/r","branch":"main","size":"small"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create status = %d: %s", w.Code, w.Body.String())
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.SessionID == "" || meta.Status != sessions.StatusStarting || meta.Repo != "o/r" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	spec := spawner.waitSpawned(t, meta.SessionID)
	if spec.Repo != "o/r" || spec.SessionName != "slack-follow-up" {
		t.Fatalf("spawn spec = %+v", spec)
	}
	// Drain the detached provisioning goroutine (issue #602) before the
	// t.TempDir store removal: its settle write must not race cleanup.
	srv.WaitProvisions()

	// Invalid sizes reuse the create-core validation (400, not 503).
	if w := dispatchPost(t, h, "/internal/sessions", "dispatch-secret", `{"size":"huge"}`); w.Code != http.StatusBadRequest {
		t.Fatalf("invalid size = %d, want 400", w.Code)
	}
}

// fakeCmdDaemon is a pi-sessiond stub that records the /api/cmd commands it
// receives.
type fakeCmdDaemon struct {
	mu       sync.Mutex
	commands []map[string]any
	auths    []string
}

func (d *fakeCmdDaemon) handler(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var cmd map[string]any
		_ = json.Unmarshal(body, &cmd)
		d.mu.Lock()
		d.commands = append(d.commands, cmd)
		d.auths = append(d.auths, r.Header.Get("Authorization"))
		d.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"success":true}`)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (d *fakeCmdDaemon) last(t *testing.T) (map[string]any, string) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.commands) == 0 {
		t.Fatal("daemon received no /api/cmd commands")
	}
	return d.commands[len(d.commands)-1], d.auths[len(d.auths)-1]
}

// answeringCmdDaemon is a pi-sessiond stub that answers every /api/cmd with
// a fixed non-2xx status, for pinning how the hub surfaces daemon-answered
// prompt failures.
type answeringCmdDaemon struct {
	status int
}

func (d *answeringCmdDaemon) handler(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(d.status)
		_, _ = io.WriteString(w, `{"success":false}`)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// bodyCmdDaemon is a pi-sessiond stub that answers /api/cmd with a fixed
// status and body, for pinning how the hub surfaces daemon 2xx rejections
// (pi rejected the prompt or died before acking it).
type bodyCmdDaemon struct {
	status int
	body   string
}

func (d *bodyCmdDaemon) handler(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(d.status)
		_, _ = io.WriteString(w, d.body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// spawnerEndpoint is a minimal hub.Spawner for failure-kind tests: every
// session is live at the one configured endpoint string. gone=true
// simulates a sandbox whose pi died while its stub endpoint still answers
// (the 2xx success:false rejection case): Endpoint keeps resolving so the
// prompt reaches the daemon, while Running reports the sandbox gone.
type spawnerEndpoint struct {
	endpoint string
	gone     bool
}

func (f *spawnerEndpoint) Spawn(context.Context, hub.SpawnSpec) (string, error) {
	return f.endpoint, nil
}
func (f *spawnerEndpoint) Endpoint(string) (string, bool)     { return f.endpoint, true }
func (f *spawnerEndpoint) Running(string) bool                { return !f.gone }
func (f *spawnerEndpoint) WaitExit(context.Context, string)   {}
func (f *spawnerEndpoint) Stop(context.Context, string) error { return nil }
func (f *spawnerEndpoint) CloseAll() error                    { return nil }

// seedClosedSession persists a closed-session metadata object straight into
// the store (before the server's first read), the deterministic way to pin
// the closed-session 409 without a real daemon exit.
func seedClosedSession(t *testing.T, store sessions.Store, id string) {
	t.Helper()
	meta := sessions.Metadata{
		SessionID: id,
		Status:    sessions.StatusClosed,
		StartedAt: "2026-01-01T00:00:00Z",
		UpdatedAt: "2026-01-01T00:01:00Z",
	}
	b, _ := json.Marshal(meta)
	if err := store.Put(context.Background(), sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

// TestInternalDispatchPromptForwarding drives the authorized prompt
// endpoint end-to-end: an active session's prompt is forwarded to the fake
// daemon's POST /api/cmd as a pi "prompt" command with the session bearer.
func TestInternalDispatchPromptForwarding(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	daemon := &fakeCmdDaemon{}
	daemonSrv := daemon.handler(t)
	spawner := &fakeSpawner{endpoint: daemonSrv.URL, running: map[string]bool{}}
	seedClosedSession(t, store, "closed-1")
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	// Create + settle an active session through the public API.
	w := dispatchPost(t, h, "/api/sessions", "", `{"name":"prompted","size":"small"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create status = %d: %s", w.Code, w.Body.String())
	}
	var meta sessions.Metadata
	_ = json.Unmarshal(w.Body.Bytes(), &meta)
	waitForProvisioned(t, h, meta.SessionID, sessions.StatusActive)

	wp := dispatchPost(t, h, "/internal/sessions/"+meta.SessionID+"/prompt", "dispatch-secret", `{"prompt":"please re-run the tests"}`)
	if wp.Code != http.StatusOK {
		t.Fatalf("prompt status = %d: %s", wp.Code, wp.Body.String())
	}
	cmd, auth := daemon.last(t)
	if cmd["type"] != "prompt" || cmd["message"] != "please re-run the tests" || cmd["streamingBehavior"] != "followUp" {
		t.Fatalf("forwarded command = %+v, want a pi prompt with followUp streaming behavior", cmd)
	}
	if _, ok := cmd["content"]; ok {
		t.Fatalf("forwarded command carries a legacy %q key: %+v", "content", cmd)
	}
	if !strings.HasPrefix(auth, "Bearer ") {
		t.Fatalf("forwarded Authorization = %q, want the session bearer", auth)
	}

	// Unknown session: 404.
	if w := dispatchPost(t, h, "/internal/sessions/nope/prompt", "dispatch-secret", `{"prompt":"hi"}`); w.Code != http.StatusNotFound {
		t.Fatalf("unknown session prompt = %d, want 404", w.Code)
	}
	// Closed session: 409 (the caller replies with the resume link).
	if w := dispatchPost(t, h, "/internal/sessions/closed-1/prompt", "dispatch-secret", `{"prompt":"hi"}`); w.Code != http.StatusConflict {
		t.Fatalf("closed session prompt = %d, want 409", w.Code)
	}
	// Sandbox gone (paused): 409 as well.
	spawner.mu.Lock()
	delete(spawner.running, meta.SessionID)
	spawner.mu.Unlock()
	if w := dispatchPost(t, h, "/internal/sessions/"+meta.SessionID+"/prompt", "dispatch-secret", `{"prompt":"hi"}`); w.Code != http.StatusConflict {
		t.Fatalf("paused session prompt = %d, want 409", w.Code)
	}
	// Empty prompt is rejected before touching the daemon.
	if w := dispatchPost(t, h, "/internal/sessions/nope/prompt", "dispatch-secret", `{"prompt":"  "}`); w.Code != http.StatusBadRequest {
		t.Fatalf("empty prompt = %d, want 400", w.Code)
	}
}

// TestInternalDispatchPromptFailureKinds pins the failure-kind split on the
// prompt path: daemon-answered errors keep the daemon's own status (never a
// collapsed 502), and a malformed daemon endpoint answers 422 — so callers
// like the Slack /plan wait loop can retry only the genuinely transient
// startup failures (see TestInternalDispatchPromptFailureCodes for the
// classification codes that drive the decision).
func TestInternalDispatchPromptFailureKinds(t *testing.T) {
	t.Parallel()
	newSrv := func(endpoint string) *hub.Server {
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		return hub.NewServer(hub.Config{Store: store, Spawner: &spawnerEndpoint{endpoint: endpoint}, InternalDispatchToken: "dispatch-secret"})
	}
	seed := func(h http.Handler) string {
		w := dispatchPost(t, h, "/api/sessions", "", `{"name":"failure-kinds","size":"small"}`)
		if w.Code != http.StatusCreated {
			t.Fatalf("create status = %d: %s", w.Code, w.Body.String())
		}
		var meta sessions.Metadata
		_ = json.Unmarshal(w.Body.Bytes(), &meta)
		waitForProvisioned(t, h, meta.SessionID, sessions.StatusActive)
		return meta.SessionID
	}

	// Daemon answers 500: the hub must surface the daemon's status as-is,
	// not collapse it into 502.
	answered := &answeringCmdDaemon{status: http.StatusInternalServerError}
	srv := newSrv(answered.handler(t).URL)
	h := srv.Routes()
	if w := dispatchPost(t, h, "/internal/sessions/"+seed(h)+"/prompt", "dispatch-secret", `{"prompt":"hi"}`); w.Code != http.StatusInternalServerError {
		t.Fatalf("daemon-answered 500 prompt = %d, want 500 (not a collapsed 502)", w.Code)
	}

	// Connect refused (port bound, nothing listening): 502 — the
	// transient startup-window status callers retry.
	srv = newSrv("http://127.0.0.1:9")
	h = srv.Routes()
	if w := dispatchPost(t, h, "/internal/sessions/"+seed(h)+"/prompt", "dispatch-secret", `{"prompt":"hi"}`); w.Code != http.StatusBadGateway {
		t.Fatalf("connect-refused prompt = %d, want 502", w.Code)
	}

	// Malformed endpoint: permanent, so it must answer 422 (not 502),
	// keeping callers' 502 retries clear of a permanent failure.
	srv = newSrv("http://bad endpoint\x7f/x")
	h = srv.Routes()
	w := dispatchPost(t, h, "/internal/sessions/"+seed(h)+"/prompt", "dispatch-secret", `{"prompt":"hi"}`)
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid-endpoint prompt = %d, want 422", w.Code)
	}
	if !strings.Contains(w.Body.String(), "invalid daemon endpoint") {
		t.Fatalf("invalid-endpoint body = %s", w.Body.String())
	}
}

// seedPausedSession persists paused-session metadata straight into the
// store, the deterministic way to pin the resume path (issue #631) without
// a real idle-pause cycle.
func seedPausedSession(t *testing.T, store sessions.Store, id string) {
	t.Helper()
	meta := sessions.Metadata{
		SessionID: id,
		Status:    sessions.StatusPaused,
		StartedAt: "2026-01-01T00:00:00Z",
		UpdatedAt: "2026-01-01T00:01:00Z",
	}
	b, _ := json.Marshal(meta)
	if err := store.Put(context.Background(), sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

// TestInternalDispatchRejoinHappyPath drives the authorized rejoin endpoint
// (issue #631): a paused session is respawned through the Spawner and flips
// back to active (the persisted metadata update drives the SSE broadcast,
// exactly like the public rejoin route).
func TestInternalDispatchRejoinHappyPath(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	seedPausedSession(t, store, "paused-1")
	w := dispatchPost(t, h, "/internal/sessions/paused-1/rejoin", "dispatch-secret", ``)
	if w.Code != http.StatusOK {
		t.Fatalf("rejoin status = %d: %s", w.Code, w.Body.String())
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusActive {
		t.Fatalf("rejoined metadata = %+v, want status active", meta)
	}
	spec := spawner.waitSpawned(t, "paused-1")
	if spec.SessionID != "paused-1" {
		t.Fatalf("spawn spec = %+v, want the paused session id", spec)
	}
	// The active transition is persisted (what broadcastSessionUpdate emits).
	raw, err := store.Get(context.Background(), sessions.MetadataKey("paused-1"))
	if err != nil {
		t.Fatal(err)
	}
	var saved sessions.Metadata
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Status != sessions.StatusActive {
		t.Fatalf("saved metadata = %+v, want status active after rejoin", saved)
	}

	// Unknown session: 404.
	if w := dispatchPost(t, h, "/internal/sessions/nope/rejoin", "dispatch-secret", ``); w.Code != http.StatusNotFound {
		t.Fatalf("unknown session rejoin = %d, want 404", w.Code)
	}
	// Closed session: 409 (fork it instead).
	seedClosedSession(t, store, "closed-rejoin")
	if w := dispatchPost(t, h, "/internal/sessions/closed-rejoin/rejoin", "dispatch-secret", ``); w.Code != http.StatusConflict {
		t.Fatalf("closed session rejoin = %d, want 409", w.Code)
	}
	// Automated CI session: 409.
	automated, err := json.Marshal(sessions.Metadata{SessionID: "ci-rejoin", Status: sessions.StatusPaused, SessionKind: sessions.KindReview})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey("ci-rejoin"), automated, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	if w := dispatchPost(t, h, "/internal/sessions/ci-rejoin/rejoin", "dispatch-secret", ``); w.Code != http.StatusConflict {
		t.Fatalf("automated session rejoin = %d, want 409", w.Code)
	}
}

// TestInternalDispatchRejoinNoSpawner503 pins the fail-closed contract on
// the rejoin dispatch route: a server without a Spawner (the ingestor's own
// wiring shape with no --web-internal-url) answers 503, which the Slack
// auto-resume path falls back to the resume link on.
func TestInternalDispatchRejoinNoSpawner503(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()
	seedPausedSession(t, store, "paused-no-spawner")
	if w := dispatchPost(t, h, "/internal/sessions/paused-no-spawner/rejoin", "dispatch-secret", ``); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("rejoin without spawner = %d, want 503", w.Code)
	}
}

// TestInternalDispatchForkHappyPath pins the internal fork dispatch route
// (issue #787): the authorized fork answers 201 with the forked metadata
// (ForkedFrom points at the source), unknown sources answer 404, a missing
// or wrong bearer answers 401, and a server without a Spawner fails closed
// with 503 — the same contract as the public fork route.
func TestInternalDispatchForkHappyPath(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	seedClosedSession(t, store, "closed-fork-src")
	w := dispatchPost(t, h, "/internal/sessions/closed-fork-src/fork", "dispatch-secret", ``)
	if w.Code != http.StatusCreated {
		t.Fatalf("fork status = %d: %s", w.Code, w.Body.String())
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.SessionID == "" || meta.SessionID == "closed-fork-src" {
		t.Fatalf("fork metadata = %+v, want a fresh session id", meta)
	}
	if meta.ForkedFrom != "closed-fork-src" || meta.Status != sessions.StatusActive {
		t.Fatalf("fork metadata = %+v, want forked_from=closed-fork-src, status active", meta)
	}

	// Unknown source: 404.
	if w := dispatchPost(t, h, "/internal/sessions/nope/fork", "dispatch-secret", ``); w.Code != http.StatusNotFound {
		t.Fatalf("unknown source fork = %d, want 404", w.Code)
	}
	// Missing or wrong bearer: 401 (the bearer gate).
	if w := dispatchPost(t, h, "/internal/sessions/closed-fork-src/fork", "", ``); w.Code != http.StatusUnauthorized {
		t.Fatalf("fork without bearer = %d, want 401", w.Code)
	}
	if w := dispatchPost(t, h, "/internal/sessions/closed-fork-src/fork", "wrong", ``); w.Code != http.StatusUnauthorized {
		t.Fatalf("fork wrong bearer = %d, want 401", w.Code)
	}

	// No Spawner wired (the ingestor's own wiring shape): fail closed 503.
	noSrv := hub.NewServer(hub.Config{Store: store, InternalDispatchToken: "dispatch-secret"})
	seedActiveSession(t, store, "fork-no-spawner-src")
	if w := dispatchPost(t, noSrv.Routes(), "/internal/sessions/fork-no-spawner-src/fork", "dispatch-secret", ``); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("fork without spawner = %d, want 503", w.Code)
	}
}

// dispatchCodeOf extracts the "code" field of a dispatch response body.
func dispatchCodeOf(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var payload struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode dispatch body %s: %v", w.Body.String(), err)
	}
	return payload.Code
}

// TestInternalDispatchPromptFailureCodes pins the classification codes the
// wait loop (Slack /plan) branches on, plus the DispatchError.StartupTransient
// verdict for each kind: only the startup-window transients (endpoint-pending
// 409, hub transport 502, no-spawner 503) are retryable; daemon-answered
// errors (which may arrive AFTER delivery, e.g. the daemon's 504 pi-ack
// timeout) and paused/closed 409s fail fast.
func TestInternalDispatchPromptFailureCodes(t *testing.T) {
	t.Parallel()
	newSrv := func(sp hub.Spawner) *hub.Server {
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		return hub.NewServer(hub.Config{Store: store, Spawner: sp, InternalDispatchToken: "dispatch-secret"})
	}
	seed := func(h http.Handler) string {
		w := dispatchPost(t, h, "/api/sessions", "", `{"name":"failure-codes","size":"small"}`)
		if w.Code != http.StatusCreated {
			t.Fatalf("create status = %d: %s", w.Code, w.Body.String())
		}
		var meta sessions.Metadata
		_ = json.Unmarshal(w.Body.Bytes(), &meta)
		waitForProvisioned(t, h, meta.SessionID, sessions.StatusActive)
		return meta.SessionID
	}

	// Daemon-answered 504 (its pi-ack timeout, possibly after delivery):
	// passthrough status + daemon_answered code, never startup-transient.
	answered := &answeringCmdDaemon{status: http.StatusGatewayTimeout}
	sp := &spawnerEndpoint{endpoint: answered.handler(t).URL}
	h := newSrv(sp).Routes()
	w := dispatchPost(t, h, "/internal/sessions/"+seed(h)+"/prompt", "dispatch-secret", `{"prompt":"hi"}`)
	if w.Code != http.StatusGatewayTimeout || dispatchCodeOf(t, w) != hub.DispatchCodeDaemonAnswered {
		t.Fatalf("daemon-answered 504 prompt = %d %s, want 504 with code %s", w.Code, w.Body.String(), hub.DispatchCodeDaemonAnswered)
	}
	if (&hub.DispatchError{Status: w.Code, Code: hub.DispatchCodeDaemonAnswered}).StartupTransient() {
		t.Fatal("daemon-answered error must not be startup-transient (post-delivery duplicate risk)")
	}

	// Hub transport connect-refused 502: daemon_unreachable code, retryable.
	h = newSrv(&spawnerEndpoint{endpoint: "http://127.0.0.1:9"}).Routes()
	w = dispatchPost(t, h, "/internal/sessions/"+seed(h)+"/prompt", "dispatch-secret", `{"prompt":"hi"}`)
	if w.Code != http.StatusBadGateway || dispatchCodeOf(t, w) != hub.DispatchCodeDaemonUnreachable {
		t.Fatalf("connect-refused prompt = %d %s, want 502 with code %s", w.Code, w.Body.String(), hub.DispatchCodeDaemonUnreachable)
	}
	if !(&hub.DispatchError{Status: w.Code, Code: hub.DispatchCodeDaemonUnreachable}).StartupTransient() {
		t.Fatal("hub transport 502 must be startup-transient")
	}

	// Spawner has no endpoint yet (startup window): endpoint_pending code,
	// retryable.
	fs := &fakeSpawner{endpoint: "http://127.0.0.1:9", running: map[string]bool{}}
	h = newSrv(fs).Routes()
	id := seed(h)
	fs.mu.Lock()
	delete(fs.running, id)
	fs.mu.Unlock()
	w = dispatchPost(t, h, "/internal/sessions/"+id+"/prompt", "dispatch-secret", `{"prompt":"hi"}`)
	if w.Code != http.StatusConflict || dispatchCodeOf(t, w) != hub.DispatchCodeEndpointPending {
		t.Fatalf("endpoint-pending prompt = %d %s, want 409 with code %s", w.Code, w.Body.String(), hub.DispatchCodeEndpointPending)
	}
	if !(&hub.DispatchError{Status: w.Code, Code: hub.DispatchCodeEndpointPending}).StartupTransient() {
		t.Fatal("endpoint-pending 409 must be startup-transient")
	}

	// Paused/closed 409: session_inactive code, terminal (fail fast, no spin).
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedClosedSession(t, store, "closed-code")
	h = hub.NewServer(hub.Config{Store: store, Spawner: &spawnerEndpoint{endpoint: "http://127.0.0.1:9"}, InternalDispatchToken: "dispatch-secret"}).Routes()
	w = dispatchPost(t, h, "/internal/sessions/closed-code/prompt", "dispatch-secret", `{"prompt":"hi"}`)
	if w.Code != http.StatusConflict || dispatchCodeOf(t, w) != hub.DispatchCodeSessionInactive {
		t.Fatalf("closed prompt = %d %s, want 409 with code %s", w.Code, w.Body.String(), hub.DispatchCodeSessionInactive)
	}
	if (&hub.DispatchError{Status: w.Code, Code: hub.DispatchCodeSessionInactive}).StartupTransient() {
		t.Fatal("paused/closed 409 must not be startup-transient (fail fast)")
	}

	// Daemon 200 with {"success": false} (pi rejected the prompt, e.g.
	// "Agent is streaming", and pi is still running): passthrough
	// 502 with the daemon_rejected code — a busy rejection can clear on
	// its own, so the daemon-startup retry loop may retry it, and the
	// caller never sees a false "forwarded prompt".
	busy := &bodyCmdDaemon{status: http.StatusOK, body: `{"success":false,"error":"Agent is streaming"}`}
	h = newSrv(&spawnerEndpoint{endpoint: busy.handler(t).URL}).Routes()
	w = dispatchPost(t, h, "/internal/sessions/"+seed(h)+"/prompt", "dispatch-secret", `{"prompt":"hi"}`)
	if w.Code != http.StatusBadGateway || dispatchCodeOf(t, w) != hub.DispatchCodeDaemonRejected {
		t.Fatalf("daemon-rejected prompt = %d %s, want 502 with code %s", w.Code, w.Body.String(), hub.DispatchCodeDaemonRejected)
	}
	if !strings.Contains(w.Body.String(), "Agent is streaming") {
		t.Fatalf("daemon-rejected body = %s, want the daemon's error message", w.Body.String())
	}
	if !(&hub.DispatchError{Status: w.Code, Code: dispatchCodeOf(t, w)}).StartupTransient() {
		t.Fatal("daemon_rejected 502 must be startup-transient: the prompt was rejected (pi is running), so retrying cannot duplicate the turn")
	}

	if !(&hub.DispatchError{Status: http.StatusConflict, Message: "session is not active"}).StartupTransient() {
		t.Fatal("uncoded 409 must stay startup-transient (wire compat)")
	}
	if (&hub.DispatchError{Status: http.StatusNotFound}).StartupTransient() {
		t.Fatal("404 must not be startup-transient")
	}
}

// TestInternalDispatchPromptDaemonRejectedSandboxGone pins the terminal
// leg of the 2xx-rejection split: a daemon 200 with success:false while
// the sandbox is no longer running (pi died mid-ack, handleExit resolving
// the pending Send as a failure) answers 409 with the daemon_rejected
// code — terminal, so the Slack loop fails fast instead of retrying.
func TestInternalDispatchPromptDaemonRejectedSandboxGone(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dead := &bodyCmdDaemon{status: http.StatusOK, body: `{"success":false,"error":"pi rpc process exited"}`}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: &spawnerEndpoint{endpoint: dead.handler(t).URL, gone: true}, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()
	// Seed active metadata directly: the gone spawner reports the sandbox
	// down from the first read, so the create path settles the session as
	// paused before the prompt could ever reach the daemon.
	seedActiveSession(t, store, "dead-mid-ack")

	wp := dispatchPost(t, h, "/internal/sessions/dead-mid-ack/prompt", "dispatch-secret", `{"prompt":"hi"}`)
	if wp.Code != http.StatusConflict || dispatchCodeOf(t, wp) != hub.DispatchCodeDaemonRejected {
		t.Fatalf("daemon-rejected (sandbox gone) prompt = %d %s, want 409 with code %s", wp.Code, wp.Body.String(), hub.DispatchCodeDaemonRejected)
	}
	if !strings.Contains(wp.Body.String(), "pi rpc process exited") {
		t.Fatalf("daemon-rejected body = %s, want the daemon's error message", wp.Body.String())
	}
	if (&hub.DispatchError{Status: wp.Code, Code: dispatchCodeOf(t, wp)}).StartupTransient() {
		t.Fatal("daemon_rejected with the sandbox gone must not be startup-transient")
	}
}

// seedActiveSession persists active-session metadata straight into the
// store, the deterministic way to pin a live-session prompt without a real
// spawner lifecycle.
func seedActiveSession(t *testing.T, store sessions.Store, id string) {
	t.Helper()
	meta := sessions.Metadata{
		SessionID: id,
		Status:    sessions.StatusActive,
		StartedAt: "2026-01-01T00:00:00Z",
		UpdatedAt: "2026-01-01T00:01:00Z",
	}
	b, _ := json.Marshal(meta)
	if err := store.Put(context.Background(), sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

// TestInternalDispatchCreateNoSpawner503 pins the fail-closed contract: a
// server without a Spawner (the ingestor's own wiring shape) answers 503 on
// the dispatch create endpoint rather than persisting a "starting" row.
func TestInternalDispatchCreateNoSpawner503(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()
	if w := dispatchPost(t, h, "/internal/sessions", "dispatch-secret", `{"size":"small"}`); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("create without spawner = %d, want 503", w.Code)
	}
}

// TestDispatchClientInProcess covers the role=all parity path: with no web
// URL configured, DispatchClient runs the same handler cores in-process
// (create + prompt + error mapping), with no HTTP hop and no bearer gate.
func TestDispatchClientInProcess(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	daemon := &fakeCmdDaemon{}
	daemonSrv := daemon.handler(t)
	spawner := &fakeSpawner{endpoint: daemonSrv.URL, running: map[string]bool{}}
	seedClosedSession(t, store, "closed-1")
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	h := srv.Routes()
	client := srv.Dispatch()

	meta, err := client.CreateSession(context.Background(), hub.DispatchCreateRequest{
		Name: "in-process", Repo: "o/r", Branch: "main", Size: "small",
	})
	if err != nil {
		t.Fatalf("in-process create: %v", err)
	}
	if meta.SessionID == "" || meta.Status != sessions.StatusStarting {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	spawner.waitSpawned(t, meta.SessionID)
	waitForProvisioned(t, h, meta.SessionID, sessions.StatusActive)

	if err := client.PromptSession(context.Background(), meta.SessionID, "ship it"); err != nil {
		t.Fatalf("in-process prompt: %v", err)
	}
	cmd, _ := daemon.last(t)
	if cmd["type"] != "prompt" || cmd["message"] != "ship it" || cmd["streamingBehavior"] != "followUp" {
		t.Fatalf("forwarded command = %+v, want a pi prompt", cmd)
	}

	// Error mapping: unknown session and closed session surface the HTTP
	// statuses the callers branch on.
	var de *hub.DispatchError
	err = client.PromptSession(context.Background(), "nope", "hi")
	if !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("unknown session err = %v, want a 404 DispatchError", err)
	}
	err = client.PromptSession(context.Background(), "closed-1", "hi")
	if !errors.As(err, &de) || de.Status != http.StatusConflict {
		t.Fatalf("closed session err = %v, want a 409 DispatchError", err)
	}
	if !errors.As(err, &de) || de.SessionStatus != string(sessions.StatusClosed) {
		t.Fatalf("closed session err = %v, want SessionStatus %q (issue #631 resume gate)", err, sessions.StatusClosed)
	}

	// Auto-resume parity (issue #631): a paused session resumes in-process
	// (respawned and active again); error mapping matches the HTTP path.
	seedPausedSession(t, store, "paused-inproc")
	if err := client.ResumeSession(context.Background(), "paused-inproc"); err != nil {
		t.Fatalf("in-process resume: %v", err)
	}
	spawner.waitSpawned(t, "paused-inproc")
	err = client.ResumeSession(context.Background(), "nope")
	if !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("unknown session resume err = %v, want a 404 DispatchError", err)
	}
	err = client.ResumeSession(context.Background(), "closed-1")
	if !errors.As(err, &de) || de.Status != http.StatusConflict {
		t.Fatalf("closed session resume err = %v, want a 409 DispatchError", err)
	}
	// Fork parity (issue #787): an in-process fork of the closed session
	// returns the forked metadata (fresh id, ForkedFrom set, active);
	// unknown sources map to 404.
	fork, err := client.ForkSession(context.Background(), "closed-1")
	if err != nil {
		t.Fatalf("in-process fork: %v", err)
	}
	if fork.SessionID == "" || fork.SessionID == "closed-1" || fork.ForkedFrom != "closed-1" || fork.Status != sessions.StatusActive {
		t.Fatalf("in-process fork metadata = %+v, want a fresh active session forked from closed-1", fork)
	}
	if _, err := client.ForkSession(context.Background(), "nope"); !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("unknown session fork err = %v, want a 404 DispatchError", err)
	}
}

// TestDispatchClientRemote drives the split-topology path: DispatchClient
// pointed at a web-tier internal listener authenticates with the dispatch
// token and relays the hub's JSON errors as DispatchError.
func TestDispatchClientRemote(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, InternalDispatchToken: "dispatch-secret"})
	webSrv := httptest.NewServer(srv.Routes())
	t.Cleanup(webSrv.Close)

	client := hub.NewDispatchClient(srv, webSrv.URL, "dispatch-secret")
	meta, err := client.CreateSession(context.Background(), hub.DispatchCreateRequest{Name: "remote", Size: "small"})
	if err != nil {
		t.Fatalf("remote create: %v", err)
	}
	if meta.SessionID == "" {
		t.Fatalf("missing session id: %+v", meta)
	}
	spawner.waitSpawned(t, meta.SessionID)
	// Drain the detached provisioning goroutine before t.TempDir cleanup
	// (issue #602): the settle write must not race directory removal.
	srv.WaitProvisions()

	// Auto-resume over the remote path (issue #631): a paused session
	// resumes through the bearer-authenticated rejoin hop; unknown sessions
	// relay the hub's 404.
	seedPausedSession(t, store, "paused-remote")
	if err := client.ResumeSession(context.Background(), "paused-remote"); err != nil {
		t.Fatalf("remote resume: %v", err)
	}
	spawner.waitSpawned(t, "paused-remote")
	var de *hub.DispatchError
	if err := client.ResumeSession(context.Background(), "nope"); !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("remote unknown resume err = %v, want a 404 DispatchError", err)
	}

	// Fork over the remote path (issue #787): the web tier forks the closed
	// source and the forked metadata comes back; unknown sources relay the
	// hub's 404.
	seedClosedSession(t, store, "closed-remote-fork")
	fork, err := client.ForkSession(context.Background(), "closed-remote-fork")
	if err != nil {
		t.Fatalf("remote fork: %v", err)
	}
	if fork.SessionID == "" || fork.SessionID == "closed-remote-fork" || fork.ForkedFrom != "closed-remote-fork" || fork.Status != sessions.StatusActive {
		t.Fatalf("remote fork metadata = %+v, want a fresh active session forked from closed-remote-fork", fork)
	}
	if _, err := client.ForkSession(context.Background(), "nope"); !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("remote unknown fork err = %v, want a 404 DispatchError", err)
	}

	// Wrong token on the remote path: 401 DispatchError.
	bad := hub.NewDispatchClient(srv, webSrv.URL, "wrong")
	_, err = bad.CreateSession(context.Background(), hub.DispatchCreateRequest{Size: "small"})
	if !errors.As(err, &de) || de.Status != http.StatusUnauthorized {
		t.Fatalf("remote wrong-token err = %v, want a 401 DispatchError", err)
	}
	if _, err := bad.ForkSession(context.Background(), "closed-remote-fork"); !errors.As(err, &de) || de.Status != http.StatusUnauthorized {
		t.Fatalf("remote wrong-token fork err = %v, want a 401 DispatchError", err)
	}
	// Empty dispatch token against a token-configured web tier: the client
	// sends no bearer and the gate rejects 401.
	empty := hub.NewDispatchClient(srv, webSrv.URL, "")
	_, err = empty.CreateSession(context.Background(), hub.DispatchCreateRequest{Size: "small"})
	if !errors.As(err, &de) || de.Status != http.StatusUnauthorized {
		t.Fatalf("remote empty-token err = %v, want a 401 DispatchError", err)
	}
	// An inert web tier (no dispatch token configured): both dispatch
	// routes answer 404, and the client relays that as a DispatchError.
	inertSrv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
	inertWeb := httptest.NewServer(inertSrv.Routes())
	t.Cleanup(inertWeb.Close)
	inert := hub.NewDispatchClient(inertSrv, inertWeb.URL, "whatever")
	_, err = inert.CreateSession(context.Background(), hub.DispatchCreateRequest{Size: "small"})
	if !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("remote inert-web err = %v, want a 404 DispatchError", err)
	}
}

// gatedSpawner blocks the first Spawn for the given session until the test
// releases it, so two concurrent rejoins overlap inside Spawn exactly like
// two rapid Slack thread replies do (PR #635 review).
type gatedSpawner struct {
	fakeSpawner
	mu        sync.Mutex
	calls     int
	firstSeen chan struct{}
	release   chan struct{}
}

func (g *gatedSpawner) Spawn(ctx context.Context, spec hub.SpawnSpec) (string, error) {
	g.mu.Lock()
	g.calls++
	first := g.calls == 1
	g.mu.Unlock()
	if first {
		close(g.firstSeen)
		<-g.release
	}
	return g.fakeSpawner.Spawn(ctx, spec)
}

// TestConcurrentRejoinSerializesSpawn pins the per-session rejoin lock
// (PR #635 review): two overlapping rejoins of the same paused session —
// the auto-resume path makes this routine, not exceptional — must not
// double-spawn. The loser queues on the keyed mutex and, once the winner's
// Spawn has completed, observes the session as running and skips its own
// Spawn.
func TestConcurrentRejoinSerializesSpawn(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := &gatedSpawner{
		fakeSpawner: fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		firstSeen:   make(chan struct{}),
		release:     make(chan struct{}),
	}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: sp, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	seedPausedSession(t, store, "race-1")

	type result struct{ code int }
	done := make(chan result, 2)
	go func() {
		w := dispatchPost(t, h, "/internal/sessions/race-1/rejoin", "dispatch-secret", ``)
		done <- result{w.Code}
	}()
	<-sp.firstSeen // winner is inside Spawn; loser starts now, mid-spawn
	go func() {
		w := dispatchPost(t, h, "/internal/sessions/race-1/rejoin", "dispatch-secret", ``)
		done <- result{w.Code}
	}()
	// Give the loser a head start to reach (unserialized) Spawn before the
	// winner completes; with the keyed lock it parks on the mutex instead.
	time.Sleep(50 * time.Millisecond)
	close(sp.release)

	for i := 0; i < 2; i++ {
		r := <-done
		if r.code != http.StatusOK {
			t.Fatalf("concurrent rejoin status = %d, want 200", r.code)
		}
	}
	sp.mu.Lock()
	calls := sp.calls
	sp.mu.Unlock()
	if calls != 1 {
		t.Fatalf("Spawn calls = %d, want 1 (second rejoin must observe the running session, not race it)", calls)
	}
}

// TestRejoinAbortsIfClosedDuringSpawn pins the guarded rejoin transition
// (PR #635 review): a close that commits while the rejoin's Spawn is in
// flight must not be overwritten by a blind Status=active upsert. The
// rejoin aborts with 409, the closed row survives, and the sandbox spawned
// during the window is stopped instead of left orphaned.
func TestRejoinAbortsIfClosedDuringSpawn(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := &gatedSpawner{
		fakeSpawner: fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		firstSeen:   make(chan struct{}),
		release:     make(chan struct{}),
	}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: sp, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	seedPausedSession(t, store, "close-mid-spawn")

	type result struct {
		code int
		body string
	}
	done := make(chan result, 1)
	go func() {
		w := dispatchPost(t, h, "/internal/sessions/close-mid-spawn/rejoin", "dispatch-secret", ``)
		done <- result{w.Code, w.Body.String()}
	}()
	<-sp.firstSeen // rejoin is inside Spawn; close now commits underneath it

	// A paused session has no live endpoint, so close finalizes the row
	// directly through the state layer.
	creq := httptest.NewRequest(http.MethodPost, "/api/sessions/close-mid-spawn/close", nil)
	creq.Host = "localhost"
	creq.Header.Set("Content-Type", "application/json")
	cw := httptest.NewRecorder()
	h.ServeHTTP(cw, creq)
	if cw.Code != http.StatusOK {
		t.Fatalf("close during spawn window status = %d, want 200: %s", cw.Code, cw.Body.String())
	}

	close(sp.release)

	r := <-done
	if r.code != http.StatusConflict {
		t.Fatalf("rejoin status = %d, want 409: %s", r.code, r.body)
	}
	raw, err := store.Get(context.Background(), sessions.MetadataKey("close-mid-spawn"))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusClosed {
		t.Fatalf("persisted status = %s, want closed (rejoin must not resurrect a session closed during its spawn window)", meta.Status)
	}
	if sp.Running("close-mid-spawn") {
		t.Fatal("sandbox left running after the aborted rejoin; expected it stopped")
	}
}

// cancelStrictStateStore simulates a ctx-aware store backend (the real
// PostgresStateStore begins its transaction with the caller's ctx): an
// already-cancelled ctx aborts the update instead of succeeding like the
// blob store does. Used to pin that the rejoin's final commit is detached
// from request cancellation (PR #635 follow-up review).
type cancelStrictStateStore struct {
	state.SessionStateStore
}

func (c cancelStrictStateStore) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.SessionStateStore.Update(ctx, id, fn)
}

// TestRejoinCommitsActiveDespiteClientCancel pins the PR #635 follow-up
// review fix: the final post-Spawn active transition (and the orphan-stop
// abort branch) commit on a context detached from the request, so an HTTP
// client that disconnects mid-Spawn cannot fail the guarded Update — which
// would otherwise strand the freshly spawned sandbox with stale 'paused'
// metadata (and no Stop, since a canceled ctx is not a rejoinError).
func TestRejoinCommitsActiveDespiteClientCancel(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := &gatedSpawner{
		fakeSpawner: fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		firstSeen:   make(chan struct{}),
		release:     make(chan struct{}),
	}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		StateStore:            cancelStrictStateStore{state.NewBlobStateStore(store)},
		Spawner:               sp,
		InternalDispatchToken: "dispatch-secret",
	})
	h := srv.Routes()

	seedPausedSession(t, store, "cancel-mid-spawn")

	reqCtx, cancelReq := context.WithCancel(context.Background())
	defer cancelReq()
	req := httptest.NewRequest(http.MethodPost, "/internal/sessions/cancel-mid-spawn/rejoin", strings.NewReader("")).WithContext(reqCtx)
	req.Host = "127.0.0.1:8787"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer dispatch-secret")
	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(w, req)
	}()

	<-sp.firstSeen // rejoin is inside Spawn; the HTTP client disconnects now
	cancelReq()
	close(sp.release)
	<-done

	if w.Code != http.StatusOK {
		t.Fatalf("rejoin after client disconnect status = %d, want 200: %s", w.Code, w.Body.String())
	}
	raw, err := store.Get(context.Background(), sessions.MetadataKey("cancel-mid-spawn"))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusActive {
		t.Fatalf("persisted status = %s, want active (client disconnect must not strand the spawned sandbox at paused)", meta.Status)
	}
	if !sp.Running("cancel-mid-spawn") {
		t.Fatal("sandbox not running after successful rejoin")
	}
}

// TestRejoinPreservesConcurrentMetadataUpdate pins the read-modify-write
// final transition (PR #635 review): metadata committed during the
// multi-second Spawn window (here a linkage-only settings PATCH) must
// survive the active transition instead of being reverted to the rejoin's
// stale snapshot.
func TestRejoinPreservesConcurrentMetadataUpdate(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := &gatedSpawner{
		fakeSpawner: fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		firstSeen:   make(chan struct{}),
		release:     make(chan struct{}),
	}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: sp, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	seedPausedSession(t, store, "patch-mid-spawn")

	type result struct {
		code int
		body string
	}
	done := make(chan result, 1)
	go func() {
		w := dispatchPost(t, h, "/internal/sessions/patch-mid-spawn/rejoin", "dispatch-secret", ``)
		done <- result{w.Code, w.Body.String()}
	}()
	<-sp.firstSeen // rejoin is inside Spawn; a settings PATCH lands underneath it

	sreq := httptest.NewRequest(http.MethodPost, "/api/sessions/patch-mid-spawn/settings", strings.NewReader(`{"issue_number":42}`))
	sreq.Host = "localhost"
	sreq.Header.Set("Content-Type", "application/json")
	sw := httptest.NewRecorder()
	h.ServeHTTP(sw, sreq)
	if sw.Code != http.StatusOK {
		t.Fatalf("settings PATCH during spawn window status = %d, want 200: %s", sw.Code, sw.Body.String())
	}

	close(sp.release)

	r := <-done
	if r.code != http.StatusOK {
		t.Fatalf("rejoin status = %d, want 200: %s", r.code, r.body)
	}
	raw, err := store.Get(context.Background(), sessions.MetadataKey("patch-mid-spawn"))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.IssueNumber != 42 {
		t.Fatalf("persisted issue_number = %d, want 42 (rejoin reverted a concurrent metadata update)", meta.IssueNumber)
	}
	if meta.Status != sessions.StatusActive {
		t.Fatalf("persisted status = %s, want active", meta.Status)
	}
}

// teardownSpawner simulates the pause-teardown window: a session whose row
// is already persisted as paused while its sandbox is still up (the daemon
// uploaded status=paused and called onShutdown, but the pod has not been
// reaped yet, so Running is still true). exitOnWait makes WaitExit reap the
// pod, simulating the pod finishing its exit inside the grace window.
type teardownSpawner struct {
	fakeSpawner
	mu         sync.Mutex
	spawnedBy  map[string]int
	exitOnWait map[string]bool
}

func (t *teardownSpawner) Spawn(ctx context.Context, spec hub.SpawnSpec) (string, error) {
	t.mu.Lock()
	t.spawnedBy[spec.SessionID]++
	t.mu.Unlock()
	return t.fakeSpawner.Spawn(ctx, spec)
}

func (t *teardownSpawner) WaitExit(ctx context.Context, id string) {
	if t.exitOnWait[id] {
		t.mu.Lock()
		delete(t.fakeSpawner.running, id)
		t.mu.Unlock()
	}
}

// TestRejoinPausedPodShuttingDown pins the pause-teardown guard (PR #635
// escalated review): during the window between the daemon uploading
// status=paused (+ onShutdown) and the pod actually dying, rejoin must NOT
// report or persist active on the dying daemon — that would send the UI and
// the Slack auto-resume path straight into a daemon that 409s the prompt.
// While the pod is still up, the rejoin fails with 503 (Slack auto-resume
// falls back to the resume link instead of posting a misleading
// "Resumed… could not be delivered" message); once the pod has exited, the
// normal respawn path takes over.
func TestRejoinPausedPodShuttingDown(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := &teardownSpawner{
		fakeSpawner: fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		spawnedBy:   map[string]int{},
		exitOnWait:  map[string]bool{"teardown-exiting": true},
	}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: sp, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	// still-up: paused row + pod that never exits within the grace window.
	seedPausedSession(t, store, "teardown-still-up")
	sp.mu.Lock()
	sp.fakeSpawner.running["teardown-still-up"] = true
	sp.mu.Unlock()
	// exiting: paused row + pod that exits during the grace window.
	seedPausedSession(t, store, "teardown-exiting")
	sp.mu.Lock()
	sp.fakeSpawner.running["teardown-exiting"] = true
	sp.mu.Unlock()

	w := dispatchPost(t, h, "/internal/sessions/teardown-still-up/rejoin", "dispatch-secret", ``)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("rejoin of paused session with live pod = %d, want 503 (must not report active on a shutting-down daemon): %s", w.Code, w.Body.String())
	}
	raw, err := store.Get(context.Background(), sessions.MetadataKey("teardown-still-up"))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusPaused {
		t.Fatalf("persisted status = %s, want paused (rejoin must not flip a teardown-window row to active)", meta.Status)
	}

	// Once the pod has actually exited, the normal respawn path runs and
	// commits the guarded active transition.
	w = dispatchPost(t, h, "/internal/sessions/teardown-exiting/rejoin", "dispatch-secret", ``)
	if w.Code != http.StatusOK {
		t.Fatalf("rejoin after pod exited = %d, want 200: %s", w.Code, w.Body.String())
	}
	var rejoined sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &rejoined); err != nil {
		t.Fatal(err)
	}
	if rejoined.Status != sessions.StatusActive {
		t.Fatalf("rejoined metadata = %+v, want status active", rejoined)
	}
	raw, err = store.Get(context.Background(), sessions.MetadataKey("teardown-exiting"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusActive {
		t.Fatalf("persisted status = %s, want active after respawn", meta.Status)
	}

	sp.mu.Lock()
	spawnedBy := sp.spawnedBy
	sp.mu.Unlock()
	if spawnedBy["teardown-still-up"] != 0 {
		t.Fatalf("Spawn called for the still-up teardown-window session (%d), want 0", spawnedBy["teardown-still-up"])
	}
	if spawnedBy["teardown-exiting"] != 1 {
		t.Fatalf("Spawn calls for the exited session = %d, want 1", spawnedBy["teardown-exiting"])
	}
}

// TestInternalDispatchCloseInertAndUnauthorized extends the issue #532
// inert/unauthorized pins to the issue #632 close route.
func TestInternalDispatchCloseInertAndUnauthorized(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	inertSrv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
	if w := dispatchPost(t, inertSrv.Routes(), "/internal/sessions/whatever/close", "anything", ``); w.Code != http.StatusNotFound {
		t.Fatalf("close without token = %d, want 404 (inert)", w.Code)
	}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()
	if w := dispatchPost(t, h, "/internal/sessions/x/close", "", ``); w.Code != http.StatusUnauthorized {
		t.Fatalf("close without bearer = %d, want 401", w.Code)
	}
	if w := dispatchPost(t, h, "/internal/sessions/x/close", "wrong", ``); w.Code != http.StatusUnauthorized {
		t.Fatalf("close wrong bearer = %d, want 401", w.Code)
	}
}

// TestInternalDispatchCloseHappyPath drives the authorized close endpoint
// (issue #632): a paused session is finalized hub-side through the same
// handleCloseSession core as POST /api/sessions/{id}/close (200 + closed
// metadata); a live session's daemon is POSTed /api/close for the final
// flush; unknown sessions answer 404.
func TestInternalDispatchCloseHappyPath(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	daemon := &fakeCmdDaemon{}
	daemonSrv := daemon.handler(t)
	spawner := &fakeSpawner{endpoint: daemonSrv.URL, running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	// Paused session: finalized directly in the hub (no daemon endpoint).
	seedPausedSession(t, store, "paused-close")
	w := dispatchPost(t, h, "/internal/sessions/paused-close/close", "dispatch-secret", ``)
	if w.Code != http.StatusOK {
		t.Fatalf("close paused status = %d: %s", w.Code, w.Body.String())
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusClosed {
		t.Fatalf("closed metadata = %+v, want status closed", meta)
	}
	raw, err := store.Get(context.Background(), sessions.MetadataKey("paused-close"))
	if err != nil {
		t.Fatal(err)
	}
	var saved sessions.Metadata
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Status != sessions.StatusClosed {
		t.Fatalf("saved metadata = %+v, want status closed after dispatch close", saved)
	}

	// Live session: the daemon receives POST /api/close (final flush).
	seedPausedSession(t, store, "live-close")
	spawner.mu.Lock()
	spawner.running["live-close"] = true
	spawner.mu.Unlock()
	if w := dispatchPost(t, h, "/internal/sessions/live-close/close", "dispatch-secret", ``); w.Code != http.StatusOK {
		t.Fatalf("close live status = %d: %s", w.Code, w.Body.String())
	}
	daemon.mu.Lock()
	closed := len(daemon.commands) > 0
	daemon.mu.Unlock()
	if !closed {
		t.Fatal("live session close did not reach the daemon")
	}

	// Unknown session: 404.
	if w := dispatchPost(t, h, "/internal/sessions/nope/close", "dispatch-secret", ``); w.Code != http.StatusNotFound {
		t.Fatalf("unknown session close = %d, want 404", w.Code)
	}
}

// TestInternalDispatchCloseNoSpawner503 pins the fail-closed contract on the
// close dispatch route: a server without a Spawner answers 503.
func TestInternalDispatchCloseNoSpawner503(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, InternalDispatchToken: "dispatch-secret"})
	seedPausedSession(t, store, "paused-no-spawner-close")
	if w := dispatchPost(t, srv.Routes(), "/internal/sessions/paused-no-spawner-close/close", "dispatch-secret", ``); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("close without spawner = %d, want 503", w.Code)
	}
}

// TestDispatchClientCloseParity pins issue #632 client parity: CloseSession
// runs in-process (role=all; the recorder path has no PathValue, so the id
// recovery in handleCloseSession is what makes it work) and over the
// bearer-authenticated remote hop, mapping a 404 to a DispatchError on both.
func TestDispatchClientCloseParity(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, InternalDispatchToken: "dispatch-secret"})

	// In-process (no web URL configured).
	client := hub.NewDispatchClient(srv, "", "dispatch-secret")
	seedPausedSession(t, store, "close-inproc")
	if err := client.CloseSession(context.Background(), "close-inproc"); err != nil {
		t.Fatalf("in-process close: %v", err)
	}
	var de *hub.DispatchError
	if err := client.CloseSession(context.Background(), "nope"); !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("in-process unknown close err = %v, want a 404 DispatchError", err)
	}

	// Remote (web-tier internal listener with the dispatch bearer).
	webSrv := httptest.NewServer(srv.Routes())
	t.Cleanup(webSrv.Close)
	remote := hub.NewDispatchClient(srv, webSrv.URL, "dispatch-secret")
	seedPausedSession(t, store, "close-remote")
	if err := remote.CloseSession(context.Background(), "close-remote"); err != nil {
		t.Fatalf("remote close: %v", err)
	}
	if err := remote.CloseSession(context.Background(), "nope"); !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("remote unknown close err = %v, want a 404 DispatchError", err)
	}
}

// TestDispatchClientPauseParity pins issue #776 client parity: PauseSession
// runs in-process (role=all; the recorder path has no PathValue, so the id
// recovery in handlePauseSession is what makes it work) and over the
// bearer-authenticated remote hop, mapping a 404 to a DispatchError on both.
func TestDispatchClientPauseParity(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, InternalDispatchToken: "dispatch-secret"})

	// In-process (no web URL configured).
	client := hub.NewDispatchClient(srv, "", "dispatch-secret")
	seedPausedSession(t, store, "pause-inproc")
	if err := client.PauseSession(context.Background(), "pause-inproc"); err != nil {
		t.Fatalf("in-process pause: %v", err)
	}
	var de *hub.DispatchError
	if err := client.PauseSession(context.Background(), "nope"); !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("in-process unknown pause err = %v, want a 404 DispatchError", err)
	}

	// Remote (web-tier internal listener with the dispatch bearer).
	webSrv := httptest.NewServer(srv.Routes())
	t.Cleanup(webSrv.Close)
	remote := hub.NewDispatchClient(srv, webSrv.URL, "dispatch-secret")
	seedPausedSession(t, store, "pause-remote")
	if err := remote.PauseSession(context.Background(), "pause-remote"); err != nil {
		t.Fatalf("remote pause: %v", err)
	}
	if err := remote.PauseSession(context.Background(), "nope"); !errors.As(err, &de) || de.Status != http.StatusNotFound {
		t.Fatalf("remote unknown pause err = %v, want a 404 DispatchError", err)
	}
}

// TestInternalDispatchPauseHappyPath drives the authorized pause endpoint
// (issue #776): a paused session's daemon is never contacted (the pause core
// is idempotent with no live endpoint), a live session's daemon is POSTed
// /api/pause for the pause-to-zero handoff, and unknown sessions answer 404.
func TestInternalDispatchPauseHappyPath(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	daemon := &fakeCmdDaemon{}
	daemonSrv := daemon.handler(t)
	spawner := &fakeSpawner{endpoint: daemonSrv.URL, running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner, InternalDispatchToken: "dispatch-secret"})
	h := srv.Routes()

	// Paused session: no live endpoint, so the pause is a hub-side no-op 200
	// with the paused metadata echoed back.
	seedPausedSession(t, store, "paused-pause")
	w := dispatchPost(t, h, "/internal/sessions/paused-pause/pause", "dispatch-secret", ``)
	if w.Code != http.StatusOK {
		t.Fatalf("pause paused status = %d: %s", w.Code, w.Body.String())
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusPaused {
		t.Fatalf("paused metadata = %+v, want status paused", meta)
	}

	// Live session: the daemon receives POST /api/pause (pause-to-zero).
	seedPausedSession(t, store, "live-pause")
	spawner.mu.Lock()
	spawner.running["live-pause"] = true
	spawner.mu.Unlock()
	if w := dispatchPost(t, h, "/internal/sessions/live-pause/pause", "dispatch-secret", ``); w.Code != http.StatusOK {
		t.Fatalf("pause live status = %d: %s", w.Code, w.Body.String())
	}
	daemon.mu.Lock()
	paused := len(daemon.commands) > 0
	daemon.mu.Unlock()
	if !paused {
		t.Fatal("live session pause did not reach the daemon")
	}

	// Unknown session: 404.
	if w := dispatchPost(t, h, "/internal/sessions/nope/pause", "dispatch-secret", ``); w.Code != http.StatusNotFound {
		t.Fatalf("unknown session pause = %d, want 404", w.Code)
	}
}

// TestInternalDispatchPauseNoSpawner503 pins the fail-closed contract on the
// pause dispatch route: a server without a Spawner answers 503.
func TestInternalDispatchPauseNoSpawner503(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, InternalDispatchToken: "dispatch-secret"})
	seedPausedSession(t, store, "paused-no-spawner-pause")
	if w := dispatchPost(t, srv.Routes(), "/internal/sessions/paused-no-spawner-pause/pause", "dispatch-secret", ``); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("pause without spawner = %d, want 503", w.Code)
	}
}

type splitTestTokens struct{}

func (splitTestTokens) Token(context.Context) (string, error) { return "test-token", nil }

func seedSplitDraftTranscript(t *testing.T, store sessions.Store, id, text string) {
	t.Helper()
	quoted, err := json.Marshal(text)
	if err != nil {
		t.Fatal(err)
	}
	rec := fmt.Sprintf(`{"role":"assistant","content":[{"type":"text","text":%s}]}`, quoted)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	if _, err := zw.Write([]byte(rec + "\n")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.PartsPrefix(id)+"part-000000000000.jsonl.gz", gz.Bytes(), sessions.PartContentType); err != nil {
		t.Fatal(err)
	}
}

// TestSplitTopologyPlannerDraftsAndSubmit exercises the web+ingestor split:
// web owns the object store, Spawner, and GitHub App token provider; ingestor
// has an UnconfiguredStore and nil Spawner and talks to web strictly through
// DispatchClient over HTTP.
func TestSplitTopologyPlannerDraftsAndSubmit(t *testing.T) {
	t.Parallel()
	const secret = "split-secret"

	var (
		mu        sync.Mutex
		issues    []struct{ Title, Body string }
		comments  = map[int][]string{}
		failTitle string
	)
	ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(parts) == 4 && parts[3] == "issues" && r.Method == http.MethodPost {
			var p struct{ Title, Body string }
			_ = json.NewDecoder(r.Body).Decode(&p)
			if failTitle != "" && p.Title == failTitle {
				w.WriteHeader(http.StatusInternalServerError)
				fmt.Fprint(w, `{"message":"child failed"}`)
				return
			}
			issues = append(issues, struct{ Title, Body string }{p.Title, p.Body})
			n := len(issues)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"number":%d,"html_url":"https://github.com/o/r/issues/%d"}`, n, n)
			return
		}
		if len(parts) == 6 && parts[3] == "issues" && parts[5] == "comments" && r.Method == http.MethodPost {
			var n int
			_, _ = fmt.Sscanf(parts[4], "%d", &n)
			var p struct{ Body string }
			_ = json.NewDecoder(r.Body).Decode(&p)
			comments[n] = append(comments[n], p.Body)
			fmt.Fprintf(w, `{"html_url":"https://github.com/o/r/issues/%d#comment"}`, n)
			return
		}
		http.Error(w, "unexpected request: "+r.URL.Path, http.StatusNotFound)
	}))
	t.Cleanup(ghSrv.Close)

	var daemonClosed bool
	daemonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/close" {
			mu.Lock()
			daemonClosed = true
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(daemonSrv.Close)

	webStore, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sharedState := state.NewBlobStateStore(webStore)
	web := hub.NewServer(hub.Config{
		Store:                  webStore,
		StateStore:             sharedState,
		Spawner:                &fakeSpawner{endpoint: daemonSrv.URL, running: map[string]bool{}},
		GitHubAPIBaseURL:       ghSrv.URL,
		GitHubAppTokenProvider: splitTestTokens{},
		InternalDispatchToken:  secret,
	})
	t.Cleanup(web.WaitProvisions)
	webTS := httptest.NewServer(web.Routes())
	t.Cleanup(webTS.Close)

	const unconfiguredReason = "role=ingestor has no object store"
	ingestor := hub.NewServer(hub.Config{
		Store:                  sessions.NewUnconfiguredStore(unconfiguredReason),
		StateStore:             sharedState,
		GitHubAppTokenProvider: splitTestTokens{},
		InternalDispatchToken:  secret,
		WebInternalURL:         webTS.URL,
	})
	ctx := context.Background()

	// Create a planner session via ingestor -> web dispatch.
	created, err := ingestor.Dispatch().CreateSession(ctx, hub.DispatchCreateRequest{
		Name: "Slack /plan: split test",
		Repo: "o/r",
		Kind: string(sessions.KindPlanner),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	id := created.SessionID

	// Direct calls on ingestor fail loud (never silently return empty drafts).
	if _, err := ingestor.PlannerDrafts(ctx, id); err == nil || !strings.Contains(err.Error(), unconfiguredReason) {
		t.Fatalf("direct ingestor.PlannerDrafts err = %v, want %q", err, unconfiguredReason)
	}
	if _, err := ingestor.SubmitPlannerDrafts(ctx, id, ""); err == nil || !strings.Contains(err.Error(), unconfiguredReason) {
		t.Fatalf("direct ingestor.SubmitPlannerDrafts err = %v, want %q", err, unconfiguredReason)
	}

	chain := "<!-- BEGIN issue-draft -->\nTitle: Parent issue\n## Problem\nParent body.\n<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Child issue\nDepends on: Parent issue\n## Problem\nChild body.\n<!-- END issue-draft -->\n"
	seedSplitDraftTranscript(t, webStore, id, chain)

	drafts, err := ingestor.Dispatch().PlannerDrafts(ctx, id)
	if err != nil {
		t.Fatalf("Dispatch.PlannerDrafts: %v", err)
	}
	if len(drafts) != 2 || drafts[0].Title != "Parent issue" || drafts[1].Title != "Child issue" {
		t.Fatalf("drafts = %+v, want [Parent issue, Child issue]", drafts)
	}

	subs, err := ingestor.Dispatch().SubmitPlannerDraftsSelected(ctx, id, hub.PlannerDraftModeSolve, []int{0})
	if err != nil || len(subs) != 1 || subs[0].IssueNumber != 1 || !subs[0].Solve {
		t.Fatalf("selected subs = %+v err=%v, want 1 solved issue #1", subs, err)
	}

	subs, err = ingestor.Dispatch().SubmitPlannerDrafts(ctx, id, hub.PlannerDraftModeSolve)
	if err != nil || len(subs) != 2 || !subs[0].Reused || subs[1].IssueNumber != 2 {
		t.Fatalf("full subs = %+v err=%v, want reused #1 + created #2", subs, err)
	}
	mu.Lock()
	if len(issues) != 2 || !strings.Contains(issues[1].Body, "Depends on #1") || len(comments[1]) != 1 || len(comments[2]) != 1 {
		mu.Unlock()
		t.Fatalf("issues=%+v comments=%+v, want Depends on #1 and /solve on both", issues, comments)
	}
	failTitle = "Child issue"
	mu.Unlock()

	// Partial failure preserves created submission (#3) across the HTTP hop.
	partial, err := ingestor.Dispatch().CreateSession(ctx, hub.DispatchCreateRequest{
		Name: "Slack /plan: partial",
		Repo: "o/r",
		Kind: string(sessions.KindPlanner),
	})
	if err != nil {
		t.Fatalf("CreateSession partial: %v", err)
	}
	seedSplitDraftTranscript(t, webStore, partial.SessionID, chain)
	pSubs, pErr := ingestor.Dispatch().SubmitPlannerDrafts(ctx, partial.SessionID, "")
	if pErr == nil || !strings.Contains(pErr.Error(), "child failed") {
		t.Fatalf("partial err = %v, want child failed error", pErr)
	}
	if len(pSubs) != 1 || pSubs[0].IssueNumber != 3 {
		t.Fatalf("partial subs = %+v, want preserved submission #3", pSubs)
	}

	// Close via ingestor -> web dispatch (live session forwards POST /api/close).
	if err := ingestor.Dispatch().CloseSession(ctx, id); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	mu.Lock()
	gotClosed := daemonClosed
	mu.Unlock()
	if !gotClosed {
		t.Fatal("CloseSession did not forward POST /api/close to the live daemon")
	}
}

// TestSplitTopologyTaskSubmit exercises the task-backed submit pipeline
// (issue #698) over the web+ingestor split: the ingestor lists and submits
// TaskStore tasks through the web tier (which owns the task store, object
// store, and Spawner), native dependencies resolve across the hop in
// topological order, and a zero-task session falls back to the legacy
// transcript draft path.
func TestSplitTopologyTaskSubmit(t *testing.T) {
	t.Parallel()
	const secret = "split-secret-task"

	var (
		mu       sync.Mutex
		issues   []struct{ Title, Body string }
		comments = map[int][]string{}
	)
	ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(parts) == 4 && parts[3] == "issues" && r.Method == http.MethodPost {
			var p struct{ Title, Body string }
			_ = json.NewDecoder(r.Body).Decode(&p)
			issues = append(issues, struct{ Title, Body string }{p.Title, p.Body})
			n := len(issues)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"number":%d,"html_url":"https://github.com/o/r/issues/%d"}`, n, n)
			return
		}
		if len(parts) == 6 && parts[3] == "issues" && parts[5] == "comments" && r.Method == http.MethodPost {
			var n int
			_, _ = fmt.Sscanf(parts[4], "%d", &n)
			var p struct{ Body string }
			_ = json.NewDecoder(r.Body).Decode(&p)
			comments[n] = append(comments[n], p.Body)
			fmt.Fprintf(w, `{"html_url":"https://github.com/o/r/issues/%d#comment"}`, n)
			return
		}
		http.Error(w, "unexpected request: "+r.URL.Path, http.StatusNotFound)
	}))
	t.Cleanup(ghSrv.Close)

	webStore, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sharedState := state.NewBlobStateStore(webStore)
	webTasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = webTasks.Close() })
	web := hub.NewServer(hub.Config{
		Store:                  webStore,
		StateStore:             sharedState,
		Tasks:                  webTasks,
		Spawner:                &fakeSpawner{running: map[string]bool{}},
		GitHubAPIBaseURL:       ghSrv.URL,
		GitHubAppTokenProvider: splitTestTokens{},
		InternalDispatchToken:  secret,
	})
	web.WaitProvisions()
	webTS := httptest.NewServer(web.Routes())
	t.Cleanup(webTS.Close)

	ingestor := hub.NewServer(hub.Config{
		Store:                  sessions.NewUnconfiguredStore("role=ingestor has no object store"),
		StateStore:             sharedState,
		GitHubAppTokenProvider: splitTestTokens{},
		InternalDispatchToken:  secret,
		WebInternalURL:         webTS.URL,
	})
	ctx := context.Background()

	created, err := ingestor.Dispatch().CreateSession(ctx, hub.DispatchCreateRequest{
		Name: "Slack /plan: split tasks",
		Repo: "o/r",
		Kind: string(sessions.KindPlanner),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	id := created.SessionID

	// Seed the task rows (as the planner's MCP task tooling would): the
	// child is created first but depends on the base — the join table drives
	// submission order, not creation order.
	for _, task := range []*state.Task{
		{ID: "task-child", Repo: "o/r", Title: "TaskChild", Body: "Depends on: TaskBase\n\n## Problem\nC.", Status: state.TaskStatusDraft, PlannerSessionID: id},
		{ID: "task-base", Repo: "o/r", Title: "TaskBase", Body: "## Problem\nB.", Status: state.TaskStatusDraft, PlannerSessionID: id},
	} {
		if err := webTasks.CreateTask(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	if err := webTasks.SetDependencies(ctx, "task-child", []string{"task-base"}); err != nil {
		t.Fatal(err)
	}

	// Listing crosses the hop (GET /internal/sessions/{id}/tasks); a wrong
	// dispatch token never reaches the pipeline.
	tasks, err := ingestor.Dispatch().PlannerTasks(ctx, id)
	if err != nil || len(tasks) != 2 {
		t.Fatalf("Dispatch.PlannerTasks = %+v err = %v, want the 2 seeded tasks", tasks, err)
	}
	if _, err := hub.NewDispatchClient(web, webTS.URL, "wrong-token").PlannerTasks(ctx, id); err == nil {
		t.Fatal("wrong dispatch token must not list tasks")
	}

	// Batch submit through the hop: dependency order holds across HTTP,
	// the child's body rewrites to "Depends on #1", and solve mode
	// dispatches /solve on both (the base is satisfied by the batch).
	subs, err := ingestor.Dispatch().SubmitTasks(ctx, id, hub.PlannerDraftModeSolve, nil)
	if err != nil || len(subs) != 2 {
		t.Fatalf("Dispatch.SubmitTasks = %+v err = %v, want 2 submissions", subs, err)
	}
	mu.Lock()
	if len(issues) != 2 || issues[0].Title != "TaskBase" || issues[1].Title != "TaskChild" {
		mu.Unlock()
		t.Fatalf("issues = %+v, want TaskBase then TaskChild", issues)
	}
	if !strings.Contains(issues[1].Body, "Depends on #1") || strings.Contains(issues[1].Body, "Depends on: TaskBase") {
		mu.Unlock()
		t.Fatalf("child body = %q, want Depends on #1", issues[1].Body)
	}
	if len(comments[1]) != 1 || len(comments[2]) != 1 {
		mu.Unlock()
		t.Fatalf("comments = %+v, want /solve on both issues", comments)
	}
	mu.Unlock()
	for _, taskID := range []string{"task-base", "task-child"} {
		task, terr := webTasks.GetTask(ctx, taskID)
		if terr != nil || task.Status != state.TaskStatusSolving || task.ExternalRef == nil {
			t.Fatalf("task %s = %+v err = %v, want solving with an external_ref", taskID, task, terr)
		}
	}

	// Single-task submit through the hop.
	late := &state.Task{ID: "task-late", Repo: "o/r", Title: "TaskLate", Body: "## Problem\nL.", Status: state.TaskStatusDraft, PlannerSessionID: id}
	if err := webTasks.CreateTask(ctx, late); err != nil {
		t.Fatal(err)
	}
	if _, err := ingestor.Dispatch().SubmitTask(ctx, "task-late", ""); err != nil {
		t.Fatalf("Dispatch.SubmitTask: %v", err)
	}
	mu.Lock()
	if len(issues) != 3 || issues[2].Title != "TaskLate" {
		mu.Unlock()
		t.Fatalf("Dispatch.SubmitTask issues = %+v, want TaskLate as #3", issues)
	}
	mu.Unlock()
	lateRow, err := webTasks.GetTask(ctx, "task-late")
	if err != nil || lateRow.Status != state.TaskStatusSubmitted || lateRow.ExternalRef == nil || lateRow.ExternalRef.Number != 3 {
		t.Fatalf("task-late = %+v err = %v, want submitted with external_ref #3", lateRow, err)
	}

	// Zero-task session: batch submit falls back to the legacy transcript
	// path across the hop (issues #4 and #5, no comments in create-only mode).
	chain := "<!-- BEGIN issue-draft -->\nTitle: Parent issue\n## Problem\nParent body.\n<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Child issue\nDepends on: Parent issue\n## Problem\nChild body.\n<!-- END issue-draft -->\n"
	created2, err := ingestor.Dispatch().CreateSession(ctx, hub.DispatchCreateRequest{
		Name: "Slack /plan: split tasks fallback",
		Repo: "o/r",
		Kind: string(sessions.KindPlanner),
	})
	if err != nil {
		t.Fatalf("CreateSession fallback: %v", err)
	}
	seedSplitDraftTranscript(t, webStore, created2.SessionID, chain)
	if tasks, err := ingestor.Dispatch().PlannerTasks(ctx, created2.SessionID); err != nil || len(tasks) != 0 {
		t.Fatalf("fallback PlannerTasks = %+v err = %v, want empty", tasks, err)
	}
	fSubs, err := ingestor.Dispatch().SubmitTasks(ctx, created2.SessionID, "", nil)
	if err != nil || len(fSubs) != 2 {
		t.Fatalf("fallback subs = %+v err = %v, want the 2 transcript drafts", fSubs, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(issues) != 5 || issues[3].Title != "Parent issue" || issues[4].Title != "Child issue" {
		t.Fatalf("fallback issues = %+v, want the transcript chain as #4/#5", issues)
	}
	if !strings.Contains(issues[4].Body, "Depends on #4") {
		t.Fatalf("fallback child body = %q, want Depends on #4", issues[4].Body)
	}
}

// TestDispatchClientSubmitVerified covers the fingerprint-verified submit
// seam (issue #656 review) on both DispatchClient paths: in-process
// (role=all) delegates to Server.SubmitPlannerDraftsSelectedVerified, and
// the remote hop carries the fingerprints in the submit-drafts body so the
// web tier re-verifies them inside its own post-flush pipeline. A mismatched
// fingerprint fails closed with no issue created on either path; degenerate
// arguments fail closed before any HTTP call (an empty fingerprints map must
// never silently degrade to the unverified path).
func TestDispatchClientSubmitVerified(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	issues := 0
	ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/issues") {
			http.Error(w, "unexpected request: "+r.URL.Path, http.StatusNotFound)
			return
		}
		issues++
		n := issues
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"number":%d,"html_url":"https://github.com/o/r/issues/%d"}`, n, n)
	}))
	t.Cleanup(ghSrv.Close)

	seedVerifiedSession := func(t *testing.T, store sessions.Store, id string) {
		t.Helper()
		meta := sessions.Metadata{
			SessionID:   id,
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusActive,
			Repo:        "o/r",
		}
		b, _ := json.Marshal(meta)
		if err := store.Put(context.Background(), sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
		seedSplitDraftTranscript(t, store, id,
			"<!-- BEGIN issue-draft -->\nTitle: Alpha\n## Problem\na\n<!-- END issue-draft -->\n"+
				"<!-- BEGIN issue-draft -->\nTitle: Bravo\n## Problem\nb\n<!-- END issue-draft -->\n")
	}

	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                  store,
		GitHubAPIBaseURL:       ghSrv.URL,
		GitHubAppTokenProvider: splitTestTokens{},
		InternalDispatchToken:  "verify-secret",
	})
	seedVerifiedSession(t, store, "sess-ver-inproc")
	seedVerifiedSession(t, store, "sess-ver-remote")

	ctx := context.Background()
	alphaFP := draftseam.TitleFingerprint("Alpha")

	// In-process (role=all): matching fingerprint submits; a mismatch fails
	// closed with the pipeline's re-drafted refusal and creates nothing.
	inproc := hub.NewDispatchClient(srv, "", "")
	if _, err := inproc.SubmitPlannerDraftsSelectedVerified(ctx, "sess-ver-inproc", "", []int{0}, map[int]string{0: draftseam.TitleFingerprint("Wrong draft")}); err == nil || !strings.Contains(err.Error(), "re-drafted") {
		t.Fatalf("in-process mismatch err = %v, want a re-drafted refusal", err)
	}
	mu.Lock()
	if issues != 0 {
		mu.Unlock()
		t.Fatal("mismatched fingerprint must not create issues")
	}
	mu.Unlock()
	subs, err := inproc.SubmitPlannerDraftsSelectedVerified(ctx, "sess-ver-inproc", "", []int{0}, map[int]string{0: alphaFP})
	if err != nil || len(subs) != 1 || subs[0].Title != "Alpha" || subs[0].IssueNumber != 1 {
		t.Fatalf("in-process verified subs = %+v err=%v, want Alpha #1", subs, err)
	}

	// Remote (split-role): the fingerprints ride the submit-drafts body and
	// the web tier re-verifies them — a mismatch still fails closed across
	// the HTTP hop, and a match submits.
	webTS := httptest.NewServer(srv.Routes())
	t.Cleanup(webTS.Close)
	remote := hub.NewDispatchClient(srv, webTS.URL, "verify-secret")
	if _, err := remote.SubmitPlannerDraftsSelectedVerified(ctx, "sess-ver-remote", "", []int{1}, map[int]string{1: draftseam.TitleFingerprint("Wrong draft")}); err == nil || !strings.Contains(err.Error(), "re-drafted") {
		t.Fatalf("remote mismatch err = %v, want a re-drafted refusal", err)
	}
	mu.Lock()
	if issues != 1 {
		mu.Unlock()
		t.Fatal("remote mismatched fingerprint must not create issues")
	}
	mu.Unlock()
	subs, err = remote.SubmitPlannerDraftsSelectedVerified(ctx, "sess-ver-remote", "", []int{1}, map[int]string{1: draftseam.TitleFingerprint("Bravo")})
	if err != nil || len(subs) != 1 || subs[0].Title != "Bravo" || subs[0].IssueNumber != 2 {
		t.Fatalf("remote verified subs = %+v err=%v, want Bravo #2", subs, err)
	}

	// Degenerate arguments fail closed before the HTTP hop.
	if _, err := remote.SubmitPlannerDraftsSelectedVerified(ctx, "sess-ver-remote", "", []int{0}, nil); err == nil {
		t.Fatal("nil fingerprints must fail closed")
	}
	if _, err := remote.SubmitPlannerDraftsSelectedVerified(ctx, "sess-ver-remote", "", nil, map[int]string{0: alphaFP}); err == nil {
		t.Fatal("nil indices must fail closed")
	}
	mu.Lock()
	defer mu.Unlock()
	if issues != 2 {
		t.Fatalf("issues = %d, want exactly the two verified submissions", issues)
	}
}
