package hub_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestWebRoleSpawnerEndpointsFailClosed verifies the --role=web contract
// (issue #520 review follow-up): a server built without a Spawner serves its
// read API, but every spawner-dependent mutation fails closed with 503
// instead of nil-dereferencing the spawner interface (which either crashes
// the process from the bare provisioning goroutine or leaves a stranded
// "starting" row), and no state is mutated on the way out.
func TestWebRoleSpawnerEndpointsFailClosed(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// No Spawner in Config: exactly the --role=web topology.
	srv := hub.NewServer(hub.Config{Store: store})
	h := srv.Routes()

	// Seed one persisted session so the rejoin guard (which intentionally
	// runs after the 404/409 status checks) is exercised with an existing
	// session.
	seedBoardMeta(t, store, sessions.Metadata{
		SessionID:   "web-nospawn-1",
		Status:      sessions.StatusPaused,
		SessionKind: sessions.KindInteractive,
		StartedAt:   nowISO(),
		UpdatedAt:   nowISO(),
	})

	post := func(path, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(body)))
		r.Host = "localhost"
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}

	for _, path := range []string{
		"/api/sessions",
		"/api/sessions/web-nospawn-1/rejoin",
		"/api/sessions/web-nospawn-1/pause",
		"/api/sessions/web-nospawn-1/close",
		"/api/sessions/web-nospawn-1/fork",
	} {
		w := post(path, `{"size":"medium"}`)
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("POST %s status = %d, want 503 (%s)", path, w.Code, w.Body.String())
		}
	}

	// The /s/{id}/* live-session reverse proxy resolves the daemon endpoint
	// through the spawner and must not panic inside the handler either.
	rProxy := httptest.NewRequest(http.MethodGet, "/s/web-nospawn-1/api/state", nil)
	rProxy.Host = "localhost"
	wProxy := httptest.NewRecorder()
	h.ServeHTTP(wProxy, rProxy)
	if wProxy.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /s/web-nospawn-1/api/state status = %d, want 503 (%s)", wProxy.Code, wProxy.Body.String())
	}

	// No stranded rows: the rejected create never persisted a "starting"
	// metadata entry (only the seeded session exists, still paused).
	rList := httptest.NewRequest(http.MethodGet, "/api/sessions", nil)
	rList.Host = "localhost"
	wList := httptest.NewRecorder()
	h.ServeHTTP(wList, rList)
	if wList.Code != http.StatusOK {
		t.Fatalf("GET /api/sessions status = %d, want 200", wList.Code)
	}
	var listed struct {
		Sessions []struct {
			SessionID string          `json:"session_id"`
			Status    sessions.Status `json:"status"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal(wList.Body.Bytes(), &listed); err != nil {
		t.Fatalf("decode session list: %v", err)
	}
	for _, s := range listed.Sessions {
		if s.Status == sessions.StatusStarting {
			t.Fatalf("stranded starting session in list: %+v", s)
		}
		if s.SessionID == "web-nospawn-1" && s.Status != sessions.StatusPaused {
			t.Fatalf("seeded session mutated by rejected mutations: %+v", s)
		}
	}
}
