package hub_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestSinglePortRoutingUnchanged verifies that the default single-listener
// wiring (Routes, used when INTERNAL_LISTEN_ADDR is unset) keeps serving every
// route: /mcp, /internal/*, /api/health, and the browser-facing UI/API.
func TestSinglePortRoutingUnchanged(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
	})
	h := srv.Routes()

	// Health probe is served (unguarded, so no Host requirement).
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/health = %d, want 200", rec.Code)
	}

	// /healthz is also served on the single listener (chart startupProbe).
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", rec.Code)
	}

	// MCP endpoint is served and rejects an unauthenticated token.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`)))
	if rec.Code == http.StatusNotFound {
		t.Fatalf("POST /mcp returned 404; want non-404 (401 unauthenticated)")
	}

	// Internal ingest API is served and rejects an unauthenticated request.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions", nil))
	if rec.Code == http.StatusNotFound {
		t.Fatalf("GET /internal/analyst/sessions returned 404; want non-404 (401 unauthenticated)")
	}

	// Public API is served under the browser Host guard.
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/models", nil)
	req.Host = "localhost"
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/models = %d, want 200", rec.Code)
	}
}

// TestPublicRoutesInternalRoutesSplit verifies the public listener (split-port
// mode): UI/API/WS are served, /internal/* and /mcp 404, and /healthz /readyz
// are not mounted here.
func TestPublicRoutesInternalRoutesSplit(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
	})
	h := srv.PublicRoutes()

	// /internal/* must 404 on the public listener.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions", nil)
	req.Host = "localhost"
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /internal/analyst/sessions on public listener = %d, want 404", rec.Code)
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/internal/archive", strings.NewReader(""))
	req.Host = "localhost"
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST /internal/archive on public listener = %d, want 404", rec.Code)
	}

	// /mcp must 404 on the public listener.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	req.Host = "localhost"
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST /mcp on public listener = %d, want 404", rec.Code)
	}

	// Public health probe remains available (backwards compatibility).
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/health on public listener = %d, want 200", rec.Code)
	}

	// Public UI/API and SSE endpoints are still served.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/models", nil)
	req.Host = "localhost"
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/models on public listener = %d, want 200", rec.Code)
	}

	// Internal-only probes are not mounted on the public listener.
	for _, path := range []string{"/healthz", "/readyz"} {
		rec = httptest.NewRecorder()
		req = httptest.NewRequest(http.MethodGet, path, nil)
		req.Host = "localhost"
		h.ServeHTTP(rec, req)
		if rec.Code == http.StatusOK {
			t.Fatalf("GET %s on public listener = 200, want non-200 (not mounted)", path)
		}
	}
}

// TestInternalRoutesSplitMode verifies the internal listener (split-port mode):
// /internal/*, /mcp and /healthz /readyz are served; public UI/API is not.
func TestInternalRoutesSplitMode(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
	})
	h := srv.InternalRoutes()

	// /mcp is served (rejects an unauthenticated token with 401, not 404).
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`)))
	if rec.Code == http.StatusNotFound {
		t.Fatalf("POST /mcp on internal listener returned 404; want non-404 (401 unauthenticated)")
	}

	// /internal/* is served (rejects an unauthenticated request with 401, not 404).
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions", nil))
	if rec.Code == http.StatusNotFound {
		t.Fatalf("GET /internal/analyst/sessions on internal listener returned 404; want non-404 (401 unauthenticated)")
	}

	// Health/readiness probes are served.
	for _, path := range []string{"/healthz", "/readyz"} {
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s on internal listener = %d, want 200", path, rec.Code)
		}
	}

	// Public routes are not mounted on the internal listener.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/models", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /api/models on internal listener = %d, want 404", rec.Code)
	}
}
