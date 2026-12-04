package hub_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func newPublicTestServer(t *testing.T, publicURL string) *hub.Server {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	return hub.NewServer(hub.Config{
		Store:     store,
		Spawner:   spawner,
		PublicURL: publicURL,
	})
}

func requestWithHost(t *testing.T, method, target, host string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	req.Host = host
	return req
}

func TestPublicURLHostAllowlistAndOriginValidation(t *testing.T) {
	t.Parallel()
	srv := newPublicTestServer(t, "https://agents.example.com")
	h := srv.Routes()

	// The configured public host is accepted on the Host header.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, requestWithHost(t, http.MethodGet, "/api/models", "agents.example.com"))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/models with public host: status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// A WebSocket-style upgrade request with a matching Origin passes the guard.
	req := requestWithHost(t, http.MethodGet, "/api/models", "agents.example.com")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Origin", "https://agents.example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("WebSocket upgrade with matching Origin: status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// Mismatched origins are rejected with 403.
	for _, origin := range []string{
		"http://agents.example.com",       // different scheme
		"https://evil.example.com",        // different host
		"https://agents.example.com:8443", // different port
		"http://localhost:8787",           // local dev origin must not pass in public mode
	} {
		req := requestWithHost(t, http.MethodGet, "/api/models", "agents.example.com")
		req.Header.Set("Origin", origin)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("Origin %q: status = %d, want 403 (body=%s)", origin, rec.Code, rec.Body.String())
		}
	}

	// Unknown hosts are rejected.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, requestWithHost(t, http.MethodGet, "/api/models", "evil.example.com"))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unknown host: status = %d, want 403", rec.Code)
	}
}

func TestPublicURLForwardedHostNeverBypassesAllowlist(t *testing.T) {
	t.Parallel()
	srv := newPublicTestServer(t, "https://agents.example.com")
	h := srv.Routes()

	// A request carrying X-Forwarded-Host naming the public host but with a
	// non-allowlisted Host is still rejected: the forwarded header only
	// shapes absolute-URL construction, never the Host-header validation.
	req := requestWithHost(t, http.MethodGet, "/api/models", "session-hub.default.svc.cluster.local")
	req.Header.Set("X-Forwarded-Host", "agents.example.com")
	req.Header.Set("X-Forwarded-Proto", "https")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("forwarded host with internal Host: status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}

	// A request naming the public host passes even with a bogus forwarded
	// header: the allowlist is enforced on the request Host.
	req = requestWithHost(t, http.MethodGet, "/api/models", "agents.example.com")
	req.Header.Set("X-Forwarded-Host", "evil.example.com")
	req.Header.Set("X-Forwarded-Proto", "https")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("public host with untrusted forwarded header: status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestPublicURLPortAwareOriginMatch(t *testing.T) {
	t.Parallel()
	srv := newPublicTestServer(t, "https://agents.example.com:8443")
	h := srv.Routes()

	req := requestWithHost(t, http.MethodGet, "/api/models", "agents.example.com:8443")
	req.Header.Set("Origin", "https://agents.example.com:8443")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("port-aware Origin: status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	req = requestWithHost(t, http.MethodGet, "/api/models", "agents.example.com:8443")
	req.Header.Set("Origin", "https://agents.example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("Origin without port: status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestPublicURLUnsetPreservesLocalBehavior(t *testing.T) {
	t.Parallel()
	srv := newPublicTestServer(t, "")
	h := srv.Routes()

	// Local behavior: Origin matching the request Host passes.
	req := requestWithHost(t, http.MethodGet, "/api/models", "localhost")
	req.Header.Set("Origin", "http://localhost")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("local Origin: status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// A mismatched Origin is rejected.
	req = requestWithHost(t, http.MethodGet, "/api/models", "localhost")
	req.Header.Set("Origin", "https://evil.example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mismatched local Origin: status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}

	// X-Forwarded-Host must not bypass the allowlist when publicUrl is unset.
	req = requestWithHost(t, http.MethodGet, "/api/models", "evil.example.com")
	req.Header.Set("X-Forwarded-Host", "agents.example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("forwarded host without publicUrl: status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestPublicURLInvalidFailOpen(t *testing.T) {
	t.Parallel()
	// An invalid publicUrl must be reported but not prevent startup; the
	// origin check degrades to the pre-existing local behavior.
	srv := newPublicTestServer(t, "not-a-url")
	h := srv.Routes()

	req := requestWithHost(t, http.MethodGet, "/api/models", "localhost")
	req.Header.Set("Origin", "http://localhost")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("invalid publicUrl: status = %d, want 200 (degraded local behavior; body=%s)", rec.Code, rec.Body.String())
	}
}
