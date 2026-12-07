package hub_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// newAuthTestServer builds a server with the given auth config only.
func newAuthTestServer(t *testing.T, auth hub.AuthConfig) *hub.Server {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	return hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		Auth:    auth,
	})
}

func authRequest(t *testing.T, method, target string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	req.Host = "localhost"
	return req
}

func TestAuthNoneModePreservesLocalBehavior(t *testing.T) {
	t.Parallel()
	srv := newAuthTestServer(t, hub.AuthConfig{})
	h := srv.Routes()

	// No headers: default "none" mode must serve everything as before.
	for _, target := range []string{"/api/me", "/api/models", "/api/hub/events"} {
		if target == "/api/hub/events" {
			// SSE stream would block; the guard + middleware only decide
			// before the handler is invoked, so skip it here.
			continue
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, authRequest(t, http.MethodGet, target))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200 (body=%s)", target, rec.Code, rec.Body.String())
		}
	}

	// /api/me reports the none mode explicitly.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, authRequest(t, http.MethodGet, "/api/me"))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/me status = %d, want 200", rec.Code)
	}
	var me map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["authMode"] != "none" {
		t.Fatalf("expected {authMode: none}, got %s", rec.Body.String())
	}
}

func TestAuthProxyHeadersRejectsMissingHeader401(t *testing.T) {
	t.Parallel()
	srv := newAuthTestServer(t, hub.AuthConfig{Mode: "proxy-headers"})
	h := srv.Routes()

	for _, tc := range []struct {
		method string
		target string
	}{
		{http.MethodGet, "/api/me"},
		{http.MethodGet, "/api/models"},
		{http.MethodGet, "/api/sessions"},
		{http.MethodGet, "/"},
		{http.MethodGet, "/api/hub/events"},
		{http.MethodPost, "/api/sessions"},
	} {
		req := authRequest(t, tc.method, tc.target)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s status = %d, want 401 (body=%s)", tc.method, tc.target, rec.Code, rec.Body.String())
		}
	}
}

func TestAuthProxyHeadersAllowsAuthenticatedUser200(t *testing.T) {
	t.Parallel()
	srv := newAuthTestServer(t, hub.AuthConfig{
		Mode:       "proxy-headers",
		UserHeader: "X-Forwarded-User",
		LogoutURL:  "/oauth2/sign_out",
	})
	h := srv.Routes()

	req := authRequest(t, http.MethodGet, "/api/models")
	req.Header.Set("X-Forwarded-User", "alice")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/models status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// /api/me returns the resolved identity and the logout URL.
	req = authRequest(t, http.MethodGet, "/api/me")
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Email", "alice@example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/me status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var me map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["user"] != "alice" || me["email"] != "alice@example.com" || me["logoutUrl"] != "/oauth2/sign_out" {
		t.Fatalf("unexpected /api/me body: %s", rec.Body.String())
	}
}

func TestAuthProxyHeadersEmailFallbackAndAllowlist403(t *testing.T) {
	t.Parallel()
	srv := newAuthTestServer(t, hub.AuthConfig{
		Mode:         "proxy-headers",
		UserHeader:   "X-Portal-User", // deliberately non-default to prove the configured header is honored
		EmailHeader:  "X-Portal-Email",
		AllowedUsers: []string{"alice@example.com", "bob"},
	})
	h := srv.Routes()

	// Email-header fallback: user header empty -> user resolves to the email.
	req := authRequest(t, http.MethodGet, "/api/me")
	req.Header.Set("X-Portal-Email", "alice@example.com")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/me status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var me map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["user"] != "alice@example.com" || me["email"] != "alice@example.com" {
		t.Fatalf("expected email fallback for user, got %s", rec.Body.String())
	}

	// Not in the allowlist -> 403.
	req = authRequest(t, http.MethodGet, "/api/models")
	req.Header.Set("X-Portal-User", "mallory")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}

	// Allowlisted by user -> 200.
	req = authRequest(t, http.MethodGet, "/api/models")
	req.Header.Set("X-Portal-User", "bob")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// Allowlisted by email (user field differs) -> 200.
	req = authRequest(t, http.MethodGet, "/api/models")
	req.Header.Set("X-Portal-User", "bob-alternate")
	req.Header.Set("X-Portal-Email", "alice@example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestAuthProxyHeadersAccessTokenNotLeakedInMe(t *testing.T) {
	t.Parallel()
	srv := newAuthTestServer(t, hub.AuthConfig{Mode: "proxy-headers"})
	h := srv.Routes()

	req := authRequest(t, http.MethodGet, "/api/me")
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Access-Token", "ghp_top_secret_value")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/me status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "ghp_top_secret_value") {
		t.Fatalf("GET /api/me leaked the access token: %s", rec.Body.String())
	}
	var me map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["canWriteGitHub"] != true {
		t.Fatalf("expected canWriteGitHub=true, got %s", rec.Body.String())
	}
}

func TestAuthNoneModeIgnoresAccessTokenHeader(t *testing.T) {
	t.Parallel()
	srv := newAuthTestServer(t, hub.AuthConfig{})
	h := srv.Routes()

	req := authRequest(t, http.MethodGet, "/api/me")
	req.Header.Set("X-Forwarded-Access-Token", "ghp_ignored_value")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var me map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["authMode"] != "none" || me["canWriteGitHub"] != false {
		t.Fatalf("expected authMode=none + canWriteGitHub=false, got %s", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "ghp_ignored_value") {
		t.Fatalf("GET /api/me leaked the ignored access token: %s", rec.Body.String())
	}
}

func TestAuthProxyHeadersInternalAndHealthRoutesUnaffected(t *testing.T) {
	t.Parallel()
	srv := newAuthTestServer(t, hub.AuthConfig{Mode: "proxy-headers"})
	h := srv.Routes()

	// /api/health is registered on the outer mux and never touches the auth gate.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, authRequest(t, http.MethodGet, "/api/health"))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/health status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// /mcp is gated by its own bearer-token check, not by the auth middleware:
	// the 401 body must be the MCP one, not the auth-middleware one.
	req := authRequest(t, http.MethodPost, "/mcp")
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /mcp status = %d, want 401 (body=%s)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "unauthorized mcp token") {
		t.Fatalf("expected MCP bearer-token rejection, got %s", rec.Body.String())
	}
}

func TestAuthProxyHeadersAttachAuthorToCreatedSession(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		Auth: hub.AuthConfig{
			Mode:         "proxy-headers",
			AllowedUsers: nil,
		},
	})
	h := srv.Routes()

	req := authRequest(t, http.MethodPost, "/api/sessions")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Email", "alice@example.com")
	req.Body = io.NopCloser(strings.NewReader(`{"name":"auth-created"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/sessions status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var created sessions.Metadata
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Author != "alice" {
		t.Fatalf("expected author=alice on created metadata, got %+v", created)
	}

	// The author is persisted to the store as well.
	b, err := store.Get(req.Context(), sessions.MetadataKey(created.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var persisted sessions.Metadata
	if err := json.Unmarshal(b, &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.Author != "alice" {
		t.Fatalf("expected author=alice on persisted metadata, got %+v", persisted)
	}
	// Let the request-detached provisioning settle before the test ends (issue #348).
	provDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(provDeadline) {
		pollReq := authRequest(t, http.MethodGet, "/api/sessions/"+created.SessionID)
		pollReq.Header.Set("X-Forwarded-User", "alice")
		pollReq.Header.Set("X-Forwarded-Email", "alice@example.com")
		pollRec := httptest.NewRecorder()
		h.ServeHTTP(pollRec, pollReq)
		var m sessions.Metadata
		_ = json.Unmarshal(pollRec.Body.Bytes(), &m)
		if m.Status == sessions.StatusActive {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAuthProxyHeadersForkSessionAuthor(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		Auth:    hub.AuthConfig{Mode: "proxy-headers"},
	})

	// Seed a source session with a (small) raw transcript.
	src := sessions.Metadata{
		SessionID:   "src-auth-fork",
		SessionName: "source",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Toolchain:   "agent",
		Size:        "small",
		StartedAt:   "2026-11-27T10:00:00Z",
		UpdatedAt:   "2026-11-27T10:00:00Z",
	}
	b, _ := json.Marshal(src)
	_ = store.Put(context.Background(), sessions.MetadataKey(src.SessionID), b, sessions.JSONContentType)
	_ = store.Put(context.Background(), sessions.PartKey(src.SessionID, 0), mustGzip(t, "line1\n"), sessions.PartContentType)

	h := srv.Routes()
	req := authRequest(t, http.MethodPost, "/api/sessions/src-auth-fork/fork")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Forwarded-User", "alice")
	req.Body = io.NopCloser(strings.NewReader(`{"name":"forked"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST fork status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var forked sessions.Metadata
	if err := json.Unmarshal(rec.Body.Bytes(), &forked); err != nil {
		t.Fatal(err)
	}
	if forked.Author != "alice" {
		t.Fatalf("expected author=alice on forked metadata, got %+v", forked)
	}
}

func mustGzip(t *testing.T, s string) []byte {
	t.Helper()
	gz, err := sessions.GzipBytes([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return gz
}
