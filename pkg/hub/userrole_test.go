package hub_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// newRoleTestServer builds a proxy-headers server wired with a seeded
// UserStore (issue #870): alice is admin, bob is member, carol is readonly;
// the internal dispatch token is set so the trusted dispatch path is
// exercisable. No allowlist: every authenticated principal passes the
// static gate, so the role resolution and the readonly session gate are the
// only differentiators under test.
func newRoleTestServer(t *testing.T) (*hub.Server, *state.MemoryUserStore) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	users := state.NewMemoryUserStore()
	for _, tc := range []struct {
		login string
		role  state.UserRole
	}{
		{"alice", state.UserRoleAdmin},
		{"bob", state.UserRoleMember},
		{"carol", state.UserRoleReadOnly},
	} {
		if _, err := users.CreateUser(context.Background(), &state.User{GitHubLogin: tc.login, Role: tc.role, AddedBy: "bootstrap"}); err != nil {
			t.Fatal(err)
		}
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		Spawner:               spawner,
		Users:                 users,
		Auth:                  hub.AuthConfig{Mode: "proxy-headers"},
		InternalDispatchToken: "dispatch-role-test-token",
	})
	return srv, users
}

func roleCreateRequest(t *testing.T, user, body string) *http.Request {
	t.Helper()
	req := authRequest(t, http.MethodPost, "/api/sessions")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Forwarded-User", user)
	req.Body = io.NopCloser(strings.NewReader(body))
	return req
}

// TestSessionCreateRoleGate verifies the issue #870 role gate: POST
// /api/sessions fails closed with 403 when the UserStore resolves the
// caller as readonly; member/admin behavior is unchanged; an authenticated
// principal that the store does not know keeps today's static-allowlist
// behavior (creation allowed, no role attached). Every authenticated
// request also fires the throttled TouchLastLogin for known users.
func TestSessionCreateRoleGate(t *testing.T) {
	t.Parallel()
	srv, users := newRoleTestServer(t)
	h := srv.Routes()

	post := func(user, body string) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, roleCreateRequest(t, user, body))
		return rec
	}

	// readonly: 403, no session persisted.
	rec := post("carol", `{"name":"carol-attempt"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("POST /api/sessions as readonly status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	// member and admin: unchanged 201 behavior.
	for _, user := range []string{"bob", "alice"} {
		rec := post(user, `{"name":"`+user+`-session"}`)
		if rec.Code != http.StatusCreated {
			t.Fatalf("POST /api/sessions as %s status = %d, want 201 (body=%s)", user, rec.Code, rec.Body.String())
		}
	}
	// Unknown principal (passes the empty allowlist): creation stays
	// allowed exactly like the pre-UserStore static behavior.
	if rec := post("dave", `{"name":"dave-session"}`); rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/sessions as unknown user status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	srv.WaitProvisions()

	// Every authenticated known user (including the rejected readonly one —
	// the middleware records the login before the handler gate) has a
	// recorded last-login time.
	for _, login := range []string{"alice", "bob", "carol"} {
		u, err := users.LookupByGitHub(context.Background(), login)
		if err != nil {
			t.Fatal(err)
		}
		if u.LastLoginAt == nil {
			t.Fatalf("user %s: LastLoginAt not recorded by the auth middleware", login)
		}
	}
}

// TestSessionForkRoleGate verifies the issue #870 review fix: a fork
// spawns a brand-new sandbox-backed session, so POST
// /api/sessions/{id}/fork fails closed with 403 for a readonly caller
// even though the session-write gate is repo scope — which is orthogonal
// to hub role. Member behavior is unchanged.
func TestSessionForkRoleGate(t *testing.T) {
	t.Parallel()
	srv, _ := newRoleTestServer(t)
	h := srv.Routes()

	// alice creates a repo-less session to fork (a repo-less fork of one's
	// own session passes requireSessionWrite for the Author — exactly the
	// bypass the role gate closes).
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, roleCreateRequest(t, "alice", `{"name":"fork-source"}`))
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var src sessions.Metadata
	if err := json.Unmarshal(rec.Body.Bytes(), &src); err != nil {
		t.Fatal(err)
	}
	srv.WaitProvisions()

	fork := func(user string) *httptest.ResponseRecorder {
		t.Helper()
		req := authRequest(t, http.MethodPost, "/api/sessions/"+src.SessionID+"/fork")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Forwarded-User", user)
		req.Body = io.NopCloser(strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// readonly: 403, no forked session.
	if rec := fork("carol"); rec.Code != http.StatusForbidden {
		t.Fatalf("fork as readonly status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	// member: unchanged 201 behavior.
	if rec := fork("bob"); rec.Code != http.StatusCreated {
		t.Fatalf("fork as member status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	srv.WaitProvisions()
}

// TestSessionCreateWithoutUserStoreUnchanged pins the backward-compatible
// contract (issue #870): with no UserStore configured (DirStore/dev mode),
// the static allowlist behavior is unchanged — no role is resolved and no
// caller is gated by role.
func TestSessionCreateWithoutUserStoreUnchanged(t *testing.T) {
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
	h := srv.Routes()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, roleCreateRequest(t, "carol", `{"name":"no-store-session"}`))
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/sessions without UserStore status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var created sessions.Metadata
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Author != "carol" {
		t.Fatalf("created author = %q, want carol", created.Author)
	}
	srv.WaitProvisions()
}

// TestInternalDispatchAuthorStamping verifies the issue #870 attribution
// seam: the trusted internal dispatch path honors the create body's author
// marker (the slackbot /plan and /audit paths resolve it from the static
// user map or UserStore.LookupBySlack), while a browser-supplied author on
// the public route is dropped like the origin marker.
func TestInternalDispatchAuthorStamping(t *testing.T) {
	t.Parallel()
	srv, _ := newRoleTestServer(t)
	h := srv.Routes()

	// Trusted internal dispatch: author rides the body.
	req := httptest.NewRequest(http.MethodPost, "/internal/sessions", strings.NewReader(`{"name":"Slack /plan: x","kind":"planner","size":"small","author":"dave"}`))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer dispatch-role-test-token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /internal/sessions status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var created sessions.Metadata
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Author != "dave" {
		t.Fatalf("dispatch-created author = %q, want dave", created.Author)
	}

	// Public route: a browser-supplied author is dropped.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, roleCreateRequest(t, "alice", `{"name":"browser-session","author":"mallory"}`))
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/sessions status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var browser sessions.Metadata
	if err := json.Unmarshal(rec.Body.Bytes(), &browser); err != nil {
		t.Fatal(err)
	}
	if browser.Author != "alice" {
		t.Fatalf("browser-created author = %q, want alice (body-supplied author must be dropped)", browser.Author)
	}
	srv.WaitProvisions()
}
