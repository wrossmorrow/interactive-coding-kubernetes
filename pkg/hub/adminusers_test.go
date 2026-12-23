package hub_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Admin Users API tests (issue #871, Phase 2 PR 2.1). The shared
// newRoleTestServer seeds alice (admin), bob (member), and carol
// (readonly) — every one with AddedBy "bootstrap" provenance.

func adminUsersRequest(t *testing.T, method, path, user, body string) *http.Request {
	t.Helper()
	req := authRequest(t, method, path)
	if user != "" {
		req.Header.Set("X-Forwarded-User", user)
	}
	// The hub requires an application/json content type on mutating
	// requests (even bodyless DELETE/PATCH); keep it uniform here.
	if method != http.MethodGet {
		req.Header.Set("Content-Type", "application/json")
	}
	if body != "" {
		req.Body = io.NopCloser(strings.NewReader(body))
	}
	return req
}

func doAdminUsers(t *testing.T, h http.Handler, method, path, user, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, adminUsersRequest(t, method, path, user, body))
	return rec
}

// TestAdminUsersGate pins the strict admin gate: every method on
// /api/admin/users answers 403 for member, readonly, unknown, and
// unauthenticated callers, and 403 when no UserStore is configured; only
// the store-resolved admin gets through.
func TestAdminUsersGate(t *testing.T) {
	t.Parallel()
	srv, _ := newRoleTestServer(t)
	h := srv.Routes()

	for _, user := range []string{"bob", "carol", "dave"} {
		rec := doAdminUsers(t, h, http.MethodGet, "/api/admin/users", user, "")
		if rec.Code != http.StatusForbidden {
			t.Fatalf("GET /api/admin/users as %q status = %d, want 403 (body=%s)", user, rec.Code, rec.Body.String())
		}
	}
	// Unauthenticated callers never reach the handler gate: the auth
	// middleware rejects them first.
	if rec := doAdminUsers(t, h, http.MethodGet, "/api/admin/users", "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/admin/users unauthenticated status = %d, want 401", rec.Code)
	}
	rec := doAdminUsers(t, h, http.MethodGet, "/api/admin/users", "alice", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/admin/users as alice status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var out struct {
		Success bool         `json:"success"`
		Users   []state.User `json:"users"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if !out.Success || len(out.Users) != 3 {
		t.Fatalf("GET /api/admin/users payload = %+v, want 3 seeded users", out)
	}
	// The payload carries identity fields only — never tokens/secrets.
	if strings.Contains(rec.Body.String(), "access_token") || strings.Contains(rec.Body.String(), "AccessToken") {
		t.Fatalf("admin users payload leaked a token-shaped field: %s", rec.Body.String())
	}

	// No UserStore configured (DirStore/dev mode): the surface stays 403
	// even for an otherwise-admin-looking caller.
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	plain := hub.NewServer(hub.Config{
		Store: store,
		Auth:  hub.AuthConfig{Mode: "proxy-headers"},
	})
	rec = doAdminUsers(t, plain.Routes(), http.MethodGet, "/api/admin/users", "alice", "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("GET /api/admin/users without UserStore status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
}

// TestMeIncludesRoleAndSlack verifies the issue #871 /api/me enrichment:
// role, displayName, and slackUserId resolve from the UserStore (empty when
// the caller is unknown); the access token is never returned.
func TestMeIncludesRoleAndSlack(t *testing.T) {
	t.Parallel()
	srv, users := newRoleTestServer(t)
	h := srv.Routes()

	// Link a Slack id + display name on alice through the store.
	alice, err := users.LookupByGitHub(context.Background(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	alice, err = users.UpdateUser(context.Background(), alice.ID, func(u *state.User) (*state.User, error) {
		u.DisplayName = "Alice Admin"
		u.SlackUserID = "U0AL1CE01"
		return u, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	fetchMe := func(user string) map[string]any {
		t.Helper()
		req := adminUsersRequest(t, http.MethodGet, "/api/me", user, "")
		req.Header.Set("X-Forwarded-Access-Token", "gho_secrettoken")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/me as %q status = %d", user, rec.Code)
		}
		var me map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(rec.Body.Bytes()), "gho_secrettoken") {
			t.Fatalf("/api/me leaked the access token: %s", rec.Body.String())
		}
		return me
	}

	me := fetchMe("alice")
	if me["role"] != "admin" || me["displayName"] != "Alice Admin" || me["slackUserId"] != "U0AL1CE01" {
		t.Fatalf("GET /api/me as alice = %+v, want admin role + display name + slack id", me)
	}
	me = fetchMe("bob")
	if me["role"] != "member" || me["slackUserId"] != "" {
		t.Fatalf("GET /api/me as bob = %+v, want member role, empty slack id", me)
	}
	me = fetchMe("dave")
	if me["role"] != "" || me["user"] != "dave" {
		t.Fatalf("GET /api/me as unknown dave = %+v, want empty role, unchanged user passthrough", me)
	}
}

// TestAdminUsersCRUD walks the full runtime user lifecycle through the API:
// create (with provenance + validation), list, role edit, Slack link +
// collision, and delete.
func TestAdminUsersCRUD(t *testing.T) {
	t.Parallel()
	srv, _ := newRoleTestServer(t)
	h := srv.Routes()

	// POST: invite erin as a member.
	rec := doAdminUsers(t, h, http.MethodPost, "/api/admin/users", "alice",
		`{"github_login":"erin","display_name":"Erin","role":"member"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/admin/users status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var created struct {
		User state.User `json:"user"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	erin := created.User
	if erin.ID == "" || erin.AddedBy != "alice" || erin.Role != state.UserRoleMember {
		t.Fatalf("created user = %+v, want UUIDv7 id, AddedBy=alice, member role", erin)
	}

	// POST validation: missing login and an unknown role are 400s; a
	// duplicate login is a 409.
	if rec := doAdminUsers(t, h, http.MethodPost, "/api/admin/users", "alice", `{"role":"member"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("POST without github_login status = %d, want 400", rec.Code)
	}
	if rec := doAdminUsers(t, h, http.MethodPost, "/api/admin/users", "alice", `{"github_login":"x","role":"superuser"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("POST with unknown role status = %d, want 400", rec.Code)
	}
	if rec := doAdminUsers(t, h, http.MethodPost, "/api/admin/users", "alice", `{"github_login":"ERIN"}`); rec.Code != http.StatusConflict {
		t.Fatalf("POST duplicate (case-insensitive) login status = %d, want 409", rec.Code)
	}

	// GET list contains erin.
	rec = doAdminUsers(t, h, http.MethodGet, "/api/admin/users", "alice", "")
	if !strings.Contains(rec.Body.String(), `"github_login":"erin"`) {
		t.Fatalf("GET /api/admin/users missing erin: %s", rec.Body.String())
	}

	// PATCH: role edit + display name.
	rec = doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+erin.ID, "alice", `{"role":"readonly","display_name":"Erin R"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH role status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"role":"readonly"`) || !strings.Contains(rec.Body.String(), `"display_name":"Erin R"`) {
		t.Fatalf("PATCH payload = %s, want readonly + updated display name", rec.Body.String())
	}

	// PATCH: link a Slack id; linking the same id onto a second user is 409.
	rec = doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+erin.ID, "alice", `{"slack_user_id":"U0ER1N001"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH slack link status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	rec = doAdminUsers(t, h, http.MethodPost, "/api/admin/users", "alice", `{"github_login":"fred","slack_user_id":"U0ER1N001"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("POST conflicting slack id status = %d, want 409", rec.Code)
	}

	// PATCH/DELETE on a missing id are 404s.
	if rec := doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/nope", "alice", `{"role":"member"}`); rec.Code != http.StatusNotFound {
		t.Fatalf("PATCH unknown user status = %d, want 404", rec.Code)
	}

	// DELETE removes erin (non-bootstrap provenance).
	if rec := doAdminUsers(t, h, http.MethodDelete, "/api/admin/users/"+erin.ID, "alice", ""); rec.Code != http.StatusOK {
		t.Fatalf("DELETE erin status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if rec := doAdminUsers(t, h, http.MethodGet, "/api/admin/users", "alice", ""); strings.Contains(rec.Body.String(), `"erin"`) {
		t.Fatalf("GET /api/admin/users still lists erin after delete: %s", rec.Body.String())
	}
	srv.WaitProvisions()
}

// TestAdminUsersSelfAndBootstrapGuards pins the lockout guards: an admin
// cannot delete or demote themselves, and no bootstrap-seeded user (admin
// or member) can be deleted or demoted — deletion is refused because
// UpsertBootstrapUsers would re-insert the row from auth.allowedUsers on
// the next hub restart. Ordinary admins on non-bootstrap accounts stay
// fully manageable.
func TestAdminUsersSelfAndBootstrapGuards(t *testing.T) {
	t.Parallel()
	srv, users := newRoleTestServer(t)
	h := srv.Routes()

	// Seed a second bootstrap admin (zoe) the caller (alice) did not create.
	zoe, err := users.CreateUser(context.Background(), &state.User{
		GitHubLogin: "zoe", Role: state.UserRoleAdmin, AddedBy: "bootstrap",
	})
	if err != nil {
		t.Fatal(err)
	}
	// A runtime (non-bootstrap) member for the happy-path delete.
	erin, err := users.CreateUser(context.Background(), &state.User{
		GitHubLogin: "erin", Role: state.UserRoleMember, AddedBy: "alice",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Self-demotion / self-delete are refused.
	alice, err := users.LookupByGitHub(context.Background(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	if rec := doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+alice.ID, "alice", `{"role":"readonly"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("self demotion status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	if rec := doAdminUsers(t, h, http.MethodDelete, "/api/admin/users/"+alice.ID, "alice", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("self delete status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	// A bootstrap admin cannot be demoted or deleted by another admin.
	if rec := doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+zoe.ID, "alice", `{"role":"member"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("bootstrap admin demotion status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	if rec := doAdminUsers(t, h, http.MethodDelete, "/api/admin/users/"+zoe.ID, "alice", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("bootstrap admin delete status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	// Rewriting the unchanged role on a bootstrap admin is a no-op, not a
	// promotion: a full-form client submitting {"role":"admin",...} on a row
	// that is already a bootstrap admin must still have its other deltas
	// applied.
	zrec := doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+zoe.ID, "alice", `{"role":"admin","display_name":"Zoe Z"}`)
	if zrec.Code != http.StatusOK {
		t.Fatalf("bootstrap admin no-op role write status = %d, want 200 (body=%s)", zrec.Code, zrec.Body.String())
	}
	if !strings.Contains(zrec.Body.String(), "Zoe Z") {
		t.Fatalf("bootstrap admin no-op role write dropped the display_name delta (body=%s)", zrec.Body.String())
	}
	// Non-admin role edits on non-bootstrap users still work.
	if rec := doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+erin.ID, "alice", `{"role":"readonly"}`); rec.Code != http.StatusOK {
		t.Fatalf("non-bootstrap member role edit status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if rec := doAdminUsers(t, h, http.MethodDelete, "/api/admin/users/"+erin.ID, "alice", ""); rec.Code != http.StatusOK {
		t.Fatalf("non-bootstrap member delete status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	// A bootstrap *member* is not deletable either: UpsertBootstrapUsers
	// re-seeds it from auth.allowedUsers on every hub startup, so a
	// database-side removal would silently resurrect on the next restart.
	bob, err := users.LookupByGitHub(context.Background(), "bob")
	if err != nil {
		t.Fatal(err)
	}
	rec := doAdminUsers(t, h, http.MethodDelete, "/api/admin/users/"+bob.ID, "alice", "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("bootstrap member delete status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "bootstrap") {
		t.Fatalf("bootstrap member delete error = %s, want a bootstrap-specific message", rec.Body.String())
	}
	// Promoting it to admin is likewise refused: the guards key off AddedBy
	// provenance and the demote/delete guards would see an admin-class row.
	rec = doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+bob.ID, "alice", `{"role":"admin"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("bootstrap member promotion status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	// Verify the row survived the refused DELETE.
	if _, err := users.GetUser(context.Background(), bob.ID); err != nil {
		t.Fatalf("bootstrap member vanished after refused delete: %v", err)
	}
	srv.WaitProvisions()
}

// TestAdminUsersBootstrapEditsRestartStable pins the review fix for
// bootstrap-seeded rows: a role edit between non-admin roles is refused
// (403) because the startup re-seed re-applies the flag-derived role on
// every hub restart (the same silent-resurrection class DELETE refuses),
// while display-name/email edits are allowed and must survive a simulated
// restart re-seed — UpsertBootstrapUsers must not blank a runtime profile
// edit with the display-name-less bootstrap seed.
func TestAdminUsersBootstrapEditsRestartStable(t *testing.T) {
	t.Parallel()
	srv, users := newRoleTestServer(t)
	h := srv.Routes()

	bob, err := users.LookupByGitHub(context.Background(), "bob")
	if err != nil {
		t.Fatal(err)
	}

	// A member->readonly role edit on a bootstrap row is refused: the
	// re-seed would silently revert it on the next hub restart.
	rec := doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+bob.ID, "alice", `{"role":"readonly"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("bootstrap member role edit status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "bootstrap") {
		t.Fatalf("bootstrap role edit error = %s, want a bootstrap-specific message", rec.Body.String())
	}

	// Profile deltas are allowed on bootstrap rows (the seed carries no
	// display name or email, so they survive the re-seed).
	rec = doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+bob.ID, "alice",
		`{"display_name":"Bob B","email":"bob@example.com"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("bootstrap member profile edit status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// A no-op role write (full-form client resubmitting the current role)
	// is not an edit and still passes on a bootstrap row.
	rec = doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+bob.ID, "alice", `{"role":"member"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("bootstrap member no-op role write status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// Simulate a hub restart: re-seed from the flags in the exact shape
	// buildBootstrapUsers stamps (login/role only — no display name or
	// email). The runtime profile edits must survive; the refused role
	// edit must never have landed.
	if err := users.UpsertBootstrapUsers(context.Background(), []state.User{
		{GitHubLogin: "alice", Role: state.UserRoleAdmin, AddedBy: "bootstrap"},
		{GitHubLogin: "bob", Role: state.UserRoleMember, AddedBy: "bootstrap"},
		{GitHubLogin: "carol", Role: state.UserRoleReadOnly, AddedBy: "bootstrap"},
	}); err != nil {
		t.Fatal(err)
	}
	after, err := users.GetUser(context.Background(), bob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.DisplayName != "Bob B" || after.Email != "bob@example.com" {
		t.Fatalf("bootstrap re-seed reverted runtime profile edits: %+v", after)
	}
	if after.Role != state.UserRoleMember {
		t.Fatalf("bootstrap re-seed changed bob's role: %+v", after)
	}
	srv.WaitProvisions()
}

// TestAdminUsersPatchConcurrentFields pins the PATCH discipline: field
// deltas apply onto the fresh row inside UpdateUser's serialization, so
// concurrent edits to different fields all survive — no read-modify-write
// clobbering from a stale pre-read snapshot.
func TestAdminUsersPatchConcurrentFields(t *testing.T) {
	t.Parallel()
	srv, users := newRoleTestServer(t)
	h := srv.Routes()

	erin, err := users.CreateUser(context.Background(), &state.User{
		GitHubLogin: "erin", Role: state.UserRoleMember, AddedBy: "alice",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Three concurrent PATCHes, each touching a disjoint field.
	patches := []string{
		`{"display_name":"Erin R"}`,
		`{"email":"erin@example.com"}`,
		`{"slack_user_id":"U0ER1N001"}`,
	}
	for range 25 {
		var wg sync.WaitGroup
		for _, body := range patches {
			wg.Add(1)
			go func(body string) {
				defer wg.Done()
				rec := doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+erin.ID, "alice", body)
				if rec.Code != http.StatusOK {
					t.Errorf("concurrent PATCH status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
				}
			}(body)
		}
		wg.Wait()
	}

	final, err := users.GetUser(context.Background(), erin.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final.DisplayName != "Erin R" || final.Email != "erin@example.com" || final.SlackUserID != "U0ER1N001" {
		t.Fatalf("concurrent PATCHes lost updates: %+v", final)
	}
	srv.WaitProvisions()
}

// TestAdminUsersLastAdminGuard pins the API-level issue #883 guard: two of
// the hub's only two admins demoting each other concurrently must never
// vacate the hub. Over repeated rounds each round lands at most one
// demotion, the loser is 409 (the store's last-admin guard) or 403
// (already demoted at the role gate), and at least one admin remains. The
// deterministic ErrLastAdmin rejection is pinned in pkg/hub/state
// (TestUserStoreConcurrentAdminDemotionParity).
func TestAdminUsersLastAdminGuard(t *testing.T) {
	t.Parallel()
	srv, users := newRoleTestServer(t)
	h := srv.Routes()

	// Two runtime (non-bootstrap) admins; demote the seeded bootstrap
	// admin so frank and gustav are the ONLY admins.
	frank, err := users.CreateUser(context.Background(), &state.User{GitHubLogin: "frank", Role: state.UserRoleAdmin, AddedBy: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	gustav, err := users.CreateUser(context.Background(), &state.User{GitHubLogin: "gustav", Role: state.UserRoleAdmin, AddedBy: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	alice, err := users.LookupByGitHub(context.Background(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	setRole := func(id string, role state.UserRole) {
		t.Helper()
		if _, err := users.UpdateUser(context.Background(), id, func(u *state.User) (*state.User, error) {
			u.Role = role
			return u, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	setRole(alice.ID, state.UserRoleMember)

	for range 10 {
		setRole(frank.ID, state.UserRoleAdmin)
		setRole(gustav.ID, state.UserRoleAdmin)
		// frank demotes gustav while gustav demotes frank, concurrently.
		codes := make([]int, 2)
		var wg sync.WaitGroup
		for i, rc := range [2]struct{ caller, target string }{{"frank", gustav.ID}, {"gustav", frank.ID}} {
			wg.Add(1)
			go func(i int, rc struct{ caller, target string }) {
				defer wg.Done()
				codes[i] = doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+rc.target, rc.caller, `{"role":"member"}`).Code
			}(i, rc)
		}
		wg.Wait()
		succeeded := 0
		for i, code := range codes {
			switch code {
			case http.StatusOK:
				succeeded++
			case http.StatusForbidden, http.StatusConflict: // loser: gate or last-admin guard
			default:
				t.Fatalf("demotion %d status = %d, want 200/403/409", i, code)
			}
		}
		if succeeded > 1 {
			t.Fatalf("%d demotions succeeded, want at most 1 (codes=%v)", succeeded, codes)
		}
		admins := 0
		for _, id := range []string{frank.ID, gustav.ID} {
			if got, err := users.GetUser(context.Background(), id); err == nil && got.Role == state.UserRoleAdmin {
				admins++
			}
		}
		if admins == 0 {
			t.Fatal("both admins demoted — the hub was vacated")
		}
	}
	srv.WaitProvisions()
}

// TestAdminUsersDeleteLastAdminGuard pins the issue #883 delete-side
// guard: two of the hub's only two admins deleting each other
// concurrently must never vacate the hub either. Over repeated rounds each
// round lands at most one deletion, the loser is 409 (the store's
// last-admin guard), 404 (the winner already removed the target row), or
// 403, and at least one admin row remains. The deterministic
// ErrLastAdmin rejection is pinned in pkg/hub/state
// (TestUserStoreLastAdminDeleteGuardParity).
func TestAdminUsersDeleteLastAdminGuard(t *testing.T) {
	t.Parallel()
	srv, users := newRoleTestServer(t)
	h := srv.Routes()

	for round := range 10 {
		// Two runtime (non-bootstrap) admins with fresh logins each round;
		// demote the seeded bootstrap admin so frank and gustav are the
		// ONLY admins.
		frank, err := users.CreateUser(context.Background(), &state.User{GitHubLogin: fmt.Sprintf("frank-%d", round), Role: state.UserRoleAdmin, AddedBy: "alice"})
		if err != nil {
			t.Fatal(err)
		}
		gustav, err := users.CreateUser(context.Background(), &state.User{GitHubLogin: fmt.Sprintf("gustav-%d", round), Role: state.UserRoleAdmin, AddedBy: "alice"})
		if err != nil {
			t.Fatal(err)
		}
		alice, err := users.LookupByGitHub(context.Background(), "alice")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := users.UpdateUser(context.Background(), alice.ID, func(u *state.User) (*state.User, error) {
			u.Role = state.UserRoleMember
			return u, nil
		}); err != nil {
			t.Fatal(err)
		}
		// frank deletes gustav while gustav deletes frank, concurrently.
		codes := make([]int, 2)
		var wg sync.WaitGroup
		for i, rc := range [2]struct{ caller, target string }{{"frank", gustav.ID}, {"gustav", frank.ID}} {
			wg.Add(1)
			go func(i int, rc struct{ caller, target string }) {
				defer wg.Done()
				codes[i] = doAdminUsers(t, h, http.MethodDelete, "/api/admin/users/"+rc.target, rc.caller, "").Code
			}(i, rc)
		}
		wg.Wait()
		succeeded := 0
		for i, code := range codes {
			switch code {
			case http.StatusOK:
				succeeded++
			case http.StatusForbidden, http.StatusNotFound, http.StatusConflict: // loser: guard, pre-read 404, or last-admin guard
			default:
				t.Fatalf("delete %d status = %d, want 200/403/404/409", i, code)
			}
		}
		if succeeded > 1 {
			t.Fatalf("%d deletions succeeded, want at most 1 (codes=%v)", succeeded, codes)
		}
		admins := 0
		for _, id := range []string{frank.ID, gustav.ID} {
			if got, err := users.GetUser(context.Background(), id); err == nil && got.Role == state.UserRoleAdmin {
				admins++
			}
		}
		if admins == 0 {
			t.Fatal("both admins deleted — the hub was vacated")
		}
	}
	srv.WaitProvisions()
}

// TestAdminUsersSlackUnlinkSurvivesReseed pins the issue #883 fix: a
// bootstrap row's flag-seeded Slack id, unlinked or re-linked through the
// admin API, keeps the runtime link across a simulated restart re-seed
// (the API no longer returns 200 and then silently reverts), and an
// invited user's Slack id is runtime-sourced from creation.
func TestAdminUsersSlackUnlinkSurvivesReseed(t *testing.T) {
	t.Parallel()
	srv, users := newRoleTestServer(t)
	h := srv.Routes()

	// Seed the flag shape buildBootstrapUsers stamps: a --slack-user-map
	// entry on an existing (bootstrap) row carries both identities.
	seed := []state.User{{GitHubLogin: "carol", Role: state.UserRoleReadOnly, SlackUserID: "U0CAR0L01"}}
	if err := users.UpsertBootstrapUsers(context.Background(), seed); err != nil {
		t.Fatal(err)
	}
	carol, err := users.LookupByGitHub(context.Background(), "carol")
	if err != nil {
		t.Fatal(err)
	}
	if carol.SlackUserID != "U0CAR0L01" || carol.SlackLinkSource != state.SlackLinkSourceFlag {
		t.Fatalf("flag-seeded carol = %+v, want slack id with flag provenance", carol)
	}

	// Runtime unlink via the admin API: 200, and the re-seed must not
	// re-apply the flag id.
	if rec := doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+carol.ID, "alice", `{"slack_user_id":""}`); rec.Code != http.StatusOK {
		t.Fatalf("slack unlink status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if err := users.UpsertBootstrapUsers(context.Background(), seed); err != nil {
		t.Fatal(err)
	}
	after, err := users.GetUser(context.Background(), carol.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.SlackUserID != "" || after.SlackLinkSource != state.SlackLinkSourceRuntime {
		t.Fatalf("restart re-seed clobbered the runtime unlink: %+v", after)
	}

	// A runtime re-link to a different id also survives the re-seed.
	if rec := doAdminUsers(t, h, http.MethodPatch, "/api/admin/users/"+carol.ID, "alice", `{"slack_user_id":"U0RELINK1"}`); rec.Code != http.StatusOK {
		t.Fatalf("slack re-link status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if err := users.UpsertBootstrapUsers(context.Background(), seed); err != nil {
		t.Fatal(err)
	}
	if relinked, err := users.GetUser(context.Background(), carol.ID); err != nil || relinked.SlackUserID != "U0RELINK1" {
		t.Fatalf("restart re-seed clobbered the runtime re-link: %+v (%v)", relinked, err)
	}

	// An invited user's Slack id is runtime-sourced from creation.
	if rec := doAdminUsers(t, h, http.MethodPost, "/api/admin/users", "alice", `{"github_login":"erin","slack_user_id":"U0ER1N001"}`); rec.Code != http.StatusCreated {
		t.Fatalf("POST invited user status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	erin, err := users.LookupByGitHub(context.Background(), "erin")
	if err != nil {
		t.Fatal(err)
	}
	if erin.SlackLinkSource != state.SlackLinkSourceRuntime {
		t.Fatalf("invited user slack provenance = %q, want runtime", erin.SlackLinkSource)
	}
	srv.WaitProvisions()
}
