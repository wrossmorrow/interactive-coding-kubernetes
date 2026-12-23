package hub

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestRoutePolicyDeclarationTable pins the browser-facing /api route surface
// and its declared authz policies (issue #604). Adding a route without a
// policy, dropping one, or silently changing a policy fails this test: the
// recorded table must match the fixture exactly, in both directions.
func TestRoutePolicyDeclarationTable(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store})
	// Populate the declaration table via publicHandler()'s registrations.
	srv.Routes()

	want := map[string]routePolicy{
		"GET /api/me":                                 policyPublic,
		"GET /api/models":                             policyPublic,
		"GET /api/repos":                              policyRepoRead,
		"GET /api/hub/events":                         policyRepoRead,
		"GET /api/sessions":                           policyRepoRead,
		"GET /api/board":                              policyRepoRead,
		"POST /api/board/issues":                      policyRepoWrite,
		"POST /api/board/solve":                       policyRepoWrite,
		"POST /api/board/fix":                         policyRepoWrite,
		"GET /api/board/pr-diff":                      policyRepoRead,
		"POST /api/board/pr/review":                   policyRepoWrite,
		"POST /api/board/pr/automerge":                policyRepoWrite,
		"POST /api/board/pr/merge":                    policyRepoWrite,
		"POST /api/board/releases":                    policyRepoWrite,
		"POST /api/board/tags":                        policyRepoWrite,
		"GET /api/board/workflow-dispatch-target":     policyRepoRead,
		"POST /api/board/workflow-dispatches":         policyRepoWrite,
		"GET /api/tasks/resolve":                      policyRepoRead,
		"GET /api/tasks/{id}/jobs":                    policyRepoRead,
		"GET /api/jobs":                               policyRepoRead,
		"POST /api/sessions":                          policyRepoWrite,
		"GET /api/sessions/{id}":                      policyRepoRead,
		"GET /api/sessions/{id}/transcript":           policyRepoRead,
		"GET /api/sessions/{id}/tasks":                policyRepoRead,
		"POST /api/sessions/{id}/tasks/submit":        policySessionWrite,
		"POST /api/sessions/{id}/tasks/{task_id}":     policySessionWrite,
		"GET /api/sessions/{id}/metrics":              policyRepoRead,
		"GET /api/sessions/{id}/patch":                policyRepoRead,
		"POST /api/sessions/{id}/rejoin":              policySessionWrite,
		"POST /api/sessions/{id}/pause":               policySessionWrite,
		"POST /api/sessions/{id}/close":               policySessionWrite,
		"POST /api/sessions/{id}/cancel":              policySessionWrite,
		"POST /api/sessions/{id}/fork":                policySessionWrite,
		"POST /api/sessions/{id}/settings":            policySessionWrite,
		"POST /api/sessions/{id}/archive":             policySessionWrite,
		"POST /api/sessions/{id}/unarchive":           policySessionWrite,
		"GET /api/egress-grants":                      policyAdmin,
		"POST /api/egress-grants/{ns}/{name}/approve": policyRepoWrite,
		"POST /api/egress-grants/{ns}/{name}/deny":    policyRepoWrite,
		"GET /api/k8s-events":                         policyAdmin,
		"GET /api/admin/users":                        policyUserAdmin,
		"POST /api/admin/users":                       policyUserAdmin,
		"PATCH /api/admin/users/{id}":                 policyUserAdmin,
		"DELETE /api/admin/users/{id}":                policyUserAdmin,
		"GET /api/settings/cost-rates":                policyPublic,
		"PUT /api/settings/cost-rates":                policyUserAdmin,
		"GET /api/deployments":                        policyRepoRead,
	}

	decls := srv.RoutePolicyDeclarations()
	got := make(map[string]routePolicy, len(decls))
	for _, d := range decls {
		key := d.Method + " " + d.Pattern
		if _, dup := got[key]; dup {
			t.Fatalf("route %q recorded twice", key)
		}
		got[key] = routePolicy(d.Policy)
	}

	for key, policy := range want {
		gotPolicy, ok := got[key]
		if !ok {
			t.Errorf("route %q missing from recorded policy table", key)
			continue
		}
		if gotPolicy != policy {
			t.Errorf("route %q policy = %q, want %q", key, gotPolicy, policy)
		}
	}
	for key := range got {
		if _, ok := want[key]; !ok {
			t.Errorf("unexpected route %q in recorded policy table; update the fixture table in route_policies_test.go if intentional", key)
		}
	}
}

// TestPublicHandlerRegistersAPIRoutesViaRegisterRoute guards the helper's
// exclusivity at the source level: no browser-facing /api route may be
// mounted with a raw pub.HandleFunc in publicHandler() — every /api route
// must go through registerRoute so it carries a declared policy (issue
// #604). The session proxy (/s/...) and the static-UI fallback are the
// documented exemptions and do not match /api patterns.
func TestPublicHandlerRegistersAPIRoutesViaRegisterRoute(t *testing.T) {
	t.Parallel()
	src, err := os.ReadFile("server.go")
	if err != nil {
		t.Fatal(err)
	}
	body := string(src)
	start := strings.Index(body, "func (s *Server) publicHandler()")
	if start < 0 {
		t.Fatal("publicHandler() not found in server.go")
	}
	end := strings.Index(body[start:], "\nfunc notFound(")
	if end < 0 {
		t.Fatal("end of publicHandler() not found in server.go")
	}
	body = body[start : start+end]

	for i, line := range strings.Split(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.Contains(trimmed, "pub.HandleFunc(") && strings.Contains(trimmed, "/api") {
			t.Errorf("server.go publicHandler() line %d registers an /api route without a policy: %s (use s.registerRoute)", i+1, trimmed)
		}
	}
}

// TestRegisterRouteRejectsUnknownPolicy verifies the startup fail-fast: an
// empty or unknown policy string panics at registration, and valid
// registrations record one entry per method+pattern with its policy
// (issue #604).
func TestRegisterRouteRejectsUnknownPolicy(t *testing.T) {
	t.Parallel()
	for _, policy := range []routePolicy{"", "bogus", "Public", "sessionWrite"} {
		srv := &Server{}
		pub := http.NewServeMux()
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("registerRoute with policy %q did not panic", policy)
				}
			}()
			srv.registerRoute(pub, "GET", "/api/x", policy, func(http.ResponseWriter, *http.Request) {})
		}()
	}

	srv := &Server{}
	pub := http.NewServeMux()
	srv.registerRoute(pub, "GET", "/api/x", policyPublic, func(http.ResponseWriter, *http.Request) {})
	srv.registerRoute(pub, "POST", "/api/sessions/{id}/pause", policySessionWrite, func(http.ResponseWriter, *http.Request) {})
	decls := srv.RoutePolicyDeclarations()
	if len(decls) != 2 {
		t.Fatalf("RoutePolicyDeclarations() = %d entries, want 2: %+v", len(decls), decls)
	}
	for _, d := range decls {
		if d.Policy == "" {
			t.Errorf("route %s %s recorded with empty policy", d.Method, d.Pattern)
		}
	}
}

// routePolicyTestAuthorizer is a stub RepoAuthorizer with settable
// per-user/repo permissions for the registration-wrapper test.
type routePolicyTestAuthorizer struct{ perms map[string]RepoPermission }

func (a *routePolicyTestAuthorizer) AuthorizeRepo(_ context.Context, username, owner, repo string) (RepoPermission, bool) {
	p, ok := a.perms[strings.ToLower(username)+"|"+owner+"/"+repo]
	return p, ok
}

// TestRegisterRouteSessionWriteWrapper verifies that policySessionWrite
// applies the registration-time guardSessionWrite gate (issue #604): a
// denied caller gets 403 without reaching the handler, an allowed caller
// reaches it.
func TestRegisterRouteSessionWriteWrapper(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	auth := &routePolicyTestAuthorizer{perms: map[string]RepoPermission{}}
	srv := NewServer(Config{Store: store, Authorizer: auth})

	ctx := context.Background()
	if err := srv.state.Save(ctx, &sessions.Metadata{
		SessionID: "sess1",
		Repo:      "o/r",
		Status:    sessions.StatusActive,
	}); err != nil {
		t.Fatal(err)
	}

	pub := http.NewServeMux()
	reached := false
	srv.registerRoute(pub, "POST", "/api/sessions/{id}/pause", policySessionWrite,
		func(w http.ResponseWriter, _ *http.Request) {
			reached = true
			w.WriteHeader(http.StatusOK)
		})

	do := func(user string) int {
		req := httptest.NewRequest(http.MethodPost, "/api/sessions/sess1/pause", nil)
		req = req.WithContext(context.WithValue(req.Context(), identityContextKey{}, Identity{User: user}))
		rec := httptest.NewRecorder()
		pub.ServeHTTP(rec, req)
		return rec.Code
	}

	// Denied: 403 from the gate, handler never reached.
	if code := do("alice"); code != http.StatusForbidden {
		t.Fatalf("denied caller POST = %d, want 403", code)
	}
	if reached {
		t.Fatal("handler reached despite denied authz")
	}

	// Allowed: gate passes through to the handler.
	auth.perms["alice|o/r"] = PermWrite
	if code := do("alice"); code != http.StatusOK {
		t.Fatalf("allowed caller POST = %d, want 200", code)
	}
	if !reached {
		t.Fatal("handler not reached for allowed caller")
	}

	// The declared policy is recorded.
	decls := srv.RoutePolicyDeclarations()
	if len(decls) != 1 || decls[0].Policy != string(policySessionWrite) {
		t.Fatalf("RoutePolicyDeclarations() = %+v, want one session-write entry", decls)
	}
}
