package hub_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// authzFakeTokens is a static TokenProvider standing in for
// GitHubAppTokenProvider (no key signing needed for authz tests).
type authzFakeTokens struct {
	token string
	err   error
	calls atomic.Int64
}

func (f *authzFakeTokens) Token(context.Context) (string, error) {
	f.calls.Add(1)
	if f.err != nil {
		return "", f.err
	}
	return f.token, f.err
}

// authzFakeGitHub serves GET /repos/{owner}/{repo}/collaborators/{user}/permission
// with the configured status and body, counting requests per path.
type authzFakeGitHub struct {
	server *httptest.Server

	mu       sync.Mutex
	calls    map[string]int
	status   int
	permBody string
	headers  map[string]string
	delay    time.Duration
}

func newAuthzFakeGitHub(t *testing.T) *authzFakeGitHub {
	t.Helper()
	f := &authzFakeGitHub{calls: map[string]int{}, status: http.StatusOK, permBody: `{"permission":"read"}`}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.calls[r.URL.Path]++
		status, body, delay := f.status, f.permBody, f.delay
		var hdrs map[string]string
		if len(f.headers) > 0 {
			hdrs = make(map[string]string, len(f.headers))
			for k, v := range f.headers {
				hdrs[k] = v
			}
		}
		f.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		w.Header().Set("Content-Type", "application/json")
		for k, v := range hdrs {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func (f *authzFakeGitHub) totalCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		n += c
	}
	return n
}

func (f *authzFakeGitHub) pathCalls(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[path]
}

func TestAuthzPermOrdering(t *testing.T) {
	t.Parallel()
	if !(hub.PermNone < hub.PermRead && hub.PermRead < hub.PermWrite && hub.PermWrite < hub.PermAdmin) {
		t.Fatalf("permissions not ordered: none=%d read=%d write=%d admin=%d",
			hub.PermNone, hub.PermRead, hub.PermWrite, hub.PermAdmin)
	}
	// A PermAdmin grant must satisfy a PermWrite+ check.
	if !(hub.PermAdmin >= hub.PermWrite) {
		t.Fatalf("PermAdmin does not satisfy PermWrite+ check")
	}
}

func TestAuthzAllowAll(t *testing.T) {
	t.Parallel()
	var a hub.AllowAllAuthorizer
	perm, ok := a.AuthorizeRepo(context.Background(), "someone", "wrossmorrow", "private-repo")
	if perm != hub.PermAdmin || !ok {
		t.Fatalf("AuthorizeRepo = (%v, %v), want (PermAdmin, true)", perm, ok)
	}
}

func TestAuthzGitHubPermissionMapping(t *testing.T) {
	t.Parallel()
	cases := []struct {
		perm string
		want hub.RepoPermission
	}{
		{"admin", hub.PermAdmin},
		// "maintain" is least-privilege mapped to PermWrite: maintainers
		// hold every write capability but no admin capabilities.
		{"maintain", hub.PermWrite},
		{"write", hub.PermWrite},
		{"triage", hub.PermRead},
		{"read", hub.PermRead},
		{"none", hub.PermNone},
		{"", hub.PermNone},
		{"bogus-level", hub.PermNone},
	}
	for _, tc := range cases {
		t.Run(tc.perm, func(t *testing.T) {
			t.Parallel()
			f := newAuthzFakeGitHub(t)
			f.mu.Lock()
			f.permBody = fmt.Sprintf(`{"permission":%q}`, tc.perm)
			f.mu.Unlock()
			a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, time.Minute, time.Second)
			perm, ok := a.AuthorizeRepo(context.Background(), "alice", "wrossmorrow", "repo1")
			if perm != tc.want {
				t.Fatalf("perm = %v, want %v", perm, tc.want)
			}
			wantOK := tc.want != hub.PermNone
			if ok != wantOK {
				t.Fatalf("ok = %v, want %v", ok, wantOK)
			}
		})
	}
}

func TestAuthzGitHubRequestPathAndAuth(t *testing.T) {
	t.Parallel()
	var gotAuth, gotAccept, gotPath string
	var gotMu sync.Mutex
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		gotMu.Lock()
		gotAuth = r.Header.Get("Authorization")
		gotAccept = r.Header.Get("Accept")
		gotPath = r.URL.Path
		gotMu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"permission":"write"}`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test123"}, srv.URL, time.Minute, time.Second)
	perm, ok := a.AuthorizeRepo(context.Background(), "alice", "wrossmorrow", "repo-1")
	if perm != hub.PermWrite || !ok {
		t.Fatalf("AuthorizeRepo = (%v, %v), want (PermWrite, true)", perm, ok)
	}
	gotMu.Lock()
	defer gotMu.Unlock()
	if gotPath != "/repos/wrossmorrow/repo-1/collaborators/alice/permission" {
		t.Fatalf("path = %q", gotPath)
	}
	if gotAuth != "Bearer ghs_test123" {
		t.Fatalf("authorization = %q", gotAuth)
	}
	if gotAccept != "application/vnd.github+json" {
		t.Fatalf("accept = %q", gotAccept)
	}
}

func TestAuthzGitHubFailClosed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{"404 no access", http.StatusNotFound, `{"message":"Not Found"}`},
		{"403 app missing members read", http.StatusForbidden, `{"message":"Resource not accessible by integration"}`},
		{"500 upstream error", http.StatusInternalServerError, `{"message":"boom"}`},
		{"503 upstream unavailable", http.StatusServiceUnavailable, `{}`},
		{"422 malformed body", http.StatusOK, `not json at all`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newAuthzFakeGitHub(t)
			f.mu.Lock()
			f.status, f.permBody = tc.status, tc.body
			f.mu.Unlock()
			a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, time.Minute, time.Second)
			perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r")
			if perm != hub.PermNone || ok {
				t.Fatalf("AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
			}
		})
	}
}

func TestAuthzGitHubTokenErrorFailsClosed(t *testing.T) {
	t.Parallel()
	f := newAuthzFakeGitHub(t)
	a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{err: fmt.Errorf("mint boom")}, f.server.URL, time.Minute, time.Second)
	perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	if perm != hub.PermNone || ok {
		t.Fatalf("AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
	}
	if f.totalCalls() != 0 {
		t.Fatalf("upstream calls = %d, want 0", f.totalCalls())
	}
}

func TestAuthzGitHubNilTokenProviderFailsClosed(t *testing.T) {
	t.Parallel()
	f := newAuthzFakeGitHub(t)
	// A nil token provider must deny without issuing any request.
	a := hub.NewGitHubRepoAuthorizer(nil, f.server.URL, time.Minute, time.Second)
	perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	if perm != hub.PermNone || ok {
		t.Fatalf("AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
	}
	if f.totalCalls() != 0 {
		t.Fatalf("upstream calls = %d, want 0", f.totalCalls())
	}
}

func TestAuthzGitHubCacheHit(t *testing.T) {
	t.Parallel()
	f := newAuthzFakeGitHub(t)
	a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, time.Hour, time.Minute)
	const path = "/repos/o/r/collaborators/alice/permission"

	perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	if perm != hub.PermRead || !ok {
		t.Fatalf("first AuthorizeRepo = (%v, %v), want (PermRead, true)", perm, ok)
	}
	if n := f.pathCalls(path); n != 1 {
		t.Fatalf("calls after first lookup = %d, want 1", n)
	}
	// Second call within TTL must be served from cache.
	perm, ok = a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	if perm != hub.PermRead || !ok {
		t.Fatalf("second AuthorizeRepo = (%v, %v), want (PermRead, true)", perm, ok)
	}
	if n := f.pathCalls(path); n != 1 {
		t.Fatalf("calls after cached lookup = %d, want 1", n)
	}
	// A different repo is a distinct cache key.
	_, _ = a.AuthorizeRepo(context.Background(), "alice", "o", "other")
	if n := f.pathCalls("/repos/o/other/collaborators/alice/permission"); n != 1 {
		t.Fatalf("other repo calls = %d, want 1", n)
	}
}

func TestAuthzGitHubCacheExpiry(t *testing.T) {
	t.Parallel()
	f := newAuthzFakeGitHub(t)
	const ttl = 150 * time.Millisecond
	a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, ttl, 50*time.Millisecond)
	const path = "/repos/o/r/collaborators/alice/permission"

	_, _ = a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	if n := f.pathCalls(path); n != 1 {
		t.Fatalf("calls before expiry = %d, want 1", n)
	}
	time.Sleep(ttl + 100*time.Millisecond)
	_, _ = a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	if n := f.pathCalls(path); n != 2 {
		t.Fatalf("calls after expiry = %d, want 2", n)
	}
}

func TestAuthzGitHubNegativeTTLShorterThanPositive(t *testing.T) {
	t.Parallel()
	f := newAuthzFakeGitHub(t)
	f.mu.Lock()
	f.status, f.permBody = http.StatusNotFound, `{"message":"Not Found"}`
	f.mu.Unlock()
	// Positive TTL is long (10s); negative TTL is short (50ms). A cached
	// denial must expire on the negative TTL, not the positive one.
	a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, 10*time.Second, 50*time.Millisecond)
	const path = "/repos/o/r/collaborators/alice/permission"

	if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermNone || ok {
		t.Fatalf("first = (%v, %v), want (PermNone, false)", perm, ok)
	}
	// Denial cached: no second upstream call.
	_, _ = a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	if n := f.pathCalls(path); n != 1 {
		t.Fatalf("calls with cached denial = %d, want 1", n)
	}
	// After the negative TTL (but well before the positive TTL) the denial
	// is re-fetched.
	time.Sleep(150 * time.Millisecond)
	_, _ = a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	if n := f.pathCalls(path); n != 2 {
		t.Fatalf("calls after negative-TTL expiry = %d, want 2", n)
	}
}

func TestAuthzLeaderCancellationNotCached(t *testing.T) {
	t.Parallel()
	f := newAuthzFakeGitHub(t)
	f.mu.Lock()
	f.delay = 200 * time.Millisecond
	f.mu.Unlock()
	// Long negative TTL: if a cancelled-leader denial were cached, the
	// follow-up lookup would be served from it and never reach upstream.
	a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, time.Minute, time.Hour)
	const path = "/repos/o/r/collaborators/alice/permission"

	// The leader cancels its own context mid-fetch (e.g. an HTTP client
	// disconnect): fail closed for this caller.
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		// Cancel only after the fake server has actually received the
		// leader's request (counter increments at handler entry, before
		// the delay); a fixed sleep could race on a loaded runner and let
		// cancel() win before client.Do even contacts the server.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if f.pathCalls(path) >= 1 {
				cancel()
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
	}()
	if perm, ok := a.AuthorizeRepo(ctx, "alice", "o", "r"); perm != hub.PermNone || ok {
		t.Fatalf("cancelled AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
	}
	// The cancellation denial must NOT be cached: an unrelated caller
	// with a fresh context still reaches upstream and gets the real grant.
	if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermRead || !ok {
		t.Fatalf("follow-up AuthorizeRepo = (%v, %v), want (PermRead, true)", perm, ok)
	}
	if n := f.pathCalls(path); n != 2 {
		t.Fatalf("upstream calls = %d, want 2 (cancellation must not be cached)", n)
	}
}

func TestAuthzGitHubSingleflight(t *testing.T) {
	t.Parallel()
	f := newAuthzFakeGitHub(t)
	f.mu.Lock()
	f.delay = 100 * time.Millisecond
	f.mu.Unlock()
	const ttl = time.Hour
	a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, ttl, time.Minute)
	const path = "/repos/o/r/collaborators/alice/permission"

	const n = 16
	var wg sync.WaitGroup
	results := make([]hub.RepoPermission, n)
	oks := make([]bool, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], oks[i] = a.AuthorizeRepo(context.Background(), "alice", "o", "r")
		}(i)
	}
	wg.Wait()
	if got := f.pathCalls(path); got != 1 {
		t.Fatalf("upstream calls for %d concurrent misses = %d, want 1", n, got)
	}
	for i := 0; i < n; i++ {
		if results[i] != hub.PermRead || !oks[i] {
			t.Fatalf("goroutine %d = (%v, %v), want (PermRead, true)", i, results[i], oks[i])
		}
	}
}

func TestAuthzGitHubBlankInputDenied(t *testing.T) {
	t.Parallel()
	f := newAuthzFakeGitHub(t)
	a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, time.Minute, time.Second)
	for _, in := range [][3]string{
		{"", "o", "r"},
		{"alice", "", "r"},
		{"alice", "o", ""},
		{"   ", "o", "r"},
	} {
		if perm, ok := a.AuthorizeRepo(context.Background(), in[0], in[1], in[2]); perm != hub.PermNone || ok {
			t.Fatalf("AuthorizeRepo(%q,%q,%q) = (%v, %v), want (PermNone, false)", in[0], in[1], in[2], perm, ok)
		}
	}
	if f.totalCalls() != 0 {
		t.Fatalf("upstream calls = %d, want 0", f.totalCalls())
	}
}

func TestAuthzDefaultBaseURL(t *testing.T) {
	t.Parallel()
	// A blank baseURL must not panic and must default to the public API.
	a := hub.NewGitHubRepoAuthorizer(nil, "  ", 0, 0)
	if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermNone || ok {
		t.Fatalf("AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
	}
	// Sanity: defaults are positive.
	if hub.DefaultAuthzTTL <= hub.DefaultAuthzNegativeTTL {
		t.Fatalf("DefaultAuthzTTL (%v) should exceed DefaultAuthzNegativeTTL (%v)",
			hub.DefaultAuthzTTL, hub.DefaultAuthzNegativeTTL)
	}
}

func TestAuthzGitHubRateLimitServesStaleAndColdFailsClosed(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		headers map[string]string
	}{
		{name: "403 remaining zero", status: http.StatusForbidden, body: `{"message":"forbidden"}`, headers: map[string]string{"X-RateLimit-Remaining": "0"}},
		{name: "403 rate limit message", status: http.StatusForbidden, body: `{"message":"API rate limit exceeded for installation ID 123"}`},
		{name: "429", status: http.StatusTooManyRequests, body: `{"message":"slow down"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newAuthzFakeGitHub(t)
			const ttl = 40 * time.Millisecond
			const negTTL = 80 * time.Millisecond
			a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, ttl, negTTL)
			const path = "/repos/o/r/collaborators/alice/permission"

			// Seed a positive cached grant for alice.
			f.mu.Lock()
			f.status, f.permBody, f.headers = http.StatusOK, `{"permission":"write"}`, nil
			f.mu.Unlock()
			if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermWrite || !ok {
				t.Fatalf("seed AuthorizeRepo = (%v, %v), want (PermWrite, true)", perm, ok)
			}

			// Expire the fresh TTL and flip GitHub to rate-limited.
			time.Sleep(ttl + 20*time.Millisecond)
			f.mu.Lock()
			f.status, f.permBody, f.headers = tc.status, tc.body, tc.headers
			f.mu.Unlock()

			// Warm user gets stale positive grant; repeated call hits negTTL backoff.
			if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermWrite || !ok {
				t.Fatalf("stale rate-limited AuthorizeRepo = (%v, %v), want (PermWrite, true)", perm, ok)
			}
			if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermWrite || !ok {
				t.Fatalf("backed-off AuthorizeRepo = (%v, %v), want (PermWrite, true)", perm, ok)
			}
			if n := f.pathCalls(path); n != 2 {
				t.Fatalf("alice upstream calls = %d, want 2 (seed + 1 rate-limited refresh)", n)
			}

			// Cold user with no prior cache entry still fails closed.
			if perm, ok := a.AuthorizeRepo(context.Background(), "bob", "o", "r"); perm != hub.PermNone || ok {
				t.Fatalf("cold rate-limited AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
			}
		})
	}
}

// --- Persisted grants (issue #721) ---

// TestAuthzPersistedGrantServedDuringRateLimit verifies the cold-restart
// survival path: a fresh authorizer with empty in-memory caches, facing a
// rate-limited GitHub, serves a persisted positive grant within its
// stale-grace window — and fails closed for unknown pairs and expired
// grants.
func TestAuthzPersistedGrantServedDuringRateLimit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		headers map[string]string
	}{
		{name: "429", status: http.StatusTooManyRequests, body: `{"message":"slow down"}`},
		{name: "403 remaining zero", status: http.StatusForbidden, body: `{"message":"forbidden"}`, headers: map[string]string{"X-RateLimit-Remaining": "0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newAuthzFakeGitHub(t)
			f.mu.Lock()
			f.status, f.permBody, f.headers = tc.status, tc.body, tc.headers
			f.mu.Unlock()

			grants := state.NewMemoryAuthzGrantStore()
			const path = "/repos/o/r/collaborators/alice/permission"
			// Seed a persisted positive grant, simulating a previous
			// process that confirmed alice's write access.
			if err := grants.SaveAuthzGrant(context.Background(), state.AuthzGrant{
				Username: "alice", Owner: "o", Repo: "r", Permission: "write",
				StaleUntil: time.Now().Add(time.Hour),
			}); err != nil {
				t.Fatalf("seed grant: %v", err)
			}
			// An expired persisted grant must NOT be served.
			if err := grants.SaveAuthzGrant(context.Background(), state.AuthzGrant{
				Username: "carol", Owner: "o", Repo: "r", Permission: "read",
				StaleUntil: time.Now().Add(-time.Second),
			}); err != nil {
				t.Fatalf("seed expired grant: %v", err)
			}

			// Cold process: brand-new authorizer, empty in-memory caches.
			a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, time.Minute, time.Second)
			a.SetAuthzGrants(grants)

			if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermWrite || !ok {
				t.Fatalf("persisted rate-limited AuthorizeRepo = (%v, %v), want (PermWrite, true)", perm, ok)
			}
			// Within the negTTL backoff the in-memory copy serves without
			// another upstream probe.
			if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermWrite || !ok {
				t.Fatalf("backed-off rate-limited AuthorizeRepo = (%v, %v), want (PermWrite, true)", perm, ok)
			}
			if n := f.pathCalls(path); n != 1 {
				t.Fatalf("alice upstream calls = %d, want 1 (probe only; backoff served from memory)", n)
			}
			// Unknown pair: strictly fail-closed, never a grant from
			// nothing.
			if perm, ok := a.AuthorizeRepo(context.Background(), "bob", "o", "r"); perm != hub.PermNone || ok {
				t.Fatalf("unknown rate-limited AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
			}
			// Expired persisted grant: fail closed.
			if perm, ok := a.AuthorizeRepo(context.Background(), "carol", "o", "r"); perm != hub.PermNone || ok {
				t.Fatalf("expired-grant rate-limited AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
			}
			// Negative results are never persisted: bob must not have a
			// row.
			if _, ok2, _ := grants.LookupAuthzGrant(context.Background(), "bob", "o", "r"); ok2 {
				t.Fatal("negative result was persisted")
			}
		})
	}
}

// TestAuthzPersistedGrantWriteBackAndEviction covers the persistence
// lifecycle: a confirmed lookup persists the grant (refreshing the grace
// window), a definitive 200 "none" or 404 denial evicts the row, and a
// non-rate-limited 403 (App missing Members: read) says nothing about the
// user's permission and must NOT evict it.
func TestAuthzPersistedGrantWriteBackAndEviction(t *testing.T) {
	t.Parallel()
	t.Run("write-back on confirmed grant", func(t *testing.T) {
		t.Parallel()
		f := newAuthzFakeGitHub(t)
		f.mu.Lock()
		f.status, f.permBody = http.StatusOK, `{"permission":"admin"}`
		f.mu.Unlock()
		grants := state.NewMemoryAuthzGrantStore()
		a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, time.Minute, time.Second)
		a.SetAuthzGrants(grants)
		if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermAdmin || !ok {
			t.Fatalf("AuthorizeRepo = (%v, %v), want (PermAdmin, true)", perm, ok)
		}
		g, ok, err := grants.LookupAuthzGrant(context.Background(), "alice", "o", "r")
		if err != nil || !ok {
			t.Fatalf("LookupAuthzGrant = (ok=%v, err=%v), want (true, nil)", ok, err)
		}
		if g.Permission != "admin" || time.Now().Add(30*time.Minute).After(g.StaleUntil) {
			t.Fatalf("persisted grant = %+v, want permission admin with a stale-grace window ahead", g)
		}
	})
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{name: "200 none", status: http.StatusOK, body: `{"permission":"none"}`},
		{name: "404 not a collaborator", status: http.StatusNotFound, body: `{"message":"Not Found"}`},
	} {
		t.Run("evicts on "+tc.name, func(t *testing.T) {
			t.Parallel()
			f := newAuthzFakeGitHub(t)
			f.mu.Lock()
			f.status, f.permBody = http.StatusOK, `{"permission":"read"}`
			f.mu.Unlock()
			grants := state.NewMemoryAuthzGrantStore()
			const ttl = 30 * time.Millisecond
			a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, ttl, time.Second)
			a.SetAuthzGrants(grants)
			if _, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); !ok {
				t.Fatal("seed AuthorizeRepo = ok=false, want true")
			}
			if _, ok, _ := grants.LookupAuthzGrant(context.Background(), "alice", "o", "r"); !ok {
				t.Fatal("grant missing after confirmed lookup")
			}
			// Flip GitHub to the definitive denial (after the positive
			// cache entry expires so the denial reaches the authorizer).
			time.Sleep(ttl + 15*time.Millisecond)
			f.mu.Lock()
			f.status, f.permBody = tc.status, tc.body
			f.mu.Unlock()
			if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermNone || ok {
				t.Fatalf("denied AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
			}
			if _, ok, _ := grants.LookupAuthzGrant(context.Background(), "alice", "o", "r"); ok {
				t.Fatal("grant survived a definitive denial (revocations must converge)")
			}
		})
	}
	t.Run("keeps grant on non-definitive 200 bodies", func(t *testing.T) {
		// Issue #721 review fix: only an explicit "none" is a definitive
		// 200 denial. A malformed/truncated body or an unknown (e.g.
		// GHEC custom repository-role) permission string says nothing
		// about the user and must NOT evict the persisted grant.
		for _, tc := range []struct {
			name string
			body string
		}{
			{name: "malformed body", body: `not json at all`},
			{name: "empty permission", body: `{}`},
			{name: "unknown custom role", body: `{"permission":"custom-ghec-role"}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				f := newAuthzFakeGitHub(t)
				f.mu.Lock()
				f.status, f.permBody = http.StatusOK, `{"permission":"read"}`
				f.mu.Unlock()
				grants := state.NewMemoryAuthzGrantStore()
				const ttl = 30 * time.Millisecond
				a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, ttl, time.Second)
				a.SetAuthzGrants(grants)
				if _, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); !ok {
					t.Fatal("seed AuthorizeRepo = ok=false, want true")
				}
				time.Sleep(ttl + 15*time.Millisecond)
				f.mu.Lock()
				f.permBody = tc.body
				f.mu.Unlock()
				if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermNone || ok {
					t.Fatalf("unmapped AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
				}
				if _, ok, _ := grants.LookupAuthzGrant(context.Background(), "alice", "o", "r"); !ok {
					t.Fatal("persisted grant evicted by a non-definitive 200 body")
				}
			})
		}
	})
	t.Run("keeps grant on non-rate-limited 403", func(t *testing.T) {
		t.Parallel()
		f := newAuthzFakeGitHub(t)
		f.mu.Lock()
		f.status, f.permBody = http.StatusOK, `{"permission":"read"}`
		f.mu.Unlock()
		grants := state.NewMemoryAuthzGrantStore()
		const ttl = 30 * time.Millisecond
		a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, ttl, time.Second)
		a.SetAuthzGrants(grants)
		if _, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); !ok {
			t.Fatal("seed AuthorizeRepo = ok=false, want true")
		}
		time.Sleep(ttl + 15*time.Millisecond)
		// 403 without a rate-limit signal: App misconfiguration says
		// nothing about alice's permission; the persisted grant survives.
		f.mu.Lock()
		f.status, f.permBody = http.StatusForbidden, `{"message":"Resource not accessible by integration"}`
		f.mu.Unlock()
		if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermNone || ok {
			t.Fatalf("403 AuthorizeRepo = (%v, %v), want (PermNone, false)", perm, ok)
		}
		if _, ok, _ := grants.LookupAuthzGrant(context.Background(), "alice", "o", "r"); !ok {
			t.Fatal("grant evicted by a non-definitive 403 denial")
		}
	})
}

// blockingAuthzGrantStore parks the persisted-grant save for one user on a
// gate so tests can observe the authorizer while a store write is in
// flight; every other key saves immediately.
type blockingAuthzGrantStore struct {
	mu          sync.Mutex
	byKey       map[string]state.AuthzGrant
	blockUser   string
	entered     chan struct{}
	onceEntered sync.Once
	release     chan struct{}
	saveCtx     context.Context
}

func (s *blockingAuthzGrantStore) LookupAuthzGrant(_ context.Context, username, owner, repo string) (state.AuthzGrant, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.byKey[username+"|"+owner+"/"+repo]
	return g, ok, nil
}

func (s *blockingAuthzGrantStore) SaveAuthzGrant(ctx context.Context, g state.AuthzGrant) error {
	s.mu.Lock()
	park := g.Username == s.blockUser
	s.saveCtx = ctx
	s.mu.Unlock()
	if park {
		s.onceEntered.Do(func() { close(s.entered) })
		<-s.release
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byKey[g.Username+"|"+g.Owner+"/"+g.Repo] = g
	return nil
}

func (s *blockingAuthzGrantStore) DeleteAuthzGrant(_ context.Context, username, owner, repo string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.byKey, username+"|"+owner+"/"+repo)
	return nil
}

func (s *blockingAuthzGrantStore) Close() error { return nil }

// TestAuthzGrantWriteBackOutsideLockAndDetached verifies the review fixes
// for the persisted-grant write-back: the store I/O runs after a.mu is
// released (a concurrent lookup for another key is not stalled behind an
// in-flight save), and the write uses a detached context so a caller
// disconnect cannot cancel it.
func TestAuthzGrantWriteBackOutsideLockAndDetached(t *testing.T) {
	t.Parallel()
	f := newAuthzFakeGitHub(t)
	store := &blockingAuthzGrantStore{
		byKey:     map[string]state.AuthzGrant{},
		blockUser: "alice",
		entered:   make(chan struct{}),
		release:   make(chan struct{}),
	}
	a := hub.NewGitHubRepoAuthorizer(&authzFakeTokens{token: "ghs_test"}, f.server.URL, time.Minute, time.Second)
	a.SetAuthzGrants(store)

	// Alice's confirmed lookup parks inside the (blocking) save.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = a.AuthorizeRepo(ctx, "alice", "o", "r1")
	}()
	select {
	case <-store.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("persisted-grant save never started")
	}

	// The caller's disconnect must not cancel the persisted write: the
	// store received a detached context.
	cancel()
	store.mu.Lock()
	saveCtx := store.saveCtx
	store.mu.Unlock()
	if saveCtx == nil || saveCtx.Err() != nil {
		t.Fatal("persist context is the caller's cancelled context; want a detached context")
	}

	// A concurrent lookup for a different key must not be stalled by the
	// in-flight write-back (no global-lock hold across store I/O).
	bobDone := make(chan struct{})
	go func() {
		defer close(bobDone)
		_, _ = a.AuthorizeRepo(context.Background(), "bob", "o", "r2")
	}()
	select {
	case <-bobDone:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent AuthorizeRepo blocked behind the persisted-grant write-back")
	}

	// Release the gate; everything completes and the grant is saved.
	close(store.release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("alice AuthorizeRepo did not return after the gate released")
	}
	store.mu.Lock()
	_, ok := store.byKey["alice|o/r1"]
	store.mu.Unlock()
	if !ok {
		t.Fatal("grant not saved after the gate released")
	}
}

// TestWrapAuthzAdmins covers the shared admin-bypass wrapper: nil,
// AllowAll, and empty admin lists pass through unchanged; a real authorizer
// with configured admins resolves admin logins locally and passes everyone
// else through.
func TestWrapAuthzAdmins(t *testing.T) {
	t.Parallel()
	if got := hub.WrapAuthzAdmins(nil, []string{"root"}); got != nil {
		t.Fatalf("WrapAuthzAdmins(nil) = %v, want nil", got)
	}
	allowAll := hub.AllowAllAuthorizer{}
	if got := hub.WrapAuthzAdmins(allowAll, []string{"root"}); got != allowAll {
		t.Fatalf("WrapAuthzAdmins(AllowAll) = %v, want unchanged AllowAll", got)
	}
	inner := &authzCountingInner{}
	if got := hub.WrapAuthzAdmins(inner, []string{"  "}); got != inner {
		t.Fatalf("WrapAuthzAdmins(empty admins) = %v, want the input authorizer", got)
	}
	a := hub.WrapAuthzAdmins(inner, []string{"Root"})
	if perm, ok := a.AuthorizeRepo(context.Background(), "ROOT", "o", "r"); perm != hub.PermAdmin || !ok {
		t.Fatalf("admin AuthorizeRepo = (%v, %v), want (PermAdmin, true)", perm, ok)
	}
	if inner.calls != 0 {
		t.Fatalf("inner calls for admin = %d, want 0", inner.calls)
	}
	if perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); perm != hub.PermRead || !ok {
		t.Fatalf("non-admin AuthorizeRepo = (%v, %v), want passthrough", perm, ok)
	}
	if inner.calls != 1 {
		t.Fatalf("inner calls for non-admin = %d, want 1", inner.calls)
	}
}

// authzCountingInner is a passthrough RepoAuthorizer counting calls.
type authzCountingInner struct{ calls int }

func (c *authzCountingInner) AuthorizeRepo(context.Context, string, string, string) (hub.RepoPermission, bool) {
	c.calls++
	return hub.PermRead, true
}
