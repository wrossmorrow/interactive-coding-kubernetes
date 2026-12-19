package hub

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// staticAuthzTokens is a fixed TokenProvider for authz internal tests.
type staticAuthzTokens struct{ token string }

func (s staticAuthzTokens) Token(context.Context) (string, error) { return s.token, nil }

// delayedServer serves the collaborator-permission endpoint with a fixed
// delay so tests can park a singleflight leader mid-fetch.
func delayedServer(t *testing.T, delay time.Duration) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"permission":"read"}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestAuthzSingleflightFollowerHonorsContextCancel verifies that a caller
// waiting on an in-flight lookup for the same key is released with
// (PermNone, false) as soon as its own context is cancelled, rather than
// blocking for the leader's upstream round-trip.
func TestAuthzSingleflightFollowerHonorsContextCancel(t *testing.T) {
	t.Parallel()
	srv := delayedServer(t, 500*time.Millisecond)
	a := NewGitHubRepoAuthorizer(staticAuthzTokens{token: "ghs_test"}, srv.URL, time.Hour, time.Minute)

	// Leader: slow upstream call.
	leaderDone := make(chan struct{})
	var leaderPerm RepoPermission
	var leaderOK bool
	go func() {
		defer close(leaderDone)
		leaderPerm, leaderOK = a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	}()

	// Wait until the leader has parked on the upstream fetch, then have a
	// follower join the same singleflight with a soon-cancelled context.
	time.Sleep(100 * time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	followerDone := make(chan struct{})
	var followerPerm RepoPermission
	var followerOK bool
	go func() {
		defer close(followerDone)
		followerPerm, followerOK = a.AuthorizeRepo(ctx, "alice", "o", "r")
	}()
	time.Sleep(100 * time.Millisecond)
	cancelStarted := time.Now()
	cancel()

	select {
	case <-followerDone:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("follower still blocked 200ms after its context was cancelled; want fail-closed release")
	}
	if elapsed := time.Since(cancelStarted); elapsed > 200*time.Millisecond {
		t.Fatalf("follower returned after %v; want prompt release on cancellation", elapsed)
	}
	if followerPerm != PermNone || followerOK {
		t.Fatalf("follower = (%v, %v), want (PermNone, false)", followerPerm, followerOK)
	}

	// The leader must be unaffected by the follower's cancellation.
	<-leaderDone
	if leaderPerm != PermRead || !leaderOK {
		t.Fatalf("leader = (%v, %v), want (PermRead, true)", leaderPerm, leaderOK)
	}
}

// TestAuthzCachePrunesExpiredOnWrite verifies that expired cache entries are
// dropped when a new entry is written, bounding steady-state memory.
func TestAuthzCachePrunesExpiredOnWrite(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"permission":"read"}`))
	}))
	t.Cleanup(srv.Close)
	// Tiny TTLs so entries expire quickly.
	a := NewGitHubRepoAuthorizer(staticAuthzTokens{token: "ghs_test"}, srv.URL, 30*time.Millisecond, 30*time.Millisecond)

	// Populate many distinct keys; all entries expire after 30ms.
	for i := range 50 {
		if _, ok := a.AuthorizeRepo(context.Background(), "user", "o", fmt.Sprintf("repo%d", i)); !ok {
			t.Fatalf("initial AuthorizeRepo repo%d = ok=false, want true", i)
		}
	}
	a.mu.Lock()
	before := len(a.cache)
	a.mu.Unlock()
	if before == 0 {
		t.Fatal("cache empty before expiry; test setup failed")
	}

	// Let everything expire, then trigger a single write: the write prunes.
	time.Sleep(60 * time.Millisecond)
	if _, ok := a.AuthorizeRepo(context.Background(), "fresh", "o", "repo"); !ok {
		t.Fatal("post-expiry AuthorizeRepo = ok=false, want true")
	}
	a.mu.Lock()
	after := len(a.cache)
	a.mu.Unlock()
	if after != 1 {
		t.Fatalf("cache entries after prune-on-write = %d, want 1 (only the fresh key)", after)
	}
}

// TestAuthzCacheSizeCap verifies the hard size cap: if entry churn exceeds
// maxAuthzCacheEntries, the cache is hard-cleared (fail-closed, since the
// cache is only an optimization).
func TestAuthzCacheSizeCap(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"permission":"read"}`))
	}))
	t.Cleanup(srv.Close)
	a := NewGitHubRepoAuthorizer(staticAuthzTokens{token: "ghs_test"}, srv.URL, time.Hour, time.Minute)

	// Pre-fill beyond the cap with entries that are NOT expired, so only
	// the size cap (not expiry pruning) can clear them.
	a.mu.Lock()
	future := time.Now().Add(time.Hour)
	for i := range maxAuthzCacheEntries + 1 {
		a.cache[string(rune(i))+"|o/r"] = &authzEntry{perm: PermRead, allow: true, expiresAt: future}
	}
	a.mu.Unlock()

	if _, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r"); !ok {
		t.Fatal("AuthorizeRepo = ok=false, want true")
	}
	a.mu.Lock()
	n := len(a.cache)
	a.mu.Unlock()
	if n != 1 {
		t.Fatalf("cache size after over-cap write = %d, want 1 (hard clear then re-insert)", n)
	}
}

// countingAuthorizer counts upstream calls for the admin-bypass test.
type countingAuthorizer struct{ calls int }

func (c *countingAuthorizer) AuthorizeRepo(context.Context, string, string, string) (RepoPermission, bool) {
	c.calls++
	return PermRead, true
}

// TestAuthzAdminBypass verifies the issue #721 escape hatch: configured
// admin logins resolve every repo-scoped check locally as PermAdmin with
// zero inner (GitHub) calls — the rate-limit-window guarantee — while
// non-admin users pass through unchanged (matching, case-insensitively and
// after trimming).
func TestAuthzAdminBypass(t *testing.T) {
	t.Parallel()
	inner := &countingAuthorizer{}
	a := adminBypassAuthorizer{inner: inner, admins: map[string]bool{"root": true}}

	for _, user := range []string{"root", "ROOT", " root "} {
		perm, ok := a.AuthorizeRepo(context.Background(), user, "o", "r")
		if perm != PermAdmin || !ok {
			t.Fatalf("admin AuthorizeRepo(%q) = (%v, %v), want (PermAdmin, true)", user, perm, ok)
		}
	}
	if inner.calls != 0 {
		t.Fatalf("inner calls for admin users = %d, want 0 (no GitHub round trip)", inner.calls)
	}
	perm, ok := a.AuthorizeRepo(context.Background(), "alice", "o", "r")
	if perm != PermRead || !ok {
		t.Fatalf("non-admin AuthorizeRepo = (%v, %v), want passthrough (PermRead, true)", perm, ok)
	}
	if inner.calls != 1 {
		t.Fatalf("inner calls for non-admin = %d, want 1", inner.calls)
	}
	// An empty username is never an admin match.
	if perm, ok := a.AuthorizeRepo(context.Background(), "", "o", "r"); perm != PermRead || !ok {
		t.Fatalf("empty-user AuthorizeRepo = (%v, %v), want passthrough", perm, ok)
	}
}
