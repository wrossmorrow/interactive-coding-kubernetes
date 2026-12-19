package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- GET /api/board rate_limited_until exposure (issue #722) ----------

// getBoardRaw serves GET /api/board?query and returns the decoded raw body
// map so tests can assert key presence/absence (omitempty contract).
func getBoardRaw(t *testing.T, srv *Server, query string) map[string]any {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/board"+query, nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board%s = %d: %s", query, rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board%s: %v", query, err)
	}
	return resp
}

// TestHandleBoardRateLimitOmittedWhenNotLimited proves the field is absent
// from the payload when no rate limit is active — both with no board backend
// at all and with a warm watcher whose deadline is zero.
func TestHandleBoardRateLimitOmittedWhenNotLimited(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedWebBoardMeta(t, store, sessions.Metadata{
		SessionID: "sess-rl", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused,
		Repo: "o/r", UpdatedAt: time.Now().UTC().Format(time.RFC3339),
	})

	// No watcher, no store reader: the field must not appear.
	srv := NewServer(Config{Store: store})
	resp := getBoardRaw(t, srv, "")
	if _, ok := resp["rate_limited_until"]; ok {
		t.Fatalf("rate_limited_until must be omitted when not rate limited: %v", resp)
	}

	// A poller watcher with a zero deadline must also omit it.
	w := NewTaskWatcher(nil, nil, 0)
	srv2 := NewServer(Config{Store: store})
	srv2.SetTaskWatcher(w)
	resp = getBoardRaw(t, srv2, "")
	if _, ok := resp["rate_limited_until"]; ok {
		t.Fatalf("rate_limited_until must be omitted with a zero deadline: %v", resp)
	}
}

// TestHandleBoardRateLimitPollerPath proves the poller path reflects
// TaskWatcher's effective deadline, including the past-deadline omission.
func TestHandleBoardRateLimitPollerPath(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedWebBoardMeta(t, store, sessions.Metadata{
		SessionID: "sess-rl", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused,
		Repo: "o/r", UpdatedAt: time.Now().UTC().Format(time.RFC3339),
	})

	deadline := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	w := NewTaskWatcher(nil, nil, 0)
	w.mu.Lock()
	w.rateLimitedUntil = deadline
	w.mu.Unlock()
	srv := NewServer(Config{Store: store})
	srv.SetTaskWatcher(w)

	resp := getBoardRaw(t, srv, "")
	got, ok := resp["rate_limited_until"].(string)
	if !ok {
		t.Fatalf("rate_limited_until missing from poller-path payload: %v", resp)
	}
	parsed, err := time.Parse(time.RFC3339, got)
	if err != nil {
		t.Fatalf("rate_limited_until %q not RFC3339: %v", got, err)
	}
	if !parsed.Equal(deadline) {
		t.Fatalf("rate_limited_until = %v, want %v", parsed, deadline)
	}

	// A lapsed deadline reports no active window: the field drops out again.
	w.mu.Lock()
	w.rateLimitedUntil = time.Now().Add(-time.Minute)
	w.mu.Unlock()
	resp = getBoardRaw(t, srv, "")
	if _, ok := resp["rate_limited_until"]; ok {
		t.Fatalf("rate_limited_until must be omitted once the deadline passed: %v", resp)
	}
}

// TestHandleBoardRateLimitWebPath proves the --role=web read path reports the
// max of the visible repos' persisted repos.rate_limited_until rows, that
// repo= narrows it, and that it disappears when no row is active.
func TestHandleBoardRateLimitWebPath(t *testing.T) {
	ctx := context.Background()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedWebBoardMeta(t, store, sessions.Metadata{
		SessionID: "sess-rl", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused,
		Repo: "o/a", UpdatedAt: time.Now().UTC().Format(time.RFC3339),
	})

	mem := state.NewMemoryBoardCacheStore()
	early := time.Now().Add(30 * time.Minute).UTC().Truncate(time.Second)
	late := time.Now().Add(2 * time.Hour).UTC().Truncate(time.Second)
	if err := mem.ExtendRepoRateLimits(ctx, []string{"o/a", "o/b"}, early); err != nil {
		t.Fatal(err)
	}
	if err := mem.ExtendRepoRateLimits(ctx, []string{"o/b"}, late); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(Config{Store: store, BoardCache: mem})

	// Max across repos without a filter.
	resp := getBoardRaw(t, srv, "")
	got, ok := resp["rate_limited_until"].(string)
	if !ok {
		t.Fatalf("rate_limited_until missing from web-path payload: %v", resp)
	}
	parsed, err := time.Parse(time.RFC3339, got)
	if err != nil {
		t.Fatalf("rate_limited_until %q not RFC3339: %v", got, err)
	}
	if !parsed.Equal(late) {
		t.Fatalf("rate_limited_until = %v, want the max deadline %v", parsed, late)
	}

	// repo= narrows to that repo's deadline (the earlier one here).
	resp = getBoardRaw(t, srv, "?repo=o/a")
	got, ok = resp["rate_limited_until"].(string)
	if !ok {
		t.Fatalf("rate_limited_until missing from repo=o/a payload: %v", resp)
	}
	parsed, err = time.Parse(time.RFC3339, got)
	if err != nil {
		t.Fatalf("rate_limited_until %q not RFC3339: %v", got, err)
	}
	if !parsed.Equal(early) {
		t.Fatalf("repo=o/a rate_limited_until = %v, want %v", parsed, early)
	}

	// A repo filter that matches no rate-limited row omits the field.
	resp = getBoardRaw(t, srv, "?repo=o/zz")
	if _, ok := resp["rate_limited_until"]; ok {
		t.Fatalf("rate_limited_until must be omitted for a repo with no active deadline: %v", resp)
	}
}
