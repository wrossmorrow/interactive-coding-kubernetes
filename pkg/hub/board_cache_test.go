package hub_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"encoding/json"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
)

// TestBoardWarmHydrationEmptyRunsTerminal304Only (#203): a replica hydrated
// from a store snapshot of a merged PR with a definitively empty push-run set
// must reach the vacuous terminal after emptyRunsTerminalSweeps sweeps even
// when every runs fetch is a 304 — the runs etag hydrates and the stored
// empty set is never re-materialized as a fresh payload, so the definiteness
// signal (runs_known in the envelope / the 304 itself) must carry runsFetched.
func TestBoardWarmHydrationEmptyRunsTerminal304Only(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	cache := state.NewMemoryBoardCacheStore()
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	// Definitively empty push-run set: fetched fresh once, every later fetch
	// is a 304 (the fake keeps the etag it issued).
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{}

	ctx := context.Background()

	// Phase 1: a peer replica performs the fresh empty fetch and writes the
	// row through. The empty Runs payload is dropped by JSON omitempty, so
	// runs_known must carry the definiteness signal in the persisted envelope.
	w1 := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardCache(cache))
	w1.PollOnce(ctx)

	snap, err := cache.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.PRs) != 1 {
		t.Fatalf("store rows = %+v, want 1 PR", snap.PRs)
	}
	if snap.PRs[0].ETags["runs"] == "" {
		t.Fatalf("store row ETags = %+v, want a runs etag", snap.PRs[0].ETags)
	}
	var env map[string]any
	if err := json.Unmarshal(snap.PRs[0].Data, &env); err != nil {
		t.Fatal(err)
	}
	if env["runs_known"] != true {
		t.Fatalf("envelope = %s, want runs_known:true for a definitively empty run set", snap.PRs[0].Data)
	}

	// Phase 2: a fresh replica (hub restart) hydrates from the snapshot. The
	// hydrated runsFetched signal (RunsKnown) drives the vacuous-terminal
	// streak; the peer's runs ETag is NOT replayed (#454: ETags are scoped
	// to per-process auth tokens), so the first sweep issues exactly one
	// fresh runs fetch and later sweeps 304 against the in-process ETag.
	// After emptyRunsTerminalSweeps (3) sweeps the card must be vacuously
	// terminal: polling stops, with no further runs fetches.
	w2 := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardCache(cache))
	freshRuns := fetcher.callsFor("etag:runs:o/r#msha")
	for i := 0; i < 3; i++ { // emptyRunsTerminalSweeps
		w2.PollOnce(ctx)
	}
	if got := fetcher.callsFor("etag:runs:o/r#msha"); got != freshRuns+1 {
		t.Fatalf("fresh runs fetches = %d, want %d (stored ETags are never replayed: the first sweep cold-fetches once, later sweeps 304 on the in-process ETag)", got, freshRuns+1)
	}
	pullCalls := fetcher.callsFor("pull:")
	w2.PollOnce(ctx)
	if fetcher.callsFor("pull:") != pullCalls {
		t.Fatalf("pull calls grew after vacuous-terminal sweep: %d -> %d", pullCalls, fetcher.callsFor("pull:"))
	}
}

// ---------- GitHub rate-limit sweep backoff ----------

// TestRateLimitSweepSkippedUntilReset verifies that a 403 with
// X-RateLimit-Remaining: 0 sets the sweep-skip deadline (logged once), the
// next PollOnce within the window issues zero HTTP requests, and polling
// resumes once the reset has passed.
func TestRateLimitSweepSkippedUntilReset(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log.
	reset := time.Now().Add(2 * time.Second).Unix()
	env := newRateLimitTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset, 10))
		w.WriteHeader(http.StatusForbidden)
	})

	env.w.PollOnce(context.Background())
	if env.hits() == 0 {
		t.Fatal("first sweep issued no HTTP requests")
	}
	lines := rateLimitedLogLines(t, env)
	if len(lines) != 1 {
		t.Fatalf("rate-limit lines = %d, want 1 (logged once per deadline set): %v", len(lines), lines)
	}
	if want := time.Unix(reset, 0); !rateLimitLogDeadline(t, lines[0]).Equal(want) {
		t.Fatalf("deadline = %s, want %s", rateLimitLogDeadline(t, lines[0]), want)
	}
	afterFirst := env.hits()
	env.w.PollOnce(context.Background())
	if got := env.hits(); got != afterFirst {
		t.Fatalf("second PollOnce within backoff window issued %d more HTTP requests (%d -> %d)", got-afterFirst, afterFirst, got)
	}
	if lines2 := rateLimitedLogLines(t, env); len(lines2) != 1 {
		t.Fatalf("skipped sweep re-logged the deadline: %v", lines2)
	}

	// Wait past the reset, then polling must resume (requests flow again;
	// the stub keeps returning 403, which is fine — the point is that the
	// sweep is no longer skipped).
	time.Sleep(time.Until(time.Unix(reset, 0)) + 150*time.Millisecond)
	env.w.PollOnce(context.Background())
	if got := env.hits(); got <= afterFirst {
		t.Fatalf("polling did not resume after rate-limit reset: %d -> %d", afterFirst, got)
	}
}

// TestRateLimit429RetryAfter verifies that a 429 with Retry-After sets the
// deadline from the relative header and skips subsequent sweeps.
func TestRateLimit429RetryAfter(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log.
	env := newRateLimitTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusTooManyRequests)
	})

	start := time.Now()
	env.w.PollOnce(context.Background())
	if env.hits() == 0 {
		t.Fatal("first sweep issued no HTTP requests")
	}
	lines := rateLimitedLogLines(t, env)
	if len(lines) != 1 {
		t.Fatalf("rate-limit lines = %d, want 1: %v", len(lines), lines)
	}
	if got, want := rateLimitLogDeadline(t, lines[0]), start.Add(2*time.Second); got.Before(want.Add(-5*time.Second)) || got.After(want.Add(5*time.Second)) {
		t.Fatalf("deadline = %s, want ~%s (Retry-After: 2)", got, want)
	}

	afterFirst := env.hits()
	env.w.PollOnce(context.Background())
	if got := env.hits(); got != afterFirst {
		t.Fatalf("second PollOnce within Retry-After window issued %d more HTTP requests", got-afterFirst)
	}
}

// TestRateLimitDeadlineSurvivesPeerReplicaUpsert is the two-watcher regression
// test for the cross-replica LWW race: watcher A hits a simulated 429 and
// persists the deadline (logFetchError backfills it onto every known repo
// row); watcher B — a replica that never saw a rate limit — then performs a
// routine write-through upsert of the same repo row (a record with a zero
// RateLimitedUntil, exactly what TaskWatcher.upsertRepoCache sends when the
// replica is not rate-limited). The deadline must survive: a fresh
// LoadBoardCache still returns it, ClaimDueRepo still skips the repo, and
// watcher B's own PollOnce claims nothing (its hydration restored the skip
// deadline, so it issues zero HTTP requests).
func TestRateLimitDeadlineSurvivesPeerReplicaUpsert(t *testing.T) {
	ctx := context.Background()
	bc := state.NewMemoryBoardCacheStore()

	// Watcher A: the open-issues fetch succeeds (so o/a is a known repo for
	// the deadline backfill), the tags fetch 429s with Retry-After: 300.
	var aHits, bHits int
	var mu sync.Mutex
	aServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		aHits++
		mu.Unlock()
		switch r.URL.Path {
		case "/repos/o/a/tags":
			w.Header().Set("Retry-After", "300")
			w.WriteHeader(http.StatusTooManyRequests)
		case "/repos/o/a/issues":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		case "/repos/o/a/issues/1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"number":1,"state":"open"}`))
		case "/repos/o/a/contents/.github/automerge-policy.json":
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(aServer.Close)
	bServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		bHits++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(bServer.Close)

	newWatcher := func(name, serverURL string) *hub.TaskWatcher {
		store := newStore(t)
		seedBoardMeta(t, store, sessions.Metadata{SessionID: name, Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
		srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
		return hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: serverURL}, 0, hub.WithBoardCache(bc))
	}

	start := time.Now()
	wA := newWatcher("sess-a", aServer.URL)
	wA.PollOnce(ctx)
	if aHits == 0 {
		t.Fatal("watcher A sweep issued no HTTP requests")
	}

	// Watcher A persisted the deadline onto the repo row via the monotonic
	// deadline UPDATE (a 429 sets it ~300s out).
	snap, err := bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deadline := rateLimitedDeadlineOf(t, snap, "o/a")
	if want := start.Add(300 * time.Second); deadline.Before(want.Add(-10*time.Second)) || deadline.After(want.Add(10*time.Second)) {
		t.Fatalf("persisted deadline = %s, want ~%s (Retry-After: 300)", deadline, want)
	}

	// Watcher B's routine write-through of the same row: a non-rate-limited
	// replica's upsertRepoCache record — zero RateLimitedUntil. This must not
	// clear the deadline a peer just persisted.
	if err := bc.UpsertRepo(ctx, state.RepoCacheRecord{
		Repo: "o/a", Forge: "github", ETags: map[string]string{"tags": `W/"b1"`}, Tags: []byte(`[]`),
	}); err != nil {
		t.Fatal(err)
	}

	// A fresh load still returns the deadline.
	snap, err = bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := rateLimitedDeadlineOf(t, snap, "o/a"); !got.Equal(deadline) {
		t.Fatalf("deadline after peer upsert = %s, want it preserved at %s", got, deadline)
	}

	// ClaimDueRepo still skips the repo for every replica while the deadline
	// is active (next_poll_at is due by then; only the rate limit guards it).
	if repo, ok, err := bc.ClaimDueRepo(ctx, time.Now().Add(time.Minute), time.Hour); ok || err != nil || repo != "" {
		t.Fatalf("claim during active rate limit = (%q, %v, %v), want (\"\", false, nil)", repo, ok, err)
	}

	// Watcher B (never rate-limited on its own): hydration restores the skip
	// deadline from the shared store, so its sweep is skipped entirely — zero
	// HTTP requests — and the deadline is still intact afterwards.
	wB := newWatcher("sess-b", bServer.URL)
	wB.PollOnce(ctx)
	if bHits != 0 {
		t.Fatalf("watcher B issued %d HTTP requests; the shared rate-limit deadline should have skipped its sweep", bHits)
	}
	snap, err = bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := rateLimitedDeadlineOf(t, snap, "o/a"); !got.Equal(deadline) {
		t.Fatalf("deadline after watcher B sweep = %s, want it preserved at %s", got, deadline)
	}
}

// TestRateLimit429PersistsDeadlineBatched pins the storm cost of the 429
// persistence path: every known repo's deadline is persisted through the
// batched ExtendRepoRateLimits (one statement per call, never one per repo),
// and concurrent 429s of one sweep reuse the already-persisted set instead of
// each re-running the loop — so a two-repo storm (both tags fetches 429) costs
// at most two batched calls, never per-repo round-trips.
func TestRateLimit429PersistsDeadlineBatched(t *testing.T) {
	ctx := context.Background()
	bc := &countingBoardStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore()}

	var mu sync.Mutex
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		switch r.URL.Path {
		case "/repos/o/a/tags", "/repos/o/b/tags":
			w.Header().Set("Retry-After", "300")
			w.WriteHeader(http.StatusTooManyRequests)
		case "/repos/o/a/issues", "/repos/o/b/issues":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		case "/repos/o/a/contents/.github/automerge-policy.json", "/repos/o/b/contents/.github/automerge-policy.json":
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(server.Close)

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/b", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0, hub.WithBoardCache(bc))

	start := time.Now()
	w.PollOnce(ctx)
	if hits == 0 {
		t.Fatal("sweep issued no HTTP requests")
	}

	// Both repos carry the extended deadline (~300s out) in the store: the
	// batched call covers every repo known at the event, including repos whose
	// rows only exist as guarded deadline rows.
	snap, err := bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := start.Add(300 * time.Second)
	for _, repo := range []string{"o/a", "o/b"} {
		got := rateLimitedDeadlineOf(t, snap, repo)
		if got.Before(want.Add(-10*time.Second)) || got.After(want.Add(10*time.Second)) {
			t.Fatalf("%s deadline = %s, want ~%s (Retry-After: 300)", repo, got, want)
		}
	}

	// Persistence went exclusively through the batched method, and the
	// concurrent 429s shared it: at most one batched call per newly-known repo
	// fact (here: two 429 events, two repos => at most 2 batched calls), never
	// the old per-repo single calls.
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if bc.extendSingles != 0 {
		t.Fatalf("429 path made %d per-repo ExtendRepoRateLimit calls; want batched only", bc.extendSingles)
	}
	if bc.extendBatches > 2 {
		t.Fatalf("429 path made %d batched persistence calls; want one per sweep fact, not per event×repo", bc.extendBatches)
	}
	seen := map[string]bool{}
	for _, r := range bc.lastRepos {
		seen[r] = true
	}
	if !seen["o/a"] || !seen["o/b"] {
		t.Fatalf("last batched call covered %v, want both known repos", bc.lastRepos)
	}
}

// TestRateLimit429PersistRetriesAfterStoreFailure pins the retry behavior of
// the batched 429 persistence path: a transient ExtendRepoRateLimits failure
// must not silence persistence for the rest of the storm. The failing repos
// are un-marked from rateLimitDeadlineRepos, so the next 429 event carrying
// the same deadline (moved=false) re-issues the batched call until the store
// accepts it.
func TestRateLimit429PersistRetriesAfterStoreFailure(t *testing.T) {
	ctx := context.Background()
	bc := &flakyDeadlineStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore(), failNext: true}

	// Absolute reset shared by both 403s: the second event does not move the
	// deadline (moved=false), so persistence only re-runs because the failed
	// repos were un-marked. The storm only arms after a clean first sweep, so
	// the first 403 event already sees the full two-repo set (tagsData cached):
	// with both repos marked and moved=false, only the un-mark-on-error retry
	// re-issues persistence. o/a's 403 fires first (300ms) and its failing
	// persist + un-mark completes before o/b's event (900ms) reads the marks.
	want := time.Unix(time.Now().Add(300*time.Second).Unix(), 0)
	var storm atomic.Bool
	rateLimit403 := func(w http.ResponseWriter) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(want.Unix(), 10))
		http.Error(w, `{"message":"rate limited"}`, http.StatusForbidden)
	}
	okJSON := func(w http.ResponseWriter, body string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/o/a/tags", "/repos/o/b/tags":
			if !storm.Load() {
				okJSON(w, `[]`)
				return
			}
			if r.URL.Path == "/repos/o/a/tags" {
				time.Sleep(300 * time.Millisecond)
			} else {
				time.Sleep(900 * time.Millisecond)
			}
			rateLimit403(w)
		case "/repos/o/a/issues", "/repos/o/b/issues":
			okJSON(w, `[]`)
		case "/repos/o/a/contents/.github/automerge-policy.json", "/repos/o/b/contents/.github/automerge-policy.json":
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
		default:
			okJSON(w, `{}`)
		}
	}))
	t.Cleanup(server.Close)

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/b", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0, hub.WithBoardCache(bc))

	// Sweep 1: clean fetches — both repos land in tagsData, no 429.
	w.PollOnce(ctx)
	if bc.mu.Lock(); bc.extendBatches != 0 {
		bc.mu.Unlock()
		t.Fatal("clean sweep persisted a rate-limit deadline")
	}
	bc.mu.Unlock()
	storm.Store(true)

	// Sweep 2: both tags fetches 403 with the same reset.
	w.PollOnce(ctx)

	bc.mu.Lock()
	batches := bc.extendBatches
	bc.mu.Unlock()
	if batches != 2 {
		t.Fatalf("batched persistence calls = %d; want 2 (retry after the transient failure, not silenced for the storm)", batches)
	}

	// The retried batch landed: both repos carry the extended deadline.
	snap, err := bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, repo := range []string{"o/a", "o/b"} {
		got := rateLimitedDeadlineOf(t, snap, repo)
		if got.Before(want.Add(-10*time.Second)) || got.After(want.Add(10*time.Second)) {
			t.Fatalf("%s deadline = %s, want ~%s (X-RateLimit-Reset)", repo, got, want)
		}
	}
}

// TestRateLimitPersistRetriesOnSkippedTickAfterStoreFailure pins the
// no-later-429 retry path: when the transient ExtendRepoRateLimits failure
// un-marks the repos but the storm emits no further 429 event before the
// deadline lapses, the rate-limit-skipped PollOnce ticks themselves re-drive
// the batched persistence so the deadline still reaches the store. Once the
// retry lands, subsequent skipped ticks are no-ops (no re-persist).
func TestRateLimitPersistRetriesOnSkippedTickAfterStoreFailure(t *testing.T) {
	ctx := context.Background()
	bc := &flakyDeadlineStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore(), failNext: true}

	want := time.Unix(time.Now().Add(300*time.Second).Unix(), 0)
	var storm atomic.Bool

	okJSON := func(w http.ResponseWriter, body string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/o/a/tags":
			if !storm.Load() {
				okJSON(w, `[]`)
				return
			}
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(want.Unix(), 10))
			http.Error(w, `{"message":"rate limited"}`, http.StatusForbidden)
		case "/repos/o/b/tags":
			// o/b stays clean for the whole test: the storm emits exactly one
			// 429 event, so no later event can re-drive persistence.
			okJSON(w, `[]`)
		case "/repos/o/a/issues", "/repos/o/b/issues":
			okJSON(w, `[]`)
		case "/repos/o/a/contents/.github/automerge-policy.json", "/repos/o/b/contents/.github/automerge-policy.json":
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
		default:
			okJSON(w, `{}`)
		}
	}))
	t.Cleanup(server.Close)

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/b", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0, hub.WithBoardCache(bc))

	// Sweep 1: clean fetches — both repos land in tagsData, no 429.
	w.PollOnce(ctx)
	storm.Store(true)

	// Sweep 2: the single 429 arms the deadline; its batched persist fails
	// transiently and both repos are un-marked.
	w.PollOnce(ctx)
	bc.mu.Lock()
	batches := bc.extendBatches
	bc.mu.Unlock()
	if batches != 1 {
		t.Fatalf("batched persistence calls = %d; want 1 (the failing storm write)", batches)
	}
	snap, err := bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range snap.Repos {
		if (r.Repo == "o/a" || r.Repo == "o/b") && !r.RateLimitedUntil.IsZero() {
			t.Fatalf("%s deadline = %s before retry; want unpersisted (transient failure)", r.Repo, r.RateLimitedUntil)
		}
	}

	// Sweep 3: no further 429 — the sweep skips, but the skipped tick must
	// re-drive the persistence and land the deadline in the store.
	w.PollOnce(ctx)
	bc.mu.Lock()
	batches = bc.extendBatches
	bc.mu.Unlock()
	if batches != 2 {
		t.Fatalf("batched persistence calls = %d; want 2 (retry fired from the skipped tick, not only a later 429)", batches)
	}
	snap, err = bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, repo := range []string{"o/a", "o/b"} {
		got := rateLimitedDeadlineOf(t, snap, repo)
		if got.Before(want.Add(-10*time.Second)) || got.After(want.Add(10*time.Second)) {
			t.Fatalf("%s deadline = %s, want ~%s (X-RateLimit-Reset)", repo, got, want)
		}
	}

	// Sweep 4: still rate-limited, everything marked persisted — the skipped
	// tick must be a no-op, not another write-through.
	w.PollOnce(ctx)
	bc.mu.Lock()
	batches = bc.extendBatches
	bc.mu.Unlock()
	if batches != 2 {
		t.Fatalf("batched persistence calls = %d; want 2 (subsequent skipped ticks must not re-persist)", batches)
	}
}

// TestRateLimitPlain403NoSweepSkip verifies that a 403 without rate-limit
// headers (bad token, permission) is an ordinary per-call error: no backoff
// deadline, no sweep skip, and the usual per-call error logging still runs.
func TestRateLimitPlain403NoSweepSkip(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log.
	env := newRateLimitTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"message":"Forbidden"}`, http.StatusForbidden)
	})

	env.w.PollOnce(context.Background())
	if lines := rateLimitedLogLines(t, env); len(lines) != 0 {
		t.Fatalf("plain 403 set a backoff deadline: %v", lines)
	}
	afterFirst := env.hits()
	if afterFirst == 0 {
		t.Fatal("sweep issued no HTTP requests")
	}
	env.w.PollOnce(context.Background())
	if got := env.hits(); got <= afterFirst {
		t.Fatalf("plain 403 must not skip sweeps: %d -> %d", afterFirst, got)
	}
}

// TestRateLimitDeadlineFallback verifies deadline computation when the reset
// headers are unusable: a past X-RateLimit-Reset and a missing/unparseable
// Retry-After both clamp to the conservative fallback backoff (~60s), never
// disabling backoff.
func TestRateLimitDeadlineFallback(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log.
	cases := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{
			name: "reset in the past",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(-5*time.Minute).Unix(), 10))
				w.WriteHeader(http.StatusForbidden)
			},
		},
		{
			name: "unparseable Retry-After",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", "soon")
				w.WriteHeader(http.StatusTooManyRequests)
			},
		},
		{
			name: "missing Retry-After",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusTooManyRequests)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newRateLimitTestEnv(t, tc.handler)
			start := time.Now()
			env.w.PollOnce(context.Background())
			lines := rateLimitedLogLines(t, env)
			if len(lines) != 1 {
				t.Fatalf("rate-limit lines = %d, want 1: %v", len(lines), lines)
			}
			want := start.Add(60 * time.Second)
			if got := rateLimitLogDeadline(t, lines[0]); got.Before(want.Add(-10*time.Second)) || got.After(want.Add(10*time.Second)) {
				t.Fatalf("deadline = %s, want ~%s (fallback backoff)", got, want)
			}
			afterFirst := env.hits()
			env.w.PollOnce(context.Background())
			if got := env.hits(); got != afterFirst {
				t.Fatalf("second PollOnce within fallback window issued %d more HTTP requests", got-afterFirst)
			}
		})
	}
}

// ---------- BoardCacheStore warm hydration + fail-open write-through ----------

// TestBoardCacheHydrateWarmStart verifies the board-cache persistence seam
// end to end: watcher w1 writes through to the store (repo/issue/PR rows with
// the resolved release chip), then a fresh watcher w2 over a fresh fetcher
// warm-hydrates from the same store — serving the cached release chip and
// issue/PR data WITHOUT replaying the stored ETags (token-scoped per
// process, #454) and issuing zero cold-start FetchCompare probes.
func TestBoardCacheHydrateWarmStart(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	metas := []sessions.Metadata{m}

	cache := state.NewMemoryBoardCacheStore()
	f1 := newFakeBoardFetcher()
	seedBoardCacheFetcher(f1)
	w1 := hub.NewTaskWatcher(srv, f1, 0, hub.WithBoardCache(cache))
	w1.PollOnce(context.Background())

	snap, err := cache.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 1 || len(snap.Issues) != 1 || len(snap.PRs) != 1 {
		t.Fatalf("write-through rows = repos %d issues %d prs %d, want 1/1/1", len(snap.Repos), len(snap.Issues), len(snap.PRs))
	}
	rr, ir, pr := snap.Repos[0], snap.Issues[0], snap.PRs[0]
	if rr.Forge != "github" || rr.ETags["tags"] == "" || len(rr.Tags) == 0 {
		t.Fatalf("repo record = %+v", rr)
	}
	if _, ok := rr.ETags["open_issues"]; ok {
		t.Fatalf("repo record persisted an open_issues etag (%q), want none: the row stores no open-issue payload, so a hydrated etag would 304 the first post-restart sweep and drop backlog cards", rr.ETags["open_issues"])
	}
	if ir.Forge != "github" || ir.ETag == "" || ir.Title != "an issue" || ir.State != "open" || len(ir.Data) == 0 {
		t.Fatalf("issue record = %+v", ir)
	}
	if !pr.Merged || pr.MergeCommitSHA != "m1" || pr.HeadSHA != "h1" || pr.ETags["pr"] == "" || len(pr.Data) == 0 {
		t.Fatalf("PR record = %+v", pr)
	}
	if pr.ReleaseTag != "v1.0.0" || !pr.ReleaseResolved {
		t.Fatalf("PR release projections = tag %q resolved %v, want v1.0.0/true", pr.ReleaseTag, pr.ReleaseResolved)
	}
	if n := f1.callsFor("compare:"); n == 0 {
		t.Fatal("w1 issued no compare probes; test seed is broken")
	}

	// Warm start: fresh fetcher (empty ETag table) + fresh watcher over the
	// same store.
	f2 := newFakeBoardFetcher()
	seedBoardCacheFetcher(f2)
	w2 := hub.NewTaskWatcher(srv, f2, 0, hub.WithBoardCache(cache))
	w2.PollOnce(context.Background())

	views := w2.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	if views[0].Release == nil || views[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release chip = %+v, want v1.0.0 (hydration lost it)", views[0].Release)
	}
	if views[0].PR == nil || views[0].PR.Title != "merged PR" {
		t.Fatalf("PR not served from cache: %+v", views[0].PR)
	}
	if views[0].Issue == nil || views[0].Issue.Title != "an issue" {
		t.Fatalf("issue not served from cache: %+v", views[0].Issue)
	}
	if n := f2.callsFor("compare:"); n != 0 {
		t.Fatalf("warm start issued %d FetchCompare probes, want 0", n)
	}
	f2.mu.Lock()
	seen := make(map[string]string, len(f2.seenEtag))
	for k, v := range f2.seenEtag {
		seen[k] = v
	}
	f2.mu.Unlock()
	// Stored ETags are never replayed on warm hydration (#454: GitHub folds
	// the auth token into its weak ETags, so another process's ETag is
	// dead-on-arrival): every fetch goes out without If-None-Match.
	for key := range map[string]bool{
		"tags:o/r": true, "issue:o/r#10": true, "pull:o/r#9": true,
	} {
		if got := seen[key]; got != "" {
			t.Fatalf("etag sent for %s = %q, want empty (stored ETags are token-scoped and never imported, #454)", key, got)
		}
	}
	// The open-issues ETag is never persisted, so the warm start must re-fetch
	// the open-issue list with no etag (not 304 against a stale one).
	if got := seen["open_issues:o/r"]; got != "" {
		t.Fatalf("etag sent for open_issues:o/r = %q, want empty (open_issues etags are not persisted)", got)
	}
}

// TestBoardCacheHydrateSkipsLegacyOpenIssuesETag is the regression for the
// warm-hydration gap: a legacy repos row persisted an "open_issues" ETag but
// not the open-issue list payload. Hydrating that ETag would 304 the first
// post-restart sweep (the fake fetcher below 304s on exactly that ETag) and
// leave openIssuesData empty — silently dropping zero-session backlog cards.
// Hydration must drop the stored etag and re-fetch the list in full.
func TestBoardCacheHydrateSkipsLegacyOpenIssuesETag(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, boardCacheMeta())
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	cache := state.NewMemoryBoardCacheStore()
	legacy := state.RepoCacheRecord{
		Repo: "o/r", Forge: "github",
		ETags: map[string]string{"open_issues": `W/"stale"`},
	}
	if err := cache.UpsertRepo(context.Background(), legacy); err != nil {
		t.Fatal(err)
	}

	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	f.openIssues["o/r"] = []hub.IssueInfo{
		{Number: 60, Title: "Backlog issue", State: "open", UpdatedAt: "2026-08-02T00:00:00Z", HTMLURL: "https://example/issue/60"},
	}
	// The stale etag would 304 if it were ever hydrated and sent.
	f.tegs["open_issues:o/r"] = `W/"stale"`

	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(cache))
	w.PollOnce(context.Background())

	f.mu.Lock()
	sent := f.seenEtag["open_issues:o/r"]
	calls := f.calls["open_issues:o/r"]
	f.mu.Unlock()
	if calls == 0 {
		t.Fatal("no open-issues fetch after warm start")
	}
	if sent != "" {
		t.Fatalf("open-issues fetch sent stored etag %q, want none (legacy open_issues etags must not hydrate)", sent)
	}

	views := w.BoardCards([]sessions.Metadata{boardCacheMeta()})
	var backlog bool
	for _, c := range views {
		if c.IssueNumber == 60 {
			backlog = c.Issue != nil && c.Issue.Title == "Backlog issue" && len(c.Sessions) == 0
		}
	}
	if !backlog {
		t.Fatalf("backlog card 60 missing after warm start: %+v", views)
	}
}

// TestBoardCacheHydrationWatermarkCoversConcurrentWrite verifies the
// hydration high-water mark is armed BEFORE the full load: rows whose
// changed_at lands during the hydration query are absent from the hydration
// snapshot but must still be applied by the same sweep's cross-replica
// refresh (changed_at > mark), never stranded stale in the in-memory view.
// The write target mirrors the production race: a repo another replica owns
// (never claimed here) whose session IS on this replica's board, so the
// applied cache row survives the sweep's stale-entry pruning.
func TestBoardCacheHydrationWatermarkCoversConcurrentWrite(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	seedBoardMeta(t, store, sessions.Metadata{
		SessionID: "sess-peer", Repo: "o/peer", SessionKind: sessions.KindSuggest,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 12,
	})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	st := &concurrentWriteBoardCacheStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore()}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(st))
	w.PollOnce(context.Background())

	// o/peer's row was never due for claim (future NextPollAt), so the only
	// path that can apply its issue row is the cross-replica refresh. If the
	// armed mark was captured after the load returned, the refresh's
	// changed_at > mark filter drops the row and the card renders without
	// issue data.
	views := w.BoardCards([]sessions.Metadata{m, {
		SessionID: "sess-peer", Repo: "o/peer", SessionKind: sessions.KindSuggest,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 12,
	}})
	var card *hub.BoardCard
	for i := range views {
		if views[i].Repo == "o/peer" {
			card = &views[i]
		}
	}
	if card == nil {
		t.Fatalf("o/peer card missing: %+v", views)
	}
	if card.Issue == nil || card.Issue.Title != "Landed during hydration" {
		t.Fatalf("issue landed during hydration was missed by the incremental refresh (stale watermark): issue = %+v", card.Issue)
	}
}

// TestBoardCacheRefreshOverlapsLaggedClockPeerWrite is the #208 regression
// test: a peer replica's upsert commits just after the replica's captured
// high-water mark, but its changed_at (DB clock lagging the app clock, here
// by 1s — within the boardCacheClockOverlap margin) lands numerically below
// the mark. Without the overlap margin the row fails changed_at > mark for
// this and every later incremental load, so the non-claiming replica serves
// the card stale until the row changes again. With the margin the row is
// re-read (idempotently) and applied.
func TestBoardCacheRefreshOverlapsLaggedClockPeerWrite(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	seedBoardMeta(t, store, sessions.Metadata{
		SessionID: "sess-lag-peer", Repo: "o/lagpeer", SessionKind: sessions.KindSuggest,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 21,
	})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	// DB clock 1s behind the app clock: a peer write committed right after
	// the first sweep's mark looks numerically older than the mark.
	st := &laggedClockBoardCacheStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore(), lag: time.Second}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	// Positive interval so the repos claimed by sweep 1 (both repos are
	// freshly registered and immediately due) are NOT due again in sweep 2:
	// a claimed repo is excluded from the cross-replica refresh's skip set,
	// and this test's target row (o/lagpeer) must go through that refresh.
	w := hub.NewTaskWatcher(srv, f, time.Minute, hub.WithBoardCache(st))

	w.PollOnce(context.Background()) // hydration + first refresh arms the watermark

	// A peer merge lands just after the mark.
	ctx := context.Background()
	data, _ := json.Marshal(hub.IssueInfo{Number: 21, Title: "Peer merge", State: "open"})
	if err := st.UpsertIssue(ctx, state.IssueCacheRecord{
		Repo: "o/lagpeer", Forge: "github", Number: 21, State: "open",
		Title: "Peer merge", Data: data,
	}); err != nil {
		t.Fatal(err)
	}

	w.PollOnce(context.Background())

	views := w.BoardCards([]sessions.Metadata{m, {
		SessionID: "sess-lag-peer", Repo: "o/lagpeer", SessionKind: sessions.KindSuggest,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 21,
	}})
	var card *hub.BoardCard
	for i := range views {
		if views[i].Repo == "o/lagpeer" {
			card = &views[i]
		}
	}
	if card == nil {
		t.Fatalf("o/lagpeer card missing: %+v", views)
	}
	if card.Issue == nil || card.Issue.Title != "Peer merge" {
		t.Fatalf("peer row with changed_at below the captured mark was skipped (missing clock-overlap margin): issue = %+v", card.Issue)
	}
}

// TestBoardCacheLoadFailOpen verifies a LoadBoardCache error degrades to
// today's cold-start behavior: the sweep fetches, resolves, and renders.
func TestBoardCacheLoadFailOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	st := &failingBoardCacheStore{loadErr: errors.New("boom")}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(st))
	w.PollOnce(context.Background())

	views := w.BoardCards([]sessions.Metadata{m})
	if len(views) != 1 || views[0].PR == nil || views[0].PR.Title != "merged PR" {
		t.Fatalf("cold-start board after load failure = %+v", views)
	}
	if views[0].Release == nil || views[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release chip = %+v, want v1.0.0 (normal cold-start crawl)", views[0].Release)
	}
	// Two load attempts per sweep: the one-shot cold-start hydration plus
	// the per-sweep cross-replica refresh; both must fail open.
	if st.loads != 2 {
		t.Fatalf("LoadBoardCache calls = %d, want 2 (hydration + cross-replica refresh)", st.loads)
	}
}

// TestBoardCacheUpsertFailOpen verifies Upsert* errors never fail or stall
// the sweep: the board still renders and the store was still invoked.
func TestBoardCacheUpsertFailOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	st := &failingBoardCacheStore{upsertErr: errors.New("write rejected")}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(st))
	w.PollOnce(context.Background())

	views := w.BoardCards([]sessions.Metadata{m})
	if len(views) != 1 || views[0].PR == nil {
		t.Fatalf("board after upsert failures = %+v", views)
	}
	if views[0].Release == nil || views[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release chip = %+v, want v1.0.0", views[0].Release)
	}
	st.mu.Lock()
	upserts := st.upserts
	st.mu.Unlock()
	if upserts == 0 {
		t.Fatal("sweep performed no write-through upserts")
	}
}

// TestBoardCacheInvalidateWritesThroughClearedRelease verifies that a tag-set
// change which invalidates release resolutions is persisted to the board
// cache store: the cleared (no ReleaseTag, unresolved) row overwrites the
// stale resolved row, so warm hydration on the next startup cannot resurrect
// a stale chip and permanently skip re-resolution against the new tag set.
func TestBoardCacheInvalidateWritesThroughClearedRelease(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	cache := state.NewMemoryBoardCacheStore()
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(cache))
	w.PollOnce(context.Background())

	snap, err := cache.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.PRs) != 1 || snap.PRs[0].ReleaseTag != "v1.0.0" || !snap.PRs[0].ReleaseResolved {
		t.Fatalf("initial store rows = %+v, want one PR resolved to v1.0.0", snap.PRs)
	}

	// A tag added out of order (an older tag after known tags): the whole
	// repo's release cache is invalidated. Force the subsequent
	// re-resolution to fail (the new oldest tag's probe errors) so the sweep
	// cannot immediately re-resolve a fresh chip — the store row must end
	// the sweep cleared, not stale-resolved.
	f.mu.Lock()
	f.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}, {Tag: "v0.8.0"}}
	f.tegs["tags:o/r"] = "etag-changed" // defeat the 304 so the new tag set is fetched
	f.compareErr["o/r#m1#v0.8.0"] = errors.New("compare boom")
	f.mu.Unlock()

	w.PollOnce(context.Background())

	snap, err = cache.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.PRs) != 1 {
		t.Fatalf("store rows = %+v, want one PR", snap.PRs)
	}
	if snap.PRs[0].ReleaseTag != "" || snap.PRs[0].ReleaseResolved {
		t.Fatalf("store row after invalidation = tag %q resolved %v, want cleared (\"\"/false), not the stale chip",
			snap.PRs[0].ReleaseTag, snap.PRs[0].ReleaseResolved)
	}
}

// ---------- Horizontal peer work claiming ----------

// TestBoardPollTwoWatchersClaimSplit is the concurrency test for the shared
// BoardCacheStore claim path: two TaskWatcher replicas sharing one memory
// store race their PollOnce sweeps over the same due repos. Every repo must
// be polled exactly once across the two replicas (split, not duplicated),
// and an immediately-following tick must poll nothing (no double-poll within
// one interval). Must stay green under -race -shuffle=on.
func TestBoardPollTwoWatchersClaimSplit(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	repos := []string{"o/a", "o/b", "o/c", "o/d", "o/e", "o/f"}
	for i, repo := range repos {
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID:   fmt.Sprintf("sess-claim-%d", i),
			Repo:        repo,
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusActive,
			UpdatedAt:   nowISO(),
			IssueNumber: 100 + i,
		})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	// One shared board cache store = the two replicas' shared claim queue.
	shared := state.NewMemoryBoardCacheStore()
	fa, fb := newFakeBoardFetcher(), newFakeBoardFetcher()
	wa := hub.NewTaskWatcher(srv, fa, time.Minute, hub.WithBoardCache(shared))
	wb := hub.NewTaskWatcher(srv, fb, time.Minute, hub.WithBoardCache(shared))

	countPerRepo := func(repo string) int {
		return fa.calls["open_issues:"+repo] + fb.calls["open_issues:"+repo]
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); wa.PollOnce(context.Background()) }()
	go func() { defer wg.Done(); wb.PollOnce(context.Background()) }()
	wg.Wait()

	// Every repo was polled exactly once across the two replicas: the
	// per-repo sweep work (open issues / tags / policy) is split, not
	// duplicated.
	for _, repo := range repos {
		if n := countPerRepo(repo); n != 1 {
			t.Errorf("repo %s polled %d times across two watchers, want exactly 1 (open_issues counts: fa=%d fb=%d)",
				repo, n, fa.calls["open_issues:"+repo], fb.calls["open_issues:"+repo])
		}
		for _, kind := range []string{"tags:", "policy:"} {
			if n := fa.calls[kind+repo] + fb.calls[kind+repo]; n != 1 {
				t.Errorf("repo %s %s fetched %d times, want exactly 1", repo, kind, n)
			}
		}
	}

	// An immediately-following tick polls nothing: the claim schedule
	// advanced every repo by the full interval.
	snapshot := func() int {
		n := 0
		for _, repo := range repos {
			for _, kind := range []string{"open_issues:", "tags:", "policy:"} {
				n += fa.calls[kind+repo] + fb.calls[kind+repo]
			}
		}
		return n
	}
	before := snapshot()
	wa.PollOnce(context.Background())
	wb.PollOnce(context.Background())
	if after := snapshot(); after != before {
		t.Fatalf("second tick issued %d more per-repo fetches, want 0 (no double-poll within one interval)", after-before)
	}
}

// TestBoardPollOrphanRepoStopsBeingClaimed is the orphan-repo case for claim
// scoping (the #202 regression): a repo row that exists in the shared store
// but in no replica's repo set (registered here directly, as a row left over
// from a config that no longer exists would be) must stop being claimed and
// GitHub-polled once its registration goes stale (> 2 poll intervals),
// instead of being polled forever. A repo that is still in a repo set keeps
// being re-registered and polled every interval.
func TestBoardPollOrphanRepoStopsBeingClaimed(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{
		SessionID: "sess-keep", Repo: "o/keep", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 8,
	})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	// An orphan row from a config that no longer exists: no watcher's repo
	// set contains o/orphan, so nothing will ever re-register it.
	if err := shared.RegisterRepos(context.Background(), []string{"o/orphan"}); err != nil {
		t.Fatal(err)
	}
	f := newFakeBoardFetcher()
	interval := 15 * time.Millisecond
	w := hub.NewTaskWatcher(srv, f, interval, hub.WithBoardCache(shared))

	// First sweep: o/keep is claimed from the repo set; o/orphan's fresh
	// registration is also due, so it is claimed and polled exactly once
	// (pre-fix behavior — after this point it must never be polled again).
	w.PollOnce(context.Background())
	if n := f.calls["open_issues:o/orphan"] + f.calls["open_issues:o/keep"]; n != 2 {
		t.Fatalf("first sweep polled %d repos, want 2 (one per due repo)", n)
	}

	// Outwait the registration freshness window (2 intervals) with margin,
	// so the orphan row is due but its registration is stale.
	time.Sleep(150 * time.Millisecond)

	w.PollOnce(context.Background())

	if n := f.calls["open_issues:o/orphan"]; n != 1 {
		t.Fatalf("orphan repo polled %d times total, want 1 (must stop being claimed once its registration goes stale)", n)
	}
	if n := f.calls["open_issues:o/keep"]; n != 2 {
		t.Fatalf("still-registered repo polled %d times total, want 2 (re-registered + claimed every interval)", n)
	}
}

// TestBoardPollRefreshUsesIncrementalHighWater verifies the per-sweep
// cross-replica refresh goes through LoadBoardCacheSince with an advancing
// high-water mark: the first refresh after hydration starts from the mark
// hydration armed (non-zero), and each subsequent refresh starts from the
// mark captured by the previous one — steady-state cost is O(delta), not a
// full-table reload per sweep.
func TestBoardPollRefreshUsesIncrementalHighWater(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, boardCacheMeta())
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	inner := state.NewMemoryBoardCacheStore()
	cache := &recordingBoardCacheStore{MemoryBoardCacheStore: inner}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, time.Minute, hub.WithBoardCache(cache))

	w.PollOnce(context.Background())
	w.PollOnce(context.Background())

	cache.mu.Lock()
	defer cache.mu.Unlock()
	if len(cache.since) != 2 {
		t.Fatalf("LoadBoardCacheSince calls = %d, want 2 (one per sweep refresh)", len(cache.since))
	}
	if cache.since[0].IsZero() {
		t.Fatal("first refresh used a zero watermark; hydration must arm the high-water mark")
	}
	if !cache.since[1].After(cache.since[0]) {
		t.Fatalf("second watermark %v not after first %v; the mark must advance each sweep", cache.since[1], cache.since[0])
	}
}

// TestBoardPollNonClaimedReplicaRefreshesFromStore covers the cross-replica
// serving path: when a replica claims nothing this tick (every repo owned by
// a peer), it must still re-read the shared board cache store so its board
// view does not freeze at the one-shot hydration snapshot. The peer's
// write-through must surface via BoardCards without any GitHub fetch.
func TestBoardPollNonClaimedReplicaRefreshesFromStore(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{
		SessionID: "sess-refresh", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 42,
	}
	seedBoardMeta(t, store, meta)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	fa := newFakeBoardFetcher()
	fa.issues["o/r#42"] = &hub.IssueInfo{Number: 42, Title: "v1", State: "open"}
	wa := hub.NewTaskWatcher(srv, fa, time.Minute, hub.WithBoardCache(shared))
	// First sweep: the single watcher claims o/r and fetches issue 42 (v1),
	// which the watcher writes through to the shared store.
	wa.PollOnce(context.Background())
	if got := wa.BoardCards([]sessions.Metadata{meta}); len(got) != 1 || got[0].Issue == nil || got[0].Issue.Title != "v1" {
		t.Fatalf("first sweep board = %+v, want issue title v1", got)
	}

	// A peer replica fetches an updated issue and writes it through to the
	// shared store (simulated directly here).
	rec := state.IssueCacheRecord{Repo: "o/r", Number: 42, FetchedAt: time.Now()}
	rec.Data, _ = json.Marshal(&hub.IssueInfo{Number: 42, Title: "v2", State: "open"})
	if err := shared.UpsertIssue(context.Background(), rec); err != nil {
		t.Fatalf("UpsertIssue: %v", err)
	}

	// Second sweep: o/r is not due (the interval has not elapsed), so this
	// replica claims nothing and must issue no GitHub fetch — but the
	// cross-replica refresh must apply the peer's write to its board view.
	fa.mu.Lock()
	before := fa.calls["issue:o/r#42"] + fa.calls["open_issues:o/r"] + fa.calls["tags:o/r"] + fa.calls["policy:o/r"]
	fa.mu.Unlock()
	wa.PollOnce(context.Background())
	fa.mu.Lock()
	after := fa.calls["issue:o/r#42"] + fa.calls["open_issues:o/r"] + fa.calls["tags:o/r"] + fa.calls["policy:o/r"]
	fa.mu.Unlock()
	if after != before {
		t.Fatalf("non-claiming sweep issued %d fetches, want 0", after-before)
	}
	got := wa.BoardCards([]sessions.Metadata{meta})
	if len(got) != 1 || got[0].Issue == nil || got[0].Issue.Title != "v2" {
		t.Fatalf("board after cross-replica refresh = %+v, want issue title v2 (refresh must re-read the shared store)", got)
	}
}

// TestClaimDueReposRegisterErrorFailsOpen verifies that a RegisterRepos
// failure degrades to duplicated sweeps (every discovered repo polled)
// instead of an empty claim set that skips every repo.
func TestClaimDueReposRegisterErrorFailsOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	repos := []string{"o/a", "o/b"}
	for i, repo := range repos {
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID:   fmt.Sprintf("sess-regfail-%d", i),
			Repo:        repo,
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusActive,
			UpdatedAt:   nowISO(),
			IssueNumber: 200 + i,
		})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fa := newFakeBoardFetcher()
	w := hub.NewTaskWatcher(srv, fa, time.Minute,
		hub.WithBoardCache(&registerFailingBoardStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore()}))
	w.PollOnce(context.Background())

	for _, repo := range repos {
		if n := fa.calls["open_issues:"+repo]; n != 1 {
			t.Errorf("repo %s open_issues fetched %d times after a RegisterRepos error, want 1 (claim must fail open)", repo, n)
		}
	}
}

// ---------- #265: stale webhook write-through must not regress newer state ----------

// TestBoardPollStaleWebhookWriteDoesNotRegressNewerState covers the #265
// regression: on a multi-replica deployment a webhook POST can land on a
// replica that never polls the repo (no local baseline), and its write-through
// persists the older GitHub state to the shared store stamped with the
// receiver's now() as changed_at. The claiming replica's cross-replica refresh
// must NOT apply that stale record over its newer in-memory PR/issue state:
// the replica's own still-valid ETag would 304 the repair fetch, so a merged
// card would flip back to "open" and stay there indefinitely (merged PRs
// change no more on GitHub).
func TestBoardPollStaleWebhookWriteDoesNotRegressNewerState(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{
		SessionID: "sess-265", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52, IssueNumber: 7,
	}
	seedBoardMeta(t, store, meta)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	ctx := context.Background()

	// Replica B claims o/r, polls PR 52 to the merged state S1 (updated_at
	// U1) and issue 7 to its closed state, and writes both through.
	fb := newFakeBoardFetcher()
	fb.pulls["o/r#52"] = &hub.PullInfo{
		Number: 52, Title: "PR", State: "closed", Merged: true, HeadSHA: "h52",
		MergedAt: "2026-01-02T00:00:00Z", MergeCommitSHA: "m52", Base: "main",
		UpdatedAt: "2026-01-02T00:00:00Z",
	}
	fb.issues["o/r#7"] = &hub.IssueInfo{Number: 7, Title: "issue v2", State: "closed", UpdatedAt: "2026-01-02T00:00:00Z"}
	wb := hub.NewTaskWatcher(srv, fb, time.Minute, hub.WithBoardCache(shared))
	wb.PollOnce(ctx)
	{
		cards := wb.BoardCards([]sessions.Metadata{meta})
		if len(cards) != 1 || cards[0].PR == nil || !cards[0].PR.Merged ||
			cards[0].Issue == nil || cards[0].Issue.Title != "issue v2" {
			t.Fatalf("B board after first sweep = %+v, want merged PR + issue v2", cards)
		}
	}

	// Replica A never polls o/r: it has no local baseline and receives an
	// older webhook payload (pre-merge PR at updated_at U0 < U1, stale issue
	// at U0) which it applies and writes through to the shared store.
	fa := newFakeBoardFetcher()
	wa := hub.NewTaskWatcher(srv, fa, time.Minute,
		hub.WithBoardCache(shared), hub.WithWebhookBroadcastDebounce(0))
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "pull_request",
		PullRequest: &hub.GitHubWebhookPullRequest{
			Action: "opened", Number: 52, Title: "PR", State: "open", HeadSHA: "h52",
			UpdatedAt: "2026-01-01T00:00:00Z",
			Repo:      hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "issues",
		Issue: &hub.GitHubWebhookIssue{
			Action: "opened", Number: 7, Title: "issue v1", State: "open",
			UpdatedAt: "2026-01-01T00:00:00Z",
			Repo:      hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})
	for _, p := range []string{"pull:", "issue:", "open_issues:", "tags:", "policy:"} {
		if n := fa.callsFor(p); n != 0 {
			t.Fatalf("replica A fetcher calls %s* = %d, want 0 (webhook must not fetch)", p, n)
		}
	}

	// B's next sweep: o/r is not due (the interval has not elapsed), so B
	// only refreshes from the store — which now carries A's stale records
	// under a newer changed_at. B's newer in-memory state must survive.
	wb.PollOnce(ctx)
	cards := wb.BoardCards([]sessions.Metadata{meta})
	if len(cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(cards))
	}
	if cards[0].PR == nil || !cards[0].PR.Merged || cards[0].PR.State != "closed" {
		t.Errorf("PR after stale webhook refresh = %+v, want the merged S1 state (merged stays merged)", cards[0].PR)
	}
	if cards[0].Issue == nil || cards[0].Issue.Title != "issue v2" || cards[0].Issue.State != "closed" {
		t.Errorf("issue after stale webhook refresh = %+v, want the newer closed issue v2", cards[0].Issue)
	}
}

// TestBoardPollStaleWebhookReviewDoesNotRegressNewerReview covers the #265
// per-ID review guard: a webhook review delivery older than the claiming
// replica's cached same-ID review must not regress it through the store
// refresh, even when the stale store record carries no PR payload at all
// (the receiver never polled the PR, so its write-through envelope has
// reviews but no pull).
func TestBoardPollStaleWebhookReviewDoesNotRegressNewerReview(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{
		SessionID: "sess-265-rv", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 53,
	}
	seedBoardMeta(t, store, meta)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	ctx := context.Background()

	// Replica B polls the open PR with an approved review (submitted_at U1).
	fb := newFakeBoardFetcher()
	fb.pulls["o/r#53"] = &hub.PullInfo{
		Number: 53, Title: "PR", State: "open", HeadSHA: "h53", Base: "main",
		UpdatedAt: "2026-01-02T00:00:00Z",
	}
	fb.reviews["o/r#53"] = []hub.PullReview{
		{ID: 9, State: "APPROVED", SubmittedAt: "2026-01-02T00:00:00Z"},
	}
	wb := hub.NewTaskWatcher(srv, fb, time.Minute, hub.WithBoardCache(shared))
	wb.PollOnce(ctx)
	{
		cards := wb.BoardCards([]sessions.Metadata{meta})
		if len(cards) != 1 || cards[0].PR == nil || cards[0].PR.ReviewState != "approved" {
			t.Fatalf("B board after first sweep = %+v, want review state approved", cards)
		}
	}

	// Replica A (no local baseline) receives an older review delivery
	// (same ID, older submitted_at, different state) and writes it through.
	fa := newFakeBoardFetcher()
	wa := hub.NewTaskWatcher(srv, fa, time.Minute,
		hub.WithBoardCache(shared), hub.WithWebhookBroadcastDebounce(0))
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "pull_request_review",
		Review: &hub.GitHubWebhookReview{
			PullRequest: struct {
				Number  int    `json:"number"`
				HTMLURL string `json:"html_url"`
			}{Number: 53},
			Action: "submitted", ID: 9, State: "CHANGES_REQUESTED",
			SubmittedAt: "2026-01-01T00:00:00Z",
			Repo:        hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})

	// B's refresh must keep the newer cached approval.
	wb.PollOnce(ctx)
	cards := wb.BoardCards([]sessions.Metadata{meta})
	if len(cards) != 1 || cards[0].PR == nil || cards[0].PR.ReviewState != "approved" {
		t.Fatalf("B board after stale webhook review refresh = %+v, want review state approved (newer cached review wins)", cards)
	}
}

// ---------- #441: split check_run/workflow_run delivery must merge, not replace ----------

// TestBoardPollSplitCheckRunDeliveryKeepsBothReplicasChecks covers the
// multi-replica check_run merge: check_run webhooks never bump
// pull.updated_at, so the envelope-level stale guard cannot protect checks.
// When split deliveries land on two replicas (B terminates {build}, A
// terminates {test}), A's last-writer-wins store envelope lacks B's check —
// applying it must MERGE per name (max ID wins), not wholesale-replace, or
// B's board silently loses {build}. A later stale same-name delivery (lower
// ID) must not regress B's newer check either.
func TestBoardPollSplitCheckRunDeliveryKeepsBothReplicasChecks(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{
		SessionID: "sess-441-ck", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 71,
	}
	seedBoardMeta(t, store, meta)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	ctx := context.Background()
	newFetcher := func() *fakeBoardFetcher {
		fb := newFakeBoardFetcher()
		// Identical updated_at on both replicas: the envelope stale guard
		// never fires for split check_run deliveries.
		fb.pulls["o/r#71"] = &hub.PullInfo{
			Number: 71, Title: "PR", State: "open", HeadSHA: "h71", Base: "main",
			UpdatedAt: "2026-01-01T00:00:00Z",
		}
		return fb
	}

	// Both replicas poll PR 71: B claims it; A (not due) hydrates B's
	// envelope through the store refresh so its webhook write-through
	// carries the PR payload.
	fb := newFetcher()
	wb := hub.NewTaskWatcher(srv, fb, time.Minute, hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0))
	wb.PollOnce(ctx)
	fa := newFetcher()
	wa := hub.NewTaskWatcher(srv, fa, time.Minute, hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0))
	wa.PollOnce(ctx)

	// Split check_run delivery: B terminates {build,id=100}, then A
	// terminates {test,id=200} — A's write-through (last writer wins)
	// leaves the store envelope carrying only {test}.
	wb.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "check_run",
		CheckRun: &hub.GitHubWebhookCheckRun{
			Action: "completed", ID: 100, Name: "build", Status: "completed",
			Conclusion: "success", HeadSHA: "h71",
			Repo: hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "check_run",
		CheckRun: &hub.GitHubWebhookCheckRun{
			Action: "completed", ID: 200, Name: "test", Status: "completed",
			Conclusion: "success", HeadSHA: "h71",
			Repo: hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})

	// B's next sweep is refresh-only (the interval has not elapsed) and
	// applies A's record: the merge must keep BOTH checks.
	wb.PollOnce(ctx)
	cards := wb.BoardCards([]sessions.Metadata{meta})
	if len(cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(cards))
	}
	got := map[string]hub.BoardCheck{}
	for _, ch := range cards[0].Checks {
		got[ch.Name] = ch
	}
	if len(got) != 2 || got["build"].Id != 100 || got["test"].Id != 200 {
		t.Fatalf("B board after applying peer record = %+v, want both build(id=100) and test(id=200)", cards[0].Checks)
	}

	// A stale same-name delivery (build re-runs with a lower ID on A,
	// which never saw B's build) must not regress B's newer check through
	// the store.
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "check_run",
		CheckRun: &hub.GitHubWebhookCheckRun{
			Action: "completed", ID: 90, Name: "build", Status: "completed",
			Conclusion: "failure", HeadSHA: "h71",
			Repo: hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})
	wb.PollOnce(ctx)
	cards = wb.BoardCards([]sessions.Metadata{meta})
	if len(cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(cards))
	}
	for _, ch := range cards[0].Checks {
		if ch.Name == "build" && (ch.Id != 100 || ch.Conclusion != "success") {
			t.Fatalf("stale lower-ID build regressed B's check: %+v", cards[0].Checks)
		}
	}
	if len(cards[0].Checks) != 2 {
		t.Fatalf("checks after stale same-name delivery = %+v, want still exactly build+test", cards[0].Checks)
	}
}

// TestBoardPollSplitRunDeliveryKeepsNewerRuns is the runs twin of
// TestBoardPollSplitCheckRunDeliveryKeepsBothReplicasChecks: workflow_run
// webhooks also never bump pull.updated_at, so applying a peer's merged-PR
// run record must merge per workflow key (newest CreatedAt wins) instead of
// wholesale-replacing — B's webhook-newer ci.yml run must not be clobbered
// back to A's older failed ci.yml record (which would flip the card's main
// build red).
func TestBoardPollSplitRunDeliveryKeepsNewerRuns(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{
		SessionID: "sess-441-rn", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 72,
	}
	seedBoardMeta(t, store, meta)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	ctx := context.Background()
	fb := newFakeBoardFetcher()
	fb.pulls["o/r#72"] = &hub.PullInfo{
		Number: 72, Title: "PR", State: "closed", Merged: true, HeadSHA: "h72",
		MergedAt: "2026-01-01T00:00:00Z", MergeCommitSHA: "m72", Base: "main",
		UpdatedAt: "2026-01-01T00:00:00Z",
	}
	wb := hub.NewTaskWatcher(srv, fb, time.Minute, hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0))
	wb.PollOnce(ctx)
	fa := newFakeBoardFetcher()
	wa := hub.NewTaskWatcher(srv, fa, time.Minute, hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0))
	wa.PollOnce(ctx)

	// Split workflow_run delivery on the merge commit: B terminates the
	// NEWER ci.yml run (success, 01-02), then A — which never saw B's
	// delivery and has not refreshed since — terminates the OLDER ci.yml
	// run (failed, 01-01). A's last-writer-wins envelope carries only the
	// older failed run.
	wb.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "workflow_run",
		WorkflowRun: &hub.GitHubWebhookWorkflowRun{
			Action: "completed", Event: "push", ID: 2, Name: "CI",
			Path: ".github/workflows/ci.yml", HeadSHA: "m72", Status: "completed",
			Conclusion: "success", HTMLURL: "http://x/ci-new",
			CreatedAt: "2026-01-02T00:00:00Z",
			Repo:      hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "workflow_run",
		WorkflowRun: &hub.GitHubWebhookWorkflowRun{
			Action: "completed", Event: "push", ID: 1, Name: "CI",
			Path: ".github/workflows/ci.yml", HeadSHA: "m72", Status: "completed",
			Conclusion: "failure", HTMLURL: "http://x/ci-old",
			CreatedAt: "2026-01-01T00:00:00Z",
			Repo:      hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})

	// B's refresh-only sweep applies A's older record: the per-workflow-key
	// merge (newest CreatedAt wins) must keep B's newer success run.
	wb.PollOnce(ctx)
	cards := wb.BoardCards([]sessions.Metadata{meta})
	if len(cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(cards))
	}
	if cards[0].MainBuild == nil || cards[0].MainBuild.Conclusion != "success" || cards[0].MainBuild.HTMLURL != "http://x/ci-new" {
		t.Fatalf("B main build after applying peer record = %+v, want the newer success ci.yml run", cards[0].MainBuild)
	}
}

// TestBoardPollStaleEnvelopeStillMergesChecks covers the envelope-gate
// asymmetry: check_run deliveries never bump pull.updated_at, so replica A
// can write through an envelope carrying an OLDER pull.updated_at plus a
// check replica B never saw (split delivery: A got the check_run, B got a
// PR edit that advanced B's cached updated_at). The envelope-level stale
// guard must not drop the checks: mergeBoardChecks is self-guarded (max Id
// per name), so the merge applies even for a stale envelope — while the
// stale PR payload itself must not regress B's newer state.
func TestBoardPollStaleEnvelopeStillMergesChecks(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{
		SessionID: "sess-441-stale-ck", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 73,
	}
	seedBoardMeta(t, store, meta)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	ctx := context.Background()

	// Replica B polls PR 73 to its NEWER state (updated_at 01-02).
	fb := newFakeBoardFetcher()
	fb.pulls["o/r#73"] = &hub.PullInfo{
		Number: 73, Title: "PR-newer", State: "open", HeadSHA: "h73", Base: "main",
		UpdatedAt: "2026-01-02T00:00:00Z",
	}
	wb := hub.NewTaskWatcher(srv, fb, time.Minute, hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0))
	wb.PollOnce(ctx)

	// Replica A (never polls) receives the OLDER pull delivery (updated_at
	// 01-01) plus a check_run B never saw, and writes through the combined
	// stale envelope.
	fa := newFakeBoardFetcher()
	wa := hub.NewTaskWatcher(srv, fa, time.Minute, hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0))
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "pull_request",
		PullRequest: &hub.GitHubWebhookPullRequest{
			Action: "opened", Number: 73, Title: "PR-older", State: "open", HeadSHA: "h73",
			UpdatedAt: "2026-01-01T00:00:00Z",
			Repo:      hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "check_run",
		CheckRun: &hub.GitHubWebhookCheckRun{
			Action: "completed", ID: 300, Name: "lint", Status: "completed",
			Conclusion: "success", HeadSHA: "h73",
			Repo: hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})

	// B's refresh-only sweep applies A's stale envelope: the check must
	// still merge, and B's newer PR state must not regress.
	wb.PollOnce(ctx)
	cards := wb.BoardCards([]sessions.Metadata{meta})
	if len(cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(cards))
	}
	var lint *hub.BoardCheck
	for i := range cards[0].Checks {
		if cards[0].Checks[i].Name == "lint" {
			lint = &cards[0].Checks[i]
		}
	}
	if lint == nil || lint.Id != 300 || lint.Conclusion != "success" {
		t.Fatalf("B checks after applying stale peer envelope = %+v, want lint(id=300) merged", cards[0].Checks)
	}
	if cards[0].PR == nil || cards[0].PR.Title != "PR-newer" {
		t.Errorf("B PR after applying stale peer envelope = %+v, want the newer 01-02 state (PR-newer)", cards[0].PR)
	}
}

// TestBoardPollStaleEnvelopeStillMergesRuns is the runs twin of
// TestBoardPollStaleEnvelopeStillMergesChecks: a peer envelope carrying an
// older pull.updated_at plus a workflow_run this replica never saw must
// still merge its runs (mergeBoardRuns is self-guarded by newest CreatedAt
// per workflow key), instead of being dropped wholesale by the envelope
// stale guard.
func TestBoardPollStaleEnvelopeStillMergesRuns(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{
		SessionID: "sess-441-stale-rn", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 74,
	}
	seedBoardMeta(t, store, meta)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	ctx := context.Background()

	// Replica B polls merged PR 74 to its NEWER state (updated_at 01-02).
	fb := newFakeBoardFetcher()
	fb.pulls["o/r#74"] = &hub.PullInfo{
		Number: 74, Title: "PR-newer", State: "closed", Merged: true, HeadSHA: "h74",
		MergedAt: "2026-01-01T00:00:00Z", MergeCommitSHA: "m74", Base: "main",
		UpdatedAt: "2026-01-02T00:00:00Z",
	}
	wb := hub.NewTaskWatcher(srv, fb, time.Minute, hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0))
	wb.PollOnce(ctx)

	// Replica A (never polls) receives the OLDER merged pull delivery
	// (updated_at 01-01) plus a workflow_run on the merge commit B never
	// saw, and writes through the combined stale envelope.
	fa := newFakeBoardFetcher()
	wa := hub.NewTaskWatcher(srv, fa, time.Minute, hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0))
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "pull_request",
		PullRequest: &hub.GitHubWebhookPullRequest{
			Action: "closed", Number: 74, Title: "PR-older", State: "closed", HeadSHA: "h74",
			UpdatedAt: "2026-01-01T00:00:00Z", Merged: true, MergedAt: "2026-01-01T00:00:00Z",
			MergeCommitSHA: "m74", Base: struct {
				Ref string `json:"ref"`
			}{Ref: "main"},
			Repo: hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})
	wa.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "workflow_run",
		WorkflowRun: &hub.GitHubWebhookWorkflowRun{
			Action: "completed", Event: "push", ID: 7, Name: "CI",
			Path: ".github/workflows/ci.yml", HeadSHA: "m74", Status: "completed",
			Conclusion: "success", HTMLURL: "http://x/ci-74",
			CreatedAt: "2026-01-01T00:00:00Z",
			Repo:      hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})

	// B's refresh-only sweep applies A's stale envelope: the run must still
	// merge onto the card, and B's newer PR state must not regress.
	wb.PollOnce(ctx)
	cards := wb.BoardCards([]sessions.Metadata{meta})
	if len(cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(cards))
	}
	if cards[0].MainBuild == nil || cards[0].MainBuild.Conclusion != "success" || cards[0].MainBuild.HTMLURL != "http://x/ci-74" {
		t.Fatalf("B main build after applying stale peer envelope = %+v, want the peer's ci.yml run merged", cards[0].MainBuild)
	}
	if cards[0].PR == nil || cards[0].PR.Title != "PR-newer" {
		t.Errorf("B PR after applying stale peer envelope = %+v, want the newer 01-02 state (PR-newer)", cards[0].PR)
	}
}

// ---------- #444: webhook write-through must preserve persisted ETags ----------

// TestBoardCacheWebhookWriteThroughKeepsPersistedETags is the #444
// regression: on a multi-replica hub a webhook write-through lands on a
// replica that never polls the repo — it holds payloads but no ETags — and
// its upsert must not erase the ETags the polling replica persisted for the
// same rows (the store-side ETag-preserving merge). ETags are never
// REPLAYED into another process (#454: they are token-scoped), so the
// restarted watcher below still serves the hydrated payloads but sends no
// If-None-Match on its first sweep.
func TestBoardCacheWebhookWriteThroughKeepsPersistedETags(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	ctx := context.Background()

	// Watcher A polls o/r and persists the full bundle: per-kind PR ETags
	// (pr/files/pr-reviews/checks/runs), the issue ETag, and the repo tags
	// ETag.
	fa := newFakeBoardFetcher()
	seedBoardCacheFetcher(fa)
	fa.policies["o/r"] = &hub.AutomergePolicy{}
	fa.files["o/r#9"] = []string{"a.go"}
	fa.checks["o/r#h1"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fa.runs["o/r#m1"] = []hub.ActionsRunInfo{{Name: "ci", Status: "completed", Conclusion: "success", CreatedAt: "2026-01-02T00:00:00Z"}}
	wa := hub.NewTaskWatcher(srv, fa, 0, hub.WithBoardCache(shared))
	wa.PollOnce(ctx)

	// Watcher B never polls o/r (no hydration, no fetcher data): it receives
	// webhook deliveries carrying payloads but no ETags. The pull_request
	// delivery establishes B's local PR payload; the check_run write-through
	// then fires upsertPRCache with an empty ETag map — which must not
	// erase A's persisted ETags.
	fb := newFakeBoardFetcher()
	wb := hub.NewTaskWatcher(srv, fb, 0, hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0))
	wb.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "pull_request",
		PullRequest: &hub.GitHubWebhookPullRequest{
			Action: "closed", Number: 9, Title: "merged PR", State: "closed",
			Merged: true, MergedAt: "2026-01-02T00:00:00Z", MergeCommitSHA: "m1",
			HeadSHA: "h1", UpdatedAt: "2026-01-02T00:00:00Z",
			Base: struct {
				Ref string `json:"ref"`
			}{Ref: "main"},
			Repo: hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})
	wb.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "check_run",
		CheckRun: &hub.GitHubWebhookCheckRun{
			Action: "completed", ID: 7, Name: "lint", Status: "completed",
			Conclusion: "success", HeadSHA: "h1",
			Repo: hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})
	if n := fb.callsFor(""); n != 0 {
		t.Fatalf("non-poller replica issued %d fetches, want 0 (webhooks must not fetch)", n)
	}

	// The store row must still carry A's ETags after the ETag-less
	// write-through (erase-on-write is the #444 bug).
	snap, err := shared.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var prRow *state.PRCacheRecord
	for i := range snap.PRs {
		if snap.PRs[i].Repo == "o/r" && snap.PRs[i].Number == 9 {
			prRow = &snap.PRs[i]
		}
	}
	if prRow == nil {
		t.Fatal("PR row o/r#9 missing from the shared store")
	}
	for _, kind := range []string{"pr", "files", "checks", "runs"} {
		if prRow.ETags[kind] == "" {
			t.Fatalf("webhook write-through erased the persisted %q ETag (#444): etags = %+v", kind, prRow.ETags)
		}
	}

	// Watcher C is a restarted pod: fresh watcher + fresh fetcher whose
	// server side holds exactly the ETags A generated. It must NOT replay
	// them: GitHub folds the auth token into its weak ETags, so A's ETags
	// are dead-on-arrival under C's token (#454) — C cold-fetches every
	// kind with no If-None-Match while still serving the hydrated payloads.
	fc := newFakeBoardFetcher()
	seedBoardCacheFetcher(fc)
	fa.mu.Lock()
	for k, v := range fa.tegs {
		fc.tegs[k] = v
	}
	fa.mu.Unlock()
	wc := hub.NewTaskWatcher(srv, fc, 0, hub.WithBoardCache(shared))
	wc.PollOnce(ctx)

	warmKeys := []string{
		"pull:o/r#9", "files:o/r#9",
		"checks:o/r#h1", "runs:o/r#m1",
		"issue:o/r#10", "tags:o/r",
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	for _, key := range warmKeys {
		if sent := fc.seenEtag[key]; sent != "" {
			t.Fatalf("warm start replayed the persisted ETag for %s (%q): ETags are token-scoped per process and must never be imported (#454)", key, sent)
		}
	}
}
