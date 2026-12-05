package hub_test

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"net/http"
	"net/http/httptest"
)

func TestBoardWatcherStartPollsImmediately(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "hsha"}

	// A long interval would normally suppress the first poll for a full tick;
	// Start must poll immediately instead.
	w := hub.NewTaskWatcher(srv, fetcher, time.Hour)
	stop := w.Start(context.Background())
	defer stop()
	waitForCondition(t, 5*time.Second, func() bool {
		return fetcher.callsFor("pull:") >= 1
	}, "Start did not trigger an immediate poll within 5s")
}

func TestBoardSweepDedupsPolicyAndRunsPerRepo(t *testing.T) {
	t.Parallel()
	mergedTime := "2026-08-01T10:00:00Z"
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 53})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha-shared", Base: "main", HeadSHA: "hsha-1"}
	fetcher.pulls["o/r#53"] = &hub.PullInfo{Number: 53, State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha-shared", Base: "main", HeadSHA: "hsha-2"}
	fetcher.checks["o/r#hsha-1"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.runs["o/r#msha-shared"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z"}}
	fetcher.policies["o/r"] = &hub.AutomergePolicy{MaxChangedFiles: intPtr(10)}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("policy:"); got != 1 {
		t.Fatalf("policy calls = %d, want 1 (one repo per sweep)", got)
	}
	if got := fetcher.callsFor("runs:"); got != 1 {
		t.Fatalf("runs calls = %d, want 1 (one repo#merge-sha per sweep)", got)
	}
	if got := fetcher.callsFor("pull:"); got != 2 {
		t.Fatalf("pull calls = %d, want 2 (one per PR)", got)
	}
}

func TestBoardSweepFetchesPolicyBeforeCardWorkers(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 53})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	inner := newFakeBoardFetcher()
	inner.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "hsha-1"}
	inner.pulls["o/r#53"] = &hub.PullInfo{Number: 53, State: "open", Base: "main", HeadSHA: "hsha-2"}
	inner.policies["o/r"] = &hub.AutomergePolicy{MaxChangedFiles: intPtr(10)}
	fetcher := &gatedPolicyFetcher{
		fakeBoardFetcher: inner,
		want:             2,
		released:         make(chan struct{}),
		pullDone:         map[int]bool{},
	}

	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardPollWorkers(2))
	w.PollOnce(context.Background())

	// Both PRs must get file fetches in the same sweep: policyData is
	// guaranteed fresh before any card worker reads it.
	if got := inner.callsFor("files:"); got != 2 {
		t.Fatalf("files calls = %d, want 2 (policy must be fetched before any card worker runs)", got)
	}
}

func TestBoardSweepConcurrentPoolBoundedAndRefreshesAll(t *testing.T) {
	t.Parallel()
	repos := []string{"o/a", "o/b", "o/c", "o/d", "o/e"}
	store := newStore(t)
	seedEligibleCards(t, store, repos, 40)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	inner := newFakeBoardFetcher()
	for i := 0; i < 40; i++ {
		repo := repos[i%len(repos)]
		inner.pulls[fmt.Sprintf("%s#%d", repo, 1000+i)] = &hub.PullInfo{Number: 1000 + i, State: "open", Base: "main", HeadSHA: fmt.Sprintf("hsha-%d", i)}
	}
	inner.policies["o/a"] = &hub.AutomergePolicy{MaxChangedFiles: intPtr(10)}

	fetcher := &countingFetcher{inner: inner}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	if got := fetcher.maxInFlight(); got > 8 {
		t.Fatalf("max in-flight = %d, want <= 8", got)
	}
	if got := inner.callsFor("pull:"); got != 40 {
		t.Fatalf("pull calls = %d, want 40 (every card refreshed in one sweep)", got)
	}
}

func TestBoardSweepWorkersOneIsSerial(t *testing.T) {
	t.Parallel()
	repos := []string{"o/a", "o/b"}
	store := newStore(t)
	seedEligibleCards(t, store, repos, 20)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	inner := newFakeBoardFetcher()
	for i := 0; i < 20; i++ {
		repo := repos[i%len(repos)]
		inner.pulls[fmt.Sprintf("%s#%d", repo, 1000+i)] = &hub.PullInfo{Number: 1000 + i, State: "open", Base: "main", HeadSHA: fmt.Sprintf("hsha-%d", i)}
	}

	fetcher := &countingFetcher{inner: inner}
	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardPollWorkers(1))
	w.PollOnce(context.Background())

	if got := fetcher.maxInFlight(); got != 1 {
		t.Fatalf("max in-flight = %d, want 1 (serial)", got)
	}
	if got := inner.callsFor("pull:"); got != 20 {
		t.Fatalf("pull calls = %d, want 20", got)
	}
}

func TestBoardSweepNotFoundCachePreventsRefetch(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log via log.SetOutput.
	var mu sync.Mutex
	requests := 0
	status := http.StatusNotFound
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/issues") {
			mu.Lock()
			requests++
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if status == http.StatusOK {
			w.Write([]byte(`[]`))
		} else {
			w.Write([]byte(`{"message":"Not Found"}`))
		}
	}))
	defer server.Close()

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-ghost", Repo: "o/ghost", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithNotFoundCacheTTL(50*time.Millisecond))

	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(oldLog)

	w.PollOnce(context.Background())
	mu.Lock()
	if requests != 1 {
		mu.Unlock()
		t.Fatalf("requests after sweep 1 = %d, want 1", requests)
	}
	mu.Unlock()
	w.PollOnce(context.Background())
	mu.Lock()
	if requests != 1 {
		mu.Unlock()
		t.Fatalf("requests after sweep 2 = %d, want 1 (404 must be negative-cached)", requests)
	}
	mu.Unlock()
	if n := strings.Count(logBuf.String(), "negative-cached"); n != 1 {
		t.Fatalf("negative-cache log lines = %d, want 1 (first sweep only): %q", n, logBuf.String())
	}

	// After the TTL expires the repo is retried; a 200 response is a
	// non-404 outcome that is not negative-cached (retried next time).
	time.Sleep(60 * time.Millisecond)
	mu.Lock()
	status = http.StatusOK
	mu.Unlock()
	w.PollOnce(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if requests != 2 {
		t.Fatalf("requests after recovery sweep = %d, want 2", requests)
	}
}

func TestBoardSweepNotFoundCacheDisabledRefetchesEverySweep(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/issues") {
			mu.Lock()
			requests++
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"message":"Not Found"}`))
	}))
	defer server.Close()

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-ghost", Repo: "o/ghost", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithNotFoundCacheTTL(0))

	w.PollOnce(context.Background())
	w.PollOnce(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if requests != 2 {
		t.Fatalf("requests = %d, want 2 (disabled cache = legacy behavior)", requests)
	}
}

func TestBoardSweepNotFoundCacheTransientErrorRetried(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/issues") {
			mu.Lock()
			requests++
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"message":"boom"}`))
	}))
	defer server.Close()

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-x", Repo: "o/x", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	w := hub.NewTaskWatcher(srv, fetcher, 0)

	w.PollOnce(context.Background())
	w.PollOnce(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if requests != 2 {
		t.Fatalf("requests = %d, want 2 (transient errors are retried next sweep)", requests)
	}
}

// ---------- Release-resolution probe efficiency (#159) ----------

// TestBoardSweepStatsLineColdAndWarm drives two PollOnce sweeps against the
// fake fetcher: a cold sweep with fresh fetches must log one compact stats
// line with the reported counters; a warm sweep where everything revalidates
// with 304 must stay silent.
func TestBoardSweepStatsLineColdAndWarm(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log via log.SetOutput.
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-stats", Repo: "o/a", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 7})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/a#7"] = &hub.PullInfo{Number: 7, State: "open", Base: "main", HeadSHA: "hsha-7"}
	fetcher.reviews["o/a#7"] = []hub.PullReview{{ID: 1, State: "COMMENTED"}}
	fetcher.checks["o/a#hsha-7"] = []hub.CheckRunInfo{{Name: "ci"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)

	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(oldLog)

	// Cold sweep: open_issues + tags + pull + reviews + checks are all fresh.
	w.PollOnce(context.Background())
	line := boardSweepLogLine(t, &logBuf)
	if line == "" {
		t.Fatalf("cold sweep did not log a stats line: %q", logBuf.String())
	}
	if f := boardSweepStatField(t, line, "f="); f != 5 {
		t.Fatalf("stats line %q: f = %d, want 5 (open_issues, tags, pull, reviews, checks)", line, f)
	}
	if n := boardSweepStatField(t, line, "304="); n != 0 {
		t.Fatalf("stats line %q: 304 = %d, want 0", line, n)
	}
	if n := boardSweepStatField(t, line, "nf="); n != 0 {
		t.Fatalf("stats line %q: nf = %d, want 0", line, n)
	}
	if n := boardSweepStatField(t, line, "cmp="); n != 0 {
		t.Fatalf("stats line %q: cmp = %d, want 0", line, n)
	}
	if !strings.Contains(line, "rt=-") {
		t.Fatalf("stats line %q: want rt=- when no rate-limit headers are seen", line)
	}
	if !strings.Contains(line, "dur=") {
		t.Fatalf("stats line %q: want a dur= field", line)
	}

	// Warm sweep: every endpoint revalidates with 304 (the absent
	// automerge policy is an uncounted error, not a request outcome) and no
	// board data changed, so nothing may be logged.
	logBuf.Reset()
	w.PollOnce(context.Background())
	if l := boardSweepLogLine(t, &logBuf); l != "" {
		t.Fatalf("warm 304-only sweep logged a stats line %q; full log: %q", l, logBuf.String())
	}
}

// TestBoardSweepStatsRateLimitEdgeTrigger verifies the X-RateLimit-Remaining
// parsing and the edge-triggered emission rule: a warm sweep logs once when
// headroom drops low, stays silent while it stays low, and re-arms (logging
// again) once remaining recovers above the threshold and drops again.
func TestBoardSweepStatsRateLimitEdgeTrigger(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log via log.SetOutput.
	var mu sync.Mutex
	remaining := "4990"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		rem := remaining
		mu.Unlock()
		w.Header().Set("X-RateLimit-Limit", "5000")
		w.Header().Set("X-RateLimit-Remaining", rem)
		body := `{}`
		switch {
		case strings.Contains(r.URL.Path, "/files"):
			body = `[]`
		case strings.Contains(r.URL.Path, "/pulls/"):
			body = `{"number":1,"state":"open","base":{"ref":"main"},"head":{"ref":"main","sha":"hsha"},"labels":[]}`
		case strings.Contains(r.URL.Path, "/reviews"):
			body = `[]`
		case strings.Contains(r.URL.Path, "/check-runs"):
			body = `{"check_runs":[]}`
		case strings.Contains(r.URL.Path, "/issues"):
			body = `[]`
		case strings.Contains(r.URL.Path, "/tags"):
			body = `[]`
		case strings.Contains(r.URL.Path, "automerge-policy.json"):
			// {"maxChangedFiles":10}, base64-encoded.
			body = `{"type":"file","encoding":"base64","content":"eyJtYXhDaGFuZ2VkRmlsZXMiOjEwfQ=="}`
		}
		etag := `"e` + r.URL.Path + `"`
		w.Header().Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-rl", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0)

	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(oldLog)

	setRemaining := func(v string) {
		mu.Lock()
		remaining = v
		mu.Unlock()
	}

	// Sweep 1 (cold, healthy): non-trivial, so the line is emitted with the
	// parsed rate-limit headroom.
	w.PollOnce(context.Background())
	line := boardSweepLogLine(t, &logBuf)
	if line == "" {
		t.Fatalf("cold sweep did not log a stats line: %q", logBuf.String())
	}
	if !strings.Contains(line, "rt=4990/5000") {
		t.Fatalf("stats line %q: want rt=4990/5000", line)
	}

	// Sweep 2: everything revalidates with 304, but remaining dropped to 100
	// (<= 10% of 5000): the low-headroom crossing logs exactly once.
	setRemaining("100")
	logBuf.Reset()
	w.PollOnce(context.Background())
	line = boardSweepLogLine(t, &logBuf)
	if line == "" {
		t.Fatalf("low-headroom crossing did not log a stats line; full log: %q", logBuf.String())
	}
	if !strings.Contains(line, "rt=100/5000") {
		t.Fatalf("stats line %q: want rt=100/5000", line)
	}

	// Sweep 3: still low, already logged — the edge trigger must not repeat.
	logBuf.Reset()
	w.PollOnce(context.Background())
	if l := boardSweepLogLine(t, &logBuf); l != "" {
		t.Fatalf("sustained-low sweep re-logged %q; full log: %q", l, logBuf.String())
	}

	// Sweep 4: remaining recovers above the threshold — re-arm, silently.
	setRemaining("4990")
	logBuf.Reset()
	w.PollOnce(context.Background())
	if l := boardSweepLogLine(t, &logBuf); l != "" {
		t.Fatalf("recovery sweep logged %q; full log: %q", l, logBuf.String())
	}

	// Sweep 5: drops low again after re-arming — logs once more.
	setRemaining("100")
	logBuf.Reset()
	w.PollOnce(context.Background())
	if l := boardSweepLogLine(t, &logBuf); l == "" {
		t.Fatalf("second low-headroom crossing did not log; full log: %q", logBuf.String())
	}
}
