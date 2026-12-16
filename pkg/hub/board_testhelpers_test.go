package hub_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"encoding/json"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"net/http"
	"net/http/httptest"
)

type fakeBoardFetcher struct {
	mu          sync.Mutex
	pulls       map[string]*hub.PullInfo
	files       map[string][]string
	reviews     map[string][]hub.PullReview
	issues      map[string]*hub.IssueInfo
	checks      map[string][]hub.CheckRunInfo
	runs        map[string][]hub.ActionsRunInfo
	runsErr     map[string]error
	policies    map[string]*hub.AutomergePolicy
	openIssues  map[string][]hub.IssueInfo
	tags        map[string][]hub.BoardRelease
	compares    map[string]int
	compareErr  map[string]error
	tagsErr     map[string]error
	tegs        map[string]string
	calls       map[string]int
	compareTags []string
	// seenEtag records the most recent etag argument received per fetch key
	// (used by the board-cache hydration tests to verify stored ETags are
	// sent on a warm start).
	seenEtag map[string]string
	// tagsGate, when non-nil for a repo, blocks FetchTags after the call has
	// been recorded (tag coalescing tests hold the first job in flight).
	tagsGate map[string]chan struct{}
}

func newFakeBoardFetcher() *fakeBoardFetcher {
	return &fakeBoardFetcher{
		pulls:      map[string]*hub.PullInfo{},
		files:      map[string][]string{},
		reviews:    map[string][]hub.PullReview{},
		issues:     map[string]*hub.IssueInfo{},
		checks:     map[string][]hub.CheckRunInfo{},
		runs:       map[string][]hub.ActionsRunInfo{},
		runsErr:    map[string]error{},
		policies:   map[string]*hub.AutomergePolicy{},
		openIssues: map[string][]hub.IssueInfo{},
		tags:       map[string][]hub.BoardRelease{},
		compares:   map[string]int{},
		compareErr: map[string]error{},
		tagsErr:    map[string]error{},
		tegs:       map[string]string{},
		calls:      map[string]int{},
		seenEtag:   map[string]string{},
	}
}

func (f *fakeBoardFetcher) notModified(etag, key string) bool {
	f.seenEtag[key] = etag
	return etag != "" && etag == f.tegs[key]
}

func (f *fakeBoardFetcher) nextETag(key string) string {
	f.calls["etag:"+key]++
	return fmt.Sprintf("etag-%d", f.calls["etag:"+key])
}

func (f *fakeBoardFetcher) FetchPull(_ context.Context, repo string, pr int, etag string) (*hub.PullInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%d", repo, pr)
	f.calls["pull:"+key]++
	if f.notModified(etag, "pull:"+key) {
		return nil, etag, true, nil
	}
	if f.pulls[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("pull:" + key)
	f.tegs["pull:"+key] = e
	return f.pulls[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchPullFiles(_ context.Context, repo string, pr int, etag string) ([]string, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%d", repo, pr)
	f.calls["files:"+key]++
	if f.notModified(etag, "files:"+key) {
		return nil, etag, true, nil
	}
	if f.files[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("files:" + key)
	f.tegs["files:"+key] = e
	return f.files[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchReviews(_ context.Context, repo string, pr int, etag string) ([]hub.PullReview, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%d", repo, pr)
	f.calls["reviews:"+key]++
	if f.notModified(etag, "reviews:"+key) {
		return nil, etag, true, nil
	}
	if f.reviews[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("reviews:" + key)
	f.tegs["reviews:"+key] = e
	return f.reviews[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchIssue(_ context.Context, repo string, issue int, etag string) (*hub.IssueInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%d", repo, issue)
	f.calls["issue:"+key]++
	if f.notModified(etag, "issue:"+key) {
		return nil, etag, true, nil
	}
	if f.issues[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("issue:" + key)
	f.tegs["issue:"+key] = e
	return f.issues[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchCheckRuns(_ context.Context, repo string, sha string, etag string) ([]hub.CheckRunInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%s", repo, sha)
	f.calls["checks:"+key]++
	if f.notModified(etag, "checks:"+key) {
		return nil, etag, true, nil
	}
	if f.checks[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("checks:" + key)
	f.tegs["checks:"+key] = e
	return f.checks[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchActionsRuns(_ context.Context, repo string, sha string, etag string) ([]hub.ActionsRunInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%s", repo, sha)
	f.calls["runs:"+key]++
	if err := f.runsErr[key]; err != nil {
		return nil, etag, false, err
	}
	if f.notModified(etag, "runs:"+key) {
		return nil, etag, true, nil
	}
	if f.runs[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("runs:" + key)
	f.tegs["runs:"+key] = e
	return f.runs[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchAutomergePolicy(_ context.Context, repo string, etag string) (*hub.AutomergePolicy, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["policy:"+repo]++
	if f.notModified(etag, "policy:"+repo) {
		return nil, etag, true, nil
	}
	if f.policies[repo] == nil {
		return nil, etag, false, hub.ErrAutomergePolicyAbsent
	}
	e := f.nextETag("policy:" + repo)
	f.tegs["policy:"+repo] = e
	return f.policies[repo], e, false, nil
}

func (f *fakeBoardFetcher) FetchTags(_ context.Context, repo string, etag string) ([]hub.BoardRelease, string, bool, error) {
	f.mu.Lock()
	f.calls["tags:"+repo]++
	gate := f.tagsGate[repo]
	f.mu.Unlock()
	if gate != nil {
		// Record the call before blocking so tests can observe the in-flight
		// job, then wait outside f.mu (the gate is closed by the test).
		<-gate
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.notModified(etag, "tags:"+repo) {
		return nil, etag, true, nil
	}
	if err := f.tagsErr[repo]; err != nil {
		return nil, etag, false, err
	}
	tags := f.tags[repo]
	e := f.nextETag("tags:" + repo)
	f.tegs["tags:"+repo] = e
	return tags, e, false, nil
}

func (f *fakeBoardFetcher) FetchCompare(_ context.Context, repo string, base string, head string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%s#%s", repo, base, head)
	f.calls["compare:"+key]++
	f.compareTags = append(f.compareTags, head)
	if err := f.compareErr[key]; err != nil {
		return 0, err
	}
	return f.compares[key], nil
}

func (f *fakeBoardFetcher) FetchOpenIssues(_ context.Context, repo string, etag string) ([]hub.IssueInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["open_issues:"+repo]++
	if f.notModified(etag, "open_issues:"+repo) {
		return nil, etag, true, nil
	}
	issues := f.openIssues[repo]
	e := f.nextETag("open_issues:" + repo)
	f.tegs["open_issues:"+repo] = e
	return issues, e, false, nil
}

func (f *fakeBoardFetcher) callsFor(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for k, v := range f.calls {
		if strings.HasPrefix(k, prefix) {
			n += v
		}
	}
	return n
}

// seedMeta writes one sessions.Metadata entry into the store.
func seedBoardMeta(t *testing.T, store sessions.Store, m sessions.Metadata) {
	t.Helper()
	b, err := json.MarshalIndent(&m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(m.SessionID), append(b, '\n'), sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

func nowISO() string { return time.Now().UTC().Format(time.RFC3339) }

func newStore(t *testing.T) sessions.Store {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal(msg)
}

// gatedPolicyFetcher delays FetchAutomergePolicy until FetchPull has
// completed for `want` distinct PRs (or the release timeout expires),
// forcing deterministic interleaving between the policy fetch and the
// card workers. If the policy is fetched in-pool (old behavior), a
// non-claiming worker sees a nil policy and skips fetchPullFiles while
// the claimed policy fetch is still blocked in flight; if the policy is
// fetched pre-pool (fixed behavior), the gate always expires on timeout
// because no card pull has happened yet, and both cards get file fetches.
type gatedPolicyFetcher struct {
	*fakeBoardFetcher
	mu       sync.Mutex
	pullDone map[int]bool
	want     int
	released chan struct{}
}

func (g *gatedPolicyFetcher) FetchPull(ctx context.Context, repo string, pr int, etag string) (*hub.PullInfo, string, bool, error) {
	out, tag, notModified, err := g.fakeBoardFetcher.FetchPull(ctx, repo, pr, etag)
	g.mu.Lock()
	g.pullDone[pr] = true
	if len(g.pullDone) >= g.want {
		g.mu.Unlock()
		select {
		case <-g.released:
		default:
			close(g.released)
		}
		return out, tag, notModified, err
	}
	g.mu.Unlock()
	return out, tag, notModified, err
}

func (g *gatedPolicyFetcher) FetchAutomergePolicy(ctx context.Context, repo string, etag string) (*hub.AutomergePolicy, string, bool, error) {
	// Wait for both card pulls to land, but never longer than a bounded
	// timeout: on the fixed (pre-pool) code path no card worker has run
	// yet, so the wait must expire and let the sweep proceed.
	select {
	case <-g.released:
	case <-time.After(2 * time.Second):
	}
	return g.fakeBoardFetcher.FetchAutomergePolicy(ctx, repo, etag)
}

// boardMainBuildForRuns polls a merged card whose only run source is the
// given push-run set and returns the rendered main_build.
func boardMainBuildForRuns(t *testing.T, runs []hub.ActionsRunInfo) *hub.BoardRun {
	t.Helper()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	if runs != nil {
		fetcher.runs["o/r#msha"] = runs
	}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	metas := []sessions.Metadata{{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52}}
	views := w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	return views[0].MainBuild
}

func intPtr(n int) *int { return &n }

// countingFetcher wraps a fakeBoardFetcher with a mutex-tracked in-flight
// counter so tests can assert on observed fetch concurrency.
type countingFetcher struct {
	inner *fakeBoardFetcher
	mu    sync.Mutex
	in    int
	max   int
}

func (c *countingFetcher) track(fn func()) {
	c.mu.Lock()
	c.in++
	if c.in > c.max {
		c.max = c.in
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.in--
		c.mu.Unlock()
	}()
	fn()
}

func (c *countingFetcher) FetchPull(ctx context.Context, repo string, pr int, etag string) (*hub.PullInfo, string, bool, error) {
	var out *hub.PullInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchPull(ctx, repo, pr, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchPullFiles(ctx context.Context, repo string, pr int, etag string) ([]string, string, bool, error) {
	var out []string
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchPullFiles(ctx, repo, pr, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchReviews(ctx context.Context, repo string, pr int, etag string) ([]hub.PullReview, string, bool, error) {
	var out []hub.PullReview
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchReviews(ctx, repo, pr, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchIssue(ctx context.Context, repo string, issue int, etag string) (*hub.IssueInfo, string, bool, error) {
	var out *hub.IssueInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchIssue(ctx, repo, issue, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchCheckRuns(ctx context.Context, repo string, sha string, etag string) ([]hub.CheckRunInfo, string, bool, error) {
	var out []hub.CheckRunInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchCheckRuns(ctx, repo, sha, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchActionsRuns(ctx context.Context, repo string, sha string, etag string) ([]hub.ActionsRunInfo, string, bool, error) {
	var out []hub.ActionsRunInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchActionsRuns(ctx, repo, sha, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchAutomergePolicy(ctx context.Context, repo string, etag string) (*hub.AutomergePolicy, string, bool, error) {
	var out *hub.AutomergePolicy
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchAutomergePolicy(ctx, repo, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchTags(ctx context.Context, repo string, etag string) ([]hub.BoardRelease, string, bool, error) {
	var out []hub.BoardRelease
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchTags(ctx, repo, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchCompare(ctx context.Context, repo string, base string, head string) (int, error) {
	var out int
	var err error
	c.track(func() { out, err = c.inner.FetchCompare(ctx, repo, base, head) })
	return out, err
}

func (c *countingFetcher) FetchOpenIssues(ctx context.Context, repo string, etag string) ([]hub.IssueInfo, string, bool, error) {
	var out []hub.IssueInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchOpenIssues(ctx, repo, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) maxInFlight() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.max
}

// seedEligibleCards seeds n eligible cards across the given repos.
func seedEligibleCards(t *testing.T, store sessions.Store, repos []string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		repo := repos[i%len(repos)]
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID:   fmt.Sprintf("sess-%d", i),
			Repo:        repo,
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusPaused,
			UpdatedAt:   nowISO(),
			PRNumber:    1000 + i,
		})
	}
}

func boardReleaseTag(t *testing.T, srv *hub.Server, rec *httptest.ResponseRecorder) string {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release == nil {
		return ""
	}
	return resp.Cards[0].Release.Tag
}

// ---------- Release-resolution probe efficiency (#159) ----------

// boardChips decodes the board response into pr_number -> release tag (""
// when the card has no chip).
func boardChips(t *testing.T, rec *httptest.ResponseRecorder) map[int]string {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		Cards []struct {
			PRNumber int `json:"pr_number"`
			Release  *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	out := map[int]string{}
	for _, c := range resp.Cards {
		if c.Release != nil {
			out[c.PRNumber] = c.Release.Tag
		}
	}
	return out
}

// boardSweepLogLine returns the single "board sweep:" stats line in buf, or
// "" when none was logged.
func boardSweepLogLine(t *testing.T, buf *bytes.Buffer) string {
	t.Helper()
	line := ""
	for _, l := range strings.Split(buf.String(), "\n") {
		if strings.Contains(l, "board sweep:") {
			if line != "" {
				t.Fatalf("multiple board sweep lines logged: %q", buf.String())
			}
			line = l
		}
	}
	return line
}

// boardSweepStatField parses one integer counter (e.g. "f=", "304=", "nf=",
// "cmp=") out of a board sweep stats line.
func boardSweepStatField(t *testing.T, line, key string) int {
	t.Helper()
	i := strings.Index(line, " "+key)
	if i < 0 {
		t.Fatalf("stats line %q has no %s field", line, key)
	}
	rest := line[i+len(key)+1:]
	if j := strings.IndexByte(rest, ' '); j >= 0 {
		rest = rest[:j]
	}
	n, err := strconv.Atoi(rest)
	if err != nil {
		t.Fatalf("stats line %q: %s field %q is not an integer", line, key, rest)
	}
	return n
}

// ---------- GitHub rate-limit sweep backoff ----------

// rateLimitTestEnv wires an httptest GitHub stub with a request counter and
// captured logs into a TaskWatcher seeded with one paused session card.
type rateLimitTestEnv struct {
	w      *hub.TaskWatcher
	logbuf *bytes.Buffer
	hits   func() int
}

func newRateLimitTestEnv(t *testing.T, handler http.HandlerFunc) *rateLimitTestEnv {
	t.Helper()
	var mu sync.Mutex
	hits := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		handler(w, r)
	}))
	t.Cleanup(server.Close)

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-rl", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0)

	// Not parallel-safe logs: capture the process-global stdlib log and
	// restore it after the test (matching the sweep-stats rate-limit test).
	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(oldLog) })

	return &rateLimitTestEnv{
		w:      w,
		logbuf: &logBuf,
		hits:   func() int { mu.Lock(); defer mu.Unlock(); return hits },
	}
}

// rateLimitedLogLines returns the captured log lines mentioning the
// rate-limit sweep backoff.
func rateLimitedLogLines(t *testing.T, env *rateLimitTestEnv) []string {
	t.Helper()
	return rateLimitedLines(env.logbuf)
}

func rateLimitedLines(buf *bytes.Buffer) []string {
	var out []string
	for _, l := range strings.Split(buf.String(), "\n") {
		if strings.Contains(l, "board poll: GitHub rate limited") {
			out = append(out, l)
		}
	}
	return out
}

// rateLimitLogDeadline parses the RFC3339 deadline out of a
// "GitHub rate limited, skipping sweeps until <ts>" log line.
func rateLimitLogDeadline(t *testing.T, line string) time.Time {
	t.Helper()
	f := strings.Fields(line)
	ts, err := time.Parse(time.RFC3339, f[len(f)-1])
	if err != nil {
		t.Fatalf("rate-limit log line %q has no trailing RFC3339 deadline: %v", line, err)
	}
	return ts
}

// countingBoardStore wraps the memory board cache store to count how the 429
// path persists rate-limit deadlines: batched ExtendRepoRateLimits calls vs.
// the old per-repo ExtendRepoRateLimit / UpsertRepo write-through pattern.
type countingBoardStore struct {
	*state.MemoryBoardCacheStore
	mu            sync.Mutex
	extendBatches int
	extendSingles int
	lastRepos     []string
}

func (c *countingBoardStore) ExtendRepoRateLimits(ctx context.Context, repos []string, until time.Time) error {
	c.mu.Lock()
	c.extendBatches++
	c.lastRepos = append([]string(nil), repos...)
	c.mu.Unlock()
	return c.MemoryBoardCacheStore.ExtendRepoRateLimits(ctx, repos, until)
}

func (c *countingBoardStore) ExtendRepoRateLimit(ctx context.Context, repo string, until time.Time) error {
	c.mu.Lock()
	c.extendSingles++
	c.mu.Unlock()
	return c.MemoryBoardCacheStore.ExtendRepoRateLimit(ctx, repo, until)
}

// flakyDeadlineStore fails the first ExtendRepoRateLimits batch and delegates
// subsequent calls to the memory store, counting batched persistence calls.
type flakyDeadlineStore struct {
	*state.MemoryBoardCacheStore
	mu            sync.Mutex
	extendBatches int
	failNext      bool
}

func (f *flakyDeadlineStore) ExtendRepoRateLimits(ctx context.Context, repos []string, until time.Time) error {
	f.mu.Lock()
	f.extendBatches++
	fail := f.failNext
	f.failNext = false
	f.mu.Unlock()
	if fail {
		return errors.New("transient store failure")
	}
	return f.MemoryBoardCacheStore.ExtendRepoRateLimits(ctx, repos, until)
}

// rateLimitedDeadlineOf returns the persisted rate-limit deadline for a repo
// in a board cache snapshot, failing the test when the repo or its deadline
// is missing (the exact regression this guards: a peer's routine upsert
// clearing the deadline back to zero).
func rateLimitedDeadlineOf(t *testing.T, snap *state.BoardCacheSnapshot, repo string) time.Time {
	t.Helper()
	for _, r := range snap.Repos {
		if r.Repo == repo {
			if r.RateLimitedUntil.IsZero() {
				t.Fatalf("repo %s lost its rate-limit deadline: %+v", repo, r)
			}
			return r.RateLimitedUntil
		}
	}
	t.Fatalf("repo %s missing from board cache snapshot", repo)
	return time.Time{}
}

// ---------- BoardCacheStore warm hydration + fail-open write-through ----------

// failingBoardCacheStore is a BoardCacheStore stub for the fail-open tests:
// it can fail LoadBoardCache and/or every Upsert* with a fixed error while
// counting invocations.
type failingBoardCacheStore struct {
	mu        sync.Mutex
	loadErr   error
	upsertErr error
	loads     int
	upserts   int
	// claims backs the work-claiming half of the interface with a real
	// memory store: only Load/Upsert fail in these tests, so the sweep must
	// still register + claim repos and poll them.
	claims *state.MemoryBoardCacheStore
}

func (f *failingBoardCacheStore) LoadBoardCache(_ context.Context) (*state.BoardCacheSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loads++
	if f.loadErr != nil {
		return nil, f.loadErr
	}
	return &state.BoardCacheSnapshot{}, nil
}

func (f *failingBoardCacheStore) LoadBoardCacheSince(_ context.Context, _ time.Time) (*state.BoardCacheSnapshot, error) {
	// The per-sweep cross-replica refresh counts as a load too: fail-open
	// tests assert the total load count across hydration + refresh.
	return f.LoadBoardCache(context.Background())
}

func (f *failingBoardCacheStore) UpsertRepo(_ context.Context, _ state.RepoCacheRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts++
	return f.upsertErr
}

func (f *failingBoardCacheStore) UpsertIssue(_ context.Context, _ state.IssueCacheRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts++
	return f.upsertErr
}

func (f *failingBoardCacheStore) UpsertPR(_ context.Context, _ state.PRCacheRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts++
	return f.upsertErr
}

// UpdatePR reports the configured upsert failure without applying the
// mutation (the fail-open tests never seed PR rows): it keeps the upsert
// counters the fail-open assertions rely on untouched.
func (f *failingBoardCacheStore) UpdatePR(_ context.Context, _ string, _ int, _ func(*state.PRCacheRecord) state.PRCacheRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts++
	return f.upsertErr
}

func (f *failingBoardCacheStore) Close() error { return nil }

func (f *failingBoardCacheStore) claimsStore() *state.MemoryBoardCacheStore {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claims == nil {
		f.claims = state.NewMemoryBoardCacheStore()
	}
	return f.claims
}

func (f *failingBoardCacheStore) RegisterRepos(ctx context.Context, repos []string) error {
	return f.claimsStore().RegisterRepos(ctx, repos)
}

func (f *failingBoardCacheStore) ClaimDueRepo(ctx context.Context, now time.Time, pollInterval time.Duration) (string, bool, error) {
	return f.claimsStore().ClaimDueRepo(ctx, now, pollInterval)
}

func (f *failingBoardCacheStore) ExtendRepoRateLimit(ctx context.Context, repo string, until time.Time) error {
	return f.claimsStore().ExtendRepoRateLimit(ctx, repo, until)
}

func (f *failingBoardCacheStore) ExtendRepoRateLimits(ctx context.Context, repos []string, until time.Time) error {
	for _, r := range repos {
		if err := f.claimsStore().ExtendRepoRateLimit(ctx, r, until); err != nil {
			return err
		}
	}
	return nil
}

func boardCacheMeta() sessions.Metadata {
	return sessions.Metadata{
		SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 10, PRNumber: 9,
	}
}

func seedBoardCacheFetcher(f *fakeBoardFetcher) {
	f.pulls["o/r#9"] = &hub.PullInfo{Number: 9, Title: "merged PR", State: "closed", Merged: true, MergeCommitSHA: "m1", HeadSHA: "h1"}
	f.issues["o/r#10"] = &hub.IssueInfo{Number: 10, Title: "an issue", State: "open"}
	f.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}}
	// Oldest-first crawl: v0.9.0 misses by 5 commits, v1.0.0 contains m1.
	f.compares["o/r#m1#v0.9.0"] = 5
	f.compares["o/r#m1#v1.0.0"] = 0
}

// concurrentWriteBoardCacheStore wraps a memory store and simulates the
// concurrent-writer race on the hydration load: while the full
// LoadBoardCache is executing, a peer's write-through lands new rows (issue
// payload for a repo this replica does NOT claim this tick, plus a repo row
// scheduled for the future so ClaimDueRepo skips it). The hydration snapshot
// was already taken without those rows, so they must be recovered by the
// first incremental refresh — which only works if the high-water mark is
// captured BEFORE LoadBoardCache (rows written during the load get
// changed_at > mark); capturing it after the load returns would silently
// swallow the write until the row changes again.
type concurrentWriteBoardCacheStore struct {
	*state.MemoryBoardCacheStore
	once sync.Once
}

func (s *concurrentWriteBoardCacheStore) LoadBoardCache(ctx context.Context) (*state.BoardCacheSnapshot, error) {
	snap, err := s.MemoryBoardCacheStore.LoadBoardCache(ctx)
	if err != nil {
		return nil, err
	}
	s.once.Do(func() {
		data, _ := json.Marshal(hub.IssueInfo{Number: 12, Title: "Landed during hydration", State: "open"})
		_ = s.MemoryBoardCacheStore.UpsertRepo(ctx, state.RepoCacheRecord{
			Repo: "o/peer", Forge: "github", NextPollAt: time.Now().Add(time.Hour),
		})
		_ = s.MemoryBoardCacheStore.UpsertIssue(ctx, state.IssueCacheRecord{
			Repo: "o/peer", Forge: "github", Number: 12, State: "open",
			Title: "Landed during hydration", Data: data,
		})
	})
	return snap, err
}

// laggedClockBoardCacheStore emulates the DB-vs-app clock skew of the
// shared store: the watcher captures its high-water marks with the app
// clock (time.Now()), while the store's changed_at comes from the DB clock
// (now()), which lags the app clock by lag. A row committed at app time T
// therefore carries changed_at = T - lag, and the incremental filter
// (changed_at > since) only sees rows with app-time T > since + lag — the
// caller's since is shifted forward to emulate that. This is the #208
// failure mode: a peer's write committed just after the mark, but stamped
// numerically below it by the lagging DB clock, is invisible to every
// LoadBoardCacheSince call unless the mark carries a safety margin.
type laggedClockBoardCacheStore struct {
	*state.MemoryBoardCacheStore
	lag time.Duration
}

func (s *laggedClockBoardCacheStore) LoadBoardCacheSince(ctx context.Context, since time.Time) (*state.BoardCacheSnapshot, error) {
	if since.IsZero() {
		return s.MemoryBoardCacheStore.LoadBoardCacheSince(ctx, since)
	}
	return s.MemoryBoardCacheStore.LoadBoardCacheSince(ctx, since.Add(s.lag))
}

// ---------- Horizontal peer work claiming ----------

// recordingBoardCacheStore wraps the memory store to record the high-water
// marks passed to LoadBoardCacheSince.
type recordingBoardCacheStore struct {
	*state.MemoryBoardCacheStore
	mu    sync.Mutex
	since []time.Time
}

func (r *recordingBoardCacheStore) LoadBoardCacheSince(ctx context.Context, since time.Time) (*state.BoardCacheSnapshot, error) {
	r.mu.Lock()
	r.since = append(r.since, since)
	r.mu.Unlock()
	return r.MemoryBoardCacheStore.LoadBoardCacheSince(ctx, since)
}

// registerFailingBoardStore fails RegisterRepos while delegating the rest of
// the interface to a real memory store: the schedule rows are never
// inserted, so ClaimDueRepo finds nothing due — exactly the silent-stall
// failure mode a RegisterRepos error must fail open against.
type registerFailingBoardStore struct {
	*state.MemoryBoardCacheStore
}

func (s *registerFailingBoardStore) RegisterRepos(context.Context, []string) error {
	return errors.New("register boom")
}
