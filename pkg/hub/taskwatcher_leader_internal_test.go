package hub

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- test doubles for the sticky board-poll leader lock ----------

// countingBoardFetcher delegates to pruneFakeFetcher but counts every fetch
// call, so tests can assert whether a replica issued ANY GitHub fetch work.
type countingBoardFetcher struct {
	inner      *pruneFakeFetcher
	mu         sync.Mutex
	calls      int
	openIssues []IssueInfo
}

func (f *countingBoardFetcher) hit() {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
}

func (f *countingBoardFetcher) callsNow() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *countingBoardFetcher) FetchPull(ctx context.Context, repo string, pr int, etag string) (*PullInfo, string, bool, error) {
	f.hit()
	return f.inner.FetchPull(ctx, repo, pr, etag)
}
func (f *countingBoardFetcher) FetchPullFiles(ctx context.Context, repo string, pr int, etag string) ([]string, string, bool, error) {
	f.hit()
	return f.inner.FetchPullFiles(ctx, repo, pr, etag)
}
func (f *countingBoardFetcher) FetchReviews(ctx context.Context, repo string, pr int, etag string) ([]PullReview, string, bool, error) {
	f.hit()
	return f.inner.FetchReviews(ctx, repo, pr, etag)
}
func (f *countingBoardFetcher) FetchIssue(ctx context.Context, repo string, issue int, etag string) (*IssueInfo, string, bool, error) {
	f.hit()
	return f.inner.FetchIssue(ctx, repo, issue, etag)
}
func (f *countingBoardFetcher) FetchOpenIssues(ctx context.Context, repo string, etag string) ([]IssueInfo, string, bool, error) {
	f.hit()
	return f.openIssues, "open-issues-etag", false, nil
}
func (f *countingBoardFetcher) FetchCheckRuns(ctx context.Context, repo string, sha string, etag string) ([]CheckRunInfo, string, bool, error) {
	f.hit()
	return f.inner.FetchCheckRuns(ctx, repo, sha, etag)
}
func (f *countingBoardFetcher) FetchActionsRuns(ctx context.Context, repo string, sha string, etag string) ([]ActionsRunInfo, string, bool, error) {
	f.hit()
	return f.inner.FetchActionsRuns(ctx, repo, sha, etag)
}
func (f *countingBoardFetcher) FetchAutomergePolicy(ctx context.Context, repo string, etag string) (*AutomergePolicy, string, bool, error) {
	f.hit()
	return f.inner.FetchAutomergePolicy(ctx, repo, etag)
}
func (f *countingBoardFetcher) FetchTags(ctx context.Context, repo string, etag string) ([]BoardRelease, string, bool, error) {
	f.hit()
	return f.inner.FetchTags(ctx, repo, etag)
}
func (f *countingBoardFetcher) FetchCompare(ctx context.Context, repo string, base string, head string) (int, error) {
	f.hit()
	return f.inner.FetchCompare(ctx, repo, base, head)
}

// boardClaimState is the shared claim registry behind the lock doubles:
// exactly one holder at a time across all locks sharing the state (mirroring
// one Postgres advisory lock across replicas).
type boardClaimState struct {
	mu     sync.Mutex
	holder int    // 0 = free; otherwise the id of the holding lock
	rel    func() // the release func currently held by the holder
}

// sharedBoardLeaderLock is an in-process double for BoardPollLeaderLock
// simulating the Postgres advisory-lock claim across several TaskWatchers:
// exactly one holder at a time; TryClaim from the current holder is
// idempotent (the liveness path); forceRelease simulates the holder's pod
// death (the pinned connection dies, Postgres releases the claim).
type sharedBoardLeaderLock struct {
	id    int
	err   error
	claim *boardClaimState
}

func (l *sharedBoardLeaderLock) TryClaim(_ context.Context) (func(), bool, error) {
	if l.err != nil {
		return nil, false, l.err
	}
	c := l.claim
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.holder != 0 && c.holder != l.id {
		return nil, false, nil
	}
	rel := func() {
		c.mu.Lock()
		if c.holder == l.id {
			c.holder = 0
			c.rel = nil
		}
		c.mu.Unlock()
	}
	c.holder = l.id
	c.rel = rel
	return rel, true, nil
}

// forceRelease simulates the holder's pod death: the claim is released
// without the holder itself knowing (its next liveness check would observe
// claimed=false).
func (l *sharedBoardLeaderLock) forceRelease() {
	c := l.claim
	c.mu.Lock()
	c.holder = 0
	c.rel = nil
	c.mu.Unlock()
}

func newLeaderTestFetcher() *countingBoardFetcher {
	f := &countingBoardFetcher{inner: newPruneFakeFetcher()}
	f.inner.pulls["o/r#52"] = &PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "h1"}
	return f
}

// Follower gating: while the leader holds the board-poll claim, a follower
// replica's PollOnce issues ZERO GitHub fetches but stays fresh via the
// shared board cache. After the leader's claim is released (simulated pod
// death), the follower acquires leadership on its next tick and its
// PollOnce performs fetches again (failover resumes polling). The leader's
// own repeat ticks are holder-idempotent and keep polling.
func TestPollOnceBoardLeaderFollowerSkipsFetchesAndFailoverResumes(t *testing.T) {
	t.Parallel()
	srv, store := newPruneTestServer(t)
	seedPruneMeta(t, store, sessions.Metadata{
		SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: time.Now().UTC().Format(time.RFC3339), PRNumber: 52, IssueNumber: 200,
	})
	cache := state.NewMemoryBoardCacheStore()
	claim := &boardClaimState{}
	lockA := &sharedBoardLeaderLock{id: 1, claim: claim}
	lockB := &sharedBoardLeaderLock{id: 2, claim: claim}
	fA := newLeaderTestFetcher()
	fB := newLeaderTestFetcher()
	fA.inner.issues["o/r#200"] = &IssueInfo{Number: 200, State: "open"}
	wA := NewTaskWatcher(srv, fA, 0, WithBoardCache(cache), WithBoardPollLeaderLock(lockA))
	wB := NewTaskWatcher(srv, fB, 0, WithBoardCache(cache), WithBoardPollLeaderLock(lockB))
	ctx := context.Background()

	// Leader polls and fetches.
	wA.PollOnce(ctx)
	if fA.callsNow() == 0 {
		t.Fatal("leader performed no GitHub fetches while holding the claim")
	}
	// Holder-idempotent: the leader's next tick keeps the claim and keeps polling.
	leaderTicks := fA.callsNow()
	wA.PollOnce(ctx)
	if fA.callsNow() <= leaderTicks {
		t.Fatal("leader stopped polling on a holder-idempotent tick")
	}

	// Follower: no GitHub fetches at all, but the shared cache keeps it fresh.
	wB.PollOnce(ctx)
	wB.PollOnce(ctx)
	if got := fB.callsNow(); got != 0 {
		t.Fatalf("follower issued %d GitHub fetches while a peer held the board-poll claim, want 0", got)
	}
	wB.mu.Lock()
	fresh := wB.issueData["o/r#200"]
	wB.mu.Unlock()
	if fresh == nil {
		t.Fatal("follower did not pick up the leader's issue records from the shared board cache")
	}

	// Leader pod death: the claim is released without the leader knowing.
	lockA.forceRelease()

	// Follower acquires on its next tick and resumes polling (failover).
	wB.PollOnce(ctx)
	if fB.callsNow() == 0 {
		t.Fatal("follower did not resume GitHub fetches after acquiring the released claim")
	}
	wB.mu.Lock()
	pr := wB.prData["o/r#52"]
	wB.mu.Unlock()
	if pr == nil {
		t.Fatal("promoted follower has no cached PR data after its first leader sweep")
	}
}

// Fail-open: a board-poll leader lock that errors degrades the watcher to
// always-poll instead of stalling the board.
func TestPollOnceBoardLeaderLockErrorFailsOpen(t *testing.T) {
	t.Parallel()
	srv, store := newPruneTestServer(t)
	seedPruneMeta(t, store, sessions.Metadata{
		SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: time.Now().UTC().Format(time.RFC3339), PRNumber: 52,
	})
	f := newLeaderTestFetcher()
	w := NewTaskWatcher(srv, f, 0, WithBoardPollLeaderLock(&sharedBoardLeaderLock{err: errors.New("postgres unavailable"), claim: &boardClaimState{}}))
	w.PollOnce(context.Background())
	if f.callsNow() == 0 {
		t.Fatal("watcher stopped polling on a leader-lock error; expected fail-open (always poll)")
	}
}

// Follower cache eviction: a non-leader replica runs the same eviction pass
// as the leader, so entries orphaned between leader elections (head-SHA
// rotation, vanished cards) do not accumulate forever on a long-lived
// follower — while entries referenced by the live board (including records
// the leader writes through via the shared board cache) are retained.
func TestPollOnceBoardLeaderFollowerPrunesOrphanedCache(t *testing.T) {
	t.Parallel()
	srv, store := newPruneTestServer(t)
	now := time.Now().UTC().Format(time.RFC3339)
	seedPruneMeta(t, store, sessions.Metadata{
		SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: now, PRNumber: 52, IssueNumber: 200,
	})
	cache := state.NewMemoryBoardCacheStore()
	claim := &boardClaimState{}
	lockA := &sharedBoardLeaderLock{id: 1, claim: claim}
	lockB := &sharedBoardLeaderLock{id: 2, claim: claim}
	fA := newLeaderTestFetcher()
	fB := newLeaderTestFetcher()
	fA.inner.issues["o/r#200"] = &IssueInfo{Number: 200, State: "open"}
	wA := NewTaskWatcher(srv, fA, 0, WithBoardCache(cache), WithBoardPollLeaderLock(lockA))
	wB := NewTaskWatcher(srv, fB, 0, WithBoardCache(cache), WithBoardPollLeaderLock(lockB))
	ctx := context.Background()

	// Leader sweep + first follower tick: the follower hydrates its board
	// from the shared cache without issuing any GitHub fetches.
	wA.PollOnce(ctx)
	wB.PollOnce(ctx)
	if got := fB.callsNow(); got != 0 {
		t.Fatalf("follower issued %d GitHub fetches while a peer held the board-poll claim, want 0", got)
	}

	// Simulate orphan growth accumulated on the follower (e.g. a card whose
	// PR vanished between the leader's elections): PR 99 is not on any
	// current card and never existed in the shared store, so no refresh
	// path can re-add it.
	wB.mu.Lock()
	wB.prData["o/r#99"] = &PullInfo{Number: 99, State: "open", Base: "main", HeadSHA: "h99"}
	wB.checksData["o/r#h99"] = []CheckRunInfo{{Id: 99, Name: "ci", Conclusion: "success"}}
	wB.etags["pr:o/r#99"] = `"etag-99"`
	wB.mu.Unlock()

	// Next follower tick: the eviction pass runs on the follower path too.
	wB.PollOnce(ctx)

	wB.mu.Lock()
	defer wB.mu.Unlock()
	if _, ok := wB.prData["o/r#99"]; ok {
		t.Fatal("follower retained an orphaned prData entry; the follower eviction pass did not run")
	}
	if _, ok := wB.checksData["o/r#h99"]; ok {
		t.Fatal("follower retained an orphaned checksData entry; the follower eviction pass did not run")
	}
	if _, ok := wB.etags["pr:o/r#99"]; ok {
		t.Fatal("follower retained an orphaned pr etag; the follower eviction pass did not run")
	}
	// Entries referenced by the live board survive the follower's eviction
	// pass: the leader's write-through issue record for the on-board card.
	if wB.issueData["o/r#200"] == nil {
		t.Fatal("follower evicted a live issue record referenced by an on-board card")
	}
}
