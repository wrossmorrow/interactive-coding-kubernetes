package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- Multi-replica board peer sync (board_peersync.go) ----------
//
// Two hub.Server replicas share one MemoryEventLog and one
// MemoryBoardCacheStore. Replica A takes a GitHub webhook (write-through +
// board_updated publish); replica B runs StartPeerSync and must converge
// its in-memory board cache — visible through GET /api/board — without any
// PollOnce of its own, with board_updated re-published only when the
// catch-up actually changed the board, and without dropping a peer
// webhook write to a repo B itself claims.

// peerSyncEnv is the two-replica harness: separate session stores and
// servers, one shared event log and board cache store.
type peerSyncEnv struct {
	srvA, srvB     *hub.Server
	wA, wB         *hub.TaskWatcher
	fa, fb         *fakeBoardFetcher
	storeA, storeB sessions.Store
	shared         *state.MemoryBoardCacheStore
	evlog          *events.MemoryEventLog
}

func newPeerSyncEnv(t *testing.T, interval time.Duration) *peerSyncEnv {
	t.Helper()
	evlog := events.NewMemoryEventLog(events.DefaultCapacity)
	newSide := func() (*hub.Server, sessions.Store) {
		store := newStore(t)
		return hub.NewServer(hub.Config{
			Store:    store,
			Spawner:  &fakeSpawner{running: map[string]bool{}},
			EventLog: evlog,
		}), store
	}
	srvA, storeA := newSide()
	srvB, storeB := newSide()
	shared := state.NewMemoryBoardCacheStore()
	fa, fb := newFakeBoardFetcher(), newFakeBoardFetcher()
	opts := []hub.TaskWatcherOption{
		hub.WithBoardCache(shared),
		hub.WithWebhookBroadcastDebounce(0), // deterministic publishes
	}
	wA := hub.NewTaskWatcher(srvA, fa, interval, opts...)
	wB := hub.NewTaskWatcher(srvB, fb, interval, opts...)
	srvA.SetTaskWatcher(wA)
	srvB.SetTaskWatcher(wB)
	return &peerSyncEnv{srvA: srvA, srvB: srvB, wA: wA, wB: wB, fa: fa, fb: fb, storeA: storeA, storeB: storeB, shared: shared, evlog: evlog}
}

// peersyncGetBoard drives GET /api/board against one replica's server.
func peersyncGetBoard(t *testing.T, srv *hub.Server) wbBoard {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var b wbBoard
	if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	return b
}

// peersyncBoardUpdates counts board_updated events on the shared log.
func peersyncBoardUpdates(t *testing.T, srv *hub.Server) int {
	t.Helper()
	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "board_updated", Limit: 1000})
	if err != nil {
		t.Fatalf("list board_updated events: %v", err)
	}
	return len(evs)
}

// TestBoardPeerMergeWebhookVisibleWithoutPoll covers the waffling fix: a
// pull_request merged webhook landing on replica A (write-through +
// board_updated) must surface on replica B's GET /api/board through the
// peer-sync catch-up — without B ever running a PollOnce — and must stay
// converged on repeat reads (no waffle).
func TestBoardPeerMergeWebhookVisibleWithoutPoll(t *testing.T) {
	t.Parallel()
	env := newPeerSyncEnv(t, time.Minute)
	meta := sessions.Metadata{
		SessionID: "sess-peer-merge", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), PRNumber: 52,
	}
	seedBoardMeta(t, env.storeA, meta)
	seedBoardMeta(t, env.storeB, meta)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	t.Cleanup(env.wB.StartPeerSync(ctx))

	env.wA.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "pull_request",
		PullRequest: &hub.GitHubWebhookPullRequest{
			Action: "closed", Number: 52, Title: "PR", State: "closed",
			Merged: true, MergedAt: "2026-01-02T00:00:00Z", MergeCommitSHA: "m52", HeadSHA: "h52",
			UpdatedAt: "2026-01-02T00:00:00Z",
			Repo:      hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})

	merged := func() bool {
		b := peersyncGetBoard(t, env.srvB)
		return len(b.Cards) == 1 && b.Cards[0].PR != nil && b.Cards[0].PR.Merged
	}
	waitForCondition(t, 5*time.Second, merged,
		"replica B never saw the merged PR on GET /api/board without polling (peer sync did not converge)")
	// No waffle: repeat reads stay converged.
	for i := 0; i < 5; i++ {
		if !merged() {
			t.Fatal("replica B board waffled on a repeat read after convergence")
		}
	}
	// The convergence came from the store, not from GitHub: replica B's
	// fetcher was never touched.
	if n := env.fb.callsFor(""); n != 0 {
		t.Fatalf("replica B fetcher issued %d calls, want 0 (no polling)", n)
	}
}

// TestBoardPeerReviewWebhookVisibleWithoutPoll is the review-comment variant:
// a pull_request_review webhook on replica A must surface on replica B's
// board (review chip) without B polling.
func TestBoardPeerReviewWebhookVisibleWithoutPoll(t *testing.T) {
	t.Parallel()
	env := newPeerSyncEnv(t, time.Minute)
	meta := sessions.Metadata{
		SessionID: "sess-peer-review", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), PRNumber: 53,
	}
	seedBoardMeta(t, env.storeA, meta)
	seedBoardMeta(t, env.storeB, meta)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	t.Cleanup(env.wB.StartPeerSync(ctx))

	// A has polled the open PR (its envelope sits in the shared store with
	// no reviews yet); B never polls. The review chip only renders on a card
	// with a PR payload, so A's store row must carry the PR baseline.
	env.fa.pulls["o/r#53"] = &hub.PullInfo{
		Number: 53, Title: "PR", State: "open", HeadSHA: "h53", Base: "main",
		UpdatedAt: "2026-01-01T00:00:00Z",
	}
	env.wA.PollOnce(ctx)

	env.wA.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "pull_request_review",
		Review: &hub.GitHubWebhookReview{
			Action: "submitted", ID: 7, State: "APPROVED",
			SubmittedAt: "2026-01-02T00:00:00Z",
			Repo:        hub.GitHubWebhookRepo{FullName: "o/r"},
			PullRequest: struct {
				Number  int    `json:"number"`
				HTMLURL string `json:"html_url"`
			}{Number: 53},
		},
	})

	approved := func() bool {
		b := peersyncGetBoard(t, env.srvB)
		return len(b.Cards) == 1 && b.Cards[0].PR != nil && b.Cards[0].PR.ReviewState == "approved"
	}
	waitForCondition(t, 5*time.Second, approved,
		"replica B never saw the review on GET /api/board without polling (peer sync did not converge)")
	if n := env.fb.callsFor(""); n != 0 {
		t.Fatalf("replica B fetcher issued %d calls, want 0 (no polling)", n)
	}
}

// TestBoardPeerCatchUpRepublishIsChangeGated is the loop-safety + UI
// notification check: after A's webhook-driven board_updated and B's
// catch-up have converged, B re-publishes board_updated exactly once (its
// in-memory board changed — without the echo, browsers on B's SSE stream
// would never refresh), and the echo terminates: the further catch-up rounds
// the echo triggers on B apply nothing changed and stay silent, so the log
// never exceeds the single echo (no ping-pong).
func TestBoardPeerCatchUpRepublishIsChangeGated(t *testing.T) {
	t.Parallel()
	env := newPeerSyncEnv(t, time.Minute)
	meta := sessions.Metadata{
		SessionID: "sess-peer-loop", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), PRNumber: 54,
	}
	seedBoardMeta(t, env.storeA, meta)
	seedBoardMeta(t, env.storeB, meta)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	t.Cleanup(env.wB.StartPeerSync(ctx))

	env.wA.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "pull_request",
		PullRequest: &hub.GitHubWebhookPullRequest{
			Action: "closed", Number: 54, Title: "PR", State: "closed",
			Merged: true, MergedAt: "2026-01-02T00:00:00Z", MergeCommitSHA: "m54", HeadSHA: "h54",
			UpdatedAt: "2026-01-02T00:00:00Z",
			Repo:      hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})

	// Wait for convergence: A's webhook publish plus B's one change-gated
	// catch-up echo are the only board_updated events the log should ever
	// hold.
	waitForCondition(t, 5*time.Second, func() bool {
		b := peersyncGetBoard(t, env.srvB)
		return len(b.Cards) == 1 && b.Cards[0].PR != nil && b.Cards[0].PR.Merged
	}, "replica B never converged after A's webhook")

	waitForCondition(t, 5*time.Second, func() bool {
		return peersyncBoardUpdates(t, env.srvB) == 2
	}, "B's changed catch-up never re-published board_updated (browsers on B's SSE stream would never refresh)")
	// Stable over a wait spanning several catch-up rounds: the echo's own
	// catch-up rounds apply nothing changed, so no further publish sneaks in
	// (change-gated rebroadcast terminates).
	time.Sleep(300 * time.Millisecond)
	if n := peersyncBoardUpdates(t, env.srvB); n != 2 {
		t.Fatalf("board_updated events after quiet period = %d, want still exactly 2 (A's publish + B's one gated echo)", n)
	}
}

// TestBoardPeerClaimedRepoWebhookNotSkipped covers the skip=nil change: when
// replica B claims repo R on its tick and a peer's webhook write for R lands
// in the shared store, B's next sweep must apply that record (the stale-record
// guards keep it from regressing newer local state) instead of skipping its
// just-claimed repo — otherwise the peer write is invisible until B's own
// GitHub fetch, which 304s on B's still-valid ETag.
func TestBoardPeerClaimedRepoWebhookNotSkipped(t *testing.T) {
	t.Parallel()
	// A short interval so the repo is due again on B's second sweep (and
	// therefore claimed there, exercising the skip path).
	env := newPeerSyncEnv(t, 10*time.Millisecond)
	meta := sessions.Metadata{
		SessionID: "sess-peer-claim", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 42,
	}
	seedBoardMeta(t, env.storeA, meta)
	seedBoardMeta(t, env.storeB, meta)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// B's first sweep claims o/r, fetches issue v1, and writes it through.
	env.fb.issues["o/r#42"] = &hub.IssueInfo{
		Number: 42, Title: "issue v1", State: "open", UpdatedAt: "2026-01-01T00:00:00Z",
	}
	env.wB.PollOnce(ctx)
	{
		b := peersyncGetBoard(t, env.srvB)
		if len(b.Cards) != 1 || b.Cards[0].Issue == nil || b.Cards[0].Issue.Title != "issue v1" {
			t.Fatalf("B board after first sweep = %+v, want issue v1", b.Cards)
		}
	}

	// Let the claim schedule lapse so o/r is due again (and re-registered as
	// fresh) on B's next tick.
	time.Sleep(30 * time.Millisecond)

	// A never polls o/r: its watcher receives the issue-closed webhook,
	// applies it in memory, and writes it through to the shared store.
	env.wA.HandleGitHubWebhookEvent(ctx, hub.GitHubWebhookEvent{
		Type: "issues",
		Issue: &hub.GitHubWebhookIssue{
			Action: "closed", Number: 42, Title: "issue v1", State: "closed",
			UpdatedAt: "2026-01-02T00:00:00Z", ClosedAt: "2026-01-02T00:00:00Z",
			Repo: hub.GitHubWebhookRepo{FullName: "o/r"},
		},
	})

	// B's next sweep re-claims o/r (the stale-record guard is exercised by
	// the newer updated_at on the peer record); the refresh must apply A's
	// store record even though the repo is claimed this tick.
	env.wB.PollOnce(ctx)
	b := peersyncGetBoard(t, env.srvB)
	if len(b.Cards) != 1 || b.Cards[0].Issue == nil || b.Cards[0].Issue.State != "closed" {
		t.Fatalf("B board after peer webhook on a claimed repo = %+v, want the issue closed (peer write must not be skipped)", b.Cards)
	}
}
