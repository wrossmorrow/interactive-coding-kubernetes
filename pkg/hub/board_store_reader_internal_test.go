package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- Store-backed GET /api/board (--role=web, issue #520) ----------

// seedWebBoardMeta writes one planner session into the DirStore the way the
// board tests seed sessions: the store-backed reader stitches store cards
// with exactly these local metas.
func seedWebBoardMeta(t *testing.T, store sessions.Store, m sessions.Metadata) {
	t.Helper()
	b, err := json.MarshalIndent(&m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(m.SessionID), append(b, '\n'), sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

// webBoardPRRecord builds a PRCacheRecord whose Data is the hub prCacheEnvelope
// JSON shape (pull payload only) that applyBoardSnapshotLocked decodes.
func webBoardPRRecord(t *testing.T, repo string, number int, pull *PullInfo) state.PRCacheRecord {
	t.Helper()
	env, err := json.Marshal(map[string]any{"pull": pull})
	if err != nil {
		t.Fatal(err)
	}
	return state.PRCacheRecord{Repo: repo, Number: number, State: pull.State, Data: env}
}

func TestHandleBoardStoreBackedReadPath(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedWebBoardMeta(t, store, sessions.Metadata{
		SessionID:   "sess-web",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusPaused,
		Repo:        "o/r",
		IssueNumber: 51,
		PRNumber:    52,
		UpdatedAt:   time.Now().UTC().Format(time.RFC3339),
	})

	// Seed the shared board cache store the way the ingestor writer's
	// write-through would: a PR envelope record and an issue record.
	mem := state.NewMemoryBoardCacheStore()
	if err := mem.UpsertPR(ctx, webBoardPRRecord(t, "o/r", 52, &PullInfo{
		Number: 52, Title: "Add store-backed board", State: "open", UpdatedAt: "2026-08-01T09:00:00Z", HeadSHA: "h1",
	})); err != nil {
		t.Fatal(err)
	}
	issueData, err := json.Marshal(&IssueInfo{Number: 51, Title: "Track HA readers", State: "open", UpdatedAt: "2026-08-01T09:00:00Z"})
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.UpsertIssue(ctx, state.IssueCacheRecord{Repo: "o/r", Number: 51, State: "open", Data: issueData}); err != nil {
		t.Fatal(err)
	}

	// A web replica: NO TaskWatcher, cards must come from the store.
	srv := NewServer(Config{Store: store, BoardCache: mem})
	srv.boardReader.ttl = 10 * time.Millisecond // keep the test fast; production keeps the multi-second default

	type cardJSON struct {
		Repo        string `json:"repo"`
		IssueNumber int    `json:"issue_number"`
		PRNumber    int    `json:"pr_number"`
		PR          *struct {
			Number int    `json:"number"`
			Title  string `json:"title"`
		} `json:"pr"`
		Issue *struct {
			Number int    `json:"number"`
			Title  string `json:"title"`
		} `json:"issue"`
	}
	getBoard := func() (bool, []cardJSON) {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
		req.Host = "localhost"
		srv.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/board = %d, want 200", rec.Code)
		}
		var resp struct {
			GitHubConfigured bool       `json:"github_configured"`
			Cards            []cardJSON `json:"cards"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		return resp.GitHubConfigured, resp.Cards
	}

	// First request: cards stitched from the store snapshot, reported as
	// GitHub-configured even though no TaskWatcher exists on this replica.
	configured, cards := getBoard()
	if !configured {
		t.Fatal("github_configured = false, want true (store-backed read path)")
	}
	if len(cards) != 1 || cards[0].PRNumber != 52 {
		t.Fatalf("cards = %+v, want one card for o/r PR #52", cards)
	}
	if cards[0].PR == nil || cards[0].PR.Title != "Add store-backed board" {
		t.Fatalf("card PR = %+v, want the store-cached PR payload", cards[0].PR)
	}
	if cards[0].Issue == nil || cards[0].Issue.Number != 51 {
		t.Fatalf("card issue = %+v, want the store-cached issue payload", cards[0].Issue)
	}

	// A store upsert after the short TTL shows up on the next request: the
	// reader never keeps a persistent mirror, it reloads the store.
	if err := mem.UpsertPR(ctx, webBoardPRRecord(t, "o/r", 52, &PullInfo{
		Number: 52, Title: "Renamed upstream", State: "open", UpdatedAt: "2026-08-01T10:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // let the TTL window expire
	configured, cards = getBoard()
	if !configured || len(cards) != 1 || cards[0].PR == nil || cards[0].PR.Title != "Renamed upstream" {
		t.Fatalf("store upsert not reflected: configured=%v cards=%+v", configured, cards)
	}
}

func TestHandleBoardStoreBackedFailsOpen(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	broken := &erroringBoardStore{BoardCacheStore: state.NewMemoryBoardCacheStore()}
	srv := NewServer(Config{Store: store, BoardCache: broken})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200 (fail-open on store errors)", rec.Code)
	}
	var resp struct {
		GitHubConfigured bool `json:"github_configured"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.GitHubConfigured {
		t.Fatal("github_configured = true, want false when the store load fails")
	}
}

// erroringBoardStore fails every full-snapshot load (the reader path).
type erroringBoardStore struct {
	state.BoardCacheStore
}

func (s *erroringBoardStore) LoadBoardCache(context.Context) (*state.BoardCacheSnapshot, error) {
	return nil, errors.New("store unavailable")
}

// TestHandleBoardStoreBackedBacklogCards is the regression for the review
// finding: the board cache persists no per-repo open-issue list, so the
// store-backed read path must reconstruct one from the snapshot's open-state
// issue rows — otherwise zero-session backlog cards silently vanish on
// role=web replicas. Open issues without a session must render as backlog
// cards; closed issue rows must not.
func TestHandleBoardStoreBackedBacklogCards(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedWebBoardMeta(t, store, sessions.Metadata{
		SessionID:   "sess-backlog",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusPaused,
		Repo:        "o/r",
		IssueNumber: 51,
		UpdatedAt:   time.Now().UTC().Format(time.RFC3339),
	})

	mem := state.NewMemoryBoardCacheStore()
	seedIssue := func(number int, issueState string) {
		t.Helper()
		b, err := json.Marshal(&IssueInfo{Number: number, Title: "Issue " + strconv.Itoa(number), State: issueState, UpdatedAt: "2026-08-01T09:00:00Z"})
		if err != nil {
			t.Fatal(err)
		}
		if err := mem.UpsertIssue(ctx, state.IssueCacheRecord{Repo: "o/r", Number: number, State: issueState, Title: "Issue " + strconv.Itoa(number), Data: b}); err != nil {
			t.Fatal(err)
		}
	}
	seedIssue(51, "open")   // has a session: must render once, as the session card
	seedIssue(60, "open")   // no session: must render as a synthesized backlog card
	seedIssue(59, "closed") // closed row: must never render

	srv := NewServer(Config{Store: store, BoardCache: mem})
	srv.boardReader.ttl = 10 * time.Millisecond

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		Cards []struct {
			IssueNumber int `json:"issue_number"`
			Issue       *struct {
				Number int    `json:"number"`
				Title  string `json:"title"`
			} `json:"issue"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	seen := map[int]int{}
	for _, c := range resp.Cards {
		seen[c.IssueNumber]++
	}
	if seen[51] != 1 {
		t.Fatalf("session issue 51 rendered %d times, want 1 (backlog synthesis must not duplicate session cards): %+v", seen[51], resp.Cards)
	}
	if seen[60] != 1 {
		t.Fatalf("zero-session open issue 60 rendered %d times, want 1 (backlog card must not vanish on role=web): %+v", seen[60], resp.Cards)
	}
	if seen[59] != 0 {
		t.Fatalf("closed issue 59 rendered %d times, want 0: %+v", seen[59], resp.Cards)
	}
}

// countingBoardStore counts full-snapshot loads to prove the reader
// coalesces concurrent identical loads (singleflight) instead of stampeding
// the store.
type countingBoardStore struct {
	state.BoardCacheStore
	loads atomic.Int64
	gate  chan struct{} // once closed, loads proceed without the delay
}

func (s *countingBoardStore) LoadBoardCache(ctx context.Context) (*state.BoardCacheSnapshot, error) {
	s.loads.Add(1)
	if s.gate != nil {
		<-s.gate
	}
	return s.BoardCacheStore.LoadBoardCache(ctx)
}

func TestBoardStoreReaderCoalescesConcurrentLoads(t *testing.T) {
	t.Parallel()
	store := &countingBoardStore{BoardCacheStore: state.NewMemoryBoardCacheStore(), gate: make(chan struct{})}
	reader := newBoardStoreReader(store)

	const callers = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := reader.View(context.Background()); err != nil {
				t.Errorf("View: %v", err)
			}
		}()
	}
	close(start)
	// Let every caller pile up behind the in-flight load, then release it.
	time.Sleep(20 * time.Millisecond)
	close(store.gate)
	wg.Wait()

	if got := store.loads.Load(); got != 1 {
		t.Fatalf("store loads = %d, want 1 (concurrent identical loads must coalesce)", got)
	}
	// Within the TTL the cached view is reused without another store load.
	if _, err := reader.View(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := store.loads.Load(); got != 1 {
		t.Fatalf("store loads = %d after cache-hit View, want 1", got)
	}
}
