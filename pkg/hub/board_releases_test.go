package hub_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"encoding/json"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"net/http"
	"net/http/httptest"
)

func TestBoardRouteMergedCardReleaseOldestContainingTagWins(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "ship it", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Newest first, as the API returns them. Both commits contain "msha";
	// the oldest (v1.0.0) must win.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.2.3", Name: "v1.2.3"},
		{Tag: "v1.0.0", Name: "v1.0.0"},
	}
	fetcher.compares["o/r#msha#v1.0.0"] = 0
	fetcher.compares["o/r#msha#v1.2.3"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	if resp.Cards[0].Release == nil || resp.Cards[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release = %+v, want v1.0.0 (oldest containing tag)", resp.Cards[0].Release)
	}

	// A second sweep with unchanged tags must not re-resolve (no more compare calls).
	comparesBefore := fetcher.callsFor("compare:")
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("compare:"); got != comparesBefore {
		t.Fatalf("compare calls grew from %d -> %d with unchanged tags", comparesBefore, got)
	}
}

func TestBoardRouteMergedCardPicksNewestContainingWhenOldestMisses(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "ship it", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.2.3", Name: "v1.2.3"},
		{Tag: "v1.0.0", Name: "v1.0.0"},
	}
	fetcher.compares["o/r#msha#v1.0.0"] = 3 // v1.0.0 does NOT contain msha
	fetcher.compares["o/r#msha#v1.2.3"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	if resp.Cards[0].Release == nil || resp.Cards[0].Release.Tag != "v1.2.3" {
		t.Fatalf("release = %+v, want v1.2.3 (oldest containing)", resp.Cards[0].Release)
	}
}

func TestBoardReleaseNoReleaseForUnmergedPR(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "open work", State: "open", Merged: false, Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (unmerged PR)", resp.Cards[0].Release)
	}
	if got := fetcher.callsFor("compare:"); got != 0 {
		t.Fatalf("compare calls = %d, want 0 (no merge commit)", got)
	}
}

func TestBoardReleaseNoReleaseWhenCommitPostdatesTags(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 2 // the commit is ahead of the tag

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (commit postdates all tags)", resp.Cards[0].Release)
	}
}

func TestBoardReleaseNoMergeCommitNoRelease(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (no merge commit SHA)", resp.Cards[0].Release)
	}
	if got := fetcher.callsFor("compare:"); got != 0 {
		t.Fatalf("compare calls = %d, want 0", got)
	}
}

func TestBoardReleaseTagFetchErrorFailOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tagsErr["o/r"] = errors.New("boom")

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200 (fail-open)", rec.Code)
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
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (tags fetch failed)", resp.Cards[0].Release)
	}
}

func TestBoardReleaseCompareErrorFailOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compareErr["o/r#msha#v1.0.0"] = errors.New("compare 500")

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (compare failed)", resp.Cards[0].Release)
	}
}

func TestBoardReleaseRetriesAfterTransientCompareError(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compareErr["o/r#msha#v1.0.0"] = errors.New("compare 500")

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// Failing compare leaves the PR unresolved (fail-open, no chip, not cached).
	if got := fetcher.callsFor("compare:"); got != 1 {
		t.Fatalf("compare calls = %d, want 1", got)
	}

	// The tag set is unchanged, so tags are not re-fetched next sweep; the
	// negative resolution must simply not be cached. Clear the error and
	// sweep again: the PR re-resolves and the chip appears.
	delete(fetcher.compareErr, "o/r#msha#v1.0.0")
	fetcher.compares["o/r#msha#v1.0.0"] = 0
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:"); got != 2 {
		t.Fatalf("compare calls = %d, want 2 (re-resolution on retry sweep)", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	if resp.Cards[0].Release == nil || resp.Cards[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release = %+v, want v1.0.0 after retry sweep", resp.Cards[0].Release)
	}
}

// TestBoardReleaseFailedProbeAbortsResolutionUntilRetry (#159): on a
// GitHub-ordered (non-semver) repo the oldest-first crawl applies, and a
// failed compare aborts that PR's resolution for the sweep — it may not
// skip the failed tag and resolve via a later one. The PR must be left
// unresolved (no cached result, no chip) and resolve on a later sweep once
// the error clears; the cache must not be poisoned by the failed sweep.
func TestBoardReleaseFailedProbeAbortsResolutionUntilRetry(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Date-based tags only (no full semver): the list stays in GitHub order
	// and the oldest-first crawl applies.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "20260601", Name: "20260601"},
		{Tag: "20260501", Name: "20260501"},
	}
	// msha is contained in both tags; the first (oldest) crawl probe errors.
	fetcher.compares["o/r#msha#20260501"] = 0
	fetcher.compareErr["o/r#msha#20260501"] = errors.New("compare 500")

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// The first crawl probe failed: the PR is left unresolved and uncached.
	if got := fetcher.callsFor("compare:"); got != 1 {
		t.Fatalf("compare calls = %d, want 1 (aborted after the failed probe)", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (failed probe must not resolve)", resp.Cards[0].Release)
	}

	// Clear the error and sweep again: the PR re-resolves from the oldest
	// tag upward and lands on the oldest containing tag.
	delete(fetcher.compareErr, "o/r#msha#20260501")
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:"); got != 2 {
		t.Fatalf("compare calls = %d, want 2 (1 failed probe + 20260501)", got)
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if resp.Cards[0].Release == nil || resp.Cards[0].Release.Tag != "20260501" {
		t.Fatalf("release = %+v, want 20260501 (oldest containing tag) after retry sweep", resp.Cards[0].Release)
	}

	// The cache is not poisoned: a third sweep with an unchanged tag set
	// adds no compares.
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("compare:"); got != 2 {
		t.Fatalf("compare calls = %d, want 2 (resolved result cached)", got)
	}
}

func TestBoardReleaseProbeBudgetBoundsFanOut(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// 205 date-based tags (newest first; no full semver, so the list stays
	// in GitHub order); the only containing tag is the newest (index 0 =
	// 20250204). No tag order is trusted to be monotonic, so resolution
	// crawls the whole list oldest-first: 205 compares, and the per-repo
	// budget (sized from actual need, 205 + slack) must cover the full
	// crawl within this tag-set change.
	var tags []hub.BoardRelease
	for i := 0; i < 205; i++ {
		tag := fmt.Sprintf("2025%04d", 204-i)
		tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
		fetcher.compares["o/r#msha#"+tag] = 3
	}
	fetcher.compares["o/r#msha#20250204"] = 0
	fetcher.tags["o/r"] = tags

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// Budget is sized per repo per tag-set change from actual need:
	// 1 merged PR × (nTags + slack) compares, so the full crawl completes
	// within this tag-set change (no straggler under a flat cap).
	wantProbes := 205 + 2 // budget ceiling for 1 PR × 205 tags + slack
	if got := fetcher.callsFor("compare:"); got != 205 || got > wantProbes {
		t.Fatalf("compare calls = %d, want 205 (<= %d: full oldest-first crawl within budget)", got, wantProbes)
	}

	// Retrying the sweep must not spend more compares on the same tag set.
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("compare:"); got != 205 {
		t.Fatalf("compare calls = %d, want 205 (cap holds across sweeps)", got)
	}
}

// TestBoardReleaseFreshWatcherResolvesOldClosedCard is a restart simulation
// (#153): a card whose sessions are all closed and older than the 14-day
// poll window is never poll-eligible, so on a fresh TaskWatcher (empty
// in-memory PR/release caches) its release chip must still resolve when a
// tag contains its merge commit.
func TestBoardReleaseFreshWatcherResolvesOldClosedCard(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	old := time.Now().Add(-30 * 24 * time.Hour).UTC().Format(time.RFC3339)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-old", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed, UpdatedAt: old, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "shipped long ago", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (out-of-window card must resolve on a fresh watcher)", got)
	}
}

// TestBoardReleaseFreshWatcherKeepsChipAfterTagSetChange (#153): a merged
// card with a completed main build (terminal) keeps its release chip across
// a tag-set change on a fresh watcher — the new tag set invalidates the
// in-memory resolutions, and the out-of-window card must re-resolve via the
// per-repo resolution pass instead of losing its chip until the next push.
func TestBoardReleaseFreshWatcherKeepsChipAfterTagSetChange(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	old := time.Now().Add(-30 * 24 * time.Hour).UTC().Format(time.RFC3339)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-old", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed, UpdatedAt: old, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "shipped", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Name: "ci", Status: "completed", Conclusion: "success"}}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (initial resolution)", got)
	}

	// A new tag is pushed and the hub restarts: fresh watcher, same fetcher.
	// Containment is monotonic (a newer tag of the same line contains the
	// merge iff an older one does), so the new tag also contains the merge;
	// the chip must still resolve to the oldest containing tag, v1.0.0.
	fetcher.compares["o/r#msha#v2.0.0"] = 0
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v2.0.0", Name: "v2.0.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}}
	w2 := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w2)
	w2.PollOnce(context.Background())

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (chip must survive the tag-set change on a fresh watcher)", got)
	}
}

// TestBoardReleaseBudgetCoversAllMergedPRs (#153): a repo where
// mergedPRs × tags exceeds the old flat cap of 200 must still resolve every
// merged PR to its oldest containing tag within the same tag-set change —
// no chip-less stragglers waiting for the next tag push. (#159: the budget
// is sized from actual need — full oldest-first crawl cost per PR — rather
// than a flat per-PR probe count.)
func TestBoardReleaseBudgetCoversAllMergedPRs(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	old := time.Now().Add(-30 * 24 * time.Hour).UTC().Format(time.RFC3339)
	const nPRs = 10
	for j := 1; j <= nPRs; j++ {
		seedBoardMeta(t, store, sessions.Metadata{SessionID: fmt.Sprintf("sess-%d", j), Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed, UpdatedAt: old, PRNumber: 50 + j})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	// 25 date-based tags, newest first: 2025024 .. 2025000 (no full semver,
	// so the list stays in GitHub order). PR j (number 50+j, merge sha
	// msha-j) is contained in tags 20250(14+j) and newer (indices 0..10-j of
	// the list), so its oldest containing tag is 20250(14+j). The
	// oldest-first crawl for PR j probes indices 24 down to 10-j: 15+j
	// compares. Naively the total is 205 > the old flat cap of 200, but the
	// per-repo budget is sized from actual need so all PRs resolve within
	// this tag-set change.
	var tags []hub.BoardRelease
	for i := 24; i >= 0; i-- {
		tag := fmt.Sprintf("20250%02d", i)
		tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
	}
	fetcher.tags["o/r"] = tags
	for j := 1; j <= nPRs; j++ {
		sha := fmt.Sprintf("msha-%d", j)
		fetcher.pulls[fmt.Sprintf("o/r#%d", 50+j)] = &hub.PullInfo{Number: 50 + j, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: sha, Base: "main"}
		for i := 0; i <= 24; i++ {
			key := fmt.Sprintf("o/r#%s#20250%02d", sha, i)
			if i >= 14+j {
				fetcher.compares[key] = 0
			} else {
				fetcher.compares[key] = 3
			}
		}
	}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	wantTotal := 0
	for j := 1; j <= nPRs; j++ {
		// Oldest-first crawl over 25 tags stops at the first containing tag
		// (index 10-j), probing indices 24 down to 10-j: 15+j compares.
		wantTotal += 15 + j
	}
	if got := fetcher.callsFor("compare:"); got != wantTotal {
		t.Fatalf("compare calls = %d, want %d (all PRs resolve within one tag-set change)", got, wantTotal)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	byPR := map[int]string{}
	for _, c := range resp.Cards {
		if c.Release == nil {
			t.Fatalf("card pr %d has no release chip (budget starved it)", c.PRNumber)
		}
		byPR[c.PRNumber] = c.Release.Tag
	}
	for j := 1; j <= nPRs; j++ {
		want := fmt.Sprintf("20250%02d", 14+j)
		if got := byPR[50+j]; got != want {
			t.Fatalf("pr %d release = %q, want %q (oldest containing tag)", 50+j, got, want)
		}
	}

	// A repeat sweep with unchanged tags must not re-probe.
	before := fetcher.callsFor("compare:")
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("compare:"); got != before {
		t.Fatalf("compare calls grew from %d -> %d with unchanged tags", before, got)
	}
}

func TestBoardRouteMergedCardReleaseSortsNumericAndFiltersFloatingAlias(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// GitHub's reverse-lexicographical order: v0.1.9 before v0.1.10, v0 near the tail.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v0.1.9", Name: "v0.1.9"},
		{Tag: "v0.1.10", Name: "v0.1.10"},
		{Tag: "v0.1.8", Name: "v0.1.8"},
		{Tag: "v0.1.0", Name: "v0.1.0"},
		{Tag: "v0", Name: "v0"},
	}
	// msha is contained in v0.1.9 and v0.1.10; not contained in v0.1.8/v0.1.0.
	fetcher.compares["o/r#msha#v0.1.0"] = 3
	fetcher.compares["o/r#msha#v0.1.8"] = 3
	fetcher.compares["o/r#msha#v0.1.9"] = 0
	fetcher.compares["o/r#msha#v0.1.10"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	// Oldest containing numeric tag wins: v0.1.9, not the floating alias v0.
	if got := boardReleaseTag(t, srv, rec); got != "v0.1.9" {
		t.Fatalf("release = %q, want v0.1.9", got)
	}

	if got := fetcher.calls["compare:o/r#msha#v0"]; got != 0 {
		t.Fatalf("compare calls for floating alias v0 = %d, want 0", got)
	}
	// Full-semver tags are version-sorted, not commit-time ordered, so
	// containment is not trusted to be monotonic: the resolver crawls
	// oldest-first — v0.1.0 (not contained), v0.1.8 (not contained), v0.1.9
	// (contained: the oldest containing tag) — and stops there, never
	// probing v0.1.10 or the floating alias.
	wantProbes := []string{"v0.1.0", "v0.1.8", "v0.1.9"}
	if len(fetcher.compareTags) != len(wantProbes) {
		t.Fatalf("probe order = %v, want %v (oldest-first crawl)", fetcher.compareTags, wantProbes)
	}
	for i, want := range wantProbes {
		if fetcher.compareTags[i] != want {
			t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, wantProbes, i)
		}
	}
	if got := fetcher.calls["compare:o/r#msha#v0.1.10"]; got != 0 {
		t.Fatalf("compare calls for v0.1.10 = %d, want 0 (crawl stopped at v0.1.9)", got)
	}
}

func TestBoardRouteMergedCardReleaseExcludesNonSemverAliasesAtTail(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Non-semver aliases sit at the tail (never probed when semver exists).
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v0.1.2", Name: "v0.1.2"},
		{Tag: "v0.1.1", Name: "v0.1.1"},
		{Tag: "v0", Name: "v0"},
		{Tag: "snapshot-1", Name: "snapshot-1"},
	}
	// msha is contained in both full-semver tags; the oldest wins.
	fetcher.compares["o/r#msha#v0.1.1"] = 0
	fetcher.compares["o/r#msha#v0.1.2"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v0.1.1" {
		t.Fatalf("release = %q, want v0.1.1 (oldest full-semver containing tag)", got)
	}
	for _, tag := range []string{"v0", "snapshot-1"} {
		if got := fetcher.calls["compare:o/r#msha#"+tag]; got != 0 {
			t.Fatalf("compare calls for non-semver tag %s = %d, want 0", tag, got)
		}
	}
}

func TestBoardRouteReleaseKeepsNonSemverTagsWhenNoSemverExists(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Date-based tags only (GitHub order: newest-first). No full semver at
	// all, so nothing may be dropped.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "20250601", Name: "20250601"},
		{Tag: "20250501", Name: "20250501"},
	}
	// msha is contained in both tags; the oldest wins.
	fetcher.compares["o/r#msha#20250501"] = 0
	fetcher.compares["o/r#msha#20250601"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// Release chip resolves from the oldest containing tag.
	if got := w.LatestTags()["o/r"]; got != "20250601" {
		t.Fatalf("LatestTags[o/r] = %q, want 20250601", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "20250501" {
		t.Fatalf("release = %q, want 20250501 (oldest non-semver tag containing the merge)", got)
	}
	// The oldest-first crawl probes the oldest tag first (contained — the
	// oldest containing tag) and stops there, never probing the newer one.
	if len(fetcher.compareTags) != 1 || fetcher.compareTags[0] != "20250501" {
		t.Fatalf("probe order = %v, want [20250501] (oldest-first crawl)", fetcher.compareTags)
	}
}

func TestBoardRouteReleaseAliasOnlyTags(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Alias-only repo: v1.2 and v1 are not full semver (v1 lacks a patch
	// component). They must survive so chips/latest_tags still work.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.2", Name: "v1.2"},
		{Tag: "v1", Name: "v1"},
	}
	// msha is contained in both tags; the oldest wins.
	fetcher.compares["o/r#msha#v1"] = 0
	fetcher.compares["o/r#msha#v1.2"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	if got := w.LatestTags()["o/r"]; got != "v1.2" {
		t.Fatalf("LatestTags[o/r] = %q, want v1.2", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1" {
		t.Fatalf("release = %q, want v1 (oldest alias-only tag containing the merge)", got)
	}
}

func TestBoardRouteReleaseSingleSemverTagNeverResolvesToAlias(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// One real semver tag plus an alias that also contains the merge: the
	// alias must never win or shadow the real release.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.0.0", Name: "v1.0.0"},
		{Tag: "v1", Name: "v1"},
	}
	fetcher.compares["o/r#msha#v1.0.0"] = 0
	fetcher.compares["o/r#msha#v1"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (semver beats alias)", got)
	}
	if got := fetcher.calls["compare:o/r#msha#v1"]; got != 0 {
		t.Fatalf("compare calls for alias v1 = %d, want 0", got)
	}
	if got := w.LatestTags()["o/r"]; got != "v1.0.0" {
		t.Fatalf("LatestTags[o/r] = %q, want v1.0.0", got)
	}
}

func TestBoardRouteLatestTags(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v0.3.0"}, {Tag: "v0.2.0"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	body := rec.Body.Bytes()
	if !strings.Contains(string(body), `"latest_tags":{"o/r":"v0.3.0"}`) {
		t.Fatalf("body missing latest_tags o/r=v0.3.0: %s", body)
	}
	var resp struct {
		LatestTags map[string]string `json:"latest_tags"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if resp.LatestTags["o/r"] != "v0.3.0" {
		t.Fatalf("latest_tags[o/r] = %q, want v0.3.0 (first-in-list wins)", resp.LatestTags["o/r"])
	}
}

func TestBoardRouteLatestTagsEmptyAndUnset(t *testing.T) {
	t.Parallel()
	// Repo with an empty tag list: latest_tags must stay omitted.
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	fetcher := newFakeBoardFetcher()
	fetcher.tags["o/r"] = []hub.BoardRelease{}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "latest_tags") {
		t.Fatalf("body contains latest_tags for empty tag list: %s", rec.Body.String())
	}

	// No GitHub watcher: latest_tags must be absent as well.
	store2 := newStore(t)
	seedBoardMeta(t, store2, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusActive, UpdatedAt: "2026-08-02T00:00:00Z", IssueNumber: 7, PRNumber: 9})
	spawner2 := &fakeSpawner{running: map[string]bool{}}
	srv2 := hub.NewServer(hub.Config{Store: store2, Spawner: spawner2})
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req2.Host = "localhost"
	srv2.Routes().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET /api/board without watcher = %d, want 200", rec2.Code)
	}
	if strings.Contains(rec2.Body.String(), "latest_tags") {
		t.Fatalf("body contains latest_tags without watcher: %s", rec2.Body.String())
	}
}

func TestLatestTagsAccessor(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO()})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v0.3.0"}, {Tag: "v0.2.0"}}
	fetcher.tags["o/other"] = []hub.BoardRelease{}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	got := w.LatestTags()
	if got["o/r"] != "v0.3.0" {
		t.Fatalf("LatestTags[o/r] = %q, want v0.3.0", got["o/r"])
	}
	if _, ok := got["o/other"]; ok {
		t.Fatalf("LatestTags[o/other] = %q, want skipped empty list", got["o/other"])
	}

	// An empty first tag name is filtered out during fetch (sortTagsSemverDesc),
	// leaving the newest valid tag.
	fetcher2 := newFakeBoardFetcher()
	fetcher2.tags["o/r"] = []hub.BoardRelease{{Tag: ""}, {Tag: "v0.1.0"}}
	w2 := hub.NewTaskWatcher(srv, fetcher2, 0)
	w2.PollOnce(context.Background())
	if got := w2.LatestTags(); got["o/r"] != "v0.1.0" {
		t.Fatalf("LatestTags with empty first tag = %v, want v0.1.0", got)
	}
}

func TestTagsByRepoAccessor(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO()})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	// 60 full-semver tags: the exposure cap (boardTagsExposureCap = 50) must
	// truncate to the newest 50, newest-first as fetchTags caches them.
	fetcher := newFakeBoardFetcher()
	var tags []hub.BoardRelease
	for i := 1; i <= 60; i++ {
		name := fmt.Sprintf("v1.0.%d", i)
		tags = append(tags, hub.BoardRelease{Tag: name, Name: name})
	}
	fetcher.tags["o/r"] = tags
	fetcher.tags["o/other"] = []hub.BoardRelease{}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	got := w.TagsByRepo()
	if len(got["o/r"]) != 50 {
		t.Fatalf("TagsByRepo[o/r] = %d tags, want 50 (exposure cap)", len(got["o/r"]))
	}
	if got["o/r"][0].Tag != "v1.0.60" || got["o/r"][49].Tag != "v1.0.11" {
		t.Fatalf("TagsByRepo[o/r] first/last = %s/%s, want v1.0.60/v1.0.11 (newest-first, capped)", got["o/r"][0].Tag, got["o/r"][49].Tag)
	}
	if _, ok := got["o/other"]; ok {
		t.Fatal("TagsByRepo[o/other] present, want skipped empty list")
	}

	// Returned slices are independent copies: mutating them must not touch
	// the cache (nor the map itself).
	got["o/r"][0].Tag = "mutated"
	got["o/r"] = append(got["o/r"], hub.BoardRelease{Tag: "appended"})
	again := w.TagsByRepo()
	if again["o/r"][0].Tag != "v1.0.60" || len(again["o/r"]) != 50 {
		t.Fatalf("cache mutated through TagsByRepo result: first=%q len=%d", again["o/r"][0].Tag, len(again["o/r"]))
	}

	// Nothing cached yet (fresh watcher, no sweep): empty map so the
	// payload's "tags" field stays omitted.
	fresh := hub.NewTaskWatcher(srv, newFakeBoardFetcher(), 0)
	if m := fresh.TagsByRepo(); len(m) != 0 {
		t.Fatalf("TagsByRepo on fresh watcher = %v, want empty", m)
	}
}

func TestBoardRouteTags(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v0.3.0", Name: "v0.3.0"}, {Tag: "v0.2.0", Name: "v0.2.0"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		Tags map[string][]hub.BoardRelease `json:"tags"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	got := resp.Tags["o/r"]
	if len(got) != 2 || got[0].Tag != "v0.3.0" || got[1].Tag != "v0.2.0" {
		t.Fatalf("body tags[o/r] = %+v, want newest-first [v0.3.0 v0.2.0]", got)
	}

	// No GitHub watcher: the tags field must be absent ("latest_tags" is a
	// distinct key, so match the quoted form to avoid a false positive).
	store2 := newStore(t)
	seedBoardMeta(t, store2, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusActive, UpdatedAt: "2026-08-02T00:00:00Z", IssueNumber: 7, PRNumber: 9})
	srv2 := hub.NewServer(hub.Config{Store: store2, Spawner: &fakeSpawner{running: map[string]bool{}}})
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req2.Host = "localhost"
	srv2.Routes().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET /api/board without watcher = %d, want 200", rec2.Code)
	}
	if strings.Contains(rec2.Body.String(), `"tags":`) {
		t.Fatalf("body contains tags without watcher: %s", rec2.Body.String())
	}
}

// TestBoardTagsSemverPreReleaseOrdering covers semver §11 pre-release
// ordering end-to-end. The sorted tag list drives both the release-chip
// resolution and LatestTags, so a misordered pre-release suffix would
// surface in the probe sequence, the resolved chip, or both. Semver order
// is not commit-time order, so resolution crawls the sorted list
// oldest-first (tail to head); each scenario asserts the exact probe
// sequence over that order:
//   - v1.0.0-1.2 sorts older than v1.0.0-1.10 (numeric identifiers as ints);
//   - v1.0.0-1.10 sorts older than v1.0.0-2 (leading identifier 1 < 2);
//   - v1.0.0-2 (numeric) sorts older than v1.0.0-alpha (numeric < alphanumeric);
//   - v1.0.0-alpha sorts older than v1.0.0-beta.2 (ASCII lexical);
//   - v1.0.0 (no pre-release) sorts newer than any v1.0.0-* pre-release;
//   - v1.1.0-rc.1 sorts older than v1.1.0-rc.1.2 (prefix rule);
//   - v1.1.0 sorts newer than its own pre-releases.
//
// LatestTags must report the correct newest tag (v1.1.0) in every scenario.
func TestBoardTagsSemverPreReleaseOrdering(t *testing.T) {
	t.Parallel()
	// The sorted, newest-first list the fake's GitHub-ordered input must
	// normalize to (semver §11, as asserted by the probe sequences below).
	sorted := []string{
		"v1.1.0",
		"v1.1.0-rc.1.2",
		"v1.1.0-rc.1",
		"v1.0.0",
		"v1.0.0-beta.10",
		"v1.0.0-beta.2",
		"v1.0.0-alpha",
		"v1.0.0-2",
		"v1.0.0-1.10",
		"v1.0.0-1.2",
	}
	scenarios := []struct {
		name       string
		containsAt func(i int) bool // sorted index i contains the merge commit
		wantProbes []string
		wantChip   string
	}{
		{
			name:       "only newest contains",
			containsAt: func(i int) bool { return i == 0 },
			wantProbes: []string{"v1.0.0-1.2", "v1.0.0-1.10", "v1.0.0-2", "v1.0.0-alpha", "v1.0.0-beta.2", "v1.0.0-beta.10", "v1.0.0", "v1.1.0-rc.1", "v1.1.0-rc.1.2", "v1.1.0"},
			wantChip:   "v1.1.0",
		},
		{
			name:       "boundary below alpha",
			containsAt: func(i int) bool { return i <= 6 }, // v1.0.0-alpha and newer
			wantProbes: []string{"v1.0.0-1.2", "v1.0.0-1.10", "v1.0.0-2", "v1.0.0-alpha"},
			wantChip:   "v1.0.0-alpha",
		},
		{
			name:       "all contain",
			containsAt: func(i int) bool { return true },
			wantProbes: []string{"v1.0.0-1.2"},
			wantChip:   "v1.0.0-1.2",
		},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			store := newStore(t)
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
			spawner := &fakeSpawner{running: map[string]bool{}}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

			fetcher := newFakeBoardFetcher()
			fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
			// GitHub's reverse-lexicographical listing: plain string compare
			// would place v1.0.0-1.2 after v1.0.0-1.10, beta.2 after beta.10,
			// and misrank numeric vs alphanumeric suffixes — all wrong per
			// semver §11.
			fetcher.tags["o/r"] = []hub.BoardRelease{
				{Tag: "v1.1.0"},
				{Tag: "v1.1.0-rc.1.2"},
				{Tag: "v1.1.0-rc.1"},
				{Tag: "v1.0.0"},
				{Tag: "v1.0.0-beta.10"},
				{Tag: "v1.0.0-beta.2"},
				{Tag: "v1.0.0-alpha"},
				{Tag: "v1.0.0-2"},
				{Tag: "v1.0.0-1.10"},
				{Tag: "v1.0.0-1.2"},
			}
			for i, tag := range sorted {
				if sc.containsAt(i) {
					fetcher.compares["o/r#msha#"+tag] = 0
				} else {
					fetcher.compares["o/r#msha#"+tag] = 3
				}
			}

			w := hub.NewTaskWatcher(srv, fetcher, 0)
			srv.SetTaskWatcher(w)
			w.PollOnce(context.Background())

			if len(fetcher.compareTags) != len(sc.wantProbes) {
				t.Fatalf("probe order = %v, want %v", fetcher.compareTags, sc.wantProbes)
			}
			for i, want := range sc.wantProbes {
				if fetcher.compareTags[i] != want {
					t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, sc.wantProbes, i)
				}
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
			req.Host = "localhost"
			srv.Routes().ServeHTTP(rec, req)
			if got := boardReleaseTag(t, srv, rec); got != sc.wantChip {
				t.Fatalf("release = %q, want %q", got, sc.wantChip)
			}

			// LatestTags reports the first (newest) entry of the sorted list.
			if got := w.LatestTags()["o/r"]; got != "v1.1.0" {
				t.Fatalf("LatestTags[o/r] = %q, want v1.1.0", got)
			}
		})
	}
}

// TestBoardTagsSemverPreReleaseOldestContainingWithPrereleases checks the
// release-chip resolution when pre-releases bracket the containing tag: the
// oldest containing tag (v1.0.0) must win, and the oldest-first crawl must
// stop as soon as it finds it.
func TestBoardTagsSemverPreReleaseOldestContainingWithPrereleases(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.1.0"},
		{Tag: "v1.1.0-rc.1"},
		{Tag: "v1.0.0"},
		{Tag: "v1.0.0-beta.10"},
		{Tag: "v1.0.0-beta.2"},
		{Tag: "v1.0.0-1.10"},
		{Tag: "v1.0.0-1.2"},
	}
	// msha is contained in v1.0.0 and newer, not in any v1.0.0 pre-release.
	for _, tag := range []string{"v1.0.0-1.2", "v1.0.0-1.10", "v1.0.0-beta.2", "v1.0.0-beta.10", "v1.1.0", "v1.1.0-rc.1"} {
		if tag == "v1.1.0" || tag == "v1.1.0-rc.1" {
			fetcher.compares["o/r#msha#"+tag] = 0
			continue
		}
		fetcher.compares["o/r#msha#"+tag] = 3
	}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (oldest containing tag under semver ordering)", got)
	}
	// Oldest-first crawl over the 7-tag list: probes are v1.0.0-1.2, v1.0.0-
	// 1.10, v1.0.0-beta.2, v1.0.0-beta.10 (none contained), then v1.0.0
	// (contained — the oldest containing tag); it stops there and never
	// probes the newer tags.
	wantProbes := []string{"v1.0.0-1.2", "v1.0.0-1.10", "v1.0.0-beta.2", "v1.0.0-beta.10", "v1.0.0"}
	if len(fetcher.compareTags) != len(wantProbes) {
		t.Fatalf("probe order = %v, want %v", fetcher.compareTags, wantProbes)
	}
	for i, want := range wantProbes {
		if fetcher.compareTags[i] != want {
			t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, wantProbes, i)
		}
	}
}

// TestBoardTagsSemverPreReleaseReleaseBeatsPrerelease checks that a plain
// release still outranks its pre-releases when both contain the merge commit:
// the chip must be v1.0.0, not v1.0.0-rc.1, and LatestTags must report v1.0.0.
func TestBoardTagsSemverPreReleaseReleaseBeatsPrerelease(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.0.0", Name: "v1.0.0"},
		{Tag: "v1.0.0-rc.1", Name: "v1.0.0-rc.1"},
	}
	fetcher.compares["o/r#msha#v1.0.0-rc.1"] = 3
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (release outranks its pre-release)", got)
	}
	if got := w.LatestTags()["o/r"]; got != "v1.0.0" {
		t.Fatalf("LatestTags[o/r] = %q, want v1.0.0", got)
	}
}

// ---------- Release-resolution probe efficiency (#159) ----------

// TestBoardReleaseOldestFirstCrawlCallCounts asserts the probe cost of
// release resolution on GitHub-ordered (non-semver) repos: no tag order
// (semver version order OR GitHub's tag-creation order) is trusted to be
// monotonic, so every resolution crawls the tag list oldest-first. The chip
// is always the oldest containing tag, and only an exhausted crawl may
// cache "unreleased" (a full-crawl cost). The per-repo probe budget covers
// the full crawl within one tag-set change (see
// TestBoardReleaseProbeBudgetBoundsFanOut). (The semver-sorted path is
// covered by TestBoardReleaseSemverNotAssumedMonotonic.)
func TestBoardReleaseOldestFirstCrawlCallCounts(t *testing.T) {
	t.Parallel()
	t.Run("UnreleasedCrawlsAllTagsThenCaches", func(t *testing.T) {
		store := newStore(t)
		seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
		spawner := &fakeSpawner{running: map[string]bool{}}
		srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

		fetcher := newFakeBoardFetcher()
		fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
		// Date-based tags (GitHub order, no full semver): the commit postdates
		// every tag, so only an exhausted crawl may cache it unreleased.
		var tags []hub.BoardRelease
		for i := 4; i >= 0; i-- {
			tag := fmt.Sprintf("2025%04d", i)
			tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
			fetcher.compares["o/r#msha#"+tag] = 1
		}
		fetcher.tags["o/r"] = tags

		w := hub.NewTaskWatcher(srv, fetcher, 0)
		srv.SetTaskWatcher(w)
		w.PollOnce(context.Background())

		if got := fetcher.callsFor("compare:"); got != 5 {
			t.Fatalf("compare calls = %d, want 5 (full crawl proves unreleased)", got)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
		req.Host = "localhost"
		srv.Routes().ServeHTTP(rec, req)
		if got := boardReleaseTag(t, srv, rec); got != "" {
			t.Fatalf("release = %q, want no chip (commit postdates all tags)", got)
		}
		// The negative result is cached: a second sweep adds no compares.
		w.PollOnce(context.Background())
		if got := fetcher.callsFor("compare:"); got != 5 {
			t.Fatalf("compare calls = %d, want 5 (negative result cached)", got)
		}
	})

	cases := []struct {
		name      string
		nTags     int
		containAt func(i int) bool // index i (0 = newest) contains the commit
		wantCalls int              // exact expected calls: the oldest-first crawl cost
		wantChip  string
	}{
		// Oldest tag contains: the crawl settles in one probe.
		{name: "10TagsOldestContaining", nTags: 10, containAt: func(i int) bool { return true }, wantCalls: 1, wantChip: "20250000"},
		// Only the three newest tags contain: the crawl probes the 7
		// oldest (misses) then the oldest containing tag.
		{name: "10TagsOnlyNewestThreeContain", nTags: 10, containAt: func(i int) bool { return i <= 2 }, wantCalls: 8, wantChip: "20250007"},
		// Only the newest tag contains: the crawl exhausts 1000 probes.
		{name: "1000TagsOnlyNewestContaining", nTags: 1000, containAt: func(i int) bool { return i == 0 }, wantCalls: 1000, wantChip: "20250999"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t)
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
			spawner := &fakeSpawner{running: map[string]bool{}}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

			fetcher := newFakeBoardFetcher()
			fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
			var tags []hub.BoardRelease
			for i := tc.nTags - 1; i >= 0; i-- {
				tag := fmt.Sprintf("2025%04d", i)
				tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
				if tc.containAt(tc.nTags - 1 - i) { // list index (0 = newest)
					fetcher.compares["o/r#msha#"+tag] = 0
				} else {
					fetcher.compares["o/r#msha#"+tag] = 3
				}
			}
			fetcher.tags["o/r"] = tags

			w := hub.NewTaskWatcher(srv, fetcher, 0)
			srv.SetTaskWatcher(w)
			w.PollOnce(context.Background())

			if got := fetcher.callsFor("compare:"); got != tc.wantCalls {
				t.Fatalf("compare calls = %d, want %d (full oldest-first crawl)", got, tc.wantCalls)
			}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
			req.Host = "localhost"
			req.Host = "localhost"
			srv.Routes().ServeHTTP(rec, req)
			if chip := boardReleaseTag(t, srv, rec); chip != tc.wantChip {
				t.Fatalf("release = %q, want %q (oldest containing tag)", chip, tc.wantChip)
			}
		})
	}
}

// TestBoardReleaseResolvesNewestCardsFirst (#159): with a single worker the
// release pool is serial, so the compare-call order is deterministic. Jobs
// must be queued newest-first: the highest prNumber resolves before the
// lower ones, end to end through PollOnce.
func TestBoardReleaseResolvesNewestCardsFirst(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	old := time.Now().Add(-30 * 24 * time.Hour).UTC().Format(time.RFC3339)
	for _, pr := range []int{52, 53, 54} {
		seedBoardMeta(t, store, sessions.Metadata{SessionID: fmt.Sprintf("sess-%d", pr), Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed, UpdatedAt: old, PRNumber: pr})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	// Distinct containment sets: PR 54 only in v1.0.3 (newest), PR 53 in
	// v1.0.2+, PR 52 in all four tags.
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha-52", Base: "main"}
	fetcher.pulls["o/r#53"] = &hub.PullInfo{Number: 53, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha-53", Base: "main"}
	fetcher.pulls["o/r#54"] = &hub.PullInfo{Number: 54, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha-54", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.0.3", Name: "v1.0.3"},
		{Tag: "v1.0.2", Name: "v1.0.2"},
		{Tag: "v1.0.1", Name: "v1.0.1"},
		{Tag: "v1.0.0", Name: "v1.0.0"},
	}
	for _, tag := range []string{"v1.0.0", "v1.0.1", "v1.0.2", "v1.0.3"} {
		fetcher.compares["o/r#msha-52#"+tag] = 0
		fetcher.compares["o/r#msha-53#"+tag] = 3
		fetcher.compares["o/r#msha-54#"+tag] = 3
	}
	fetcher.compares["o/r#msha-53#v1.0.2"] = 0
	fetcher.compares["o/r#msha-53#v1.0.3"] = 0
	fetcher.compares["o/r#msha-54#v1.0.3"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardPollWorkers(1))
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// Each PR's oldest-first crawl over [v1.0.3, v1.0.2, v1.0.1, v1.0.0]
	// (semver order is not commit-time order, so no fast path):
	//   PR 54 (contained only in v1.0.3): v1.0.0, v1.0.1, v1.0.2, v1.0.3
	//   PR 53 (contained in v1.0.2+):     v1.0.0, v1.0.1, v1.0.2
	//   PR 52 (contained in all):         v1.0.0
	// Newest-first job order means PR 54's probes come first.
	wantProbes := []string{
		"v1.0.0", "v1.0.1", "v1.0.2", "v1.0.3",
		"v1.0.0", "v1.0.1", "v1.0.2",
		"v1.0.0",
	}
	if len(fetcher.compareTags) != len(wantProbes) {
		t.Fatalf("probe order = %v, want %v", fetcher.compareTags, wantProbes)
	}
	for i, want := range wantProbes {
		if fetcher.compareTags[i] != want {
			t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, wantProbes, i)
		}
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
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
	byPR := map[int]string{}
	for _, c := range resp.Cards {
		if c.Release == nil {
			t.Fatalf("card pr %d has no release chip", c.PRNumber)
		}
		byPR[c.PRNumber] = c.Release.Tag
	}
	for pr, want := range map[int]string{52: "v1.0.0", 53: "v1.0.2", 54: "v1.0.3"} {
		if got := byPR[pr]; got != want {
			t.Fatalf("pr %d release = %q, want %q", pr, got, want)
		}
	}
}

// TestBoardReleaseAdditiveTagsPreserveResolvedChips (#159): when a tag push
// only ADDS newer tags, already-resolved PRs keep their chips with zero new
// compares, while unreleased PRs re-resolve (picking up the new tag when it
// contains their merge commit). When a previously known tag is REMOVED, the
// cache is fully invalidated and resolved PRs re-probe.
// TestBoardReleaseTagRemovalKeepsResolvedChips (issue #720): resolved chips
// are IMMUTABLE during routine tag polling. A push that removes a known tag
// (v1.0.0) must NOT drop the chip of a resolved PR or force a re-probe —
// previously this branch fully invalidated releaseData and the PR re-crawled
// (and lost) its chip. Unreleased markers are still dropped, so PR 54
// (never contained in any tag) re-resolves against the remaining tag; only
// an explicit ReleaseResync re-resolves resolved chips.
func TestBoardReleaseTagRemovalKeepsResolvedChips(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	for _, pr := range []int{52, 53, 54} {
		seedBoardMeta(t, store, sessions.Metadata{SessionID: fmt.Sprintf("sess-%d", pr), Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: pr})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	// PR 52's commit is in v1.0.0; PR 53's commit postdates it; PR 54's is
	// never in any tag.
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.pulls["o/r#53"] = &hub.PullInfo{Number: 53, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha2", Base: "main"}
	fetcher.pulls["o/r#54"] = &hub.PullInfo{Number: 54, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha3", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 0
	fetcher.compares["o/r#msha2#v1.0.0"] = 3
	fetcher.compares["o/r#msha3#v1.0.0"] = 3

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:"); got != 3 {
		t.Fatalf("compare calls = %d, want 3 (one per PR)", got)
	}

	// Additive push: v1.1.0 is added (a superset of the known tags) and
	// contains PR 53's commit but not PR 52's or PR 54's. Drop the fake's
	// stored tags ETag so the watcher re-fetches (GitHub issues a new ETag on
	// content change).
	delete(fetcher.tegs, "tags:o/r")
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}}
	// The additive change builds one compare(v1.0.0...v1.1.0) fast path
	// (#720): the complete, untruncated range lists PR 53's merge commit and
	// only it — PR 53 resolves from the in-memory match with ZERO per-PR
	// probes, and PRs 52/54 keep their resolved/unreleased decisions.
	fetcher.compareCommits["o/r#v1.0.0...v1.1.0"] = []string{"msha2"}
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:"); got != 3 {
		t.Fatalf("compare calls = %d, want 3 (the fast path must add zero per-PR probes)", got)
	}
	if got := fetcher.callsFor("comparecommits:"); got != 1 {
		t.Fatalf("comparecommits calls = %d, want 1 (one compare(prev...new) per added tag)", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	chips := boardChips(t, rec)
	if chips[52] != "v1.0.0" {
		t.Fatalf("pr 52 chip = %q, want v1.0.0 (preserved across additive push)", chips[52])
	}
	if chips[53] != "v1.1.0" {
		t.Fatalf("pr 53 chip = %q, want v1.1.0 (fast path resolved it from the compare range)", chips[53])
	}

	// A known tag is REMOVED (v1.0.0): resolved chips are IMMUTABLE on
	// routine polling (#720) — PR 52 keeps its v1.0.0 chip with zero new
	// compares even though the tag left the list. Only the unreleased marker
	// is invalidated: PR 54 re-resolves against the remaining tag.
	delete(fetcher.tegs, "tags:o/r")
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}}
	fetcher.compares["o/r#msha3#v1.1.0"] = 3
	w.PollOnce(context.Background())

	if got := fetcher.calls["compare:o/r#msha#v1.1.0"]; got != 0 {
		t.Fatalf("compare calls for resolved PR after tag removal = %d, want 0 (resolved chips are immutable)", got)
	}
	if got := fetcher.calls["compare:o/r#msha3#v1.1.0"]; got != 1 {
		t.Fatalf("compare calls for unreleased PR = %d, want 1 (unreleased markers are still invalidated)", got)
	}
	if got := fetcher.callsFor("compare:"); got != 4 {
		t.Fatalf("compare calls = %d, want 4 (only the unreleased PR re-resolves)", got)
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	chips = boardChips(t, rec)
	if chips[52] != "v1.0.0" {
		t.Fatalf("pr 52 chip = %q, want v1.0.0 (chip survives tag removal; only ReleaseResync clears it)", chips[52])
	}
	if chips[53] != "v1.1.0" {
		t.Fatalf("pr 53 chip = %q, want v1.1.0", chips[53])
	}
	if chips[54] != "" {
		t.Fatalf("pr 54 chip = %q, want none (still unreleased)", chips[54])
	}
}

// TestBoardReleaseSemverNotAssumedMonotonic (PR #160 review): semver order
// is version order, not commit-time order — a v2.0.0 cut from a
// backport/maintenance branch does not contain commits merged to main after
// an older release. The resolver must NOT trust the newest-tag probe on
// semver-sorted lists (a miss there proves nothing): it crawls oldest-first
// and finds the oldest containing tag even when a newer tag does not contain
// the commit, and only an exhausted crawl caches "unreleased".
func TestBoardReleaseSemverNotAssumedMonotonic(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		tags       []string // GitHub-returned order (arbitrary)
		behind     map[string]int
		wantProbes []string
		wantChip   string
	}{
		{
			// v2.0.0 was cut from a backport branch: it does not contain the
			// merge, v1.0.0 (on main) does. The oldest-first crawl settles on
			// v1.0.0 in one probe; a newest-tag fast path would have cached
			// "unreleased" and shown no chip.
			name:       "NewerTagFromBackportBranch",
			tags:       []string{"v1.0.0", "v2.0.0"},
			behind:     map[string]int{"v1.0.0": 0, "v2.0.0": 3},
			wantProbes: []string{"v1.0.0"},
			wantChip:   "v1.0.0",
		},
		{
			// Non-monotonic containment in the middle: v1.5.0 from a backport
			// branch does not contain the merge, but both v1.0.0 and v2.0.0
			// do. The oldest containing tag is v1.0.0 (a binary search over
			// the sorted list would wrongly settle on v2.0.0).
			name:       "MiddleTagFromBackportBranch",
			tags:       []string{"v1.5.0", "v2.0.0", "v1.0.0"},
			behind:     map[string]int{"v1.0.0": 0, "v1.5.0": 3, "v2.0.0": 0},
			wantProbes: []string{"v1.0.0"},
			wantChip:   "v1.0.0",
		},
		{
			// No tag contains the commit: only an exhausted crawl may cache
			// "unreleased".
			name:       "NoTagContainsCommit",
			tags:       []string{"v2.0.0", "v1.0.0"},
			behind:     map[string]int{"v1.0.0": 3, "v2.0.0": 3},
			wantProbes: []string{"v1.0.0", "v2.0.0"},
			wantChip:   "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t)
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
			spawner := &fakeSpawner{running: map[string]bool{}}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

			fetcher := newFakeBoardFetcher()
			fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
			var tags []hub.BoardRelease
			for _, tag := range tc.tags {
				tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
				fetcher.compares["o/r#msha#"+tag] = tc.behind[tag]
			}
			fetcher.tags["o/r"] = tags

			w := hub.NewTaskWatcher(srv, fetcher, 0)
			srv.SetTaskWatcher(w)
			w.PollOnce(context.Background())

			if len(fetcher.compareTags) != len(tc.wantProbes) {
				t.Fatalf("probe order = %v, want %v (oldest-first crawl)", fetcher.compareTags, tc.wantProbes)
			}
			for i, want := range tc.wantProbes {
				if fetcher.compareTags[i] != want {
					t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, tc.wantProbes, i)
				}
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
			req.Host = "localhost"
			srv.Routes().ServeHTTP(rec, req)
			if got := boardReleaseTag(t, srv, rec); got != tc.wantChip {
				t.Fatalf("release = %q, want %q", got, tc.wantChip)
			}

			// The result (chip or unreleased) is cached: a repeat sweep with an
			// unchanged tag set adds no compares.
			before := fetcher.callsFor("compare:")
			w.PollOnce(context.Background())
			if got := fetcher.callsFor("compare:"); got != before {
				t.Fatalf("compare calls grew from %d -> %d with unchanged tags", before, got)
			}
		})
	}
}

// TestBoardReleaseNonSemverNotAssumedMonotonic (PR #160 review round 2):
// GitHub orders tags by tag creation date, not commit ancestry — a date-
// based tag from a backport/divergent line can be the newest in the list
// yet not contain a merge commit that an older tag does. The resolver must
// NOT trust monotonic containment on GitHub-ordered lists (no newest-tag
// fast path, no binary search): it crawls oldest-first and finds the chip
// the old crawl resolved even when a newer tag does not contain the commit,
// and only an exhausted crawl caches "unreleased".
func TestBoardReleaseNonSemverNotAssumedMonotonic(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		tags       []string // GitHub order (newest-first tag creation date)
		behind     map[string]int
		wantProbes []string
		wantChip   string
	}{
		{
			// 20260601 was cut from a divergent/backport line: it does not
			// contain the merge, the older 20260501 does. A newest-tag probe
			// would have cached "unreleased" and shown no chip.
			name:       "NewerDateTagFromDivergentLine",
			tags:       []string{"20260601", "20260501"},
			behind:     map[string]int{"20260601": 3, "20260501": 0},
			wantProbes: []string{"20260501"},
			wantChip:   "20260501",
		},
		{
			// Containment only at the oldest tag: a binary search would have
			// skipped it; the oldest-first crawl settles on it in one probe.
			name:       "MiddleDateTagFromDivergentLine",
			tags:       []string{"20260601", "20260501", "20260401"},
			behind:     map[string]int{"20260601": 3, "20260501": 3, "20260401": 0},
			wantProbes: []string{"20260401"},
			wantChip:   "20260401",
		},
		{
			// No tag contains the commit: only an exhausted crawl may cache
			// "unreleased".
			name:       "NoTagContainsCommit",
			tags:       []string{"20260601", "20260501"},
			behind:     map[string]int{"20260601": 3, "20260501": 3},
			wantProbes: []string{"20260501", "20260601"},
			wantChip:   "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t)
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
			spawner := &fakeSpawner{running: map[string]bool{}}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

			fetcher := newFakeBoardFetcher()
			fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
			var tags []hub.BoardRelease
			for _, tag := range tc.tags {
				tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
				fetcher.compares["o/r#msha#"+tag] = tc.behind[tag]
			}
			fetcher.tags["o/r"] = tags

			w := hub.NewTaskWatcher(srv, fetcher, 0)
			srv.SetTaskWatcher(w)
			w.PollOnce(context.Background())

			if len(fetcher.compareTags) != len(tc.wantProbes) {
				t.Fatalf("probe order = %v, want %v (oldest-first crawl)", fetcher.compareTags, tc.wantProbes)
			}
			for i, want := range tc.wantProbes {
				if fetcher.compareTags[i] != want {
					t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, tc.wantProbes, i)
				}
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
			req.Host = "localhost"
			req.Host = "localhost"
			srv.Routes().ServeHTTP(rec, req)
			if got := boardReleaseTag(t, srv, rec); got != tc.wantChip {
				t.Fatalf("release = %q, want %q", got, tc.wantChip)
			}

			// The result (chip or unreleased) is cached: a repeat sweep with an
			// unchanged tag set adds no compares.
			before := fetcher.callsFor("compare:")
			w.PollOnce(context.Background())
			if got := fetcher.callsFor("compare:"); got != before {
				t.Fatalf("compare calls grew from %d -> %d with unchanged tags", before, got)
			}
		})
	}
}

// TestBoardReleaseOutOfOrderTagPushKeepsChips (issue #720): resolved chips
// are immutable on routine polling. A push that adds an older tag out of
// order — an older commit tagged with a lower version, sorted into the tail
// — no longer invalidates the resolved chip (previously this fully
// invalidated and the chip downgraded). The downgrade now requires an
// explicit ReleaseResync, which clears chips and store rows so the next
// sweep re-resolves.
func TestBoardReleaseOutOfOrderTagPushKeepsChips(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-52", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Only v1.0.0 contains the merge commit.
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.1.0"] = 3
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (initial resolution)", got)
	}

	// Out-of-order push: v0.9.0 (an older commit, tagged with a lower
	// version) is added and DOES contain the merge — it sorts into the tail.
	// Resolved chips are immutable on routine polling (#720): the v1.0.0 chip
	// survives with zero new compares, and no compare(v0.9.0) fast path is
	// built (the change is not a strictly-newer prefix addition).
	delete(fetcher.tegs, "tags:o/r")
	fetcher.compares["o/r#msha#v0.9.0"] = 0
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}, {Tag: "v0.9.0", Name: "v0.9.0"}}
	w.PollOnce(context.Background())

	if got := fetcher.calls["compare:o/r#msha#v0.9.0"]; got != 0 {
		t.Fatalf("compare calls for v0.9.0 = %d, want 0 (resolved chips are immutable on tag pushes)", got)
	}
	if got := fetcher.callsFor("comparecommits:"); got != 0 {
		t.Fatalf("comparecommits calls = %d, want 0 (out-of-order push is not an additive fast path)", got)
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (chip stays until an explicit resync)", got)
	}

	// The explicit re-sync escape hatch clears the chip; the next sweep
	// re-resolves it to the out-of-order older tag.
	w.ReleaseResync(context.Background())
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "" {
		t.Fatalf("release = %q after resync, want empty (chip cleared for re-resolution)", got)
	}
	w.PollOnce(context.Background())
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v0.9.0" {
		t.Fatalf("release = %q after re-resolve, want v0.9.0 (oldest containing in the new list)", got)
	}
}

func TestBoardReleaseWindowEvictionPreservesResolvedChips(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-2", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 2})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#1"] = &hub.PullInfo{Number: 1, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "m1", Base: "main"}
	fetcher.pulls["o/r#2"] = &hub.PullInfo{Number: 2, State: "merged", Merged: true, MergedAt: "2026-08-02T10:00:00Z", MergeCommitSHA: "m2", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v0.0.3", Name: "v0.0.3"}, {Tag: "v0.0.2", Name: "v0.0.2"}, {Tag: "v0.0.1", Name: "v0.0.1"}}
	fetcher.compares["o/r#m1#v0.0.1"] = 0
	fetcher.compares["o/r#m2#v0.0.1"] = 1
	fetcher.compares["o/r#m2#v0.0.2"] = 1
	fetcher.compares["o/r#m2#v0.0.3"] = 1

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// Roll the window forward: v0.0.4 added at front, v0.0.1 evicted off tail.
	beforeM1 := fetcher.callsFor("compare:o/r#m1#")
	delete(fetcher.tegs, "tags:o/r")
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v0.0.4", Name: "v0.0.4"}, {Tag: "v0.0.3", Name: "v0.0.3"}, {Tag: "v0.0.2", Name: "v0.0.2"}}
	fetcher.compares["o/r#m2#v0.0.4"] = 0
	// The eviction is additive (v0.0.4 prepended, only a tail eviction): the
	// compare(v0.0.3...v0.0.4) fast path lists PR 2's merge commit and
	// resolves it with zero per-PR probes (#720).
	fetcher.compareCommits["o/r#v0.0.3...v0.0.4"] = []string{"m2"}
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:o/r#m1#") - beforeM1; got != 0 {
		t.Fatalf("resolved PR #1 issued %d compare calls on tail window eviction, want 0", got)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			PRNum   int `json:"pr_number"`
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	got := map[int]string{}
	for _, c := range resp.Cards {
		if c.Release != nil {
			got[c.PRNum] = c.Release.Tag
		}
	}
	if got[1] != "v0.0.1" || got[2] != "v0.0.4" {
		t.Fatalf("release chips = %+v, want {1:v0.0.1, 2:v0.0.4}", got)
	}
}

func TestBoardReleaseProbeBudgetDoesNotRefillAcrossSweeps(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	for j := 1; j <= 20; j++ {
		seedBoardMeta(t, store, sessions.Metadata{SessionID: fmt.Sprintf("sess-b-%d", j), Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: j})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	var tags []hub.BoardRelease
	for i := 0; i < 60; i++ {
		tag := fmt.Sprintf("2025%04d", 60-i)
		tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
	}
	fetcher.tags["o/r"] = tags
	for j := 1; j <= 20; j++ {
		sha := fmt.Sprintf("m-%d", j)
		fetcher.pulls[fmt.Sprintf("o/r#%d", j)] = &hub.PullInfo{Number: j, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: sha, Base: "main"}
		for _, tg := range tags {
			fetcher.compares[fmt.Sprintf("o/r#%s#%s", sha, tg.Tag)] = 1
		}
	}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	first := fetcher.callsFor("compare:")
	if first != 1000 {
		t.Fatalf("first sweep compares = %d, want ceiling 1000", first)
	}
	w.PollOnce(context.Background())
	if second := fetcher.callsFor("compare:"); second != first {
		t.Fatalf("second sweep refilled budget: compares %d -> %d, want no additional compares", first, second)
	}
}

func TestBoardReleaseSkipsTagsPublishedBeforeMerge(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-ts", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 77})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#77"] = &hub.PullInfo{Number: 77, State: "merged", Merged: true, MergedAt: "2026-12-19T12:00:00Z", MergeCommitSHA: "m77", Base: "main"}
	var tags []hub.BoardRelease
	tags = append(tags, hub.BoardRelease{Tag: "v0.0.51", Name: "v0.0.51", PublishedAt: "2026-12-19T13:00:00Z"})
	fetcher.compares["o/r#m77#v0.0.51"] = 0
	for i := 50; i >= 1; i-- {
		tag := fmt.Sprintf("v0.0.%d", i)
		ts := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Hour).Format(time.RFC3339)
		tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag, PublishedAt: ts})
		fetcher.compares["o/r#m77#"+tag] = 5
	}
	fetcher.tags["o/r"] = tags

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:"); got != 1 {
		t.Fatalf("compare calls = %d, want 1 (50 tags published >1h before merge must be skipped)", got)
	}
}

// ---------- compare(prevTag...newTag) fast path + explicit resync (#720) ----------

// TestBoardReleaseFastPathResolvesAllWithOneCompare: an additive tag push
// resolves every unreleased PR whose merge commit sits in the new tag's
// range with ONE FetchCompareCommits call and ZERO per-PR FetchCompare
// probes (previously: one compare per unreleased PR per tag — hundreds of
// API calls for a backport release merging 30 PRs).
func TestBoardReleaseFastPathResolvesAllWithOneCompare(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	for _, pr := range []int{10, 11, 12, 13} {
		seedBoardMeta(t, store, sessions.Metadata{SessionID: fmt.Sprintf("sess-%d", pr), Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: pr})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	for _, pr := range []int{10, 11, 12, 13} {
		fetcher.pulls[fmt.Sprintf("o/r#%d", pr)] = &hub.PullInfo{Number: pr, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: fmt.Sprintf("m%d", pr), Base: "main"}
	}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	// First sweep: all four PRs crawl unreleased against v1.0.0.
	for _, pr := range []int{10, 11, 12, 13} {
		fetcher.compares[fmt.Sprintf("o/r#m%d#v1.0.0", pr)] = 3
	}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("compare:"); got != 4 {
		t.Fatalf("first sweep compares = %d, want 4", got)
	}

	// Backport release: v1.1.0 adds strictly newer tags and contains the
	// merges of PRs 11, 12 and 13 (not 10, which keeps crawling — it was
	// never an unreleased-marker hit... it was: marker dropped, complete
	// range excludes it, so it stays marked unreleased with no probe).
	delete(fetcher.tegs, "tags:o/r")
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compareCommits["o/r#v1.0.0...v1.1.0"] = []string{"m11", "m12", "m13"}
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:"); got != 4 {
		t.Fatalf("compare calls = %d, want 4 (the fast path must add ZERO per-PR probes)", got)
	}
	if got := fetcher.callsFor("comparecommits:"); got != 1 {
		t.Fatalf("comparecommits calls = %d, want 1", got)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	chips := boardChips(t, rec)
	if chips[10] != "" || chips[11] != "v1.1.0" || chips[12] != "v1.1.0" || chips[13] != "v1.1.0" {
		t.Fatalf("chips = %+v, want {11,12,13: v1.1.0} and none for 10", chips)
	}
}

// TestBoardReleaseTruncatedCompareFallsBackToPerPRProbes: a compare range
// truncated by GitHub (>250 commits between the tags) can hide commits, so a
// PR listed in the (partial) range still resolves from the match, but PRs
// absent from it must NOT be silently marked unreleased — the per-PR crawl
// takes over instead.
func TestBoardReleaseTruncatedCompareFallsBackToPerPRProbes(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	for _, pr := range []int{10, 11} {
		seedBoardMeta(t, store, sessions.Metadata{SessionID: fmt.Sprintf("sess-%d", pr), Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: pr})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	for _, pr := range []int{10, 11} {
		fetcher.pulls[fmt.Sprintf("o/r#%d", pr)] = &hub.PullInfo{Number: pr, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: fmt.Sprintf("m%d", pr), Base: "main"}
	}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	for _, pr := range []int{10, 11} {
		fetcher.compares[fmt.Sprintf("o/r#m%d#v1.0.0", pr)] = 3
	}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	delete(fetcher.tegs, "tags:o/r")
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}}
	// Truncated range: GitHub lists only the first 250 commits, but every
	// listed SHA is definitive containment. PR 11 matches; PR 10 must fall
	// back to the per-PR crawl (a hidden commit could be in the range).
	fetcher.compareCommits["o/r#v1.0.0...v1.1.0"] = []string{"m11"}
	fetcher.compareTruncated["o/r#v1.0.0...v1.1.0"] = true
	fetcher.compares["o/r#m10#v1.0.0"] = 3
	fetcher.compares["o/r#m10#v1.1.0"] = 0 // the crawl discovers PR 10 released
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	chips := boardChips(t, rec)
	if chips[10] != "v1.1.0" {
		t.Fatalf("pr 10 chip = %q, want v1.1.0 (truncated range must fall back to the crawl, not mark unreleased)", chips[10])
	}
	if chips[11] != "v1.1.0" {
		t.Fatalf("pr 11 chip = %q, want v1.1.0 (a listed SHA is definitive containment)", chips[11])
	}
	if got := fetcher.calls["compare:o/r#m10#v1.1.0"]; got != 1 {
		t.Fatalf("crawl probes for pr 10 = %d, want 1 (fallback path)", got)
	}
}

// TestBoardReleaseResyncClearsChipsAndStoreRows: ReleaseResync is the only
// path that clears a resolved chip on routine-polling-immutable state: it
// drops the in-memory chip AND writes the cleared (unresolved) projection
// through the shared board cache store, so the next sweep re-resolves and
// warm hydration cannot resurrect the old chip.
func TestBoardReleaseResyncClearsChipsAndStoreRows(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-52", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	boardStore := state.NewMemoryBoardCacheStore()

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 0
	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardCache(boardStore))
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// The chip is resolved and persisted to the shared store.
	snap, err := boardStore.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.PRs) != 1 || !snap.PRs[0].ReleaseResolved || snap.PRs[0].ReleaseTag != "v1.0.0" {
		t.Fatalf("store row = %+v, want a resolved v1.0.0 projection", snap.PRs)
	}

	// Explicit resync: chip and store row are cleared immediately.
	w.ReleaseResync(context.Background())
	snap, err = boardStore.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.PRs) != 1 || snap.PRs[0].ReleaseResolved || snap.PRs[0].ReleaseTag != "" {
		t.Fatalf("store row after resync = %+v, want the unresolved projection", snap.PRs)
	}

	// The next sweep re-resolves the chip from scratch.
	delete(fetcher.tegs, "tags:o/r")
	w.PollOnce(context.Background())
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (resync forces re-resolution)", got)
	}
	if got := fetcher.calls["compare:o/r#msha#v1.0.0"]; got != 2 {
		t.Fatalf("compare calls = %d, want 2 (the cleared chip re-crawls)", got)
	}
}
