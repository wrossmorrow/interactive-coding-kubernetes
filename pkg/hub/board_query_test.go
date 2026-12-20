package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- issue #710: GET /api/board query params + pagination ----------

type boardQueryRespCard struct {
	Repo        string `json:"repo"`
	IssueNumber int    `json:"issue_number"`
	PRNumber    int    `json:"pr_number"`
}

type boardQueryResp struct {
	Cards       []boardQueryRespCard               `json:"cards"`
	Repos       []string                           `json:"repos"`
	TotalCards  int                                `json:"total_cards"`
	HasMore     bool                               `json:"has_more"`
	LatestTags  map[string]string                  `json:"latest_tags"`
	Tags        map[string][]hub.BoardRelease      `json:"tags"`
	Deployments map[string][]hub.DeploymentSummary `json:"deployments"`
}

func boardQueryGet(t *testing.T, srv *hub.Server, query string) boardQueryResp {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/board"+query, nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board%s = %d: %s", query, rec.Code, rec.Body.String())
	}
	var resp boardQueryResp
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board%s: %v", query, err)
	}
	return resp
}

// boardQueryCardKeys returns a sortable identity per card: the issue number,
// or the negated PR number for PR-only cards.
func boardQueryCardKeys(cards []boardQueryRespCard) []int {
	out := make([]int, 0, len(cards))
	for _, c := range cards {
		if c.IssueNumber > 0 {
			out = append(out, c.IssueNumber)
		} else {
			out = append(out, -c.PRNumber)
		}
	}
	sort.Ints(out)
	return out
}

func mapKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// newQueryTestServer builds a server with an optional deployment store and an
// attached task watcher, runs one poll sweep, and returns the server. setup
// seeds the fake fetcher before that first sweep so the cache is warm.
func newQueryTestServer(t *testing.T, store sessions.Store, depStore *fakeDeploymentStore, setup func(*fakeBoardFetcher)) *hub.Server {
	t.Helper()
	spawner := &fakeSpawner{running: map[string]bool{}}
	cfg := hub.Config{Store: store, Spawner: spawner}
	if depStore != nil {
		cfg.DeploymentStore = depStore
	}
	srv := hub.NewServer(cfg)
	fetcher := newFakeBoardFetcher()
	if setup != nil {
		setup(fetcher)
	}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())
	return srv
}

// TestBoardQueryRepoFilter proves repo= narrows cards, latest_tags, tags and
// deployments to one repo, and that invalid values are ignored (board
// unchanged, same as unset).
func TestBoardQueryRepoFilter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/b", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 2})

	depStore := newFakeDeploymentStore()
	for _, rec := range []hub.DeploymentRecord{
		{Repo: "o/a", Tag: "v1.0.0", Environment: "production", Status: "verified", UpdatedAt: "2026-08-01T10:00:00Z"},
		{Repo: "o/b", Tag: "v2.0.0", Environment: "production", Status: "verified", UpdatedAt: "2026-08-01T10:00:00Z"},
	} {
		if err := depStore.Save(ctx, rec.Repo, rec.Tag, rec.Environment, mustJSON(t, rec)); err != nil {
			t.Fatal(err)
		}
	}

	srv := newQueryTestServer(t, store, depStore, func(f *fakeBoardFetcher) {
		f.tags["o/a"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
		f.tags["o/b"] = []hub.BoardRelease{{Tag: "v2.0.0", Name: "v2.0.0"}}
	})

	// repo=o/a: exactly one card, and every repo-keyed payload narrowed.
	resp := boardQueryGet(t, srv, "?repo=o/a")
	if len(resp.Cards) != 1 || resp.Cards[0].Repo != "o/a" || resp.Cards[0].IssueNumber != 1 {
		t.Fatalf("repo=o/a cards = %+v", resp.Cards)
	}
	if resp.TotalCards != 1 || resp.HasMore {
		t.Fatalf("repo=o/a total_cards=%d has_more=%v, want 1/false", resp.TotalCards, resp.HasMore)
	}
	if got, want := mapKeys(resp.LatestTags), []string{"o/a"}; !equalStrings(got, want) {
		t.Fatalf("latest_tags keys = %v, want %v", got, want)
	}
	if got, want := mapKeys(resp.Tags), []string{"o/a"}; !equalStrings(got, want) {
		t.Fatalf("tags keys = %v, want %v", got, want)
	}
	if got, want := mapKeys(resp.Deployments), []string{"o/a"}; !equalStrings(got, want) {
		t.Fatalf("deployments keys = %v, want %v", got, want)
	}
	if deps := resp.Deployments["o/a"]; len(deps) != 1 || deps[0].Tag != "v1.0.0" {
		t.Fatalf("deployments[o/a] = %+v", deps)
	}

	// repo=o/b mirrors it.
	resp = boardQueryGet(t, srv, "?repo=o/b")
	if len(resp.Cards) != 1 || resp.Cards[0].Repo != "o/b" {
		t.Fatalf("repo=o/b cards = %+v", resp.Cards)
	}
	if got, want := mapKeys(resp.Deployments), []string{"o/b"}; !equalStrings(got, want) {
		t.Fatalf("repo=o/b deployments keys = %v, want %v", got, want)
	}

	// An invalid repo value (not owner/repo) is ignored: full board.
	resp = boardQueryGet(t, srv, "?repo=not-a-repo")
	if len(resp.Cards) != 2 {
		t.Fatalf("invalid repo= cards = %+v, want full board", resp.Cards)
	}
	if resp.TotalCards != 2 || resp.HasMore {
		t.Fatalf("invalid repo= total_cards=%d has_more=%v, want 2/false", resp.TotalCards, resp.HasMore)
	}
}

// TestBoardQueryReposListCompleteness (issue #750) proves the top-level
// repos list is computed from the FULL authorized card set before the
// repo=/state=/limit narrowing: a filtered, paginated page still carries
// every visible repo (sorted, deduped), so the UI's repo dropdowns do not
// collapse to the current page's repos.
func TestBoardQueryReposListCompleteness(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	for _, repo := range []string{"o/alpha", "o/beta", "o/gamma"} {
		name := strings.ReplaceAll(repo, "/", "-")
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID: "sess-" + name, Repo: repo, SessionKind: sessions.KindPlanner,
			Status: sessions.StatusNeedsAttention, UpdatedAt: nowISO(),
		})
	}

	srv := newQueryTestServer(t, store, nil, nil)

	// A narrowed, paginated request: one o/alpha card back, but the repos
	// list still reports every visible repo.
	resp := boardQueryGet(t, srv, "?repo=o/alpha&state=open&limit=1")
	if len(resp.Cards) != 1 || resp.Cards[0].Repo != "o/alpha" {
		t.Fatalf("filtered page = %+v, want exactly one o/alpha card", resp.Cards)
	}
	if got, want := resp.Repos, []string{"o/alpha", "o/beta", "o/gamma"}; !equalStrings(got, want) {
		t.Fatalf("repos = %v, want %v (complete, sorted, deduped)", got, want)
	}

	// Unfiltered requests carry the same list.
	if all := boardQueryGet(t, srv, ""); !equalStrings(all.Repos, []string{"o/alpha", "o/beta", "o/gamma"}) {
		t.Fatalf("unfiltered repos = %v, want the full list", all.Repos)
	}
}

// TestBoardQueryStateFilter partitions cards per the UI's cardOpenActive
// semantics: open = active/needs-attention session, or open issue, or open
// (unmerged) PR; closed = the negation. open+closed covers every card
// exactly once.
func TestBoardQueryStateFilter(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seed := func(id string, issue, pr int, status sessions.Status) {
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID: id, Repo: "o/r", SessionKind: sessions.KindPlanner,
			Status: status, UpdatedAt: nowISO(), IssueNumber: issue, PRNumber: pr,
		})
	}
	// open: needs-attention (active-class) session
	seed("sess-a", 1, 0, sessions.StatusNeedsAttention)
	// closed: closed issue object, closed session
	seed("sess-b", 2, 0, sessions.StatusClosed)
	// open: open PR carries the card (its issue is closed). PR number must
	// differ from the issue number (equal IDs are dropped as bogus during
	// card stitching).
	seed("sess-c", 3, 13, sessions.StatusClosed)
	// closed: merged PR, closed issue, closed session
	seed("sess-d", 4, 14, sessions.StatusClosed)
	// closed: closed session, no GitHub objects at all
	seed("sess-e", 5, 0, sessions.StatusClosed)
	// open: paused (non-closed) session, no GitHub objects — the missing
	// issue object counts as open while the card is not closed
	seed("sess-f", 6, 0, sessions.StatusPaused)
	// closed: closed session with only a PR number and no PR object
	seed("sess-g", 0, 7, sessions.StatusClosed)

	srv := newQueryTestServer(t, store, nil, func(f *fakeBoardFetcher) {
		f.issues["o/r#2"] = &hub.IssueInfo{Number: 2, State: "closed", HTMLURL: "https://example/2"}
		f.issues["o/r#3"] = &hub.IssueInfo{Number: 3, State: "closed", HTMLURL: "https://example/3"}
		f.issues["o/r#4"] = &hub.IssueInfo{Number: 4, State: "closed", HTMLURL: "https://example/4"}
		f.pulls["o/r#13"] = &hub.PullInfo{Number: 13, Title: "open work", State: "open", Base: "main", HeadSHA: "h13", Body: "", HTMLURL: "https://example/p13"}
		f.pulls["o/r#14"] = &hub.PullInfo{Number: 14, Title: "merged work", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "m14", Base: "main", HeadSHA: "h14", Body: "", HTMLURL: "https://example/p14"}
	})

	open := boardQueryGet(t, srv, "?state=open")
	closed := boardQueryGet(t, srv, "?state=closed")

	if got, want := boardQueryCardKeys(open.Cards), []int{1, 3, 6}; !equalInts(got, want) {
		t.Fatalf("state=open cards = %v, want %v", got, want)
	}
	if got, want := boardQueryCardKeys(closed.Cards), []int{-7, 2, 4, 5}; !equalInts(got, want) {
		t.Fatalf("state=closed cards = %v, want %v", got, want)
	}
	if open.TotalCards != len(open.Cards) || closed.TotalCards != len(closed.Cards) {
		t.Fatalf("total_cards must equal the state-filtered count: open %+v closed %+v", open, closed)
	}
	if open.HasMore || closed.HasMore {
		t.Fatal("has_more must be false without pagination")
	}

	// The two buckets partition the full board exactly once.
	all := boardQueryGet(t, srv, "")
	if all.TotalCards != 7 {
		t.Fatalf("unfiltered total_cards = %d, want 7", all.TotalCards)
	}
	seen := map[int]int{}
	for _, c := range append(append([]boardQueryRespCard{}, open.Cards...), closed.Cards...) {
		key := c.IssueNumber*1000 + c.PRNumber
		seen[key]++
	}
	if len(seen) != 7 {
		t.Fatalf("open+closed partition = %v, want 7 distinct cards", seen)
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("card %d appears %d times across open+closed, want exactly once", k, n)
		}
	}

	// An invalid state behaves as all.
	invalid := boardQueryGet(t, srv, "?state=bogus")
	if len(invalid.Cards) != 7 || invalid.TotalCards != 7 {
		t.Fatalf("state=bogus cards = %d (total %d), want the full board", len(invalid.Cards), invalid.TotalCards)
	}
}

// TestBoardQueryPagination covers limit/offset paging, the total_cards vs
// page-size distinction, the has_more flip, the page cap, and safe
// degradation of negative/out-of-range values.
func TestBoardQueryPagination(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	for i := 1; i <= 5; i++ {
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID: "sess-p" + string(rune('0'+i)), Repo: "o/p",
			SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed,
			UpdatedAt: nowISO(), IssueNumber: 100 + i,
		})
	}
	srv := newQueryTestServer(t, store, nil, nil)

	page1 := boardQueryGet(t, srv, "?limit=2&offset=0")
	if len(page1.Cards) != 2 || page1.TotalCards != 5 || !page1.HasMore {
		t.Fatalf("page1 = %d cards, total %d, has_more %v", len(page1.Cards), page1.TotalCards, page1.HasMore)
	}
	page2 := boardQueryGet(t, srv, "?limit=2&offset=2")
	if len(page2.Cards) != 2 || page2.TotalCards != 5 || !page2.HasMore {
		t.Fatalf("page2 = %d cards, total %d, has_more %v", len(page2.Cards), page2.TotalCards, page2.HasMore)
	}
	page3 := boardQueryGet(t, srv, "?limit=2&offset=4")
	if len(page3.Cards) != 1 || page3.TotalCards != 5 || page3.HasMore {
		t.Fatalf("page3 = %d cards, total %d, has_more %v", len(page3.Cards), page3.TotalCards, page3.HasMore)
	}
	// The three pages cover every card exactly once.
	seen := map[int]int{}
	for _, c := range append(append(append([]boardQueryRespCard{}, page1.Cards...), page2.Cards...), page3.Cards...) {
		seen[c.IssueNumber]++
	}
	if len(seen) != 5 {
		t.Fatalf("pages cover %d distinct cards, want 5: %+v", len(seen), seen)
	}
	for n, c := range seen {
		if c != 1 {
			t.Fatalf("card %d appears %d times across pages, want once", n, c)
		}
	}

	// Out-of-range offset: empty page, not an error.
	beyond := boardQueryGet(t, srv, "?offset=10")
	if len(beyond.Cards) != 0 || beyond.TotalCards != 5 || beyond.HasMore {
		t.Fatalf("offset=10 = %+v, want empty page, total 5, has_more false", beyond)
	}

	// Over-cap limit is clamped to the cap (board has 5 cards, so the full
	// slice comes back and has_more stays false).
	capped := boardQueryGet(t, srv, "?limit=1000")
	if len(capped.Cards) != 5 || capped.TotalCards != 5 || capped.HasMore {
		t.Fatalf("limit=1000 = %d cards, total %d, has_more %v", len(capped.Cards), capped.TotalCards, capped.HasMore)
	}

	// state= filters before pagination: total_cards is the filtered count.
	openOnly := boardQueryGet(t, srv, "?state=open&limit=10")
	if openOnly.TotalCards != 0 || len(openOnly.Cards) != 0 || openOnly.HasMore {
		t.Fatalf("state=open = %+v, want empty", openOnly)
	}
	closedPaged := boardQueryGet(t, srv, "?state=closed&limit=3")
	if len(closedPaged.Cards) != 3 || closedPaged.TotalCards != 5 || !closedPaged.HasMore {
		t.Fatalf("state=closed&limit=3 = %d cards, total %d, has_more %v", len(closedPaged.Cards), closedPaged.TotalCards, closedPaged.HasMore)
	}

	// Negative limit/offset degrade to unset (full remaining slice).
	negative := boardQueryGet(t, srv, "?limit=-1&offset=-2")
	if len(negative.Cards) != 5 || negative.TotalCards != 5 || negative.HasMore {
		t.Fatalf("negative params = %d cards, total %d, has_more %v", len(negative.Cards), negative.TotalCards, negative.HasMore)
	}
}

// TestBoardQueryArchivedOnlyDefault documents the intentional server-side
// divergence from the UI's default views (issue #714): a card whose sessions
// are all archived is NOT hidden by the state buckets — it lands in the
// bucket its issue/PR/session status dictates and counts toward total_cards,
// keeping open+closed an exact partition.
func TestBoardQueryArchivedOnlyDefault(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seed := func(id string, issue, pr int, status sessions.Status, archived bool) {
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID: id, Repo: "o/r", SessionKind: sessions.KindPlanner,
			Status: status, UpdatedAt: nowISO(), IssueNumber: issue, PRNumber: pr,
			Archived: archived,
		})
	}
	// All-archived card on an open issue → state=open by default. The issue
	// object arrives via the per-repo open-issues cache (archived-only cards
	// are skipped by the GitHub poller, so FetchIssue never runs for them).
	seed("sess-a1", 31, 0, sessions.StatusClosed, true)
	seed("sess-a2", 31, 0, sessions.StatusClosed, true)
	// All-archived card with no GitHub objects at all → state=closed by
	// default (no live sessions means the card counts as closed).
	seed("sess-b1", 32, 0, sessions.StatusClosed, true)
	srv := newQueryTestServer(t, store, nil, func(f *fakeBoardFetcher) {
		f.openIssues["o/r"] = []hub.IssueInfo{{Number: 31, State: "open", HTMLURL: "https://example/31"}}
	})

	all := boardQueryGet(t, srv, "")
	if all.TotalCards != 2 {
		t.Fatalf("default total_cards = %d, want 2 (archived-only cards count)", all.TotalCards)
	}
	open := boardQueryGet(t, srv, "?state=open")
	if got, want := boardQueryCardKeys(open.Cards), []int{31}; !equalInts(got, want) {
		t.Fatalf("state=open cards = %v, want %v (all-archived card lands in its status bucket)", got, want)
	}
	closed := boardQueryGet(t, srv, "?state=closed")
	if got, want := boardQueryCardKeys(closed.Cards), []int{32}; !equalInts(got, want) {
		t.Fatalf("state=closed cards = %v, want %v", got, want)
	}
}

// TestBoardQueryIncludeArchivedFalse covers the opt-in include_archived=false
// parameter: archived-only cards drop from cards/total_cards/has_more,
// mixed cards (one live + one archived session) are kept, the state buckets
// still partition the reduced set exactly, and any other value keeps the
// default behavior byte-compatible.
func TestBoardQueryIncludeArchivedFalse(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seed := func(id string, issue, pr int, status sessions.Status, archived bool) {
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID: id, Repo: "o/r", SessionKind: sessions.KindPlanner,
			Status: status, UpdatedAt: nowISO(), IssueNumber: issue, PRNumber: pr,
			Archived: archived,
		})
	}
	// Archived-only, open issue: dropped under include_archived=false.
	seed("sess-a1", 31, 0, sessions.StatusClosed, true)
	seed("sess-a2", 31, 0, sessions.StatusClosed, true)
	// Mixed: one live needs-attention + one archived session → kept (open).
	seed("sess-m1", 41, 0, sessions.StatusNeedsAttention, false)
	seed("sess-m2", 41, 0, sessions.StatusClosed, true)
	// Live closed card: kept (closed).
	seed("sess-c1", 42, 0, sessions.StatusClosed, false)
	srv := newQueryTestServer(t, store, nil, func(f *fakeBoardFetcher) {
		// Card 31 (archived-only) reaches the open bucket via the open-issues
		// cache; the live cards 41/42 poll their issues normally.
		f.openIssues["o/r"] = []hub.IssueInfo{{Number: 31, State: "open", HTMLURL: "https://example/31"}}
		f.issues["o/r#41"] = &hub.IssueInfo{Number: 41, State: "open", HTMLURL: "https://example/41"}
		f.issues["o/r#42"] = &hub.IssueInfo{Number: 42, State: "closed", HTMLURL: "https://example/42"}
	})

	// include_archived=false drops the archived-only card.
	hidden := boardQueryGet(t, srv, "?include_archived=false")
	if got, want := boardQueryCardKeys(hidden.Cards), []int{41, 42}; !equalInts(got, want) {
		t.Fatalf("include_archived=false cards = %v, want %v (mixed card kept)", got, want)
	}
	if hidden.TotalCards != 2 || hidden.HasMore {
		t.Fatalf("include_archived=false total_cards=%d has_more=%v, want 2/false", hidden.TotalCards, hidden.HasMore)
	}

	// Other values keep the default full board (byte-compatible no-params
	// behavior).
	for _, v := range []string{"true", "bogus", "0", ""} {
		resp := boardQueryGet(t, srv, "?include_archived="+v)
		if resp.TotalCards != 3 || len(resp.Cards) != 3 {
			t.Fatalf("include_archived=%q = %d cards, total %d, want the full 3-card board", v, len(resp.Cards), resp.TotalCards)
		}
	}

	// open+closed still partition the reduced set exactly.
	open := boardQueryGet(t, srv, "?include_archived=false&state=open")
	if got, want := boardQueryCardKeys(open.Cards), []int{41}; !equalInts(got, want) {
		t.Fatalf("reduced state=open cards = %v, want %v", got, want)
	}
	if open.TotalCards != 1 {
		t.Fatalf("reduced state=open total_cards = %d, want 1", open.TotalCards)
	}
	closed := boardQueryGet(t, srv, "?include_archived=false&state=closed")
	if got, want := boardQueryCardKeys(closed.Cards), []int{42}; !equalInts(got, want) {
		t.Fatalf("reduced state=closed cards = %v, want %v", got, want)
	}
	if closed.TotalCards != 1 {
		t.Fatalf("reduced state=closed total_cards = %d, want 1", closed.TotalCards)
	}

	// has_more reflects the reduced total_cards.
	paged := boardQueryGet(t, srv, "?include_archived=false&limit=1")
	if len(paged.Cards) != 1 || paged.TotalCards != 2 || !paged.HasMore {
		t.Fatalf("reduced limit=1 = %d cards, total %d, has_more %v, want 1/2/true", len(paged.Cards), paged.TotalCards, paged.HasMore)
	}
	last := boardQueryGet(t, srv, "?include_archived=false&limit=1&offset=1")
	if len(last.Cards) != 1 || last.TotalCards != 2 || last.HasMore {
		t.Fatalf("reduced limit=1&offset=1 = %d cards, total %d, has_more %v, want 1/2/false", len(last.Cards), last.TotalCards, last.HasMore)
	}
	beyond := boardQueryGet(t, srv, "?include_archived=false&offset=5")
	if len(beyond.Cards) != 0 || beyond.TotalCards != 2 || beyond.HasMore {
		t.Fatalf("reduced offset=5 = %+v, want empty page, total 2, has_more false", beyond)
	}
}

// TestBoardQueryNoParams pins the additive contract: without query
// parameters the response is the unchanged full board with
// total_cards == len(cards) and has_more == false, and both fields are
// always serialized.
func TestBoardQueryNoParams(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	for i := 1; i <= 3; i++ {
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID: "sess-n" + string(rune('0'+i)), Repo: "o/n",
			SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed,
			UpdatedAt: nowISO(), IssueNumber: 200 + i,
		})
	}
	srv := newQueryTestServer(t, store, nil, nil)
	resp := boardQueryGet(t, srv, "")
	if len(resp.Cards) != 3 || resp.TotalCards != 3 || resp.HasMore {
		t.Fatalf("no-params board = %d cards, total %d, has_more %v", len(resp.Cards), resp.TotalCards, resp.HasMore)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &probe); err != nil {
		t.Fatal(err)
	}
	if _, ok := probe["total_cards"]; !ok {
		t.Error("total_cards key missing")
	}
	if _, ok := probe["has_more"]; !ok {
		t.Error("has_more key missing")
	}
}
