package hub

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// buildCards keeps archived sessions in the payload so the UI's archived
// filter and Unarchive button can find them; the default view hides them
// client-side. Stats exclude archived sessions so the default board view is
// unchanged.
func TestBuildCardsKeepsArchivedSessions(t *testing.T) {
	t.Parallel()
	metas := []sessions.Metadata{
		// Mixed card: one archived, one live — both kept.
		{SessionID: "sess-a", Repo: "o/r", IssueNumber: 7, Status: sessions.StatusClosed, Archived: true, UpdatedAt: "2025-01-02T00:00:00Z", ToolCalls: 5},
		{SessionID: "sess-b", Repo: "o/r", IssueNumber: 7, Status: sessions.StatusActive, UpdatedAt: "2025-01-03T00:00:00Z", ToolCalls: 3},
		// All-archived card: kept — the UI hides it by default.
		{SessionID: "sess-c", Repo: "o/r", IssueNumber: 8, Status: sessions.StatusClosed, Archived: true, UpdatedAt: "2025-01-04T00:00:00Z", ToolCalls: 2},
		{SessionID: "sess-d", Repo: "o/r", IssueNumber: 8, Status: sessions.StatusClosed, Archived: true, UpdatedAt: "2025-01-05T00:00:00Z", ToolCalls: 4},
		// Standalone all-archived card: kept.
		{SessionID: "sess-e", Repo: "o/r", Status: sessions.StatusClosed, Archived: true, UpdatedAt: "2025-01-06T00:00:00Z", ToolCalls: 9},
	}

	cards := buildCards(metas, nil)
	if len(cards) != 3 {
		t.Fatalf("cards = %d, want 3 (archived cards kept)", len(cards))
	}
	byID := map[string]*taskCard{}
	for _, c := range cards {
		for _, s := range c.sessions {
			byID[s.SessionID] = c
		}
	}
	for _, id := range []string{"sess-a", "sess-b", "sess-c", "sess-d", "sess-e"} {
		if _, ok := byID[id]; !ok {
			t.Fatalf("session %s missing from payload", id)
		}
	}

	// boardViewFromCards renders the same sessions and computes stats over
	// live sessions only.
	board := boardViewFromCards(cards)
	if len(board) != 3 {
		t.Fatalf("board cards = %d, want 3", len(board))
	}
	for _, bc := range board {
		var live []sessions.Metadata
		for _, s := range bc.Sessions {
			if !s.Archived {
				live = append(live, s)
			}
		}
		want := buildStats(live)
		if bc.Stats.ToolCalls != want.ToolCalls || bc.Stats.Wakeups != want.Wakeups || bc.Stats.ReviewSessions != want.ReviewSessions || bc.Stats.FixSessions != want.FixSessions {
			t.Fatalf("stats %+v do not match live-only rollup %+v", bc.Stats, want)
		}
		if len(live) == 0 {
			if bc.Stats.ToolCalls != 0 {
				t.Fatalf("all-archived card stats = %+v, want zero tool calls", bc.Stats)
			}
		}
	}

	// Mixed card keeps both sessions and only counts the live one.
	for _, bc := range board {
		if bc.IssueNumber == 7 {
			if len(bc.Sessions) != 2 {
				t.Fatalf("mixed card sessions = %d, want 2", len(bc.Sessions))
			}
			if bc.Stats.ToolCalls != 3 {
				t.Fatalf("mixed card tool calls = %d, want 3 (live-only)", bc.Stats.ToolCalls)
			}
		}
	}
}

// cardLive and boardCardUpdatedAt must ignore archived sessions so an
// archived live/needs-attention session cannot mark a card live or inflate
// its updated timestamp, matching the live-only view.
func TestBoardSortAndTimestampIgnoreArchived(t *testing.T) {
	t.Parallel()
	// Card with only an archived active session: not live, and falls back to
	// the issue timestamp for sorting.
	archivedOnly := BoardCard{
		Repo:        "o/r",
		IssueNumber: 1,
		Sessions: []sessions.Metadata{
			{SessionID: "sess-arch", Status: sessions.StatusActive, Archived: true, UpdatedAt: "2026-08-09T00:00:00Z"},
		},
		Issue: &BoardIssue{Number: 1, UpdatedAt: "2026-08-01T00:00:00Z"},
	}
	if cardLive(archivedOnly) {
		t.Fatal("archived active-only card must not be live")
	}
	if got := boardCardUpdatedAt(archivedOnly); got != "2026-08-01T00:00:00Z" {
		t.Fatalf("archived-only card updated_at = %q, want issue fallback 2026-08-01T00:00:00Z", got)
	}

	// Mixed card: archived update must not win the timestamp; live sessions
	// only.
	mixed := BoardCard{
		Repo:        "o/r",
		IssueNumber: 2,
		Sessions: []sessions.Metadata{
			{SessionID: "sess-arch2", Status: sessions.StatusActive, Archived: true, UpdatedAt: "2026-08-10T00:00:00Z"},
			{SessionID: "sess-live2", Status: sessions.StatusPaused, UpdatedAt: "2026-08-02T00:00:00Z"},
		},
		Issue: &BoardIssue{Number: 2, UpdatedAt: "2026-08-01T00:00:00Z"},
	}
	if cardLive(mixed) {
		t.Fatal("mixed card with only paused live session must not be live")
	}
	if got := boardCardUpdatedAt(mixed); got != "2026-08-02T00:00:00Z" {
		t.Fatalf("mixed card updated_at = %q, want live session 2026-08-02T00:00:00Z", got)
	}

	// sortBoardCards: the mixed (paused, older) card must not sort above a
	// genuinely live card, and the archived-only card must not sort as live.
	live := BoardCard{
		Repo:        "o/r",
		IssueNumber: 3,
		Sessions: []sessions.Metadata{
			{SessionID: "sess-live3", Status: sessions.StatusActive, UpdatedAt: "2026-08-01T00:00:00Z"},
		},
	}
	cards := []BoardCard{archivedOnly, mixed, live}
	sortBoardCards(cards)
	if cards[0].IssueNumber != 3 {
		t.Fatalf("cards[0] = issue %d, want live card issue 3", cards[0].IssueNumber)
	}
	if cards[1].IssueNumber != 2 {
		t.Fatalf("cards[1] = issue %d, want mixed card issue 2", cards[1].IssueNumber)
	}
	if cards[2].IssueNumber != 1 {
		t.Fatalf("cards[2] = issue %d, want archived-only card issue 1", cards[2].IssueNumber)
	}
}

// Two cards with identical live-tier and timestamp in the same repo order by
// issue number; the issue-less card sorts last.
func TestBoardSortTiebreakerByIssueNumber(t *testing.T) {
	t.Parallel()
	mk := func(issue int, ids ...string) BoardCard {
		c := BoardCard{Repo: "o/r", IssueNumber: issue}
		for _, id := range ids {
			c.Sessions = append(c.Sessions, sessions.Metadata{SessionID: id, Status: sessions.StatusPaused, UpdatedAt: "2026-08-01T00:00:00Z"})
		}
		return c
	}
	cards := []BoardCard{
		mk(0, "sess-b"),
		mk(5, "sess-a"),
		mk(2, "sess-c"),
		mk(9, "sess-d"),
	}
	sortBoardCards(cards)
	got := []int{cards[0].IssueNumber, cards[1].IssueNumber, cards[2].IssueNumber, cards[3].IssueNumber}
	want := []int{2, 5, 9, 0}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}
}

// Issue-less cards tiebreak by PR number (PR-less last), then by session IDs.
func TestBoardSortIssuelessTiebreakByPRThenSessionIDs(t *testing.T) {
	t.Parallel()
	mk := func(pr int, ids ...string) BoardCard {
		c := BoardCard{Repo: "o/r", PRNumber: pr}
		for _, id := range ids {
			c.Sessions = append(c.Sessions, sessions.Metadata{SessionID: id, Status: sessions.StatusPaused, UpdatedAt: "2026-08-01T00:00:00Z"})
		}
		return c
	}
	cards := []BoardCard{
		mk(7, "sess-b"),
		mk(0, "sess-z"),
		mk(3, "sess-c"),
		mk(0, "sess-a"),
		mk(0, "sess-m", "sess-a"), // sorted non-archived IDs: sess-a\x00sess-m
	}
	sortBoardCards(cards)
	// PR numbers ascending (present before absent): PR 3, PR 7, then the
	// PR-less cards ordered by session IDs (sess-a, sess-a+sess-m, sess-z).
	if cards[0].PRNumber != 3 {
		t.Fatalf("cards[0].PRNumber = %d, want 3", cards[0].PRNumber)
	}
	if cards[1].PRNumber != 7 {
		t.Fatalf("cards[1].PRNumber = %d, want 7", cards[1].PRNumber)
	}
	if cards[2].PRNumber != 0 || cards[3].PRNumber != 0 || cards[4].PRNumber != 0 {
		t.Fatalf("cards[2:].PRNumber = %d, %d, %d, want 0s", cards[2].PRNumber, cards[3].PRNumber, cards[4].PRNumber)
	}
	if got := cardSessionIDsKey(cards[2]); got != "sess-a" {
		t.Fatalf("cards[2] session-IDs key = %q, want sess-a", got)
	}
	if got := cardSessionIDsKey(cards[3]); got != "sess-a\x00sess-m" {
		t.Fatalf("cards[3] session-IDs key = %q, want sess-a\x00sess-m", got)
	}
	if got := cardSessionIDsKey(cards[4]); got != "sess-z" {
		t.Fatalf("cards[4] session-IDs key = %q, want sess-z", got)
	}
}

// Archived sessions count toward the session-ID tiebreaker, but the live
// session still wins the ordering when it is the smaller ID.
func TestBoardSortIncludesArchivedSessionsInTiebreak(t *testing.T) {
	t.Parallel()
	liveKey := BoardCard{
		Repo: "o/r", IssueNumber: 1,
		Sessions: []sessions.Metadata{
			{SessionID: "aaa-live", Status: sessions.StatusPaused, UpdatedAt: "2026-08-01T00:00:00Z"},
		},
	}
	// Same timestamp/issue/repo; the mixed card's key includes the archived
	// zzz alongside the live bbb, but aaa-live still sorts first.
	mixedKey := BoardCard{
		Repo: "o/r", IssueNumber: 1,
		Sessions: []sessions.Metadata{
			{SessionID: "zzz-archived", Status: sessions.StatusPaused, Archived: true, UpdatedAt: "2026-08-01T00:00:00Z"},
			{SessionID: "bbb-live", Status: sessions.StatusPaused, UpdatedAt: "2026-08-01T00:00:00Z"},
		},
	}
	if got := cardSessionIDsKey(mixedKey); got != "bbb-live\x00zzz-archived" {
		t.Fatalf("mixed card session-IDs key = %q, want bbb-live\x00zzz-archived", got)
	}
	cards := []BoardCard{mixedKey, liveKey}
	sortBoardCards(cards)
	if got := cards[0].Sessions[len(cards[0].Sessions)-1].SessionID; got != "aaa-live" {
		t.Fatalf("first card session = %s, want aaa-live", got)
	}
}

// Standalone cards whose sole sessions are all archived would tie on every
// earlier key; they are still ordered by the archived session IDs so the
// total-order invariant holds.
func TestBoardSortStandaloneArchivedCardsOrderedByArchivedIDs(t *testing.T) {
	t.Parallel()
	mk := func(id string) BoardCard {
		return BoardCard{
			Repo: "o/r",
			Sessions: []sessions.Metadata{
				{SessionID: id, Status: sessions.StatusClosed, Archived: true, UpdatedAt: "2026-08-01T00:00:00Z"},
			},
		}
	}
	cards := []BoardCard{mk("sess-b"), mk("sess-c"), mk("sess-a")}
	sortBoardCards(cards)
	got := []string{cards[0].Sessions[0].SessionID, cards[1].Sessions[0].SessionID, cards[2].Sessions[0].SessionID}
	want := []string{"sess-a", "sess-b", "sess-c"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}
}

// Identical live-tier + timestamp cards across repos order by repo, then no
// further instability (total order). Shuffling the input must never change
// the output sequence.
func TestBoardSortDeterministicAcrossShuffles(t *testing.T) {
	t.Parallel()
	base := []BoardCard{}
	for i := 0; i < 12; i++ {
		repo := "o/r"
		if i%2 == 1 {
			repo = "o/q"
		}
		c := BoardCard{
			Repo:        repo,
			IssueNumber: i % 4, // 0 => standalone
			PRNumber:    i % 3,
			Sessions: []sessions.Metadata{
				{SessionID: fmt.Sprintf("sess-%02d", i), Status: sessions.StatusPaused, UpdatedAt: "2026-08-01T00:00:00Z"},
			},
		}
		if i%2 == 0 {
			// Archived session must not affect the key.
			c.Sessions = append(c.Sessions, sessions.Metadata{SessionID: "sess-archived", Archived: true, UpdatedAt: "2026-08-09T00:00:00Z"})
		}
		base = append(base, c)
	}
	signature := func(cards []BoardCard) string {
		var b strings.Builder
		for _, c := range cards {
			fmt.Fprintf(&b, "%s|%d|%d|%s|", c.Repo, c.IssueNumber, c.PRNumber, cardSessionIDsKey(c))
		}
		return b.String()
	}
	// Seed one canonical order.
	canonical := make([]BoardCard, len(base))
	copy(canonical, base)
	sortBoardCards(canonical)
	want := signature(canonical)

	rng := rand.New(rand.NewSource(1))
	for trial := 0; trial < 100; trial++ {
		shuffled := make([]BoardCard, len(base))
		copy(shuffled, base)
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		sortBoardCards(shuffled)
		if got := signature(shuffled); got != want {
			t.Fatalf("trial %d: order = %q, want %q", trial, got, want)
		}
	}
}

// boardCardUpdatedAt falls back to the issue timestamp only when no
// non-archived session has updated_at/started_at, and that fallback still
// flows through the tiebreakers.
func TestBoardCardUpdatedAtIssueFallback(t *testing.T) {
	t.Parallel()
	// Started_at-only session still wins over the issue fallback.
	startedOnly := BoardCard{
		Repo:  "o/r",
		Issue: &BoardIssue{Number: 1, UpdatedAt: "2026-08-01T00:00:00Z"},
		Sessions: []sessions.Metadata{
			{SessionID: "sess-s", Status: sessions.StatusPaused, StartedAt: "2026-08-02T00:00:00Z"},
		},
	}
	if got := boardCardUpdatedAt(startedOnly); got != "2026-08-02T00:00:00Z" {
		t.Fatalf("started_at-only card updated_at = %q, want started_at", got)
	}

	// No non-archived session; archived session ignored → issue fallback.
	fallback := BoardCard{
		Repo:  "o/r",
		Issue: &BoardIssue{Number: 2, UpdatedAt: "2026-08-01T00:00:00Z"},
		Sessions: []sessions.Metadata{
			{SessionID: "sess-a", Status: sessions.StatusActive, Archived: true, UpdatedAt: "2026-08-09T00:00:00Z"},
		},
	}
	if got := boardCardUpdatedAt(fallback); got != "2026-08-01T00:00:00Z" {
		t.Fatalf("fallback card updated_at = %q, want issue updated_at", got)
	}

	// Two session-less cards sharing a repo order by issue number (fallback
	// is equal at "2026-08-01T00:00:00Z"; issue# breaks the tie).
	cards := []BoardCard{
		{Repo: "o/r", IssueNumber: 8, Issue: &BoardIssue{Number: 8, UpdatedAt: "2026-08-01T00:00:00Z"}},
		{Repo: "o/r", IssueNumber: 3, Issue: &BoardIssue{Number: 3, UpdatedAt: "2026-08-01T00:00:00Z"}},
	}
	sortBoardCards(cards)
	if cards[0].IssueNumber != 3 || cards[1].IssueNumber != 8 {
		t.Fatalf("issue fallback order = %d, %d; want 3, 8", cards[0].IssueNumber, cards[1].IssueNumber)
	}
}
