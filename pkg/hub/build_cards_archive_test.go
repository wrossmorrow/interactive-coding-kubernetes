package hub

import (
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// buildCards keeps archived sessions in the payload so the UI's archived
// filter and Unarchive button can find them; the default view hides them
// client-side. Stats exclude archived sessions so the default board view is
// unchanged.
func TestBuildCardsKeepsArchivedSessions(t *testing.T) {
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
