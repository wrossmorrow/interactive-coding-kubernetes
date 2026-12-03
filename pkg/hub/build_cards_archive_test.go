package hub

import (
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// buildCards must drop archived sessions from mixed cards and drop cards
// whose sessions are all archived (an all-archived card has nothing to anchor).
func TestBuildCardsDropsArchivedSessions(t *testing.T) {
	metas := []sessions.Metadata{
		// Mixed card: one archived, one live — keep it with only the live session.
		{SessionID: "sess-a", Repo: "o/r", IssueNumber: 7, Status: sessions.StatusClosed, Archived: true, UpdatedAt: "2025-01-02T00:00:00Z"},
		{SessionID: "sess-b", Repo: "o/r", IssueNumber: 7, Status: sessions.StatusActive, UpdatedAt: "2025-01-03T00:00:00Z"},
		// All-archived card: dropped entirely.
		{SessionID: "sess-c", Repo: "o/r", IssueNumber: 8, Status: sessions.StatusClosed, Archived: true, UpdatedAt: "2025-01-04T00:00:00Z"},
		{SessionID: "sess-d", Repo: "o/r", IssueNumber: 8, Status: sessions.StatusClosed, Archived: true, UpdatedAt: "2025-01-05T00:00:00Z"},
		// Standalone all-archived card: dropped entirely.
		{SessionID: "sess-e", Repo: "o/r", Status: sessions.StatusClosed, Archived: true, UpdatedAt: "2025-01-06T00:00:00Z"},
	}

	cards := buildCards(metas, nil)
	if len(cards) != 1 {
		t.Fatalf("cards = %d, want 1 (all-archived cards dropped)", len(cards))
	}
	if len(cards[0].sessions) != 1 {
		t.Fatalf("sessions kept = %d, want 1: %v", len(cards[0].sessions), cards[0].sessions)
	}
	if cards[0].sessions[0].SessionID != "sess-b" {
		t.Fatalf("session = %s, want sess-b", cards[0].sessions[0].SessionID)
	}
}
