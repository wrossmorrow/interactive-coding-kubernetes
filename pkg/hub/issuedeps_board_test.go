package hub_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestBoardBlockedByCrossReference drives the watcher-level dependency
// cross-reference: a card whose issue body (via IssueInfo.DependsOn) names
// open issues shows them in BoardCard.BlockedBy; closed deps (absent from the
// per-repo open-issue list) clear it; an unknown open-issue list fails open;
// and self-references never block.
func TestBoardBlockedByCrossReference(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 10}
	seedBoardMeta(t, store, meta)
	metas := []sessions.Metadata{meta}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	// Issue #10 depends on #12 and #13.
	fetcher.issues["o/r#10"] = &hub.IssueInfo{Number: 10, Title: "Blocked task", State: "open", DependsOn: []int{12, 13}}
	// Only #12 is open: #13 has already closed.
	fetcher.openIssues["o/r"] = []hub.IssueInfo{
		{Number: 10, State: "open"},
		{Number: 12, State: "open"},
	}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	views := w.BoardCards(metas)
	card := boardCardForIssue(t, views, 10)
	if !reflect.DeepEqual(card.BlockedBy, []int{12}) {
		t.Fatalf("BlockedBy = %v, want [12] (only still-open deps block)", card.BlockedBy)
	}

	// #12 closes (leaves the open-issue list): the block clears on the next sweep.
	fetcher.openIssues["o/r"] = []hub.IssueInfo{{Number: 10, State: "open"}}
	fetcher.tegs["open_issues:o/r"] = "etag-changed" // defeat the 304 so the new list is fetched
	w.PollOnce(context.Background())
	views = w.BoardCards(metas)
	card = boardCardForIssue(t, views, 10)
	if len(card.BlockedBy) != 0 {
		t.Fatalf("BlockedBy = %v, want empty after the dep closed", card.BlockedBy)
	}
}

// TestBoardBlockedByFailOpenOnUnknownList: a card whose repo has no known
// open-issue list never blocks (missing data must not hold /solve back).
func TestBoardBlockedByFailOpenOnUnknownList(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 10}
	seedBoardMeta(t, store, meta)
	metas := []sessions.Metadata{meta}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.issues["o/r#10"] = &hub.IssueInfo{Number: 10, State: "open", DependsOn: []int{12}}
	// No fetcher.openIssues entry: the open-issue list is unknown.

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	views := w.BoardCards(metas)
	card := boardCardForIssue(t, views, 10)
	if len(card.BlockedBy) != 0 {
		t.Fatalf("BlockedBy = %v, want empty when the open-issue list is unknown", card.BlockedBy)
	}
}

// TestBoardBlockedBySelfReferenceNeverBlocks: a self-referencing dependency
// must not hold the card back even while the issue itself is open.
func TestBoardBlockedBySelfReferenceNeverBlocks(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 10}
	seedBoardMeta(t, store, meta)
	metas := []sessions.Metadata{meta}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.issues["o/r#10"] = &hub.IssueInfo{Number: 10, State: "open", DependsOn: []int{10, 0, -3}}
	fetcher.openIssues["o/r"] = []hub.IssueInfo{{Number: 10, State: "open"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	views := w.BoardCards(metas)
	card := boardCardForIssue(t, views, 10)
	if len(card.BlockedBy) != 0 {
		t.Fatalf("BlockedBy = %v, want empty for self/invalid refs", card.BlockedBy)
	}
}

func boardCardForIssue(t *testing.T, views []hub.BoardCard, issueNumber int) hub.BoardCard {
	t.Helper()
	for _, v := range views {
		if v.IssueNumber == issueNumber {
			return v
		}
	}
	t.Fatalf("no card for issue #%d in %+v", issueNumber, views)
	return hub.BoardCard{}
}
