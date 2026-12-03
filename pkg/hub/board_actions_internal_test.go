package hub

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// When the submitted repo is empty, linkIssueToSession must leave the
// session's stored repo unchanged (issue #97: empty-repo-at-planner-creation
// must be healed by a *corrected* non-empty repo, not by an empty one).
func TestLinkIssueToSessionEmptyRepoLeavesRepoUnchanged(t *testing.T) {
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := sessions.Metadata{
		SessionID:   "sess-empty-repo",
		SessionName: "plan-issue",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "owner/name",
		UpdatedAt:   "2025-01-03T00:00:00Z",
	}
	raw, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(seed.SessionID), raw, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(Config{Store: store})
	srv.linkIssueToSession(context.Background(), seed.SessionID, 7, "")

	got, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(got, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.IssueNumber != 7 {
		t.Fatalf("issue_number = %d, want 7 (metadata=%s)", meta.IssueNumber, got)
	}
	if meta.Repo != "owner/name" {
		t.Fatalf("repo = %q, want %q (empty submitted repo must not clobber)", meta.Repo, "owner/name")
	}
}

// Regression test for issue #97: a session whose repo matches the discovered
// open issue stitches into exactly one card; a stale/typo'd repo yields a
// second card for the same issue number.
func TestBuildCardsSingleCardPerIssueAcrossSessions(t *testing.T) {
	same := []sessions.Metadata{
		{SessionID: "discovered", Repo: "o/r", IssueNumber: 112},
		{SessionID: "planner", Repo: "o/r", IssueNumber: 112},
	}
	if cards := buildCards(same, nil); len(cards) != 1 {
		t.Fatalf("same-repo metas: got %d cards, want 1", len(cards))
	}
	typo := []sessions.Metadata{
		{SessionID: "discovered", Repo: "o/r", IssueNumber: 112},
		{SessionID: "planner", Repo: "o/r-typo", IssueNumber: 112},
	}
	if cards := buildCards(typo, nil); len(cards) != 2 {
		t.Fatalf("typo'd repo metas: got %d cards, want 2", len(cards))
	}
}
