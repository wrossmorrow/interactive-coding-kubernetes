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
	t.Parallel()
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
	t.Parallel()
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

// linkIssueToSession: first submission sets IssueNumber and appends to
// IssueNumbers; later submissions append only, never touching IssueNumber.
func TestLinkIssueToSessionAppendsIssueNumbers(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := sessions.Metadata{
		SessionID:   "sess-fanout",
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
	srv.linkIssueToSession(context.Background(), seed.SessionID, 51, "owner/name")
	srv.linkIssueToSession(context.Background(), seed.SessionID, 52, "owner/name")
	srv.linkIssueToSession(context.Background(), seed.SessionID, 53, "owner/name")

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(gotBytes, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.IssueNumber != 51 {
		t.Fatalf("IssueNumber = %d, want 51 (first submission wins)", meta.IssueNumber)
	}
	if len(meta.IssueNumbers) != 3 || meta.IssueNumbers[0] != 51 || meta.IssueNumbers[1] != 52 || meta.IssueNumbers[2] != 53 {
		t.Fatalf("IssueNumbers = %v, want [51 52 53]", meta.IssueNumbers)
	}
}

// buildCards attaches the planner session to every card whose issue is in its
// IssueNumbers — and only those.
func TestBuildCardsAttachesPlannerSessionToEveryDerivedCard(t *testing.T) {
	t.Parallel()
	planner := sessions.Metadata{
		SessionID:    "planner-1",
		SessionKind:  sessions.KindPlanner,
		Status:       sessions.StatusActive,
		Repo:         "o/r",
		IssueNumber:  51,
		IssueNumbers: []int{51, 52, 53},
		UpdatedAt:    "2025-01-03T00:00:00Z",
	}
	worker := sessions.Metadata{
		SessionID:   "worker-51",
		Repo:        "o/r",
		IssueNumber: 51,
		Status:      sessions.StatusActive,
		UpdatedAt:   "2025-01-03T00:00:00Z",
	}
	other := sessions.Metadata{
		SessionID:   "other-54",
		Repo:        "o/r",
		IssueNumber: 54,
		Status:      sessions.StatusActive,
		UpdatedAt:   "2025-01-03T00:00:00Z",
	}
	cards := buildCards([]sessions.Metadata{planner, worker, other}, nil)
	if len(cards) != 4 {
		t.Fatalf("cards = %d, want 4 (issues 51,52,53,54): %+v", len(cards), cards)
	}
	byIssue := map[int]*taskCard{}
	for _, c := range cards {
		if c.issueNumber > 0 {
			byIssue[c.issueNumber] = c
		}
	}
	for _, nn := range []int{51, 52, 53} {
		c := byIssue[nn]
		if c == nil {
			t.Fatalf("card for issue %d missing (cards=%d)", nn, len(cards))
		}
		has := false
		for _, s := range c.sessions {
			if s.SessionID == "planner-1" {
				has = true
				break
			}
		}
		if !has {
			t.Fatalf("card issue %d sessions = %v, want planner-1 attached", nn, sessionIDs(c))
		}
	}
	if !hasSession(byIssue[51], "worker-51") {
		t.Fatalf("card issue 51 missing real worker session: %v", sessionIDs(byIssue[51]))
	}
	if hasSession(byIssue[52], "worker-51") {
		t.Fatal("worker-51 leaked into card issue 52")
	}
	if hasSession(byIssue[53], "other-54") {
		t.Fatal("other-54 leaked into card issue 53")
	}
	if !hasSession(byIssue[51], "worker-51") {
		t.Fatal("card issue 51 missing worker-51")
	}
	if hasSession(byIssue[54], "planner-1") {
		t.Fatal("planner-1 attached to unrelated card issue 54")
	}
}

func hasSession(c *taskCard, id string) bool {
	for _, s := range c.sessions {
		if s.SessionID == id {
			return true
		}
	}
	return false
}

func sessionIDs(c *taskCard) []string {
	out := []string{}
	for _, s := range c.sessions {
		out = append(out, s.SessionID)
	}
	return out
}

// BoardPR.Reviews exposes the cached review bodies on open and merged PRs
// alike (issue #285), not just the derived ReviewState string.
func TestBoardViewExposesReviewsForOpenAndMergedPRs(t *testing.T) {
	t.Parallel()
	reviews := []PullReview{{ID: 1, State: "APPROVED", Body: "lgtm"}}

	open := &taskCard{repo: "o/r", prNumber: 3, pr: &PullInfo{Number: 3, State: "open", Title: "t"}, prReviews: reviews}
	merged := &taskCard{repo: "o/r", prNumber: 4, pr: &PullInfo{Number: 4, State: "closed", Merged: true, Title: "t"}, prReviews: reviews}
	cards := boardViewFromCards([]*taskCard{open, merged})
	if len(cards) != 2 {
		t.Fatalf("expected 2 cards, got %d", len(cards))
	}
	for _, card := range cards {
		if card.PR == nil {
			t.Fatal("expected a PR on both cards")
		}
		if len(card.PR.Reviews) != 1 || card.PR.Reviews[0].Body != "lgtm" {
			t.Fatalf("card %d: reviews not exposed: %+v", card.PR.Number, card.PR.Reviews)
		}
	}
	if cards[0].PR.ReviewState == "" {
		t.Fatalf("open PR should still derive a review state: %+v", cards[0].PR)
	}
	if cards[1].PR.ReviewState != "" {
		t.Fatalf("merged PR should not carry a review state: %+v", cards[1].PR)
	}
}
