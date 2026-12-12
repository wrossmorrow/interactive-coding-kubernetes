package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// linkIssueToSession records repo-qualified IssueRefs for every submission
// (deduped by repo+number), heals the home repo on the first link only, and
// appends cross-repo issue numbers neither to IssueNumbers nor to
// IssueNumber (issue #399).
func TestLinkIssueToSessionCrossRepoRefs(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := sessions.Metadata{
		SessionID:   "sess-xrepo",
		SessionName: "plan-epic",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "planner/repo",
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
	srv.linkIssueToSession(context.Background(), seed.SessionID, 10, "planner/repo")
	srv.linkIssueToSession(context.Background(), seed.SessionID, 20, "planner/repo")
	srv.linkIssueToSession(context.Background(), seed.SessionID, 305, "other/repo")
	srv.linkIssueToSession(context.Background(), seed.SessionID, 305, "other/repo") // dedup

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(gotBytes, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Repo != "planner/repo" {
		t.Fatalf("Repo = %q, want %q (cross-repo submission must not re-key the session)", meta.Repo, "planner/repo")
	}
	if meta.IssueNumber != 10 {
		t.Fatalf("IssueNumber = %d, want 10 (first submission wins; foreign numbers never overwrite)", meta.IssueNumber)
	}
	if len(meta.IssueNumbers) != 2 || meta.IssueNumbers[0] != 10 || meta.IssueNumbers[1] != 20 {
		t.Fatalf("IssueNumbers = %v, want [10 20] (cross-repo 305 must not pollute the flat list)", meta.IssueNumbers)
	}
	want := []sessions.IssueRef{{Repo: "planner/repo", Number: 10}, {Repo: "planner/repo", Number: 20}, {Repo: "other/repo", Number: 305}}
	if len(meta.IssueRefs) != len(want) {
		t.Fatalf("IssueRefs = %+v, want %+v", meta.IssueRefs, want)
	}
	for i, w := range want {
		if meta.IssueRefs[i] != w {
			t.Fatalf("IssueRefs[%d] = %+v, want %+v", i, meta.IssueRefs[i], w)
		}
	}

	// A subsequent cross-repo submission must not overwrite the healed home
	// repo either.
	srv.linkIssueToSession(context.Background(), seed.SessionID, 306, "yet/other")
	gotBytes, err = store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	meta = sessions.Metadata{}
	if err := json.Unmarshal(gotBytes, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Repo != "planner/repo" {
		t.Fatalf("Repo = %q after second cross-repo link, want %q", meta.Repo, "planner/repo")
	}
	if len(meta.IssueRefs) != 4 || meta.IssueRefs[3] != (sessions.IssueRef{Repo: "yet/other", Number: 306}) {
		t.Fatalf("IssueRefs = %+v, want a fourth entry {yet/other 306}", meta.IssueRefs)
	}
}

// A planner linked pre-#399 via the settings "Link Issue" flow carries a
// bare IssueNumber with no IssueNumbers and no refs. The first board
// submission that appends a ref must also mint the home-repo ref for that
// bare number, or the board's refs-confirmation gate zeroes the IssueNumber
// and the planner silently detaches from its card (review finding, #399).
func TestLinkIssueToSessionMintsHomeRepoRefForBareIssueNumber(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := sessions.Metadata{
		SessionID:   "sess-bare-link",
		SessionName: "plan-epic",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "home/repo",
		IssueNumber: 77,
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
	// First cross-repo submission lands a {other/repo,305} ref on a session
	// whose only issue linkage is the bare, pre-#399 IssueNumber 77.
	srv.linkIssueToSession(context.Background(), seed.SessionID, 305, "other/repo")

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(gotBytes, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.IssueNumber != 77 {
		t.Fatalf("IssueNumber = %d, want 77 (a cross-repo submission must not touch the bare number)", meta.IssueNumber)
	}
	hasSubmitted := false
	hasHomeRef := false
	for _, ref := range meta.IssueRefs {
		if ref == (sessions.IssueRef{Repo: "other/repo", Number: 305}) {
			hasSubmitted = true
		}
		if ref.Number == 77 && strings.EqualFold(strings.TrimSpace(ref.Repo), "home/repo") {
			hasHomeRef = true
		}
	}
	if !hasSubmitted {
		t.Fatalf("IssueRefs = %+v, want the submitted {other/repo 305} ref", meta.IssueRefs)
	}
	if !hasHomeRef {
		t.Fatalf("IssueRefs = %+v, want a minted {home/repo 77} ref confirming the bare pre-#399 IssueNumber", meta.IssueRefs)
	}

	// A second submission must not duplicate the minted home-repo ref.
	srv.linkIssueToSession(context.Background(), seed.SessionID, 306, "yet/other")
	gotBytes, err = store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	meta = sessions.Metadata{}
	if err := json.Unmarshal(gotBytes, &meta); err != nil {
		t.Fatal(err)
	}
	homeRefCount := 0
	for _, ref := range meta.IssueRefs {
		if ref.Number == 77 && strings.EqualFold(strings.TrimSpace(ref.Repo), "home/repo") {
			homeRefCount++
		}
	}
	if homeRefCount != 1 {
		t.Fatalf("home-repo refs = %d (%+v), want exactly 1 after a second submission", homeRefCount, meta.IssueRefs)
	}
}

// linkIssueToSession heals a typo'd/stale repo on the FIRST link even for a
// session with no prior links, and the first submission still lands in the
// legacy IssueNumbers list (the heal runs before the legacy gate).
func TestLinkIssueToSessionFirstLinkHealsRepoAndAppends(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := sessions.Metadata{
		SessionID:   "sess-typo-first",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "ownr/nmae",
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
	srv.linkIssueToSession(context.Background(), seed.SessionID, 42, "owner/name")

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(gotBytes, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Repo != "owner/name" {
		t.Fatalf("Repo = %q, want %q (first submission must heal the typo'd seed)", meta.Repo, "owner/name")
	}
	if meta.IssueNumber != 42 || len(meta.IssueNumbers) != 1 || meta.IssueNumbers[0] != 42 {
		t.Fatalf("IssueNumber = %d, IssueNumbers = %v, want 42 and [42]", meta.IssueNumber, meta.IssueNumbers)
	}
	if len(meta.IssueRefs) != 1 || meta.IssueRefs[0] != (sessions.IssueRef{Repo: "owner/name", Number: 42}) {
		t.Fatalf("IssueRefs = %+v, want [{owner/name 42}]", meta.IssueRefs)
	}
}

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

func countSessions(c *taskCard, id string) int {
	n := 0
	for _, s := range c.sessions {
		if s.SessionID == id {
			n++
		}
	}
	return n
}

// buildCards fans a planner's repo-qualified IssueRefs out onto each ref's
// OWN repo's card (issue #399): a cross-repo draft never creates a phantom
// card on the wrong repo.
func TestBuildCardsPlannerIssueRefsFanOutPerRepo(t *testing.T) {
	t.Parallel()
	planner := sessions.Metadata{
		SessionID:   "planner-refs",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "o/a",
		IssueNumber: 1,
		IssueRefs: []sessions.IssueRef{
			{Repo: "o/a", Number: 1},
			{Repo: "o/b", Number: 305},
		},
		UpdatedAt: "2025-01-03T00:00:00Z",
	}
	worker := sessions.Metadata{
		SessionID:   "worker-1",
		Repo:        "o/a",
		IssueNumber: 1,
		Status:      sessions.StatusActive,
		UpdatedAt:   "2025-01-03T00:00:00Z",
	}
	cards := buildCards([]sessions.Metadata{planner, worker}, nil)
	if len(cards) != 2 {
		t.Fatalf("cards = %d, want 2 (o/a|1 and o/b|305 only): %v", len(cards), cardKeys(cards))
	}
	byKey := map[string]*taskCard{}
	for _, c := range cards {
		byKey[fmt.Sprintf("%s|%d", c.repo, c.issueNumber)] = c
	}
	a1 := byKey["o/a|1"]
	b305 := byKey["o/b|305"]
	if a1 == nil || b305 == nil {
		t.Fatalf("expected cards o/a|1 and o/b|305, got %v", cardKeys(cards))
	}
	if _, phantom := byKey["o/b|1"]; phantom {
		t.Fatal("phantom card o/b|1 synthesized on the cross-repo side")
	}
	if countSessions(a1, "planner-refs") != 1 || !hasSession(a1, "worker-1") {
		t.Fatalf("o/a|1 sessions = %v, want planner-refs once + worker-1", sessionIDs(a1))
	}
	if countSessions(b305, "planner-refs") != 1 || countSessions(b305, "worker-1") != 0 {
		t.Fatalf("o/b|305 sessions = %v, want planner-refs exactly once", sessionIDs(b305))
	}
}

// buildCards keeps the legacy IssueNumbers fan-out (paired with the session's
// home repo) for pre-IssueRefs planner sessions, and dedupes cleanly when the
// same (repo, number) pair appears in both lists (issue #399).
func TestBuildCardsPlannerLegacyFallbackAndDedup(t *testing.T) {
	t.Parallel()
	legacy := sessions.Metadata{
		SessionID:    "planner-legacy",
		SessionKind:  sessions.KindPlanner,
		Status:       sessions.StatusActive,
		Repo:         "o/r",
		IssueNumber:  51,
		IssueNumbers: []int{51, 52},
		UpdatedAt:    "2025-01-03T00:00:00Z",
	}
	legacyCards := buildCards([]sessions.Metadata{legacy}, nil)
	if len(legacyCards) != 2 {
		t.Fatalf("legacy cards = %d, want 2 (o/r|51, o/r|52): %v", len(legacyCards), cardKeys(legacyCards))
	}
	for _, c := range legacyCards {
		if countSessions(c, "planner-legacy") != 1 {
			t.Fatalf("card %s sessions = %v, want planner-legacy attached exactly once", fmt.Sprintf("%s|%d", c.repo, c.issueNumber), sessionIDs(c))
		}
	}

	dup := sessions.Metadata{
		SessionID:    "planner-dup",
		SessionKind:  sessions.KindPlanner,
		Status:       sessions.StatusActive,
		Repo:         "o/r",
		IssueNumber:  51,
		IssueNumbers: []int{51, 52, 53},
		IssueRefs: []sessions.IssueRef{
			{Repo: "o/r", Number: 51},
			{Repo: "o/r", Number: 52},
		},
		UpdatedAt: "2025-01-03T00:00:00Z",
	}
	dupCards := buildCards([]sessions.Metadata{dup}, nil)
	if len(dupCards) != 3 {
		t.Fatalf("dedup cards = %d, want 3 (o/r|51, o/r|52, o/r|53): %v", len(dupCards), cardKeys(dupCards))
	}
	for _, c := range dupCards {
		if countSessions(c, "planner-dup") != 1 {
			t.Fatalf("card %s sessions = %v, want planner-dup attached exactly once", fmt.Sprintf("%s|%d", c.repo, c.issueNumber), sessionIDs(c))
		}
	}
}

// A planner whose manually linked issue was recorded as a home-repo
// IssueRef by the settings link path (see TestIssueLinkSettingsRecordsHome-
// RepoIssueRef) keeps its attachment to that issue's card: the phase-1
// refs-confirmation gate confirms the number and the refs fan-out covers it
// (issue #399 review follow-up).
func TestBuildCardsPlannerManualLinkRefConfirmsCard(t *testing.T) {
	t.Parallel()
	planner := sessions.Metadata{
		SessionID:   "planner-manual",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "o/a",
		IssueNumber: 74,
		IssueRefs: []sessions.IssueRef{
			{Repo: "o/b", Number: 305}, // cross-repo draft submitted through the board
			{Repo: "o/a", Number: 74},  // home-repo ref recorded by the settings link path
		},
		UpdatedAt: "2025-01-03T00:00:00Z",
	}
	cards := buildCards([]sessions.Metadata{planner}, nil)
	if len(cards) != 2 {
		t.Fatalf("cards = %d, want 2 (o/a|74 and o/b|305): %v", len(cards), cardKeys(cards))
	}
	byKey := map[string]*taskCard{}
	for _, c := range cards {
		byKey[fmt.Sprintf("%s|%d", c.repo, c.issueNumber)] = c
	}
	a74 := byKey["o/a|74"]
	if a74 == nil || countSessions(a74, "planner-manual") != 1 {
		t.Fatalf("o/a|74 sessions = %v, want planner-manual attached once", sessionIDs(a74))
	}
	if b305 := byKey["o/b|305"]; b305 == nil || countSessions(b305, "planner-manual") != 1 {
		t.Fatalf("o/b|305 sessions = %v, want planner-manual attached once", sessionIDs(b305))
	}
}

// TestBuildCardsPlannerUntrimmedRepoConfirmedByRef verifies that a planner
// storing stray whitespace on m.Repo (e.g. "o/a " from create/archive) is
// still confirmed by its matching trimmed IssueRef and attached to its home
// card rather than silently detached (PR #400 review).
func TestBuildCardsPlannerUntrimmedRepoConfirmedByRef(t *testing.T) {
	t.Parallel()
	planner := sessions.Metadata{
		SessionID:   "planner-ws",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "o/a ",
		IssueNumber: 51,
		PRNumber:    88,
		IssueRefs:   []sessions.IssueRef{{Repo: "o/a", Number: 51}},
		UpdatedAt:   "2025-01-03T00:00:00Z",
	}
	worker := sessions.Metadata{
		SessionID:   "worker-trimmed",
		SessionKind: sessions.KindWriteBranch,
		Status:      sessions.StatusClosed,
		Repo:        "o/a",
		IssueNumber: 51,
		UpdatedAt:   "2025-01-03T00:01:00Z",
	}
	cards := buildCards([]sessions.Metadata{planner, worker}, nil)
	if len(cards) != 1 {
		t.Fatalf("cards = %d (%v), want single merged card o/a|51", len(cards), cardKeys(cards))
	}
	c := cards[0]
	if c.repo != "o/a" || c.issueNumber != 51 || c.prNumber != 88 || countSessions(c, "planner-ws") != 1 || countSessions(c, "worker-trimmed") != 1 {
		t.Fatalf("card = %+v (sessions=%v), want single card o/a|51 pr=88 with planner-ws and worker-trimmed", c, sessionIDs(c))
	}
}

func cardKeys(cards []*taskCard) []string {
	out := []string{}
	for _, c := range cards {
		out = append(out, fmt.Sprintf("%s|%d", c.repo, c.issueNumber))
	}
	return out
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
