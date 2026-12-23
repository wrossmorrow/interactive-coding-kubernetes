package hub

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestBoardPolicyBlockedLabelsChip pins the issue #904 BoardPolicy
// exposure: the board build path stamps the first policy block-label hit
// (same policyBlockLabelHit predicate automergeVerdict uses for its
// "block label: <name>" reason) so the Factory chip agrees with the Slack
// lifecycle verdict, and the key stays out of the serialized shape when no
// block label is present.
func TestBoardPolicyBlockedLabelsChip(t *testing.T) {
	t.Parallel()

	policy := &AutomergePolicy{
		MaxChangedFiles: intPtrTest(10),
		MaxChangedLines: intPtrTest(5000),
		BlockLabels:     []string{"needs-human", "skip-automerge"},
	}

	// A PR carrying a block label (matched case-insensitively) while
	// otherwise within policy: the chip must flip to "no auto-merge".
	labeled := &PullInfo{
		Number: 52, Title: "Blocked PR", State: "open",
		HTMLURL:      "https://github.com/o/r/pull/52",
		Labels:       []string{"Needs-Human"},
		ChangedFiles: 2, Additions: 10, Deletions: 1,
	}
	cards := boardViewFromCards([]*taskCard{{
		repo:     "o/r",
		prNumber: 52,
		pr:       labeled,
		prFiles:  []PullFileDetail{{Filename: "a.go", Additions: 10, Deletions: 1}},
		policy:   policy,
	}})
	if len(cards) != 1 || cards[0].Policy == nil {
		t.Fatalf("cards = %+v, want one card with a policy", cards)
	}
	if got := cards[0].Policy.BlockedLabels; len(got) != 1 || got[0] != "needs-human" {
		t.Fatalf("Policy.BlockedLabels = %v, want [needs-human] (first policy hit)", got)
	}
	if !cards[0].Policy.WithinFiles || !cards[0].Policy.WithinLines {
		t.Fatal("caps should be within policy for this PR")
	}
	b, err := json.Marshal(cards[0].Policy)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(b), `"blocked_labels":["needs-human"]`) {
		t.Fatalf("BoardPolicy JSON = %s, want blocked_labels serialized when set", b)
	}

	// First-hit parity with automergeVerdict: the verdict reports the
	// first BlockLabels entry present on the PR, not all of them.
	clean := &PullInfo{
		Number: 53, Title: "Clean PR", State: "open",
		HTMLURL:      "https://github.com/o/r/pull/53",
		Labels:       []string{"skip-automerge"},
		ChangedFiles: 2, Additions: 10, Deletions: 1,
	}
	cleanCards := boardViewFromCards([]*taskCard{{
		repo:     "o/r",
		prNumber: 53,
		pr:       clean,
		prFiles:  []PullFileDetail{{Filename: "a.go", Additions: 10, Deletions: 1}},
		policy:   policy,
	}})
	if got := cleanCards[0].Policy.BlockedLabels; len(got) != 1 || got[0] != "skip-automerge" {
		t.Fatalf("Policy.BlockedLabels = %v, want [skip-automerge]", got)
	}

	// Legacy behavior: a policy without block labels and a PR without any
	// block label omit the key entirely, so unchanged cards look exactly
	// like they do today.
	none := boardViewFromCards([]*taskCard{{
		repo:     "o/r",
		prNumber: 54,
		pr: &PullInfo{
			Number: 54, Title: "Legacy PR", State: "open",
			HTMLURL:      "https://github.com/o/r/pull/54",
			Labels:       []string{"automerge"},
			ChangedFiles: 2, Additions: 10, Deletions: 1,
		},
		prFiles: []PullFileDetail{{Filename: "a.go", Additions: 10, Deletions: 1}},
		policy: &AutomergePolicy{
			MaxChangedFiles: intPtrTest(10),
			MaxChangedLines: intPtrTest(5000),
		},
	}})
	if len(none[0].Policy.BlockedLabels) != 0 {
		t.Fatalf("Policy.BlockedLabels = %v, want empty for an unlabeled PR under a label-less policy", none[0].Policy.BlockedLabels)
	}
	b, err = json.Marshal(none[0].Policy)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(b), "blocked_labels") {
		t.Fatalf("BoardPolicy JSON = %s, want blocked_labels omitted when no hit", b)
	}
}
