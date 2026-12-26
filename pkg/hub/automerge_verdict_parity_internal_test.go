package hub

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"
)

// ---------- Policy-based verdict parity (issue #967) ----------
//
// The Slack lifecycle verdict (publishPREvent/automergeVerdictFor) and the
// board-card stamping (boardViewFromCards) consume the same verdictFromCache
// predicate: these tests pin that the two agree across the verdict-input
// matrix, and that the merged event tells the outcome rather than a stale
// pre-merge prediction.

// parityCase is one verdict-input combination shared by the Slack and board
// assertions below.
type parityCase struct {
	name    string
	policy  *AutomergePolicy
	pr      *PullInfo
	files   []PullFileDetail
	reviews []PullReview
	// wantState is the verdict both paths must stamp: "eligible", "blocked",
	// or "" (unknown / no chip).
	wantState string
	// wantReason is the primary blocked reason (empty when not blocked).
	wantReason string
	// wantReasons is the full ordered gate trail behind a blocked verdict
	// (issue #988): the Slack payload and the board badge must expose the
	// same trail, not just the primary reason. Empty when not blocked.
	wantReasons []string
	// wantPayload is the Automerge verdict stamp publishPREvent puts on the
	// lifecycle payload: identical to wantState except for the outcome-based
	// merged case, where a determinable merge outcome (opt-in label under a
	// present policy) stamps "eligible" even though the pre-merge predicate
	// keeps the unknown shape (#967). Empty when the case does not override.
	wantPayload string
	// wantFastPath is the pass reason ("maintainer-approval", "policy", or
	// "" for a badge-only / unknown outcome).
	wantFastPath string
}

func parityPR(mutators ...func(*PullInfo)) *PullInfo {
	pr := &PullInfo{Number: 52, Title: "Parity PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52",
		Labels:  []string{boardAutomergeLabel},
		// ChangedFiles matches the one-record cleanFiles fixture so the
		// blocked-path check never fails closed on a truncated page.
		ChangedFiles: 1, Additions: 9, Deletions: 1}
	for _, m := range mutators {
		m(pr)
	}
	return pr
}

func TestVerdictBoardSlackParity(t *testing.T) {
	t.Parallel()

	// cleanFiles is the within-policy file record (no blocked-path hit,
	// one record so the blocked-path check never fails closed on a
	// truncated page); blockedFiles carries the .github/** hit.
	cleanFiles := []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}}
	blockedFiles := []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}, {Filename: ".github/workflows/ci.yml", Additions: 1}}
	overFilesPolicy := verdictPolicy(t, 1, 5000, nil)
	blockedPathPolicy := verdictPolicy(t, 10, 5000, []string{".github/**"})
	blockLabelPolicy := verdictPolicy(t, 10, 5000, nil)
	blockLabelPolicy.BlockLabels = []string{"needs-human"}
	fastPolicy := verdictPolicy(t, 1, 5, nil)
	fastPolicy.AutomergeOnMaintainerApproval = boolPtrTest(true)
	qualifying := maintainerReview("bob", "MEMBER", "sha-current", "lgtm")
	fastFiles := []PullFileDetail{{Filename: "a.go", Additions: 60, Deletions: 1}}

	tests := []parityCase{
		{
			name:         "label present, within caps",
			policy:       blockedPathPolicy,
			pr:           parityPR(),
			files:        cleanFiles,
			wantState:    "eligible",
			wantFastPath: "policy",
		},
		{
			// The core of issue #967: the label is an INPUT, not the sole
			// determinant — an unlabeled PR over a cap reads as "over the
			// cap", not "missing automerge label" alone.
			name:        "label absent, over caps: detail reasons, not label-pegged",
			policy:      overFilesPolicy,
			pr:          parityPR(func(p *PullInfo) { p.Labels = []string{"bug"}; p.ChangedFiles = 3 }),
			files:       []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}, {Filename: "b.go", Additions: 1}},
			wantState:   "blocked",
			wantReason:  "missing automerge label",
			wantReasons: []string{"missing automerge label", "over maxChangedFiles (3 > 1)"},
		},
		{
			name:        "label present, blocked-path hit",
			policy:      blockedPathPolicy,
			pr:          parityPR(),
			files:       blockedFiles,
			wantState:   "blocked",
			wantReason:  "blocked path: .github/**",
			wantReasons: []string{"blocked path: .github/**"},
		},
		{
			name:        "label present, block label",
			policy:      blockLabelPolicy,
			pr:          parityPR(func(p *PullInfo) { p.Labels = []string{"NEEDS-HUMAN", boardAutomergeLabel} }),
			files:       cleanFiles,
			wantState:   "blocked",
			wantReason:  "block label: needs-human",
			wantReasons: []string{"block label: needs-human"},
		},
		{
			// The fast-path inputs: an open, mergeable, non-draft PR with
			// an author and no policy block label — the fast path bypasses
			// the label and the caps/blocked-path gates. The PR record
			// carries the over-cap actuals (3 files, 60 additions vs. the
			// 1/5 caps) while the one-record file list keeps the blocked-
			// path check from failing closed.
			name:   "maintainer fast path carries a PR past the label gate",
			policy: fastPolicy,
			pr: parityPR(func(p *PullInfo) {
				p.Labels = nil
				p.Author = "alice"
				p.HeadSHA = "sha-current"
				p.Mergeable = boolPtrTest(true)
				p.ChangedFiles = 3
				p.Additions = 60
			}),
			files:        fastFiles,
			reviews:      []PullReview{qualifying},
			wantState:    "eligible",
			wantFastPath: "maintainer-approval",
		},
		{
			// Cache-missing (no policy): both paths keep the pre-#967
			// unknown/no-chip shape (the card stamps no policy at all).
			name:      "cache missing: no policy",
			policy:    nil,
			pr:        parityPR(),
			files:     cleanFiles,
			wantState: "",
		},
		{
			// Merged PR: the pre-merge gates say nothing about how it
			// landed, so the verdict keeps the no-chip shape — never
			// "no automerge" on a merged PR (#967). The card stamps the
			// "unknown" verdict so the badge can distinguish it from a
			// legacy payload without a stamped state.
			name:      "merged PR: no eligibility verdict",
			policy:    blockedPathPolicy,
			pr:        parityPR(func(p *PullInfo) { p.Merged = true; p.State = "closed" }),
			files:     cleanFiles,
			wantState: "",
			// The opt-in-labeled merge under a present policy has a
			// determinable outcome, so publishPREvent stamps the outcome
			// (not the pre-merge prediction) on the payload.
			wantPayload: "eligible",
		},
		{
			// File list never cached (a pr_opened straight off a webhook
			// before the first poll sweep): both paths keep the unknown/
			// no-chip shape rather than citing the /files 100-record cap
			// for data that was never fetched.
			name:      "file list never cached: unknown, not truncated",
			policy:    blockedPathPolicy,
			pr:        parityPR(),
			files:     nil,
			wantState: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// The Slack path: publishPREvent stamps the payload verdict.
			srv, w, _ := newLifecycleEnv(t)
			seedVerdictCache(w, tc.policy, tc.files, tc.pr)
			if tc.reviews != nil {
				w.mu.Lock()
				w.reviewsData["o/r#52"] = tc.reviews
				w.mu.Unlock()
			}
			v := w.automergeVerdictFor("o/r", 52)
			wantSlack := tc.wantState
			if wantSlack == "" {
				wantSlack = "unknown"
			}
			if v.Verdict != wantSlack {
				t.Fatalf("hub verdict = %q, want %q", v.Verdict, wantSlack)
			}
			if got := v.primary(); got != tc.wantReason {
				t.Fatalf("hub primary reason = %q, want %q", got, tc.wantReason)
			}
			if got := v.Reasons; !equalStringSlices(got, tc.wantReasons) {
				t.Fatalf("hub gate trail = %v, want %v", got, tc.wantReasons)
			}

			// The published payload carries the same trail the badge exposes
			// (issue #988): blocked stamps AutomergeReasons verbatim; unknown
			// stays empty so the notifier renders the neutral "verdict
			// pending" statement rather than a verdict it cannot make.
			w.publishPREvent("pr_opened", PRLifecycleEvent{Repo: "o/r", PRNumber: 52})
			pubs := listLifecycleEvents(t, srv, "pr_opened")
			if len(pubs) != 1 {
				t.Fatalf("pr_opened events = %d, want 1", len(pubs))
			}
			p := decodeLifecycleEvent(t, pubs[0])
			wantPayloadState := tc.wantPayload
			if wantPayloadState == "" {
				wantPayloadState = tc.wantState
			}
			if got := p.Automerge; got != wantPayloadState {
				t.Fatalf("payload automerge = %q, want %q (empty on unknown)", got, wantPayloadState)
			}
			if got := p.AutomergeReason; got != tc.wantReason {
				t.Fatalf("payload automerge_reason = %q, want %q", got, tc.wantReason)
			}
			if got := p.AutomergeReasons; !equalStringSlices(got, tc.wantReasons) {
				t.Fatalf("payload automerge_reasons = %v, want %v", got, tc.wantReasons)
			}
			wantFast := tc.wantFastPath
			if wantFast == "policy" && v.Verdict == "eligible" {
				// The Slack path may also name "policy" on pass; the board
				// stamp must carry the same string.
				_ = wantFast
			}

			// Board path: the card stamp must agree with the Slack verdict.
			cards := boardViewFromCards([]*taskCard{{
				repo:      "o/r",
				prNumber:  52,
				pr:        tc.pr,
				prFiles:   tc.files,
				prReviews: tc.reviews,
				policy:    tc.policy,
			}})
			if len(cards) != 1 {
				t.Fatalf("cards = %+v, want one card", cards)
			}
			if tc.policy == nil || tc.pr == nil {
				if cards[0].Policy != nil {
					t.Fatalf("Policy = %+v, want nil with a missing input", cards[0].Policy)
				}
				return
			}
			if cards[0].Policy == nil {
				t.Fatal("Policy = nil, want a stamped policy")
			}
			// The card stamps the verdict verbatim, "unknown" included: the
			// badge distinguishes a derivable no-verdict card from a legacy
			// payload with no stamped state (publishPREvent omits the Slack
			// field on "unknown" instead).
			wantBoardState := tc.wantState
			if wantBoardState == "" {
				wantBoardState = "unknown"
			}
			if cards[0].Policy.AutomergeState != wantBoardState {
				t.Fatalf("Policy.AutomergeState = %q, want %q", cards[0].Policy.AutomergeState, wantBoardState)
			}
			if got := firstString(cards[0].Policy.AutomergeReasons); got != tc.wantReason {
				t.Fatalf("Policy.AutomergeReasons[0] = %q, want %q", got, tc.wantReason)
			}
			// Board-parity trail (issue #988): the badge's full ordered gate
			// trail must equal the Slack payload's trail, not just the lead.
			if got := cards[0].Policy.AutomergeReasons; !equalStringSlices(got, tc.wantReasons) {
				t.Fatalf("Policy.AutomergeReasons = %v, want %v", got, tc.wantReasons)
			}
			if got := cards[0].Policy.AutomergeFastPath; got != tc.wantFastPath {
				t.Fatalf("Policy.AutomergeFastPath = %q, want %q", got, tc.wantFastPath)
			}
			// The fast-path/block-label legacy stamps stay consistent with
			// the verdict.
			if got := cards[0].Policy.MaintainerApproved; got != (tc.wantFastPath == "maintainer-approval") {
				t.Fatalf("Policy.MaintainerApproved = %v, want %v", got, tc.wantFastPath == "maintainer-approval")
			}
		})
	}
}

// TestVerdictOptInLabelFollowsPolicy pins that the label gate honors the
// repo policy's optInLabel key (issue #967 secondary drift) instead of the
// fixed "automerge" constant: a policy naming a custom opt-in label gates on
// that label, and a label-less policy keeps the fixed default.
func TestVerdictOptInLabelFollowsPolicy(t *testing.T) {
	t.Parallel()

	files := []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}}

	t.Run("custom optInLabel gates on the policy label", func(t *testing.T) {
		t.Parallel()
		policyOpt := &AutomergePolicy{OptInLabel: "ready-to-merge", MaxChangedFiles: intPtrTest(10), MaxChangedLines: intPtrTest(5000)}

		// The custom label satisfies the gate...
		pr := parityPR(func(p *PullInfo) { p.Labels = []string{"ready-to-merge"} })
		v := verdictFromCache(policyOpt, pr, files, nil)
		if v.Verdict != "eligible" || v.FastPath != "policy" {
			t.Fatalf("verdict = %+v, want eligible/policy with the custom opt-in label", v)
		}
		// ...while the fixed "automerge" label does not, and the reason
		// names the policy label.
		pr = parityPR(func(p *PullInfo) { p.Labels = []string{boardAutomergeLabel} })
		v = verdictFromCache(policyOpt, pr, files, nil)
		if v.Verdict != "blocked" || v.primary() != "missing ready-to-merge label" {
			t.Fatalf("verdict = %+v, want blocked/missing ready-to-merge label with only the default label", v)
		}
	})

	t.Run("label-less policy keeps the fixed default", func(t *testing.T) {
		t.Parallel()
		policy := &AutomergePolicy{MaxChangedFiles: intPtrTest(10), MaxChangedLines: intPtrTest(5000)}
		pr := parityPR()
		v := verdictFromCache(policy, pr, files, nil)
		if v.Verdict != "eligible" {
			t.Fatalf("verdict = %+v, want eligible under the fixed default label", v)
		}
		pr = parityPR(func(p *PullInfo) { p.Labels = []string{"bug"} })
		v = verdictFromCache(policy, pr, files, nil)
		if v.Verdict != "blocked" || v.primary() != "missing automerge label" {
			t.Fatalf("verdict = %+v, want blocked/missing automerge label under the fixed default", v)
		}
	})
}

// TestVerdictAllowedBranchPrefixes pins the branch-prefix gate (issue #967):
// a PR off an allowed prefix reads eligible; an off-prefix PR is blocked on
// both the board badge and the Slack chip — the shared verdict predicate
// evaluates the key on every path — with the policy-track reason.
func TestVerdictAllowedBranchPrefixes(t *testing.T) {
	t.Parallel()

	files := []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}}
	policy := &AutomergePolicy{
		// The opt-in label is a gate input: parityPR's default record
		// carries it so the branch gate is the only failing check.
		OptInLabel:            boardAutomergeLabel,
		MaxChangedFiles:       intPtrTest(10),
		MaxChangedLines:       intPtrTest(5000),
		AllowedBranchPrefixes: []string{"bot/"},
	}

	onPrefix := parityPR(func(p *PullInfo) { p.Head = "bot/issue-52" })
	if v := verdictFromCache(policy, onPrefix, files, nil); v.Verdict != "eligible" {
		t.Fatalf("verdict = %+v, want eligible for an allowed branch prefix", v)
	}

	offPrefix := parityPR(func(p *PullInfo) { p.Head = "feature/issue-52" })
	v := verdictFromCache(policy, offPrefix, files, nil)
	if v.Verdict != "blocked" || v.primary() != "branch not in allowedBranchPrefixes" {
		t.Fatalf("verdict = %+v, want blocked with the policy-track branch reason", v)
	}
}

// TestAutomergeMergedOutcome pins the pr_merged outcome classification
// (issue #967): a qualifying human maintainer approval on the PR head SHA
// (identical identity gates as the pre-merge fast path, and only when the
// policy enables automergeOnMaintainerApproval) reads as "maintainer-
// approval" — GitHub review commit_ids are head SHAs, never the merge
// commit — the repo policy's opt-in label otherwise reads as "policy",
// and nothing qualifying yields no chip.
func TestAutomergeMergedOutcome(t *testing.T) {
	t.Parallel()

	fastPolicy := &AutomergePolicy{AutomergeOnMaintainerApproval: boolPtrTest(true)}
	merged := func(mutators ...func(*PullInfo)) *PullInfo {
		pr := &PullInfo{Number: 52, State: "closed", Merged: true,
			MergeCommitSHA: "sha-merge", HeadSHA: "sha-head", Author: "alice"}
		for _, m := range mutators {
			m(pr)
		}
		return pr
	}
	approvedOn := func(commit string) []PullReview {
		return []PullReview{maintainerReview("bob", "MEMBER", commit, "lgtm")}
	}

	if got := automergeMergedOutcome(fastPolicy, merged(), nil, approvedOn("sha-head")); got != "maintainer-approval" {
		t.Fatalf("outcome = %q, want maintainer-approval for a qualifying approval on the head SHA", got)
	}
	// GitHub reviews never land on the merge commit: an approval pinned to
	// merge_commit_sha is not the review SHA the fast path matches.
	if got := automergeMergedOutcome(fastPolicy, merged(), nil, approvedOn("sha-merge")); got != "" {
		t.Fatalf("outcome = %q, want none for an approval on the merge-commit SHA", got)
	}
	if got := automergeMergedOutcome(fastPolicy, merged(), nil, approvedOn("sha-stale")); got != "" {
		t.Fatalf("outcome = %q, want none for an approval on a stale SHA", got)
	}
	// The identity gates apply post-merge exactly as pre-merge
	// (maintainerApprovalQualifies): a self-approval, a bot, a
	// merge-bot-relayed body, or a non-maintainer association does not
	// classify as maintainer-approval.
	self := merged()
	self.Author = "bob"
	if got := automergeMergedOutcome(fastPolicy, self, nil, approvedOn("sha-head")); got != "" {
		t.Fatalf("outcome = %q, want none for a self-approval on the head SHA", got)
	}
	if got := automergeMergedOutcome(fastPolicy, merged(), nil, []PullReview{maintainerReview("renovate[bot]", "MEMBER", "sha-head", "lgtm")}); got != "" {
		t.Fatalf("outcome = %q, want none for a bot approval on the head SHA", got)
	}
	if got := automergeMergedOutcome(fastPolicy, merged(), nil, []PullReview{maintainerReview("bob", "MEMBER", "sha-head", "Approved by merge-bot: lgtm")}); got != "" {
		t.Fatalf("outcome = %q, want none for a merge-bot-relayed approval on the head SHA", got)
	}
	if got := automergeMergedOutcome(fastPolicy, merged(), nil, []PullReview{maintainerReview("bob", "OUTSIDE_COLLABORATOR", "sha-head", "lgtm")}); got != "" {
		t.Fatalf("outcome = %q, want none for a non-maintainer association", got)
	}
	// The maintainer leg is policy-gated: with automergeOnMaintainerApproval
	// absent, a head-SHA approval never reads as the fast path.
	if got := automergeMergedOutcome(&AutomergePolicy{}, merged(), nil, approvedOn("sha-head")); got != "" {
		t.Fatalf("outcome = %q, want none with the fast-path key disabled", got)
	}
	// Records without a HeadSHA keep the merge-SHA fallback: an approval on
	// the only SHA the record carries still qualifies.
	if got := automergeMergedOutcome(fastPolicy, merged(func(p *PullInfo) { p.HeadSHA = "" }), nil, approvedOn("sha-merge")); got != "maintainer-approval" {
		t.Fatalf("outcome = %q, want maintainer-approval via the merge-SHA fallback for a record without a head SHA", got)
	}
	// The label leg honors the repo policy's optInLabel (falling back to
	// the fixed default) instead of the hardcoded constant.
	if got := automergeMergedOutcome(&AutomergePolicy{}, merged(func(p *PullInfo) { p.Labels = []string{boardAutomergeLabel} }), nil, nil); got != "policy" {
		t.Fatalf("outcome = %q, want policy for the fixed default label under a label-less policy", got)
	}
	custom := &AutomergePolicy{OptInLabel: "ready-to-merge"}
	if got := automergeMergedOutcome(custom, merged(func(p *PullInfo) { p.Labels = []string{"ready-to-merge"} }), nil, nil); got != "policy" {
		t.Fatalf("outcome = %q, want policy for a custom optInLabel hit", got)
	}
	if got := automergeMergedOutcome(custom, merged(func(p *PullInfo) { p.Labels = []string{boardAutomergeLabel} }), nil, nil); got != "" {
		t.Fatalf("outcome = %q, want none when only the default label is present under a custom optInLabel policy", got)
	}
	if got := automergeMergedOutcome(fastPolicy, merged(), nil, nil); got != "" {
		t.Fatalf("outcome = %q, want none (no chip) with no determinable outcome", got)
	}
	if got := automergeMergedOutcome(fastPolicy, nil, nil, nil); got != "" {
		t.Fatalf("outcome = %q, want none for a missing PR record", got)
	}
	// Non-merged records never classify.
	if got := automergeMergedOutcome(fastPolicy, &PullInfo{State: "open"}, nil, nil); got != "" {
		t.Fatalf("outcome = %q, want none for an open PR", got)
	}

	// The policy leg applies the same determinative gates as the pre-merge
	// verdict: a human merge of a PR gar would have refused stamps no chip.
	t.Run("block label blocks the outcome", func(t *testing.T) {
		t.Parallel()
		blocked := &AutomergePolicy{BlockLabels: []string{"skip-automerge"}}
		pr := merged(func(p *PullInfo) { p.Labels = []string{boardAutomergeLabel, "skip-automerge"} })
		if got := automergeMergedOutcome(blocked, pr, nil, nil); got != "" {
			t.Fatalf("outcome = %q, want none for a block-labeled merged PR despite the opt-in label", got)
		}
		// The block label closes the fast path pre-merge too (the pre-merge
		// fast-path predicate fails closed on it), so the maintainer leg
		// never credits a block-labeled merge either.
		fast := &AutomergePolicy{AutomergeOnMaintainerApproval: boolPtrTest(true), BlockLabels: []string{"skip-automerge"}}
		if got := automergeMergedOutcome(fast, pr, nil, approvedOn("sha-head")); got != "" {
			t.Fatalf("outcome = %q, want none for a block-labeled merged PR with a maintainer approval", got)
		}
	})
	t.Run("branch prefix gate blocks the outcome", func(t *testing.T) {
		t.Parallel()
		policy := &AutomergePolicy{AllowedBranchPrefixes: []string{"bot/"}}
		pr := merged(func(p *PullInfo) {
			p.Labels = []string{boardAutomergeLabel}
			p.Head = "feature/issue-52"
		})
		if got := automergeMergedOutcome(policy, pr, nil, nil); got != "" {
			t.Fatalf("outcome = %q, want none for an off-prefix merged PR gar would have refused", got)
		}
		pr = merged(func(p *PullInfo) {
			p.Labels = []string{boardAutomergeLabel}
			p.Head = "bot/issue-52"
		})
		if got := automergeMergedOutcome(policy, pr, nil, nil); got != "policy" {
			t.Fatalf("outcome = %q, want policy for an on-prefix merged PR", got)
		}
	})
	t.Run("missing policy fails closed", func(t *testing.T) {
		t.Parallel()
		// withinPolicy returns nil exactly when the policy is absent; the
		// classifier must not credit an opt-in-labeled merge as a "policy"
		// outcome on zero policy data (fail-closed, matching the pre-merge
		// verdict which reads a nil policy as unknown and stamps no chip).
		pr := merged(func(p *PullInfo) { p.Labels = []string{boardAutomergeLabel} })
		if got := automergeMergedOutcome(nil, pr, nil, nil); got != "" {
			t.Fatalf("outcome = %q, want none for an opt-in-labeled merge with no policy data", got)
		}
	})
	t.Run("caps and blocked-path gates block the outcome", func(t *testing.T) {
		t.Parallel()
		labelled := merged(func(p *PullInfo) {
			p.Labels = []string{boardAutomergeLabel}
			p.ChangedFiles = 12
			p.Additions = 600
			p.Deletions = 1
		})
		overFiles := &AutomergePolicy{MaxChangedFiles: intPtrTest(10), MaxChangedLines: intPtrTest(5000)}
		if got := automergeMergedOutcome(overFiles, labelled, nil, nil); got != "" {
			t.Fatalf("outcome = %q, want none for a merged PR over maxChangedFiles", got)
		}
		overLines := &AutomergePolicy{MaxChangedFiles: intPtrTest(100), MaxChangedLines: intPtrTest(500)}
		if got := automergeMergedOutcome(overLines, labelled, nil, nil); got != "" {
			t.Fatalf("outcome = %q, want none for a merged PR over maxChangedLines", got)
		}
		// A cached file list hitting a blocked path fails closed even though
		// the PR record alone looks within caps.
		within := &AutomergePolicy{MaxChangedFiles: intPtrTest(100), MaxChangedLines: intPtrTest(5000), BlockedPaths: []string{".github/**"}}
		files := []PullFileDetail{{Filename: ".github/workflows/ci.yml", Additions: 5}}
		ok := merged(func(p *PullInfo) {
			p.Labels = []string{boardAutomergeLabel}
			p.ChangedFiles = 1
			p.Additions = 5
			p.Deletions = 0
		})
		if got := automergeMergedOutcome(within, ok, files, nil); got != "" {
			t.Fatalf("outcome = %q, want none for a merged PR touching a blocked path", got)
		}
		// A truncated /files list against a blockedPaths policy fails closed
		// rather than crediting an unchecked merge with the chip.
		if got := automergeMergedOutcome(within, labelled, files[:1], nil); got != "" {
			t.Fatalf("outcome = %q, want none for a merged PR whose file list was truncated", got)
		}
	})
}

// TestPublishPREventMergedOutcomeStamps pins the publish funnel: a merged
// event tells the outcome (fast path from a head-SHA approval, or the
// policy label), and an undeterminable merge stamps no eligibility chip at
// all (issue #967).
func TestPublishPREventMergedOutcomeStamps(t *testing.T) {
	t.Parallel()

	t.Run("fast-path merge stamps the outcome", func(t *testing.T) {
		t.Parallel()
		srv, w, _ := newLifecycleEnv(t)
		seedVerdictCache(w, maintainerPolicy(t),
			[]PullFileDetail{{Filename: ".github/workflows/ci.yml", Additions: 6001}},
			&PullInfo{Number: 52, Title: "Fast-path PR", State: "closed", Merged: true,
				HTMLURL: "https://github.com/o/r/pull/52", Author: "alice",
				MergeCommitSHA: "sha-merge", HeadSHA: "sha-head", Labels: []string{boardAutomergeLabel}})
		w.mu.Lock()
		w.reviewsData["o/r#52"] = []PullReview{maintainerReview("bob", "MEMBER", "sha-head", "lgtm")}
		w.mu.Unlock()

		w.publishPREvent("pr_merged", prLifecycleEvent("o/r", 52, w.getPull("o/r", 52), "merged", ""))
		evs := listLifecycleEvents(t, srv, "pr_merged")
		if len(evs) != 1 {
			t.Fatalf("pr_merged events = %d, want 1", len(evs))
		}
		p := decodeLifecycleEvent(t, evs[0])
		if p.Automerge != "eligible" || p.AutomergeFastPath != "maintainer-approval" {
			t.Fatalf("stamped verdict = (%q, %q), want (eligible, maintainer-approval)", p.Automerge, p.AutomergeFastPath)
		}
	})

	t.Run("undeterminable merge stamps no chip", func(t *testing.T) {
		t.Parallel()
		srv, w, _ := newLifecycleEnv(t)
		seedVerdictCache(w, verdictPolicy(t, 10, 5000, nil),
			[]PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}},
			&PullInfo{Number: 52, Title: "Human PR", State: "closed", Merged: true,
				HTMLURL: "https://github.com/o/r/pull/52", Author: "alice"})

		w.publishPREvent("pr_merged", prLifecycleEvent("o/r", 52, w.getPull("o/r", 52), "merged", ""))
		evs := listLifecycleEvents(t, srv, "pr_merged")
		if len(evs) != 1 {
			t.Fatalf("pr_merged events = %d, want 1", len(evs))
		}
		p := decodeLifecycleEvent(t, evs[0])
		if p.Automerge != "" || p.AutomergeReason != "" || p.AutomergeFastPath != "" {
			t.Fatalf("stamped verdict = (%q, %q, %q), want no eligibility chip", p.Automerge, p.AutomergeReason, p.AutomergeFastPath)
		}
	})

	t.Run("block-labeled merged merge stamps no chip", func(t *testing.T) {
		t.Parallel()
		srv, w, _ := newLifecycleEnv(t)
		// The opt-in label is present, but the policy block label makes the
		// pre-merge verdict blocked — a human merge of that PR is an
		// override gar would have refused, so no eligibility chip.
		policy := verdictPolicy(t, 10, 5000, nil).withBlockLabels("skip-automerge")
		seedVerdictCache(w, policy,
			[]PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}},
			&PullInfo{Number: 52, Title: "Blocked PR", State: "closed", Merged: true,
				HTMLURL: "https://github.com/o/r/pull/52", Author: "alice",
				Labels: []string{boardAutomergeLabel, "skip-automerge"}})

		w.publishPREvent("pr_merged", prLifecycleEvent("o/r", 52, w.getPull("o/r", 52), "merged", ""))
		evs := listLifecycleEvents(t, srv, "pr_merged")
		if len(evs) != 1 {
			t.Fatalf("pr_merged events = %d, want 1", len(evs))
		}
		p := decodeLifecycleEvent(t, evs[0])
		if p.Automerge != "" || p.AutomergeReason != "" || p.AutomergeFastPath != "" {
			t.Fatalf("stamped verdict = (%q, %q, %q), want no eligibility chip for a block-labeled merge", p.Automerge, p.AutomergeReason, p.AutomergeFastPath)
		}
	})
}

// TestVerdictStaleMergeableStillClassifies pins the issue #967 core fix: a
// PR within policy whose cached record carries stale/nil Mergeable (GitHub
// computes mergeability asynchronously) still classifies as a policy-track
// pass when the opt-in label is present — the fast-path fail-closed never
// downgrades it to a label-pegged verdict — and a fast-path approval on top
// of that same record flips it to the fast-path pass.
func TestVerdictStaleMergeableStillClassifies(t *testing.T) {
	t.Parallel()

	files := []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}}
	policy := maintainerPolicy(t)

	// Legacy record: no Author, nil Mergeable — the fast path fails closed,
	// the label gate + policy comparison still classify.
	legacy := &PullInfo{Number: 52, Title: "Stale PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", Labels: []string{boardAutomergeLabel},
		ChangedFiles: 1, HeadSHA: "sha-current"}
	if v := verdictFromCache(policy, legacy, files, []PullReview{maintainerReview("bob", "MEMBER", "sha-current", "lgtm")}); v.Verdict != "eligible" || v.FastPath != "policy" {
		t.Fatalf("verdict = %+v, want an eligible/policy verdict for a within-policy PR with stale mergeability", v)
	}

	// Same inputs with a mergeable record and author: the qualifying
	// approval activates the fast path.
	fresh := &PullInfo{Number: 52, Title: "Fresh PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", Author: "alice",
		Mergeable: boolPtrTest(true), HeadSHA: "sha-current",
		ChangedFiles: 1, Labels: []string{boardAutomergeLabel}}
	v := verdictFromCache(policy, fresh, files, []PullReview{maintainerReview("bob", "MEMBER", "sha-current", "lgtm")})
	if v.Verdict != "eligible" || v.FastPath != "maintainer-approval" {
		t.Fatalf("verdict = %+v, want the maintainer-approval fast path", v)
	}
}

// firstString returns the first element of xs, or "" when empty.
func firstString(xs []string) string {
	if len(xs) == 0 {
		return ""
	}
	return xs[0]
}

// equalStringSlices reports whether xs and ys hold the same strings in the
// same order (nil and empty compare equal).
func equalStringSlices(xs, ys []string) bool {
	if len(xs) != len(ys) {
		return false
	}
	for i := range xs {
		if xs[i] != ys[i] {
			return false
		}
	}
	return true
}

// TestVerdictRequireAgentAuditAdvisory pins the issue #976 determination:
// requireAgentAudit is advisory-only for the hub verdict. gar's merge gate
// routes eligible PRs through a runtime pre-merge agent-audit job (and the
// maintainer fast path bypasses it), but no open PR fails gar's eligibility
// for a missing audit review — so the shared verdict predicate and the
// merged-outcome classifier must classify identically with the key on or
// off (the ignore is intentional, pinned here against accidental
// re-introduction as a gate).
func TestVerdictRequireAgentAuditAdvisory(t *testing.T) {
	t.Parallel()

	files := []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}}
	pr := parityPR()

	advisory := verdictPolicy(t, 10, 5000, nil)
	advisory.RequireAgentAudit = boolPtrTest(true)
	none := verdictPolicy(t, 10, 5000, nil)
	none.RequireAgentAudit = boolPtrTest(false)

	// Pre-merge: the key never blocks or alters an eligible/open PR's
	// verdict on either setting.
	for name, policy := range map[string]*AutomergePolicy{"required": advisory, "disabled": none} {
		v := verdictFromCache(policy, pr, files, nil)
		if v.Verdict != "eligible" || v.FastPath != "policy" {
			t.Fatalf("verdict (%s) = %+v, want eligible/policy regardless of requireAgentAudit", name, v)
		}
	}

	// Merged outcome: an opted-in policy-track merge keeps the "policy"
	// classification with the key on or off — gar credits the merge to the
	// policy track once the audit ran, and the audit's verdict is a run-time
	// artifact the hub cannot (and need not) reconstruct from cached reviews.
	mergedPR := &PullInfo{Number: 52, State: "closed", Merged: true,
		HTMLURL: "https://github.com/o/r/pull/52", Author: "alice",
		HeadSHA: "sha-head", Labels: []string{boardAutomergeLabel}}
	for name, policy := range map[string]*AutomergePolicy{"required": advisory, "disabled": none} {
		if got := automergeMergedOutcome(policy, mergedPR, files, nil); got != "policy" {
			t.Fatalf("outcome (%s) = %q, want policy regardless of requireAgentAudit", name, got)
		}
	}
}

// TestFetchAutomergePolicyRequireAgentAuditKey pins the issue #976 decode:
// requireAgentAudit decodes in both fetch branches (the base64 file body and
// the raw policy-shaped body), absent decodes to nil (gar's built-in default
// is true), and a policy carrying ONLY the key counts as present, not absent.
func TestFetchAutomergePolicyRequireAgentAuditKey(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		body string
		want *bool
	}{
		{name: "true", body: `{"requireAgentAudit":true}`, want: boolPtrTest(true)},
		{name: "false", body: `{"requireAgentAudit":false}`, want: boolPtrTest(false)},
		{name: "absent", body: `{"optInLabel":"automerge"}`, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, branch := range []string{"base64", "raw"} {
				var handler http.HandlerFunc
				if branch == "base64" {
					handler = func(w http.ResponseWriter, _ *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						w.Write([]byte(`{"type":"file","encoding":"base64","content":` +
							jsonStringForTest(base64.StdEncoding.EncodeToString([]byte(tc.body))) + `}`))
					}
				} else {
					handler = func(w http.ResponseWriter, _ *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						w.Write([]byte(tc.body))
					}
				}
				server := httptest.NewServer(handler)
				policy, _, _, err := (&GitHubBoardFetcher{BaseURL: server.URL}).FetchAutomergePolicy(context.Background(), "o/r", "")
				server.Close()
				if err != nil {
					t.Fatalf("FetchAutomergePolicy (%s) err = %v", branch, err)
				}
				if policy == nil {
					t.Fatalf("FetchAutomergePolicy (%s) = nil, want present", branch)
				}
				switch {
				case tc.want == nil && policy.RequireAgentAudit != nil:
					t.Fatalf("policy (%s) RequireAgentAudit = %v, want nil", branch, *policy.RequireAgentAudit)
				case tc.want != nil && policy.RequireAgentAudit == nil:
					t.Fatalf("policy (%s) RequireAgentAudit = nil, want %v", branch, *tc.want)
				case tc.want != nil && *policy.RequireAgentAudit != *tc.want:
					t.Fatalf("policy (%s) RequireAgentAudit = %v, want %v", branch, *policy.RequireAgentAudit, *tc.want)
				}
			}
		})
	}
}

// TestFetchAutomergePolicyOptInLabelKeys pins the issue #967 policy decode:
// optInLabel and allowedBranchPrefixes decode in both fetch branches (the
// base64 file body and the raw policy-shaped body), and a policy carrying
// ONLY these keys counts as present, not absent.
func TestFetchAutomergePolicyOptInLabelKeys(t *testing.T) {
	t.Parallel()

	body := `{"optInLabel":"ready-to-merge","allowedBranchPrefixes":["bot/"]}`
	for _, branch := range []string{"base64", "raw"} {
		var handler http.HandlerFunc
		if branch == "base64" {
			handler = func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte(`{"type":"file","encoding":"base64","content":` +
					jsonStringForTest(base64.StdEncoding.EncodeToString([]byte(body))) + `}`))
			}
		} else {
			handler = func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte(body))
			}
		}
		server := httptest.NewServer(handler)
		policy, _, _, err := (&GitHubBoardFetcher{BaseURL: server.URL}).FetchAutomergePolicy(context.Background(), "o/r", "")
		server.Close()
		if err != nil {
			t.Fatalf("FetchAutomergePolicy (%s) err = %v", branch, err)
		}
		if policy == nil {
			t.Fatalf("FetchAutomergePolicy (%s) = nil, want present", branch)
		}
		if policy.OptInLabel != "ready-to-merge" {
			t.Fatalf("policy (%s) OptInLabel = %q, want ready-to-merge", branch, policy.OptInLabel)
		}
		if len(policy.AllowedBranchPrefixes) != 1 || policy.AllowedBranchPrefixes[0] != "bot/" {
			t.Fatalf("policy (%s) AllowedBranchPrefixes = %v, want [bot/]", branch, policy.AllowedBranchPrefixes)
		}
	}
}
