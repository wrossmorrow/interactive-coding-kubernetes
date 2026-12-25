package hub

import (
	"testing"
)

// ---------- Automerge verdict on PR lifecycle events (issue #785) ----------

// verdictPolicy builds an AutomergePolicy with the given caps and blocked
// globs.
func verdictPolicy(t *testing.T, maxFiles, maxLines int, blocked []string) *AutomergePolicy {
	t.Helper()
	p := &AutomergePolicy{BlockedPaths: blocked}
	if maxFiles > 0 {
		p.MaxChangedFiles = &maxFiles
	}
	if maxLines > 0 {
		p.MaxChangedLines = &maxLines
	}
	return p
}

// withBlockLabels sets the policy's block labels (verdict-table convenience).
func (p *AutomergePolicy) withBlockLabels(labels ...string) *AutomergePolicy {
	p.BlockLabels = labels
	return p
}

// seedVerdictCache populates the watcher's cached state for o/r#52 the way
// a poll sweep would (policy, PR record with the given labels, file list).
func seedVerdictCache(w *TaskWatcher, policy *AutomergePolicy, files []PullFileDetail, pr *PullInfo) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if policy != nil {
		w.policyData["o/r"] = policy
	}
	if pr != nil {
		w.prData["o/r#52"] = pr
	}
	if files != nil {
		w.filesData["o/r#52"] = files
	}
}

func TestAutomergeVerdict(t *testing.T) {
	t.Parallel()

	basePR := func() *PullInfo {
		return &PullInfo{Number: 52, Title: "Verdict PR", State: "open",
			HTMLURL:      "https://github.com/o/r/pull/52",
			Labels:       []string{boardAutomergeLabel},
			ChangedFiles: 3, Additions: 9, Deletions: 1}
	}
	policy := verdictPolicy(t, 10, 5000, []string{".github/**"})

	tests := []struct {
		name        string
		policy      *AutomergePolicy
		pr          *PullInfo
		files       []PullFileDetail
		wantVerdict string
		wantReason  string
	}{
		{
			name:   "eligible",
			policy: policy,
			// ChangedFiles must match the cached file count: a list short of
			// changed_files is a truncated (100-record capped) page and the
			// blocked-path check fails closed (BlockedPathsTruncated).
			pr:          func() *PullInfo { p := basePR(); p.ChangedFiles = 1; return p }(),
			files:       []PullFileDetail{{Filename: "pkg/hub/board_webhooks.go", Additions: 9, Deletions: 1}},
			wantVerdict: "eligible",
		},
		{
			name: "blocked: policy block label wins over the opt-in label",
			policy: func() *AutomergePolicy {
				p := verdictPolicy(t, 10, 5000, []string{".github/**"})
				p.BlockLabels = []string{"skip-automerge"}
				return p
			}(),
			// Case-insensitive label match: the policy names skip-automerge,
			// the PR carries Skip-Automerge alongside the opt-in label.
			pr:          func() *PullInfo { p := basePR(); p.Labels = []string{boardAutomergeLabel, "Skip-Automerge"}; return p }(),
			files:       []PullFileDetail{{Filename: "pkg/hub/board_webhooks.go", Additions: 9, Deletions: 1}},
			wantVerdict: "blocked",
			wantReason:  "block label: skip-automerge",
		},
		{
			// The policy names needs-human (blockLabels), which the PR
			// carries instead of the opt-in label: the ordered trail leads
			// with the block label.
			name:        "blocked: block label reported for a block-labeled PR",
			policy:      verdictPolicy(t, 10, 5000, []string{".github/**"}).withBlockLabels("needs-human"),
			pr:          func() *PullInfo { p := basePR(); p.Labels = []string{"needs-human"}; return p }(),
			files:       []PullFileDetail{{Filename: "pkg/hub/board_webhooks.go", Additions: 9, Deletions: 1}},
			wantVerdict: "blocked",
			wantReason:  "block label: needs-human",
		},
		{
			name: "blocked: block label alone blocks without the opt-in label",
			policy: func() *AutomergePolicy {
				p := verdictPolicy(t, 10, 5000, []string{".github/**"})
				p.BlockLabels = []string{"needs-human", "do-not-merge"}
				return p
			}(),
			pr:          func() *PullInfo { p := basePR(); p.Labels = []string{"needs-human"}; return p }(),
			files:       []PullFileDetail{{Filename: "pkg/hub/board_webhooks.go", Additions: 9, Deletions: 1}},
			wantVerdict: "blocked",
			wantReason:  "block label: needs-human",
		},
		{
			name:        "blocked: missing opt-in label",
			policy:      policy,
			pr:          func() *PullInfo { p := basePR(); p.Labels = []string{"bug"}; return p }(),
			files:       []PullFileDetail{{Filename: "pkg/hub/board_webhooks.go", Additions: 9, Deletions: 1}},
			wantVerdict: "blocked",
			wantReason:  "missing automerge label",
		},
		{
			name:        "blocked: blocked path glob",
			policy:      policy,
			pr:          basePR(),
			files:       []PullFileDetail{{Filename: "pkg/hub/board_webhooks.go", Additions: 9, Deletions: 1}, {Filename: ".github/workflows/ci.yml", Additions: 1}},
			wantVerdict: "blocked",
			wantReason:  "blocked path: .github/**",
		},
		{
			name:   "blocked: over maxChangedFiles",
			policy: policy,
			pr:     func() *PullInfo { p := basePR(); p.ChangedFiles = 12; return p }(),
			files:  []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}},
			// The reason carries the detail class of the board policy modal
			// (actuals vs. limits), issue #967.
			wantVerdict: "blocked",
			wantReason:  "over maxChangedFiles (12 > 10)",
		},
		{
			name:        "blocked: over maxChangedLines",
			policy:      policy,
			pr:          func() *PullInfo { p := basePR(); p.Additions = 6000; return p }(),
			files:       []PullFileDetail{{Filename: "a.go", NoCounts: true}},
			wantVerdict: "blocked",
			wantReason:  "over maxChangedLines (6001 > 5000)",
		},
		{
			name:        "unknown: no policy cached",
			policy:      nil,
			pr:          basePR(),
			files:       []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}},
			wantVerdict: "unknown",
		},
		{
			// Issue #967: the file list is a verdict INPUT only when a
			// blocked-path check can run; a label-less policy has none, so a
			// missing file cache never blocks the verdict (the board card
			// stamps a policy comparison in the same shape).
			name:        "label gates carry without a file cache under a label-less policy",
			policy:      &AutomergePolicy{},
			pr:          func() *PullInfo { p := basePR(); p.Labels = []string{boardAutomergeLabel}; return p }(),
			files:       nil,
			wantVerdict: "eligible",
		},
		{
			name:        "unknown: no PR record cached",
			policy:      policy,
			pr:          nil,
			files:       []PullFileDetail{{Filename: "a.go", Additions: 9, Deletions: 1}},
			wantVerdict: "unknown",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, w, _ := newLifecycleEnv(t)
			seedVerdictCache(w, tc.policy, tc.files, tc.pr)
			gotVerdict, gotReason := w.automergeVerdict("o/r", 52)
			if gotVerdict != tc.wantVerdict {
				t.Fatalf("verdict = %q, want %q", gotVerdict, tc.wantVerdict)
			}
			if gotReason != tc.wantReason {
				t.Fatalf("reason = %q, want %q", gotReason, tc.wantReason)
			}
		})
	}
}

// TestPublishPREventStampsAutomergeVerdict pins the payload-level wiring
// (issue #785): publishPREvent — the single funnel every lifecycle path
// (webhook, poll, review, stale-cache merge) goes through — stamps the
// verdict derived from the cached board state into the emitted payload.
func TestPublishPREventStampsAutomergeVerdict(t *testing.T) {
	t.Parallel()

	t.Run("blocked path from cached policy", func(t *testing.T) {
		t.Parallel()
		srv, w, _ := newLifecycleEnv(t)
		seedVerdictCache(w, verdictPolicy(t, 10, 5000, []string{".github/**"}),
			[]PullFileDetail{{Filename: ".github/workflows/ci.yml", Additions: 1}},
			&PullInfo{Number: 52, Title: "Verdict PR", State: "open",
				HTMLURL: "https://github.com/o/r/pull/52",
				Labels:  []string{boardAutomergeLabel}})

		w.publishPREvent("pr_opened", prLifecycleEvent("o/r", 52, w.getPull("o/r", 52), "opened", ""))
		evs := listLifecycleEvents(t, srv, "pr_opened")
		if len(evs) != 1 {
			t.Fatalf("pr_opened events = %d, want 1", len(evs))
		}
		p := decodeLifecycleEvent(t, evs[0])
		if p.Automerge != "blocked" || p.AutomergeReason != "blocked path: .github/**" {
			t.Fatalf("stamped verdict = (%q, %q), want (blocked, blocked path: .github/**)", p.Automerge, p.AutomergeReason)
		}
	})

	t.Run("eligible with label and clean files", func(t *testing.T) {
		t.Parallel()
		srv, w, _ := newLifecycleEnv(t)
		seedVerdictCache(w, verdictPolicy(t, 10, 5000, []string{".github/**"}),
			[]PullFileDetail{{Filename: "pkg/hub/board_webhooks.go", Additions: 1}},
			&PullInfo{Number: 52, Title: "Verdict PR", State: "open",
				HTMLURL: "https://github.com/o/r/pull/52",
				Labels:  []string{"bug", boardAutomergeLabel}})

		w.publishPREvent("pr_review", prLifecycleEvent("o/r", 52, w.getPull("o/r", 52), "approved", "rev"))
		evs := listLifecycleEvents(t, srv, "pr_review")
		if len(evs) != 1 {
			t.Fatalf("pr_review events = %d, want 1", len(evs))
		}
		p := decodeLifecycleEvent(t, evs[0])
		if p.Automerge != "eligible" || p.AutomergeReason != "" {
			t.Fatalf("stamped verdict = (%q, %q), want (eligible, \"\")", p.Automerge, p.AutomergeReason)
		}
	})

	t.Run("unknown fail-open before first sweep", func(t *testing.T) {
		t.Parallel()
		srv, w, _ := newLifecycleEnv(t)
		// A pr_opened straight off a webhook: the PR record is cached (with
		// the opt-in label), but the policy/file caches are not populated
		// yet — the verdict must fail open to no chip, not claim "blocked"
		// from missing data (issue #967: the payload leaves Automerge empty).
		w.mu.Lock()
		w.prData["o/r#52"] = &PullInfo{Number: 52, Title: "Fresh PR", State: "open",
			HTMLURL: "https://github.com/o/r/pull/52", Labels: []string{boardAutomergeLabel}}
		w.mu.Unlock()

		w.publishPREvent("pr_opened", prLifecycleEvent("o/r", 52, w.getPull("o/r", 52), "opened", ""))
		evs := listLifecycleEvents(t, srv, "pr_opened")
		if len(evs) != 1 {
			t.Fatalf("pr_opened events = %d, want 1", len(evs))
		}
		p := decodeLifecycleEvent(t, evs[0])
		if p.Automerge != "" || p.AutomergeReason != "" {
			t.Fatalf("stamped verdict = (%q, %q), want (\"\", \"\") (no chip on unknown)", p.Automerge, p.AutomergeReason)
		}
	})
}
