package hub

import (
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- JSON data shapes for GET /api/board ----------

// BoardIssue is the GitHub-side issue summary shown on a board card.
type BoardIssue struct {
	Number    int      `json:"number"`
	Title     string   `json:"title,omitempty"`
	State     string   `json:"state"`
	ClosedAt  string   `json:"closed_at"`
	UpdatedAt string   `json:"updated_at,omitempty"`
	Labels    []string `json:"labels"`
	HTMLURL   string   `json:"html_url"`
}

// BoardPR is the GitHub-side pull request summary shown on a board card.
type BoardPR struct {
	Number         int      `json:"number"`
	Title          string   `json:"title"`
	State          string   `json:"state"`
	Merged         bool     `json:"merged"`
	Draft          bool     `json:"draft,omitempty"`
	MergedAt       string   `json:"merged_at"`
	MergeCommitSHA string   `json:"merge_commit_sha"`
	Base           string   `json:"base"`
	Head           string   `json:"head"`
	Body           string   `json:"body"`
	ChangedFiles   int      `json:"changed_files"`
	Additions      int      `json:"additions"`
	Deletions      int      `json:"deletions"`
	HTMLURL        string   `json:"html_url"`
	Labels         []string `json:"labels,omitempty"`
	// ReviewState is the PR's GitHub review state ("approved",
	// "changes_requested", "commented", or "unreviewed"), derived from the
	// newest qualifying review. It is only populated for open, unmerged PRs;
	// merged/closed cards carry the "PR merged"/"PR closed" chips instead.
	ReviewState string `json:"review_state,omitempty"`
	// Reviews holds the PR's reviews (the bodies behind ReviewState), so the
	// UI can show review context without a second fetch. Populated for open
	// and merged PRs alike; omitted when there are no reviews.
	Reviews []PullReview `json:"reviews,omitempty"`
}

// BoardCheck is a single check-run on the merge (or head) commit.
type BoardCheck struct {
	Id         int64  `json:"id,omitempty"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

// BoardRun is a single post-merge workflow run shown on a board card.
type BoardRun struct {
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}

// BoardPolicy is the automerge-policy comparison for a card's PR.
type BoardPolicy struct {
	Present         bool     `json:"present"`
	MaxChangedFiles int      `json:"max_changed_files"`
	MaxChangedLines int      `json:"max_changed_lines"`
	WithinFiles     bool     `json:"within_files"`
	WithinLines     bool     `json:"within_lines"`
	BlockedPathHits []string `json:"blocked_path_hits"`
	// BlockedPathsTruncated marks a blocked-path outcome that could not be
	// fully evaluated: policy.BlockedPaths is non-empty but the file list is
	// shorter than the PR's changed_files count (the /pulls/{n}/files
	// 100-record cap; FetchPullFiles does not paginate), so files beyond the
	// truncated tail were never checked. An empty BlockedPathHits alongside
	// this flag does NOT mean the PR is blocked-path clean; consumers must
	// fail closed.
	BlockedPathsTruncated bool `json:"blocked_paths_truncated,omitempty"`
	// CountedLines is the effective maxChangedLines comparison total when
	// any line exclusion (excludeTestsInChangedLines or
	// ignoreCommentsInChangedLines) applies. It is omitted otherwise, so
	// existing consumers and cached JSON see no change.
	CountedLines int `json:"counted_lines,omitempty"`
	// AutomergeState is the merged verdict (issue #967): "eligible",
	// "blocked", "unknown", or "" — the first three mirror verdictFromCache
	// verbatim; "" remains only on legacy payloads stamped before the field
	// existed. "unknown" (merged/closed PRs, never-cached file lists) means
	// no verdict is derivable: the board badge renders no chip, and the
	// equivalent Slack signal is publishPREvent omitting the verdict field
	// entirely. It mirrors the verdict the Slack lifecycle events carry, so
	// the Factory badge and the Slack chip can never disagree; consumers
	// that predate the field keep deriving it from the detailed stamps below.
	AutomergeState string `json:"automerge_state,omitempty"`
	// AutomergeFastPath is the single reason string behind an "eligible"
	// verdict: "maintainer-approval" when the gar v0.15.0 fast path carries
	// the PR, "policy" when the opt-in label plus the caps/blocked-path gates
	// do. Stamped only when AutomergeState == "eligible".
	AutomergeFastPath string `json:"automerge_fast_path,omitempty"`
	// AutomergeReasons carries the full ordered gate trail behind a
	// non-"eligible" verdict (block label, opt-in label, caps with actuals
	// vs. limits, blocked-path glob), in the same detail class the Slack
	// chip renders. The first entry is the primary cause (PRLifecycleEvent
	// .AutomergeReason on lifecycle events).
	AutomergeReasons []string `json:"automerge_reasons,omitempty"`
	// MaintainerApproved reports that the gar v0.15.0
	// automergeOnMaintainerApproval fast path is ACTIVE for this PR: the
	// policy enables the key and the cached reviews carry a qualifying
	// verified-human APPROVED review on the current head SHA, which
	// bypasses the opt-in-label and caps/blocked-path gates while keeping
	// the core invariants (open, non-draft, no block label, mergeable).
	// Omitted otherwise, so legacy consumers see no new key on unchanged
	// cards.
	MaintainerApproved bool `json:"maintainer_approved,omitempty"`
	// BlockedLabels carries the first policy block label present on the
	// PR's labels (gar blockLabels, matched case-insensitively by
	// policyBlockLabelHit — the same predicate automergeVerdict uses for
	// its "block label: <name>" reason). One present blocks automerge
	// outright regardless of the caps; omitted when the policy carries no
	// block labels or none are present, so legacy consumers see no new key
	// on unchanged cards (issue #904).
	BlockedLabels []string `json:"blocked_labels,omitempty"`
}

// BoardRelease is a tagged release that contains a card's merged PR.
// PublishedAt stays empty: GitHub's list-tags response carries no publish
// date, only the tag name (html_url links to the tag's tree).
type BoardRelease struct {
	Tag         string `json:"tag"`
	Name        string `json:"name,omitempty"`
	PublishedAt string `json:"published_at,omitempty"`
	HTMLURL     string `json:"html_url,omitempty"`
}

// BoardStats is the local rollup of sessions in a card.
type BoardStats struct {
	Tokens              map[string]float64 `json:"tokens"`
	ToolCalls           int64              `json:"tool_calls"`
	ReviewSessions      int                `json:"review_sessions"`
	FixSessions         int                `json:"fix_sessions"`
	Wakeups             int                `json:"wakeups"`
	LastReviewSessionID string             `json:"last_review_session_id,omitempty"`
}

// BoardCard is one pipeline task: a GitHub issue/PR stitched with the
// sessions that advanced it.
type BoardCard struct {
	Repo        string              `json:"repo"`
	IssueNumber int                 `json:"issue_number,omitempty"`
	Issue       *BoardIssue         `json:"issue"`
	PRNumber    int                 `json:"pr_number,omitempty"`
	PR          *BoardPR            `json:"pr"`
	Checks      []BoardCheck        `json:"checks"`
	MainBuild   *BoardRun           `json:"main_build"`
	Policy      *BoardPolicy        `json:"policy"`
	Sessions    []sessions.Metadata `json:"sessions"`
	Stats       BoardStats          `json:"stats"`
	Release     *BoardRelease       `json:"release,omitempty"`
	// BlockedBy lists the still-open same-repo dependencies (from the issue
	// body's "Depends on"/"Blocked by" lines) that hold this card back. Empty
	// when the issue has no dependencies or none are still open.
	BlockedBy []int `json:"blocked_by,omitempty"`
}

// boardResponse is the body of GET /api/board.
type boardResponse struct {
	GeneratedAt      string      `json:"generated_at"`
	GitHubConfigured bool        `json:"github_configured"`
	Cards            []BoardCard `json:"cards"`
	// Repos is the sorted, deduplicated list of every repo represented in
	// the caller-visible cards, computed BEFORE the repo=/state=/pagination
	// query-param narrowing (issue #750) — so the Factory/Flow repo
	// dropdowns stay complete and stable on single-repo pages. Omitted when
	// no repo is visible so older consumers see no new key on empty boards.
	Repos []string `json:"repos,omitempty"`
	// TotalCards is the count of cards matching the repo+state filters before
	// limit/offset pagination (issue #710). With no query parameters it equals
	// len(Cards); both pagination fields are always serialized.
	TotalCards int `json:"total_cards"`
	// HasMore reports whether cards remain after this page
	// (offset+len(Cards) < TotalCards).
	HasMore    bool              `json:"has_more"`
	LatestTags map[string]string `json:"latest_tags,omitempty"`
	// Tags is the per-repo tag list the watcher already holds for release
	// resolution, newest-first as cached and capped at
	// boardTagsExposureCap per repo (issue #323). Omitted when no tags are
	// known so older consumers and non-GitHub mode see neither key.
	Tags map[string][]BoardRelease `json:"tags,omitempty"`
	// Deployments is the per-repo post-release deployment summary (issue
	// #496): newest-first record summaries from the deployment store, so
	// the Flow view stays a single fetch. Omitted when the store is
	// unconfigured or nothing has been recorded yet.
	Deployments map[string][]DeploymentSummary `json:"deployments,omitempty"`
	// RateLimitedUntil is the RFC3339 GitHub API rate-limit reset deadline
	// while a rate-limit window is active (issue #722): the UI shows a
	// stale-data banner and board sweeps are paused until it passes. On the
	// poller path it is TaskWatcher's effective deadline; on the --role=web
	// read path it is the max of the visible repos' persisted
	// repos.rate_limited_until rows (narrowed by repo= like the other
	// repo-keyed payloads). Omitted entirely when no active rate limit —
	// older consumers and non-GitHub mode see no new key.
	RateLimitedUntil string `json:"rate_limited_until,omitempty"`
}

// ---------- Watcher-internal cache shapes ----------

// PullInfo is the subset of GitHub's pulls response used by the board.
type PullInfo struct {
	Number int    `json:"number"`
	Title  string `json:"title"`
	State  string `json:"state"`
	// UpdatedAt is GitHub's last-modified timestamp for the PR; webhook
	// write-through uses it as the freshness signal for stale-delivery
	// guards (see webhookPullRequest).
	UpdatedAt string `json:"updated_at,omitempty"`
	Merged    bool   `json:"merged"`
	Draft     bool   `json:"draft,omitempty"`
	// Author is the PR author's login (user.login in the pulls response).
	// Legacy cached PR records predate the field and decode to "": a
	// missing author fails closed for the maintainer-approval fast path.
	Author string `json:"author,omitempty"`
	// Mergeable is GitHub's mergeability verdict (true/false; null while
	// GitHub is still computing it). Nil means unknown (legacy cached
	// record or a still-computing verdict) and fails closed for the
	// maintainer-approval fast path.
	Mergeable      *bool    `json:"mergeable,omitempty"`
	MergedAt       string   `json:"merged_at"`
	MergeCommitSHA string   `json:"merge_commit_sha"`
	Body           string   `json:"body"`
	HTMLURL        string   `json:"html_url"`
	ChangedFiles   int      `json:"changed_files"`
	Additions      int      `json:"additions"`
	Deletions      int      `json:"deletions"`
	Base           string   `json:"base"`
	Head           string   `json:"head"`
	HeadSHA        string   `json:"head_sha"`
	Labels         []string `json:"labels,omitempty"`
}

// PRLifecycleEvent is the payload of the pr_opened / pr_review / pr_merged
// hub events (issue #511): the PR identity and the transition detail the
// outbound notifier (pkg/hub/notify) renders into Slack messages. Action
// carries the pull_request webhook action ("opened", "ready_for_review",
// "merged") or, for pr_review, the derived review state ("approved",
// "changes_requested"). Reviewer is set for pr_review only.
type PRLifecycleEvent struct {
	Repo         string `json:"repo"`
	PRNumber     int    `json:"pr_number"`
	Title        string `json:"title,omitempty"`
	HTMLURL      string `json:"html_url,omitempty"`
	Action       string `json:"action,omitempty"`
	Head         string `json:"head,omitempty"`
	Base         string `json:"base,omitempty"`
	Reviewer     string `json:"reviewer,omitempty"`
	ChangedFiles int    `json:"changed_files,omitempty"`
	Additions    int    `json:"additions,omitempty"`
	Deletions    int    `json:"deletions,omitempty"`
	// Automerge is the merge-gate verdict for this PR at publish time
	// (issue #785, policy-based since #967): "eligible" or "blocked". Empty
	// when the verdict inputs (policy, file list, PR record) are not cached
	// yet or a merged PR has no determinable outcome — the notifier renders
	// a neutral "verdict pending" statement for that case (issue #988)
	// rather than silence. See automergeVerdict.
	Automerge string `json:"automerge,omitempty"`
	// AutomergeFastPath names the passing gate behind an "eligible" verdict:
	// "maintainer-approval" (gar v0.15.0 automergeOnMaintainerApproval fast
	// path) or "policy" (opt-in label + caps/blocked-path gates). Stamped
	// only when Automerge == "eligible"; empty on events from older hubs.
	AutomergeFastPath string `json:"automerge_fast_path,omitempty"`
	// AutomergeReason is the first failing gate behind a "blocked" verdict
	// (block label / missing opt-in label / cap over with actuals vs. limits
	// / blocked-path glob), in the same detail class as the board policy
	// modal (issue #967). Set only when Automerge == "blocked".
	AutomergeReason string `json:"automerge_reason,omitempty"`
	// AutomergeReasons carries the full ordered gate trail behind a
	// "blocked" verdict (issue #988): the same list the board policy modal
	// renders (BoardPolicy.AutomergeReasons), so the Slack chip can expose
	// every failing gate instead of implying a label-only fix when policy
	// gates also fail. The leading entry matches AutomergeReason; empty on
	// events from hubs older than the field. Set only when Automerge ==
	// "blocked".
	AutomergeReasons []string `json:"automerge_reasons,omitempty"`
}

// IssueInfo is the subset of GitHub's issues response used by the board.
type IssueInfo struct {
	Number    int      `json:"number"`
	Title     string   `json:"title,omitempty"`
	State     string   `json:"state"`
	ClosedAt  string   `json:"closed_at"`
	UpdatedAt string   `json:"updated_at,omitempty"`
	Labels    []string `json:"labels"`
	HTMLURL   string   `json:"html_url"`
	// DependsOn holds the same-repo issue numbers the issue body declares as
	// dependencies ("Depends on #N" / "Blocked by #N"), parsed from the
	// already-fetched body. See parseIssueDependencies.
	DependsOn []int `json:"depends_on,omitempty"`
	// StateReason is the close reason for a closed issue (GitHub's
	// state_reason: completed / not_planned / reopened ...). The #733
	// auto-unblock gate keys on it: only "completed" closes satisfy
	// dependents (see issueCloseSatisfiedDependencies).
	StateReason string `json:"state_reason,omitempty"`
}

// CheckRunInfo is a single check-run on a commit.
type CheckRunInfo struct {
	Id         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

// ActionsRunInfo is a single workflow run.
type ActionsRunInfo struct {
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
	CreatedAt  string `json:"created_at"`
	// Path is the workflow file path (e.g. ".github/workflows/ci.yml"); when
	// absent, Name is the fallback. Together they identify the workflow so
	// superseded runs can be grouped and only each workflow's newest run can
	// decide its verdict.
	Path string `json:"path,omitempty"`
	Name string `json:"name,omitempty"`
	// RunID is the GitHub Actions workflow run id, immutable per run record:
	// re-runs ("Re-run failed jobs" / "Re-run all jobs") reuse the same id
	// (and html_url/created_at) while incrementing Attempt, so (RunID, Attempt)
	// is the immutable per-attempt key. Zero when the producer carried no run
	// id (e.g. pre-RunID cache rows), in which case attempt supersede is
	// undecided and CreatedAt/html_url remain the fallback signals.
	RunID int64 `json:"run_id,omitempty"`
	// Attempt is the 1-based re-run attempt of RunID (GitHub's run_attempt;
	// always present on workflow_run webhooks, run id is not reused across
	// distinct runs). A same-RunID delivery with a strictly higher Attempt is
	// a re-run superseding the cached attempt — see boardRunProgresses.
	Attempt int `json:"attempt,omitempty"`
}

// AutomergePolicy is the subset of the repo's automerge-policy.json used for
// board comparison. MaxChangedFiles/MaxChangedLines are nil when absent.
// The gar v0.15.0 line-counting keys are pointer/presence-aware: nil means
// the key is absent from the policy file.
type AutomergePolicy struct {
	// OptInLabel is the repo's opt-in label name (gar optInLabel). "" means
	// the key is absent; the label gate then falls back to the fixed
	// boardAutomergeLabel default (label-less policies have honored it since
	// the verdict's introduction; issue #967).
	OptInLabel string `json:"optInLabel,omitempty"`
	// AllowedBranchPrefixes mirrors gar allowedBranchPrefixes: a PR whose
	// head branch matches none of the prefixes is not automergeable. Nil =
	// the key is absent → no branch gate. The shared verdict predicate
	// (verdictFromCache) evaluates this key on every path, so a prefix miss
	// flips both the board badge and the Slack chip to "blocked" with an
	// explicit policy-track reason (issue #967).
	AllowedBranchPrefixes []string `json:"allowedBranchPrefixes,omitempty"`
	MaxChangedFiles       *int     `json:"maxChangedFiles"`
	MaxChangedLines       *int     `json:"maxChangedLines"`
	BlockedPaths          []string `json:"blockedPaths"`
	// ExcludeTestsInChangedLines mirrors gar v0.15.0: when true, test files
	// are excluded from the maxChangedLines sum only — they still count
	// toward maxChangedFiles and remain subject to blockedPaths.
	ExcludeTestsInChangedLines *bool `json:"excludeTestsInChangedLines,omitempty"`
	// TestPathPatterns wholesale-replaces the built-in test globs when the
	// key is present (an explicit [] therefore excludes nothing). Nil = key
	// absent → the built-in test globs apply.
	TestPathPatterns *[]string `json:"testPathPatterns,omitempty"`
	// IgnoreCommentsInChangedLines mirrors gar v0.15.0: when true, files
	// that carry a patch contribute their non-comment added/removed line
	// count instead of raw additions+deletions.
	IgnoreCommentsInChangedLines *bool `json:"ignoreCommentsInChangedLines,omitempty"`
	// BlockLabels lists labels that block automerge outright (gar
	// blockLabels): one present on the PR blocks the merge (case-insensitive
	// match), honored both by the normal hub automerge verdict and by the
	// maintainer-approval fast path. Legacy cached policy blobs predate the
	// key and decode to nil (no block labels).
	BlockLabels []string `json:"blockLabels"`
	// AutomergeOnMaintainerApproval mirrors gar v0.15.0: when true and a
	// verified human maintainer has an APPROVED review on the exact current
	// head SHA, the PR fast-paths past the opt-in label and the
	// caps/blocked-path gates, keeping the core invariants (open, non-draft,
	// no block label, mergeable). Nil defaults to false.
	AutomergeOnMaintainerApproval *bool `json:"automergeOnMaintainerApproval,omitempty"`
	// RequireAgentAudit mirrors gar's requireAgentAudit key (decoded per
	// issue #976) and is ADVISORY-ONLY for the hub verdict — the ignore
	// is intentional, not silent. Confirmed against the gar reusable
	// automerge workflow: the key decides whether the merge run also
	// executes a pre-merge agent-audit job (merge then requires the
	// audit's APPROVE verdict), but that audit is a runtime workflow job,
	// not a PR-state precondition — no open PR is ever refused by gar's
	// policy gate for a missing agent-audit review (the audit runs
	// precisely BECAUSE the PR is eligible, and its verdict is minted
	// during the automerge run itself, identically to any other CI check
	// the verdict never evaluates). The maintainer-approval fast path
	// bypasses the audit outright, so the key does not apply alongside
	// both tracks either (verified against gar `v0` / `v0.17.0`, commit
	// d7cd552: automerge_policy.py forces require_audit=False when the
	// fast path applies, so the reusable workflow's audit job never runs
	// and the merge does not wait on an audit APPROVE). verdictFromCache and automergeMergedOutcome
	// therefore deliberately do not gate on it; nil = key absent (gar's
	// built-in default is true).
	RequireAgentAudit *bool `json:"requireAgentAudit,omitempty"`
}

// PullFileDetail is the compact per-file record derived from GitHub's
// /pulls/{n}/files payload. It deliberately never carries the raw patch
// text: when the policy opts into comment-insensitive counting,
// NonCommentLines pre-computes the count of non-blank, non-comment +/-
// hunk lines at fetch time.
type PullFileDetail struct {
	Filename string `json:"filename"`
	// PreviousFilename is set on renamed files (GitHub's
	// previous_filename). Renames fail closed in test exemption: a file is
	// test-exempt only when the previous path itself matches a test pattern.
	PreviousFilename string `json:"previous_filename,omitempty"`
	Additions        int    `json:"additions,omitempty"`
	Deletions        int    `json:"deletions,omitempty"`
	// HasPatch reports whether GitHub returned a unified-diff patch for the
	// file (binary/truncated files carry none and count raw
	// additions+deletions even under comment-insensitive policies).
	HasPatch bool `json:"has_patch,omitempty"`
	// NonCommentLines is the count of non-blank, non-comment +/- lines
	// computed from the patch at fetch time. Only meaningful when HasPatch.
	NonCommentLines int `json:"non_comment_lines,omitempty"`
	// NoCounts marks a record decoded from a legacy []string cache payload:
	// it carries no per-file line data, so line comparisons fall back to
	// the raw PR additions+deletions.
	NoCounts bool `json:"no_counts,omitempty"`
}
