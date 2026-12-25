package hub

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// taskCard is the mutable builder state for one board card.
type taskCard struct {
	repo        string
	issueNumber int
	prNumber    int
	sessions    []sessions.Metadata

	// Cached GitHub state (merged in by the watcher).
	pr        *PullInfo
	prFiles   []PullFileDetail
	prReviews []PullReview
	issue     *IssueInfo
	checks    []CheckRunInfo
	mainBuild *ActionsRunInfo
	policy    *AutomergePolicy
	release   *BoardRelease
	// blockedBy holds the still-open same-repo dependencies (issue.DependsOn
	// ∩ the repo's cached open-issue list, self-references excluded) that
	// hold this card back. Computed by TaskWatcher.boardViews; empty when
	// the open-issue list is unknown (fail-open).
	blockedBy []int
}

// ---------- Stitching ----------

var (
	branchIssueRegex = regexp.MustCompile(`^bot/issue-([0-9]+)$`)
	bodyIssueRegex   = regexp.MustCompile(`(?i)\b(Closes|Fixes|Resolves)\s+#([0-9]+)`)
)

// preferSourcePR reports whether the stitching (source) PR should win over an
// existing PR number on the target card when both PRs stitch into the same
// issue. A merged source PR beats an unmerged (or unknown) target PR; a
// merged target PR beats an unmerged source PR; otherwise the higher PR
// number wins.
func preferSourcePR(targetPR, sourcePR *PullInfo, targetNumber, sourceNumber int) bool {
	sourceMerged := sourcePR != nil && sourcePR.Merged
	targetMerged := targetPR != nil && targetPR.Merged
	if sourceMerged && !targetMerged {
		return true
	}
	if targetMerged && !sourceMerged {
		return false
	}
	return sourceNumber > targetNumber
}

// stitchIssueNumber extracts the linked issue number from a PR's head branch
// (bot/issue-<N>) or body (Closes|Fixes|Resolves #<N>).
func stitchIssueNumber(pr *PullInfo) int {
	if pr == nil {
		return 0
	}
	if m := branchIssueRegex.FindStringSubmatch(strings.TrimSpace(pr.Head)); m != nil {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			return n
		}
	}
	if m := bodyIssueRegex.FindStringSubmatch(pr.Body); m != nil {
		if n, err := strconv.Atoi(m[2]); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

func (c *taskCard) key() string {
	if c.issueNumber > 0 {
		return fmt.Sprintf("i:%s:%d", c.repo, c.issueNumber)
	}
	if c.prNumber > 0 {
		return fmt.Sprintf("p:%s:%d", c.repo, c.prNumber)
	}
	if len(c.sessions) > 0 {
		return "s:" + c.repo + ":" + c.sessions[0].SessionID
	}
	return "s:" + c.repo
}

// terminalKeyFor computes the terminal-cache key for a card. When the card's
// PR stitches to an issue, the issue key is used so a sweep-1 terminal
// entry is not orphaned under the pre-stitch p:repo:N key.
func terminalKeyFor(c *taskCard, pr *PullInfo) string {
	if pr != nil {
		if n := stitchIssueNumber(pr); n > 0 {
			return fmt.Sprintf("i:%s:%d", c.repo, n)
		}
	}
	return c.key()
}

func (c *taskCard) newestUpdatedAt() string {
	best := ""
	for i := range c.sessions {
		m := &c.sessions[i]
		t := strings.TrimSpace(m.UpdatedAt)
		if t == "" {
			t = strings.TrimSpace(m.StartedAt)
		}
		if t > best {
			best = t
		}
	}
	return best
}

func (c *taskCard) liveSessions() bool {
	for i := range c.sessions {
		if c.sessions[i].Status != sessions.StatusClosed {
			return true
		}
	}
	return false
}

// buildCards groups normalized sessions into task cards, stitching
// (repo, issue_number) cards with (repo, pr_number) cards when any of:
//   - any session in the pair carries both non-zero IDs, or
//   - the PR head branch is bot/issue-<N>, or
//   - the PR body matches (Closes|Fixes|Resolves) #<N>.
func buildCards(metas []sessions.Metadata, prLookup func(repo string, pr int) *PullInfo) []*taskCard {
	cards := []*taskCard{}
	byIssue := map[string]*taskCard{}
	byPR := map[string]*taskCard{}
	byAnchor := map[string]*taskCard{}

	findIssue := func(repo string, issue int) *taskCard {
		return byIssue[fmt.Sprintf("%s|%d", repo, issue)]
	}
	findPR := func(repo string, pr int) *taskCard {
		return byPR[fmt.Sprintf("%s|%d", repo, pr)]
	}
	newCard := func(repo string, issue, pr int) *taskCard {
		c := &taskCard{repo: repo, issueNumber: issue, prNumber: pr, sessions: []sessions.Metadata{}}
		cards = append(cards, c)
		if issue > 0 {
			byIssue[fmt.Sprintf("%s|%d", repo, issue)] = c
		}
		if pr > 0 {
			byPR[fmt.Sprintf("%s|%d", repo, pr)] = c
		}
		return c
	}
	newIssueCard := func(repo string, issue int) *taskCard {
		c := newCard(repo, issue, 0)
		return c
	}

	// Phase 1: group sessions.
	for _, m := range metas {
		m.Repo = strings.TrimSpace(m.Repo)
		// A session whose issue_number equals its pr_number is always bogus
		// (a PR can never be its own linked issue); drop the issue id and
		// route the session down the PR-only path so it merges onto the real
		// issue card via the normal phase 2 stitching.
		issue := m.IssueNumber
		if issue > 0 && issue == m.PRNumber {
			issue = 0
		}
		// A planner session's bare IssueNumber is only used for its home repo
		// (issue #399): when it carries repo-qualified IssueRefs, the refs must
		// confirm that number belongs to the home repo — otherwise the
		// refs-aware fan-out below owns the attachment and the single-number
		// path must not key a card for it.
		if issue > 0 && m.SessionKind == sessions.KindPlanner && len(m.IssueRefs) > 0 {
			confirmed := false
			for _, ref := range m.IssueRefs {
				if ref.Number == issue && strings.EqualFold(strings.TrimSpace(ref.Repo), strings.TrimSpace(m.Repo)) {
					confirmed = true
					break
				}
			}
			if !confirmed {
				issue = 0
			}
		}
		// Sessions carrying both IDs are the strongest signal: one merged
		// card keyed on the issue, with the PR number recorded.
		if issue > 0 && m.PRNumber > 0 {
			c := findIssue(m.Repo, issue)
			if c == nil {
				c = newIssueCard(m.Repo, issue)
			}
			c.sessions = append(c.sessions, m)
			if c.prNumber == 0 {
				c.prNumber = m.PRNumber
			}
			byPR[fmt.Sprintf("%s|%d", m.Repo, m.PRNumber)] = c
			continue
		}
		if issue > 0 {
			c := findIssue(m.Repo, issue)
			if c == nil {
				c = newIssueCard(m.Repo, issue)
			}
			c.sessions = append(c.sessions, m)
			continue
		}
		if m.PRNumber > 0 {
			c := findPR(m.Repo, m.PRNumber)
			if c == nil {
				c = newCard(m.Repo, 0, m.PRNumber)
			}
			c.sessions = append(c.sessions, m)
			continue
		}
		key := fmt.Sprintf("%s|%s", m.Repo, m.SessionID)
		c := byAnchor[key]
		if c == nil {
			c = &taskCard{repo: m.Repo, sessions: []sessions.Metadata{}}
			cards = append(cards, c)
			byAnchor[key] = c
		}
		c.sessions = append(c.sessions, m)
	}

	// Phase 2: merge issue-only cards with PR-only cards via the PR's branch/body.
	type stitchWork struct {
		source *taskCard
		target *taskCard
	}
	var merges []stitchWork
	for _, c := range cards {
		if c == nil || c.prNumber == 0 || c.issueNumber > 0 {
			continue // only pr-only cards need stitching
		}
		// Fast path: a card already recorded this PR number. This is the
		// "some session in the pair carries both IDs" case and must win over
		// any ordering of the sessions processed earlier.
		knownTarget := byPR[fmt.Sprintf("%s|%d", c.repo, c.prNumber)]
		if knownTarget != nil && knownTarget != c && knownTarget.issueNumber > 0 {
			merges = append(merges, stitchWork{source: c, target: knownTarget})
			continue
		}
		if prLookup == nil {
			continue
		}
		pr := prLookup(c.repo, c.prNumber)
		if pr == nil {
			continue
		}
		n := stitchIssueNumber(pr)
		if n <= 0 {
			continue
		}
		target := findIssue(c.repo, n)
		if target == nil {
			target = newIssueCard(c.repo, n)
		}
		if target == c {
			continue
		}
		merges = append(merges, stitchWork{source: c, target: target})
	}
	if len(merges) > 0 {
		mergedSources := map[*taskCard]bool{}
		for _, mrg := range merges {
			if mergedSources[mrg.source] {
				continue // source already merged elsewhere
			}
			mergedSources[mrg.source] = true
			target := mrg.target
			source := mrg.source
			seen := map[string]bool{}
			for _, s := range target.sessions {
				seen[s.SessionID] = true
			}
			for _, s := range source.sessions {
				if !seen[s.SessionID] {
					target.sessions = append(target.sessions, s)
					seen[s.SessionID] = true
				}
			}
			if target.prNumber != source.prNumber {
				if target.prNumber == 0 {
					target.prNumber = source.prNumber
				} else if prLookup != nil {
					// Stitching a second PR into an issue card that already
					// carries a different PR: keep the merged PR, or the
					// newer PR number when neither is merged.
					targetPR := prLookup(target.repo, target.prNumber)
					sourcePR := prLookup(source.repo, source.prNumber)
					if preferSourcePR(targetPR, sourcePR, target.prNumber, source.prNumber) {
						target.prNumber = source.prNumber
					}
				}
			}
			byPR[fmt.Sprintf("%s|%d", source.repo, source.prNumber)] = target
			byIssue[fmt.Sprintf("%s|%d", target.repo, target.issueNumber)] = target
		}
		result := make([]*taskCard, 0, len(cards))
		for _, c := range cards {
			if c == nil || mergedSources[c] {
				continue
			}
			result = append(result, c)
		}
		cards = result
	}

	// Archived sessions stay in the payload: the UI's state filter renders
	// an archived view and the default view hides them client-side. Dropping
	// them here would make the archived filter and Unarchive button
	// unreachable. Archived metadata is still left in the store and reachable
	// via the per-session endpoints.

	// Planner sessions fan out: a submitted planner session is attached to
	// every derived card — one per linked issue, created on demand for issues
	// no other session references — so the derived issues each operate like
	// any issue card (own /solve, own PR stitching, own policy) with the
	// planning context visible on each. The repo-qualified IssueRefs list is
	// authoritative when present (issue #399): each ref fans out onto its own
	// ref.Repo's card, so cross-repo drafts never create phantom cards on the
	// planner's home repo. The legacy IssueNumbers list (paired with the
	// session's home repo) fills in for pre-IssueRefs sessions, deduped by
	// (repo, number) when both lists are present.
	for _, m := range metas {
		m.Repo = strings.TrimSpace(m.Repo)
		if m.SessionKind != sessions.KindPlanner || (len(m.IssueRefs) == 0 && len(m.IssueNumbers) == 0) {
			continue
		}
		attached := map[string]bool{}
		attach := func(repo string, issueN int) {
			if issueN <= 0 {
				return
			}
			key := fmt.Sprintf("%s|%d", repo, issueN)
			if attached[key] {
				return
			}
			attached[key] = true
			c := findIssue(repo, issueN)
			if c == nil {
				c = newIssueCard(repo, issueN)
			}
			found := false
			for _, s := range c.sessions {
				if s.SessionID == m.SessionID {
					found = true
					break
				}
			}
			if !found {
				c.sessions = append(c.sessions, m)
			}
		}
		for _, ref := range m.IssueRefs {
			attach(strings.TrimSpace(ref.Repo), ref.Number)
		}
		for _, issueN := range m.IssueNumbers {
			attach(m.Repo, issueN)
		}
	}

	// Sort sessions within each card (updated desc, like handleListSessions).
	for _, c := range cards {
		sort.Slice(c.sessions, func(i, j int) bool {
			ti, tj := updatedOrStarted(c.sessions[i]), updatedOrStarted(c.sessions[j])
			return ti > tj
		})
	}
	return cards
}

func updatedOrStarted(m sessions.Metadata) string {
	t := strings.TrimSpace(m.UpdatedAt)
	if t == "" {
		t = strings.TrimSpace(m.StartedAt)
	}
	return t
}

// ---------- Local rollups ----------

func numberFromAny(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case json.Number:
		f, _ := n.Float64()
		return f
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f
	}
	return 0
}

func rollupTokens(metas []sessions.Metadata) map[string]float64 {
	out := map[string]float64{}
	for i := range metas {
		for k, v := range metas[i].Tokens {
			out[k] += numberFromAny(v)
		}
	}
	return out
}

func buildStats(metas []sessions.Metadata) BoardStats {
	st := BoardStats{
		Tokens: rollupTokens(metas),
	}
	for i := range metas {
		m := &metas[i]
		st.ToolCalls += m.ToolCalls
		st.Wakeups += m.WakeupsSinceHumanTurn
		switch m.SessionKind {
		case sessions.KindReview, sessions.KindSuggest:
			st.ReviewSessions++
		case sessions.KindWriteBranch:
			st.FixSessions++
		}
		if strings.TrimSpace(m.LastReviewSessionID) != "" {
			st.LastReviewSessionID = m.LastReviewSessionID
		}
	}
	return st
}

// ---------- Policy comparison / main build / terminal ----------

// pullCountedLines computes gar v0.15.0's maxChangedLines total from the
// per-file detail records: test files are skipped when
// excludeTestsInChangedLines is on (renames fail closed via
// pullFileIsTestFile), and files with a patch contribute their
// non-comment line count when ignoreCommentsInChangedLines is on. ok is
// false when per-file data is unavailable (no files, or legacy []string
// cache rows carrying no counts), in which case the caller falls back to
// the raw PR additions+deletions.
func pullCountedLines(policy *AutomergePolicy, files []PullFileDetail) (lines int, ok bool) {
	if len(files) == 0 {
		return 0, false
	}
	patterns := defaultTestPathPatterns
	if policy.TestPathPatterns != nil {
		patterns = *policy.TestPathPatterns
	}
	excludeTests := policy.ExcludeTestsInChangedLines != nil && *policy.ExcludeTestsInChangedLines
	ignoreComments := policy.IgnoreCommentsInChangedLines != nil && *policy.IgnoreCommentsInChangedLines
	total := 0
	for _, f := range files {
		if f.NoCounts {
			// Legacy cache rows carry no per-file line data at all.
			return 0, false
		}
		if excludeTests && pullFileIsTestFile(f, patterns) {
			continue
		}
		if ignoreComments && f.HasPatch {
			total += f.NonCommentLines
		} else {
			total += f.Additions + f.Deletions
		}
	}
	return total, true
}

func withinPolicy(policy *AutomergePolicy, pr *PullInfo, files []PullFileDetail) *BoardPolicy {
	if policy == nil || pr == nil {
		return nil
	}
	out := &BoardPolicy{
		Present:         true,
		MaxChangedFiles: 0,
		MaxChangedLines: 0,
		WithinFiles:     true,
		WithinLines:     true,
		BlockedPathHits: []string{},
	}
	if policy.MaxChangedFiles != nil {
		out.MaxChangedFiles = *policy.MaxChangedFiles
		out.WithinFiles = pr.ChangedFiles <= *policy.MaxChangedFiles
	}
	excludeTests := policy.ExcludeTestsInChangedLines != nil && *policy.ExcludeTestsInChangedLines
	ignoreComments := policy.IgnoreCommentsInChangedLines != nil && *policy.IgnoreCommentsInChangedLines
	if policy.MaxChangedLines != nil {
		out.MaxChangedLines = *policy.MaxChangedLines
		lines := pr.Additions + pr.Deletions
		if excludeTests || ignoreComments {
			// Mirror gar v0.15.0's per-file counting when complete per-file
			// detail is available; legacy/no per-file data falls back to the
			// raw sum. The /pulls/{n}/files endpoint caps at 100 records and
			// FetchPullFiles does not paginate, so a list short of the PR's
			// changed_files count is a strict undercount (truncated data):
			// fall back to the raw PR sum, which the PR endpoint reports
			// accurately, instead of silently passing the cap on a partial
			// sum.
			if counted, ok := pullCountedLines(policy, files); ok && (pr.ChangedFiles <= 0 || len(files) >= pr.ChangedFiles) {
				lines = counted
			}
			out.CountedLines = lines
		}
		out.WithinLines = lines <= *policy.MaxChangedLines
	}
	// blockedPaths is checked against every changed file, including test
	// files: the line-count exclusions never exempt a blocked-path hit.
	seen := map[string]bool{}
	for _, f := range files {
		for _, pat := range policy.BlockedPaths {
			// Renames are matched on both paths: moving a file OUT of a
			// blocked path still touches it (the same fail-closed rename
			// handling pullFileIsTestFile applies to the line count), so
			// the previous path is consulted when the new path does not
			// hit. The hit reports the blocked path that was touched.
			hit := ""
			if f.Filename != "" && matchPathPattern(pat, f.Filename) {
				hit = f.Filename
			} else if f.PreviousFilename != "" && matchPathPattern(pat, f.PreviousFilename) {
				hit = f.PreviousFilename
			}
			if hit != "" && !seen[f.Filename] {
				out.BlockedPathHits = append(out.BlockedPathHits, hit)
				seen[f.Filename] = true
				break
			}
		}
	}
	// Fail closed on truncation: /pulls/{n}/files caps at 100 records and
	// FetchPullFiles does not paginate, so with non-empty BlockedPaths and
	// a short list, files beyond the truncated tail were never checked.
	// Stamp the marker so verdict/UI consumers treat the outcome as
	// unknown instead of reading an empty hit list as clean.
	if len(policy.BlockedPaths) > 0 && pr.ChangedFiles > len(files) {
		out.BlockedPathsTruncated = true
	}
	return out
}

// failingRunConclusion reports whether a completed run's conclusion counts as a
// hard failure. Only failure/timed_out/stale are failing; action_required
// (fork-approval, a waiting state) and cancelled are non-failing (surfaced
// distinctly by the UI). Mirrors the checks-chip classification in
// ui/static/app.js.
func failingRunConclusion(conclusion string) bool {
	return conclusion == "failure" || conclusion == "timed_out" || conclusion == "stale"
}

// workflowKey identifies the workflow a run belongs to: the workflow-file
// path when present, falling back to the workflow name.
func workflowKey(r ActionsRunInfo) string {
	if r.Path != "" {
		return r.Path
	}
	if r.Name != "" {
		return r.Name
	}
	return "unknown"
}

// aggregatePushRuns folds the push runs on a merge commit into a single run
// shaped like ActionsRunInfo. It returns nil when the commit has no push runs
// (a workflow never triggered for that push).
//
// Runs are grouped by workflow; only the newest run (by created_at) of each
// workflow decides that workflow's verdict. GitHub retains the original failed
// run record after a re-run — the re-run is a *new* record on the same
// head_sha — so an older failure must not pin the aggregate red once a
// superseding run exists. The aggregate is a failure iff any workflow's
// latest run fails, and in-progress iff any latest run is not completed.
// html_url points at the newest run, or at the newest failed run when the
// aggregate is a failure.
func aggregatePushRuns(runs []ActionsRunInfo) *ActionsRunInfo {
	if len(runs) == 0 {
		return nil
	}
	newest := &runs[0]
	for i := range runs {
		if runs[i].CreatedAt > newest.CreatedAt {
			newest = &runs[i]
		}
	}
	byWorkflow := make(map[string]int, len(runs))
	for i := range runs {
		k := workflowKey(runs[i])
		idx, seen := byWorkflow[k]
		if !seen || runs[i].CreatedAt > runs[idx].CreatedAt {
			byWorkflow[k] = i
		}
	}
	notCompleted := false
	failed := false
	var newestFailed *ActionsRunInfo
	for _, idx := range byWorkflow {
		r := &runs[idx]
		if r.Status != "completed" {
			notCompleted = true
			continue
		}
		if failingRunConclusion(r.Conclusion) {
			failed = true
			if newestFailed == nil || r.CreatedAt > newestFailed.CreatedAt {
				newestFailed = r
			}
		}
	}
	if notCompleted {
		return &ActionsRunInfo{Status: "in_progress", HTMLURL: newest.HTMLURL}
	}
	if failed {
		return &ActionsRunInfo{Status: "completed", Conclusion: "failure", HTMLURL: newestFailed.HTMLURL}
	}
	return &ActionsRunInfo{Status: "completed", Conclusion: "success", HTMLURL: newest.HTMLURL}
}

// checksTerminal reports whether all check-runs on a commit are complete and
// none of them fails. With the Option A board invariant (Checks always reflects
// the PR head-commit CI), checks are no longer consulted for merge-card
// terminal acceptance; this remains as a classification helper.
func checksTerminal(checks []CheckRunInfo) bool {
	for i := range checks {
		if checks[i].Status != "completed" {
			return false
		}
		if failingRunConclusion(checks[i].Conclusion) {
			return false
		}
	}
	return true
}

// emptyRunsTerminalSweeps is the number of consecutive sweeps that must see
// the same definitively-fetched empty push-run set on a merged card before
// the vacuous-terminal path is accepted. It guards against Actions
// registration lag: a merge push's runs may register seconds after the first
// fetch, and marking the card terminal on the first clean empty fetch would
// permanently hide them.
const emptyRunsTerminalSweeps = 3

// cardTerminal: PR merged and the merge-commit main build concluded without
// failure. Terminal acceptance deliberately uses ONLY the merge-commit push
// runs — never the head-commit checks chip — because the checks chip always
// reflects the PR head-commit CI (the automerge prerequisite, Option A), which
// is a different run set and must not gate merge-card acceptance on an
// unrelated or flaky head-CI state. A commit with no push runs (a workflow
// never triggered for that push) is vacuously terminal — but only once a
// fetch of that run set has definitively succeeded (runsKnown); an unseen or
// never-fetched run set is not terminal, so a run appearing after an
// asynchronous first fetch is not missed.
func cardTerminal(pr *PullInfo, mainBuild *ActionsRunInfo, runsKnown bool) bool {
	if pr == nil || !pr.Merged || pr.MergeCommitSHA == "" {
		return false
	}
	if mainBuild == nil {
		return runsKnown
	}
	return mainBuild.Status == "completed" && !failingRunConclusion(mainBuild.Conclusion)
}

// pollEligible reports whether the card is within the polling window: a live
// (non-closed) session or a newest session updated within the last 14 days.
func (c *taskCard) pollEligible() bool {
	if c.liveSessions() {
		return true
	}
	newest := c.newestUpdatedAt()
	if newest == "" {
		return true
	}
	t, parseErr := time.Parse(time.RFC3339, newest)
	if parseErr != nil {
		return true
	}
	return time.Since(t) <= 14*24*time.Hour
}

// ---------- Rendering ----------

// boardViewFromCards renders the watcher-built cards into the JSON board response.
func boardViewFromCards(cards []*taskCard) []BoardCard {
	out := make([]BoardCard, 0, len(cards))
	for _, c := range cards {
		// Stats cover only live sessions so the default board view doesn't
		// inflate token/tool-call rollups with archived sessions.
		live := make([]sessions.Metadata, 0, len(c.sessions))
		for _, m := range c.sessions {
			if !m.Archived {
				live = append(live, m)
			}
		}
		stats := buildStats(live)
		card := BoardCard{
			Repo:        c.repo,
			IssueNumber: c.issueNumber,
			PRNumber:    c.prNumber,
			Sessions:    c.sessions,
			Checks:      make([]BoardCheck, 0, len(c.checks)),
			Stats:       stats,
		}
		if c.pr != nil {
			card.PR = &BoardPR{
				Number:         c.pr.Number,
				Title:          c.pr.Title,
				State:          c.pr.State,
				Merged:         c.pr.Merged,
				Draft:          c.pr.Draft,
				MergedAt:       c.pr.MergedAt,
				MergeCommitSHA: c.pr.MergeCommitSHA,
				Base:           c.pr.Base,
				Head:           c.pr.Head,
				Body:           c.pr.Body,
				ChangedFiles:   c.pr.ChangedFiles,
				Additions:      c.pr.Additions,
				Deletions:      c.pr.Deletions,
				HTMLURL:        c.pr.HTMLURL,
				Labels:         c.pr.Labels,
			}
			if !c.pr.Merged && c.pr.State == "open" {
				card.PR.ReviewState = deriveReviewState(c.prReviews)
			}
			// Expose the raw reviews for open and merged PRs alike.
			card.PR.Reviews = c.prReviews
		}
		if c.issue != nil {
			card.Issue = &BoardIssue{
				Number:    c.issue.Number,
				Title:     c.issue.Title,
				State:     c.issue.State,
				ClosedAt:  c.issue.ClosedAt,
				UpdatedAt: c.issue.UpdatedAt,
				Labels:    c.issue.Labels,
				HTMLURL:   c.issue.HTMLURL,
			}
		}
		for _, ch := range c.checks {
			card.Checks = append(card.Checks, BoardCheck{Id: ch.Id, Name: ch.Name, Status: ch.Status, Conclusion: ch.Conclusion})
		}
		if c.mainBuild != nil {
			card.MainBuild = &BoardRun{Status: c.mainBuild.Status, Conclusion: c.mainBuild.Conclusion, HTMLURL: c.mainBuild.HTMLURL}
		}
		if c.policy != nil && c.pr != nil {
			// One source of truth (issue #967): the same verdict predicate the
			// Slack lifecycle events stamp (publishPREvent/automergeVerdict)
			// runs over the same cached state, so the Factory badge and the
			// Slack chip can never disagree. The detail stamps (caps,
			// blocked-path hits, block labels, fast-path pass) come from the
			// verdict's own comparison.
			v := verdictFromCache(c.policy, c.pr, c.prFiles, c.prReviews)
			card.Policy = v.Detail
			if card.Policy != nil {
				// Every verdict the shared predicate classifies is stamped,
				// including "unknown" (merged/closed PRs, uncached file lists):
				// the badge must distinguish "no verdict derivable" from a
				// legacy payload without a stamped state (issue #967) and render
				// no chip. publishPREvent omits the Slack field entirely on
				// "unknown" instead, so the two stay in lockstep on meaning.
				card.Policy.AutomergeState = v.Verdict
				if v.Verdict == "eligible" {
					card.Policy.AutomergeFastPath = v.FastPath
				}
				if len(v.Reasons) > 0 {
					card.Policy.AutomergeReasons = v.Reasons
				}
				// Stamp the maintainer-approval fast-path outcome (issue #898)
				// and the first policy block-label hit (issue #904) from the
				// shared verdict: the fast path and the block label are
				// mutually exclusive (maintainerApprovalFastPathActive fails
				// closed on a block label).
				if v.FastPath == "maintainer-approval" {
					card.Policy.MaintainerApproved = true
				}
				if bl := policyBlockLabelHit(c.policy, c.pr.Labels); bl != "" {
					card.Policy.BlockedLabels = []string{bl}
				}
			}
		}
		if c.release != nil {
			card.Release = c.release
		}
		card.BlockedBy = c.blockedBy
		out = append(out, card)
	}
	sortBoardCards(out)
	return out
}

// sortBoardCards orders cards in a total order: live cards first (any active
// or needs-attention session), then newest updated_at descending, then
// repo ascending, then issue number ascending (issue-less last), then PR
// number ascending (PR-less last), then the sorted session IDs (archived
// sessions included) concatenated. Because the comparator never returns "equal"
// for distinct cards, sort.Slice's instability is moot. Cards with only paused
// sessions are not live: they sort below active cards.
func sortBoardCards(cards []BoardCard) {
	sort.Slice(cards, func(i, j int) bool {
		ki := cardLive(cards[i])
		kj := cardLive(cards[j])
		if ki != kj {
			return ki
		}
		if ti, tj := boardCardUpdatedAt(cards[i]), boardCardUpdatedAt(cards[j]); ti != tj {
			return ti > tj
		}
		if cards[i].Repo != cards[j].Repo {
			return cards[i].Repo < cards[j].Repo
		}
		if cards[i].IssueNumber != cards[j].IssueNumber {
			return numberBefore(cards[i].IssueNumber, cards[j].IssueNumber)
		}
		if cards[i].PRNumber != cards[j].PRNumber {
			return numberBefore(cards[i].PRNumber, cards[j].PRNumber)
		}
		return cardSessionIDsKey(cards[i]) < cardSessionIDsKey(cards[j])
	})
}

// numberBefore reports whether a non-zero number sorts before b. Zero means
// "absent" and sorts after every non-zero number.
func numberBefore(a, b int) bool {
	if a == 0 {
		return false
	}
	if b == 0 {
		return true
	}
	return a < b
}

// cardSessionIDsKey concatenates the card's session IDs in ascending order,
// as the final tiebreaker (standalone cards can share repo, timestamp, issue
// and PR numbers). Archived session IDs are included so standalone cards whose
// only sessions are archived still get a unique key — distinct standalone
// cards are anchored on unique session IDs. Issue/PR-keyed cards never reach
// this key with equal earlier tiebreakers, so including archived IDs cannot
// reorder them.
func cardSessionIDsKey(c BoardCard) string {
	ids := make([]string, 0, len(c.Sessions))
	for i := range c.Sessions {
		m := &c.Sessions[i]
		if s := strings.TrimSpace(m.SessionID); s != "" {
			ids = append(ids, s)
		}
	}
	sort.Strings(ids)
	return strings.Join(ids, "\x00")
}

// cardLive reports whether a card has an actively running session (active or
// needs-attention). Cards with only paused sessions are not live. Archived
// sessions are ignored so an archived live session cannot mark the card live.
func cardLive(c BoardCard) bool {
	for i := range c.Sessions {
		m := &c.Sessions[i]
		if m.Archived {
			continue
		}
		st := m.Status
		if st == sessions.StatusActive || st == sessions.StatusNeedsAttention {
			return true
		}
	}
	return false
}

// boardCardUpdatedAt returns the newest non-archived session timestamp for
// the card (updated_at, falling back to started_at). When the card has no
// non-archived session with either timestamp, it deliberately falls back to
// the GitHub issue's updated_at so session-less cards still sort by issue
// activity; this fallback flows through the same sortBoardCards tiebreakers.
func boardCardUpdatedAt(c BoardCard) string {
	best := ""
	for i := range c.Sessions {
		m := &c.Sessions[i]
		if m.Archived {
			continue
		}
		t := strings.TrimSpace(m.UpdatedAt)
		if t == "" {
			t = strings.TrimSpace(m.StartedAt)
		}
		if t > best {
			best = t
		}
	}
	if best == "" && c.Issue != nil {
		best = strings.TrimSpace(c.Issue.UpdatedAt)
	}
	return best
}
