package slackbot

import (
	"fmt"
	"strings"
)

// auditPromptText builds the staged audit prompt for repo + the latest tag
// (lastTag may be "" when the repo has no known tag). It is a Go mirror of
// the UI's auditPromptText (ui/static/app.js): the load-bearing markers —
// the "You are running a pre-release audit of …" first line, the
// `READY`/`HOLD` verdict line, and the issue-draft block markers — must
// stay identical, because the UI's verdict pipeline (isAuditSessionMeta /
// auditVerdictFromText) keys on them. TestAuditPromptTextMarkers pins the
// markers so the two copies cannot silently drift.
func auditPromptText(repo, lastTag string) string {
	scope := repo
	if scope == "" {
		scope = "the current repository"
	}
	var scopeSection []string
	introLine := ""
	if lastTag == "" {
		scopeSection = []string{
			"- `git log --oneline`",
			"- `git diff --stat`, then the full diff for suspect areas",
			"- the repo's AGENTS.md invariants",
		}
		introLine = "Everything merged since the first tag ever is unreleased. Inspect:"
	} else {
		scopeSection = []string{
			fmt.Sprintf("- First check the tag's ancestry: `git merge-base --is-ancestor %s HEAD`", lastTag),
			fmt.Sprintf("- If it IS an ancestor: `git log --oneline %s..HEAD` and `git diff %s..HEAD --stat`, then the full diff for suspect areas", lastTag, lastTag),
			fmt.Sprintf("- If it is NOT an ancestor (detached tag or branch-off release): run `git merge-base %s HEAD` to find a common ancestor", lastTag),
			"  - With one: use `git log --oneline <merge-base>..HEAD` and `git diff <merge-base>..HEAD --stat` as the unreleased scope, and note in your final verdict that the latest tag is a detached reference, not on the default-branch history",
			fmt.Sprintf("  - Without one: use `git diff %s --stat` and full `git log --oneline`, and note in your final verdict that the latest tag is a detached reference, not on the default-branch history", lastTag),
			"- the repo's AGENTS.md invariants",
		}
		introLine = fmt.Sprintf("Everything merged since %s is unreleased only when %s is an ancestor of HEAD; check ancestry first. Inspect:", lastTag, lastTag)
	}
	lines := []string{
		fmt.Sprintf("You are running a pre-release audit of %s. This is read-only: inspect, do not modify files, commit, push, or open PRs.", scope),
		"",
		introLine,
	}
	lines = append(lines, scopeSection...)
	return strings.Join(append(lines,
		"",
		"Focus on:",
		"(a) cross-PR interactions between the merged commits,",
		"(b) scale/N+1/perf regressions,",
		"(c) config/secret/hygiene leaks (tokens, hardcoded credentials, `.github`/chart drift),",
		"(d) backwards-compatibility breaks (API/chart values/CLI flags).",
		"",
		"End your final message with a verdict line: `READY` or `HOLD`.",
		"Do not run builds, linters, or test suites in this session; assume CI has already validated the merged changes.",
		"If static code inspection gives concrete reason to doubt a change is sound or verified despite CI, end with `HOLD` and emit a blocking follow-up (issue-draft below) until it is confirmed.",
		"For each blocking follow-up, emit a marked issue-draft block:",
		"<!-- BEGIN issue-draft -->",
		"Title: <short title>",
		"## Problem",
		"<problem + evidence>",
		"<!-- END issue-draft -->",
	), "\n")
}
