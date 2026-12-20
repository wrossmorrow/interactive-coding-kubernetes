// taskbackfill.go backfills legacy issue/PR pairs as Task rows (issue
// #742): sessions predating (or bypassing) the planner-draft pipeline carry
// issue/PR linkage but own no Task row, so lifecycle lookups
// (TaskStore.LookupByIssueRef), task stamping, and the Task-pivoted UI see
// nothing for legacy work. BackfillLegacyTasks derives one Task per distinct
// (repo, issue/PR number) from session metadata joined with the board cache,
// using only the stores it is handed — no GitHub API calls, Postgres-only in
// production (the sessions and board-cache tables).
//
// Design rules (issue #742):
//
//   - Idempotent and re-runnable. Issues already owned by a Task row (the
//     planner pipeline's own creations) are pre-checked via LookupByIssueRef
//     and skipped; inserts go through TaskStore.CreateTaskIfAbsent (the
//     backfillInsertSQL ON CONFLICT (id) DO NOTHING discipline), so a re-run
//     never overwrites a row a human or a lifecycle transition edited.
//   - Deterministic back-dated ids: UUIDv7 whose timestamp bits come from
//     the source record (board-cache closed_at/merged_at, falling back to
//     the #186 session-timestamp chain) and whose tail bits hash from
//     (repo, provider, number).
//   - Gaps are acceptable, wrong data is not: everything the derivation
//     cannot pin down is reported in the log-only LegacyTaskBackfillReport
//     instead of guessed.
//
// Stamping follows the #738 rule: sessions.task_id is stamped only on
// single-issue, non-planner sessions (a planner session's IssueNumbers /
// IssueRefs list every issue it spawned; one task_id would pick an
// arbitrary child). TaskID is hub-owned across daemon flushes (mergeHubMetadata).
package hub

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// LegacyTaskBackfillReport is the log-only report of one
// BackfillLegacyTasks run (issue #742): counts plus the gap reasons the
// caller logs line by line. Gaps are things the derivation deliberately did
// not guess at (repo-less issue numbers, unstitchable PR-only sessions,
// title placeholders, missing PR linkages), not errors.
type LegacyTaskBackfillReport struct {
	Imported          int      // Task rows created by this run
	Skipped           int      // issues/PRs already owned by a Task row (or raced into existence)
	Stamped           int      // sessions whose task_id this run stamped
	TitlePlaceholders int      // tasks titled "issue #N (backfilled)" / "PR #N (backfilled)"
	Gaps              []string // human-readable gap reasons (session/issue-scoped)
}

// repoIssueKey identifies one issue/PR slot: GitHub issue and PR numbers
// share one sequence per repo, so a single (repo, number) pair keys both.
type repoIssueKey struct {
	repo   string
	number int
}

// backfillTaskProvider is the ExternalRef.Provider backfilled tasks carry —
// the same constant the task-backed submission path writes.
const backfillTaskProvider = taskSubmitExternalProvider

// BackfillLegacyTasks backfills one Task row per legacy issue/PR linkage
// (issue #742) from the session metadata (stateStore), the board cache
// (boardCache: issue/PR state, titles, closed_at, merged), and the task
// store itself (tasks: dedupe against planner-created rows, insert, and the
// sessions.task_id stamp write-back through stateStore). now is the fallback
// timestamp for records with no derivable time; tests inject a fixed clock.
//
// Failures from the stores abort the run with an error (nothing is silently
// half-reported); the report's Gaps are derivational gaps, not errors. The
// caller logs the report — it is advisory and re-runnable.
func BackfillLegacyTasks(ctx context.Context, stateStore state.SessionStateStore, boardCache state.BoardCacheStore, tasks state.TaskStore, now time.Time) (LegacyTaskBackfillReport, error) {
	rep := LegacyTaskBackfillReport{}
	if stateStore == nil || boardCache == nil || tasks == nil {
		return rep, fmt.Errorf("hub: task backfill requires a state store, board cache, and task store")
	}
	metas, err := stateStore.List(ctx)
	if err != nil {
		return rep, fmt.Errorf("hub: task backfill list sessions: %w", err)
	}
	// Deterministic processing order: sessions by id, so a re-run reports
	// and imports in the same order.
	sort.Slice(metas, func(i, j int) bool { return metas[i].SessionID < metas[j].SessionID })
	snap, err := boardCache.LoadBoardCache(ctx)
	if err != nil {
		return rep, fmt.Errorf("hub: task backfill load board cache: %w", err)
	}

	issues := map[repoIssueKey]state.IssueCacheRecord{}
	for _, rec := range snap.Issues {
		if rec.Repo == "" || rec.Number <= 0 {
			continue
		}
		issues[repoIssueKey{rec.Repo, rec.Number}] = rec
	}
	prs := map[repoIssueKey]backfillPRInfo{}
	for _, rec := range snap.PRs {
		if rec.Repo == "" || rec.Number <= 0 {
			continue
		}
		prs[repoIssueKey{rec.Repo, rec.Number}] = decodeBackfillPR(rec)
	}
	// Stitch map: issue key → the PR numbers whose head branch / body
	// (bot/issue-<N> or Closes|Fixes|Resolves #N) resolve to that issue —
	// the same stitch the pr_opened lifecycle transition uses, so an issue
	// whose PR opened is found even though no session recorded the pair.
	stitched := map[repoIssueKey][]int{}
	for key, info := range prs {
		if n := stitchIssueNumber(&PullInfo{Head: info.head, Body: info.body}); n > 0 && n != key.number {
			ik := repoIssueKey{key.repo, n}
			stitched[ik] = append(stitched[ik], key.number)
		}
	}
	for _, nums := range stitched {
		sort.Ints(nums)
	}
	// Session-derived PR links: solve/review sessions carry (IssueNumber,
	// PRNumber) pairs the hub auto-linked (PRAutoLinked); a PR whose branch
	// was renamed and body carries no closing keyword stitches nowhere, so
	// the session metadata is the second stitch source (mirroring
	// resolveTaskForPR's fallback). Every session-linked PR accumulates per
	// (repo, issue) — two solve attempts on one issue may link two PRs and
	// the merged one may be the later session's — deduped and sorted for
	// determinism.
	sessionPRs := map[repoIssueKey][]int{}
	for _, meta := range metas {
		repo := strings.TrimSpace(meta.Repo)
		if repo == "" || meta.IssueNumber <= 0 || meta.PRNumber <= 0 {
			continue
		}
		key := repoIssueKey{repo, meta.IssueNumber}
		if !containsInt(sessionPRs[key], meta.PRNumber) {
			sessionPRs[key] = append(sessionPRs[key], meta.PRNumber)
		}
	}
	for _, nums := range sessionPRs {
		sort.Ints(nums)
	}
	// Ledger titles: planner-sourced issues carry their SubmittedDrafts
	// title (the board cache may not); first writer per (repo, issue) wins
	// in sorted session order.
	draftTitles := map[repoIssueKey]backfillDraftTitle{}
	for _, meta := range metas {
		repo := strings.TrimSpace(meta.Repo)
		for _, sub := range meta.SubmittedDrafts {
			if repo == "" || sub.IssueNumber <= 0 {
				continue
			}
			key := repoIssueKey{repo, sub.IssueNumber}
			if _, ok := draftTitles[key]; !ok {
				draftTitles[key] = backfillDraftTitle{title: strings.TrimSpace(sub.Title), plannerSessionID: meta.SessionID}
			}
		}
	}

	// Existing-task cache: (repo, number) → task id when a Task row already
	// owns the pair (planner pipeline, or an earlier backfill run). The
	// lookup is the store's indexed reverse lookup; caching keeps a re-run
	// (and repeated candidates within one run) to one query per distinct
	// pair. The "" entry records a resolved miss so misses cost once too.
	existing := map[repoIssueKey]*state.Task{}
	unresolved := map[repoIssueKey]struct{}{}
	// lookupTask resolves whether a Task row already owns (repo, number).
	// The bool is false only when the lookup itself errored (fail closed —
	// callers must skip the pair rather than risk double-creating).
	lookupTask := func(key repoIssueKey) (*state.Task, bool) {
		if t, ok := existing[key]; ok {
			return t, true
		}
		if _, bad := unresolved[key]; bad {
			return nil, false // a previous lookup for this pair errored
		}
		t, err := tasks.LookupByIssueRef(ctx, key.repo, backfillTaskProvider, key.number)
		if errors.Is(err, state.ErrTaskNotFound) {
			existing[key] = nil // a genuine miss: cache it
			return nil, true
		}
		if err != nil {
			// Fail closed per pair: a lookup hiccup must not fake a miss and
			// double-create — surface it as a gap and leave the pair alone.
			rep.Gaps = append(rep.Gaps, fmt.Sprintf("lookup %s#%d: %v", key.repo, key.number, err))
			unresolved[key] = struct{}{}
			return nil, false
		}
		existing[key] = t
		return t, true
	}

	// taskIDFor records the task id owning each distinct pair this run
	// resolved (created or pre-existing), powering the stamp pass.
	taskIDFor := map[repoIssueKey]string{}
	seen := map[repoIssueKey]struct{}{}
	// sessionKeys maps each session to its distinct issue candidate keys
	// (empty for repo-less/unusable sessions), for the stamp pass.
	sessionKeys := map[string][]repoIssueKey{}

	importTask := func(key repoIssueKey, t *state.Task) {
		created, err := tasks.CreateTaskIfAbsent(ctx, t)
		if err != nil {
			rep.Gaps = append(rep.Gaps, fmt.Sprintf("insert %s#%d: %v", key.repo, key.number, err))
			return
		}
		if created {
			rep.Imported++
			log.Printf("task backfill: created task %s for %s#%d (%s, title %q)", t.ID, key.repo, key.number, t.Status, t.Title)
		} else {
			// Raced with a concurrent creator: the row exists, keep its id.
			rep.Skipped++
		}
		if got, err := tasks.GetTask(ctx, t.ID); err == nil {
			taskIDFor[key] = got.ID
		} else {
			taskIDFor[key] = t.ID
		}
	}

	for _, meta := range metas {
		repo := strings.TrimSpace(meta.Repo)
		// Collect the session's distinct issue candidates, repo-qualified.
		keys := []repoIssueKey{}
		seenHere := map[repoIssueKey]struct{}{}
		addKey := func(key repoIssueKey) {
			if _, dup := seenHere[key]; !dup {
				seenHere[key] = struct{}{}
				keys = append(keys, key)
			}
		}
		for _, ref := range meta.IssueRefs {
			r := strings.TrimSpace(ref.Repo)
			if r == "" {
				r = repo // a repo-less ref falls back to the session's own repo
			}
			if ref.Number <= 0 || r == "" {
				if ref.Number > 0 {
					rep.Gaps = append(rep.Gaps, fmt.Sprintf("session %s: issue #%d without a repo", meta.SessionID, ref.Number))
				}
				continue
			}
			addKey(repoIssueKey{r, ref.Number})
		}
		// Bare issue numbers (both the IssueNumbers slice, which assumes the
		// session repo, and the singular IssueNumber field).
		issueNums := append([]int(nil), meta.IssueNumbers...)
		if meta.IssueNumber > 0 {
			issueNums = append(issueNums, meta.IssueNumber)
		}
		for _, n := range issueNums {
			if n <= 0 {
				continue
			}
			if repo == "" {
				rep.Gaps = append(rep.Gaps, fmt.Sprintf("session %s: issue #%d without a repo", meta.SessionID, n))
				continue
			}
			// Repo disagreement between the bare issue numbers (which assume
			// the session repo) and the repo-qualified IssueRefs: report it,
			// keep both readings (a gap is acceptable; picking a side would
			// be wrong data if the refs are right).
			for _, ref := range meta.IssueRefs {
				if ref.Number == n {
					rr := strings.TrimSpace(ref.Repo)
					if rr == "" {
						rr = repo
					}
					if rr != repo {
						rep.Gaps = append(rep.Gaps, fmt.Sprintf("session %s: issue #%d repo disagreement: IssueRefs say %q, bare issue numbers assume %q", meta.SessionID, n, rr, repo))
					}
				}
			}
			addKey(repoIssueKey{repo, n})
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].repo != keys[j].repo {
				return keys[i].repo < keys[j].repo
			}
			return keys[i].number < keys[j].number
		})
		sessionKeys[meta.SessionID] = keys

		// PR-only sessions: no issue linkage at all. A head-branch/body
		// stitch promotes the PR to its issue's key; otherwise the pair
		// gets a PR-keyed row (safe: issue/PR numbers share one sequence)
		// and the missing issue is reported as a gap.
		if len(keys) == 0 && meta.PRNumber > 0 {
			if repo == "" {
				rep.Gaps = append(rep.Gaps, fmt.Sprintf("session %s: PR #%d without a repo", meta.SessionID, meta.PRNumber))
				continue
			}
			prKey := repoIssueKey{repo, meta.PRNumber}
			if n := stitchIssueNumber(&PullInfo{Head: prs[prKey].head, Body: prs[prKey].body}); n > 0 {
				// The head-branch/body stitch promotes this PR to its issue's
				// key: the issue-keyed row below carries the PR linkage.
				addKey(repoIssueKey{repo, n})
				sort.Slice(keys, func(i, j int) bool {
					if keys[i].repo != keys[j].repo {
						return keys[i].repo < keys[j].repo
					}
					return keys[i].number < keys[j].number
				})
				sessionKeys[meta.SessionID] = keys
			} else {
				rep.Gaps = append(rep.Gaps, fmt.Sprintf("session %s: PR #%d has no stitchable issue (PR-only work)", meta.SessionID, meta.PRNumber))
				importPRKeyed(prs, meta, now, &rep, lookupTask, &seen, taskIDFor, importTask)
				// The PR-keyed row still owns this single-PR session, so the
				// stamp pass can stamp it.
				sessionKeys[meta.SessionID] = []repoIssueKey{prKey}
				continue
			}
		}

		for _, key := range keys {
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			t, ok := lookupTask(key)
			if !ok {
				continue // lookup for this pair errored: never double-create
			}
			if t != nil {
				// Already owned (planner pipeline or an earlier run): skip
				// — this also protects against closed_at/updated_at drift
				// between runs — but the owning task id still feeds the
				// stamp pass.
				rep.Skipped++
				taskIDFor[key] = t.ID
				continue
			}
			importIssueKeyed(issues, prs, stitched, sessionPRs, draftTitles, key, meta, now, &rep, importTask)
		}
	}

	// Stamp pass (#738 rule): a single-issue, non-planner session gets
	// task_id stamped with the task owning its one issue. Planner sessions
	// (IssueNumbers lists every spawned issue) and multi-issue sessions are
	// never stamped — one task_id would pick an arbitrary child. The write
	// goes through the state store's Update so it is serialized against
	// daemon flushes, and it is a no-op when the session already carries a
	// stamp or has vanished.
	for _, meta := range metas {
		keys := sessionKeys[meta.SessionID]
		if len(keys) != 1 || meta.SessionKind == sessions.KindPlanner {
			continue
		}
		taskID := taskIDFor[keys[0]]
		if taskID == "" {
			continue // no task owns this pair (gap): nothing to stamp
		}
		id := meta.SessionID
		updated, err := stateStore.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil || existing.TaskID != "" {
				return nil, nil // vanished or already stamped: no write
			}
			existing.TaskID = taskID
			return existing, nil
		})
		if err != nil {
			rep.Gaps = append(rep.Gaps, fmt.Sprintf("stamp session %s: %v", id, err))
			continue
		}
		if updated != nil {
			rep.Stamped++
		}
	}

	return rep, nil
}

// backfillPRInfo is the decoded board-cache projection of one PR record:
// the flat projections plus the hub-owned envelope fields the backfill
// needs (stitch inputs, merge time, title, URL).
type backfillPRInfo struct {
	rec      state.PRCacheRecord
	head     string
	body     string
	title    string
	mergedAt time.Time
	htmlURL  string
}

// decodeBackfillPR decodes the PRCacheRecord.Data envelope (the hub-owned
// prCacheEnvelope shape) for the backfill's stitch/status/title inputs.
// A record without decodable payload keeps its flat projections only.
func decodeBackfillPR(rec state.PRCacheRecord) backfillPRInfo {
	info := backfillPRInfo{rec: rec}
	if len(rec.Data) == 0 {
		return info
	}
	var env prCacheEnvelope
	if err := json.Unmarshal(rec.Data, &env); err != nil || env.Pull == nil {
		return info
	}
	info.head = env.Pull.Head
	info.body = env.Pull.Body
	info.title = env.Pull.Title
	info.htmlURL = env.Pull.HTMLURL
	if env.Pull.MergedAt != "" {
		if t, err := time.Parse(time.RFC3339, env.Pull.MergedAt); err == nil {
			info.mergedAt = t
		}
	}
	return info
}

// backfillDraftTitle is a planner-session SubmittedDrafts ledger entry: the
// draft's title and the planner session that authored it.
type backfillDraftTitle struct {
	title            string
	plannerSessionID string
}

// importIssueKeyed plans and creates the Task row for one legacy
// (repo, number) issue pair, following the issue #742 status mapping:
//
//   - done when the board cache says the issue is closed, or a linked PR
//     is merged (the issue's work demonstrably shipped);
//   - in_review when a linked PR exists (stitched or session-derived,
//     cached or not) but the issue is still open and no linked PR is
//     cached as merged — with ExternalRef.PRNumber recorded, mirroring the
//     pr_opened lifecycle transition;
//   - done as the fallback per the operational assumption that all legacy
//     issues are closed (the "closed, not planned" handful is hand-UPDATEd
//     afterwards; re-runs never overwrite).
//
// The title chain is board-cache issue title → SubmittedDrafts ledger title
// → the counted "issue #N (backfilled)" placeholder. The id timestamp is
// the source record's closed_at/merged_at, falling back to the #186
// session-timestamp chain (UpdatedAt → StartedAt → now).
func importIssueKeyed(
	issues map[repoIssueKey]state.IssueCacheRecord,
	prs map[repoIssueKey]backfillPRInfo,
	stitched map[repoIssueKey][]int,
	sessionPRs map[repoIssueKey][]int,
	draftTitles map[repoIssueKey]backfillDraftTitle,
	key repoIssueKey,
	meta sessions.Metadata,
	now time.Time,
	rep *LegacyTaskBackfillReport,
	importTask func(repoIssueKey, *state.Task),
) {
	issueRec, hasIssue := issues[key]
	// PR linkage: the cache stitch first, the session-derived link second.
	var prNumbers []int
	prNumbers = append(prNumbers, stitched[key]...)
	for _, n := range sessionPRs[key] {
		if !containsInt(prNumbers, n) {
			prNumbers = append(prNumbers, n)
		}
	}
	sort.Ints(prNumbers)
	// When several PRs link to the same issue, prefer a cached merged one
	// for the status/timestamp decision (a merged linked PR means done);
	// otherwise keep the lowest-numbered cached PR. If none are cached,
	// prNumber falls back to the lowest linked number for status/ref
	// reporting (an uncached linked PR still counts as linkage).
	var prInfo *backfillPRInfo
	var prNumber int
	for _, n := range prNumbers {
		if info, ok := prs[repoIssueKey{key.repo, n}]; ok &&
			(prInfo == nil || (!prInfo.rec.Merged && info.rec.Merged)) {
			prInfo = &info
			prNumber = n
		}
	}
	if prNumber == 0 && len(prNumbers) > 0 {
		prNumber = prNumbers[0]
	}

	issueClosed := hasIssue && strings.EqualFold(strings.TrimSpace(issueRec.State), "closed")
	prMerged := prInfo != nil && prInfo.rec.Merged

	status := state.TaskStatusDone // fallback: all legacy issues are closed
	ts := issueRec.ClosedAt        // zero when the cache has no closed_at
	if !issueClosed && prMerged {
		ts = prInfo.mergedAt
	}
	if !issueClosed && !prMerged && prNumber > 0 {
		// A linked PR exists (cached or session-derived) but the issue is
		// open and nothing linked is cached as merged: in_review + PRNumber.
		// This covers the uncached-PR case too — a known-open issue with a
		// known linked PR must not fall through to the done fallback.
		status = state.TaskStatusInReview
	}
	if ts.IsZero() {
		ts = sessionTimestamp(meta, now)
	}

	// Title chain: board-cache title → ledger title → counted placeholder.
	title := strings.TrimSpace(issueRec.Title)
	plannerSessionID := ""
	if title == "" {
		if dt, ok := draftTitles[key]; ok && dt.title != "" {
			title = dt.title
			plannerSessionID = dt.plannerSessionID
		}
	}
	placeholder := title == ""
	if placeholder {
		title = fmt.Sprintf("issue #%d (backfilled)", key.number)
		rep.TitlePlaceholders++
	}

	url := issueHTMLURL(key, issueRec)
	ref := &state.TaskExternalRef{Provider: backfillTaskProvider, Number: key.number, URL: url}
	if prNumber > 0 {
		ref.PRNumber = prNumber
	}
	t := &state.Task{
		ID:               backfillTaskID(ts, key.repo, backfillTaskProvider, key.number),
		Repo:             key.repo,
		Title:            title,
		Body:             "",
		Status:           status,
		PlannerSessionID: plannerSessionID,
		ExternalRef:      ref,
		CreatedAt:        ts,
		UpdatedAt:        ts,
	}
	importTask(key, t)
	if ref.PRNumber == 0 {
		// No PR linkage at all (prNumbers empty): Merged-PR auto-unlink
		// blind spot — the session's PRNumber may have been cleared after a
		// merge, and the board cache cannot map a PR back to an issue without
		// a stitch — report the missing linkage instead of guessing it.
		rep.Gaps = append(rep.Gaps, fmt.Sprintf("issue %s#%d: no PR linkage observed (possible merged-PR auto-unlink blind spot)", key.repo, key.number))
	}
}

// importPRKeyed creates the Task row for a PR-only session with no
// stitchable issue: a PR-keyed row (safe — GitHub issue/PR numbers share
// one sequence per repo), merged PRs done, still-open PRs in_review with
// their own number as the ExternalRef. The unstitchable gap is reported by
// the caller.
func importPRKeyed(
	prs map[repoIssueKey]backfillPRInfo,
	meta sessions.Metadata,
	now time.Time,
	rep *LegacyTaskBackfillReport,
	lookupTask func(repoIssueKey) (*state.Task, bool),
	seen *map[repoIssueKey]struct{},
	taskIDFor map[repoIssueKey]string,
	importTask func(repoIssueKey, *state.Task),
) {
	key := repoIssueKey{meta.Repo, meta.PRNumber}
	if _, dup := (*seen)[key]; dup {
		return
	}
	(*seen)[key] = struct{}{}
	t, ok := lookupTask(key)
	if !ok {
		return // lookup errored: never double-create
	}
	if t != nil {
		rep.Skipped++
		taskIDFor[key] = t.ID
		return
	}
	info := prs[key]
	status := state.TaskStatusInReview
	ts := sessionTimestamp(meta, now)
	if info.rec.Merged {
		status = state.TaskStatusDone
		if !info.mergedAt.IsZero() {
			ts = info.mergedAt
		}
	}
	title := strings.TrimSpace(info.title)
	placeholder := title == ""
	if placeholder {
		title = fmt.Sprintf("PR #%d (backfilled)", key.number)
		rep.TitlePlaceholders++
	}
	url := info.htmlURL
	if url == "" {
		url = fmt.Sprintf("https://github.com/%s/pull/%d", key.repo, key.number)
	}
	task := &state.Task{
		ID:          backfillTaskID(ts, key.repo, backfillTaskProvider, key.number),
		Repo:        key.repo,
		Title:       title,
		Status:      status,
		ExternalRef: &state.TaskExternalRef{Provider: backfillTaskProvider, Number: key.number, URL: url, PRNumber: key.number},
		CreatedAt:   ts,
		UpdatedAt:   ts,
	}
	importTask(key, task)
}

// sessionTimestamp is the #186 fallback chain for records with no board
// cache time: the session metadata's own UpdatedAt → StartedAt → the
// injected now (an empty now means the real wall clock).
func sessionTimestamp(meta sessions.Metadata, now time.Time) time.Time {
	if meta.UpdatedAt != "" {
		if t, err := time.Parse(time.RFC3339, meta.UpdatedAt); err == nil {
			return t.UTC()
		}
	}
	if meta.StartedAt != "" {
		if t, err := time.Parse(time.RFC3339, meta.StartedAt); err == nil {
			return t.UTC()
		}
	}
	if now.IsZero() {
		return time.Now().UTC()
	}
	return now.UTC()
}

// issueHTMLURL resolves the task's ExternalRef.URL: the cached issue
// payload's html_url when present, else the canonical GitHub issue URL.
func issueHTMLURL(key repoIssueKey, issueRec state.IssueCacheRecord) string {
	if len(issueRec.Data) > 0 {
		var info IssueInfo
		if err := json.Unmarshal(issueRec.Data, &info); err == nil && strings.TrimSpace(info.HTMLURL) != "" {
			return strings.TrimSpace(info.HTMLURL)
		}
	}
	return fmt.Sprintf("https://github.com/%s/issues/%d", key.repo, key.number)
}

// containsInt reports whether nums holds n.
func containsInt(nums []int, n int) bool {
	for _, v := range nums {
		if v == n {
			return true
		}
	}
	return false
}

// backfillTaskID derives the deterministic back-dated UUIDv7 for one
// backfilled task (issue #742): the timestamp bits are at's millisecond
// clock, and the tail bits are a fixed hash of (repo, provider, number) —
// the same (repo, provider, number) at the same instant always yields the
// same id, so a re-run (or a second replica racing the first) converges on
// one row instead of minting duplicates.
func backfillTaskID(at time.Time, repo, provider string, number int) string {
	var u uuid.UUID
	ms := at.UTC().UnixMilli()
	if ms < 0 {
		ms = 0
	}
	binary.BigEndian.PutUint64(u[:8], uint64(ms)<<16)
	h := sha256.Sum256([]byte(repo + "|" + provider + "|" + strconv.Itoa(number)))
	copy(u[6:], h[:10])
	u[6] = u[6]&0x0F | 0x70 // version 7
	u[8] = u[8]&0x3F | 0x80 // RFC 4122 variant
	return u.String()
}
