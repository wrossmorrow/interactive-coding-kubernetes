// taskauto.go lazily mints Task rows for issue/PR pairs that enter the
// factory outside the planner-MCP draft pipeline (issue #768): hub-created
// issues (POST /api/board/issues), the legacy transcript submission path,
// and externally-filed issues / PR-only sessions archived via
// /internal/archive. Without a row, such work never gets a lifecycle
// transition or a status pill. The startup backfill (taskbackfill.go,
// issue #742) only covers pre-existing linkage, so these seams create the
// rows themselves.
//
// Discipline (all seams share ensureTaskForPair):
//
//   - Idempotent: a LookupByIssueRef hit (live or terminal — an abandoned
//     row is never double-created) returns the existing id; inserts go
//     through TaskStore.CreateTaskIfAbsent and are serialized per
//     (repo, number) with a re-check under the lock, so concurrent
//     ingests of the same pair converge on one row — in-process via the
//     pair lock, and cross-replica via the deterministic id below.
//   - Fail-closed on lookup errors: a store hiccup is never treated as a
//     miss (which would double-create); it is logged and reported as a
//     miss-free failure (ok=false), matching the archive linkage stamp's
//     existing discipline.
//   - Deterministic ids: backfillTaskID over an epoch-pinned timestamp and
//     the hash of repo|provider|number, so every creator of the same pair
//     computes the same id and CreateTaskIfAbsent's ON CONFLICT (id) guard
//     converges even multi-replica hubs the in-memory pair lock cannot
//     serialize. The same derivation the backfill uses.
package hub

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// autoTaskLocks serializes lazy Task creation per (repo, number) in-process
// (mirrors submitSessionMutex): the check-then-create in ensureTaskForPair
// is only race-free when one creator runs to completion before the next.
var (
	autoTaskMu    sync.Mutex
	autoTaskLocks = map[string]*sync.Mutex{}
)

func autoTaskPairLock(repo string, number int) *sync.Mutex {
	key := fmt.Sprintf("%s|%d", repo, number)
	autoTaskMu.Lock()
	defer autoTaskMu.Unlock()
	mu, ok := autoTaskLocks[key]
	if !ok {
		mu = &sync.Mutex{}
		autoTaskLocks[key] = mu
	}
	return mu
}

// autoTaskSpec describes the Task row ensureTaskForPair lazily creates for
// one (repo, number) pair.
type autoTaskSpec struct {
	Title            string
	Body             string
	URL              string // ExternalRef.URL (canonical GitHub URL when unknown)
	PlannerSessionID string // the authoring planner session, "" for no planner origin
	Status           state.TaskStatus
	PRNumber         int // recorded on ExternalRef when the pair is PR-keyed or the PR is known
	// CreatedBy is the GitHub login of the human whose creation path mints
	// the row (issue #873): the browser principal for board issue creates,
	// the session Author (which the Slack path resolves via
	// LookupBySlack/static map) for transcript submissions. "" when no
	// creator resolves — the Task.CreatedBy sentinel.
	CreatedBy string
}

// autoTaskStatusForMode maps a submission mode ("" create-only, solve,
// queue) onto the Task status the created issue's row carries (issue #768).
func autoTaskStatusForMode(mode string) state.TaskStatus {
	switch mode {
	case PlannerDraftModeSolve:
		return state.TaskStatusSolving
	case PlannerDraftModeQueue:
		return state.TaskStatusQueued
	default:
		return state.TaskStatusSubmitted
	}
}

// ensureTaskForPair returns the id of the Task row owning (repo, number),
// creating one lazily when the reverse lookup is a genuine miss (issue
// #768). ok is false — with an empty id — when the task store is absent,
// the inputs are unusable, or a lookup/create failed: a store hiccup is
// never treated as a miss (fail-closed, so a transient error cannot
// double-create), and callers treat that as "no stamp", never as a hard
// failure.
func (s *Server) ensureTaskForPair(ctx context.Context, repo string, number int, spec autoTaskSpec) (string, bool) {
	if s == nil || s.tasks == nil {
		return "", false
	}
	repo = strings.TrimSpace(repo)
	if repo == "" || number <= 0 || spec.Status == "" {
		return "", false
	}
	lookup, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, number)
	if err == nil {
		return lookup.ID, true
	}
	if !errors.Is(err, state.ErrTaskNotFound) {
		log.Printf("task auto: lookup %s#%d: %v", repo, number, err)
		return "", false
	}
	// Serialize per pair and re-check: concurrent creation of the same pair
	// (duplicate ingest, webhook + archive racing) converges on one row.
	pairMu := autoTaskPairLock(repo, number)
	pairMu.Lock()
	defer pairMu.Unlock()
	if lookup, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, number); err == nil {
		return lookup.ID, true
	} else if !errors.Is(err, state.ErrTaskNotFound) {
		log.Printf("task auto: re-lookup %s#%d: %v", repo, number, err)
		return "", false
	}
	now := time.Now().UTC()
	ref := &state.TaskExternalRef{Provider: taskSubmitExternalProvider, Number: number, URL: spec.URL}
	if spec.PRNumber > 0 {
		ref.PRNumber = spec.PRNumber
	}
	// The id's timestamp bits are epoch-pinned so the id depends only on
	// (repo, provider, number): two hub replicas that both miss the lookup
	// compute the same id, and CreateTaskIfAbsent's ON CONFLICT (id) guard
	// converges them on one row even though the in-memory pair lock cannot
	// serialize across processes. Row CreatedAt/UpdatedAt still carry the
	// real creation time and task reads sort by created_at, so the pinned
	// timestamp bits are inert (nothing parses a task id's timestamp).
	t := &state.Task{
		ID:               backfillTaskID(time.Unix(0, 0), repo, taskSubmitExternalProvider, number),
		Repo:             repo,
		Title:            spec.Title,
		Body:             spec.Body,
		Status:           spec.Status,
		PlannerSessionID: spec.PlannerSessionID,
		CreatedBy:        spec.CreatedBy,
		ExternalRef:      ref,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	created, err := s.tasks.CreateTaskIfAbsent(ctx, t)
	if err != nil {
		log.Printf("task auto: create %s#%d: %v", repo, number, err)
		return "", false
	}
	if !created {
		// A concurrent creator won this id: keep its row.
		if got, gerr := s.tasks.GetTask(ctx, t.ID); gerr == nil {
			return got.ID, true
		}
		return "", false
	}
	log.Printf("task auto: created task %s for %s#%d (%s, title %q)", t.ID, repo, number, spec.Status, spec.Title)
	return t.ID, true
}

// ensureTaskForArchivedSession is the /internal/archive seam (issue #768):
// lazily create the Task row for an externally-filed session's linkage —
// issue-keyed (initial status solving) when the record carries an issue
// number, else PR-keyed (initial status in_review, PR-numbered ExternalRef)
// for PR-only work, following taskbackfill.go's convention that issue/PR
// numbers share one sequence per repo. Titles come from the board cache
// when it is wired and knows the pair, else the counted placeholder style
// (refined later when the board cache/webhook supplies a real title).
//
// When the board cache already knows the pair is terminal — the cached
// issue is closed, or a cached PR (the session's own or, issue-keyed, its
// linked PR) is merged — the row is minted done instead: by archive time no
// lifecycle transition can ever fire again (issue-close needs an observed
// non-closed -> closed transition, merges are watermark/CAS-guarded to
// their one-shot delivery), so a non-terminal mint would wedge forever
// (mirrors importIssueKeyed/importPRKeyed's done mapping).
//
// Two-phase for pgx safety (issue #768 review): the board-cache facts
// (archivedTaskCache) are resolved by the caller BEFORE it enters its
// state.Update transaction — on --role=web that lookup loads the shared
// BoardCacheStore from the Postgres pool, which must never run while an
// Update transaction holds a pool connection — and only the TaskStore-side
// mint (ensureTaskForPair) runs inside the caller's closure.
//
// Known limitation of the fail-open mint (#769 review): when the board
// cache is cold or misses the pair but the issue is already closed / the
// PR already merged on GitHub, the row is minted NON-terminal for work
// that is over, and nothing can settle it afterwards. The merged-PR
// retry (pendingTaskMerges) is NOT a backstop for this mint: it only
// re-fires when a merge is observed (a webhook/poll transition, a
// first-seen prev == nil record with Merged, or an existing pending
// entry), and a pair already merged before the archive lands never
// generates another observation — fetchPR/webhook see prev != nil with
// the persisted merged watermark, and fetchIssue's close transition
// needs an observed open → closed flip. The non-terminal solving/
// in_review row then strands until a human settles it. Accepted for
// fail-open (minting from a stale/misleading cache read is worse than a
// recoverable-by-human wedge), but stated explicitly: do not read the
// retry as covering this case.
// createdBy carries the archived session's Author (issue #873) — the
// resolved GitHub login the session's creation path recorded (proxy-headers
// principal for browser sessions, LookupBySlack/static-map login for Slack)
// — so the minted row attributes its creator; "" keeps the sentinel.
func (s *Server) ensureTaskForArchivedSession(ctx context.Context, repo string, issueNumber, prNumber int, cache archivedTaskCache, createdBy string) (string, bool) {
	repo = strings.TrimSpace(repo)
	if repo == "" {
		return "", false
	}
	if issueNumber > 0 {
		title, url := cache.issue.title, cache.issue.url
		if title == "" {
			title = fmt.Sprintf("issue #%d", issueNumber)
		}
		if url == "" {
			url = fmt.Sprintf("https://github.com/%s/issues/%d", repo, issueNumber)
		}
		status := state.TaskStatusSolving
		if cache.issue.terminal || (prNumber > 0 && cache.pr.terminal) {
			status = state.TaskStatusDone
		}
		return s.ensureTaskForPair(ctx, repo, issueNumber, autoTaskSpec{
			Title: title, URL: url, Status: status, CreatedBy: createdBy,
		})
	}
	if prNumber > 0 {
		title, url := cache.pr.title, cache.pr.url
		if title == "" {
			title = fmt.Sprintf("PR #%d", prNumber)
		}
		if url == "" {
			url = fmt.Sprintf("https://github.com/%s/pull/%d", repo, prNumber)
		}
		status := state.TaskStatusInReview
		if cache.pr.terminal {
			status = state.TaskStatusDone
		}
		return s.ensureTaskForPair(ctx, repo, prNumber, autoTaskSpec{
			Title: title, URL: url, Status: status, PRNumber: prNumber, CreatedBy: createdBy,
		})
	}
	return "", false
}

// autoTaskCacheInfo is the board-cache projection the archive mint needs for
// one (repo, number) pair: the cached title/ExternalRef.URL and whether the
// cached record is already terminal (issue closed / PR merged).
type autoTaskCacheInfo struct {
	title    string
	url      string
	terminal bool
}

// archivedTaskCache carries the board-cache facts the archive mint
// (ensureTaskForArchivedSession) needs for one session's (repo, issue, pr)
// triple. The caller resolves it BEFORE entering its state.Update
// transaction (resolveArchivedTaskCache) so no board-cache read ever runs
// inside the transaction; the zero value means "the cache knows nothing",
// and the mint falls back to the counted placeholder / non-terminal status.
type archivedTaskCache struct {
	issue autoTaskCacheInfo
	pr    autoTaskCacheInfo
}

// resolveArchivedTaskCache pre-resolves the board-cache facts for one
// archived session's (repo, issueNumber, prNumber) triple (issue #768
// review). It must be called OUTSIDE any state.Update transaction: on
// --role=web the fallback loads the shared BoardCacheStore snapshot from
// the Postgres pool, and a load inside an Update transaction risks pgx pool
// starvation (the transaction can hold while waiting for a connection that
// every other Update already holds). Fail-open: an unknown pair or a store
// error yields zero autoTaskCacheInfo entries.
func (s *Server) resolveArchivedTaskCache(ctx context.Context, repo string, issueNumber, prNumber int) archivedTaskCache {
	var c archivedTaskCache
	if issueNumber > 0 {
		c.issue = s.autoTaskCached(ctx, false, repo, issueNumber)
		if prNumber > 0 {
			c.pr = s.autoTaskCached(ctx, true, repo, prNumber)
		}
	} else if prNumber > 0 {
		c.pr = s.autoTaskCached(ctx, true, repo, prNumber)
	}
	return c
}

// autoTaskCached resolves the lazily-created task's title, ExternalRef.URL,
// and terminal state from an in-memory board-cache view (issue #768):
// the live TaskWatcher when one is wired (--role=all — pure in-memory
// getIssue/getPull, no store I/O), else the TTL-cached store-snapshot view
// the boardReader keeps (--role=web — a short-TTL, coalesced snapshot, not
// an uncached LoadBoardCache per call). Callers must keep this OUT of any
// state.Update transaction (see resolveArchivedTaskCache). Fail-open: no
// cache wired, a load error, or an unknown pair yields the zero value and
// the caller falls back to the counted placeholder / non-terminal status.
func (s *Server) autoTaskCached(ctx context.Context, isPR bool, repo string, number int) autoTaskCacheInfo {
	var w *TaskWatcher
	switch {
	case s.taskWatcher != nil:
		w = s.taskWatcher
	case s.boardReader != nil && s.boardReader.store != nil:
		view, err := s.boardReader.View(ctx)
		if err != nil {
			log.Printf("task auto: load board cache view for %s#%d: %v", repo, number, err)
			return autoTaskCacheInfo{}
		}
		w = view
	default:
		return autoTaskCacheInfo{}
	}
	if !isPR {
		if info := w.getIssue(repo, number); info != nil {
			return autoTaskCacheInfo{
				title:    strings.TrimSpace(info.Title),
				url:      strings.TrimSpace(info.HTMLURL),
				terminal: strings.EqualFold(strings.TrimSpace(info.State), "closed"),
			}
		}
		return autoTaskCacheInfo{}
	}
	if info := w.getPull(repo, number); info != nil {
		return autoTaskCacheInfo{
			title:    strings.TrimSpace(info.Title),
			url:      strings.TrimSpace(info.HTMLURL),
			terminal: info.Merged,
		}
	}
	return autoTaskCacheInfo{}
}

// issueLinkageNumbers returns the distinct positive issue numbers across
// every linkage form the hub records (IssueNumber, IssueNumbers, IssueRefs):
// the linkage surface the #738 multi-issue guard evaluates. Shared by
// stampTaskIDForSession and the archive lazy-stamp so both seams enforce the
// same single-issue rule.
func issueLinkageNumbers(meta *sessions.Metadata) map[int]struct{} {
	nums := map[int]struct{}{}
	if meta.IssueNumber > 0 {
		nums[meta.IssueNumber] = struct{}{}
	}
	for _, n := range meta.IssueNumbers {
		if n > 0 {
			nums[n] = struct{}{}
		}
	}
	for _, ref := range meta.IssueRefs {
		if ref.Number > 0 {
			nums[ref.Number] = struct{}{}
		}
	}
	return nums
}

// mayLazyStampTask reports whether the archive fresh-path lazy-creation seam
// (issue #768) may stamp the record's TaskID: the gate mirrors the #738 rule
// stampTaskIDForSession enforces — unstamped so far, not a planner session,
// and not multi-issue (stamping a session that links several issues would
// pick an arbitrary child). Evaluated against the pre-save metadata, whose
// IssueNumber/IssueNumbers/IssueRefs the hub has already finalized.
func mayLazyStampTask(meta *sessions.Metadata, kind sessions.Kind) bool {
	return meta.TaskID == "" && kind != sessions.KindPlanner && len(issueLinkageNumbers(meta)) <= 1
}

// stampTaskIDForSession stamps taskID on a session's hub-owned TaskID field
// (issue #768), gated on the #738 rule: planner sessions and multi-issue
// sessions are never stamped (a planner's IssueNumbers list every issue it
// spawned; one task_id would pick an arbitrary child). Best-effort and
// fail-open: a missing session, a store hiccup, or an existing stamp is
// logged/skipped, never propagated.
func (s *Server) stampTaskIDForSession(ctx context.Context, sessionID, taskID string) {
	if s == nil || s.state == nil || sessionID == "" || taskID == "" {
		return
	}
	meta, err := s.state.Get(ctx, sessionID)
	if err != nil || meta == nil || meta.TaskID != "" {
		return
	}
	if meta.SessionKind == sessions.KindPlanner || len(issueLinkageNumbers(meta)) > 1 {
		return
	}
	if _, err := s.state.Update(ctx, sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil || existing.TaskID != "" || existing.SessionKind == sessions.KindPlanner {
			return nil, nil // vanished, already stamped, or planner: no write
		}
		// The #738 multi-issue guard must be atomic with the write: a
		// concurrent linkIssueToSession can land between the pre-lock Get
		// above and this closure, so re-check the linkage set from
		// `existing` (mirroring the TaskID/SessionKind re-checks).
		if len(issueLinkageNumbers(existing)) > 1 {
			return nil, nil // went multi-issue after the read: no write
		}
		existing.TaskID = taskID
		return existing, nil
	}); err != nil {
		log.Printf("task auto: stamp session %s with task %s: %v", sessionID, taskID, err)
	}
}
