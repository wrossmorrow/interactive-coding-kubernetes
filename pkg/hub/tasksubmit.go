package hub

// Task-backed planner submission (issue #698): the submit pipeline over the
// hub-owned TaskStore. When a planner session has TaskStore tasks (issue
// #696), they win over the transcript HTML-marker draft path: issues are
// created from the tasks' stored title/body verbatim (no "Title:" regex),
// dependencies resolve natively over the task_dependencies join table +
// external_depends_on titles (topological order, "Depends on: <title>"
// lines rewritten to "Depends on #N" via resolveDraftDependencies), the
// created issue/PR linkage is stored on the task (external_ref), and the
// task lifecycle advances (submitted → queued/solving). When a session has
// zero tasks (older planner runs, chart versions without the task tooling),
// submission falls back to the legacy transcript path
// (SubmitPlannerDrafts) unchanged — the two sources are never mixed in one
// submission.
//
// This file also carries the internal dispatch routes the split topology
// (ingestor → web) drives through hub.DispatchClient:
//
//	GET  /internal/sessions/{id}/tasks        — list the session's tasks
//	POST /internal/tasks/{id}/submit          — submit one task ({mode})
//	POST /internal/sessions/{id}/tasks/submit — batch submit ({mode},
//	                                            optional task_ids subset)

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// taskSubmitExternalProvider is the ExternalRef.Provider the task-backed
// submission writes on every created issue.
const taskSubmitExternalProvider = "github"

// PlannerTasks returns every TaskStore task for a planner session (all
// lifecycle statuses, created_at order) — the read-only listing the task
// submit endpoints and the split-topology DispatchClient mirror. Sessions
// with no tasks (or no wired store) yield an empty list: callers treat that
// as "legacy transcript path" (issue #698's fallback contract).
func (s *Server) PlannerTasks(ctx context.Context, sessionID string) ([]state.Task, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, errors.New("session id is required")
	}
	// Require the session to exist: an unknown id is an error, not an empty
	// listing (same check PlannerDrafts does up front).
	if _, err := s.state.Get(ctx, sessionID); err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			return nil, fmt.Errorf("session %s not found", sessionID)
		}
		return nil, fmt.Errorf("read session metadata: %w", err)
	}
	if s.tasks == nil {
		return []state.Task{}, nil
	}
	tasks, err := s.tasks.ListTasks(ctx, sessionID)
	if err != nil {
		return nil, fmt.Errorf("list session tasks: %w", err)
	}
	return tasks, nil
}

// SubmitTask submits a single task through the task-backed pipeline
// (POST /internal/tasks/{id}/submit): the task's session is resolved from
// its own row and only that task is submitted, with mode ""/solve/queue
// selecting the follow-up exactly like SubmitPlannerDrafts.
func (s *Server) SubmitTask(ctx context.Context, taskID, mode string) ([]PlannerDraftSubmission, error) {
	if !validPlannerDraftMode(mode) {
		return nil, invalidPlannerSubmitModeError(mode)
	}
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return nil, errors.New("task id is required")
	}
	if s.tasks == nil {
		return nil, errors.New("hub has no task store configured; cannot submit tasks")
	}
	task, err := s.tasks.GetTask(ctx, taskID)
	if err != nil {
		if errors.Is(err, state.ErrTaskNotFound) {
			return nil, fmt.Errorf("task %s not found", taskID)
		}
		return nil, fmt.Errorf("read task %s: %w", taskID, err)
	}
	return s.submitTasksEntry(ctx, task.PlannerSessionID, mode, []string{taskID})
}

// SubmitTasks submits a planner session's TaskStore tasks as GitHub issues,
// in native dependency order (issue #698): taskIDs == nil submits every
// submittable task, otherwise only the addressed tasks (each id must belong
// to the session). Abandoned tasks are never submitted (the abandon_draft
// invariant), whether the batch is whole or addressed by explicit ids.
// Dependencies resolve over the task_dependencies join table and
// external_depends_on titles; tasks whose dependencies are satisfied get
// the mode's follow-up (/solve in solve mode, the queued-solve label in
// queue mode), tasks with still-unsubmittable dependencies are queued
// instead. When the session has zero tasks and taskIDs is nil the call
// falls back to the legacy transcript draft path (SubmitPlannerDrafts)
// unchanged; explicit task_ids on a taskless session fail closed.
func (s *Server) SubmitTasks(ctx context.Context, sessionID, mode string, taskIDs []string) ([]PlannerDraftSubmission, error) {
	return s.submitTasksEntry(ctx, sessionID, mode, taskIDs)
}

// invalidPlannerSubmitModeError is the shared mode-validation error (the
// same wording the transcript path uses).
func invalidPlannerSubmitModeError(mode string) error {
	return fmt.Errorf("invalid submit mode %q: want one of \"\" (create only), %q, %q", mode, PlannerDraftModeSolve, PlannerDraftModeQueue)
}

// submitTasksEntry is the shared entry point of SubmitTasks/SubmitTask:
// validation, the zero-tasks legacy fallback (before any lock, since the
// legacy pipeline takes submitSessionMutex itself), then the task pipeline
// under the session mutex.
func (s *Server) submitTasksEntry(ctx context.Context, sessionID, mode string, taskIDs []string) ([]PlannerDraftSubmission, error) {
	if !validPlannerDraftMode(mode) {
		return nil, invalidPlannerSubmitModeError(mode)
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, errors.New("session id is required")
	}
	tasks, err := s.PlannerTasks(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		if taskIDs != nil {
			// Explicit ids never fall through to the transcript fallback:
			// a taskless session has no task to address, so fail closed
			// instead of submitting the whole transcript draft chain.
			return nil, fmt.Errorf("none of the requested tasks exist in session %s (session has no tasks)", sessionID)
		}
		// Legacy fallback (issue #698): a session with no tasks — older
		// planner runs, chart versions without the task tooling — submits
		// through the transcript HTML-marker path unchanged. submitPlannerDrafts
		// re-checks the store itself and takes the session mutex, so no lock
		// is held on this branch.
		return s.submitPlannerDrafts(ctx, sessionID, mode, nil, nil)
	}
	// Task-backed submission: serialize concurrent submissions for the same
	// session exactly like the transcript pipeline (submitTaskDrafts runs
	// unlocked under this lock).
	mu := submitSessionMutex(sessionID)
	mu.Lock()
	defer mu.Unlock()
	meta, err := s.state.Get(ctx, sessionID)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			return nil, fmt.Errorf("session %s not found", sessionID)
		}
		return nil, fmt.Errorf("read session metadata: %w", err)
	}
	repo := strings.TrimSpace(meta.Repo)
	if !validBoardRepo(repo) {
		return nil, fmt.Errorf("session %s has no valid repo; cannot submit its tasks", sessionID)
	}
	if s.githubAppTokenProvider == nil {
		return nil, errors.New("hub has no GitHub App token provider configured; cannot submit tasks")
	}
	selected, err := selectTasksForSubmit(tasks, taskIDs)
	if err != nil {
		return nil, err
	}
	return s.submitTaskDrafts(ctx, sessionID, mode, meta, selected)
}

// taskSelectionForSubmit maps a legacy draft-index selection onto the task
// list: nil indices select every task; otherwise indices must be unique and
// in range, and both the selected tasks (ascending, created_at order) and
// the sorted indices are returned so the caller can verify per-index
// fingerprints (issue #656 review seam) against the task titles.
func taskSelectionForSubmit(tasks []state.Task, indices []int) ([]state.Task, []int, error) {
	if indices == nil {
		return tasks, nil, nil
	}
	indices = slices.Clone(indices)
	slices.Sort(indices)
	seen := map[int]bool{}
	selected := make([]state.Task, 0, len(indices))
	for _, idx := range indices {
		if idx < 0 || idx >= len(tasks) || seen[idx] {
			return nil, nil, fmt.Errorf("draft index %d out of range or duplicated (session has %d tasks)", idx, len(tasks))
		}
		seen[idx] = true
		selected = append(selected, tasks[idx])
	}
	return selected, indices, nil
}

// taskSubmittable reports whether the task-backed submission pipeline may
// pick a task up. Abandoned drafts are excluded everywhere: the abandon_draft
// MCP tool's invariant is "abandoned means do-not-submit", so an abandoned
// task is never filed as a GitHub issue (its row remains listable, but every
// submission path filters it out).
func taskSubmittable(t state.Task) bool {
	return t.Status != state.TaskStatusAbandoned
}

// taskReDispatchSuppressed reports whether the submission pipeline must skip
// a task's mode follow-up dispatch (the /solve comment or the queued-solve
// label) instead of re-attempting it. Done tasks are selected for submission
// like every other non-abandoned row, but a backfilled done task (taskbackfill
// marks closed issues as done with an external_ref and no submission-ledger
// entry) has its issue closed by definition: a solve-mode re-submit would
// post /solve onto a closed issue and a queue-mode re-submit would re-apply
// the queued-solve label. The non-downgrading status write
// (retainLaterTaskStatus) keeps the row at done, but only this gate stops the
// dispatch side effects themselves. The reuse branch's session-link and
// external_ref heal still runs for these tasks.
func taskReDispatchSuppressed(t state.Task) bool {
	return t.Status == state.TaskStatusDone
}

// selectTasksForSubmit resolves the requested task-id subset against the
// session's full task list: nil taskIDs select every submittable task;
// otherwise each id must exist (unknown ids fail before anything is created)
// and the selection is returned in the list's created_at order so dependency
// resolution stays deterministic. Abandoned tasks are excluded in both
// modes (explicitly listing an abandoned task is a no-op for it, never a
// submission).
func selectTasksForSubmit(tasks []state.Task, taskIDs []string) ([]state.Task, error) {
	if taskIDs == nil {
		selected := make([]state.Task, 0, len(tasks))
		for _, t := range tasks {
			if taskSubmittable(t) {
				selected = append(selected, t)
			}
		}
		return selected, nil
	}
	byID := make(map[string]state.Task, len(tasks))
	for _, t := range tasks {
		byID[t.ID] = t
	}
	wanted := make(map[string]struct{}, len(taskIDs))
	for _, id := range taskIDs {
		id = strings.TrimSpace(id)
		if _, ok := byID[id]; !ok {
			return nil, fmt.Errorf("task %s not found in the session's tasks", id)
		}
		wanted[id] = struct{}{}
	}
	selected := make([]state.Task, 0, len(wanted))
	for _, t := range tasks {
		if _, ok := wanted[t.ID]; ok && taskSubmittable(t) {
			selected = append(selected, t)
		}
	}
	return selected, nil
}

// taskDepNode is one selected task paired with its native dependencies
// (the task_dependencies join table forward lookup).
type taskDepNode struct {
	task state.Task
	deps []state.Task // internal dependency tasks (may include non-selected ones)
}

// submitTaskDrafts is the task-backed submission core (the caller holds
// submitSessionMutex(sessionID)): selected tasks are topologically ordered
// over the dependency join table, each issue is created from the task's
// stored title/body, "Depends on: <title>" lines rewrite to "Depends on #N"
// for resolved dependencies (resolveDraftDependencies), and each task gets
// its external_ref + lifecycle status.
func (s *Server) submitTaskDrafts(ctx context.Context, sessionID, mode string, meta *sessions.Metadata, selected []state.Task) ([]PlannerDraftSubmission, error) {
	if len(selected) == 0 {
		return nil, errors.New("no tasks selected for submission")
	}
	for _, t := range selected {
		if strings.TrimSpace(t.Title) == "" {
			return nil, fmt.Errorf("task %s has no title; fix the task and retry", t.ID)
		}
	}
	// NOTE: no unconditional clearWaveWrapUpStamp here (issue #865 review):
	// an all-reused batch (every selected task already submitted) and a batch
	// that fails before creating anything add no new wave, and clearing the
	// guard there would let a later re-entry re-fire the wrap-up for the
	// already-wrapped wave. The clear runs only in the newly-created branch
	// below, where a genuinely new issue (hence a new wave) actually exists.
	repo := strings.TrimSpace(meta.Repo)
	tok, err := s.githubAppTokenProvider.Token(ctx)
	if err != nil {
		return nil, fmt.Errorf("mint GitHub App token: %w", err)
	}
	// Native dependency graph: one forward lookup per selected task over
	// the join table, then a deterministic topological order (earliest
	// created wins ties) with cycle rejection — defensive here; the MCP
	// write layer rejects cycles at creation time.
	nodes := make([]taskDepNode, 0, len(selected))
	for _, t := range selected {
		deps, err := s.tasks.ListDependencies(ctx, t.ID)
		if err != nil {
			return nil, fmt.Errorf("load dependencies of task %s: %w", t.ID, err)
		}
		nodes = append(nodes, taskDepNode{task: t, deps: deps})
	}
	order, err := topoOrderTaskNodes(nodes)
	if err != nil {
		return nil, err
	}
	// Dependency resolution map + submission ledger, seeded so a retried
	// chain resolves dependencies onto the issues earlier attempts (or the
	// task rows' external_refs) already created: hub-owned SubmittedDrafts
	// first, then any task external_ref the ledger does not carry (an
	// external_ref overwrite must never drop the ledger's dispatch flags).
	resolved := map[string]int{}
	ledger := map[string]sessions.SubmittedDraft{}
	seedTaskResolution := func(title string, num int, url string, solve, queued bool) {
		k := strings.ToLower(strings.TrimSpace(title))
		if k == "" || num <= 0 {
			return
		}
		resolved[k] = num
		ledger[k] = sessions.SubmittedDraft{Title: title, IssueNumber: num, HTMLURL: url, SolveDispatched: solve, QueuedDispatched: queued}
	}
	for _, t := range selected {
		if t.ExternalRef != nil {
			seedTaskResolution(t.Title, t.ExternalRef.Number, t.ExternalRef.URL, false, false)
		}
	}
	for _, node := range nodes {
		for _, d := range node.deps {
			if d.Status == state.TaskStatusAbandoned {
				continue
			}
			if d.ExternalRef != nil && d.ExternalRef.Number > 0 {
				if k := strings.ToLower(strings.TrimSpace(d.Title)); k != "" {
					resolved[k] = d.ExternalRef.Number
				}
			}
		}
	}
	for _, sub := range meta.SubmittedDrafts {
		seedTaskResolution(sub.Title, sub.IssueNumber, sub.HTMLURL, sub.SolveDispatched, sub.QueuedDispatched)
	}
	// Dependency-gate carve-out set (issue #732): task ids of tasks this batch
	// newly created and solve-dispatched. The carve-out applies strictly to
	// deps newly created and solve-dispatched in the current batch; queued,
	// blocked, and pre-existing deps are never carved out. The reuse/re-dispatch
	// branch below intentionally neither consults nor populates this set: the
	// gate applies to every dispatch after creation, so re-dispatched chains
	// get no in-batch carve-out.
	createdDispatchedInBatch := make(map[string]struct{}, len(selected))
	blockedInBatch := make(map[string]string)
	var subs []PlannerDraftSubmission
	for _, node := range order {
		task := node.task
		title := strings.TrimSpace(task.Title)
		key := strings.ToLower(title)
		prior, hasLedger := ledger[key]
		haveRef := task.ExternalRef != nil && task.ExternalRef.Number > 0
		if haveRef || (hasLedger && prior.IssueNumber > 0) {
			// Already submitted (this task's external_ref or an earlier
			// submission of this session): report it without re-creating the
			// issue or re-dispatching — unless a dispatch flag shows the
			// follow-up never landed, in which case it is re-attempted so a
			// failed dispatch stays recoverable (same contract as the
			// transcript path's ledger retry). Done tasks are exempt from the
			// re-attempt: their issue is closed by definition (see
			// taskReDispatchSuppressed), so /solve or the queued-solve label
			// must never land on them again; the link/ref heal below still runs.
			number, htmlURL := prior.IssueNumber, prior.HTMLURL
			if haveRef {
				number, htmlURL = task.ExternalRef.Number, task.ExternalRef.URL
			}
			sub := PlannerDraftSubmission{
				Title:       title,
				IssueNumber: number,
				HTMLURL:     htmlURL,
				Reused:      true,
				Solve:       prior.SolveDispatched,
				Queued:      prior.QueuedDispatched,
			}
			// Heal a missing issue↔session link and a lost external_ref on a
			// retry, mirroring the transcript path's link-heal discipline.
			if !sessionIssueLinked(meta, repo, number) {
				s.linkIssueToSession(ctx, sessionID, number, repo)
			}
			if !haveRef {
				s.setTaskSubmission(ctx, task.ID, &state.TaskExternalRef{Provider: taskSubmitExternalProvider, Number: number, URL: htmlURL}, "")
			}
			if mode == PlannerDraftModeSolve && !prior.SolveDispatched && !taskReDispatchSuppressed(task) {
				// Dependency gate (issue #732): a solve-mode re-dispatch requires every
				// non-abandoned internal dep task to be done; blocks report in the
				// submission result instead of erroring the batch. No in-batch carve-out
				// here: gating applies to all dispatches after creation.
				if blockers := s.taskDispatchBlockers(ctx, task.ID); len(blockers) > 0 {
					sub.BlockedBy = formatDispatchBlockers(blockers)
					blockedInBatch[key] = sub.BlockedBy
					subs = append(subs, sub)
					continue
				}
				if reason := blockedInBatch[key]; reason != "" {
					sub.BlockedBy = reason
					subs = append(subs, sub)
					continue
				}
				if err := s.postSolveComment(ctx, tok, repo, number); err != nil {
					return append(subs, sub), fmt.Errorf("issue #%d exists but re-dispatching its /solve comment failed: %w", number, err)
				}
				sub.Solve = true
				prior.SolveDispatched = true
				ledger[key] = prior
				s.recordSubmittedDraft(ctx, sessionID, title, number, htmlURL, true, prior.QueuedDispatched)
				s.setTaskSubmission(ctx, task.ID, nil, state.TaskStatusSolving)
			}
			if mode == PlannerDraftModeQueue && !prior.QueuedDispatched && !taskReDispatchSuppressed(task) {
				if err := s.applyQueuedSolveLabel(ctx, tok, repo, number); err != nil {
					return append(subs, sub), fmt.Errorf("issue #%d exists but re-applying its queued-solve label failed: %w", number, err)
				}
				sub.Queued = true
				prior.QueuedDispatched = true
				ledger[key] = prior
				s.recordSubmittedDraft(ctx, sessionID, title, number, htmlURL, prior.SolveDispatched, true)
				s.setTaskSubmission(ctx, task.ID, nil, state.TaskStatusQueued)
			}
			subs = append(subs, sub)
			continue
		}
		body := resolveDraftDependencies(task.Body, resolved)
		body = injectTaskDependencyLines(body, node.deps, resolved)
		var created struct {
			Number  int    `json:"number"`
			HTMLURL string `json:"html_url"`
		}
		if err := s.githubPost(ctx, tok, s.githubPath(repo, "issues"), map[string]any{
			"title": title,
			"body":  body,
		}, &created); err != nil {
			return subs, fmt.Errorf("create issue %q: %w", title, err)
		}
		resolved[key] = created.Number
		// Best-effort, fail-open: an unknown session or store hiccup must
		// not fail the submission (linkIssueToSession logs internally).
		s.linkIssueToSession(ctx, sessionID, created.Number, repo)
		// Record the created issue in the hub-owned submission ledger and
		// the task's external_ref BEFORE the mode follow-up, so a failure
		// anywhere after the create still makes a retry idempotent for this
		// task (the reaction/UI paths keep reading the ledger during the
		// transition).
		s.recordSubmittedDraft(ctx, sessionID, title, created.Number, created.HTMLURL, false, false)
		s.setTaskSubmission(ctx, task.ID, &state.TaskExternalRef{Provider: taskSubmitExternalProvider, Number: created.Number, URL: created.HTMLURL}, state.TaskStatusSubmitted)
		// A newly created issue opens a genuinely new wave (issue #865):
		// clear the previous wave's WaveWrapUpAt stamp so the wrap-up
		// re-fires when this wave completes. The new task is now non-terminal,
		// so a later submission failure leaving the wave incomplete simply
		// defers the wrap-up; only this created branch clears — reused and
		// pre-failed batches never touch the guard. The clear is idempotent,
		// so a multi-task batch clearing it once per create is a no-op after
		// the first. The helper runs its Update on a request-detached, bounded
		// ctx (issue #865 review), so this route ctx being canceled on client
		// disconnect cannot strand the wave-1 stamp. The caller holds
		// submitSessionMutex(sessionID).
		s.clearWaveWrapUpStamp(ctx, sessionID)
		ledger[key] = sessions.SubmittedDraft{Title: title, IssueNumber: created.Number, HTMLURL: created.HTMLURL}
		sub := PlannerDraftSubmission{Title: title, IssueNumber: created.Number, HTMLURL: created.HTMLURL}
		status := state.TaskStatusSubmitted
		// Dependency gate (issue #732), first-dispatch branch: solve mode must
		// not /solve while any internal dep predating this batch is not done —
		// otherwise the gate could be sidestepped by submitting the dependent
		// task in a later batch (its dep resolves via the dep's external_ref,
		// yet the dep is still solving). In-batch-created deps stay under the
		// first-batch carve-out. A blocked task falls through to the queued
		// path below and reports the blockers in the submission result.
		depsResolved := taskDepsSatisfied(node, key, resolved)
		var createBlockers []state.Task
		if mode == PlannerDraftModeSolve && depsResolved {
			createBlockers = s.taskCreateDispatchBlockers(ctx, task.ID, createdDispatchedInBatch)
		}
		switch {
		case mode == PlannerDraftModeSolve && depsResolved && len(createBlockers) == 0:
			if err := s.postSolveComment(ctx, tok, repo, created.Number); err != nil {
				return append(subs, sub), fmt.Errorf("issue #%d created but /solve comment failed: %w", created.Number, err)
			}
			createdDispatchedInBatch[task.ID] = struct{}{}
			sub.Solve = true
			// Fold the dispatch outcome into the in-memory ledger so a
			// later same-titled task in this batch takes the reuse branch
			// instead of re-posting /solve (mirrors the transcript path).
			if e, ok := ledger[key]; ok {
				e.SolveDispatched = true
				ledger[key] = e
			}
			s.recordSubmittedDraft(ctx, sessionID, title, created.Number, created.HTMLURL, true, false)
			status = state.TaskStatusSolving
		case mode == PlannerDraftModeQueue, mode == PlannerDraftModeSolve && (!depsResolved || len(createBlockers) > 0):
			// Queue mode queues everything; solve mode queues the tasks whose
			// dependencies are still unsubmittable (unselected, not yet
			// created, or unresolvable external titles) or whose pre-existing
			// deps are not done (the dependency gate above), so they only
			// run once their dependencies close.
			if len(createBlockers) > 0 {
				sub.BlockedBy = formatDispatchBlockers(createBlockers)
				blockedInBatch[key] = sub.BlockedBy
			}
			if err := s.applyQueuedSolveLabel(ctx, tok, repo, created.Number); err != nil {
				log.Printf("task submit: add queued-solve label to %s issue #%d: %v", repo, created.Number, err)
				sub.QueueLabelFailed = true
			} else {
				sub.Queued = true
				// Fold the dispatch outcome into the in-memory ledger so a
				// later same-titled task in this batch reuses the issue
				// without re-applying the label.
				if e, ok := ledger[key]; ok {
					e.QueuedDispatched = true
					ledger[key] = e
				}
				s.recordSubmittedDraft(ctx, sessionID, title, created.Number, created.HTMLURL, false, true)
			}
			status = state.TaskStatusQueued
		}
		s.setTaskSubmission(ctx, task.ID, nil, status)
		s.publishIssueCreated(repo, created.Number, created.HTMLURL, title, sessionID, sub.Solve, sub.Queued)
		subs = append(subs, sub)
	}
	return subs, nil
}

var taskDepIssueNumRe = regexp.MustCompile(`#(\d+)`)

// injectTaskDependencyLines prepends "Depends on #<n>" lines for native
// task_dependencies whose upstream issue number is known (via ExternalRef or
// resolved) and not already cited on a Depends on / Blocked by line in body.
// Abandoned dependencies impose no ordering constraint and are skipped.
func injectTaskDependencyLines(body string, deps []state.Task, resolved map[string]int) string {
	if len(deps) == 0 {
		return body
	}
	seen := map[int]bool{}
	for _, dep := range parseDependencyLines(body) {
		for _, m := range taskDepIssueNumRe.FindAllStringSubmatch(dep.target, -1) {
			if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
				seen[n] = true
			}
		}
	}
	var added []string
	for _, d := range deps {
		if d.Status == state.TaskStatusAbandoned {
			continue
		}
		var n int
		if d.ExternalRef != nil && d.ExternalRef.Number > 0 {
			n = d.ExternalRef.Number
		} else {
			n = resolved[strings.ToLower(strings.TrimSpace(d.Title))]
		}
		if n <= 0 || seen[n] {
			continue
		}
		seen[n] = true
		added = append(added, fmt.Sprintf("Depends on #%d", n))
	}
	if len(added) == 0 {
		return body
	}
	if strings.TrimSpace(body) == "" {
		return strings.Join(added, "\n")
	}
	return strings.Join(added, "\n") + "\n\n" + body
}

// taskDepsSatisfied reports whether every dependency of node resolves to a
// created issue number through resolved: an internal dependency created
// earlier in this batch (or from this session's ledger/external_ref), and
// an external "Depends on: <title>" reference resolved through this
// session's own ledger. A dependency with no resolvable issue number leaves
// the task unsubmittable-now (queued instead of dispatched).
//
// Abandoned internal dependencies are treated as satisfied: selectTasksForSubmit
// never files an abandoned draft, so its title can never enter resolved and
// the dependency could otherwise stall the task on a queued-solve label
// forever. Abandonment means do-not-submit — an abandoned blocker imposes
// no ordering constraint.
func taskDepsSatisfied(node taskDepNode, ownKey string, resolved map[string]int) bool {
	for _, d := range node.deps {
		if d.Status == state.TaskStatusAbandoned {
			continue
		}
		if resolved[strings.ToLower(strings.TrimSpace(d.Title))] <= 0 {
			return false
		}
	}
	for _, x := range node.task.ExternalDependsOn {
		x = strings.ToLower(strings.TrimSpace(x))
		if x == "" || x == ownKey {
			continue
		}
		if resolved[x] <= 0 {
			return false
		}
	}
	return true
}

// topoOrderTaskNodes orders nodes so every task follows its in-selection
// dependencies (Kahn's algorithm; the input order — created_at ASC from the
// store — breaks ties deterministically). A dependency cycle among the
// nodes is rejected before any GitHub call.
func topoOrderTaskNodes(nodes []taskDepNode) ([]taskDepNode, error) {
	inSelection := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		inSelection[n.task.ID] = struct{}{}
	}
	emitted := make(map[string]struct{}, len(nodes))
	order := make([]taskDepNode, 0, len(nodes))
	for len(order) < len(nodes) {
		progressed := false
		for _, n := range nodes {
			if _, done := emitted[n.task.ID]; done {
				continue
			}
			ready := true
			for _, d := range n.deps {
				if _, sel := inSelection[d.ID]; sel {
					if _, done := emitted[d.ID]; !done {
						ready = false
						break
					}
				}
			}
			if ready {
				emitted[n.task.ID] = struct{}{}
				order = append(order, n)
				progressed = true
				break
			}
		}
		if !progressed {
			var stuck []string
			for _, n := range nodes {
				if _, done := emitted[n.task.ID]; !done {
					stuck = append(stuck, n.task.ID)
				}
			}
			return nil, fmt.Errorf("task dependency cycle detected among %s; nothing was submitted", strings.Join(stuck, ", "))
		}
	}
	return order, nil
}

// retainLaterTaskStatus reports whether prev is a later lifecycle stage
// than the status a caller wants to write, so the write must not downgrade
// it. The guards today: in_review (set when the task's issue got a PR —
// applyPRReviewTransition advances submitted/queued/solving → in_review,
// issue #763) and the terminal states done/abandoned supersede the
// pre-dispatch statuses a submission write would set. Without this, a retry
// whose issue already carries an open PR — e.g. solve-mode re-dispatch
// after a failed postSolveComment — would silently regress the board from
// in_review back to solving/queued, and the consumed PR-open event
// (watermarks + PRNumber already set) would never re-flip it; a re-submit
// over a done task with no submission-ledger entry (e.g. a backfilled done
// task) would do the same to done and re-post /solve on a closed issue.
func retainLaterTaskStatus(prev, next state.TaskStatus) bool {
	if prev != state.TaskStatusInReview && prev != state.TaskStatusDone && prev != state.TaskStatusAbandoned {
		return false
	}
	switch next {
	case state.TaskStatusSubmitted, state.TaskStatusQueued, state.TaskStatusSolving:
		return true
	}
	return false
}

// setTaskSubmission writes the task's external_ref and/or lifecycle status
// after an issue create/dispatch (issue #698). The status write is
// non-downgrading: an in_review/done/abandoned task keeps its status when
// the caller asks for submitted/queued/solving (retainLaterTaskStatus,
// issue #763 review).
// Best-effort with a logged failure — the issue exists and the hub-owned
// SubmittedDrafts ledger (written before this call) keeps a retry
// idempotent either way.
func (s *Server) setTaskSubmission(ctx context.Context, taskID string, ref *state.TaskExternalRef, status state.TaskStatus) {
	if s.tasks == nil {
		return
	}
	if _, err := s.tasks.UpdateTask(ctx, taskID, func(t *state.Task) (*state.Task, error) {
		if t == nil {
			return nil, nil
		}
		if ref != nil {
			r := *ref
			t.ExternalRef = &r
		}
		if status != "" && !retainLaterTaskStatus(t.Status, status) {
			t.Status = status
		}
		return t, nil
	}); err != nil {
		log.Printf("task submit: update task %s (status %q): %v", taskID, status, err)
	}
}

// ── internal dispatch routes (issue #698) ──

// handleInternalDispatchTasks lists a session's TaskStore tasks (all
// statuses) so a storeless ingestor replica can drive the task submit
// surface through the web tier (which owns the stores and Spawner).
func (s *Server) handleInternalDispatchTasks(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	id := r.PathValue("id")
	if id == "" {
		id = dispatchPathID(r.URL.Path)
	}
	tasks, err := s.PlannerTasks(r.Context(), id)
	if err != nil {
		status := http.StatusInternalServerError
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if tasks == nil {
		tasks = []state.Task{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "tasks": tasks})
}

// handleInternalDispatchSubmitTask submits a single task ({mode}) through
// the web tier (which owns the object store, Spawner, and GitHub App token
// provider). Non-2xx responses preserve partial submissions so callers can
// report already-created issues across the HTTP hop.
func (s *Server) handleInternalDispatchSubmitTask(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	id := r.PathValue("id")
	if id == "" {
		id = dispatchTaskPathID(r.URL.Path)
	}
	var req struct {
		Mode string `json:"mode"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, internalDispatchMaxBodyBytes)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "bad request: " + err.Error()})
		return
	}
	subs, err := s.SubmitTask(r.Context(), id, req.Mode)
	if err != nil {
		writeJSON(w, submitDraftsHTTPStatus(err), map[string]any{"success": false, "error": err.Error(), "submissions": subs})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "submissions": subs})
}

// handleInternalDispatchSubmitTasks batch-submits a session's tasks
// ({mode}, optional task_ids subset) through the web tier, mirroring the
// batch submit-drafts shape: all submittable tasks when task_ids is absent
// (or an empty list), the selected subset otherwise (abandoned tasks are
// never submitted). Zero-task sessions fall back to the legacy transcript
// submit path inside the pipeline (issue #698); explicit non-empty task_ids
// against a taskless session fail closed instead.
func (s *Server) handleInternalDispatchSubmitTasks(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	id := r.PathValue("id")
	if id == "" {
		id = dispatchPathID(r.URL.Path)
	}
	var req struct {
		Mode    string    `json:"mode"`
		TaskIDs *[]string `json:"task_ids"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, internalDispatchMaxBodyBytes)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "bad request: " + err.Error()})
		return
	}
	// An explicit empty task_ids list behaves like an absent field: submit
	// every task (matching the documented contract; issue #713 review).
	var taskIDs []string
	if req.TaskIDs != nil && len(*req.TaskIDs) > 0 {
		taskIDs = *req.TaskIDs
	}
	subs, err := s.SubmitTasks(r.Context(), id, req.Mode, taskIDs)
	if err != nil {
		writeJSON(w, submitDraftsHTTPStatus(err), map[string]any{"success": false, "error": err.Error(), "submissions": subs})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "submissions": subs})
}

// dispatchTaskPathID extracts the task id from an internal task-dispatch
// path (/internal/tasks/{id}/submit) for callers that bypass ServeMux.
func dispatchTaskPathID(path string) string {
	segs := strings.Split(strings.Trim(path, "/"), "/")
	if len(segs) == 4 && segs[0] == "internal" && segs[1] == "tasks" && segs[3] == "submit" {
		return segs[2]
	}
	return ""
}
