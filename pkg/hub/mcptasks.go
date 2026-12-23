// mcptasks.go holds the structured planner-draft MCP write tools (issue
// #697): create_draft / update_draft / abandon_draft / list_drafts, backed
// by the hub-owned state.TaskStore from issue #696. They replace the
// fragile transcript-regex re-parse of raw issue-draft marker blocks with a
// first-class structured channel for planner sessions to author and revise
// their own drafts.
//
// Gating: the four tools are accepted ONLY for the derived per-session
// planner MCP bearer tokens (MCPToken.SessionOwnerID, set exclusively by
// derivedMCPToken; statically configured MCP tokens carry none and stay
// strictly read-only). The repo is always taken from the token's signed
// single-repo claim, never from tool arguments. These tools never perform
// GitHub writes: they only manage hub-side Task rows — issue creation stays
// on the user's submit path.
package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// mcpPlannerDraftScope resolves the (session, repo) scope of the planner
// draft write tools from the caller token. Only derived per-session tokens
// qualify; static tokens, a missing task store, or a token that is not
// strictly single-repo all fail closed with an MCP error result.
func (s *Server) mcpPlannerDraftScope(tok *MCPToken) (sessionID, repo string, errRes mcpToolResult, ok bool) {
	if tok == nil || strings.TrimSpace(tok.SessionOwnerID) == "" {
		return "", "", mcpErrorResult("planner draft tools (create_draft, update_draft, abandon_draft, list_drafts) are only available with a per-session planner MCP token; statically configured MCP tokens are strictly read-only"), false
	}
	if s.tasks == nil {
		return "", "", mcpErrorResult("planner draft tools are unavailable: this hub has no task store configured"), false
	}
	// Derived tokens are single-repo by construction; anything else here
	// would mean a mis-synthesized scope — fail closed rather than guess.
	if len(tok.Repos) != 1 || strings.TrimSpace(tok.Repos[0]) == "" || tok.Repos[0] == "*" {
		return "", "", mcpErrorResult("planner draft tools require a single-repo per-session MCP token"), false
	}
	return tok.SessionOwnerID, tok.Repos[0], mcpToolResult{}, true
}

// mcpLoadOwnDraft loads taskID and enforces draft ownership: the task must
// exist and belong to the calling session's repo. Tasks in another session
// or repo answer the generic "task not found or access denied" error so a
// planner cannot probe for other sessions' task ids.
func (s *Server) mcpLoadOwnDraft(ctx context.Context, taskID, sessionID, repo string) (*state.Task, error) {
	t, err := s.tasks.GetTask(ctx, taskID)
	if err != nil {
		return nil, errors.New("task not found or access denied")
	}
	if t.PlannerSessionID != sessionID || !strings.EqualFold(strings.TrimSpace(t.Repo), repo) {
		return nil, errors.New("task not found or access denied")
	}
	return t, nil
}

// validateMCPDraftText enforces the drafted-issue layout on a
// planner-supplied title/body with the same regexes the legacy marker-block
// parser uses (pkg/hub/plannerdrafts.go): the title must be non-empty and
// the body must be non-empty and carry the required "## Problem" section.
func validateMCPDraftText(title, body string) error {
	if strings.TrimSpace(title) == "" {
		return errors.New("title must not be empty")
	}
	if strings.TrimSpace(body) == "" {
		return errors.New("body must not be empty")
	}
	if !draftProblemRegex.MatchString(body) {
		return errors.New(`body must include a "## Problem" section (the drafted-issue layout: ## Problem, ## Requested Changes, ## Verification)`)
	}
	return nil
}

// validateMCPDraftDeps validates the shape and ownership of a proposed
// depends_on_task_ids set for taskID (empty on create: the new task has no
// id yet) within sessionID's repo: every id must reference an existing task
// in the same session and repo, and there must be no self-dependency.
// Returns the de-duplicated, trimmed id list on success.
//
// Cycle detection is NOT here: it lives in TaskStore.SetDependenciesChecked,
// which runs the cycle walk and the dependency replace atomically under the
// store's own serialization (a process mutex for MemoryTaskStore, a
// graph-wide advisory-lock transaction for PostgresTaskStore) — an
// in-process hub mutex could not serialize the multi-replica case anyway.
func (s *Server) validateMCPDraftDeps(ctx context.Context, taskID string, deps []string, sessionID, repo string) ([]string, error) {
	cleaned := make([]string, 0, len(deps))
	seen := make(map[string]struct{}, len(deps))
	for _, dep := range deps {
		dep = strings.TrimSpace(dep)
		if dep == "" {
			return nil, errors.New("depends_on_task_ids must not contain empty task ids")
		}
		if taskID != "" && dep == taskID {
			return nil, fmt.Errorf("task %s cannot depend on itself", taskID)
		}
		if _, dup := seen[dep]; dup {
			continue
		}
		seen[dep] = struct{}{}
		t, err := s.tasks.GetTask(ctx, dep)
		if err != nil {
			if errors.Is(err, state.ErrTaskNotFound) {
				return nil, fmt.Errorf("depends_on_task_ids: unknown task %q", dep)
			}
			return nil, fmt.Errorf("depends_on_task_ids: %w", err)
		}
		if t.PlannerSessionID != sessionID {
			return nil, fmt.Errorf("depends_on_task_ids: task %q belongs to another session", dep)
		}
		if !strings.EqualFold(strings.TrimSpace(t.Repo), repo) {
			return nil, fmt.Errorf("depends_on_task_ids: task %q belongs to another repo", dep)
		}
		cleaned = append(cleaned, dep)
	}
	return cleaned, nil
}

// mcpDraftSummary renders a Task as the compact MCP draft payload (id,
// title, status, external_ref, timestamps; deps optionally listed when the
// caller knows the resolved dependency set).
func mcpDraftSummary(t state.Task, deps []string) map[string]any {
	out := map[string]any{
		"id":         t.ID,
		"title":      t.Title,
		"status":     string(t.Status),
		"created_at": t.CreatedAt.UTC().Format("2006-01-02T15:04:05Z"),
		"updated_at": t.UpdatedAt.UTC().Format("2006-01-02T15:04:05Z"),
	}
	if t.ExternalRef != nil {
		out["external_ref"] = t.ExternalRef
	}
	if len(deps) > 0 {
		out["depends_on_task_ids"] = deps
	}
	return out
}

// mcpCreateDraft answers the create_draft tool: creates a hub-side draft
// Task (status draft) for the calling session's repo — repo taken from the
// token, never from arguments. depends_on_task_ids populate the dependency
// join table after the cycle/session/repo/self validation passes.
func (s *Server) mcpCreateDraft(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	sessionID, repo, errRes, ok := s.mcpPlannerDraftScope(tok)
	if !ok {
		return errRes
	}
	var args struct {
		Title string   `json:"title"`
		Body  string   `json:"body"`
		Deps  []string `json:"depends_on_task_ids"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	if err := validateMCPDraftText(args.Title, args.Body); err != nil {
		return mcpErrorResult(err.Error())
	}
	deps, err := s.validateMCPDraftDeps(ctx, "", args.Deps, sessionID, repo)
	if err != nil {
		return mcpErrorResult(err.Error())
	}
	t := &state.Task{
		Repo:             repo,
		Title:            strings.TrimSpace(args.Title),
		Body:             args.Body,
		Status:           state.TaskStatusDraft,
		PlannerSessionID: sessionID,
	}
	// Attribution (issue #873): stamp the planner session's Author — the
	// resolved GitHub login the session's creation path recorded (browser
	// sessions carry the proxy-headers principal; Slack /plan sessions carry
	// the static-map/LookupBySlack-resolved login) — onto the task, so
	// browser-created drafts and Slack-initiated submissions share one
	// attribution field. Fail-open: an unreadable session or empty Author
	// leaves the "" sentinel (legacy-row convention), never fails the draft.
	if meta, err := s.state.Get(ctx, sessionID); err == nil && meta != nil {
		t.CreatedBy = strings.TrimSpace(meta.Author)
	}
	if err := s.tasks.CreateTask(ctx, t); err != nil {
		return mcpErrorResult("create draft: " + err.Error())
	}
	// A new draft opens a genuinely new wave (issue #865): clear the
	// previous wave's WaveWrapUpAt stamp so the wrap-up re-fires when this
	// wave completes. Fail-open, and only after the create succeeded — a
	// failed create must not clear the stamp. The helper runs its Update on
	// a request-detached, bounded ctx (issue #865 review), so this
	// request-scoped ctx being canceled mid-call cannot strand the stale
	// stamp.
	s.clearWaveWrapUpStamp(ctx, sessionID)
	if len(deps) > 0 {
		// SetDependenciesChecked commits the existence check, cycle walk, and
		// dependency replace as one atomic store-level unit (safe across
		// replicas — no hub-side lock needed).
		if err := s.tasks.SetDependenciesChecked(ctx, t.ID, deps); err != nil {
			return mcpErrorResult("create draft: set dependencies: " + err.Error())
		}
	}
	return mcpJSONResult(map[string]any{"task": mcpDraftSummary(*t, deps)})
}

// mcpUpdateDraft answers the update_draft tool: mutates a draft task in
// place. Draft status only — edits to submitted/queued/solving/in_review/
// done/abandoned tasks are rejected. title/body are individually optional
// (each validated with validateMCPDraftText when present); depends_on_task
// _ids replaces the dependency set through the same validation as create.
func (s *Server) mcpUpdateDraft(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	sessionID, repo, errRes, ok := s.mcpPlannerDraftScope(tok)
	if !ok {
		return errRes
	}
	var args struct {
		TaskID string    `json:"task_id"`
		Title  *string   `json:"title"`
		Body   *string   `json:"body"`
		Deps   *[]string `json:"depends_on_task_ids"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	taskID := strings.TrimSpace(args.TaskID)
	if taskID == "" {
		return mcpErrorResult("task_id is required")
	}
	if args.Title == nil && args.Body == nil && args.Deps == nil {
		return mcpErrorResult("nothing to update: provide title, body, and/or depends_on_task_ids")
	}
	existing, err := s.mcpLoadOwnDraft(ctx, taskID, sessionID, repo)
	if err != nil {
		return mcpErrorResult(err.Error())
	}
	if existing.Status != state.TaskStatusDraft {
		return mcpErrorResult(fmt.Sprintf("task %s has status %q; only draft tasks can be edited", taskID, existing.Status))
	}
	if args.Title != nil {
		if strings.TrimSpace(*args.Title) == "" {
			return mcpErrorResult("title must not be empty")
		}
	}
	if args.Body != nil {
		if strings.TrimSpace(*args.Body) == "" {
			return mcpErrorResult("body must not be empty")
		}
		if !draftProblemRegex.MatchString(*args.Body) {
			return mcpErrorResult(`body must include a "## Problem" section (the drafted-issue layout: ## Problem, ## Requested Changes, ## Verification)`)
		}
	}
	var deps []string
	if args.Deps != nil {
		// Shape/ownership validation only; the cycle walk runs atomically with
		// the replace inside SetDependenciesChecked (store-level lock), so two
		// concurrent update_draft calls on different tasks can never jointly
		// commit a dependency cycle — not even across hub replicas.
		deps, err = s.validateMCPDraftDeps(ctx, taskID, *args.Deps, sessionID, repo)
		if err != nil {
			return mcpErrorResult(err.Error())
		}
	}
	// Persist under the store's serialization lock, re-checking the draft
	// status inside the mutation so a concurrent submit transition cannot
	// be clobbered between the pre-check and the write. Mutate the fresh
	// row the store hands to fn rather than a pre-read snapshot, so a
	// concurrent edit that commits after this call's pre-read cannot be
	// silently reverted by a stale last-writer-wins overwrite.
	saved, err := s.tasks.UpdateTask(ctx, taskID, func(t *state.Task) (*state.Task, error) {
		if t == nil {
			return nil, state.ErrTaskNotFound
		}
		if t.Status != state.TaskStatusDraft {
			return nil, fmt.Errorf("task %s has status %q; only draft tasks can be edited", t.ID, t.Status)
		}
		if args.Title != nil {
			t.Title = strings.TrimSpace(*args.Title)
		}
		if args.Body != nil {
			t.Body = *args.Body
		}
		return t, nil
	})
	if err != nil {
		return mcpErrorResult("update draft: " + err.Error())
	}
	if args.Deps != nil {
		if err := s.tasks.SetDependenciesChecked(ctx, taskID, deps); err != nil {
			return mcpErrorResult("update draft: set dependencies: " + err.Error())
		}
	}
	return mcpJSONResult(map[string]any{"task": mcpDraftSummary(*saved, deps)})
}

// mcpAbandonDraft answers the abandon_draft tool: flips a draft task to
// status abandoned. Draft status only — the submit pipeline owns tasks
// past draft, and an already-abandoned task cannot be abandoned again.
// Abandoned drafts are excluded from every task-backed submission path
// (selectTasksForSubmit / the transcript seam): abandonment means
// do-not-submit, never "file later".
func (s *Server) mcpAbandonDraft(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	sessionID, repo, errRes, ok := s.mcpPlannerDraftScope(tok)
	if !ok {
		return errRes
	}
	var args struct {
		TaskID string `json:"task_id"`
	}
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	taskID := strings.TrimSpace(args.TaskID)
	if taskID == "" {
		return mcpErrorResult("task_id is required")
	}
	existing, err := s.mcpLoadOwnDraft(ctx, taskID, sessionID, repo)
	if err != nil {
		return mcpErrorResult(err.Error())
	}
	if existing.Status != state.TaskStatusDraft {
		return mcpErrorResult(fmt.Sprintf("task %s has status %q; only draft tasks can be abandoned", taskID, existing.Status))
	}
	saved, err := s.tasks.UpdateTask(ctx, taskID, func(t *state.Task) (*state.Task, error) {
		if t == nil {
			return nil, state.ErrTaskNotFound
		}
		if t.Status != state.TaskStatusDraft {
			return nil, fmt.Errorf("task %s has status %q; only draft tasks can be abandoned", t.ID, t.Status)
		}
		out := *t
		out.Status = state.TaskStatusAbandoned
		return &out, nil
	})
	if err != nil {
		return mcpErrorResult("abandon draft: " + err.Error())
	}
	// Wave wrap-up hook (issue #778, flag-gated by cfg.TasksWaveWrapUp):
	// abandon_draft is the only producer of TaskStatusAbandoned, and a wave
	// whose last unsubmitted draft is abandoned after its siblings merged
	// becomes fully terminal right here — with no later done transition to
	// fire the hook from tasklifecycle.go. Evaluate wave completion on this
	// seam too; it is a no-op unless the abandon completed the planner's
	// wave (waveComplete), and the hub-owned WaveWrapUpAt stamp keeps
	// repeat abandonment signals from delivering twice.
	s.maybeWaveWrapUp(ctx, saved)
	return mcpJSONResult(map[string]any{"task": mcpDraftSummary(*saved, nil)})
}

// mcpListDrafts answers the list_drafts tool: the calling session's tasks
// across all statuses, newest first, with id, title, status, and
// external_ref (null until the task is submitted and linked to a GitHub
// issue/PR).
func (s *Server) mcpListDrafts(ctx context.Context, tok *MCPToken, rawArgs json.RawMessage) mcpToolResult {
	sessionID, repo, errRes, ok := s.mcpPlannerDraftScope(tok)
	if !ok {
		return errRes
	}
	if len(rawArgs) > 0 {
		var probe map[string]json.RawMessage
		if err := json.Unmarshal(rawArgs, &probe); err != nil {
			return mcpErrorResult("invalid arguments: " + err.Error())
		}
	}
	tasks, err := s.tasks.ListTasks(ctx, sessionID)
	if err != nil {
		return mcpErrorResult("list drafts: " + err.Error())
	}
	// ListTasks is created_at ASC; flip to newest-first for the planner.
	out := make([]map[string]any, 0, len(tasks))
	for i := len(tasks) - 1; i >= 0; i-- {
		out = append(out, mcpDraftSummary(tasks[i], nil))
	}
	return mcpJSONResult(map[string]any{
		"session_id": sessionID,
		"repo":       repo,
		"tasks":      out,
	})
}
