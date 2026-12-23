package hub

// Task-aware browser API surface (issue #699): the TaskStore rows behind
// the hub UI's Submit modal and the Slack reaction handler.
//
//	Browser (publicHandler):
//	  GET  /api/tasks/resolve               — resolve Task rows by task_id /
//	                                          (repo, issue-PR number) (issue #748)
//	  GET  /api/sessions/{id}/tasks          — list the session's tasks
//	                                          (same auth as /transcript)
//	  POST /api/sessions/{id}/tasks/{tid}    — edit a draft task's title/body
//	                                          (session-write gate)
//	  POST /api/sessions/{id}/tasks/submit   — batch submit {mode, task_ids}
//	                                          (session-write gate)
//	Internal dispatch:
//	  GET /internal/tasks/by-notification    — resolve a notification receipt
//	                                          (provider/target/message) to
//	                                          its task, for the Slack listener
//	                                          running on a storeless ingestor.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TaskByNotification resolves an inbound notification receipt back to its
// task (issue #699): the Slack reaction handler looks the reacted message's
// (channel, ts) up in task_notifications instead of parsing the transcript
// seam key. Unknown receipts (and hubs without a store) report
// state.ErrTaskNotFound.
func (s *Server) TaskByNotification(ctx context.Context, provider, targetID, messageID string) (*state.Task, error) {
	provider = strings.TrimSpace(provider)
	if provider == "" || strings.TrimSpace(targetID) == "" || strings.TrimSpace(messageID) == "" {
		return nil, errors.New("provider, target, and message id are required")
	}
	if s.tasks == nil {
		return nil, fmt.Errorf("%w: hub has no task store configured", state.ErrTaskNotFound)
	}
	task, err := s.tasks.LookupByNotification(ctx, provider, targetID, messageID)
	if err != nil {
		if errors.Is(err, state.ErrTaskNotFound) {
			return nil, fmt.Errorf("%w: no %s notification receipt for %s %s", state.ErrTaskNotFound, provider, targetID, messageID)
		}
		return nil, fmt.Errorf("resolve task notification: %w", err)
	}
	return task, nil
}

// handleInternalTaskByNotification answers the internal dispatch route
// GET /internal/tasks/by-notification?provider=&target=&message= (issue
// #699): the single-replica ingestor's Slack listener resolves a reacted
// draft message through the web tier, which owns the task store. Same
// bearer gate as the other /internal dispatch routes.
func (s *Server) handleInternalTaskByNotification(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	q := r.URL.Query()
	task, err := s.TaskByNotification(r.Context(), q.Get("provider"), q.Get("target"), q.Get("message"))
	if err != nil {
		if errors.Is(err, state.ErrTaskNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "task": task})
}

// sessionTaskResponse augments state.Task with its non-abandoned native
// dependency task IDs for the Hub UI's Submit modal picker.
type sessionTaskResponse struct {
	state.Task
	DependsOnTaskIDs []string `json:"depends_on_task_ids,omitempty"`
}

// handleGetSessionTasks lists a session's TaskStore tasks (all statuses,
// created_at order) for the hub UI's Submit modal (issue #699). Same
// existence-hiding 404 + repo-scope read gate as handleGetTranscript.
// A session with zero tasks answers {"tasks": []} — the UI then falls back
// to the transcript draft-marker parsing.
func (s *Server) handleGetSessionTasks(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	meta, err := s.loadMetadata(r.Context(), id)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	// Viewer projection: same existence-hiding 404 rule as the transcript
	// read (repo-scope read gate on the session's repo).
	if _, visible := s.projectSessionForViewer(r.Context(), ActorFromContext(r.Context()), *meta, s.spawner != nil && s.spawner.Running(id)); !visible {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
		return
	}
	tasks, err := s.PlannerTasks(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	out := make([]sessionTaskResponse, 0, len(tasks))
	for _, t := range tasks {
		row := sessionTaskResponse{Task: t}
		if s.tasks != nil {
			deps, err := s.tasks.ListDependencies(r.Context(), t.ID)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
				return
			}
			for _, d := range deps {
				if d.Status == state.TaskStatusAbandoned {
					continue
				}
				row.DependsOnTaskIDs = append(row.DependsOnTaskIDs, d.ID)
			}
		}
		out = append(out, row)
	}
	writeJSON(w, http.StatusOK, map[string]any{"sessionId": id, "tasks": out})
}

// taskResolveMaxRefs bounds the task_ids / numbers query lists the
// resolve route accepts: the UI's task chips resolve a page's worth of
// rows at a time, so 500 is far above any real batch and keeps the store
// reads bounded.
const taskResolveMaxRefs = 500

// taskResolveSummary is the resolve route's per-row projection (issue
// #748): the identity/status fields the UI's task chips render, without
// the task body.
type taskResolveSummary struct {
	ID               string                 `json:"id"`
	Repo             string                 `json:"repo"`
	Status           state.TaskStatus       `json:"status"`
	Title            string                 `json:"title"`
	ExternalRef      *state.TaskExternalRef `json:"external_ref,omitempty"`
	PlannerSessionID string                 `json:"planner_session_id"`
	// CreatedBy attributes the task to its resolved creator (issue #873);
	// "" (the sentinel) for legacy rows and unresolved creators — omitted
	// from the JSON so the UI can distinguish "unattributed" cleanly.
	CreatedBy string `json:"created_by,omitempty"`
}

// parseResolveTaskList splits a comma-separated task_ids query value,
// trimming and dropping empty tokens. Values past taskResolveMaxRefs are
// dropped (graceful degradation, not an error).
func parseResolveTaskList(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		id := strings.TrimSpace(part)
		if id == "" {
			continue
		}
		if len(out) >= taskResolveMaxRefs {
			break
		}
		out = append(out, id)
	}
	return out
}

// parseResolveNumbers splits a comma-separated issue/PR numbers query
// value. Unparseable or non-positive tokens are dropped (graceful
// degradation); values past taskResolveMaxRefs are dropped too.
func parseResolveNumbers(raw string) []int {
	var out []int
	for _, part := range strings.Split(raw, ",") {
		token := strings.TrimSpace(part)
		if token == "" {
			continue
		}
		n, err := strconv.Atoi(token)
		if err != nil || n <= 0 {
			continue
		}
		if len(out) >= taskResolveMaxRefs {
			break
		}
		out = append(out, n)
	}
	return out
}

// handleResolveTasks resolves Task rows for the browser (issue #748):
// GET /api/tasks/resolve?repo=&task_ids=&numbers= is the only
// browser-facing task read that is not keyed on a planner session, so the
// legacy backfill's planner-less rows (pkg/hub/taskbackfill.go, issue
// #742) are reachable. Each task id goes through GetTask and each issue/PR
// number through LookupByIssueRef (repo-scoped); rows from another repo
// are excluded, unknown ids/numbers are simply absent, and results are
// deduped by id. Hubs without a task store answer {"tasks": []} — the
// board surface's fail-open behavior.
func (s *Server) handleResolveTasks(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	repo := strings.TrimSpace(r.URL.Query().Get("repo"))
	if repo == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "repo parameter is required"})
		return
	}
	if s.enforceAuthz && !s.canReadRepo(ctx, ActorFromContext(ctx), repo) {
		// Repo-scope read refusal: existence-hiding 404, matching the
		// other repo-scoped read gates (issue #583).
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "not found"})
		return
	}
	out := []taskResolveSummary{}
	if s.tasks == nil {
		writeJSON(w, http.StatusOK, map[string]any{"tasks": out})
		return
	}
	seen := make(map[string]bool)
	add := func(t *state.Task) {
		if t == nil || t.Repo != repo || seen[t.ID] {
			return
		}
		seen[t.ID] = true
		out = append(out, taskResolveSummary{
			ID:               t.ID,
			Repo:             t.Repo,
			Status:           t.Status,
			Title:            t.Title,
			ExternalRef:      t.ExternalRef,
			PlannerSessionID: t.PlannerSessionID,
			CreatedBy:        t.CreatedBy,
		})
	}
	for _, id := range parseResolveTaskList(r.URL.Query().Get("task_ids")) {
		task, err := s.tasks.GetTask(ctx, id)
		if err != nil {
			if !errors.Is(err, state.ErrTaskNotFound) {
				log.Printf("tasks/resolve: GetTask(%s): %v", id, err)
			}
			continue // unknown ids are absent, not errors
		}
		add(task)
	}
	for _, n := range parseResolveNumbers(r.URL.Query().Get("numbers")) {
		task, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, n)
		if err != nil {
			if !errors.Is(err, state.ErrTaskNotFound) {
				log.Printf("tasks/resolve: LookupByIssueRef(%s, %d): %v", repo, n, err)
			}
			continue // unknown numbers are absent, not errors
		}
		add(task)
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": out})
}

// errTaskNotEditable is the shared UpdateTask error for a task past the
// draft status (already submitted or closed): the handler maps it to 409.
var errTaskNotEditable = errors.New("task not editable")

// UpdateTask edits a draft task's title and/or body (issue #699): the hub
// UI's inline edit before submitting a planner chain. Only draft tasks are
// editable — once a task carries an external_ref / advanced status its row
// is submitted, and edits would diverge from the created issue. Returns
// state.ErrTaskNotFound for an unknown id or a task outside sessionID.
func (s *Server) UpdateTask(ctx context.Context, sessionID, taskID, title, body string) (*state.Task, error) {
	sessionID = strings.TrimSpace(sessionID)
	taskID = strings.TrimSpace(taskID)
	title = strings.TrimSpace(title)
	if sessionID == "" || taskID == "" {
		return nil, errors.New("session id and task id are required")
	}
	if title == "" {
		return nil, errors.New("task title is required")
	}
	if s.tasks == nil {
		return nil, errors.New("hub has no task store configured")
	}
	editable := func(t *state.Task) (*state.Task, error) {
		if t == nil {
			return nil, nil // UpdateTask maps the miss below
		}
		if t.PlannerSessionID != sessionID {
			return nil, fmt.Errorf("%w: task %s not found in session %s", state.ErrTaskNotFound, taskID, sessionID)
		}
		if t.Status != state.TaskStatusDraft {
			return nil, fmt.Errorf("%w: task %s is %s; only draft tasks are editable", errTaskNotEditable, taskID, t.Status)
		}
		t.Title = title
		t.Body = body
		return t, nil
	}
	out, err := s.tasks.UpdateTask(ctx, taskID, editable)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, fmt.Errorf("%w: task %s", state.ErrTaskNotFound, taskID)
	}
	return out, nil
}

// handleUpdateSessionTask edits one draft task's title/body (issue #699):
// POST /api/sessions/{id}/tasks/{task_id} with {"title","body"}. The
// registration-time session-write gate (policySessionWrite) already
// enforced PermWrite+ on the session's repo.
func (s *Server) handleUpdateSessionTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	taskID := r.PathValue("task_id")
	var req struct {
		Title string `json:"title"`
		Body  string `json:"body"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, internalDispatchMaxBodyBytes)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "bad request: " + err.Error()})
		return
	}
	task, err := s.UpdateTask(r.Context(), id, taskID, req.Title, req.Body)
	if err != nil {
		switch {
		case errors.Is(err, state.ErrTaskNotFound):
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": err.Error()})
		case errors.Is(err, errTaskNotEditable):
			writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": err.Error()})
		case strings.Contains(err.Error(), "required"):
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": err.Error()})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "task": task})
}

// handleBatchSubmitSessionTasks submits a planner session's selected tasks
// as issues (issue #699): POST /api/sessions/{id}/tasks/submit with
// {"mode": ""|"solve"|"queue", "task_ids": [...]}. task_ids absent (or an
// empty list) submits every task; explicit ids submit just that subset
// through the task-backed pipeline (SubmitTasks). The registration-time
// session-write gate already enforced PermWrite+ on the session's repo.
func (s *Server) handleBatchSubmitSessionTasks(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		Mode    string    `json:"mode"`
		TaskIDs *[]string `json:"task_ids"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, internalDispatchMaxBodyBytes)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "bad request: " + err.Error()})
		return
	}
	// An explicit empty task_ids list behaves like an absent field: submit
	// every task (the documented contract above; issue #713 review).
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
