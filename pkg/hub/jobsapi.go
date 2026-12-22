// jobsapi.go holds the browser-facing JobStore read surface (issue #795,
// Phase 2.1 of docs/notes/job-store.md): the Job rows behind
//
//	GET /api/tasks/{id}/jobs — one task's execution history
//	                           (ListJobsByTask, created_at ASC: every
//	                           attempt, session, and conclusion)
//	GET /api/jobs?repo=...   — repo-scoped listing (ListJobsByRepo,
//	                           created_at DESC, bounded limit, optional
//	                           kind/status filters as cheap query params)
//
// Both routes carry the same repo-scope read gate as the other repo-read
// endpoints (policyRepoRead; existence-hiding 404s), and both read only the
// hub-owned JobStore — zero GitHub REST calls on these paths. A nil
// JobStore is the fail-open unconfigured path: the routes answer an empty
// job list rather than erroring. GET /api/jobs scans a bounded window with
// a +1 probe: when the window is saturated (more rows exist beyond it),
// truncated reports true even if the kind/status filters match nothing
// inside the window, so callers can distinguish "no jobs" from "jobs
// beyond the window".
package hub

import (
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// jobsListDefaultLimit is the default row bound of GET /api/jobs, and
// jobsListMaxLimit the hard ceiling the route clamps to (the repo scan is
// bounded by design; the UI renders a page, not the full ledger).
const (
	jobsListDefaultLimit = 50
	jobsListMaxLimit     = 200
)

// handleListTaskJobs answers GET /api/tasks/{id}/jobs (issue #795): one
// task's execution history — every job row linked to the task (all
// attempts, sessions, and conclusions), created_at ASC — straight from the
// hub-owned JobStore. The repo-scope read gate runs on the task's repo
// (existence-hiding 404, matching handleResolveTasks). An unknown task id,
// a taskless hub, or a jobless hub all answer 404 / an empty list
// respectively: never a GitHub REST fallback.
func (s *Server) handleListTaskJobs(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "not found"})
		return
	}
	if s.tasks == nil {
		// No task store: the task cannot exist, and the route must not
		// disclose job rows for it anyway.
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "not found"})
		return
	}
	task, err := s.tasks.GetTask(ctx, id)
	if err != nil {
		if errors.Is(err, state.ErrTaskNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "not found"})
			return
		}
		log.Printf("jobs api: GetTask(%s): %v", id, err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if s.enforceAuthz && !s.canReadRepo(ctx, ActorFromContext(ctx), task.Repo) {
		// Repo-scope read refusal: existence-hiding 404, matching the
		// other repo-scoped read gates (issue #583).
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "not found"})
		return
	}
	jobs := []state.Job{}
	if s.jobs != nil {
		rows, lerr := s.jobs.ListJobsByTask(ctx, task.ID)
		if lerr != nil {
			log.Printf("jobs api: ListJobsByTask(%s): %v", task.ID, lerr)
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": lerr.Error()})
			return
		}
		if rows != nil {
			jobs = rows
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"task_id": task.ID, "repo": task.Repo, "jobs": jobs})
}

// handleListJobs answers GET /api/jobs?repo=&kind=&status=&limit=
// (issue #795): the repo-scoped JobStore listing, newest-first with a
// bounded limit. The kind and status filters are cheap exact-match query
// params over the Job enums (state.JobKind / state.JobStatus values; an
// unrecognized value simply matches nothing — no validation round trip).
// The repo-scope read gate matches the other repo-read endpoints
// (existence-hiding 404). The store scan is capped at jobsListMaxLimit
// (with a +1 saturation probe); the filtered result is then cut to limit.
// truncated reports true when either cut happened: the caller-limit cut,
// or a saturated scan window whose kind/status matches beyond the window
// were silently dropped.
func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	q := r.URL.Query()
	repo := strings.TrimSpace(q.Get("repo"))
	if repo == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "repo parameter is required"})
		return
	}
	if s.enforceAuthz && !s.canReadRepo(ctx, ActorFromContext(ctx), repo) {
		// Repo-scope read refusal: existence-hiding 404.
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "not found"})
		return
	}
	limit := jobsListDefaultLimit
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "limit must be a positive integer"})
			return
		}
		if n > jobsListMaxLimit {
			n = jobsListMaxLimit
		}
		limit = n
	}
	kind := strings.TrimSpace(q.Get("kind"))
	status := strings.TrimSpace(q.Get("status"))

	jobs := []state.Job{}
	truncated := false
	if s.jobs != nil {
		// Scan the bounded window with a +1 probe: an extra row beyond the
		// cap is the saturation signal — without it, rows entirely past the
		// window (e.g. kind-filter matches on a busy repo) would vanish with
		// truncated=false.
		rows, err := s.jobs.ListJobsByRepo(ctx, repo, jobsListMaxLimit+1)
		if err != nil {
			log.Printf("jobs api: ListJobsByRepo(%s): %v", repo, err)
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
		if len(rows) > jobsListMaxLimit {
			truncated = true
			rows = rows[:jobsListMaxLimit]
		}
		for i := range rows {
			j := &rows[i]
			if !strings.EqualFold(strings.TrimSpace(j.Repo), repo) {
				continue
			}
			if kind != "" && string(j.Kind) != kind {
				continue
			}
			if status != "" && string(j.Status) != status {
				continue
			}
			jobs = append(jobs, *j)
		}
		if len(jobs) > limit {
			truncated = true
			jobs = jobs[:limit]
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"repo": repo, "jobs": jobs, "truncated": truncated})
}
