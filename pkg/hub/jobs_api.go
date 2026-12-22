// jobs_api.go holds the browser-facing JobStore read surfaces (issue #796,
// Phase 2.2 of docs/notes/job-store.md): per-task execution history
// (GET /api/tasks/{id}/jobs) and the repo-scoped ledger listing
// (GET /api/jobs?repo=). Both are pure JobStore reads — no GitHub REST — and
// fail open like the rest of the board surface: a hub without a configured
// JobStore answers 200 with an empty list, and a repo the caller may not read
// is an existence-hiding 404 (the /api/tasks/resolve convention, issue #583).
package hub

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

const (
	// jobsDefaultLimit bounds GET /api/jobs when the caller omits limit.
	jobsDefaultLimit = 100
	// jobsMaxLimit is the hard cap on a GET /api/jobs listing.
	jobsMaxLimit = 500
)

// visibleJobs filters jobs down to rows whose repo the caller may read.
// Repo-less rows (should not exist — Repo is NOT NULL) are dropped: the
// execution ledger has no anonymous scope.
func (s *Server) visibleJobs(ctx context.Context, jobs []state.Job) []state.Job {
	if !s.enforceAuthz {
		return jobs
	}
	user := ActorFromContext(ctx)
	out := make([]state.Job, 0, len(jobs))
	for _, j := range jobs {
		if s.canReadRepo(ctx, user, j.Repo) {
			out = append(out, j)
		}
	}
	return out
}

// handleListTaskJobs answers GET /api/tasks/{id}/jobs: every JobStore
// execution row linked to the task, oldest-first (the store's ListJobsByTask
// order). Rows for repos the caller may not read are filtered out. Without a
// configured JobStore the surface is disabled: 200 with an empty list.
func (s *Server) handleListTaskJobs(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "task id is required"})
		return
	}
	if s.jobs == nil {
		writeJSON(w, http.StatusOK, map[string]any{"jobs": []state.Job{}})
		return
	}
	jobs, err := s.jobs.ListJobsByTask(r.Context(), id)
	if err != nil {
		log.Printf("jobs api: ListJobsByTask(%s): %v", id, err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "list jobs: " + err.Error()})
		return
	}
	if jobs == nil {
		jobs = []state.Job{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": s.visibleJobs(r.Context(), jobs)})
}

// handleListJobs answers GET /api/jobs?repo=&limit=: up to limit (default
// 100, capped at 500) JobStore rows for the repo, newest-first. The repo-scope
// read gate hides the listing with a 404 for repos the caller may not read
// (the /api/tasks/resolve convention). Without a configured JobStore the
// surface is disabled: 200 with an empty list.
func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	repo := strings.TrimSpace(r.URL.Query().Get("repo"))
	if repo == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "repo parameter is required"})
		return
	}
	if s.enforceAuthz && !s.canReadRepo(r.Context(), ActorFromContext(r.Context()), repo) {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "not found"})
		return
	}
	limit := jobsDefaultLimit
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > jobsMaxLimit {
		limit = jobsMaxLimit
	}
	if s.jobs == nil {
		writeJSON(w, http.StatusOK, map[string]any{"jobs": []state.Job{}})
		return
	}
	jobs, err := s.jobs.ListJobsByRepo(r.Context(), repo, limit)
	if err != nil {
		log.Printf("jobs api: ListJobsByRepo(%s, %d): %v", repo, limit, err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "list jobs: " + err.Error()})
		return
	}
	if jobs == nil {
		jobs = []state.Job{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}
