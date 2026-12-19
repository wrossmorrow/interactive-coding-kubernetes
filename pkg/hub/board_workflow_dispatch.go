package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
)

// boardReleaseWorkflowPaths are the workflow paths a repo's cut-release
// flow may be implemented as. GitHub's workflow get/dispatch endpoints
// accept the workflow filename (e.g. "release.yml") as workflow_id, so
// detection probes the candidates by bare filename and the detection
// handler reports the filename alongside the full path.
var boardReleaseWorkflowPaths = []string{
	".github/workflows/release.yml",
	".github/workflows/release.yaml",
}

// boardWorkflowFilenamePattern matches bare workflow filenames
// ("release.yml", "cut-release.yaml") — never paths with "/" — so the
// workflow_id can never inject extra URL segments into the dispatch call.
var boardWorkflowFilenamePattern = regexp.MustCompile(`^[\w.-]+\.(ya?ml)$`)

// handleBoardWorkflowDispatchTarget serves
// GET /api/board/workflow-dispatch-target?repo=owner/name: detects whether
// the repo has a release workflow at .github/workflows/release.yml or
// release.yaml. Runs on the user's token via boardIdentity (fail-closed,
// never the hub App token). Responds 200 with {"found": true, "workflow":
// "<filename>", "path": "<path>", "name": "<name>"} or {"found": false}.
func (s *Server) handleBoardWorkflowDispatchTarget(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	repo := strings.TrimSpace(r.URL.Query().Get("repo"))
	if !validBoardRepo(repo) {
		boardError(w, http.StatusBadRequest, "invalid repo: want owner/name", id.AccessToken)
		return
	}
	path, name, found, err := s.findReleaseWorkflow(r.Context(), id.AccessToken, repo)
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	if !found {
		writeJSON(w, http.StatusOK, map[string]any{"found": false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"found":    true,
		"workflow": path[strings.LastIndex(path, "/")+1:],
		"path":     path,
		"name":     name,
	})
}

// findReleaseWorkflow detects the repo's release workflow (issue #723):
// it probes the candidates directly (GET /repos/{repo}/actions/workflows/
// release.yml and release.yaml; GitHub resolves a workflow by its bare
// filename, 404 = absent) instead of listing the workflows — a paginated
// list read only the first page, so a repo with >100 workflows whose
// release.yml/release.yaml sorted onto a later page silently reported
// found=false and fell back to a wrong-path cut. found=false means the repo
// has no release workflow (a GitHub Release may be created directly). Any
// upstream error other than a candidate 404 is returned verbatim: callers
// decide whether to fail closed or degrade — the dispatch-aware cut core
// (Server.CutRelease) fails closed, because a silent wrong-path cut is the
// incident it exists to prevent.
func (s *Server) findReleaseWorkflow(ctx context.Context, token, repo string) (path, name string, found bool, err error) {
	for _, candidate := range boardReleaseWorkflowPaths {
		filename := candidate[strings.LastIndex(candidate, "/")+1:]
		var wf struct {
			Name string `json:"name"`
			Path string `json:"path"`
		}
		if err := s.githubRequest(ctx, token, http.MethodGet,
			s.githubPath(repo, "actions/workflows", filename), nil, &wf); err != nil {
			var actionErr *boardActionError
			if errors.As(err, &actionErr) && actionErr.status == http.StatusNotFound {
				continue // candidate absent; try the next one.
			}
			return "", "", false, err
		}
		// The filename resolves by name: only accept the hit when the returned
		// object is the expected .github/workflows/<file> path — a same-named
		// workflow outside the default workflows directory is not the repo's
		// release flow.
		if wf.Path != candidate {
			continue
		}
		return candidate, wf.Name, true, nil
	}
	return "", "", false, nil
}

// dispatchReleaseWorkflow POSTs a workflow_dispatch event for the repo's
// workflow (issue #723, shared by the board dispatch handler and the
// dispatch-aware cut core). GitHub answers 204 No Content with no run object
// (the run appears asynchronously), so a nil return is the confirmation; the
// workflow must be a bare filename (boardWorkflowFilenamePattern) so no URL
// segment can be injected.
func (s *Server) dispatchReleaseWorkflow(ctx context.Context, token, repo, workflow, ref string, inputs map[string]string) error {
	payload := struct {
		Ref    string            `json:"ref"`
		Inputs map[string]string `json:"inputs"`
	}{Ref: ref, Inputs: inputs}
	// GitHub answers 204 No Content: pass nil as out so no response body is
	// decoded.
	return s.githubPost(ctx, token,
		s.githubPath(repo, "actions/workflows", workflow, "dispatches"), payload, nil)
}

// handleBoardWorkflowDispatch serves POST /api/board/workflow-dispatches:
// dispatches a workflow_dispatch event on behalf of the logged-in user with
// their own token. GitHub returns 204 No Content with no run object (the run
// appears asynchronously and the board's workflow_run webhook path already
// surfaces it), so the response confirms the dispatch request itself.
func (s *Server) handleBoardWorkflowDispatch(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	var req struct {
		Repo     string            `json:"repo"`
		Workflow string            `json:"workflow"`
		Ref      string            `json:"ref"`
		Inputs   map[string]string `json:"inputs"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	req.Workflow = strings.TrimSpace(req.Workflow)
	req.Ref = strings.TrimSpace(req.Ref)
	if !validBoardRepo(req.Repo) {
		boardError(w, http.StatusBadRequest, "invalid repo: want owner/name", id.AccessToken)
		return
	}
	if !boardWorkflowFilenamePattern.MatchString(req.Workflow) {
		boardError(w, http.StatusBadRequest, "invalid workflow: want a bare .yml/.yaml filename", id.AccessToken)
		return
	}
	if req.Ref == "" {
		boardError(w, http.StatusBadRequest, "ref is required", id.AccessToken)
		return
	}
	if req.Inputs == nil {
		req.Inputs = map[string]string{}
	}
	if !s.requireRepoWrite(w, r, req.Repo) {
		// Repo-scope write gate (issue #583).
		return
	}

	if err := s.dispatchReleaseWorkflow(r.Context(), id.AccessToken, req.Repo, req.Workflow, req.Ref, req.Inputs); err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"success":  true,
		"repo":     req.Repo,
		"workflow": req.Workflow,
		"ref":      req.Ref,
	})
}
