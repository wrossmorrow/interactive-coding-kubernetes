package hub

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
)

// boardReleaseWorkflowPaths are the workflow paths a repo's cut-release
// flow may be implemented as. GitHub's workflow dispatch endpoint accepts
// the workflow filename (e.g. "release.yml") as workflow_id, so the
// detection handler reports the bare filename alongside the full path.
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
	var list struct {
		Workflows []struct {
			Name string `json:"name"`
			Path string `json:"path"`
		} `json:"workflows"`
	}
	if err := s.githubRequest(r.Context(), id.AccessToken, http.MethodGet,
		s.githubPath(repo, "actions/workflows")+"?per_page=100", nil, &list); err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	for _, wf := range list.Workflows {
		if wf.Path == ".github/workflows/release.yml" || wf.Path == ".github/workflows/release.yaml" {
			filename := wf.Path[strings.LastIndex(wf.Path, "/")+1:]
			writeJSON(w, http.StatusOK, map[string]any{
				"found":    true,
				"workflow": filename,
				"path":     wf.Path,
				"name":     wf.Name,
			})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"found": false})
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

	payload := struct {
		Ref    string            `json:"ref"`
		Inputs map[string]string `json:"inputs"`
	}{Ref: req.Ref, Inputs: req.Inputs}
	// GitHub answers 204 No Content: pass nil as out so no response body is
	// decoded.
	err := s.githubPost(r.Context(), id.AccessToken,
		s.githubPath(req.Repo, "actions/workflows", req.Workflow, "dispatches"), payload, nil)
	if err != nil {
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
