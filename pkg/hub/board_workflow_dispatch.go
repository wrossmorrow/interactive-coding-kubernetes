package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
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
// dispatch-aware cut core). Since issue #797 (JobRunner Phase 3.1) it is a
// thin shim over the provider-agnostic JobRunner seam: the runner performs
// the identical API call and best-effort persists the queued ledger row.
// kind/tag stamp the ledger row (issue #933 parity, issue #960): a release
// cut records Kind=release with the cut tag on ExternalRef.Tag; every other
// dispatch keeps Kind=other and no tag.
func (s *Server) dispatchReleaseWorkflow(ctx context.Context, token, repo, workflow, ref string, kind state.JobKind, tag string, inputs map[string]string) (*state.Job, error) {
	return s.githubJobRunner(token).Dispatch(ctx, JobSpec{
		Kind:     kind,
		Repo:     repo,
		Workflow: workflow,
		Ref:      ref,
		Tag:      tag,
		Inputs:   inputs,
	})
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
		Repo      string            `json:"repo"`
		Workflow  string            `json:"workflow"`
		Ref       string            `json:"ref"`
		Inputs    map[string]string `json:"inputs"`
		SessionID string            `json:"session_id"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	req.Workflow = strings.TrimSpace(req.Workflow)
	req.Ref = strings.TrimSpace(req.Ref)
	req.SessionID = strings.TrimSpace(req.SessionID)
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
	// Session-write gate on the client-supplied session_id (#691, shared
	// helper issue #960): same behavior as the sibling release/issue/tag
	// handlers — unknown session fails open.
	if !s.requireSessionWriteForID(w, r, req.SessionID) {
		return
	}

	// Release-cut parity (issues #933/#960): the release.yml dispatch contract
	// the cut-release modal enforces carries the cut tag as the "version"
	// input. Mirroring Server.CutRelease's dispatch path, a dispatch carrying
	// a version input records the ledger row as Kind=release with the tag on
	// ExternalRef.Tag, so the placeholder row and the webhook deliveries
	// adopted onto it are tag-attributable and visible to the release watch's
	// release/deploy-kind scan. Every other dispatch keeps Kind=other and no
	// tag (this is the version-input heuristic — the input value IS the cut
	// tag by the release.yml contract). The input is trimmed before the
	// stamp decision (issue #969) so a whitespace-only version neither
	// stamps Kind=release nor produces an empty-tag release row, matching
	// armReleaseWatch's own trimming. The trimmed value is unconditionally
	// written back into req.Inputs before dispatch (review of #971): since the
	// input IS the cut tag by the release.yml contract, the payload must carry
	// exactly what the hub decided — sending the untrimmed value verbatim
	// would leave release.yml cutting a padded tag (or a whitespace-only
	// one) while the ledger row and watch track the trimmed one — a tag
	// mismatch the post-cut verifier would poll forever.
	kind := state.JobKindOther
	var tag string
	if v, ok := req.Inputs["version"]; ok {
		trimmed := strings.TrimSpace(v)
		req.Inputs["version"] = trimmed
		if trimmed != "" {
			kind = state.JobKindRelease
			tag = trimmed
		}
	}
	// dry_run gets the same write-back: the watch-arming comparison below
	// trims (" true" must not arm a watch), and the dispatched payload must
	// carry the same value the hub decided — a padded " true" handed verbatim
	// to a string-comparing release.yml would fail an == 'true' check there
	// and perform a real cut with no verifier armed. Pre-trimming also
	// guarantees a form valid for boolean-typed workflow_dispatch inputs.
	if dr, ok := req.Inputs["dry_run"]; ok {
		req.Inputs["dry_run"] = strings.TrimSpace(dr)
	}

	if _, err := s.dispatchReleaseWorkflow(r.Context(), id.AccessToken, req.Repo, req.Workflow, req.Ref, kind, tag, req.Inputs); err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	// Release watch (issue #960): a non-dry-run release cut made from an
	// audit session arms the post-cut verifier with the cut tag. A dry-run
	// cut produces no artifacts, so it never arms.
	// The dry_run comparison runs against the write-back-trimmed value (see
	// above): " true" is trimmed to "true" before dispatch, so it is treated
	// as a dry run here too and never arms a watch that can never verify.
	if tag != "" && req.SessionID != "" && strings.TrimSpace(req.Inputs["dry_run"]) != "true" {
		s.armReleaseWatch(req.Repo, tag, req.SessionID, time.Now().UTC())
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"success":  true,
		"repo":     req.Repo,
		"workflow": req.Workflow,
		"ref":      req.Ref,
	})
}
