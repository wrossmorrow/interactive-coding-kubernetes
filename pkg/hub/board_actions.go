package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// maxBoardActionBodyBytes caps request bodies on the /api/board/* endpoints.
const maxBoardActionBodyBytes = 256 * 1024

// boardRepoPattern matches "owner/name" repo slugs; separate checks reject
// the "." and ".." segments the char class would otherwise permit.
var boardRepoPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

// boardResumeRunIDPattern allows only numeric resume run ids (empty is valid).
var boardResumeRunIDPattern = regexp.MustCompile(`^[0-9]+$`)

// boardActionError carries an upstream GitHub failure so the handler can map
// it onto an HTTP response without re-deriving the upstream status.
type boardActionError struct {
	status  int
	message string
}

func (e *boardActionError) Error() string { return e.message }

// validBoardRepo reports whether repo is an "owner/name" slug (no dot segments).
func validBoardRepo(repo string) bool {
	if !boardRepoPattern.MatchString(repo) {
		return false
	}
	for _, part := range strings.Split(repo, "/") {
		if part == "." || part == ".." {
			return false
		}
	}
	return true
}

// validResumeRunID reports whether s is empty or all digits.
func validResumeRunID(s string) bool {
	return s == "" || boardResumeRunIDPattern.MatchString(s)
}

// boardIdentity resolves the caller's GitHub access token for a board action
// and returns ok=false when the request must be rejected with 403. It fails
// closed: no token (or the wrong auth mode) means no GitHub write API calls.
func (s *Server) boardIdentity(w http.ResponseWriter, r *http.Request) (Identity, bool) {
	if s.auth.Mode != AuthModeProxyHeaders {
		writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "forbidden: github actions require proxy-headers auth"})
		return Identity{}, false
	}
	id, ok := IdentityFromContext(r.Context())
	if !ok || strings.TrimSpace(id.AccessToken) == "" {
		writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "forbidden: no GitHub access token available"})
		return Identity{}, false
	}
	return id, true
}

// boardError sends a fail-closed JSON error, never echoing the access token.
func boardError(w http.ResponseWriter, status int, msg string, token string) {
	if token != "" {
		msg = strings.ReplaceAll(msg, token, "[redacted]")
	}
	writeJSON(w, status, map[string]any{"success": false, "error": msg})
}

// boardBodyLimit wires up the 256 KiB body cap before JSON decoding.
func boardBodyLimit(w http.ResponseWriter, r *http.Request) io.Reader {
	return http.MaxBytesReader(w, r.Body, maxBoardActionBodyBytes)
}

// githubRequest performs an authenticated REST call (any method) against the
// GitHub API and decodes the response body into out (when non-nil). A nil
// payload sends no request body. It returns a *boardActionError for non-2xx
// upstream responses (status preserved) and network-style errors otherwise.
// The error message is always capped to a small body and never includes the
// access token.
func (s *Server) githubRequest(ctx context.Context, token, method, rawURL string, payload any, out any) error {
	var bodyReader io.Reader
	if payload != nil {
		body, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("encode request body: %w", err)
		}
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, bodyReader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	if bodyReader != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("User-Agent", "k8s-agents-session-hub")
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("github api call failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		msg := strings.TrimSpace(string(respBody))
		var errBody struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(respBody, &errBody) == nil && strings.TrimSpace(errBody.Message) != "" {
			msg = strings.TrimSpace(errBody.Message)
		}
		if msg == "" {
			msg = "upstream returned " + resp.Status
		}
		if token != "" {
			msg = strings.ReplaceAll(msg, token, "[redacted]")
		}
		return &boardActionError{status: resp.StatusCode, message: fmt.Sprintf("github api error (%d): %s", resp.StatusCode, msg)}
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return fmt.Errorf("decode github response: %w", err)
		}
	}
	return nil
}

// githubPost performs an authenticated POST against the GitHub REST API.
// See githubRequest for error semantics.
func (s *Server) githubPost(ctx context.Context, token, rawURL string, payload any, out any) error {
	return s.githubRequest(ctx, token, http.MethodPost, rawURL, payload, out)
}

func (s *Server) githubPath(repo string, parts ...string) string {
	return fmt.Sprintf("%s/repos/%s/%s", s.githubAPIBaseURL, repo, strings.Join(parts, "/"))
}

// handleBoardCreateIssue serves POST /api/board/issues: creates a GitHub
// issue on behalf of the logged-in user. When solve is true it follows up
// with a "/solve" comment on the new issue. When queue_solve is true it
// best-effort applies the "queued-solve" label instead of failing: the
// label failure (notably a 422 for a missing label) is logged and surfaced
// as queued_solve_warning in the 201 response. solve and queue_solve are
// mutually exclusive: sending both is a 400 (double-dispatches /solve).
func (s *Server) handleBoardCreateIssue(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	var req struct {
		Repo       string `json:"repo"`
		Title      string `json:"title"`
		Body       string `json:"body"`
		Solve      bool   `json:"solve"`
		QueueSolve bool   `json:"queue_solve"`
		SessionID  string `json:"session_id"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	req.Title = strings.TrimSpace(req.Title)
	req.SessionID = strings.TrimSpace(req.SessionID)
	if !validBoardRepo(req.Repo) {
		boardError(w, http.StatusBadRequest, "invalid repo: want owner/name", id.AccessToken)
		return
	}
	if req.Title == "" {
		boardError(w, http.StatusBadRequest, "title is required", id.AccessToken)
		return
	}
	// solve and queue_solve are mutually exclusive (the UI enforces this via
	// change listeners on the two checkboxes). Accepting both would double-
	// dispatch /solve: a /solve comment plus a queued-solve label, so the
	// workflow fires it again once dependencies close. Reject the combination
	// before creating the issue.
	if req.Solve && req.QueueSolve {
		boardError(w, http.StatusBadRequest, "solve and queue_solve are mutually exclusive; set at most one", id.AccessToken)
		return
	}

	var created struct {
		Number  int    `json:"number"`
		HTMLURL string `json:"html_url"`
	}
	err := s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "issues"), map[string]any{
		"title": req.Title,
		"body":  req.Body,
	}, &created)
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	// Stitch the planner session into the factory card: best-effort,
	// fail-open on metadata link errors (logged, never blocks the 201).
	if req.SessionID != "" {
		s.linkIssueToSession(r.Context(), req.SessionID, created.Number, req.Repo)
	}

	respBody := map[string]any{
		"issue_number": created.Number,
		"html_url":     created.HTMLURL,
	}
	if req.Solve {
		var comment struct {
			HTMLURL string `json:"html_url"`
		}
		err := s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "issues", strconv.Itoa(created.Number), "comments"), map[string]any{
			"body": "/solve",
		}, &comment)
		if err != nil {
			s.respondBoardGitHubError(w, id.AccessToken, err)
			return
		}
		respBody["solve_comment_url"] = comment.HTMLURL
	}
	if req.QueueSolve {
		respBody["queued_solve"] = true
		// Best-effort: label the issue so the queued-solve GitHub Actions
		// workflow dispatches /solve once its open dependencies close. The
		// label is applied post-creation because GitHub 422s issue creation
		// with a missing label; a label failure is logged and surfaced as
		// queued_solve_warning, never a hard failure.
		err := s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "issues", strconv.Itoa(created.Number), "labels"), map[string]any{
			"labels": []string{"queued-solve"},
		}, nil)
		if err != nil {
			log.Printf("board issues: add queued-solve label to %s issue #%d: %v", req.Repo, created.Number, err)
			respBody["queued_solve_warning"] = err.Error()
		}
	}
	writeJSON(w, http.StatusCreated, respBody)
}

// linkIssueToSession records the created GitHub issue number on the
// referenced session's metadata and broadcasts the update so the factory
// card stitches to the issue immediately. It is strictly best-effort: an
// unknown/missing session or a store failure is logged and swallowed so the
// issue creation response is unaffected. When repo is non-empty it is also
// stamped onto the metadata so the board card key ("repo|issue") matches the
// repo the issue was actually created on, even if the session started with a
// stale or typo'd repo. The first submission also sets IssueNumber (as today);
// every submission appends the issue number to the session's IssueNumbers so
// the planner session fans out onto every derived card.
func (s *Server) linkIssueToSession(ctx context.Context, sessionID string, issueNumber int, repo string) {
	if sessionID == "" || issueNumber <= 0 {
		return
	}
	var notFound bool
	meta, err := s.state.Update(ctx, sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			notFound = true
			return nil, sessions.ErrNotFound
		}
		if existing.IssueNumber == 0 {
			existing.IssueNumber = issueNumber
		}
		if !slices.Contains(existing.IssueNumbers, issueNumber) {
			existing.IssueNumbers = append(existing.IssueNumbers, issueNumber)
		}
		if strings.TrimSpace(repo) != "" {
			existing.Repo = strings.TrimSpace(repo)
		}
		existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		return existing, nil
	})
	if err != nil {
		if notFound {
			log.Printf("board issues: session %s not found for issue #%d: %v", sessionID, issueNumber, err)
		} else {
			log.Printf("board issues: persist issue #%d metadata for session %s: %v", issueNumber, sessionID, err)
		}
		return
	}
	meta.Running = s.spawner != nil && s.spawner.Running(meta.SessionID)
	s.broadcastSessionUpdate(meta)
}

// handleBoardSolve serves POST /api/board/solve: posts a "/solve" (or
// "/solve resume <id>") comment on an issue on behalf of the logged-in user.
func (s *Server) handleBoardSolve(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	var req struct {
		Repo              string `json:"repo"`
		IssueNumber       int    `json:"issue_number"`
		ResumeRunID       string `json:"resume_run_id"`
		ExtraInstructions string `json:"extra_instructions"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	req.ResumeRunID = strings.TrimSpace(req.ResumeRunID)
	req.ExtraInstructions = strings.TrimSpace(req.ExtraInstructions)
	if !validBoardRepo(req.Repo) {
		boardError(w, http.StatusBadRequest, "invalid repo: want owner/name", id.AccessToken)
		return
	}
	if req.IssueNumber <= 0 {
		boardError(w, http.StatusBadRequest, "issue_number must be a positive integer", id.AccessToken)
		return
	}
	if !validResumeRunID(req.ResumeRunID) {
		boardError(w, http.StatusBadRequest, "resume_run_id must be numeric", id.AccessToken)
		return
	}
	comment := "/solve"
	if req.ResumeRunID != "" {
		comment = "/solve resume " + req.ResumeRunID
	}
	if req.ExtraInstructions != "" {
		comment += "\n" + req.ExtraInstructions
	}

	var commentResp struct {
		HTMLURL string `json:"html_url"`
	}
	err := s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "issues", strconv.Itoa(req.IssueNumber), "comments"), map[string]any{
		"body": comment,
	}, &commentResp)
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"comment_url": commentResp.HTMLURL})
}

// handleBoardFix serves POST /api/board/fix: posts a "/fix" (or
// "/fix resume <id>") comment on a pull request's issue thread on behalf of
// the logged-in user.
func (s *Server) handleBoardFix(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	var req struct {
		Repo              string `json:"repo"`
		PRNumber          int    `json:"pr_number"`
		ResumeRunID       string `json:"resume_run_id"`
		ExtraInstructions string `json:"extra_instructions"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	req.ResumeRunID = strings.TrimSpace(req.ResumeRunID)
	req.ExtraInstructions = strings.TrimSpace(req.ExtraInstructions)
	if !validBoardRepo(req.Repo) {
		boardError(w, http.StatusBadRequest, "invalid repo: want owner/name", id.AccessToken)
		return
	}
	if req.PRNumber <= 0 {
		boardError(w, http.StatusBadRequest, "pr_number must be a positive integer", id.AccessToken)
		return
	}
	if !validResumeRunID(req.ResumeRunID) {
		boardError(w, http.StatusBadRequest, "resume_run_id must be numeric", id.AccessToken)
		return
	}
	comment := "/fix"
	if req.ResumeRunID != "" {
		comment = "/fix resume " + req.ResumeRunID
	}
	if req.ExtraInstructions != "" {
		comment += "\n" + req.ExtraInstructions
	}

	var commentResp struct {
		HTMLURL string `json:"html_url"`
	}
	err := s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "issues", strconv.Itoa(req.PRNumber), "comments"), map[string]any{
		"body": comment,
	}, &commentResp)
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"comment_url": commentResp.HTMLURL})
}

// boardReleaseFieldMaxLen caps tag_name/target_commitish/name input. The
// values travel in the JSON body (not the URL path), but a length cap keeps
// pathological input away from GitHub's own limits.
const boardReleaseFieldMaxLen = 255

// validBoardReleaseField reports whether s is a plausible tag/ref/name value:
// non-empty after trim (when required), within the length cap, and free of
// control characters (GitHub rejects refs containing them anyway).
func validBoardReleaseField(s string, required bool) bool {
	if s == "" {
		return !required
	}
	if len(s) > boardReleaseFieldMaxLen {
		return false
	}
	return !strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

// handleBoardCreateRelease serves POST /api/board/releases: creates a GitHub
// release (tag + optional target commitish) on behalf of the logged-in user.
// Backs the Cut release modal on the Pre-release Audit READY verdict.
func (s *Server) handleBoardCreateRelease(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	var req struct {
		Repo            string `json:"repo"`
		TagName         string `json:"tag_name"`
		TargetCommitish string `json:"target_commitish"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	req.TagName = strings.TrimSpace(req.TagName)
	req.TargetCommitish = strings.TrimSpace(req.TargetCommitish)
	if !validBoardRepo(req.Repo) {
		boardError(w, http.StatusBadRequest, "invalid repo: want owner/name", id.AccessToken)
		return
	}
	if !validBoardReleaseField(req.TagName, true) {
		boardError(w, http.StatusBadRequest, "tag_name is required and must be a valid ref name", id.AccessToken)
		return
	}
	if !validBoardReleaseField(req.TargetCommitish, false) {
		boardError(w, http.StatusBadRequest, "target_commitish must be a valid ref name", id.AccessToken)
		return
	}
	payload := map[string]any{"tag_name": req.TagName}
	if req.TargetCommitish != "" {
		payload["target_commitish"] = req.TargetCommitish
	}
	var created struct {
		HTMLURL string `json:"html_url"`
	}
	if err := s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "releases"), payload, &created); err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"success":  true,
		"tag_name": req.TagName,
		"html_url": created.HTMLURL,
	})
}

// respondBoardGitHubError maps a githubRequest error onto a JSON response.
// 401/403/404/405/422 propagate their upstream status; everything else
// becomes 502. The message is always token-redacted and size-capped.
func (s *Server) respondBoardGitHubError(w http.ResponseWriter, token string, err error) {
	var actionErr *boardActionError
	if errors.As(err, &actionErr) {
		switch actionErr.status {
		case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusUnprocessableEntity:
			boardError(w, actionErr.status, actionErr.message, token)
			return
		}
		boardError(w, http.StatusBadGateway, actionErr.message, token)
		return
	}
	boardError(w, http.StatusBadGateway, err.Error(), token)
}

// boardAutomergeLabel is the fixed opt-in label name from the repo's
// .github/automerge-policy.json ("optInLabel"). It is a constant, never user
// input: /api/board/pr/automerge only ever adds or removes this label.
const boardAutomergeLabel = "automerge"

// validateBoardPRAction validates the repo/pr_number pair shared by the board
// PR actions after the handler has decoded its own body. It writes the 400
// response and returns ok=false when invalid.
func validateBoardPRAction(w http.ResponseWriter, token, repo string, prNumber int) bool {
	if !validBoardRepo(repo) {
		boardError(w, http.StatusBadRequest, "invalid repo: want owner/name", token)
		return false
	}
	if prNumber <= 0 {
		boardError(w, http.StatusBadRequest, "pr_number must be a positive integer", token)
		return false
	}
	return true
}

// handleBoardPRReview serves POST /api/board/pr/review: approves a pull
// request on behalf of the logged-in user. v1 submits the APPROVE event only.
func (s *Server) handleBoardPRReview(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	var req struct {
		Repo     string `json:"repo"`
		PRNumber int    `json:"pr_number"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	if !validateBoardPRAction(w, id.AccessToken, req.Repo, req.PRNumber) {
		return
	}
	err := s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "pulls", strconv.Itoa(req.PRNumber), "reviews"), map[string]any{
		"event": "APPROVE",
	}, nil)
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}

// handleBoardPRAutomerge serves POST /api/board/pr/automerge: adds or removes
// the fixed "automerge" opt-in label on a pull request on behalf of the
// logged-in user. The label name is a constant, never user input.
func (s *Server) handleBoardPRAutomerge(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	var req struct {
		Repo     string `json:"repo"`
		PRNumber int    `json:"pr_number"`
		Enabled  bool   `json:"enabled"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	if !validateBoardPRAction(w, id.AccessToken, req.Repo, req.PRNumber) {
		return
	}
	var err error
	if req.Enabled {
		err = s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "issues", strconv.Itoa(req.PRNumber), "labels"), map[string]any{
			"labels": []string{boardAutomergeLabel},
		}, nil)
	} else {
		err = s.githubRequest(r.Context(), id.AccessToken, http.MethodDelete, s.githubPath(req.Repo, "issues", strconv.Itoa(req.PRNumber), "labels", boardAutomergeLabel), nil, nil)
	}
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "automerge": req.Enabled})
}

// handleBoardPRMerge serves POST /api/board/pr/merge: merges a pull request
// on behalf of the logged-in user. merge_method defaults to "squash" and is
// validated against {squash, merge, rebase} before touching GitHub.
func (s *Server) handleBoardPRMerge(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	var req struct {
		Repo        string `json:"repo"`
		PRNumber    int    `json:"pr_number"`
		MergeMethod string `json:"merge_method"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	if !validateBoardPRAction(w, id.AccessToken, req.Repo, req.PRNumber) {
		return
	}
	method := strings.TrimSpace(req.MergeMethod)
	if method == "" {
		method = "squash"
	}
	if !slices.Contains([]string{"squash", "merge", "rebase"}, method) {
		boardError(w, http.StatusBadRequest, "merge_method must be one of squash, merge, rebase", id.AccessToken)
		return
	}
	err := s.githubRequest(r.Context(), id.AccessToken, http.MethodPut, s.githubPath(req.Repo, "pulls", strconv.Itoa(req.PRNumber), "merge"), map[string]any{
		"merge_method": method,
	}, nil)
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "merged": true, "merge_method": method})
}
