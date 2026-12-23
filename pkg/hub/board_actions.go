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

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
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
	if !s.requireRepoWrite(w, r, req.Repo) {
		// Repo-scope write gate (issue #583).
		return
	}
	if s.enforceAuthz && req.SessionID != "" {
		meta, err := s.state.Get(r.Context(), req.SessionID)
		if err != nil {
			if !errors.Is(err, sessions.ErrNotFound) {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session store unavailable"})
				return
			}
		} else if meta != nil {
			if !s.requireSessionWrite(w, r, meta) {
				return
			}
		}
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
		// NOTE: no clearWaveWrapUpStamp here. The lazy Task row minted below
		// is deliberately UNLINKED (no PlannerSessionID, issue #768), so it
		// never joins ListTasks(plannerID): the wave task list is unchanged
		// and still all-terminal, and clearing WaveWrapUpAt would only
		// disarm the at-most-once guard, letting a later re-entry (e.g. the
		// audit HOLD turn-end gate) re-fire the wrap-up for the same wave.
	}

	// Lazy Task row (issue #768): a board-created issue never passes the
	// planner-MCP draft pipeline, so mint its lifecycle row here. Status
	// matches the submit mode: plain create → submitted, solve → solving,
	// queue_solve → queued. Best-effort and fail-open (the GitHub issue is
	// already created by this point, so the 201 never fails on this), and
	// the stamp follows the #738 rule: never on planner sessions, only on
	// single-issue non-planner sessions with a session_id.
	//
	// The mint stays UNLINKED (no PlannerSessionID, issue #768 review),
	// matching the plannerdrafts.go and archive.go mints: a session-linked
	// row would make ListTasks(sessionID) non-empty, flipping the session
	// onto the task-backed SubmitPlannerDrafts / UI loadIssueDrafts path
	// and hiding any remaining unsubmitted transcript drafts. ExternalRef
	// drives the lifecycle; the session's own TaskID stamp (non-planner
	// single-issue sessions only) carries the linkage instead.
	if s.tasks != nil {
		mode := ""
		switch {
		case req.Solve:
			mode = PlannerDraftModeSolve
		case req.QueueSolve:
			mode = PlannerDraftModeQueue
		}
		if id, ok := s.ensureTaskForPair(r.Context(), req.Repo, created.Number, autoTaskSpec{
			Title:  req.Title,
			Body:   req.Body,
			URL:    created.HTMLURL,
			Status: autoTaskStatusForMode(mode),
			// Attribution (issue #873): the browser principal who filed the
			// issue becomes the task's created_by.
			CreatedBy: id.User,
		}); ok && req.SessionID != "" {
			s.stampTaskIDForSession(r.Context(), req.SessionID, id)
		}
	}
	// Record the created issue in the session's submission ledger BEFORE the
	// mode follow-up (mirrors the transcript path's ordering, issue #768
	// review): the ledger shows the issue was created and — once the entry
	// is upgraded below with the dispatch outcomes — that its /solve comment
	// or queued-solve label already landed, so a later submission path
	// never re-posts /solve (or re-applies the label) on this
	// already-dispatched issue, and a !submit retry never re-creates the
	// issue as a duplicate. Upgraded below with the actual dispatch
	// outcomes; best-effort and fail-open.
	if req.SessionID != "" {
		s.recordSubmittedDraft(r.Context(), req.SessionID, req.Title, created.Number, created.HTMLURL, false, false)
	}

	respBody := map[string]any{
		"issue_number": created.Number,
		"html_url":     created.HTMLURL,
	}
	var solveCommentOK bool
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
		solveCommentOK = true
	}
	var queueSolveOK bool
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
		} else {
			queueSolveOK = true
		}
	}
	// Upgrade the ledger entry with the follow-ups that actually landed, so a
	// later submission path of this session sees them as dispatched and
	// never re-posts /solve or re-applies the queued-solve label (issue #768
	// review). A failed /solve comment returned above without reaching here,
	// leaving the entry's flags undelivered so the re-dispatch stays
	// recoverable.
	if req.SessionID != "" {
		s.recordSubmittedDraft(r.Context(), req.SessionID, req.Title, created.Number, created.HTMLURL, solveCommentOK, queueSolveOK)
	}
	// Report the submission to the outbound notifier (issue #550): the
	// notifier renders it into the planner's /plan Slack thread when the
	// session has a mapped thread. Published AFTER the solve/queue_solve
	// follow-ups, with the solve and queue_solve flags conditioned on the
	// corresponding follow-up actually succeeding: a failed /solve comment
	// POST returns before this point (nothing is announced), while a failed
	// queued-solve label application still returns 201 but omits
	// queue_solve, so Slack never announces a solve (queued or queued-later)
	// that will not fire. publishEvent is non-blocking and fail-open
	// (mirrors the egress_denied emission), so it never delays or fails the
	// 201.
	s.publishIssueCreated(req.Repo, created.Number, created.HTMLURL, req.Title, req.SessionID, solveCommentOK, queueSolveOK)

	writeJSON(w, http.StatusCreated, respBody)
}

// linkIssueToSession records the created GitHub issue on the referenced
// session's metadata and broadcasts the update so the factory card stitches
// to the issue immediately. It is strictly best-effort: an unknown/missing
// session or a store failure is logged and swallowed so the issue creation
// response is unaffected.
//
// Issue links are recorded two ways (issue #399):
//   - IssueRefs: the authoritative, repo-qualified list. Every submission
//     appends {targetRepo, issueNumber} (deduped by repo+number), so a
//     planner's cross-repo drafts never pollute the flat, repo-less
//     IssueNumbers list.
//   - IssueNumber/IssueNumbers: legacy flat bookkeeping, kept for pre-IssueRefs
//     consumers and appended only for same-repo (or repo-less) submissions.
//
// A planner carrying a bare, pre-#399 IssueNumber (settings "Link Issue" set
// it without any ref) also gets its home-repo ref minted on every link, so
// the board's refs-confirmation gate never detaches it once a cross-repo ref
// lands.
//
// The session's home Repo is stamped on its FIRST link only (healing a stale
// or typo'd repo, issue #97); once any issue is linked, Repo is sticky so a
// later cross-repo submission never re-keys the session.
func (s *Server) linkIssueToSession(ctx context.Context, sessionID string, issueNumber int, repo string) {
	if sessionID == "" || issueNumber <= 0 {
		return
	}
	targetRepo := strings.TrimSpace(repo)
	var notFound bool
	meta, err := s.state.Update(ctx, sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			notFound = true
			return nil, sessions.ErrNotFound
		}
		// Heal the home repo on the session's first link only: an empty or
		// typo'd seed repo is re-keyed to the submitted repo, but once any
		// issue is linked the repo is sticky — cross-repo drafts must not
		// re-key the session (issue #399). Evaluated BEFORE the ref append so
		// the ref being recorded here does not mask the first-link state.
		firstLink := existing.IssueNumber == 0 && len(existing.IssueNumbers) == 0 && len(existing.IssueRefs) == 0
		if targetRepo != "" && (existing.Repo == "" || firstLink) {
			existing.Repo = targetRepo
		}
		if targetRepo != "" {
			dup := false
			for _, r := range existing.IssueRefs {
				if strings.EqualFold(r.Repo, targetRepo) && r.Number == issueNumber {
					dup = true
					break
				}
			}
			if !dup {
				existing.IssueRefs = append(existing.IssueRefs, sessions.IssueRef{Repo: targetRepo, Number: issueNumber})
			}
		}
		// A planner carrying a bare, pre-#399 IssueNumber (the old settings
		// "Link Issue" flow set it without appending to IssueNumbers or any
		// ref) must also get its home-repo ref here: once ANY ref exists on
		// the session, buildCards' refs-confirmation gate zeroes the
		// unconfirmed IssueNumber and the planner silently detaches from the
		// card for its manually linked issue. Mint {existing.Repo,
		// existing.IssueNumber} when no matching ref exists (same dedup
		// pattern as the settings/archive mints). Evaluated after the repo
		// heal so the ref is minted against the corrected home repo.
		if existing.SessionKind == sessions.KindPlanner && existing.IssueNumber > 0 && strings.TrimSpace(existing.Repo) != "" {
			homeRepo := strings.TrimSpace(existing.Repo)
			haveHomeRef := false
			for _, r := range existing.IssueRefs {
				if r.Number == existing.IssueNumber && strings.EqualFold(strings.TrimSpace(r.Repo), homeRepo) {
					haveHomeRef = true
					break
				}
			}
			if !haveHomeRef {
				existing.IssueRefs = append(existing.IssueRefs, sessions.IssueRef{Repo: homeRepo, Number: existing.IssueNumber})
			}
		}
		// Legacy flat bookkeeping, evaluated after the heal: same-repo (or
		// repo-less) submissions behave exactly as before; cross-repo
		// submissions no longer append to IssueNumbers nor touch IssueNumber.
		if targetRepo == "" || strings.EqualFold(targetRepo, existing.Repo) {
			if existing.IssueNumber == 0 {
				existing.IssueNumber = issueNumber
			}
			if !slices.Contains(existing.IssueNumbers, issueNumber) {
				existing.IssueNumbers = append(existing.IssueNumbers, issueNumber)
			}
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

// publishIssueCreated publishes the issue_created hub event (issue #550)
// after a successful POST /api/board/issues. The solve/queue_solve flags
// ride along so the Slack message can say "solve queued". Publishing goes
// through publishEvent (bounded background context, fail-open, logged on
// error) — like the egress_denied emission it never blocks the request.
func (s *Server) publishIssueCreated(repo string, issueNumber int, htmlURL, title, sessionID string, solve, queueSolve bool) {
	payload := map[string]any{
		"type":         "issue_created",
		"repo":         repo,
		"issue_number": issueNumber,
		"html_url":     htmlURL,
		"title":        title,
		"session_id":   sessionID,
	}
	if solve {
		payload["solve"] = true
	}
	if queueSolve {
		payload["queue_solve"] = true
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	s.publishEvent(events.Event{Type: "issue_created", Repo: repo, SessionID: sessionID, Payload: json.RawMessage(b)})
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
	if !s.requireRepoWrite(w, r, req.Repo) {
		// Repo-scope write gate (issue #583).
		return
	}
	// Dependency gate (issue #732): a fresh /solve of an issue mapped to a
	// task with unfinished non-abandoned internal deps gets a 409 listing the
	// blockers; taskless sessions pass through unchanged (fail open). Resuming
	// an already-admitted run (resume_run_id) is exempt: the board keeps Resume
	// WIP enabled for runs dispatched under the first-batch carve-out.
	if req.ResumeRunID == "" {
		if blockers := s.taskSolveGateForIssue(r.Context(), req.Repo, req.IssueNumber); len(blockers) > 0 {
			boardError(w, http.StatusConflict, fmt.Sprintf("cannot /solve issue #%d: task dependencies are not done: %s", req.IssueNumber, formatDispatchBlockers(blockers)), id.AccessToken)
			return
		}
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
	if !s.requireRepoWrite(w, r, req.Repo) {
		// Repo-scope write gate (issue #583).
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
	if !s.requireRepoWrite(w, r, req.Repo) {
		// Repo-scope write gate (issue #583).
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
	if !s.requireRepoWrite(w, r, req.Repo) {
		// Repo-scope write gate (issue #583).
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

// handleCancelSession serves POST /api/sessions/{id}/cancel: cancels an
// in-flight automated CI session (write-branch / review / suggest /
// release-draft) by asking GitHub Actions to cancel its workflow run.
// Automated sessions run as GitHub Actions runs in ARC runner pods and are
// not spawned by the hub spawner, so /close cannot reach them and this
// endpoint is the only cancel path.
//
// On success (GitHub 202) the session is deliberately left active: the
// cancel sends SIGTERM to the ARC runner, whose if: always() final archive
// upload then arrives at the hub as the normal (still-active) session
// finalization. Finalizing locally instead would race the runner's own
// archive commit. The runner's final archive finalizes the session on its
// own.
//
// A 409 from GitHub means the run already completed or was cancelled
// upstream (the "zombie" case where the final upload never arrived): the
// session is finalized locally, mirroring handleCloseSession's direct-
// finalize branch. Any other upstream error propagates via
// respondBoardGitHubError (token-redacted).
func (s *Server) handleCancelSession(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	sessionID := r.PathValue("id")
	meta, err := s.state.Get(r.Context(), sessionID)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if meta.Status == sessions.StatusClosed {
		// Idempotent no-op: nothing to cancel, no state mutation.
		writeJSON(w, http.StatusOK, map[string]any{"status": "closed", "cancelled": false})
		return
	}
	if !meta.SessionKind.IsAutomated() {
		boardError(w, http.StatusBadRequest, "session is not automated; use POST /api/sessions/{id}/close", id.AccessToken)
		return
	}
	if !validBoardRepo(meta.Repo) {
		boardError(w, http.StatusBadRequest, "session metadata has an invalid repo; cannot cancel", id.AccessToken)
		return
	}
	if meta.RunID == "" || !boardResumeRunIDPattern.MatchString(meta.RunID) {
		boardError(w, http.StatusBadRequest, "session metadata has no numeric run_id; cannot cancel", id.AccessToken)
		return
	}
	// Since issue #797 (JobRunner Phase 3.1) the cancel runs through the
	// provider-agnostic JobRunner seam: the identical cancel POST (202 /
	// 409 statuses and error chain preserved verbatim for the branches
	// below). The runner writes no ledger row — the terminal lifecycle
	// transition belongs to the webhook/archive ingestion path.
	err = s.githubJobRunner(id.AccessToken).Cancel(r.Context(), JobCancelRef{
		Repo: meta.Repo,
		Ref:  &state.JobExternalRef{Provider: string(state.JobProviderGitHubActions), RunID: meta.RunID},
	})
	if err == nil {
		// GitHub accepted the cancel (202). Leave the session active so the
		// runner's if: always() final archive upload is still accepted.
		writeJSON(w, http.StatusAccepted, map[string]any{
			"status": "cancelling",
			"run_id": meta.RunID,
			"repo":   meta.Repo,
		})
		return
	}
	var actionErr *boardActionError
	if errors.As(err, &actionErr) && actionErr.status == http.StatusConflict {
		// The run is already completed/cancelled upstream: the final archive
		// upload will never arrive, so finalize the zombie session locally.
		// The guard inside the Update fn protects the case where a concurrent
		// finalize (e.g. the archive handler's commit) landed after the outer
		// status check above: the archive-recorded outcome must not be
		// clobbered with "cancelled", so an already-closed session is left
		// untouched and answered with the idempotent closed no-op response.
		var alreadyClosed bool
		finalMeta, uerr := s.state.Update(r.Context(), sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil {
				return nil, &metaUpdateError{status: http.StatusNotFound, msg: "session not found"}
			}
			if existing.Status == sessions.StatusClosed {
				alreadyClosed = true
				return nil, nil // no save: keep the committed terminal metadata
			}
			now := time.Now().UTC().Format(time.RFC3339)
			existing.Status = sessions.StatusClosed
			existing.UpdatedAt = now
			existing.EndedAt = now
			existing.EndReason = "cancelled"
			return existing, nil
		})
		if uerr != nil {
			respondMetaUpdate(w, uerr)
			return
		}
		if alreadyClosed {
			writeJSON(w, http.StatusOK, map[string]any{"status": "closed", "cancelled": false})
			return
		}
		rep := sessions.ClosedReport{
			Status:      "ok",
			FinalOffset: finalMeta.LastOffset,
			PartCount:   finalMeta.PartCount,
			Hash:        finalMeta.Hash,
		}
		cb, _ := json.Marshal(rep)
		_ = s.store.Put(r.Context(), sessions.ClosedKey(sessionID), cb, sessions.JSONContentType)
		// Under the state lock so a concurrent daemon resume-rebase cannot be
		// observed mid-flight (see composeSessionLocked).
		_ = s.composeSessionLocked(r.Context(), sessionID)
		s.tokens.Revoke(sessionID)
		finalMeta.Running = s.spawner != nil && s.spawner.Running(sessionID)
		s.broadcastSessionUpdate(finalMeta)
		raw, merr := json.Marshal(finalMeta)
		if merr == nil {
			var out map[string]any
			if json.Unmarshal(raw, &out) == nil {
				out["finalized_stale"] = true
				writeJSON(w, http.StatusOK, out)
				return
			}
		}
		writeJSON(w, http.StatusOK, finalMeta)
		return
	}
	s.respondBoardGitHubError(w, id.AccessToken, err)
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
	if !s.requireRepoWrite(w, r, req.Repo) {
		// Repo-scope write gate (issue #583).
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
