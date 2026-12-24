package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// maxBoardReleaseTagNameBytes is the maximum tag_name length accepted by
// POST /api/board/releases (GitHub releases cap tag names at 100 chars via
// the API's own validation; we mirror it up front for a clearer 400).
const maxBoardReleaseTagNameBytes = 100

// handleBoardCreateRelease serves POST /api/board/releases: creates a GitHub
// release (and its tag) on behalf of the logged-in user, running on the
// user's token via boardIdentity. The core (CreateRelease) is shared with
// the Slack in-thread !release command (issue #684), which has no browser
// token and instead runs on the hub's GitHub App installation token — either
// way the release and the tag push are attributed to the token's owner.
//
// Creating the release with a new tag_name makes GitHub create the tag (on
// target_commitish, defaulting to the default-branch HEAD) and publish the
// release in one call; the tag push then fires any on: push: tags: /
// on: release: workflows in the target repo, so no dispatchable workflow is
// required in the factory repos.
//
// Known limitation: a target commit that is unreachable from the default
// branch cannot be tagged through the releases API — GitHub would need a
// POST /repos/{repo}/tags call first to materialize the tag. Supporting
// arbitrary SHAs is out of scope for v1.
func (s *Server) handleBoardCreateRelease(w http.ResponseWriter, r *http.Request) {
	id, ok := s.boardIdentity(w, r)
	if !ok {
		return
	}
	var req struct {
		Repo            string `json:"repo"`
		TagName         string `json:"tag_name"`
		Name            string `json:"name"`
		Body            string `json:"body"`
		TargetCommitish string `json:"target_commitish"`
		Prerelease      bool   `json:"prerelease"`
		Draft           bool   `json:"draft"`
		// SessionID is the optional audit session the cut was made from
		// (the UI threads it from openCutReleaseModal, issue #685): it rides
		// on the release_created event so the Slack notifier can thread the
		// announcement onto the audit session's thread.
		SessionID string `json:"session_id"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	req.TagName = strings.TrimSpace(req.TagName)
	req.Name = strings.TrimSpace(req.Name)
	req.TargetCommitish = strings.TrimSpace(req.TargetCommitish)
	req.SessionID = strings.TrimSpace(req.SessionID)
	if !validBoardRepo(req.Repo) {
		boardError(w, http.StatusBadRequest, "invalid repo: want owner/name", id.AccessToken)
		return
	}
	if req.TagName == "" {
		boardError(w, http.StatusBadRequest, "tag_name is required", id.AccessToken)
		return
	}
	if utf8.RuneCountInString(req.TagName) > maxBoardReleaseTagNameBytes {
		boardError(w, http.StatusBadRequest, "tag_name must be at most 100 characters", id.AccessToken)
		return
	}
	for _, r2 := range req.TagName {
		if unicode.IsSpace(r2) || unicode.IsControl(r2) {
			boardError(w, http.StatusBadRequest, "tag_name must not contain whitespace or control characters", id.AccessToken)
			return
		}
	}
	if !s.requireRepoWrite(w, r, req.Repo) {
		// Repo-scope write gate (issue #583).
		return
	}
	// Session-write gate on the client-supplied session_id (#691 review):
	// the id rides on the release_created event and threads the announcement
	// onto that session's Slack thread, so under enforcement a caller must
	// hold write on the session, not just on the release repo. Mirrors
	// handleBoardCreateIssue (unknown session fails open, matching the
	// fail-open metadata stitching there).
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

	release, err := s.CreateRelease(r.Context(), id.AccessToken, ReleaseRequest{
		Repo:            req.Repo,
		TagName:         req.TagName,
		Name:            req.Name,
		Body:            req.Body,
		TargetCommitish: req.TargetCommitish,
		Prerelease:      req.Prerelease,
		Draft:           req.Draft,
	})
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	// Announce the cut on the hub event stream (issue #685), mirroring
	// publishIssueCreated: fail-open through publishEvent, never blocking
	// or failing the 201. Tag-only and workflow-dispatch modes emit nothing
	// (they go through the other handlers) — only a real GitHub Release
	// fires the event.
	tagName := release.TagName
	if strings.TrimSpace(tagName) == "" {
		tagName = req.TagName
	}
	s.publishReleaseCreated(req.Repo, tagName, release.HTMLURL, req.SessionID, "")
	writeJSON(w, http.StatusCreated, map[string]any{
		"tag_name": release.TagName,
		"html_url": release.HTMLURL,
		"id":       release.ID,
	})
}

// publishReleaseCreated publishes the release_created hub event (issue
// #685) after a successful GitHub Release creation. Mirrors
// publishIssueCreated: publishing goes through publishEvent (bounded
// background context, fail-open, logged on error) so it never blocks or
// fails the caller. sessionID and origin are optional: sessionID (the
// audit session the cut was made from, when known) lets the Slack notifier
// thread the announcement onto that session's thread; origin marks a
// Slack-sourced cut (!release), whose in-thread reply is already the
// confirmation (the notifier skips delivery for it).
func (s *Server) publishReleaseCreated(repo, tag, htmlURL, sessionID, origin string) {
	payload := map[string]any{
		"type":     "release_created",
		"repo":     repo,
		"tag":      tag,
		"html_url": htmlURL,
	}
	if sessionID != "" {
		payload["session_id"] = sessionID
	}
	if origin != "" {
		payload["origin"] = origin
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	s.publishEvent(events.Event{Type: "release_created", Repo: repo, SessionID: sessionID, Payload: json.RawMessage(b)})
	// Release watch (issue #850, flag-gated by cfg.ReleaseWatch): arm the
	// post-cut verifier over the release/deploy ledger rows + deployment
	// records for this tag. This single hook covers both origin paths (the
	// Slack !release command through PublishReleaseCreated and the Hub UI's
	// Cut Release with a session_id); an empty session id or a flag off is a
	// no-op, and a repeat arming of the same (repo, tag) is ignored.
	if s.releaseWatch && sessionID != "" {
		s.armReleaseWatch(repo, tag, sessionID, time.Now().UTC())
	}
}

// PublishReleaseCreated publishes the release_created hub event on behalf
// of the Slack !release path (issue #685): it passes the audit session id
// and origin "slack" so the notifier threads the announcement onto the
// audit session's thread and skips re-posting the already-confirmed
// in-thread reply.
func (s *Server) PublishReleaseCreated(repo, tag, htmlURL, sessionID, origin string) {
	s.publishReleaseCreated(repo, tag, htmlURL, sessionID, origin)
}

// ReleaseRequest is the token-parameterized input of CreateRelease; callers
// (the board handler and the Slack !release command) validate their own
// repo/tag shapes before constructing it.
type ReleaseRequest struct {
	Repo            string
	TagName         string
	Name            string
	Body            string
	TargetCommitish string
	Prerelease      bool
	Draft           bool
	// CreateGitHubRelease opts into a published GitHub Release when the repo
	// has no release workflow (issue #755): without it, CutRelease takes the
	// tag-only default (a lightweight tag, no Release object) to match the
	// web UI's cut-release modal. The board handler never sets it — it stays
	// the explicit release path the UI's opt-in toggle uses.
	CreateGitHubRelease bool
}

// ReleaseResult is the created GitHub release object (the fields the hub
// surfaces back to the user).
type ReleaseResult struct {
	ID      int64  `json:"id"`
	TagName string `json:"tag_name"`
	HTMLURL string `json:"html_url"`
}

// CreateRelease is the shared core of release creation (issue #684): it
// POSTs the GitHub releases endpoint with the given API token — the
// logged-in user's token on the board path, the hub's GitHub App
// installation token on the Slack in-thread !release path — creating the
// tag (on target_commitish, defaulting to the default-branch HEAD) and
// publishing the release in one call. generate_release_notes is always
// set so GitHub auto-generates the release notes from the pushed changes.
func (s *Server) CreateRelease(ctx context.Context, token string, req ReleaseRequest) (ReleaseResult, error) {
	payload := map[string]any{
		"tag_name":               req.TagName,
		"prerelease":             req.Prerelease,
		"draft":                  req.Draft,
		"generate_release_notes": true,
	}
	if req.Name != "" {
		payload["name"] = req.Name
	}
	if req.Body != "" {
		payload["body"] = req.Body
	}
	if req.TargetCommitish != "" {
		payload["target_commitish"] = req.TargetCommitish
	}
	var release ReleaseResult
	if err := s.githubPost(ctx, token, s.githubPath(req.Repo, "releases"), payload, &release); err != nil {
		return ReleaseResult{}, err
	}
	return release, nil
}

// ReleaseCutResult reports which release path a dispatch-aware cut took
// (issues #723, #755).
type ReleaseCutResult struct {
	// Dispatched is true when the cut ran as a workflow_dispatch of the
	// repo's release workflow instead of creating a GitHub Release.
	Dispatched bool
	// Workflow is the dispatched workflow's bare filename (dispatch mode
	// only; empty in create mode).
	Workflow string
	// Release is the created GitHub release (explicit create mode only;
	// zero in dispatch and tag-only modes — the dispatch POST answers 204
	// with no run object).
	Release ReleaseResult
	// Tagged is true when the cut ran tag-only (issue #755): a lightweight
	// git tag with no GitHub Release object, fired the repo's tag-triggered
	// workflows instead.
	Tagged bool
	// Tag and SHA are the tag name and the 40-char commit sha the tag-only
	// cut landed on (tag-only mode only).
	Tag string
	SHA string
}

// ErrDispatchCutFailure marks every error CutRelease returns after it
// decided to take (or could not rule out) the dispatch path (issue #724
// review): a workflow-detection failure, an unresolvable dispatch ref, or a
// failed dispatch POST. The create-path lost-response recovery
// (ReleaseExists) must not apply to these errors: an existing release for
// the tag proves nothing about whether a dispatch landed (a pre-existing
// release is not a cut made by this invocation), and a missing release
// cannot rule out a dispatch POST whose response was lost.
var ErrDispatchCutFailure = errors.New("dispatch-path release cut failed")

// dispatchCutError wraps a dispatch-path failure in ErrDispatchCutFailure
// while preserving the underlying error chain (errors.Is/As still reach it).
func dispatchCutError(err error) error {
	return fmt.Errorf("%w: %v", ErrDispatchCutFailure, err)
}

// ErrTagCutFailure marks every error CutRelease returns after it decided to
// take the tag-only path (issue #755): a commitish/SHA resolution failure or
// a failed tag-ref POST. Callers (the Slack !release command) use it to run
// the *tag* lost-response recovery (TagExists) instead of the release-path
// recovery (ReleaseExists).
var ErrTagCutFailure = errors.New("tag-path release cut failed")

// tagCutError wraps a tag-path failure in ErrTagCutFailure while preserving
// the underlying error chain.
func tagCutError(err error) error {
	return fmt.Errorf("%w: %v", ErrTagCutFailure, err)
}

// CutRelease is the dispatch-aware release core (issues #723, #755) with
// three paths:
//  1. The repo has a release workflow (.github/workflows/release.yml or
//     release.yaml) → dispatch it; repos whose cut-release flow lives in
//     their own release workflow must never receive a hub-created Release
//     object.
//  2. No workflow and no explicit CreateGitHubRelease opt-in (the default,
//     issue #755) → tag-only: a lightweight git tag with no Release object,
//     matching the web UI's tag-first cutrelease.js default, so the repo's
//     tag-triggered workflows (containers, release notes) fire once with no
//     duplicate published Release. Tag-path errors are wrapped in
//     ErrTagCutFailure for the tag lost-response recovery.
//  3. No workflow and CreateGitHubRelease → CreateRelease (explicit opt-in
//     only; the board handler and Slack !release --release).
//
// It fails closed: a workflow-detection error, an unresolvable dispatch ref,
// or a failed dispatch returns an error rather than silently falling back to
// another path — a silent wrong-path cut is exactly the incident this core
// exists to prevent. The dispatch mirrors the board UI's payload (inputs
// {version, dry_run}) and dispatches on the request's TargetCommitish, else
// the repo's default branch. Every dispatch-path error is wrapped in
// ErrDispatchCutFailure so callers can tell dispatch failures from
// create/tag failures without running the wrong recovery on them.
func (s *Server) CutRelease(ctx context.Context, token string, req ReleaseRequest) (ReleaseCutResult, error) {
	req.Repo = strings.TrimSpace(req.Repo)
	req.TagName = strings.TrimSpace(req.TagName)
	if !validBoardRepo(req.Repo) || req.TagName == "" {
		return ReleaseCutResult{}, errors.New("CutRelease: repo must be owner/name and tag_name is required")
	}
	path, _, found, err := s.findReleaseWorkflow(ctx, token, req.Repo)
	if err != nil {
		return ReleaseCutResult{}, dispatchCutError(fmt.Errorf("release workflow detection failed for %s: %w", req.Repo, err))
	}
	if found {
		// The dispatch endpoint takes the bare workflow filename; the
		// pattern check is defense in depth so a detected filename can
		// never inject URL segments into the dispatch call.
		workflow := path[strings.LastIndex(path, "/")+1:]
		if !boardWorkflowFilenamePattern.MatchString(workflow) {
			return ReleaseCutResult{}, dispatchCutError(fmt.Errorf("release workflow detection returned an invalid workflow filename %q for %s", workflow, req.Repo))
		}
		ref := strings.TrimSpace(req.TargetCommitish)
		if ref == "" {
			ref, err = s.repoDefaultBranch(ctx, token, req.Repo)
			if err != nil {
				return ReleaseCutResult{}, dispatchCutError(err)
			}
		}
		inputs := map[string]string{"version": req.TagName, "dry_run": "false"}
		// Since issue #797 (JobRunner Phase 3.1) the dispatch runs through the
		// provider-agnostic JobRunner seam: identical workflow_dispatch API
		// call, plus a best-effort queued release-job ledger row. Issue #933:
		// the cut's tag rides on the row as ExternalRef.Tag (Ref keeps the
		// dispatch ref), so the dispatch-cut release is tag-attributable —
		// the release watch corroborates the settle from the recorded tag.
		if _, err := s.githubJobRunner(token).Dispatch(ctx, JobSpec{
			Kind:     state.JobKindRelease,
			Repo:     req.Repo,
			Workflow: workflow,
			Ref:      ref,
			Tag:      req.TagName,
			Inputs:   inputs,
		}); err != nil {
			return ReleaseCutResult{}, dispatchCutError(fmt.Errorf("release workflow dispatch failed for %s: %w", req.Repo, err))
		}
		return ReleaseCutResult{Dispatched: true, Workflow: workflow}, nil
	}
	if !req.CreateGitHubRelease {
		// Tag-first default (issue #755): never fall back to CreateRelease —
		// a duplicate published Release is exactly what the UI path avoids.
		tagged, err := s.CreateTag(ctx, token, req.Repo, req.TagName, req.TargetCommitish)
		if err != nil {
			return ReleaseCutResult{}, tagCutError(fmt.Errorf("tag cut failed for %s: %w", req.Repo, err))
		}
		return ReleaseCutResult{Tagged: true, Tag: tagged.TagName, SHA: tagged.SHA}, nil
	}
	release, err := s.CreateRelease(ctx, token, req)
	if err != nil {
		return ReleaseCutResult{}, err
	}
	return ReleaseCutResult{Release: release}, nil
}

// repoDefaultBranch resolves a repo's default branch (GET /repos/{repo}),
// the dispatch ref for CutRelease when the caller pinned no TargetCommitish
// (issue #723; same resolution POST /api/board/tags uses).
func (s *Server) repoDefaultBranch(ctx context.Context, token, repo string) (string, error) {
	var info struct {
		DefaultBranch string `json:"default_branch"`
	}
	if err := s.githubRequest(ctx, token, http.MethodGet, fmt.Sprintf("%s/repos/%s", s.githubAPIBaseURL, repo), nil, &info); err != nil {
		return "", fmt.Errorf("could not resolve default branch for %s: %w", repo, err)
	}
	if strings.TrimSpace(info.DefaultBranch) == "" {
		return "", fmt.Errorf("could not resolve default branch for %s", repo)
	}
	return info.DefaultBranch, nil
}

// ReleaseExists reports whether a release already exists for repo+tag on the
// releases endpoint (GET /repos/{repo}/releases/tags/{tag}) with the given
// API token. Callers (the Slack in-thread !release command, issue #684
// review) use it after a failed create to tell "nothing was created" apart
// from "GitHub created it but the response was lost" (timeout after the
// POST landed, or a decode failure): only then is the cut recognized as
// already done instead of failing retries with the raw upstream error.
// Any error (including a 404 for an unknown tag) reports false.
func (s *Server) ReleaseExists(ctx context.Context, token, repo, tag string) bool {
	if !validBoardRepo(repo) || tag == "" {
		return false
	}
	var release ReleaseResult
	if err := s.githubRequest(ctx, token, http.MethodGet, s.githubPath(repo, "releases", "tags", tag), nil, &release); err != nil {
		return false
	}
	return true
}
