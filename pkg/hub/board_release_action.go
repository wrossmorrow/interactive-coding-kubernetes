package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"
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
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	req.TagName = strings.TrimSpace(req.TagName)
	req.Name = strings.TrimSpace(req.Name)
	req.TargetCommitish = strings.TrimSpace(req.TargetCommitish)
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
	writeJSON(w, http.StatusCreated, map[string]any{
		"tag_name": release.TagName,
		"html_url": release.HTMLURL,
		"id":       release.ID,
	})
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
