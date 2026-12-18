package hub

import (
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
// release (and its tag) on behalf of the logged-in user. The request runs
// entirely on the user's token via boardIdentity — never the hub's GitHub App
// token — so the release and the tag push are attributed to the user.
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

	payload := map[string]any{
		"tag_name":   req.TagName,
		"prerelease": req.Prerelease,
		"draft":      req.Draft,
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

	var release struct {
		ID      int64  `json:"id"`
		TagName string `json:"tag_name"`
		HTMLURL string `json:"html_url"`
	}
	err := s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "releases"), payload, &release)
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
