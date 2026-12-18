package hub

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"
)

// handleBoardCreateTag serves POST /api/board/tags: creates a lightweight
// git tag on behalf of the logged-in user, without any GitHub Release object.
// The request runs entirely on the user's token via boardIdentity — never the
// hub's GitHub App token — so the tag push is attributed to the user.
//
// The tag push fires on: push: tags: workflows (container builds, release
// notes) in the target repo with zero auto-generated notes, which is the
// right default for repos that already have a release workflow but no
// release.yml dispatch target. Repos that want a GitHub Release can create
// one afterwards via POST /api/board/releases on the existing tag.
//
// Unlike POST /repos/{repo}/releases (whose target_commitish accepts a branch
// name), POST /repos/{repo}/git/refs requires sha to be a 40-char commit SHA.
// So this handler resolves the commit first:
//  1. target_commitish if provided, else the repo's default_branch
//     (GET /repos/{repo}).
//  2. GET /repos/{repo}/commits/{target} to resolve the 40-char sha.
//  3. POST /repos/{repo}/git/refs with {ref: "refs/tags/<tag>", sha}.
func (s *Server) handleBoardCreateTag(w http.ResponseWriter, r *http.Request) {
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

	// 1. Resolve the target: explicit target_commitish, else default branch.
	target := req.TargetCommitish
	if target == "" {
		var repo struct {
			DefaultBranch string `json:"default_branch"`
		}
		if err := s.githubRequest(r.Context(), id.AccessToken, http.MethodGet, fmt.Sprintf("%s/repos/%s", s.githubAPIBaseURL, req.Repo), nil, &repo); err != nil {
			s.respondBoardGitHubError(w, id.AccessToken, err)
			return
		}
		target = strings.TrimSpace(repo.DefaultBranch)
		if target == "" {
			s.respondBoardGitHubError(w, id.AccessToken, &boardActionError{status: http.StatusBadGateway, message: "could not resolve default branch for " + req.Repo})
			return
		}
	}

	// 2. Resolve the target to a 40-char commit SHA. PathEscape keeps
	// slash-containing refs ("feature/foo", an explicit target_commitish
	// like "release/2024.1") a single path segment, matching the hub
	// convention in board_fetcher.go.
	var commit struct {
		SHA string `json:"sha"`
	}
	if err := s.githubRequest(r.Context(), id.AccessToken, http.MethodGet, s.githubPath(req.Repo, "commits", url.PathEscape(target)), nil, &commit); err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	if commit.SHA == "" {
		s.respondBoardGitHubError(w, id.AccessToken, &boardActionError{status: http.StatusBadGateway, message: "could not resolve commit sha for " + target})
		return
	}

	// 3. Create the tag ref pointing at the resolved commit.
	ref := "refs/tags/" + req.TagName
	var created struct {
		Ref string `json:"ref"`
		SHA string `json:"sha"`
	}
	// A bare sha with no object type creates a lightweight tag ref.
	err := s.githubPost(r.Context(), id.AccessToken, s.githubPath(req.Repo, "git", "refs"), map[string]any{
		"ref": ref,
		"sha": commit.SHA,
	}, &created)
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"tag_name": req.TagName,
		"ref":      created.Ref,
		"sha":      commit.SHA,
	})
}
