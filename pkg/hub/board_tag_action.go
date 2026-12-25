package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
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
		// SessionID is the optional audit session the tag-only cut was made
		// from (the UI threads it from openCutReleaseModal, issue #960):
		// when the release watch is on, it arms the post-cut verifier for
		// the tag. No release_created event rides on it — tag-only cuts keep
		// emitting nothing.
		SessionID string `json:"session_id"`
	}
	if err := json.NewDecoder(boardBodyLimit(w, r)).Decode(&req); err != nil {
		boardError(w, http.StatusBadRequest, "bad request: "+err.Error(), id.AccessToken)
		return
	}
	req.Repo = strings.TrimSpace(req.Repo)
	req.TagName = strings.TrimSpace(req.TagName)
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
	// Session-write gate on the client-supplied session_id (#691, shared
	// helper issue #960): same behavior as the sibling release/issue
	// handlers — unknown session fails open.
	if !s.requireSessionWriteForID(w, r, req.SessionID) {
		return
	}

	tagged, err := s.CreateTag(r.Context(), id.AccessToken, req.Repo, req.TagName, req.TargetCommitish)
	if err != nil {
		s.respondBoardGitHubError(w, id.AccessToken, err)
		return
	}
	// Release watch (issue #960): a tag-only cut made from an audit session
	// under --release-watch arms the same post-cut verifier the release path
	// arms (publishReleaseCreated), so a ghost-wedged tag-triggered pipeline
	// still surfaces a verdict. armReleaseWatch is a no-op with the flag off
	// or an empty session id, and duplicate arming dedups against the
	// still-running watch — the "Also create GitHub Release" follow-up
	// POST /api/board/releases arms again here and is ignored.
	s.armReleaseWatch(req.Repo, tagged.TagName, req.SessionID, time.Now().UTC())
	writeJSON(w, http.StatusCreated, map[string]any{
		"tag_name": tagged.TagName,
		"ref":      tagged.Ref,
		"sha":      tagged.SHA,
	})
}

// TagResult is the created lightweight git tag (the fields the hub surfaces
// back to the caller).
type TagResult struct {
	TagName string `json:"tag_name"`
	Ref     string `json:"ref"`
	SHA     string `json:"sha"`
}

// CreateTag is the shared tag-creation core (issue #755): it creates a
// lightweight git tag on refs/tags/<tagName> with the given API token — the
// logged-in user's token on the board path, the hub's GitHub App
// installation token on the Slack !release tag-first path — without any
// GitHub Release object. The tag push fires the repo's on: push: tags:
// workflows, which is the right default for repos whose cut-release flow is
// tag-triggered. Callers validate their own repo/tag shapes first.
//
// Unlike POST /repos/{repo}/releases (whose target_commitish accepts a branch
// name), POST /repos/{repo}/git/refs requires sha to be a 40-char commit SHA.
// So the core resolves the commit first:
//  1. targetCommitish if provided, else the repo's default_branch
//     (GET /repos/{repo}).
//  2. GET /repos/{repo}/commits/{target} to resolve the 40-char sha.
//  3. POST /repos/{repo}/git/refs with {ref: "refs/tags/<tag>", sha}.
func (s *Server) CreateTag(ctx context.Context, token, repo, tagName, targetCommitish string) (TagResult, error) {
	// 1. Resolve the target: explicit targetCommitish, else default branch.
	target := strings.TrimSpace(targetCommitish)
	if target == "" {
		var repoInfo struct {
			DefaultBranch string `json:"default_branch"`
		}
		if err := s.githubRequest(ctx, token, http.MethodGet, fmt.Sprintf("%s/repos/%s", s.githubAPIBaseURL, repo), nil, &repoInfo); err != nil {
			return TagResult{}, err
		}
		target = strings.TrimSpace(repoInfo.DefaultBranch)
		if target == "" {
			return TagResult{}, &boardActionError{status: http.StatusBadGateway, message: "could not resolve default branch for " + repo}
		}
	}

	// 2. Resolve the target to a 40-char commit SHA. PathEscape keeps
	// slash-containing refs ("feature/foo", an explicit target_commitish
	// like "release/2024.1") a single path segment, matching the hub
	// convention in board_fetcher.go.
	var commit struct {
		SHA string `json:"sha"`
	}
	if err := s.githubRequest(ctx, token, http.MethodGet, s.githubPath(repo, "commits", url.PathEscape(target)), nil, &commit); err != nil {
		return TagResult{}, err
	}
	if commit.SHA == "" {
		return TagResult{}, &boardActionError{status: http.StatusBadGateway, message: "could not resolve commit sha for " + target}
	}

	// 3. Create the tag ref pointing at the resolved commit.
	ref := "refs/tags/" + tagName
	var created struct {
		Ref string `json:"ref"`
		SHA string `json:"sha"`
	}
	// A bare sha with no object type creates a lightweight tag ref.
	if err := s.githubPost(ctx, token, s.githubPath(repo, "git", "refs"), map[string]any{
		"ref": ref,
		"sha": commit.SHA,
	}, &created); err != nil {
		return TagResult{}, err
	}
	return TagResult{TagName: tagName, Ref: created.Ref, SHA: commit.SHA}, nil
}

// TagExists reports whether the tag already exists on the tag-ref endpoint
// (GET /repos/{repo}/git/ref/tags/{tag}) with the given API token — the
// lost-response recovery seam for the Slack !release tag-first path
// (issue #755), mirroring ReleaseExists: after a failed CreateTag it tells
// "nothing was created" apart from "GitHub created it but the response was
// lost". Any error (including a 404 for an unknown tag) reports false.
func (s *Server) TagExists(ctx context.Context, token, repo, tag string) bool {
	if !validBoardRepo(repo) || tag == "" {
		return false
	}
	var ref struct {
		Ref string `json:"ref"`
	}
	if err := s.githubRequest(ctx, token, http.MethodGet, s.githubPath(repo, "git", "ref", "tags", tag), nil, &ref); err != nil {
		return false
	}
	return true
}
