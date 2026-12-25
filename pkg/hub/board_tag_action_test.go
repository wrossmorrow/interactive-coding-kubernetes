package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

var boardTagHeaders = map[string]string{
	"X-Forwarded-User":         "alice",
	"X-Forwarded-Access-Token": "ghp_test_token",
}

// tagFakeGitHub is a fakeGitHub wired for the tag flow: GET /repos/o/r
// returns the default branch, GET /repos/o/r/commits/<ref> returns a 40-char
// sha, and any other request falls through to the default POST response.
func tagFakeGitHub() *fakeGitHub {
	return &fakeGitHub{
		Body: map[string]any{
			"ref":     "refs/tags/v1.2.3",
			"node_id": "MDM6UmVm",
			"object": map[string]any{
				"sha":  "0123456789abcdef0123456789abcdef01234567",
				"type": "commit",
				"url":  "https://api.github.com/repos/o/r/git/commits/0123456789abcdef0123456789abcdef01234567",
			},
		},
		GETBodies: map[string]any{
			"GET /repos/o/r": map[string]any{
				"name":           "r",
				"full_name":      "o/r",
				"default_branch": "main",
			},
			"GET /repos/o/r/commits/main": map[string]any{
				"sha": "0123456789abcdef0123456789abcdef01234567",
			},
			"GET /repos/o/r/commits/hotfix": map[string]any{
				"sha": "ffffffffffffffffffffffffffffffffffffffff",
			},
		},
	}
}

func TestHandleBoardCreateTagResolvesDefaultBranch(t *testing.T) {
	t.Parallel()
	gh := tagFakeGitHub()
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3",
	}, boardTagHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["tag_name"] != "v1.2.3" || out["ref"] != "refs/tags/v1.2.3" {
		t.Fatalf("unexpected response body: %s", rec.Body.String())
	}
	if out["sha"] != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("response sha = %v, want the resolved commit sha", out["sha"])
	}

	reqs := gh.recorded()
	if len(reqs) != 3 {
		t.Fatalf("expected 3 upstream requests (repo, commit, ref), got %d: %+v", len(reqs), reqs)
	}
	if reqs[0].Method != http.MethodGet || reqs[0].Path != "/repos/o/r" {
		t.Fatalf("request 0 = %s %s", reqs[0].Method, reqs[0].Path)
	}
	if reqs[1].Method != http.MethodGet || reqs[1].Path != "/repos/o/r/commits/main" {
		t.Fatalf("request 1 = %s %s", reqs[1].Method, reqs[1].Path)
	}
	if reqs[2].Method != http.MethodPost || reqs[2].Path != "/repos/o/r/git/refs" {
		t.Fatalf("request 2 = %s %s", reqs[2].Method, reqs[2].Path)
	}
	for _, rq := range reqs {
		if rq.Auth != "Bearer ghp_test_token" {
			t.Fatalf("upstream auth = %q, want the logged-in user's token", rq.Auth)
		}
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[2].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["ref"] != "refs/tags/v1.2.3" {
		t.Fatalf("ref = %v, want exactly refs/tags/v1.2.3", body["ref"])
	}
	sha, _ := body["sha"].(string)
	if sha != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("sha = %q, want the resolved 40-char commit sha (never a branch name)", sha)
	}
}

func TestHandleBoardCreateTagTargetCommitishSkipsDefaultBranch(t *testing.T) {
	t.Parallel()
	gh := tagFakeGitHub()
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3", "target_commitish": "hotfix",
	}, boardTagHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	reqs := gh.recorded()
	if len(reqs) != 2 {
		t.Fatalf("expected 2 upstream requests (commit, ref), got %d: %+v", len(reqs), reqs)
	}
	if reqs[0].Method != http.MethodGet || reqs[0].Path != "/repos/o/r/commits/hotfix" {
		t.Fatalf("request 0 = %s %s, want the target_commitish resolution", reqs[0].Method, reqs[0].Path)
	}
	if reqs[1].Method != http.MethodPost || reqs[1].Path != "/repos/o/r/git/refs" {
		t.Fatalf("request 1 = %s %s", reqs[1].Method, reqs[1].Path)
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[1].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["sha"] != "ffffffffffffffffffffffffffffffffffffffff" {
		t.Fatalf("sha = %q, want the resolved commit sha for hotfix", body["sha"])
	}
}

func TestHandleBoardCreateTagUpstreamErrorPassthrough(t *testing.T) {
	t.Parallel()
	// The commit lookup 404s: the hub must surface the GitHub error and never
	// echo the user's token, and must not attempt the ref POST.
	gh := &fakeGitHub{
		Body: map[string]any{"message": "No commit found"},
		GETBodies: map[string]any{
			"GET /repos/o/r": map[string]any{"default_branch": "main"},
		},
		PathStatus: map[string]int{
			"GET /repos/o/r/commits/main": http.StatusNotFound,
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3",
	}, map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_secret_token_value",
	})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 (body=%s)", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "ghp_secret_token_value") {
		t.Fatalf("upstream error echoed the access token: %s", rec.Body.String())
	}
	for _, rq := range gh.recorded() {
		if rq.Method == http.MethodPost {
			t.Fatalf("expected no ref POST after the commit lookup failed, got %+v", rq)
		}
	}
}

func TestHandleBoardCreateTagForbidden(t *testing.T) {
	t.Parallel()
	gh := tagFakeGitHub()
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	// auth mode none: fail closed even with a token-shaped header.
	srvNone := newBoardActionsServer(t, hub.AuthConfig{}, ghServer.URL)
	rec := boardPost(t, srvNone.Routes(), "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3",
	}, map[string]string{
		"X-Forwarded-Access-Token": "ghp_should_be_ignored",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("none mode status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}

	// proxy-headers without a token: fail closed.
	srvNoToken := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	rec = boardPost(t, srvNoToken.Routes(), "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3",
	}, map[string]string{"X-Forwarded-User": "alice"})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing token status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}

	if len(gh.recorded()) != 0 {
		t.Fatalf("expected no upstream requests without a user identity, got %+v", gh.recorded())
	}
}

func TestHandleBoardCreateTagValidation(t *testing.T) {
	t.Parallel()
	gh := tagFakeGitHub()
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	longTag := strings.Repeat("v", 101)
	cases := []struct {
		name string
		body map[string]any
	}{
		{"missing tag_name", map[string]any{"repo": "o/r"}},
		{"blank tag_name", map[string]any{"repo": "o/r", "tag_name": "   "}},
		{"bad repo", map[string]any{"repo": "nope", "tag_name": "v1.2.3"}},
		{"traversal repo", map[string]any{"repo": "owner/../name", "tag_name": "v1.2.3"}},
		{"tag too long", map[string]any{"repo": "o/r", "tag_name": longTag}},
		{"tag with space", map[string]any{"repo": "o/r", "tag_name": "v1.2.3 beta"}},
		{"tag with tab", map[string]any{"repo": "o/r", "tag_name": "v1.2\t.3"}},
	}
	for _, tc := range cases {
		rec := boardPost(t, h, "/api/board/tags", tc.body, boardTagHeaders)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400 (body=%s)", tc.name, rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if out["success"] != false {
			t.Fatalf("%s: expected success=false, got %s", tc.name, rec.Body.String())
		}
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected no GitHub requests on validation failure, got %+v", gh.recorded())
	}
}

// Slash-containing refs (a default branch like "feature/foo" or an explicit
// target_commitish like "release/2024.1") must be percent-escaped into a
// single path segment on GET /repos/{repo}/commits/{ref}, matching the hub
// convention in board_fetcher.go — otherwise the lookup misroutes and 404s.
func TestHandleBoardCreateTagSlashContainingRefStaysEscaped(t *testing.T) {
	t.Parallel()
	const sha = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	cases := []struct {
		name      string
		commitish string
		defaultBR string
		ref       string // unescaped path segment served by the fake
		onWire    string // escaped on-wire path segment asserted on the request
	}{
		{"default branch with slash", "", "feature/foo", "feature/foo", "feature%2Ffoo"},
		{"explicit target_commitish with slash", "release/2024.1", "main", "release/2024.1", "release%2F2024.1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gh := tagFakeGitHub()
			gh.GETBodies["GET /repos/o/r"] = map[string]any{
				"name":           "r",
				"full_name":      "o/r",
				"default_branch": tc.defaultBR,
			}
			gh.GETBodies["GET /repos/o/r/commits/"+tc.ref] = map[string]any{"sha": sha}
			ghServer := httptest.NewServer(gh)
			defer ghServer.Close()
			srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
			h := srv.Routes()

			payload := map[string]any{"repo": "o/r", "tag_name": "v1.2.3"}
			if tc.commitish != "" {
				payload["target_commitish"] = tc.commitish
			}
			rec := boardPost(t, h, "/api/board/tags", payload, boardTagHeaders)
			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
			}

			wantRequests := 3 // repo (default-branch case), commit, ref
			if tc.commitish != "" {
				wantRequests = 2
			}
			reqs := gh.recorded()
			if len(reqs) != wantRequests {
				t.Fatalf("expected %d upstream requests, got %d: %+v", wantRequests, len(reqs), reqs)
			}
			commitReq := reqs[len(reqs)-2]
			if commitReq.Method != http.MethodGet || commitReq.Path != "/repos/o/r/commits/"+tc.onWire {
				t.Fatalf("commit lookup = %s %s, want /repos/o/r/commits/%s (escaped)", commitReq.Method, commitReq.Path, tc.onWire)
			}
			refReq := reqs[len(reqs)-1]
			if refReq.Method != http.MethodPost || refReq.Path != "/repos/o/r/git/refs" {
				t.Fatalf("ref POST = %s %s", refReq.Method, refReq.Path)
			}
			var body map[string]any
			if err := json.Unmarshal(refReq.Body, &body); err != nil {
				t.Fatal(err)
			}
			if body["sha"] != sha {
				t.Fatalf("sha = %v, want the resolved commit sha", body["sha"])
			}
		})
	}
}

// ---------- CreateTag core + TagExists (issue #755) ----------

// TestCreateTagResolvesDefaultBranch: the token-parameterized core runs the
// same three steps as the handler (default-branch lookup, commit SHA,
// tag-ref POST) on the caller-supplied token.
func TestCreateTagResolvesDefaultBranch(t *testing.T) {
	t.Parallel()
	gh := tagFakeGitHub()
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	tagged, err := srv.CreateTag(context.Background(), "ghs_app_token", "o/r", "v1.2.3", "")
	if err != nil {
		t.Fatal(err)
	}
	if tagged.TagName != "v1.2.3" || tagged.Ref != "refs/tags/v1.2.3" ||
		tagged.SHA != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("unexpected result: %+v", tagged)
	}
	reqs := gh.recorded()
	if len(reqs) != 3 {
		t.Fatalf("expected 3 upstream requests (repo, commit, ref), got %d: %+v", len(reqs), reqs)
	}
	if reqs[0].Path != "/repos/o/r" || reqs[1].Path != "/repos/o/r/commits/main" || reqs[2].Path != "/repos/o/r/git/refs" {
		t.Fatalf("unexpected request paths: %+v", reqs)
	}
	for _, rq := range reqs {
		if rq.Auth != "Bearer ghs_app_token" {
			t.Fatalf("upstream auth = %q, want the caller-supplied token", rq.Auth)
		}
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[2].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["ref"] != "refs/tags/v1.2.3" || body["sha"] != tagged.SHA {
		t.Fatalf("ref POST payload = %s", reqs[2].Body)
	}
}

// TestCreateTagSlashContainingCommitish: an explicit slash-containing
// target commitish skips the default-branch lookup and stays percent-escaped
// as a single path segment on the commit resolution (issue #755).
func TestCreateTagSlashContainingCommitish(t *testing.T) {
	t.Parallel()
	const sha = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	gh := tagFakeGitHub()
	gh.GETBodies["GET /repos/o/r/commits/release/2024.1"] = map[string]any{"sha": sha}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	tagged, err := srv.CreateTag(context.Background(), "ghs_app_token", "o/r", "v1.2.3", "release/2024.1")
	if err != nil {
		t.Fatal(err)
	}
	if tagged.SHA != sha {
		t.Fatalf("sha = %q, want %q", tagged.SHA, sha)
	}
	reqs := gh.recorded()
	if len(reqs) != 2 {
		t.Fatalf("expected 2 upstream requests (commit, ref), got %d: %+v", len(reqs), reqs)
	}
	if reqs[0].Path != "/repos/o/r/commits/release%2F2024.1" {
		t.Fatalf("commit lookup path = %q, want the escaped single segment", reqs[0].Path)
	}
	if reqs[1].Method != http.MethodPost || reqs[1].Path != "/repos/o/r/git/refs" {
		t.Fatalf("ref POST = %s %s", reqs[1].Method, reqs[1].Path)
	}
}

// TestCreateTagUpstreamError: a commit-resolution failure surfaces the
// upstream error and never attempts the tag-ref POST.
func TestCreateTagUpstreamError(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		Body: map[string]any{"message": "No commit found"},
		GETBodies: map[string]any{
			"GET /repos/o/r": map[string]any{"default_branch": "main"},
		},
		PathStatus: map[string]int{
			"GET /repos/o/r/commits/main": http.StatusNotFound,
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	if _, err := srv.CreateTag(context.Background(), "ghs_app_token", "o/r", "v1.2.3", ""); err == nil {
		t.Fatal("commit-resolution failure must be surfaced")
	}
	for _, rq := range gh.recorded() {
		if rq.Method == http.MethodPost {
			t.Fatalf("expected no ref POST after the commit lookup failed, got %+v", rq)
		}
	}
}

// TestTagExists pins the tag lost-response recovery check (issue #755),
// mirroring TestReleaseExists: TagExists GETs /repos/{repo}/git/ref/tags/{tag}
// with the caller-supplied token and reports true only on a 2xx; a 404
// (tag not cut) or a malformed repo (fail closed) reports false.
func TestTagExists(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		GETBodies: map[string]any{
			"GET /repos/o/r/git/ref/tags/v1.2.4": map[string]any{
				"ref": "refs/tags/v1.2.4",
			},
		},
		PathStatus: map[string]int{
			"GET /repos/o/r/git/ref/tags/v9.9.9": http.StatusNotFound,
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	ctx := context.Background()

	if !srv.TagExists(ctx, "ghs_app_token", "o/r", "v1.2.4") {
		t.Fatal("existing tag not recognized")
	}
	if srv.TagExists(ctx, "ghs_app_token", "o/r", "v9.9.9") {
		t.Fatal("404 tag reported as existing")
	}
	if srv.TagExists(ctx, "ghs_app_token", "o/..", "v1.2.4") {
		t.Fatal("malformed repo not rejected")
	}
	reqs := gh.recorded()
	// The malformed repo fails closed locally (no outbound request).
	if len(reqs) != 2 {
		t.Fatalf("upstream requests = %+v, want 2", reqs)
	}
	if reqs[0].Method != http.MethodGet || reqs[0].Path != "/repos/o/r/git/ref/tags/v1.2.4" {
		t.Fatalf("existence check request = %+v", reqs[0])
	}
	if reqs[0].Auth != "Bearer ghs_app_token" {
		t.Fatalf("existence check auth = %q, want the caller-supplied token", reqs[0].Auth)
	}
}

// TestHandleBoardCreateTagSessionID: the optional session_id (issue #960,
// threaded from the cut-release modal like the releases POST, issue #685) is
// accepted and trimmed like the sibling fields, and never rides upstream —
// the tag POST stays the same three-call user-token flow. The release-watch
// arming it drives is asserted in TestReleaseWatchArmedByBoardTagAction and
// the session-write gate in
// TestRepoScopeBoardCreateTagAndDispatchGuardsTargetSession.
func TestHandleBoardCreateTagSessionID(t *testing.T) {
	t.Parallel()
	gh := tagFakeGitHub()
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3", "session_id": "  s-audit  ",
	}, boardTagHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	// Same upstream shape as the no-session flow: repo, commit, ref — with
	// session_id nowhere on the wire.
	reqs := gh.recorded()
	if len(reqs) != 3 {
		t.Fatalf("expected 3 upstream requests (repo, commit, ref), got %d: %+v", len(reqs), reqs)
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[2].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["ref"] != "refs/tags/v1.2.3" {
		t.Fatalf("ref = %v, want exactly refs/tags/v1.2.3", body["ref"])
	}
	if _, ok := body["session_id"]; ok {
		t.Fatalf("session_id leaked upstream: %s", reqs[2].Body)
	}
}
