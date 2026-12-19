package hub_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

var boardReleaseHeaders = map[string]string{
	"X-Forwarded-User":         "alice",
	"X-Forwarded-Access-Token": "ghp_test_token",
}

func TestHandleBoardCreateReleaseHappyPath(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{
		"id":       12345,
		"tag_name": "v1.2.3",
		"html_url": "https://github.com/o/r/releases/tag/v1.2.3",
	}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/releases", map[string]any{
		"repo":             "o/r",
		"tag_name":         "v1.2.3",
		"name":             "v1.2.3",
		"body":             "release notes",
		"target_commitish": "main",
		"prerelease":       true,
		"draft":            false,
	}, boardReleaseHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["tag_name"] != "v1.2.3" || out["html_url"] != "https://github.com/o/r/releases/tag/v1.2.3" || out["id"] != float64(12345) {
		t.Fatalf("unexpected response body: %s", rec.Body.String())
	}

	reqs := gh.recorded()
	if len(reqs) != 1 {
		t.Fatalf("expected 1 upstream request, got %d", len(reqs))
	}
	if reqs[0].Method != http.MethodPost || reqs[0].Path != "/repos/o/r/releases" {
		t.Fatalf("upstream request = %s %s", reqs[0].Method, reqs[0].Path)
	}
	if reqs[0].Auth != "Bearer ghp_test_token" {
		t.Fatalf("upstream auth = %q, want the logged-in user's token", reqs[0].Auth)
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[0].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["tag_name"] != "v1.2.3" || body["name"] != "v1.2.3" || body["body"] != "release notes" ||
		body["target_commitish"] != "main" || body["prerelease"] != true || body["draft"] != false {
		t.Fatalf("upstream payload = %s", reqs[0].Body)
	}
	// The extracted core (shared with the Slack !release path, issue #684)
	// always asks GitHub to auto-generate the release notes.
	if body["generate_release_notes"] != true {
		t.Fatalf("expected generate_release_notes: true in the payload, got %s", reqs[0].Body)
	}
}

func TestHandleBoardCreateReleaseMinimalPayload(t *testing.T) {
	t.Parallel()
	// Only repo + tag_name: the payload sends just tag_name and the boolean
	// flags; name/body/target_commitish must be omitted, not empty strings.
	gh := &fakeGitHub{Body: map[string]any{
		"id":       7,
		"tag_name": "v0.1.0",
		"html_url": "https://github.com/o/r/releases/tag/v0.1.0",
	}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/releases", map[string]any{
		"repo": "o/r", "tag_name": "v0.1.0",
	}, boardReleaseHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	reqs := gh.recorded()
	if len(reqs) != 1 || reqs[0].Path != "/repos/o/r/releases" {
		t.Fatalf("upstream requests = %+v", reqs)
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[0].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["tag_name"] != "v0.1.0" || body["prerelease"] != false || body["draft"] != false {
		t.Fatalf("upstream payload = %s", reqs[0].Body)
	}
	if body["generate_release_notes"] != true {
		t.Fatalf("expected generate_release_notes: true in the payload, got %s", reqs[0].Body)
	}
	for _, key := range []string{"name", "body", "target_commitish"} {
		if _, ok := body[key]; ok {
			t.Fatalf("expected %q to be omitted from the payload, got %s", key, reqs[0].Body)
		}
	}
}

func TestHandleBoardCreateReleaseUpstream422Passthrough(t *testing.T) {
	t.Parallel()
	// A tag-name collision 422s upstream: the hub must propagate the 422 and
	// never echo the user's token.
	gh := &fakeGitHub{
		Status: http.StatusUnprocessableEntity,
		Body:   map[string]any{"message": "ghp_secret_token_value already_exists"},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/releases", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3",
	}, map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_secret_token_value",
	})
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422 (body=%s)", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "ghp_secret_token_value") {
		t.Fatalf("upstream error echoed the access token: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "already_exists") {
		t.Fatalf("expected the redacted upstream message, got %s", rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["success"] != false {
		t.Fatalf("expected success=false, got %s", rec.Body.String())
	}
}

func TestHandleBoardCreateReleaseForbidden(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	// auth mode none: fail closed even with a token-shaped header.
	srvNone := newBoardActionsServer(t, hub.AuthConfig{}, ghServer.URL)
	rec := boardPost(t, srvNone.Routes(), "/api/board/releases", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3",
	}, map[string]string{
		"X-Forwarded-Access-Token": "ghp_should_be_ignored",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("none mode status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}

	// proxy-headers without a token: fail closed.
	srvNoToken := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	rec = boardPost(t, srvNoToken.Routes(), "/api/board/releases", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3",
	}, map[string]string{"X-Forwarded-User": "alice"})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing token status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}

	if len(gh.recorded()) != 0 {
		t.Fatalf("expected no upstream requests without a user identity, got %+v", gh.recorded())
	}
}

func TestHandleBoardCreateReleaseValidation(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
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
		rec := boardPost(t, h, "/api/board/releases", tc.body, boardReleaseHeaders)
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
