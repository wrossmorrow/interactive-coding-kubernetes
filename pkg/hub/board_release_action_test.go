package hub_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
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

// ---------- release_created event (issue #685) ----------

// TestHandleBoardCreateReleasePublishesReleaseCreated: a successful POST
// /api/board/releases publishes exactly one release_created event carrying
// the repo/tag/html_url and the optional session_id from the request body
// (the UI threads the audit session so the announcement can thread onto the
// audit session's Slack thread).
func TestHandleBoardCreateReleasePublishesReleaseCreated(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{
		"id":       99,
		"tag_name": "v2.0.0",
		"html_url": "https://github.com/o/r/releases/tag/v2.0.0",
	}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	rec := boardPost(t, srv.Routes(), "/api/board/releases", map[string]any{
		"repo": "o/r", "tag_name": "v2.0.0", "session_id": "s-audit",
	}, boardReleaseHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}

	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "release_created", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("release_created events = %d, want 1: %+v", len(evs), evs)
	}
	ev := evs[0]
	if ev.Repo != "o/r" || ev.SessionID != "s-audit" {
		t.Fatalf("event repo/session_id = %q/%q, want o/r/s-audit", ev.Repo, ev.SessionID)
	}
	var p struct {
		Type      string `json:"type"`
		Repo      string `json:"repo"`
		Tag       string `json:"tag"`
		HTMLURL   string `json:"html_url"`
		SessionID string `json:"session_id"`
		Origin    string `json:"origin"`
	}
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		t.Fatal(err)
	}
	if p.Type != "release_created" || p.Repo != "o/r" || p.Tag != "v2.0.0" ||
		p.HTMLURL != "https://github.com/o/r/releases/tag/v2.0.0" || p.SessionID != "s-audit" || p.Origin != "" {
		t.Fatalf("unexpected release_created payload: %s", ev.Payload)
	}
}

// TestHandleBoardCreateReleasePublishesReleaseCreatedWithoutSession: a cut
// with no session_id in the body still publishes the event, with no
// session_id and no empty SessionID on the event envelope.
func TestHandleBoardCreateReleasePublishesReleaseCreatedWithoutSession(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{
		"id":       5,
		"tag_name": "v1.0.0",
		"html_url": "https://github.com/o/r/releases/tag/v1.0.0",
	}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	rec := boardPost(t, srv.Routes(), "/api/board/releases", map[string]any{
		"repo": "o/r", "tag_name": "v1.0.0",
	}, boardReleaseHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "release_created", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("release_created events = %d, want 1: %+v", len(evs), evs)
	}
	if evs[0].SessionID != "" {
		t.Fatalf("event SessionID = %q, want empty", evs[0].SessionID)
	}
	var p struct {
		Tag       string `json:"tag"`
		SessionID string `json:"session_id"`
		Origin    string `json:"origin"`
	}
	if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
		t.Fatal(err)
	}
	if p.Tag != "v1.0.0" || p.SessionID != "" || p.Origin != "" {
		t.Fatalf("unexpected release_created payload: %s", evs[0].Payload)
	}
}

// TestHandleBoardCreateReleaseUpstreamFailurePublishesNothing: when the
// release creation fails upstream, no release_created event is published.
func TestHandleBoardCreateReleaseUpstreamFailurePublishesNothing(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Status: http.StatusUnprocessableEntity, Body: map[string]any{"message": "already_exists"}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	rec := boardPost(t, srv.Routes(), "/api/board/releases", map[string]any{
		"repo": "o/r", "tag_name": "v1.2.3",
	}, boardReleaseHeaders)
	if rec.Code == http.StatusCreated {
		t.Fatalf("status = 201, want the upstream failure propagated (body=%s)", rec.Body.String())
	}
	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "release_created", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("release_created events = %d, want 0: %+v", len(evs), evs)
	}
}

// ---------- dispatch-aware cut core (issue #723) ----------

// TestCutReleaseDispatchesReleaseWorkflow: a repo whose workflow list
// contains .github/workflows/release.yml gets the workflow dispatched (with
// the UI-shaped {version, dry_run} inputs on the default branch) instead of
// a GitHub Release creation — no POST /repos/{repo}/releases is made.
func TestCutReleaseDispatchesReleaseWorkflow(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		GETBodies: map[string]any{
			"GET /repos/o/r/actions/workflows/release.yml": map[string]any{
				"name": "Release", "path": ".github/workflows/release.yml",
			},
			"GET /repos/o/r": map[string]any{"default_branch": "trunk"},
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	cut, err := srv.CutRelease(context.Background(), "ghp_test_token", hub.ReleaseRequest{
		Repo: "o/r", TagName: "v1.2.3",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !cut.Dispatched || cut.Workflow != "release.yml" || cut.Release.HTMLURL != "" {
		t.Fatalf("unexpected cut result: %+v", cut)
	}

	reqs := gh.recorded()
	if len(reqs) != 3 {
		t.Fatalf("expected 3 upstream requests (workflow probe, repo, dispatch), got %+v", reqs)
	}
	if reqs[0].Method != http.MethodGet || reqs[0].Path != "/repos/o/r/actions/workflows/release.yml" ||
		reqs[1].Method != http.MethodGet || reqs[1].Path != "/repos/o/r" {
		t.Fatalf("unexpected detection requests: %+v", reqs[:2])
	}
	got := reqs[2]
	if got.Method != http.MethodPost || got.Path != "/repos/o/r/actions/workflows/release.yml/dispatches" {
		t.Fatalf("unexpected dispatch request: %+v", got)
	}
	if got.Auth != "Bearer ghp_test_token" {
		t.Fatalf("unexpected auth header: %q", got.Auth)
	}
	var body map[string]any
	if err := json.Unmarshal(got.Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["ref"] != "trunk" {
		t.Fatalf("dispatch ref = %v, want the repo's default branch", body["ref"])
	}
	inputs, ok := body["inputs"].(map[string]any)
	if !ok || inputs["version"] != "v1.2.3" || inputs["dry_run"] != "false" {
		t.Fatalf("dispatch inputs = %s, want version v1.2.3 dry_run false", got.Body)
	}
	for _, r := range reqs {
		if r.Path == "/repos/o/r/releases" {
			t.Fatalf("releases endpoint must not be hit in dispatch mode: %+v", reqs)
		}
	}
}

// TestCutReleaseDispatchUsesExplicitCommitish: an explicit TargetCommitish
// pins the dispatch ref and skips the default-branch lookup.
func TestCutReleaseDispatchUsesExplicitCommitish(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		GETBodies: map[string]any{
			"GET /repos/o/r/actions/workflows/release.yaml": map[string]any{
				"name": "Release", "path": ".github/workflows/release.yaml",
			},
		},
		PathStatus: map[string]int{
			// release.yml probes 404 first; the .yaml candidate is the cut flow.
			"GET /repos/o/r/actions/workflows/release.yml": http.StatusNotFound,
		},
		Body: map[string]any{"message": "Not Found"},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	cut, err := srv.CutRelease(context.Background(), "ghp_test_token", hub.ReleaseRequest{
		Repo: "o/r", TagName: "v2.0.0", TargetCommitish: "release/2024",
	})
	if err != nil || !cut.Dispatched || cut.Workflow != "release.yaml" {
		t.Fatalf("cut = %+v, err = %v", cut, err)
	}
	reqs := gh.recorded()
	if len(reqs) != 3 {
		t.Fatalf("expected 3 upstream requests (two probes, dispatch), got %+v", reqs)
	}
	if reqs[2].Method != http.MethodPost || reqs[2].Path != "/repos/o/r/actions/workflows/release.yaml/dispatches" {
		t.Fatalf("unexpected dispatch request: %+v", reqs[2])
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[2].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["ref"] != "release/2024" {
		t.Fatalf("dispatch ref = %v, want the explicit TargetCommitish", body["ref"])
	}
}

// TestCutReleaseDispatchRecordsCutTagOnLedgerRow covers issue #933: the
// dispatch-mode cut records the release tag on the queued ledger row
// (ExternalRef.Tag) while Ref keeps its git-ref meaning (the dispatch ref),
// so dispatch-cut releases are tag-attributable without overloading Ref.
func TestCutReleaseDispatchRecordsCutTagOnLedgerRow(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		GETBodies: map[string]any{
			"GET /repos/o/r/actions/workflows/release.yml": map[string]any{
				"name": "Release", "path": ".github/workflows/release.yml",
			},
			"GET /repos/o/r": map[string]any{"default_branch": "trunk"},
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	jobs := state.NewMemoryJobStore()
	srv := hub.NewServer(hub.Config{
		Store:            store,
		GitHubAPIBaseURL: ghServer.URL,
		Jobs:             jobs,
	})

	cut, err := srv.CutRelease(context.Background(), "ghp_"+"test_token", hub.ReleaseRequest{
		Repo: "o/r", TagName: "v1.2.3",
	})
	if err != nil || !cut.Dispatched {
		t.Fatalf("cut = %+v, err = %v", cut, err)
	}
	rows, err := jobs.ListJobsByRepo(context.Background(), "o/r", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("job rows = %d, want the single queued dispatch row", len(rows))
	}
	row := rows[0]
	if row.Kind != state.JobKindRelease || row.Status != state.JobStatusQueued || row.ExternalRef == nil {
		t.Fatalf("unexpected ledger row: kind %q status %q ref %+v", row.Kind, row.Status, row.ExternalRef)
	}
	if row.ExternalRef.Tag != "v1.2.3" {
		t.Errorf("ledger row ExternalRef.Tag = %q, want the cut tag v1.2.3", row.ExternalRef.Tag)
	}
	if row.ExternalRef.Ref != "trunk" {
		t.Errorf("ledger row ExternalRef.Ref = %q, want the dispatch ref trunk (Ref keeps its git-ref meaning)", row.ExternalRef.Ref)
	}
	if row.ExternalRef.RunID != "" {
		t.Errorf("ledger row RunID = %q, want empty (dispatch answers 204 with no run object)", row.ExternalRef.RunID)
	}
}

// TestCutReleaseTagsWithoutWorkflowByDefault: a repo with no release
// workflow gets the tag-only default (issue #755): a lightweight tag via
// the CreateTag core and no POST /repos/{repo}/releases — no duplicate
// published GitHub Release the tag-push workflows would double-fire on.
func TestCutReleaseTagsWithoutWorkflowByDefault(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		PathStatus: map[string]int{
			"GET /repos/o/r/actions/workflows/release.yml":  http.StatusNotFound,
			"GET /repos/o/r/actions/workflows/release.yaml": http.StatusNotFound,
		},
		Body: map[string]any{
			"ref": "refs/tags/v0.1.0",
			"sha": "0123456789abcdef0123456789abcdef01234567",
		},
		GETBodies: map[string]any{
			"GET /repos/o/r":              map[string]any{"default_branch": "main"},
			"GET /repos/o/r/commits/main": map[string]any{"sha": "0123456789abcdef0123456789abcdef01234567"},
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	cut, err := srv.CutRelease(context.Background(), "ghp_test_token", hub.ReleaseRequest{
		Repo: "o/r", TagName: "v0.1.0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !cut.Tagged || cut.Dispatched || cut.Workflow != "" || cut.Release.HTMLURL != "" {
		t.Fatalf("unexpected cut result: %+v", cut)
	}
	if cut.Tag != "v0.1.0" || cut.SHA != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("cut tag/sha = %q/%q, want the tag and resolved commit sha", cut.Tag, cut.SHA)
	}
	reqs := gh.recorded()
	// Workflow probes (yml + yaml), default-branch lookup, commit lookup, ref POST.
	if len(reqs) != 5 {
		t.Fatalf("expected 5 upstream requests, got %d: %+v", len(reqs), reqs)
	}
	if reqs[4].Method != http.MethodPost || reqs[4].Path != "/repos/o/r/git/refs" {
		t.Fatalf("final request = %s %s, want the tag-ref POST", reqs[4].Method, reqs[4].Path)
	}
	if reqs[4].Auth != "Bearer ghp_test_token" {
		t.Fatalf("unexpected auth header: %q", reqs[4].Auth)
	}
	for _, r := range reqs {
		if r.Path == "/repos/o/r/releases" {
			t.Fatalf("tag-only default must never hit the releases endpoint: %+v", reqs)
		}
	}
}

// TestCutReleaseExplicitCreateGitHubRelease: with CreateGitHubRelease set
// (the UI's opt-in toggle / Slack --release), a repo with no release
// workflow still gets a published GitHub Release via CreateRelease.
func TestCutReleaseExplicitCreateGitHubRelease(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		PathStatus: map[string]int{
			"GET /repos/o/r/actions/workflows/release.yml":  http.StatusNotFound,
			"GET /repos/o/r/actions/workflows/release.yaml": http.StatusNotFound,
		},
		Body: map[string]any{
			"id":       7,
			"tag_name": "v0.1.0",
			"html_url": "https://github.com/o/r/releases/tag/v0.1.0",
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	cut, err := srv.CutRelease(context.Background(), "ghp_test_token", hub.ReleaseRequest{
		Repo: "o/r", TagName: "v0.1.0", CreateGitHubRelease: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if cut.Dispatched || cut.Tagged || cut.Release.HTMLURL != "https://github.com/o/r/releases/tag/v0.1.0" {
		t.Fatalf("unexpected cut result: %+v", cut)
	}
	reqs := gh.recorded()
	if len(reqs) != 3 || reqs[2].Method != http.MethodPost || reqs[2].Path != "/repos/o/r/releases" {
		t.Fatalf("unexpected upstream requests: %+v", reqs)
	}
}

// TestCutReleaseTagCutFailureWrapsSentinel: a tag-path failure (commit
// resolution error) is wrapped in ErrTagCutFailure — never in
// ErrDispatchCutFailure — so callers run the tag recovery, not the
// release one (issue #755).
func TestCutReleaseTagCutFailureWrapsSentinel(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		PathStatus: map[string]int{
			"GET /repos/o/r/actions/workflows/release.yml":  http.StatusNotFound,
			"GET /repos/o/r/actions/workflows/release.yaml": http.StatusNotFound,
			"GET /repos/o/r/commits/main":                   http.StatusNotFound,
		},
		Body: map[string]any{"message": "No commit found"},
		GETBodies: map[string]any{
			"GET /repos/o/r": map[string]any{"default_branch": "main"},
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	cut, err := srv.CutRelease(context.Background(), "ghp_test_token", hub.ReleaseRequest{
		Repo: "o/r", TagName: "v1.2.3",
	})
	if err == nil {
		t.Fatalf("tag-cut failure must be surfaced, got cut = %+v", cut)
	}
	if !errors.Is(err, hub.ErrTagCutFailure) {
		t.Fatalf("error = %v, want it to match hub.ErrTagCutFailure", err)
	}
	if errors.Is(err, hub.ErrDispatchCutFailure) {
		t.Fatalf("tag-path error must not match ErrDispatchCutFailure: %v", err)
	}
	if cut.Tagged || cut.Dispatched {
		t.Fatalf("failed cut must be zero, got %+v", cut)
	}
	for _, r := range gh.recorded() {
		if r.Path == "/repos/o/r/releases" {
			t.Fatalf("tag path must never fall back to the releases endpoint: %+v", gh.recorded())
		}
	}
}

// TestCutReleaseDetectionErrorFailsClosed: a workflow-detection error fails
// closed — the error is returned and no release or dispatch request is made
// (issue #723: a silent wrong-path cut is the incident this prevents).
func TestCutReleaseDetectionErrorFailsClosed(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		PathStatus: map[string]int{
			"GET /repos/o/r/actions/workflows/release.yml": http.StatusInternalServerError,
		},
		Body: map[string]any{"message": "upstream boom"},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	cut, err := srv.CutRelease(context.Background(), "ghp_test_token", hub.ReleaseRequest{
		Repo: "o/r", TagName: "v1.2.3",
	})
	if err == nil {
		t.Fatalf("detection error must fail closed, got cut = %+v", cut)
	}
	if !strings.Contains(err.Error(), "release workflow detection failed") {
		t.Fatalf("error = %v, want a detection-failure message", err)
	}
	// Issue #724 review: dispatch-path errors (including detection
	// failures, where the dispatch path could not be ruled out) are wrapped
	// in ErrDispatchCutFailure so callers skip the create-path
	// lost-response recovery.
	if !errors.Is(err, hub.ErrDispatchCutFailure) {
		t.Fatalf("error = %v, want it to match hub.ErrDispatchCutFailure", err)
	}
	if cut.Dispatched || cut.Release.HTMLURL != "" {
		t.Fatalf("failed cut must be zero, got %+v", cut)
	}
	for _, r := range gh.recorded() {
		if r.Method == http.MethodPost {
			t.Fatalf("no POST may run when detection fails: %+v", gh.recorded())
		}
	}
}
