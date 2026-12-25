package hub_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

var workflowDispatchHeaders = map[string]string{
	"X-Forwarded-User":         "alice",
	"X-Forwarded-Access-Token": "ghp_wf_test_token",
}

func TestBoardWorkflowDispatchTargetFound(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{GETBodies: map[string]any{
		"GET /repos/o/r/actions/workflows/release.yml": map[string]any{
			"name": "Release", "path": ".github/workflows/release.yml",
		},
	}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	rec := boardGet(t, srv.Routes(), "/api/board/workflow-dispatch-target?repo=o/r", workflowDispatchHeaders)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["found"] != true || out["workflow"] != "release.yml" ||
		out["path"] != ".github/workflows/release.yml" || out["name"] != "Release" {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}
	reqs := gh.recorded()
	// Direct probe (issue #724 review): the first candidate hits straight
	// away and wins on the first probe — no workflows list call.
	if len(reqs) != 1 || reqs[0].Method != http.MethodGet || reqs[0].Path != "/repos/o/r/actions/workflows/release.yml" {
		t.Fatalf("unexpected upstream requests: %+v", reqs)
	}
	if reqs[0].Auth != "Bearer ghp_wf_test_token" {
		t.Fatalf("unexpected auth header: %q", reqs[0].Auth)
	}
}

func TestBoardWorkflowDispatchTargetYAMLFallback(t *testing.T) {
	t.Parallel()
	// release.yml absent (404): detection falls through to the release.yaml
	// candidate and finds it.
	gh := &fakeGitHub{
		GETBodies: map[string]any{
			"GET /repos/o/r/actions/workflows/release.yaml": map[string]any{
				"name": "Cut release", "path": ".github/workflows/release.yaml",
			},
		},
		PathStatus: map[string]int{
			"GET /repos/o/r/actions/workflows/release.yml": http.StatusNotFound,
		},
		Body: map[string]any{"message": "Not Found"},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	rec := boardGet(t, srv.Routes(), "/api/board/workflow-dispatch-target?repo=o/r", workflowDispatchHeaders)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["found"] != true || out["workflow"] != "release.yaml" ||
		out["path"] != ".github/workflows/release.yaml" || out["name"] != "Cut release" {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}
	reqs := gh.recorded()
	if len(reqs) != 2 || reqs[0].Path != "/repos/o/r/actions/workflows/release.yml" ||
		reqs[1].Path != "/repos/o/r/actions/workflows/release.yaml" {
		t.Fatalf("unexpected upstream requests: %+v", reqs)
	}
}

func TestBoardWorkflowDispatchTargetPathMismatchIgnored(t *testing.T) {
	t.Parallel()
	// The filename resolves to a workflow outside .github/workflows (the
	// returned path does not match the candidate): detection must not claim
	// it as the repo's release workflow.
	gh := &fakeGitHub{
		GETBodies: map[string]any{
			"GET /repos/o/r/actions/workflows/release.yml": map[string]any{
				"name": "Elsewhere", "path": "ci/release.yml",
			},
		},
		PathStatus: map[string]int{
			"GET /repos/o/r/actions/workflows/release.yaml": http.StatusNotFound,
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	rec := boardGet(t, srv.Routes(), "/api/board/workflow-dispatch-target?repo=o/r", workflowDispatchHeaders)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["found"] != false {
		t.Fatalf("expected found=false for a mismatched workflow path, got %s", rec.Body.String())
	}
}

func TestBoardWorkflowDispatchTargetNotFound(t *testing.T) {
	t.Parallel()
	// Both candidates probe with 404: the repo has no release workflow.
	gh := &fakeGitHub{
		PathStatus: map[string]int{
			"GET /repos/o/r/actions/workflows/release.yml":  http.StatusNotFound,
			"GET /repos/o/r/actions/workflows/release.yaml": http.StatusNotFound,
		},
		Body: map[string]any{"message": "Not Found"},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	rec := boardGet(t, srv.Routes(), "/api/board/workflow-dispatch-target?repo=o/r", workflowDispatchHeaders)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["found"] != false {
		t.Fatalf("expected found=false, got %s", rec.Body.String())
	}
	reqs := gh.recorded()
	if len(reqs) != 2 || reqs[0].Path != "/repos/o/r/actions/workflows/release.yml" ||
		reqs[1].Path != "/repos/o/r/actions/workflows/release.yaml" {
		t.Fatalf("expected probes of both candidates, got %+v", reqs)
	}
}

func TestBoardWorkflowDispatchTargetFailClosed(t *testing.T) {
	t.Parallel()
	// No token: 403 and zero upstream requests.
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	rec := boardGet(t, srv.Routes(), "/api/board/workflow-dispatch-target?repo=o/r",
		map[string]string{"X-Forwarded-User": "alice"})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("no-token status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	// Auth mode none: 403 and zero upstream requests.
	srvNone := newBoardActionsServer(t, hub.AuthConfig{}, ghServer.URL)
	rec = boardGet(t, srvNone.Routes(), "/api/board/workflow-dispatch-target?repo=o/r", workflowDispatchHeaders)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("none-mode status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	rec = boardPost(t, srvNone.Routes(), "/api/board/workflow-dispatches",
		map[string]any{"repo": "o/r", "workflow": "release.yml", "ref": "main"}, workflowDispatchHeaders)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("none-mode POST status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected zero upstream requests when fail-closed, got %+v", gh.recorded())
	}
}

func TestBoardWorkflowDispatchTargetBadRepo(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	for _, target := range []string{
		"/api/board/workflow-dispatch-target",
		"/api/board/workflow-dispatch-target?repo=notaslug",
		"/api/board/workflow-dispatch-target?repo=o/r/../../etc",
	} {
		rec := boardGet(t, srv.Routes(), target, workflowDispatchHeaders)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s status = %d, want 400 (body=%s)", target, rec.Code, rec.Body.String())
		}
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected zero upstream requests on bad repo, got %+v", gh.recorded())
	}
}

func TestBoardWorkflowDispatchHappyPath(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	rec := boardPost(t, srv.Routes(), "/api/board/workflow-dispatches", map[string]any{
		"repo":     "o/r",
		"workflow": "release.yml",
		"ref":      "main",
		"inputs":   map[string]string{"version": "v0.2.5", "dry_run": "false"},
	}, workflowDispatchHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["success"] != true || out["repo"] != "o/r" || out["workflow"] != "release.yml" || out["ref"] != "main" {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}

	reqs := gh.recorded()
	if len(reqs) != 1 {
		t.Fatalf("expected exactly one upstream request, got %+v", reqs)
	}
	got := reqs[0]
	if got.Method != http.MethodPost || got.Path != "/repos/o/r/actions/workflows/release.yml/dispatches" {
		t.Fatalf("unexpected upstream request: %+v", got)
	}
	if got.Auth != "Bearer ghp_wf_test_token" {
		t.Fatalf("unexpected auth header: %q", got.Auth)
	}
	var body map[string]any
	if err := json.Unmarshal(got.Body, &body); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"ref":    "main",
		"inputs": map[string]any{"version": "v0.2.5", "dry_run": "false"},
	}
	if !reflect.DeepEqual(body, want) {
		t.Fatalf("upstream body = %s, want %s", got.Body, `{"ref":"main","inputs":{"version":"v0.2.5","dry_run":"false"}}`)
	}
	if len(body) != 2 {
		t.Fatalf("upstream body must contain exactly ref and inputs: %s", got.Body)
	}
}

func TestBoardWorkflowDispatchValidation(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	cases := []struct {
		name string
		body map[string]any
	}{
		{"bad repo", map[string]any{"repo": "notaslug", "workflow": "release.yml", "ref": "main"}},
		{"workflow with slash", map[string]any{"repo": "o/r", "workflow": ".github/workflows/release.yml", "ref": "main"}},
		{"workflow without extension", map[string]any{"repo": "o/r", "workflow": "release", "ref": "main"}},
		{"empty ref", map[string]any{"repo": "o/r", "workflow": "release.yml", "ref": "  "}},
		{"non-string input", map[string]any{"repo": "o/r", "workflow": "release.yml", "ref": "main", "inputs": map[string]any{"dry_run": true}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := boardPost(t, srv.Routes(), "/api/board/workflow-dispatches", tc.body, workflowDispatchHeaders)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
			}
		})
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected zero upstream requests on validation failure, got %+v", gh.recorded())
	}
}

func TestBoardWorkflowDispatchUpstreamErrorPropagation(t *testing.T) {
	t.Parallel()
	for _, upstreamStatus := range []int{http.StatusUnprocessableEntity, http.StatusNotFound} {
		t.Run(http.StatusText(upstreamStatus), func(t *testing.T) {
			gh := &fakeGitHub{Status: upstreamStatus, Body: map[string]any{
				"message": "workflow file not found for ghp_wf_test_token",
			}}
			ghServer := httptest.NewServer(gh)
			defer ghServer.Close()
			srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

			rec := boardPost(t, srv.Routes(), "/api/board/workflow-dispatches", map[string]any{
				"repo":     "o/r",
				"workflow": "release.yml",
				"ref":      "main",
				"inputs":   map[string]string{"version": "v0.2.5"},
			}, workflowDispatchHeaders)
			if rec.Code != upstreamStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, upstreamStatus, rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), "ghp_wf_test_token") {
				t.Fatalf("upstream error echoed the access token: %s", rec.Body.String())
			}
		})
	}
}

// TestBoardWorkflowDispatchSessionID: the optional session_id (issue #960,
// threaded from the cut-release modal like the releases POST, issue #685) is
// accepted and trimmed like the sibling fields, and never rides upstream —
// the dispatch POST stays a ref+inputs body on the wire. The ledger stamp
// (Kind=release + ExternalRef.Tag) and the release-watch arming it drives are
// asserted in TestReleaseWatchBoardWorkflowDispatchStampsAndArms; the
// session-write gate in
// TestRepoScopeBoardCreateTagAndDispatchGuardsTargetSession.
func TestBoardWorkflowDispatchSessionID(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	rec := boardPost(t, srv.Routes(), "/api/board/workflow-dispatches", map[string]any{
		"repo":       "o/r",
		"workflow":   "release.yml",
		"ref":        "main",
		"inputs":     map[string]string{"version": "v0.2.5", "dry_run": "false"},
		"session_id": "  s-audit  ",
	}, workflowDispatchHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	reqs := gh.recorded()
	if len(reqs) != 1 {
		t.Fatalf("expected exactly one upstream request, got %+v", reqs)
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[0].Body, &body); err != nil {
		t.Fatal(err)
	}
	if _, ok := body["session_id"]; ok {
		t.Fatalf("session_id leaked upstream: %s", reqs[0].Body)
	}
	if len(body) != 2 {
		t.Fatalf("upstream body must contain exactly ref and inputs: %s", reqs[0].Body)
	}
}
