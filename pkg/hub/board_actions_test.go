package hub_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// recordedGitHubRequest captures one inbound request to the fake GitHub API.
type recordedGitHubRequest struct {
	Method string
	Path   string
	Auth   string
	Body   []byte
}

// fakeGitHub is an httptest server standing in for the GitHub REST API.
type fakeGitHub struct {
	mu       sync.Mutex
	requests []recordedGitHubRequest
	// Status is the status returned for POSTs (default 201).
	Status int
	// Body is the response body returned for POSTs.
	Body map[string]any
	// PathStatus optionally overrides Status for an individual "METHOD
	// path" key, so one upstream call can fail (e.g. a 422 on the labels
	// POST) while the others succeed.
	PathStatus map[string]int
}

func (f *fakeGitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.requests = append(f.requests, recordedGitHubRequest{
		Method: r.Method,
		Path:   r.URL.Path,
		Auth:   r.Header.Get("Authorization"),
		Body:   body,
	})
	f.mu.Unlock()

	status := f.Status
	if status == 0 {
		status = http.StatusCreated
	}
	if override, ok := f.PathStatus[r.Method+" "+r.URL.Path]; ok {
		status = override
	}
	w.Header().Set("Content-Type", "application/json")
	if status >= 300 {
		w.WriteHeader(status)
		if f.Body != nil {
			_ = json.NewEncoder(w).Encode(f.Body)
			return
		}
		_, _ = w.Write([]byte(`{"message":"Forbidden"}`))
		return
	}
	if f.Body == nil {
		f.Body = map[string]any{
			"number":   42,
			"html_url": "https://github.com/owner/name/issues/42",
		}
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(f.Body)
}

func (f *fakeGitHub) recorded() []recordedGitHubRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedGitHubRequest, len(f.requests))
	copy(out, f.requests)
	return out
}

func newBoardActionsServer(t *testing.T, auth hub.AuthConfig, githubURL string) *hub.Server {
	t.Helper()
	srv, _ := newBoardActionsServerWithStore(t, auth, githubURL)
	return srv
}

func newBoardActionsServerWithStore(t *testing.T, auth hub.AuthConfig, githubURL string) (*hub.Server, *sessions.DirStore) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return hub.NewServer(hub.Config{
		Store:            store,
		Spawner:          &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		Auth:             auth,
		GitHubAPIBaseURL: githubURL,
	}), store
}

func boardPost(t *testing.T, h http.Handler, target string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = strings.NewReader(string(b))
	}
	req := httptest.NewRequest(http.MethodPost, target, reader)
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestBoardActionsNoneModeForbidden(t *testing.T) {
	t.Parallel()
	srv := newBoardActionsServer(t, hub.AuthConfig{}, "https://github.invalid")
	h := srv.Routes()

	// even with a token-shaped header, none mode must not pick it up
	for _, target := range []string{"/api/board/issues", "/api/board/solve", "/api/board/fix"} {
		rec := boardPost(t, h, target, map[string]any{"repo": "owner/name", "title": "t"}, map[string]string{
			"X-Forwarded-Access-Token": "ghp_should_be_ignored",
		})
		if rec.Code != http.StatusForbidden {
			t.Fatalf("POST %s status = %d, want 403 (body=%s)", target, rec.Code, rec.Body.String())
		}
	}

	// /api/me reports no write capability.
	req := httptest.NewRequest(http.MethodGet, "/api/me", nil)
	req.Host = "localhost"
	req.Header.Set("X-Forwarded-Access-Token", "ghp_should_be_ignored")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var me map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["authMode"] != "none" || me["canWriteGitHub"] != false {
		t.Fatalf("unexpected /api/me body: %s", rec.Body.String())
	}
}

func TestBoardActionsProxyHeadersWithoutTokenForbidden(t *testing.T) {
	t.Parallel()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, "https://github.invalid")
	h := srv.Routes()

	for _, target := range []string{"/api/board/issues", "/api/board/solve", "/api/board/fix"} {
		rec := boardPost(t, h, target, map[string]any{"repo": "owner/name", "title": "t", "issue_number": 1}, map[string]string{
			"X-Forwarded-User": "alice",
		})
		if rec.Code != http.StatusForbidden {
			t.Fatalf("POST %s status = %d, want 403 (body=%s)", target, rec.Code, rec.Body.String())
		}
	}

	// /api/me reports no write capability without a token.
	req := httptest.NewRequest(http.MethodGet, "/api/me", nil)
	req.Host = "localhost"
	req.Header.Set("X-Forwarded-User", "alice")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var me map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["user"] != "alice" {
		t.Fatalf("expected user=alice, got %s", rec.Body.String())
	}
	if me["canWriteGitHub"] != false {
		t.Fatalf("expected canWriteGitHub=false, got %s", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "X-Forwarded-Access-Token") {
		t.Fatalf("unexpected header leak in /api/me: %s", rec.Body.String())
	}
}

func TestMeDoesNotLeakAccessToken(t *testing.T) {
	t.Parallel()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, "https://github.invalid")
	h := srv.Routes()

	req := httptest.NewRequest(http.MethodGet, "/api/me", nil)
	req.Host = "localhost"
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Access-Token", "ghp_secret_token_value")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/me status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "ghp_secret_token_value") {
		t.Fatalf("GET /api/me leaked the access token: %s", rec.Body.String())
	}
	var me map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["canWriteGitHub"] != true {
		t.Fatalf("expected canWriteGitHub=true, got %s", rec.Body.String())
	}
}

func TestBoardCreateIssueWithAndWithoutSolve(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{"number": 42, "html_url": "https://github.com/owner/name/issues/42"}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	headers := map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_test_token",
	}
	// without solve
	rec := boardPost(t, h, "/api/board/issues", map[string]any{
		"repo": "owner/name", "title": "hello", "body": "world", "solve": false,
	}, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/board/issues status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var created map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created["issue_number"] != float64(42) || created["html_url"] != "https://github.com/owner/name/issues/42" {
		t.Fatalf("unexpected issue response: %s", rec.Body.String())
	}
	if _, hasComment := created["solve_comment_url"]; hasComment {
		t.Fatalf("expected no solve_comment_url, got %s", rec.Body.String())
	}

	// with solve
	gh.Status = 201
	rec = boardPost(t, h, "/api/board/issues", map[string]any{
		"repo": "owner/name", "title": "hello", "body": "world", "solve": true,
	}, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/board/issues status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created["solve_comment_url"] != "https://github.com/owner/name/issues/42" {
		t.Fatalf("expected solve_comment_url, got %s", rec.Body.String())
	}

	// verify the exact GitHub requests
	reqs := gh.recorded()
	if len(reqs) != 3 {
		t.Fatalf("expected 3 recorded requests, got %d: %+v", len(reqs), reqs)
	}
	// 1: first create issue
	if reqs[0].Method != http.MethodPost || reqs[0].Path != "/repos/owner/name/issues" {
		t.Fatalf("request 1: %s %s", reqs[0].Method, reqs[0].Path)
	}
	if reqs[0].Auth != "Bearer ghp_test_token" {
		t.Fatalf("request 1 auth = %q", reqs[0].Auth)
	}
	var createBody map[string]any
	if err := json.Unmarshal(reqs[0].Body, &createBody); err != nil {
		t.Fatal(err)
	}
	if createBody["title"] != "hello" || createBody["body"] != "world" {
		t.Fatalf("request 1 body = %s", reqs[0].Body)
	}
	// 2: second create issue (solve variant)
	if reqs[1].Path != "/repos/owner/name/issues" {
		t.Fatalf("request 2: %s", reqs[1].Path)
	}
	// 3: comment
	if reqs[2].Path != "/repos/owner/name/issues/42/comments" {
		t.Fatalf("request 3: %s", reqs[2].Path)
	}
	var commentBody map[string]any
	if err := json.Unmarshal(reqs[2].Body, &commentBody); err != nil {
		t.Fatal(err)
	}
	if commentBody["body"] != "/solve" {
		t.Fatalf("request 3 body = %s", reqs[2].Body)
	}
}

func TestBoardCreateIssueQueueSolveLabel(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{"number": 42, "html_url": "https://github.com/owner/name/issues/42"}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	headers := map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_test_token",
	}
	// queue_solve: true creates the issue and then labels it.
	rec := boardPost(t, h, "/api/board/issues", map[string]any{
		"repo": "owner/name", "title": "hello", "body": "world", "queue_solve": true,
	}, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/board/issues status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var created map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created["queued_solve"] != true {
		t.Fatalf("expected queued_solve=true, got %s", rec.Body.String())
	}
	if _, hasWarning := created["queued_solve_warning"]; hasWarning {
		t.Fatalf("expected no queued_solve_warning, got %s", rec.Body.String())
	}
	if _, hasComment := created["solve_comment_url"]; hasComment {
		t.Fatalf("expected no solve_comment_url, got %s", rec.Body.String())
	}

	// queue_solve: false sends no labels call (issue creation only).
	rec = boardPost(t, h, "/api/board/issues", map[string]any{
		"repo": "owner/name", "title": "hello", "queue_solve": false,
	}, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/board/issues status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var created2 map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &created2); err != nil {
		t.Fatal(err)
	}
	if _, hasQueue := created2["queued_solve"]; hasQueue {
		t.Fatalf("expected no queued_solve in response, got %s", rec.Body.String())
	}

	// Verify the exact GitHub requests: create + labels, then create only.
	reqs := gh.recorded()
	if len(reqs) != 3 {
		t.Fatalf("expected 3 recorded requests, got %d: %+v", len(reqs), reqs)
	}
	if reqs[0].Method != http.MethodPost || reqs[0].Path != "/repos/owner/name/issues" {
		t.Fatalf("request 1: %s %s", reqs[0].Method, reqs[0].Path)
	}
	if reqs[1].Method != http.MethodPost || reqs[1].Path != "/repos/owner/name/issues/42/labels" {
		t.Fatalf("request 2: %s %s", reqs[1].Method, reqs[1].Path)
	}
	if reqs[1].Auth != "Bearer ghp_test_token" {
		t.Fatalf("request 2 auth = %q", reqs[1].Auth)
	}
	var labelBody struct {
		Labels []string `json:"labels"`
	}
	if err := json.Unmarshal(reqs[1].Body, &labelBody); err != nil {
		t.Fatal(err)
	}
	if len(labelBody.Labels) != 1 || labelBody.Labels[0] != "queued-solve" {
		t.Fatalf("request 2 labels = %s", reqs[1].Body)
	}
	if reqs[2].Path != "/repos/owner/name/issues" {
		t.Fatalf("request 3: %s %s", reqs[2].Method, reqs[2].Path)
	}
}

func TestBoardCreateIssueQueueSolveLabelFailureIsWarning(t *testing.T) {
	t.Parallel()
	// The labels call 422s (e.g. the label does not exist yet): the issue
	// creation must still return 201 with queued_solve_warning instead of a
	// hard failure.
	gh := &fakeGitHub{
		Body: map[string]any{"number": 42, "html_url": "https://github.com/owner/name/issues/42"},
		PathStatus: map[string]int{
			"POST /repos/owner/name/issues/42/labels": http.StatusUnprocessableEntity,
		},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/issues", map[string]any{
		"repo": "owner/name", "title": "hello", "queue_solve": true,
	}, map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_test_token",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/board/issues status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	var created map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created["queued_solve"] != true {
		t.Fatalf("expected queued_solve=true, got %s", rec.Body.String())
	}
	warning, ok := created["queued_solve_warning"].(string)
	if !ok || strings.TrimSpace(warning) == "" {
		t.Fatalf("expected non-empty queued_solve_warning, got %s", rec.Body.String())
	}
	if !strings.Contains(warning, "422") {
		t.Fatalf("expected the warning to mention the 422, got %q", warning)
	}
	if strings.Contains(rec.Body.String(), "ghp_test_token") {
		t.Fatalf("warning echoed the access token: %s", rec.Body.String())
	}
	// Both the create and the labels call were attempted.
	reqs := gh.recorded()
	if len(reqs) != 2 || reqs[1].Path != "/repos/owner/name/issues/42/labels" {
		t.Fatalf("expected create + labels requests, got %+v", reqs)
	}
}

func TestBoardCreateIssueRejectsSolveAndQueueSolveTogether(t *testing.T) {
	t.Parallel()
	// solve and queue_solve are mutually exclusive (the UI enforces this):
	// accepting both would apply a /solve comment AND the queued-solve label,
	// double-dispatching /solve. The handler must reject the combination with
	// 400 before touching GitHub.
	gh := &fakeGitHub{Body: map[string]any{"number": 42, "html_url": "https://github.com/owner/name/issues/42"}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/issues", map[string]any{
		"repo": "owner/name", "title": "hello", "solve": true, "queue_solve": true,
	}, map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_test_token",
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("POST /api/board/issues status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "mutually exclusive") {
		t.Fatalf("expected mutual-exclusivity error, got %s", rec.Body.String())
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected no GitHub requests on a rejected combination, got %+v", gh.recorded())
	}
}

func TestBoardSolvePlainResumeAndInstructions(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{"html_url": "https://github.com/owner/name/issues/7#issuecomment-1"}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	headers := map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_test_token",
	}
	cases := []struct {
		name string
		body map[string]any
		want string
	}{
		{"plain", map[string]any{"repo": "owner/name", "issue_number": 7}, "/solve"},
		{"resume", map[string]any{"repo": "owner/name", "issue_number": 7, "resume_run_id": "123"}, "/solve resume 123"},
		{"extra", map[string]any{"repo": "owner/name", "issue_number": 7, "extra_instructions": "do the thing"}, "/solve\ndo the thing"},
		{"resume+extra", map[string]any{"repo": "owner/name", "issue_number": 7, "resume_run_id": "123", "extra_instructions": "do the thing"}, "/solve resume 123\ndo the thing"},
	}
	for _, tc := range cases {
		rec := boardPost(t, h, "/api/board/solve", tc.body, headers)
		if rec.Code != http.StatusCreated {
			t.Fatalf("%s: status = %d, want 201 (body=%s)", tc.name, rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if out["comment_url"] != "https://github.com/owner/name/issues/7#issuecomment-1" {
			t.Fatalf("%s: unexpected response: %s", tc.name, rec.Body.String())
		}
	}

	reqs := gh.recorded()
	if len(reqs) != len(cases) {
		t.Fatalf("expected %d recorded requests, got %d", len(cases), len(reqs))
	}
	for i, tc := range cases {
		if reqs[i].Method != http.MethodPost || reqs[i].Path != "/repos/owner/name/issues/7/comments" {
			t.Fatalf("%s: request = %s %s", tc.name, reqs[i].Method, reqs[i].Path)
		}
		if reqs[i].Auth != "Bearer ghp_test_token" {
			t.Fatalf("%s: auth = %q", tc.name, reqs[i].Auth)
		}
		var body map[string]any
		if err := json.Unmarshal(reqs[i].Body, &body); err != nil {
			t.Fatal(err)
		}
		if body["body"] != tc.want {
			t.Fatalf("%s: comment body = %q, want %q", tc.name, body["body"], tc.want)
		}
	}
}

func TestBoardFixPlainResumeAndInstructions(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{"html_url": "https://github.com/owner/name/pull/9#issuecomment-2"}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	headers := map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_test_token",
	}
	cases := []struct {
		name string
		body map[string]any
		want string
	}{
		{"plain", map[string]any{"repo": "owner/name", "pr_number": 9}, "/fix"},
		{"resume", map[string]any{"repo": "owner/name", "pr_number": 9, "resume_run_id": "999"}, "/fix resume 999"},
		{"extra", map[string]any{"repo": "owner/name", "pr_number": 9, "extra_instructions": "fix it"}, "/fix\nfix it"},
	}
	for _, tc := range cases {
		rec := boardPost(t, h, "/api/board/fix", tc.body, headers)
		if rec.Code != http.StatusCreated {
			t.Fatalf("%s: status = %d, want 201 (body=%s)", tc.name, rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if out["comment_url"] != "https://github.com/owner/name/pull/9#issuecomment-2" {
			t.Fatalf("%s: unexpected response: %s", tc.name, rec.Body.String())
		}
	}
	reqs := gh.recorded()
	if len(reqs) != len(cases) {
		t.Fatalf("expected %d recorded requests, got %d", len(cases), len(reqs))
	}
	for i, tc := range cases {
		if reqs[i].Path != "/repos/owner/name/issues/9/comments" {
			t.Fatalf("%s: path = %s", tc.name, reqs[i].Path)
		}
		var body map[string]any
		if err := json.Unmarshal(reqs[i].Body, &body); err != nil {
			t.Fatal(err)
		}
		if body["body"] != tc.want {
			t.Fatalf("%s: comment body = %q, want %q", tc.name, body["body"], tc.want)
		}
	}
}

func TestBoardActionsValidation(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	headers := map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_test_token",
	}
	cases := []struct {
		name   string
		target string
		body   map[string]any
	}{
		{"bad repo ../etc", "/api/board/issues", map[string]any{"repo": "../etc", "title": "t"}},
		{"bad repo path traversal", "/api/board/solve", map[string]any{"repo": "owner/../name", "issue_number": 1}},
		{"missing title", "/api/board/issues", map[string]any{"repo": "owner/name"}},
		{"empty title", "/api/board/issues", map[string]any{"repo": "owner/name", "title": "  "}},
		{"non-numeric resume_run_id (solve)", "/api/board/solve", map[string]any{"repo": "owner/name", "issue_number": 1, "resume_run_id": "abc"}},
		{"non-numeric resume_run_id (fix)", "/api/board/fix", map[string]any{"repo": "owner/name", "pr_number": 1, "resume_run_id": "1x"}},
		{"non-positive issue_number", "/api/board/solve", map[string]any{"repo": "owner/name", "issue_number": 0}},
		{"non-positive pr_number", "/api/board/fix", map[string]any{"repo": "owner/name", "pr_number": -3}},
	}
	for _, tc := range cases {
		rec := boardPost(t, h, tc.target, tc.body, headers)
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

func TestBoardActionsUpstreamErrorPropagation(t *testing.T) {
	t.Parallel()
	// Upstream 403 with a token-containing-ish message: the hub must propagate
	// the 403 and never echo the access token.
	gh := &fakeGitHub{Status: http.StatusForbidden, Body: map[string]any{
		"message": "ghp_secret_token_value must not echo",
	}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	h := srv.Routes()

	rec := boardPost(t, h, "/api/board/solve", map[string]any{"repo": "owner/name", "issue_number": 1}, map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_secret_token_value",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "ghp_secret_token_value") {
		t.Fatalf("upstream error echoed the access token: %s", rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["success"] != false {
		t.Fatalf("expected success=false, got %s", rec.Body.String())
	}
}

func seedPlannerSession(t *testing.T, store *sessions.DirStore, id string) {
	t.Helper()
	seedPlannerSessionWithRepo(t, store, id, "owner/name")
}

func seedPlannerSessionWithRepo(t *testing.T, store *sessions.DirStore, id, repo string) {
	t.Helper()
	seed := sessions.Metadata{
		SessionID:   id,
		SessionName: "plan-issue",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        repo,
		UpdatedAt:   "2025-01-03T00:00:00Z",
	}
	raw, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(id), raw, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

func TestBoardCreateIssueWithSessionIDLinksSession(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{"number": 42, "html_url": "https://github.com/owner/name/issues/42"}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:            store,
		Spawner:          &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		Auth:             hub.AuthConfig{Mode: "proxy-headers"},
		GitHubAPIBaseURL: ghServer.URL,
	})
	h := srv.Routes()
	seedPlannerSessionWithRepo(t, store, "planner-sess-1", "owner/name-typo")

	// Subscribe for the broadcast check via a live server.
	ts := httptest.NewServer(h)
	defer ts.Close()
	eventsReq, err := http.NewRequest(http.MethodGet, ts.URL+"/api/hub/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	eventsReq.Header.Set("X-Forwarded-User", "alice")
	eventsReq.Header.Set("X-Forwarded-Access-Token", "ghp_test_token")
	resp, err := http.DefaultClient.Do(eventsReq)
	if err != nil {
		t.Fatalf("GET /api/hub/events: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	br := bufio.NewReader(resp.Body)
	// Wait until the retry directive arrives; registration happens right after it.
	deadline := time.Now().Add(5 * time.Second)
	for {
		line, rerr := br.ReadBytes('\n')
		if rerr != nil {
			t.Fatalf("read SSE preamble: %v", rerr)
		}
		if strings.Contains(string(line), "retry:") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for SSE preamble")
		}
	}
	time.Sleep(50 * time.Millisecond)

	headers := map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_test_token",
	}
	reqBody := map[string]any{"repo": "owner/name", "title": "fix the plan", "body": "world", "session_id": "planner-sess-1"}
	rawBody, err := json.Marshal(reqBody)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/board/issues", strings.NewReader(string(rawBody)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	httpResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/board/issues: %v", err)
	}
	defer func() { _ = httpResp.Body.Close() }()
	if httpResp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(httpResp.Body)
		t.Fatalf("POST /api/board/issues status = %d, want 201 (body=%s)", httpResp.StatusCode, body)
	}
	var created map[string]any
	if err := json.NewDecoder(httpResp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	if created["issue_number"] != float64(42) {
		t.Fatalf("issue_number = %v, want 42", created["issue_number"])
	}

	// The session metadata must record the created issue number.
	rawMeta, err := store.Get(context.Background(), sessions.MetadataKey("planner-sess-1"))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.IssueNumber != 42 {
		t.Fatalf("issue_number = %d, want 42 (metadata=%s)", meta.IssueNumber, rawMeta)
	}
	if meta.Repo != "owner/name" {
		t.Fatalf("repo = %q, want %q (typo'd seed must be re-keyed to the submitted repo)", meta.Repo, "owner/name")
	}

	// The broadcast must have reached the hub event stream with the linked issue.
	deadline = time.Now().Add(5 * time.Second)
	var buf strings.Builder
	for !strings.Contains(buf.String(), "issue_number") {
		if time.Now().After(deadline) {
			t.Fatalf("no session_updated broadcast with issue_number received (read: %q)", buf.String())
		}
		line, rerr := br.ReadBytes('\n')
		if rerr != nil {
			t.Fatalf("read SSE stream: %v (read: %q)", rerr, buf.String())
		}
		buf.Write(line)
	}
	if !strings.Contains(buf.String(), "session_updated") {
		t.Fatalf("expected a session_updated broadcast, got: %q", buf.String())
	}
}

func TestBoardCreateIssueFailsOpenOnUnknownSessionID(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{"number": 42, "html_url": "https://github.com/owner/name/issues/42"}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	_ = srv
	h := srv.Routes()

	headers := map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_test_token",
	}
	// Unknown session_id: fail open, still 201.
	rec := boardPost(t, h, "/api/board/issues", map[string]any{
		"repo": "owner/name", "title": "hello", "session_id": "does-not-exist",
	}, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if _, err := store.Get(context.Background(), sessions.MetadataKey("does-not-exist")); err == nil {
		t.Fatal("expected no metadata to be persisted for an unknown session")
	}
	// Missing session_id: still 201 (existing behavior must not regress).
	rec = boardPost(t, h, "/api/board/issues", map[string]any{
		"repo": "owner/name", "title": "hello",
	}, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
}
