package hub_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const webhookTestSecret = "testsecret"

// signBody computes the X-Hub-Signature-256 value GitHub would send for raw.
func signBody(t *testing.T, secret, raw string) string {
	t.Helper()
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(raw))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// newWebhookTestServer builds a hub.Server with the webhook receiver enabled
// and an injected recorder hook.
func newWebhookTestServer(t *testing.T, secret string) (*hub.Server, *[]hub.GitHubWebhookEvent) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var captured []hub.GitHubWebhookEvent
	srv := hub.NewServer(hub.Config{
		Store:               store,
		Spawner:             &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		GitHubWebhookSecret: secret,
		GitHubWebhookHandler: func(_ context.Context, ev hub.GitHubWebhookEvent) {
			captured = append(captured, ev)
		},
	})
	return srv, &captured
}

func postWebhook(srv *hub.Server, eventType, deliveryID, body string, sig string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/webhooks/github", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if eventType != "" {
		req.Header.Set("X-GitHub-Event", eventType)
	}
	if deliveryID != "" {
		req.Header.Set("X-GitHub-Delivery", deliveryID)
	}
	if sig != "" {
		req.Header.Set("X-Hub-Signature-256", sig)
	}
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	return rec
}

// TestGitHubWebhookDisabled verifies the fail-closed default: without a
// secret the route is registered but inert (404).
func TestGitHubWebhookDisabled(t *testing.T) {
	t.Parallel()
	srv, captured := newWebhookTestServer(t, "")
	rec := postWebhook(srv, "ping", "d1", "{}", signBody(t, "whatever", "{}"))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("disabled receiver = %d, want 404", rec.Code)
	}
	if len(*captured) != 0 {
		t.Fatalf("hook invoked on disabled receiver: %d events", len(*captured))
	}
}

// TestGitHubWebhookSignatureRejection covers missing header, wrong prefix,
// and wrong hex digest: all 401 before any parsing.
func TestGitHubWebhookSignatureRejection(t *testing.T) {
	t.Parallel()
	srv, captured := newWebhookTestServer(t, webhookTestSecret)
	body := `{"action":"completed"}`

	for _, tc := range []struct {
		name string
		sig  string
	}{
		{"missing header", ""},
		{"wrong prefix", "sha1=abc"},
		{"no prefix", hex.EncodeToString([]byte("junk"))},
		{"wrong hex", "sha256=deadbeef"},
		{"short hex", "sha256="},
	} {
		rec := postWebhook(srv, "ping", "d1", body, tc.sig)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s: code = %d, want 401", tc.name, rec.Code)
		}
	}
	if len(*captured) != 0 {
		t.Fatalf("hook invoked on rejected deliveries: %d events", len(*captured))
	}
}

// TestGitHubWebhookBodyTooLarge verifies the 5 MiB cap is enforced with 413
// even for a syntactically valid signature over the oversized body.
func TestGitHubWebhookBodyTooLarge(t *testing.T) {
	t.Parallel()
	srv, captured := newWebhookTestServer(t, webhookTestSecret)
	big := `{"action":"opened","padding":"` + strings.Repeat("x", (5<<20)+1) + `"}`
	rec := postWebhook(srv, "issues", "d1", big, signBody(t, webhookTestSecret, big))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body = %d, want 413", rec.Code)
	}
	if len(*captured) != 0 {
		t.Fatalf("hook invoked on oversized body: %d events", len(*captured))
	}
}

// TestGitHubWebhookMissingEventHeader verifies a validly-signed delivery
// without X-GitHub-Event is rejected with 400.
func TestGitHubWebhookMissingEventHeader(t *testing.T) {
	t.Parallel()
	srv, _ := newWebhookTestServer(t, webhookTestSecret)
	body := `{"action":"completed"}`
	rec := postWebhook(srv, "", "d1", body, signBody(t, webhookTestSecret, body))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing X-GitHub-Event = %d, want 400", rec.Code)
	}
}

// TestGitHubWebhookPingAndUnknownEvents verifies ping and unknown events are
// acknowledged with 200 without invoking the hook.
func TestGitHubWebhookPingAndUnknownEvents(t *testing.T) {
	t.Parallel()
	srv, captured := newWebhookTestServer(t, webhookTestSecret)
	for _, ev := range []string{"ping", "push", "release", "totally-made-up"} {
		body := `{"action":"completed"}`
		rec := postWebhook(srv, ev, "d-"+ev, body, signBody(t, webhookTestSecret, body))
		if rec.Code != http.StatusOK {
			t.Errorf("event %s = %d, want 200", ev, rec.Code)
		}
	}
	if len(*captured) != 0 {
		t.Fatalf("hook invoked for ping/unknown events: %d events", len(*captured))
	}
}

// TestGitHubWebhookRefEvents verifies create/delete dispatch only for
// ref_type=tag; branch create/delete are acknowledged without dispatch.
func TestGitHubWebhookRefEvents(t *testing.T) {
	t.Parallel()
	srv, captured := newWebhookTestServer(t, webhookTestSecret)
	branchBody := `{"action":"created","ref":"feature-x","ref_type":"branch","repository":{"id":1,"name":"repo","full_name":"acme/repo","html_url":"https://github.com/acme/repo"}}`
	delBranchBody := `{"action":"deleted","ref":"feature-x","ref_type":"branch","repository":{"id":1,"name":"repo","full_name":"acme/repo","html_url":"https://github.com/acme/repo"}}`
	tagBody := `{"action":"created","ref":"v1.2.3","ref_type":"tag","repository":{"id":1,"name":"repo","full_name":"acme/repo","html_url":"https://github.com/acme/repo"}}`
	delTagBody := `{"action":"deleted","ref":"v1.0.0","ref_type":"tag","repository":{"id":1,"name":"repo","full_name":"acme/repo","html_url":"https://github.com/acme/repo"}}`

	rec := postWebhook(srv, "create", "d-branch", branchBody, signBody(t, webhookTestSecret, branchBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("create branch = %d, want 200", rec.Code)
	}
	rec = postWebhook(srv, "delete", "d-delbranch", delBranchBody, signBody(t, webhookTestSecret, delBranchBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("delete branch = %d, want 200", rec.Code)
	}
	if len(*captured) != 0 {
		t.Fatalf("hook invoked for branch create/delete: %d events", len(*captured))
	}

	rec = postWebhook(srv, "create", "d-tag", tagBody, signBody(t, webhookTestSecret, tagBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("create tag = %d, want 200", rec.Code)
	}
	rec = postWebhook(srv, "delete", "d-deltag", delTagBody, signBody(t, webhookTestSecret, delTagBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("delete tag = %d, want 200", rec.Code)
	}
	if len(*captured) != 2 {
		t.Fatalf("captured %d events, want 2 (create tag + delete tag)", len(*captured))
	}
	if got := (*captured)[0]; got.Ref == nil || got.Ref.Ref != "v1.2.3" || got.Ref.RefType != "tag" || got.Repo != "acme/repo" {
		t.Fatalf("create tag event = %+v", got)
	}
	if got := (*captured)[1]; got.Ref == nil || got.Ref.Ref != "v1.0.0" || got.Ref.Action != "deleted" {
		t.Fatalf("delete tag event = %+v", got)
	}
}

// TestGitHubWebhookParsing sends a realistic payload for each supported
// event type and asserts the parsed struct fields captured by the hook.
func TestGitHubWebhookParsing(t *testing.T) {
	t.Parallel()
	srv, captured := newWebhookTestServer(t, webhookTestSecret)

	const repo = `"repository":{"id":42,"name":"repo","full_name":"acme/repo","html_url":"https://github.com/acme/repo"}`
	cases := []struct {
		event string
		body  string
		check func(t *testing.T, ev hub.GitHubWebhookEvent)
	}{
		{
			event: "issues",
			body:  `{"action":"labeled","issue":{"number":247,"title":"Add webhook receiver","state":"open","state_reason":"none","body":"Please add one","html_url":"https://github.com/acme/repo/issues/247","updated_at":"2026-02-01T12:00:00Z","user":{"login":"octocat"},"labels":[{"id":1,"name":"bug"},{"id":2,"name":"enhancement"}]},` + repo + `}`,
			check: func(t *testing.T, ev hub.GitHubWebhookEvent) {
				is := ev.Issue
				if is == nil {
					t.Fatal("Issue payload nil")
				}
				if is.Number != 247 || is.State != "open" || is.Title != "Add webhook receiver" || is.User.Login != "octocat" {
					t.Fatalf("issue = %+v", is)
				}
				if is.Action != "labeled" {
					t.Fatalf("issue action = %q, want %q (top-level action not surfaced)", is.Action, "labeled")
				}
				if len(is.Labels) != 2 || is.Labels[0] != "bug" || is.Labels[1] != "enhancement" {
					t.Fatalf("issue labels = %v", is.Labels)
				}
				if is.IsPullRequest {
					t.Fatal("issue flagged as PR for plain issue payload")
				}
				if ev.Repo != "acme/repo" || ev.Type != "issues" || ev.DeliveryID != "d-issues" {
					t.Fatalf("event meta = %+v", ev)
				}
				if is.Repo.FullName != "acme/repo" {
					t.Fatalf("issue repo = %+v, want top-level repository populated", is.Repo)
				}
			},
		},
		{
			event: "pull_request",
			body:  `{"action":"synchronize","number":9,"pull_request":{"number":9,"title":"Wire it up","state":"open","html_url":"https://github.com/acme/repo/pull/9","body":"body text","draft":true,"merged":false,"merged_at":null,"merge_commit_sha":null,"changed_files":3,"additions":120,"deletions":4,"base":{"ref":"main"},"head":{"ref":"feature/wire","sha":"abc123"},"labels":[{"name":"enhancement"}]},` + repo + `}`,
			check: func(t *testing.T, ev hub.GitHubWebhookEvent) {
				pr := ev.PullRequest
				if pr == nil {
					t.Fatal("PullRequest payload nil")
				}
				if pr.Number != 9 || !pr.Draft || pr.Merged || pr.HeadSHA != "abc123" || pr.MergeCommitSHA != "" {
					t.Fatalf("pr = %+v", pr)
				}
				if pr.Base.Ref != "main" || pr.Head.Ref != "feature/wire" {
					t.Fatalf("pr base/head = %+v %+v", pr.Base, pr.Head)
				}
				if pr.ChangedFiles != 3 || pr.Additions != 120 || pr.Deletions != 4 {
					t.Fatalf("pr counts = %+v", pr)
				}
				if len(pr.Labels) != 1 || pr.Labels[0] != "enhancement" {
					t.Fatalf("pr labels = %v", pr.Labels)
				}
				if pr.Repo.FullName != "acme/repo" || ev.Repo != "acme/repo" {
					t.Fatalf("pr repo = %+v / ev.Repo = %q, want top-level repository populated", pr.Repo, ev.Repo)
				}
			},
		},
		{
			event: "pull_request_review",
			body:  `{"action":"submitted","review":{"id":777,"state":"changes_requested","body":"needs work","commit_id":"def456","html_url":"https://github.com/acme/repo/pull/9#pullrequestreview-777","submitted_at":"2026-02-01T13:00:00Z","user":{"login":"reviewer1"},"pull_request":{"number":9,"html_url":"https://github.com/acme/repo/pull/9"}},` + repo + `}`,
			check: func(t *testing.T, ev hub.GitHubWebhookEvent) {
				rv := ev.Review
				if rv == nil {
					t.Fatal("Review payload nil")
				}
				if rv.ID != 777 || rv.State != "changes_requested" || rv.CommitID != "def456" {
					t.Fatalf("review = %+v", rv)
				}
				if rv.SubmittedAt != "2026-02-01T13:00:00Z" || rv.User.Login != "reviewer1" {
					t.Fatalf("review meta = %+v", rv)
				}
				if rv.PullRequest.Number != 9 {
					t.Fatalf("review PR = %+v", rv.PullRequest)
				}
				if rv.Repo.FullName != "acme/repo" || ev.Repo != "acme/repo" {
					t.Fatalf("review repo = %+v / ev.Repo = %q, want top-level repository populated", rv.Repo, ev.Repo)
				}
			},
		},
		{
			event: "check_run",
			body:  `{"action":"completed","check_run":{"id":555,"name":"ci","status":"completed","conclusion":"success","head_sha":"abc123"},` + repo + `}`,
			check: func(t *testing.T, ev hub.GitHubWebhookEvent) {
				cr := ev.CheckRun
				if cr == nil {
					t.Fatal("CheckRun payload nil")
				}
				if cr.ID != 555 || cr.Name != "ci" || cr.Status != "completed" || cr.Conclusion != "success" || cr.HeadSHA != "abc123" {
					t.Fatalf("check run = %+v", cr)
				}
				if cr.Repo.FullName != "acme/repo" || ev.Repo != "acme/repo" {
					t.Fatalf("check run repo = %+v / ev.Repo = %q, want top-level repository populated", cr.Repo, ev.Repo)
				}
			},
		},
		{
			event: "workflow_run",
			body:  `{"action":"completed","workflow_run":{"id":314,"event":"push","name":"CI","path":".github/workflows/ci.yml","head_sha":"abc123","status":"completed","conclusion":"failure","html_url":"https://github.com/acme/repo/actions/runs/314","created_at":"2026-02-01T14:00:00Z"},` + repo + `}`,
			check: func(t *testing.T, ev hub.GitHubWebhookEvent) {
				wr := ev.WorkflowRun
				if wr == nil {
					t.Fatal("WorkflowRun payload nil")
				}
				if wr.ID != 314 || wr.Event != "push" || wr.Path != ".github/workflows/ci.yml" {
					t.Fatalf("workflow run = %+v", wr)
				}
				if wr.Status != "completed" || wr.Conclusion != "failure" || wr.HeadSHA != "abc123" || wr.CreatedAt != "2026-02-01T14:00:00Z" {
					t.Fatalf("workflow run meta = %+v", wr)
				}
				if wr.Repo.FullName != "acme/repo" || ev.Repo != "acme/repo" {
					t.Fatalf("workflow run repo = %+v / ev.Repo = %q, want top-level repository populated", wr.Repo, ev.Repo)
				}
			},
		},
	}
	for i, tc := range cases {
		delivery := "d-" + tc.event
		rec := postWebhook(srv, tc.event, delivery, tc.body, signBody(t, webhookTestSecret, tc.body))
		if rec.Code != http.StatusOK {
			t.Fatalf("case %d (%s): code = %d, want 200", i, tc.event, rec.Code)
		}
	}
	if len(*captured) != len(cases) {
		t.Fatalf("captured %d events, want %d", len(*captured), len(cases))
	}
	for i, tc := range cases {
		tc.check(t, (*captured)[i])
	}
}

// TestGitHubWebhookIssueWithPullRequest verifies an issues-event payload
// carrying a pull_request key sets IsPullRequest (GitHub fires issues events
// for PRs too; the board's fetchOpenIssues skips those items).
func TestGitHubWebhookIssueWithPullRequest(t *testing.T) {
	t.Parallel()
	srv, captured := newWebhookTestServer(t, webhookTestSecret)
	body := `{"action":"opened","issue":{"number":5,"title":"PR as issue","state":"open","html_url":"https://github.com/acme/repo/pull/5","user":{"login":"octocat"},"labels":[],"pull_request":{"url":"https://api.github.com/repos/acme/repo/pulls/5"}},"repository":{"id":42,"name":"repo","full_name":"acme/repo","html_url":"https://github.com/acme/repo"}}`
	rec := postWebhook(srv, "issues", "d-prissue", body, signBody(t, webhookTestSecret, body))
	if rec.Code != http.StatusOK {
		t.Fatalf("issues-with-PR = %d, want 200", rec.Code)
	}
	if len(*captured) != 1 || (*captured)[0].Issue == nil {
		t.Fatalf("captured = %+v, want 1 issue event", *captured)
	}
	if !(*captured)[0].Issue.IsPullRequest {
		t.Fatal("IsPullRequest = false for payload with pull_request key")
	}
	if (*captured)[0].Repo != "acme/repo" {
		t.Fatalf("ev.Repo = %q, want top-level repository %q", (*captured)[0].Repo, "acme/repo")
	}
}

// TestGitHubWebhookMissingObject verifies signed deliveries for a supported
// event that omit the event's payload object (issue/pull_request/review/
// check_run/workflow_run) are rejected with 400 — never dispatched (nil
// deref) and never acknowledged.
func TestGitHubWebhookMissingObject(t *testing.T) {
	t.Parallel()
	srv, captured := newWebhookTestServer(t, webhookTestSecret)
	cases := []struct {
		event string
		body  string
	}{
		{"issues", `{"action":"labeled"}`},
		{"pull_request", `{"action":"opened"}`},
		{"pull_request_review", `{"action":"submitted"}`},
		{"check_run", `{"action":"completed"}`},
		{"workflow_run", `{"action":"completed"}`},
	}
	for _, tc := range cases {
		rec := postWebhook(srv, tc.event, "d-"+tc.event, tc.body, signBody(t, webhookTestSecret, tc.body))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("event %s without payload object = %d, want 400", tc.event, rec.Code)
		}
	}
	if len(*captured) != 0 {
		t.Fatalf("hook invoked for missing-object payloads: %d events", len(*captured))
	}
}

// TestGitHubWebhookMalformedJSON verifies a supported event with a bad body
// is rejected with 400 (after signature verification, so only a real signer
// can trigger it).
func TestGitHubWebhookMalformedJSON(t *testing.T) {
	t.Parallel()
	srv, captured := newWebhookTestServer(t, webhookTestSecret)
	for _, ev := range []string{"issues", "pull_request", "pull_request_review", "check_run", "workflow_run", "create"} {
		body := `{"not json`
		rec := postWebhook(srv, ev, "d-bad", body, signBody(t, webhookTestSecret, body))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("event %s malformed body = %d, want 400", ev, rec.Code)
		}
	}
	if len(*captured) != 0 {
		t.Fatalf("hook invoked on malformed bodies: %d events", len(*captured))
	}
}

// TestGitHubWebhookAuthIndependent verifies the route sits outside the
// proxy-headers auth middleware: a validly-signed webhook POST without any
// X-Forwarded-User header still succeeds on a proxy-headers-protected hub.
func TestGitHubWebhookAuthIndependent(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:               store,
		Spawner:             &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		Auth:                hub.AuthConfig{Mode: hub.AuthModeProxyHeaders},
		GitHubWebhookSecret: webhookTestSecret,
	})
	// Sanity: the guarded public API really does reject the anonymous request.
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/models", nil))
	if rec.Code == http.StatusOK {
		t.Fatal("proxy-headers auth not enforced on /api/models (test baseline broken)")
	}

	body := `{"action":"completed"}`
	rec = postWebhook(srv, "ping", "d-auth", body, signBody(t, webhookTestSecret, body))
	if rec.Code != http.StatusOK {
		t.Fatalf("signed webhook under proxy-headers auth = %d, want 200", rec.Code)
	}
}
