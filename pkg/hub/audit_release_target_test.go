package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestAuditReleaseTarget pins the audit+READY gate of the Slack in-thread
// !release command (issue #684): only a pre-release audit session (name
// prefix "Pre-release audit") whose ingested verdict is READY resolves to a
// repo; every other session shape fails closed with ("", false).
func TestAuditReleaseTarget(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	ctx := context.Background()

	seed := func(m sessions.Metadata) {
		t.Helper()
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(ctx, sessions.MetadataKey(m.SessionID), b, sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
	}
	seed(sessions.Metadata{SessionID: "ready-audit", SessionName: "Pre-release audit (v1.2.3..HEAD)", Repo: "o/r", Verdict: "READY"})
	seed(sessions.Metadata{SessionID: "hold-audit", SessionName: "Pre-release audit (v1.2.3..HEAD)", Repo: "o/r", Verdict: "HOLD"})
	seed(sessions.Metadata{SessionID: "verdictless-audit", SessionName: "Pre-release audit (HEAD)", Repo: "o/r"})
	seed(sessions.Metadata{SessionID: "plain-plan", SessionName: "Slack /plan: fix the flaky test", Repo: "o/r", Verdict: "READY"})
	seed(sessions.Metadata{SessionID: "repoless-audit", SessionName: "Pre-release audit (HEAD)", Verdict: "READY"})

	for _, tc := range []struct {
		name     string
		id       string
		wantRepo string
		wantOK   bool
	}{
		{"READY audit resolves its repo", "ready-audit", "o/r", true},
		{"HOLD verdict rejected", "hold-audit", "", false},
		{"missing verdict rejected", "verdictless-audit", "", false},
		{"non-audit session rejected", "plain-plan", "", false},
		{"zero-repo audit rejected", "repoless-audit", "", false},
		{"unknown session rejected", "no-such-session", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotRepo, gotOK := srv.AuditReleaseTarget(ctx, tc.id)
			if gotRepo != tc.wantRepo || gotOK != tc.wantOK {
				t.Fatalf("AuditReleaseTarget(%q) = (%q, %v), want (%q, %v)", tc.id, gotRepo, gotOK, tc.wantRepo, tc.wantOK)
			}
		})
	}
}

// TestCreateReleaseSharedCore pins the extracted release-creation core
// (hub.Server.CreateRelease, issue #684): it POSTs the GitHub releases
// endpoint with the caller-supplied token and generate_release_notes: true,
// the same code path both the board handler (user token) and the Slack
// in-thread !release command (GitHub App token) run through.
func TestCreateReleaseSharedCore(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{
		"id":       42,
		"tag_name": "v1.2.4",
		"html_url": "https://github.com/o/r/releases/tag/v1.2.4",
	}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()
	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)

	res, err := srv.CreateRelease(context.Background(), "ghs_app_installation_token", hub.ReleaseRequest{
		Repo:    "o/r",
		TagName: "v1.2.4",
	})
	if err != nil {
		t.Fatalf("CreateRelease: %v", err)
	}
	if res.ID != 42 || res.TagName != "v1.2.4" || res.HTMLURL != "https://github.com/o/r/releases/tag/v1.2.4" {
		t.Fatalf("unexpected result: %+v", res)
	}
	reqs := gh.recorded()
	if len(reqs) != 1 || reqs[0].Method != http.MethodPost || reqs[0].Path != "/repos/o/r/releases" {
		t.Fatalf("upstream requests = %+v", reqs)
	}
	if reqs[0].Auth != "Bearer ghs_app_installation_token" {
		t.Fatalf("upstream auth = %q, want the caller-supplied token", reqs[0].Auth)
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[0].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["generate_release_notes"] != true {
		t.Fatalf("expected generate_release_notes: true in the payload, got %s", reqs[0].Body)
	}
	if body["tag_name"] != "v1.2.4" || body["prerelease"] != false || body["draft"] != false {
		t.Fatalf("unexpected payload: %s", reqs[0].Body)
	}
	for _, key := range []string{"name", "body", "target_commitish"} {
		if _, ok := body[key]; ok {
			t.Fatalf("expected %q to be omitted from the payload, got %s", key, reqs[0].Body)
		}
	}
}
