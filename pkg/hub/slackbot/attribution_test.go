package slackbot

import (
	"context"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// fakeUserStore is the Config.Users seam double (issue #870): it resolves
// Slack member IDs like state.UserStore.LookupBySlack, with
// state.ErrUserNotFound for unknown senders.
type fakeUserStore struct {
	users map[string]*state.User
}

func (f *fakeUserStore) LookupBySlack(_ context.Context, slackUserID string) (*state.User, error) {
	if u, ok := f.users[slackUserID]; ok {
		return u, nil
	}
	return nil, state.ErrUserNotFound
}

// TestPlanAuthorFromUserStore verifies the issue #870 unified Slack→GitHub
// identity: a sender with no static --slack-user-map entry resolves its
// GitHub login through Config.Users (LookupBySlack), which is stamped onto
// the /plan session create's Author.
func TestPlanAuthorFromUserStore(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-42"}
	th := newMemThreads()
	resolver := &fakeUserStore{users: map[string]*state.User{
		"U9": {ID: "u-9", GitHubLogin: "dave", Role: state.UserRoleMember},
	}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U9", func(cfg *Config) {
		cfg.Users = resolver
	})
	payload := slashPayloadFor("U9", "/plan", "o/r do the thing", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-plan-users-1", payload)
	waitFor(t, "planner session creation", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	creates, _ := d.snapshot()
	if creates[0].Author != "dave" {
		t.Fatalf("create author = %q, want dave (UserStore.LookupBySlack resolution)", creates[0].Author)
	}
}

// TestPlanStaticMapAuthorWins pins the precedence: the static
// --slack-user-map entry wins over the UserStore resolution, so operators
// keep deterministic control over attribution.
func TestPlanStaticMapAuthorWins(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-42"}
	th := newMemThreads()
	resolver := &fakeUserStore{users: map[string]*state.User{
		"U9": {ID: "u-9", GitHubLogin: "store-login", Role: state.UserRoleMember},
	}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U9", func(cfg *Config) {
		cfg.UserMap = "U9:static-login"
		cfg.Users = resolver
	})
	payload := slashPayloadFor("U9", "/plan", "o/r do the thing", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-plan-users-2", payload)
	waitFor(t, "planner session creation", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	creates, _ := d.snapshot()
	if creates[0].Author != "static-login" {
		t.Fatalf("create author = %q, want static-login (static map precedence)", creates[0].Author)
	}
}

// TestAuditAuthorFromUserStore verifies the /audit twin of
// TestPlanAuthorFromUserStore: the resolved GitHub login rides the audit
// session create's Author.
func TestAuditAuthorFromUserStore(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-audit"}
	th := newMemThreads()
	resolver := &fakeUserStore{users: map[string]*state.User{
		"U9": {ID: "u-9", GitHubLogin: "dave", Role: state.UserRoleMember},
	}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U9", func(cfg *Config) {
		cfg.Users = resolver
	})
	l.latestTag = func(string) (string, bool) { return "", false }
	payload := slashPayloadFor("U9", "/audit", "o/r", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-audit-users-1", payload)
	waitFor(t, "audit session creation", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	creates, _ := d.snapshot()
	if creates[0].Author != "dave" {
		t.Fatalf("audit create author = %q, want dave (UserStore.LookupBySlack resolution)", creates[0].Author)
	}
}

// TestPlanAuthorUnresolvableStaysEmpty pins the no-attribution fallback:
// with neither a static map entry nor a UserStore resolution, the create
// carries no author — exactly like an unmapped sender today.
func TestPlanAuthorUnresolvableStaysEmpty(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-42"}
	th := newMemThreads()
	resolver := &fakeUserStore{users: map[string]*state.User{}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U9", func(cfg *Config) {
		cfg.Users = resolver
	})
	payload := slashPayloadFor("U9", "/plan", "o/r do the thing", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-plan-users-3", payload)
	waitFor(t, "planner session creation", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	creates, _ := d.snapshot()
	if creates[0].Author != "" {
		t.Fatalf("create author = %q, want empty (unresolved sender carries no attribution)", creates[0].Author)
	}
}
