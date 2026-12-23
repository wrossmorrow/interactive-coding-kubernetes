package slackbot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// fakeUserStore is the Config.Users seam double (issue #870): it resolves
// Slack member IDs like state.UserStore.LookupBySlack, with
// state.ErrUserNotFound for unknown senders. err (issue #882), when set,
// simulates a genuine store failure (e.g. a Postgres blip) for every
// lookup.
type fakeUserStore struct {
	users map[string]*state.User
	err   error
}

func (f *fakeUserStore) LookupBySlack(_ context.Context, slackUserID string) (*state.User, error) {
	if f.err != nil {
		return nil, f.err
	}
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

// TestPlanReadonlySenderDenied verifies the issue #870 review fix: the
// trusted internal dispatch path carries no browser identity, so the
// listener enforces the hub readonly role itself — a store-resolved
// readonly sender is denied /plan before any session create (the
// /audit twin shares readonlyDeny).
func TestPlanReadonlySenderDenied(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-42"}
	th := newMemThreads()
	resolver := &fakeUserStore{users: map[string]*state.User{
		"U9": {ID: "u-9", GitHubLogin: "carol", Role: state.UserRoleReadOnly},
	}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U9", func(cfg *Config) {
		cfg.Users = resolver
	})
	payload := slashPayloadFor("U9", "/plan", "o/r do the thing", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-plan-readonly-1", payload)
	waitFor(t, "readonly denial", func() bool {
		slack.mu.Lock()
		defer slack.mu.Unlock()
		for _, e := range slack.ephem {
			if e == "not authorized: your hub role is readonly" {
				return true
			}
		}
		return false
	})
	creates, _ := d.snapshot()
	if len(creates) != 0 {
		t.Fatalf("readonly sender created sessions: %v", creates)
	}
}

// TestPlanAuthCheckResolvesStoreOnlySender pins the unified identity
// resolution (issue #870 review fix): under repo-scope enforcement, a
// sender mapped solely in the UserStore is authorized against the
// resolved GitHub login (not denied as "no GitHub login mapped") — the
// same resolver as session Author attribution.
func TestPlanAuthCheckResolvesStoreOnlySender(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-42"}
	th := newMemThreads()
	resolver := &fakeUserStore{users: map[string]*state.User{
		"U9": {ID: "u-9", GitHubLogin: "dave", Role: state.UserRoleMember},
	}}
	az := &fakeAuthorizer{perm: hub.PermWrite, ok: true}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U9", func(cfg *Config) {
		cfg.Users = resolver
		cfg.Authorizer = az
	})
	payload := slashPayloadFor("U9", "/plan", "o/r do the thing", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-plan-storeonly-1", payload)
	waitFor(t, "planner session creation", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	creates, _ := d.snapshot()
	if creates[0].Author != "dave" {
		t.Fatalf("create author = %q, want dave", creates[0].Author)
	}
	if got := az.snapshot(); len(got) == 0 || got[0] != "dave o/r" {
		t.Fatalf("authorizer calls = %v, want a repo check against the resolved login dave", got)
	}
	for _, e := range slack.snapshot() {
		if e.Text == unmappedDenyMsg {
			t.Fatalf("store-only sender was denied as unmapped: %+v", e)
		}
	}
}

// TestPlanAuthCheckResolvesStoreOnlySenderDenied verifies the negative
// leg: a store-only sender whose resolved login lacks repo permission is
// denied by the repo check itself (existence-hiding message), not by the
// static-map unmapped path.
func TestPlanAuthCheckResolvesStoreOnlySenderDenied(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-42"}
	th := newMemThreads()
	resolver := &fakeUserStore{users: map[string]*state.User{
		"U9": {ID: "u-9", GitHubLogin: "dave", Role: state.UserRoleMember},
	}}
	az := &fakeAuthorizer{ok: false}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U9", func(cfg *Config) {
		cfg.Users = resolver
		cfg.Authorizer = az
	})
	payload := slashPayloadFor("U9", "/plan", "o/r do the thing", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-plan-storeonly-2", payload)
	waitFor(t, "repo denial", func() bool {
		slack.mu.Lock()
		defer slack.mu.Unlock()
		for _, e := range slack.ephem {
			if e == "not authorized for o/r" {
				return true
			}
		}
		return false
	})
	creates, _ := d.snapshot()
	if len(creates) != 0 {
		t.Fatalf("denied sender created sessions: %v", creates)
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

// TestStoreUserStoreErrorLogsAndGatesOpen pins the issue #882 failure mode:
// a genuine UserStore error in storeUser fails OPEN — readonlyDeny passes
// the sender through (the /plan session is created, un-attributed) — and
// the fail-open decision is logged, mirroring the auth middleware's role
// resolution. state.ErrUserNotFound stays quiet: it is a normal absence,
// not a degradation.
func TestStoreUserStoreErrorLogsAndGatesOpen(t *testing.T) {
	var mu sync.Mutex
	var logs []string
	logf := func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		logs = append(logs, fmt.Sprintf(format, args...))
	}
	lookupErr := errors.New("pg blip")

	// 1) storeUser: store error → nil + one log line carrying the error.
	errStore := &fakeUserStore{err: lookupErr}
	l := &Listener{users: errStore, logf: logf}
	if u := l.storeUser(context.Background(), "U9"); u != nil {
		t.Fatalf("storeUser = %+v, want nil on store error", u)
	}
	if deny := l.readonlyDeny(context.Background(), "U9"); deny != "" {
		t.Fatalf("readonlyDeny = %q, want empty (fail-open on store error)", deny)
	}
	mu.Lock()
	sawErr := strings.Contains(strings.Join(logs, "\n"), lookupErr.Error())
	mu.Unlock()
	if !sawErr {
		t.Fatalf("store error not logged: %v", logs)
	}

	// 2) state.ErrUserNotFound is a normal absence: no log spam.
	mu.Lock()
	logs = nil
	mu.Unlock()
	quiet := &fakeUserStore{} // empty map → ErrUserNotFound
	l2 := &Listener{users: quiet, logf: logf}
	if u := l2.storeUser(context.Background(), "U9"); u != nil {
		t.Fatalf("storeUser = %+v, want nil for unknown sender", u)
	}
	mu.Lock()
	stray := append([]string(nil), logs...)
	mu.Unlock()
	if len(stray) != 0 {
		t.Fatalf("ErrUserNotFound logged (want quiet absence): %v", stray)
	}

	// 3) End-to-end: under a store error the readonly gate stays open and
	// /plan still creates the session (availability-first, documented
	// fail-open), un-attributed.
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-882"}
	th := newMemThreads()
	l3 := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U9", func(cfg *Config) {
		cfg.Users = &fakeUserStore{err: lookupErr}
		cfg.Logf = logf
	})
	payload := slashPayloadFor("U9", "/plan", "o/r do the thing", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l3, "slash_commands", "e-plan-storeerr-1", payload)
	waitFor(t, "planner session creation under store error", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	creates, _ := d.snapshot()
	if creates[0].Author != "" {
		t.Fatalf("create author = %q, want empty (store degraded to un-attributed)", creates[0].Author)
	}
	mu.Lock()
	sawE2E := strings.Contains(strings.Join(logs, "\n"), lookupErr.Error())
	mu.Unlock()
	if !sawE2E {
		t.Fatalf("end-to-end store error not logged: %v", logs)
	}
}
