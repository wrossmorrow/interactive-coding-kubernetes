package slackbot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

// releaseCall records one !release invocation of the ReleaseCreator seam.
type releaseCall struct {
	token string
	req   hub.ReleaseRequest
}

// releaseRecorder is the test ReleaseCreator seam: it records every call and
// echoes the requested tag back (or serves a fixed error). When block is
// non-nil, each create waits for it to be closed first (in-flight tests).
type releaseRecorder struct {
	mu    sync.Mutex
	calls []releaseCall
	err   error
	block chan struct{}
}

func (r *releaseRecorder) create(_ context.Context, token string, req hub.ReleaseRequest) (hub.ReleaseResult, error) {
	r.mu.Lock()
	err, blk := r.err, r.block
	// Record on entry so tests can observe the in-flight state while blocked.
	r.calls = append(r.calls, releaseCall{token: token, req: req})
	r.mu.Unlock()
	if blk != nil {
		<-blk
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		return hub.ReleaseResult{}, err
	}
	return hub.ReleaseResult{
		ID:      1,
		TagName: req.TagName,
		HTMLURL: "https://github.com/o/r/releases/tag/" + req.TagName,
	}, nil
}

func (r *releaseRecorder) snapshot() []releaseCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]releaseCall(nil), r.calls...)
}

// releaseHarness wires a listener with the !release seams (issue #684):
// session "sess-audit" (thread 444.555) stands in for a READY pre-release
// audit, "sess-plan" (thread 666.777) for a plain planner session, and
// "pr:o/r#7" (thread 888.999) for a notification root. The default
// AuditReleaseTarget accepts only "sess-audit".
type releaseHarness struct {
	l     *Listener
	d     *fakeDispatch
	th    *memThreads
	slack *slackFake
	rec   *releaseRecorder
	az    *fakeAuthorizer
}

func newReleaseHarness(t *testing.T, userMap string, az *fakeAuthorizer, tokens TokenProvider, latest func(string) (string, bool), target func(ctx context.Context, id string) (string, bool)) *releaseHarness {
	t.Helper()
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-audit", "C1", "444.555", "")
	_ = th.Put(context.Background(), "sess-plan", "C1", "666.777", "")
	_ = th.Put(context.Background(), "pr:o/r#7", "C1", "888.999", "")
	d := &fakeDispatch{}
	h := &releaseHarness{d: d, th: th, slack: slack, az: az}
	h.rec = &releaseRecorder{}
	h.l = newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, tokens, "U1,U2", func(c *Config) {
		c.UserMap = userMap
		if az != nil {
			// Leave the interface nil (not a typed nil) when enforcement is off.
			c.Authorizer = az
		}
		if target != nil {
			c.AuditReleaseTarget = target
		} else {
			c.AuditReleaseTarget = func(_ context.Context, id string) (string, bool) {
				if id == "sess-audit" {
					return "o/r", true
				}
				return "", false
			}
		}
		c.ReleaseCreator = h.rec.create
		c.LatestTag = latest
	})
	return h
}

// message drives one in-thread message event (a bang command).
func (h *releaseHarness) message(t *testing.T, envelopeID, user, threadTS, text string) {
	t.Helper()
	drive(t, h.l, "events_api", envelopeID, eventsAPI(messageEvent{
		User: user, Channel: "C1", ThreadTS: threadTS, TS: "999.001", Text: text,
	}))
}

// awaitPost waits for an in-thread chat.postMessage whose text contains
// want, then sleeps briefly so any (forbidden) side effect after the reply
// would land before the caller inspects the fakes.
func (h *releaseHarness) awaitPost(t *testing.T, threadTS, want string) {
	t.Helper()
	waitFor(t, "in-thread post containing "+want, func() bool {
		for _, p := range h.slack.snapshot() {
			if p.ThreadTS == threadTS && strings.Contains(p.Text, want) {
				return true
			}
		}
		return false
	})
}

// assertNoRelease pins that no release was created and no prompt was
// forwarded (the denial paths must be inert).
func (h *releaseHarness) assertNoRelease(t *testing.T) {
	t.Helper()
	if got := h.rec.snapshot(); len(got) != 0 {
		t.Fatalf("unexpected release creations: %+v", got)
	}
	if _, prompts := h.d.snapshot(); len(prompts) != 0 {
		t.Fatalf("denied command forwarded prompts: %v", prompts)
	}
}

// ---------------------------------------------------------------------------
// tag helpers
// ---------------------------------------------------------------------------

// TestSuggestNextTag pins the Go port of ui/static/cutrelease.js's
// suggestNextTag: same-prefix next patch version, pre-release suffix dropped,
// "" for anything that is not a full semver tag.
func TestSuggestNextTag(t *testing.T) {
	for _, tc := range []struct{ tag, want string }{
		{"v1.2.3", "v1.2.4"},
		{"v1.2.3-rc.1", "v1.2.4"},
		{"1.2.3", "1.2.4"},
		{"v2.0.0-beta.3+build.9", "v2.0.1"},
		{"v0.0.9", "v0.0.10"},
		{"10.20.30", "10.20.31"},
		{"  v1.2.3  ", "v1.2.4"},
		{"v1.2", ""},
		{"v1.2.3.4", ""},
		{"release-1", ""},
		{"", ""},
	} {
		if got := suggestNextTag(tc.tag); got != tc.want {
			t.Errorf("suggestNextTag(%q) = %q, want %q", tc.tag, got, tc.want)
		}
	}
}

func TestValidReleaseTag(t *testing.T) {
	if !validReleaseTag("v1.2.3-rc.1") {
		t.Error("valid semver tag rejected")
	}
	if validReleaseTag(strings.Repeat("t", 101)) {
		t.Error("101-char tag accepted, want rejection at the 100-char cap")
	}
	if !validReleaseTag(strings.Repeat("t", 100)) {
		t.Error("100-char tag rejected, want acceptance at the cap")
	}
	if validReleaseTag("v1 2") {
		t.Error("tag with whitespace accepted")
	}
	if validReleaseTag("v1\x01.2") {
		t.Error("tag with control character accepted")
	}
}

// TestBangCommandReleaseTokenMatch: "!release" is the exact token; "!releasey"
// is not and keeps forwarding as a plain planner prompt.
func TestBangCommandReleaseTokenMatch(t *testing.T) {
	for _, tc := range []struct {
		text, action, rest string
		ok                 bool
	}{
		{"!release", "release", "", true},
		{"  !release  ", "release", "", true},
		{"!release v1.2.4", "release", "v1.2.4", true},
		{"!releasey do it", "", "", false},
	} {
		action, rest, ok := bangCommand(tc.text)
		if action != tc.action || rest != tc.rest || ok != tc.ok {
			t.Fatalf("bangCommand(%q) = (%q, %q, %v), want (%q, %q, %v)", tc.text, action, rest, ok, tc.action, tc.rest, tc.ok)
		}
	}
}

// ---------------------------------------------------------------------------
// happy paths
// ---------------------------------------------------------------------------

// TestBangReleaseExplicitTag: "!release v9.9.9" in a READY /audit thread
// creates the release through the shared creator seam with the App token and
// replies in-thread with the created tag and release URL.
func TestBangReleaseExplicitTag(t *testing.T) {
	h := newReleaseHarness(t, "U1:alice", &fakeAuthorizer{perm: hub.PermWrite, ok: true}, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.message(t, "e-rel-explicit", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "release creation", func() bool { return len(h.rec.snapshot()) == 1 })
	call := h.rec.snapshot()[0]
	if call.token != "ghs_test" {
		t.Fatalf("release token = %q, want the App installation token", call.token)
	}
	if call.req.Repo != "o/r" || call.req.TagName != "v9.9.9" {
		t.Fatalf("release request = %+v, want repo o/r tag v9.9.9", call.req)
	}
	h.awaitPost(t, "444.555", "Cut release v9.9.9")
	found := false
	for _, p := range h.slack.snapshot() {
		if p.ThreadTS == "444.555" && strings.Contains(p.Text, "https://github.com/o/r/releases/tag/v9.9.9") {
			found = true
		}
	}
	if !found {
		t.Fatalf("success reply missing the release html_url: %+v", h.slack.snapshot())
	}
	_, prompts := h.d.snapshot()
	if len(prompts) != 0 {
		t.Fatalf("!release forwarded prompts: %v", prompts)
	}
}

// TestBangReleasePublishesReleaseCreated (issue #685): a successful !release
// cut publishes the release_created hub event through the ReleasePublisher
// seam with the audit session id and origin "slack" (the notifier records
// the event but skips re-posting the already-confirmed in-thread reply);
// a repeat handled from the ledger does NOT republish.
func TestBangReleasePublishesReleaseCreated(t *testing.T) {
	h := newReleaseHarness(t, "U1:alice", &fakeAuthorizer{perm: hub.PermWrite, ok: true}, &fakeTokens{token: "ghs_test"}, nil, nil)
	type pubCall struct{ repo, tag, url, session, origin string }
	var mu sync.Mutex
	var calls []pubCall
	h.l.releasePublisher = func(repo, tag, htmlURL, sessionID, origin string) {
		mu.Lock()
		calls = append(calls, pubCall{repo, tag, htmlURL, sessionID, origin})
		mu.Unlock()
	}
	// Wire the watch-armer seam BEFORE the cut (like TestBangReleaseDispatch
	// Path): the explicit-release success path runs against a live seam, so
	// the zero-call assertions below actually observe it (issue #961).
	arm := &armerRecorder{}
	h.l.releaseWatchArmer = arm.arm
	h.message(t, "e-rel-pub", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Cut release v9.9.9")
	waitFor(t, "release_created publish", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(calls) == 1
	})
	mu.Lock()
	c := calls[0]
	mu.Unlock()
	want := pubCall{"o/r", "v9.9.9", "https://github.com/o/r/releases/tag/v9.9.9", "sess-audit", "slack"}
	if c != want {
		t.Fatalf("published %+v, want %+v", c, want)
	}
	// The explicit-release path arms only via the publisher (issue #961):
	// the watch-armer seam must not fire a call on the success path either.
	if got := arm.snapshot(); len(got) != 0 {
		t.Fatalf("explicit-release path must arm only via the publisher, got %+v", got)
	}
	// Repeat within the ledger window: the idempotent reply lands, no
	// second publish, and the seam still stays silent.
	h.message(t, "e-rel-pub-2", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Already cut release v9.9.9")
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("repeat !release published %d release_created events, want 1", len(calls))
	}
	if got := arm.snapshot(); len(got) != 0 {
		t.Fatalf("explicit-release path must arm only via the publisher, got %+v", got)
	}
}

// TestBangReleaseNextPatchBump: with no explicit tag the next patch bump is
// derived from LatestTag ("v1.2.3-rc.1" -> "v1.2.4", pre-release suffix
// dropped, "v" prefix preserved).
func TestBangReleaseNextPatchBump(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"},
		func(string) (string, bool) { return "v1.2.3-rc.1", true }, nil)
	h.message(t, "e-rel-bump", "U1", "444.555", "!release")
	waitFor(t, "release creation", func() bool { return len(h.rec.snapshot()) == 1 })
	if got := h.rec.snapshot()[0].req.TagName; got != "v1.2.4" {
		t.Fatalf("bumped tag = %q, want v1.2.4", got)
	}
	h.awaitPost(t, "444.555", "Cut release v1.2.4")
}

// ---------------------------------------------------------------------------
// gates
// ---------------------------------------------------------------------------

// TestBangReleaseThreadGate: pr:/issue:/uncorrelated threads and non-audit
// sessions (including HOLD-verdict audits, which the seam also rejects) land
// as in-thread errors with no release created.
func TestBangReleaseThreadGate(t *testing.T) {
	for _, tc := range []struct {
		name, threadTS, want string
		target               func(ctx context.Context, id string) (string, bool)
	}{
		{"pr-keyed thread", "888.999", "only works inside an /audit session thread", nil},
		{"uncorrelated thread", "111.111", "usage: !release", nil},
		{"non-audit session", "666.777", "READY verdict", nil},
		{"HOLD verdict rejected", "444.555", "READY verdict", func(_ context.Context, id string) (string, bool) {
			// The seam rejects HOLD audits: only READY audit sessions resolve.
			return "", id == "sess-some-other-ready"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, tc.target)
			h.message(t, "e-rel-gate-"+tc.name, "U1", tc.threadTS, "!release")
			h.awaitPost(t, tc.threadTS, tc.want)
			h.assertNoRelease(t)
		})
	}
}

// TestBangReleaseNoBumpBase: without a known latest tag (HEAD-scope audits)
// and no explicit argument, !release fails with a usage message asking for
// an explicit tag.
func TestBangReleaseNoBumpBase(t *testing.T) {
	for _, tc := range []struct {
		name   string
		latest func(string) (string, bool)
	}{
		{"no latest tag", func(string) (string, bool) { return "", false }},
		{"latest tag nil seam", nil},
		{"non-semver latest tag", func(string) (string, bool) { return "not-a-tag", true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, tc.latest, nil)
			h.message(t, "e-rel-nobase-"+tc.name, "U1", "444.555", "!release")
			h.awaitPost(t, "444.555", "pass an explicit tag")
			h.assertNoRelease(t)
		})
	}
}

// TestBangReleaseEnforcesRepoWriteScope pins the issue #584 gate on !release:
// an unmapped or read-only sender is denied before the release creator runs,
// while a PermWrite sender proceeds.
func TestBangReleaseEnforcesRepoWriteScope(t *testing.T) {
	t.Run("read-only denied", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermRead, ok: true}
		h := newReleaseHarness(t, "U1:alice", az, &fakeTokens{token: "ghs_test"}, nil, nil)
		h.message(t, "e-rel-deny-ro", "U1", "444.555", "!release")
		h.awaitPost(t, "444.555", "not authorized for o/r")
		if got := az.snapshot(); len(got) == 0 || got[0] != "alice o/r" {
			t.Fatalf("authorizer calls = %v, want one 'alice o/r' lookup", got)
		}
		h.assertNoRelease(t)
	})
	t.Run("unmapped denied", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermAdmin, ok: true} // would allow if consulted
		h := newReleaseHarness(t, "", az, &fakeTokens{token: "ghs_test"}, nil, nil)
		h.message(t, "e-rel-deny-um", "U2", "444.555", "!release")
		h.awaitPost(t, "444.555", unmappedDenyMsg)
		h.assertNoRelease(t)
	})
	t.Run("write allowed", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermWrite, ok: true}
		h := newReleaseHarness(t, "U1:alice", az, &fakeTokens{token: "ghs_test"}, nil, nil)
		h.message(t, "e-rel-allow", "U1", "444.555", "!release v3.0.0")
		waitFor(t, "release creation", func() bool { return len(h.rec.snapshot()) == 1 })
	})
}

// TestBangReleaseInvalidExplicitTag: an explicit tag carrying whitespace
// (the whole remainder becomes the tag) is rejected like the board handler's
// tag validation, before any token mint or release creation.
func TestBangReleaseInvalidExplicitTag(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.message(t, "e-rel-badtag", "U1", "444.555", "!release v1 2")
	h.awaitPost(t, "444.555", "invalid tag")
	h.assertNoRelease(t)
}

// TestBangReleaseWithoutTokens: a nil TokenProvider disables !release with
// the same clear-error style as runCreate.
func TestBangReleaseWithoutTokens(t *testing.T) {
	h := newReleaseHarness(t, "", nil, nil, nil, nil)
	h.message(t, "e-rel-notok", "U1", "444.555", "!release")
	h.awaitPost(t, "444.555", "requires a GitHub App installation token")
	h.assertNoRelease(t)
}

// TestBangReleaseWithoutCreator: a nil ReleaseCreator seam disables !release
// with a clear error instead of panicking.
func TestBangReleaseWithoutCreator(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-audit", "C1", "444.555", "")
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, th, &fakeTokens{token: "ghs_test"}, "U1", func(c *Config) {
		// Deliberately leave AuditReleaseTarget/ReleaseCreator unset.
	})
	drive(t, l, "events_api", "e-rel-nocreator", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "444.555", TS: "999.002", Text: "!release",
	}))
	waitFor(t, "creator-missing reply in thread", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "444.555" && strings.Contains(p.Text, "release creation surface") {
				return true
			}
		}
		return false
	})
}

// TestBangReleaseSurfacesGitHubError: a creator failure (e.g. a 422 tag
// collision) is surfaced in-thread like the other bang commands.
func TestBangReleaseSurfacesGitHubError(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.rec.mu.Lock()
	h.rec.err = errors.New("boom")
	h.rec.mu.Unlock()
	h.message(t, "e-rel-gherr", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "github release create failed: ")
	h.awaitPost(t, "444.555", "boom")
	if got := h.rec.snapshot(); len(got) != 1 {
		t.Fatalf("creator calls = %d, want 1", len(got))
	}
}

// TestBangReleaseishForwardsAsPrompt: "!releasey" is not the exact !release
// token, so it keeps forwarding as a plain planner prompt.
func TestBangReleaseishForwardsAsPrompt(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.message(t, "e-rel-ish", "U1", "666.777", "!releasey the notes later")
	waitFor(t, "prompt forward", func() bool {
		_, p := h.d.snapshot()
		return len(p) == 1 && p[0].id == "sess-plan" && p[0].prompt == "!releasey the notes later"
	})
	if got := h.rec.snapshot(); len(got) != 0 {
		t.Fatalf("!releasey created releases: %+v", got)
	}
}

// ---------------------------------------------------------------------------
// idempotency (issue #684 review)
// ---------------------------------------------------------------------------

// TestBangReleaseRepeatIsIdempotent: a second !release for the same
// repo+tag within the dedup window is answered from the ledger with the
// original cut instead of racing a second GitHub create.
func TestBangReleaseRepeatIsIdempotent(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.message(t, "e-rel-cut-1", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "first release creation", func() bool { return len(h.rec.snapshot()) == 1 })
	h.awaitPost(t, "444.555", "Cut release v9.9.9")
	// Repeat with a distinct envelope id (Slack redeliveries are deduped
	// upstream; this is a genuine second command, e.g. a double send).
	h.message(t, "e-rel-cut-2", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Already cut release v9.9.9: https://github.com/o/r/releases/tag/v9.9.9")
	// A different tag is a distinct cut, not a duplicate.
	h.message(t, "e-rel-cut-3", "U1", "444.555", "!release v9.9.8")
	waitFor(t, "distinct-tag release creation", func() bool { return len(h.rec.snapshot()) == 2 })
	h.awaitPost(t, "444.555", "Cut release v9.9.8")
}

// TestBangReleaseDedupWindowExpires: past the dedup window a repeat !release
// for the same tag is allowed through again (the release may have been
// deleted upstream and legitimately re-cut).
func TestBangReleaseDedupWindowExpires(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	base := time.Unix(1700000000, 0).UTC()
	h.l.releaseNow = func() time.Time { return base }
	h.message(t, "e-rel-win-1", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "first release creation", func() bool { return len(h.rec.snapshot()) == 1 })
	// Inside the window: suppressed.
	h.message(t, "e-rel-win-2", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Already cut release v9.9.9")
	// Past the window: a fresh create runs.
	h.l.releaseNow = func() time.Time { return base.Add(releaseRecentWindow + time.Second) }
	h.message(t, "e-rel-win-3", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "post-window release creation", func() bool { return len(h.rec.snapshot()) == 2 })
	h.awaitPost(t, "444.555", "Cut release v9.9.9")
}

// TestBangReleaseConcurrentRepeatRejected: a !release that arrives while an
// identical create is still in flight is rejected with an in-flight notice
// instead of racing the GitHub POST; the in-flight create completes normally.
func TestBangReleaseConcurrentRepeatRejected(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.rec.mu.Lock()
	h.rec.block = make(chan struct{})
	h.rec.mu.Unlock()
	h.message(t, "e-rel-inflight-1", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "creator entered", func() bool { return len(h.rec.snapshot()) == 1 })
	// Second invocation while the first create is still blocked: rejected,
	// no second POST.
	h.message(t, "e-rel-inflight-2", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "already in flight")
	close(h.rec.block)
	h.awaitPost(t, "444.555", "Cut release v9.9.9")
	waitFor(t, "single creator call", func() bool { return len(h.rec.snapshot()) == 1 })
	if got := h.rec.snapshot(); len(got) != 1 {
		t.Fatalf("creator calls = %d, want 1: %+v", len(got), got)
	}
}

// TestBangReleaseFailedCreateRetriable: a failed create releases the ledger
// claim, so an immediate retry with the same tag runs the create again.
func TestBangReleaseFailedCreateRetriable(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.rec.mu.Lock()
	h.rec.err = errors.New("boom")
	h.rec.mu.Unlock()
	h.message(t, "e-rel-retry-1", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "github release create failed: boom")
	h.rec.mu.Lock()
	h.rec.err = nil
	h.rec.mu.Unlock()
	h.message(t, "e-rel-retry-2", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "retry release creation", func() bool { return len(h.rec.snapshot()) == 2 })
	h.awaitPost(t, "444.555", "Cut release v9.9.9")
}

// TestBangReleaseLostResponseRecognized: when the create call fails but the
// release actually exists upstream (the response was lost to a timeout or a
// decode failure), the listener records the cut in the ledger and replies
// with the idempotent "Already cut" message instead of a raw upstream error;
// a repeat is then suppressed by the ledger without another create.
func TestBangReleaseLostResponseRecognized(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.rec.mu.Lock()
	h.rec.err = errors.New("github api call failed: timeout")
	h.rec.mu.Unlock()
	var checked []string
	h.l.releaseExists = func(_ context.Context, _, repo, tag string) bool {
		checked = append(checked, repo+"|"+tag)
		return true
	}
	h.message(t, "e-rel-lost-1", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Already cut release v9.9.9")
	// Repeat: the ledger now knows the cut, so no second create runs.
	h.message(t, "e-rel-lost-2", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "second already-cut reply", func() bool {
		n := 0
		for _, p := range h.slack.snapshot() {
			if p.ThreadTS == "444.555" && strings.Contains(p.Text, "Already cut release v9.9.9") {
				n++
			}
		}
		return n >= 2
	})
	if got := h.rec.snapshot(); len(got) != 1 {
		t.Fatalf("creator calls = %d, want 1: %+v", len(got), got)
	}
	if len(checked) != 1 || checked[0] != "o/r|v9.9.9" {
		t.Fatalf("releaseExists checks = %v, want one o/r|v9.9.9 lookup", checked)
	}
}

// TestBangReleaseLostResponsePublishesReleaseCreated: on the lost-response
// recovery path (create failed but the release exists upstream, #691 review)
// the hub event log must still record the cut — one release_created publish
// with origin "slack" and an empty html_url (the create response was lost,
// so the URL is unknown), alongside the idempotent "Already cut" reply.
func TestBangReleaseLostResponsePublishesReleaseCreated(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.rec.mu.Lock()
	h.rec.err = errors.New("github api call failed: timeout")
	h.rec.mu.Unlock()
	h.l.releaseExists = func(_ context.Context, _, _, _ string) bool { return true }
	type pubCall struct{ repo, tag, url, session, origin string }
	var mu sync.Mutex
	var calls []pubCall
	h.l.releasePublisher = func(repo, tag, htmlURL, sessionID, origin string) {
		mu.Lock()
		calls = append(calls, pubCall{repo, tag, htmlURL, sessionID, origin})
		mu.Unlock()
	}
	h.message(t, "e-rel-lost-pub", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Already cut release v9.9.9")
	waitFor(t, "lost-response release_created publish", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(calls) == 1
	})
	mu.Lock()
	c := calls[0]
	mu.Unlock()
	want := pubCall{"o/r", "v9.9.9", "", "sess-audit", "slack"}
	if c != want {
		t.Fatalf("published %+v, want %+v", c, want)
	}
}

// TestBangReleaseLostResponseAbsentStaysRetriable: when the create fails and
// the existence check confirms nothing was cut upstream, the error is
// surfaced and the claim released so the retry can run the create again.
func TestBangReleaseLostResponseAbsentStaysRetriable(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	h.rec.mu.Lock()
	h.rec.err = errors.New("boom")
	h.rec.mu.Unlock()
	h.l.releaseExists = func(_ context.Context, _, _, _ string) bool { return false }
	h.message(t, "e-rel-absent-1", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "github release create failed: boom")
	h.rec.mu.Lock()
	h.rec.err = nil
	h.rec.mu.Unlock()
	h.message(t, "e-rel-absent-2", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "retry release creation", func() bool { return len(h.rec.snapshot()) == 2 })
	h.awaitPost(t, "444.555", "Cut release v9.9.9")
}

// ---------------------------------------------------------------------------
// dispatch-aware cut (issue #723)
// ---------------------------------------------------------------------------

// dispatcherRecorder is the test ReleaseDispatcher seam: it records every
// dispatch-aware cut invocation and serves a fixed result or error.
type dispatcherRecorder struct {
	mu    sync.Mutex
	calls []releaseCall
	res   hub.ReleaseCutResult
	err   error
}

func (d *dispatcherRecorder) cut(_ context.Context, token string, req hub.ReleaseRequest) (hub.ReleaseCutResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, releaseCall{token: token, req: req})
	if d.err != nil {
		return hub.ReleaseCutResult{}, d.err
	}
	return d.res, nil
}

func (d *dispatcherRecorder) snapshot() []releaseCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]releaseCall(nil), d.calls...)
}

// TestBangReleaseDispatchPath: with the dispatch-aware ReleaseDispatcher
// seam wired, a repo that releases via its own workflow gets the workflow
// dispatched: the in-thread reply names the dispatched workflow and carries
// no GitHub-Release URL, the ledger entry is done with an empty URL (a
// repeat is suppressed without a second dispatch), and the release_created
// event publishes with an empty html_url. The direct ReleaseCreator seam is
// never called.
func TestBangReleaseDispatchPath(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	disp := &dispatcherRecorder{res: hub.ReleaseCutResult{Dispatched: true, Workflow: "release.yml"}}
	h.l.releaseDispatcher = disp.cut
	type pubCall struct{ repo, tag, url, session, origin string }
	var mu sync.Mutex
	var calls []pubCall
	h.l.releasePublisher = func(repo, tag, htmlURL, sessionID, origin string) {
		mu.Lock()
		calls = append(calls, pubCall{repo, tag, htmlURL, sessionID, origin})
		mu.Unlock()
	}
	arm := &armerRecorder{}
	h.l.releaseWatchArmer = arm.arm
	h.message(t, "e-rel-dispatch-1", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "dispatch cut", func() bool { return len(disp.snapshot()) == 1 })
	call := disp.snapshot()[0]
	if call.token != "ghs_test" || call.req.Repo != "o/r" || call.req.TagName != "v9.9.9" {
		t.Fatalf("dispatch request = %+v, want App token, repo o/r tag v9.9.9", call)
	}
	if got := h.rec.snapshot(); len(got) != 0 {
		t.Fatalf("direct ReleaseCreator must not run in dispatch mode: %+v", got)
	}
	h.awaitPost(t, "444.555", "Cut release v9.9.9 via workflow dispatch release.yml")
	// No GitHub-Release-style URL may be rendered on the dispatch reply.
	for _, p := range h.slack.snapshot() {
		if p.ThreadTS == "444.555" && strings.Contains(p.Text, "releases/tag/") {
			t.Fatalf("dispatch reply must not carry a release URL: %+v", p.Text)
		}
	}
	waitFor(t, "release_created publish", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(calls) == 1
	})
	mu.Lock()
	c := calls[0]
	mu.Unlock()
	if want := (pubCall{"o/r", "v9.9.9", "", "sess-audit", "slack"}); c != want {
		t.Fatalf("published %+v, want %+v", c, want)
	}
	// Issue #961: the dispatch path arms only via releasePublisher →
	// publishReleaseCreated; the direct arming seam must not fire here.
	if got := arm.snapshot(); len(got) != 0 {
		t.Fatalf("dispatch path must arm only via the publisher, got %+v", got)
	}
	// Repeat within the ledger window: suppressed from the ledger (done with
	// an empty URL — no second dispatch, no URL in the reply).
	h.message(t, "e-rel-dispatch-2", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Already cut release v9.9.9")
	if got := disp.snapshot(); len(got) != 1 {
		t.Fatalf("repeat !release dispatched %d times, want 1", len(got))
	}
	for _, p := range h.slack.snapshot() {
		if p.ThreadTS == "444.555" && strings.Contains(p.Text, "Already cut release v9.9.9") && strings.Contains(p.Text, "http") {
			t.Fatalf("dispatch repeat reply must carry no URL: %q", p.Text)
		}
	}
}

// TestBangReleaseDispatchErrorSkipsLostResponseRecovery (issue #724 review):
// a dispatch-path failure (hub.ErrDispatchCutFailure) must never run the
// create-path ReleaseExists recovery — even when a release for the tag
// already exists upstream (e.g. a re-cut of an existing tag), "release
// exists" says nothing about whether the dispatch landed. The failure is
// reported in-thread, nothing is published, and the claim is released so a
// retry can run.
func TestBangReleaseDispatchErrorSkipsLostResponseRecovery(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	disp := &dispatcherRecorder{err: fmt.Errorf("%w: release workflow dispatch failed for o/r: github api error (403)", hub.ErrDispatchCutFailure)}
	h.l.releaseDispatcher = disp.cut
	var checked []string
	h.l.releaseExists = func(_ context.Context, _, repo, tag string) bool {
		checked = append(checked, repo+"|"+tag)
		return true // a pre-existing release for the tag must NOT trigger recovery
	}
	published := false
	h.l.releasePublisher = func(string, string, string, string, string) { published = true }
	h.message(t, "e-rel-dispatch-fail-1", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "dispatch-path release cut failed")
	// The create-path recovery must not have run: no "Already cut" reply…
	for _, p := range h.slack.snapshot() {
		if p.ThreadTS == "444.555" && strings.Contains(p.Text, "Already cut") {
			t.Fatalf("dispatch-path failure must not report 'Already cut': %+v", p.Text)
		}
	}
	if len(checked) != 0 {
		t.Fatalf("releaseExists must not be consulted for dispatch-path errors, got %v", checked)
	}
	if published {
		t.Fatal("dispatch-path failure must not publish a release_created event")
	}
	// …and the claim was released: a retry after the failure runs the cut.
	disp.mu.Lock()
	disp.err, disp.res = nil, hub.ReleaseCutResult{Dispatched: true, Workflow: "release.yml"}
	disp.mu.Unlock()
	h.message(t, "e-rel-dispatch-fail-2", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Cut release v9.9.9 via workflow dispatch release.yml")
	if got := disp.snapshot(); len(got) != 2 {
		t.Fatalf("dispatch calls = %d, want 2 (error + retry)", len(got))
	}
}

// TestBangReleaseDispatchDetectionErrorFailsClosed (issue #723): a workflow
// detection error is surfaced in-thread with no release cut recorded, the
// direct ReleaseCreator seam is never called (fail closed, no silent
// wrong-path fallback), and the ledger claim is released so a retry can run.
func TestBangReleaseDispatchDetectionErrorFailsClosed(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	disp := &dispatcherRecorder{err: errors.New("release workflow detection failed for o/r: github api error (500)")}
	h.l.releaseDispatcher = disp.cut
	published := false
	h.l.releasePublisher = func(string, string, string, string, string) { published = true }
	h.message(t, "e-rel-dispatch-err", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "release workflow detection failed for o/r")
	if got := h.rec.snapshot(); len(got) != 0 {
		t.Fatalf("detection error must not fall back to CreateRelease: %+v", got)
	}
	if published {
		t.Fatal("detection error must not publish a release_created event")
	}
	// The claim was released: a retry after fixing detection runs the cut.
	disp.mu.Lock()
	disp.err, disp.res = nil, hub.ReleaseCutResult{Dispatched: true, Workflow: "release.yml"}
	disp.mu.Unlock()
	h.message(t, "e-rel-dispatch-err-2", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Cut release v9.9.9 via workflow dispatch release.yml")
	if got := disp.snapshot(); len(got) != 2 {
		t.Fatalf("dispatch calls = %d, want 2 (error + retry)", len(got))
	}
}

// ---------------------------------------------------------------------------
// tag-first default + --release flag (issue #755)
// ---------------------------------------------------------------------------

// publishRecorder is a test ReleasePublisher stub counting publications.
type publishRecorder struct {
	mu    sync.Mutex
	calls []struct{ repo, tag, url, session, origin string }
}

func (p *publishRecorder) publish(repo, tag, htmlURL, sessionID, origin string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, struct{ repo, tag, url, session, origin string }{repo, tag, htmlURL, sessionID, origin})
}

func (p *publishRecorder) snapshot() []struct{ repo, tag, url, session, origin string } {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]struct{ repo, tag, url, session, origin string }(nil), p.calls...)
}

// armerRecorder is a test ReleaseWatchArmer stub (issue #961) counting the
// tag-first-cut watch arming calls.
type armerRecorder struct {
	mu    sync.Mutex
	calls []struct{ repo, tag, session string }
}

func (a *armerRecorder) arm(repo, tag, sessionID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, struct{ repo, tag, session string }{repo, tag, sessionID})
}

func (a *armerRecorder) snapshot() []struct{ repo, tag, session string } {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]struct{ repo, tag, session string }(nil), a.calls...)
}

// TestBangReleaseTaggedDefaultReply: with the dispatch-aware seam wired and
// no workflow (the CutRelease core reports Tagged), the default cut is
// tag-only: the reply names the tag path with no GitHub-Release URL and no
// release_created event publishes (no Release object was created), and a
// repeat within the ledger window is suppressed. The cut arms the release
// watch directly through the ReleaseWatchArmer seam (issue #961), since
// there is no release_created publication to arm through.
func TestBangReleaseTaggedDefaultReply(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	disp := &dispatcherRecorder{res: hub.ReleaseCutResult{Tagged: true, Tag: "v9.9.9", SHA: "0123456789abcdef0123456789abcdef01234567"}}
	h.l.releaseDispatcher = disp.cut
	pub := &publishRecorder{}
	h.l.releasePublisher = pub.publish
	arm := &armerRecorder{}
	h.l.releaseWatchArmer = arm.arm
	h.message(t, "e-rel-tagged-1", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "tag cut", func() bool { return len(disp.snapshot()) == 1 })
	call := disp.snapshot()[0]
	if call.req.CreateGitHubRelease {
		t.Fatal("tag-only default must not set CreateGitHubRelease")
	}
	if got := h.rec.snapshot(); len(got) != 0 {
		t.Fatalf("direct ReleaseCreator must not run in tag-only mode: %+v", got)
	}
	h.awaitPost(t, "444.555", "Tagged o/r v9.9.9")
	for _, p := range h.slack.snapshot() {
		if p.ThreadTS == "444.555" && strings.Contains(p.Text, "releases/tag/") {
			t.Fatalf("tag-only reply must not carry a release URL: %+v", p.Text)
		}
	}
	if pub.snapshot() != nil {
		t.Fatalf("tag-only cut must not publish release_created: %+v", pub.snapshot())
	}
	// Issue #961: the tag-first cut arms the release watch directly with
	// the resolved audit session key and the cut tag.
	if got := arm.snapshot(); len(got) != 1 || got[0] != (struct{ repo, tag, session string }{"o/r", "v9.9.9", "sess-audit"}) {
		t.Fatalf("watch arming calls = %+v, want one o/r v9.9.9 from sess-audit", got)
	}
	// Repeat within the ledger window: suppressed from the ledger (and no
	// second arming — the ledger reply path never calls the seam).
	h.message(t, "e-rel-tagged-2", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Already cut release v9.9.9")
	if got := disp.snapshot(); len(got) != 1 {
		t.Fatalf("repeat !release cut %d times, want 1", len(got))
	}
	if got := arm.snapshot(); len(got) != 1 {
		t.Fatalf("repeat !release armed the watch %d times, want 1", len(got))
	}
}

// TestBangReleaseTaggedNilWatchArmerNoOp: a tag-only cut with no
// ReleaseWatchArmer seam configured (nil = disabled) still records the cut
// and replies as today (unchanged behavior for existing callers).
func TestBangReleaseTaggedNilWatchArmerNoOp(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	disp := &dispatcherRecorder{res: hub.ReleaseCutResult{Tagged: true, Tag: "v9.9.9"}}
	h.l.releaseDispatcher = disp.cut
	h.message(t, "e-rel-tagged-nil-1", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Tagged o/r v9.9.9")
	if h.l.releaseWatchArmer != nil {
		t.Fatal("releaseWatchArmer must be nil when the seam is unconfigured")
	}
}

// TestBangReleaseReleaseFlagParsing: a trailing --release flag sets
// ReleaseRequest.CreateGitHubRelease, with and without an explicit tag;
// flag-only "!release --release" bumps the latest tag like a plain !release.
func TestBangReleaseReleaseFlagParsing(t *testing.T) {
	h := newReleaseHarness(t, "U1:alice", &fakeAuthorizer{perm: hub.PermWrite, ok: true}, &fakeTokens{token: "ghs_test"},
		func(string) (string, bool) { return "v9.9.7", true }, nil)
	disp := &dispatcherRecorder{res: hub.ReleaseCutResult{Release: hub.ReleaseResult{TagName: "v9.9.9", HTMLURL: "https://github.com/o/r/releases/tag/v9.9.9"}}}
	h.l.releaseDispatcher = disp.cut
	// Explicit tag + flag.
	h.message(t, "e-rel-flag-1", "U1", "444.555", "!release v9.9.9 --release")
	waitFor(t, "first flagged cut", func() bool { return len(disp.snapshot()) == 1 })
	if got := disp.snapshot()[0].req; got.TagName != "v9.9.9" || !got.CreateGitHubRelease {
		t.Fatalf("first request = %+v, want tag v9.9.9 with CreateGitHubRelease", got)
	}
	h.awaitPost(t, "444.555", "Cut release v9.9.9")
	// Flag-only: the tag comes from the next-patch bump of the latest tag.
	h.message(t, "e-rel-flag-2", "U1", "444.555", "!release --release")
	waitFor(t, "second flagged cut", func() bool { return len(disp.snapshot()) == 2 })
	if got := disp.snapshot()[1].req; got.TagName != "v9.9.8" || !got.CreateGitHubRelease {
		t.Fatalf("second request = %+v, want bumped tag v9.9.8 with CreateGitHubRelease", got)
	}
	// Without the flag the request stays tag-only default.
	h.message(t, "e-rel-flag-3", "U1", "444.555", "!release v9.9.6")
	waitFor(t, "third cut", func() bool { return len(disp.snapshot()) == 3 })
	if got := disp.snapshot()[2].req; got.TagName != "v9.9.6" || got.CreateGitHubRelease {
		t.Fatalf("third request = %+v, want tag v9.9.6 without CreateGitHubRelease", got)
	}
}

// TestBangReleaseTagLostResponseRecovery: a tag-path failure
// (hub.ErrTagCutFailure) recovers through the TagExists seam: on a hit the
// cut is recorded in the ledger and replied as "Tagged" with no event
// publication (a tag has no Release object); the release-path ReleaseExists
// check is never consulted.
func TestBangReleaseTagLostResponseRecovery(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	disp := &dispatcherRecorder{err: fmt.Errorf("%w: tag cut failed for o/r: github api error (504)", hub.ErrTagCutFailure)}
	h.l.releaseDispatcher = disp.cut
	var tagChecked, relChecked []string
	h.l.tagExists = func(_ context.Context, _, repo, tag string) bool {
		tagChecked = append(tagChecked, repo+"|"+tag)
		return true
	}
	h.l.releaseExists = func(_ context.Context, _, repo, tag string) bool {
		relChecked = append(relChecked, repo+"|"+tag)
		return true // must NOT trigger the release-path recovery
	}
	pub := &publishRecorder{}
	h.l.releasePublisher = pub.publish
	arm := &armerRecorder{}
	h.l.releaseWatchArmer = arm.arm
	h.message(t, "e-rel-taglost-1", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Tagged o/r v9.9.9")
	if len(tagChecked) != 1 || tagChecked[0] != "o/r|v9.9.9" {
		t.Fatalf("tagExists checks = %v, want one o/r|v9.9.9 lookup", tagChecked)
	}
	if len(relChecked) != 0 {
		t.Fatalf("releaseExists must not be consulted for tag-path errors, got %v", relChecked)
	}
	if pub.snapshot() != nil {
		t.Fatalf("tag-path recovery must not publish release_created: %+v", pub.snapshot())
	}
	// Issue #961: the recovered tag cut landed upstream, so it arms the
	// release watch directly with the audit session key.
	if got := arm.snapshot(); len(got) != 1 || got[0] != (struct{ repo, tag, session string }{"o/r", "v9.9.9", "sess-audit"}) {
		t.Fatalf("watch arming calls = %+v, want one o/r v9.9.9 from sess-audit", got)
	}
	// The ledger knows the cut: a repeat is suppressed without a second cut.
	h.message(t, "e-rel-taglost-2", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Already cut release v9.9.9")
	if got := disp.snapshot(); len(got) != 1 {
		t.Fatalf("cut calls = %d, want 1: %+v", len(got), got)
	}
	if got := arm.snapshot(); len(got) != 1 {
		t.Fatalf("repeat !release armed the watch %d times, want 1", len(got))
	}
}

// TestBangReleaseTagLostResponseAbsentStaysRetriable: a tag-path failure
// whose TagExists check confirms nothing landed surfaces the error and
// releases the claim, so a retry can run the cut again.
func TestBangReleaseTagLostResponseAbsentStaysRetriable(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	disp := &dispatcherRecorder{err: fmt.Errorf("%w: tag cut failed for o/r: github api error (504)", hub.ErrTagCutFailure)}
	h.l.releaseDispatcher = disp.cut
	h.l.tagExists = func(_ context.Context, _, _, _ string) bool { return false }
	h.message(t, "e-rel-tagabsent-1", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "github release create failed: ")
	h.awaitPost(t, "444.555", "tag cut failed for o/r")
	disp.mu.Lock()
	disp.err = nil
	disp.res = hub.ReleaseCutResult{Tagged: true, Tag: "v9.9.9"}
	disp.mu.Unlock()
	h.message(t, "e-rel-tagabsent-2", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "retry tag cut", func() bool { return len(disp.snapshot()) == 2 })
	h.awaitPost(t, "444.555", "Tagged o/r v9.9.9")
}

// TestBangReleaseTagPathNilSeamSafe: a tag-path failure with no TagExists
// seam configured (nil) surfaces the error instead of panicking, and the
// claim is released so the retry can run.
func TestBangReleaseTagPathNilSeamSafe(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	disp := &dispatcherRecorder{err: fmt.Errorf("%w: tag cut failed for o/r: github api error (504)", hub.ErrTagCutFailure)}
	h.l.releaseDispatcher = disp.cut
	h.message(t, "e-rel-tagnil-1", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "github release create failed: ")
	// Claim released: a retry runs the cut.
	disp.mu.Lock()
	disp.err = nil
	disp.res = hub.ReleaseCutResult{Tagged: true, Tag: "v9.9.9"}
	disp.mu.Unlock()
	h.message(t, "e-rel-tagnil-2", "U1", "444.555", "!release v9.9.9")
	waitFor(t, "retry tag cut", func() bool { return len(disp.snapshot()) == 2 })
}

// TestBangReleaseModeAwareLedger: the idempotency ledger is mode-aware
// (issue #755): a successful tag-only cut does not suppress a later
// explicit --release for the same tag within the window, and vice versa.
func TestBangReleaseModeAwareLedger(t *testing.T) {
	h := newReleaseHarness(t, "", nil, &fakeTokens{token: "ghs_test"}, nil, nil)
	disp := &dispatcherRecorder{res: hub.ReleaseCutResult{Tagged: true, Tag: "v9.9.9"}}
	h.l.releaseDispatcher = disp.cut
	// Tag-only cut first.
	h.message(t, "e-rel-mode-1", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Tagged o/r v9.9.9")
	waitFor(t, "tag cut recorded", func() bool { return len(disp.snapshot()) == 1 })
	// Same tag, explicit --release: a distinct ledger slot, so the release
	// cut runs instead of being suppressed by the tag-only entry.
	disp.mu.Lock()
	disp.res = hub.ReleaseCutResult{Release: hub.ReleaseResult{TagName: "v9.9.9", HTMLURL: "https://github.com/o/r/releases/tag/v9.9.9"}}
	disp.mu.Unlock()
	h.message(t, "e-rel-mode-2", "U1", "444.555", "!release v9.9.9 --release")
	waitFor(t, "release cut ran", func() bool { return len(disp.snapshot()) == 2 })
	if got := disp.snapshot()[1].req; !got.CreateGitHubRelease {
		t.Fatalf("second request = %+v, want CreateGitHubRelease", got)
	}
	h.awaitPost(t, "444.555", "https://github.com/o/r/releases/tag/v9.9.9")
	// The tag-only entry still suppresses a plain repeat of !release v9.9.9.
	h.message(t, "e-rel-mode-3", "U1", "444.555", "!release v9.9.9")
	h.awaitPost(t, "444.555", "Already cut release v9.9.9")
	if got := disp.snapshot(); len(got) != 2 {
		t.Fatalf("cut calls = %d, want 2 (tag + release, repeat suppressed): %+v", len(got), got)
	}
}
