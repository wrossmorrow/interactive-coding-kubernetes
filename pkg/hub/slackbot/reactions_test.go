package slackbot

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
)

// reactionAPI wraps a reaction event into the nested payload shape Socket
// Mode delivers for events_api envelopes (issue #656): the inner event
// carries its own "type", the bare reaction shortcode, the reacting member,
// and the reacted-to item.
func reactionAPI(eventType, user, reaction, channel, ts, itemType string) map[string]any {
	return map[string]any{
		"type": "event_callback",
		"event": map[string]any{
			"type":     eventType,
			"user":     user,
			"reaction": reaction,
			"item":     map[string]any{"type": itemType, "channel": channel, "ts": ts},
		},
	}
}

// seamThreads maps the draft-message seam key for draft 1 (hub ordinal 1,
// title "Bump CI Go version" — threeDrafts()[1]) to thread 444.555 plus a
// few non-seam keys that reactions must ignore. The fingerprinted key
// (issue #656 review) matches the draft registry the submit tests wire up.
func seamThreads(t *testing.T) *memThreads {
	t.Helper()
	th := newMemThreads()
	_ = th.Put(context.Background(), draftseam.Key("sess-9", 1, draftseam.TitleFingerprint(threeDrafts()[1].Title)), "C1", "444.555", "")
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	_ = th.Put(context.Background(), "pr:o/r#7", "C1", "222.333", "")
	return th
}

// driveReaction feeds one reaction_added envelope for the seam thread.
func driveReaction(t *testing.T, l *Listener, envelopeID, reaction string) {
	t.Helper()
	drive(t, l, "events_api", envelopeID, reactionAPI("reaction_added", "U1", reaction, "C1", "444.555", "message"))
}

// TestReactionCreateIssue: 👍 on a seam-keyed draft message submits that
// one draft (mode "", index [1]) and posts the runSubmit summary shape.
func TestReactionCreateIssue(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	disp := &fakeDispatch{}
	selector := &fakeSelector{subs: []hub.PlannerDraftSubmission{
		{Title: "Fix widget race", IssueNumber: 2, HTMLURL: "https://github.com/o/r/issues/2"},
	}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", disp, seamThreads(t), &fakeTokens{}, "U1", func(c *Config) {
		c.DraftSelector = selector
		c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
	})
	driveReaction(t, l, "e-react-plus", "+1")
	waitFor(t, "reaction submission", func() bool { return selector.numCalls() == 1 })
	calls := selector.snapshot()
	if calls[0].id != "sess-9" || calls[0].mode != "" || len(calls[0].indices) != 1 || calls[0].indices[0] != 1 {
		t.Fatalf("SubmitPlannerDraftsSelected call = %+v, want sess-9/\"\"/[1]", calls[0])
	}
	// The fingerprint is threaded into the submit call so the hub re-verifies
	// it against its own post-flush read (issue #656 review).
	if got := calls[0].fps; len(got) != 1 || got[1] != draftseam.TitleFingerprint(threeDrafts()[1].Title) {
		t.Fatalf("submission fingerprints = %v, want {1: fingerprint of %q}", got, threeDrafts()[1].Title)
	}
	waitFor(t, "summary reply in draft thread", func() bool {
		for _, p := range slack.snapshot() {
			return p.ThreadTS == "444.555" && strings.Contains(p.Text, "✓ #2 Fix widget race") &&
				strings.Contains(p.Text, "github.com/o/r/issues/2")
		}
		return false
	})
	if _, prompts := disp.snapshot(); len(prompts) != 0 {
		t.Fatalf("reaction submit produced prompts: %v", prompts)
	}
}

// TestReactionCreateAndSolve: ✅ submits with mode solve (the queued-
// solution/dependency semantics live in the hub primitive, not here).
func TestReactionCreateAndSolve(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	selector := &fakeSelector{subs: []hub.PlannerDraftSubmission{
		{Title: "Fix widget race", IssueNumber: 2, HTMLURL: "https://github.com/o/r/issues/2", Solve: true},
	}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, seamThreads(t), &fakeTokens{}, "U1", func(c *Config) {
		c.DraftSelector = selector
		c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
	})
	driveReaction(t, l, "e-react-check", "white_check_mark")
	waitFor(t, "reaction solve submission", func() bool { return selector.numCalls() == 1 })
	calls := selector.snapshot()
	if calls[0].id != "sess-9" || calls[0].mode != hub.PlannerDraftModeSolve || len(calls[0].indices) != 1 || calls[0].indices[0] != 1 {
		t.Fatalf("SubmitPlannerDraftsSelected call = %+v, want sess-9/solve/[1]", calls[0])
	}
	waitFor(t, "/solve suffix in reply", func() bool {
		for _, p := range slack.snapshot() {
			return strings.Contains(p.Text, "· /solve")
		}
		return false
	})
}

// TestReactionRequestFeedback: ✖/👎 prompt the owning planner session
// (seam key minus the "#draft:<i>" suffix) with the rendered Draft n/N
// label, post the acknowledgment, and never touch the submitter.
func TestReactionRequestFeedback(t *testing.T) {
	for _, reaction := range []string{"x", "-1"} {
		t.Run(reaction, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			disp := &fakeDispatch{}
			selector := &fakeSelector{}
			l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", disp, seamThreads(t), &fakeTokens{}, "U1", func(c *Config) {
				c.DraftSelector = selector
				c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
			})
			driveReaction(t, l, "e-react-x-"+reaction, reaction)
			waitFor(t, "planner feedback prompt", func() bool {
				_, prompts := disp.snapshot()
				return len(prompts) == 1
			})
			_, prompts := disp.snapshot()
			if prompts[0].id != "sess-9" {
				t.Fatalf("feedback prompt session = %q, want sess-9", prompts[0].id)
			}
			if !strings.Contains(prompts[0].prompt, "(Draft 2/3)") || !strings.Contains(prompts[0].prompt, "needs feedback") {
				t.Fatalf("feedback prompt = %q, want the Draft 2/3 label and a needs-feedback ask", prompts[0].prompt)
			}
			waitFor(t, "acknowledgment in draft thread", func() bool {
				for _, p := range slack.snapshot() {
					return p.ThreadTS == "444.555" && strings.Contains(p.Text, "needs-feedback")
				}
				return false
			})
			if selector.numCalls() != 0 {
				t.Fatal("feedback reaction called the submitter")
			}
		})
	}
}

// TestReactionIgnoredCases pins the inert paths: non-seam keys (session
// roots, notification roots), unmapped emojis, non-message items, and
// non-allowlisted reactors all do nothing.
func TestReactionIgnoredCases(t *testing.T) {
	cases := []struct {
		name     string
		allowed  string
		event    map[string]any
		envelope string
	}{
		{"session root key", "U1", reactionAPI("reaction_added", "U1", "+1", "C1", "333.444", "message"), "e-ign-root"},
		{"notification root key", "U1", reactionAPI("reaction_added", "U1", "+1", "C1", "222.333", "message"), "e-ign-notif"},
		{"unmapped emoji", "U1", reactionAPI("reaction_added", "U1", "tada", "C1", "444.555", "message"), "e-ign-emoji"},
		{"non-message item", "U1", reactionAPI("reaction_added", "U1", "+1", "C1", "444.555", "file"), "e-ign-file"},
		{"non-allowlisted reactor", "U2", reactionAPI("reaction_added", "U9", "+1", "C1", "444.555", "message"), "e-ign-user"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			disp := &fakeDispatch{}
			selector := &fakeSelector{}
			l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", disp, seamThreads(t), &fakeTokens{}, tc.allowed, func(c *Config) {
				c.DraftSelector = selector
			})
			drive(t, l, "events_api", tc.envelope, tc.event)
			time.Sleep(100 * time.Millisecond)
			if selector.numCalls() != 0 {
				t.Fatalf("inert reaction called the submitter: %+v", selector.snapshot())
			}
			if _, prompts := disp.snapshot(); len(prompts) != 0 {
				t.Fatalf("inert reaction produced prompts: %v", prompts)
			}
			if got := slack.snapshot(); len(got) != 0 {
				t.Fatalf("inert reaction posted: %v", got)
			}
		})
	}
}

// TestReactionPermWriteDenial: with repo-scope enforcement on, a reactor
// without PermWrite on the session's repo gets an in-thread denial and the
// submitter is never called; an unmapped sender is denied too.
func TestReactionPermWriteDenial(t *testing.T) {
	az := &fakeAuthorizer{perm: hub.PermNone, ok: false}
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := seamThreads(t)
	disp := &fakeDispatch{}
	selector := &fakeSelector{}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", disp, th, &fakeTokens{}, "U1,U2", func(c *Config) {
		c.UserMap = "U1:alice"
		c.Authorizer = az
		c.DraftSelector = selector
		c.SessionRepo = func(_ context.Context, id string) (string, bool) {
			if id == "sess-9" {
				return "o/r", true
			}
			return "", false
		}
	})
	// U2 (not in the user map) reacts: denied as unmapped, no authz call.
	drive(t, l, "events_api", "e-react-deny-unmapped", reactionAPI("reaction_added", "U2", "+1", "C1", "444.555", "message"))
	waitFor(t, "unmapped denial", func() bool {
		for _, p := range slack.snapshot() {
			return p.ThreadTS == "444.555" && strings.Contains(p.Text, "not authorized")
		}
		return false
	})
	if len(az.snapshot()) != 0 {
		t.Fatalf("unmapped reactor triggered authorizer lookups: %v", az.snapshot())
	}
	// U1 (mapped) reacts without PermWrite: denied for the repo.
	drive(t, l, "events_api", "e-react-deny-perm", reactionAPI("reaction_added", "U1", "+1", "C1", "444.555", "message"))
	waitFor(t, "repo denial", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "444.555" && strings.Contains(p.Text, "not authorized for o/r") {
				return true
			}
		}
		return false
	})
	if selector.numCalls() != 0 {
		t.Fatalf("denied reaction called the submitter: %+v", selector.snapshot())
	}
	if _, prompts := disp.snapshot(); len(prompts) != 0 {
		t.Fatalf("denied reaction produced prompts: %v", prompts)
	}
}

// TestReactionNilSubmitterError: a create/solve reaction without a wired
// DraftSelector replies with the not-configured error in-thread instead of
// silently dropping.
func TestReactionNilSubmitterError(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, seamThreads(t), &fakeTokens{}, "U1")
	driveReaction(t, l, "e-react-nil", "+1")
	waitFor(t, "not-configured reply", func() bool {
		for _, p := range slack.snapshot() {
			return p.ThreadTS == "444.555" && strings.Contains(p.Text, "not configured on this hub")
		}
		return false
	})
}

// TestReactionSubmitErrorSurfaced: a failing submission surfaces the hub
// error in-thread (runSubmit's error shape).
func TestReactionSubmitErrorSurfaced(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	selector := &fakeSelector{err: errors.New("boom")}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, seamThreads(t), &fakeTokens{}, "U1", func(c *Config) {
		c.DraftSelector = selector
		c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
	})
	driveReaction(t, l, "e-react-err", "+1")
	waitFor(t, "error reply", func() bool { return selector.numCalls() == 1 })
	waitFor(t, "surfaced error", func() bool {
		for _, p := range slack.snapshot() {
			return strings.Contains(p.Text, "boom")
		}
		return false
	})
}

// TestReactionDuplicateEnvelopeDeduped: the envelope dedup guard makes a
// resent reaction envelope a no-op — the second identical reaction never
// reaches the submitter.
func TestReactionDuplicateEnvelopeDeduped(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	selector := &fakeSelector{subs: []hub.PlannerDraftSubmission{
		{Title: "Fix widget race", IssueNumber: 2, HTMLURL: "https://github.com/o/r/issues/2"},
	}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, seamThreads(t), &fakeTokens{}, "U1", func(c *Config) {
		c.DraftSelector = selector
		c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
	})
	driveReaction(t, l, "e-react-dup", "+1")
	acks := drive(t, l, "events_api", "e-react-dup", reactionAPI("reaction_added", "U1", "+1", "C1", "444.555", "message")) // redelivery: deduped but acked
	if len(acks) != 1 || acks[0]["envelope_id"] != "e-react-dup" {
		t.Fatalf("redelivered reaction acks = %v, want a single envelope_id ack", acks)
	}
	waitFor(t, "one submission", func() bool { return selector.numCalls() == 1 })
	time.Sleep(100 * time.Millisecond)
	if got := selector.numCalls(); got != 1 {
		t.Fatalf("submission calls = %d, want 1 (redelivered envelope must be deduped)", got)
	}
}

// TestReactionMalformedMapFailsNew: malformed ReactionActions entries fail
// New at startup, exactly like the UserMap parse.
func TestReactionMalformedMapFailsNew(t *testing.T) {
	for _, spec := range []string{"bogus", "=create-issue", "+1=", "+1=bogus-action", ",,"} {
		if _, err := New(Config{AppToken: "xapp-t", Channel: "C1", Dispatch: &fakeDispatch{}, ReactionActions: spec}); err == nil {
			t.Fatalf("New accepted malformed ReactionActions %q", spec)
		}
	}
}

// TestReactionDefaultMapAppliesWhenUnset: empty/unset ReactionActions gets
// the built-in map; an explicit valid map replaces it.
func TestReactionDefaultMapAppliesWhenUnset(t *testing.T) {
	l := newTestListener(t, "http://unused.invalid", "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1")
	want := map[string]string{
		"+1":               "create-issue",
		"white_check_mark": "create-and-solve",
		"x":                "request-feedback",
		"-1":               "request-feedback",
	}
	if len(l.reactionActions) != len(want) {
		t.Fatalf("default reaction map = %v, want %v", l.reactionActions, want)
	}
	for k, v := range want {
		if l.reactionActions[k] != v {
			t.Fatalf("default reaction map[%q] = %q, want %q", k, l.reactionActions[k], v)
		}
	}
	l2 := newTestListenerCfg(t, "http://unused.invalid", "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1", func(c *Config) {
		c.ReactionActions = "eyes=create-issue"
	})
	if len(l2.reactionActions) != 1 || l2.reactionActions["eyes"] != "create-issue" {
		t.Fatalf("explicit reaction map = %v, want eyes=create-issue", l2.reactionActions)
	}
}

// TestReactionRemovedAndUnknownEventsInert: reaction_removed and unknown
// inner event types are acked and inert (issue #656 dispatch family).
func TestReactionRemovedAndUnknownEventsInert(t *testing.T) {
	for _, eventType := range []string{"reaction_removed", "app_mention"} {
		t.Run(eventType, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			disp := &fakeDispatch{}
			selector := &fakeSelector{}
			l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", disp, seamThreads(t), &fakeTokens{}, "U1", func(c *Config) {
				c.DraftSelector = selector
			})
			acks := drive(t, l, "events_api", "e-inert-"+eventType, reactionAPI(eventType, "U1", "+1", "C1", "444.555", "message"))
			if len(acks) != 1 || acks[0]["envelope_id"] != "e-inert-"+eventType {
				t.Fatalf("%s acks = %v, want a single envelope_id ack", eventType, acks)
			}
			time.Sleep(100 * time.Millisecond)
			if selector.numCalls() != 0 {
				t.Fatalf("%s called the submitter: %+v", eventType, selector.snapshot())
			}
			if _, prompts := disp.snapshot(); len(prompts) != 0 {
				t.Fatalf("%s produced prompts: %v", eventType, prompts)
			}
			if got := slack.snapshot(); len(got) != 0 {
				t.Fatalf("%s posted: %v", eventType, got)
			}
		})
	}
}

// unverifiedSelector only implements the plain DraftSubsetSubmitter seam:
// without the fingerprint-verified variant a reaction must fail closed
// (issue #656 review), not fall back to the racy verify-then-submit path.
type unverifiedSelector struct{}

func (unverifiedSelector) SubmitPlannerDraftsSelected(_ context.Context, _ string, _ string, _ []int) ([]hub.PlannerDraftSubmission, error) {
	panic("unverifiedSelector.SubmitPlannerDraftsSelected must not be called for reactions")
}

// TestReactionUnverifiedSubmitterRefused: a DraftSelector that does not
// implement DraftFingerprintSubmitter gets an in-thread refusal and the
// plain submit path is never invoked.
func TestReactionUnverifiedSubmitterRefused(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, seamThreads(t), &fakeTokens{}, "U1", func(c *Config) {
		c.DraftSelector = unverifiedSelector{}
		c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
	})
	driveReaction(t, l, "e-react-unverified", "+1")
	waitFor(t, "unverified-seam refusal", func() bool {
		for _, p := range slack.snapshot() {
			return p.ThreadTS == "444.555" && strings.Contains(p.Text, "fingerprint-verified draft submission surface")
		}
		return false
	})
}

// TestReactionStaleAtSubmitSurfaced: the pre-read verify passed, but the
// hub's post-flush fingerprint check refused the submission (the planner
// re-drafted inside the verify-then-submit window — the race issue #656
// review flagged). The hub's stale error surfaces in-thread and no summary
// is posted.
func TestReactionStaleAtSubmitSurfaced(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	selector := &fakeSelector{err: errors.New("draft 1 of session sess-9 was re-drafted after this draft message was posted (title no longer matches); nothing was submitted — re-react on the newest draft message")}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, seamThreads(t), &fakeTokens{}, "U1", func(c *Config) {
		c.DraftSelector = selector
		c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
	})
	driveReaction(t, l, "e-react-race", "+1")
	waitFor(t, "stale submit attempted", func() bool { return selector.numCalls() == 1 })
	waitFor(t, "stale refusal surfaced", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "444.555" && strings.Contains(p.Text, "was re-drafted") {
				return true
			}
		}
		return false
	})
}

// TestParseDraftSeamKey pins the seam-key parser (issue #656): only the
// fingerprinted "<sessionID>#draft:<i>#<fp>" seam keys qualify (the
// contract lives in pkg/hub/draftseam — see its own tests), and the legacy
// fingerprint-less "#draft:<i>" shape is rejected so a reaction against a
// pre-fingerprint message cannot silently submit a drifted draft.
func TestParseDraftSeamKey(t *testing.T) {
	fp := draftseam.TitleFingerprint("Bump CI Go version")
	for _, tc := range []struct {
		key       string
		sessionID string
		idx       int
		fp        string
		ok        bool
	}{
		{"sess-9#draft:0#" + fp, "sess-9", 0, fp, true},
		{"sess-9#draft:12#" + fp, "sess-9", 12, fp, true},
		{"sess-9", "", 0, "", false},
		{"pr:o/r#7", "", 0, "", false},
		{"issue:o/r#3", "", 0, "", false},
		{"sess-9#draft:", "", 0, "", false},
		{"sess-9#draft:-1#" + fp, "", 0, "", false},
		{"sess-9#draft:01#" + fp, "", 0, "", false},
		{"sess-9#draft:1.0#" + fp, "", 0, "", false},
		{"sess-9#draft:1", "", 0, "", false}, // legacy, unverifiable
		{"sess-9#draft:1#", "", 0, "", false},
		{"sess-9#draft:1#abc", "", 0, "", false},
		{"#draft:1#" + fp, "", 0, "", false},
	} {
		id, idx, gotFP, ok := parseDraftSeamKey(tc.key)
		if id != tc.sessionID || idx != tc.idx || gotFP != tc.fp || ok != tc.ok {
			t.Fatalf("parseDraftSeamKey(%q) = (%q, %d, %q, %v), want (%q, %d, %q, %v)", tc.key, id, idx, gotFP, ok, tc.sessionID, tc.idx, tc.fp, tc.ok)
		}
	}
}

// TestReactionStaleDraftRefused pins the stale-draft guard (issue #656
// review): when the fingerprint in the seam key no longer matches the
// draft now at that ordinal (the planner re-drafted after the message was
// posted), or the ordinal no longer exists in the current chain, or the
// draft registry cannot be read, the submission is refused and the user is
// asked to re-react — the submitter is never called with a substituted
// index.
func TestReactionStaleDraftRefused(t *testing.T) {
	newStaleListener := func(t *testing.T, seamKey string, drafts []hub.IssueDraft, rerr error) (*Listener, *slackFake, *fakeSelector) {
		t.Helper()
		slack := &slackFake{}
		srv := newFakeServer(t, slack)
		th := newMemThreads()
		_ = th.Put(context.Background(), seamKey, "C1", "444.555", "")
		selector := &fakeSelector{}
		l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, th, &fakeTokens{}, "U1", func(c *Config) {
			c.DraftSelector = selector
			c.DraftRegistry = &fakeDraftReader{drafts: drafts, err: rerr}
		})
		return l, slack, selector
	}
	cases := []struct {
		name     string
		seamKey  string
		drafts   []hub.IssueDraft
		rerr     error
		wantFrag string
		envelope string
	}{
		{
			name:     "re-drafted chain, ordinal now a different draft",
			seamKey:  draftseam.Key("sess-9", 1, draftseam.TitleFingerprint("Old title from the previous chain")),
			drafts:   threeDrafts(),
			wantFrag: "stale",
			envelope: "e-stale-drift",
		},
		{
			name:     "ordinal beyond the current chain",
			seamKey:  draftseam.Key("sess-9", 1, draftseam.TitleFingerprint(threeDrafts()[1].Title)),
			drafts:   threeDrafts()[:1],
			wantFrag: "no longer in the session's current draft chain",
			envelope: "e-stale-oob",
		},
		{
			name:     "draft registry read failure",
			seamKey:  draftseam.Key("sess-9", 1, draftseam.TitleFingerprint(threeDrafts()[1].Title)),
			rerr:     errors.New("registry down"),
			wantFrag: "could not verify the reacted draft",
			envelope: "e-stale-err",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l, slack, selector := newStaleListener(t, tc.seamKey, tc.drafts, tc.rerr)
			drive(t, l, "events_api", tc.envelope, reactionAPI("reaction_added", "U1", "+1", "C1", "444.555", "message"))
			time.Sleep(100 * time.Millisecond)
			if selector.numCalls() != 0 {
				t.Fatalf("stale reaction called the submitter: %+v", selector.snapshot())
			}
			found := false
			for _, p := range slack.snapshot() {
				if p.ThreadTS == "444.555" && strings.Contains(p.Text, tc.wantFrag) {
					found = true
				}
			}
			if !found {
				t.Fatalf("no in-thread refusal containing %q in %v", tc.wantFrag, slack.snapshot())
			}
		})
	}
}
