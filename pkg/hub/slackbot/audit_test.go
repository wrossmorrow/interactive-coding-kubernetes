package slackbot

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

// TestAuditPromptTextMarkers pins the load-bearing markers of the Go mirror
// of the UI's auditPromptText (ui/static/app.js): the first-line prefix
// isAuditSessionMeta keys on, the READY/HOLD verdict line
// auditVerdictFromText parses, and the issue-draft block markers. If the UI
// copy drifts, one of these assertions must be updated in lockstep.
func TestAuditPromptTextMarkers(t *testing.T) {
	for _, lastTag := range []string{"", "v1.2.3"} {
		prompt := auditPromptText("o/r", lastTag)
		first := strings.SplitN(prompt, "\n", 2)[0]
		if !strings.HasPrefix(first, "You are running a pre-release audit of o/r.") {
			t.Errorf("lastTag=%q first line = %q, want the audit prefix", lastTag, first)
		}
		if !strings.Contains(prompt, "End your final message with a verdict line: `READY` or `HOLD`.") {
			t.Errorf("lastTag=%q prompt missing the READY/HOLD verdict line", lastTag)
		}
		if !strings.Contains(prompt, "<!-- BEGIN issue-draft -->") || !strings.Contains(prompt, "<!-- END issue-draft -->") {
			t.Errorf("lastTag=%q prompt missing the issue-draft markers", lastTag)
		}
		if !strings.HasSuffix(prompt, "<!-- END issue-draft -->") {
			t.Errorf("lastTag=%q prompt does not end with the issue-draft close marker", lastTag)
		}
		// Four focus areas in both scopes.
		for _, area := range []string{"(a) cross-PR interactions", "(b) scale/N+1/perf", "(c) config/secret/hygiene leaks", "(d) backwards-compatibility breaks"} {
			if !strings.Contains(prompt, area) {
				t.Errorf("lastTag=%q prompt missing focus area %q", lastTag, area)
			}
		}
		// Tag-scoped prompts inspect tag ancestry; HEAD-scope prompts do not.
		if lastTag != "" {
			if !strings.Contains(prompt, "git merge-base --is-ancestor v1.2.3 HEAD") {
				t.Errorf("tag-scoped prompt missing the ancestry inspection")
			}
		} else if strings.Contains(prompt, "merge-base") {
			t.Errorf("HEAD-scope prompt must not inspect tag ancestry")
		}
	}
	// The no-repo scope line still carries the audit prefix.
	if first := strings.SplitN(auditPromptText("", ""), "\n", 2)[0]; !strings.HasPrefix(first, "You are running a pre-release audit of the current repository.") {
		t.Errorf("empty-repo first line = %q", first)
	}
}

// driveAudit feeds one /audit slash command with the configured LatestTag
// seam and returns the listener + fakes.
func driveAudit(t *testing.T, tagFn func(string) (string, bool), args, allowed string) (*Listener, *fakeDispatch, *memThreads, *slackFake) {
	t.Helper()
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-audit"}
	th := newMemThreads()
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, allowed)
	l.latestTag = tagFn
	payload := slashPayloadFor("U1", "/audit", args, "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-audit-"+args, payload)
	return l, d, th, slack
}

func TestAuditHappyPathWithTag(t *testing.T) {
	_, d, th, slack := driveAudit(t, func(string) (string, bool) { return "v1.2.3", true }, "o/r", "U1")
	waitFor(t, "audit session creation", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	creates, _ := d.snapshot()
	if creates[0].Repo != "o/r" || creates[0].Kind != "planner" || creates[0].Name != "Pre-release audit (v1.2.3..HEAD)" {
		t.Fatalf("create = %+v, want repo o/r kind planner named 'Pre-release audit (v1.2.3..HEAD)'", creates[0])
	}
	waitFor(t, "initial prompt dispatch", func() bool {
		_, p := d.snapshot()
		return len(p) == 1
	})
	_, prompts := d.snapshot()
	if !strings.Contains(prompts[0].prompt, "You are running a pre-release audit of o/r.") {
		t.Fatalf("prompt missing the audit prefix: %q", prompts[0].prompt)
	}
	if !strings.Contains(prompts[0].prompt, "End your final message with a verdict line: `READY` or `HOLD`.") {
		t.Fatalf("prompt missing the verdict instruction: %q", prompts[0].prompt)
	}
	waitFor(t, "thread mapping record", func() bool {
		_, ok := th.get("sess-audit")
		return ok
	})
	if entry, _ := th.get("sess-audit"); entry != [3]string{"C1", "111.222", "U1"} {
		t.Fatalf("thread mapping = %v, want (C1, 111.222, creator U1)", entry)
	}
	waitFor(t, "in-thread link reply", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "111.222" && strings.HasPrefix(p.Text, "Session: ") && strings.Contains(p.Text, "hub.example.com/#s/sess-audit") {
				return true
			}
		}
		return false
	})
	posts := slack.snapshot()
	// The root post renders the shared AuditRootText header (issue
	// #665): bold "Pre-release audit", plain repo and version range,
	// no duplicated token — and the dispatched session name stays the
	// UI-keyed "Pre-release audit (v1.2.3..HEAD)" (asserted above).
	if posts[0].ThreadTS != "" || posts[0].Text != "*Pre-release audit* — o/r (v1.2.3..HEAD)" {
		t.Fatalf("root post missing/wrong: %v", posts)
	}
}

func TestAuditNoTagUsesHEADScope(t *testing.T) {
	_, d, _, _ := driveAudit(t, func(string) (string, bool) { return "", false }, "o/r", "U1")
	waitFor(t, "audit session creation", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	waitFor(t, "initial prompt dispatch", func() bool {
		_, p := d.snapshot()
		return len(p) == 1
	})
	creates, _ := d.snapshot()
	if creates[0].Name != "Pre-release audit (HEAD)" {
		t.Fatalf("create name = %q, want 'Pre-release audit (HEAD)'", creates[0].Name)
	}
	_, prompts := d.snapshot()
	if !strings.Contains(prompts[0].prompt, "Everything merged since the first tag ever is unreleased") {
		t.Fatalf("no-tag prompt missing the HEAD-scope intro: %q", prompts[0].prompt)
	}
	if strings.Contains(prompts[0].prompt, "merge-base") {
		t.Fatalf("no-tag prompt must not inspect tag ancestry")
	}
}

func TestAuditAppendsGuidance(t *testing.T) {
	_, d, _, _ := driveAudit(t, nil, "o/r focus on the auth paths", "U1")
	waitFor(t, "initial prompt dispatch", func() bool {
		_, p := d.snapshot()
		return len(p) == 1
	})
	_, prompts := d.snapshot()
	if !strings.Contains(prompts[0].prompt, "Additional guidance: focus on the auth paths") {
		t.Fatalf("prompt missing the appended guidance: %q", prompts[0].prompt)
	}
}

func TestAuditBadUsage(t *testing.T) {
	for _, args := range []string{"", "not-a-repo"} {
		t.Run("args="+args, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			d := &fakeDispatch{}
			l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
			payload := slashPayloadFor("U1", "/audit", args, "")
			payload["response_url"] = srv.URL + "/ephemeral"
			drive(t, l, "slash_commands", "e-audit-bad-"+args, payload)
			waitFor(t, "usage error reply", func() bool {
				slack.mu.Lock()
				defer slack.mu.Unlock()
				return len(slack.ephem) == 1 && strings.Contains(slack.ephem[0], "usage: /audit")
			})
			if creates, _ := d.snapshot(); len(creates) != 0 {
				t.Fatalf("usage error still created a session: %v", creates)
			}
		})
	}
}

func TestAuditRejectedForNonAllowlistedUser(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	acks := drive(t, l, "slash_commands", "e-audit-deny", slashPayloadFor("U3", "/audit", "o/r", ""))
	if len(acks) != 1 || ackEphemeral(acks[0])["text"] != "not authorized" {
		t.Fatalf("acks = %v, want a single 'not authorized' ephemeral ack", acks)
	}
	time.Sleep(50 * time.Millisecond)
	if creates, prompts := d.snapshot(); len(creates) != 0 || len(prompts) != 0 {
		t.Fatalf("dispatch fired: creates=%v prompts=%v", creates, prompts)
	}
	if got := slack.snapshot(); len(got) != 0 {
		t.Fatalf("unexpected chat posts: %v", got)
	}
}

func TestAuditCreateFailureRepliesEphemeral(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{createErr: errors.New("dispatch down")}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	payload := slashPayloadFor("U1", "/audit", "o/r", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-audit-create-fail", payload)
	waitFor(t, "ephemeral create-failure reply", func() bool {
		slack.mu.Lock()
		defer slack.mu.Unlock()
		for _, e := range slack.ephem {
			if strings.Contains(e, "could not create audit session") {
				return true
			}
		}
		return false
	})
	if _, prompts := d.snapshot(); len(prompts) != 0 {
		t.Fatalf("prompt dispatched after a failed create")
	}
}

func TestAuditPromptFailureRepliesInThread(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-slow", promptErrs: []error{
		&hub.DispatchError{Status: http.StatusConflict, Message: "session is not active"},
	}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	l.waitTimeout = 20 * time.Millisecond
	l.retryEvery = 5 * time.Millisecond
	payload := slashPayloadFor("U1", "/audit", "o/r", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-audit-prompt-fail", payload)
	waitFor(t, "in-thread failure note", func() bool {
		for _, p := range slack.snapshot() {
			if strings.HasPrefix(p.Text, "Session: ") && strings.Contains(p.Text, "\n\u26a0\ufe0f initial prompt failed") && p.ThreadTS == "111.222" {
				return true
			}
		}
		return false
	})
}
