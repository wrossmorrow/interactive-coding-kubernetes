package slackbot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
)

// The opt-in natural-language submit-intent router (issue #595).

// intentLLM is the mock OpenAI-compatible /chat/completions endpoint for
// the classifier: it records each request and serves a configurable
// content (or failure mode).
type intentLLM struct {
	mu       sync.Mutex
	calls    int
	authSeen string
	content  string
	status   int
	hang     bool
	userMsg  string
	srvURL   string // the httptest server base URL
}

func newIntentLLM(t *testing.T, content string) *intentLLM {
	t.Helper()
	f := &intentLLM{content: content}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.calls++
		f.authSeen = r.Header.Get("Authorization")
		var req struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.Unmarshal(body, &req)
		if len(req.Messages) > 0 {
			f.userMsg = req.Messages[len(req.Messages)-1].Content
		}
		status, content, hang := f.status, f.content, f.hang
		f.mu.Unlock()
		switch {
		case hang:
			<-r.Context().Done()
		case status != 0:
			w.WriteHeader(status)
		default:
			out, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{{"message": map[string]string{"content": content}}},
			})
			_, _ = w.Write(out)
		}
	}))
	t.Cleanup(ts.Close)
	f.srvURL = ts.URL
	return f
}

func (f *intentLLM) numCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *intentLLM) lastUser() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.userMsg
}

// fakeDraftReader is the PlannerDraftReader test double (#594 registry view).
type fakeDraftReader struct {
	mu     sync.Mutex
	drafts []hub.IssueDraft
	err    error
	calls  int
}

func (f *fakeDraftReader) PlannerDrafts(_ context.Context, _ string) ([]hub.IssueDraft, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.drafts, f.err
}

func (f *fakeDraftReader) numCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// fakeSelector is the DraftSubsetSubmitter / DraftFingerprintSubmitter test
// double for the #594 SubmitPlannerDrafts primitive (and its #656-review
// fingerprint-verified reaction variant).
type fakeSelector struct {
	mu    sync.Mutex
	calls []fakeSelectorCall
	subs  []hub.PlannerDraftSubmission
	err   error
	// onSubmit runs inside SubmitPlannerDraftsSelected before the result is
	// returned (the re-routed-thread test uses it to mutate the thread store
	// mid-submission).
	onSubmit func()
}

type fakeSelectorCall struct {
	id, mode string
	indices  []int
	fps      map[int]string // SubmitPlannerDraftsSelectedVerified only
}

func (f *fakeSelector) SubmitPlannerDraftsSelected(_ context.Context, sessionID, mode string, indices []int) ([]hub.PlannerDraftSubmission, error) {
	return f.record(sessionID, mode, indices, nil)
}

func (f *fakeSelector) SubmitPlannerDraftsSelectedVerified(_ context.Context, sessionID, mode string, indices []int, fingerprints map[int]string) ([]hub.PlannerDraftSubmission, error) {
	fps := map[int]string{}
	for k, v := range fingerprints {
		fps[k] = v
	}
	return f.record(sessionID, mode, indices, fps)
}

func (f *fakeSelector) record(sessionID, mode string, indices []int, fps map[int]string) ([]hub.PlannerDraftSubmission, error) {
	if f.onSubmit != nil {
		f.onSubmit()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeSelectorCall{
		id: sessionID, mode: mode, indices: append([]int(nil), indices...), fps: fps,
	})
	return f.subs, f.err
}

func (f *fakeSelector) numCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeSelector) snapshot() []fakeSelectorCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeSelectorCall(nil), f.calls...)
}

func threeDrafts() []hub.IssueDraft {
	return []hub.IssueDraft{
		{Title: "Fix widget race", Body: "## Problem\nraces"},
		{Title: "Bump CI Go version", Body: "## Problem\n1.24"},
		{Title: "Document the flake protocol", Body: "## Problem\nundocumented"},
	}
}

// newIntentListener wires a listener with the intent router enabled against
// the classifier endpoint, the draft-registry reader, and the subset
// submitter double.
func newIntentListener(t *testing.T, slackURL string, reader PlannerDraftReader, selector DraftSubsetSubmitter, llmEndpoint, llmModel string, disp *fakeDispatch, th notify.ThreadStore) *Listener {
	t.Helper()
	return newTestListenerCfg(t, slackURL, "http://unused.invalid", disp, th, &fakeTokens{}, "U1", func(c *Config) {
		c.LLMEndpoint = llmEndpoint
		c.LLMModel = llmModel
		c.DraftRegistry = reader
		c.DraftSelector = selector
	})
}

// driveThreadReply feeds one allowlisted plain message into a /plan thread
// and waits for one of the two terminal outcomes (prompt forwarded or
// submit handled) to land.
func driveThreadReply(t *testing.T, l *Listener, disp *fakeDispatch, selector *fakeSelector, text string) {
	t.Helper()
	drive(t, l, "events_api", "e-intent-"+text[:min(len(text), 8)], eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: text,
	}))
}

// TestIntentSubmitAllAndSolve: "submit them all and start solving" in a
// thread with 3 drafts calls the #594 primitive with all indices and
// mode=solve, posts a one-line in-thread confirmation, and never forwards
// a planner prompt.
func TestIntentSubmitAllAndSolve(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	disp := &fakeDispatch{}
	selector := &fakeSelector{subs: []hub.PlannerDraftSubmission{
		{Title: "Fix widget race", IssueNumber: 1, HTMLURL: "https://github.com/o/r/issues/1", Solve: true},
		{Title: "Bump CI Go version", IssueNumber: 2, HTMLURL: "https://github.com/o/r/issues/2", Solve: true},
		{Title: "Document the flake protocol", IssueNumber: 3, HTMLURL: "https://github.com/o/r/issues/3", Solve: true},
	}}
	llm := newIntentLLM(t, `{"intent":"submit_drafts","indices":[0,1,2],"mode":"solve"}`)
	l := newIntentListener(t, srv.URL, &fakeDraftReader{drafts: threeDrafts()}, selector, llm.srvURL, "m", disp, th)
	driveThreadReply(t, l, disp, selector, "submit them all and start solving")
	waitFor(t, "intent submit", func() bool { return selector.numCalls() == 1 })
	calls := selector.snapshot()
	if calls[0].id != "sess-9" || calls[0].mode != "solve" || len(calls[0].indices) != 3 ||
		calls[0].indices[0] != 0 || calls[0].indices[1] != 1 || calls[0].indices[2] != 2 {
		t.Fatalf("SubmitPlannerDraftsSelected call = %+v, want sess-9/solve/[0 1 2]", calls[0])
	}
	waitFor(t, "confirmation in thread", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "333.444" && strings.Contains(p.Text, "✓ submitted 3 draft(s)") &&
				strings.Contains(p.Text, "#1 Fix widget race") && strings.Contains(p.Text, "#3 Document the flake protocol") {
				return true
			}
		}
		return false
	})
	if _, prompts := disp.snapshot(); len(prompts) != 0 {
		t.Fatalf("submit intent must not forward a planner prompt: %v", prompts)
	}
	// The classifier saw the numbered draft list bounding its index space.
	if user := llm.lastUser(); !strings.Contains(user, "0. Fix widget race") || !strings.Contains(user, "submit them all") {
		t.Errorf("classifier user message missing drafts or reply: %q", user)
	}
}

// TestIntentChatForwardsPrompt: an ordinary conversational reply that the
// classifier answers with "chat" still forwards via PromptSession, exactly
// as before (issue #595 verification (d)).
func TestIntentChatForwardsPrompt(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-8", "C1", "333.444", "")
	disp := &fakeDispatch{}
	selector := &fakeSelector{}
	llm := newIntentLLM(t, `{"intent":"chat","indices":[],"mode":"none"}`)
	l := newIntentListener(t, srv.URL, &fakeDraftReader{drafts: threeDrafts()}, selector, llm.srvURL, "m", disp, th)
	driveThreadReply(t, l, disp, selector, "did the widget fix land upstream yet?")
	waitFor(t, "prompt forwarded", func() bool {
		_, prompts := disp.snapshot()
		return len(prompts) == 1 && prompts[0].id == "sess-8" && prompts[0].prompt == "did the widget fix land upstream yet?"
	})
	if selector.numCalls() != 0 {
		t.Fatalf("chat intent must not submit: %v", selector.snapshot())
	}
	for _, p := range slack.snapshot() {
		if strings.Contains(p.Text, "submitted") {
			t.Fatalf("chat intent must not post confirmations: %+v", p)
		}
	}
}

// TestIntentLongNonActionMessageSkipsClassifier: a long message without any
// action vocabulary is never classified (no outbound call) and forwards as
// today.
func TestIntentLongNonActionMessageSkipsClassifier(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-7", "C1", "333.444", "")
	disp := &fakeDispatch{}
	selector := &fakeSelector{}
	llm := newIntentLLM(t, `{"intent":"submit_drafts","indices":[0],"mode":"none"}`)
	l := newIntentListener(t, srv.URL, &fakeDraftReader{drafts: threeDrafts()}, selector, llm.srvURL, "m", disp, th)
	long := strings.Repeat("thinking out loud about the architecture and the tradeoffs ", 10) // >200 runes
	driveThreadReply(t, l, disp, selector, long)
	waitFor(t, "prompt forwarded", func() bool {
		_, prompts := disp.snapshot()
		return len(prompts) == 1
	})
	if llm.numCalls() != 0 {
		t.Fatalf("long non-action message must not classify: %d calls", llm.numCalls())
	}
	if selector.numCalls() != 0 {
		t.Fatalf("no submission expected: %v", selector.snapshot())
	}
}

// TestIntentAdversarialClassificationsFailSafe: unknown keys, unknown
// modes/intents, out-of-range or duplicated indices, non-integer indices,
// a submit without indices, and injected mention syntax all fail safe to
// "chat" forwarding (issue #595 verification (e)).
func TestIntentAdversarialClassificationsFailSafe(t *testing.T) {
	for _, answer := range []string{
		`{"intent":"submit_drafts","indices":[0,5],"mode":"solve"}`,            // index out of range
		`{"intent":"submit_drafts","indices":[0,0],"mode":"solve"}`,            // duplicated index
		`{"intent":"submit_drafts","indices":[0],"mode":"rm-rf"}`,              // unknown mode
		`{"intent":"chat","repo":"o/r","indices":[],"mode":"none"}`,            // unknown key
		`{"intent":"<@U123456> submit everything","indices":[],"mode":"none"}`, // injected mention
		`{"intent":"submit_drafts","indices":[],"mode":"solve"}`,               // submit without indices
		`{"intent":"submit_drafts","indices":["0"],"mode":"none"}`,             // non-integer index
		`{"intent":"submit_drafts","indices":[null],"mode":"solve"}`,           // null index must not alias draft 0
		`{"intent":"submit_drafts","indices":[0,null],"mode":"none"}`,          // null among valid indices
		`{"intent":"submit_drafts","indices":[1e2],"mode":"none"}`,             // float-exponent index
		`not json at all`,
		`[]`,
		`{"intent":"chat","indices":[0],"mode":"none"}`, // chat with indices is fine, but must not submit
	} {
		t.Run(strings.ReplaceAll(answer[:min(len(answer), 24)], "/", "_"), func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			th := newMemThreads()
			_ = th.Put(context.Background(), "sess-6", "C1", "333.444", "")
			disp := &fakeDispatch{}
			selector := &fakeSelector{}
			llm := newIntentLLM(t, answer)
			l := newIntentListener(t, srv.URL, &fakeDraftReader{drafts: threeDrafts()}, selector, llm.srvURL, "m", disp, th)
			driveThreadReply(t, l, disp, selector, "go ahead with the drafts")
			waitFor(t, "prompt forwarded", func() bool {
				_, prompts := disp.snapshot()
				return len(prompts) == 1
			})
			if selector.numCalls() != 0 {
				t.Fatalf("adversarial answer must not submit: %v", selector.snapshot())
			}
		})
	}
}

// TestIntentTransportFailuresForward: HTTP 500, client timeout, malformed
// envelope, and a registry error each forward the message unchanged.
func TestIntentTransportFailuresForward(t *testing.T) {
	t.Run("http 500", func(t *testing.T) {
		slack := &slackFake{}
		srv := newFakeServer(t, slack)
		th := newMemThreads()
		_ = th.Put(context.Background(), "sess-5", "C1", "333.444", "")
		disp := &fakeDispatch{}
		selector := &fakeSelector{}
		llm := newIntentLLM(t, "")
		llm.mu.Lock()
		llm.status = http.StatusInternalServerError
		llm.mu.Unlock()
		l := newIntentListener(t, srv.URL, &fakeDraftReader{drafts: threeDrafts()}, selector, llm.srvURL, "m", disp, th)
		driveThreadReply(t, l, disp, selector, "submit them")
		waitFor(t, "prompt forwarded", func() bool {
			_, prompts := disp.snapshot()
			return len(prompts) == 1
		})
		if selector.numCalls() != 0 {
			t.Fatal("500 must not submit")
		}
	})
	t.Run("timeout", func(t *testing.T) {
		slack := &slackFake{}
		srv := newFakeServer(t, slack)
		th := newMemThreads()
		_ = th.Put(context.Background(), "sess-4", "C1", "333.444", "")
		disp := &fakeDispatch{}
		selector := &fakeSelector{}
		llm := newIntentLLM(t, "")
		llm.mu.Lock()
		llm.hang = true
		llm.mu.Unlock()
		l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", disp, th, &fakeTokens{}, "U1", func(c *Config) {
			c.LLMEndpoint = llm.srvURL
			c.LLMModel = "m"
			c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
			c.DraftSelector = selector
			c.LLMClient = &http.Client{Timeout: 50 * time.Millisecond}
		})
		driveThreadReply(t, l, disp, selector, "submit them")
		waitFor(t, "prompt forwarded", func() bool {
			_, prompts := disp.snapshot()
			return len(prompts) == 1
		})
	})
	t.Run("malformed envelope", func(t *testing.T) {
		slack := &slackFake{}
		srv := newFakeServer(t, slack)
		th := newMemThreads()
		_ = th.Put(context.Background(), "sess-3", "C1", "333.444", "")
		disp := &fakeDispatch{}
		selector := &fakeSelector{}
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "<html>not json</html>")
		}))
		t.Cleanup(ts.Close)
		l := newIntentListener(t, srv.URL, &fakeDraftReader{drafts: threeDrafts()}, selector, ts.URL, "m", disp, th)
		driveThreadReply(t, l, disp, selector, "submit them")
		waitFor(t, "prompt forwarded", func() bool {
			_, prompts := disp.snapshot()
			return len(prompts) == 1
		})
	})
	t.Run("registry error", func(t *testing.T) {
		slack := &slackFake{}
		srv := newFakeServer(t, slack)
		th := newMemThreads()
		_ = th.Put(context.Background(), "sess-2", "C1", "333.444", "")
		disp := &fakeDispatch{}
		selector := &fakeSelector{}
		llm := newIntentLLM(t, `{"intent":"submit_drafts","indices":[0],"mode":"none"}`)
		l := newIntentListener(t, srv.URL, &fakeDraftReader{err: context.DeadlineExceeded}, selector, llm.srvURL, "m", disp, th)
		driveThreadReply(t, l, disp, selector, "submit them")
		waitFor(t, "prompt forwarded", func() bool {
			_, prompts := disp.snapshot()
			return len(prompts) == 1
		})
		if llm.numCalls() != 0 {
			t.Fatal("registry failure must skip the classifier")
		}
	})
}

// TestIntentNoDraftsForwards: a thread whose session has no drafts never
// classifies and forwards as today.
func TestIntentNoDraftsForwards(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-1", "C1", "333.444", "")
	disp := &fakeDispatch{}
	selector := &fakeSelector{}
	llm := newIntentLLM(t, `{"intent":"submit_drafts","indices":[0],"mode":"none"}`)
	reader := &fakeDraftReader{}
	l := newIntentListener(t, srv.URL, reader, selector, llm.srvURL, "m", disp, th)
	driveThreadReply(t, l, disp, selector, "submit the drafts please")
	waitFor(t, "prompt forwarded", func() bool {
		_, prompts := disp.snapshot()
		return len(prompts) == 1
	})
	if reader.numCalls() == 0 {
		t.Fatal("the draft registry should have been consulted")
	}
	if llm.numCalls() != 0 {
		t.Fatal("no drafts: classifier must not run")
	}
}

// TestIntentDisabledWithoutConfig: no endpoint (or endpoint without model)
// leaves forwardThreadReply untouched: no classifier calls, no registry
// lookups, and the prompt still forwards.
func TestIntentDisabledWithoutConfig(t *testing.T) {
	for _, tc := range []struct{ name, endpoint, model string }{
		{"no endpoint", "", "m"},
		{"endpoint without model", "", "  "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			th := newMemThreads()
			_ = th.Put(context.Background(), "sess-0", "C1", "333.444", "")
			disp := &fakeDispatch{}
			selector := &fakeSelector{}
			llm := newIntentLLM(t, `{"intent":"submit_drafts","indices":[0],"mode":"solve"}`)
			reader := &fakeDraftReader{drafts: threeDrafts()}
			l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", disp, th, &fakeTokens{}, "U1", func(c *Config) {
				c.LLMEndpoint = tc.endpoint
				c.LLMModel = tc.model
				c.DraftRegistry = reader
				c.DraftSelector = selector
			})
			driveThreadReply(t, l, disp, selector, "submit the drafts please")
			waitFor(t, "prompt forwarded", func() bool {
				_, prompts := disp.snapshot()
				return len(prompts) == 1
			})
			if llm.numCalls() != 0 {
				t.Fatal("disabled router must issue no classifier calls")
			}
			if selector.numCalls() != 0 {
				t.Fatal("disabled router must not submit")
			}
		})
	}
}

// TestIntentTokenNeverLogged: classifier decisions and failures log the
// intent + indices but never the bearer token.
func TestIntentTokenNeverLogged(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-t", "C1", "333.444", "")
	disp := &fakeDispatch{}
	selector := &fakeSelector{}
	llm := newIntentLLM(t, `{"intent":"chat","indices":[],"mode":"none"}`)
	var logMu sync.Mutex
	var logBuf bytes.Buffer
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", disp, th, &fakeTokens{}, "U1", func(c *Config) {
		c.LLMEndpoint = llm.srvURL
		c.LLMModel = "m"
		c.LLMToken = "sk-super-secret-token"
		c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
		c.DraftSelector = selector
		c.Logf = func(format string, args ...any) {
			logMu.Lock()
			defer logMu.Unlock()
			logBuf.WriteString(strings.TrimSpace(fmt.Sprintf(format, args...)) + "\n")
		}
	})
	driveThreadReply(t, l, disp, selector, "submit them all")
	waitFor(t, "classifier trace logged", func() bool {
		logMu.Lock()
		defer logMu.Unlock()
		return strings.Contains(logBuf.String(), "intent=chat")
	})
	if llm.auth() != "Bearer sk-super-secret-token" {
		t.Errorf("Authorization header = %q", llm.auth())
	}
	if strings.Contains(logBuf.String(), "sk-super-secret-token") {
		t.Fatalf("LLM token leaked into log output: %q", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), "intent classifier for session sess-t: intent=chat") {
		t.Errorf("expected the classifier decision trace, got %q", logBuf.String())
	}
}

func (f *intentLLM) auth() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.authSeen
}

// TestParseIntentDecisionNullIndexRejected: a JSON null index is rejected
// instead of silently aliasing draft 0 (json.Unmarshal into a plain int is
// a no-op for null); valid indices including 0 still pass (issue #595
// review).
func TestParseIntentDecisionNullIndexRejected(t *testing.T) {
	t.Parallel()
	if _, ok := parseIntentDecision([]byte(`{"intent":"submit_drafts","indices":[null],"mode":"solve"}`), 3); ok {
		t.Fatal("a null index must be rejected, not aliased to draft 0")
	}
	if _, ok := parseIntentDecision([]byte(`{"intent":"submit_drafts","indices":[0,null,2],"mode":"none"}`), 3); ok {
		t.Fatal("a null among valid indices must be rejected")
	}
	d, ok := parseIntentDecision([]byte(`{"intent":"submit_drafts","indices":[0,2],"mode":"none"}`), 3)
	if !ok || len(d.indices) != 2 || d.indices[0] != 0 || d.indices[1] != 2 {
		t.Fatalf("valid decision = %+v ok=%v", d, ok)
	}
}

// TestIntentConfirmationUsesOriginatingThread: the confirmation posts into
// the originating message's thread even when the session key is re-rooted
// in the thread store mid-submission (issue #595 review): the router uses
// the event's channel/threadTS, not a second key lookup.
func TestIntentConfirmationUsesOriginatingThread(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-r", "C1", "333.444", "")
	disp := &fakeDispatch{}
	selector := &fakeSelector{
		subs: []hub.PlannerDraftSubmission{
			{Title: "Fix widget race", IssueNumber: 1, HTMLURL: "https://github.com/o/r/issues/1"},
		},
	}
	selector.onSubmit = func() { _ = th.Put(context.Background(), "sess-r", "C2", "999.999", "") }
	llm := newIntentLLM(t, `{"intent":"submit_drafts","indices":[0],"mode":"none"}`)
	l := newIntentListener(t, srv.URL, &fakeDraftReader{drafts: threeDrafts()}, selector, llm.srvURL, "m", disp, th)
	driveThreadReply(t, l, disp, selector, "submit the drafts")
	waitFor(t, "confirmation in the originating thread", func() bool {
		for _, p := range slack.snapshot() {
			if p.Channel == "C1" && p.ThreadTS == "333.444" && strings.Contains(p.Text, "✓ submitted 1 draft(s)") {
				return true
			}
		}
		return false
	})
	for _, p := range slack.snapshot() {
		if p.Channel == "C2" || p.ThreadTS == "999.999" {
			t.Fatalf("confirmation must not follow the re-rooted key: %+v", p)
		}
	}
}

// TestIntentConfirmationSurfacesPerDraftVerdicts: the natural-language
// confirmation mirrors runSubmit's per-draft suffixes — including the
// queued-solve label failure warning — so a "file them and queue them"
// reply never reports plain success for an issue that missed the
// queued-solve queue (issue #595 review, mirrors the #594 verdicts).
func TestIntentConfirmationSurfacesPerDraftVerdicts(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-qv", "C1", "333.444", "")
	disp := &fakeDispatch{}
	selector := &fakeSelector{subs: []hub.PlannerDraftSubmission{
		{Title: "Fix widget race", IssueNumber: 1, HTMLURL: "https://github.com/o/r/issues/1", Queued: true},
		{Title: "Bump CI Go version", IssueNumber: 2, HTMLURL: "https://github.com/o/r/issues/2", QueueLabelFailed: true},
	}}
	llm := newIntentLLM(t, `{"intent":"submit_drafts","indices":[0,1],"mode":"queue"}`)
	l := newIntentListener(t, srv.URL, &fakeDraftReader{drafts: threeDrafts()}, selector, llm.srvURL, "m", disp, th)
	driveThreadReply(t, l, disp, selector, "file them and queue them")
	waitFor(t, "confirmation with per-draft verdicts", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS != "333.444" || !strings.Contains(p.Text, "\u2713 submitted 2 draft(s)") {
				continue
			}
			return strings.Contains(p.Text, "#1 Fix widget race \u00b7 queued") &&
				strings.Contains(p.Text, "queued-solve label failed") &&
				strings.Contains(p.Text, "not queued")
		}
		return false
	})
}

// TestIntentMalformedEndpointDegradesRoutingOnly: a malformed LLMEndpoint
// disables just the submit-intent routing (with a warning log) and the
// listener still constructs — one bad endpoint typo must not silence the
// whole Slack surface (issue #595 review).
func TestIntentMalformedEndpointDegradesRoutingOnly(t *testing.T) {
	var mu sync.Mutex
	var logBuf bytes.Buffer
	srv := newFakeServer(t, &slackFake{})
	th := newMemThreads()
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, th, &fakeTokens{}, "U1", func(c *Config) {
		c.LLMEndpoint = "not a url"
		c.LLMModel = "m"
		c.Logf = func(format string, args ...any) {
			mu.Lock()
			defer mu.Unlock()
			logBuf.WriteString(fmt.Sprintf(format, args...) + "\n")
		}
	})
	if l.llmURL != "" || l.llmModel != "" {
		t.Fatalf("routing should be disabled, got llmURL=%q llmModel=%q", l.llmURL, l.llmModel)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(logBuf.String(), "submit-intent routing disabled") {
		t.Errorf("missing degradation warning log: %q", logBuf.String())
	}
}
