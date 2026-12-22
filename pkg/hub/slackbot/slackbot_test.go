package slackbot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------------------------------------------------------------------------
// fakes
// ---------------------------------------------------------------------------

type promptCall struct{ id, prompt string }

type fakeDispatch struct {
	mu          sync.Mutex
	creates     []hub.DispatchCreateRequest
	prompts     []promptCall
	resumes     []string
	closes      []string
	createErr   error
	createNil   bool    // return (nil, nil): the defensive no-metadata path
	promptErrs  []error // consumed in order; the last entry repeats
	resumeErrs  []error // consumed in order; the last entry repeats
	closeErrs   []error // consumed in order; the last entry repeats
	pauses      []string
	pauseErrs   []error // consumed in order; the last entry repeats
	nextSession string
}

func (f *fakeDispatch) CreateSession(_ context.Context, req hub.DispatchCreateRequest) (*sessions.Metadata, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates = append(f.creates, req)
	if f.createErr != nil {
		return nil, f.createErr
	}
	if f.createNil {
		return nil, nil
	}
	id := f.nextSession
	if id == "" {
		id = "sess-42"
	}
	return &sessions.Metadata{SessionID: id}, nil
}

func (f *fakeDispatch) PromptSession(_ context.Context, id, prompt string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prompts = append(f.prompts, promptCall{id, prompt})
	if len(f.promptErrs) == 0 {
		return nil
	}
	err := f.promptErrs[0]
	if len(f.promptErrs) > 1 {
		f.promptErrs = f.promptErrs[1:]
	}
	return err
}

func (f *fakeDispatch) ResumeSession(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumes = append(f.resumes, id)
	if len(f.resumeErrs) == 0 {
		return nil
	}
	err := f.resumeErrs[0]
	if len(f.resumeErrs) > 1 {
		f.resumeErrs = f.resumeErrs[1:]
	}
	return err
}

func (f *fakeDispatch) CloseSession(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes = append(f.closes, id)
	if len(f.closeErrs) == 0 {
		return nil
	}
	err := f.closeErrs[0]
	if len(f.closeErrs) > 1 {
		f.closeErrs = f.closeErrs[1:]
	}
	return err
}

func (f *fakeDispatch) PauseSession(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pauses = append(f.pauses, id)
	if len(f.pauseErrs) == 0 {
		return nil
	}
	err := f.pauseErrs[0]
	if len(f.pauseErrs) > 1 {
		f.pauseErrs = f.pauseErrs[1:]
	}
	return err
}

func (f *fakeDispatch) snapshot() ([]hub.DispatchCreateRequest, []promptCall) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]hub.DispatchCreateRequest(nil), f.creates...), append([]promptCall(nil), f.prompts...)
}

func (f *fakeDispatch) closedSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.closes...)
}

func (f *fakeDispatch) pausedSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.pauses...)
}

type fakeTokens struct {
	token string
	err   error
}

func (f *fakeTokens) Token(context.Context) (string, error) { return f.token, f.err }

// memThreads is a test ThreadStore (same shape the real stores implement).
type memThreads struct {
	mu    sync.Mutex
	order []string             // first-insertion order (oldest first); re-Put does not reorder
	m     map[string][3]string // key -> (channel, threadTS, createdBy)
}

func newMemThreads() *memThreads { return &memThreads{m: map[string][3]string{}} }

func (s *memThreads) Put(_ context.Context, key, channel, threadTS, createdBy string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[key]; !ok {
		s.order = append(s.order, key)
	}
	s.m[key] = [3]string{channel, threadTS, createdBy}
	return nil
}

func (s *memThreads) Lookup(_ context.Context, key string) (string, string, string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[key]
	return e[0], e[1], e[2], ok, nil
}

func (s *memThreads) LookupByThread(_ context.Context, channel, threadTS string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Mirror the real stores (issue #553): the least "#"-containing key
	// wins, lexicographic smallest within each class.
	var best string
	bestPref, found := 0, false
	for k, e := range s.m {
		if e[0] != channel || e[1] != threadTS {
			continue
		}
		pref := 1
		if !strings.Contains(k, "#") {
			pref = 0
		}
		if !found || pref < bestPref || (pref == bestPref && k < best) {
			best, bestPref, found = k, pref, true
		}
	}
	if !found {
		return "", false, nil
	}
	return best, true, nil
}

// LookupAllByThread returns every key mapped to the thread newest-first
// (reverse insertion order: the fake's Put order stands in for updated_at).
func (s *memThreads) LookupAllByThread(_ context.Context, channel, threadTS string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for i := len(s.order) - 1; i >= 0; i-- {
		k := s.order[i]
		if e, ok := s.m[k]; ok && e[0] == channel && e[1] == threadTS {
			keys = append(keys, k)
		}
	}
	return keys, nil
}

func (s *memThreads) get(key string) ([3]string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[key]
	return e, ok
}

// chatPost is one recorded chat.postMessage payload.
type chatPost struct {
	Channel     string `json:"channel"`
	ThreadTS    string `json:"thread_ts"`
	Text        string `json:"text"`
	UnfurlLinks *bool  `json:"unfurl_links"`
	UnfurlMedia *bool  `json:"unfurl_media"`
}

type slackFake struct {
	mu    sync.Mutex
	posts []chatPost
	ephem []string
	fail  bool // serve chat.postMessage failures (e.g. invalid bot token)
}

func (s *slackFake) record(p chatPost) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.posts = append(s.posts, p)
}

func (s *slackFake) snapshot() []chatPost {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]chatPost(nil), s.posts...)
}

// newFakeServer serves the Slack Web API seams (chat.postMessage) plus the
// slash-command response_url sink.
func newFakeServer(t *testing.T, slack *slackFake) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/chat.postMessage", func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer xoxb-test" {
			t.Errorf("chat.postMessage auth = %q", got)
		}
		var p chatPost
		_ = json.NewDecoder(r.Body).Decode(&p)
		// Every slackbot post must disable link unfurling (issue #540).
		if p.UnfurlLinks == nil || *p.UnfurlLinks {
			t.Errorf("chat.postMessage unfurl_links = %v, want false", p.UnfurlLinks)
		}
		if p.UnfurlMedia == nil || *p.UnfurlMedia {
			t.Errorf("chat.postMessage unfurl_media = %v, want false", p.UnfurlMedia)
		}
		if slack.fail {
			_, _ = w.Write([]byte(`{"ok":false,"error":"invalid_token"}`))
			return
		}
		slack.record(p)
		_, _ = fmt.Fprintf(w, `{"ok":true,"channel":"%s","ts":"111.222"}`, p.Channel)
	})
	mux.HandleFunc("/ephemeral", func(w http.ResponseWriter, r *http.Request) {
		var p struct {
			Text string `json:"text"`
		}
		_ = json.NewDecoder(r.Body).Decode(&p)
		slack.mu.Lock()
		slack.ephem = append(slack.ephem, p.Text)
		slack.mu.Unlock()
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts
}

type ghComment struct {
	Repo string
	Num  int
	Body string
}

type ghIssue struct {
	Repo  string
	Num   int
	Title string
	Body  string
}

type githubFake struct {
	mu        sync.Mutex
	comments  []ghComment
	issues    []ghIssue
	errStatus int    // non-zero: serve every request with this status
	errBody   string // error body for errStatus responses
}

func (g *githubFake) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if g.errStatus != 0 {
			w.WriteHeader(g.errStatus)
			_, _ = w.Write([]byte(g.errBody))
			return
		}
		// Expected paths: /repos/<owner>/<name>/issues/<n>/comments and
		// /repos/<owner>/<name>/issues (issue create).
		segs := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		switch {
		case len(segs) == 6 && segs[0] == "repos" && segs[3] == "issues" && segs[5] == "comments":
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			n, err := strconv.Atoi(segs[4])
			if err != nil {
				t.Errorf("non-numeric issue number in %q", r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			g.mu.Lock()
			g.comments = append(g.comments, ghComment{Repo: segs[1] + "/" + segs[2], Num: n, Body: body.Body})
			g.mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"html_url":"https://github.com/%s/%s/issues/%s#issuecomment-1"}`, segs[1], segs[2], segs[4])
		case len(segs) == 4 && segs[0] == "repos" && segs[3] == "issues":
			var body struct {
				Title string `json:"title"`
				Body  string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			g.mu.Lock()
			g.issues = append(g.issues, ghIssue{Repo: segs[1] + "/" + segs[2], Num: 1, Title: body.Title, Body: body.Body})
			g.mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"html_url":"https://github.com/%s/%s/issues/1"}`, segs[1], segs[2])
		default:
			t.Errorf("unexpected github path %q", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
}

func (g *githubFake) snapshot() []ghComment {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]ghComment(nil), g.comments...)
}

func (g *githubFake) snapshotIssues() []ghIssue {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]ghIssue(nil), g.issues...)
}

// newTestListener wires a Listener against the fakes with short wait budgets.
func newTestListener(t *testing.T, slackURL, ghURL string, d Dispatcher, th notify.ThreadStore, tokens TokenProvider, allowed string) *Listener {
	t.Helper()
	return newTestListenerCfg(t, slackURL, ghURL, d, th, tokens, allowed, nil)
}

// newTestListenerCfg is newTestListener with a hook for extra Config fields
// (user map, repo-scope authorizer, session-repo seam) used by the
// issue-#584 authz tests.
func newTestListenerCfg(t *testing.T, slackURL, ghURL string, d Dispatcher, th notify.ThreadStore, tokens TokenProvider, allowed string, extra func(*Config)) *Listener {
	t.Helper()
	cfg := Config{
		AppToken:            "xapp-test",
		BotToken:            "xoxb-test",
		Channel:             "C1",
		AllowedUsers:        allowed,
		PublicURL:           "https://hub.example.com",
		SlackAPIBaseURL:     slackURL + "/api/",
		GitHubAPIBaseURL:    ghURL,
		Threads:             th,
		Dispatch:            d,
		Tokens:              tokens,
		PromptRetryInterval: 5 * time.Millisecond,
		PromptWaitTimeout:   500 * time.Millisecond,
		Logf:                func(string, ...any) {},
	}
	if extra != nil {
		extra(&cfg)
	}
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if l == nil {
		t.Fatal("New returned nil listener for an enabled config")
	}
	return l
}

// drive feeds one envelope through the listener synchronously and collects
// the ack bodies.
func drive(t *testing.T, l *Listener, envType, envelopeID string, payload any) []map[string]any {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"type": envType, "envelope_id": envelopeID, "payload": payload})
	if err != nil {
		t.Fatal(err)
	}
	var acks []map[string]any
	l.handleEnvelope(context.Background(), raw, func(v any) {
		m, _ := json.Marshal(v)
		var out map[string]any
		_ = json.Unmarshal(m, &out)
		acks = append(acks, out)
	})
	return acks
}

// ackEphemeral returns the "payload" object of a slash-command ack (Socket
// Mode acks must nest response_type/text under "payload"; nil when absent —
// e.g. on a redelivery ack, which carries only envelope_id).
func ackEphemeral(ack map[string]any) map[string]any {
	p, _ := ack["payload"].(map[string]any)
	return p
}

func slashPayloadFor(userID, command, text, threadTS string) map[string]any {
	p := map[string]any{
		"user_id":      userID,
		"command":      command,
		"text":         text,
		"channel_id":   "C1",
		"response_url": "http://unused.invalid/ephemeral",
	}
	if threadTS != "" {
		p["thread_ts"] = threadTS
	}
	return p
}

// eventsAPI wraps a message event into the nested payload shape Socket
// Mode actually delivers: envelope type "events_api" carries the event
// under payload.event ({"type":"event_callback","event":{...}}). Slack
// always stamps the event's own "type" discriminator ("message" for
// messages; the issue #656 dispatch routes on it), so the helper injects
// it into the wire shape.
func eventsAPI(ev messageEvent) map[string]any {
	raw, _ := json.Marshal(ev)
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		out = map[string]any{}
	}
	out["type"] = "message"
	return map[string]any{"type": "event_callback", "event": out}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// activation
// ---------------------------------------------------------------------------

func TestNewDisabledWithoutAppTokenOrChannel(t *testing.T) {
	d := &fakeDispatch{}
	for name, cfg := range map[string]Config{
		"no app token":      {Channel: "C1", Dispatch: d},
		"no channel":        {AppToken: "xapp-test", Dispatch: d},
		"empty everything":  {},
		"whitespace tokens": {AppToken: "  ", Channel: "  ", Dispatch: d},
	} {
		t.Run(name, func(t *testing.T) {
			l, err := New(cfg)
			if err != nil || l != nil {
				t.Fatalf("New = (%v, %v), want (nil, nil) (inert)", l, err)
			}
		})
	}
}

func TestNewRequiresDispatch(t *testing.T) {
	if _, err := New(Config{AppToken: "xapp-test", Channel: "C1"}); err == nil {
		t.Fatal("New accepted a config without Dispatch")
	}
}

func TestNewRejectsBadBaseURLs(t *testing.T) {
	d := &fakeDispatch{}
	if _, err := New(Config{AppToken: "xapp-test", Channel: "C1", Dispatch: d, SlackAPIBaseURL: "not-a-url"}); err == nil {
		t.Fatal("New accepted a bad SlackAPIBaseURL")
	}
	if _, err := New(Config{AppToken: "xapp-test", Channel: "C1", Dispatch: d, GitHubAPIBaseURL: "ftp://x"}); err == nil {
		t.Fatal("New accepted a bad GitHubAPIBaseURL")
	}
}

// TestDisabledListenerHasNoTraffic pins the inert default asserted in the
// issue's verification list: without SLACK_APP_TOKEN / SLACK_ALLOWED_USERS
// there is no listener at all (New returns nil), so no goroutine exists and
// no outbound traffic can be produced.
func TestDisabledListenerHasNoTraffic(t *testing.T) {
	var hits int
	var mu sync.Mutex
	block := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
	})
	ts := httptest.NewServer(block)
	defer ts.Close()
	l, err := New(Config{HTTPClient: ts.Client()}) // disabled: no app token
	if err != nil || l != nil {
		t.Fatalf("New = (%v, %v), want (nil, nil)", l, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits != 0 {
		t.Fatalf("outbound hits = %d, want 0", hits)
	}
}

// ---------------------------------------------------------------------------
// allowlist (fail-closed)
// ---------------------------------------------------------------------------

func TestAllowlistRejection(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	for _, tc := range []struct {
		name    string
		allowed string
		user    string
	}{
		{"empty allowlist", "", "U1"},
		{"non-allowlisted user", "U1,U2", "U3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &fakeDispatch{}
			th := newMemThreads()
			l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, tc.allowed)
			acks := drive(t, l, "slash_commands", "e-"+tc.name, slashPayloadFor(tc.user, "/plan", "o/r do it", ""))
			if len(acks) != 1 || ackEphemeral(acks[0])["text"] != "not authorized" {
				t.Fatalf("acks = %v, want a single 'not authorized' ephemeral ack nested under payload", acks)
			}
			creates, prompts := d.snapshot()
			if len(creates) != 0 || len(prompts) != 0 {
				t.Fatalf("dispatch fired: creates=%v prompts=%v", creates, prompts)
			}
			if got := slack.snapshot(); len(got) != 0 {
				t.Fatalf("unexpected chat posts: %v", got)
			}
		})
	}
}

func TestBotMessagesIgnored(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{}
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U1")
	acks := drive(t, l, "events_api", "e-bot", eventsAPI(messageEvent{
		BotID: "B1", User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "self talk",
	}))
	if len(acks) != 1 {
		t.Fatalf("bot message was not acked: %v", acks)
	}
	time.Sleep(100 * time.Millisecond)
	if _, prompts := d.snapshot(); len(prompts) != 0 {
		t.Fatalf("bot message produced prompts: %v", prompts)
	}
	if got := slack.snapshot(); len(got) != 0 {
		t.Fatalf("bot message produced posts: %v", got)
	}
}

// ---------------------------------------------------------------------------
// /plan happy path
// ---------------------------------------------------------------------------

func TestPlanHappyPath(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-42"}
	th := newMemThreads()
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U1")

	payload := slashPayloadFor("U1", "/plan", "o/r fix the flaky test", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	acks := drive(t, l, "slash_commands", "e-plan-1", payload)
	// The ack is synchronous (Slack's <3s deadline): it must already be on
	// the wire before the async work runs, and the ephemeral response must
	// be nested under "payload" or Slack ignores it.
	if len(acks) != 1 || ackEphemeral(acks[0])["response_type"] != "ephemeral" {
		t.Fatalf("acks = %v, want an immediate ephemeral ack nested under payload", acks)
	}

	waitFor(t, "planner session creation", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	creates, _ := d.snapshot()
	if creates[0].Repo != "o/r" || creates[0].Kind != "planner" {
		t.Fatalf("create = %+v, want repo o/r kind planner", creates[0])
	}
	// Issue #664: the stored session name keeps the "Slack /plan" token
	// (the origin guards and the hub UI key on it); only the rendered root
	// header changes.
	if creates[0].Name != "Slack /plan: fix the flaky test" {
		t.Fatalf("create name = %q, want the stored session name unchanged", creates[0].Name)
	}
	if creates[0].Origin != hub.DispatchOriginSlack {
		t.Fatalf("create origin = %q, want %q — the notifier's deterministic origin-skip marker", creates[0].Origin, hub.DispatchOriginSlack)
	}
	waitFor(t, "initial prompt dispatch", func() bool {
		_, p := d.snapshot()
		return len(p) == 1
	})
	_, prompts := d.snapshot()
	if prompts[0].id != "sess-42" || prompts[0].prompt != "fix the flaky test" {
		t.Fatalf("prompt = %+v", prompts[0])
	}
	waitFor(t, "thread mapping record", func() bool {
		_, ok := th.get("sess-42")
		return ok
	})
	entry, _ := th.get("sess-42")
	if entry != [3]string{"C1", "111.222", "U1"} {
		t.Fatalf("thread mapping = %v, want (C1, 111.222, creator U1)", entry)
	}
	waitFor(t, "in-thread link reply", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "111.222" && strings.HasPrefix(p.Text, "Session: ") && strings.Contains(p.Text, "hub.example.com/#s/sess-42") {
				return true
			}
		}
		return false
	})
	posts := slack.snapshot()
	if posts[0].ThreadTS != "" {
		t.Fatalf("root post carries a thread_ts: %v", posts)
	}
	// Issue #664: the root posts the shared "*Issue Planning* — <prompt> —
	// <repo>" header (same render as the tracker's chat.update refresh).
	if want := "*Issue Planning* \u2014 fix the flaky test \u2014 o/r"; posts[0].Text != want {
		t.Fatalf("root post text = %q, want %q", posts[0].Text, want)
	}
}

// TestPlanLongPromptHeaderMatchesStoredName pins the cap reconciliation
// from the issue #664 review: slackbot renders the root header from the
// same one-line, SlackPlanPromptCap-capped prompt line it stores in the
// session name, so the root-summary tracker — which can only re-derive the
// prompt from the stored name — re-renders the exact header on its first
// chat.update instead of visibly rewriting the root for long prompts.
func TestPlanLongPromptHeaderMatchesStoredName(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-42"}
	th := newMemThreads()
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{token: "ghs"}, "U1")

	prompt := strings.Repeat("fix the flaky test ", 15) // 285 runes > the cap
	payload := slashPayloadFor("U1", "/plan", "o/r "+prompt, "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-plan-long", payload)

	waitFor(t, "planner session creation", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1
	})
	creates, _ := d.snapshot()
	promptLine := oneLine(prompt, notify.SlackPlanPromptCap)
	if want := "Slack /plan: " + promptLine; creates[0].Name != want {
		t.Fatalf("create name = %q, want %q", creates[0].Name, want)
	}
	posts := slack.snapshot()
	if len(posts) == 0 {
		t.Fatal("no root post")
	}
	// The posted header must be renderable from the stored name's prompt
	// line alone: re-deriving the prompt via the tracker's parse (strip
	// "Slack /plan: ") must yield byte-identical text.
	if want := notify.SlackPlanRootHeader(strings.TrimSpace(strings.TrimPrefix(creates[0].Name, "Slack /plan: ")), "o/r"); posts[0].Text != want {
		t.Fatalf("root post text = %q, want %q — the header must equal the tracker's re-render from the stored name", posts[0].Text, want)
	}
}

func TestPlanWaitsForDaemonThenPrompts(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	// 409 twice (daemon not live yet), then success.
	d := &fakeDispatch{promptErrs: []error{
		&hub.DispatchError{Status: http.StatusConflict, Message: "session is not active"},
		&hub.DispatchError{Status: http.StatusConflict, Message: "session is not active"},
	}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	// Widen the daemon-wait window so a loaded CI machine cannot burn the
	// whole 500ms budget between the first prompt and the retry.
	l.waitTimeout = 10 * time.Second
	drive(t, l, "slash_commands", "e-plan-2", slashPayloadFor("U1", "/plan", "o/r go", ""))
	waitFor(t, "prompt retries until the daemon is live", func() bool {
		_, p := d.snapshot()
		return len(p) >= 3
	})
}

// TestPlanRetriesThrough502DuringDaemonStartup covers the pod-startup
// window where the endpoint resolves but pi-sessiond has not bound its
// port yet: the hub answers 502, and the wait loop must retry like 409.
func TestPlanRetriesThrough502DuringDaemonStartup(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{promptErrs: []error{
		&hub.DispatchError{Status: http.StatusBadGateway, Message: "daemon unreachable"},
	}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	l.waitTimeout = 10 * time.Second
	drive(t, l, "slash_commands", "e-plan-502", slashPayloadFor("U1", "/plan", "o/r go", ""))
	waitFor(t, "prompt retries through 502 until the daemon is live", func() bool {
		_, p := d.snapshot()
		return len(p) >= 2
	})
}

// TestPlanRetriesThrough503DuringDaemonStartup covers the
// "prompting is unavailable on this replica" 503, which must be absorbed
// the same way as 409/502.
func TestPlanRetriesThrough503DuringDaemonStartup(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{promptErrs: []error{
		&hub.DispatchError{Status: http.StatusServiceUnavailable, Message: "no spawner is wired"},
	}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	l.waitTimeout = 10 * time.Second
	drive(t, l, "slash_commands", "e-plan-503", slashPayloadFor("U1", "/plan", "o/r go", ""))
	waitFor(t, "prompt retries through 503 until the daemon is live", func() bool {
		_, p := d.snapshot()
		return len(p) >= 2
	})
}

// TestPlanPromptNonRetryableStatusReturnsImmediately pins that only
// 409/502/503 retry: any other dispatch status (e.g. 404) fails on the
// first attempt without burning the wait window.
func TestPlanPromptNonRetryableStatusReturnsImmediately(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{promptErrs: []error{
		&hub.DispatchError{Status: http.StatusNotFound, Message: "session not found"},
	}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	// A long wait window proves the loop is not spinning on a 404.
	l.waitTimeout = 10 * time.Second
	drive(t, l, "slash_commands", "e-plan-404", slashPayloadFor("U1", "/plan", "o/r go", ""))
	waitFor(t, "in-thread failure note for non-retryable status", func() bool {
		for _, p := range slack.snapshot() {
			if strings.Contains(p.Text, "initial prompt failed") && p.ThreadTS == "111.222" {
				return true
			}
		}
		return false
	})
	_, p := d.snapshot()
	if len(p) != 1 {
		t.Fatalf("prompt calls = %d, want 1 (no retries on 404)", len(p))
	}
}

// TestPlanPromptTerminal409FailsFast pins that a daemon-answered 409 (the
// daemon's own paused/closed guard, passed through by the hub with the
// daemon_answered code) and a hub paused/closed 409 (session_inactive code)
// are NOT retried: the request reached the daemon (a retry could duplicate
// a delivered turn) or the session will not become active on its own, so
// the loop must fail on the first attempt instead of burning the 2-minute
// wait window.
func TestPlanPromptTerminal409FailsFast(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"daemon answered paused", &hub.DispatchError{Status: http.StatusConflict, Code: hub.DispatchCodeDaemonAnswered, Message: "daemon returned status 409"}},
		{"session paused", &hub.DispatchError{Status: http.StatusConflict, Code: hub.DispatchCodeSessionInactive, Message: "session is paused; resume it before prompting"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			d := &fakeDispatch{promptErrs: []error{tc.err}}
			l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
			// A long wait window proves the loop is not spinning on a terminal 409.
			l.waitTimeout = 10 * time.Second
			drive(t, l, "slash_commands", "e-plan-terminal-409-"+tc.name[:6], slashPayloadFor("U1", "/plan", "o/r go", ""))
			waitFor(t, "in-thread failure note for terminal 409", func() bool {
				for _, p := range slack.snapshot() {
					if strings.Contains(p.Text, "initial prompt failed") && p.ThreadTS == "111.222" {
						return true
					}
				}
				return false
			})
			_, p := d.snapshot()
			if len(p) != 1 {
				t.Fatalf("prompt calls = %d, want 1 (no retries on terminal 409)", len(p))
			}
		})
	}
}

// TestPlanPromptAckTimeoutFailsFast pins that the daemon's post-delivery
// pi-ack timeout (504, passed through with the daemon_answered code) is not
// retried: pi may already be executing the prompt, so a retry risks a
// duplicated user turn.
func TestPlanPromptAckTimeoutFailsFast(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{promptErrs: []error{&hub.DispatchError{Status: http.StatusGatewayTimeout, Code: hub.DispatchCodeDaemonAnswered, Message: "daemon returned status 504"}}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	l.waitTimeout = 10 * time.Second
	drive(t, l, "slash_commands", "e-plan-504", slashPayloadFor("U1", "/plan", "o/r go", ""))
	waitFor(t, "in-thread failure note for 504", func() bool {
		for _, p := range slack.snapshot() {
			if strings.Contains(p.Text, "initial prompt failed") && p.ThreadTS == "111.222" {
				return true
			}
		}
		return false
	})
	_, p := d.snapshot()
	if len(p) != 1 {
		t.Fatalf("prompt calls = %d, want 1 (no retries on daemon 504 ack timeout)", len(p))
	}
}

// TestPlanRecordsThreadBeforeDaemonWait pins the TOCTOU fix: the
// session -> root mapping must be recorded before the daemon wait, so a
// notified event for the fresh session in that window can never Lookup-miss,
// post its own root, and overwrite the mapping with an orphaned thread.
func TestPlanRecordsThreadBeforeDaemonWait(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{nextSession: "sess-early", promptErrs: []error{
		&hub.DispatchError{Status: http.StatusConflict, Message: "session is not active"},
	}}
	th := newMemThreads()
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	// Keep the daemon wait open long enough to observe the mapping landing
	// while the wait is still in flight.
	l.waitTimeout = 10 * time.Second
	drive(t, l, "slash_commands", "e-plan-early", slashPayloadFor("U1", "/plan", "o/r go", ""))
	waitFor(t, "thread mapping during daemon wait", func() bool {
		_, ok := th.get("sess-early")
		return ok
	})
	entry, _ := th.get("sess-early")
	if entry != [3]string{"C1", "111.222", "U1"} {
		t.Fatalf("thread mapping = %v, want (C1, 111.222, creator U1)", entry)
	}
	// The in-thread outcome reply can only land after the daemon wait ends
	// (10s away), so its absence proves the mapping preceded the wait.
	time.Sleep(200 * time.Millisecond)
	for _, p := range slack.snapshot() {
		if p.ThreadTS == "111.222" {
			t.Fatal("in-thread reply landed while the daemon wait was still in flight")
		}
	}
}

func TestPlanPromptTimeoutRepliesInThread(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{promptErrs: []error{&hub.DispatchError{Status: http.StatusConflict}}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	// Keep the wait short for this test only.
	l.waitTimeout = 20 * time.Millisecond
	l.retryEvery = 5 * time.Millisecond
	drive(t, l, "slash_commands", "e-plan-3", slashPayloadFor("U1", "/plan", "o/r go", ""))
	waitFor(t, "in-thread failure note", func() bool {
		for _, p := range slack.snapshot() {
			if strings.HasPrefix(p.Text, "Session: ") && strings.Contains(p.Text, "\n\u26a0\ufe0f initial prompt failed") && p.ThreadTS == "111.222" {
				return true
			}
		}
		return false
	})
}

func TestPlanBadUsage(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	payload := slashPayloadFor("U1", "/plan", "not-a-repo", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-plan-4", payload)
	waitFor(t, "usage error reply", func() bool {
		slack.mu.Lock()
		defer slack.mu.Unlock()
		return len(slack.ephem) == 1 && strings.Contains(slack.ephem[0], "usage: /plan")
	})
}

// ---------------------------------------------------------------------------
// /solve and /fix
// ---------------------------------------------------------------------------

func TestSolveFixExplicitTarget(t *testing.T) {
	for _, tc := range []struct{ cmd, text, wantBody string }{
		{"/solve", "o/r#42 please hurry", "/solve\nplease hurry"},
		{"/fix", "o/r#42", "/fix"},
	} {
		t.Run(tc.cmd, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			gh := &githubFake{}
			ghSrv := httptest.NewServer(gh.handler(t))
			defer ghSrv.Close()
			l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, newMemThreads(), &fakeTokens{token: "ghs_test"}, "U1")
			drive(t, l, "slash_commands", "e-"+tc.cmd, slashPayloadFor("U1", tc.cmd, tc.text, "999.111"))
			waitFor(t, "github comment", func() bool { return len(gh.snapshot()) == 1 })
			c := gh.snapshot()[0]
			want := ghComment{Repo: "o/r", Num: 42, Body: tc.wantBody}
			if c != want {
				t.Fatalf("comment = %+v, want %+v", c, want)
			}
			waitFor(t, "comment-url reply", func() bool {
				for _, p := range slack.snapshot() {
					if strings.Contains(p.Text, "github.com/o/r") && p.ThreadTS == "999.111" {
						return true
					}
				}
				return false
			})
		})
	}
}

func TestSolveBareThreadResolution(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	gh := &githubFake{}
	ghSrv := httptest.NewServer(gh.handler(t))
	defer ghSrv.Close()
	th := newMemThreads()
	_ = th.Put(context.Background(), "pr:o/r#7", "C1", "222.333", "")
	l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, th, &fakeTokens{token: "ghs_test"}, "U1")
	drive(t, l, "slash_commands", "e-bare", slashPayloadFor("U1", "/solve", "", "222.333"))
	waitFor(t, "thread-resolved github comment", func() bool { return len(gh.snapshot()) == 1 })
	c := gh.snapshot()[0]
	if c.Repo != "o/r" || c.Num != 7 || c.Body != "/solve" {
		t.Fatalf("comment = %+v", c)
	}
}

// TestSolveBareIssueThreadResolution: a bare /solve inside a solve_started
// thread (thread key "issue:<repo>#<N>") resolves through parseRepoKey's
// issue: prefix, mirroring the pr: thread behavior.
func TestSolveBareIssueThreadResolution(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	gh := &githubFake{}
	ghSrv := httptest.NewServer(gh.handler(t))
	defer ghSrv.Close()
	th := newMemThreads()
	_ = th.Put(context.Background(), "issue:o/r#7", "C1", "333.222", "")
	l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, th, &fakeTokens{token: "ghs_test"}, "U1")
	drive(t, l, "slash_commands", "e-bare-issue", slashPayloadFor("U1", "/solve", "", "333.222"))
	waitFor(t, "thread-resolved github comment", func() bool { return len(gh.snapshot()) == 1 })
	c := gh.snapshot()[0]
	if c.Repo != "o/r" || c.Num != 7 || c.Body != "/solve" {
		t.Fatalf("comment = %+v", c)
	}
}

// ---------------------------------------------------------------------------
// in-thread !solve / !fix message commands (issue #570)
// ---------------------------------------------------------------------------

// TestBangSolveExplicitTarget: a "!solve repo#N guidance" message event
// posts the same GitHub comment body as the slash path and replies with the
// comment URL in the thread.
func TestBangSolveExplicitTarget(t *testing.T) {
	for _, tc := range []struct{ cmd, text, wantBody string }{
		{"!solve", "!solve o/r#42 please hurry", "/solve\nplease hurry"},
		{"!fix", "!fix o/r#42", "/fix"},
	} {
		t.Run(tc.cmd, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			gh := &githubFake{}
			ghSrv := httptest.NewServer(gh.handler(t))
			defer ghSrv.Close()
			l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, newMemThreads(), &fakeTokens{token: "ghs_test"}, "U1")
			fields := strings.Fields(tc.text)
			drive(t, l, "events_api", "e-"+tc.cmd, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "999.111", TS: "999.112", Text: strings.Join(fields, " "),
			}))
			waitFor(t, "github comment from bang command", func() bool { return len(gh.snapshot()) == 1 })
			c := gh.snapshot()[0]
			want := ghComment{Repo: "o/r", Num: 42, Body: tc.wantBody}
			if c != want {
				t.Fatalf("comment = %+v, want %+v", c, want)
			}
			waitFor(t, "comment-url reply in thread", func() bool {
				for _, p := range slack.snapshot() {
					if strings.Contains(p.Text, "github.com/o/r") && p.ThreadTS == "999.111" {
						return true
					}
				}
				return false
			})
		})
	}
}

// TestBangSolveBareThreadResolution: a bare "!solve guidance" resolves via
// the reverse thread lookup, on both issue: and pr: keyed correlation roots
// (the shape solve/fix notifications create; Slack blocks slash commands in
// those threads, which is why the message form exists).
func TestBangSolveBareThreadResolution(t *testing.T) {
	for _, tc := range []struct{ name, key string }{
		{"issue key", "issue:o/r#7"},
		{"pr key", "pr:o/r#8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			gh := &githubFake{}
			ghSrv := httptest.NewServer(gh.handler(t))
			defer ghSrv.Close()
			th := newMemThreads()
			_ = th.Put(context.Background(), tc.key, "C1", "222.333", "")
			l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, th, &fakeTokens{token: "ghs_test"}, "U1")
			drive(t, l, "events_api", "e-bang-"+tc.key, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "222.333", TS: "222.334", Text: "!solve please hurry",
			}))
			waitFor(t, "thread-resolved github comment", func() bool { return len(gh.snapshot()) == 1 })
			c := gh.snapshot()[0]
			wantNum := 7
			if tc.key == "pr:o/r#8" {
				wantNum = 8
			}
			if c.Repo != "o/r" || c.Num != wantNum || c.Body != "/solve\nplease hurry" {
				t.Fatalf("comment = %+v, want o/r#%d with /solve+guidance body", c, wantNum)
			}
		})
	}
}

// TestBangSolveRejectedForNonAllowlistedUser: the fail-closed posture holds
// for the message form too — a non-allowlisted user's !solve produces no
// GitHub post, no planner prompt, and no Slack reply.
func TestBangSolveRejectedForNonAllowlistedUser(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	gh := &githubFake{}
	ghSrv := httptest.NewServer(gh.handler(t))
	defer ghSrv.Close()
	th := newMemThreads()
	_ = th.Put(context.Background(), "issue:o/r#7", "C1", "222.333", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, ghSrv.URL, d, th, &fakeTokens{token: "ghs_test"}, "U1")
	acks := drive(t, l, "events_api", "e-bang-deny", eventsAPI(messageEvent{
		User: "U2", Channel: "C1", ThreadTS: "222.333", TS: "222.334", Text: "!solve o/r#7 do it",
	}))
	if len(acks) != 1 || acks[0]["envelope_id"] != "e-bang-deny" {
		t.Fatalf("acks = %v, want a single envelope ack", acks)
	}
	time.Sleep(100 * time.Millisecond)
	if got := gh.snapshot(); len(got) != 0 {
		t.Fatalf("non-allowlisted !solve posted github comments: %v", got)
	}
	if _, prompts := d.snapshot(); len(prompts) != 0 {
		t.Fatalf("non-allowlisted !solve produced prompts: %v", prompts)
	}
	if got := slack.snapshot(); len(got) != 0 {
		t.Fatalf("non-allowlisted !solve produced posts: %v", got)
	}
}

// TestBangCommandRegressionPlainTextForwards pins that messages without a
// !solve/!fix first token keep forwarding to the planner session unchanged
// (issue #570 must not swallow normal thread replies).
func TestBangCommandRegressionPlainTextForwards(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	drive(t, l, "events_api", "e-plain", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "not a solve but !solveish? keep going",
	}))
	waitFor(t, "prompt forward", func() bool {
		_, p := d.snapshot()
		return len(p) == 1 && p[0].id == "sess-9" && p[0].prompt == "not a solve but !solveish? keep going"
	})
}

// TestBangSolveUnresolvableThreadRepliesInThread: a bare !solve in a thread
// that is not correlated to a repo#N cannot reply ephemerally (message
// events carry no response_url), so the usage notice must land as a regular
// in-thread postChat reply instead.
func TestBangSolveUnresolvableThreadRepliesInThread(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{token: "ghs"}, "U1")
	drive(t, l, "events_api", "e-bang-usage", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "555.666", TS: "555.667", Text: "!solve do it",
	}))
	waitFor(t, "usage error reply in thread", func() bool {
		for _, p := range slack.snapshot() {
			if strings.Contains(p.Text, "usage: /solve") && p.ThreadTS == "555.666" {
				return true
			}
		}
		return false
	})
}

// ---------------------------------------------------------------------------
// in-thread !create / /create issue filing (issue #577)
// ---------------------------------------------------------------------------

func TestBangCommandCreateTokenMatch(t *testing.T) {
	for _, tc := range []struct {
		text, action, rest string
		ok                 bool
	}{
		{"!create o/r Title here", "create", "o/r Title here", true},
		{"!create", "create", "", true},
		{"!createish o/r Title", "", "", false},
		{"!create-ish o/r Title", "", "", false},
	} {
		action, rest, ok := bangCommand(tc.text)
		if action != tc.action || rest != tc.rest || ok != tc.ok {
			t.Fatalf("bangCommand(%q) = (%q, %q, %v), want (%q, %q, %v)", tc.text, action, rest, ok, tc.action, tc.rest, tc.ok)
		}
	}
}

// TestBangCreateExplicitTarget: "!create <owner/repo> <title>\n<body>"
// posts POST /repos/<repo>/issues with the split title/body and replies with
// the new issue's html_url in the thread.
func TestBangCreateExplicitTarget(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	gh := &githubFake{}
	ghSrv := httptest.NewServer(gh.handler(t))
	defer ghSrv.Close()
	l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, newMemThreads(), &fakeTokens{token: "ghs_test"}, "U1")
	drive(t, l, "events_api", "e-create", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "999.111", TS: "999.112",
		Text: "!create o/r flaky ingest\nbody detail here",
	}))
	waitFor(t, "github issue create", func() bool { return len(gh.snapshotIssues()) == 1 })
	iss := gh.snapshotIssues()[0]
	want := ghIssue{Repo: "o/r", Num: 1, Title: "flaky ingest", Body: "body detail here"}
	if iss != want {
		t.Fatalf("issue = %+v, want %+v", iss, want)
	}
	waitFor(t, "issue-url reply in thread", func() bool {
		for _, p := range slack.snapshot() {
			if strings.Contains(p.Text, "github.com/o/r/issues/1") && p.ThreadTS == "999.111" {
				return true
			}
		}
		return false
	})
}

// TestBangCreateBareThreadResolution: a bare "!create Title" resolves the
// repo via the reverse thread lookup on pr:/issue: keyed correlation roots;
// session-keyed and uncorrelated threads get the usage error.
func TestBangCreateBareThreadResolution(t *testing.T) {
	for _, tc := range []struct{ name, key string }{
		{"pr key", "pr:o/r#8"},
		{"issue key", "issue:o/r#7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			gh := &githubFake{}
			ghSrv := httptest.NewServer(gh.handler(t))
			defer ghSrv.Close()
			th := newMemThreads()
			_ = th.Put(context.Background(), tc.key, "C1", "222.333", "")
			l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, th, &fakeTokens{token: "ghs_test"}, "U1")
			drive(t, l, "events_api", "e-bang-create-"+tc.key, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "222.333", TS: "222.334", Text: "!create Title from thread",
			}))
			waitFor(t, "thread-resolved github issue", func() bool { return len(gh.snapshotIssues()) == 1 })
			iss := gh.snapshotIssues()[0]
			want := ghIssue{Repo: "o/r", Num: 1, Title: "Title from thread"}
			if iss != want {
				t.Fatalf("issue = %+v, want %+v", iss, want)
			}
		})
	}
}

// TestBangCreateUnresolvableThreadUsage: a bare !create in a session-keyed
// or uncorrelated thread cannot resolve a repo, so the usage notice lands as
// an in-thread postChat reply (message events carry no response_url).
func TestBangCreateUnresolvableThreadUsage(t *testing.T) {
	for _, tc := range []struct{ name, threadKey string }{
		{"session-keyed thread", "sess-42"},
		{"uncorrelated thread", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			gh := &githubFake{}
			ghSrv := httptest.NewServer(gh.handler(t))
			defer ghSrv.Close()
			th := newMemThreads()
			if tc.threadKey != "" {
				_ = th.Put(context.Background(), tc.threadKey, "C1", "555.666", "")
			}
			l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, th, &fakeTokens{token: "ghs_test"}, "U1")
			drive(t, l, "events_api", "e-create-usage-"+tc.threadKey, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "555.666", TS: "555.667", Text: "!create Title",
			}))
			waitFor(t, "usage error reply in thread", func() bool {
				for _, p := range slack.snapshot() {
					if strings.Contains(p.Text, "usage: !create") && p.ThreadTS == "555.666" {
						return true
					}
				}
				return false
			})
			if got := gh.snapshotIssues(); len(got) != 0 {
				t.Fatalf("usage-error path created issues: %v", got)
			}
		})
	}
}

// TestBangCommandsOnAliasedPlanThread pins issue #593: a /plan thread that
// accumulates the planner session key plus issue:/pr: alias keys (the shape
// notify.mirrorIssueThread and PR mirroring produce) must resolve bare
// !solve/!fix/!create via the NEWEST target key (pr:o/r#2), while a plain
// reply still forwards to the planner session (s-1) unchanged.
func TestBangCommandsOnAliasedPlanThread(t *testing.T) {
	newAliasedThreads := func(t *testing.T) *memThreads {
		t.Helper()
		th := newMemThreads()
		// Insertion order stands in for updated_at: oldest first.
		for _, k := range []string{"s-1", "issue:o/r#1", "pr:o/r#2"} {
			if err := th.Put(context.Background(), k, "C1", "222.333", ""); err != nil {
				t.Fatal(err)
			}
		}
		return th
	}

	t.Run("plain reply still forwards to planner session", func(t *testing.T) {
		slack := &slackFake{}
		srv := newFakeServer(t, slack)
		gh := &githubFake{}
		ghSrv := httptest.NewServer(gh.handler(t))
		defer ghSrv.Close()
		d := &fakeDispatch{}
		l := newTestListener(t, srv.URL, ghSrv.URL, d, newAliasedThreads(t), &fakeTokens{token: "ghs_test"}, "U1")
		drive(t, l, "events_api", "e-aliased-plain", eventsAPI(messageEvent{
			User: "U1", Channel: "C1", ThreadTS: "222.333", TS: "222.334", Text: "sounds good, go ahead",
		}))
		waitFor(t, "prompt forward to planner session", func() bool {
			_, p := d.snapshot()
			return len(p) == 1 && p[0].id == "s-1" && p[0].prompt == "sounds good, go ahead"
		})
		if got := gh.snapshot(); len(got) != 0 {
			t.Fatalf("plain reply posted github comments: %v", got)
		}
	})

	for _, tc := range []struct{ name, text, wantBody string }{
		{"solve", "!solve do it", "/solve\ndo it"},
		{"fix", "!fix do it", "/fix\ndo it"},
	} {
		t.Run("bare "+tc.name+" resolves the newest target key", func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			gh := &githubFake{}
			ghSrv := httptest.NewServer(gh.handler(t))
			defer ghSrv.Close()
			d := &fakeDispatch{}
			l := newTestListener(t, srv.URL, ghSrv.URL, d, newAliasedThreads(t), &fakeTokens{token: "ghs_test"}, "U1")
			drive(t, l, "events_api", "e-aliased-bang-"+tc.name, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "222.333", TS: "222.334", Text: tc.text,
			}))
			waitFor(t, "github comment from bare bang command", func() bool { return len(gh.snapshot()) == 1 })
			c := gh.snapshot()[0]
			// The newest target key (pr:o/r#2) wins, not the session key
			// (unresolvable) nor the older issue:o/r#1 alias.
			want := ghComment{Repo: "o/r", Num: 2, Body: tc.wantBody}
			if c != want {
				t.Fatalf("comment = %+v, want %+v", c, want)
			}
			if _, p := d.snapshot(); len(p) != 0 {
				t.Fatalf("bare bang command forwarded planner prompts: %v", p)
			}
		})
	}

	t.Run("bare create resolves repo from the alias", func(t *testing.T) {
		slack := &slackFake{}
		srv := newFakeServer(t, slack)
		gh := &githubFake{}
		ghSrv := httptest.NewServer(gh.handler(t))
		defer ghSrv.Close()
		l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, newAliasedThreads(t), &fakeTokens{token: "ghs_test"}, "U1")
		drive(t, l, "events_api", "e-aliased-create", eventsAPI(messageEvent{
			User: "U1", Channel: "C1", ThreadTS: "222.333", TS: "222.334", Text: "!create Title from alias",
		}))
		waitFor(t, "github issue create", func() bool { return len(gh.snapshotIssues()) == 1 })
		iss := gh.snapshotIssues()[0]
		want := ghIssue{Repo: "o/r", Num: 1, Title: "Title from alias"}
		if iss != want {
			t.Fatalf("issue = %+v, want %+v", iss, want)
		}
	})

	t.Run("session-only thread still cannot resolve !solve", func(t *testing.T) {
		slack := &slackFake{}
		srv := newFakeServer(t, slack)
		gh := &githubFake{}
		ghSrv := httptest.NewServer(gh.handler(t))
		defer ghSrv.Close()
		th := newMemThreads()
		_ = th.Put(context.Background(), "s-1", "C1", "777.888", "")
		l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, th, &fakeTokens{token: "ghs_test"}, "U1")
		drive(t, l, "events_api", "e-session-only-solve", eventsAPI(messageEvent{
			User: "U1", Channel: "C1", ThreadTS: "777.888", TS: "777.889", Text: "!solve do it",
		}))
		waitFor(t, "not-correlated notice in thread", func() bool {
			for _, p := range slack.snapshot() {
				if strings.Contains(p.Text, "not correlated to a repo#N") && p.ThreadTS == "777.888" {
					return true
				}
			}
			return false
		})
		if got := gh.snapshot(); len(got) != 0 {
			t.Fatalf("session-only !solve posted github comments: %v", got)
		}
	})
}

// TestSlashCreateForm: /create works like the bang form; the synchronous ack
// matches the working-on-it pattern and the created issue URL is replied
// in-thread.
func TestSlashCreateForm(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	gh := &githubFake{}
	ghSrv := httptest.NewServer(gh.handler(t))
	defer ghSrv.Close()
	l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, newMemThreads(), &fakeTokens{token: "ghs_test"}, "U1")
	payload := slashPayloadFor("U1", "/create", "o/r Title via slash", "999.111")
	payload["response_url"] = srv.URL + "/ephemeral"
	acks := drive(t, l, "slash_commands", "e-slash-create", payload)
	if len(acks) != 1 || ackEphemeral(acks[0])["text"] != "/create: working on it\u2026" {
		t.Fatalf("acks = %v, want the working-on-it ephemeral ack", acks)
	}
	waitFor(t, "github issue create", func() bool { return len(gh.snapshotIssues()) == 1 })
	waitFor(t, "issue-url reply", func() bool {
		for _, p := range slack.snapshot() {
			if strings.Contains(p.Text, "github.com/o/r/issues/1") {
				return true
			}
		}
		return false
	})
}

// TestBangCreateRejectedForNonAllowlistedUser: the fail-closed posture holds
// for the message form too — a non-allowlisted user's !create produces no
// GitHub post, no planner prompt, and no Slack reply.
func TestBangCreateRejectedForNonAllowlistedUser(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	gh := &githubFake{}
	ghSrv := httptest.NewServer(gh.handler(t))
	defer ghSrv.Close()
	th := newMemThreads()
	_ = th.Put(context.Background(), "issue:o/r#7", "C1", "222.333", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, ghSrv.URL, d, th, &fakeTokens{token: "ghs_test"}, "U1")
	acks := drive(t, l, "events_api", "e-create-deny", eventsAPI(messageEvent{
		User: "U2", Channel: "C1", ThreadTS: "222.333", TS: "222.334", Text: "!create o/r Title",
	}))
	if len(acks) != 1 || acks[0]["envelope_id"] != "e-create-deny" {
		t.Fatalf("acks = %v, want a single envelope ack", acks)
	}
	time.Sleep(100 * time.Millisecond)
	if got := gh.snapshotIssues(); len(got) != 0 {
		t.Fatalf("non-allowlisted !create created issues: %v", got)
	}
	if _, prompts := d.snapshot(); len(prompts) != 0 {
		t.Fatalf("non-allowlisted !create produced prompts: %v", prompts)
	}
	if got := slack.snapshot(); len(got) != 0 {
		t.Fatalf("non-allowlisted !create produced posts: %v", got)
	}
}

// TestBangCreateishForwardsAsPrompt: "!createish" is not the exact !create
// token, so it keeps forwarding as a plain planner prompt.
func TestBangCreateishForwardsAsPrompt(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	drive(t, l, "events_api", "e-createish", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "!createish o/r keep going",
	}))
	waitFor(t, "prompt forward", func() bool {
		_, p := d.snapshot()
		return len(p) == 1 && p[0].id == "sess-9" && p[0].prompt == "!createish o/r keep going"
	})
}

func TestCreateWithoutGitHubApp(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), nil, "U1")
	payload := slashPayloadFor("U1", "/create", "o/r Title", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-nogha-create", payload)
	waitFor(t, "github-app-missing reply", func() bool {
		slack.mu.Lock()
		defer slack.mu.Unlock()
		for _, e := range slack.ephem {
			if strings.Contains(e, "requires a GitHub App installation token") {
				return true
			}
		}
		return false
	})
}

// TestCreateGitHubErrorRedactsToken: a GitHub API error whose body echoes
// the installation token must surface redacted, never leaking the token
// into the Slack reply.
func TestCreateGitHubErrorRedactsToken(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	token := "gh" + "s_test_redaction" // assembled so no token-shaped literal lands in the fixture
	gh := &githubFake{errStatus: http.StatusUnprocessableEntity, errBody: fmt.Sprintf(`{"message":"bad credentials %s"}`, token)}
	ghSrv := httptest.NewServer(gh.handler(t))
	defer ghSrv.Close()
	l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, newMemThreads(), &fakeTokens{token: token}, "U1")
	payload := slashPayloadFor("U1", "/create", "o/r Title", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-create-redact", payload)
	waitFor(t, "redacted error reply", func() bool {
		slack.mu.Lock()
		defer slack.mu.Unlock()
		for _, e := range slack.ephem {
			if strings.Contains(e, "github issue create failed") && strings.Contains(e, "[redacted]") {
				return true
			}
		}
		return false
	})
	slack.mu.Lock()
	defer slack.mu.Unlock()
	for _, e := range slack.ephem {
		if strings.Contains(e, token) {
			t.Fatalf("token leaked into the error reply: %q", e)
		}
	}
}

func TestSolveWithoutGitHubApp(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), nil, "U1")
	payload := slashPayloadFor("U1", "/solve", "o/r#1", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-nogha", payload)
	waitFor(t, "github-app-missing reply", func() bool {
		slack.mu.Lock()
		defer slack.mu.Unlock()
		for _, e := range slack.ephem {
			if strings.Contains(e, "GitHub App") {
				return true
			}
		}
		return false
	})
}

func TestSolveUnresolvableTarget(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{token: "ghs"}, "U1")
	payload := slashPayloadFor("U1", "/solve", "", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-unsolved", payload)
	waitFor(t, "usage error reply", func() bool {
		slack.mu.Lock()
		defer slack.mu.Unlock()
		return len(slack.ephem) == 1 && strings.Contains(slack.ephem[0], "usage: /solve")
	})
}

// ---------------------------------------------------------------------------
// thread reply forwarding
// ---------------------------------------------------------------------------

func TestThreadReplyForwarding(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	var logMu sync.Mutex
	var logs []string
	l.logf = func(format string, args ...any) {
		logMu.Lock()
		defer logMu.Unlock()
		logs = append(logs, fmt.Sprintf(format, args...))
	}
	drive(t, l, "events_api", "e-reply", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "go ahead with the plan",
	}))
	waitFor(t, "prompt forward", func() bool {
		_, p := d.snapshot()
		return len(p) == 1 && p[0].id == "sess-9" && p[0].prompt == "go ahead with the plan"
	})
	waitFor(t, "forward logged", func() bool {
		logMu.Lock()
		defer logMu.Unlock()
		for _, line := range logs {
			if strings.Contains(line, "forwarded prompt to planner session sess-9") {
				return true
			}
		}
		return false
	})
	// The successful forward must not post a visible in-thread ack (issue
	// #565): settle, then assert no "Forwarded prompt" chat.postMessage
	// landed in the thread.
	time.Sleep(100 * time.Millisecond)
	for _, p := range slack.snapshot() {
		if strings.Contains(p.Text, "Forwarded prompt") {
			t.Fatalf("unexpected forward ack posted to Slack: %v", p)
		}
	}
}

func TestThreadReplyPausedSessionGetsResumeLink(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{promptErrs: []error{&hub.DispatchError{Status: http.StatusConflict, Message: "session is paused; resume it before prompting"}}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	drive(t, l, "events_api", "e-paused", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "more work",
	}))
	waitFor(t, "resume link reply", func() bool {
		for _, p := range slack.snapshot() {
			if strings.Contains(p.Text, "hub.example.com/#s/sess-9") && p.ThreadTS == "333.444" {
				return true
			}
		}
		return false
	})
}

// inactivePausedErr is the hub's paused-session prompt 409 (the hub writes
// the session status alongside the session_inactive code — the resume gate
// issue #631 branches on).
func inactivePausedErr() *hub.DispatchError {
	return &hub.DispatchError{Status: http.StatusConflict, Code: hub.DispatchCodeSessionInactive, SessionStatus: "paused", Message: "session is paused; resume it before prompting"}
}

func newAutoResumeListener(t *testing.T, slackURL string, d Dispatcher, th notify.ThreadStore) *Listener {
	return newTestListenerCfg(t, slackURL, "http://unused.invalid", d, th, &fakeTokens{}, "U1", func(c *Config) { c.AutoResume = true })
}

// TestThreadReplyAutoResumePausedDeliversPrompt pins the issue #631 happy
// path: with AutoResume on, a paused-session 409 triggers ResumeSession and
// the prompt is delivered through the retry loop; the thread gets a brief
// "resuming" note instead of the resume link.
func TestThreadReplyAutoResumePausedDeliversPrompt(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{promptErrs: []error{inactivePausedErr(), nil}}
	l := newAutoResumeListener(t, srv.URL, d, th)
	drive(t, l, "events_api", "e-autoresume", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "more work",
	}))
	waitFor(t, "prompt delivered after resume", func() bool {
		_, p := d.snapshot()
		return len(p) == 2 && p[1].id == "sess-9" && p[1].prompt == "more work"
	})
	// Allow the post-delivery goroutine log/reply path to quiesce before snapshotting Slack posts.
	time.Sleep(50 * time.Millisecond)
	d.mu.Lock()
	resumes := append([]string(nil), d.resumes...)
	d.mu.Unlock()
	if len(resumes) != 1 || resumes[0] != "sess-9" {
		t.Fatalf("ResumeSession calls = %v, want exactly one resume of sess-9", resumes)
	}
	foundNote, foundLink, foundErr := false, false, false
	for _, p := range slack.snapshot() {
		if p.ThreadTS != "333.444" {
			continue
		}
		if strings.Contains(p.Text, "resuming") {
			foundNote = true
		}
		if strings.Contains(p.Text, "Resume it:") {
			foundLink = true
		}
		if strings.Contains(p.Text, "could not be delivered") {
			foundErr = true
		}
	}
	if !foundNote {
		t.Fatal("missing in-thread resuming note")
	}
	if foundLink {
		t.Fatal("resume-link reply posted despite a successful auto-resume")
	}
	if foundErr {
		t.Fatal("delivery failure reply posted despite a successful auto-resume")
	}
}

// TestThreadReplyAutoResumeFailureGetsResumeLink pins the fallback: when
// ResumeSession fails (closed/automated/starting 409, 503 no-spawner), the
// listener replies with the resume link exactly as before and does not
// retry the prompt.
func TestThreadReplyAutoResumeFailureGetsResumeLink(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{
		promptErrs: []error{inactivePausedErr()},
		resumeErrs: []error{&hub.DispatchError{Status: http.StatusConflict, Message: "cannot rejoin closed session; fork it instead"}},
	}
	l := newAutoResumeListener(t, srv.URL, d, th)
	drive(t, l, "events_api", "e-autoresume-fail", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "more work",
	}))
	waitFor(t, "resume link reply", func() bool {
		for _, p := range slack.snapshot() {
			if strings.Contains(p.Text, "hub.example.com/#s/sess-9") && p.ThreadTS == "333.444" {
				return true
			}
		}
		return false
	})
	time.Sleep(100 * time.Millisecond)
	d.mu.Lock()
	resumes := append([]string(nil), d.resumes...)
	d.mu.Unlock()
	if len(resumes) != 1 || resumes[0] != "sess-9" {
		t.Fatalf("ResumeSession calls = %v, want exactly one resume attempt", resumes)
	}
	if _, p := d.snapshot(); len(p) != 1 {
		t.Fatalf("prompts = %v, want only the initial (failed) forward, no retry", p)
	}
}

// TestThreadReplyAutoResumeClosedAndUnknown: closed sessions (the hub 409
// carries status "closed") and unknown sessions (404) never trigger a
// resume attempt — they keep the plain link reply.
func TestThreadReplyAutoResumeClosedAndUnknown(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  *hub.DispatchError
	}{
		{"closed", &hub.DispatchError{Status: http.StatusConflict, Code: hub.DispatchCodeSessionInactive, SessionStatus: "closed", Message: "session is closed; resume it before prompting"}},
		{"unknown", &hub.DispatchError{Status: http.StatusNotFound, Message: "session not found"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			th := newMemThreads()
			_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
			d := &fakeDispatch{promptErrs: []error{tc.err}}
			l := newAutoResumeListener(t, srv.URL, d, th)
			drive(t, l, "events_api", "e-"+tc.name, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "more work",
			}))
			waitFor(t, "link reply", func() bool {
				for _, p := range slack.snapshot() {
					if strings.Contains(p.Text, "hub.example.com/#s/sess-9") && p.ThreadTS == "333.444" {
						return true
					}
				}
				return false
			})
			time.Sleep(100 * time.Millisecond)
			d.mu.Lock()
			resumes := len(d.resumes)
			prompts := append([]promptCall(nil), d.prompts...)
			d.mu.Unlock()
			if resumes != 0 {
				t.Fatalf("ResumeSession called %d times, want none for a %s session", resumes, tc.name)
			}
			if len(prompts) != 1 {
				t.Fatalf("prompts = %v, want only the initial forward", prompts)
			}
		})
	}
}

func TestThreadReplyIgnoredForPRThreadsAndUnknownUsers(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "pr:o/r#3", "C1", "444.555", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	// PR-keyed thread: never forwarded to a session.
	drive(t, l, "events_api", "e-pr-thread", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "444.555", TS: "444.556", Text: "hello",
	}))
	// Non-allowlisted user in an unknown thread: ignored.
	drive(t, l, "events_api", "e-unknown", eventsAPI(messageEvent{
		User: "U2", Channel: "C1", ThreadTS: "777.888", TS: "777.889", Text: "hello",
	}))
	time.Sleep(100 * time.Millisecond)
	if _, p := d.snapshot(); len(p) != 0 {
		t.Fatalf("unexpected prompts: %v", p)
	}
	if got := slack.snapshot(); len(got) != 0 {
		t.Fatalf("unexpected posts: %v", got)
	}
}

// TestPlanCreateNilMetaIsDefensive pins the (nil, nil) CreateSession path:
// the listener must reply with an "empty response" error, not panic on a
// nil metadata dereference.
func TestPlanCreateNilMetaIsDefensive(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{createNil: true}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{token: "ghs"}, "U1")
	payload := slashPayloadFor("U1", "/plan", "o/r fix the flaky test", "")
	payload["response_url"] = srv.URL + "/ephemeral"
	drive(t, l, "slash_commands", "e-plan-nil", payload)
	waitFor(t, "empty-response error reply", func() bool {
		slack.mu.Lock()
		defer slack.mu.Unlock()
		for _, e := range slack.ephem {
			if strings.Contains(e, "empty response") {
				return true
			}
		}
		return false
	})
	time.Sleep(100 * time.Millisecond)
	if _, prompts := d.snapshot(); len(prompts) != 0 {
		t.Fatalf("unexpected prompts after a nil-metadata create: %v", prompts)
	}
}

// TestEventsAPIEnvelopeAckShapes pins the envelope ack contract for the
// Events API shape (and its degenerate cases): every envelope gets an ack
// so Slack stops redelivering it.
func TestEventsAPIEnvelopeAckShapes(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, newMemThreads(), &fakeTokens{}, "U1")
	// Malformed payload: still acked, nothing forwarded.
	acks := drive(t, l, "events_api", "e-bad-payload", "not-an-object")
	if len(acks) != 1 || acks[0]["envelope_id"] != "e-bad-payload" {
		t.Fatalf("malformed events_api acks = %v, want a single envelope_id ack", acks)
	}
	// Payload without an event object: acked, nothing forwarded.
	acks = drive(t, l, "events_api", "e-no-event", map[string]any{"type": "event_callback"})
	if len(acks) != 1 || acks[0]["envelope_id"] != "e-no-event" {
		t.Fatalf("eventless events_api acks = %v, want a single envelope_id ack", acks)
	}
	// Unknown envelope type: acked instead of silently dropped.
	acks = drive(t, l, "reaction_added", "e-unknown-type", map[string]any{})
	if len(acks) != 1 || acks[0]["envelope_id"] != "e-unknown-type" {
		t.Fatalf("unknown envelope acks = %v, want a single envelope_id ack", acks)
	}
	time.Sleep(100 * time.Millisecond)
	if _, prompts := d.snapshot(); len(prompts) != 0 {
		t.Fatalf("unexpected prompts from non-message envelopes: %v", prompts)
	}
	if got := slack.snapshot(); len(got) != 0 {
		t.Fatalf("unexpected posts from non-message envelopes: %v", got)
	}
}

// TestEnvelopeDedup pins the redelivery guard: a resent envelope (same
// envelope_id) is handled exactly once, and the duplicate is still acked so
// Slack stops retrying it.
func TestEnvelopeDedup(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	gh := &githubFake{}
	ghSrv := httptest.NewServer(gh.handler(t))
	defer ghSrv.Close()
	l := newTestListener(t, srv.URL, ghSrv.URL, &fakeDispatch{}, newMemThreads(), &fakeTokens{token: "ghs_test"}, "U1")
	payload := slashPayloadFor("U1", "/solve", "o/r#5", "")
	drive(t, l, "slash_commands", "dup-1", payload)
	acks := drive(t, l, "slash_commands", "dup-1", payload) // redelivery: must be deduped but acked
	if len(acks) != 1 || acks[0]["envelope_id"] != "dup-1" {
		t.Fatalf("redelivered envelope acks = %v, want a single envelope_id ack", acks)
	}
	waitFor(t, "one github comment for one envelope", func() bool { return len(gh.snapshot()) == 1 })
	time.Sleep(100 * time.Millisecond)
	if got := len(gh.snapshot()); got != 1 {
		t.Fatalf("github comments = %d, want 1 (redelivered envelope must be deduped)", got)
	}
}

// TestHelloEnvelopeNotAcked pins the Socket Mode protocol rule: "hello"
// frames carry no envelope_id, and acking them would send a malformed frame
// with an empty envelope_id — so nothing may be acked.
func TestHelloEnvelopeNotAcked(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1")
	acks := drive(t, l, "hello", "", map[string]any{})
	if len(acks) != 0 {
		t.Fatalf("hello envelope acks = %v, want none (no envelope_id to ack)", acks)
	}
}

// TestEnvelopeDedupFIFOEviction pins the bounded dedup set: at maxSeenKeys
// the OLDEST envelope ids are evicted FIFO so the newest ones always
// survive — a wholesale reset would let an in-flight redelivery of a recent
// envelope re-run its side effects.
func TestEnvelopeDedupFIFOEviction(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1")
	// Fill the dedup set to capacity with distinct envelope ids.
	for i := 0; i < maxSeenKeys; i++ {
		drive(t, l, "reaction_added", fmt.Sprintf("e-%d", i), map[string]any{})
	}
	// One more envelope forces the oldest (e-0) out; e-maxSeenKeys stays.
	lastID := fmt.Sprintf("e-%d", maxSeenKeys)
	drive(t, l, "reaction_added", lastID, map[string]any{})
	l.seenMu.Lock()
	oldest := l.seenOrder[0] // e-0 evicted first, so e-1 is now the head
	size := len(l.seen)
	l.seenMu.Unlock()
	if size != maxSeenKeys {
		t.Fatalf("dedup set size = %d, want %d (bounded)", size, maxSeenKeys)
	}
	if oldest != "e-1" {
		t.Fatalf("oldest dedup key = %q, want e-1 (e-0 evicted first, FIFO)", oldest)
	}
	// The newest key must still dedup: a redelivery acks with only
	// envelope_id (no payload) and re-runs nothing.
	acks := drive(t, l, "slash_commands", lastID, slashPayloadFor("U2", "/plan", "o/r do it", ""))
	if len(acks) != 1 || ackEphemeral(acks[0]) != nil {
		t.Fatalf("recent envelope acks = %v, want a bare envelope_id (deduped) ack", acks)
	}
	// The evicted oldest key is no longer deduped: it is re-processed as a
	// fresh envelope (the ephemeral rejection ack comes back nested).
	acks = drive(t, l, "slash_commands", "e-0", slashPayloadFor("U2", "/plan", "o/r do it", ""))
	if len(acks) != 1 || ackEphemeral(acks[0])["text"] != "not authorized" {
		t.Fatalf("evicted envelope acks = %v, want a fresh (non-deduped) ephemeral ack", acks)
	}
}

// TestThreadReplyPostFailureIsLogged pins that a failing chat.postMessage in
// the thread-reply forward path is logged instead of silently dropped, so a
// dead/missing bot token stays diagnosable. The success path no longer posts
// an ack (issue #565), so the failure path is exercised via a failed forward
// whose error reply also cannot be posted.
func TestThreadReplyPostFailureIsLogged(t *testing.T) {
	slack := &slackFake{fail: true}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{promptErrs: []error{errors.New("daemon unavailable")}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	var mu sync.Mutex
	var logs []string
	l.logf = func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		logs = append(logs, fmt.Sprintf(format, args...))
	}
	drive(t, l, "events_api", "e-reply-fail", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "go ahead",
	}))
	waitFor(t, "prompt forward", func() bool {
		_, p := d.snapshot()
		return len(p) == 1 && p[0].id == "sess-9"
	})
	waitFor(t, "logged reply failure", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, line := range logs {
			if strings.Contains(line, "thread reply failed") {
				return true
			}
		}
		return false
	})
}

// TestOneLineTruncationIsASCIISafe pins the source of Slack-derived session
// names (issue #547): oneLine must flatten whitespace and, when truncating,
// use "..." instead of the unicode ellipsis (U+2026) so names stamped onto
// x-session-name provider headers start out ASCII-safe.
func TestOneLineTruncationIsASCIISafe(t *testing.T) {
	long := strings.Repeat("x", 100)
	got := oneLine(long, 20)
	if got != strings.Repeat("x", 17)+"..." {
		t.Fatalf("oneLine truncation = %q, want %q", got, strings.Repeat("x", 17)+"...")
	}
	if len(got) != 20 {
		t.Fatalf("truncated length = %d, want 20", len(got))
	}
	for i := 0; i < len(got); i++ {
		if got[i] < 0x20 || got[i] > 0x7E {
			t.Fatalf("truncated name contains non-ASCII byte %d: %q", got[i], got)
		}
	}
	if got := oneLine("  fix\tthe \n bug  ", 60); got != "fix the bug" {
		t.Fatalf("oneLine flattening = %q, want %q", got, "fix the bug")
	}
	if got := oneLine("short", 60); got != "short" {
		t.Fatalf("oneLine passthrough = %q", got)
	}
}

// ---------------------------------------------------------------------------
// repo-scope enforcement (issue #584): Slack user→GitHub login mapping +
// RepoAuthorizer gating of every command form
// ---------------------------------------------------------------------------

// fakeAuthorizer is a test RepoAuthorizer serving a fixed verdict and
// recording every (user, repo) lookup.
type fakeAuthorizer struct {
	mu    sync.Mutex
	perm  hub.RepoPermission
	ok    bool
	calls []string
}

func (f *fakeAuthorizer) AuthorizeRepo(_ context.Context, username, owner, repo string) (hub.RepoPermission, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, username+" "+owner+"/"+repo)
	return f.perm, f.ok
}

func (f *fakeAuthorizer) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// authzHarness wires a listener with the user-map/authorizer/session-repo
// seams against the shared fakes: "pr:o/r#7" resolves thread 222.333 for
// bare !solve/!fix, and session "sess-9" (thread 333.444) maps to repo o/r.
type authzHarness struct {
	l     *Listener
	d     *fakeDispatch
	th    *memThreads
	slack *slackFake
	gh    *githubFake
	az    *fakeAuthorizer
	srv   string
}

func newAuthzHarness(t *testing.T, userMap string, az *fakeAuthorizer) *authzHarness {
	t.Helper()
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	gh := &githubFake{}
	ghSrv := httptest.NewServer(gh.handler(t))
	t.Cleanup(ghSrv.Close)
	th := newMemThreads()
	_ = th.Put(context.Background(), "pr:o/r#7", "C1", "222.333", "")
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{nextSession: "sess-new"}
	h := &authzHarness{d: d, th: th, slack: slack, gh: gh, az: az, srv: srv.URL}
	h.l = newTestListenerCfg(t, srv.URL, ghSrv.URL, d, th, &fakeTokens{token: "ghs_test"}, "U1,U2", func(c *Config) {
		c.UserMap = userMap
		if az != nil {
			// Leave the interface nil (not a typed nil) when enforcement is off.
			c.Authorizer = az
		}
		c.SessionRepo = func(_ context.Context, id string) (string, bool) {
			if id == "sess-9" {
				return "o/r", true
			}
			return "", false
		}
	})
	return h
}

// slash drives one slash command with the response_url pointed at the fake
// (so ephemeral denial replies are recorded).
func (h *authzHarness) slash(t *testing.T, user, cmd, text string) {
	p := slashPayloadFor(user, cmd, text, "")
	p["response_url"] = h.srv + "/ephemeral"
	drive(t, h.l, "slash_commands", "e-slash-"+cmd+strings.ReplaceAll(text, " ", "-"), p)
}

// message drives one in-thread message event (bang commands / thread replies).
func (h *authzHarness) message(t *testing.T, user, threadTS, text string) {
	drive(t, h.l, "events_api", "e-msg-"+threadTS+"-"+strings.ReplaceAll(text, " ", "-"), eventsAPI(messageEvent{
		User: user, Channel: "C1", ThreadTS: threadTS, TS: "999.001", Text: text,
	}))
}

// awaitDeny waits for the denial notice (ephemeral on the slash paths, an
// in-thread post on the message paths) and then pins that no session was
// created, no prompt dispatched, and no GitHub call fired.
func (h *authzHarness) awaitDeny(t *testing.T, want string) {
	t.Helper()
	waitFor(t, "denial notice "+strconv.Quote(want), func() bool {
		h.slack.mu.Lock()
		defer h.slack.mu.Unlock()
		for _, e := range h.slack.ephem {
			if e == want {
				return true
			}
		}
		for _, p := range h.slack.posts {
			if p.Text == want {
				return true
			}
		}
		return false
	})
	time.Sleep(50 * time.Millisecond) // let any (forbidden) side effects land
	creates, prompts := h.d.snapshot()
	if len(creates) != 0 || len(prompts) != 0 {
		t.Fatalf("denied command fired dispatch: creates=%v prompts=%v", creates, prompts)
	}
	if got := h.gh.snapshot(); len(got) != 0 {
		t.Fatalf("denied command posted github comments: %v", got)
	}
	if got := h.gh.snapshotIssues(); len(got) != 0 {
		t.Fatalf("denied command created github issues: %v", got)
	}
	for _, p := range h.slack.snapshot() {
		if p.Text != want {
			t.Fatalf("unexpected chat post after denial: %+v", p)
		}
	}
}

const unmappedDenyMsg = "not authorized: no GitHub login mapped for your Slack user"

// authzCmd is one command form driven through the harness.
type authzCmd struct {
	name string
	run  func(t *testing.T, h *authzHarness, user string)
}

var authzCmds = []authzCmd{
	{"/plan", func(t *testing.T, h *authzHarness, u string) { h.slash(t, u, "/plan", "o/r fix the flaky test") }},
	{"/solve", func(t *testing.T, h *authzHarness, u string) { h.slash(t, u, "/solve", "o/r#42 please hurry") }},
	{"/fix", func(t *testing.T, h *authzHarness, u string) { h.slash(t, u, "/fix", "o/r#42") }},
	{"!solve", func(t *testing.T, h *authzHarness, u string) {
		h.message(t, u, "222.333", "!solve o/r#42 please hurry")
	}},
	{"/create", func(t *testing.T, h *authzHarness, u string) { h.slash(t, u, "/create", "o/r a title") }},
	{"/audit", func(t *testing.T, h *authzHarness, u string) { h.slash(t, u, "/audit", "o/r") }},
	{"thread reply", func(t *testing.T, h *authzHarness, u string) { h.message(t, u, "333.444", "keep going on the plan") }},
}

// TestRepoScopeUnmappedDeniedEveryCommand: with enforcement on, an unmapped
// allowlisted sender is denied every command form before any session
// creation, thread recording, or GitHub/authorizer call.
func TestRepoScopeUnmappedDeniedEveryCommand(t *testing.T) {
	for _, tc := range authzCmds {
		t.Run(tc.name, func(t *testing.T) {
			az := &fakeAuthorizer{perm: hub.PermAdmin, ok: true} // would allow if consulted
			h := newAuthzHarness(t, "", az)
			tc.run(t, h, "U2")
			h.awaitDeny(t, unmappedDenyMsg)
			if got := az.snapshot(); len(got) != 0 {
				t.Fatalf("authorizer consulted for unmapped sender: %v", got)
			}
		})
	}
}

// TestRepoScopeMappedDeniedEveryCommand: a mapped sender without the
// required permission is denied every command form with the
// existence-hiding "not authorized for <repo>" reply.
func TestRepoScopeMappedDeniedEveryCommand(t *testing.T) {
	for _, tc := range authzCmds {
		t.Run(tc.name, func(t *testing.T) {
			az := &fakeAuthorizer{perm: hub.PermNone, ok: false}
			h := newAuthzHarness(t, "U1:alice", az)
			tc.run(t, h, "U1")
			h.awaitDeny(t, "not authorized for o/r")
		})
	}
}

// TestRepoScopeReadonlyCanPlanNotWrite: a PermRead grant satisfies the
// read commands (/plan, /audit) but not the write commands (/solve, /fix,
// !solve, /create, thread replies).
func TestRepoScopeReadonlyCanPlanNotWrite(t *testing.T) {
	t.Run("/plan proceeds", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermRead, ok: true}
		h := newAuthzHarness(t, "U1:alice", az)
		h.slash(t, "U1", "/plan", "o/r fix the flaky test")
		waitFor(t, "planner session creation", func() bool {
			creates, _ := h.d.snapshot()
			return len(creates) == 1
		})
		if got := az.snapshot(); len(got) == 0 || got[0] != "alice o/r" {
			t.Fatalf("authorizer calls = %v, want one 'alice o/r' lookup", got)
		}
	})
	t.Run("/audit proceeds", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermRead, ok: true}
		h := newAuthzHarness(t, "U1:alice", az)
		h.slash(t, "U1", "/audit", "o/r")
		waitFor(t, "audit session creation", func() bool {
			creates, _ := h.d.snapshot()
			return len(creates) == 1
		})
	})
	for _, tc := range []authzCmd{
		authzCmds[1], // /solve
		authzCmds[2], // /fix
		authzCmds[3], // !solve
		authzCmds[4], // /create
		authzCmds[6], // thread reply
	} {
		t.Run(tc.name+" denied", func(t *testing.T) {
			az := &fakeAuthorizer{perm: hub.PermRead, ok: true}
			h := newAuthzHarness(t, "U1:alice", az)
			tc.run(t, h, "U1")
			h.awaitDeny(t, "not authorized for o/r")
		})
	}
}

// TestRepoScopeOffKeepsCurrentBehavior: with no authorizer configured,
// unmapped senders keep today's allowlist-only behavior, and the GitHub
// payload carries no attribution for unmapped senders.
func TestRepoScopeOffKeepsCurrentBehavior(t *testing.T) {
	t.Run("unmapped solves without attribution", func(t *testing.T) {
		h := newAuthzHarness(t, "U1:alice", nil)
		h.slash(t, "U2", "/solve", "o/r#42 please hurry")
		waitFor(t, "github comment", func() bool { return len(h.gh.snapshot()) == 1 })
		c := h.gh.snapshot()[0]
		if c.Body != "/solve\nplease hurry" {
			t.Fatalf("comment body = %q, want the unattributed body", c.Body)
		}
	})
	t.Run("mapped solves with attribution", func(t *testing.T) {
		h := newAuthzHarness(t, "U1:alice", nil)
		h.slash(t, "U1", "/solve", "o/r#42 please hurry")
		waitFor(t, "github comment", func() bool { return len(h.gh.snapshot()) == 1 })
		c := h.gh.snapshot()[0]
		want := "/solve\nplease hurry\n\nRequested by @alice via Slack."
		if c.Body != want {
			t.Fatalf("comment body = %q, want %q", c.Body, want)
		}
	})
	t.Run("mapped fix attributes without guidance", func(t *testing.T) {
		h := newAuthzHarness(t, "U1:alice", nil)
		h.message(t, "U1", "222.333", "!fix")
		waitFor(t, "github comment", func() bool { return len(h.gh.snapshot()) == 1 })
		c := h.gh.snapshot()[0]
		want := "/fix\n\nRequested by @alice via Slack."
		if c.Body != want {
			t.Fatalf("comment body = %q, want %q", c.Body, want)
		}
	})
}

// TestRepoScopeAllowedWriteProceeds: a mapped sender with PermWrite runs
// /solve through to the GitHub comment, with @login attribution.
func TestRepoScopeAllowedWriteProceeds(t *testing.T) {
	az := &fakeAuthorizer{perm: hub.PermWrite, ok: true}
	h := newAuthzHarness(t, "U1:alice", az)
	h.slash(t, "U1", "/solve", "o/r#42 please hurry")
	waitFor(t, "github comment", func() bool { return len(h.gh.snapshot()) == 1 })
	c := h.gh.snapshot()[0]
	want := "/solve\nplease hurry\n\nRequested by @alice via Slack."
	if c.Body != want {
		t.Fatalf("comment body = %q, want %q", c.Body, want)
	}
	if got := az.snapshot(); len(got) == 0 || got[0] != "alice o/r" {
		t.Fatalf("authorizer calls = %v, want one 'alice o/r' lookup", got)
	}
}

// TestRepoScopeThreadReplyProceeds: a mapped PermWrite sender's plain reply
// in a planner session thread forwards to the daemon as today.
func TestRepoScopeThreadReplyProceeds(t *testing.T) {
	az := &fakeAuthorizer{perm: hub.PermWrite, ok: true}
	h := newAuthzHarness(t, "U1:alice", az)
	h.message(t, "U1", "333.444", "keep going on the plan")
	waitFor(t, "prompt forwarded", func() bool {
		_, prompts := h.d.snapshot()
		return len(prompts) == 1 && prompts[0].id == "sess-9"
	})
}

// TestNewUserMapParsing pins the startup validation: malformed entries
// (missing colon, empty member ID or empty login) fail New, well-formed
// entries (with whitespace padding and an empty trailing entry) parse.
func TestNewUserMapParsing(t *testing.T) {
	d := &fakeDispatch{}
	for _, bad := range []string{"alice", "U1:", ":alice", "U1:  ,U2:bob"} {
		if _, err := New(Config{AppToken: "xapp-test", Channel: "C1", Dispatch: d, UserMap: bad}); err == nil {
			t.Fatalf("New accepted malformed UserMap %q", bad)
		}
	}
	l, err := New(Config{AppToken: "xapp-test", Channel: "C1", Dispatch: d, UserMap: " U1 : alice ,U2:bob,"})
	if err != nil || l == nil {
		t.Fatalf("New = (%v, %v), want a listener", l, err)
	}
	if login, ok := l.githubLoginFor("U1"); !ok || login != "alice" {
		t.Fatalf("githubLoginFor(U1) = (%q, %v), want (alice, true)", login, ok)
	}
	if login, ok := l.githubLoginFor("U2"); !ok || login != "bob" {
		t.Fatalf("githubLoginFor(U2) = (%q, %v), want (bob, true)", login, ok)
	}
	if _, ok := l.githubLoginFor("U9"); ok {
		t.Fatal("githubLoginFor(U9) = ok, want unmapped")
	}
}

// ---------------------------------------------------------------------------
// in-thread !submit planner draft-chain submission (issue #594)
// ---------------------------------------------------------------------------

type fakeDraftSubmitter struct {
	mu    sync.Mutex
	calls []struct{ id, mode string }
	subs  []hub.PlannerDraftSubmission
	err   error
}

func (f *fakeDraftSubmitter) SubmitPlannerDrafts(_ context.Context, sessionID, mode string) ([]hub.PlannerDraftSubmission, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, struct{ id, mode string }{sessionID, mode})
	return f.subs, f.err
}

func TestBangCommandSubmitTokenMatch(t *testing.T) {
	for _, tc := range []struct {
		text, action, rest string
		ok                 bool
	}{
		{"!submit solve", "submit", "solve", true},
		{"!submit", "submit", "", true},
		{"!submit queue now", "submit", "queue now", true},
		{"!submitish o/r Title", "", "", false},
	} {
		action, rest, ok := bangCommand(tc.text)
		if action != tc.action || rest != tc.rest || ok != tc.ok {
			t.Fatalf("bangCommand(%q) = (%q, %q, %v), want (%q, %q, %v)", tc.text, action, rest, ok, tc.action, tc.rest, tc.ok)
		}
	}
}

// TestBangSubmitSubmitsDraftsAndReplies: "!submit solve" in a session-keyed
// /plan thread submits the session's draft chain in solve mode through the
// DraftSubmitter seam and posts the created-issue summary in-thread.
func TestBangSubmitSubmitsDraftsAndReplies(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDraftSubmitter{subs: []hub.PlannerDraftSubmission{
		{Title: "First issue", IssueNumber: 1, HTMLURL: "https://github.com/o/r/issues/1", Solve: true},
		{Title: "Second issue", IssueNumber: 2, HTMLURL: "https://github.com/o/r/issues/2"},
	}}
	disp := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", disp, th, &fakeTokens{}, "U1")
	l.drafts = d
	drive(t, l, "events_api", "e-submit", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "!submit solve",
	}))
	waitFor(t, "draft submission", func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return len(d.calls) == 1 && d.calls[0].id == "sess-9" && d.calls[0].mode == "solve"
	})
	waitFor(t, "summary reply in thread", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "333.444" && strings.Contains(p.Text, "#1 First issue") &&
				strings.Contains(p.Text, "github.com/o/r/issues/1") && strings.Contains(p.Text, "· /solve") &&
				strings.Contains(p.Text, "#2 Second issue") && !strings.Contains(p.Text, "· queued") {
				return true
			}
		}
		return false
	})
	// The command never forwards as a planner prompt.
	if _, prompts := disp.snapshot(); len(prompts) != 0 {
		t.Fatalf("!submit produced prompts: %v", prompts)
	}
}

// TestBangSubmitQueueMode: "!submit queue" passes mode "queue"; bare
// "!submit" passes "".
func TestBangSubmitQueueMode(t *testing.T) {
	for _, tc := range []struct{ text, mode string }{
		{"!submit queue", "queue"},
		{"!submit", ""},
	} {
		t.Run(tc.text, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			th := newMemThreads()
			_ = th.Put(context.Background(), "sess-7", "C1", "111.222", "")
			d := &fakeDraftSubmitter{subs: []hub.PlannerDraftSubmission{
				{Title: "Queued issue", IssueNumber: 4, HTMLURL: "https://github.com/o/r/issues/4", Queued: true},
			}}
			l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, th, &fakeTokens{}, "U1")
			l.drafts = d
			drive(t, l, "events_api", "e-submit-"+tc.mode, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "111.222", TS: "111.223", Text: tc.text,
			}))
			waitFor(t, "draft submission mode", func() bool {
				d.mu.Lock()
				defer d.mu.Unlock()
				return len(d.calls) == 1 && d.calls[0].id == "sess-7" && d.calls[0].mode == tc.mode
			})
			waitFor(t, "queued summary reply", func() bool {
				for _, p := range slack.snapshot() {
					if p.ThreadTS == "111.222" && strings.Contains(p.Text, "· queued") {
						return true
					}
				}
				return false
			})
		})
	}
}

// TestBangSubmitErrorPaths: unknown mode, non-session threads, unknown
// threads, and a missing DraftSubmitter all land as in-thread usage/error
// replies without touching the submitter.
func TestBangSubmitErrorPaths(t *testing.T) {
	for _, tc := range []struct {
		name, text, threadKey string
		wantErr               string
		noSubmitter           bool
	}{
		{"unknown mode", "!submit merge", "sess-9", "usage: !submit", false},
		{"pr-keyed thread", "!submit", "pr:o/r#8", "only works inside a /plan session thread", false},
		{"issue-keyed thread", "!submit", "issue:o/r#7", "only works inside a /plan session thread", false},
		// The planner-draft reaction seam key ("<session>#draft:<i>#<fp>",
		// issues #647/#656) lives in the "#" notification-root namespace: a
		// reply typed in a draft message's thread must be rejected as "not a
		// session thread" instead of resolving to a bogus session key.
		{"draft seam thread", "!submit", "sess-9#draft:0#0123456789ab", "only works inside a /plan session thread", false},
		{"uncorrelated thread", "!submit", "", "usage: !submit", false},
		{"no submitter", "!submit", "sess-9", "not configured", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			th := newMemThreads()
			if tc.threadKey != "" {
				_ = th.Put(context.Background(), tc.threadKey, "C1", "555.666", "")
			}
			d := &fakeDraftSubmitter{}
			l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, th, &fakeTokens{}, "U1")
			if !tc.noSubmitter {
				l.drafts = d
			}
			drive(t, l, "events_api", "e-submit-err-"+tc.name, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "555.666", TS: "555.667", Text: tc.text,
			}))
			waitFor(t, "error reply in thread", func() bool {
				for _, p := range slack.snapshot() {
					if p.ThreadTS == "555.666" && strings.Contains(p.Text, tc.wantErr) {
						return true
					}
				}
				return false
			})
			d.mu.Lock()
			defer d.mu.Unlock()
			if len(d.calls) != 0 {
				t.Fatalf("error path called the submitter: %v", d.calls)
			}
		})
	}
}

// TestBangSubmitPartialResultsReportError: a submission that created some
// issues and then failed reports the created ones and the error together.
func TestBangSubmitPartialResultsReportError(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-5", "C1", "666.777", "")
	d := &fakeDraftSubmitter{
		subs: []hub.PlannerDraftSubmission{
			{Title: "Created one", IssueNumber: 9, HTMLURL: "https://github.com/o/r/issues/9"},
		},
		err: errors.New(`create issue "second": github api error (422)`),
	}
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, th, &fakeTokens{}, "U1")
	l.drafts = d
	drive(t, l, "events_api", "e-submit-partial", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "666.777", TS: "666.778", Text: "!submit",
	}))
	waitFor(t, "partial summary reply", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "666.777" && strings.Contains(p.Text, "#9 Created one") &&
				strings.Contains(p.Text, "github api error (422)") {
				return true
			}
		}
		return false
	})
}

// TestBangSubmitishForwardsAsPrompt: "!submitish" is not the exact !submit
// token, so it keeps forwarding as a plain planner prompt.
func TestBangSubmitishForwardsAsPrompt(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-3", "C1", "888.999", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	drive(t, l, "events_api", "e-submitish", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "888.999", TS: "888.1000", Text: "!submitish keep drafting",
	}))
	waitFor(t, "prompt forward", func() bool {
		_, p := d.snapshot()
		return len(p) == 1 && p[0].id == "sess-3" && p[0].prompt == "!submitish keep drafting"
	})
}

// TestBangSubmitEnforcesRepoWriteScope pins the issue #584 gate on !submit:
// creating issues (and /solve-dispatching them) with the hub's GitHub App
// token requires PermWrite+ on the session's repo, so an unmapped or
// read-only sender is denied before the submitter is ever called, while a
// PermWrite sender proceeds.
func TestBangSubmitEnforcesRepoWriteScope(t *testing.T) {
	t.Run("read-only denied", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermRead, ok: true}
		h := newAuthzHarness(t, "U1:alice", az)
		d := &fakeDraftSubmitter{subs: []hub.PlannerDraftSubmission{
			{Title: "Should not happen", IssueNumber: 1, HTMLURL: "https://github.com/o/r/issues/1"},
		}}
		h.l.drafts = d
		h.message(t, "U1", "333.444", "!submit solve")
		h.awaitDeny(t, "not authorized for o/r")
		d.mu.Lock()
		defer d.mu.Unlock()
		if len(d.calls) != 0 {
			t.Fatalf("read-only sender reached the submitter: %v", d.calls)
		}
		if got := az.snapshot(); len(got) == 0 || got[0] != "alice o/r" {
			t.Fatalf("authorizer calls = %v, want one 'alice o/r' lookup", got)
		}
	})
	t.Run("unmapped denied", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermAdmin, ok: true} // would allow if consulted
		h := newAuthzHarness(t, "", az)
		d := &fakeDraftSubmitter{}
		h.l.drafts = d
		h.message(t, "U2", "333.444", "!submit")
		h.awaitDeny(t, unmappedDenyMsg)
		d.mu.Lock()
		defer d.mu.Unlock()
		if len(d.calls) != 0 {
			t.Fatalf("unmapped sender reached the submitter: %v", d.calls)
		}
	})
	t.Run("write allowed", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermWrite, ok: true}
		h := newAuthzHarness(t, "U1:alice", az)
		d := &fakeDraftSubmitter{subs: []hub.PlannerDraftSubmission{
			{Title: "Queued issue", IssueNumber: 4, HTMLURL: "https://github.com/o/r/issues/4", Queued: true},
		}}
		h.l.drafts = d
		h.message(t, "U1", "333.444", "!submit queue")
		waitFor(t, "draft submission", func() bool {
			d.mu.Lock()
			defer d.mu.Unlock()
			return len(d.calls) == 1 && d.calls[0].id == "sess-9" && d.calls[0].mode == "queue"
		})
	})
}

// TestBangSubmitReportsReusedIssues: an issue an earlier submission already
// created (a retried partial batch) is reported as already submitted instead
// of being shown as newly created.
func TestBangSubmitReportsReusedIssues(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-4", "C1", "444.555", "")
	d := &fakeDraftSubmitter{subs: []hub.PlannerDraftSubmission{
		{Title: "Parent issue", IssueNumber: 7, HTMLURL: "https://github.com/o/r/issues/7", Reused: true},
	}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, th, &fakeTokens{}, "U1")
	l.drafts = d
	drive(t, l, "events_api", "e-submit-reused", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "444.555", TS: "444.556", Text: "!submit",
	}))
	waitFor(t, "reused summary reply", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "444.555" && strings.Contains(p.Text, "#7 Parent issue") &&
				strings.Contains(p.Text, "already submitted") {
				return true
			}
		}
		return false
	})
}

// TestBangSubmitReportsBlockedRedispatch: a re-dispatch refused by the
// dependency gate (issue #732) is reported with its blockers, not a bare
// "already submitted".
func TestBangSubmitReportsBlockedRedispatch(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-8", "C1", "888.111", "")
	l := newTestListener(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, th, &fakeTokens{}, "U1")
	l.drafts = &fakeDraftSubmitter{subs: []hub.PlannerDraftSubmission{
		// BlockedBy embeds raw task titles: markup in a title must be escaped
		// before it reaches the Slack message (#737 review).
		{Title: "Target", IssueNumber: 8, HTMLURL: "https://github.com/o/r/issues/8", Reused: true, BlockedBy: `task-dep ("<!channel>", submitted)`},
	}}
	drive(t, l, "events_api", "e-submit-blocked", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "888.111", TS: "888.112", Text: "!submit solve",
	}))
	waitFor(t, "blocked summary reply", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "888.111" && strings.Contains(p.Text, "/solve blocked") && strings.Contains(p.Text, "task-dep") {
				if strings.Contains(p.Text, "<!channel>") {
					return false // raw markup leaked into the message
				}
				return strings.Contains(p.Text, "&lt;!channel&gt;")
			}
		}
		return false
	})
}

// TestSubmitSuffixBlockedWithQueueLabelFailure: the dependency gate's
// create-branch path can set BlockedBy AND QueueLabelFailed together (the
// issue was created, /solve was refused, and the queued-solve label failed).
// The suffix must surface both outcomes — the queued-solve failure must not
// be silently dropped by the BlockedBy branch (#737 review).
func TestSubmitSuffixBlockedWithQueueLabelFailure(t *testing.T) {
	sub := hub.PlannerDraftSubmission{Title: "Target", IssueNumber: 9, HTMLURL: "https://github.com/o/r/issues/9", BlockedBy: `task-dep ("Dep", submitted)`, QueueLabelFailed: true}
	got := submitSuffix(sub)
	if !strings.Contains(got, "/solve blocked") || !strings.Contains(got, "task-dep") {
		t.Fatalf("submitSuffix(%+v) = %q, want the blockers named", sub, got)
	}
	if !strings.Contains(got, "NOT queued") {
		t.Fatalf("submitSuffix(%+v) = %q, want the queued-solve label failure surfaced alongside the blockers", sub, got)
	}
	// The #833 contract: the not-queued branches must keep the manual re-run
	// guidance — pin the retained string so dropping the else-branch text
	// fails the test even if "NOT queued" survives.
	if !strings.Contains(got, "re-run !submit after they close") {
		t.Fatalf("submitSuffix(%+v) = %q, want the retained manual re-run guidance on the label-failure path", sub, got)
	}
	// Control: a plain blocked submission must not claim a label failure.
	plain := hub.PlannerDraftSubmission{Title: "Target", IssueNumber: 9, HTMLURL: "https://github.com/o/r/issues/9", BlockedBy: `task-dep ("Dep", submitted)`}
	if got := submitSuffix(plain); strings.Contains(got, "NOT queued") {
		t.Fatalf("submitSuffix(%+v) = %q, must not report a queued-solve label failure", plain, got)
	}
}

// TestSubmitSuffixBlockedQueued: a freshly-created, dependency-gated issue
// that landed on the queued-solve queue (BlockedBy + Queued, issue #833) is
// dispatched automatically when the blockers close — the suffix must report
// the queued outcome and must NOT tell the user to re-run !submit.
func TestSubmitSuffixBlockedQueued(t *testing.T) {
	// Markup in a blocker title must stay escaped (same rule as #737 review).
	sub := hub.PlannerDraftSubmission{Title: "Target", IssueNumber: 10, HTMLURL: "https://github.com/o/r/issues/10", BlockedBy: `task-dep ("<!channel>", submitted)`, Queued: true}
	got := submitSuffix(sub)
	if !strings.Contains(got, "queued") || !strings.Contains(got, "automatically") {
		t.Fatalf("submitSuffix(%+v) = %q, want the queued auto-dispatch wording", sub, got)
	}
	if !strings.Contains(got, "task-dep") || strings.Contains(got, "<!channel>") {
		t.Fatalf("submitSuffix(%+v) = %q, want the escaped blockers named", sub, got)
	}
	if strings.Contains(got, "re-run !submit") {
		t.Fatalf("submitSuffix(%+v) = %q, a queued gated create must not ask for a manual re-run", sub, got)
	}
}

// TestSubmitSuffixBlockedReusedNotQueued: the reuse-branch blocked
// re-dispatch (BlockedBy + Reused, no Queued, issue #833) genuinely needs
// manual action — keep the re-run guidance and do not claim queued.
func TestSubmitSuffixBlockedReusedNotQueued(t *testing.T) {
	sub := hub.PlannerDraftSubmission{Title: "Target", IssueNumber: 11, HTMLURL: "https://github.com/o/r/issues/11", Reused: true, BlockedBy: `task-dep ("Dep", submitted)`}
	got := submitSuffix(sub)
	if !strings.Contains(got, "re-run !submit after they close") {
		t.Fatalf("submitSuffix(%+v) = %q, want the manual re-run guidance", sub, got)
	}
	if strings.Contains(got, "automatically") {
		t.Fatalf("submitSuffix(%+v) = %q, a blocked re-dispatch is not queued and must not claim auto-dispatch", sub, got)
	}
}

// TestSubmitSuffixBlockedReusedQueued: a solve-mode re-dispatch refusal on
// the reuse branch can carry Queued: true from the ledger's QueuedDispatched
// (pkg/hub/tasksubmit.go reuse branch). The issue genuinely carries the
// queued-solve label, so the queued auto-dispatch wording is accurate here
// (issue #836 review) — pin it and pin that no manual re-run is asked for.
func TestSubmitSuffixBlockedReusedQueued(t *testing.T) {
	sub := hub.PlannerDraftSubmission{Title: "Target", IssueNumber: 12, HTMLURL: "https://github.com/o/r/issues/12", Reused: true, Queued: true, BlockedBy: `task-dep ("Dep", submitted)`}
	got := submitSuffix(sub)
	if !strings.Contains(got, "queued") || !strings.Contains(got, "automatically") {
		t.Fatalf("submitSuffix(%+v) = %q, want the queued auto-dispatch wording", sub, got)
	}
	if strings.Contains(got, "re-run !submit") {
		t.Fatalf("submitSuffix(%+v) = %q, a queued blocked re-dispatch must not ask for a manual re-run", sub, got)
	}
}

// ---------------------------------------------------------------------------
// in-thread !close session close (issue #632)
// ---------------------------------------------------------------------------

// TestBangCommandCloseTokenMatch: "!close" is the exact command token;
// "!closey" and other lookalikes are plain planner prompts.
func TestBangCommandCloseTokenMatch(t *testing.T) {
	for _, tc := range []struct {
		text, action, rest string
		ok                 bool
	}{
		{"!close", "close", "", true},
		{"  !close  ", "close", "", true},
		{"!close now", "close", "now", true},
		{"!closey", "", "", false},
	} {
		action, rest, ok := bangCommand(tc.text)
		if action != tc.action || rest != tc.rest || ok != tc.ok {
			t.Fatalf("bangCommand(%q) = (%q, %q, %v), want (%q, %q, %v)", tc.text, action, rest, ok, tc.action, tc.rest, tc.ok)
		}
	}
}

// TestBangCloseClosesSessionAndReplies: "!close" in a session-keyed /plan
// thread closes the linked session through the dispatch surface and posts
// the confirmation with the session deep link in-thread.
func TestBangCloseClosesSessionAndReplies(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1", func(c *Config) {
		c.PublicURL = "https://hub.example"
	})
	drive(t, l, "events_api", "e-close", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "!close",
	}))
	waitFor(t, "close dispatch", func() bool {
		return len(d.closedSnapshot()) == 1 && d.closedSnapshot()[0] == "sess-9"
	})
	waitFor(t, "confirmation reply in thread", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "333.444" && strings.Contains(p.Text, "Closed the session") &&
				strings.Contains(p.Text, "https://hub.example/#s/sess-9") {
				return true
			}
		}
		return false
	})
	// The command never forwards as a planner prompt.
	if _, prompts := d.snapshot(); len(prompts) != 0 {
		t.Fatalf("!close produced prompts: %v", prompts)
	}
}

// TestBangCloseReportsFailures: a dispatch close error (e.g. unknown
// session 404) is surfaced in-thread instead of the success confirmation.
func TestBangCloseReportsFailures(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "777.888", "")
	d := &fakeDispatch{closeErrs: []error{&hub.DispatchError{Status: http.StatusNotFound, Message: "session not found"}}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	drive(t, l, "events_api", "e-close-err", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "777.888", TS: "777.889", Text: "!close",
	}))
	waitFor(t, "close error reply in thread", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "777.888" && strings.Contains(p.Text, "could not close the session") &&
				strings.Contains(p.Text, "session not found") {
				return true
			}
		}
		return false
	})
}

// TestBangCloseErrorPaths: pr:/issue:/repo#N-keyed and uncorrelated threads
// land as in-thread usage replies without any close dispatch.
func TestBangCloseErrorPaths(t *testing.T) {
	for _, tc := range []struct {
		name, threadKey, wantErr string
	}{
		{"pr-keyed thread", "pr:o/r#8", "only works inside a /plan session thread"},
		{"issue-keyed thread", "issue:o/r#7", "only works inside a /plan session thread"},
		{"uncorrelated thread", "", "usage: !close"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			th := newMemThreads()
			if tc.threadKey != "" {
				_ = th.Put(context.Background(), tc.threadKey, "C1", "555.666", "")
			}
			d := &fakeDispatch{}
			l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
			drive(t, l, "events_api", "e-close-err-"+tc.name, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "555.666", TS: "555.667", Text: "!close",
			}))
			waitFor(t, "usage reply in thread", func() bool {
				for _, p := range slack.snapshot() {
					if p.ThreadTS == "555.666" && strings.Contains(p.Text, tc.wantErr) {
						return true
					}
				}
				return false
			})
			if got := d.closedSnapshot(); len(got) != 0 {
				t.Fatalf("usage path closed sessions: %v", got)
			}
		})
	}
}

// TestBangCloseEnforcesRepoWriteScope pins the issue #584 gate on !close:
// closing a session requires PermWrite+ on the session's repo, so an unmapped
// or read-only sender is denied before the dispatch surface is called, while
// a PermWrite sender closes the session.
func TestBangCloseEnforcesRepoWriteScope(t *testing.T) {
	t.Run("read-only denied", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermRead, ok: true}
		h := newAuthzHarness(t, "U1:alice", az)
		h.message(t, "U1", "333.444", "!close")
		h.awaitDeny(t, "not authorized for o/r")
		if got := h.d.closedSnapshot(); len(got) != 0 {
			t.Fatalf("read-only sender closed sessions: %v", got)
		}
		if got := az.snapshot(); len(got) == 0 || got[0] != "alice o/r" {
			t.Fatalf("authorizer calls = %v, want one 'alice o/r' lookup", got)
		}
	})
	t.Run("unmapped denied", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermAdmin, ok: true} // would allow if consulted
		h := newAuthzHarness(t, "", az)
		h.message(t, "U2", "333.444", "!close")
		h.awaitDeny(t, unmappedDenyMsg)
		if got := h.d.closedSnapshot(); len(got) != 0 {
			t.Fatalf("unmapped sender closed sessions: %v", got)
		}
	})
	t.Run("write allowed", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermWrite, ok: true}
		h := newAuthzHarness(t, "U1:alice", az)
		h.message(t, "U1", "333.444", "!close")
		waitFor(t, "close dispatch", func() bool {
			return len(h.d.closedSnapshot()) == 1 && h.d.closedSnapshot()[0] == "sess-9"
		})
	})
}

// TestBangCloseishForwardsAsPrompt: "!closey" is not the exact !close token,
// so it keeps forwarding as a plain planner prompt.
func TestBangCloseishForwardsAsPrompt(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-3", "C1", "888.999", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	drive(t, l, "events_api", "e-closeish", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "888.999", TS: "888.1000", Text: "!closey the logs later",
	}))
	waitFor(t, "prompt forward", func() bool {
		_, p := d.snapshot()
		return len(p) == 1 && p[0].id == "sess-3" && p[0].prompt == "!closey the logs later"
	})
	if got := d.closedSnapshot(); len(got) != 0 {
		t.Fatalf("!closey closed sessions: %v", got)
	}
}

// ---------------------------------------------------------------------------
// in-thread !pause session pause (issue #776)
// ---------------------------------------------------------------------------

// TestBangCommandPauseTokenMatch: "!pause" is the exact command token;
// "!pausey" and other lookalikes are plain planner prompts.
func TestBangCommandPauseTokenMatch(t *testing.T) {
	for _, tc := range []struct {
		text, action, rest string
		ok                 bool
	}{
		{"!pause", "pause", "", true},
		{"  !pause  ", "pause", "", true},
		{"!pause now", "pause", "now", true},
		{"!pausey", "", "", false},
	} {
		action, rest, ok := bangCommand(tc.text)
		if action != tc.action || rest != tc.rest || ok != tc.ok {
			t.Fatalf("bangCommand(%q) = (%q, %q, %v), want (%q, %q, %v)", tc.text, action, rest, ok, tc.action, tc.rest, tc.ok)
		}
	}
}

// TestBangPausePausesSessionAndReplies: "!pause" in a session-keyed /plan
// thread pauses the linked session through the dispatch surface and posts
// the confirmation with the session deep link and resume hint in-thread.
func TestBangPausePausesSessionAndReplies(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "333.444", "")
	d := &fakeDispatch{}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1", func(c *Config) {
		c.PublicURL = "https://hub.example"
		c.AutoResume = true
	})
	drive(t, l, "events_api", "e-pause", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "333.444", TS: "333.445", Text: "!pause",
	}))
	waitFor(t, "pause dispatch", func() bool {
		return len(d.pausedSnapshot()) == 1 && d.pausedSnapshot()[0] == "sess-9"
	})
	waitFor(t, "confirmation reply in thread", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "333.444" && strings.Contains(p.Text, "Paused the session") &&
				strings.Contains(p.Text, "https://hub.example/#s/sess-9") &&
				strings.Contains(p.Text, "reply here later and I'll resume it") {
				return true
			}
		}
		return false
	})
	// The command never forwards as a planner prompt.
	if _, prompts := d.snapshot(); len(prompts) != 0 {
		t.Fatalf("!pause produced prompts: %v", prompts)
	}
}

// TestBangPauseResumeLinkWordingWhenAutoResumeOff: with auto-resume off the
// confirmation offers the resume link instead of promising an auto-resume.
func TestBangPauseResumeLinkWordingWhenAutoResumeOff(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "444.555", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	drive(t, l, "events_api", "e-pause-norez", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "444.555", TS: "444.556", Text: "!pause",
	}))
	waitFor(t, "confirmation reply in thread", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "444.555" && strings.Contains(p.Text, "Paused the session") &&
				strings.Contains(p.Text, "reply here later for the resume link") {
				return true
			}
		}
		return false
	})
}

// TestBangPauseReportsFailures: a dispatch pause error (e.g. unknown
// session 404) is surfaced in-thread instead of the success confirmation.
func TestBangPauseReportsFailures(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-9", "C1", "777.888", "")
	d := &fakeDispatch{pauseErrs: []error{&hub.DispatchError{Status: http.StatusNotFound, Message: "session not found"}}}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	drive(t, l, "events_api", "e-pause-err", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "777.888", TS: "777.889", Text: "!pause",
	}))
	waitFor(t, "pause error reply in thread", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "777.888" && strings.Contains(p.Text, "could not pause the session") &&
				strings.Contains(p.Text, "session not found") {
				return true
			}
		}
		return false
	})
}

// TestBangPauseErrorPaths: pr:/issue:/repo#N-keyed and uncorrelated threads
// land as in-thread usage replies without any pause dispatch.
func TestBangPauseErrorPaths(t *testing.T) {
	for _, tc := range []struct {
		name, threadKey, wantErr string
	}{
		{"pr-keyed thread", "pr:o/r#8", "only works inside a /plan session thread"},
		{"issue-keyed thread", "issue:o/r#7", "only works inside a /plan session thread"},
		{"uncorrelated thread", "", "usage: !pause"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &slackFake{}
			srv := newFakeServer(t, slack)
			th := newMemThreads()
			if tc.threadKey != "" {
				_ = th.Put(context.Background(), tc.threadKey, "C1", "555.666", "")
			}
			d := &fakeDispatch{}
			l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
			drive(t, l, "events_api", "e-pause-err-"+tc.name, eventsAPI(messageEvent{
				User: "U1", Channel: "C1", ThreadTS: "555.666", TS: "555.667", Text: "!pause",
			}))
			waitFor(t, "usage reply in thread", func() bool {
				for _, p := range slack.snapshot() {
					if p.ThreadTS == "555.666" && strings.Contains(p.Text, tc.wantErr) {
						return true
					}
				}
				return false
			})
			if got := d.pausedSnapshot(); len(got) != 0 {
				t.Fatalf("usage path paused sessions: %v", got)
			}
		})
	}
}

// TestBangPauseEnforcesRepoWriteScope pins the issue #584 gate on !pause:
// pausing a session requires PermWrite+ on the session's repo, so an unmapped
// or read-only sender is denied before the dispatch surface is called, while
// a PermWrite sender pauses the session.
func TestBangPauseEnforcesRepoWriteScope(t *testing.T) {
	t.Run("read-only denied", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermRead, ok: true}
		h := newAuthzHarness(t, "U1:alice", az)
		h.message(t, "U1", "333.444", "!pause")
		h.awaitDeny(t, "not authorized for o/r")
		if got := h.d.pausedSnapshot(); len(got) != 0 {
			t.Fatalf("read-only sender paused sessions: %v", got)
		}
		if got := az.snapshot(); len(got) == 0 || got[0] != "alice o/r" {
			t.Fatalf("authorizer calls = %v, want one 'alice o/r' lookup", got)
		}
	})
	t.Run("unmapped denied", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermAdmin, ok: true} // would allow if consulted
		h := newAuthzHarness(t, "", az)
		h.message(t, "U2", "333.444", "!pause")
		h.awaitDeny(t, unmappedDenyMsg)
		if got := h.d.pausedSnapshot(); len(got) != 0 {
			t.Fatalf("unmapped sender paused sessions: %v", got)
		}
	})
	t.Run("write allowed", func(t *testing.T) {
		az := &fakeAuthorizer{perm: hub.PermWrite, ok: true}
		h := newAuthzHarness(t, "U1:alice", az)
		h.message(t, "U1", "333.444", "!pause")
		waitFor(t, "pause dispatch", func() bool {
			return len(h.d.pausedSnapshot()) == 1 && h.d.pausedSnapshot()[0] == "sess-9"
		})
	})
}

// TestBangPauseyForwardsAsPrompt: "!pausey" is not the exact !pause token,
// so it keeps forwarding as a plain planner prompt.
func TestBangPauseyForwardsAsPrompt(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	th := newMemThreads()
	_ = th.Put(context.Background(), "sess-3", "C1", "888.999", "")
	d := &fakeDispatch{}
	l := newTestListener(t, srv.URL, "http://unused.invalid", d, th, &fakeTokens{}, "U1")
	drive(t, l, "events_api", "e-pausey", eventsAPI(messageEvent{
		User: "U1", Channel: "C1", ThreadTS: "888.999", TS: "888.1000", Text: "!pausey when we get to the logs",
	}))
	waitFor(t, "prompt forward", func() bool {
		_, p := d.snapshot()
		return len(p) == 1 && p[0].id == "sess-3" && p[0].prompt == "!pausey when we get to the logs"
	})
	if got := d.pausedSnapshot(); len(got) != 0 {
		t.Fatalf("!pausey paused sessions: %v", got)
	}
}
