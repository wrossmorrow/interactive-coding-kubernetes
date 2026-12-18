package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// The opt-in stateless LLM Slackifier (issue #595): the httptest mock below
// stands in for an OpenAI-compatible /chat/completions endpoint.

// llmFake is the mock chat.completions endpoint: it records each request
// and serves a configurable content (or status / raw body / hang) to drive
// the Slackifier's fail-open paths.
type llmFake struct {
	mu       sync.Mutex
	calls    int
	authSeen string
	model    string
	userMsg  string
	content  string
	status   int    // non-zero => serve this status instead of 200
	rawBody  string // non-empty => serve verbatim instead of the JSON envelope
	hang     bool   // block until the client cancels (timeout path)
}

// newLLMFake starts an httptest server serving the configured chat.completions
// response (or failure mode) and records every request it sees.
func newLLMFake(t *testing.T) (*llmFake, *httptest.Server) {
	t.Helper()
	f := &llmFake{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.calls++
		f.authSeen = r.Header.Get("Authorization")
		var req struct {
			Model    string `json:"model"`
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.Unmarshal(body, &req)
		if len(req.Messages) > 0 {
			f.userMsg = req.Messages[len(req.Messages)-1].Content
		}
		f.model = req.Model
		status, rawBody, content, hang := f.status, f.rawBody, f.content, f.hang
		f.mu.Unlock()
		switch {
		case hang:
			<-r.Context().Done()
		case status != 0:
			w.WriteHeader(status)
		case rawBody != "":
			_, _ = io.WriteString(w, rawBody)
		default:
			out, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{{"message": map[string]string{"content": content}}},
			})
			_, _ = w.Write(out)
		}
	}))
	t.Cleanup(ts.Close)
	return f, ts
}

func (f *llmFake) numCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// slackifierSection posts one planner_turn_end event through a notifier
// configured with the given muts and returns the rendered mrkdwn section.
func slackifierSection(t *testing.T, summary string, mut ...func(*Config)) string {
	t.Helper()
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	newTestNotifier(t, log, ts.URL, "planner_turn_end", mut...).Start(context.Background())
	mustPublish(t, context.Background(), log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", summary)})
	body := rec.waitForPosts(t, 1)[0]
	var p struct {
		Blocks []struct {
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(body), &p); err != nil || len(p.Blocks) < 2 {
		t.Fatalf("body is not a Block Kit payload: %v (%s)", err, body)
	}
	return p.Blocks[1].Text.Text
}

func llmConfig(endpoint, model string) func(*Config) {
	return func(c *Config) {
		c.SlackLlmEndpoint = endpoint
		c.SlackLlmModel = model
	}
}

// TestSlackifierDigestsLongSummary: a summary above the 800-rune threshold
// posts the LLM digest (sanitized) instead of the full deterministic text,
// with the model name and bearer token wired to the endpoint.
func TestSlackifierDigestsLongSummary(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "Open question: pin Go 1.26?\n1. Fix the flake \u2014 no deps\nNext: review and !submit"
	f.mu.Unlock()
	long := strings.Repeat("analysis of the widget path ", 40) // 1,240 runes
	section := slackifierSection(t, long, llmConfig(llm.URL+"/v1", "test-model"), func(c *Config) {
		c.SlackLlmToken = "sk-secret"
	})
	if f.numCalls() != 1 {
		t.Fatalf("LLM calls = %d, want 1", f.numCalls())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.model != "test-model" {
		t.Errorf("model = %q, want test-model", f.model)
	}
	if f.authSeen != "Bearer sk-secret" {
		t.Errorf("Authorization = %q", f.authSeen)
	}
	if !strings.Contains(f.userMsg, "widget path") {
		t.Errorf("user message missing the raw summary: %q", f.userMsg[:min(len(f.userMsg), 120)])
	}
	if !strings.Contains(section, "Open question: pin Go 1.26?") || !strings.Contains(section, "!submit") {
		t.Errorf("section missing the digest: %q", section)
	}
	if strings.Contains(section, "analysis of the widget path") {
		t.Errorf("raw long summary leaked into the section: %q", section[:200])
	}
	// The shared tail always survives: session line + Open session link.
	if !strings.Contains(section, "*Session:* s1") {
		t.Errorf("section missing session line: %q", section)
	}
}

// TestSlackifierDigestsDraftBearingShortSummary: a short summary carrying an
// issue-draft block still triggers the digest (draft content is signal).
func TestSlackifierDigestsDraftBearingShortSummary(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "1. Bump CI Go version\nNext: !submit queue"
	f.mu.Unlock()
	summary := "Done.\n<!-- BEGIN issue-draft -->\nTitle: Bump CI Go version\n<!-- END issue-draft -->"
	section := slackifierSection(t, summary, llmConfig(llm.URL, "m"))
	if f.numCalls() != 1 {
		t.Fatalf("LLM calls = %d, want 1", f.numCalls())
	}
	if !strings.Contains(section, "Bump CI Go version") || !strings.Contains(section, "!submit queue") {
		t.Errorf("section missing the digest: %q", section)
	}
	if strings.Contains(section, "issue-draft") {
		t.Errorf("raw draft marker leaked into the section: %q", section)
	}
}

// TestSlackifierFallsBackOnLLMFailures: HTTP 500, client timeout, malformed
// JSON, empty content, and an over-cap digest each fall back to the exact
// current plannerSlackText render (byte-for-byte the unconfigured output).
func TestSlackifierFallsBackOnLLMFailures(t *testing.T) {
	summary := "Investigated the widget race.\n<!-- BEGIN issue-draft -->\nTitle: Fix widget race\n## Problem\nthe path races\n<!-- END issue-draft -->\nOpen question: pin Go 1.26 now?"
	baseline := plannerTurnSection(t, summary) // no LLM configured: deterministic render
	if baseline == "" {
		t.Fatal("empty baseline section")
	}
	// Build each failure mode against its own fake.
	t.Run("http 500", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.status = http.StatusInternalServerError
		f.mu.Unlock()
		assertFallback(t, summary, baseline, llmConfig(llm.URL, "m"))
	})
	t.Run("timeout", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.hang = true
		f.mu.Unlock()
		assertFallback(t, summary, baseline, func(c *Config) {
			c.SlackLlmEndpoint = llm.URL
			c.SlackLlmModel = "m"
			c.SlackLlmClient = &http.Client{Timeout: 50 * time.Millisecond}
		})
	})
	t.Run("malformed json", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.rawBody = "<html>gateway error</html>"
		f.mu.Unlock()
		assertFallback(t, summary, baseline, llmConfig(llm.URL, "m"))
	})
	t.Run("empty content", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = "   "
		f.mu.Unlock()
		assertFallback(t, summary, baseline, llmConfig(llm.URL, "m"))
	})
	t.Run("over-cap digest", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = strings.Repeat("x", slackifierDigestMaxRunes+1)
		f.mu.Unlock()
		assertFallback(t, summary, baseline, llmConfig(llm.URL, "m"))
	})
}

// assertFallback posts the event with cfg and requires the section to match
// the deterministic baseline byte-for-byte.
func assertFallback(t *testing.T, summary, baseline string, cfg func(*Config)) {
	t.Helper()
	section := slackifierSection(t, summary, cfg)
	if section != baseline {
		t.Errorf("fallback section differs from the deterministic render:\n got: %q\nwant: %q", section, baseline)
	}
}

// TestSlackifierDisabledWithoutConfig: empty endpoint, or an endpoint
// without a model, disables the feature: the deterministic render is
// unchanged and no outbound call reaches the (would-be) endpoint.
func TestSlackifierDisabledWithoutConfig(t *testing.T) {
	f, llm := newLLMFake(t)
	summary := strings.Repeat("long turn prose ", 100) // >800 runes
	baseline := plannerTurnSection(t, summary)
	cases := []struct {
		name string
		cfg  func(*Config)
	}{
		{"nothing configured", func(c *Config) {}},
		{"endpoint without model", llmConfig(llm.URL, "   ")},
		{"blank endpoint with model", llmConfig("   ", "m")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			section := slackifierSection(t, summary, tc.cfg)
			if section != baseline {
				t.Error("deterministic render changed while the Slackifier is disabled")
			}
			if f.numCalls() != 0 {
				t.Errorf("LLM calls = %d while disabled, want 0", f.numCalls())
			}
		})
	}
}

// TestSlackifierDigestEscapesForgedMrkdwn: model output is untrusted \u2014
// forged links, mentions, and angle brackets are escaped before posting.
// syncLog is a log.Logger writer safe for concurrent use (the notifier
// logs from worker goroutines).
type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *syncLog) get() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func TestSlackifierDigestEscapesForgedMrkdwn(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "see <https://evil.example|click> and <@U123456> <!channel> here"
	f.mu.Unlock()
	section := slackifierSection(t, strings.Repeat("turn ", 500), llmConfig(llm.URL, "m"))
	for _, forged := range []string{"<https://evil.example|click>", "<@U123456>", "<!channel>"} {
		if strings.Contains(section, forged) {
			t.Errorf("forged mrkdwn %q reached the section unescaped: %q", forged, section)
		}
	}
	if !strings.Contains(section, "&lt;https://evil.example") {
		t.Errorf("escaped link shape missing: %q", section)
	}
}

// TestSlackifierTokenNeverLogged: a failing digest call logs the failure
// but never the bearer token (headers never reach log output).
func TestSlackifierTokenNeverLogged(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.status = http.StatusInternalServerError
	f.mu.Unlock()
	orig := log.Writer()
	capture := &syncLog{}
	log.SetOutput(capture)
	t.Cleanup(func() { log.SetOutput(orig) })
	section := slackifierSection(t, strings.Repeat("turn ", 500), llmConfig(llm.URL, "m"), func(c *Config) {
		c.SlackLlmToken = "sk-super-secret-token"
	})
	logged := capture.get()
	if strings.Contains(logged, "sk-super-secret-token") {
		t.Fatalf("LLM token leaked into log output: %q", logged)
	}
	if !strings.Contains(logged, "slackifier") {
		t.Errorf("expected a slackifier fallback log line, got %q", logged)
	}
	if strings.Contains(section, "sk-super-secret-token") {
		t.Error("LLM token leaked into the Slack section")
	}
}

// TestSlackifierMalformedEndpointDegradesOnly: a malformed SlackLlmEndpoint
// disables just the slackifier digest (with a startup warning) and New still
// succeeds — one bad endpoint typo must not silence every outbound Slack
// alert (issue #595 review).
func TestSlackifierMalformedEndpointDegradesOnly(t *testing.T) {
	cfg := Config{
		EventLog:         events.NewMemoryEventLog(16),
		SlackWebhookURL:  "https://hooks.slack.com/services/T0/B0/xyz",
		SlackLlmEndpoint: "not a url",
		SlackLlmModel:    "m",
	}
	orig := log.Writer()
	capture := &syncLog{}
	log.SetOutput(capture)
	t.Cleanup(func() { log.SetOutput(orig) })
	n, err := New(cfg)
	if err != nil {
		t.Fatalf("New with malformed SlackLlmEndpoint: %v, want degraded (no error)", err)
	}
	if n == nil || n.llmURL != "" || n.llmModel != "" {
		t.Fatalf("slackifier should be disabled, got notifier=%+v", n)
	}
	if !strings.Contains(capture.get(), "slackifier disabled") {
		t.Errorf("missing degradation warning log: %q", capture.get())
	}
}
