package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// recorder is the httptest Slack sink: it records every received body and
// can be told to fail (status) for the failure-isolation tests.
type recorder struct {
	mu      sync.Mutex
	bodies  []string
	status  int // non-zero => reply with this status instead of 200
	arrived chan struct{}
}

func newRecorder(t *testing.T) (*recorder, *httptest.Server) {
	t.Helper()
	r := &recorder{arrived: make(chan struct{}, 64)}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", req.Method)
		}
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.bodies = append(r.bodies, string(body))
		status := r.status
		r.mu.Unlock()
		select {
		case r.arrived <- struct{}{}:
		default:
		}
		if status != 0 {
			w.WriteHeader(status)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ts.Close)
	return r, ts
}

func (r *recorder) setStatus(status int) {
	r.mu.Lock()
	r.status = status
	r.mu.Unlock()
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.bodies)
}

// waitForPosts blocks until at least n posts arrived (or fails the test).
func (r *recorder) waitForPosts(t *testing.T, n int) []string {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		if r.count() >= n {
			r.mu.Lock()
			defer r.mu.Unlock()
			return append([]string(nil), r.bodies...)
		}
		select {
		case <-r.arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for %d posts, got %d", n, r.count())
		}
	}
}

// expectQuiet fails if any post arrives within a short grace window.
//
// The handler appends to bodies before pushing a token to r.arrived, and
// waitForPosts returns via the count check without draining the channel, so
// a stale token from an earlier post can still be buffered here. Treat a
// receive that did not grow r.count() as stale and keep draining. The
// handler's send is non-blocking (tokens can be dropped when the channel is
// full), so also poll r.count() on a short tick; the total wait stays bounded
// to the grace window.
func (r *recorder) expectQuiet(t *testing.T) {
	t.Helper()
	before := r.count()
	deadline := time.After(150 * time.Millisecond)
	tick := time.NewTicker(15 * time.Millisecond)
	defer tick.Stop()
	for {
		if r.count() > before {
			t.Fatalf("unexpected post to slack sink (bodies: %v)", r.snapshot())
		}
		select {
		case <-r.arrived:
			// Stale token: discard and keep draining (the count check above
			// tells us whether this receive corresponded to a real post).
		case <-tick.C:
			// Re-check r.count() in case the handler's token send was dropped.
		case <-deadline:
			// Final check: a post landing after the last loop-top check
			// (and racing the deadline for select) must never be silently
			// accepted as quiet.
			if r.count() > before {
				t.Fatalf("unexpected post to slack sink (bodies: %v)", r.snapshot())
			}
			return
		}
	}
}

// TestExpectQuietDrainsStaleArrivedTokens is the regression test for the
// stale-token race in expectQuiet: the handler pushes the arrived token AFTER
// appending the body, and waitForPosts returns through the count check while
// that token is still buffered in r.arrived. expectQuiet must discard the
// stale token instead of reporting a false "unexpected post".
func TestExpectQuietDrainsStaleArrivedTokens(t *testing.T) {
	for i := 0; i < 5; i++ {
		rec, ts := newRecorder(t)
		resp, err := http.Post(ts.URL, "application/json", strings.NewReader(`{"text":"post"}`))
		if err != nil {
			t.Fatalf("post to sink: %v", err)
		}
		resp.Body.Close()
		// waitForPosts returns via the count check with the post's token still
		// buffered in r.arrived; the expectQuiet right after must not mistake it
		// for a new post.
		rec.waitForPosts(t, 1)
		rec.expectQuiet(t)
	}
}

func (r *recorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.bodies...)
}

func sessionUpdatedPayload(t *testing.T, sessionID, status string) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(map[string]any{
		"type":    "session_updated",
		"session": map[string]any{"session_id": sessionID, "status": status, "repo": "o/r"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func egressDeniedPayload(host, reason string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type": "egress_denied", "host": host, "reason_code": reason,
	})
	return b
}

func deploymentUpdatedPayload(tag, env, status string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type": "deployment_updated",
		"deployment": map[string]any{
			"repo": "o/r", "tag": tag, "environment": env, "status": status,
		},
	})
	return b
}

func newTestNotifier(t *testing.T, log events.EventLog, webhookURL, filters string, mut ...func(*Config)) *Notifier {
	t.Helper()
	cfg := Config{
		EventLog:        log,
		SlackWebhookURL: webhookURL,
		Filters:         filters,
		RetryBaseDelay:  time.Millisecond, // keep the failure-retry test fast
		DedupCooldown:   time.Hour,
	}
	for _, m := range mut {
		m(&cfg)
	}
	n, err := New(cfg)
	if err != nil {
		t.Fatalf("notify.New: %v", err)
	}
	return n
}

func TestNewRejectsEmptyWebhook(t *testing.T) {
	log := events.NewMemoryEventLog(16)
	if _, err := New(Config{EventLog: log}); err == nil {
		t.Fatal("New with empty SlackWebhookURL = nil error, want error")
	}
	if _, err := New(Config{EventLog: log, SlackWebhookURL: "not-a-url"}); err == nil {
		t.Fatal("New with malformed SlackWebhookURL = nil error, want error")
	}
	if _, err := New(Config{SlackWebhookURL: "https://hooks.example/x"}); err == nil {
		t.Fatal("New without EventLog = nil error, want error")
	}
}

func TestFilteredEventsPostedAndFilteredOutSilent(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "needs-attention,egress_denied,deployment_updated")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Filtered-out session statuses produce no post.
	mustPublish(t, ctx, log, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "active")})
	mustPublish(t, ctx, log, events.Event{Type: "board_updated", Payload: json.RawMessage(`{"type":"board_updated"}`)})
	rec.expectQuiet(t)

	// needs-attention session + egress denial + deployment update all post.
	mustPublish(t, ctx, log, events.Event{Type: "session_updated", SessionID: "s2", Payload: sessionUpdatedPayload(t, "s2", "needs-attention")})
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s2", Payload: egressDeniedPayload("example.com", "fqDENY")})
	mustPublish(t, ctx, log, events.Event{Type: "deployment_updated", Repo: "o/r", Payload: deploymentUpdatedPayload("v1.2.3", "prod", "verified")})

	bodies := rec.waitForPosts(t, 3)
	if !strings.Contains(bodies[0], "needs-attention") || !strings.Contains(bodies[0], "s2") {
		t.Errorf("session post missing status/session id: %s", bodies[0])
	}
	if !strings.Contains(bodies[1], "example.com") {
		t.Errorf("egress post missing host: %s", bodies[1])
	}
	if !strings.Contains(bodies[2], "v1.2.3") {
		t.Errorf("deployment post missing tag: %s", bodies[2])
	}
	// Every body is a Block Kit payload.
	for i, b := range bodies {
		var p map[string]any
		if json.Unmarshal([]byte(b), &p) != nil {
			t.Fatalf("body %d is not JSON: %s", i, b)
		}
		if _, ok := p["blocks"]; !ok {
			t.Errorf("body %d missing blocks: %s", i, b)
		}
	}
}

func TestClosedFilterPredicate(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	// "closed" NOT in the filter: closed sessions stay silent.
	n := newTestNotifier(t, log, ts.URL, "needs-attention")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "closed")})
	rec.expectQuiet(t)

	// With the closed filter, it posts.
	rec2, ts2 := newRecorder(t)
	n2 := newTestNotifier(t, log, ts2.URL, "needs-attention,closed")
	n2.Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "session_updated", SessionID: "s2", Payload: sessionUpdatedPayload(t, "s2", "closed")})
	rec2.waitForPosts(t, 1)
}

func TestEmptyFiltersEnableAllRecognized(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "closed")})
	rec.waitForPosts(t, 1)
}

func TestUnrecognizedFiltersIgnoredWithLogLine(t *testing.T) {
	// Capture log output while parsing a filter string with one junk token.
	var logs strings.Builder
	oldOut := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(oldOut) })

	parseFilters("bogus-filter,egress_denied")

	out := logs.String()
	if !strings.Contains(out, "bogus-filter") {
		t.Errorf("unrecognized filter not logged, got: %q", out)
	}
	if !strings.Contains(out, "unrecognized") {
		t.Errorf("log line missing 'unrecognized' wording, got: %q", out)
	}
}

func TestDedupSuppressesRepeatsWithinCooldown(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	var clock atomic.Int64 // unix seconds, advanced by the test
	n := newTestNotifier(t, log, ts.URL, "egress_denied", func(c *Config) {
		c.Now = func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
		c.DedupCooldown = 10 * time.Minute
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Same (session, type, host/reason) twice, well within cooldown: one post.
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.waitForPosts(t, 1)
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	clock.Add(60) // one minute later — still inside the cooldown
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.expectQuiet(t)

	// Different host: distinct dedup key, posts.
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("b.example", "DENY")})
	rec.waitForPosts(t, 2)

	// Past the cooldown the original key posts again.
	clock.Add(11 * 60)
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.waitForPosts(t, 3)
}

func TestSinkFailureIsolatedAndDroppedAfterRetries(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	rec.setStatus(http.StatusInternalServerError)
	n := newTestNotifier(t, log, ts.URL, "egress_denied")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	// Exactly maxDeliverAttempts attempts, then drop (no unbounded retry storm).
	deadline := time.After(5 * time.Second)
	for rec.count() < maxDeliverAttempts {
		select {
		case <-rec.arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for %d attempts, got %d", maxDeliverAttempts, rec.count())
		}
	}
	rec.expectQuiet(t) // dropped after the bounded retries

	// A later recovery delivers: the notifier goroutine survived the failure.
	rec.setStatus(0)
	rec.mu.Lock()
	rec.bodies = nil
	rec.mu.Unlock()
	// New dedup identity (new host) so dedup does not suppress the retry of the same event.
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("b.example", "DENY")})
	rec.waitForPosts(t, 1)
}

// fakeLock is a programmable LeaderLock for the gating tests.
type fakeLock struct {
	claimed  atomic.Bool
	claims   atomic.Int64
	releases atomic.Int64
	err      error
}

func (l *fakeLock) TryClaim(ctx context.Context) (func(), bool, error) {
	l.claims.Add(1)
	if l.err != nil {
		return nil, false, l.err
	}
	if !l.claimed.Load() {
		return nil, false, nil
	}
	return func() { l.releases.Add(1) }, true, nil
}

func TestLeaderLockGatesDelivery(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	lock := &fakeLock{}
	n := newTestNotifier(t, log, ts.URL, "egress_denied", func(c *Config) { c.LeaderLock = lock })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Follower: events are consumed but not posted.
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.expectQuiet(t)
	if lock.claims.Load() == 0 {
		t.Fatal("follower never consulted the leader lock")
	}

	// Promoted to leader: the next event posts.
	lock.claimed.Store(true)
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s2", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.waitForPosts(t, 1)

	// Leadership lost again: silent.
	lock.claimed.Store(false)
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s3", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.expectQuiet(t)
}

func TestLeadershipLossReleasesHeldClaim(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	lock := &fakeLock{}
	lock.claimed.Store(true)
	n := newTestNotifier(t, evtLog, ts.URL, "egress_denied", func(c *Config) { c.LeaderLock = lock })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Leader claim is held across events.
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.waitForPosts(t, 1)

	// Leadership lost: the next event triggers the !claimed path, which must
	// call the held release func (returning the pinned pool connection) before
	// dropping the reference.
	lock.claimed.Store(false)
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s2", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.expectQuiet(t)
	if lock.releases.Load() != 1 {
		t.Fatalf("held release not called on leadership loss (releases = %d, want 1)", lock.releases.Load())
	}
}

// genLock hands out a FRESH release closure on every successful claim
// (mirroring the board-poll lock's generation-based re-claims) and counts
// how many times each generation's closure was called.
type genLock struct {
	mu      sync.Mutex
	claimed bool
	calls   []int
}

func (l *genLock) TryClaim(ctx context.Context) (func(), bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.claimed {
		return nil, false, nil
	}
	gen := len(l.calls)
	l.calls = append(l.calls, 0)
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.calls[gen]++
	}, true, nil
}

func (l *genLock) snapshot() []int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]int(nil), l.calls...)
}

func TestHeldReleaseAdoptsFreshestClosureAcrossReclaim(t *testing.T) {
	// The lock is sticky with generation-based re-claims: after leadership is
	// lost and re-acquired, TryClaim returns a NEW release closure bound to
	// the new pinned conn. The notifier must adopt the fresh closure
	// (releasing it on the next leadership loss), never the stale
	// already-executed one (mirrors taskwatcher.go re-assigning its release).
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	lock := &genLock{claimed: true}
	n := newTestNotifier(t, evtLog, ts.URL, "egress_denied", func(c *Config) { c.LeaderLock = lock })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Generation 0: acquire + deliver.
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.waitForPosts(t, 1)

	// Leadership lost: the held release (generation 0) is executed once.
	lock.mu.Lock()
	lock.claimed = false
	lock.mu.Unlock()
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s2", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.expectQuiet(t)

	// Re-claimed as generation 1: acquire + deliver again.
	lock.mu.Lock()
	lock.claimed = true
	lock.mu.Unlock()
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s3", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.waitForPosts(t, 2)

	// Leadership lost again: the release executed must be the FRESH
	// generation-1 closure, not the stale generation-0 one.
	lock.mu.Lock()
	lock.claimed = false
	lock.mu.Unlock()
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s4", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.expectQuiet(t)

	calls := lock.snapshot()
	if len(calls) != 2 {
		t.Fatalf("expected 2 claim generations, got %d", len(calls))
	}
	if calls[0] != 1 {
		t.Errorf("generation-0 release calls = %d, want 1", calls[0])
	}
	if calls[1] != 1 {
		t.Errorf("generation-1 release calls = %d, want 1 (stale closure kept instead of the fresh one)", calls[1])
	}
}

func TestSlackMrkdwnInjectionEscaped(t *testing.T) {
	// User-influenced strings (repo, egress host/reason) must not render as
	// live Slack mrkdwn (links/mentions/broadcasts) in the ops channel.
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "egress_denied,deployment_updated")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "egress_denied", SessionID: "<!channel>",
		Repo:    "o/<@U123>",
		Payload: egressDeniedPayload("<!channel>", "deny<here>&more"),
	})
	mustPublish(t, ctx, evtLog, events.Event{
		Type:    "deployment_updated",
		Repo:    "o/r",
		Payload: deploymentUpdatedPayload("v<!channel>", "<@U123>", "verified"),
	})

	bodies := rec.waitForPosts(t, 2)
	// Decode the mrkdwn text out of the Block Kit payload (json.Marshal
	// HTML-escapes & in the raw wire bytes, so assert on decoded text).
	for i, b := range bodies {
		var p struct {
			Blocks []struct {
				Text struct {
					Text string `json:"text"`
				} `json:"text"`
			} `json:"blocks"`
		}
		if err := json.Unmarshal([]byte(b), &p); err != nil || len(p.Blocks) == 0 {
			t.Fatalf("body %d is not a Block Kit payload: %v (%s)", i, err, b)
		}
		text := p.Blocks[len(p.Blocks)-1].Text.Text
		if strings.Contains(text, "<!channel>") || strings.Contains(text, "<@U123>") {
			t.Errorf("body %d contains unescaped mrkdwn injection: %s", i, text)
		}
		bodies[i] = text
	}
	if !strings.Contains(bodies[0], "&lt;!channel&gt;") {
		t.Errorf("egress body missing escaped host: %s", bodies[0])
	}
	if !strings.Contains(bodies[0], "deny&lt;here&gt;&amp;more") {
		t.Errorf("egress body missing escaped reason: %s", bodies[0])
	}
	// The compact egress line (issue #784) carries no *Repo:*/*Session:*
	// field lines, so those values never reach the mrkdwn at all.
	if strings.Contains(bodies[0], "*Repo:*") || strings.Contains(bodies[0], "*Session:*") {
		t.Errorf("egress body must not carry field lines: %s", bodies[0])
	}
	if !strings.Contains(bodies[1], "v&lt;!channel&gt; &lt;@U123&gt;") {
		t.Errorf("deployment body missing escaped tag/environment: %s", bodies[1])
	}
}

func TestSessionLinkNotEscaped(t *testing.T) {
	// The constructed <link|Open session> URL stays a live link even though
	// the session-id value line itself is escaped.
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention", func(c *Config) {
		c.PublicURL = "https://agents.example.com"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	bodies := rec.waitForPosts(t, 1)
	var p struct {
		Blocks []struct {
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(bodies[0]), &p); err != nil || len(p.Blocks) == 0 {
		t.Fatalf("body is not a Block Kit payload: %v (%s)", err, bodies[0])
	}
	if !strings.Contains(p.Blocks[len(p.Blocks)-1].Text.Text, "<https://agents.example.com/#s/s1|Open session>") {
		t.Errorf("session link not kept as a live link: %s", p.Blocks[len(p.Blocks)-1].Text.Text)
	}
}

// funcWriter adapts a func to io.Writer (for the leak-test log capture).
type funcWriter struct{ fn func([]byte) (int, error) }

func (f funcWriter) Write(p []byte) (int, error) { return f.fn(p) }

func TestTransportFailureLogsDoNotLeakWebhookURL(t *testing.T) {
	// Point the notifier at a closed server with a secret-looking path: the
	// client.Do failure is a *url.Error whose string embeds the full request
	// URL (the secret webhook). The final-failure log line must carry only
	// the underlying cause, never the URL/secret.
	evtLog := events.NewMemoryEventLog(64)
	_, ts := newRecorder(t)
	webhookURL := ts.URL + "/services/T123/B456/supersecret-token"
	ts.Close() // connection refused on every attempt

	var mu sync.Mutex
	var logs strings.Builder
	oldOut := log.Writer()
	log.SetOutput(funcWriter{fn: func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return logs.Write(p)
	}})
	t.Cleanup(func() { log.SetOutput(oldOut) })

	n := newTestNotifier(t, evtLog, webhookURL, "egress_denied")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		snapshot := logs.String()
		mu.Unlock()
		if strings.Contains(snapshot, "dropping") {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for drop log line, got logs: %q", snapshot)
		case <-time.After(20 * time.Millisecond):
		}
	}
	mu.Lock()
	snapshot := logs.String()
	mu.Unlock()
	if strings.Contains(snapshot, webhookURL) || strings.Contains(snapshot, "supersecret-token") {
		t.Errorf("failure log leaked the webhook URL/secret: %q", snapshot)
	}
}

func TestFailedDeliveryDoesNotBurnDedupCooldown(t *testing.T) {
	// A delivery that fails all retries must NOT record the dedup key: an
	// identical event posted later (after the sink recovers) must still
	// deliver, rather than being silently suppressed for the cooldown.
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	rec.setStatus(http.StatusInternalServerError)
	n := newTestNotifier(t, evtLog, ts.URL, "egress_denied")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	payload := egressDeniedPayload("a.example", "DENY")
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: payload})
	// Wait for the bounded retries to exhaust, then let the drop log land.
	deadline := time.After(5 * time.Second)
	for rec.count() < maxDeliverAttempts {
		select {
		case <-rec.arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for %d attempts, got %d", maxDeliverAttempts, rec.count())
		}
	}

	// Sink recovers; the identical event (same key) must still post.
	rec.setStatus(0)
	rec.mu.Lock()
	rec.bodies = nil
	rec.mu.Unlock()
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: payload})
	rec.waitForPosts(t, 1)
}

func TestLeaderLockErrorFailsOpen(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	lock := &fakeLock{err: context.DeadlineExceeded}
	n := newTestNotifier(t, evtLog, ts.URL, "egress_denied", func(c *Config) { c.LeaderLock = lock })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	rec.waitForPosts(t, 1)
}

func TestSessionLinkIncludedWhenPublicURLSet(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention", func(c *Config) {
		c.PublicURL = "https://agents.example.com/"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s9", Payload: sessionUpdatedPayload(t, "s9", "needs-attention")})
	bodies := rec.waitForPosts(t, 1)
	if !strings.Contains(bodies[0], "https://agents.example.com/#s/s9") {
		t.Errorf("session deep link missing from post: %s", bodies[0])
	}
}

func TestTaskLinkIncludedForPRSession(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention", func(c *Config) {
		c.PublicURL = "https://agents.example.com/"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s513",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s513", "status": "needs-attention",
			"repo": "wrossmorrow/interactive-coding-kubernetes", "pr_number": 513,
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	text := lastBodyText(t, bodies[0])
	if !strings.Contains(text, "<https://agents.example.com/#task/wrossmorrow/interactive-coding-kubernetes/pr:513|Open task #513>") {
		t.Errorf("task deep link missing from post: %s", text)
	}
	if !strings.Contains(text, "<https://agents.example.com/#s/s513|Open session>") {
		t.Errorf("session deep link missing alongside task link: %s", text)
	}
}

func TestTaskLinkIssueAnchoredForIssueOnlySession(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention", func(c *Config) {
		c.PublicURL = "https://agents.example.com"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s42",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s42", "status": "needs-attention",
			"repo": "owner/name", "pr_number": 0, "issue_numbers": []int{42},
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	text := lastBodyText(t, bodies[0])
	if !strings.Contains(text, "<https://agents.example.com/#task/owner/name/issue:42|Open issue #42>") {
		t.Errorf("issue-anchored task deep link missing from post: %s", text)
	}
	if !strings.Contains(text, "<https://agents.example.com/#s/s42|Open session>") {
		t.Errorf("session deep link missing alongside task link: %s", text)
	}
}

// TestTaskLinkFallsBackToSingularIssueNumber covers the legacy singular
// issue_number field: sessions linked only via the old "Link Issue" flow
// (no issue_numbers list) still get an issue-anchored task link and the
// inline (#N) suffix, matching the board card built from IssueNumber.
func TestTaskLinkFallsBackToSingularIssueNumber(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention", func(c *Config) {
		c.PublicURL = "https://agents.example.com"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s77",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s77", "status": "needs-attention",
			"repo": "owner/name", "pr_number": 0, "issue_number": 77,
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	text := lastBodyText(t, bodies[0])
	if !strings.Contains(text, "<https://agents.example.com/#task/owner/name/issue:77|Open issue #77>") {
		t.Errorf("issue-anchored task deep link missing from post: %s", text)
	}
	if !strings.Contains(text, "(#77)") {
		t.Errorf("issue suffix missing from post: %s", text)
	}
}

// TestTaskLinkPrefersIssueNumbersList verifies the singular issue_number is
// only a last-resort fallback: when issue_numbers is present it wins.
func TestTaskLinkPrefersIssueNumbersListOverSingular(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention", func(c *Config) {
		c.PublicURL = "https://agents.example.com"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s88",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s88", "status": "needs-attention",
			"repo": "owner/name", "pr_number": 0,
			"issue_number": 88, "issue_numbers": []int{91},
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	text := lastBodyText(t, bodies[0])
	if !strings.Contains(text, "<https://agents.example.com/#task/owner/name/issue:91|Open issue #91>") {
		t.Errorf("issue_numbers[0] should win over singular issue_number: %s", text)
	}
	if strings.Contains(text, "issue:88") || strings.Contains(text, "#88") {
		t.Errorf("singular issue_number must not appear when the list is present: %s", text)
	}
}

func TestTaskLinkOmittedForInvalidOrMissingRepo(t *testing.T) {
	for _, tc := range []struct{ name, repo string }{
		{"missing", ""},
		{"not-a-slug", "just-a-name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evtLog := events.NewMemoryEventLog(64)
			rec, ts := newRecorder(t)
			n := newTestNotifier(t, evtLog, ts.URL, "needs-attention", func(c *Config) {
				c.PublicURL = "https://agents.example.com"
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n.Start(ctx)
			sess := map[string]any{
				"session_id": "s1", "status": "needs-attention",
				"pr_number": 7, "issue_numbers": []int{9},
			}
			if tc.repo != "" {
				sess["repo"] = tc.repo
			}
			mustPublish(t, ctx, evtLog, events.Event{
				Type: "session_updated", SessionID: "s1", Payload: richSessionPayload(t, sess),
			})
			bodies := rec.waitForPosts(t, 1)
			text := lastBodyText(t, bodies[0])
			if strings.Contains(text, "#task/") {
				t.Errorf("body should not carry a task link: %s", text)
			}
			if !strings.Contains(text, "<https://agents.example.com/#s/s1|Open session>") {
				t.Errorf("session deep link missing: %s", text)
			}
		})
	}
}

func TestTaskLinkOmittedWithoutPublicURL(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s1",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s1", "status": "needs-attention",
			"repo": "owner/name", "pr_number": 12,
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	text := lastBodyText(t, bodies[0])
	if strings.Contains(text, "#task/") || strings.Contains(text, "#s/") {
		t.Errorf("no deep links expected without PublicURL: %s", text)
	}
}

func TestEgressDeniedHasNoTaskLink(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "egress_denied", func(c *Config) {
		c.PublicURL = "https://agents.example.com"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY"),
	})
	bodies := rec.waitForPosts(t, 1)
	text := lastBodyText(t, bodies[0])
	if strings.Contains(text, "#task/") {
		t.Errorf("egress_denied body should not carry a task link: %s", text)
	}
	if !strings.Contains(text, "<https://agents.example.com/#s/s1|Open session>") {
		t.Errorf("session deep link missing from egress_denied post: %s", text)
	}
}

// richSessionPayload builds a session_updated payload with arbitrary extra
// session fields (name, kind, branch, pr_number, issue_numbers, end_reason,
// error) for the issue-#510 enrichment tests.
func richSessionPayload(t *testing.T, session map[string]any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(map[string]any{
		"type":    "session_updated",
		"session": session,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// lastBodyText extracts the mrkdwn section text from a delivered Block Kit
// body (json.Marshal HTML-escapes & in raw wire bytes, so decode first).
func lastBodyText(t *testing.T, body string) string {
	t.Helper()
	var p struct {
		Blocks []struct {
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(body), &p); err != nil || len(p.Blocks) == 0 {
		t.Fatalf("body is not a Block Kit payload: %v (%s)", err, body)
	}
	return p.Blocks[len(p.Blocks)-1].Text.Text
}

func TestClosedWithPRRendersTitleAndLink(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "closed")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s1",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s1", "status": "closed", "repo": "owner/name",
			"pr_number": 123, "session_name": "fix the flake", "session_kind": "solve",
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	// The compact line (issue #784): bold outcome label, inline name/kind,
	// and the parenthesized ready-for-review suffix with the live PR link.
	text := lastBodyText(t, bodies[0])
	if !strings.HasPrefix(text, "*Session closed:*") {
		t.Errorf("closed-with-PR body missing outcome label: %s", text)
	}
	if !strings.Contains(text, "<https://github.com/owner/name/pull/123|PR #123> ready for review") {
		t.Errorf("closed-with-PR body missing unescaped PR link suffix: %s", text)
	}
	if !strings.Contains(text, "fix the flake solve") {
		t.Errorf("closed-with-PR body missing name/kind context: %s", text)
	}
}

func TestClosedWithoutPRPlainTitle(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "closed")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s1",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s1", "status": "closed", "repo": "owner/name",
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	if !strings.Contains(bodies[0], "Session closed") {
		t.Errorf("closed body missing plain title: %s", bodies[0])
	}
	if strings.Contains(bodies[0], "pull/") || strings.Contains(bodies[0], "PR #") {
		t.Errorf("closed-without-PR body should not carry a PR line: %s", bodies[0])
	}
}

func TestClosedWithPRNonGithubRepoRendersPlain(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "closed")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s1",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s1", "status": "closed", "repo": "not-a-slug",
			"pr_number": 123,
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	if !strings.Contains(bodies[0], "PR #123") {
		t.Errorf("non-slug repo body missing plain PR text: %s", bodies[0])
	}
	if strings.Contains(bodies[0], "https://github.com/") {
		t.Errorf("non-slug repo must not render a PR link: %s", bodies[0])
	}
}

func TestClosedWithPRGiantRepoSlugFallsBackToPlain(t *testing.T) {
	// repo is stored verbatim from the create request / daemon flush with
	// no length cap; a charset-valid but multi-KB slug must not reach the
	// PR link (it would push the mrkdwn section past Slack's 3000-char
	// limit and the whole alert would be dropped as invalid_blocks). The
	// length cap in validRepoSlug must fall back to plain "PR #n".
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "closed")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s1",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s1", "status": "closed",
			"repo": "o/" + strings.Repeat("r", 4000), "pr_number": 123,
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	section := lastBodyText(t, bodies[0])
	if !strings.Contains(section, "PR #123") {
		t.Errorf("giant-slug repo body missing plain PR text: %s", bodies[0])
	}
	if strings.Contains(section, "https://github.com/") || strings.Contains(section, strings.Repeat("r", 300)) {
		t.Errorf("giant-slug repo must not render a PR link: %s", bodies[0])
	}
	if n := len([]rune(section)); n > 3000 {
		t.Errorf("mrkdwn section is %d runes, exceeds Slack's 3000-char section limit", n)
	}
}

func TestClosedContextLinesRender(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "closed")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s1",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s1", "status": "closed", "repo": "o/r",
			"session_name": "planner run", "session_kind": "interactive",
			"branch": "feat/x", "issue_numbers": []int{510, 511},
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	text := lastBodyText(t, bodies[0])
	for _, want := range []string{
		"planner run",
		"feat/x",
		"(#510)",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("closed body missing %q: %s", want, text)
		}
	}
	if strings.Contains(text, "interactive") {
		t.Errorf("interactive kind must be omitted: %s", text)
	}
}

func TestNeedsAttentionTitleShowsEndReason(t *testing.T) {
	cases := []struct {
		name string
		sess map[string]any
		want string
	}{
		{"end_reason", map[string]any{"end_reason": "max turns exceeded (100)"}, "max turns exceeded (100)"},
		{"error fallback", map[string]any{"error": "daemon crashed"}, "daemon crashed"},
		{"end_reason wins over error", map[string]any{"end_reason": "timeout", "error": "x"}, "timeout"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			evtLog := events.NewMemoryEventLog(64)
			rec, ts := newRecorder(t)
			n := newTestNotifier(t, evtLog, ts.URL, "needs-attention")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n.Start(ctx)
			sess := map[string]any{"session_id": "s1", "status": "needs-attention", "repo": "o/r"}
			for k, v := range tc.sess {
				sess[k] = v
			}
			mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: richSessionPayload(t, sess)})
			bodies := rec.waitForPosts(t, 1)
			if !strings.Contains(bodies[0], "Session needs-attention") || !strings.Contains(bodies[0], tc.want) {
				t.Errorf("needs-attention body missing title/reason %q: %s", tc.want, bodies[0])
			}
		})
	}
}

func TestNeedsAttentionReasonCappedInCompactLine(t *testing.T) {
	// The compact needs-attention line (issue #784) has no header block, but
	// the end_reason still needs the escape-then-cap treatment so a long
	// value cannot push the section past Slack's 3000-char limit (which
	// would silently drop the alert).
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: richSessionPayload(t, map[string]any{
		"session_id": "s1", "status": "needs-attention", "repo": "o/r", "end_reason": strings.Repeat("x", 300),
	})})
	bodies := rec.waitForPosts(t, 1)
	var p struct {
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(bodies[0]), &p); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(p.Blocks) == 0 || p.Blocks[0].Type != "section" {
		t.Fatalf("first block is not the compact section: %s", bodies[0])
	}
	line := p.Blocks[0].Text.Text
	if strings.Contains(line, "\n") {
		t.Errorf("compact line is multi-line: %q", line)
	}
	// Label (27) + name/id (2) + separator + "— " (3) + the 124-rune capped
	// reason keeps the whole line well under any Slack limit.
	if n := len([]rune(line)); n > 160 {
		t.Errorf("compact line is %d runes: %q", n, line)
	}
	if !strings.Contains(line, "\u2026") || !strings.Contains(line, strings.Repeat("x", 123)) {
		t.Errorf("line does not carry the truncated reason: %q", line)
	}
}

func TestNeedsAttentionReasonCappedInCompactLineWithEscapers(t *testing.T) {
	// slackEscape expands &/< /> into longer entities; if escaping happens
	// after the rune cap, escaper-dense reasons overflow the line and Slack
	// drops the whole payload (invalid_blocks). Escaping before truncation
	// must keep the compact line bounded for any content.
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: richSessionPayload(t, map[string]any{
		"session_id": "s1", "status": "needs-attention", "repo": "o/r", "end_reason": strings.Repeat("&", 200),
	})})
	bodies := rec.waitForPosts(t, 1)
	var p struct {
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(bodies[0]), &p); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(p.Blocks) == 0 || p.Blocks[0].Type != "section" {
		t.Fatalf("first block is not the compact section: %s", bodies[0])
	}
	line := p.Blocks[0].Text.Text
	if n := len([]rune(line)); n > 160 {
		t.Errorf("compact line is %d runes: %q", n, line)
	}
	// The reason must be escaped (not passed through raw) and truncated.
	if !strings.Contains(line, "&amp;&amp;") || strings.Contains(line, strings.Repeat("&", 100)) {
		t.Errorf("line does not carry the escaped, truncated reason: %q", line)
	}
}

func TestSessionUpdatedMrkdwnInjectionEscaped(t *testing.T) {
	// mrkdwn-injecting session_name/error values must not render as live
	// Slack links/mentions; the constructed PR link stays unescaped.
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention,closed")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s1",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s1", "status": "needs-attention", "repo": "o/r",
			"session_name": "<!channel>", "error": "boom <@U123> & co\nsecond line",
		}),
	})
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s2",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s2", "status": "closed", "repo": "o/r",
			"session_name": "<@U999>", "pr_number": 7,
		}),
	})
	bodies := rec.waitForPosts(t, 2)
	lines := make([]string, len(bodies))
	for i, b := range bodies {
		text := lastBodyText(t, b)
		if strings.Contains(text, "<!channel>") || strings.Contains(text, "<@U123>") || strings.Contains(text, "<@U999>") {
			t.Errorf("body %d contains unescaped mrkdwn injection: %s", i, text)
		}
		// The compact line (issue #784) carries the flattened error inline;
		// the whole render must stay one line.
		var p struct {
			Blocks []struct {
				Type string `json:"type"`
				Text struct {
					Text string `json:"text"`
				} `json:"text"`
			} `json:"blocks"`
		}
		if err := json.Unmarshal([]byte(b), &p); err != nil {
			t.Fatalf("body %d: %v", i, err)
		}
		if len(p.Blocks) > 0 {
			lines[i] = p.Blocks[0].Text.Text
			if strings.Contains(lines[i], "\n") {
				t.Errorf("body %d line is multi-line, want one line: %q", i, lines[i])
			}
		}
	}
	if !strings.Contains(lines[0], "&lt;!channel&gt;") || !strings.Contains(lines[0], "boom &lt;@U123&gt; &amp; co") {
		t.Errorf("needs-attention post missing escaped name/error: %q", lines[0])
	}
	if text := lastBodyText(t, bodies[1]); !strings.Contains(text, "<https://github.com/o/r/pull/7|PR #7>") {
		t.Errorf("closed-with-PR body missing live PR link: %s", text)
	}
	if strings.Contains(lastBodyText(t, bodies[1]), "<@U999>") {
		t.Errorf("closed body has unescaped session name: %s", bodies[1])
	}
}

func TestSessionNameCappedInSectionBody(t *testing.T) {
	// A user-controlled session_name flows into the mrkdwn section text;
	// Slack rejects section blocks over 3000 chars (invalid_blocks), which
	// silently drops the notification. The escaped name must be truncated
	// so the section stays bounded regardless of name length or escaper
	// density.
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "needs-attention,closed")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s1",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s1", "status": "needs-attention", "repo": "o/r",
			"session_name": strings.Repeat("&", 5000),
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	var p struct {
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(bodies[0]), &p); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	var section string
	for _, b := range p.Blocks {
		if b.Type == "section" && b.Text.Type == "mrkdwn" {
			section = b.Text.Text
		}
	}
	if section == "" {
		t.Fatalf("no mrkdwn section block: %s", bodies[0])
	}
	if n := len([]rune(section)); n > 3000 {
		t.Errorf("mrkdwn section is %d runes, exceeds Slack's 3000-char section limit", n)
	}
	if !strings.Contains(section, "*Session needs-attention:* &amp;&amp;") || strings.Contains(section, strings.Repeat("&", 500)) {
		t.Errorf("section does not carry the escaped, truncated session name: %q", section)
	}
}

func TestBranchAndRepoCappedInSectionBody(t *testing.T) {
	// branch (daemon-reported via git rev-parse) and repo (create request,
	// unvalidated beyond the body limit) must not flow into the mrkdwn
	// section unbounded: a >3000-rune value pushes the section past Slack's
	// limit and the alert is dropped (invalid_blocks). The compact render
	// (issue #784) keeps the branch inline with the same oneLine(
	// slackEscape(...), 256) treatment as the session name, and drops the
	// *Repo:* line entirely — the repo only feeds the URL gates.
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "closed")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "s1",
		Payload: richSessionPayload(t, map[string]any{
			"session_id": "s1", "status": "closed", "repo": "o/" + strings.Repeat("r", 5000),
			"branch": strings.Repeat("b", 5000),
		}),
	})
	bodies := rec.waitForPosts(t, 1)
	var p struct {
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(bodies[0]), &p); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	var section string
	for _, b := range p.Blocks {
		if b.Type == "section" && b.Text.Type == "mrkdwn" {
			section = b.Text.Text
		}
	}
	if section == "" {
		t.Fatalf("no mrkdwn section block: %s", bodies[0])
	}
	if n := len([]rune(section)); n > 3000 {
		t.Errorf("mrkdwn section is %d runes, exceeds Slack's 3000-char section limit", n)
	}
	if !strings.Contains(section, strings.Repeat("b", 255)+"\u2026") || strings.Contains(section, strings.Repeat("b", 300)) {
		t.Errorf("section does not carry the escaped, truncated branch: %q", section)
	}
	if strings.Contains(section, "*Repo:*") || strings.Contains(section, strings.Repeat("r", 300)) {
		t.Errorf("section must not carry the repo field line or raw repo value: %q", section)
	}
}

func TestEgressDeniedHostAndReasonCappedInSectionBody(t *testing.T) {
	// host and reason come from egressdetect over the ingested
	// transcript (sandbox-agent-controlled, unbounded regex matches); a
	// multi-KB single token pushes the mrkdwn section past Slack's
	// 3000-char limit and the egress-denial alert is dropped
	// (invalid_blocks). Both lines must get the same
	// oneLine(slackEscape(...), 256) treatment as Session/Branch/Repo.
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "egress_denied")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "egress_denied", SessionID: "s1",
		Payload: egressDeniedPayload(strings.Repeat("h", 5000), strings.Repeat("r", 5000)),
	})
	bodies := rec.waitForPosts(t, 1)
	var p struct {
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(bodies[0]), &p); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	var section string
	for _, b := range p.Blocks {
		if b.Type == "section" && b.Text.Type == "mrkdwn" {
			section = b.Text.Text
		}
	}
	if section == "" {
		t.Fatalf("no mrkdwn section block: %s", bodies[0])
	}
	if n := len([]rune(section)); n > 3000 {
		t.Errorf("mrkdwn section is %d runes, exceeds Slack's 3000-char section limit", n)
	}
	if !strings.HasPrefix(section, "*Egress denied:* "+strings.Repeat("h", 255)+"\u2026 ") || strings.Contains(section, strings.Repeat("h", 300)) {
		t.Errorf("section does not carry the escaped, truncated host: %q", section)
	}
	if !strings.Contains(section, strings.Repeat("r", 255)+"\u2026") || strings.Contains(section, strings.Repeat("r", 300)) {
		t.Errorf("section does not carry the escaped, truncated reason: %q", section)
	}
}

func TestOneLineAndShortSessionID(t *testing.T) {
	if got := oneLine("a\nb\t c\n\nd", 10); got != "a b c d" {
		t.Errorf("oneLine flatten = %q", got)
	}
	if got := oneLine(strings.Repeat("x", 200), 160); len([]rune(got)) != 160 || !strings.HasSuffix(got, "\u2026") {
		t.Errorf("oneLine truncation = %q", got)
	}
	if got := shortSessionID("s1"); got != "s1" {
		t.Errorf("shortSessionID short id = %q", got)
	}
	if got := shortSessionID("abcdefghijklmno"); got != "abcdefghijkl\u2026" {
		t.Errorf("shortSessionID long id = %q", got)
	}
}

func mustPublish(t *testing.T, ctx context.Context, log events.EventLog, ev events.Event) {
	t.Helper()
	if _, err := log.Publish(ctx, ev); err != nil {
		t.Fatalf("publish %s: %v", ev.Type, err)
	}
}

// ---------- PR lifecycle events (issue #511) ----------

func prLifecyclePayload(prNumber int, action, title, reviewer string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"repo":      "o/r",
		"pr_number": prNumber,
		"title":     title,
		"html_url":  fmt.Sprintf("https://github.com/o/r/pull/%d", prNumber),
		"action":    action,
		"reviewer":  reviewer,
	})
	return b
}

func prMergedPayload(prNumber int, title string, files, add, del int) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"repo":          "o/r",
		"pr_number":     prNumber,
		"title":         title,
		"html_url":      fmt.Sprintf("https://github.com/o/r/pull/%d", prNumber),
		"action":        "merged",
		"changed_files": files,
		"additions":     add,
		"deletions":     del,
	})
	return b
}

// prLifecyclePayloadHead builds a pr_opened payload carrying an explicit
// head branch (issue #553 alias tests); an empty head is omitted.
func prLifecyclePayloadHead(prNumber int, title, head string) json.RawMessage {
	p := map[string]any{
		"repo":      "o/r",
		"pr_number": prNumber,
		"title":     title,
		"html_url":  fmt.Sprintf("https://github.com/o/r/pull/%d", prNumber),
		"action":    "opened",
	}
	if head != "" {
		p["head"] = head
	}
	b, _ := json.Marshal(p)
	return b
}

// ---------- Planner-thread aliasing for PR lifecycle events (issue #553) ----------

// waitForMapping polls the thread store until key resolves to the expected
// (channel, thread_ts): recordThread's Put lands after the Slack response is
// read, so a waitForPosts alone can race it.
func waitForMapping(t *testing.T, store ThreadStore, key, wantChannel, wantTS string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		if ch, ts, _, ok, err := store.Lookup(context.Background(), key); err == nil && ok && ch == wantChannel && ts == wantTS {
			return
		}
		select {
		case <-deadline:
			ch, ts, _, ok, err := store.Lookup(context.Background(), key)
			t.Fatalf("mapping %s = (%q, %q, %v, %v), want (%q, %q, true, nil)", key, ch, ts, ok, err, wantChannel, wantTS)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// TestPREventIssueAliasThreadsIntoPlannerThread: a pr_opened whose head
// branch stitches to a planned issue (issue:o/r#7 seeded) posts inside the
// seeded /plan thread and records the alias under pr:o/r#42, so a following
// pr_review threads into the same thread without re-deriving the issue.
func TestPREventIssueAliasThreadsIntoPlannerThread(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	store := newMemoryThreadStore(time.Hour, time.Now)
	ctx0 := context.Background()
	if err := store.Put(ctx0, "issue:o/r#7", "C1", "222.0001", ""); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "pr_opened,pr_review,pr_merged", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_opened", Repo: "o/r",
		Payload: prLifecyclePayloadHead(42, "Fix", "bot/issue-7")})
	stub.waitForPosts(t, 1)
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != "222.0001" {
		t.Fatalf("pr_opened thread_ts = (%q, %v), want (\"222.0001\", true) — the seeded issue thread", ts, ok)
	}
	// The alias was recorded under the PR key with the issue thread's
	// channel/ts (survives a restart with a Postgres-backed store).
	if ch, ts, _, ok, err := store.Lookup(ctx, "pr:o/r#42"); err != nil || !ok || ch != "C1" || ts != "222.0001" {
		t.Fatalf("pr:o/r#42 alias = (%q, %q, %v, %v), want (C1, 222.0001, true, nil)", ch, ts, ok, err)
	}

	// pr_review finds the stored alias directly (no head to re-derive):
	// it threads into the same /plan thread without re-deriving.
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_review", Repo: "o/r",
		Payload: prLifecyclePayload(42, "approved", "Fix", "rev")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != "222.0001" {
		t.Fatalf("pr_review thread_ts = (%q, %v), want (\"222.0001\", true)", ts, ok)
	}
}

// TestAliasThreadStaleRerootMigratesSiblings: an aliased pr_opened (issue
// #553 alias hit) whose FIRST post into the planner thread is rejected as a
// stale thread must still carry the aliased CHANNEL into the re-root's
// sibling migration (review on #894): deliver used to discard the alias's
// channel, leaving threadChannel empty, and migrateThreadSiblings
// early-returns on an empty dead channel — stranding every sibling row of
// the aliased thread (fork siblings, the issue: alias row) on the dead root.
func TestAliasThreadStaleRerootMigratesSiblings(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	// Response sequence: the threaded attempt hits the stale mapping, then
	// the re-root lands on the default ok response (ts 100.0002).
	stub, srv := newSlackStub(t, `{"ok":false,"error":"msg_ts_not_found"}`)
	store := newMemoryThreadStore(time.Hour, time.Now)
	ctx0 := context.Background()
	// The issue's planner-thread alias row, plus a fork sibling still
	// mapped onto the same (now dead) thread.
	for _, k := range []string{"issue:o/r#7", "s-sib"} {
		if err := store.Put(ctx0, k, "C1", "222.0001", ""); err != nil {
			t.Fatal(err)
		}
	}
	n := newTestNotifier(t, evtLog, srv.URL, "pr_opened", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_opened", Repo: "o/r",
		Payload: prLifecyclePayloadHead(42, "Fix", "bot/issue-7")})
	stub.waitForPosts(t, 2) // stale threaded attempt + single re-root
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != "222.0001" {
		t.Fatalf("threaded attempt thread_ts = (%q, %v), want (\"222.0001\", true) — the seeded issue thread", ts, ok)
	}
	if _, ok := stub.threadTSOf(t, 1); ok {
		t.Fatal("re-root post must not carry the stale thread_ts")
	}
	// The re-root migrated every sibling row off the dead thread onto the
	// fresh root: the PR key (via recordThread) and the fork sibling +
	// issue: alias row (via migrateThreadSiblings, which needs the aliased
	// channel deliver recorded as the dead thread's channel).
	for _, k := range []string{"pr:o/r#42", "issue:o/r#7", "s-sib"} {
		waitForMapping(t, store, k, "C1", tsAt(2))
	}
}

// TestPREventWithoutIssueAliasRootsNormally: a pr_opened with no derivable
// issue (non-issue head branch, or empty head) behaves exactly like before
// issue #553: it roots under its own pr:<repo>#<N> key.
func TestPREventWithoutIssueAliasRootsNormally(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	store := newMemoryThreadStore(time.Hour, time.Now)
	n := newTestNotifier(t, evtLog, srv.URL, "pr_opened,pr_review,pr_merged", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Non-issue head branch: roots under its own pr key.
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_opened", Repo: "o/r",
		Payload: prLifecyclePayloadHead(42, "Feature", "feat/some-thing")})
	stub.waitForPosts(t, 1)
	if _, ok := stub.threadTSOf(t, 0); ok {
		t.Fatal("pr_opened with a non-issue head must open its own root without thread_ts")
	}
	waitForMapping(t, store, "pr:o/r#42", "C1", tsAt(1))

	// Empty head: same behavior, for a different PR.
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_opened", Repo: "o/r",
		Payload: prLifecyclePayloadHead(43, "Other", "")})
	stub.waitForPosts(t, 2)
	if _, ok := stub.threadTSOf(t, 1); ok {
		t.Fatal("pr_opened with an empty head must open its own root without thread_ts")
	}
}

// TestPREventIssueAliasMissRootsNormally: a pr_opened whose head stitches to
// an issue with NO mapped /plan thread (alias miss) roots normally and does
// not record a bogus alias.
func TestPREventIssueAliasMissRootsNormally(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	store := newMemoryThreadStore(time.Hour, time.Now) // issue:o/r#7 deliberately absent
	n := newTestNotifier(t, evtLog, srv.URL, "pr_opened,pr_review,pr_merged", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_opened", Repo: "o/r",
		Payload: prLifecyclePayloadHead(42, "Fix", "bot/issue-7")})
	stub.waitForPosts(t, 1)
	if _, ok := stub.threadTSOf(t, 0); ok {
		t.Fatal("alias miss must open its own root without thread_ts")
	}
	// No bogus alias: the PR key maps to its own root, and the issue key is
	// still absent.
	waitForMapping(t, store, "pr:o/r#42", "C1", tsAt(1))
	if _, _, _, ok, _ := store.Lookup(ctx, "issue:o/r#7"); ok {
		t.Fatal("alias miss must not create an issue:o/r#7 entry")
	}
	// A follow-up review still threads under the PR's own root (alias path
	// is pr_opened-only and the stored PR root now exists).
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_review", Repo: "o/r",
		Payload: prLifecyclePayload(42, "approved", "Fix", "rev")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("pr_review thread_ts = (%q, %v), want (%q, true) — the PR's own root", ts, ok, tsAt(1))
	}
}

// TestPREventIssueAliasEndToEndFromIssueCreatedEvent: the #553 flow with a
// store nothing hand-seeds. The issue_created delivery mirrors the
// "issue:<repo>#<N>" alias itself (mirrorIssueThread); the pr_opened on
// branch bot/issue-<N> then threads into that thread, pr_review reuses the
// recorded PR alias, and the reverse lookup keeps resolving the shared
// thread to the session key so planner replies are never dropped.
func TestPREventIssueAliasEndToEndFromIssueCreatedEvent(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	store := newMemoryThreadStore(time.Hour, time.Now)
	n := newTestNotifier(t, evtLog, srv.URL, "issue_created,pr_opened,pr_review", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// issue_created for session s-9 roots its own thread and mirrors the
	// issue alias onto the same root — no hand-seeded store entries.
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(7, "Fix the thing", "s-9", false, false)})
	stub.waitForPosts(t, 1)
	waitForMapping(t, store, "issue:o/r#7", "C1", tsAt(1))

	// pr_opened stitched to issue 7 threads into the issue's thread.
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_opened", Repo: "o/r",
		Payload: prLifecyclePayloadHead(42, "Fix", "bot/issue-7")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("pr_opened thread_ts = (%q, %v), want (%q, true) — the issue's thread", ts, ok, tsAt(1))
	}
	waitForMapping(t, store, "pr:o/r#42", "C1", tsAt(1))

	// pr_review finds the recorded PR alias and threads into the same root.
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_review", Repo: "o/r",
		Payload: prLifecyclePayload(42, "approved", "Fix", "rev")})
	stub.waitForPosts(t, 3)
	if ts, ok := stub.threadTSOf(t, 2); !ok || ts != tsAt(1) {
		t.Fatalf("pr_review thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}

	// Reverse-lookup invariant under the aliased state: the session, issue:
	// and pr: keys all map to the same (channel, thread_ts); the reverse
	// lookup must deterministically resolve the session key so a planner
	// reply is never dropped (memory map iteration order is randomized).
	for i := 0; i < 20; i++ {
		key, ok, err := store.LookupByThread(ctx, "C1", tsAt(1))
		if err != nil || !ok || key != "s-9" {
			t.Fatalf("LookupByThread = (%q, %v, %v), want (s-9, true, nil) — the session key must win", key, ok, err)
		}
	}
}

// TestIssueCreatedMirrorsIssueAliasWhenThreaded: an issue_created that
// replies into an existing session root (the planner's /plan thread) mirrors
// the issue alias onto that same root via the mapping it threaded under.
func TestIssueCreatedMirrorsIssueAliasWhenThreaded(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	store := newMemoryThreadStore(time.Hour, time.Now)
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention,issue_created", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// The session's first event roots under the session key.
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s-9",
		Payload: sessionUpdatedPayload(t, "s-9", "needs-attention")})
	stub.waitForPosts(t, 1)
	waitForMapping(t, store, "s-9", "C1", tsAt(1))

	// issue_created for the same session replies into that root; the issue
	// alias must mirror the root the event threaded into.
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(7, "Fix the thing", "s-9", false, false)})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("issue_created thread_ts = (%q, %v), want (%q, true) — the session root", ts, ok, tsAt(1))
	}
	waitForMapping(t, store, "issue:o/r#7", "C1", tsAt(1))

	// The session key still wins the reverse lookup for the shared thread.
	key, ok, err := store.LookupByThread(ctx, "C1", tsAt(1))
	if err != nil || !ok || key != "s-9" {
		t.Fatalf("LookupByThread = (%q, %v, %v), want (s-9, true, nil)", key, ok, err)
	}
}

// TestPREventFiltersGateEachType: each new filter token gates exactly its
// event type; unlisted PR tokens produce no posts.
func TestPREventFiltersGateEachType(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "pr_review")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "pr_opened", Repo: "o/r", Payload: prLifecyclePayload(52, "opened", "T", "")})
	mustPublish(t, ctx, log, events.Event{Type: "pr_merged", Repo: "o/r", Payload: prMergedPayload(52, "T", 1, 1, 0)})
	mustPublish(t, ctx, log, events.Event{Type: "pr_review", Repo: "o/r", Payload: prLifecyclePayload(52, "approved", "T", "rev")})

	bodies := rec.waitForPosts(t, 1)
	if !strings.Contains(bodies[0], "PR approved") || !strings.Contains(bodies[0], "@rev") {
		t.Errorf("pr_review post = %s", bodies[0])
	}
	rec.expectQuiet(t)

	// Empty filters enable the PR tokens too (default set after upgrade).
	rec2, ts2 := newRecorder(t)
	n2 := newTestNotifier(t, log, ts2.URL, "")
	n2.Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "pr_opened", Repo: "o/r", Payload: prLifecyclePayload(53, "opened", "U", "")})
	mustPublish(t, ctx, log, events.Event{Type: "pr_merged", Repo: "o/r", Payload: prMergedPayload(53, "U", 2, 5, 1)})
	bodies = rec2.waitForPosts(t, 2)
	if !strings.Contains(bodies[0], "PR opened") || !strings.Contains(bodies[1], "PR merged") {
		t.Errorf("default-set posts = %q, %q", bodies[0], bodies[1])
	}
}

// TestPREventPayloadsRender: opened/review/merged render the PR link, the
// escaped title, the reviewer, and the diff stats; all dynamic values go
// through slackEscape.
// TestPREventPayloadsRender: opened/review/merged render as one compact
// mrkdwn line (issue #784): the PR link with the escaped title, the
// reviewer, and the diff stats; all dynamic values go through slackEscape.
func TestPREventPayloadsRender(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "pr_opened,pr_review,pr_merged")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "pr_opened", Repo: "o/r",
		Payload: prLifecyclePayload(52, "opened", "<b>Fix</b> & ship", "")})
	mustPublish(t, ctx, log, events.Event{Type: "pr_review", Repo: "o/r",
		Payload: prLifecyclePayload(52, "changes_requested", "Fix", "boss")})
	mustPublish(t, ctx, log, events.Event{Type: "pr_merged", Repo: "o/r",
		Payload: prMergedPayload(52, "Fix", 3, 9, 1)})

	bodies := rec.waitForPosts(t, 3)
	for i, b := range bodies {
		var p struct {
			Text   string `json:"text"`
			Blocks []struct {
				Type string `json:"type"`
				Text struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"text"`
			} `json:"blocks"`
		}
		if err := json.Unmarshal([]byte(b), &p); err != nil || len(p.Blocks) != 1 {
			t.Fatalf("body %d is not a single-section Block Kit payload: %v (%s)", i, err, b)
		}
		if p.Blocks[0].Type != "section" || p.Blocks[0].Text.Type != "mrkdwn" {
			t.Fatalf("body %d first block is not the mrkdwn section: %s", i, b)
		}
		// The text fallback equals the compact line.
		if p.Text != p.Blocks[0].Text.Text {
			t.Errorf("body %d text fallback != section text: %q vs %q", i, p.Text, p.Blocks[0].Text.Text)
		}
		if strings.Contains(p.Text, "\n") {
			t.Errorf("body %d compact line is multi-line: %q", i, p.Text)
		}
	}
	opened, review, merged := lastBodyText(t, bodies[0]), lastBodyText(t, bodies[1]), lastBodyText(t, bodies[2])
	if !strings.HasPrefix(opened, "*PR opened:* <https://github.com/o/r/pull/52|&lt;b&gt;Fix&lt;/b&gt; &amp; ship (#52)>") ||
		strings.Contains(opened, "*Repo:*") {
		t.Errorf("pr_opened line = %q", opened)
	}
	if !strings.HasPrefix(review, "*PR changes requested:*") || !strings.Contains(review, "\u2014 by @boss") {
		t.Errorf("pr_review line = %q", review)
	}
	if !strings.HasPrefix(merged, "*PR merged:*") || !strings.Contains(merged, "3 files, +9/\u22121") {
		t.Errorf("pr_merged line = %q", merged)
	}
}

// TestPRCompactLinesWithDiffStats pins the issue #784 target formats for the
// PR lines: diff stats on opened (with the inline Draft \u2192 ready-for-review
// note) and merged; reviewer-only on review. Payloads carry no automerge
// verdict, so the lines also pin the issue #988 neutral pending statement.
func TestPRCompactLinesWithDiffStats(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "pr_opened,pr_review,pr_merged")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	openedPayload, _ := json.Marshal(map[string]any{
		"repo":          "o/r",
		"pr_number":     781,
		"title":         "Compact Slack statuses",
		"html_url":      "https://github.com/o/r/pull/781",
		"action":        "ready_for_review",
		"changed_files": 10,
		"additions":     1151,
		"deletions":     13,
	})
	mustPublish(t, ctx, log, events.Event{Type: "pr_opened", Repo: "o/r", Payload: openedPayload})
	mustPublish(t, ctx, log, events.Event{Type: "pr_review", Repo: "o/r",
		Payload: prLifecyclePayload(781, "approved", "Compact Slack statuses", "alice")})
	mustPublish(t, ctx, log, events.Event{Type: "pr_merged", Repo: "o/r",
		Payload: prMergedPayload(781, "Compact Slack statuses", 10, 1151, 13)})

	bodies := rec.waitForPosts(t, 3)
	wantOpened := "*PR opened:* <https://github.com/o/r/pull/781|Compact Slack statuses (#781)> (Draft \u2192 ready for review) \u2014 10 files, +1151/\u221213 \u2014 automerge: verdict pending"
	wantReview := "*PR approved:* <https://github.com/o/r/pull/781|Compact Slack statuses (#781)> \u2014 by @alice \u2014 automerge: verdict pending"
	wantMerged := "*PR merged:* <https://github.com/o/r/pull/781|Compact Slack statuses (#781)> \u2014 10 files, +1151/\u221213 \u2014 automerge: verdict pending"
	if got := lastBodyText(t, bodies[0]); got != wantOpened {
		t.Errorf("pr_opened line = %q, want %q", got, wantOpened)
	}
	if got := lastBodyText(t, bodies[1]); got != wantReview {
		t.Errorf("pr_review line = %q, want %q", got, wantReview)
	}
	if got := lastBodyText(t, bodies[2]); got != wantMerged {
		t.Errorf("pr_merged line = %q, want %q", got, wantMerged)
	}
}

// TestPRCompactLinesAutomergeChip pins the issue #785 target format: the
// merge-gate verdict chip on the compact PR lines — "\u2014 automerge"
// when eligible, "\u2014 no automerge (trail)" when blocked — and the
// "unknown" verdict (verdict inputs not cached at publish time) rendering
// the neutral "\u2014 automerge: verdict pending" statement rather than
// silence (issue #988).
func TestPRCompactLinesAutomergeChip(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "pr_opened,pr_review,pr_merged")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	openedPayload, _ := json.Marshal(map[string]any{
		"repo":          "o/r",
		"pr_number":     781,
		"title":         "Automerge chip",
		"html_url":      "https://github.com/o/r/pull/781",
		"action":        "opened",
		"changed_files": 10,
		"additions":     1151,
		"deletions":     13,
		"automerge":     "eligible",
	})
	blockedPayload, _ := json.Marshal(map[string]any{
		"repo":             "o/r",
		"pr_number":        781,
		"title":            "Automerge chip",
		"html_url":         "https://github.com/o/r/pull/781",
		"action":           "approved",
		"reviewer":         "alice",
		"automerge":        "blocked",
		"automerge_reason": "blocked path: .github/**",
		// Issue #988: the full gate trail rides alongside the legacy single
		// reason; the chip renders the trail, not just the lead.
		"automerge_reasons": []string{"missing automerge label", "blocked path: .github/**"},
	})
	unknownPayload, _ := json.Marshal(map[string]any{
		"repo":          "o/r",
		"pr_number":     781,
		"title":         "Automerge chip",
		"html_url":      "https://github.com/o/r/pull/781",
		"action":        "merged",
		"changed_files": 10,
		"additions":     1151,
		"deletions":     13,
		"automerge":     "unknown",
	})
	mustPublish(t, ctx, log, events.Event{Type: "pr_opened", Repo: "o/r", Payload: openedPayload})
	mustPublish(t, ctx, log, events.Event{Type: "pr_review", Repo: "o/r", Payload: blockedPayload})
	mustPublish(t, ctx, log, events.Event{Type: "pr_merged", Repo: "o/r", Payload: unknownPayload})

	bodies := rec.waitForPosts(t, 3)
	wantOpened := "*PR opened:* <https://github.com/o/r/pull/781|Automerge chip (#781)> \u2014 10 files, +1151/\u221213 \u2014 automerge"
	wantReview := "*PR approved:* <https://github.com/o/r/pull/781|Automerge chip (#781)> \u2014 by @alice \u2014 no automerge (missing automerge label; blocked path: .github/**)"
	wantMerged := "*PR merged:* <https://github.com/o/r/pull/781|Automerge chip (#781)> \u2014 10 files, +1151/\u221213 \u2014 automerge: verdict pending"
	if got := lastBodyText(t, bodies[0]); got != wantOpened {
		t.Errorf("pr_opened line = %q, want %q", got, wantOpened)
	}
	if got := lastBodyText(t, bodies[1]); got != wantReview {
		t.Errorf("pr_review line = %q, want %q", got, wantReview)
	}
	if got := lastBodyText(t, bodies[2]); got != wantMerged {
		t.Errorf("pr_merged line (unknown verdict) = %q, want %q (neutral pending statement)", got, wantMerged)
	}
}

// TestPRAutomergeChip pins the chip renderer directly: the blocked gate
// trail is escaped and capped like the other dynamic segments, an empty
// trail degrades to the bare "no automerge" chip, and any non-eligible/
// blocked value ("unknown", empty) renders the neutral "verdict pending"
// statement rather than silence (issue #988). Issue #967 adds the
// fast-path pass reason and the merged-event outcome rendering.
func TestPRAutomergeChip(t *testing.T) {
	t.Parallel()
	if got, want := prAutomergeChip(fields{automerge: "eligible"}, "pr_opened"), "\u2014 automerge"; got != want {
		t.Errorf("eligible chip = %q, want %q", got, want)
	}
	blocked := prAutomergeChip(fields{automerge: "blocked", automergeReason: "blocked path: .github/**"}, "pr_review")
	if want := "\u2014 no automerge (blocked path: .github/**)"; blocked != want {
		t.Errorf("blocked chip = %q, want %q", blocked, want)
	}
	if got, want := prAutomergeChip(fields{automerge: "blocked"}, "pr_review"), "\u2014 no automerge"; got != want {
		t.Errorf("blocked-no-reason chip = %q, want %q", got, want)
	}
	escaped := prAutomergeChip(fields{automerge: "blocked", automergeReason: "blocked path: <b>a&b>"}, "pr_review")
	if want := "\u2014 no automerge (blocked path: &lt;b&gt;a&amp;b&gt;)"; escaped != want {
		t.Errorf("escaped blocked chip = %q, want %q", escaped, want)
	}
	if got := prAutomergeChip(fields{automerge: "unknown", automergeReason: "blocked path: .github/**"}, "pr_opened"); got != "\u2014 automerge: verdict pending" {
		t.Errorf("unknown chip = %q, want the neutral pending statement", got)
	}
	if got := prAutomergeChip(fields{}, "pr_opened"); got != "\u2014 automerge: verdict pending" {
		t.Errorf("absent-verdict chip = %q, want the neutral pending statement", got)
	}

	// Issue #967 detail parity: the maintainer-approval fast-path pass
	// renders its pass reason instead of the bare pass chip.
	if got, want := prAutomergeChip(fields{automerge: "eligible", automergeFastPath: "maintainer-approval"}, "pr_opened"),
		"\u2014 automerge (maintainer approved)"; got != want {
		t.Errorf("fast-path chip = %q, want %q", got, want)
	}
	// A policy-track pass keeps the bare chip (the default shape).
	if got, want := prAutomergeChip(fields{automerge: "eligible", automergeFastPath: "policy"}, "pr_opened"),
		"\u2014 automerge"; got != want {
		t.Errorf("policy-track chip = %q, want %q", got, want)
	}

	// Issue #967 merged events: the outcome renders ("automerge (policy)"
	// / "automerge (maintainer approved)"), and no stamped outcome renders
	// no chip — never "no automerge" on a merged PR.
	if got, want := prAutomergeChip(fields{automerge: "eligible", automergeFastPath: "policy"}, "pr_merged"),
		"\u2014 automerge (policy)"; got != want {
		t.Errorf("merged policy chip = %q, want %q", got, want)
	}
	if got, want := prAutomergeChip(fields{automerge: "eligible", automergeFastPath: "maintainer-approval"}, "pr_merged"),
		"\u2014 automerge (maintainer approved)"; got != want {
		t.Errorf("merged fast-path chip = %q, want %q", got, want)
	}
	if got := prAutomergeChip(fields{automerge: "eligible"}, "pr_merged"); got != "\u2014 automerge" {
		t.Errorf("legacy merged chip = %q, want the bare pass chip", got)
	}
	// Detail-class reasons (cap over with actuals vs. limits) render as-is.
	caps := prAutomergeChip(fields{automerge: "blocked", automergeReason: "over maxChangedFiles (23 > 10)"}, "pr_opened")
	if want := "\u2014 no automerge (over maxChangedFiles (23 &gt; 10))"; caps != want {
		t.Errorf("caps chip = %q, want %q", caps, want)
	}
	blockLabel := prAutomergeChip(fields{automerge: "blocked", automergeReason: "block label: needs-human"}, "pr_review")
	if want := "\u2014 no automerge (block label: needs-human)"; blockLabel != want {
		t.Errorf("block-label chip = %q, want %q", blockLabel, want)
	}

	// Issue #988 board-parity gate trail: the blocked chip exposes the full
	// ordered trail (each gate escaped), not just the leading reason, so a
	// label lead never implies a label-only fix when policy gates also fail.
	trail := prAutomergeChip(fields{automerge: "blocked",
		automergeReason:  "missing automerge label",
		automergeReasons: []string{"missing automerge label", "over maxChangedFiles (23 > 10)", "blocked path: .github/**"}}, "pr_opened")
	if want := "\u2014 no automerge (missing automerge label; over maxChangedFiles (23 &gt; 10); blocked path: .github/**)"; trail != want {
		t.Errorf("trail chip = %q, want %q", trail, want)
	}
	// The trail is bounded: past maxChipReasons gates a "+N more" wrap
	// stands in (wave-wrap-up precedent).
	many := prAutomergeChip(fields{automerge: "blocked",
		automergeReasons: []string{"block label: needs-human", "missing automerge label", "branch not in allowedBranchPrefixes", "over maxChangedFiles (23 > 10)", "over maxChangedLines (6000 > 5000)"}}, "pr_opened")
	if want := "\u2014 no automerge (block label: needs-human; missing automerge label; branch not in allowedBranchPrefixes (+2 more))"; many != want {
		t.Errorf("capped trail chip = %q, want %q", many, want)
	}
	// Events from hubs older than the trail field fall back to the legacy
	// single reason.
	legacy := prAutomergeChip(fields{automerge: "blocked", automergeReason: "blocked path: .github/**"}, "pr_opened")
	if want := "\u2014 no automerge (blocked path: .github/**)"; legacy != want {
		t.Errorf("legacy single-reason chip = %q, want %q", legacy, want)
	}
	// Repo-controlled reason text stays escaped inside the joined trail.
	escapedTrail := prAutomergeChip(fields{automerge: "blocked",
		automergeReasons: []string{"blocked path: <b>a&b>", "over maxChangedFiles (23 > 10)"}}, "pr_review")
	if want := "\u2014 no automerge (blocked path: &lt;b&gt;a&amp;b&gt;; over maxChangedFiles (23 &gt; 10))"; escapedTrail != want {
		t.Errorf("escaped trail chip = %q, want %q", escapedTrail, want)
	}
	// The compact pending statement renders for pr_merged too.
	if got := prAutomergeChip(fields{}, "pr_merged"); got != "\u2014 automerge: verdict pending" {
		t.Errorf("merged pending chip = %q, want the neutral pending statement", got)
	}
}

// TestPRDedupIsolation: two different PRs in the same repo both notify
// (dedup identity carries the PR number), while a repeat of the same PR's
// opened event is suppressed within the cooldown.
func TestPRDedupIsolation(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "pr_opened,pr_review,pr_merged")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "pr_opened", Repo: "o/r", Payload: prLifecyclePayload(1, "opened", "A", "")})
	mustPublish(t, ctx, log, events.Event{Type: "pr_opened", Repo: "o/r", Payload: prLifecyclePayload(2, "opened", "B", "")})
	rec.waitForPosts(t, 2)
	// Same PR, same transition again: suppressed by the cooldown.
	mustPublish(t, ctx, log, events.Event{Type: "pr_opened", Repo: "o/r", Payload: prLifecyclePayload(1, "opened", "A", "")})
	rec.expectQuiet(t)
	// Same PR, different transition: not suppressed (status differs).
	mustPublish(t, ctx, log, events.Event{Type: "pr_review", Repo: "o/r", Payload: prLifecyclePayload(1, "approved", "A", "rev")})
	rec.waitForPosts(t, 3)
}

// TestPRReviewDedupIsPerReviewer: two different reviewers submitting the
// same review state on the same PR within the cooldown both notify (the
// dedup identity carries the reviewer), while the same reviewer repeating
// the same state is suppressed.
func TestPRReviewDedupIsPerReviewer(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "pr_opened,pr_review,pr_merged")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Two reviewers, same state, same PR: both post.
	mustPublish(t, ctx, log, events.Event{Type: "pr_review", Repo: "o/r", Payload: prLifecyclePayload(9, "changes_requested", "A", "alice")})
	mustPublish(t, ctx, log, events.Event{Type: "pr_review", Repo: "o/r", Payload: prLifecyclePayload(9, "changes_requested", "A", "bob")})
	rec.waitForPosts(t, 2)
	// Same reviewer, same state again: suppressed by the cooldown.
	mustPublish(t, ctx, log, events.Event{Type: "pr_review", Repo: "o/r", Payload: prLifecyclePayload(9, "changes_requested", "A", "bob")})
	rec.expectQuiet(t)
}

// TestPREventsThreadPerPR: PR lifecycle events for one repo#N thread under
// a single root; a different PR opens its own root.
func TestPREventsThreadPerPR(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	n := newTestNotifier(t, evtLog, srv.URL, "pr_opened,pr_review,pr_merged")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_opened", Repo: "o/r", Payload: prLifecyclePayload(7, "opened", "T", "")})
	stub.waitForPosts(t, 1)
	if _, ok := stub.threadTSOf(t, 0); ok {
		t.Fatal("first PR event must open the root without thread_ts")
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_review", Repo: "o/r", Payload: prLifecyclePayload(7, "approved", "T", "rev")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("same-PR review thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_opened", Repo: "o/r", Payload: prLifecyclePayload(8, "opened", "T", "")})
	stub.waitForPosts(t, 3)
	if _, ok := stub.threadTSOf(t, 2); ok {
		t.Fatal("a different PR must open its own root, not thread into #7's")
	}
}

// ---------- Slack Bot Token transport (issue #531) ----------

// newBotTestNotifier builds a notifier on the Web API (chat.postMessage)
// transport pointed at baseURL (an httptest server), with no webhook.
func newBotTestNotifier(t *testing.T, log events.EventLog, baseURL, filters string, mut ...func(*Config)) *Notifier {
	t.Helper()
	return newTestNotifier(t, log, "", filters, append([]func(*Config){
		func(c *Config) {
			c.SlackBotToken = "xoxb-test-token"
			c.SlackChannel = "C123"
			c.SlackAPIBaseURL = baseURL
		},
	}, mut...)...)
}

// TestNewTransportValidationMatrix pins the issue #531 transport validation:
// exactly one transport must be configured; a Bot Token requires a channel
// and a channel requires a Bot Token; with both transports the Bot Token
// wins. Error messages never quote the webhook URL or the bot token.
func TestNewTransportValidationMatrix(t *testing.T) {
	log := events.NewMemoryEventLog(16)
	secretToken := "xoxb-supersecret"
	secretWebhook := "https://hooks.slack.com/services/T1/B2/secretsecret"
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
		bot     bool // expect the Bot Token transport active
	}{
		{"none", Config{EventLog: log}, true, false},
		{"webhook only", Config{EventLog: log, SlackWebhookURL: secretWebhook}, false, false},
		{"token without channel", Config{EventLog: log, SlackBotToken: secretToken}, true, false},
		{"channel without token", Config{EventLog: log, SlackChannel: "C1"}, true, false},
		{"token with channel", Config{EventLog: log, SlackBotToken: secretToken, SlackChannel: "C1"}, false, true},
		{"both transports: bot wins", Config{EventLog: log, SlackWebhookURL: secretWebhook, SlackBotToken: secretToken, SlackChannel: "C1"}, false, true},
		{"bad api base", Config{EventLog: log, SlackBotToken: secretToken, SlackChannel: "C1", SlackAPIBaseURL: "not-a-url"}, true, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n, err := New(tc.cfg)
			if tc.wantErr {
				if err == nil {
					t.Fatal("New = nil error, want error")
				}
				// Secrets never appear in validation errors.
				if strings.Contains(err.Error(), secretToken) || strings.Contains(err.Error(), secretWebhook) {
					t.Fatalf("error leaks a secret: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if tc.bot != (n.botToken != "") {
				t.Fatalf("botToken active = %v, want %v", n.botToken != "", tc.bot)
			}
		})
	}
}

// TestBotTokenTransportThreadsViaChatPostMessage is the issue #531 core
// behavior: the Bot Token transport posts to <base>chat.postMessage with an
// Authorization: Bearer header and a channel in the payload; the response
// ts is persisted through ThreadStore.Put and the next event for the same
// thread key carries thread_ts.
func TestBotTokenTransportThreadsViaChatPostMessage(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := &recordingThreadStore{memory: newMemoryThreadStore(DefaultThreadTTL, time.Now)}
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "needs-attention,egress_denied",
		func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	stub.waitForPosts(t, 1)
	if got := stub.authOf(t, 0); got != "Bearer xoxb-test-token" {
		t.Errorf("Authorization = %q, want the Bearer bot token", got)
	}
	if got := stub.pathOf(t, 0); got != "/api/chat.postMessage" {
		t.Errorf("path = %q, want /api/chat.postMessage", got)
	}
	if got, _ := stub.bodies[0]["channel"].(string); got != "C123" {
		t.Errorf("payload channel = %q, want C123", got)
	}
	// Link unfurling must be disabled on the Bot Token transport (issue #540).
	for _, k := range []string{"unfurl_links", "unfurl_media"} {
		if v, ok := stub.bodies[0][k].(bool); !ok || v {
			t.Errorf("payload %s = %v (%T), want false", k, stub.bodies[0][k], stub.bodies[0][k])
		}
	}
	if _, ok := stub.threadTSOf(t, 0); ok {
		t.Fatal("first event must open the root without thread_ts")
	}
	// recordThread runs after the HTTP handler returns: wait for the Put.
	putsDeadline := time.After(5 * time.Second)
	for threads.puts.Load() == 0 {
		select {
		case <-putsDeadline:
			t.Fatal("timed out waiting for ThreadStore.Put (root ts persisted)")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	if threads.puts.Load() != 1 {
		t.Fatalf("ThreadStore.Put calls = %d, want 1 (root ts persisted)", threads.puts.Load())
	}
	if ch, ts, _, ok, err := threads.memory.Lookup(ctx, "s1"); err != nil || !ok || ts != tsAt(1) || ch != "C1" {
		t.Fatalf("thread mapping = (%q, %q, %v, %v), want (%q, %q, true, nil)", ch, ts, ok, err, "C1", tsAt(1))
	}

	// Second event for the same session threads into the root.
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("example.com", "fqDENY")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("threaded reply thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}
	if threads.puts.Load() != 1 {
		t.Fatalf("ThreadStore.Put calls = %d, want 1 (a threaded reply must not refresh the mapping)", threads.puts.Load())
	}
}

// TestDeploymentUpdatedThreadsPerRepoTag pins the issue #666 behavior: the
// first deployment_updated for a (repo, tag) roots the conversation with a
// bold "Deployment" + unbolded version/environment first line; every later
// status transition for the same key threads beneath it; a different tag
// roots its own thread.
func TestDeploymentUpdatedThreadsPerRepoTag(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := &recordingThreadStore{memory: newMemoryThreadStore(DefaultThreadTTL, time.Now)}
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "deployment_updated",
		func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// deploying roots: no thread_ts, the first line is the bold "Deployment"
	// + unbolded version/environment header, and the status line makes the
	// transition visible.
	mustPublish(t, ctx, evtLog, events.Event{Type: "deployment_updated", Repo: "o/r", Payload: deploymentUpdatedPayload("v1.2.3", "production", "deploying")})
	stub.waitForPosts(t, 1)
	if _, ok := stub.threadTSOf(t, 0); ok {
		t.Fatal("first deployment_updated must open the root without thread_ts")
	}
	text := rootTextOf(t, stub, 0)
	firstLine, _, _ := strings.Cut(text, "\n")
	if firstLine != "*Deployment* v1.2.3 production" {
		t.Errorf("root first line = %q, want %q", firstLine, "*Deployment* v1.2.3 production")
	}
	if !strings.Contains(text, "*Status:* deploying") {
		t.Errorf("root body missing status line: %s", text)
	}

	// recordThread stores the root under the per-(repo, tag) key.
	putsDeadline := time.After(5 * time.Second)
	for threads.puts.Load() == 0 {
		select {
		case <-putsDeadline:
			t.Fatal("timed out waiting for ThreadStore.Put (root ts persisted)")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	if ch, ts, _, ok, err := threads.memory.Lookup(ctx, "deployment:o/r#v1.2.3"); err != nil || !ok || ts != tsAt(1) || ch != "C1" {
		t.Fatalf("thread mapping = (%q, %q, %v, %v), want (\"C1\", %q, true, nil)", ch, ts, ok, err, tsAt(1))
	}

	// verified for the same (repo, tag) threads under the root: the distinct
	// status keeps it past the dedup cooldown (the dedup key already carries
	// f.status + f.deployment).
	mustPublish(t, ctx, evtLog, events.Event{Type: "deployment_updated", Repo: "o/r", Payload: deploymentUpdatedPayload("v1.2.3", "production", "verified")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("verified reply thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}
	if reply := rootTextOf(t, stub, 1); !strings.Contains(reply, "*Deployment* v1.2.3 production") || !strings.Contains(reply, "*Status:* verified") {
		t.Errorf("threaded reply missing Deployment/Status line: %s", reply)
	}
	if threads.puts.Load() != 1 {
		t.Fatalf("ThreadStore.Put calls = %d, want 1 (a threaded reply must not refresh the mapping)", threads.puts.Load())
	}

	// A different tag roots its own thread under its own key.
	mustPublish(t, ctx, evtLog, events.Event{Type: "deployment_updated", Repo: "o/r", Payload: deploymentUpdatedPayload("v2.0.0", "production", "deploying")})
	stub.waitForPosts(t, 3)
	if _, ok := stub.threadTSOf(t, 2); ok {
		t.Fatal("a different tag must open its own root, not thread into v1.2.3's")
	}
	// Wait for the second root's recordThread Put before asserting its mapping.
	putsDeadline = time.After(5 * time.Second)
	for threads.puts.Load() < 2 {
		select {
		case <-putsDeadline:
			t.Fatal("timed out waiting for ThreadStore.Put (v2.0.0 root ts persisted)")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	if ch, ts, _, ok, err := threads.memory.Lookup(ctx, "deployment:o/r#v2.0.0"); err != nil || !ok || ts != tsAt(3) || ch != "C1" {
		t.Fatalf("v2.0.0 mapping = (%q, %q, %v, %v), want (\"C1\", %q, true, nil)", ch, ts, ok, err, tsAt(3))
	}
}

// TestDeploymentUpdatedBrokenThreadStoreStillDelivers: a failing thread
// store degrades threading to one root per event but must never drop a
// delivery — the same best-effort semantics as every other alert delivery.
func TestDeploymentUpdatedBrokenThreadStoreStillDelivers(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "deployment_updated",
		func(c *Config) { c.ThreadStore = brokenThreadStore{} })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "deployment_updated", Repo: "o/r", Payload: deploymentUpdatedPayload("v1.2.3", "production", "deploying")})
	stub.waitForPosts(t, 1)
	if _, ok := stub.threadTSOf(t, 0); ok {
		t.Fatal("root post must not carry thread_ts")
	}
	// The second event for the same key finds no mapping (store error); it
	// must still deliver — re-rooted best-effort, never dropped.
	mustPublish(t, ctx, evtLog, events.Event{Type: "deployment_updated", Repo: "o/r", Payload: deploymentUpdatedPayload("v1.2.3", "production", "verified")})
	stub.waitForPosts(t, 2)
	if _, ok := stub.threadTSOf(t, 1); ok {
		t.Fatal("unmappable event must re-root without thread_ts, never drop")
	}
	if text := rootTextOf(t, stub, 1); !strings.Contains(text, "*Status:* verified") {
		t.Errorf("re-rooted post missing status line: %s", text)
	}
}

// TestBotTokenOKFalseFailsAndDedupNotBurned: chat.postMessage answers
// HTTP 200 with ok:false on errors — that is a delivery failure (retried
// then dropped) and must not burn the dedup cooldown, so a repeat of the
// same event after the sink recovers posts successfully.
func TestBotTokenOKFalseFailsAndDedupNotBurned(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	var mu sync.Mutex
	healthy := false
	var posts atomic.Int64
	arrived := make(chan struct{}, 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		posts.Add(1)
		select {
		case arrived <- struct{}{}:
		default:
		}
		mu.Lock()
		ok := healthy
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if !ok {
			_, _ = w.Write([]byte(`{"ok":false,"error":"channel_not_found"}`))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true,"channel":"C123","ts":"100.0009"}`))
	}))
	t.Cleanup(srv.Close)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "needs-attention")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	payload := sessionUpdatedPayload(t, "s1", "needs-attention")
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: payload})
	// The failure exhausts the retry budget (maxDeliverAttempts) then drops.
	for i := 0; i < maxDeliverAttempts; i++ {
		select {
		case <-arrived:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for attempt %d", i+1)
		}
	}
	select {
	case <-arrived:
		t.Fatal("delivery must stop after maxDeliverAttempts")
	case <-time.After(150 * time.Millisecond):
	}
	// Sink recovers; the same event must not be dedup-suppressed.
	mu.Lock()
	healthy = true
	mu.Unlock()
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: payload})
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the retry-after-recovery post")
	}
}

// TestBotTokenStaleThreadReRoot: a msg_ts rejection of the stored thread_ts
// (HTTP 200 with ok:false, the Web API shape) triggers a single re-root
// with a fresh root message; the refreshed ts then threads later events.
func TestBotTokenStaleThreadReRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	// Request-aware Web API stub: every request answers {ok, channel, ts}
	// with a synthetic increasing ts, except the first request that carries
	// thread_ts — it is rejected with the stale-thread msg_ts error (HTTP
	// 200 with ok:false, the Web API shape).
	var mu sync.Mutex
	var bodies []map[string]any
	var reqs int
	arrived := make(chan struct{}, 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		var parsed map[string]any
		_ = json.Unmarshal(body, &parsed)
		mu.Lock()
		reqs++
		bodies = append(bodies, parsed)
		mu.Unlock()
		select {
		case arrived <- struct{}{}:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		if _, threaded := parsed["thread_ts"]; threaded {
			mu.Lock()
			first := reqs == 2
			mu.Unlock()
			if first {
				_, _ = w.Write([]byte(`{"ok":false,"error":"msg_ts"}`))
				return
			}
		}
		mu.Lock()
		cur := reqs
		mu.Unlock()
		_, _ = fmt.Fprintf(w, `{"ok":true,"channel":"C123","ts":"100.%04d"}`, cur)
	}))
	t.Cleanup(srv.Close)
	waitFor := func(count int) []map[string]any {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			mu.Lock()
			got := len(bodies)
			mu.Unlock()
			if got >= count {
				mu.Lock()
				defer mu.Unlock()
				return append([]map[string]any(nil), bodies...)
			}
			select {
			case <-arrived:
			case <-deadline:
				t.Fatalf("timed out waiting for %d posts, got %d", count, got)
			}
		}
	}
	threadTSOf := func(bs []map[string]any, i int) (string, bool) {
		v, ok := bs[i]["thread_ts"].(string)
		return v, ok
	}

	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "needs-attention,egress_denied")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	bs := waitFor(1) // root, ts recorded
	if _, ok := threadTSOf(bs, 0); ok {
		t.Fatal("first event must open the root without thread_ts")
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("stale.example", "fqDENY")})
	bs = waitFor(3) // threaded reply rejected with msg_ts, then a single re-root
	if ts, ok := threadTSOf(bs, 1); !ok || ts != "100.0001" {
		t.Fatalf("threaded reply thread_ts = (%q, %v), want (\"100.0001\", true)", ts, ok)
	}
	if _, ok := threadTSOf(bs, 2); ok {
		t.Fatal("re-root must post without thread_ts")
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("fresh.example", "fqDENY")})
	bs = waitFor(4)
	if ts, ok := threadTSOf(bs, 3); !ok || ts != "100.0003" {
		t.Fatalf("post-re-root thread_ts = (%q, %v), want (\"100.0003\", true)", ts, ok)
	}
}

// TestIsStaleThreadErrorCodes pins the stale-thread matcher's vocabulary:
// the incoming-webhook-era codes (msg_ts/not_in_channel) AND the Web API
// (chat.postMessage) codes (thread_not_found/cant_see_thread) must all map
// to the re-root path (review on #535: the Web API codes were unmatched and
// would silently burn the retry budget instead of re-rooting).
func TestIsStaleThreadErrorCodes(t *testing.T) {
	stale := []string{
		"msg_ts",
		"msg_ts_not_found in channel or not found",
		"not_in_channel",
		"thread_not_found",
		"cant_see_thread",
		"message_not_found", // chat.update on a deleted message (issue #574)
	}
	fresh := []string{
		"",
		"channel_not_found",
		"ratelimited",
		"invalid_arguments",
	}
	for _, e := range stale {
		if !isStaleThreadError(e) {
			t.Errorf("isStaleThreadError(%q) = false, want true", e)
		}
	}
	for _, e := range fresh {
		if isStaleThreadError(e) {
			t.Errorf("isStaleThreadError(%q) = true, want false", e)
		}
	}
}

// TestBotTokenStaleThreadReRootWebApiCodes verifies end-to-end on the
// Bot Token (chat.postMessage) transport that the Web API's stale-thread
// error codes (thread_not_found, cant_see_thread) trigger the same single
// re-root as the webhook-era codes.
func TestBotTokenStaleThreadReRootWebApiCodes(t *testing.T) {
	for _, code := range []string{"thread_not_found", "cant_see_thread"} {
		t.Run(code, func(t *testing.T) {
			evtLog := events.NewMemoryEventLog(64)
			var mu sync.Mutex
			var bodies []map[string]any
			var reqs int
			arrived := make(chan struct{}, 64)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				body, _ := io.ReadAll(req.Body)
				var parsed map[string]any
				_ = json.Unmarshal(body, &parsed)
				mu.Lock()
				reqs++
				threaded := reqs == 2 // the first threaded reply hits the stale mapping
				bodies = append(bodies, parsed)
				cur := reqs
				mu.Unlock()
				select {
				case arrived <- struct{}{}:
				default:
				}
				w.Header().Set("Content-Type", "application/json")
				if threaded {
					_, _ = fmt.Fprintf(w, `{"ok":false,"error":%q}`, code)
					return
				}
				_, _ = fmt.Fprintf(w, `{"ok":true,"channel":"C123","ts":"100.%04d"}`, cur)
			}))
			t.Cleanup(srv.Close)

			n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "needs-attention,egress_denied")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n.Start(ctx)

			waitForPosts := func(count int) []map[string]any {
				t.Helper()
				deadline := time.After(5 * time.Second)
				for {
					mu.Lock()
					got := len(bodies)
					mu.Unlock()
					if got >= count {
						mu.Lock()
						defer mu.Unlock()
						return append([]map[string]any(nil), bodies...)
					}
					select {
					case <-arrived:
					case <-deadline:
						t.Fatalf("timed out waiting for %d posts, got %d", count, got)
					}
				}
			}

			mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
			bs := waitForPosts(1) // root, ts recorded
			if _, ok := bs[0]["thread_ts"]; ok {
				t.Fatal("first event must open the root without thread_ts")
			}
			mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("stale.example", "fqDENY")})
			bs = waitForPosts(3) // threaded reply rejected as stale, then a single re-root
			if ts, ok := bs[1]["thread_ts"].(string); !ok || ts != "100.0001" {
				t.Fatalf("threaded reply thread_ts = (%v, %T), want (\"100.0001\", string)", bs[1]["thread_ts"], bs[1]["thread_ts"])
			}
			if _, ok := bs[2]["thread_ts"]; ok {
				t.Fatal("re-root must post without thread_ts")
			}
			mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("fresh.example", "fqDENY")})
			bs = waitForPosts(4)
			if ts, ok := bs[3]["thread_ts"].(string); !ok || ts != "100.0003" {
				t.Fatalf("post-re-root thread_ts = (%v, %T), want (\"100.0003\", string)", bs[3]["thread_ts"], bs[3]["thread_ts"])
			}
		})
	}
}

// TestWebhookTransportSendsNoAuthorizationHeader pins the fallback: a
// webhook-only deployment posts to the webhook URL with no Authorization
// header — byte-identical to the pre-#531 behavior.
func TestWebhookTransportSendsNoAuthorizationHeader(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	stub.waitForPosts(t, 1)
	if got := stub.authOf(t, 0); got != "" {
		t.Errorf("webhook transport Authorization = %q, want empty", got)
	}
	if got := stub.pathOf(t, 0); got != "/" {
		t.Errorf("webhook transport path = %q, want / (the webhook URL itself)", got)
	}
	if _, ok := stub.bodies[0]["channel"]; ok {
		t.Error("webhook transport payload must not carry a channel key")
	}
	// The incoming-webhook transport also disables link unfurling (issue #540).
	for _, k := range []string{"unfurl_links", "unfurl_media"} {
		if v, ok := stub.bodies[0][k].(bool); !ok || v {
			t.Errorf("payload %s = %v (%T), want false", k, stub.bodies[0][k], stub.bodies[0][k])
		}
	}
}

// ---------- issue_created events (issue #550) ----------

func issueCreatedPayload(number int, title, sessionID string, solve, queueSolve bool) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":         "issue_created",
		"repo":         "o/r",
		"issue_number": number,
		"html_url":     fmt.Sprintf("https://github.com/o/r/issues/%d", number),
		"title":        title,
		"session_id":   sessionID,
		"solve":        solve,
		"queue_solve":  queueSolve,
	})
	return b
}

// TestCompactStatusLinesGolden pins the exact one-line issue #784 target
// formats for issue_created, solve_started, and egress_denied (with the
// Open session deep link inline): a single mrkdwn section whose text
// fallback equals the line.
func TestCompactStatusLinesGolden(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "issue_created,solve_started,egress_denied", func(c *Config) {
		c.PublicURL = "https://pub.example.com"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(780, "Planner-aware fork: preserve session kind + Slack thread", "s-780", false, true)})
	mustPublish(t, ctx, log, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "s-779",
		Payload: solveStartedPayload(779, "s-779")})
	mustPublish(t, ctx, log, events.Event{Type: "egress_denied", SessionID: "s-781",
		Payload: egressDeniedPayload("api.example.com", "fqDENY")})

	bodies := rec.waitForPosts(t, 3)
	wants := []string{
		"*Issue created:* <https://github.com/o/r/issues/780|o/r#780> Planner-aware fork: preserve session kind + Slack thread (solve queue requested) <https://pub.example.com/#s/s-780|Open session>",
		"*Solve started:* <https://github.com/o/r/issues/779|o/r#779> <https://pub.example.com/#s/s-779|Open session>",
		"*Egress denied:* api.example.com fqDENY <https://pub.example.com/#s/s-781|Open session>",
	}
	for i, want := range wants {
		var p struct {
			Text   string `json:"text"`
			Blocks []struct {
				Type string `json:"type"`
				Text struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"text"`
			} `json:"blocks"`
		}
		if err := json.Unmarshal([]byte(bodies[i]), &p); err != nil || len(p.Blocks) != 1 ||
			p.Blocks[0].Type != "section" || p.Blocks[0].Text.Type != "mrkdwn" {
			t.Fatalf("body %d is not a single-section Block Kit payload: %v (%s)", i, err, bodies[i])
		}
		if got := p.Blocks[0].Text.Text; got != want {
			t.Errorf("body %d line = %q, want %q", i, got, want)
		}
		if p.Text != want {
			t.Errorf("body %d text fallback = %q, want %q", i, p.Text, want)
		}
	}
}

// TestIssueCreatedFilterGating: issue_created posts only when the filter is
// enabled (explicit token or the empty-filters default set).
func TestIssueCreatedFilterGating(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Filter list without issue_created: silent.
	recOff, tsOff := newRecorder(t)
	newTestNotifier(t, log, tsOff.URL, "needs-attention,pr_opened").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r", Payload: issueCreatedPayload(7, "T", "", false, false)})
	recOff.expectQuiet(t)

	// Explicit issue_created: posts.
	recOn, tsOn := newRecorder(t)
	newTestNotifier(t, log, tsOn.URL, "issue_created").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r", Payload: issueCreatedPayload(8, "T", "", false, false)})
	recOn.waitForPosts(t, 1)

	// Empty filters enable issue_created too (default set after upgrade).
	recAll, tsAll := newRecorder(t)
	newTestNotifier(t, log, tsAll.URL, "").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r", Payload: issueCreatedPayload(9, "T", "", false, false)})
	recAll.waitForPosts(t, 1)
}

// TestIssueCreatedDedupIsPerIssue: two issues submitted from the SAME
// planner session within the dedup cooldown both notify (the dedup identity
// carries repo#issueNumber, not the bare session id), while a repeat of the
// same issue's event is suppressed. Without the per-issue identity the
// session-scoped dedupIdentity would swallow the second alert entirely.
func TestIssueCreatedDedupIsPerIssue(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "issue_created")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Same session, two distinct issues: both post.
	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(7, "A", "s1", false, false)})
	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(8, "B", "s1", false, false)})
	rec.waitForPosts(t, 2)

	// Repeat of either issue: suppressed by the cooldown.
	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(7, "A", "s1", false, false)})
	rec.expectQuiet(t)
}

// TestIssueCreatedPayloadRender: the compact "*Issue created:* <repo#N link>
// <title> (solve note)" line (issue #784); unparseable payloads are dropped.
func TestIssueCreatedPayloadRender(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "issue_created")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(7, "<b>Fix</b> & ship", "s1", true, false)})
	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(8, "Queued", "", false, true)})
	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r", Payload: json.RawMessage(`{`)})

	bodies := rec.waitForPosts(t, 2)
	rec.expectQuiet(t) // the malformed third payload must never post
	section := lastBodyText(t, bodies[0])
	if !strings.HasPrefix(section, "*Issue created:* <https://github.com/o/r/issues/7|o/r#7>") {
		t.Errorf("line missing label/repo#N link: %q", section)
	}
	if !strings.Contains(section, "&lt;b&gt;Fix&lt;/b&gt; &amp; ship") {
		t.Errorf("title not escaped: %q", section)
	}
	if !strings.Contains(section, "(solve queued)") {
		t.Errorf("solve note missing: %q", section)
	}
	other := lastBodyText(t, bodies[1])
	if !strings.Contains(other, "(solve queue requested)") {
		t.Errorf("queue-solve note missing: %q", other)
	}
	if strings.Contains(other, "(solve queued)") {
		t.Errorf("queue_solve must not render the solve note: %q", other)
	}
	if strings.Contains(section, "\n") || strings.Contains(other, "\n") {
		t.Errorf("compact lines must stay single-line: %q / %q", section, other)
	}
}

// TestIssueCreatedSessionIDDoesNotRender: the compact issue_created line
// (issue #784) carries no *Session:* field line, so a client-controlled
// session_id (issue #550 review territory) can no longer forge mrkdwn lines
// through it at all — the id only reaches the render inside the session
// deep link, never as section text. PublicURL is set so the deep-link path
// (sessionLink) is actually exercised with the hostile id.
func TestIssueCreatedSessionIDDoesNotRender(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "issue_created", func(c *Config) {
		c.PublicURL = "https://agents.example.com"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	long := strings.Repeat("x", 3000)
	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(7, "T", "s1\n*Session:* forged line "+long, false, false)})

	body := rec.waitForPosts(t, 1)[0]
	section := lastBodyText(t, body)
	if strings.Contains(section, "*Session:*") || strings.Contains(section, "forged") {
		t.Errorf("session_id leaked into the compact line: %q", section)
	}
	if strings.Contains(section, "\n") {
		t.Errorf("session_id forged a line break into the compact line: %q", section)
	}
	if strings.Contains(section, strings.Repeat("x", 300)) {
		t.Errorf("oversized session_id leaked into the compact line: %q", section)
	}
}

// TestIssueCreatedMalformedSessionIDNoLink: sessionLink validates the id
// before building the deep link, so a crafted client-supplied session_id
// containing mrkdwn breakouts (`>`, spaces) or exceeding the 128-char cap
// renders no <link|Open session> at all (fail-closed) — a forged link can
// never reach the Slack channel, and the section stays under Slack's
// 3000-char limit. A safe id on the same path still renders.
func TestIssueCreatedMalformedSessionIDNoLink(t *testing.T) {
	for _, tc := range []struct {
		name    string
		session string
	}{
		{name: "mrkdwn breakout", session: "x> <https://evil.example/pwn|click here> <y"},
		{name: "oversized", session: strings.Repeat("a", 129)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := events.NewMemoryEventLog(64)
			rec, ts := newRecorder(t)
			n := newTestNotifier(t, log, ts.URL, "issue_created", func(c *Config) {
				c.PublicURL = "https://agents.example.com"
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n.Start(ctx)

			mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r",
				Payload: issueCreatedPayload(7, "T", tc.session, false, false)})

			body := rec.waitForPosts(t, 1)[0]
			section := lastBodyText(t, body)
			if strings.Contains(section, "Open session") || strings.Contains(section, "evil.example") {
				t.Errorf("malformed session_id rendered a session link: %q", section)
			}
			if len(section) > 3000 {
				t.Errorf("section exceeds Slack's 3000-char limit: %d chars", len(section))
			}
		})
	}

	// A safe id still renders the deep link on the same path.
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "issue_created", func(c *Config) {
		c.PublicURL = "https://agents.example.com"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(8, "T", "safe.id-1_2", false, false)})

	body := rec.waitForPosts(t, 1)[0]
	section := lastBodyText(t, body)
	if !strings.Contains(section, "<https://agents.example.com/#s/safe.id-1_2|Open session>") {
		t.Errorf("safe session_id did not render the deep link: %q", section)
	}
}

// TestIssueCreatedThreadsUnderSessionRoot: with the planner session's thread
// already mapped, the issue_created alert replies into it; without a mapping
// it roots (and records itself for the session key).
func TestIssueCreatedThreadsUnderSessionRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	ctx := context.Background()
	// The /plan root was recorded for the session (e.g. by the slackbot
	// listener or a prior notifier event).
	if err := threads.Put(ctx, "s1", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "issue_created", func(c *Config) {
		c.ThreadStore = threads
	})
	cancel, done := context.WithCancel(context.Background())
	defer done()
	n.Start(cancel)

	mustPublish(t, cancel, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(7, "T", "s1", false, false)})
	stub.waitForPosts(t, 1)
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != tsAt(1) {
		t.Fatalf("issue_created thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}

	// Unmapped session: roots instead of threading.
	mustPublish(t, cancel, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s2",
		Payload: issueCreatedPayload(8, "T", "s2", false, false)})
	stub.waitForPosts(t, 2)
	if _, ok := stub.threadTSOf(t, 1); ok {
		t.Fatal("unmapped session must open a root without thread_ts")
	}
}

// ---------- solve_started events (issue #551) ----------

func solveStartedPayload(number int, sessionID string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":         "solve_started",
		"repo":         "o/r",
		"issue_number": number,
		"session_id":   sessionID,
	})
	return b
}

// TestSolveStartedFilterGating: solve_started posts only when the filter is
// enabled (explicit token or the empty-filters default set).
func TestSolveStartedFilterGating(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Filter list without solve_started: silent.
	recOff, tsOff := newRecorder(t)
	newTestNotifier(t, log, tsOff.URL, "needs-attention,issue_created").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "solve_started", Repo: "o/r", Payload: solveStartedPayload(7, "s1")})
	recOff.expectQuiet(t)

	// Explicit solve_started: posts.
	recOn, tsOn := newRecorder(t)
	newTestNotifier(t, log, tsOn.URL, "solve_started").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "solve_started", Repo: "o/r", Payload: solveStartedPayload(8, "s1")})
	recOn.waitForPosts(t, 1)

	// Empty filters enable solve_started too (default set after upgrade).
	recAll, tsAll := newRecorder(t)
	newTestNotifier(t, log, tsAll.URL, "").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "solve_started", Repo: "o/r", Payload: solveStartedPayload(9, "s1")})
	recAll.waitForPosts(t, 1)
}

// TestSolveStartedPayloadRender: the compact "*Solve started:* <repo#N
// link>" line (issue #784), and no post for unparseable payloads.
func TestSolveStartedPayloadRender(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "solve_started")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "s1",
		Payload: solveStartedPayload(7, "s1")})
	mustPublish(t, ctx, log, events.Event{Type: "solve_started", Repo: "o/r", Payload: json.RawMessage(`{`)})

	bodies := rec.waitForPosts(t, 1)
	rec.expectQuiet(t) // the malformed payload must never post
	section := lastBodyText(t, bodies[0])
	if !strings.HasPrefix(section, "*Solve started:* <https://github.com/o/r/issues/7|o/r#7>") {
		t.Errorf("line missing label/repo#N link: %q", section)
	}
	if strings.Contains(section, "*Session:*") {
		t.Errorf("compact line must not carry the session field line: %q", section)
	}
}

// TestSolveStartedThreadsUnderIssueKey: solve_started threads under the
// issue:<repo>#<N> key, which mirrorIssueThread records when the issue's
// issue_created delivery is posted (issue #553) — no hand-seeded store
// entries. With no prior issue_created delivery the key is unmapped: the
// alert roots (the documented degradation for issues created outside the
// notifier) and recordThread stores its root under the same key, so a later
// solve for the same issue threads beneath it.
func TestSolveStartedThreadsUnderIssueKey(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newTestNotifier(t, evtLog, srv.URL, "issue_created,solve_started", func(c *Config) {
		c.ThreadStore = threads
	})
	cancel, done := context.WithCancel(context.Background())
	defer done()
	n.Start(cancel)

	// issue_created for issue 7 roots its own thread and mirrors the
	// "issue:o/r#7" alias; the solve for that issue threads into the same
	// conversation.
	mustPublish(t, cancel, evtLog, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(7, "Fix the thing", "s-9", false, false)})
	stub.waitForPosts(t, 1)
	waitForMapping(t, threads, "issue:o/r#7", "C1", tsAt(1))

	mustPublish(t, cancel, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "s1",
		Payload: solveStartedPayload(7, "s1")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("solve_started thread_ts = (%q, %v), want (%q, true) — the issue's thread", ts, ok, tsAt(1))
	}

	// Unmapped issue key (issue 8 was never reported via issue_created):
	// roots instead of threading, and the root becomes the key's mapping.
	mustPublish(t, cancel, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "s2",
		Payload: solveStartedPayload(8, "s2")})
	stub.waitForPosts(t, 3)
	if _, ok := stub.threadTSOf(t, 2); ok {
		t.Fatal("unmapped issue key must open a root without thread_ts")
	}
	waitForMapping(t, threads, "issue:o/r#8", "C1", tsAt(3))

	// A later solve for the same issue threads under that root.
	mustPublish(t, cancel, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "s3",
		Payload: solveStartedPayload(8, "s3")})
	stub.waitForPosts(t, 4)
	if ts, ok := stub.threadTSOf(t, 3); !ok || ts != tsAt(3) {
		t.Fatalf("second solve_started thread_ts = (%q, %v), want (%q, true) — the issue's own root", ts, ok, tsAt(3))
	}
}

// ---------- planner_turn_end events (issue #554) ----------

func plannerTurnEndPayload(sessionID, summary string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":       "planner_turn_end",
		"repo":       "o/r",
		"session_id": sessionID,
		"summary":    summary,
	})
	return b
}

// TestPlannerTurnEndFilterGating: planner_turn_end posts only when the
// filter is enabled (explicit token or the empty-filters default set).
func TestPlannerTurnEndFilterGating(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Filter list without planner_turn_end: silent.
	recOff, tsOff := newRecorder(t)
	newTestNotifier(t, log, tsOff.URL, "needs-attention,solve_started").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "planner_turn_end", Repo: "o/r", Payload: plannerTurnEndPayload("s1", "turn one done")})
	recOff.expectQuiet(t)

	// Explicit planner_turn_end: posts.
	recOn, tsOn := newRecorder(t)
	newTestNotifier(t, log, tsOn.URL, "planner_turn_end").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "planner_turn_end", Repo: "o/r", Payload: plannerTurnEndPayload("s1", "turn one done")})
	recOn.waitForPosts(t, 1)

	// Empty filters enable planner_turn_end too (default set after upgrade).
	recAll, tsAll := newRecorder(t)
	newTestNotifier(t, log, tsAll.URL, "").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "planner_turn_end", Repo: "o/r", Payload: plannerTurnEndPayload("s1", "turn one done")})
	recAll.waitForPosts(t, 1)
}

// TestPlannerTurnEndPayloadRender: header "Planner turn complete", the
// summary and session lines in the section, and no post for unparseable
// payloads.
func TestPlannerTurnEndPayloadRender(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "planner_turn_end", func(c *Config) {
		c.PublicURL = "https://hub.example"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", "Drafted issue #1: fix the flake.")})
	mustPublish(t, ctx, log, events.Event{Type: "planner_turn_end", Repo: "o/r", Payload: json.RawMessage(`{`)})

	bodies := rec.waitForPosts(t, 1)
	rec.expectQuiet(t) // the malformed payload must never post
	var p struct {
		Blocks []struct {
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(bodies[0]), &p); err != nil || len(p.Blocks) < 2 {
		t.Fatalf("body is not a Block Kit payload: %v (%s)", err, bodies[0])
	}
	if p.Blocks[0].Text.Text != "Planner turn complete" {
		t.Errorf("header = %q", p.Blocks[0].Text.Text)
	}
	section := p.Blocks[1].Text.Text
	if !strings.Contains(section, "Drafted issue #1: fix the flake.") {
		t.Errorf("section missing summary: %q", section)
	}
	if !strings.Contains(section, "*Session:* s1") {
		t.Errorf("section missing session line: %q", section)
	}
	if !strings.Contains(section, "<https://hub.example/#s/s1|Open session>") {
		t.Errorf("section missing session deep link: %q", section)
	}
}

// TestPlannerTurnEndThreadsUnderSessionRoot: with the /plan root recorded for
// the session (slackbot.runPlan), the turn summary replies into it; without a
// mapping it roots (and records itself under the session key).
func TestPlannerTurnEndThreadsUnderSessionRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	ctx := context.Background()
	if err := threads.Put(ctx, "s1", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "planner_turn_end", func(c *Config) {
		c.ThreadStore = threads
	})
	cancel, done := context.WithCancel(context.Background())
	defer done()
	n.Start(cancel)

	mustPublish(t, cancel, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", "turn one done")})
	stub.waitForPosts(t, 1)
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != tsAt(1) {
		t.Fatalf("planner_turn_end thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}

	// Unmapped session: roots instead of threading.
	mustPublish(t, cancel, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s2",
		Payload: plannerTurnEndPayload("s2", "turn one done")})
	stub.waitForPosts(t, 2)
	if _, ok := stub.threadTSOf(t, 1); ok {
		t.Fatal("unmapped session must open a root without thread_ts")
	}
	waitForMapping(t, threads, "s2", "C1", tsAt(2))
}

// TestThreadedPlannerTurnDropsRootChrome (issue #672): a planner_turn_end
// delivered as a thread reply carries no "Planner turn complete" header
// block (nor the plain-text title line in the fallback text) and no
// *Session:*/ *Repo:* / Open session tail lines — the root and the initial
// Session: reply already carry that context. The same event without a thread
// mapping roots top-level with all of it intact (a zero-draft turn renders
// byte-for-byte as before there).
func TestThreadedPlannerTurnDropsRootChrome(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	ctx := context.Background()
	if err := threads.Put(ctx, "s1", "C1", tsAt(5), ""); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "planner_turn_end", func(c *Config) {
		c.ThreadStore = threads
		c.PublicURL = "https://hub.example"
	})
	cancel, done := context.WithCancel(context.Background())
	defer done()
	n.Start(cancel)

	var p struct {
		Text   string `json:"text"`
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	section := func() string {
		for _, b := range p.Blocks {
			if b.Type == "section" {
				return b.Text.Text
			}
		}
		return ""
	}

	// Threaded turn: replies into the mapped root, chrome-free.
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", "turn one done")})
	stub.waitForPosts(t, 1)
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != tsAt(5) {
		t.Fatalf("threaded turn thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(5))
	}
	if err := json.Unmarshal([]byte(draftStubBody(t, stub, 0)), &p); err != nil {
		t.Fatalf("body is not a Block Kit payload: %v", err)
	}
	for _, b := range p.Blocks {
		if b.Type == "header" {
			t.Errorf("threaded turn kept a header block: %q", b.Text.Text)
		}
	}
	if strings.HasPrefix(p.Text, "Planner turn complete") {
		t.Errorf("threaded turn kept the plain-text title line: %q", p.Text)
	}
	for _, chrome := range []string{"*Session:*", "*Repo:*", "Open session"} {
		if strings.Contains(p.Text, chrome) {
			t.Errorf("threaded turn kept the %q tail line: %q", chrome, p.Text)
		}
	}
	if !strings.Contains(section(), "turn one done") {
		t.Errorf("threaded turn lost its summary: %q", section())
	}

	// Unthreaded turn: the root keeps header + tail intact, byte-for-byte
	// the pre-#672 render (summary body + shared tail).
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s2",
		Payload: plannerTurnEndPayload("s2", "turn one done")})
	stub.waitForPosts(t, 2)
	if _, ok := stub.threadTSOf(t, 1); ok {
		t.Fatal("unmapped session must open a root without thread_ts")
	}
	if err := json.Unmarshal([]byte(draftStubBody(t, stub, 1)), &p); err != nil {
		t.Fatalf("body is not a Block Kit payload: %v", err)
	}
	if len(p.Blocks) == 0 || p.Blocks[0].Type != "header" || p.Blocks[0].Text.Text != "Planner turn complete" {
		t.Fatalf("rooted turn lost the header block: %+v", p.Blocks)
	}
	if !strings.HasPrefix(p.Text, "Planner turn complete\n") {
		t.Errorf("rooted turn fallback text lost the title line: %q", p.Text)
	}
	for _, want := range []string{"turn one done", "*Session:* s2", "*Repo:* o/r", "<https://hub.example/#s/s2|Open session>"} {
		if !strings.Contains(section(), want) {
			t.Errorf("rooted turn missing %q: %q", want, section())
		}
	}
}

// TestThreadedPlannerTurnEmptyBodyFallback (issue #672 review): the
// threaded turn drops the shared Session/Repo/Open-session tail, so a turn
// that produced no text at all (empty summary — turnEndRequest.Summary is
// documented as omittable) would leave the section empty, which Slack
// rejects with invalid_blocks and retries into a silent drop. The body
// falls back to one minimal "*Session:" line so the notification always
// posts; a turn with no session id at all gets the bare placeholder. A
// threaded turn WITH body text renders unchanged (no fallback line).
func TestThreadedPlannerTurnEmptyBodyFallback(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	ctx := context.Background()
	if err := threads.Put(ctx, "s1", "C1", tsAt(7), ""); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "planner_turn_end", func(c *Config) {
		c.ThreadStore = threads
		c.PublicURL = "https://hub.example"
	})
	cancel, done := context.WithCancel(context.Background())
	defer done()
	n.Start(cancel)

	var p struct {
		Text   string `json:"text"`
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	section := func() string {
		for _, b := range p.Blocks {
			if b.Type == "section" {
				return b.Text.Text
			}
		}
		return ""
	}

	// Empty-summary threaded turn: still posts, non-empty body, threaded.
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", "")})
	stub.waitForPosts(t, 1)
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != tsAt(7) {
		t.Fatalf("threaded turn thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(7))
	}
	if err := json.Unmarshal([]byte(draftStubBody(t, stub, 0)), &p); err != nil {
		t.Fatalf("body is not a Block Kit payload: %v", err)
	}
	if p.Text == "" || section() == "" {
		t.Fatalf("empty-body threaded turn rendered an empty payload: text=%q section=%q", p.Text, section())
	}
	if !strings.Contains(section(), "*Session:* s1") {
		t.Errorf("empty-body threaded turn missing the *Session:* fallback line: %q", section())
	}
	for _, chrome := range []string{"*Repo:*", "Open session"} {
		if strings.Contains(p.Text, chrome) {
			t.Errorf("empty-body threaded turn kept the %q tail line: %q", chrome, p.Text)
		}
	}

	// Direct render checks (same package): the placeholder for a sessionless
	// turn, and an unchanged render when body text exists.
	empty := slackPayload("planner_turn_end", fields{repo: "o/r"}, false, true)
	if text, _ := empty["text"].(string); text != "Planner turn ended" {
		t.Errorf("sessionless threaded turn fallback text = %q, want the placeholder", text)
	}
	withBody := slackPayload("planner_turn_end", fields{sessionID: "s1", summary: "turn one done"}, false, true)
	if text, _ := withBody["text"].(string); !strings.Contains(text, "turn one done") || strings.Contains(text, "*Session:*") {
		t.Errorf("threaded turn with body text gained/lost lines: %q", text)
	}

	// Whitespace-only body (review): a summary consisting solely of
	// untitled issue-draft blocks renders all-whitespace (no bullets from
	// untitled blocks; the inter-block whitespace is the entire prose), so
	// len(lines) == 0 would miss it and the section would post empty — the
	// invalid_blocks failure the fallback exists to prevent. The fallback
	// keys on the trimmed body instead.
	wsSummary := "<!-- BEGIN issue-draft -->\n## Problem\nx\n<!-- END issue-draft -->\n\n" +
		"<!-- BEGIN issue-draft -->\n## Problem\ny\n<!-- END issue-draft -->"
	if out := plannerSlackText(wsSummary, false, true); strings.TrimSpace(out) != "" {
		t.Fatalf("untitled-draft summary did not render whitespace-only: %q", out)
	}
	wsTurn := slackPayload("planner_turn_end", fields{sessionID: "s1", summary: wsSummary}, false, true)
	if text, _ := wsTurn["text"].(string); !strings.Contains(text, "*Session:* s1") {
		t.Errorf("whitespace-only threaded turn body missing the *Session:* fallback: %q", text)
	}

	// The fallback is not gated on the threaded turn: an unthreaded
	// sessionless/repo-less turn renders the same empty section and must
	// also get the placeholder.
	wsRoot := slackPayload("planner_turn_end", fields{}, false, false)
	if text, _ := wsRoot["text"].(string); !strings.HasSuffix(text, "\nPlanner turn ended") {
		t.Errorf("unthreaded whitespace-only turn fallback text = %q, want the placeholder body", text)
	}
}

// TestPlannerTurnEndConsecutiveTurnsBothPost: two consecutive turns of the
// same session with different summaries must both deliver (the dedup key
// carries the summary discriminator); an exact repeat still dedups.
func TestPlannerTurnEndConsecutiveTurnsBothPost(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	newTestNotifier(t, log, ts.URL, "planner_turn_end").Start(context.Background())

	mustPublish(t, context.Background(), log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", "turn one done")})
	mustPublish(t, context.Background(), log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", "turn two: drafted issue #1")})
	rec.waitForPosts(t, 2)

	// Same summary again: suppressed by the dedup cooldown.
	mustPublish(t, context.Background(), log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", "turn one done")})
	rec.expectQuiet(t)
	if n := rec.count(); n != 2 {
		t.Fatalf("posts = %d, want 2 (exact repeat must dedup)", n)
	}
}

// TestPlannerTurnEndOversizedSummaryCapped: a summary above Slack's 3000-char
// section limit is escaped, flattened, and capped before the Slack marshal.
func TestPlannerTurnEndOversizedSummaryCapped(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	newTestNotifier(t, log, ts.URL, "planner_turn_end").Start(context.Background())

	long := strings.Repeat("<!channel>x", 1200) // 14,400 chars, mention-shaped
	mustPublish(t, context.Background(), log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", long)})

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
	section := p.Blocks[1].Text.Text
	if strings.Contains(section, "<!channel>") {
		t.Error("unescaped mention reached the section text")
	}
	if len([]rune(section)) > 3000 {
		t.Errorf("section over Slack's 3000-rune limit: %d runes", len([]rune(section)))
	}
	if !strings.HasSuffix(p.Blocks[1].Text.Text, "\u2026") && !strings.Contains(section, "\u2026") {
		t.Errorf("capped summary missing ellipsis: %q", section[:min(len(section), 200)])
	}
}

// ---------- planner_slack_text rendering (issue #569) ----------

// plannerTurnSection posts one planner_turn_end event and returns the
// rendered mrkdwn section text of its Slack payload.
func plannerTurnSection(t *testing.T, summary string) string {
	t.Helper()
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	newTestNotifier(t, log, ts.URL, "planner_turn_end").Start(context.Background())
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

// TestPlannerSlackTextIssueDraftTitles: a summary carrying two issue-draft
// blocks posts one bullet per block Title line only — never the raw
// Problem/Requested Changes/Verification bodies — with the non-draft prose
// kept above the bullet list.
func TestPlannerSlackTextIssueDraftTitles(t *testing.T) {
	summary := "Investigation complete. Two follow-ups:\n"
	for _, d := range [][2]string{{"Fix flaky TestWidget in pkg/x", "the widget path races"}, {"Bump CI Go version", "CI still pins 1.24"}} {
		summary += "\n<!-- BEGIN issue-draft -->\n"
		summary += "Title: " + d[0] + "\n"
		summary += "## Problem\n" + d[1] + "\n"
		summary += "## Requested Changes\n"
		summary += "Do the thing.\n"
		summary += "## Verification\n"
		summary += "just check\n"
		summary += "<!-- END issue-draft -->\n"
	}
	section := plannerTurnSection(t, summary)
	if !strings.Contains(section, "\u2022 Fix flaky TestWidget in pkg/x") || !strings.Contains(section, "\u2022 Bump CI Go version") {
		t.Errorf("section missing draft title bullets: %q", section)
	}
	for _, raw := range []string{"the widget path races", "CI still pins", "Requested Changes", "Problem", "Verification", "Do the thing.", "issue-draft"} {
		if strings.Contains(section, raw) {
			t.Errorf("raw draft content %q leaked into the section: %q", raw, section)
		}
	}
	if !strings.Contains(section, "Investigation complete") {
		t.Errorf("prose dropped from the section: %q", section)
	}
	// Prose above the bullets.
	if strings.Index(section, "Investigation complete") > strings.Index(section, "\u2022 Fix flaky") {
		t.Errorf("prose must sit above the draft bullets: %q", section)
	}
}

// TestPlannerSlackTextPreservesNewlines: multi-line summaries keep their
// newline breaks (no oneLine flattening).
func TestPlannerSlackTextPreservesNewlines(t *testing.T) {
	section := plannerTurnSection(t, "first line\nsecond line\nthird line")
	if !strings.Contains(section, "first line\nsecond line") {
		t.Errorf("newlines flattened into one line: %q", section)
	}
}

// TestPlannerSlackTextMarkdownConversion: GFM **bold** and "## heading"
// lines convert to Slack mrkdwn (single-asterisk bold, bold all-caps
// heading line); bullets pass through untouched.
func TestPlannerSlackTextMarkdownConversion(t *testing.T) {
	section := plannerTurnSection(t, "this is **important** text\n## Summary\n- keep this bullet")
	if !strings.Contains(section, "*important*") || strings.Contains(section, "**important**") {
		t.Errorf("**bold** not converted to mrkdwn bold: %q", section)
	}
	if !strings.Contains(section, "*SUMMARY*") || strings.Contains(section, "## Summary") {
		t.Errorf("heading not converted to bold all-caps line: %q", section)
	}
	if !strings.Contains(section, "- keep this bullet") {
		t.Errorf("bullet line not preserved: %q", section)
	}
}

// TestPlannerSlackTextEscapesForgedMentions: forged mention/link syntax in
// the summary arrives escaped — no live mention or url-pipe-label link can
// reach Slack from summary text.
func TestPlannerSlackTextEscapesForgedMentions(t *testing.T) {
	summary := "hello <@U123456> and <!channel> plus <https://evil.example|click here>\n**bold forged** <@U7>"
	section := plannerTurnSection(t, summary)
	for _, forged := range []string{"<@U123456>", "<!channel>", "<https://evil.example|click here>", "<@U7>"} {
		if strings.Contains(section, forged) {
			t.Errorf("forged mrkdwn %q reached the section unescaped: %q", forged, section)
		}
	}
	if !strings.Contains(section, "&lt;@U123456&gt;") || !strings.Contains(section, "&lt;@U7&gt;") {
		t.Errorf("escaped text missing from the section: %q", section)
	}
}

// TestPlannerSlackTextLengthCapped: an oversized summary is capped at the
// 2000-rune summary limit (escape-then-cap) with an ellipsis, keeping the
// section well under Slack's 3000-char mrkdwn limit.
func TestPlannerSlackTextLengthCapped(t *testing.T) {
	section := plannerTurnSection(t, strings.Repeat("a&", 4000)) // escape doubles the & length
	if r := []rune(section); len(r) > 2100 {
		t.Errorf("section too long: %d runes", len(r))
	}
	if !strings.Contains(section, "\u2026") {
		t.Error("capped section missing ellipsis")
	}
}

// ---------- audit verdict rendering (issue #639) ----------

func plannerTurnEndAuditPayload(sessionID, summary, verdict string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":       "planner_turn_end",
		"repo":       "o/r",
		"session_id": sessionID,
		"summary":    summary,
		"verdict":    verdict,
	})
	return b
}

// auditTurnSection posts one verdict-bearing planner_turn_end event and
// returns the rendered mrkdwn section text (deterministic render, no LLM).
func auditTurnSection(t *testing.T, summary, verdict string) string {
	t.Helper()
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	newTestNotifier(t, log, ts.URL, "planner_turn_end").Start(context.Background())
	mustPublish(t, context.Background(), log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndAuditPayload("s1", summary, verdict)})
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

// TestAuditVerdictFirstFallback: when the payload carries a verdict, the
// deterministic render leads with a plain "*Verdict:* …" line before the
// summary body (READY and HOLD), which still renders below it.
func TestAuditVerdictFirstFallback(t *testing.T) {
	summary := "Investigated the widget path.\nCut a patch release."
	for _, verdict := range []string{"READY", "HOLD"} {
		section := auditTurnSection(t, summary, verdict)
		want := "*Verdict:* " + verdict + "\n"
		if !strings.HasPrefix(section, want) {
			t.Errorf("section for %s does not lead with the verdict line %q: %q", verdict, want, section[:min(len(section), 120)])
		}
		if !strings.Contains(section, "Investigated the widget path") || !strings.Contains(section, "*Session:* s1") {
			t.Errorf("summary body / session line dropped from the %s section: %q", verdict, section)
		}
	}
}

// TestAuditVerdictLineEscapedAndCapped: the verdict is payload-controlled:
// forged mrkdwn is escaped and an over-long verdict is capped like the
// other controlled section lines.
func TestAuditVerdictLineEscapedAndCapped(t *testing.T) {
	section := auditTurnSection(t, "audit body", "HOLD <@U123> <https://evil.example|x> & "+strings.Repeat("y", 200))
	for _, forged := range []string{"<@U123>", "<https://evil.example|x>"} {
		if strings.Contains(section, forged) {
			t.Errorf("forged mrkdwn %q reached the section unescaped: %q", forged, section)
		}
	}
	if !strings.Contains(section, "*Verdict:* HOLD") {
		t.Errorf("verdict line missing: %q", section[:min(len(section), 160)])
	}
	// oneLine caps the verdict value at 64 runes after escaping.
	if i := strings.Index(section, "*Verdict:* "); i >= 0 {
		line, _, _ := strings.Cut(section[i:], "\n")
		if r := []rune(line); len(r) > 90 {
			t.Errorf("verdict line too long: %d runes (%q)", len(r), line)
		}
	}
}

// TestAuditDraftBulletsSubmitReady: an audit turn renders draft-block
// bullets as !submit-ready follow-ups (title plus the !submit hint) with
// the raw draft bodies still absent; the same summary without a verdict
// keeps the bare-title bullets.
func TestAuditDraftBulletsSubmitReady(t *testing.T) {
	summary := "Audit complete.\n<!-- BEGIN issue-draft -->\nTitle: Fix widget & race\n## Problem\nthe path races\n<!-- END issue-draft -->"
	section := auditTurnSection(t, summary, "HOLD")
	if !strings.Contains(section, "\u2022 Fix widget &amp; race \u2014 reply `!submit` to create this issue") {
		t.Errorf("missing !submit-ready bullet: %q", section)
	}
	if strings.Contains(section, "the path races") || strings.Contains(section, "issue-draft") {
		t.Errorf("raw draft content leaked into the audit section: %q", section)
	}
	plain := plannerTurnSection(t, summary)
	// The overview carries the issue-#647 fan-out hint ("reply `!submit
	// [solve|queue]`"); the audit-only bullet suffix must stay absent and the
	// bullet itself must keep the bare-title render.
	if strings.Contains(plain, "reply `!submit` to create this issue") || !strings.Contains(plain, "\u2022 Fix widget &amp; race") {
		t.Errorf("non-audit bullets changed from the bare-title render: %q", plain)
	}
}

// TestAuditVerdictFirstWithDrafts: a verdict-bearing audit turn with draft
// blocks leads with the verdict line and renders every draft bullet
// !submit-ready in the same section.
func TestAuditVerdictFirstWithDrafts(t *testing.T) {
	summary := "Release audit: 1 blocker.\n<!-- BEGIN issue-draft -->\nTitle: Bump CI Go version\nDepends on: #100\n<!-- END issue-draft -->"
	section := auditTurnSection(t, summary, "HOLD")
	if !strings.HasPrefix(section, "*Verdict:* HOLD\n") {
		t.Errorf("audit section does not lead with the verdict: %q", section[:min(len(section), 120)])
	}
	if !strings.Contains(section, "\u2022 Bump CI Go version \u2014 reply `!submit` to create this issue") {
		t.Errorf("missing !submit-ready bullet: %q", section)
	}
}

// TestAuditVerdictEmptyRendersAsBefore: a payload whose verdict field is
// empty (or absent) renders byte-for-byte like a non-audit planner turn —
// no verdict line, bare-title bullets.
func TestAuditVerdictEmptyRendersAsBefore(t *testing.T) {
	summary := "Plan turn done.\n<!-- BEGIN issue-draft -->\nTitle: Some follow-up\n<!-- END issue-draft -->"
	empty := auditTurnSection(t, summary, "  ")
	absent := plannerTurnSection(t, summary)
	if empty != absent {
		t.Errorf("empty verdict changed the render:\n got: %q\nwant: %q", empty, absent)
	}
	if strings.Contains(empty, "*Verdict:*") || strings.Contains(empty, "reply `!submit` to create this issue") {
		t.Errorf("empty-verdict payload gained audit-only content: %q", empty)
	}
}

// TestAuditVerdictLineUnit: auditVerdictLine uppercases/escapes/caps the
// verdict and returns "" for an empty one.
func TestAuditVerdictLineUnit(t *testing.T) {
	if got := auditVerdictLine(""); got != "" {
		t.Errorf("auditVerdictLine(\"\") = %q, want \"\"", got)
	}
	if got := auditVerdictLine("  ready  "); got != "*Verdict:* READY" {
		t.Errorf("auditVerdictLine(ready) = %q", got)
	}
	if got := auditVerdictLine("hold <b>"); got != "*Verdict:* HOLD &lt;B&gt;" {
		t.Errorf("auditVerdictLine escaping = %q", got)
	}
}

// ---------- deterministic fullText source selection (issue #653) ----------

// plannerTurnEndFullTextPayload builds a planner_turn_end payload carrying
// text in both summary and full_text (the hub-enriched shape).
func plannerTurnEndFullTextPayload(sessionID, summary, fullText string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":       "planner_turn_end",
		"repo":       "o/r",
		"session_id": sessionID,
		"summary":    summary,
		"full_text":  fullText,
	})
	return b
}

// plannerTurnEndFullTextAuditPayload is the audit-shaped variant of the
// fullText payload.
func plannerTurnEndFullTextAuditPayload(sessionID, summary, fullText, verdict string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":       "planner_turn_end",
		"repo":       "o/r",
		"session_id": sessionID,
		"summary":    summary,
		"full_text":  fullText,
		"verdict":    verdict,
	})
	return b
}

// plannerTurnBodies posts one planner_turn_end event with the payload and
// returns every recorded body in order: the overview first, then any
// fan-out draft messages (issue #647/#672).
func plannerTurnBodies(t *testing.T, payload json.RawMessage) []string {
	t.Helper()
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	newTestNotifier(t, log, ts.URL, "planner_turn_end").Start(context.Background())
	mustPublish(t, context.Background(), log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1", Payload: payload})
	return rec.waitForPosts(t, 2)
}

// fullTextSection posts one planner_turn_end event with the given payload
// and returns the rendered mrkdwn section text (deterministic render).
func fullTextSection(t *testing.T, payload json.RawMessage) string {
	t.Helper()
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	newTestNotifier(t, log, ts.URL, "planner_turn_end").Start(context.Background())
	mustPublish(t, context.Background(), log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1", Payload: payload})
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

// TestDeterministicRenderPrefersFullText: a planner_turn_end whose summary
// is the 2 KB tail sliced from inside an issue-draft block (the opening
// marker missing) and whose full_text carries the intact block keeps the
// raw Problem/Requested Changes bodies out of the Slack render (issue #653).
// With the draft fan-out active (issue #672) the overview carries the prose
// but NO title bullets — the "*Draft 1/1*" reply is the canonical title
// rendering.
func TestDeterministicRenderPrefersFullText(t *testing.T) {
	fullText := "Investigation complete. One follow-up:\n"
	fullText += "<!-- BEGIN issue-draft -->\n"
	fullText += "Title: Bump CI Go version\n"
	fullText += "## Problem\nCI still pins 1.24\n"
	fullText += "## Requested Changes\nDo the thing.\n"
	fullText += "## Verification\njust check\n"
	fullText += "<!-- END issue-draft -->\n"
	// The summary tail starts mid-block: no opening marker, so the
	// summary-only render would dump the sliced body verbatim.
	summary := "Title: Bump CI Go version\n## Problem\nCI still pins 1.24\n## Requested Changes\nDo the thing.\n"

	bodies := plannerTurnBodies(t, plannerTurnEndFullTextPayload("s1", summary, fullText))
	section := draftSectionText(t, bodies[0])
	if strings.Contains(section, "\u2022 Bump CI Go version") {
		t.Errorf("overview still lists the draft title bullet (fan-out owns it): %q", section)
	}
	for _, raw := range []string{"CI still pins", "Requested Changes", "Do the thing.", "issue-draft", "just check"} {
		if strings.Contains(section, raw) {
			t.Errorf("raw draft content %q leaked into the section: %q", raw, section)
		}
	}
	if !strings.Contains(section, "Investigation complete") {
		t.Errorf("fullText prose dropped from the section: %q", section)
	}
	// The fan-out draft reply carries the exact title (the canonical
	// title/depends rendering the overview deferred to).
	if d := draftSectionText(t, bodies[1]); !strings.Contains(d, "*Draft 1/1*") || !strings.Contains(d, "Bump CI Go version") {
		t.Errorf("draft reply missing the canonical title render: %q", d)
	}
	// Sanity: the summary-tail-only render would have leaked the body —
	// guards against the fixture accidentally passing either way.
	if leaked := plannerTurnSection(t, summary); !strings.Contains(leaked, "*REQUESTED CHANGES*") {
		t.Fatalf("fixture is wrong: summary-only render did not leak the sliced body: %q", leaked)
	}
}

// TestDeterministicRenderFallsBackToSummary: with full_text empty (the
// hub's transcript-read-failed path), the render is byte-for-byte the
// current summary-tail render.
func TestDeterministicRenderFallsBackToSummary(t *testing.T) {
	summary := "Plan turn done.\n<!-- BEGIN issue-draft -->\nTitle: Some follow-up\n<!-- END issue-draft -->"
	emptyFullText := fullTextSection(t, plannerTurnEndFullTextPayload("s1", summary, "  "))
	absentField := plannerTurnSection(t, summary)
	if emptyFullText != absentField {
		t.Errorf("empty full_text changed the render:\n got: %q\nwant: %q", emptyFullText, absentField)
	}
}

// TestDeterministicRenderAuditPrefersFullText: an audit turn keeps the
// verdict line leading while the body source selection follows the same
// fullText-then-summary rule; with the fan-out active the overview drops
// the title bullet (issue #672) and the draft reply carries the exact
// title and Depends-on line.
func TestDeterministicRenderAuditPrefersFullText(t *testing.T) {
	fullText := "Release audit: 1 blocker.\n<!-- BEGIN issue-draft -->\nTitle: Bump CI Go version\nDepends on: #100\n<!-- END issue-draft -->\n"
	// Tail sliced from inside the draft block: markerless body fragment.
	summary := "Depends on: #100\n<!-- END issue-draft -->"
	bodies := plannerTurnBodies(t, plannerTurnEndFullTextAuditPayload("s1", summary, fullText, "HOLD"))
	section := draftSectionText(t, bodies[0])
	if !strings.HasPrefix(section, "*Verdict:* HOLD\n") {
		t.Errorf("audit section does not lead with the verdict: %q", section[:min(len(section), 120)])
	}
	if strings.Contains(section, "\u2022 Bump CI Go version") {
		t.Errorf("overview still lists the draft title bullet (fan-out owns it): %q", section)
	}
	if strings.Contains(section, "Depends on") || strings.Contains(section, "issue-draft") {
		t.Errorf("summary tail leaked into the audit section: %q", section)
	}
	if d := draftSectionText(t, bodies[1]); !strings.Contains(d, "*Draft 1/1*") || !strings.Contains(d, "Bump CI Go version") || !strings.Contains(d, "Depends on: #100") {
		t.Errorf("draft reply missing the canonical title/depends render: %q", d)
	}
}

// TestPlannerSlackTextBulletsSurviveLongProse (issue #653 review): with a
// 24 KB-scale input, the draft-title bullets must NOT be truncated away by
// the 2000-rune cap (the bullet list gets budget reserved before the cap),
// and long prose is capped by keeping its TAIL (the turn's concluding
// lines), not its head. Issue #672 moved the bullets off the fan-out
// overview and onto the per-draft replies, so the reservation is pinned on
// the summary-fallback render — the path that still lists bullets.
func TestPlannerSlackTextBulletsSurviveLongProse(t *testing.T) {
	prose := "HEADSENTINEL\n" + strings.Repeat("word ", 600) + "CONCLUSION LINE"
	summary := prose + "\n<!-- BEGIN issue-draft -->\nTitle: Bump CI Go version\n<!-- END issue-draft -->\n"
	section := plannerTurnSection(t, summary)
	if !strings.Contains(section, "\u2022 Bump CI Go version") {
		t.Errorf("draft bullet dropped on long prose (budget not reserved): %q", section)
	}
	if !strings.Contains(section, "CONCLUSION LINE") {
		t.Errorf("prose tail (the turn's conclusion) dropped by head-keeping: %q", section)
	}
	if strings.Contains(section, "HEADSENTINEL") {
		t.Error("long prose was head-kept instead of tail-elided")
	}
	if !strings.Contains(section, "\u2026") {
		t.Error("elided prose missing the ellipsis")
	}
	if r := []rune(section); len(r) > 2100 {
		t.Errorf("section exceeds the cap: %d runes", len(r))
	}
}

// TestPlannerSlackTextIgnoresFencedDraftMarkers (issue #653 review): the
// deterministic render's marker scan is fence-aware — a BEGIN/END issue-draft
// pair inside a fenced code example must not collapse into a bogus draft,
// and the fenced body stays in the prose (mirroring
// extractSlackifierDraftFacts' maskSlackifierFencedRegions scan). Issue #672:
// with the fan-out active the real draft renders as its "*Draft 1/1*"
// reply, never as an overview bullet — and the fenced example never becomes
// a draft reply at all.
func TestPlannerSlackTextIgnoresFencedDraftMarkers(t *testing.T) {
	fullText := "Meta-planning: here is the draft format example:\n"
	fullText += "```\n"
	fullText += "<!-- BEGIN issue-draft -->\n"
	fullText += "Title: Fenced example title\n"
	fullText += "fenced-body-sentinel\n"
	fullText += "<!-- END issue-draft -->\n"
	fullText += "```\n"
	fullText += "End of example. Real follow-up:\n"
	fullText += "<!-- BEGIN issue-draft -->\nTitle: Real draft\n<!-- END issue-draft -->\n"
	bodies := plannerTurnBodies(t, plannerTurnEndFullTextPayload("s1", "", fullText))
	section := draftSectionText(t, bodies[0])
	if strings.Contains(section, "\u2022 Fenced example title") {
		t.Errorf("fenced draft masqueraded as an overview bullet: %q", section)
	}
	if strings.Contains(section, "Real draft") {
		t.Errorf("real draft still bullet-listed in the overview (fan-out owns it): %q", section)
	}
	if !strings.Contains(section, "End of example") {
		t.Errorf("prose between the fence and the real draft dropped: %q", section)
	}
	if !strings.Contains(section, "fenced-body-sentinel") {
		t.Errorf("fenced body dropped from the prose instead of passing through: %q", section)
	}
	// Exactly one fan-out draft reply: the real draft — the fenced example
	// produced no draft message (the hint counts it: "1 draft below").
	if d := draftSectionText(t, bodies[1]); !strings.Contains(d, "*Draft 1/1*") || !strings.Contains(d, "Real draft") || strings.Contains(d, "Fenced example title") {
		t.Errorf("fan-out draft reply wrong (fenced example leaked in?): %q", d)
	}
	if ov := draftSectionText(t, bodies[0]); !strings.Contains(ov, "1 draft below") {
		t.Errorf("overview hint miscounted the fenced example as a draft: %q", ov)
	}
}

// TestPlannerSlackTextUnterminatedDraftKeepsProse (issue #653 review): a
// BEGIN issue-draft marker without a matching END (fullText head-capped
// mid-draft, or a model emitting BEGIN without END) must not drop the prose
// preceding the dangling marker — the whole remaining text is kept as
// ordinary prose.
func TestPlannerSlackTextUnterminatedDraftKeepsProse(t *testing.T) {
	summary := "Head prose\n"
	summary += "<!-- BEGIN issue-draft -->\nTitle: One\n<!-- END issue-draft -->\n"
	summary += "MIDDLE PROSE\n"
	summary += "<!-- BEGIN issue-draft -->\nTitle: Two (truncated"
	section := plannerTurnSection(t, summary)
	if !strings.Contains(section, "Head prose") {
		t.Errorf("leading prose dropped: %q", section)
	}
	if !strings.Contains(section, "\u2022 One") {
		t.Errorf("completed draft bullet missing: %q", section)
	}
	if !strings.Contains(section, "MIDDLE PROSE") {
		t.Errorf("prose before the unterminated marker dropped: %q", section)
	}
	if strings.Contains(section, "\u2022 Two") {
		t.Errorf("unterminated block rendered as a title bullet: %q", section)
	}
}

// ---------- planner_session_started auto-rooting (issues #586/#589) ----------

func plannerSessionStartedPayload(sessionID, name, repo string) json.RawMessage {
	return plannerSessionStartedOriginPayload(sessionID, name, repo, "")
}

func plannerSessionStartedOriginPayload(sessionID, name, repo, origin string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":         "planner_session_started",
		"session_id":   sessionID,
		"session_name": name,
		"session_kind": "planner",
		"repo":         repo,
		"origin":       origin,
	})
	return b
}

// rootTextOf returns the "text" field of the i-th recorded stub post.
func rootTextOf(t *testing.T, s *slackStub, i int) string {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if i >= len(s.bodies) {
		t.Fatalf("only %d posts recorded, want > %d", len(s.bodies), i)
	}
	v, _ := s.bodies[i]["text"].(string)
	return v
}

// TestPlannerSessionStartedAuditRoot: a pre-release audit session (name
// prefix "Pre-release audit", issue #589) roots with the /audit-shaped
// text — not the generic "Planning …" text — records the thread under the
// session id, dedups a repeat event, and later session events thread under
// the single root.
func TestPlannerSessionStartedAuditRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newTestNotifier(t, evtLog, srv.URL, "", func(c *Config) {
		c.ThreadStore = threads
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "audit-1",
		Payload: plannerSessionStartedPayload("audit-1", "Pre-release audit (v1.2.3..HEAD)", "o/r")})
	stub.waitForPosts(t, 1)
	want := "*Pre-release audit* — o/r (v1.2.3..HEAD)"
	if got := rootTextOf(t, stub, 0); got != want {
		t.Fatalf("audit root text = %q, want %q", got, want)
	}
	if _, ok := stub.threadTSOf(t, 0); ok {
		t.Fatal("the root post must not carry thread_ts")
	}
	waitForMapping(t, threads, "audit-1", "C1", tsAt(1))

	// Dedup by session id: a repeat planner_session_started posts nothing.
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "audit-1",
		Payload: plannerSessionStartedPayload("audit-1", "Pre-release audit (v1.2.3..HEAD)", "o/r")})
	stub.expectQuiet(t)

	// Later session events thread under the single audit root.
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r",
		Payload: plannerTurnEndPayload("audit-1", "turn one done")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("planner_turn_end thread_ts = (%q, %v), want (%q, true) — the audit root", ts, ok, tsAt(1))
	}
}

// TestPlannerSessionStartedAuditRootNoRepo: an audit session without a repo
// omits the " — <repo>" segment rather than printing a dangling separator
// (issue #665 shape).
func TestPlannerSessionStartedAuditRootNoRepo(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	n := newTestNotifier(t, evtLog, srv.URL, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started",
		Payload: plannerSessionStartedPayload("audit-2", "Pre-release audit (HEAD)", "")})
	stub.waitForPosts(t, 1)
	if got, want := rootTextOf(t, stub, 0), "*Pre-release audit* (HEAD)"; got != want {
		t.Fatalf("audit root text = %q, want %q", got, want)
	}
	if strings.Contains(rootTextOf(t, stub, 0), "* *") {
		t.Error("root must not print an empty bold repo segment")
	}
}

// TestPlannerSessionStartedGenericRoot: a non-audit planner session roots
// with the generic "Planning …" text (runPlan's shape), escaping dynamic
// values before the controlled mrkdwn markers.
func TestPlannerSessionStartedGenericRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newTestNotifier(t, evtLog, srv.URL, "", func(c *Config) {
		c.ThreadStore = threads
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "p1",
		Payload: plannerSessionStartedPayload("p1", "plan-issue", "o/r")})
	stub.waitForPosts(t, 1)
	if got, want := rootTextOf(t, stub, 0), "Planning *o/r* — plan-issue"; got != want {
		t.Fatalf("generic root text = %q, want %q", got, want)
	}
	waitForMapping(t, threads, "p1", "C1", tsAt(1))
}

// TestPlannerSessionStartedRepoCapped: the planner root's repo is
// client-supplied and never validated upstream (handleCreateSession bounds
// it only by the request body cap). It is escape-then-capped (256 runes,
// mirroring the rootsummary tracker's seed cap) like the other dynamic
// values, so an oversized repo cannot push the root text past Slack's
// payload limits (a rejected post would drop the root and its thread
// mapping).
func TestPlannerSessionStartedRepoCapped(t *testing.T) {
	t.Parallel()
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	n := newTestNotifier(t, evtLog, srv.URL, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	bigRepo := strings.Repeat("a&", 4000) // slackEscape expands & to &amp;
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "planner_session_started", Repo: bigRepo, SessionID: "pl-1",
		Payload: plannerSessionStartedPayload("pl-1", "plan", bigRepo),
	})
	stub.waitForPosts(t, 1)
	text := rootTextOf(t, stub, 0)
	if r := []rune(text); len(r) > 3000 {
		t.Errorf("planner root text too long for a Slack message: %d runes", len(r))
	}
	if !strings.Contains(text, "\u2026") {
		t.Error("planner root with an oversized repo missing the truncation ellipsis")
	}

	// The cap holds in both render branches: the /audit shape caps its
	// "*<repo>*" segment the same way.
	if got := plannerSessionRootText("Pre-release audit (HEAD)", bigRepo); len([]rune(got)) > 500 || !strings.Contains(got, "\u2026") {
		t.Errorf("audit root text = %q (%d runes), want the repo segment escape-then-capped with an ellipsis", got, len([]rune(got)))
	}
}

// TestPlannerSessionStartedSlackOriginSkipped: a Slack-originated session
// (/plan, /audit) must not be rooted again. The deterministic guard is the
// explicit origin marker on the create request (DispatchOriginSlack, issue
// #591 review): even with no thread mapping yet — the notifier-wins-the-race
// order — a marked event posts nothing. The existing thread mapping and the
// /plan name prefix are secondary guards for the same skip.
func TestPlannerSessionStartedSlackOriginSkipped(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newTestNotifier(t, evtLog, srv.URL, "", func(c *Config) {
		c.ThreadStore = threads
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Audit session with a recorded slackbot root: nothing posts.
	if err := threads.Put(ctx, "audit-9", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "audit-9",
		Payload: plannerSessionStartedPayload("audit-9", "Pre-release audit (HEAD)", "o/r")})

	// Slack-audit session with the explicit origin marker and NO thread
	// mapping (the notifier-wins-the-race order): the marker skips
	// deterministically — no duplicate root.
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "audit-8",
		Payload: plannerSessionStartedOriginPayload("audit-8", "Pre-release audit (HEAD)", "o/r", "slack")})

	// /plan-originated session (name prefix guard, no mapping yet): nothing posts.
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "p9",
		Payload: plannerSessionStartedPayload("p9", "Slack /plan: do the thing", "o/r")})
	stub.expectQuiet(t)
}

// TestPlannerSessionStartedThreadLookupErrorSkipsRoot: a thread-store Lookup
// error fails closed — the origin is undeterminable while the store is
// erroring, and posting anyway would guarantee a duplicate root for any
// Slack-originated session whose slackbot mapping has not landed yet.
func TestPlannerSessionStartedThreadLookupErrorSkipsRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	n := newTestNotifier(t, evtLog, srv.URL, "", func(c *Config) {
		c.ThreadStore = errThreadStore{err: errors.New("store down")}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "audit-7",
		Payload: plannerSessionStartedPayload("audit-7", "Pre-release audit (HEAD)", "o/r")})
	stub.expectQuiet(t)
}

// errThreadStore is a ThreadStore whose every operation fails (issue #591
// review): it drives the notifier's fail-closed Lookup-error path.
type errThreadStore struct{ err error }

func (e errThreadStore) Lookup(context.Context, string) (string, string, string, bool, error) {
	return "", "", "", false, e.err
}

func (e errThreadStore) LookupByThread(context.Context, string, string) (string, bool, error) {
	return "", false, e.err
}

func (e errThreadStore) LookupAllByThread(context.Context, string, string) ([]string, error) {
	return nil, e.err
}

func (e errThreadStore) Put(context.Context, string, string, string, string) error { return e.err }

// TestPlannerSessionStartedUnconfiguredNotifierInert: with no sink
// configured the notifier cannot even be constructed — a UI audit never
// reaches Slack and creation never fails (issue #589 best-effort rule).
func TestPlannerSessionStartedUnconfiguredNotifierInert(t *testing.T) {
	log := events.NewMemoryEventLog(16)
	if _, err := New(Config{EventLog: log}); err == nil {
		t.Fatal("New with no sink = nil error, want error (notifier inert)")
	}
}

// ---------- release_created events (issue #685) ----------

func releaseCreatedPayload(tag, sessionID, origin string) json.RawMessage {
	m := map[string]any{
		"type":     "release_created",
		"repo":     "o/r",
		"tag":      tag,
		"html_url": "https://github.com/o/r/releases/tag/" + tag,
	}
	if sessionID != "" {
		m["session_id"] = sessionID
	}
	if origin != "" {
		m["origin"] = origin
	}
	b, _ := json.Marshal(m)
	return b
}

// TestReleaseCreatedFilterGating: release_created posts only when the filter
// is enabled (explicit token or the empty-filters default set).
func TestReleaseCreatedFilterGating(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Filter list without release_created: silent.
	recOff, tsOff := newRecorder(t)
	newTestNotifier(t, log, tsOff.URL, "needs-attention,issue_created").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", Payload: releaseCreatedPayload("v1.0.0", "", "")})
	recOff.expectQuiet(t)

	// Explicit release_created: posts.
	recOn, tsOn := newRecorder(t)
	newTestNotifier(t, log, tsOn.URL, "release_created").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", Payload: releaseCreatedPayload("v1.0.1", "", "")})
	recOn.waitForPosts(t, 1)

	// Empty filters enable release_created too (default set after upgrade).
	recAll, tsAll := newRecorder(t)
	newTestNotifier(t, log, tsAll.URL, "").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", Payload: releaseCreatedPayload("v1.0.2", "", "")})
	recAll.waitForPosts(t, 1)
}

// TestReleaseCreatedDedupIsPerRepoTag: two distinct tags cut from the SAME
// audit session within the dedup cooldown both notify (the dedup identity
// carries repo#tag, not the bare session id), while a repeat of the same
// tag's event is suppressed.
func TestReleaseCreatedDedupIsPerRepoTag(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "release_created")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Same session, two distinct tags: both post.
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", SessionID: "s1",
		Payload: releaseCreatedPayload("v1.0.0", "s1", "")})
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", SessionID: "s1",
		Payload: releaseCreatedPayload("v1.0.1", "s1", "")})
	rec.waitForPosts(t, 2)

	// Repeat of either tag: suppressed by the cooldown.
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", SessionID: "s1",
		Payload: releaseCreatedPayload("v1.0.0", "s1", "")})
	rec.expectQuiet(t)
}

// TestReleaseCreatedPayloadRender: the compact "*Release created:* <link>"
// line (issue #784): a live repo#tag link when the html_url matches the
// strict release pattern, plain escaped tag text otherwise; unparseable
// payloads are dropped.
func TestReleaseCreatedPayloadRender(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "release_created")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Live link + session/repo tail lines.
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r",
		Payload: releaseCreatedPayload("v1.2.3", "s1", "")})
	// html_url that does not match the strict release pattern: plain tag.
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", Payload: json.RawMessage(
		`{"type":"release_created","repo":"o/r","tag":"v9.9.9","html_url":"https://evil.example.com/x"}`)})
	// Malformed payload: never posts.
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", Payload: json.RawMessage(`{`)})

	bodies := rec.waitForPosts(t, 2)
	rec.expectQuiet(t) // the malformed third payload must never post
	section := lastBodyText(t, bodies[0])
	if section != "*Release created:* <https://github.com/o/r/releases/tag/v1.2.3|o/r#v1.2.3>" {
		t.Errorf("line = %q", section)
	}
	fallback := lastBodyText(t, bodies[1])
	if !strings.HasPrefix(fallback, "*Release created:* o/r#v9.9.9") {
		t.Errorf("fallback line missing plain repo#tag text: %q", fallback)
	}
	if strings.Contains(fallback, "evil.example.com") {
		t.Errorf("non-matching html_url must never reach the mrkdwn unescaped: %q", fallback)
	}
}

// TestReleaseCreatedThreadsUnderAuditSessionRoot: with the audit session's
// thread already mapped (the /audit root the listener recorded), the
// release_created announcement replies into it; without a mapping it roots.
func TestReleaseCreatedThreadsUnderAuditSessionRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	ctx := context.Background()
	// The /audit root was recorded for the session (by the slackbot listener
	// or the notifier's planner-session root).
	if err := threads.Put(ctx, "s-audit", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "release_created", func(c *Config) {
		c.ThreadStore = threads
	})
	cancel, done := context.WithCancel(context.Background())
	defer done()
	n.Start(cancel)

	mustPublish(t, cancel, evtLog, events.Event{Type: "release_created", Repo: "o/r", SessionID: "s-audit",
		Payload: releaseCreatedPayload("v1.0.0", "s-audit", "")})
	stub.waitForPosts(t, 1)
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != tsAt(1) {
		t.Fatalf("release_created thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}

	// Unmapped session: roots instead of threading.
	mustPublish(t, cancel, evtLog, events.Event{Type: "release_created", Repo: "o/r", SessionID: "s-other",
		Payload: releaseCreatedPayload("v1.0.1", "s-other", "")})
	stub.waitForPosts(t, 2)
	if _, ok := stub.threadTSOf(t, 1); ok {
		t.Fatal("unmapped session must open a root without thread_ts")
	}
}

// TestReleaseCreatedSlackOriginSuppressed: a payload carrying origin "slack"
// (the !release path, issue #685) is never posted — the in-thread reply is
// already the confirmation (mirrors the DispatchOriginSlack skip for
// planner_session_started).
func TestReleaseCreatedSlackOriginSuppressed(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "release_created")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", SessionID: "s-audit",
		Payload: releaseCreatedPayload("v1.0.0", "s-audit", "slack")})
	rec.expectQuiet(t)

	// A UI-sourced cut (no origin) still posts.
	mustPublish(t, ctx, log, events.Event{Type: "release_created", Repo: "o/r", SessionID: "s-audit",
		Payload: releaseCreatedPayload("v1.0.1", "s-audit", "")})
	rec.waitForPosts(t, 1)
}

// ---------- @-mentioning the thread's original author (issue #786) ----------

// prBlockedReviewPayload builds a pr_review "approved" payload carrying the
// automerge verdict "blocked" (issue #785) — the human-loop trigger whose
// delivery must @-mention the thread's creator (issue #786).
func prBlockedReviewPayload(prNumber int) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"repo":             "o/r",
		"pr_number":        prNumber,
		"title":            "Mention me",
		"html_url":         fmt.Sprintf("https://github.com/o/r/pull/%d", prNumber),
		"action":           "approved",
		"reviewer":         "rev",
		"automerge":        "blocked",
		"automerge_reason": "blocked path: .github/**",
	})
	return b
}

// stubBodyText returns the last mrkdwn text line of the i-th recorded stub
// body (lastBodyText works on the raw body string).
func stubBodyText(t *testing.T, s *slackStub, i int) string {
	t.Helper()
	b, err := json.Marshal(s.bodyOf(t, i))
	if err != nil {
		t.Fatal(err)
	}
	return lastBodyText(t, string(b))
}

// TestMentionBlockedApprovalMentionsThreadCreator: a pr_review that is
// approved while the automerge verdict is "blocked" @-mentions the creator
// stored on the thread's row. The creator arrives via the #553 alias chain:
// the seeded issue row's creator is inherited by the pr: alias key, so the
// mention resolves without a hand-seeded pr: entry.
func TestMentionBlockedApprovalMentionsThreadCreator(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	store := newMemoryThreadStore(time.Hour, time.Now)
	if err := store.Put(context.Background(), "issue:o/r#7", "C1", "222.0001", "U786AUTH"); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "pr_opened,pr_review", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_opened", Repo: "o/r",
		Payload: prLifecyclePayloadHead(42, "Fix", "bot/issue-7")})
	stub.waitForPosts(t, 1)
	// The alias inherits the source row's creator (issue #786 propagation).
	ch, ts, creator, ok, err := store.Lookup(ctx, "pr:o/r#42")
	if err != nil || !ok || ch != "C1" || ts != "222.0001" || creator != "U786AUTH" {
		t.Fatalf("pr:o/r#42 alias = (%q, %q, %q, %v, %v), want (C1, 222.0001, U786AUTH, true, nil)", ch, ts, creator, ok, err)
	}

	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_review", Repo: "o/r",
		Payload: prBlockedReviewPayload(42)})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != "222.0001" {
		t.Fatalf("pr_review thread_ts = (%q, %v), want (\"222.0001\", true)", ts, ok)
	}
	if got := stubBodyText(t, stub, 1); !strings.Contains(got, "<@U786AUTH>") {
		t.Fatalf("blocked approval line = %q, want the live <@U786AUTH> mention", got)
	}
}

// TestMentionNeedsAttentionMentionsThreadCreator: a needs-attention session
// stall @-mentions the creator stored on the session's thread row.
func TestMentionNeedsAttentionMentionsThreadCreator(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	store := newMemoryThreadStore(time.Hour, time.Now)
	if err := store.Put(context.Background(), "s786", "C1", "111.222", "U786AUTH"); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s786",
		Payload: sessionUpdatedPayload(t, "s786", "needs-attention")})
	stub.waitForPosts(t, 1)
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != "111.222" {
		t.Fatalf("needs-attention thread_ts = (%q, %v), want (\"111.222\", true)", ts, ok)
	}
	if got := stubBodyText(t, stub, 0); !strings.Contains(got, "<@U786AUTH>") {
		t.Fatalf("needs-attention line = %q, want the live <@U786AUTH> mention", got)
	}
}

// TestMentionMirrorAliasInheritsSessionCreator: the issue_created mirror
// (mirrorIssueThread) propagates the threaded row's creator onto the
// issue: alias key, so a later blocked pr_review mentioning the creator
// resolves even though the issue thread is the session's thread.
func TestMentionMirrorAliasInheritsSessionCreator(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	store := newMemoryThreadStore(time.Hour, time.Now)
	if err := store.Put(context.Background(), "s786", "C1", "111.222", "U786AUTH"); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "issue_created,pr_review", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(7, "Fix the thing", "s786", false, false)})
	stub.waitForPosts(t, 1)
	// The mirror Put lands after the post response is read: poll for it.
	var creator string
	var ok bool
	deadline := time.After(5 * time.Second)
	for {
		var err error
		_, _, creator, ok, err = store.Lookup(ctx, "issue:o/r#7")
		if err == nil && ok {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("issue:o/r#7 mirror never landed (ok=%v, err=%v), want creator U786AUTH", ok, err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if creator != "U786AUTH" {
		t.Fatalf("issue:o/r#7 mirror creator = %q, want U786AUTH (the threaded row's creator)", creator)
	}
}

// TestMentionInvalidStoredCreatorRendersInert: an injected or malformed
// stored creator ID never becomes a live mention — the strict Slack pattern
// gates the bypass-by-validation, so the line renders exactly as it would
// without a creator (no "<@" token, no forwarded "<!here").
func TestMentionInvalidStoredCreatorRendersInert(t *testing.T) {
	for _, bad := range []string{
		"U12345><!here", // mention-syntax injection
		"u786auth",      // lowercase
		"U123",          // too short for the {5,} tail
		"U786 AUTH",     // embedded space
		"<@U786AUTH>",   // already-token form
		"BOT123456",     // wrong prefix
		"",              // absent creator (notifier-authored root)
	} {
		name := "creator=" + bad
		if bad == "" {
			name = "creator=<absent>"
		}
		t.Run(name, func(t *testing.T) {
			evtLog := events.NewMemoryEventLog(64)
			stub, srv := newSlackStub(t)
			store := newMemoryThreadStore(time.Hour, time.Now)
			if err := store.Put(context.Background(), "s-bad", "C1", "111.222", bad); err != nil {
				t.Fatal(err)
			}
			n := newTestNotifier(t, evtLog, srv.URL, "needs-attention", func(c *Config) {
				c.ThreadStore = store
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n.Start(ctx)

			mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s-bad",
				Payload: sessionUpdatedPayload(t, "s-bad", "needs-attention")})
			stub.waitForPosts(t, 1)
			got := stubBodyText(t, stub, 0)
			if strings.Contains(got, "<@") || strings.Contains(got, "<!here") {
				t.Fatalf("invalid creator %q leaked live mention syntax: %q", bad, got)
			}
		})
	}
}

// TestMentionFailOpenOnStoreError: a failing thread store (lookup error) is
// a fail-open path — the message still posts, rendered exactly as before,
// with no mention.
func TestMentionFailOpenOnStoreError(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, evtLog, ts.URL, "pr_review", func(c *Config) {
		c.ThreadStore = brokenThreadStore{}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_review", Repo: "o/r",
		Payload: prBlockedReviewPayload(42)})
	bodies := rec.waitForPosts(t, 1)
	if got := lastBodyText(t, bodies[0]); strings.Contains(got, "<@") {
		t.Fatalf("blocked approval on a store error leaked a mention: %q", got)
	}
}

// TestMentionStaleThreadReRootPreservesCreator: a stale-thread re-root must
// not drop the mention target — the fresh root's recordThread/mirrorIssue
// writes keep the previously resolved creator on the row instead of
// overwriting created_by with "" (review on #791), so later human-loop
// alerts on the re-rooted key still @-mention the creator.
func TestMentionStaleThreadReRootPreservesCreator(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	// Request-aware Web API stub: every post answers {ok, channel, ts} with
	// a synthetic increasing ts, except the first request carrying thread_ts,
	// which is rejected with the stale-thread msg_ts error.
	var mu sync.Mutex
	var bodies []map[string]any
	var reqs int
	staleSent := false
	arrived := make(chan struct{}, 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		var parsed map[string]any
		_ = json.Unmarshal(body, &parsed)
		mu.Lock()
		reqs++
		// The first threaded reply hits the stale mapping and is rejected
		// exactly once (the re-root re-posts top-level and must succeed).
		_, hasTS := parsed["thread_ts"]
		threaded := hasTS && !staleSent
		if threaded {
			staleSent = true
		}
		bodies = append(bodies, parsed)
		cur := reqs
		mu.Unlock()
		select {
		case arrived <- struct{}{}:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		if threaded {
			_, _ = w.Write([]byte(`{"ok":false,"error":"msg_ts"}`))
			return
		}
		_, _ = fmt.Fprintf(w, `{"ok":true,"channel":"C123","ts":"100.%04d"}`, cur)
	}))
	t.Cleanup(srv.Close)

	store := newMemoryThreadStore(time.Hour, time.Now)
	if err := store.Put(context.Background(), "s1", "C123", "100.0001", "U786AUTH"); err != nil {
		t.Fatal(err)
	}
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "needs-attention,egress_denied", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1",
		Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	// Threaded reply rejected as stale, then a single re-root (2 posts).
	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		got := reqs
		mu.Unlock()
		if got >= 2 {
			break
		}
		select {
		case <-arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for the re-root post, got %d", got)
		}
	}
	// Poll the row until the re-root's Put lands: the fresh root must keep
	// the creator recorded by the original root.
	deadline = time.After(5 * time.Second)
	for {
		_, ts, creator, ok, err := store.Lookup(ctx, "s1")
		if err == nil && ok && ts == "100.0002" {
			if creator != "U786AUTH" {
				t.Fatalf("re-rooted row creator = %q, want U786AUTH (re-root must not clobber created_by)", creator)
			}
			break
		}
		select {
		case <-deadline:
			t.Fatalf("re-root row never refreshed (ok=%v, err=%v)", ok, err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	// A later event still threads into the re-rooted row.
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1",
		Payload: egressDeniedPayload("fresh.example", "fqDENY")})
	deadline = time.After(5 * time.Second)
	for {
		mu.Lock()
		got := len(bodies)
		mu.Unlock()
		if got >= 3 {
			mu.Lock()
			b := bodies[2]
			mu.Unlock()
			if ts, ok := b["thread_ts"].(string); !ok || ts != "100.0002" {
				t.Fatalf("post-re-root thread_ts = (%v, %T), want (\"100.0002\", string)", b["thread_ts"], b["thread_ts"])
			}
			break
		}
		select {
		case <-arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for the post-re-root reply, got %d posts", got)
		}
	}
}

// TestStaleRerootMigratesSiblingThreadRows: a stale-thread re-root migrates
// every OTHER live ThreadStore row mapped to the dead (channel, thread_ts)
// onto the fresh root — fork siblings and alias keys converge on the single
// re-rooted thread in the persisted store itself, so post-restart rehydrate
// sees the same one root and no in-memory redirect state is required
// (review on #893). Each sibling keeps its own creator.
func TestStaleRerootMigratesSiblingThreadRows(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	// Request-aware Web API stub: every post answers {ok, channel, ts} with
	// a synthetic increasing ts, except the first request carrying thread_ts,
	// which is rejected with the stale-thread msg_ts error.
	var mu sync.Mutex
	var reqs int
	staleSent := false
	arrived := make(chan struct{}, 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		var parsed map[string]any
		_ = json.Unmarshal(body, &parsed)
		mu.Lock()
		reqs++
		_, hasTS := parsed["thread_ts"]
		threaded := hasTS && !staleSent
		if threaded {
			staleSent = true
		}
		mu.Unlock()
		select {
		case arrived <- struct{}{}:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		if threaded {
			_, _ = w.Write([]byte(`{"ok":false,"error":"msg_ts"}`))
			return
		}
		mu.Lock()
		cur := reqs
		mu.Unlock()
		_, _ = fmt.Fprintf(w, `{"ok":true,"channel":"C123","ts":"100.%04d"}`, cur)
	}))
	t.Cleanup(srv.Close)

	store := newMemoryThreadStore(time.Hour, time.Now)
	// pl-1 roots the shared thread; fork-1 inherited the mapping (issue
	// #780) with its own creator; issue:o/r#7 is a mirrored alias row.
	for _, row := range []struct{ key, creator string }{
		{"pl-1", "U1"}, {"fork-1", "U2"}, {"issue:o/r#7", ""},
	} {
		if err := store.Put(context.Background(), row.key, "C123", "100.0001", row.creator); err != nil {
			t.Fatal(err)
		}
	}
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "needs-attention,egress_denied", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "pl-1",
		Payload: sessionUpdatedPayload(t, "pl-1", "needs-attention")})
	// Threaded reply rejected as stale, then the single re-root (2 posts);
	// the sibling migration runs right after the re-root's recordThread.
	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		got := reqs
		mu.Unlock()
		if got >= 2 {
			break
		}
		select {
		case <-arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for the re-root post, got %d", got)
		}
	}
	// Poll until every live row converged on the fresh root (ts 100.0002),
	// keeping its own creator.
	wantRows := map[string]string{"pl-1": "U1", "fork-1": "U2", "issue:o/r#7": ""}
	deadline = time.After(5 * time.Second)
	for {
		done := true
		for key, wantCreator := range wantRows {
			_, ts, creator, ok, err := store.Lookup(ctx, key)
			if err != nil || !ok || ts != "100.0002" || creator != wantCreator {
				done = false
			}
		}
		if done {
			break
		}
		select {
		case <-deadline:
			for key, wantCreator := range wantRows {
				_, ts, creator, ok, _ := store.Lookup(ctx, key)
				t.Errorf("row %q after re-root: ok=%v ts=%q creator=%q, want ts=100.0002 creator=%q", key, ok, ts, creator, wantCreator)
			}
			t.Fatalf("sibling rows never converged on the re-rooted thread")
		case <-time.After(5 * time.Millisecond):
		}
	}
	// A later event for the fork sibling threads into the migrated row
	// (no fresh re-root: the row already points at the live root).
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "fork-1", Payload: egressDeniedPayload("fresh.example", "fqDENY")})
	deadline = time.After(5 * time.Second)
	for {
		mu.Lock()
		got := reqs
		mu.Unlock()
		if got >= 3 {
			break
		}
		select {
		case <-arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for the fork sibling's reply, got %d", got)
		}
	}
}

// TestSlackUserIDPatternAndMentionTriggered pins the two gates: the strict
// Slack user-ID pattern an unsafe store value must match, and the
// human-loop trigger predicate.
func TestSlackUserIDPatternAndMentionTriggered(t *testing.T) {
	for _, tc := range []struct {
		id   string
		want bool
	}{
		{"U786AUTH", true},
		{"USERS123", true},
		{"W123456789", true},
		{"", false},
		{"u786auth", false},
		{"U1234", false}, // tail shorter than 5
		{"U786AUTH>", false},
		{"<@U786AUTH>", false},
		{"BOT123456", false},
		{"U786AUTH ", false},
	} {
		if got := slackUserIDPattern.MatchString(tc.id); got != tc.want {
			t.Errorf("slackUserIDPattern.MatchString(%q) = %v, want %v", tc.id, got, tc.want)
		}
	}
	for _, tc := range []struct {
		eventType string
		f         fields
		want      bool
	}{
		{"session_updated", fields{status: "needs-attention"}, true},
		{"session_updated", fields{status: "active"}, false},
		{"pr_review", fields{status: "approved", automerge: "blocked"}, true},
		{"pr_review", fields{status: "approved", automerge: "eligible"}, false},
		// Issue #967: a fast-path-eligible approval carries the corrected
		// verdict, so the human-loop trigger never fires for it.
		{"pr_review", fields{status: "approved", automerge: "eligible", automergeFastPath: "maintainer-approval"}, false},
		{"pr_review", fields{status: "approved", automerge: "unknown"}, false},
		{"pr_review", fields{status: "changes_requested", automerge: "blocked"}, false},
		{"pr_opened", fields{status: "approved", automerge: "blocked"}, false},
	} {
		if got := mentionTriggered(tc.eventType, tc.f); got != tc.want {
			t.Errorf("mentionTriggered(%q, %+v) = %v, want %v", tc.eventType, tc.f, got, tc.want)
		}
	}
}

// ---------- wave_wrapup events (issue #845) ----------

// waveWrapUpPayload builds a wave_wrapup payload for the planner session
// s-wave: tasks are (status, ref) pairs in wave order.
func waveWrapUpPayload(t *testing.T, tasks [][2]string) json.RawMessage {
	t.Helper()
	ts := make([]map[string]any, 0, len(tasks))
	for _, task := range tasks {
		ts = append(ts, map[string]any{"status": task[0], "ref": task[1]})
	}
	b, err := json.Marshal(map[string]any{
		"session_id": "s-wave",
		"repo":       "o/r",
		"wrapped_at": "2026-01-01T00:00:00Z",
		"tasks":      ts,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestWaveWrapUpCompactLineGolden pins the issue #845 target format: the
// deterministic one-line tally with the terminal counts, the repo-qualified
// task/PR refs, and the trailing Open session deep link inline (a single
// mrkdwn section whose text fallback equals the line).
func TestWaveWrapUpCompactLineGolden(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "wave_wrapup", func(c *Config) {
		c.PublicURL = "https://pub.example.com"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, log, events.Event{Type: "wave_wrapup", Repo: "o/r", SessionID: "s-wave",
		Payload: waveWrapUpPayload(t, [][2]string{
			{"done", "o/r#1"}, {"done", "o/r#2"}, {"abandoned", "o/r"},
		})})

	bodies := rec.waitForPosts(t, 1)
	want := "*Wave wrap-up:* \u2705 all 3 tasks landed (2 done, 1 abandoned) o/r#1 o/r#2 o/r <https://pub.example.com/#s/s-wave|Open session>"
	var p struct {
		Text   string `json:"text"`
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(bodies[0]), &p); err != nil || len(p.Blocks) != 1 ||
		p.Blocks[0].Type != "section" || p.Blocks[0].Text.Type != "mrkdwn" {
		t.Fatalf("body is not a single-section Block Kit payload: %v (%s)", err, bodies[0])
	}
	if got := p.Blocks[0].Text.Text; got != want {
		t.Errorf("line = %q, want %q", got, want)
	}
	if p.Text != want {
		t.Errorf("text fallback = %q, want %q", p.Text, want)
	}
}

// TestWaveWrapUpCompactLineEscapingAndCap: task refs are dynamic values
// carried through the event log — escaper-dense refs are escaped BEFORE the
// per-ref cap, and a wave larger than the ref cap renders the first ten refs
// plus a visible "+N more" suffix.
func TestWaveWrapUpCompactLineEscapingAndCap(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	n := newTestNotifier(t, log, ts.URL, "wave_wrapup")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	tasks := [][2]string{{"done", "<b>&x</b>"}}
	for i := range 11 {
		tasks = append(tasks, [2]string{"done", "o/r#" + strconv.Itoa(i+1)})
	}
	mustPublish(t, ctx, log, events.Event{Type: "wave_wrapup", Repo: "o/r", SessionID: "s-wave",
		Payload: waveWrapUpPayload(t, tasks)})

	bodies := rec.waitForPosts(t, 1)
	// Decode the rendered line (raw JSON escapes & as \u0026, so assert on
	// the decoded section text, not the wire bytes).
	var p struct {
		Blocks []struct {
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(bodies[0]), &p); err != nil || len(p.Blocks) != 1 {
		t.Fatalf("body is not a Block Kit payload: %v (%s)", err, bodies[0])
	}
	line := p.Blocks[0].Text.Text
	// Escaping: no raw mrkdwn link syntax survives from a ref.
	if strings.Contains(line, "<b>") {
		t.Errorf("ref not escaped: %s", line)
	}
	if !strings.Contains(line, "&lt;b&gt;&amp;x&lt;/b&gt;") {
		t.Errorf("escaped ref missing: %s", line)
	}
	// Cap: 12 tasks → 10 refs shown + "(+2 more)".
	if !strings.Contains(line, "(+2 more)") {
		t.Errorf("ref cap suffix missing: %s", line)
	}
	if strings.Contains(line, "o/r#12") {
		t.Errorf("ref past the cap leaked into the line: %s", line)
	}
	if !strings.Contains(line, "all 12 tasks landed (12 done, 0 abandoned)") {
		t.Errorf("tally missing: %s", line)
	}
}

// TestWaveWrapUpFilterGating: wave_wrapup posts only when the filter is
// enabled (explicit token or the empty-filters default set); unparseable
// payloads are dropped.
func TestWaveWrapUpFilterGating(t *testing.T) {
	log := events.NewMemoryEventLog(64)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Filter list without wave_wrapup: silent.
	recOff, tsOff := newRecorder(t)
	newTestNotifier(t, log, tsOff.URL, "needs-attention,pr_opened").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "wave_wrapup", Repo: "o/r", SessionID: "s-wave",
		Payload: waveWrapUpPayload(t, [][2]string{{"done", "o/r#1"}})})
	recOff.expectQuiet(t)

	// Explicit wave_wrapup: posts.
	recOn, tsOn := newRecorder(t)
	newTestNotifier(t, log, tsOn.URL, "wave_wrapup").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "wave_wrapup", Repo: "o/r", SessionID: "s-wave",
		Payload: waveWrapUpPayload(t, [][2]string{{"done", "o/r#1"}})})
	recOn.waitForPosts(t, 1)

	// Empty filters enable wave_wrapup too (default set after upgrade).
	recAll, tsAll := newRecorder(t)
	newTestNotifier(t, log, tsAll.URL, "").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "wave_wrapup", Repo: "o/r", SessionID: "s-wave",
		Payload: waveWrapUpPayload(t, [][2]string{{"done", "o/r#1"}})})
	recAll.waitForPosts(t, 1)

	// Unparseable payload: dropped.
	recBad, tsBad := newRecorder(t)
	newTestNotifier(t, log, tsBad.URL, "wave_wrapup").Start(ctx)
	mustPublish(t, ctx, log, events.Event{Type: "wave_wrapup", Repo: "o/r", SessionID: "s-wave",
		Payload: json.RawMessage(`{"tasks":`)})
	recBad.expectQuiet(t)
}

// TestParseFiltersDefaultSet pins the shipped default allowlist (issue #845
// review): parseFilters("") — and thus the flag default in cmd/session-hub,
// which is built from the same DefaultFilterTokens list — must enable every
// recognized filter, including wave_wrapup. If a future token is added to
// the notifier but not to DefaultFilterTokens, this test fails.
func TestParseFiltersDefaultSet(t *testing.T) {
	want := []string{
		FilterNeedsAttention, FilterClosed, FilterEgressDenied, FilterDeploymentUpdated,
		FilterPROpened, FilterPRReview, FilterPRMerged, FilterIssueCreated,
		FilterSolveStarted, FilterPlannerTurnEnd, FilterReleaseCreated, FilterWaveWrapUp,
	}
	f := parseFilters("")
	for _, tok := range want {
		if !f[tok] {
			t.Errorf("empty-config filter set missing %q (default installs would silently skip it)", tok)
		}
	}
	for tok := range f {
		found := false
		for _, w := range want {
			if tok == w {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("unexpected token %q in the default filter set", tok)
		}
	}
	// The explicit full-list form must behave identically to the empty
	// config (the form cmd/session-hub passes as its flag fallback).
	explicit := parseFilters(strings.Join(DefaultFilterTokens, ","))
	for tok := range f {
		if !explicit[tok] {
			t.Errorf("explicit DefaultFilterTokens list missing %q; the shipped --notify-filters fallback would not enable it", tok)
		}
	}
}

// TestWaveWrapUpThreadsUnderPlannerSessionKey: the close-out replies into
// the planner session's recorded thread (the /plan root), so the wave's
// completion signal lands in the conversation the wave belongs to.
func TestWaveWrapUpThreadsUnderPlannerSessionKey(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	store := newMemoryThreadStore(time.Hour, time.Now)
	n := newTestNotifier(t, evtLog, srv.URL, "wave_wrapup", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Seed the planner's /plan thread mapping (slackbot owns that root).
	if err := store.Put(context.Background(), "s-wave", "C1", "222.0001", ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "wave_wrapup", Repo: "o/r", SessionID: "s-wave",
		Payload: waveWrapUpPayload(t, [][2]string{{"done", "o/r#1"}})})
	stub.waitForPosts(t, 1)
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != "222.0001" {
		t.Fatalf("wave_wrapup thread_ts = (%q, %v), want (\"222.0001\", true) — the planner's /plan thread", ts, ok)
	}
}
