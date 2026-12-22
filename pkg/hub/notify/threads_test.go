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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// slackStub is an httptest Slack sink that answers with realistic
// incoming-webhook responses: {"ok":true,"channel","ts"} with a synthetic
// increasing ts per request, unless the test queues canned responses (used
// to simulate the stale-thread_ts rejection). A plain Slack incoming webhook
// actually replies with text/plain "ok" and no ts — that shape is covered
// separately by TestNoTsSuccessResponseLogsOnceThreadingInactive. Every
// received body is decoded and recorded so tests can assert thread_ts
// placement.
type slackStub struct {
	mu      sync.Mutex
	resps   []string // canned bodies consumed in order; beyond that: default ok response
	bodies  []map[string]any
	auths   []string // per-request Authorization header (Bot Token transport check, issue #531)
	paths   []string // per-request URL path (chat.postMessage endpoint check)
	n       int
	arrived chan struct{}
}

func newSlackStub(t *testing.T, resps ...string) (*slackStub, *httptest.Server) {
	t.Helper()
	s := &slackStub{resps: resps, arrived: make(chan struct{}, 64)}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		var parsed map[string]any
		_ = json.Unmarshal(body, &parsed)
		s.mu.Lock()
		s.bodies = append(s.bodies, parsed)
		s.auths = append(s.auths, req.Header.Get("Authorization"))
		s.paths = append(s.paths, req.URL.Path)
		resp := ""
		if s.n < len(s.resps) {
			resp = s.resps[s.n]
		}
		s.n++
		s.mu.Unlock()
		if resp == "" {
			resp = fmt.Sprintf(`{"ok":true,"channel":"C1","ts":"100.%04d"}`, s.n)
		}
		w.Header().Set("Content-Type", "application/json")
		select {
		case s.arrived <- struct{}{}:
		default:
		}
		_, _ = io.WriteString(w, resp)
	}))
	t.Cleanup(ts.Close)
	return s, ts
}

// tsAt returns the synthetic ts of the n-th (1-based) default response.
func tsAt(n int) string { return fmt.Sprintf("100.%04d", n) }

// authOf returns the Authorization header of the i-th recorded request.
func (s *slackStub) authOf(t *testing.T, i int) string {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if i >= len(s.auths) {
		t.Fatalf("only %d posts recorded, want > %d", len(s.auths), i)
	}
	return s.auths[i]
}

// pathOf returns the URL path of the i-th recorded request.
func (s *slackStub) pathOf(t *testing.T, i int) string {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if i >= len(s.paths) {
		t.Fatalf("only %d posts recorded, want > %d", len(s.paths), i)
	}
	return s.paths[i]
}

func (s *slackStub) threadTSOf(t *testing.T, i int) (string, bool) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if i >= len(s.bodies) {
		t.Fatalf("only %d posts recorded, want > %d", len(s.bodies), i)
	}
	v, ok := s.bodies[i]["thread_ts"].(string)
	return v, ok
}

func (s *slackStub) waitForPosts(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		s.mu.Lock()
		got := len(s.bodies)
		s.mu.Unlock()
		if got >= n {
			return
		}
		select {
		case <-s.arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for %d posts, got %d", n, got)
		}
	}
}

func (s *slackStub) expectQuiet(t *testing.T) {
	t.Helper()
	select {
	case <-s.arrived:
		t.Fatal("unexpected post to slack stub")
	case <-time.After(150 * time.Millisecond):
	}
}

// brokenThreadStore fails every operation: threading must degrade to fresh
// roots without breaking delivery.
type brokenThreadStore struct{}

func (brokenThreadStore) Lookup(context.Context, string) (string, string, string, bool, error) {
	return "", "", "", false, errors.New("store down")
}
func (brokenThreadStore) LookupByThread(context.Context, string, string) (string, bool, error) {
	return "", false, errors.New("store down")
}
func (brokenThreadStore) LookupAllByThread(context.Context, string, string) ([]string, error) {
	return nil, errors.New("store down")
}
func (brokenThreadStore) Put(context.Context, string, string, string, string) error {
	return errors.New("store down")
}

// recordingThreadStore captures every Put for the in-memory-vs-store tests.
type recordingThreadStore struct {
	memory *memoryThreadStore
	puts   atomic.Int64
}

func (s *recordingThreadStore) Lookup(ctx context.Context, key string) (string, string, string, bool, error) {
	return s.memory.Lookup(ctx, key)
}

func (s *recordingThreadStore) LookupByThread(ctx context.Context, channel, threadTS string) (string, bool, error) {
	return s.memory.LookupByThread(ctx, channel, threadTS)
}

func (s *recordingThreadStore) LookupAllByThread(ctx context.Context, channel, threadTS string) ([]string, error) {
	return s.memory.LookupAllByThread(ctx, channel, threadTS)
}

func (s *recordingThreadStore) Put(ctx context.Context, key, channel, threadTS, createdBy string) error {
	s.puts.Add(1)
	return s.memory.Put(ctx, key, channel, threadTS, createdBy)
}

// TestSessionEventsThreadIntoRoot is the core issue #505 behavior: the first
// filtered event for a session posts a root message; every later filtered
// event for the same session replies into it via thread_ts. A deployment
// event carries its own per-(repo, tag) key (issue #666), so it roots
// separately from the session conversation.
func TestSessionEventsThreadIntoRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention,closed,egress_denied,deployment_updated")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Root: needs-attention opens the session's thread (1st response ts).
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	stub.waitForPosts(t, 1)
	if _, ok := stub.threadTSOf(t, 0); ok {
		t.Fatal("root post must not carry thread_ts")
	}

	// Replies: the same session's egress denial and closure thread in.
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("example.com", "fqDENY")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("second post thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "closed")})
	stub.waitForPosts(t, 3)
	if ts, ok := stub.threadTSOf(t, 2); !ok || ts != tsAt(1) {
		t.Fatalf("third post thread_ts = (%q, %v), want (%q, true) — replies keep the original root ts", ts, ok, tsAt(1))
	}

	// First event for a (repo, tag) deployment key (issue #666): it posts as
	// a fresh root under its own key even with the session thread open.
	mustPublish(t, ctx, evtLog, events.Event{Type: "deployment_updated", Repo: "o/r", Payload: deploymentUpdatedPayload("v1.2.3", "prod", "verified")})
	stub.waitForPosts(t, 4)
	if _, ok := stub.threadTSOf(t, 3); ok {
		t.Fatal("a first deployment_updated (repo, tag) must post as a root without thread_ts")
	}

	// A different session opens its OWN root.
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s2", Payload: sessionUpdatedPayload(t, "s2", "needs-attention")})
	stub.waitForPosts(t, 5)
	if _, ok := stub.threadTSOf(t, 4); ok {
		t.Fatal("a different session must open its own root, not thread into s1's")
	}
}

// TestStaleThreadTsRerootsOnce: when Slack rejects the stored thread_ts
// (msg_ts / not_in_channel), the notifier re-roots exactly once with a fresh
// root message and refreshes the mapping, so subsequent events thread into
// the NEW root.
func TestStaleThreadTsRerootsOnce(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	// Response sequence: root ok (ts from stub #1), stale rejection, fresh
	// root ok (stub #3), then default ok responses.
	stub, srv := newSlackStub(t,
		``, // let post #1 use the default response (ts 100.0001)
		`{"ok":false,"error":"msg_ts_not_found"}`,
		``, // re-root post uses the default response (ts 100.0003)
	)
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention,closed,egress_denied")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	stub.waitForPosts(t, 1)

	// Threaded attempt rejected as stale → the SAME event re-roots (post #2
	// carries no thread_ts) and its ts refreshes the mapping.
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("example.com", "fqDENY")})
	stub.waitForPosts(t, 3) // stale post + re-root post
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("threaded attempt thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}
	if _, ok := stub.threadTSOf(t, 2); ok {
		t.Fatal("re-root post must not carry the stale thread_ts")
	}

	// The next event threads into the refreshed root (ts 100.0003).
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "closed")})
	stub.waitForPosts(t, 4)
	if ts, ok := stub.threadTSOf(t, 3); !ok || ts != tsAt(3) {
		t.Fatalf("post after re-root thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(3))
	}
}

// TestStaleThreadDetectionNotInChannel pins the second stale-ts error code.
func TestStaleThreadDetectionNotInChannel(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t,
		``,
		`{"ok":false,"error":"not_in_channel"}`,
		``,
	)
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention,egress_denied")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	stub.waitForPosts(t, 1)
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("example.com", "fqDENY")})
	stub.waitForPosts(t, 3)
	if _, ok := stub.threadTSOf(t, 2); ok {
		t.Fatal("re-root after not_in_channel must post without thread_ts")
	}
}

// TestStaleThreadTsRerootOnFinalAttemptNotDropped: a stale-ts rejection that
// arrives on the LAST allowed delivery attempt must still re-root — the
// re-root gets its own attempt, not the retry budget — instead of dropping
// the event. Attempts 1–2 fail with transient 5xx, attempt 3 (the final one)
// hits the stale mapping, and the re-root must post on its own attempt 4.
func TestStaleThreadTsRerootOnFinalAttemptNotDropped(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	var mu sync.Mutex
	var bodies []map[string]any
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		var parsed map[string]any
		_ = json.Unmarshal(body, &parsed)
		mu.Lock()
		requests++
		i := requests
		bodies = append(bodies, parsed)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch i {
		case 1, 2: // transient failures consume attempts 1–2 of the retry budget
			w.WriteHeader(http.StatusInternalServerError)
		case 3: // the final allowed attempt hits the stale mapping
			_, _ = io.WriteString(w, `{"ok":false,"error":"msg_ts_not_found"}`)
		default: // the re-root gets its own attempt (4) and succeeds
			_, _ = io.WriteString(w, `{"ok":true,"channel":"C1","ts":"100.9999"}`)
		}
	}))
	t.Cleanup(srv.Close)

	// Pre-seed a stale mapping so the first event threads immediately and
	// burns the retry budget exactly as the review scenario describes.
	store := newMemoryThreadStore(time.Hour, time.Now)
	if err := store.Put(context.Background(), "s1", "C1", "111.0001", ""); err != nil {
		t.Fatal(err)
	}
	n := newTestNotifier(t, evtLog, srv.URL, "egress_denied", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})

	// All four attempts land: 2×500, stale rejection, and the re-root post.
	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		got := len(bodies)
		mu.Unlock()
		if got >= 4 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for the re-root attempt, got %d requests", got)
		case <-time.After(5 * time.Millisecond):
		}
	}
	mu.Lock()
	reRooted := bodies[3]
	mu.Unlock()
	if _, ok := reRooted["thread_ts"]; ok {
		t.Fatal("re-root post must not carry the stale thread_ts")
	}

	// The re-root succeeded, so the dedup key was recorded: an identical
	// repeat must be suppressed (proof the event was NOT dropped).
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	got := len(bodies)
	mu.Unlock()
	if got != 4 {
		t.Fatalf("re-rooted event was dropped or duplicated: %d requests, want 4", got)
	}

	// The mapping was refreshed by the re-root: the next event threads into
	// the NEW root (ts 100.9999), not the stale 111.0001.
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("b.example", "DENY")})
	deadline = time.After(5 * time.Second)
	for {
		mu.Lock()
		got = len(bodies)
		mu.Unlock()
		if got >= 5 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for the follow-up post, got %d requests", got)
		case <-time.After(5 * time.Millisecond):
		}
	}
	mu.Lock()
	ts, ok := bodies[4]["thread_ts"].(string)
	mu.Unlock()
	if !ok || ts != "100.9999" {
		t.Fatalf("post after re-root thread_ts = (%q, %v), want (\"100.9999\", true)", ts, ok)
	}
}

// TestNoTsSuccessResponseLogsOnceThreadingInactive pins the documented
// plain-webhook behavior: a 200 with a text/plain "ok" body and no ts means
// delivery succeeds but thread correlation cannot engage. That must be
// observable (one log line), never a silent no-op, and nothing must be
// persisted to the store.
func TestNoTsSuccessResponseLogsOnceThreadingInactive(t *testing.T) {
	var mu sync.Mutex
	var logs strings.Builder
	oldOut := log.Writer()
	log.SetOutput(funcWriter{fn: func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return logs.Write(p)
	}})
	t.Cleanup(func() { log.SetOutput(oldOut) })

	evtLog := events.NewMemoryEventLog(64)
	posts := 0
	arrived := make(chan struct{}, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.ReadAll(req.Body)
		mu.Lock()
		posts++
		mu.Unlock()
		select {
		case arrived <- struct{}{}:
		default:
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok") // the plain incoming-webhook reply: no ts
	}))
	t.Cleanup(srv.Close)

	store := &recordingThreadStore{memory: newMemoryThreadStore(time.Hour, time.Now)}
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention,egress_denied", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	<-arrived
	// The one-time observability log must fire for the ts-less root post.
	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		snapshot := logs.String()
		mu.Unlock()
		if strings.Contains(snapshot, "no ts") {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for the no-ts log line, got logs: %q", snapshot)
		case <-time.After(5 * time.Millisecond):
		}
	}

	// Nothing was persisted: the mapping store never received a Put.
	if store.puts.Load() != 0 {
		t.Fatalf("store Put count = %d, want 0 (no ts to record)", store.puts.Load())
	}

	// A second event still delivers — as a fresh root (threading inert), and
	// the no-ts warning is logged exactly once, not per event.
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	<-arrived
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	got, snapshot := posts, logs.String()
	mu.Unlock()
	if got != 2 {
		t.Fatalf("posts = %d, want 2 (ts-less responses must still deliver)", got)
	}
	if c := strings.Count(snapshot, "no ts"); c != 1 {
		t.Fatalf("no-ts log fired %d times, want exactly 1 (one-time log): %q", c, snapshot)
	}
}

// TestThreadTTLExpiryOpensFreshRoot: once a mapping is older than the TTL
// (test hook: injected clock), the next event opens a fresh root instead of
// threading into the expired one.
func TestThreadTTLExpiryOpensFreshRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	var clock atomic.Int64
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention,egress_denied", func(c *Config) {
		c.Now = func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
		c.ThreadTTL = time.Hour
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	stub.waitForPosts(t, 1)

	// Within the TTL: threads into the root.
	clock.Add(int64((30 * time.Minute) / time.Second))
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("within-TTL post thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(1))
	}

	// Past the TTL: the mapping is gone and a fresh root opens.
	clock.Add(int64((2 * time.Hour) / time.Second))
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("b.example", "DENY")})
	stub.waitForPosts(t, 3)
	if _, ok := stub.threadTSOf(t, 2); ok {
		t.Fatal("post after TTL expiry must open a fresh root without thread_ts")
	}
}

// TestThreadStoreFailureFailsOpen: a broken ThreadStore degrades to fresh
// roots; delivery itself never fails.
func TestThreadStoreFailureFailsOpen(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention,egress_denied", func(c *Config) {
		c.ThreadStore = brokenThreadStore{}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	stub.waitForPosts(t, 1)
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	stub.waitForPosts(t, 2)
	if _, ok := stub.threadTSOf(t, 1); ok {
		t.Fatal("with a broken store the second post must be a root (no thread_ts)")
	}
}

// TestCustomThreadStoreIsUsed pins the injection seam: a caller-provided
// ThreadStore (e.g. the Postgres-backed store in pkg/hub/state) receives the
// root mapping and drives thread_ts, exactly like the built-in memory store.
func TestCustomThreadStoreIsUsed(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	mem := newMemoryThreadStore(time.Hour, time.Now)
	store := &recordingThreadStore{memory: mem}
	n := newTestNotifier(t, evtLog, srv.URL, "needs-attention,egress_denied", func(c *Config) {
		c.ThreadStore = store
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "s1", Payload: sessionUpdatedPayload(t, "s1", "needs-attention")})
	stub.waitForPosts(t, 1)
	// Put follows the successful root post on the notifier goroutine: wait
	// for it rather than racing it.
	deadline := time.After(5 * time.Second)
	for store.puts.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("custom store never received the root mapping Put")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if store.puts.Load() != 1 {
		t.Fatalf("custom store Put count = %d, want 1 (root mapping recorded)", store.puts.Load())
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "egress_denied", SessionID: "s1", Payload: egressDeniedPayload("a.example", "DENY")})
	stub.waitForPosts(t, 2)
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(1) {
		t.Fatalf("post thread_ts = (%q, %v), want (%q, true) from the custom store's mapping", ts, ok, tsAt(1))
	}
	// The memory fallback is NOT used when a store is injected.
	if n.threads != store {
		t.Fatal("notifier did not adopt the injected ThreadStore")
	}
}

// TestMemoryThreadStoreTTLAndBound exercises the in-memory store directly:
// TTL expiry, upsert overwrite, and prune-on-overflow.
func TestMemoryThreadStoreTTLAndBound(t *testing.T) {
	var clock atomic.Int64
	now := func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	s := newMemoryThreadStore(time.Hour, now)
	ctx := context.Background()

	if _, _, _, ok, err := s.Lookup(ctx, "k"); err != nil || ok {
		t.Fatalf("absent lookup = (%v, %v), want (false, nil)", ok, err)
	}
	if err := s.Put(ctx, "k", "C1", "111.222", ""); err != nil {
		t.Fatal(err)
	}
	if ch, ts, _, ok, err := s.Lookup(ctx, "k"); err != nil || !ok || ch != "C1" || ts != "111.222" {
		t.Fatalf("lookup = (%q, %q, %v, %v), want (C1, 111.222, true, nil)", ch, ts, ok, err)
	}
	// Overwrite (re-root refresh).
	if err := s.Put(ctx, "k", "C2", "333.444", ""); err != nil {
		t.Fatal(err)
	}
	if ch, ts, _, _, _ := s.Lookup(ctx, "k"); ch != "C2" || ts != "333.444" {
		t.Fatalf("after overwrite = (%q, %q), want (C2, 333.444)", ch, ts)
	}
	// TTL expiry.
	clock.Add(int64(2 * time.Hour / time.Second))
	if _, _, _, ok, _ := s.Lookup(ctx, "k"); ok {
		t.Fatal("expired entry must read as absent")
	}
	// Prune on overflow: fill past the bound, then any Put sweeps expired keys.
	big := newMemoryThreadStore(time.Hour, now)
	for i := 0; i <= maxThreadKeys; i++ {
		if err := big.Put(ctx, fmt.Sprintf("k%d", i), "C", "t", ""); err != nil {
			t.Fatal(err)
		}
	}
	clock.Add(int64(2 * time.Hour / time.Second)) // everything expired
	if err := big.Put(ctx, "fresh", "C", "t", ""); err != nil {
		t.Fatal(err)
	}
	big.mu.Lock()
	got := len(big.m)
	big.mu.Unlock()
	if got > 1 {
		t.Fatalf("post-overflow map size = %d, want 1 (expired entries pruned)", got)
	}
}

// TestMemoryThreadStorePutKeepsOldCreatorOnEmpty pins the #791-review fix:
// a Put with an empty creator must not clobber a stored non-empty one (a
// fresh-root re-Put after a Lookup error would otherwise discard the
// session's mention target), while a non-empty creator still overwrites
// (last-write-wins for real creator updates).
func TestMemoryThreadStorePutKeepsOldCreatorOnEmpty(t *testing.T) {
	s := newMemoryThreadStore(time.Hour, time.Now)
	ctx := context.Background()

	if err := s.Put(ctx, "s1", "C1", "100.0001", "U786AUTH"); err != nil {
		t.Fatal(err)
	}
	// Empty creator must not erase the stored mention target.
	if err := s.Put(ctx, "s1", "C1", "100.0002", ""); err != nil {
		t.Fatal(err)
	}
	if _, ts, creator, ok, err := s.Lookup(ctx, "s1"); err != nil || !ok ||
		ts != "100.0002" || creator != "U786AUTH" {
		t.Fatalf("lookup after empty-creator Put = (%q, %q, %v, %v), want (100.0002, U786AUTH, true, nil)", ts, creator, ok, err)
	}
	// A real creator update still wins.
	if err := s.Put(ctx, "s1", "C1", "100.0003", "U999NEW"); err != nil {
		t.Fatal(err)
	}
	if _, _, creator, _, _ := s.Lookup(ctx, "s1"); creator != "U999NEW" {
		t.Fatalf("creator after non-empty overwrite = %q, want U999NEW", creator)
	}
	// A key that never had a creator stays creatorless on empty Puts.
	if err := s.Put(ctx, "s2", "C1", "200.0001", ""); err != nil {
		t.Fatal(err)
	}
	if _, _, creator, ok, _ := s.Lookup(ctx, "s2"); !ok || creator != "" {
		t.Fatalf("creatorless key = (%q, %v), want (\"\", true)", creator, ok)
	}
}

// TestMemoryThreadStoreLookupByThread exercises the reverse lookup
// (issue #532): a (channel, thread_ts) pair resolves to its correlated key,
// an unknown pair reads as absent, and an expired entry reads as absent
// with the same TTL semantics as the forward Lookup.
func TestMemoryThreadStoreLookupByThread(t *testing.T) {
	var clock atomic.Int64
	now := func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	s := newMemoryThreadStore(time.Hour, now)
	ctx := context.Background()

	if key, ok, err := s.LookupByThread(ctx, "C1", "111.222"); err != nil || ok || key != "" {
		t.Fatalf("absent reverse lookup = (%q, %v, %v), want (\"\", false, nil)", key, ok, err)
	}
	if err := s.Put(ctx, "k1", "C1", "111.222", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, "k2", "C2", "999.888", ""); err != nil {
		t.Fatal(err)
	}
	if key, ok, err := s.LookupByThread(ctx, "C1", "111.222"); err != nil || !ok || key != "k1" {
		t.Fatalf("reverse lookup = (%q, %v, %v), want (k1, true, nil)", key, ok, err)
	}
	// A thread_ts from another channel (or vice versa) must not match.
	if key, ok, err := s.LookupByThread(ctx, "C2", "111.222"); err != nil || ok || key != "" {
		t.Fatalf("cross-channel reverse lookup = (%q, %v, %v), want (\"\", false, nil)", key, ok, err)
	}
	// TTL expiry: the entry reads as absent, exactly like Lookup.
	clock.Add(int64(2 * time.Hour / time.Second))
	if key, ok, err := s.LookupByThread(ctx, "C1", "111.222"); err != nil || ok || key != "" {
		t.Fatalf("expired reverse lookup = (%q, %v, %v), want (\"\", false, nil)", key, ok, err)
	}
}

// TestMemoryThreadStoreLookupAllByThread: the issue #593 variant of the
// reverse lookup returns every live key mapped to the thread newest-first,
// while LookupByThread keeps preferring the session key (#553 regression
// pin). TTL semantics are shared: an expired entry is absent from both.
func TestMemoryThreadStoreLookupAllByThread(t *testing.T) {
	var clock atomic.Int64
	now := func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	s := newMemoryThreadStore(time.Hour, now)
	ctx := context.Background()

	if keys, err := s.LookupAllByThread(ctx, "C1", "111.222"); err != nil || len(keys) != 0 {
		t.Fatalf("absent LookupAllByThread = (%v, %v), want (empty, nil)", keys, err)
	}
	// The issue #593 shape: planner session key, then the issue:/pr:
	// planner-thread aliases, in that write order.
	for _, k := range []string{"s-1", "issue:o/r#1", "pr:o/r#2"} {
		if err := s.Put(ctx, k, "C1", "111.222", ""); err != nil {
			t.Fatal(err)
		}
		clock.Add(60)
	}
	keys, err := s.LookupAllByThread(ctx, "C1", "111.222")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"pr:o/r#2", "issue:o/r#1", "s-1"}
	if len(keys) != len(want) {
		t.Fatalf("LookupAllByThread = %v, want %v (newest-first)", keys, want)
	}
	for i := range want {
		if keys[i] != want[i] {
			t.Fatalf("LookupAllByThread = %v, want %v (newest-first)", keys, want)
		}
	}
	// Regression pin (#553): the plain reverse lookup still returns the
	// session key, so forwardThreadReply keeps working unchanged.
	if key, ok, err := s.LookupByThread(ctx, "C1", "111.222"); err != nil || !ok || key != "s-1" {
		t.Fatalf("LookupByThread = (%q, %v, %v), want (s-1, true, nil)", key, ok, err)
	}
	// TTL expiry: expired entries drop out of both lookups.
	clock.Add(int64(2 * time.Hour / time.Second))
	if keys, err := s.LookupAllByThread(ctx, "C1", "111.222"); err != nil || len(keys) != 0 {
		t.Fatalf("expired LookupAllByThread = (%v, %v), want (empty, nil)", keys, err)
	}
	if key, ok, err := s.LookupByThread(ctx, "C1", "111.222"); err != nil || ok || key != "" {
		t.Fatalf("expired LookupByThread = (%q, %v, %v), want (\"\", false, nil)", key, ok, err)
	}
}

// TestMemoryThreadStoreLookupByThreadPrefersSessionKey: the #553 aliases
// duplicate the forward mapping for one thread (session, issue: and pr: keys
// all map to the same channel/thread_ts). The reverse lookup must
// deterministically prefer the non-"#" session key — forwardThreadReply
// drops "#" keys, so resolving a planner-thread reply to one would swallow
// it. With only "#" keys the lexicographically smallest wins.
func TestMemoryThreadStoreLookupByThreadPrefersSessionKey(t *testing.T) {
	s := newMemoryThreadStore(time.Hour, time.Now)
	ctx := context.Background()
	for _, k := range []string{"pr:o/r#42", "issue:o/r#7", "sess-9"} {
		if err := s.Put(ctx, k, "C1", "111.222", ""); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 50; i++ {
		key, ok, err := s.LookupByThread(ctx, "C1", "111.222")
		if err != nil || !ok || key != "sess-9" {
			t.Fatalf("reverse lookup = (%q, %v, %v), want (sess-9, true, nil) — the session key must win", key, ok, err)
		}
	}

	s2 := newMemoryThreadStore(time.Hour, time.Now)
	if err := s2.Put(ctx, "pr:o/r#42", "C1", "111.222", ""); err != nil {
		t.Fatal(err)
	}
	if err := s2.Put(ctx, "issue:o/r#7", "C1", "111.222", ""); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		key, ok, err := s2.LookupByThread(ctx, "C1", "111.222")
		if err != nil || !ok || key != "issue:o/r#7" {
			t.Fatalf("reverse lookup = (%q, %v, %v), want (issue:o/r#7, true, nil) — deterministic among '#' keys", key, ok, err)
		}
	}
}
