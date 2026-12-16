package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// slackStub is an httptest Slack sink that answers with realistic
// incoming-webhook responses: {"ok":true,"channel","ts"} with a synthetic
// increasing ts per request, unless the test queues canned responses (used
// to simulate the stale-thread_ts rejection). Every received body is decoded
// and recorded so tests can assert thread_ts placement.
type slackStub struct {
	mu      sync.Mutex
	resps   []string // canned bodies consumed in order; beyond that: default ok response
	bodies  []map[string]any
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

func (brokenThreadStore) Lookup(context.Context, string) (string, string, bool, error) {
	return "", "", false, errors.New("store down")
}
func (brokenThreadStore) Put(context.Context, string, string, string) error {
	return errors.New("store down")
}

// recordingThreadStore captures every Put for the in-memory-vs-store tests.
type recordingThreadStore struct {
	memory *memoryThreadStore
	puts   atomic.Int64
}

func (s *recordingThreadStore) Lookup(ctx context.Context, key string) (string, string, bool, error) {
	return s.memory.Lookup(ctx, key)
}

func (s *recordingThreadStore) Put(ctx context.Context, key, channel, threadTS string) error {
	s.puts.Add(1)
	return s.memory.Put(ctx, key, channel, threadTS)
}

// TestSessionEventsThreadIntoRoot is the core issue #505 behavior: the first
// filtered event for a session posts a root message; every later filtered
// event for the same session replies into it via thread_ts. Hub-global events
// (deployment_updated, no session context) always post as roots.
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

	// Hub-global event: deployment_updated posts as a fresh root even with
	// the session thread open.
	mustPublish(t, ctx, evtLog, events.Event{Type: "deployment_updated", Repo: "o/r", Payload: deploymentUpdatedPayload("v1.2.3", "prod", "verified")})
	stub.waitForPosts(t, 4)
	if _, ok := stub.threadTSOf(t, 3); ok {
		t.Fatal("deployment_updated (hub-global) must post as a root without thread_ts")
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

	if _, _, ok, err := s.Lookup(ctx, "k"); err != nil || ok {
		t.Fatalf("absent lookup = (%v, %v), want (false, nil)", ok, err)
	}
	if err := s.Put(ctx, "k", "C1", "111.222"); err != nil {
		t.Fatal(err)
	}
	if ch, ts, ok, err := s.Lookup(ctx, "k"); err != nil || !ok || ch != "C1" || ts != "111.222" {
		t.Fatalf("lookup = (%q, %q, %v, %v), want (C1, 111.222, true, nil)", ch, ts, ok, err)
	}
	// Overwrite (re-root refresh).
	if err := s.Put(ctx, "k", "C2", "333.444"); err != nil {
		t.Fatal(err)
	}
	if ch, ts, _, _ := s.Lookup(ctx, "k"); ch != "C2" || ts != "333.444" {
		t.Fatalf("after overwrite = (%q, %q), want (C2, 333.444)", ch, ts)
	}
	// TTL expiry.
	clock.Add(int64(2 * time.Hour / time.Second))
	if _, _, ok, _ := s.Lookup(ctx, "k"); ok {
		t.Fatal("expired entry must read as absent")
	}
	// Prune on overflow: fill past the bound, then any Put sweeps expired keys.
	big := newMemoryThreadStore(time.Hour, now)
	for i := 0; i <= maxThreadKeys; i++ {
		if err := big.Put(ctx, fmt.Sprintf("k%d", i), "C", "t"); err != nil {
			t.Fatal(err)
		}
	}
	clock.Add(int64(2 * time.Hour / time.Second)) // everything expired
	if err := big.Put(ctx, "fresh", "C", "t"); err != nil {
		t.Fatal(err)
	}
	big.mu.Lock()
	got := len(big.m)
	big.mu.Unlock()
	if got > 1 {
		t.Fatalf("post-overflow map size = %d, want 1 (expired entries pruned)", got)
	}
}
