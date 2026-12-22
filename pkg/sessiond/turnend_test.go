package sessiond

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/pirpc"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// capturedSignal is one turn-end POST received by the test hub.
type capturedSignal struct {
	path  string
	auth  string
	body  turnEndRequest
	raw   string
	count int
}

// newTurnEndSink starts a test hub endpoint recording turn-end signals; the
// status knob controls the reply (404 for the unknown-session case). An
// optional onPost hook fires when a POST arrives (used to interleave the
// signal with a store event log in the ordering test).
func newTurnEndSink(t *testing.T, status int, posts chan capturedSignal, onPost ...func()) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	total := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		mu.Lock()
		total++
		sig := capturedSignal{
			path:  r.URL.Path,
			auth:  r.Header.Get("Authorization"),
			raw:   string(body),
			count: total,
		}
		_ = json.Unmarshal(body, &sig.body)
		mu.Unlock()
		for _, hook := range onPost {
			hook()
		}
		select {
		case posts <- sig:
		default:
		}
		if status != 0 {
			w.WriteHeader(status)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"success": true, "published": true})
	}))
	t.Cleanup(ts.Close)
	return ts
}

func waitForSignal(t *testing.T, posts chan capturedSignal, timeout time.Duration) capturedSignal {
	t.Helper()
	select {
	case sig := <-posts:
		return sig
	case <-time.After(timeout):
		t.Fatal("timed out waiting for the turn-end signal")
		return capturedSignal{}
	}
}

// TestTurnEndSignalWiredToAgentEnd verifies the full daemon path (issue
// #554): a pi agent_end event runs the hook NewServer wired, which POSTs
// {"type":"turn_end","summary":...} to {hub}/internal/sessions/{id}/turn-end
// with the daemon bearer.
func TestTurnEndSignalWiredToAgentEnd(t *testing.T) {
	posts := make(chan capturedSignal, 8)
	ts := newTurnEndSink(t, 0, posts)

	rpc := pirpc.NewClient("/bin/sh", []string{"-c", `printf '%s\n' '{"type":"agent_end","messages":[{"role":"assistant","content":[{"type":"text","text":"All done."}]}]}'`}, nil, "")

	// The turn-end hook is wired inside NewServer, so construct the server
	// before starting the stand-in: it prints agent_end and exits immediately,
	// and a signal arriving before the hook is registered would be lost.
	NewServer(rpc, Config{
		SessionID:       "sess-turn-1",
		TurnReportURL:   ts.URL,
		TurnReportToken: "daemon-tok",
	})

	if err := rpc.Start(); err != nil {
		t.Skipf("cannot start stand-in pi: %v", err)
	}
	defer func() { _ = rpc.Stop() }()

	sig := waitForSignal(t, posts, 5*time.Second)
	if sig.path != "/internal/sessions/sess-turn-1/turn-end" {
		t.Errorf("path = %q", sig.path)
	}
	if sig.auth != "Bearer daemon-tok" {
		t.Errorf("authorization = %q, want the daemon bearer", sig.auth)
	}
	if sig.body.Type != "turn_end" {
		t.Errorf("payload type = %q, want turn_end", sig.body.Type)
	}
	if sig.body.Summary != "All done." {
		t.Errorf("payload summary = %q, want the final assistant text", sig.body.Summary)
	}
}

// TestTurnEndSignalSummaryCapped pins the daemon-side size cap: an oversized
// final assistant message is truncated to maxTurnSummaryBytes on a rune
// boundary before the signal body is built.
func TestTurnEndSignalSummaryCapped(t *testing.T) {
	posts := make(chan capturedSignal, 8)
	ts := newTurnEndSink(t, 0, posts)
	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{
		SessionID:     "sess-turn-2",
		TurnReportURL: ts.URL,
	})

	long := strings.Repeat("é中", 3000) // 6000 runes / 12000 bytes, all multibyte
	s.reportTurnEnd(long)

	sig := waitForSignal(t, posts, 5*time.Second)
	if len(sig.raw) > 8<<10 {
		t.Errorf("signal body = %d bytes, want well under 8 KB", len(sig.raw))
	}
	if len(sig.body.Summary) > maxTurnSummaryBytes {
		t.Fatalf("summary bytes = %d, want <= %d", len(sig.body.Summary), maxTurnSummaryBytes)
	}
	if !utf8.ValidString(sig.body.Summary) {
		t.Fatal("truncation split a rune: summary is not valid UTF-8")
	}
}

// TestTurnEndSignalUnknownSessionNoRetry: the hub answering 404 (unknown
// session) must not put the daemon into a retry loop — exactly one POST per
// turn end, failures logged once.
func TestTurnEndSignalUnknownSessionNoRetry(t *testing.T) {
	posts := make(chan capturedSignal, 8)
	ts := newTurnEndSink(t, http.StatusNotFound, posts)
	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{
		SessionID:     "sess-turn-3",
		TurnReportURL: ts.URL,
	})

	s.reportTurnEnd("hello")
	sig := waitForSignal(t, posts, 5*time.Second)
	if sig.count != 1 {
		t.Fatalf("first signal count = %d, want 1", sig.count)
	}
	// Give any (misbehaving) retry backoff room to fire, then assert silence.
	time.Sleep(500 * time.Millisecond)
	select {
	case extra := <-posts:
		t.Fatalf("unexpected retry after 404 (count %d)", extra.count)
	default:
	}
}

// TestTurnEndSignalDisabledWithoutHubURL: no hub base URL configured means no
// POST and no failure path at all.
func TestTurnEndSignalDisabledWithoutHubURL(t *testing.T) {
	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{SessionID: "sess-turn-4"})
	s.reportTurnEnd("hello") // must not panic or block
	if s.rpc == nil {
		t.Fatal("rpc client should be retained")
	}
}

// eventLog is a mutex-protected ordered event log shared between the fake
// store and the turn-end sink so the test can assert interleaving.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(name string) {
	l.mu.Lock()
	l.events = append(l.events, name)
	l.mu.Unlock()
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// recordingStore is a sessions.Store recording every Put into an eventLog;
// failPut makes Put fail to exercise the flush fail-open path.
type recordingStore struct {
	log     *eventLog
	failPut error
}

func (s *recordingStore) Put(_ context.Context, key string, _ []byte, _ string) error {
	s.log.add("put:" + key)
	if s.failPut != nil {
		return s.failPut
	}
	return nil
}

func (s *recordingStore) Get(context.Context, string) ([]byte, error) {
	return nil, sessions.ErrNotFound
}

func (s *recordingStore) List(context.Context, string) ([]string, error) { return nil, nil }
func (s *recordingStore) Delete(context.Context, string) error           { return nil }
func (s *recordingStore) Compose(context.Context, string, []string, string) error {
	return nil
}

// TestTurnEndFlushesBeforePost: reportTurnEnd must flush the session
// transcript to the store before the turn-end POST arrives (issue #629), so
// an ingestor hub reading store contents on the signal never sees stale
// state.
func TestTurnEndFlushesBeforePost(t *testing.T) {
	dir := t.TempDir()
	sessionFile := filepath.Join(dir, "session.jsonl")
	if err := os.WriteFile(sessionFile, []byte("{\"type\":\"message\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	log := &eventLog{}
	store := &recordingStore{log: log}
	uploader := sessions.NewUploader(store, time.Hour, sessions.DefaultMaxPartBytes, nil)

	posts := make(chan capturedSignal, 8)
	ts := newTurnEndSink(t, 0, posts, func() { log.add("turn-end") })

	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{
		SessionID:     "sess-turn-flush",
		TurnReportURL: ts.URL,
		Uploader:      uploader,
		SessionFile:   sessionFile,
	})

	s.reportTurnEnd("all done")
	sig := waitForSignal(t, posts, 5*time.Second)
	if sig.body.Type != "turn_end" {
		t.Fatalf("payload type = %q, want turn_end", sig.body.Type)
	}

	events := log.snapshot()
	turnEndIdx := -1
	firstPutIdx := -1
	for i, e := range events {
		if firstPutIdx < 0 && strings.HasPrefix(e, "put:") {
			firstPutIdx = i
		}
		if e == "turn-end" {
			turnEndIdx = i
			break
		}
	}
	if turnEndIdx < 0 {
		t.Fatalf("no turn-end event in log: %v", events)
	}
	if firstPutIdx < 0 || firstPutIdx > turnEndIdx {
		t.Fatalf("no store Put before turn-end POST (firstPut=%d, turnEnd=%d, events=%v)", firstPutIdx, turnEndIdx, events)
	}
}

// TestTurnEndFlushErrorFailsOpen: a failing store flush must not block or
// suppress the turn-end POST, and the signal is still sent exactly once.
func TestTurnEndFlushErrorFailsOpen(t *testing.T) {
	dir := t.TempDir()
	sessionFile := filepath.Join(dir, "session.jsonl")
	if err := os.WriteFile(sessionFile, []byte("{\"type\":\"message\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	log := &eventLog{}
	store := &recordingStore{log: log, failPut: errors.New("store down")}
	uploader := sessions.NewUploader(store, time.Hour, sessions.DefaultMaxPartBytes, nil)

	posts := make(chan capturedSignal, 8)
	ts := newTurnEndSink(t, 0, posts, func() { log.add("turn-end") })

	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{
		SessionID:     "sess-turn-flush-err",
		TurnReportURL: ts.URL,
		Uploader:      uploader,
		SessionFile:   sessionFile,
	})

	s.reportTurnEnd("all done")
	sig := waitForSignal(t, posts, 5*time.Second)
	if sig.count != 1 {
		t.Fatalf("first signal count = %d, want 1", sig.count)
	}
	// Give any (misbehaving) retry backoff room to fire, then assert silence.
	time.Sleep(500 * time.Millisecond)
	select {
	case extra := <-posts:
		t.Fatalf("unexpected retry after flush failure (count %d)", extra.count)
	default:
	}
}

// TestCapTurnSummaryKeepsTail verifies the issue #638 fix: when the final
// assistant message exceeds maxTurnSummaryBytes, the excerpt keeps the TAIL
// (on a rune boundary) so a verdict line at the end of a long audit report
// still reaches the hub, which parses it at turn-end ingest.
func TestCapTurnSummaryKeepsTail(t *testing.T) {
	t.Parallel()

	// Under the cap: returned verbatim.
	if got := capTurnSummary("short verdict: READY"); got != "short verdict: READY" {
		t.Fatalf("under-cap summary = %q, want verbatim", got)
	}

	// Over the cap: the tail survives, the head is dropped, and the result is
	// valid UTF-8 within the byte budget.
	verdict := "End your final message with a verdict line: READY"
	long := strings.Repeat("audit report body filler. ", 300) + verdict
	if len(long) <= maxTurnSummaryBytes {
		t.Fatal("test fixture must exceed the cap to exercise the cut")
	}
	got := capTurnSummary(long)
	if len(got) > maxTurnSummaryBytes {
		t.Fatalf("capped summary is %d bytes, want <= %d", len(got), maxTurnSummaryBytes)
	}
	if !utf8.ValidString(got) {
		t.Fatal("capped summary is not valid UTF-8 (cut mid-rune)")
	}
	if !strings.HasSuffix(got, verdict) {
		t.Fatalf("capped summary lost the tail verdict line (ends %q)", got[max(0, len(got)-40):])
	}

	// Rune-boundary cut: a multi-byte rune straddling the cap boundary must be
	// dropped entirely, not half-kept.
	straddle := strings.Repeat("x", maxTurnSummaryBytes-1) + "é" + strings.Repeat("y", 100)
	got = capTurnSummary(straddle)
	if !utf8.ValidString(got) {
		t.Fatal("rune-straddling cut produced invalid UTF-8")
	}
	if got[0] == 0xC3 { // lead byte of é without its continuation
		t.Fatal("cut kept a lone rune lead byte")
	}
}
