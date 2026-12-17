package sessiond

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/pirpc"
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
// status knob controls the reply (404 for the unknown-session case).
func newTurnEndSink(t *testing.T, status int, posts chan capturedSignal) *httptest.Server {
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
	if err := rpc.Start(); err != nil {
		t.Skipf("cannot start stand-in pi: %v", err)
	}
	defer func() { _ = rpc.Stop() }()

	NewServer(rpc, Config{
		SessionID:       "sess-turn-1",
		TurnReportURL:   ts.URL,
		TurnReportToken: "daemon-tok",
	})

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
