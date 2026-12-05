package hub

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func newSSEServer(t *testing.T) (*Server, string) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(Config{Store: store, StreamKeepaliveInterval: 5 * time.Millisecond})
	ts := httptest.NewServer(s.Routes())
	t.Cleanup(ts.Close)
	return s, ts.URL
}

// openSSE connects to GET /api/hub/events with an optional Last-Event-ID and
// returns a line reader; readSSELine returns the next non-blank, non-comment
// line within 5s.
func openSSE(t *testing.T, url, lastEventID string) *bufio.Reader {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url+"/api/hub/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		t.Fatalf("GET /api/hub/events status = %d, want 200", resp.StatusCode)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	br := bufio.NewReader(resp.Body)
	return br
}

func readSSELine(t *testing.T, br *bufio.Reader) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for SSE line")
		}
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read stream: %v", err)
		}
		if line = strings.TrimRight(line, "\r\n"); line != "" && !strings.HasPrefix(line, ":") {
			return line
		}
	}
}

func waitSSESubscribers(t *testing.T, s *Server, want int) {
	t.Helper()
	mem, ok := s.EventLog().(*events.MemoryEventLog)
	if !ok {
		t.Fatalf("EventLog = %T, want *events.MemoryEventLog", s.EventLog())
	}
	deadline := time.Now().Add(5 * time.Second)
	for mem.Subscribers() != want {
		if time.Now().After(deadline) {
			t.Fatalf("subscriber count = %d, want %d", mem.Subscribers(), want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestHandleHubEventsSSEDeliversIDAndData(t *testing.T) {
	t.Parallel()
	s, url := newSSEServer(t)
	br := openSSE(t, url, "")
	waitSSESubscribers(t, s, 1)
	if line := readSSELine(t, br); line != "retry: 2000" {
		t.Fatalf("first line = %q, want retry: 2000", line)
	}
	s.broadcastSessionUpdate(&sessions.Metadata{
		SessionID:   "sess-sse",
		Repo:        "wrossmorrow/interactive-coding-kubernetes",
		Status:      sessions.StatusActive,
		StartedAt:   "2026-11-30T00:00:00Z",
		UpdatedAt:   "2026-11-30T00:00:00Z",
		SessionKind: sessions.KindInteractive,
	})
	idLine, dataLine := readSSELine(t, br), readSSELine(t, br)
	if !strings.HasPrefix(idLine, "id: 0") {
		t.Fatalf("expected id line, got %q", idLine)
	}
	// The data: payload stays byte-compatible with the pre-EventLog wire format.
	var payload struct {
		Type    string         `json:"type"`
		Session map[string]any `json:"session"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(dataLine, "data: ")), &payload); err != nil {
		t.Fatalf("data payload not JSON: %v", err)
	}
	if payload.Type != "session_updated" || payload.Session["session_id"] != "sess-sse" {
		t.Fatalf("payload = %+v, want session_updated sess-sse", payload)
	}
	// The same frame is inspectable via the EventLog.
	got, err := s.EventLog().List(context.Background(), events.EventFilter{Type: "session_updated", SessionID: "sess-sse"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || "id: "+got[0].ID != idLine || "data: "+string(got[0].Payload) != dataLine {
		t.Fatalf("log frame mismatch: got %+v, id=%q data=%q", got, idLine, dataLine)
	}
}

func TestHandleHubEventsLastEventIDReplay(t *testing.T) {
	t.Parallel()
	s, url := newSSEServer(t)
	var cursors []string
	for i := 0; i < 3; i++ {
		id, err := s.EventLog().Publish(context.Background(), events.Event{
			Type:    "board_updated",
			Payload: json.RawMessage(`{"type":"board_updated","at":"2026-11-30T00:00:00Z"}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		cursors = append(cursors, id)
	}
	br := openSSE(t, url, cursors[0]) // replay after the first event
	waitSSESubscribers(t, s, 1)
	if line := readSSELine(t, br); line != "retry: 2000" {
		t.Fatalf("first line = %q", line)
	}
	for _, want := range cursors[1:] {
		if line := readSSELine(t, br); line != "id: "+want {
			t.Fatalf("replay line = %q, want %q", line, "id: "+want)
		}
		if data := readSSELine(t, br); !strings.HasPrefix(data, "data: {") {
			t.Fatalf("replay data = %q", data)
		}
	}
	// After replay, live events are delivered.
	s.broadcastBoardUpdate()
	if line := readSSELine(t, br); !strings.HasPrefix(line, "id: 0") {
		t.Fatalf("expected live id line, got %q", line)
	}
}

func TestHandleHubEventsUnknownCursorFallsBackToLive(t *testing.T) {
	t.Parallel()
	s, url := newSSEServer(t)
	br := openSSE(t, url, "not-a-valid-cursor") // must not 5xx
	waitSSESubscribers(t, s, 1)
	s.broadcastSessionUpdate(&sessions.Metadata{
		SessionID:   "sess-bogus-cursor",
		Status:      sessions.StatusActive,
		StartedAt:   "2026-11-30T00:00:00Z",
		UpdatedAt:   "2026-11-30T00:00:00Z",
		SessionKind: sessions.KindInteractive,
	})
	for {
		line := readSSELine(t, br)
		if strings.HasPrefix(line, "id: ") {
			if data := readSSELine(t, br); !strings.Contains(data, "sess-bogus-cursor") {
				t.Fatalf("live data = %q", data)
			}
			return
		}
	}
}
