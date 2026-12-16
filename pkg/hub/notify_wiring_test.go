package hub

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// compile-time proof that the Postgres-backed thread store satisfies the
// notifier's ThreadStore contract (the state package cannot import notify —
// pkg/hub is the only place that sees both).
var _ notify.ThreadStore = (*state.PostgresNotifyThreadStore)(nil)

// TestNotifierDisabledByDefault pins the issue #504 inert default: with no
// webhook URL configured, NewServer starts no notifier and no subscription.
func TestNotifierDisabledByDefault(t *testing.T) {
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	log := events.NewMemoryEventLog(16)
	srv := NewServer(Config{Store: store, EventLog: log})
	if srv.Notifier() != nil {
		t.Fatal("Notifier() != nil with no webhook URL configured")
	}
	if got := log.Subscribers(); got != 0 {
		t.Fatalf("event log subscribers = %d, want 0 (no notifier subscription)", got)
	}
}

// TestNotifierWiringSlackSink drives the full path: a configured webhook URL
// starts the notifier, which delivers filtered session_updated events from
// the hub event log to the Slack sink (issue #504).
func TestNotifierWiringSlackSink(t *testing.T) {
	var mu sync.Mutex
	var posts []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		mu.Lock()
		posts = append(posts, string(body))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	log := events.NewMemoryEventLog(64)
	srv := NewServer(Config{
		Store:                 store,
		EventLog:              log,
		NotifySlackWebhookURL: ts.URL,
		NotifyFilters:         "needs-attention,egress_denied,deployment_updated",
		PublicURL:             "https://agents.example.com",
	})
	if srv.Notifier() == nil {
		t.Fatal("Notifier() == nil with webhook URL configured")
	}

	payload, err := json.Marshal(map[string]any{
		"type":    "session_updated",
		"session": map[string]any{"session_id": "sess-1", "status": "needs-attention", "repo": "o/r"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Publish(context.Background(), events.Event{
		Type: "session_updated", SessionID: "sess-1", Payload: payload,
	}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		got := len(posts)
		mu.Unlock()
		if got >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the notifier to post to the slack sink")
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(posts[0], "needs-attention") || !strings.Contains(posts[0], "agents.example.com/#s/sess-1") {
		t.Errorf("posted body missing expected fields: %s", posts[0])
	}
}
