package sessiond

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/pirpc"
	"github.com/wrossmorrow/k8s-agents/pkg/telemetry"
)

func TestBearerAuthMiddleware(t *testing.T) {
	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{
		SessionID: "sess-1",
		AuthToken: "secret-tok",
	})
	h := s.Routes()

	// Health does not require auth (503 because fake rpc isn't started, not 401).
	rHealth := httptest.NewRequest("GET", "/api/health", nil)
	wHealth := httptest.NewRecorder()
	h.ServeHTTP(wHealth, rHealth)
	if wHealth.Code == http.StatusUnauthorized {
		t.Fatalf("health should not require auth, got 401")
	}

	// Info without token -> 401.
	rNoAuth := httptest.NewRequest("GET", "/api/info", nil)
	wNoAuth := httptest.NewRecorder()
	h.ServeHTTP(wNoAuth, rNoAuth)
	if wNoAuth.Code != http.StatusUnauthorized {
		t.Fatalf("info without auth = %d, want 401", wNoAuth.Code)
	}

	// Info with token -> 200.
	rAuth := httptest.NewRequest("GET", "/api/info", nil)
	rAuth.Header.Set("Authorization", "Bearer secret-tok")
	wAuth := httptest.NewRecorder()
	h.ServeHTTP(wAuth, rAuth)
	if wAuth.Code != http.StatusOK {
		t.Fatalf("info with auth = %d, want 200 (%s)", wAuth.Code, wAuth.Body.String())
	}
}

func TestCommandAllowlistRejectsExportHTML(t *testing.T) {
	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{SessionID: "sess-1"})
	r := httptest.NewRequest("POST", "/api/cmd", strings.NewReader(`{"type":"export_html","outputPath":"/tmp/x"}`))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	s.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "not allowed") {
		t.Fatalf("got %d %s", w.Code, w.Body.String())
	}
}

func TestEventsKeepaliveCommentAndSubscriberCleanup(t *testing.T) {
	rpc := pirpc.NewClient("", nil, nil, "")
	s := NewServer(rpc, Config{
		SessionID:               "sess-keepalive",
		StreamKeepaliveInterval: 5 * time.Millisecond,
	})
	ts := httptest.NewServer(s.Routes())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/events")
	if err != nil {
		t.Fatalf("GET /api/events: %v", err)
	}

	br := bufio.NewReader(resp.Body)
	var buf strings.Builder
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(buf.String(), ": keepalive") {
		if time.Now().After(deadline) {
			t.Fatalf("no keepalive comment after 5s (read: %q)", buf.String())
		}
		line, err := br.ReadBytes('\n')
		if err != nil {
			t.Fatalf("read /api/events stream: %v (read: %q)", err, buf.String())
		}
		buf.Write(line)
		if buf.Len() > 1<<20 {
			t.Fatal("unbounded stream")
		}
	}

	// Dropping the connection must clean the subscriber up.
	_ = resp.Body.Close()
	deadline = time.Now().Add(5 * time.Second)
	for rpc.SubscriberCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("subscriber not cleaned up after disconnect (subscribers=%d)", rpc.SubscriberCount())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestMetricsEndpointReturnsRingContents(t *testing.T) {
	dir := t.TempDir()
	col, err := telemetry.NewCollector(telemetry.Options{
		Path:     filepath.Join(dir, "metrics.jsonl"),
		Interval: 5 * time.Millisecond,
		RingSize: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	col.Start(ctx)
	defer col.Stop()

	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{
		SessionID: "sess-metrics",
		Metrics:   col,
	})
	h := s.Routes()

	var records []map[string]any
	deadline := time.Now().Add(5 * time.Second)
	for {
		r := httptest.NewRequest("GET", "/api/metrics", nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code == http.StatusOK {
			var body struct {
				Records []map[string]any `json:"records"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode /api/metrics: %v", err)
			}
			if len(body.Records) >= 1 {
				records = body.Records
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for metrics ring content")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if records[0]["v"] == nil {
		t.Errorf("record missing v: %v", records[0])
	}

	// metrics.jsonl gained ≥1 line.
	data, err := os.ReadFile(filepath.Join(dir, "metrics.jsonl"))
	if err != nil {
		t.Fatalf("read metrics.jsonl: %v", err)
	}
	if strings.TrimSpace(string(data)) == "" {
		t.Fatal("metrics.jsonl is empty")
	}
}

func TestMetricsEndpointDisabledByDefault(t *testing.T) {
	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{SessionID: "sess-metrics-off"})
	h := s.Routes()

	r := httptest.NewRequest("GET", "/api/metrics", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNotFound {
		t.Fatalf("GET /api/metrics without collector = %d, want 404", w.Code)
	}
}
