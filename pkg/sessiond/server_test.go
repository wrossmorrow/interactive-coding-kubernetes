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
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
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

// TestCommandSendFailureKinds pins the daemon's pre- vs post-delivery split
// on /api/cmd send failures that the hub's dispatch passthrough (and the
// Slack /plan retry loop behind it) relies on: a pre-delivery failure (pi
// process never started; nothing written to stdin) answers 502 — safe to
// retry — while a pi-ack timeout (the command WAS written to stdin but its
// ack never arrived, so pi may already be processing it) answers 504 — the
// caller must not retry it, or the turn would be duplicated.
func TestCommandSendFailureKinds(t *testing.T) {
	// Pre-delivery: the rpc client's stdin was never opened (pi not
	// started), so nothing reached pi.
	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{SessionID: "sess-pre"})
	r := httptest.NewRequest("POST", "/api/cmd", strings.NewReader(`{"type":"prompt","content":"hi"}`))
	w := httptest.NewRecorder()
	s.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusBadGateway {
		t.Fatalf("pre-delivery send failure = %d, want 502 (%s)", w.Code, w.Body.String())
	}

	// Post-delivery: a stand-in pi reads stdin but never answers; the
	// request context is already expired when Send waits for the ack, so
	// the command was delivered but the ack was not — 504, not 502.
	rpc := pirpc.NewClient("/bin/sh", []string{"-c", "exec cat > /dev/null"}, nil, "")
	if err := rpc.Start(); err != nil {
		t.Skipf("cannot start stand-in pi: %v", err)
	}
	defer func() { _ = rpc.Stop() }()
	s2 := NewServer(rpc, Config{SessionID: "sess-post"})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r2 := httptest.NewRequest("POST", "/api/cmd", strings.NewReader(`{"type":"prompt","content":"hi"}`)).WithContext(ctx)
	w2 := httptest.NewRecorder()
	s2.Routes().ServeHTTP(w2, r2)
	if w2.Code != http.StatusGatewayTimeout {
		t.Fatalf("post-delivery ack timeout = %d, want 504 (%s)", w2.Code, w2.Body.String())
	}
	if !strings.Contains(w2.Body.String(), "ack not received") {
		t.Fatalf("ack-timeout body = %s, want the ack-timeout marker", w2.Body.String())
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

type fixedSampler struct {
	records []telemetry.Record
	pos     int
}

func (f *fixedSampler) Sample(ts time.Time) telemetry.Record {
	if f.pos >= len(f.records) {
		return f.records[len(f.records)-1]
	}
	r := f.records[f.pos]
	f.pos++
	return r
}

func TestMetricsUploadBridgeFlushAndClose(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "dir")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Two cumulative-counter records with top_procs entries.
	rec1 := telemetry.Record{
		V: 1, TS: "2026-05-06T12:00:01Z", CPUUsec: 1_500_000, ThrottledUsec: 250_000,
		MemBytes: 1_000_000_000, MemLimit: 4_000_000_000, MemPeak: 1_200_000_000,
		DiskUsed: 500_000_000, DiskLimit: 8_000_000_000, Pids: 12, Threads: 35,
		TopProcs: []telemetry.ProcStat{{Name: "go", CPUUsec: 400_000, MemBytes: 200_000_000}},
	}
	rec2 := telemetry.Record{
		V: 1, TS: "2026-05-06T12:00:02Z", CPUUsec: 2_500_000, ThrottledUsec: 500_000,
		MemBytes: 2_000_000_000, MemLimit: 4_000_000_000, MemPeak: 2_100_000_000,
		DiskUsed: 700_000_000, DiskLimit: 8_000_000_000, Pids: 18, Threads: 41,
	}
	col, err := telemetry.NewCollector(telemetry.Options{
		Path:     filepath.Join(dir, "metrics.jsonl"),
		Provider: &fixedSampler{records: []telemetry.Record{rec1, rec2}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Mirror both records into the ring buffer.
	col.SampleOnce()
	col.SampleOnce()

	store, err := sessions.NewDirStore(filepath.Join(parent, "store"))
	if err != nil {
		t.Fatal(err)
	}
	uploader := sessions.NewUploader(store, time.Hour, sessions.DefaultMaxPartBytes, nil)

	s := NewServer(pirpc.NewClient("", nil, nil, ""), Config{
		SessionID:   "sess-metrics-e2e",
		SessionKind: "interactive",
		Metrics:     col,
		Uploader:    uploader,
		SessionFile: filepath.Join(parent, "session.jsonl"),
	})

	// Recorded after the device: both records present on the ref.
	ref, err := s.SessionRef(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(ref.Metrics) != 2 {
		t.Fatalf("ref.Metrics = %d samples, want 2", len(ref.Metrics))
	}
	if ref.Metrics[0].TopProcs[0].Name != "go" {
		t.Fatalf("ref metrics lost top_procs: %+v", ref.Metrics[0])
	}

	// Flush via the HTTP handler (also exercises the metrics bridge bless).
	req := httptest.NewRequest("POST", "/api/flush", nil)
	w := httptest.NewRecorder()
	s.Routes().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("flush = %d (%s)", w.Code, w.Body.String())
	}

	// Object is readable by sessions.ReadMetrics with flat JSON lines.
	lines, err := sessions.ReadMetrics(context.Background(), store, "sess-metrics-e2e")
	if err != nil {
		t.Fatal(err)
	}
	if len(lines) != 2 {
		t.Fatalf("read metrics = %d samples, want 2", len(lines))
	}
	if lines[0].CPUUsec != 1_500_000 || lines[1].CPUUsec != 2_500_000 {
		t.Fatalf("metrics content mismatch: %+v", lines)
	}
	if lines[0].TopProcs[0].Name != "go" || lines[0].TopProcs[0].CPUUsec != 400_000 {
		t.Fatalf("top_procs missing after flush: %+v", lines[0].TopProcs)
	}

	// metadata.json carries the delta-folded roll-up: 1.5 + 1.0 = 2.5s.
	rawMeta, err := store.Get(context.Background(), sessions.MetadataKey("sess-metrics-e2e"))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.ResourceSummary == nil {
		t.Fatal("metadata missing resource summary")
	}
	if meta.ResourceSummary.CPUSec != 2.5 {
		t.Fatalf("resource_summary cpu_sec = %v, want 2.5", meta.ResourceSummary.CPUSec)
	}
	if meta.ResourceSummary.PeakMemBytes != 2_100_000_000 {
		t.Fatalf("resource_summary peak_mem = %d, want 2.1e9", meta.ResourceSummary.PeakMemBytes)
	}

	// Close via the HTTP handler. No double-count: the same 2 records carry
	// over unchanged and the summary is preserved.
	reqClose := httptest.NewRequest("POST", "/api/close", strings.NewReader(`{"reason":"test-close"}`))
	wClose := httptest.NewRecorder()
	s.Routes().ServeHTTP(wClose, reqClose)
	if wClose.Code != http.StatusOK {
		t.Fatalf("close = %d (%s)", wClose.Code, wClose.Body.String())
	}

	lines, err = sessions.ReadMetrics(context.Background(), store, "sess-metrics-e2e")
	if err != nil {
		t.Fatal(err)
	}
	if len(lines) != 2 {
		t.Fatalf("after close read metrics = %d samples, want 2", len(lines))
	}
	rawMeta, err = store.Get(context.Background(), sessions.MetadataKey("sess-metrics-e2e"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.ResourceSummary == nil || meta.ResourceSummary.CPUSec != 2.5 {
		t.Fatalf("after close resource_summary = %+v, want cpu 2.5", meta.ResourceSummary)
	}
	if meta.Status != sessions.StatusClosed {
		t.Fatalf("metadata status = %q, want closed", meta.Status)
	}
}
