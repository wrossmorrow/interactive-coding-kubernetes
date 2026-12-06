package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const eventsToken = "events-sink-token"

// postEventsJSON posts a JSON events chunk to POST /internal/sessions/{id}/events.
func postEventsJSON(t *testing.T, h http.Handler, token, sessionID string, payload map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/internal/sessions/"+sessionID+"/events", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func expectStatus(t *testing.T, w *httptest.ResponseRecorder, code int, what string) {
	t.Helper()
	if w.Code != code {
		t.Fatalf("%s status = %d, want %d (%s)", what, w.Code, code, w.Body.String())
	}
}

// expectEventsOK asserts a 200 whose explicit lastOffset/partCount (metadata
// JSON omits zero values) match, so replay/out-of-order regressions surface.
func expectEventsOK(t *testing.T, w *httptest.ResponseRecorder, partCount, lastOffset int) {
	t.Helper()
	expectStatus(t, w, http.StatusOK, "events chunk")
	var r struct {
		Success    bool    `json:"success"`
		LastOffset float64 `json:"lastOffset"`
		PartCount  float64 `json:"partCount"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &r); err != nil {
		t.Fatalf("parse events response: %v (%s)", err, w.Body.String())
	}
	if !r.Success || r.PartCount != float64(partCount) || r.LastOffset != float64(lastOffset) {
		t.Fatalf("events response = %+v, want partCount=%d lastOffset=%d", r, partCount, lastOffset)
	}
}

func TestSessionEventsChunkedIngest(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken})
	h := srv.Routes()

	const sid = "ev-live-1"
	delta0 := `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"chunk-zero"}]}}` + "\n"
	delta1 := `{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"chunk-one"}]}}` + "\n"
	startedAt := time.Now().UTC().Add(-5 * time.Minute).Format(time.RFC3339)

	// seq == 0 with initial fields creates the session (active) and writes
	// the immutable numbered part sessions/ev-live-1/parts/part-000000000000.jsonl.gz.
	w := postEventsJSON(t, h, eventsToken, sid, map[string]any{"seq": 0, "delta": delta0, "turns": 1,
		"session_name": "ev review", "session_kind": "review", "repo": "wrossmorrow/k8s-agents",
		"pr_number": 99, "provider": "gateway", "model": "Qwen/Qwen3.8-27B", "started_at": startedAt})
	expectEventsOK(t, w, 1, 0)
	gz, err := store.Get(context.Background(), sessions.PartKey(sid, 0))
	if err != nil {
		t.Fatalf("part-000000000000 must exist after seq=0: %v", err)
	}
	raw, err := sessions.GunzipBytes(gz, 32<<20)
	if err != nil || string(raw) != delta0 {
		t.Fatalf("part-0 content mismatch: %q (err %v)", raw, err)
	}
	_, detail := getSessionJSON(t, h, "/api/sessions/"+sid)
	if detail["status"] != "active" || detail["session_name"] != "ev review" || detail["repo"] != "wrossmorrow/k8s-agents" {
		t.Fatalf("seq=0 detail: %v", detail)
	}

	// A later seq appends a part; the transcript read path (no
	// compacted.jsonl.gz) stitches parts in seq order.
	w = postEventsJSON(t, h, eventsToken, sid, map[string]any{"seq": 1, "delta": delta1, "turns": 2})
	expectEventsOK(t, w, 2, 1)
	if _, err := store.Get(context.Background(), sessions.CompactedKey(sid)); err != sessions.ErrNotFound {
		t.Fatalf("compacted.jsonl.gz must be absent (parts fallback), err = %v", err)
	}
	msgs := getTranscriptMessages(t, h, "/api/sessions/"+sid+"/transcript")
	if len(msgs) != 2 {
		t.Fatalf("messages len = %d, want 2 (%v)", len(msgs), msgs)
	}
	first, _ := json.Marshal(msgs[0])
	second, _ := json.Marshal(msgs[1])
	if !strings.Contains(string(first), "chunk-zero") || !strings.Contains(string(second), "chunk-one") {
		t.Fatalf("transcript not in seq order: first=%s second=%s", first, second)
	}
	_, detail = getSessionJSON(t, h, "/api/sessions/"+sid)
	if detail["turns"] != float64(2) {
		t.Fatalf("turns = %v, want 2", detail["turns"])
	}

	// Replaying the same seq (also via the offset alias) is idempotent: 200
	// with LastOffset/PartCount unchanged.
	w = postEventsJSON(t, h, eventsToken, sid, map[string]any{"seq": 1, "delta": delta1})
	expectEventsOK(t, w, 2, 1)
	w = postEventsJSON(t, h, eventsToken, sid, map[string]any{"offset": 1, "delta": delta1})
	expectEventsOK(t, w, 2, 1)

	// An out-of-order lower seq does not regress LastOffset/PartCount.
	w = postEventsJSON(t, h, eventsToken, sid, map[string]any{"seq": 0, "delta": delta0})
	expectEventsOK(t, w, 2, 1)

	// A non-zero resource_summary persists; an all-zero one preserves the
	// prior roll-up.
	w = postEventsJSON(t, h, eventsToken, sid, map[string]any{"seq": 2,
		"resource_summary": map[string]any{"cpu_sec": 12.5, "peak_mem_bytes": 1048576}})
	expectEventsOK(t, w, 3, 2)
	w = postEventsJSON(t, h, eventsToken, sid, map[string]any{"seq": 3, "resource_summary": map[string]any{}})
	expectEventsOK(t, w, 4, 3)
	_, detail = getSessionJSON(t, h, "/api/sessions/"+sid)
	rsBody, _ := json.Marshal(detail["resource_summary"])
	if !strings.Contains(string(rsBody), "12.5") {
		t.Fatalf("resource_summary not preserved: %s", rsBody)
	}

	// A final status="closed" archive (unchanged path) writes
	// compacted.jsonl.gz, which the transcript read path prefers over parts.
	finalJSONL := `{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"final compacted"}]}}` + "\n"
	w = httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, eventsToken, archiveMeta(sid, "closed"), finalJSONL))
	expectStatus(t, w, http.StatusOK, "closed archive")
	if _, err := store.Get(context.Background(), sessions.CompactedKey(sid)); err != nil {
		t.Fatalf("closed archive must write compacted.jsonl.gz: %v", err)
	}
	msgs = getTranscriptMessages(t, h, "/api/sessions/"+sid+"/transcript")
	msgsJSON, _ := json.Marshal(msgs)
	if !strings.Contains(string(msgsJSON), "final compacted") || strings.Contains(string(msgsJSON), "chunk-zero") {
		t.Fatalf("compacted.jsonl.gz must win over parts: %s", msgsJSON)
	}

	// A chunk after a closed session is rejected 409.
	w = postEventsJSON(t, h, eventsToken, sid, map[string]any{"seq": 4, "delta": delta1})
	expectStatus(t, w, http.StatusConflict, "chunk after close")

	// Auth + validation.
	expectStatus(t, postEventsJSON(t, h, "wrong-token", "ev-live-2", map[string]any{"seq": 0}), http.StatusUnauthorized, "wrong token")
	expectStatus(t, postEventsJSON(t, h, "", "ev-live-2", map[string]any{"seq": 0}), http.StatusUnauthorized, "missing token")
	hNoSink := hub.NewServer(hub.Config{Store: store}).Routes()
	expectStatus(t, postEventsJSON(t, hNoSink, eventsToken, "ev-live-2", map[string]any{"seq": 0}), http.StatusServiceUnavailable, "empty SESSION_SINK_TOKEN")
	expectStatus(t, postEventsJSON(t, h, eventsToken, "not-valid.id!", map[string]any{"seq": 0}), http.StatusBadRequest, "malformed id")
	expectStatus(t, postEventsJSON(t, h, eventsToken, "ev-live-2", map[string]any{"seq": -1}), http.StatusBadRequest, "negative seq")
}

func TestSessionEventsPreservesPausedAndNeedsAttention(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken})
	h := srv.Routes()

	delta := `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"late chunk"}]}}` + "\n"

	// storedMeta reads the raw stored record; the detail endpoint derives a
	// display status (active + not running -> paused), so assert on storage.
	storedMeta := func(sid string) sessions.Metadata {
		b, err := store.Get(context.Background(), sessions.MetadataKey(sid))
		if err != nil {
			t.Fatalf("%s: read stored metadata: %v", sid, err)
		}
		var meta sessions.Metadata
		if err := json.Unmarshal(b, &meta); err != nil {
			t.Fatalf("%s: parse stored metadata: %v", sid, err)
		}
		return meta
	}

	for _, tc := range []struct {
		sid    string
		status sessions.Status
	}{
		{"ev-paused-1", sessions.StatusPaused},
		{"ev-attention-1", sessions.StatusNeedsAttention},
	} {
		seedSessionMeta(t, store, sessions.Metadata{
			SessionID:   tc.sid,
			SessionKind: sessions.KindInteractive,
			Status:      tc.status,
		})

		// An active chunk still appends (parts/stats advance)...
		w := postEventsJSON(t, h, eventsToken, tc.sid, map[string]any{"seq": 1, "delta": delta, "turns": 1})
		expectEventsOK(t, w, 1, 1)

		// ...but must not resurrect a hub-owned paused / needs-attention
		// session back to active (mirror mergeHubMetadata).
		meta := storedMeta(tc.sid)
		if meta.Status != tc.status {
			t.Fatalf("%s: status = %q, want %q preserved", tc.sid, meta.Status, tc.status)
		}
		if meta.Turns != 1 {
			t.Fatalf("%s: turns = %d, want 1", tc.sid, meta.Turns)
		}

		// A replay of the same seq also preserves the status.
		w = postEventsJSON(t, h, eventsToken, tc.sid, map[string]any{"seq": 1, "delta": delta})
		expectEventsOK(t, w, 1, 1)
		if got := storedMeta(tc.sid).Status; got != tc.status {
			t.Fatalf("%s: replayed status = %q, want %q preserved", tc.sid, got, tc.status)
		}
	}

	// A session with an empty status is still forced to active, and an
	// already-active session stays active.
	seedSessionMeta(t, store, sessions.Metadata{SessionID: "ev-empty-status", SessionKind: sessions.KindInteractive})
	w := postEventsJSON(t, h, eventsToken, "ev-empty-status", map[string]any{"seq": 1, "delta": delta})
	expectEventsOK(t, w, 1, 1)
	if got := storedMeta("ev-empty-status").Status; got != sessions.StatusActive {
		t.Fatalf("empty-status chunk: status = %q, want active", got)
	}
}

func TestSessionEventsMultipartGzipDelta(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken})
	h := srv.Routes()

	const sid = "ev-gz-1"
	delta := `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"gz chunk"}]}}` + "\n"
	gz, err := sessions.GzipBytes([]byte(delta))
	if err != nil {
		t.Fatal(err)
	}

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	metaHeader := make(textproto.MIMEHeader)
	metaHeader.Set("Content-Disposition", `form-data; name="metadata"; filename="meta.json"`)
	metaHeader.Set("Content-Type", "application/json")
	metaPart, err := mw.CreatePart(metaHeader)
	if err != nil {
		t.Fatal(err)
	}
	metaJSON, _ := json.Marshal(map[string]any{
		"seq": 0, "session_name": "gz chunked", "session_kind": "review", "repo": "wrossmorrow/k8s-agents",
	})
	if _, err := metaPart.Write(metaJSON); err != nil {
		t.Fatal(err)
	}
	deltaHeader := make(textproto.MIMEHeader)
	deltaHeader.Set("Content-Disposition", `form-data; name="delta"; filename="delta.jsonl.gz"`)
	deltaHeader.Set("Content-Type", "application/gzip")
	deltaPart, err := mw.CreatePart(deltaHeader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := deltaPart.Write(gz); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/internal/sessions/"+sid+"/events", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+eventsToken)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	expectEventsOK(t, w, 1, 0)
	msgs := getTranscriptMessages(t, h, "/api/sessions/"+sid+"/transcript")
	if len(msgs) != 1 {
		t.Fatalf("messages len = %d, want 1 (%v)", len(msgs), msgs)
	}
	m, _ := json.Marshal(msgs[0])
	if !strings.Contains(string(m), "gz chunk") {
		t.Fatalf("gzipped delta not ingested: %s", m)
	}
}
