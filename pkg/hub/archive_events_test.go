package hub_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const eventsToken = "events-sink-token"

// postEvents posts a JSON events chunk to POST /internal/sessions/{id}/events.
func postEvents(t *testing.T, h http.Handler, token, sessionID string, payload map[string]any) *httptest.ResponseRecorder {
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

// expectNext asserts a 200 whose next_offset matches.
func expectNext(t *testing.T, w *httptest.ResponseRecorder, want int64) {
	t.Helper()
	expectStatus(t, w, http.StatusOK, "events chunk")
	var r struct {
		NextOffset int64 `json:"next_offset"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &r); err != nil {
		t.Fatalf("parse events response: %v (%s)", err, w.Body.String())
	}
	if r.NextOffset != want {
		t.Fatalf("next_offset = %d, want %d (%s)", r.NextOffset, want, w.Body.String())
	}
}

func seedEventsSession(t *testing.T, store *sessions.DirStore, sid string, status sessions.Status) {
	t.Helper()
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   sid,
		SessionName: "ci session",
		SessionKind: sessions.KindReview,
		Status:      status,
		Repo:        "wrossmorrow/k8s-agents",
		StartedAt:   time.Now().UTC().Add(-5 * time.Minute).Format(time.RFC3339),
		UpdatedAt:   time.Now().UTC().Format(time.RFC3339),
	})
}

func storedMeta(t *testing.T, store sessions.Store, sid string) sessions.Metadata {
	t.Helper()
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

func eventsLine(text string) string {
	return `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"` + text + `"}]}}` + "\n"
}

// toolResultLine wraps text into a toolResult transcript record — the shape
// real egress denials arrive in; egressdetect binds detection to these
// (issue #571), so denial fixtures must use this shape, not eventsLine.
func toolResultLine(text string) string {
	return `{"type":"message","message":{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"` + text + `"}]}}` + "\n"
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
	seedEventsSession(t, store, sid, sessions.StatusActive)

	chunk0 := eventsLine("chunk-zero")
	chunk1 := eventsLine("chunk-one")

	// The endpoint never creates records: unknown id is 404.
	w := postEvents(t, h, eventsToken, "ev-unknown", map[string]any{"offset": 0, "chunk": chunk0})
	expectStatus(t, w, http.StatusNotFound, "unknown session")

	// First chunk appends part-000000000000; LastOffset is the uncompressed
	// byte length.
	w = postEvents(t, h, eventsToken, sid, map[string]any{"offset": 0, "chunk": chunk0, "turns": 1})
	expectNext(t, w, int64(len(chunk0)))
	gz, err := store.Get(context.Background(), sessions.PartKey(sid, 0))
	if err != nil {
		t.Fatalf("part-000000000000 must exist after first chunk: %v", err)
	}
	raw, err := sessions.GunzipBytes(gz, 32<<20)
	if err != nil || string(raw) != chunk0 {
		t.Fatalf("part-0 content mismatch: %q (err %v)", raw, err)
	}
	meta := storedMeta(t, store, sid)
	if meta.LastOffset != int64(len(chunk0)) || meta.PartCount != 1 {
		t.Fatalf("metadata after first chunk: %+v", meta)
	}
	if meta.Status != sessions.StatusActive {
		t.Fatalf("status = %q, want active (never changed by /events)", meta.Status)
	}

	// A later chunk appends the next sequential part; the transcript read
	// path stitches parts in key order (no compacted.jsonl.gz present).
	w = postEvents(t, h, eventsToken, sid, map[string]any{"offset": int64(len(chunk0)), "chunk": chunk1, "turns": 2})
	expectNext(t, w, int64(len(chunk0)+len(chunk1)))
	if _, err := store.Get(context.Background(), sessions.CompactedKey(sid)); err != sessions.ErrNotFound {
		t.Fatalf("compacted.jsonl.gz must be absent (parts fallback), err = %v", err)
	}
	if _, err := store.Get(context.Background(), sessions.PartKey(sid, 1)); err != nil {
		t.Fatalf("part-000000000001 must exist after second chunk: %v", err)
	}
	msgs := getTranscriptMessages(t, h, "/api/sessions/"+sid+"/transcript")
	if len(msgs) != 2 {
		t.Fatalf("messages len = %d, want 2 (%v)", len(msgs), msgs)
	}
	first, _ := json.Marshal(msgs[0])
	second, _ := json.Marshal(msgs[1])
	if !strings.Contains(string(first), "chunk-zero") || !strings.Contains(string(second), "chunk-one") {
		t.Fatalf("transcript not in part order: first=%s second=%s", first, second)
	}
	if got := storedMeta(t, store, sid).Turns; got != 2 {
		t.Fatalf("turns = %d, want 2", got)
	}

	// A gzipped request body (Content-Encoding: gzip) is accepted.
	body, err := json.Marshal(map[string]any{"offset": int64(len(chunk0) + len(chunk1)), "chunk": eventsLine("gz chunk")})
	if err != nil {
		t.Fatal(err)
	}
	var gzBody bytes.Buffer
	zw := gzip.NewWriter(&gzBody)
	if _, err := zw.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/internal/sessions/"+sid+"/events", &gzBody)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Authorization", "Bearer "+eventsToken)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	expectNext(t, w, int64(len(chunk0)+len(chunk1)+len(eventsLine("gz chunk"))))
}

func TestSessionEventsReplayGapTickAndClosed(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken})
	h := srv.Routes()

	const sid = "ev-replay-1"
	seedEventsSession(t, store, sid, sessions.StatusActive)

	chunk := eventsLine("replay chunk")
	w := postEvents(t, h, eventsToken, sid, map[string]any{"offset": 0, "chunk": chunk, "turns": 5,
		"resource_summary": map[string]any{"cpu_sec": 12.5, "peak_mem_bytes": 1048576}})
	expectNext(t, w, int64(len(chunk)))
	meta := storedMeta(t, store, sid)
	partCount := meta.PartCount
	lastOffset := meta.LastOffset

	// Replay (offset < LastOffset) with a chunk: 200, no part write,
	// LastOffset/PartCount unchanged, forward-only metadata bumps honored.
	w = postEvents(t, h, eventsToken, sid, map[string]any{"offset": 0, "chunk": chunk, "turns": 3,
		"resource_summary": map[string]any{}})
	expectNext(t, w, lastOffset)
	meta = storedMeta(t, store, sid)
	if meta.LastOffset != lastOffset || meta.PartCount != partCount {
		t.Fatalf("replay changed stream position: %+v", meta)
	}
	if meta.Turns != 5 {
		t.Fatalf("replay turns = %d, want 5 (forward-only)", meta.Turns)
	}
	if meta.ResourceSummary == nil || meta.ResourceSummary.CPUSec != 12.5 {
		t.Fatalf("replay wiped resource_summary: %+v", meta.ResourceSummary)
	}

	// Exact replay of the last chunk is also a no-op 200.
	w = postEvents(t, h, eventsToken, sid, map[string]any{"offset": lastOffset - int64(len(chunk)), "chunk": chunk})
	expectNext(t, w, lastOffset)

	// Gap (offset > LastOffset) is 409 with expected_offset.
	w = postEvents(t, h, eventsToken, sid, map[string]any{"offset": lastOffset + 100, "chunk": chunk})
	expectStatus(t, w, http.StatusConflict, "gap chunk")
	var gapBody struct {
		ExpectedOffset int64 `json:"expected_offset"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &gapBody); err != nil {
		t.Fatalf("parse 409 body: %v (%s)", err, w.Body.String())
	}
	if gapBody.ExpectedOffset != lastOffset {
		t.Fatalf("expected_offset = %d, want %d (%s)", gapBody.ExpectedOffset, lastOffset, w.Body.String())
	}

	// Empty-chunk metadata tick: 200, updated_at refreshed, forward-only
	// turns bump applied, all-zero roll-up never wipes the existing one.
	// A fresh server over the same store re-reads the re-seeded metadata
	// (the state index of h is already hydrated).
	stale := time.Now().UTC().Add(-1 * time.Hour).Format(time.RFC3339)
	tickMeta := storedMeta(t, store, sid)
	tickMeta.UpdatedAt = stale
	seedSessionMeta(t, store, tickMeta)
	hTick := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken}).Routes()
	w = postEvents(t, hTick, eventsToken, sid, map[string]any{"offset": lastOffset, "turns": 7,
		"resource_summary": map[string]any{}})
	expectNext(t, w, lastOffset)
	meta = storedMeta(t, store, sid)
	if meta.UpdatedAt == stale {
		t.Fatalf("tick did not refresh updated_at")
	}
	if meta.Turns != 7 {
		t.Fatalf("tick turns = %d, want 7", meta.Turns)
	}
	if meta.ResourceSummary == nil || meta.ResourceSummary.CPUSec != 12.5 {
		t.Fatalf("tick wiped resource_summary: %+v", meta.ResourceSummary)
	}

	// Closed session: idempotent 200 no-op, never reopened, no part writes.
	// (Fresh server so the re-seeded closed status is observed.)
	closedMeta := storedMeta(t, store, sid)
	closedMeta.Status = sessions.StatusClosed
	seedSessionMeta(t, store, closedMeta)
	hClosed := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken}).Routes()
	w = postEvents(t, hClosed, eventsToken, sid, map[string]any{"offset": lastOffset, "chunk": eventsLine("late chunk"), "turns": 99})
	expectNext(t, w, lastOffset)
	meta = storedMeta(t, store, sid)
	if meta.Status != sessions.StatusClosed || meta.Turns != 7 || meta.PartCount != partCount {
		t.Fatalf("closed session mutated: %+v", meta)
	}
}

func TestSessionEventsValidationAndCaps(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken})
	h := srv.Routes()

	// Auth + validation.
	const sid = "ev-auth-1"
	seedEventsSession(t, store, sid, sessions.StatusActive)
	expectStatus(t, postEvents(t, h, "wrong-token", sid, map[string]any{"offset": 0}), http.StatusUnauthorized, "wrong token")
	expectStatus(t, postEvents(t, h, "", sid, map[string]any{"offset": 0}), http.StatusUnauthorized, "missing token")
	hNoSink := hub.NewServer(hub.Config{Store: store}).Routes()
	expectStatus(t, postEvents(t, hNoSink, eventsToken, sid, map[string]any{"offset": 0}), http.StatusServiceUnavailable, "empty SESSION_SINK_TOKEN")
	expectStatus(t, postEvents(t, h, eventsToken, "not-valid.id!", map[string]any{"offset": 0}), http.StatusBadRequest, "malformed id")

	// Malformed JSONL line -> 400.
	w := postEvents(t, h, eventsToken, sid, map[string]any{"offset": 0, "chunk": "{\"type\":\"message\"}\nnot json\n"})
	expectStatus(t, w, http.StatusBadRequest, "malformed JSONL")

	// Cumulative overflow -> 413 at the configured cap (small cap in test).
	store2, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv2 := hub.NewServer(hub.Config{Store: store2, ArchiveSinkToken: eventsToken, EventsMaxTranscriptBytes: 20})
	h2 := srv2.Routes()
	const sid2 = "ev-cap-1"
	seedEventsSession(t, store2, sid2, sessions.StatusActive)
	// Cumulative cap 20 bytes: two 7-byte JSONL chunks fit (7, 14), the
	// third (21) trips 413 without mutating the stream position.
	w = postEvents(t, h2, eventsToken, sid2, map[string]any{"offset": 0, "chunk": `{"x":1}`})
	expectNext(t, w, 7)
	w = postEvents(t, h2, eventsToken, sid2, map[string]any{"offset": 7, "chunk": `{"y":1}`})
	expectNext(t, w, 14)
	w = postEvents(t, h2, eventsToken, sid2, map[string]any{"offset": 14, "chunk": `{"z":1}`})
	expectStatus(t, w, http.StatusRequestEntityTooLarge, "cumulative overflow")
	meta := storedMeta(t, store2, sid2)
	if meta.LastOffset != 14 || meta.PartCount != 2 {
		t.Fatalf("413 must not mutate stream position: %+v", meta)
	}
}

// TestActiveArchiveResyncPartStream covers the /internal/archive active-update
// resync consistency with the /events offset stream: an active upload with a
// transcript resets the part stream (part-0 = full snapshot, stale parts and
// stale compacted.jsonl.gz deleted, LastOffset = uncompressed length), a
// subsequent /events chunk appends without duplication, and an active upload
// without a transcript preserves LastOffset/PartCount.
func TestActiveArchiveResyncPartStream(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken})
	h := srv.Routes()

	const sid = "ar-resync-1"
	ctx := context.Background()

	// 1. Active archive with transcript V1: part-0 full snapshot, no
	// compacted key, LastOffset = uncompressed length, PartCount = 1.
	v1 := eventsLine("snapshot v1") + eventsLine("snapshot v1b")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, eventsToken, archiveMeta(sid, "active"), v1))
	expectStatus(t, w, http.StatusOK, "active archive v1")
	if _, err := store.Get(ctx, sessions.CompactedKey(sid)); err != sessions.ErrNotFound {
		t.Fatalf("active resync must not write compacted.jsonl.gz, err = %v", err)
	}
	meta := storedMeta(t, store, sid)
	if meta.LastOffset != int64(len(v1)) || meta.PartCount != 1 {
		t.Fatalf("after v1 resync: last_offset=%d part_count=%d, want %d/1", meta.LastOffset, meta.PartCount, len(v1))
	}
	if _, err := store.Get(ctx, sessions.PartKey(sid, 0)); err != nil {
		t.Fatalf("part-0 snapshot must exist: %v", err)
	}

	// 2. A /events chunk after resync appends part-1 at that offset.
	v2 := eventsLine("delta v2")
	w = postEvents(t, h, eventsToken, sid, map[string]any{"offset": int64(len(v1)), "chunk": v2})
	expectNext(t, w, int64(len(v1)+len(v2)))
	if _, err := store.Get(ctx, sessions.PartKey(sid, 1)); err != nil {
		t.Fatalf("part-1 must exist after /events append: %v", err)
	}

	// 3. Seed a stale compacted.jsonl.gz, then resync with V3: the stale
	// compacted and stale parts (part-1) must be deleted, part-0 replaced.
	staleGz, err := sessions.GzipBytes([]byte("stale pre-resync content\n"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, sessions.CompactedKey(sid), staleGz, sessions.PartContentType); err != nil {
		t.Fatal(err)
	}
	v3 := eventsLine("snapshot v3")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, eventsToken, archiveMeta(sid, "active"), v3))
	expectStatus(t, w, http.StatusOK, "active archive v3")
	if _, err := store.Get(ctx, sessions.CompactedKey(sid)); err != sessions.ErrNotFound {
		t.Fatalf("stale compacted.jsonl.gz must be deleted by resync, err = %v", err)
	}
	if _, err := store.Get(ctx, sessions.PartKey(sid, 1)); err != sessions.ErrNotFound {
		t.Fatalf("stale part-1 must be deleted by resync, err = %v", err)
	}
	meta = storedMeta(t, store, sid)
	if meta.LastOffset != int64(len(v3)) || meta.PartCount != 1 {
		t.Fatalf("after v3 resync: last_offset=%d part_count=%d, want %d/1", meta.LastOffset, meta.PartCount, len(v3))
	}
	// Reads show exactly the snapshot: no duplication of v1/v2 content.
	raw, err := sessions.ReadRawJSONL(ctx, store, sid)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != v3 {
		t.Fatalf("transcript after resync = %q, want exactly %q", raw, v3)
	}

	// 4. A subsequent /events chunk at the new offset appends part-1 again;
	// the transcript shows snapshot + delta with no duplication.
	w = postEvents(t, h, eventsToken, sid, map[string]any{"offset": int64(len(v3)), "chunk": eventsLine("delta after v3")})
	expectNext(t, w, int64(len(v3)+len(eventsLine("delta after v3"))))
	raw, err = sessions.ReadRawJSONL(ctx, store, sid)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != v3+eventsLine("delta after v3") {
		t.Fatalf("transcript after append = %q, want snapshot+delta", raw)
	}
	if n := strings.Count(string(raw), "snapshot v3"); n != 1 {
		t.Fatalf("resync content duplicated %d times", n)
	}

	// 5. An active upload without a transcript part preserves
	// LastOffset/PartCount instead of resetting them.
	before := storedMeta(t, store, sid)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, eventsToken, archiveMeta(sid, "active"), ""))
	expectStatus(t, w, http.StatusOK, "active archive without transcript")
	after := storedMeta(t, store, sid)
	if after.LastOffset != before.LastOffset || after.PartCount != before.PartCount {
		t.Fatalf("active upload without transcript reset stream: before %+v, after %+v", before, after)
	}

	// 6. The final closed update (unchanged path) writes compacted.jsonl.gz,
	// which the transcript read path prefers over parts.
	final := eventsLine("final compacted")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, eventsToken, archiveMeta(sid, "closed"), final))
	expectStatus(t, w, http.StatusOK, "closed archive")
	if _, err := store.Get(ctx, sessions.CompactedKey(sid)); err != nil {
		t.Fatalf("closed archive must write compacted.jsonl.gz: %v", err)
	}
	msgs := getTranscriptMessages(t, h, "/api/sessions/"+sid+"/transcript")
	msgsJSON, _ := json.Marshal(msgs)
	if !strings.Contains(string(msgsJSON), "final compacted") || strings.Contains(string(msgsJSON), "snapshot v3") {
		t.Fatalf("compacted.jsonl.gz must win over parts on close: %s", msgsJSON)
	}
}
