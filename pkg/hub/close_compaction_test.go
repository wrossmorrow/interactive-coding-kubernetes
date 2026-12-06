package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// countStoredParts returns the number of parts/part-*.jsonl.gz objects on
// disk for sessionID plus the compacted.jsonl.gz presence flag.
func countStoredParts(t *testing.T, store sessions.Store, sid string) (int, bool) {
	t.Helper()
	keys, err := store.List(context.Background(), sessions.PartsPrefix(sid))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, k := range keys {
		if _, ok := sessions.ParsePartOffset(k); ok {
			n++
		}
	}
	_, cerr := store.Get(context.Background(), sessions.CompactedKey(sid))
	if cerr != nil && cerr != sessions.ErrNotFound {
		t.Fatal(cerr)
	}
	return n, cerr == nil
}

func readClosedReport(t *testing.T, store sessions.Store, sid string) sessions.ClosedReport {
	t.Helper()
	b, err := store.Get(context.Background(), sessions.ClosedKey(sid))
	if err != nil {
		t.Fatalf("read _closed report: %v", err)
	}
	var rep sessions.ClosedReport
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatalf("parse _closed report: %v", err)
	}
	return rep
}

// TestClosedArchiveCompactsPartStream covers issue #283 lifecycle: a closed
// /internal/archive update settles the session to exactly one transcript
// object (compacted.jsonl.gz) and ClosedReport.PartCount matches what is
// retained on disk, both when the close carries a transcript part and when it
// does not (the part stream is composed and the parts deleted).
func TestClosedArchiveCompactsPartStream(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Case A: closed update WITH a transcript part: compacted.jsonl.gz is
	// written and the shadowed /events parts are deleted.
	storeA, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srvA := hub.NewServer(hub.Config{Store: storeA, ArchiveSinkToken: eventsToken})
	hA := srvA.Routes()
	const sidA = "close-compact-a"
	seedEventsSession(t, storeA, sidA, sessions.StatusActive)
	c0 := eventsLine("ci chunk zero")
	c1 := eventsLine("ci chunk one")
	expectNext(t, postEvents(t, hA, eventsToken, sidA, map[string]any{"offset": 0, "chunk": c0}), int64(len(c0)))
	expectNext(t, postEvents(t, hA, eventsToken, sidA, map[string]any{"offset": int64(len(c0)), "chunk": c1}), int64(len(c0)+len(c1)))
	if n, _ := countStoredParts(t, storeA, sidA); n != 2 {
		t.Fatalf("pre-close part count = %d, want 2", n)
	}
	final := eventsLine("final full transcript")
	w := httptest.NewRecorder()
	hA.ServeHTTP(w, buildArchiveMultipart(t, eventsToken, archiveMeta(sidA, "closed"), final))
	expectStatus(t, w, http.StatusOK, "closed archive with transcript")
	if _, hasCompacted := countStoredParts(t, storeA, sidA); !hasCompacted {
		t.Fatal("compacted.jsonl.gz must exist after close")
	}
	if n, _ := countStoredParts(t, storeA, sidA); n != 0 {
		t.Fatalf("shadowed parts must be deleted after close, %d remain", n)
	}
	if meta := storedMeta(t, storeA, sidA); meta.PartCount != 1 {
		t.Fatalf("closed metadata PartCount = %d, want 1", meta.PartCount)
	}
	if rep := readClosedReport(t, storeA, sidA); rep.PartCount != 1 {
		t.Fatalf("ClosedReport.PartCount = %d, want 1 (one retained transcript object)", rep.PartCount)
	}
	raw, err := sessions.ReadRawJSONL(ctx, storeA, sidA)
	if err != nil || string(raw) != final {
		t.Fatalf("transcript after close = %q (err %v), want %q", raw, err, final)
	}

	// Case B: closed update WITHOUT a transcript part: the existing part
	// stream is composed into compacted.jsonl.gz once and the parts deleted,
	// so the O(N)-GET read path does not persist after close.
	storeB, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srvB := hub.NewServer(hub.Config{Store: storeB, ArchiveSinkToken: eventsToken})
	hB := srvB.Routes()
	const sidB = "close-compact-b"
	seedEventsSession(t, storeB, sidB, sessions.StatusActive)
	expectNext(t, postEvents(t, hB, eventsToken, sidB, map[string]any{"offset": 0, "chunk": c0}), int64(len(c0)))
	expectNext(t, postEvents(t, hB, eventsToken, sidB, map[string]any{"offset": int64(len(c0)), "chunk": c1}), int64(len(c0)+len(c1)))
	w = httptest.NewRecorder()
	hB.ServeHTTP(w, buildArchiveMultipart(t, eventsToken, archiveMeta(sidB, "closed"), ""))
	expectStatus(t, w, http.StatusOK, "closed archive without transcript")
	if _, hasCompacted := countStoredParts(t, storeB, sidB); !hasCompacted {
		t.Fatal("closed update without transcript must compose compacted.jsonl.gz from parts")
	}
	if n, _ := countStoredParts(t, storeB, sidB); n != 0 {
		t.Fatalf("parts must be deleted after close-time compaction, %d remain", n)
	}
	if meta := storedMeta(t, storeB, sidB); meta.PartCount != 1 {
		t.Fatalf("closed metadata PartCount = %d, want 1", meta.PartCount)
	}
	if rep := readClosedReport(t, storeB, sidB); rep.PartCount != 1 {
		t.Fatalf("ClosedReport.PartCount = %d, want 1", rep.PartCount)
	}
	raw, err = sessions.ReadRawJSONL(ctx, storeB, sidB)
	if err != nil || string(raw) != c0+c1 {
		t.Fatalf("compacted transcript = %q (err %v), want %q", raw, err, c0+c1)
	}

	// Case C: a closed update without a transcript part and without any parts
	// leaves nothing to compact (PartCount stays 0, no compacted object).
	storeC, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srvC := hub.NewServer(hub.Config{Store: storeC, ArchiveSinkToken: eventsToken})
	hC := srvC.Routes()
	const sidC = "close-compact-c"
	seedEventsSession(t, storeC, sidC, sessions.StatusActive)
	w = httptest.NewRecorder()
	hC.ServeHTTP(w, buildArchiveMultipart(t, eventsToken, archiveMeta(sidC, "closed"), ""))
	expectStatus(t, w, http.StatusOK, "closed archive with no parts")
	if n, hasCompacted := countStoredParts(t, storeC, sidC); n != 0 || hasCompacted {
		t.Fatalf("no parts and no compacted object expected: parts=%d compacted=%v", n, hasCompacted)
	}
	if rep := readClosedReport(t, storeC, sidC); rep.PartCount != 0 {
		t.Fatalf("ClosedReport.PartCount = %d, want 0 (nothing retained)", rep.PartCount)
	}
	if !strings.Contains(w.Body.String(), `"success":true`) {
		t.Fatalf("close response: %s", w.Body.String())
	}
}

// TestSessionEventsActiveCompaction covers issue #283 active-session
// bounding: once the part count reaches Config.EventsCompactPartEvery, the
// hub composes the parts into one base part and deletes the consumed ones,
// preserving LastOffset so a subsequent /events chunk at the recorded offset
// appends with no duplication and no gap.
func TestSessionEventsActiveCompaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken, EventsCompactPartEvery: 3})
	h := srv.Routes()

	const sid = "ev-active-compact"
	seedEventsSession(t, store, sid, sessions.StatusActive)

	chunks := []string{eventsLine("alpha"), eventsLine("beta"), eventsLine("gamma"), eventsLine("delta")}
	var stream string
	for i, c := range chunks {
		w := postEvents(t, h, eventsToken, sid, map[string]any{"offset": int64(len(stream)), "chunk": c})
		expectNext(t, w, int64(len(stream)+len(c)))
		stream += c
		if i == 2 {
			// Third append hit the every=3 threshold: parts 0..2 composed
			// into base part-3 and consumed parts deleted; PartCount resumes
			// from the base key.
			meta := storedMeta(t, store, sid)
			if meta.LastOffset != int64(len(stream)) {
				t.Fatalf("compaction changed LastOffset: %d, want %d", meta.LastOffset, len(stream))
			}
			if meta.PartCount != 4 {
				t.Fatalf("PartCount after compaction = %d, want 4 (base part-3)", meta.PartCount)
			}
			if n, _ := countStoredParts(t, store, sid); n != 1 {
				t.Fatalf("parts on disk after compaction = %d, want 1 (the base)", n)
			}
			if _, err := store.Get(ctx, sessions.PartKey(sid, 3)); err != nil {
				t.Fatalf("base part-3 missing: %v", err)
			}
		}
	}

	meta := storedMeta(t, store, sid)
	if meta.LastOffset != int64(len(stream)) || meta.PartCount != 5 {
		t.Fatalf("final stream position: %+v (want last_offset=%d part_count=5)", meta, len(stream))
	}
	if n, _ := countStoredParts(t, store, sid); n != 2 {
		t.Fatalf("parts on disk = %d, want 2 (base + delta)", n)
	}
	// A further chunk at the recorded offset is accepted (no gap) and the
	// stitched transcript has every chunk exactly once (no duplication).
	w := postEvents(t, h, eventsToken, sid, map[string]any{"offset": meta.LastOffset, "chunk": eventsLine("epsilon")})
	expectNext(t, w, int64(len(stream)+len(eventsLine("epsilon"))))
	raw, err := sessions.ReadRawJSONL(ctx, store, sid)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != stream+eventsLine("epsilon") {
		t.Fatalf("transcript after active compaction = %q, want %q", raw, stream+eventsLine("epsilon"))
	}
	for i, c := range chunks {
		if n := strings.Count(string(raw), c); n != 1 {
			t.Fatalf("chunk %d duplicated %d times after compaction", i, n)
		}
	}
}
