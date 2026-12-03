package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func decodeMetricsLines(t *testing.T, store Store, sessionID string) []ResourceSample {
	t.Helper()
	raw, err := ReadMetrics(context.Background(), store, sessionID)
	if err != nil {
		t.Fatalf("ReadMetrics: %v", err)
	}
	if len(raw) == 0 {
		t.Fatalf("expected metrics lines for %s, got none", sessionID)
	}
	return raw
}

func TestSummarizeResourceSamples(t *testing.T) {
	if got := SummarizeResourceSamples(nil); got != nil {
		t.Fatalf("nil input: got %+v, want nil", got)
	}
	if got := SummarizeResourceSamples([]ResourceSample{}); got != nil {
		t.Fatalf("empty input: got %+v, want nil", got)
	}
	// Cumulative monotonic counters; peaks use max(mem_bytes, mem_peak).
	samples := []ResourceSample{
		{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_000_000, ThrottledUsec: 250_000, MemBytes: 100, MemPeak: 200, DiskUsed: 10, Pids: 2, Threads: 3},
		{TS: "2026-05-06T12:00:02Z", CPUUsec: 2_000_000, ThrottledUsec: 500_000, MemBytes: 800, MemPeak: 900, DiskUsed: 20, Pids: 4, Threads: 5},
		{TS: "2026-05-06T12:00:03Z", CPUUsec: 3_000_000, ThrottledUsec: 1_000_000, MemBytes: 300, DiskUsed: 900, Pids: 6, Threads: 7},
	}
	got := SummarizeResourceSamples(samples)
	if got == nil {
		t.Fatal("expected summary, got nil")
	}
	if got.CPUSec != 3.0 {
		t.Fatalf("CPUSec = %v, want 3.0 (delta-folded cumulative)", got.CPUSec)
	}
	if got.ThrottledSec != 1.0 {
		t.Fatalf("ThrottledSec = %v, want 1.0 (delta-folded cumulative)", got.ThrottledSec)
	}
	// mem_peak (900) wins over mem_bytes (800) and over 300.
	if got.PeakMemBytes != 900 {
		t.Fatalf("PeakMemBytes = %d, want 900 (mem_peak wins over mem_bytes)", got.PeakMemBytes)
	}
	if got.PeakDiskBytes != 900 {
		t.Fatalf("PeakDiskBytes = %d, want 900", got.PeakDiskBytes)
	}
	if got.PeakPids != 6 {
		t.Fatalf("PeakPids = %d, want 6", got.PeakPids)
	}
	if got.PeakThreads != 7 {
		t.Fatalf("PeakThreads = %d, want 7", got.PeakThreads)
	}
}

func TestSummarizeResourceSamplesCumulativeDeltas(t *testing.T) {
	// Counter reset across a pause/rejoin: sample 2 goes 5e6 -> 2e6 (new
	// container), and the deltas are taken across segments.
	samples := []ResourceSample{
		{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_000_000},
		{TS: "2026-05-06T12:00:02Z", CPUUsec: 5_000_000},
		{TS: "2026-05-06T12:00:03Z", CPUUsec: 2_000_000},
		{TS: "2026-05-06T12:00:04Z", CPUUsec: 8_000_000},
	}
	got := SummarizeResourceSamples(samples)
	if got == nil {
		t.Fatal("expected summary")
	}
	// deltas: 1.0, 4.0, 2.0 (reset), 6.0 = 13.0s
	if got.CPUSec != 13.0 {
		t.Fatalf("CPUSec = %v, want 13.0 (1+4+2+6)", got.CPUSec)
	}
}

func TestSummarizeResourceSamplesMemPeakBeatsMemBytes(t *testing.T) {
	// MemPeak > MemBytes > 0: the high-water mark must win at every sample.
	samples := []ResourceSample{
		{TS: "2026-05-06T12:00:01Z", MemBytes: 1_000_000, MemPeak: 4_000_000},
		{TS: "2026-05-06T12:00:02Z", MemBytes: 2_000_000, MemPeak: 3_000_000},
	}
	got := SummarizeResourceSamples(samples)
	if got == nil {
		t.Fatal("expected summary")
	}
	if got.PeakMemBytes != 4_000_000 {
		t.Fatalf("PeakMemBytes = %d, want 4e6 (max of mem_peak across samples)", got.PeakMemBytes)
	}
}

func TestUploaderMetricsFlushAndHydrate(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	workDir := t.TempDir()
	line1 := `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"go test -race"}]}}` + "\n"
	path := filepath.Join(workDir, "session.jsonl")
	if err := os.WriteFile(path, []byte(line1), 0o644); err != nil {
		t.Fatal(err)
	}

	// Metadata (hub-created) carries size; samples have no tags and are merged
	// from metadata at write time.
	metaSeed := Metadata{
		SessionID:   testSessionID,
		SessionKind: KindInteractive,
		Status:      StatusActive,
		Toolchain:   "golang",
		Size:        "medium",
	}
	seedB, _ := json.Marshal(metaSeed)
	if err := store.Put(ctx, MetadataKey(testSessionID), seedB, JSONContentType); err != nil {
		t.Fatal(err)
	}

	ref := &Ref{
		SessionID: testSessionID,
		Path:      path,
		Toolchain: "golang",
		Metrics: []ResourceSample{
			{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_500_000, ThrottledUsec: 250_000, MemBytes: 1_000_000_000, MemLimit: 4_000_000_000, DiskUsed: 500_000_000, DiskLimit: 8_000_000_000, Pids: 12, Threads: 34, TopProcs: []ResourceProcStat{{Name: "go", CPUUsec: 400_000, MemBytes: 200_000_000}, {Name: "compile", CPUUsec: 200_000, MemBytes: 100_000_000}, {Name: "link", CPUUsec: 100_000, MemBytes: 50_000_000}}},
			{TS: "2026-05-06T12:00:02Z", CPUUsec: 2_500_000, ThrottledUsec: 500_000, MemBytes: 2_000_000_000, DiskUsed: 700_000_000, Pids: 18, Threads: 40},
		},
	}

	u1 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	st, err := u1.Flush(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if st.Metadata == nil || st.Metadata.ResourceSummary == nil {
		t.Fatalf("missing resource_summary in state: %+v", st.Metadata)
	}
	// cumulative deltas: 1.5 + 1.0 = 2.5s (not 4.0)
	if st.Metadata.ResourceSummary.CPUSec != 2.5 {
		t.Fatalf("summary cpu_sec = %v, want 2.5", st.Metadata.ResourceSummary.CPUSec)
	}
	// throttled deltas: 0.25 + 0.25 = 0.5s
	if st.Metadata.ResourceSummary.ThrottledSec != 0.5 {
		t.Fatalf("summary throttled_sec = %v, want 0.5", st.Metadata.ResourceSummary.ThrottledSec)
	}
	if st.Metadata.ResourceSummary.PeakMemBytes != 2_000_000_000 {
		t.Fatalf("summary peak_mem_bytes = %d, want 2e9", st.Metadata.ResourceSummary.PeakMemBytes)
	}

	// Raw lines are flat JSON tagged session_id/toolchain/size.
	samples := decodeMetricsLines(t, store, testSessionID)
	if len(samples) != 2 {
		t.Fatalf("expected 2 samples, got %d", len(samples))
	}
	if samples[0].SessionID != testSessionID || samples[0].Toolchain != "golang" || samples[0].Size != "medium" {
		t.Fatalf("sample tags = %+v", samples[0])
	}
	if samples[0].CPUUsec != 1_500_000 || samples[0].MemBytes != 1_000_000_000 {
		t.Fatalf("unexpected sample content: %+v", samples[0])
	}
	if len(samples[0].TopProcs) != 3 || samples[0].TopProcs[0].Name != "go" || samples[0].TopProcs[0].CPUUsec != 400_000 {
		t.Fatalf("top_procs round-trip mismatch: %+v", samples[0].TopProcs)
	}

	// metadata.json persisted the summary.
	rawMeta, err := store.Get(ctx, MetadataKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta Metadata
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.ResourceSummary == nil || meta.ResourceSummary.CPUSec != 2.5 {
		t.Fatalf("persisted metadata missing resource_summary: %s", rawMeta)
	}
	if meta.Toolchain != "golang" {
		t.Fatalf("persisted metadata toolchain = %q, want golang", meta.Toolchain)
	}

	// Simulate the daemon rejoining (fresh uploader); metadata + samples append.
	// Ref.Metrics carries the full in-order history, so the two old samples
	// are skipped and only the new one is folded.
	u2 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	ref2 := &Ref{
		SessionID: testSessionID,
		Path:      path,
		Toolchain: "golang",
		Metrics: []ResourceSample{
			{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_500_000, ThrottledUsec: 250_000, MemBytes: 1_000_000_000, MemLimit: 4_000_000_000, DiskUsed: 500_000_000, DiskLimit: 8_000_000_000, Pids: 12, Threads: 34, TopProcs: []ResourceProcStat{{Name: "go", CPUUsec: 400_000, MemBytes: 200_000_000}, {Name: "compile", CPUUsec: 200_000, MemBytes: 100_000_000}, {Name: "link", CPUUsec: 100_000, MemBytes: 50_000_000}}},
			{TS: "2026-05-06T12:00:02Z", CPUUsec: 2_500_000, ThrottledUsec: 500_000, MemBytes: 2_000_000_000, DiskUsed: 700_000_000, Pids: 18, Threads: 40},
			{TS: "2026-05-06T12:00:03Z", CPUUsec: 1_000_000, ThrottledUsec: 100_000, MemBytes: 3_000_000_000, DiskUsed: 900_000_000, Pids: 25, Threads: 55},
		},
	}
	st2, err := u2.Flush(ctx, ref2)
	if err != nil {
		t.Fatal(err)
	}
	// Appended, not truncated: 3 lines, first two intact, no duplicates.
	samples = decodeMetricsLines(t, store, testSessionID)
	if len(samples) != 3 {
		t.Fatalf("expected 3 appended samples, got %d: %+v", len(samples), samples)
	}
	if samples[0].CPUUsec != 1_500_000 || samples[1].CPUUsec != 2_500_000 || samples[2].CPUUsec != 1_000_000 {
		t.Fatalf("unexpected append order: %+v", samples)
	}
	if samples[0].SessionID != testSessionID || samples[2].SessionID != testSessionID {
		t.Fatalf("tags lost across append: %+v", samples)
	}
	if st2.Metadata == nil || st2.Metadata.ResourceSummary == nil {
		t.Fatal("rejoined state missing resource summary")
	}
	if st2.Metadata.ResourceSummary.PeakMemBytes != 3_000_000_000 {
		t.Fatalf("peak mem after append = %d, want 3e9", st2.Metadata.ResourceSummary.PeakMemBytes)
	}
	// CPU: old 2.5s + reset-segment delta 1.0s (counter 2.5M -> 1.0M is a reset)
	if st2.Metadata.ResourceSummary.CPUSec != 3.5 {
		t.Fatalf("cpu_sec after append = %v, want 3.5", st2.Metadata.ResourceSummary.CPUSec)
	}

	// CloseSession finalizes: _closed written, summary still on metadata.
	cst, err := u2.CloseSession(ctx, ref2, "test-close")
	if err != nil {
		t.Fatal(err)
	}
	if cst.Status != StatusClosed {
		t.Fatalf("status = %q, want closed", cst.Status)
	}
	if _, err := store.Get(ctx, ClosedKey(testSessionID)); err != nil {
		t.Fatalf("_closed missing: %v", err)
	}
	rawMeta, err = store.Get(ctx, MetadataKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	var metaC Metadata
	if err := json.Unmarshal(rawMeta, &metaC); err != nil {
		t.Fatal(err)
	}
	if metaC.Status != StatusClosed {
		t.Fatalf("metadata status = %q, want closed", metaC.Status)
	}
	if metaC.ResourceSummary == nil || metaC.ResourceSummary.CPUSec != 3.5 {
		t.Fatalf("closed metadata missing resource_summary: %s", rawMeta)
	}

	// No metrics anywhere: metadata carries no summary and no object exists.
	plainStore, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	u3 := NewUploader(plainStore, time.Hour, DefaultMaxPartBytes, nil)
	plainPath := filepath.Join(workDir, "plain.jsonl")
	if err := os.WriteFile(plainPath, []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	st3, err := u3.Flush(ctx, &Ref{SessionID: "no-metrics", Path: plainPath})
	if err != nil {
		t.Fatal(err)
	}
	if st3.Metadata == nil || st3.Metadata.ResourceSummary != nil {
		t.Fatalf("expected nil resource_summary, got %+v", st3.Metadata)
	}
	if _, err := plainStore.Get(ctx, MetricsKey("no-metrics")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("metrics object should not exist, got err=%v", err)
	}
}

func TestUploaderMetricsBufferCappedAndThinned(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	samples := make([]ResourceSample, 0, 200)
	for i := 0; i < 200; i++ {
		samples = append(samples, ResourceSample{TS: "2026-05-06T12:00:00Z", CPUUsec: int64(i+1) * 1_000_000, Size: "medium"})
	}
	u := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	ref := &Ref{SessionID: testSessionID, Metrics: samples}
	st, err := u.Flush(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if st.Metadata == nil || st.Metadata.ResourceSummary == nil {
		t.Fatal("expected resource summary after flush")
	}
	stored := decodeMetricsLines(t, store, testSessionID)
	if len(stored) > maxMetricSamples {
		t.Fatalf("buffer cap exceeded: %d samples", len(stored))
	}
	// Oldest samples thinned first; the newest sample (200 us) is retained.
	last := stored[len(stored)-1]
	if last.CPUUsec != 200_000_000 {
		t.Fatalf("newest sample not retained: %+v", last)
	}
	if got := len(stored); got != maxMetricSamples {
		t.Fatalf("expected exactly %d samples, got %d", maxMetricSamples, got)
	}
	// Cumulative deltas: 200 samples x 1s each = 200.0 (never raw sums).
	wantCPU := 200.0
	if st.Metadata.ResourceSummary.CPUSec != wantCPU {
		t.Fatalf("cpu_sec = %v, want %v (cumulative, not thinned)", st.Metadata.ResourceSummary.CPUSec, wantCPU)
	}
	// The persisted metadata carries the same cumulative roll-up.
	rawMeta, err := store.Get(ctx, MetadataKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta Metadata
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.ResourceSummary == nil || meta.ResourceSummary.CPUSec != wantCPU {
		t.Fatalf("persisted cpu_sec = %v, want %v", meta.ResourceSummary, wantCPU)
	}
}

func TestWriteMetricsEmptyIsNoop(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteMetrics(ctx, store, "sess-empty", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(ctx, MetricsKey("sess-empty")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("object should not exist, got err=%v", err)
	}
	// Round trip: ReadMetrics on missing object is (nil, nil).
	got, err := ReadMetrics(ctx, store, "sess-empty")
	if err != nil || got != nil {
		t.Fatalf("ReadMetrics = (%v, %v), want (nil, nil)", got, err)
	}
}

func TestWriteMetricsRoundTripPreservesFlatLines(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	lines := []ResourceSample{
		{V: 1, TS: "2026-05-06T12:00:01Z", CPUUsec: 1_000_000, ThrottledUsec: 250_000, MemBytes: 100, MemLimit: 1000, MemPeak: 250, DiskUsed: 10, DiskLimit: 100, Pids: 2, Threads: 3, TopProcs: []ResourceProcStat{{Name: "go", CPUUsec: 400_000, MemBytes: 50_000_000}}, SessionID: "s1", Toolchain: "golang", Size: "medium"},
	}
	if err := WriteMetrics(ctx, store, "s1", lines); err != nil {
		t.Fatal(err)
	}
	raw, err := store.Get(ctx, MetricsKey("s1"))
	if err != nil {
		t.Fatal(err)
	}
	// Object is gzipped flat JSONL.
	gunzipped, err := GunzipBytes(raw, 1<<20)
	if err != nil {
		t.Fatalf("metrics object not gzip JSONL: %v", err)
	}
	want := "sessions/s1/metrics.jsonl.gz"
	if MetricsKey("s1") != want {
		t.Fatalf("MetricsKey = %q, want %q", MetricsKey("s1"), want)
	}
	got, err := ReadMetrics(ctx, store, "s1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Toolchain != "golang" || got[0].TopProcs[0].Name != "go" || got[0].TopProcs[0].CPUUsec != 400_000 {
		t.Fatalf("round trip mismatch: %+v", got)
	}
	if got[0].V != 1 {
		t.Fatalf("v field lost: %+v", got[0])
	}
	if strings.Contains(string(gunzipped), "metadata") {
		t.Fatal("metrics object should not contain metadata keys")
	}
}

func TestUploaderMetricsRollupSurvivesThinningAcrossFlushes(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	samples := make([]ResourceSample, 0, 200)
	for i := 0; i < 200; i++ {
		samples = append(samples, ResourceSample{TS: "2026-05-06T12:00:00Z", CPUUsec: int64(i+1) * 1_000_000, Size: "medium"})
	}
	u := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	ref := &Ref{SessionID: testSessionID, Metrics: samples}
	st, err := u.Flush(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	wantCPU := 200.0
	if st.Metadata == nil || st.Metadata.ResourceSummary == nil || st.Metadata.ResourceSummary.CPUSec != wantCPU {
		t.Fatalf("cpu_sec = %v, want %v", st.Metadata.ResourceSummary, wantCPU)
	}

	// A subsequent flush with no new samples must keep the cumulative
	// roll-up, not regress to the thinned display buffer's sum.
	st2, err := u.Flush(ctx, &Ref{SessionID: testSessionID})
	if err != nil {
		t.Fatal(err)
	}
	if st2.Metadata == nil || st2.Metadata.ResourceSummary == nil || st2.Metadata.ResourceSummary.CPUSec != wantCPU {
		t.Fatalf("cpu_sec after empty flush = %v, want %v", st2.Metadata.ResourceSummary, wantCPU)
	}

	// Re-folding the identical 200-sample ref (Flush then Close-style re-fold)
	// must not double-count the samples thinned out of the display buffer.
	st3, err := u.Flush(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if st3.Metadata == nil || st3.Metadata.ResourceSummary == nil || st3.Metadata.ResourceSummary.CPUSec != wantCPU {
		t.Fatalf("cpu_sec after re-fold = %v, want %v", st3.Metadata.ResourceSummary, wantCPU)
	}
	// The stored object stays capped even after all flushes.
	stored := decodeMetricsLines(t, store, testSessionID)
	if len(stored) > maxMetricSamples {
		t.Fatalf("buffer cap exceeded: %d samples", len(stored))
	}
	// The persisted metadata carries the cumulative roll-up.
	rawMeta, err := store.Get(ctx, MetadataKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta Metadata
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.ResourceSummary == nil || meta.ResourceSummary.CPUSec != wantCPU {
		t.Fatalf("persisted cpu_sec = %v, want %v", meta.ResourceSummary, wantCPU)
	}
}

func TestUploaderMetricsHydrateUnreadableKeepsPersistedSummary(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Persist a metadata object carrying a cumulative roll-up.
	metaSeed := Metadata{
		SessionID:       testSessionID,
		SessionKind:     KindInteractive,
		Status:          StatusActive,
		Toolchain:       "golang",
		ResourceSummary: &ResourceSummary{CPUSec: 4.0, ThrottledSec: 0.5, PeakMemBytes: 2_000_000_000, PeakPids: 18, PeakThreads: 40},
	}
	seedB, _ := json.Marshal(metaSeed)
	if err := store.Put(ctx, MetadataKey(testSessionID), seedB, JSONContentType); err != nil {
		t.Fatal(err)
	}
	// Corrupt the metrics object so the hydrate re-seed fails.
	if err := store.Put(ctx, MetricsKey(testSessionID), []byte("not gzip"), PartContentType); err != nil {
		t.Fatal(err)
	}

	u := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	st, err := u.Flush(ctx, &Ref{SessionID: testSessionID})
	if err != nil {
		t.Fatal(err)
	}
	if st.Metadata == nil || st.Metadata.ResourceSummary == nil {
		t.Fatal("persisted summary was wiped on hydrate with unreadable metrics object")
	}
	if st.Metadata.ResourceSummary.CPUSec != 4.0 || st.Metadata.ResourceSummary.PeakPids != 18 {
		t.Fatalf("summary = %+v, want persisted 4.0/18", st.Metadata.ResourceSummary)
	}
	// Persisted metadata keeps the summary.
	rawMeta, err := store.Get(ctx, MetadataKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta Metadata
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.ResourceSummary == nil || meta.ResourceSummary.CPUSec != 4.0 || meta.ResourceSummary.PeakPids != 18 {
		t.Fatalf("persisted metadata lost summary: %s", rawMeta)
	}
}

func TestUploaderMetricsHydrateBackfillsSummaryFromBuffer(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Legacy metadata: no persisted roll-up.
	metaSeed := Metadata{SessionID: testSessionID, SessionKind: KindInteractive, Status: StatusActive}
	seedB, _ := json.Marshal(metaSeed)
	if err := store.Put(ctx, MetadataKey(testSessionID), seedB, JSONContentType); err != nil {
		t.Fatal(err)
	}
	// Metrics object with a small sample set.
	if err := WriteMetrics(ctx, store, testSessionID, []ResourceSample{
		{V: 1, TS: "2026-05-06T12:00:01Z", CPUUsec: 1_000_000, Pids: 3},
		{V: 1, TS: "2026-05-06T12:00:02Z", CPUUsec: 2_000_000, Pids: 5},
	}); err != nil {
		t.Fatal(err)
	}

	u := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	st, err := u.Flush(ctx, &Ref{SessionID: testSessionID})
	if err != nil {
		t.Fatal(err)
	}
	if st.Metadata == nil || st.Metadata.ResourceSummary == nil {
		t.Fatal("expected backfilled summary from display buffer")
	}
	// delta-folded: 1.0 + 1.0 = 2.0
	if st.Metadata.ResourceSummary.CPUSec != 2.0 || st.Metadata.ResourceSummary.PeakPids != 5 {
		t.Fatalf("backfilled summary = %+v, want cpu 2.0 / peak pids 5", st.Metadata.ResourceSummary)
	}
}

func TestUploaderMetricsHydrateAfterThinningDoesNotDoubleCount(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const n = 200
	samples := make([]ResourceSample, 0, n)
	for i := 0; i < n; i++ {
		samples = append(samples, ResourceSample{TS: "2026-05-06T12:00:00Z", CPUUsec: int64(i+1) * 1_000_000, Size: "medium"})
	}
	wantCPU := 200.0

	// First instance flushes the full history; the stored object is thinned
	// to maxMetricSamples while the cumulative roll-up keeps the whole sum.
	u1 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	st, err := u1.Flush(ctx, &Ref{SessionID: testSessionID, Metrics: samples})
	if err != nil {
		t.Fatal(err)
	}
	if st.Metadata == nil || st.Metadata.ResourceSummary == nil || st.Metadata.ResourceSummary.CPUSec != wantCPU {
		t.Fatalf("cpu_sec = %v, want %v", st.Metadata, wantCPU)
	}
	if st.Metadata.MetricSamplesFolded != n {
		t.Fatalf("folded watermark = %d, want %d", st.Metadata.MetricSamplesFolded, n)
	}

	// Metadata persisted the watermark and cumulative roll-up.
	rawMeta, err := store.Get(ctx, MetadataKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	var persisted Metadata
	if err := json.Unmarshal(rawMeta, &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.MetricSamplesFolded != n {
		t.Fatalf("persisted metric_samples_folded = %d, want %d", persisted.MetricSamplesFolded, n)
	}
	if persisted.ResourceSummary == nil || persisted.ResourceSummary.CPUSec != wantCPU {
		t.Fatalf("persisted cpu_sec = %v, want %v", persisted.ResourceSummary, wantCPU)
	}
	// Stored object is thinned to at most maxMetricSamples.
	stored := decodeMetricsLines(t, store, testSessionID)
	if len(stored) != maxMetricSamples {
		t.Fatalf("stored %d samples, want %d (thinned)", len(stored), maxMetricSamples)
	}

	// Fresh uploader rejoins; the full history is re-sent. The samples thinned
	// out of the object must not be re-folded.
	u2 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	stale, err := u2.Flush(ctx, &Ref{SessionID: testSessionID, Metrics: samples})
	if err != nil {
		t.Fatal(err)
	}
	if stale.Metadata == nil || stale.Metadata.ResourceSummary == nil {
		t.Fatal("persisted summary was lost on hydrate")
	}
	if stale.Metadata.ResourceSummary.CPUSec != wantCPU {
		t.Fatalf("cpu_sec after hydrate re-fold = %v, want %v (no double count)", stale.Metadata.ResourceSummary.CPUSec, wantCPU)
	}
	if stale.Metadata.MetricSamplesFolded != n {
		t.Fatalf("folded watermark after hydrate re-fold = %d, want %d", stale.Metadata.MetricSamplesFolded, n)
	}
	// The stored object stays thinned and unchanged.
	stored = decodeMetricsLines(t, store, testSessionID)
	if len(stored) != maxMetricSamples {
		t.Fatalf("stored %d samples, want %d (unchanged)", len(stored), maxMetricSamples)
	}

	// A new sample appended to the history is folded exactly once; the 10M
	// counter is a fresh monotonic segment (counter reset after rejoin).
	extended := append(append([]ResourceSample{}, samples...), ResourceSample{TS: "2026-05-06T12:00:01Z", CPUUsec: 10_000_000, Size: "medium"})
	st2, err := u2.Flush(ctx, &Ref{SessionID: testSessionID, Metrics: extended})
	if err != nil {
		t.Fatal(err)
	}
	if st2.Metadata == nil || st2.Metadata.ResourceSummary == nil || st2.Metadata.ResourceSummary.CPUSec != wantCPU+10.0 {
		t.Fatalf("cpu_sec after new sample = %v, want %v", st2.Metadata, wantCPU+10.0)
	}
	if st2.Metadata.MetricSamplesFolded != n+1 {
		t.Fatalf("folded watermark after new sample = %d, want %d", st2.Metadata.MetricSamplesFolded, n+1)
	}
	stored = decodeMetricsLines(t, store, testSessionID)
	if len(stored) != maxMetricSamples {
		t.Fatalf("stored %d samples, want %d", len(stored), maxMetricSamples)
	}
	last := stored[len(stored)-1]
	if last.CPUUsec != 10_000_000 {
		t.Fatalf("newest sample not retained: %+v", last)
	}
	// Persisted metadata carries the same cumulative roll-up.
	rawMeta, err = store.Get(ctx, MetadataKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	var persisted2 Metadata
	if err := json.Unmarshal(rawMeta, &persisted2); err != nil {
		t.Fatal(err)
	}
	if persisted2.ResourceSummary == nil || persisted2.ResourceSummary.CPUSec != wantCPU+10.0 {
		t.Fatalf("persisted cpu_sec = %v, want %v", persisted2.ResourceSummary, wantCPU+10.0)
	}
	if persisted2.MetricSamplesFolded != n+1 {
		t.Fatalf("persisted metric_samples_folded = %d, want %d", persisted2.MetricSamplesFolded, n+1)
	}
}

func TestUploaderMetricsCounterResetAfterPauseRejoin(t *testing.T) {
	// Pause/rejoin: the counter resets after the new container restarts. The
	// new segment folds from the reset baseline (delta = cur), never from the
	// stale pre-reset cumulative counter.
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pre := []ResourceSample{
		{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_000_000, ThrottledUsec: 100_000},
		{TS: "2026-05-06T12:00:02Z", CPUUsec: 4_000_000, ThrottledUsec: 300_000},
	}
	u1 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	st1, err := u1.Flush(ctx, &Ref{SessionID: testSessionID, Metrics: pre})
	if err != nil {
		t.Fatal(err)
	}
	// Cumulative deltas: 1.0 + 3.0 = 4.0s; throttle: 0.1 + 0.2 = 0.3s
	if st1.Metadata.ResourceSummary.CPUSec != 4.0 || math.Abs(st1.Metadata.ResourceSummary.ThrottledSec-0.3) > 1e-9 {
		t.Fatalf("summary after first flush = %+v, want cpu 4.0 / throttled 0.3", st1.Metadata.ResourceSummary)
	}

	// Rejoined uploader (fresh container, counters reset).
	u2 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	post := append(append([]ResourceSample{}, pre...),
		ResourceSample{TS: "2026-05-06T12:00:03Z", CPUUsec: 250_000, ThrottledUsec: 50_000},
		ResourceSample{TS: "2026-05-06T12:00:04Z", CPUUsec: 450_000, ThrottledUsec: 100_000},
	)
	st2, err := u2.Flush(ctx, &Ref{SessionID: testSessionID, Metrics: post})
	if err != nil {
		t.Fatal(err)
	}
	// Pre-rejoin samples skipped by watermark; post-rejoin deltas against the
	// fresh baseline: 0.25 + 0.20 = 0.45s; throttle 0.05 + 0.05 = 0.10s.
	if math.Abs(st2.Metadata.ResourceSummary.CPUSec-(4.0+0.45)) > 1e-9 {
		t.Fatalf("cpu_sec after rejoin = %v, want %v", st2.Metadata.ResourceSummary.CPUSec, 4.45)
	}
	if math.Abs(st2.Metadata.ResourceSummary.ThrottledSec-(0.3+0.1)) > 1e-9 {
		t.Fatalf("throttled_sec after rejoin = %v, want %v", st2.Metadata.ResourceSummary.ThrottledSec, 0.4)
	}
	if st2.Metadata.ResourceSummary.PeakMemBytes != 0 {
		t.Fatalf("unexpected peak men bytes: %d", st2.Metadata.ResourceSummary.PeakMemBytes)
	}
}
