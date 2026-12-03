package sessions

import (
	"context"
	"encoding/json"
	"errors"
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
	samples := []ResourceSample{
		{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_000_000, ThrottledUsec: 250_000, MemBytes: 100, MemPeak: 200, DiskUsed: 10, Pids: 2, Threads: 3},
		{TS: "2026-05-06T12:00:02Z", CPUUsec: 2_000_000, ThrottledUsec: 500_000, MemPeak: 900, DiskUsed: 20, Pids: 4, Threads: 5},
		{TS: "2026-05-06T12:00:03Z", CPUUsec: 3_000_000, ThrottledUsec: 1_000_000, MemBytes: 300, DiskUsed: 900, Pids: 6, Threads: 7},
	}
	got := SummarizeResourceSamples(samples)
	if got == nil {
		t.Fatal("expected summary, got nil")
	}
	if got.CPUSec != 6.0 {
		t.Fatalf("CPUSec = %v, want 6.0", got.CPUSec)
	}
	if got.ThrottledSec != 1.75 {
		t.Fatalf("ThrottledSec = %v, want 1.75", got.ThrottledSec)
	}
	if got.PeakMemBytes != 900 {
		t.Fatalf("PeakMemBytes = %d, want 900 (mem_peak fallback wins)", got.PeakMemBytes)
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
			{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_500_000, ThrottledUsec: 250_000, MemBytes: 1_000_000_000, MemLimit: 4_000_000_000, DiskUsed: 500_000_000, DiskLimit: 8_000_000_000, Pids: 12, Threads: 34, TopProcs: []string{"go", "compile", "link"}},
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
	if st.Metadata.ResourceSummary.CPUSec != 4.0 {
		t.Fatalf("summary cpu_sec = %v, want 4.0", st.Metadata.ResourceSummary.CPUSec)
	}
	if st.Metadata.ResourceSummary.ThrottledSec != 0.75 {
		t.Fatalf("summary throttled_sec = %v, want 0.75", st.Metadata.ResourceSummary.ThrottledSec)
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

	// metadata.json persisted the summary.
	rawMeta, err := store.Get(ctx, MetadataKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta Metadata
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.ResourceSummary == nil || meta.ResourceSummary.CPUSec != 4.0 {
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
			{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_500_000, ThrottledUsec: 250_000, MemBytes: 1_000_000_000, MemLimit: 4_000_000_000, DiskUsed: 500_000_000, DiskLimit: 8_000_000_000, Pids: 12, Threads: 34, TopProcs: []string{"go", "compile", "link"}},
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
	if st2.Metadata.ResourceSummary.CPUSec != 5.0 {
		t.Fatalf("cpu_sec after append = %v, want 5.0", st2.Metadata.ResourceSummary.CPUSec)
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
	if metaC.ResourceSummary == nil || metaC.ResourceSummary.CPUSec != 5.0 {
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
	// The summary must keep the cumulative total across the whole buffer even
	// though the stored object is thinned (drops irreversibly).
	wantCPU := float64(200*201) / 2 // sum(1..200) s = 20100.0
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
		{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_000_000, ThrottledUsec: 250_000, MemBytes: 100, MemLimit: 1000, MemPeak: 250, DiskUsed: 10, DiskLimit: 100, Pids: 2, Threads: 3, TopProcs: []string{"go"}, SessionID: "s1", Toolchain: "golang", Size: "medium"},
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
	if len(got) != 1 || got[0].Toolchain != "golang" || got[0].TopProcs[0] != "go" {
		t.Fatalf("round trip mismatch: %+v", got)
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
	wantCPU := float64(200*201) / 2 // 20100.0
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
		{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_000_000, Pids: 3},
		{TS: "2026-05-06T12:00:02Z", CPUUsec: 2_000_000, Pids: 5},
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
	if st.Metadata.ResourceSummary.CPUSec != 3.0 || st.Metadata.ResourceSummary.PeakPids != 5 {
		t.Fatalf("backfilled summary = %+v, want cpu 3.0 / peak pids 5", st.Metadata.ResourceSummary)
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
	wantCPU := float64(n*(n+1)) / 2 // 20100.0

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

	// A new sample appended to the history is folded exactly once.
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
