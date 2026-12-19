package sessions

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

// countStore wraps a Store and counts Get calls per key prefix so tests can
// assert that ReadRawJSONL fetches (or does not fetch) parts.
type countStore struct {
	Store
	mu        sync.Mutex
	getsByKey map[string]int
}

func (s *countStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	if s.getsByKey == nil {
		s.getsByKey = map[string]int{}
	}
	s.getsByKey[key]++
	s.mu.Unlock()
	return s.Store.Get(ctx, key)
}

func (s *countStore) getsFor(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getsByKey[key]
}

// trackingStore wraps a Store and records the maximum number of concurrently
// in-flight Get calls, with a small delay so overlap is observable.
type trackingStore struct {
	Store
	mu       sync.Mutex
	inFlight int
	maxGet   int
}

func (s *trackingStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	s.inFlight++
	if s.inFlight > s.maxGet {
		s.maxGet = s.inFlight
	}
	s.mu.Unlock()
	time.Sleep(2 * time.Millisecond)
	b, err := s.Store.Get(ctx, key)
	s.mu.Lock()
	s.inFlight--
	s.mu.Unlock()
	return b, err
}

func (s *trackingStore) peakGets() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxGet
}

// TestReadRawJSONLBoundedParallelParts covers issue #283: the part-stream
// read path fetches parts with bounded parallelism (never more than
// maxPartFetchConcurrency in-flight Gets) instead of N sequential GETs, while
// preserving exact sequential content order.
func TestReadRawJSONLBoundedParallelParts(t *testing.T) {
	inner, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sid = "parallel-parts"
	const parts = 100
	var want strings.Builder
	for i := range parts {
		line := `{"type":"message","message":{"role":"user","content":"part ` + string(rune('a'+i%26)) + `"}}` + "\n"
		gz, err := GzipBytes([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		if err := inner.Put(context.Background(), PartKey(sid, int64(i)), gz, PartContentType); err != nil {
			t.Fatal(err)
		}
		want.WriteString(line)
	}
	store := &trackingStore{Store: inner}
	raw, err := ReadRawJSONL(context.Background(), store, sid)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != want.String() {
		t.Fatalf("parallel read content mismatch: len %d vs %d", len(raw), want.Len())
	}
	peak := store.peakGets()
	if peak <= 1 {
		t.Fatalf("part reads were sequential (peak in-flight Gets = %d), want > 1", peak)
	}
	if peak > maxPartFetchConcurrency {
		t.Fatalf("peak in-flight Gets = %d exceeds bounded-parallelism cap %d", peak, maxPartFetchConcurrency)
	}
}

func TestReadRawJSONLCompactedOnly(t *testing.T) {
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sid = "compacted-only"
	line := `{"type":"message","message":{"role":"user","content":"pre-pause"}}` + "\n"
	gz, err := GzipBytes([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), CompactedKey(sid), gz, PartContentType); err != nil {
		t.Fatal(err)
	}
	raw, err := ReadRawJSONL(context.Background(), store, sid)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != line {
		t.Fatalf("compacted-only content mismatch: got %q want %q", raw, line)
	}
}

func TestReadRawJSONLPartsOnly(t *testing.T) {
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sid = "parts-only"
	var want strings.Builder
	for i := range 3 {
		line := `{"type":"message","message":{"role":"user","content":"line ` + string(rune('0'+i)) + `"}}` + "\n"
		gz, err := GzipBytes([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		// Offsets must reflect cumulative byte lengths of prior parts.
		if err := store.Put(context.Background(), PartKey(sid, int64(want.Len())), gz, PartContentType); err != nil {
			t.Fatal(err)
		}
		want.WriteString(line)
	}
	raw, err := ReadRawJSONL(context.Background(), store, sid)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != want.String() {
		t.Fatalf("parts-only content mismatch: len %d vs %d", len(raw), want.Len())
	}
}

func TestReadRawJSONLCompactedPlusPostResumeParts(t *testing.T) {
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sid = "compacted-plus-resume"
	prePause := `{"type":"message","message":{"role":"user","content":"pre-pause"}}` + "\n"
	baseGz, err := GzipBytes([]byte(prePause))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), CompactedKey(sid), baseGz, PartContentType); err != nil {
		t.Fatal(err)
	}
	baseLen := int64(len(prePause))

	// A stale part entirely below the compaction point must be skipped...
	stale := `{"type":"message","message":{"role":"user","content":"stale"}}` + "\n"
	staleGz, err := GzipBytes([]byte(stale))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), PartKey(sid, 0), staleGz, PartContentType); err != nil {
		t.Fatal(err)
	}

	// ...and the post-resume part at offset >= baseLen must be appended.
	postResume := `{"type":"message","message":{"role":"user","content":"post-resume"}}` + "\n"
	postGz, err := GzipBytes([]byte(postResume))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), PartKey(sid, baseLen), postGz, PartContentType); err != nil {
		t.Fatal(err)
	}

	counter := &countStore{Store: store}
	raw, err := ReadRawJSONL(context.Background(), counter, sid)
	if err != nil {
		t.Fatal(err)
	}
	want := prePause + postResume
	if string(raw) != want {
		t.Fatalf("compacted+resume content mismatch: got %q want %q", raw, want)
	}
	if got := counter.getsFor(PartKey(sid, 0)); got != 0 {
		t.Fatalf("stale part below baseLen fetched %d times, want 0", got)
	}
	if got := counter.getsFor(PartKey(sid, baseLen)); got != 1 {
		t.Fatalf("post-resume part fetched %d times, want 1", got)
	}
}

func TestReadRawJSONLUpToDateCompactionIssuesNoPartGets(t *testing.T) {
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sid = "up-to-date"
	line := `{"type":"message","message":{"role":"user","content":"already compacted"}}` + "\n"
	baseGz, err := GzipBytes([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), CompactedKey(sid), baseGz, PartContentType); err != nil {
		t.Fatal(err)
	}
	// Parts fully contained in the compacted stream (offsets < baseLen).
	inner := `{"type":"message","message":{"role":"user","content":"x"}}` + "\n"
	innerGz, err := GzipBytes([]byte(inner))
	if err != nil {
		t.Fatal(err)
	}
	baseLen := int64(len(line))
	if err := store.Put(context.Background(), PartKey(sid, 0), innerGz, PartContentType); err != nil {
		t.Fatal(err)
	}
	if baseLen > 0 {
		if err := store.Put(context.Background(), PartKey(sid, baseLen-1), innerGz, PartContentType); err != nil {
			t.Fatal(err)
		}
	}
	counter := &countStore{Store: store}
	raw, err := ReadRawJSONL(context.Background(), counter, sid)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != line {
		t.Fatalf("up-to-date compaction duplicated content: got %q want %q", raw, line)
	}
	if got := counter.getsFor(PartKey(sid, 0)); got != 0 {
		t.Fatalf("up-to-date compaction fetched part %s %d times, want 0", PartKey(sid, 0), got)
	}
}
