package sessions

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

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
