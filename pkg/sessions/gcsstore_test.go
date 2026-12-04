package sessions

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"
)

// newFakeGCSStore starts an httptest server that emulates the subset of the GCS
// JSON API used by the object writer (multipart upload POST, and resumable
// upload initiate POST + upload PUT). The first failFirst upload attempts
// answer with the given status/reason; later ones succeed. It returns the
// store and a counter of upload attempts.
func newFakeGCSStore(t *testing.T, failFirst int, status int, reason string) (*GCSStore, *atomic.Int32) {
	t.Helper()
	var attempts atomic.Int32
	var ts *httptest.Server
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("uploads") != "" {
			// Resumable upload initiation: hand back the upload URL.
			w.Header().Set("Location", ts.URL+"/upload/storage/v1/b/test-bucket/o/upload")
			w.WriteHeader(http.StatusOK)
			return
		}
		// Multipart upload POST or resumable upload PUT: counts as an attempt.
		if attempts.Add(1) <= int32(failFirst) {
			w.Header().Set("Content-Type", "application/json; charset=UTF-8")
			w.WriteHeader(status)
			fmt.Fprintf(w, `{"error":{"code":%d,"message":"fake failure","errors":[{"domain":"global","reason":%q,"message":"fake failure"}]}}`,
				status, reason)
			return
		}
		// Final upload response: return minimal object metadata (name must match).
		w.Header().Set("Content-Type", "application/json; charset=UTF-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"kind":"storage#object","name":"test-object","bucket":"test-bucket"}`))
	})
	ts = httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	client, err := storage.NewClient(context.Background(),
		option.WithHTTPClient(ts.Client()),
		option.WithEndpoint(ts.URL),
		option.WithoutAuthentication())
	if err != nil {
		t.Fatalf("storage.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return &GCSStore{client: client, bucket: "test-bucket"}, &attempts
}

func TestGCSStorePutRetriesRateLimit(t *testing.T) {
	store, attempts := newFakeGCSStore(t, 1, http.StatusTooManyRequests, "rateLimitExceeded")
	start := time.Now()
	if err := store.Put(context.Background(), "test-object", []byte("hello"), "application/json"); err != nil {
		t.Fatalf("Put after one 429: got error %v, want success", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("upload attempts = %d, want 2 (one 429 then success)", got)
	}
	// The first retry waits the ~1.1s base backoff.
	if elapsed := time.Since(start); elapsed < gcsPutRetryBackoff {
		t.Fatalf("Put returned after %v, want at least the %v backoff", elapsed, gcsPutRetryBackoff)
	}
}

func TestGCSStorePutNoRetryOnOtherErrors(t *testing.T) {
	store, attempts := newFakeGCSStore(t, 1<<30, http.StatusBadRequest, "invalid")
	start := time.Now()
	err := store.Put(context.Background(), "test-object", []byte("hello"), "application/json")
	if err == nil {
		t.Fatal("Put on 400: got nil error, want failure")
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("upload attempts = %d, want 1 (no retry on non-429)", got)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Put returned after %v, want no backoff on non-429", elapsed)
	}
}

func TestGCSStorePutAbortsOnContextCancel(t *testing.T) {
	// The fake answers every upload with 429, so Put sits in backoff until the
	// context is cancelled.
	store, attempts := newFakeGCSStore(t, 1<<30, http.StatusTooManyRequests, "rateLimitExceeded")
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	err := store.Put(ctx, "test-object", []byte("hello"), "application/json")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Put on cancel: got error %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Put returned after %v, want prompt abort during backoff", elapsed)
	}
	// Only the initial attempt ran; cancellation must not trigger another upload.
	if got := attempts.Load(); got != 1 {
		t.Fatalf("upload attempts = %d, want 1", got)
	}
}
