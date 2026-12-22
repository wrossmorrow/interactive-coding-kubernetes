package hub

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// gzB is a gzip helper for the rebase endpoint tests.
func gzB(t *testing.T, s string) []byte {
	t.Helper()
	b, err := sessions.GzipBytes([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// postRebase posts a gzipped rebase base to the internal rebase endpoint.
func postRebase(url, id, token string, body []byte) *http.Response {
	req, _ := http.NewRequest(http.MethodPost, url+"/internal/sessions/"+id+"/rebase", bytes.NewReader(body))
	req.Header.Set("Content-Type", sessions.PartContentType)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		panic(err)
	}
	return resp
}

// TestInternalRebaseEndpoint pins the hub-side of the #823 resume rebase:
// POST /internal/sessions/{id}/rebase swaps compacted.jsonl.gz to the
// gzipped base in the body and deletes every part whose offset lands at/above
// the new base length (its bytes are already inside the base), daemon-token
// gated, rejecting invalid gzip. The rebase is object-level only: it must not
// write session metadata.
func TestInternalRebaseEndpoint(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	const id = "sess-rebase-1"
	tok := srv.tokens.Issue(id)

	// Seed the pre-rebase store: a compacted base plus parts below and at/above
	// the length the new base will have.
	newBase := strings.Repeat("a", 63) + "\n" // length 64
	if err := store.Put(ctx, sessions.CompactedKey(id), gzB(t, "old-base\n"), sessions.PartContentType); err != nil {
		t.Fatal(err)
	}
	for _, off := range []int64{0, 32, 64, 200} {
		if err := store.Put(ctx, sessions.PartKey(id, off), gzB(t, "p\n"), sessions.PartContentType); err != nil {
			t.Fatal(err)
		}
	}

	// Auth: no token / wrong token must be rejected.
	for _, tc := range []struct{ name, token string }{{"no token", ""}, {"wrong token", srv.tokens.Issue("sess-other")}} {
		resp := postRebase(ts.URL, id, tc.token, gzB(t, newBase))
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s: rebase status = %d, want 401", tc.name, resp.StatusCode)
		}
	}

	// Invalid gzip body must be rejected with 400.
	resp := postRebase(ts.URL, id, tok, []byte("not gzip"))
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid gzip: rebase status = %d, want 400", resp.StatusCode)
	}

	// Happy path: the base swaps in and only at/above-base parts are dropped.
	resp = postRebase(ts.URL, id, tok, gzB(t, newBase))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("rebase status = %d, want 200", resp.StatusCode)
	}
	got, err := store.Get(ctx, sessions.CompactedKey(id))
	if err != nil {
		t.Fatal(err)
	}
	base, err := sessions.GunzipBytes(got, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	if string(base) != newBase {
		t.Fatalf("compacted base = %q, want %q", base, newBase)
	}
	keys, err := store.List(ctx, sessions.PartsPrefix(id))
	if err != nil {
		t.Fatal(err)
	}
	survivor := map[string]bool{}
	for _, k := range keys {
		survivor[k] = true
	}
	for _, off := range []int64{0, 32} {
		if !survivor[sessions.PartKey(id, off)] {
			t.Fatalf("part@%d below the new base length was deleted; only at/above-base parts are shadowed", off)
		}
	}
	for _, off := range []int64{64, 200} {
		if survivor[sessions.PartKey(id, off)] {
			t.Fatalf("shadowed part@%d at/above the new base length %d survived the rebase", off, len(newBase))
		}
	}
	// Object-level repair only: no metadata.json write.
	if _, err := store.Get(ctx, sessions.MetadataKey(id)); !errors.Is(err, sessions.ErrNotFound) {
		t.Fatalf("rebase wrote session metadata (err = %v), want ErrNotFound", err)
	}

	// The daemon wire path: HTTPStore.RebaseBase POSTs the same endpoint and
	// surfaces hub errors, so the pi-sessiond rebase cannot silently no-op
	// against a real hub.
	hs := sessions.NewHTTPStore(ts.URL, id, tok)
	newBase2 := strings.Repeat("b", 63) + "\n"
	if err := hs.RebaseBase(ctx, sessions.CompactedKey(id), gzB(t, newBase2)); err != nil {
		t.Fatalf("HTTPStore.RebaseBase: %v", err)
	}
	got2, err := store.Get(ctx, sessions.CompactedKey(id))
	if err != nil {
		t.Fatal(err)
	}
	base2, err := sessions.GunzipBytes(got2, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	if string(base2) != newBase2 {
		t.Fatalf("compacted base after HTTPStore.RebaseBase = %q, want %q", base2, newBase2)
	}
	// A foreign token must surface as an error (never a silent success).
	badStore := sessions.NewHTTPStore(ts.URL, id, srv.tokens.Issue("sess-other"))
	if err := badStore.RebaseBase(ctx, sessions.CompactedKey(id), gzB(t, newBase2)); err == nil {
		t.Fatal("HTTPStore.RebaseBase with a foreign token succeeded, want error")
	}
	// The compacted base is the only rebasable object.
	if err := hs.RebaseBase(ctx, sessions.MetadataKey(id), gzB(t, newBase2)); err == nil {
		t.Fatal("HTTPStore.RebaseBase accepted a non-compacted key, want error")
	}
}

// deleteRecordingStore wraps a sessions.Store, recording every Delete key and
// injecting failures for a configured set of exact keys.
type deleteRecordingStore struct {
	sessions.Store
	fail    map[string]bool
	deleted []string
}

func (s *deleteRecordingStore) Delete(ctx context.Context, key string) error {
	s.deleted = append(s.deleted, key)
	if s.fail[key] {
		return fmt.Errorf("injected delete failure for %s", key)
	}
	return s.Store.Delete(ctx, key)
}

// TestInternalRebaseDeleteAllThenError pins the best-effort delete-all behavior
// of handleInternalRebase: a Delete failure on one shadowed part must not abort
// the loop, because stranding the remaining higher-offset parts would make the
// next ComposeSession permanently bake duplicated tail lines. The handler must
// attempt every shadowed delete, report a combined error (500), and still have
// removed every part whose Delete succeeded.
func TestInternalRebaseDeleteAllThenError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	base, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	newBase := strings.Repeat("a", 63) + "\n" // length 64
	if err := base.Put(ctx, sessions.CompactedKey("sess-rebase-2"), gzB(t, "old-base\n"), sessions.PartContentType); err != nil {
		t.Fatal(err)
	}
	shadowed := []int64{64, 200, 400}
	for _, off := range shadowed {
		if err := base.Put(ctx, sessions.PartKey("sess-rebase-2", off), gzB(t, "p\n"), sessions.PartContentType); err != nil {
			t.Fatal(err)
		}
	}

	failKey := sessions.PartKey("sess-rebase-2", 200)
	wrapped := &deleteRecordingStore{Store: base, fail: map[string]bool{failKey: true}}
	srv := NewServer(Config{Store: wrapped})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postRebase(ts.URL, "sess-rebase-2", srv.tokens.Issue("sess-rebase-2"), gzB(t, newBase))
	resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("rebase status = %d, want 500 (combined delete error must surface)", resp.StatusCode)
	}

	// Every shadowed part's Delete was attempted, not just the first one.
	attempted := map[string]bool{}
	for _, k := range wrapped.deleted {
		attempted[k] = true
	}
	for _, off := range shadowed {
		if !attempted[sessions.PartKey("sess-rebase-2", off)] {
			t.Fatalf("Delete was never attempted for shadowed part@%d", off)
		}
	}
	// The parts whose Delete succeeded are gone; only the injected failure
	// survives, and the base swap still landed.
	keys, err := base.List(ctx, sessions.PartsPrefix("sess-rebase-2"))
	if err != nil {
		t.Fatal(err)
	}
	survivor := map[string]bool{}
	for _, k := range keys {
		survivor[k] = true
	}
	if len(survivor) != 1 || !survivor[failKey] {
		t.Fatalf("surviving parts = %v, want only the injected-failure part %s", keys, failKey)
	}
	if _, err := base.Get(ctx, sessions.CompactedKey("sess-rebase-2")); err != nil {
		t.Fatalf("compacted base swap did not land: %v", err)
	}
}

// TestInternalRebaseRejectsEmptyBase pins the destructive-edge-case guard:
// GunzipBytes yields nil, nil for an empty body or a gzip-of-empty stream,
// which would make every stored part look shadowed (off >= 0) — the handler
// must reject a zero-length decompressed base with 400 and leave the store
// untouched instead of writing an empty compacted.jsonl.gz and deleting the
// whole transcript.
func TestInternalRebaseRejectsEmptyBase(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	const id = "sess-rebase-empty"
	if err := store.Put(ctx, sessions.CompactedKey(id), gzB(t, "old-base\n"), sessions.PartContentType); err != nil {
		t.Fatal(err)
	}
	for _, off := range []int64{0, 64} {
		if err := store.Put(ctx, sessions.PartKey(id, off), gzB(t, "p\n"), sessions.PartContentType); err != nil {
			t.Fatal(err)
		}
	}

	for _, tc := range []struct{ name, body string }{
		{"gzip of empty", string(gzB(t, ""))},
		{"empty body", ""},
	} {
		resp := postRebase(ts.URL, id, srv.tokens.Issue(id), []byte(tc.body))
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s: rebase status = %d, want 400", tc.name, resp.StatusCode)
		}
	}

	// Store untouched: the original base and every part survive.
	got, err := store.Get(ctx, sessions.CompactedKey(id))
	if err != nil {
		t.Fatal(err)
	}
	if base, _ := sessions.GunzipBytes(got, 16<<20); string(base) != "old-base\n" {
		t.Fatalf("base after rejected rebase = %q, want the original", base)
	}
	keys, err := store.List(ctx, sessions.PartsPrefix(id))
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 {
		t.Fatalf("parts after rejected rebase = %v, want both parts intact", keys)
	}
}

// TestInternalPutCompactedBaseGzipValidated pins the PUT-path mirror of the
// metrics.jsonl.gz validation: a corrupt compacted.jsonl.gz must be rejected
// with 400 (a daemon-PUT-able corrupt base would otherwise wedge close-time
// compaction), while a valid gzip base uploads normally.
func TestInternalPutCompactedBaseGzipValidated(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	const id = "sess-put-compacted"
	put := func(body []byte) int {
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+id+"/objects/compacted.jsonl.gz", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+srv.tokens.Issue(id))
		req.Header.Set("Content-Type", "application/gzip")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			panic(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	if code := put([]byte("not gzip")); code != http.StatusBadRequest {
		t.Fatalf("corrupt compacted PUT = %d, want 400", code)
	}
	gz := gzB(t, "line one\n")
	if code := put(gz); code != http.StatusOK {
		t.Fatalf("valid compacted PUT = %d, want 200", code)
	}
	got, err := store.Get(context.Background(), sessions.CompactedKey(id))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(gz) {
		t.Fatalf("stored compacted base = %q, want the uploaded gzip", got)
	}
}
