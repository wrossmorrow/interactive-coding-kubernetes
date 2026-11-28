package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func newCountingStore(t *testing.T) *countingStore {
	t.Helper()
	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return &countingStore{Store: ds}
}

// countingStore counts metadata.json Gets on the wrapped store so tests can
// assert that list handling is served from the in-memory index.
type countingStore struct {
	sessions.Store
	metadataGets atomic.Int64
}

func (c *countingStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasPrefix(key, "sessions/") && strings.HasSuffix(key, "/metadata.json") {
		c.metadataGets.Add(1)
	}
	return c.Store.Get(ctx, key)
}

// fakeSpawner implements hub.Spawner + RunningSetProvider with a fixed
// running set and call counters for both lookup styles.
type fakeSpawner struct {
	running   map[string]bool
	listErr   error
	listCalls atomic.Int64
	perCalls  atomic.Int64
}

func (f *fakeSpawner) Spawn(context.Context, SpawnSpec) (string, error) {
	return "http://127.0.0.1:9", nil
}
func (f *fakeSpawner) Endpoint(id string) (string, bool) {
	if f.running[id] {
		return "http://127.0.0.1:9", true
	}
	return "", false
}
func (f *fakeSpawner) Running(id string) bool {
	f.perCalls.Add(1)
	return f.running[id]
}
func (f *fakeSpawner) RunningSet(context.Context) (map[string]bool, error) {
	f.listCalls.Add(1)
	if f.listErr != nil {
		return nil, f.listErr
	}
	out := make(map[string]bool, len(f.running))
	for id, r := range f.running {
		if r {
			out[id] = true
		}
	}
	return out, nil
}
func (f *fakeSpawner) WaitExit(context.Context, string)   {}
func (f *fakeSpawner) Stop(context.Context, string) error { return nil }
func (f *fakeSpawner) CloseAll() error                    { return nil }

// plainSpawner implements hub.Spawner WITHOUT RunningSetProvider, for the
// per-session Running fallback path.
type plainSpawner struct {
	running  map[string]bool
	perCalls atomic.Int64
}

func (f *plainSpawner) Spawn(context.Context, SpawnSpec) (string, error) {
	return "http://127.0.0.1:9", nil
}
func (f *plainSpawner) Endpoint(id string) (string, bool) {
	if f.running[id] {
		return "http://127.0.0.1:9", true
	}
	return "", false
}
func (f *plainSpawner) Running(id string) bool {
	f.perCalls.Add(1)
	return f.running[id]
}
func (f *plainSpawner) WaitExit(context.Context, string)   {}
func (f *plainSpawner) Stop(context.Context, string) error { return nil }
func (f *plainSpawner) CloseAll() error                    { return nil }

func seedMeta(t *testing.T, store sessions.Store, m sessions.Metadata) {
	t.Helper()
	b, err := json.MarshalIndent(&m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(m.SessionID), append(b, '\n'), sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

func getSessions(t *testing.T, url string) []sessions.Metadata {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET %s = %d: %s", url, resp.StatusCode, string(b))
	}
	var out struct {
		Sessions []sessions.Metadata `json:"sessions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out.Sessions
}

func findSession(list []sessions.Metadata, id string) (sessions.Metadata, bool) {
	for _, m := range list {
		if m.SessionID == id {
			return m, true
		}
	}
	return sessions.Metadata{}, false
}

// TestListSessionsServedFromCacheAfterWarmup verifies that the first list
// hydrates the in-memory index with one Get per metadata object, every
// subsequent list serves entirely from the cache, and the batch RunningSet
// (not per-session Running) feeds the running flags.
func TestListSessionsServedFromCacheAfterWarmup(t *testing.T) {
	store := newCountingStore(t)
	seedMeta(t, store, sessions.Metadata{SessionID: "sess-live", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive, StartedAt: "2026-01-01T00:00:00Z"})
	seedMeta(t, store, sessions.Metadata{SessionID: "sess-closed", SessionKind: sessions.KindInteractive, Status: sessions.StatusClosed, StartedAt: "2026-01-02T00:00:00Z"})
	seedMeta(t, store, sessions.Metadata{SessionID: "sess-arc", SessionKind: sessions.KindReview, Status: sessions.StatusActive, StartedAt: "2026-01-03T00:00:00Z"})

	sp := &fakeSpawner{running: map[string]bool{"sess-live": true, "sess-closed": true, "sess-arc": true}}
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	list := getSessions(t, ts.URL+"/api/sessions")
	if len(list) != 3 {
		t.Fatalf("list len = %d, want 3", len(list))
	}
	if got := store.metadataGets.Load(); got != 3 {
		t.Fatalf("metadata Gets after warm-up list = %d, want 3 (one per session)", got)
	}
	if got := sp.listCalls.Load(); got != 1 {
		t.Fatalf("RunningSet calls = %d, want 1 (batch lookup)", got)
	}
	if got := sp.perCalls.Load(); got != 0 {
		t.Fatalf("per-session Running calls = %d, want 0 when RunningSet is available", got)
	}

	if m, ok := findSession(list, "sess-live"); !ok || !m.Running || m.Status != sessions.StatusActive {
		t.Fatalf("sess-live = %+v (ok=%v), want running active", m, ok)
	}
	// Closed and automated sessions never have interactive sandbox pods:
	// they are excluded from the running set even when the spawner reports them.
	if m, ok := findSession(list, "sess-closed"); !ok || m.Running {
		t.Fatalf("sess-closed = %+v (ok=%v), want running=false", m, ok)
	}
	if m, ok := findSession(list, "sess-arc"); !ok || m.Running {
		t.Fatalf("sess-arc = %+v (ok=%v), want running=false (automated kind)", m, ok)
	}

	// Second list: served entirely from the cache.
	list = getSessions(t, ts.URL+"/api/sessions")
	if len(list) != 3 {
		t.Fatalf("list len after warm-up = %d, want 3", len(list))
	}
	if got := store.metadataGets.Load(); got != 3 {
		t.Fatalf("metadata Gets after second list = %d, want 3 (zero extra store reads)", got)
	}
}

// TestMetadataCacheWriteThrough verifies that create, daemon ingest, and
// archive write paths update the in-memory index, so list and single-session
// reads see them without any extra store reads.
func TestMetadataCacheWriteThrough(t *testing.T) {
	store := newCountingStore(t)
	seedMeta(t, store, sessions.Metadata{SessionID: "sess-live", SessionName: "orig", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive, StartedAt: "2026-01-01T00:00:00Z"})

	sp := &fakeSpawner{running: map[string]bool{"sess-live": true}}
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog(), ArchiveSinkToken: "sink-tok"})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	_ = getSessions(t, ts.URL+"/api/sessions") // warm the index
	before := store.metadataGets.Load()

	// 1. Create via API.
	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"name": "created", "toolchain": "golang"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d", resp.StatusCode)
	}
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if m, ok := findSession(getSessions(t, ts.URL+"/api/sessions"), created.SessionID); !ok || m.SessionName != "created" {
		t.Fatalf("created session not served from cache: %+v (ok=%v)", m, ok)
	}

	// 2. Daemon ingest (PUT metadata.json with the scoped token).
	tok := srv.tokens.Issue("sess-live")
	metaBody, _ := json.Marshal(sessions.Metadata{SessionID: "sess-live", SessionName: "ingested", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/sess-live/objects/metadata.json", bytes.NewReader(metaBody))
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	if r, err := http.DefaultClient.Do(req); err != nil {
		t.Fatal(err)
	} else {
		_ = r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("ingest status = %d", r.StatusCode)
		}
	}
	gResp, err := http.Get(ts.URL + "/api/sessions/sess-live")
	if err != nil {
		t.Fatal(err)
	}
	var got sessions.Metadata
	if err := json.NewDecoder(gResp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	_ = gResp.Body.Close()
	if got.SessionName != "ingested" {
		t.Fatalf("ingested session_name = %q, want ingested (write-through)", got.SessionName)
	}

	// 3. Archive ingest (agentrunner multipart sink).
	var form bytes.Buffer
	mw := multipart.NewWriter(&form)
	part, err := mw.CreateFormFile("metadata", "metadata.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write([]byte(`{"session_id":"sess-arc-1","session_kind":"review","session_name":"arc","verdict":"approved","end_reason":"closed"}`)); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	aReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/internal/archive", &form)
	aReq.Header.Set("Authorization", "Bearer sink-tok")
	aReq.Header.Set("Content-Type", mw.FormDataContentType())
	if r, err := http.DefaultClient.Do(aReq); err != nil {
		t.Fatal(err)
	} else {
		_ = r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("archive status = %d", r.StatusCode)
		}
	}
	if m, ok := findSession(getSessions(t, ts.URL+"/api/sessions"), "sess-arc-1"); !ok || m.Status != sessions.StatusClosed || m.Verdict != "approved" {
		t.Fatalf("archived session not served from cache: %+v (ok=%v)", m, ok)
	}

	// 4. Single-session read-through on a store read (session written
	// directly behind the hub's back, e.g. by another writer).
	seedMeta(t, store, sessions.Metadata{SessionID: "sess-direct", SessionName: "direct", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused})
	if r, err := http.Get(ts.URL + "/api/sessions/sess-direct"); err != nil {
		t.Fatal(err)
	} else {
		_ = r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("get sess-direct = %d, want 200 via read-through", r.StatusCode)
		}
	}
	if got := store.metadataGets.Load(); got != before+1 {
		t.Fatalf("metadata Gets = %d, want %d (one read-through Get for the unknown session only)", got, before+1)
	}
}

// TestRunningSetFallback verifies the per-session Running fallback for
// spawners without RunningSetProvider, and that a failing RunningSet also
// falls back. Closed sessions are never probed in either mode.
func TestRunningSetFallback(t *testing.T) {
	t.Run("spawner without RunningSetProvider", func(t *testing.T) {
		store := newCountingStore(t)
		seedMeta(t, store, sessions.Metadata{SessionID: "sess-live", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})
		seedMeta(t, store, sessions.Metadata{SessionID: "sess-closed", SessionKind: sessions.KindInteractive, Status: sessions.StatusClosed})

		sp := &plainSpawner{running: map[string]bool{"sess-live": true, "sess-closed": true}}
		srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		list := getSessions(t, ts.URL+"/api/sessions")
		if m, ok := findSession(list, "sess-live"); !ok || !m.Running {
			t.Fatalf("sess-live = %+v (ok=%v), want running via per-session fallback", m, ok)
		}
		if m, ok := findSession(list, "sess-closed"); !ok || m.Running {
			t.Fatalf("sess-closed = %+v (ok=%v), want running=false", m, ok)
		}
		// Only the non-closed candidate is probed.
		if got := sp.perCalls.Load(); got != 1 {
			t.Fatalf("per-session Running calls = %d, want 1 (closed sessions are never probed)", got)
		}
	})

	t.Run("failing RunningSet falls back", func(t *testing.T) {
		store := newCountingStore(t)
		seedMeta(t, store, sessions.Metadata{SessionID: "sess-live", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})

		sp := &fakeSpawner{running: map[string]bool{"sess-live": true}, listErr: errors.New("api server unavailable")}
		srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		list := getSessions(t, ts.URL+"/api/sessions")
		if m, ok := findSession(list, "sess-live"); !ok || !m.Running {
			t.Fatalf("sess-live = %+v (ok=%v), want running via fallback after RunningSet error", m, ok)
		}
		if got := sp.perCalls.Load(); got != 1 {
			t.Fatalf("per-session Running calls = %d, want 1 (fallback after RunningSet error)", got)
		}
	})
}

// postJSONRaw posts a JSON body and returns the response for the caller to
// consume (avoids importing the hub_test helpers).
func postJSONRaw(t *testing.T, url string, body any) *http.Response {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return resp
}
