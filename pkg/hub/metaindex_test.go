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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// flakyStore fails Gets for keys in fail until the test clears them.
type flakyStore struct {
	sessions.Store
	mu   sync.Mutex
	fail map[string]bool
}

func (f *flakyStore) Get(ctx context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	bad := f.fail[key]
	f.mu.Unlock()
	if bad {
		return nil, errors.New("transient store error")
	}
	return f.Store.Get(ctx, key)
}

// slowStore delays metadata Gets so hydration runs while other callers wait.
type slowStore struct {
	sessions.Store
	delay time.Duration
}

func (s *slowStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, "/metadata.json") {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.Store.Get(ctx, key)
}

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
	t.Parallel()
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
	t.Parallel()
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
	// Let the request-detached provisioning settle before the test ends
	// (issue #348). This fakeSpawner never marks sessions running, so the
	// transition lands as active-then-downgraded: poll until it is no longer
	// starting rather than pinning the post-normalization value.
	provDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(provDeadline) {
		if m, ok := findSession(getSessions(t, ts.URL+"/api/sessions"), created.SessionID); ok && m.Status != sessions.StatusStarting {
			break
		}
		time.Sleep(10 * time.Millisecond)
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
	if got := store.metadataGets.Load(); got != before+2 {
		t.Fatalf("metadata Gets = %d, want %d (one archive-handler read for wip-patch linkage preservation + one read-through Get for the unknown session)", got, before+2)
	}
}

// TestRunningSetFallback verifies the per-session Running fallback for
// spawners without RunningSetProvider, and that a failing RunningSet also
// falls back. Closed sessions are never probed in either mode.
func TestRunningSetFallback(t *testing.T) {
	t.Parallel()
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

// TestHydrationMergeKeepsConcurrentWriteThrough verifies that hydration merges
// into the existing index instead of replacing it, so a session written via
// saveMetadata while the first list hydrates is not erased from the index.
func TestHydrationMergeKeepsConcurrentWriteThrough(t *testing.T) {
	t.Parallel()
	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// The store holds an older snapshot of sess-a and a second session.
	seedMeta(t, ds, sessions.Metadata{SessionID: "sess-a", SessionName: "old", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})
	seedMeta(t, ds, sessions.Metadata{SessionID: "sess-b", SessionName: "b", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused})

	srv := NewServer(Config{Store: ds, Spawner: &fakeSpawner{running: map[string]bool{}}, Catalog: piconfig.DefaultCatalog()})
	// Simulate a write-through that landed after hydration's store sweep
	// started: the in-memory copy is newer than the store snapshot. Saving
	// through the state layer installs the write-through in the index.
	newer := sessions.Metadata{SessionID: "sess-a", SessionName: "new", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive}
	if err := srv.state.Save(context.Background(), &newer); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	metas := srv.listSessionMetas(ctx)
	if len(metas) != 2 {
		t.Fatalf("listSessionMetas len = %d, want 2", len(metas))
	}
	var a, b sessions.Metadata
	for _, m := range metas {
		switch m.SessionID {
		case "sess-a":
			a = m
		case "sess-b":
			b = m
		}
	}
	if a.SessionName != "new" {
		t.Fatalf("sess-a session_name = %q, want the newer write-through value kept (hydration must merge, not replace)", a.SessionName)
	}
	if b.SessionName != "b" {
		t.Fatalf("sess-b missing from hydrated index: %+v", b)
	}
}

// TestHydrationRetriesAfterPartialFailure verifies that a failed store read
// keeps the index unloaded (lists return nil / 5xx) and that the next list
// re-hydrates successfully once the store recovers.
func TestHydrationRetriesAfterPartialFailure(t *testing.T) {
	t.Parallel()
	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, ds, sessions.Metadata{SessionID: "sess-a", SessionName: "a", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})
	seedMeta(t, ds, sessions.Metadata{SessionID: "sess-b", SessionName: "b", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})

	store := &flakyStore{Store: ds, fail: map[string]bool{sessions.MetadataKey("sess-b"): true}}
	st := state.NewBlobStateStore(store, state.WithHydrationCooldown(100*time.Millisecond))
	srv := NewServer(Config{Store: store, StateStore: st, Spawner: &fakeSpawner{running: map[string]bool{}}, Catalog: piconfig.DefaultCatalog()})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if metas := srv.listSessionMetas(ctx); metas != nil {
		t.Fatalf("listSessionMetas = %d sessions, want nil while a metadata Get is failing", len(metas))
	}

	// The index must not have been marked loaded; after the short
	// post-failure cooldown it re-hydrates and recovers.
	store.mu.Lock()
	store.fail = map[string]bool{}
	store.mu.Unlock()

	// Poll instead of sleeping out the fixed cooldown: lists inside the
	// cooldown fail fast (return nil) without re-sweeping the store.
	var metas []sessions.Metadata
	deadline := time.Now().Add(5 * time.Second)
	for {
		metas = srv.listSessionMetas(ctx)
		if len(metas) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("listSessionMetas after recovery = %d, want 2 (index must retry the failed hydration)", len(metas))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// notFoundStore fails Gets for keys in notFound with sessions.ErrNotFound
// (what every real Store implementation returns for a missing object).
type notFoundStore struct {
	sessions.Store
	notFound map[string]bool
}

func (n *notFoundStore) Get(ctx context.Context, key string) ([]byte, error) {
	if n.notFound[key] {
		return nil, sessions.ErrNotFound
	}
	return n.Store.Get(ctx, key)
}

// TestHydrationVanishedKeyDoesNotBlockLoading verifies that a key present in
// the store List but gone by Get time (sessions.ErrNotFound, as every store
// implementation reports it) is not counted as a store failure: the index
// still loads and serves the surviving sessions.
func TestHydrationVanishedKeyDoesNotBlockLoading(t *testing.T) {
	t.Parallel()
	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, ds, sessions.Metadata{SessionID: "sess-a", SessionName: "a", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})
	seedMeta(t, ds, sessions.Metadata{SessionID: "sess-b", SessionName: "b", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})

	// The store lists the key but its Get returns not-found (deleted between
	// List and Get).
	store := &notFoundStore{Store: ds, notFound: map[string]bool{sessions.MetadataKey("sess-b"): true}}
	srv := NewServer(Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}, Catalog: piconfig.DefaultCatalog()})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	metas := srv.listSessionMetas(ctx)
	if metas == nil {
		t.Fatal("listSessionMetas = nil, want the index loaded despite the vanished key (ErrNotFound must not count as a store failure)")
	}
	if len(metas) != 1 || metas[0].SessionID != "sess-a" {
		t.Fatalf("listSessionMetas = %+v, want exactly sess-a (the vanished key dropped, not a permanent unload)", metas)
	}
	// The index is loaded: no re-hydration churn, later lists are stable.
	if got := srv.listSessionMetas(ctx); len(got) != 1 {
		t.Fatalf("second listSessionMetas = %d sessions, want 1 (index must stay loaded)", len(got))
	}
}

// TestHydrationCooldownAfterFailedSweep verifies that a failed hydration
// puts the index into a short cooldown: subsequent list requests fail fast
// without re-sweeping the degraded store, and the index re-hydrates (and
// recovers) once the cooldown expires.
func TestHydrationCooldownAfterFailedSweep(t *testing.T) {
	t.Parallel()
	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, ds, sessions.Metadata{SessionID: "sess-a", SessionName: "a", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})
	seedMeta(t, ds, sessions.Metadata{SessionID: "sess-b", SessionName: "b", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive})

	flaky := &flakyStore{Store: ds, fail: map[string]bool{
		sessions.MetadataKey("sess-a"): true,
		sessions.MetadataKey("sess-b"): true,
	}}
	store := &countingStore{Store: flaky}
	st := state.NewBlobStateStore(store, state.WithHydrationCooldown(150*time.Millisecond))
	srv := NewServer(Config{Store: store, StateStore: st, Spawner: &fakeSpawner{running: map[string]bool{}}, Catalog: piconfig.DefaultCatalog()})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// First list runs the sweep; it fails and starts the cooldown.
	if metas := srv.listSessionMetas(ctx); metas != nil {
		t.Fatalf("listSessionMetas = %d sessions, want nil while the store fails", len(metas))
	}
	getsAfterFirst := store.metadataGets.Load()
	if getsAfterFirst != 2 {
		t.Fatalf("store Gets after first sweep = %d, want 2", getsAfterFirst)
	}

	// Within the cooldown: fail fast, no new sweep.
	if metas := srv.listSessionMetas(ctx); metas != nil {
		t.Fatalf("listSessionMetas = %d sessions, want nil during the cooldown", len(metas))
	}
	if got := store.metadataGets.Load(); got != getsAfterFirst {
		t.Fatalf("store Gets during cooldown = %d, want %d (no re-sweep of a degraded store)", got, getsAfterFirst)
	}

	// After the cooldown, with the store recovered: re-hydrate fully.
	flaky.mu.Lock()
	flaky.fail = nil
	flaky.mu.Unlock()
	// Poll instead of sleeping out the fixed cooldown: lists inside the
	// cooldown fail fast (return nil) without re-sweeping the store.
	var metas []sessions.Metadata
	deadline := time.Now().Add(5 * time.Second)
	for {
		metas = srv.listSessionMetas(ctx)
		if len(metas) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("listSessionMetas after cooldown + recovery = %d, want 2", len(metas))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestConcurrentListCallersWaitForHydration verifies that list callers that
// arrive while the first hydration is in flight wait for it (bounded by the
// hydration's own timeout) instead of returning nil / 500.
func TestConcurrentListCallersWaitForHydration(t *testing.T) {
	t.Parallel()
	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		seedMeta(t, ds, sessions.Metadata{
			SessionID:   "sess-" + string(rune('a'+i)),
			SessionName: "n", SessionKind: sessions.KindInteractive,
			Status: sessions.StatusActive,
		})
	}
	store := &slowStore{Store: ds, delay: 200 * time.Millisecond}
	srv := NewServer(Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}, Catalog: piconfig.DefaultCatalog()})

	results := make([][]sessions.Metadata, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			results[i] = srv.listSessionMetas(ctx)
		}(i)
	}
	wg.Wait()
	for i, metas := range results {
		if len(metas) != 3 {
			t.Fatalf("caller %d: listSessionMetas = %d, want 3 (must wait for in-flight hydration, not 500)", i, len(metas))
		}
	}
}
