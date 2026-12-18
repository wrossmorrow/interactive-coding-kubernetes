package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func newArchiveTestServer(t *testing.T, store *sessions.DirStore, running map[string]bool) (*hub.Server, http.Handler) {
	t.Helper()
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: running}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	return srv, srv.Routes()
}

func postArchiveEndpoint(t *testing.T, h http.Handler, id, verb string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/sessions/"+id+"/"+verb, strings.NewReader(""))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestArchiveUnarchiveEndpoints(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-archive-1",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8s-agents",
	})
	_, h := newArchiveTestServer(t, store, map[string]bool{})

	// archive: happy path
	w := postArchiveEndpoint(t, h, "sess-archive-1", "archive")
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d: %s", w.Code, w.Body.String())
	}
	var got sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !got.Archived {
		t.Fatalf("archived = false after archive (%s)", w.Body.String())
	}
	if got.ArchivedAt == "" {
		t.Fatalf("archived_at empty after archive (%s)", w.Body.String())
	}
	b, err := store.Get(context.Background(), sessions.MetadataKey("sess-archive-1"))
	if err != nil {
		t.Fatal(err)
	}
	var persisted sessions.Metadata
	if err := json.Unmarshal(b, &persisted); err != nil {
		t.Fatal(err)
	}
	if !persisted.Archived || persisted.ArchivedAt == "" {
		t.Fatalf("persisted archived = %v at %q", persisted.Archived, persisted.ArchivedAt)
	}

	// unarchive: restores clean metadata
	w = postArchiveEndpoint(t, h, "sess-archive-1", "unarchive")
	if w.Code != http.StatusOK {
		t.Fatalf("unarchive status = %d: %s", w.Code, w.Body.String())
	}
	var unarchived sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &unarchived); err != nil {
		t.Fatal(err)
	}
	got = unarchived
	if got.Archived || got.ArchivedAt != "" {
		t.Fatalf("after unarchive: archived=%v archived_at=%q (%s)", got.Archived, got.ArchivedAt, w.Body.String())
	}

	// 404 unknown session
	w = postArchiveEndpoint(t, h, "sess-nope", "archive")
	if w.Code != http.StatusNotFound {
		t.Fatalf("unknown archive status = %d: %s", w.Code, w.Body.String())
	}
}

func TestArchiveRejectsRunningSession(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-archive-running",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
	})
	_, h := newArchiveTestServer(t, store, map[string]bool{"sess-archive-running": true})

	w := postArchiveEndpoint(t, h, "sess-archive-running", "archive")
	if w.Code != http.StatusConflict {
		t.Fatalf("running archive status = %d, want 409: %s", w.Code, w.Body.String())
	}

	// The archived flag must remain unset.
	b, err := store.Get(context.Background(), sessions.MetadataKey("sess-archive-running"))
	if err != nil {
		t.Fatal(err)
	}
	var persisted sessions.Metadata
	if err := json.Unmarshal(b, &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.Archived {
		t.Fatalf("archived = true despite 409 (%s)", b)
	}
}

// TestDaemonFlushPreservesArchived verifies the hub-owned archived flag
// survives a daemon metadata flush (daemons never carry the field).
func TestDaemonFlushPreservesArchived(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := sessions.Metadata{
		SessionID:   "sess-archive-flush",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8s-agents",
		Archived:    true,
		ArchivedAt:  "2025-01-02T03:04:05Z",
	}
	seedSessionMeta(t, store, seed)

	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == seed.SessionID {
				return "tok-archive", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	body, _ := json.Marshal(map[string]any{
		"session_id":   seed.SessionID,
		"session_kind": "interactive",
		"status":       "closed",
		"repo":         "wrossmorrow/k8s-agents",
	})
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+seed.SessionID+"/objects/metadata.json", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok-archive")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ingest status = %d", resp.StatusCode)
	}

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var got sessions.Metadata
	_ = json.Unmarshal(gotBytes, &got)
	if !got.Archived {
		t.Fatalf("archived = false after daemon flush")
	}
	if got.ArchivedAt != "2025-01-02T03:04:05Z" {
		t.Fatalf("archived_at = %q, want preserved", got.ArchivedAt)
	}
}

// TestDaemonFlushPreservesTerminalOutcome verifies the archive-reported
// terminal outcome (error/exit_code) survives a daemon metadata flush: the
// daemon never carries those fields, so a flush with empty values must not
// wipe an outcome recorded by POST /internal/archive.
func TestDaemonFlushPreservesTerminalOutcome(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := sessions.Metadata{
		SessionID:   "sess-outcome-flush",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8s-agents",
		Error:       "timeout",
		ExitCode:    1,
	}
	seedSessionMeta(t, store, seed)

	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == seed.SessionID {
				return "tok-outcome", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	body, _ := json.Marshal(map[string]any{
		"session_id":   seed.SessionID,
		"session_kind": "review",
		"status":       "closed",
		"repo":         "wrossmorrow/k8s-agents",
	})
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+seed.SessionID+"/objects/metadata.json", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok-outcome")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ingest status = %d", resp.StatusCode)
	}

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var got sessions.Metadata
	_ = json.Unmarshal(gotBytes, &got)
	if got.Error != "timeout" {
		t.Fatalf("error = %q after daemon flush, want preserved", got.Error)
	}
	if got.ExitCode != 1 {
		t.Fatalf("exit_code = %d after daemon flush, want preserved", got.ExitCode)
	}
}

// recordingStore wraps a sessions.Store and records every Get call, so the
// archive-guard test can assert the running snapshot happens after metadata
// is loaded.
type recordingStore struct {
	sessions.Store
	gets atomic.Int64
}

func (r *recordingStore) Get(ctx context.Context, key string) ([]byte, error) {
	r.gets.Add(1)
	return r.Store.Get(ctx, key)
}

// loadOrderSpawner records whether the recording store has been queried when
// the archive guard calls Running.
type loadOrderSpawner struct {
	endpoint string
	store    *recordingStore
	ordered  *atomic.Bool
}

func (s *loadOrderSpawner) Spawn(context.Context, hub.SpawnSpec) (string, error) {
	return s.endpoint, nil
}
func (s *loadOrderSpawner) Endpoint(id string) (string, bool) { return "", false }
func (s *loadOrderSpawner) Running(id string) bool {
	s.ordered.Store(s.store.gets.Load() > 0)
	return false
}
func (s *loadOrderSpawner) WaitExit(context.Context, string)   {}
func (s *loadOrderSpawner) Stop(context.Context, string) error { return nil }
func (s *loadOrderSpawner) CloseAll() error                    { return nil }

// TestArchiveGuardSnapshotsRunningAfterLoad verifies the 409 guard snapshots
// running state under the state-layer update lock, after the metadata load —
// not before. A session that starts between the snapshot and the save must
// not be archivable.
func TestArchiveGuardSnapshotsRunningAfterLoad(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-archive-order",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8s-agents",
	})
	rec := &recordingStore{Store: store}
	ordered := &atomic.Bool{}
	spawner := &loadOrderSpawner{endpoint: "http://127.0.0.1:9999", store: rec, ordered: ordered}
	srv := hub.NewServer(hub.Config{Store: rec, Spawner: spawner})

	w := postArchiveEndpoint(t, srv.Routes(), "sess-archive-order", "archive")
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d: %s", w.Code, w.Body.String())
	}
	if !ordered.Load() {
		t.Fatal("running snapshot was taken before metadata was loaded; the guard is not serialized with the load/mutate/save")
	}
	if rec.gets.Load() < 1 {
		t.Fatal("expected metadata load before running snapshot")
	}
}

// TestArchiveUpdateCannotForgeSubmittedDrafts mirrors
// TestDaemonFlushCannotForgeSubmittedDrafts for the /internal/archive path:
// the finalize path rebuilds Metadata from the archive payload, so the
// hub-owned planner draft-submission ledger (issue #594) must be carried over
// from the stored record — an archive update (final or active resync) must
// not wipe it, and a payload carrying submitted_drafts must never seed or
// forge the ledger.
func TestArchiveUpdateCannotForgeSubmittedDrafts(t *testing.T) {
	t.Parallel()
	const token = "sink-secret-token"

	forgedDrafts := []map[string]any{
		{"title": "forged draft", "issue_number": 999, "html_url": "https://example.invalid/forged", "solve_dispatched": true},
	}

	postArchive := func(t *testing.T, h http.Handler, sessionID, status string, withForgedDrafts bool) {
		t.Helper()
		meta := archiveMeta(sessionID, status)
		meta["session_kind"] = "planner"
		if withForgedDrafts {
			meta["submitted_drafts"] = forgedDrafts
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, buildArchiveMultipart(t, token, meta, ""))
		if rec.Code != http.StatusOK {
			t.Fatalf("archive status = %d: %s", rec.Code, rec.Body.String())
		}
	}

	loadMeta := func(t *testing.T, store sessions.Store, sessionID string) sessions.Metadata {
		t.Helper()
		b, err := store.Get(context.Background(), sessions.MetadataKey(sessionID))
		if err != nil {
			t.Fatal(err)
		}
		var got sessions.Metadata
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		return got
	}

	t.Run("archive update preserves the hub ledger", func(t *testing.T) {
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seedSessionMeta(t, store, sessions.Metadata{
			SessionID:   "sess-archive-drafts-a",
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusActive,
			Repo:        "owner/name",
			SubmittedDrafts: []sessions.SubmittedDraft{
				{Title: "Draft A", IssueNumber: 100, SolveDispatched: true},
			},
		})
		srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: token})
		h := srv.Routes()

		// Active resync then final archive, both with a forged ledger payload.
		postArchive(t, h, "sess-archive-drafts-a", "active", true)
		got := loadMeta(t, store, "sess-archive-drafts-a")
		if len(got.SubmittedDrafts) != 1 || got.SubmittedDrafts[0].IssueNumber != 100 {
			t.Fatalf("SubmittedDrafts after active resync = %+v, want the hub ledger entry #100", got.SubmittedDrafts)
		}
		postArchive(t, h, "sess-archive-drafts-a", "closed", true)
		got = loadMeta(t, store, "sess-archive-drafts-a")
		if len(got.SubmittedDrafts) != 1 || got.SubmittedDrafts[0].IssueNumber != 100 {
			t.Fatalf("SubmittedDrafts after finalize = %+v, want the hub ledger entry #100", got.SubmittedDrafts)
		}
		if got.SubmittedDrafts[0].Title != "Draft A" || got.SubmittedDrafts[0].SolveDispatched != true {
			t.Fatalf("SubmittedDrafts[0] = %+v, want Title=\"Draft A\" SolveDispatched=true", got.SubmittedDrafts[0])
		}
	})

	t.Run("first archive cannot seed a ledger from the payload", func(t *testing.T) {
		const sessionID = "sess-archive-drafts-b"
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: token})
		postArchive(t, srv.Routes(), sessionID, "closed", true)
		got := loadMeta(t, store, sessionID)
		if len(got.SubmittedDrafts) != 0 {
			t.Fatalf("SubmittedDrafts = %+v, want empty (archive payload must not seed the ledger)", got.SubmittedDrafts)
		}
	})
}
