package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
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
