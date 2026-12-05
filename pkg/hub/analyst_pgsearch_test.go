package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// memSessionState is an in-memory SessionStateStore standing in for the
// Postgres backend: metadata lives only here, and the cold-archive mirror
// (MirroringStateStore) copies terminal transitions to the blob store.
type memSessionState struct {
	mu   sync.Mutex
	meta map[string]sessions.Metadata
}

func newMemSessionState() *memSessionState {
	return &memSessionState{meta: map[string]sessions.Metadata{}}
}

func (m *memSessionState) Get(_ context.Context, id string) (*sessions.Metadata, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp, ok := m.meta[id]
	if !ok {
		return nil, sessions.ErrNotFound
	}
	return &cp, nil
}

func (m *memSessionState) List(_ context.Context) ([]sessions.Metadata, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]sessions.Metadata, 0, len(m.meta))
	for _, v := range m.meta {
		out = append(out, v)
	}
	return out, nil
}

func (m *memSessionState) Save(_ context.Context, meta *sessions.Metadata) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := *meta
	cp.Running = false
	m.meta[cp.SessionID] = cp
	return nil
}

func (m *memSessionState) Update(_ context.Context, id string, fn func(existing *sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var existing *sessions.Metadata
	if cp, ok := m.meta[id]; ok {
		existing = &cp
	}
	out, err := fn(existing)
	if err != nil {
		return nil, err
	}
	if out != nil {
		cp := *out
		cp.Running = false
		m.meta[cp.SessionID] = cp
	}
	return out, nil
}

func (m *memSessionState) Close() error { return nil }

// TestAnalystSearchCoversStateLayerSessions pins that the analyst metadata
// search follows the state layer: under the Postgres backend (modeled here by
// an in-memory state store wrapped in the cold-archive mirror) active
// sessions never mirror metadata.json to the blob store, yet must remain
// searchable. The pre-fix search listed sessions/*/metadata.json from the
// blob store directly and would miss sess-pg-live entirely.
func TestAnalystSearchCoversStateLayerSessions(t *testing.T) {
	t.Parallel()
	blobs, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mem := newMemSessionState()
	// Postgres-mode wiring: state authority in memory, blob store holds only
	// cold-archived mirrors plus transcript objects.
	stateStore := state.NewMirroringStateStore(mem, blobs, nil)

	var issuedAnalystTok string
	srv := hub.NewServer(hub.Config{
		Store:       blobs,
		StateStore:  stateStore,
		TokenLookup: func(string) (string, bool) { return "", false },
		AnalystTokenLookup: func(id string) (string, bool) {
			if id == "sess-analyst-1" {
				return issuedAnalystTok, issuedAnalystTok != ""
			}
			return "", false
		},
	})
	issuedAnalystTok = "an_sess-analyst-1.readonlytok"

	// Active session: state layer only (never mirrored to blobs), transcript
	// in the blob store.
	if err := stateStore.Save(context.Background(), &sessions.Metadata{
		SessionID:   "sess-pg-live",
		SessionName: "zeppelin deploy",
		Repo:        "wrossmorrow/k8s-agents",
		Status:      sessions.StatusActive,
		UpdatedAt:   "2026-12-05T10:00:00Z",
	}); err != nil {
		t.Fatal(err)
	}
	gzLive, _ := sessions.GzipBytes([]byte(`{"type":"message","message":{"role":"user","content":[{"type":"text","text":"investigate the dirichlet retry path"}]}}` + "\n"))
	if err := blobs.Put(context.Background(), sessions.PartKey("sess-pg-live", 0), gzLive, sessions.PartContentType); err != nil {
		t.Fatal(err)
	}

	// Closed session: mirrored to the blob store by the cold-archive mirror.
	if err := stateStore.Save(context.Background(), &sessions.Metadata{
		SessionID:   "sess-pg-archived",
		SessionName: "cold archive",
		Repo:        "wrossmorrow/k8s-agents",
		Status:      sessions.StatusClosed,
		Verdict:     "APPROVE",
		UpdatedAt:   "2026-12-05T11:00:00Z",
	}); err != nil {
		t.Fatal(err)
	}

	// Sanity: the mirror only writes terminal transitions, so the active
	// session's metadata.json must be absent from the blob store — this is
	// exactly the state the pre-fix blob scan could not see.
	if _, err := blobs.Get(context.Background(), sessions.MetadataKey("sess-pg-live")); err == nil {
		t.Fatal("active session metadata unexpectedly mirrored to blob store")
	}
	if _, err := blobs.Get(context.Background(), sessions.MetadataKey("sess-pg-archived")); err != nil {
		t.Fatalf("closed session metadata not mirrored to blob store: %v", err)
	}

	h := srv.Routes()
	search := func(q string) struct {
		Hits []struct {
			SessionID string   `json:"session_id"`
			Snippets  []string `json:"snippets"`
		} `json:"hits"`
	} {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/internal/analyst/search?q="+url.QueryEscape(q), nil)
		r.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("analyst search %s status = %d: %s", q, w.Code, w.Body.String())
		}
		var out struct {
			Hits []struct {
				SessionID string   `json:"session_id"`
				Snippets  []string `json:"snippets"`
			} `json:"hits"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	// 1. Transcript-only hit on the active (never-mirrored) session.
	live := search("dirichlet")
	if len(live.Hits) != 1 || live.Hits[0].SessionID != "sess-pg-live" {
		t.Fatalf("active-session transcript search hits = %+v, want sess-pg-live", live.Hits)
	}

	// 2. Metadata hit on the active session (state layer, no blob doc).
	liveMeta := search("zeppelin")
	if len(liveMeta.Hits) != 1 || liveMeta.Hits[0].SessionID != "sess-pg-live" {
		t.Fatalf("active-session metadata search hits = %+v, want sess-pg-live", liveMeta.Hits)
	}

	// 3. Metadata hit on the mirrored closed session still works.
	arch := search("cold archive")
	if len(arch.Hits) != 1 || arch.Hits[0].SessionID != "sess-pg-archived" {
		t.Fatalf("closed-session metadata search hits = %+v, want sess-pg-archived", arch.Hits)
	}
}
