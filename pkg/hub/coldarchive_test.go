package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// This file covers the Postgres-mode cold-archive mirror (Closes #178): with
// a non-blob state store wrapped in state.MirroringStateStore, active daemon
// flushes must produce zero metadata.json writes on the blob store, while
// terminal (closed) and archive-toggle transitions mirror exactly one
// metadata.json each — fail-open when the blob store is down.

// mirrorBlobStore wraps a DirStore and counts metadata.json Puts (the
// cold-archive mirror writes) while recording their bodies.
type mirrorBlobStore struct {
	sessions.Store
	mu           sync.Mutex
	metadataPuts int
	bodies       map[string][]byte
	failMetadata bool
}

func (b *mirrorBlobStore) Put(ctx context.Context, key string, data []byte, ct string) error {
	if strings.HasSuffix(key, "/metadata.json") {
		b.mu.Lock()
		if b.failMetadata {
			b.mu.Unlock()
			return errors.New("blob store down")
		}
		b.metadataPuts++
		if b.bodies == nil {
			b.bodies = map[string][]byte{}
		}
		b.bodies[key] = append([]byte(nil), data...)
		b.mu.Unlock()
	}
	return b.Store.Put(ctx, key, data, ct)
}

func (b *mirrorBlobStore) puts() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.metadataPuts
}

func (b *mirrorBlobStore) lastBody(t *testing.T, id string) sessions.Metadata {
	t.Helper()
	b.mu.Lock()
	body, ok := b.bodies[sessions.MetadataKey(id)]
	b.mu.Unlock()
	if !ok {
		t.Fatalf("no mirrored metadata.json for %s", id)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// noDaemonSpawner reports no running daemons and no endpoints, so close goes
// through the hub's direct finalize path.
type noDaemonSpawner struct{}

func (noDaemonSpawner) Spawn(context.Context, hub.SpawnSpec) (string, error) {
	return "", errors.New("noDaemonSpawner cannot spawn")
}
func (noDaemonSpawner) Endpoint(string) (string, bool)     { return "", false }
func (noDaemonSpawner) Running(string) bool                { return false }
func (noDaemonSpawner) WaitExit(context.Context, string)   {}
func (noDaemonSpawner) Stop(context.Context, string) error { return nil }
func (noDaemonSpawner) CloseAll() error                    { return nil }

// newMirrorServer wires a Server in Postgres-mirror mode: the inner state
// store is an in-memory store standing in for Postgres rows, and the blob
// store (hub.Config.Store) is the object store receiving the cold-archive
// mirror plus all non-metadata objects.
func newMirrorServer(t *testing.T, id string, meta sessions.Metadata, failBlob bool) (*httptest.Server, *mirrorBlobStore, sessions.Store) {
	t.Helper()
	inner, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	meta.Running = false
	seeded, err := json.Marshal(&meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := inner.Put(context.Background(), sessions.MetadataKey(id), append(seeded, '\n'), sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	blob, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	blobStore := &mirrorBlobStore{Store: blob, failMetadata: failBlob}
	srv := hub.NewServer(hub.Config{
		Store:   blobStore,
		Spawner: noDaemonSpawner{},
		StateStore: state.NewMirroringStateStore(
			state.NewBlobStateStore(inner), blobStore,
			func(string, ...any) {},
		),
		TokenLookup: func(string) (string, bool) { return "tok-mirror", true },
	})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	return ts, blobStore, inner
}

func flushMetadata(t *testing.T, tsURL, id string, body sessions.Metadata) *http.Response {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPut, tsURL+"/internal/sessions/"+id+"/objects/metadata.json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tok-mirror")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestColdArchiveMirrorNoBlobWriteOnActiveFlush(t *testing.T) {
	t.Parallel()
	id := "s-mirror-active"
	ts, blob, _ := newMirrorServer(t, id, sessions.Metadata{
		SessionID: id, Status: sessions.StatusActive, Repo: "org/repo",
	}, false)

	// An active daemon flush (and a follow-up) must not touch the blob store.
	for _, turns := range []int{1, 2} {
		resp := flushMetadata(t, ts.URL, id, sessions.Metadata{
			SessionID: id, Status: sessions.StatusActive, Repo: "org/repo", Turns: turns,
		})
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("flush status = %d", resp.StatusCode)
		}
	}
	if n := blob.puts(); n != 0 {
		t.Fatalf("active daemon flushes must produce zero metadata.json blob puts, got %d", n)
	}
}

func TestColdArchiveMirrorOnCloseAndArchiveToggle(t *testing.T) {
	t.Parallel()
	id := "s-mirror-close"
	ts, blob, inner := newMirrorServer(t, id, sessions.Metadata{
		SessionID: id, Status: sessions.StatusActive, Repo: "org/repo",
	}, false)

	// Direct finalize (no daemon): exactly one mirrored metadata.json, closed.
	resp := postJSON(t, ts.URL+"/api/sessions/"+id+"/close", map[string]any{})
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("close status = %d: %s", resp.StatusCode, body)
	}
	if n := blob.puts(); n != 1 {
		t.Fatalf("close must mirror exactly one metadata.json, got %d", n)
	}
	if got := blob.lastBody(t, id); got.Status != sessions.StatusClosed {
		t.Fatalf("mirrored status = %q, want closed", got.Status)
	}

	// Archive: one more mirror with Archived=true.
	resp = postJSON(t, ts.URL+"/api/sessions/"+id+"/archive", map[string]any{})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("archive status = %d", resp.StatusCode)
	}
	if n := blob.puts(); n != 2 {
		t.Fatalf("archive must mirror once more, got %d puts", n)
	}
	archived := blob.lastBody(t, id)
	if !archived.Archived || archived.ArchivedAt == "" {
		t.Fatalf("mirrored archive doc wrong: %+v", archived)
	}

	// Unarchive mirrors again in the other direction.
	resp = postJSON(t, ts.URL+"/api/sessions/"+id+"/unarchive", map[string]any{})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unarchive status = %d", resp.StatusCode)
	}
	if n := blob.puts(); n != 3 {
		t.Fatalf("unarchive must mirror again, got %d puts", n)
	}
	if got := blob.lastBody(t, id); got.Archived {
		t.Fatalf("unarchive mirror must have Archived=false: %+v", got)
	}

	// The authoritative state store reflects the same transitions.
	got, err := state.NewBlobStateStore(inner).Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != sessions.StatusClosed || got.Archived {
		t.Fatalf("inner state store mismatch: %+v", got)
	}
}

func TestColdArchiveMirrorDaemonClosedFlush(t *testing.T) {
	t.Parallel()
	id := "s-mirror-dcf"
	ts, blob, _ := newMirrorServer(t, id, sessions.Metadata{
		SessionID: id, Status: sessions.StatusActive, Repo: "org/repo",
	}, false)

	// Daemon closed-flush via ingest: exactly one mirror with status closed.
	resp := flushMetadata(t, ts.URL, id, sessions.Metadata{
		SessionID: id, Status: sessions.StatusClosed, Repo: "org/repo", EndReason: "closed",
	})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("closed flush status = %d", resp.StatusCode)
	}
	if n := blob.puts(); n != 1 {
		t.Fatalf("daemon closed flush must mirror exactly once, got %d", n)
	}
	if got := blob.lastBody(t, id); got.Status != sessions.StatusClosed {
		t.Fatalf("mirrored status = %q, want closed", got.Status)
	}
}

func TestColdArchiveMirrorFailOpen(t *testing.T) {
	t.Parallel()
	id := "s-mirror-fo"
	ts, _, inner := newMirrorServer(t, id, sessions.Metadata{
		SessionID: id, Status: sessions.StatusActive, Repo: "org/repo",
	}, true /* blob metadata Puts fail */)

	// Close with the blob mirror failing: still 200, state store still closed.
	resp := postJSON(t, ts.URL+"/api/sessions/"+id+"/close", map[string]any{})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("close with failing mirror status = %d, want 200", resp.StatusCode)
	}
	// Archive with the blob mirror failing: still 200, state store archived.
	resp = postJSON(t, ts.URL+"/api/sessions/"+id+"/archive", map[string]any{})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("archive with failing mirror status = %d, want 200", resp.StatusCode)
	}
	got, err := state.NewBlobStateStore(inner).Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != sessions.StatusClosed || !got.Archived {
		t.Fatalf("state store not updated under fail-open: %+v", got)
	}
}
