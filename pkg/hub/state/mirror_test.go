package state

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// blobSpy is a sessions.Store that counts metadata.json Puts and records the
// last body written per key, so mirror tests can assert exactly which
// terminal documents were mirrored to the object store.
type blobSpy struct {
	sessions.Store
	metadataPuts int
	bodies       map[string][]byte
	failPuts     bool
}

func newBlobSpy(t *testing.T) *blobSpy {
	t.Helper()
	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return &blobSpy{Store: ds, bodies: map[string][]byte{}}
}

func (b *blobSpy) Put(ctx context.Context, key string, data []byte, ct string) error {
	if b.failPuts && strings.HasSuffix(key, "/metadata.json") {
		return errors.New("blob store down")
	}
	if strings.HasSuffix(key, "/metadata.json") {
		b.metadataPuts++
		if b.bodies == nil {
			b.bodies = map[string][]byte{}
		}
		b.bodies[key] = append([]byte(nil), data...)
	}
	return b.Store.Put(ctx, key, data, ct)
}

// newMirrorHarness wires a MirroringStateStore over an in-memory inner store
// (standing in for the Postgres rows) plus a blob spy for the cold archive.
func newMirrorHarness(t *testing.T) (*MirroringStateStore, *blobSpy) {
	t.Helper()
	inner := NewBlobStateStore(newMemStore())
	blob := newBlobSpy(t)
	return NewMirroringStateStore(inner, blob, func(string, ...any) {}), blob
}

func seedMirrorSession(t *testing.T, m *MirroringStateStore, meta sessions.Metadata) {
	t.Helper()
	meta.Running = false
	if err := m.Save(context.Background(), &meta); err != nil {
		t.Fatal(err)
	}
}

func TestColdArchiveTransitionMatrix(t *testing.T) {
	active := &sessions.Metadata{Status: sessions.StatusActive}
	closed := &sessions.Metadata{Status: sessions.StatusClosed}
	archActive := &sessions.Metadata{Status: sessions.StatusActive, Archived: true}
	archClosed := &sessions.Metadata{Status: sessions.StatusClosed, Archived: true}
	cases := []struct {
		name       string
		prev, next *sessions.Metadata
		want       bool
	}{
		{"create active: no mirror", nil, active, false},
		{"create already closed: mirror", nil, closed, true},
		{"active->active: no mirror", active, active, false},
		{"active->closed: mirror", active, closed, true},
		{"closed->closed: no mirror", closed, closed, false},
		{"needs-attention->closed: mirror", &sessions.Metadata{Status: sessions.StatusNeedsAttention}, closed, true},
		{"archive toggle on: mirror", active, archActive, true},
		{"archive toggle off: mirror", archActive, active, true},
		{"archive toggle on closed: mirror", closed, archClosed, true},
		{"archive unchanged closed: no mirror", archClosed, archClosed, false},
		{"nil next: no mirror", active, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := coldArchiveTransition(tc.prev, tc.next); got != tc.want {
				t.Fatalf("coldArchiveTransition(%+v, %+v) = %t, want %t", tc.prev, tc.next, got, tc.want)
			}
		})
	}
}

func TestMirrorNoBlobWriteOnActiveUpdates(t *testing.T) {
	m, blob := newMirrorHarness(t)
	ctx := context.Background()
	seedMirrorSession(t, m, sessions.Metadata{SessionID: "s-act", Status: sessions.StatusActive})
	if blob.metadataPuts != 0 {
		t.Fatalf("seeding an active session must not mirror, got %d puts", blob.metadataPuts)
	}
	// Active updates (daemon-flush style increments) never touch the blob.
	for i := 0; i < 3; i++ {
		_, err := m.Update(ctx, "s-act", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			existing.Turns++
			return existing, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if blob.metadataPuts != 0 {
		t.Fatalf("active updates must not mirror, got %d puts", blob.metadataPuts)
	}
	got, err := m.Get(ctx, "s-act")
	if err != nil || got.Turns != 3 {
		t.Fatalf("inner state not updated: %+v (%v)", got, err)
	}
}

func TestMirrorOnCloseTransition(t *testing.T) {
	m, blob := newMirrorHarness(t)
	ctx := context.Background()
	seedMirrorSession(t, m, sessions.Metadata{SessionID: "s-cl", Status: sessions.StatusActive})
	_, err := m.Update(ctx, "s-cl", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		existing.Status = sessions.StatusClosed
		return existing, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if blob.metadataPuts != 1 {
		t.Fatalf("close must mirror exactly once, got %d puts", blob.metadataPuts)
	}
	var body sessions.Metadata
	if err := json.Unmarshal(blob.bodies[sessions.MetadataKey("s-cl")], &body); err != nil {
		t.Fatal(err)
	}
	if body.Status != sessions.StatusClosed {
		t.Errorf("mirrored status = %q, want closed", body.Status)
	}
	if body.Running {
		t.Error("mirrored document must not carry the transient Running flag")
	}
	// A second closed write is not a transition: no additional mirror.
	_, err = m.Update(ctx, "s-cl", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		existing.Turns++
		return existing, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if blob.metadataPuts != 1 {
		t.Fatalf("closed->closed update must not re-mirror, got %d puts", blob.metadataPuts)
	}
}

func TestMirrorDaemonClosedFlushTransitionsOnce(t *testing.T) {
	m, blob := newMirrorHarness(t)
	ctx := context.Background()
	seedMirrorSession(t, m, sessions.Metadata{SessionID: "s-dcf", Status: sessions.StatusActive})
	// Daemon closed-flush style update: the merge hands back a closed record.
	_, err := m.Update(ctx, "s-dcf", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		existing.Status = sessions.StatusClosed
		existing.EndReason = "closed"
		return existing, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if blob.metadataPuts != 1 {
		t.Fatalf("daemon closed flush must mirror exactly once, got %d puts", blob.metadataPuts)
	}
}

func TestMirrorArchiveToggleBothDirections(t *testing.T) {
	m, blob := newMirrorHarness(t)
	ctx := context.Background()
	seedMirrorSession(t, m, sessions.Metadata{SessionID: "s-ar", Status: sessions.StatusActive})
	// Close via Save (saveMetadata path): first mirror for the session.
	meta, _ := m.Get(ctx, "s-ar")
	meta.Status = sessions.StatusClosed
	if err := m.Save(ctx, meta); err != nil {
		t.Fatal(err)
	}
	if blob.metadataPuts != 1 {
		t.Fatalf("close must mirror once, got %d puts", blob.metadataPuts)
	}
	// Archive.
	_, err := m.Update(ctx, "s-ar", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		existing.Archived = true
		return existing, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if blob.metadataPuts != 2 {
		t.Fatalf("archive must mirror once more, got %d puts", blob.metadataPuts)
	}
	var archived sessions.Metadata
	_ = json.Unmarshal(blob.bodies[sessions.MetadataKey("s-ar")], &archived)
	if !archived.Archived {
		t.Error("mirrored archived doc must have Archived=true")
	}
	// Unarchive mirrors again.
	_, err = m.Update(ctx, "s-ar", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		existing.Archived = false
		existing.ArchivedAt = ""
		return existing, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if blob.metadataPuts != 3 {
		t.Fatalf("unarchive must mirror again, got %d puts", blob.metadataPuts)
	}
	var unarchived sessions.Metadata
	_ = json.Unmarshal(blob.bodies[sessions.MetadataKey("s-ar")], &unarchived)
	if unarchived.Archived {
		t.Error("unarchive mirror must have Archived=false")
	}
}

func TestMirrorSavePathTransition(t *testing.T) {
	m, blob := newMirrorHarness(t)
	ctx := context.Background()
	seedMirrorSession(t, m, sessions.Metadata{SessionID: "s-sv", Status: sessions.StatusActive})
	// Non-transition Save: no mirror.
	meta, _ := m.Get(ctx, "s-sv")
	meta.Turns++
	if err := m.Save(ctx, meta); err != nil {
		t.Fatal(err)
	}
	if blob.metadataPuts != 0 {
		t.Fatalf("active Save must not mirror, got %d puts", blob.metadataPuts)
	}
	// Transition Save (close finalize through saveMetadata): one mirror.
	meta.Status = sessions.StatusClosed
	if err := m.Save(ctx, meta); err != nil {
		t.Fatal(err)
	}
	if blob.metadataPuts != 1 {
		t.Fatalf("closing Save must mirror once, got %d puts", blob.metadataPuts)
	}
}

func TestMirrorFailOpen(t *testing.T) {
	inner := NewBlobStateStore(newMemStore())
	blob := newBlobSpy(t)
	blob.failPuts = true
	m := NewMirroringStateStore(inner, blob, func(string, ...any) {})
	ctx := context.Background()
	seedMirrorSession(t, m, sessions.Metadata{SessionID: "s-fo", Status: sessions.StatusActive})
	// Close with the blob store down: the state store still succeeds.
	out, err := m.Update(ctx, "s-fo", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		existing.Status = sessions.StatusClosed
		return existing, nil
	})
	if err != nil {
		t.Fatalf("mirror failure must not fail Update: %v", err)
	}
	if out == nil || out.Status != sessions.StatusClosed {
		t.Fatalf("state store not updated on fail-open close: %+v", out)
	}
	// Archive with the blob store down: still succeeds.
	_, err = m.Update(ctx, "s-fo", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		existing.Archived = true
		return existing, nil
	})
	if err != nil {
		t.Fatalf("mirror failure must not fail archive Update: %v", err)
	}
	got, err := m.Get(ctx, "s-fo")
	if err != nil || !got.Archived {
		t.Fatalf("state store not updated on fail-open archive: %+v (%v)", got, err)
	}
}
