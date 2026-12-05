package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// fakeBackfillExec is an in-memory stand-in for the sessions table behind the
// narrow backfillExecutor interface. It enforces DO NOTHING semantics: a
// second insert for the same session_id writes nothing (pgconn reports 0
// affected rows), mirroring ON CONFLICT (session_id) DO NOTHING.
type fakeBackfillExec struct {
	rows map[string][]byte // session_id -> persisted metadata doc
	err  error
}

func (f *fakeBackfillExec) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if f.err != nil {
		return pgconn.CommandTag{}, f.err
	}
	if !strings.Contains(sql, "ON CONFLICT (session_id) DO NOTHING") || strings.Contains(sql, "DO UPDATE") {
		return pgconn.CommandTag{}, errors.New("backfill must use ON CONFLICT (session_id) DO NOTHING, never the upsert")
	}
	id, _ := args[0].(string)
	if _, exists := f.rows[id]; exists {
		return pgconn.NewCommandTag("INSERT 0 0"), nil // DO NOTHING: no row, no overwrite
	}
	doc, _ := args[9].([]byte)
	if f.rows == nil {
		f.rows = map[string][]byte{}
	}
	f.rows[id] = doc
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

// seedBackfillStore writes N metadata.json objects plus one non-metadata
// object (ignored by the backfill) and optionally one malformed metadata
// object into a DirStore.
func seedBackfillStore(t *testing.T, n int, badJSON bool) sessions.Store {
	t.Helper()
	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("s-bf-%d", i)
		data, err := json.Marshal(&sessions.Metadata{SessionID: id, Status: sessions.StatusClosed, Repo: "org/repo"})
		if err != nil {
			t.Fatal(err)
		}
		if err := ds.Put(ctx, sessions.MetadataKey(id), append(data, '\n'), sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
	}
	if err := ds.Put(ctx, "sessions/s-bf-x/parts/part-000000000000.jsonl.gz", []byte("not metadata"), sessions.PartContentType); err != nil {
		t.Fatal(err)
	}
	if badJSON {
		if err := ds.Put(ctx, "sessions/s-bf-bad/metadata.json", []byte("{not json"), sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
	}
	return ds
}

func TestBackfillImportsAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	store := seedBackfillStore(t, 3, true) // 3 metadata + 1 parts + 1 bad-JSON object
	ex := &fakeBackfillExec{}

	n, err := backfillFromStore(ctx, ex, store)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("first backfill imported %d, want 3 (malformed object skipped)", n)
	}
	if len(ex.rows) != 3 {
		t.Fatalf("sessions table holds %d rows, want 3", len(ex.rows))
	}

	// Re-running the routine is a no-op: 0 new imports, nothing overwritten.
	n2, err := backfillFromStore(ctx, ex, store)
	if err != nil {
		t.Fatal(err)
	}
	if n2 != 0 {
		t.Fatalf("second backfill imported %d, want 0 (DO NOTHING)", n2)
	}
	if len(ex.rows) != 3 {
		t.Fatalf("sessions table holds %d rows after re-run, want 3", len(ex.rows))
	}
	var doc sessions.Metadata
	if err := json.Unmarshal(ex.rows["s-bf-0"], &doc); err != nil {
		t.Fatal(err)
	}
	if doc.SessionID != "s-bf-0" || doc.Repo != "org/repo" {
		t.Errorf("imported doc mismatch: %+v", doc)
	}
}

func TestBackfillNeverOverwritesExistingRows(t *testing.T) {
	ctx := context.Background()
	store := seedBackfillStore(t, 2, false)
	stale := []byte(`{"session_id":"s-bf-0","turns":999}`)
	ex := &fakeBackfillExec{rows: map[string][]byte{"s-bf-0": stale}}

	n, err := backfillFromStore(ctx, ex, store)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("backfill imported %d, want 1 (s-bf-0 already present)", n)
	}
	got := string(ex.rows["s-bf-0"])
	if got != string(stale) {
		t.Fatalf("existing row was overwritten: %q", got)
	}
}

func TestBackfillInsertErrorPropagates(t *testing.T) {
	ctx := context.Background()
	store := seedBackfillStore(t, 1, false)
	boom := errors.New("insert failed")
	ex := &fakeBackfillExec{err: boom}
	if _, err := backfillFromStore(ctx, ex, store); !errors.Is(err, boom) {
		t.Fatalf("expected wrapped insert error, got %v", err)
	}
}

// TestBackfillInsertSQL pins the DO NOTHING shape of the backfill statement
// against the real embedded SQL (guards against drifting into an upsert).
func TestBackfillInsertSQL(t *testing.T) {
	if !strings.Contains(backfillInsertSQL, "ON CONFLICT (session_id) DO NOTHING") {
		t.Errorf("backfillInsertSQL must be DO NOTHING, got %q", backfillInsertSQL)
	}
	if strings.Contains(backfillInsertSQL, "DO UPDATE") {
		t.Errorf("backfillInsertSQL must never overwrite existing rows, got %q", backfillInsertSQL)
	}
}
