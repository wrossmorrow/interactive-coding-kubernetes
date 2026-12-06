package events

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// gzipBytes gzip-compresses b in memory (test helper for the archive format).
func gzipBytes(b []byte) []byte {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	_, _ = gz.Write(b)
	_ = gz.Close()
	return buf.Bytes()
}

// fakeStore is a no-op sessions.Store for the WithRetention option tests
// (only the non-nil-ness matters there).
type fakeStore struct{ sessions.Store }

// okStore is a sessions.Store whose Put always succeeds, recording keys so
// zero-infra tests can assert the archive was uploaded before the DROP.
type okStore struct {
	sessions.Store
	puts []string
}

func (s *okStore) Put(ctx context.Context, key string, data []byte, contentType string) error {
	s.puts = append(s.puts, key)
	return nil
}

// emptyRows is a pgx.Rows yielding no rows, standing in for an empty
// partition archive query.
type emptyRows struct{}

func (emptyRows) Close()                                       {}
func (emptyRows) Err() error                                   { return nil }
func (emptyRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (emptyRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (emptyRows) Next() bool                                   { return false }
func (emptyRows) Scan(dest ...any) error                       { return nil }
func (emptyRows) Values() ([]any, error)                       { return nil, nil }
func (emptyRows) RawValues() [][]byte                          { return nil }
func (emptyRows) Conn() *pgx.Conn                              { return nil }
func (emptyRows) TypeMap() *pgtype.Map                         { return nil }

// recordingPool is a pgxpoolLike that records every Exec statement and
// answers every Query with an empty row set, letting zero-infra tests pin
// the exact DDL the pruner issues.
type recordingPool struct {
	execs []string
}

func (p *recordingPool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return emptyRows{}, nil
}

func (p *recordingPool) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	p.execs = append(p.execs, sql)
	return pgconn.CommandTag{}, nil
}

// --- Zero-infra unit tests (CI-enforced; no database required) ---

// TestArchiveJSONLRoundTrip pins the events/YYYY-MM.jsonl.gz blob format:
// encode([]Event) → gzip → decode must preserve every field, in order.
func TestArchiveJSONLRoundTrip(t *testing.T) {
	in := []Event{
		{
			ID: formatCursor(7), Type: "session_updated", Repo: "org/repo-a",
			SessionID: "s1", Payload: json.RawMessage(`{"phase":"running","n":1}`),
			CreatedAt: time.Date(2026, time.November, 3, 12, 34, 56, 0, time.UTC),
		},
		{
			ID: formatCursor(8), Type: "board_updated",
			Payload:   json.RawMessage(`{}`), // no repo/session, empty-ish payload
			CreatedAt: time.Date(2026, time.November, 28, 23, 59, 59, 123000000, time.UTC),
		},
	}
	// Encode one Event per line through the pruner's writer, then gzip.
	blob, err := archiveBlob(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := decodeArchive(blob)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != len(in) {
		t.Fatalf("decoded %d events, want %d", len(out), len(in))
	}
	for i := range in {
		if out[i].ID != in[i].ID || out[i].Type != in[i].Type ||
			out[i].Repo != in[i].Repo || out[i].SessionID != in[i].SessionID ||
			!out[i].CreatedAt.Equal(in[i].CreatedAt) ||
			string(out[i].Payload) != string(in[i].Payload) {
			t.Errorf("event %d round-tripped as %+v, want %+v", i, out[i], in[i])
		}
	}
	// Empty archive: gzip of zero lines decodes to no events, not an error.
	empty, err := archiveBlob(nil)
	if err != nil {
		t.Fatal(err)
	}
	out, err = decodeArchive(empty)
	if err != nil || len(out) != 0 {
		t.Fatalf("empty archive decode = %v, %v; want 0 events, nil", out, err)
	}
	// Non-gzip input must fail cleanly (no panic).
	if _, err := decodeArchive([]byte("not gzip")); err == nil {
		t.Fatal("decodeArchive(non-gzip) err = nil, want error")
	}
}

// archiveBlob encodes events through the same per-line encoder the pruner
// uses (encodeEventLine), so the round-trip test covers the real format.
func archiveBlob(events []Event) ([]byte, error) {
	var acc []byte
	for _, ev := range events {
		line, err := encodeEventLine(ev)
		if err != nil {
			return nil, err
		}
		acc = append(acc, line...)
	}
	return gzipBytes(acc), nil
}

// TestPartitionExpiredBoundary pins the expiry decision: a partition is
// expired iff its range upper bound <= now()-ttl, with the exact-equal case
// counting as expired.
func TestPartitionExpiredBoundary(t *testing.T) {
	now := time.Date(2027, time.January, 31, 12, 0, 0, 0, time.UTC)
	ttl := 30 * 24 * time.Hour
	cutoff := now.Add(-ttl) // 2027-01-01T12:00:00Z
	cases := []struct {
		name  string
		upper time.Time
		want  bool
	}{
		{"month fully before cutoff", cutoff.Add(-time.Second), true},
		{"upper exactly at cutoff", cutoff, true},
		{"one nanosecond after cutoff", cutoff.Add(time.Nanosecond), false},
		{"current month", now, false},
		{"next month", now.AddDate(0, 1, 0), false},
	}
	for _, tc := range cases {
		got, err := partitionExpired(tc.upper, now, ttl)
		if err != nil {
			t.Errorf("%s: partitionExpired error: %v", tc.name, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s: partitionExpired(%v, ttl=%s) = %v, want %v", tc.name, tc.upper, ttl, got, tc.want)
		}
	}
	// Guard rails: zero upper bound or non-positive ttl are errors, never
	// silently "expired".
	if _, err := partitionExpired(time.Time{}, now, ttl); err == nil {
		t.Error("zero upper bound: want error")
	}
	if _, err := partitionExpired(now, now, 0); err == nil {
		t.Error("ttl=0: want error")
	}
	if _, err := partitionExpired(now, now, -time.Hour); err == nil {
		t.Error("negative ttl: want error")
	}
}

// TestParsePartitionUpperBound covers the pg_get_expr(relpartbound) renderings
// across PostgreSQL versions, including date-only literals, timestamps with
// and without zone offsets, and unbounded bounds.
func TestParsePartitionUpperBound(t *testing.T) {
	want := time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		expr string
		want time.Time
	}{
		{`FOR VALUES FROM ('2026-12-01') TO ('2027-01-01')`, want},
		{`FOR VALUES FROM ('2026-12-01 00:00:00') TO ('2027-01-01 00:00:00')`, want},
		{`FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00')`, want},
		// -05 offset lands on 2027-01-01T00:00:00Z.
		{`FOR VALUES FROM ('2026-11-30 19:00:00-05') TO ('2026-12-31 19:00:00-05')`, want},
		// Fractional seconds parse exactly.
		{`FOR VALUES FROM ('2026-12-01 00:00:00.123456') TO ('2027-01-01 00:00:00.123456')`, want.Add(123456 * time.Microsecond)},
		{`FOR VALUES FROM ('2026-12-01T00:00:00Z') TO ('2027-01-01T00:00:00Z')`, want},
	}
	for _, tc := range cases {
		got, ok, err := parsePartitionUpperBound(tc.expr)
		if err != nil || !ok {
			t.Errorf("parsePartitionUpperBound(%q) = %v, %v, %v", tc.expr, got, ok, err)
			continue
		}
		if !got.Equal(tc.want) {
			t.Errorf("parsePartitionUpperBound(%q) = %v, want %v", tc.expr, got, tc.want)
		}
	}
	// Unbounded bounds are skipped, not expired.
	for _, expr := range []string{
		`FOR VALUES FROM (MINVALUE) TO (MAXVALUE)`,
		`FOR VALUES FROM ('2026-12-01') TO (MAXVALUE)`,
	} {
		if _, ok, err := parsePartitionUpperBound(expr); err != nil || ok {
			t.Errorf("parsePartitionUpperBound(%q) = ok=%v err=%v, want false, nil", expr, ok, err)
		}
	}
	// Garbage fails.
	for _, expr := range []string{``, `nonsense`, `FOR VALUES FROM ('x') TO ('y')`, `FOR VALUES FROM ('2026-12-01') TO ('`} {
		if _, _, err := parsePartitionUpperBound(expr); err == nil {
			t.Errorf("parsePartitionUpperBound(%q) err = nil, want error", expr)
		}
	}
}

// TestArchiveKey pins the partition-name → blob-key mapping and the refusal
// to touch anything that is not a hub_events_YYYY_MM monthly partition.
func TestArchiveKey(t *testing.T) {
	got, err := archiveKey("hub_events_2026_12")
	if err != nil || got != "events/2026-12.jsonl.gz" {
		t.Errorf("archiveKey(hub_events_2026_12) = %q, %v", got, err)
	}
	got, err = archiveKey("hub_events_2027_01")
	if err != nil || got != "events/2027-01.jsonl.gz" {
		t.Errorf("archiveKey(hub_events_2027_01) = %q, %v", got, err)
	}
	for _, bad := range []string{"hub_events", "hub_events_2026_13", "hub_events_all", "hub_events_2026_1; DROP TABLE hub_events"} {
		if _, err := archiveKey(bad); err == nil {
			t.Errorf("archiveKey(%q) err = nil, want refusal", bad)
		}
	}
}

// TestPrunePartitionDropsWithoutSeparateDetach pins the crash-safety
// invariant from review: pruning issues exactly one destructive statement,
// DROP TABLE, after a successful archive Put. A separate DETACH PARTITION
// before the DROP would leave a detached orphan invisible to pg_inherits if
// the process crashed between the two; DROP TABLE on an attached partition
// detaches it in the same statement, eliminating the window. And no DETACH
// may be issued at all.
func TestPrunePartitionDropsWithoutSeparateDetach(t *testing.T) {
	ctx := context.Background()
	store := &okStore{}
	pool := &recordingPool{}
	p := &partitionPruner{pool: pool, store: store, ttl: 24 * time.Hour}

	if err := p.prunePartition(ctx, partitionRef{name: "hub_events_2026_12"}); err != nil {
		t.Fatalf("prunePartition: %v", err)
	}
	if len(store.puts) != 1 || store.puts[0] != "events/2026-12.jsonl.gz" {
		t.Errorf("archive Put keys = %v, want [events/2026-12.jsonl.gz]", store.puts)
	}
	if len(pool.execs) != 1 {
		t.Fatalf("Exec statements = %q, want exactly one DROP", pool.execs)
	}
	if pool.execs[0] != `DROP TABLE hub_events_2026_12` {
		t.Errorf("Exec statement = %q, want `DROP TABLE hub_events_2026_12`", pool.execs[0])
	}
	for _, sql := range pool.execs {
		if strings.Contains(strings.ToUpper(sql), "DETACH") {
			t.Errorf("prune issued DETACH (%q); DROP alone must detach in the same statement", sql)
		}
	}
}

// TestWithRetentionDisablesNonPositiveTTL pins the negative-sentinel contract:
// ttl <= 0 or a nil store leaves the event log with no pruner goroutine.
func TestWithRetentionDisablesNonPositiveTTL(t *testing.T) {
	l := &PostgresEventLog{}
	s := &fakeStore{}
	WithRetention(s, 0)(l)
	if l.pruner != nil {
		t.Error("ttl=0: pruner should stay nil")
	}
	WithRetention(s, -time.Hour)(l)
	if l.pruner != nil {
		t.Error("negative ttl: pruner should stay nil")
	}
	WithRetention(nil, time.Hour)(l)
	if l.pruner != nil {
		t.Error("nil store: pruner should stay nil")
	}
	WithRetention(s, time.Hour)(l)
	if l.pruner == nil || l.pruner.ttl != time.Hour {
		t.Error("valid retention: pruner not configured")
	}
}

// --- Integration tests (gated on TEST_DATABASE_URL; skipped by just check) ---
//
// Run locally with:
// TEST_DATABASE_URL=postgres://... go test -race -v -run 'TestPruner|TestRetention' ./pkg/hub/events/

// errStore wraps a sessions.Store and fails every Put, exercising the pruner's
// fail-open path (archive error → partition retained, no panic).
type errStore struct {
	sessions.Store
	puts int
}

func (s *errStore) Put(ctx context.Context, key string, data []byte, contentType string) error {
	s.puts++
	return errors.New("simulated store failure")
}

// setupOldPartition creates hub_events_YYYY_MM for the month two months before
// now (always fully expired under any sane ttl) and inserts n rows with
// explicit old created_at values, returning the spec and the expected cursors.
func setupOldPartition(t *testing.T, l *PostgresEventLog, n int) (partitionSpec, []string) {
	t.Helper()
	ctx := context.Background()
	month := time.Now().AddDate(0, -2, 0).UTC()
	first := time.Date(month.Year(), month.Month(), 1, 0, 0, 0, 0, time.UTC)
	spec := partitionSpec{
		name: "hub_events_" + first.Format("2006_01"),
		from: first.Format("2006-01-02"),
		to:   first.AddDate(0, 1, 0).Format("2006-01-02"),
	}
	if _, err := l.pool.Exec(ctx, partitionDDL(spec)); err != nil {
		t.Fatalf("create old partition: %v", err)
	}
	cursors := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		var id int64
		err := l.pool.QueryRow(ctx, fmt.Sprintf(
			`INSERT INTO %s (created_at, type, repo, session_id, payload)
			 VALUES ($1, 'itest_event', $2, NULL, $3) RETURNING id`, spec.name,
		), first.Add(time.Duration(i)*time.Hour), fmt.Sprintf("itest-prune-%d", i), fmt.Sprintf(`{"n":%d}`, i)).Scan(&id)
		if err != nil {
			t.Fatalf("insert into %s: %v", spec.name, err)
		}
		cursors = append(cursors, formatCursor(uint64(id)))
	}
	return spec, cursors
}

// partitionExists reports whether to_regclass finds the partition table.
func partitionExists(t *testing.T, pool pgxpoolLike, name string) bool {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT to_regclass($1) IS NOT NULL`, name)
	if err != nil {
		t.Fatalf("to_regclass(%s): %v", name, err)
	}
	defer rows.Close()
	var exists bool
	if !rows.Next() {
		t.Fatalf("to_regclass(%s): no row", name)
	}
	if err := rows.Scan(&exists); err != nil {
		t.Fatalf("to_regclass(%s) scan: %v", name, err)
	}
	return exists
}

// TestPrunerSweepArchivesAndDropsExpiredPartition proves the full retention
// cycle against a real database: an expired monthly partition is archived to
// the blob store as events/YYYY-MM.jsonl.gz (exact rows, id order), dropped,
// and Publish keeps working afterwards.
func TestPrunerSweepArchivesAndDropsExpiredPartition(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	l := newTestEventLog(t)
	dir, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p := &partitionPruner{pool: l.pool, store: dir, ttl: 24 * time.Hour}

	spec, cursors := setupOldPartition(t, l, 3)
	// The archive key uses the dashed month form of the partition's from bound.
	from, err := time.Parse("2006-01-02", spec.from)
	if err != nil {
		t.Fatal(err)
	}
	key := "events/" + from.Format("2006-01") + ".jsonl.gz"

	p.sweep(ctx)

	// The archive blob exists and contains exactly the inserted rows in id order.
	blob, err := dir.Get(ctx, key)
	if err != nil {
		t.Fatalf("archive %s missing after sweep: %v", key, err)
	}
	events, err := decodeArchive(blob)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != len(cursors) {
		t.Fatalf("archive has %d events, want %d", len(events), len(cursors))
	}
	for i, ev := range events {
		if ev.ID != cursors[i] {
			t.Errorf("archive event %d id = %q, want %q", i, ev.ID, cursors[i])
		}
		if ev.Type != "itest_event" || ev.Repo != fmt.Sprintf("itest-prune-%d", i+1) {
			t.Errorf("archive event %d = %+v, want itest_event/itest-prune-%d", i, ev, i+1)
		}
		if ev.Payload == nil || ev.CreatedAt.IsZero() {
			t.Errorf("archive event %d missing payload/created_at: %+v", i, ev)
		}
	}
	// The partition is gone.
	if partitionExists(t, l.pool, spec.name) {
		t.Fatalf("partition %s still exists after successful archive", spec.name)
	}
	// Publish still works (the parent table and current partitions are intact).
	if _, err := l.Publish(ctx, itestEvent(42)); err != nil {
		t.Fatalf("Publish after prune: %v", err)
	}
}

// TestPrunerSweepFailOpenOnStoreError pins the fail-open contract: when the
// blob store's Put fails, the partition is retained, the sweep does not panic,
// and a later sweep with a working store completes the prune.
func TestPrunerSweepFailOpenOnStoreError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	l := newTestEventLog(t)
	dir, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	bad := &errStore{Store: dir}
	p := &partitionPruner{pool: l.pool, store: bad, ttl: 24 * time.Hour}

	spec, _ := setupOldPartition(t, l, 2)

	p.sweep(ctx) // Put fails: partition must survive
	if !partitionExists(t, l.pool, spec.name) {
		t.Fatalf("partition %s dropped despite failed Put (fail-open violated)", spec.name)
	}
	if bad.puts < 1 {
		t.Fatalf("store Put attempts = %d, want >= 1 (archive attempted)", bad.puts)
	}

	// Same sweep with a working store: the retry path completes the archive.
	from, err := time.Parse("2006-01-02", spec.from)
	if err != nil {
		t.Fatal(err)
	}
	good := &partitionPruner{pool: l.pool, store: dir, ttl: 24 * time.Hour}
	good.sweep(ctx)
	key := "events/" + from.Format("2006-01") + ".jsonl.gz"
	if _, err := dir.Get(ctx, key); err != nil {
		t.Fatalf("archive %s missing after retry sweep: %v", key, err)
	}
	if partitionExists(t, l.pool, spec.name) {
		t.Fatalf("partition %s still exists after successful retry", spec.name)
	}
}
