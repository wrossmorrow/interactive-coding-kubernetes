package state

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// fakeNotifyRow is a pgx.Row serving a canned (channel, thread_ts,
// created_by) triple. createdBy nil simulates the nullable column's NULL
// (a pre-#786 row or a notifier-authored root); the store reads it as "".
type fakeNotifyRow struct {
	channel   string
	ts        string
	createdBy *string
	err       error
}

func (r *fakeNotifyRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != 3 {
		return errors.New("fakeNotifyRow: expected three scan targets")
	}
	*dest[0].(*string) = r.channel
	*dest[1].(*string) = r.ts
	*dest[2].(**string) = r.createdBy
	return nil
}

// fakeNotifyQuerier records the SQL/args the lookup path sends and returns a
// canned row; zero-infra substitute for *pgxpool.Pool.QueryRow.
type fakeNotifyQuerier struct {
	sqls []string
	args [][]any
	row  pgx.Row
}

func (f *fakeNotifyQuerier) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	f.sqls = append(f.sqls, sql)
	f.args = append(f.args, args)
	return f.row
}

// fakeKeyRow is a pgx.Row serving a single thread_key scan target (the
// reverse lookup selects one column).
type fakeKeyRow struct {
	key string
	err error
}

func (r *fakeKeyRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != 1 {
		return errors.New("fakeKeyRow: expected one scan target")
	}
	*dest[0].(*string) = r.key
	return nil
}

// fakeNotifyExecer records the SQL/args the upsert path sends.
type fakeNotifyExecer struct {
	sqls []string
	args [][]any
	err  error
}

func (f *fakeNotifyExecer) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.sqls = append(f.sqls, sql)
	f.args = append(f.args, args)
	return pgconn.NewCommandTag("INSERT 0 1"), f.err
}

// fakeNotifyRows is a pgx.Rows serving canned single-column rows (the
// LookupAllByThread SELECT thread_key result set).
type fakeNotifyRows struct {
	rows [][]any
	idx  int
	err  error
}

func (r *fakeNotifyRows) Next() bool {
	if r.err != nil || r.idx >= len(r.rows) {
		return false
	}
	r.idx++
	return true
}

func (r *fakeNotifyRows) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if r.idx == 0 || r.idx > len(r.rows) {
		return errors.New("fakeNotifyRows: Scan without a current row")
	}
	row := r.rows[r.idx-1]
	if len(row) != len(dest) {
		return errors.New("fakeNotifyRows: column count mismatch")
	}
	for i, d := range dest {
		switch dst := d.(type) {
		case *string:
			v, ok := row[i].(string)
			if !ok {
				return errors.New("fakeNotifyRows: value is not a string")
			}
			*dst = v
		default:
			return errors.New("fakeNotifyRows: unsupported scan target")
		}
	}
	return nil
}

func (r *fakeNotifyRows) Values() ([]any, error)        { return r.rows[r.idx-1], nil }
func (r *fakeNotifyRows) RawValues() [][]byte           { return nil }
func (r *fakeNotifyRows) Close()                        {}
func (r *fakeNotifyRows) Err() error                    { return r.err }
func (r *fakeNotifyRows) CommandTag() pgconn.CommandTag { return pgconn.NewCommandTag("SELECT 1") }
func (r *fakeNotifyRows) FieldDescriptions() []pgconn.FieldDescription {
	return nil
}
func (r *fakeNotifyRows) Conn() *pgx.Conn      { return nil }
func (r *fakeNotifyRows) TypeMap() *pgtype.Map { return nil }

// fakeNotifyRowQuerier records the SQL/args the LookupAllByThread path
// sends and serves a canned row set (zero-infra substitute for
// *pgxpool.Pool.Query).
type fakeNotifyRowQuerier struct {
	sqls     []string
	args     [][]any
	rows     [][]any
	queryErr error
	rowsErr  error
}

func (f *fakeNotifyRowQuerier) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	f.sqls = append(f.sqls, sql)
	f.args = append(f.args, args)
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	return &fakeNotifyRows{rows: f.rows, err: f.rowsErr}, nil
}

// TestNotifyThreadAllByThreadSQLShape pins the issue #593 reverse lookup
// without a live database: the query filters on (channel, thread_ts) AND the
// caller-computed updated_at cutoff, orders newest-first with a
// deterministic tie-break (ORDER BY updated_at DESC, thread_key — no
// LIMIT), an expired/absent thread yields an empty
// result with a nil error, and query failures surface to the caller (which
// fails open).
func TestNotifyThreadAllByThreadSQLShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cutoff := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	q := &fakeNotifyRowQuerier{rows: [][]any{{"pr:o/r#2"}, {"issue:o/r#1"}, {"s-1"}}}
	keys, err := lookupNotifyThreadsByThread(ctx, q, "C1", "111.222", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"pr:o/r#2", "issue:o/r#1", "s-1"}
	if len(keys) != len(want) {
		t.Fatalf("LookupAllByThread rows = %v, want %v", keys, want)
	}
	for i := range want {
		if keys[i] != want[i] {
			t.Fatalf("LookupAllByThread rows = %v, want %v (result order preserved)", keys, want)
		}
	}
	if len(q.sqls) != 1 || !strings.Contains(q.sqls[0], "notify_threads") ||
		!strings.Contains(q.sqls[0], "SELECT thread_key") ||
		!strings.Contains(q.sqls[0], "channel = $1") || !strings.Contains(q.sqls[0], "thread_ts = $2") ||
		!strings.Contains(q.sqls[0], "updated_at >= $3") ||
		!strings.Contains(q.sqls[0], "ORDER BY updated_at DESC, thread_key") {
		t.Fatalf("unexpected LookupAllByThread SQL: %v", q.sqls)
	}
	if len(q.args) != 1 || len(q.args[0]) != 3 ||
		q.args[0][0] != any("C1") || q.args[0][1] != any("111.222") || q.args[0][2] != any(cutoff) {
		t.Fatalf("LookupAllByThread args = %v, want [C1 111.222 cutoff]", q.args[0])
	}

	// An expired/absent thread yields an empty slice, never an error.
	q2 := &fakeNotifyRowQuerier{}
	keys2, err := lookupNotifyThreadsByThread(ctx, q2, "C1", "111.222", cutoff)
	if err != nil || len(keys2) != 0 {
		t.Fatalf("absent LookupAllByThread = (%v, %v), want (empty, nil)", keys2, err)
	}

	// Query and row-stream failures surface (the caller fails open).
	boom := errors.New("boom")
	q3 := &fakeNotifyRowQuerier{queryErr: boom}
	if _, err := lookupNotifyThreadsByThread(ctx, q3, "C1", "111.222", cutoff); !errors.Is(err, boom) {
		t.Fatalf("LookupAllByThread query err = %v, want %v", err, boom)
	}
	q4 := &fakeNotifyRowQuerier{rowsErr: boom}
	if _, err := lookupNotifyThreadsByThread(ctx, q4, "C1", "111.222", cutoff); !errors.Is(err, boom) {
		t.Fatalf("LookupAllByThread row err = %v, want %v", err, boom)
	}
}

// TestNotifyThreadLookupSQLShape pins the lookup path without a live
// database: the query filters on thread_key AND an updated_at cutoff (the
// TTL is enforced in SQL against a caller-computed cutoff), an expired or
// absent row scans as ok=false with a nil error (the notifier opens a fresh
// root), and real errors surface to the caller (which fails open).
func TestNotifyThreadLookupSQLShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cutoff := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	q := &fakeNotifyQuerier{row: &fakeNotifyRow{channel: "C1", ts: "111.222", createdBy: strPtr("U786CREATOR")}}
	channel, ts, creator, ok, err := lookupNotifyThread(ctx, q, "sess-1", cutoff)
	if err != nil || !ok {
		t.Fatalf("lookup = (%q, %q, %q, %v, %v); want a hit", channel, ts, creator, ok, err)
	}
	if channel != "C1" || ts != "111.222" || creator != "U786CREATOR" {
		t.Errorf("lookup = (%q, %q, %q), want (C1, 111.222, U786CREATOR)", channel, ts, creator)
	}
	if len(q.sqls) != 1 || !strings.Contains(q.sqls[0], "notify_threads") ||
		!strings.Contains(q.sqls[0], "created_by") ||
		!strings.Contains(q.sqls[0], "thread_key = $1") || !strings.Contains(q.sqls[0], "updated_at >= $2") {
		t.Fatalf("unexpected lookup SQL: %v", q.sqls)
	}
	if len(q.args) != 1 || len(q.args[0]) != 2 || q.args[0][0] != any("sess-1") || q.args[0][1] != any(cutoff) {
		t.Fatalf("lookup args = %v, want [sess-1 cutoff]", q.args[0])
	}

	// A NULL created_by (pre-#786 row / notifier-authored root) scans as "".
	qNull := &fakeNotifyQuerier{row: &fakeNotifyRow{channel: "C1", ts: "111.222"}}
	if _, _, creator, ok, err := lookupNotifyThread(ctx, qNull, "sess-1", cutoff); err != nil || !ok || creator != "" {
		t.Fatalf("NULL-creator lookup = (%q, %v, %v), want (\"\", true, nil)", creator, ok, err)
	}

	// An expired/absent row (pgx.ErrNoRows) is ok=false, never an error.
	q2 := &fakeNotifyQuerier{row: &fakeNotifyRow{err: pgx.ErrNoRows}}
	if _, _, _, ok, err := lookupNotifyThread(ctx, q2, "sess-1", cutoff); err != nil || ok {
		t.Fatalf("absent lookup = (ok=%v, err=%v), want (false, nil)", ok, err)
	}

	// Query failures surface (the notifier fails open).
	boom := errors.New("boom")
	q3 := &fakeNotifyQuerier{row: &fakeNotifyRow{err: boom}}
	if _, _, _, _, err := lookupNotifyThread(ctx, q3, "sess-1", cutoff); !errors.Is(err, boom) {
		t.Fatalf("lookup err = %v, want %v", err, boom)
	}
}

// TestNotifyThreadLookupByThreadSQLShape pins the reverse lookup (issue
// #532) without a live database: the query filters on (channel, thread_ts)
// AND the caller-computed updated_at cutoff, an expired or absent row scans
// as ok=false with a nil error, and real errors surface to the caller.
func TestNotifyThreadLookupByThreadSQLShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cutoff := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	q := &fakeNotifyQuerier{row: &fakeKeyRow{key: "sess-1"}}
	key, ok, err := lookupNotifyThreadByThread(ctx, q, "C1", "111.222", cutoff)
	if err != nil || !ok || key != "sess-1" {
		t.Fatalf("reverse lookup = (%q, %v, %v); want (sess-1, true, nil)", key, ok, err)
	}
	if len(q.sqls) != 1 || !strings.Contains(q.sqls[0], "notify_threads") ||
		!strings.Contains(q.sqls[0], "thread_key") ||
		!strings.Contains(q.sqls[0], "channel = $1") || !strings.Contains(q.sqls[0], "thread_ts = $2") ||
		!strings.Contains(q.sqls[0], "updated_at >= $3") {
		t.Fatalf("unexpected reverse-lookup SQL: %v", q.sqls)
	}
	if len(q.args) != 1 || len(q.args[0]) != 3 ||
		q.args[0][0] != any("C1") || q.args[0][1] != any("111.222") || q.args[0][2] != any(cutoff) {
		t.Fatalf("reverse-lookup args = %v, want [C1 111.222 cutoff]", q.args[0])
	}
	// The #553 preference: a non-"#" session key must win over the
	// issue:/pr: alias keys sharing the same thread, deterministically.
	if !strings.Contains(q.sqls[0], "ORDER BY (thread_key LIKE '%#%'), thread_key") || !strings.Contains(q.sqls[0], "LIMIT 1") {
		t.Fatalf("reverse-lookup SQL must deterministically prefer non-'#' keys: %v", q.sqls)
	}

	// An expired/absent row (pgx.ErrNoRows) is ok=false, never an error.
	q2 := &fakeNotifyQuerier{row: &fakeKeyRow{err: pgx.ErrNoRows}}
	if _, ok, err := lookupNotifyThreadByThread(ctx, q2, "C1", "111.222", cutoff); err != nil || ok {
		t.Fatalf("absent reverse lookup = (ok=%v, err=%v), want (false, nil)", ok, err)
	}

	// Query failures surface (the caller fails open).
	boom := errors.New("boom")
	q3 := &fakeNotifyQuerier{row: &fakeKeyRow{err: boom}}
	if _, _, err := lookupNotifyThreadByThread(ctx, q3, "C1", "111.222", cutoff); !errors.Is(err, boom) {
		t.Fatalf("reverse-lookup err = %v, want %v", err, boom)
	}
}

// TestNotifyThreadUpsertSQLShape pins the upsert path: a single trivially
// keyed INSERT ... ON CONFLICT (thread_key) upsert (last-write-wins on
// (channel, thread_ts), keep-old-on-empty on created_by per the #791
// review, TTL restart via updated_at), with the exec error surfacing to the
// caller.
func TestNotifyThreadUpsertSQLShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	ex := &fakeNotifyExecer{}
	if err := upsertNotifyThread(ctx, ex, "sess-1", "C1", "111.222", "U786CREATOR"); err != nil {
		t.Fatal(err)
	}
	if len(ex.sqls) != 1 {
		t.Fatalf("upsert = %d statements, want 1", len(ex.sqls))
	}
	sql := ex.sqls[0]
	if !strings.Contains(sql, "INSERT INTO notify_threads") || !strings.Contains(sql, "ON CONFLICT (thread_key) DO UPDATE") {
		t.Fatalf("unexpected upsert SQL: %s", sql)
	}
	if !strings.Contains(sql, "created_by") {
		t.Fatalf("upsert SQL must persist created_by (issue #786): %s", sql)
	}
	// Review on #791: an empty incoming creator must never clobber a stored
	// non-empty one (a fresh-root Put after a Lookup error would otherwise
	// discard the mention target).
	if !strings.Contains(sql, "created_by = COALESCE(NULLIF(EXCLUDED.created_by, ''), notify_threads.created_by)") {
		t.Fatalf("upsert SQL must keep the stored creator when the incoming one is empty (review on #791): %s", sql)
	}
	if len(ex.args) != 1 || len(ex.args[0]) != 4 ||
		ex.args[0][0] != any("sess-1") || ex.args[0][1] != any("C1") || ex.args[0][2] != any("111.222") ||
		ex.args[0][3] != any("U786CREATOR") {
		t.Fatalf("upsert args = %v, want [sess-1 C1 111.222 U786CREATOR]", ex.args[0])
	}

	boom := errors.New("boom")
	ex2 := &fakeNotifyExecer{err: boom}
	if err := upsertNotifyThread(ctx, ex2, "k", "c", "t", ""); !errors.Is(err, boom) {
		t.Fatalf("upsert err = %v, want %v", err, boom)
	}
}

// strPtr is a tiny helper for the nullable created_by scan tests.
func strPtr(s string) *string { return &s }

// TestMigration012AddsNotifyThreadsCreatedBy pins the issue #786 migration:
// version 12 exists among the embedded migrations and adds the nullable
// created_by TEXT column to notify_threads (runMigrations applies it
// alongside 001–011).
func TestMigration012AddsNotifyThreadsCreatedBy(t *testing.T) {
	t.Parallel()
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, m := range migrations {
		if m.version != 12 {
			continue
		}
		found = true
		if !strings.Contains(m.sql, "ALTER TABLE notify_threads ADD COLUMN IF NOT EXISTS created_by TEXT") {
			t.Errorf("migration %s does not add the nullable created_by column: %s", m.name, m.sql)
		}
	}
	if !found {
		t.Fatal("no migration version 12 found")
	}
}

// TestMigration007CreatesNotifyThreads pins the new migration's identity:
// version 7 exists among the embedded migrations and creates the
// notify_threads table (runMigrations applies it alongside 001–006).
func TestMigration007CreatesNotifyThreads(t *testing.T) {
	t.Parallel()
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, m := range migrations {
		if m.version != 7 {
			continue
		}
		found = true
		if !strings.Contains(m.sql, "CREATE TABLE IF NOT EXISTS notify_threads") {
			t.Errorf("migration %s does not create notify_threads: %s", m.name, m.sql)
		}
		if !strings.Contains(m.sql, "thread_key TEXT PRIMARY KEY") {
			t.Errorf("migration %s does not key notify_threads on thread_key: %s", m.name, m.sql)
		}
	}
	if !found {
		t.Fatal("no migration version 7 found")
	}
}

// TestMigration008CreatesReverseIndex pins the reverse-lookup migration's
// identity (issue #532): version 8 exists among the embedded migrations and
// creates the (channel, thread_ts) index on notify_threads (runMigrations
// applies it alongside 001–007).
func TestMigration008CreatesReverseIndex(t *testing.T) {
	t.Parallel()
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, m := range migrations {
		if m.version != 8 {
			continue
		}
		found = true
		if !strings.Contains(m.sql, "CREATE INDEX IF NOT EXISTS") ||
			!strings.Contains(m.sql, "ON notify_threads (channel, thread_ts)") {
			t.Errorf("migration %s does not create the (channel, thread_ts) index: %s", m.name, m.sql)
		}
	}
	if !found {
		t.Fatal("no migration version 8 found")
	}
}

// TestNewPostgresNotifyThreadStoreSharesPool mirrors the board lock /
// deployment store pool-sharing tests: the thread store must reuse the state
// store's pool (pointer identity), fall back to the 7-day default TTL on
// ttl <= 0, and never own (or close) the pool.
func TestNewPostgresNotifyThreadStoreSharesPool(t *testing.T) {
	t.Parallel()
	pgStore := &PostgresStateStore{}
	s := NewPostgresNotifyThreadStore(pgStore, 0)
	if s.pool != pgStore.pool {
		t.Fatal("thread store did not share the state store pool (pointer identity)")
	}
	if s.ttl != 7*24*time.Hour {
		t.Errorf("default ttl = %v, want 7*24h", s.ttl)
	}
	custom := NewPostgresNotifyThreadStore(pgStore, time.Hour)
	if custom.ttl != time.Hour {
		t.Errorf("custom ttl = %v, want 1h", custom.ttl)
	}
}

// --- Integration tests (gated on TEST_DATABASE_URL; skipped by just check) ---

// TestPostgresNotifyThreadStoreRoundTrip exercises put/lookup, the
// upsert-overwrite path, and TTL expiry against a live database.
func TestPostgresNotifyThreadStoreRoundTrip(t *testing.T) {
	pgStore := testStore(t)
	s := NewPostgresNotifyThreadStore(pgStore, 0)
	ctx := context.Background()
	key := "itest-" + t.Name()

	if _, _, _, ok, err := s.Lookup(ctx, key); err != nil || ok {
		t.Fatalf("absent Lookup = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
	if key2, ok, err := s.LookupByThread(ctx, "C1", "111.222"); err != nil || ok || key2 != "" {
		t.Fatalf("absent LookupByThread = (%q, %v, %v), want (\"\", false, nil)", key2, ok, err)
	}
	if err := s.Put(ctx, key, "C1", "111.222", "U786CREATOR"); err != nil {
		t.Fatal(err)
	}
	channel, ts, creator, ok, err := s.Lookup(ctx, key)
	if err != nil || !ok || channel != "C1" || ts != "111.222" || creator != "U786CREATOR" {
		t.Fatalf("Lookup = (%q, %q, %q, %v, %v), want (C1, 111.222, U786CREATOR, true, nil)", channel, ts, creator, ok, err)
	}
	// Reverse lookup (issue #532): the same (channel, thread_ts) pair
	// resolves back to the correlation key.
	if key2, ok, err := s.LookupByThread(ctx, "C1", "111.222"); err != nil || !ok || key2 != key {
		t.Fatalf("LookupByThread = (%q, %v, %v), want (%q, true, nil)", key2, ok, err, key)
	}
	// Upsert on the same key overwrites (re-root refresh), never duplicates.
	// The re-root with an empty creator keeps the stored creator (keep-old-on-empty,
	// matching the memory store).
	if err := s.Put(ctx, key, "C2", "333.444", ""); err != nil {
		t.Fatal(err)
	}
	// The re-root overwrote the row: the OLD (channel, thread_ts) pair no
	// longer resolves (the reverse lookup follows the live mapping).
	if key2, ok, err := s.LookupByThread(ctx, "C1", "111.222"); err != nil || ok || key2 != "" {
		t.Fatalf("stale-pair LookupByThread = (%q, %v, %v), want (\"\", false, nil)", key2, ok, err)
	}
	if key2, ok, err := s.LookupByThread(ctx, "C2", "333.444"); err != nil || !ok || key2 != key {
		t.Fatalf("LookupByThread = (%q, %v, %v), want (%q, true, nil)", key2, ok, err, key)
	}
	channel, ts, creator, ok, err = s.Lookup(ctx, key)
	if err != nil || !ok || channel != "C2" || ts != "333.444" || creator != "U786CREATOR" {
		t.Fatalf("Lookup after re-root = (%q, %q, %q, %v, %v), want (C2, 333.444, \"U786CREATOR\", true, nil)", channel, ts, creator, ok, err)
	}
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM notify_threads WHERE thread_key = $1`, key).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("rows for key = %d, want 1 (upsert must not duplicate)", n)
	}

	// A store with a ~zero TTL treats the row as expired (fresh root): back
	// the row's updated_at out beyond any sane TTL, deterministically.
	if _, err := s.pool.Exec(ctx, `UPDATE notify_threads SET updated_at = now() - interval '30 days' WHERE thread_key = $1`, key); err != nil {
		t.Fatal(err)
	}
	if _, _, _, ok, err := s.Lookup(ctx, key); err != nil || ok {
		t.Fatalf("expired Lookup = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
	if _, ok, err := s.LookupByThread(ctx, "C2", "333.444"); err != nil || ok {
		t.Fatalf("expired LookupByThread = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
}
