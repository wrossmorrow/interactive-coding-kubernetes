package state

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func TestMetadataJSONRoundTrip(t *testing.T) {
	in := &sessions.Metadata{
		SessionID:        "s-1",
		SessionName:      "demo",
		SessionKind:      sessions.KindWriteBranch,
		Status:           sessions.StatusNeedsAttention,
		Repo:             "wrossmorrow/interactive-coding-kubernetes",
		Branch:           "bot/x",
		BaseRef:          "main",
		HeadSHA:          "deadbeef",
		PRNumber:         42,
		PRAutoLinked:     true,
		IssueNumber:      7,
		IssueNumbers:     []int{7, 8, 9},
		RunID:            "run-1",
		Turns:            3,
		ToolCalls:        11,
		LastOffset:       99,
		PartCount:        2,
		Size:             sessions.SizeMedium,
		WakePolicy:       sessions.WakePolicyAutoPush,
		AgentEnvironment: map[string]any{"os": "linux", "cores": float64(4)},
		ModelConfig:      map[string]any{"model": "gpt-x", "temp": 0.2},
		// JSON round-trips map[string]any values as float64; use float64 so the
		// guard also pins the JSONB payload shape.
		Tokens:              map[string]any{"input": float64(100), "output": float64(50)},
		MessageCounts:       map[string]any{"user": float64(3), "assistant": float64(5)},
		ResourceSummary:     &sessions.ResourceSummary{CPUSec: 1.5, PeakMemBytes: 1 << 30, PeakPids: 42},
		MetricSamplesFolded: 4,
		HasWipPatch:         true,
		WipPatchBaseSHA:     "cafe",
		Archived:            true,
		ArchivedAt:          "2026-01-02T03:04:05Z",
		Author:              "alice",
		StartedAt:           "2026-01-01T00:00:00Z",
		UpdatedAt:           "2026-01-01T01:00:00Z",
		EndedAt:             "2026-01-01T02:00:00Z",
		EndReason:           "closed",
	}
	// Zero/empty fields intentionally left at Go zero values (ints 0,
	// strings "", nil maps/slices) to guard the omitempty round-trip.
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out sessions.Metadata
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, &out) {
		t.Fatalf("round-trip mismatch:\n in = %+v\nout = %+v", in, &out)
	}
}

func TestDeriveColumns(t *testing.T) {
	started := "2026-01-01T00:00:00Z"
	meta := &sessions.Metadata{
		SessionID:   "s-cols",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusActive,
		Repo:        "org/repo",
		IssueNumber: 12,
		PRNumber:    0, // zero → NULL column
		StartedAt:   started,
		EndedAt:     "", // empty → NULL column
		Archived:    true,
		Running:     true, // transient: must not be persisted in the JSONB doc
	}
	c, err := deriveColumns(meta)
	if err != nil {
		t.Fatal(err)
	}
	if c.sessionID != "s-cols" || !c.archived {
		t.Errorf("sessionID/archived = %q/%v", c.sessionID, c.archived)
	}
	if c.sessionKind == nil || *c.sessionKind != "review" || c.status == nil || *c.status != "active" || c.repo == nil || *c.repo != "org/repo" {
		t.Errorf("kind/status/repo projection wrong: %+v", c)
	}
	if c.issueNumber == nil || *c.issueNumber != 12 {
		t.Errorf("issue_number projection wrong: %v", c.issueNumber)
	}
	if c.prNumber != nil {
		t.Errorf("pr_number should be NULL for 0, got %v", *c.prNumber)
	}
	if c.startedAt == nil || !c.startedAt.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("started_at parse/format wrong: %v", c.startedAt)
	}
	if c.endedAt != nil {
		t.Errorf("ended_at should be NULL for empty string, got %v", c.endedAt)
	}
	// The JSONB doc is the source of truth: Running forced off, caller's
	// pointer not mutated.
	var doc sessions.Metadata
	if err := json.Unmarshal(c.metadata, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Running {
		t.Error("Running must be forced off in the persisted JSONB doc")
	}
	if !meta.Running {
		t.Error("Save/derive must not mutate the caller's pointer")
	}

	// Empty repo/status/kind → NULL columns.
	bare, err := deriveColumns(&sessions.Metadata{SessionID: "s-bare"})
	if err != nil {
		t.Fatal(err)
	}
	if bare.sessionKind != nil || bare.status != nil || bare.repo != nil || bare.issueNumber != nil || bare.prNumber != nil || bare.startedAt != nil || bare.endedAt != nil {
		t.Errorf("unset fields must project to NULL: %+v", bare)
	}

	// Empty session id is rejected (Save enforces SessionID discipline).
	if _, err := deriveColumns(&sessions.Metadata{}); err == nil {
		t.Error("expected error for empty session_id")
	}
	if _, err := deriveColumns(nil); err == nil {
		t.Error("expected error for nil metadata")
	}
	// Malformed RFC3339 timestamps are rejected.
	if _, err := deriveColumns(&sessions.Metadata{SessionID: "s-bad", StartedAt: "yesterday"}); err == nil {
		t.Error("expected error for malformed started_at")
	}
}

// --- IsEmpty (empty-table backfill trigger) tests (zero-infra: fake pgx.Row) ---
//
// The EXISTS probe returns true when rows EXIST; IsEmpty must invert it so a
// fresh database reports empty (backfill fires once) and a populated table
// reports non-empty. A prior revision returned the raw EXISTS and inverted
// the trigger; these tests pin the direction.

type fakeExistsRow struct {
	exists bool
	err    error
}

func (r *fakeExistsRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*(dest[0].(*bool)) = r.exists
	return nil
}

type fakeRower struct {
	row pgx.Row
}

func (f *fakeRower) QueryRow(context.Context, string, ...any) pgx.Row { return f.row }

func TestTableEmptyInvertsExists(t *testing.T) {
	ctx := context.Background()

	// Populated table (EXISTS=true) must report NOT empty: no backfill.
	if empty, err := tableEmpty(ctx, &fakeRower{row: &fakeExistsRow{exists: true}}); err != nil || empty {
		t.Errorf("populated table: empty=%v err=%v, want false/nil", empty, err)
	}
	// Fresh database (EXISTS=false) must report empty: backfill fires.
	if empty, err := tableEmpty(ctx, &fakeRower{row: &fakeExistsRow{exists: false}}); err != nil || !empty {
		t.Errorf("empty table: empty=%v err=%v, want true/nil", empty, err)
	}
	// Probe failures propagate.
	boom := errors.New("probe failed")
	if _, err := tableEmpty(ctx, &fakeRower{row: &fakeExistsRow{err: boom}}); !errors.Is(err, boom) {
		t.Errorf("expected probe error, got %v", err)
	}
}

func TestMigrationIntegrity(t *testing.T) {
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) == 0 {
		t.Fatal("embedded migration set is empty")
	}
	m := migrations[0]
	if m.version != 1 || m.name != "001_sessions.sql" {
		t.Fatalf("first migration = %d/%q, want 1/001_sessions.sql", m.version, m.name)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS schema_migrations",
		"CREATE TABLE IF NOT EXISTS sessions",
		"metadata     JSONB NOT NULL",
		"CREATE INDEX IF NOT EXISTS idx_sessions_repo_issue",
		"CREATE INDEX IF NOT EXISTS idx_sessions_repo_pr",
		"CREATE INDEX IF NOT EXISTS idx_sessions_archived_updated",
	} {
		if !strings.Contains(m.sql, want) {
			t.Errorf("001_sessions.sql missing %q", want)
		}
	}
}

func TestNewPostgresStateStoreRejectsBadDSN(t *testing.T) {
	ctx := context.Background()
	if s, err := NewPostgresStateStore(ctx, ""); err == nil {
		s.Close()
		t.Error("expected error for empty DSN")
	}
	// Invalid sslmode fails config parsing without ever dialing.
	if s, err := NewPostgresStateStore(ctx, "sslmode=bogus host=127.0.0.1 port=1"); err == nil {
		s.Close()
		t.Error("expected error for invalid sslmode DSN")
	}
}

// --- Update transaction tests (zero-infra: fake pgx.Tx) ---
//
// These pin the Update write path's transaction discipline without a
// database: both write paths must commit (a missing Commit previously made
// every Update a silent rollback reporting success), commit failures must
// propagate, and nil-result / fn-error paths must not commit.

type fakeRow struct {
	doc []byte
	err error
}

func (r *fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*(dest[0].(*[]byte)) = r.doc
	return nil
}

type fakeTx struct {
	row       pgx.Row // row returned by QueryRow (the FOR UPDATE select)
	commitErr error
	commits   int
	rollbacks int
	stmts     []string // SQL of every Exec, in order
	args      [][]any  // args of every Exec, in order (parallel to stmts)
}

// upserts reports how many Exec calls were the upsert (as opposed to the
// advisory lock acquisition).
func (f *fakeTx) upserts() int {
	n := 0
	for _, s := range f.stmts {
		if strings.HasPrefix(s, "INSERT INTO sessions") {
			n++
		}
	}
	return n
}

func (f *fakeTx) Commit(context.Context) error {
	f.commits++
	return f.commitErr
}

func (f *fakeTx) Rollback(context.Context) error {
	f.rollbacks++
	return nil
}

func (f *fakeTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.stmts = append(f.stmts, sql)
	f.args = append(f.args, args)
	return pgconn.NewCommandTag("SELECT 1"), nil
}

func (f *fakeTx) QueryRow(context.Context, string, ...any) pgx.Row { return f.row }

// Unused tx methods: fail loudly if the write path ever calls them.
func (f *fakeTx) Begin(context.Context) (pgx.Tx, error) {
	return nil, errors.New("unexpected Begin")
}
func (f *fakeTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, errors.New("unexpected CopyFrom")
}
func (f *fakeTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults {
	panic("unexpected SendBatch")
}
func (f *fakeTx) LargeObjects() pgx.LargeObjects { return pgx.LargeObjects{} }
func (f *fakeTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, errors.New("unexpected Prepare")
}
func (f *fakeTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query")
}
func (f *fakeTx) Conn() *pgx.Conn { return nil }

func TestUpdateSessionTxCommitsExistingRow(t *testing.T) {
	existing := &sessions.Metadata{SessionID: "s-c1", Turns: 3}
	doc, err := json.Marshal(existing)
	if err != nil {
		t.Fatal(err)
	}
	tx := &fakeTx{row: &fakeRow{doc: doc}}
	out, err := updateSessionTx(context.Background(), tx, "s-c1", func(e *sessions.Metadata) (*sessions.Metadata, error) {
		e.Turns++
		return e, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if out == nil || out.Turns != 4 {
		t.Fatalf("expected Turns 4, got %+v", out)
	}
	if tx.upserts() != 1 || tx.commits != 1 {
		t.Errorf("expected 1 upsert + 1 commit, got upserts=%d commits=%d", tx.upserts(), tx.commits)
	}
}

func TestUpdateSessionTxCommitsAbsentRow(t *testing.T) {
	tx := &fakeTx{row: &fakeRow{err: pgx.ErrNoRows}}
	out, err := updateSessionTx(context.Background(), tx, "s-new", func(e *sessions.Metadata) (*sessions.Metadata, error) {
		return &sessions.Metadata{SessionID: "s-new", Turns: 1}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if out == nil || out.SessionID != "s-new" {
		t.Fatalf("expected created row, got %+v", out)
	}
	if tx.upserts() != 1 || tx.commits != 1 {
		t.Errorf("expected 1 upsert + 1 commit, got upserts=%d commits=%d", tx.upserts(), tx.commits)
	}
}

// The advisory lock is what serializes the absent-row create path (FOR UPDATE
// locks zero rows there), so every Update must take it before touching the row.
func TestUpdateSessionTxAcquiresAdvisoryLock(t *testing.T) {
	cases := []struct {
		name string
		row  pgx.Row
	}{
		{"present", &fakeRow{doc: []byte(`{"session_id":"s-lock","turns":1}`)}},
		{"absent", &fakeRow{err: pgx.ErrNoRows}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := &fakeTx{row: tc.row}
			_, err := updateSessionTx(context.Background(), tx, "s-lock", func(e *sessions.Metadata) (*sessions.Metadata, error) {
				if e == nil {
					e = &sessions.Metadata{SessionID: "s-lock"}
				}
				e.Turns++
				return e, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(tx.stmts) == 0 || !strings.HasPrefix(tx.stmts[0], "SELECT pg_advisory_xact_lock") {
				t.Fatalf("first statement must be the advisory lock, got %v", tx.stmts)
			}
			// Regression for issue #527: the lock key must be a Go-hashed
			// int64, never a text parameter Postgres could reject on encoding.
			if len(tx.args) == 0 || len(tx.args[0]) != 1 {
				t.Fatalf("advisory lock must take exactly one argument, got %v", tx.args)
			}
			if _, ok := tx.args[0][0].(int64); !ok {
				t.Fatalf("advisory lock arg must be int64, got %T (%v)", tx.args[0][0], tx.args[0][0])
			}
		})
	}
}

// TestUpdateSessionTxLegacyDoubleLock pins the transitional double-lock: a
// NUL-free session key must take both the new Go-hashed int64 lock and the
// pre-#530 hashtextextended lock, so mixed-version hub replicas keep
// mutually excluding during a rolling upgrade.
func TestUpdateSessionTxLegacyDoubleLock(t *testing.T) {
	tx := &fakeTx{row: &fakeRow{err: pgx.ErrNoRows}}
	_, err := updateSessionTx(context.Background(), tx, "s-double", func(e *sessions.Metadata) (*sessions.Metadata, error) {
		return &sessions.Metadata{SessionID: "s-double"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(tx.stmts) < 2 ||
		!strings.HasPrefix(tx.stmts[0], "SELECT pg_advisory_xact_lock($1)") ||
		!strings.HasPrefix(tx.stmts[1], "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))") {
		t.Fatalf("expected new int64 lock then legacy hashtextextended lock, got %v", tx.stmts)
	}
	if _, ok := tx.args[0][0].(int64); !ok {
		t.Errorf("new lock arg must be int64, got %T (%v)", tx.args[0][0], tx.args[0][0])
	}
	if len(tx.args[1]) != 1 || tx.args[1][0] != any("s-double") {
		t.Errorf("legacy lock must pass the raw text key, got %v", tx.args[1])
	}
}

// TestLegacyAdvisoryLockTxNulSkipped: keys containing NUL bytes are skipped.
// The pre-#530 code rejected them with SQLSTATE 22021 too (issue #527), so
// no old replica ever held a lock for them and there is no exclusion to
// preserve — issuing the legacy statement would only re-introduce the
// encoding failure.
func TestLegacyAdvisoryLockTxNulSkipped(t *testing.T) {
	tx := &fakeTx{}
	if err := legacyAdvisoryLockTx(context.Background(), tx, "repo\x00tag\x00env"); err != nil {
		t.Fatal(err)
	}
	if len(tx.stmts) != 0 {
		t.Fatalf("NUL-bearing key must not take the legacy lock, got %v", tx.stmts)
	}
	if err := legacyAdvisoryLockTx(context.Background(), tx, "plain-key"); err != nil {
		t.Fatal(err)
	}
	if len(tx.stmts) != 1 || !strings.Contains(tx.stmts[0], "hashtextextended") {
		t.Fatalf("plain key must take the hashtextextended lock, got %v", tx.stmts)
	}
}

func TestUpdateSessionTxAdvisoryLockError(t *testing.T) {
	// A lock failure must abort before any read/write/commit: fn must not run.
	tx := &lockErrTx{err: errors.New("lock boom")}
	_, err := updateSessionTx(context.Background(), tx, "s-lockerr", func(*sessions.Metadata) (*sessions.Metadata, error) {
		t.Error("fn must not run when the advisory lock fails")
		return &sessions.Metadata{SessionID: "s-lockerr"}, nil
	})
	if err == nil || !strings.Contains(err.Error(), "advisory lock") {
		t.Fatalf("expected advisory-lock error wrapping 'advisory lock', got %v", err)
	}
	if tx.commits != 0 {
		t.Errorf("expected no commit after lock failure, got %d", tx.commits)
	}
}

// lockErrTx is a fakeTx whose very first Exec (the advisory lock) fails.
type lockErrTx struct {
	fakeTx
	err error
}

func (l *lockErrTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "SELECT pg_advisory_xact_lock") {
		return pgconn.CommandTag{}, l.err
	}
	return l.fakeTx.Exec(ctx, sql, args...)
}

func TestUpdateSessionTxCommitError(t *testing.T) {
	tx := &fakeTx{row: &fakeRow{err: pgx.ErrNoRows}, commitErr: errors.New("boom")}
	_, err := updateSessionTx(context.Background(), tx, "s-fail", func(*sessions.Metadata) (*sessions.Metadata, error) {
		return &sessions.Metadata{SessionID: "s-fail"}, nil
	})
	if err == nil || !strings.Contains(err.Error(), "commit update") {
		t.Fatalf("expected commit error wrapping 'commit update', got %v", err)
	}
	if tx.commits != 1 {
		t.Errorf("expected 1 commit attempt, got %d", tx.commits)
	}
}

func TestUpdateSessionTxNoWritePathsDoNotCommit(t *testing.T) {
	// fn returns nil: no-op, no commit (the deferred rollback releases the lock).
	tx := &fakeTx{row: &fakeRow{err: pgx.ErrNoRows}}
	out, err := updateSessionTx(context.Background(), tx, "s-nil", func(*sessions.Metadata) (*sessions.Metadata, error) {
		return nil, nil
	})
	if out != nil || err != nil {
		t.Fatalf("expected (nil, nil), got (%+v, %v)", out, err)
	}
	// fn errors: no write, no commit.
	boom := errors.New("fn failed")
	_, err = updateSessionTx(context.Background(), tx, "s-err", func(*sessions.Metadata) (*sessions.Metadata, error) {
		return nil, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("expected fn error, got %v", err)
	}
	if tx.upserts() != 0 || tx.commits != 0 {
		t.Errorf("expected no upsert/commit, got upserts=%d commits=%d", tx.upserts(), tx.commits)
	}
}

// --- Migration transaction tests (zero-infra: fake pgx.Tx) ---
//
// These pin the serialization discipline of applyMigrationsTx without a
// database: the first statement in the migration transaction must be the
// advisory lock, a lock failure must abort before any DDL and before
// schema_migrations is read, and already-applied versions must no-op.

// fakeMigRows serves the schema_migrations version read.
type fakeMigRows struct {
	vals []int
	i    int
}

func (f *fakeMigRows) Next() bool                                   { return f.i < len(f.vals) }
func (f *fakeMigRows) Close()                                       {}
func (f *fakeMigRows) Err() error                                   { return nil }
func (f *fakeMigRows) RawValues() [][]byte                          { return nil }
func (f *fakeMigRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (f *fakeMigRows) Values() ([]any, error)                       { return nil, errors.New("Values not implemented") }
func (f *fakeMigRows) CommandTag() pgconn.CommandTag                { return pgconn.NewCommandTag("SELECT 1") }
func (f *fakeMigRows) Conn() *pgx.Conn                              { return nil }
func (f *fakeMigRows) TypeMap() *pgtype.Map                         { return nil }
func (f *fakeMigRows) Scan(dest ...any) error {
	*(dest[0].(*int)) = f.vals[f.i]
	f.i++
	return nil
}

// fakeMigTx is a fake pgx.Tx for applyMigrationsTx: it records every
// statement in order (via the embedded fakeTx), serves the
// schema_migrations read from versions, and can fail the advisory-lock Exec
// (lockErr) or any statement whose SQL contains failSQL (to exercise the
// per-migration error wrapping).
type fakeMigTx struct {
	fakeTx
	versions []int
	lockErr  error
	failSQL  string
	queries  int
}

func (f *fakeMigTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	f.stmts = append(f.stmts, sql)
	if f.lockErr != nil && strings.HasPrefix(sql, "SELECT pg_advisory_xact_lock") {
		return pgconn.CommandTag{}, f.lockErr
	}
	if f.failSQL != "" && strings.Contains(sql, f.failSQL) {
		return pgconn.CommandTag{}, errors.New("fake failure: " + f.failSQL)
	}
	return pgconn.NewCommandTag("SELECT 1"), nil
}

func (f *fakeMigTx) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
	f.queries++
	return &fakeMigRows{vals: f.versions}, nil
}

// The advisory lock is what serializes simultaneous boots: every migration
// transaction must take it first, and only unapplied versions get DDL.
func TestRunMigrationsTxAdvisoryLockFirst(t *testing.T) {
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("fresh database applies every migration under the lock", func(t *testing.T) {
		tx := &fakeMigTx{} // no applied versions
		if err := applyMigrationsTx(context.Background(), tx, migrations); err != nil {
			t.Fatal(err)
		}
		if len(tx.stmts) == 0 || !strings.HasPrefix(tx.stmts[0], "SELECT pg_advisory_xact_lock") {
			t.Fatalf("first statement must be the advisory lock, got %v", tx.stmts)
		}
		if tx.queries != 1 {
			t.Errorf("expected exactly one schema_migrations read, got %d", tx.queries)
		}
		// Every unapplied migration contributes a DDL + record pair, in
		// version order, after the two lock statements (new int64 key +
		// transitional legacy hashtextextended key).
		for i, m := range migrations {
			ddl := tx.stmts[2+2*i]
			rec := tx.stmts[3+2*i]
			if ddl != m.sql {
				t.Errorf("stmt %d = migration DDL of %s? got %q", 2+2*i, m.name, ddl)
			}
			if !strings.HasPrefix(rec, "INSERT INTO schema_migrations") {
				t.Errorf("stmt %d = record of %s, got %q", 3+2*i, m.name, rec)
			}
		}
		if len(tx.stmts) != 2+2*len(migrations) {
			t.Errorf("expected 2 locks + %d DDL/record pairs, got %d statements", len(migrations), len(tx.stmts))
		}
	})
	t.Run("already-migrated database no-ops", func(t *testing.T) {
		versions := make([]int, 0, len(migrations))
		for _, m := range migrations {
			versions = append(versions, m.version)
		}
		tx := &fakeMigTx{versions: versions}
		if err := applyMigrationsTx(context.Background(), tx, migrations); err != nil {
			t.Fatal(err)
		}
		if len(tx.stmts) != 2 ||
			!strings.HasPrefix(tx.stmts[0], "SELECT pg_advisory_xact_lock") ||
			!strings.HasPrefix(tx.stmts[1], "SELECT pg_advisory_xact_lock") {
			t.Fatalf("expected only the two advisory locks, got %v", tx.stmts)
		}
	})
}

func TestRunMigrationsTxAdvisoryLockError(t *testing.T) {
	// A lock failure must abort before any DDL and before schema_migrations
	// is read: no statements beyond the lock, no Query.
	tx := &fakeMigTx{lockErr: errors.New("lock boom")}
	err := applyMigrationsTx(context.Background(), tx, []migration{{version: 1, name: "001_x.sql", sql: "SELECT 1"}})
	if err == nil || !strings.Contains(err.Error(), "advisory lock") {
		t.Fatalf("expected advisory-lock error wrapping 'advisory lock', got %v", err)
	}
	if tx.queries != 0 {
		t.Errorf("schema_migrations must not be read when the lock fails, got %d reads", tx.queries)
	}
	if len(tx.stmts) != 1 {
		t.Errorf("expected only the failed lock statement, got %v", tx.stmts)
	}
}

func TestRunMigrationsTxApplyErrorWrapping(t *testing.T) {
	// DDL failures keep the per-migration wrapping and abort the transaction
	// (the caller rolls back; the lock releases on abort).
	tx := &fakeMigTx{failSQL: "CREATE TABLE sessions"}
	err := applyMigrationsTx(context.Background(), tx, []migration{{version: 1, name: "001_sessions.sql", sql: "CREATE TABLE sessions (id INT)"}})
	if err == nil || !strings.Contains(err.Error(), "state: apply migration 001_sessions.sql") {
		t.Fatalf("expected 'state: apply migration 001_sessions.sql' wrapping, got %v", err)
	}
	if tx.commits != 0 {
		t.Errorf("expected no commit after DDL failure, got %d", tx.commits)
	}
}

// --- Integration tests (gated on TEST_DATABASE_URL; skipped by just check) ---
//
// NOTE: CI does not set TEST_DATABASE_URL, so the end-to-end Postgres write
// path (Save/Get/Update/List round-trips, concurrency, migration idempotency)
// is NOT exercised by the merge gate (`just check`). It is verified manually
// via `TEST_DATABASE_URL=postgres://... go test ./pkg/hub/state/`;
// the zero-infra tests above are the only CI-enforced coverage for this store.

func testStore(t *testing.T) *PostgresStateStore {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres integration test")
	}
	ctx := context.Background()
	s, err := NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatalf("connect TEST_DATABASE_URL: %v", err)
	}
	t.Cleanup(func() {
		// The interface has no Delete: clean up this run's rows directly.
		if _, err := s.pool.Exec(ctx, `DELETE FROM sessions WHERE session_id LIKE 'itest-%'`); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		s.Close()
	})
	return s
}

func itestID() string { return "itest-" + uuid.NewString() }

func TestPostgresStateStoreSaveGet(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	id := itestID()
	meta := &sessions.Metadata{
		SessionID: id, Status: sessions.StatusActive, Repo: "org/repo",
		IssueNumber: 3, StartedAt: "2026-01-01T00:00:00Z", Running: true,
	}
	if err := s.Save(ctx, meta); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.SessionID != id || got.Status != sessions.StatusActive || got.IssueNumber != 3 || got.StartedAt != "2026-01-01T00:00:00Z" {
		t.Errorf("round-trip mismatch: %+v", got)
	}
	if got.Running {
		t.Error("transient Running flag must not be persisted")
	}
	if !meta.Running {
		t.Error("Save must not mutate the caller's pointer")
	}
	// Upsert overwrites.
	meta.Status = sessions.StatusClosed
	if err := s.Save(ctx, meta); err != nil {
		t.Fatal(err)
	}
	got, err = s.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != sessions.StatusClosed {
		t.Errorf("upsert did not overwrite: %+v", got)
	}
}

func TestPostgresStateStoreGetMissing(t *testing.T) {
	s := testStore(t)
	if _, err := s.Get(context.Background(), itestID()); err == nil {
		t.Fatal("expected ErrNotFound")
	} else if !errors.Is(err, sessions.ErrNotFound) {
		t.Fatalf("expected sessions.ErrNotFound, got %v", err)
	}
}

func TestPostgresStateStoreUpdate(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	id := itestID()

	// fn returning nil on an absent row is a no-op: (nil, nil), no insert.
	out, err := s.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing != nil {
			t.Error("expected nil existing for absent row")
		}
		return nil, nil
	})
	if err != nil || out != nil {
		t.Fatalf("nil-fn Update = (%v, %v), want (nil, nil)", out, err)
	}
	if _, err := s.Get(ctx, id); err == nil {
		t.Fatal("nil-fn Update must not insert a row")
	}

	// fn error aborts with no write.
	wantErr := errTestUpdate
	if _, err := s.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		return nil, wantErr
	}); err != wantErr {
		t.Fatalf("fn error = %v, want %v", err, wantErr)
	}
	if _, err := s.Get(ctx, id); err == nil {
		t.Fatal("failed Update must not write a row")
	}

	// Create (existing == nil), then modify under the row lock.
	out, err = s.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing != nil {
			return nil, errTestUpdate // first call only
		}
		return &sessions.Metadata{Status: sessions.StatusActive, Turns: 1}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if out == nil || out.SessionID != id {
		t.Fatalf("create Update returned %+v, want SessionID %q", out, id)
	}
	out, err = s.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil || existing.SessionID != id {
			t.Errorf("existing = %+v, want the created row", existing)
			return nil, errTestUpdate
		}
		existing.Turns += 41
		return existing, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Turns != 42 {
		t.Errorf("Turns = %d, want 42", got.Turns)
	}

	// SessionID mismatch is rejected.
	if _, err := s.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		return &sessions.Metadata{SessionID: itestID()}, nil
	}); err == nil {
		t.Error("expected session_id mismatch error")
	}
}

var errTestUpdate = &testUpdateError{}

type testUpdateError struct{}

func (*testUpdateError) Error() string { return "test update failure" }

func TestPostgresStateStoreConcurrentUpdates(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	id := itestID()
	// Seed the row so every concurrent Update is a locked read-modify-write.
	if err := s.Save(ctx, &sessions.Metadata{SessionID: id, Status: sessions.StatusActive}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				_, err := s.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
					existing.Turns++
					return existing, nil
				})
				if err != nil {
					t.Errorf("concurrent Update: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	got, err := s.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Turns != 200 {
		t.Fatalf("Turns = %d, want exactly 200 (lost updates)", got.Turns)
	}
}

// Concurrent creates via Update on the same absent id must not lose updates:
// the advisory lock serializes the create path so no two callers run fn(nil)
// on the same id (FOR UPDATE alone locks zero rows for an absent row).
func TestPostgresStateStoreConcurrentCreateAbsentRow(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	id := itestID()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				_, err := s.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
					if existing == nil {
						existing = &sessions.Metadata{SessionID: id}
					}
					existing.Turns++
					return existing, nil
				})
				if err != nil {
					t.Errorf("concurrent create Update: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	got, err := s.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Turns != 200 {
		t.Fatalf("Turns = %d, want exactly 200 (create-path lost updates)", got.Turns)
	}
}

func TestPostgresStateStoreList(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	idA, idB := itestID(), itestID()

	// idA: old, open, with derived columns; idB: newer, archived, no issue.
	if err := s.Save(ctx, &sessions.Metadata{
		SessionID: idA, Status: sessions.StatusActive, Repo: "org/a",
		IssueNumber: 5, StartedAt: "2026-01-01T00:00:00Z", EndedAt: "2026-01-01T01:00:00Z",
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // distinct now() ordering
	if err := s.Save(ctx, &sessions.Metadata{
		SessionID: idB, Status: sessions.StatusClosed, Repo: "org/b", Archived: true,
	}); err != nil {
		t.Fatal(err)
	}

	all, err := s.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]*sessions.Metadata{}
	for i := range all {
		byID[all[i].SessionID] = &all[i]
	}
	a, ok := byID[idA]
	if !ok {
		t.Fatal("List missing idA")
	}
	if a.Repo != "org/a" || a.IssueNumber != 5 || a.StartedAt != "2026-01-01T00:00:00Z" || a.EndedAt != "2026-01-01T01:00:00Z" {
		t.Errorf("List decoded idA wrong: %+v", a)
	}
	if _, ok := byID[idB]; !ok {
		t.Fatal("List missing idB")
	}
	// updated_at DESC ordering: rows written earlier (idA) sort last.
	ia, ib := indexOf(all, idA), indexOf(all, idB)
	if ia < ib {
		t.Errorf("List not ordered updated_at DESC: idA at %d, idB at %d", ia, ib)
	}

	// The indexed projection columns were derived from the JSONB docs.
	var (
		idAKind, idAStatus, idARepo  *string
		idAIssue, idAPR              *int
		idAStart, idAEnd, idAUpdated pgtype.Timestamptz
	)
	err = s.pool.QueryRow(ctx, `SELECT session_kind, status, repo, issue_number, pr_number,
		started_at, ended_at, updated_at FROM sessions WHERE session_id = $1`, idA).Scan(
		&idAKind, &idAStatus, &idARepo, &idAIssue, &idAPR,
		&idAStart, &idAEnd, &idAUpdated,
	)
	if err != nil {
		t.Fatal(err)
	}
	if idAStatus == nil || *idAStatus != "active" || idARepo == nil || *idARepo != "org/a" {
		t.Errorf("columns for idA wrong: kind=%v status=%v repo=%v", idAKind, idAStatus, idARepo)
	}
	if idAKind != nil {
		t.Errorf("unset session_kind should be NULL, got %q", *idAKind)
	}
	if idAIssue == nil || *idAIssue != 5 {
		t.Errorf("issue_number = %v, want 5", idAIssue)
	}
	if idAPR != nil {
		t.Errorf("zero pr_number should be NULL, got %d", *idAPR)
	}
	if !idAUpdated.Valid || idAUpdated.Time.IsZero() {
		t.Error("updated_at must be set to now() by the store")
	}
	if !idAStart.Valid || idAStart.Time.UTC().Format(time.RFC3339) != "2026-01-01T00:00:00Z" {
		t.Errorf("started_at round-trip wrong: %v (valid=%v)", idAStart.Time, idAStart.Valid)
	}
	if !idAEnd.Valid || idAEnd.Time.UTC().Format(time.RFC3339) != "2026-01-01T01:00:00Z" {
		t.Errorf("ended_at round-trip wrong: %v (valid=%v)", idAEnd.Time, idAEnd.Valid)
	}
	var archived bool
	if err := s.pool.QueryRow(ctx, `SELECT archived FROM sessions WHERE session_id = $1`, idB).Scan(&archived); err != nil {
		t.Fatal(err)
	}
	if !archived {
		t.Error("archived column not derived for idB")
	}
}

// TestNewPostgresStateStoreConcurrentBoot launches N=8 concurrent
// NewPostgresStateStore calls against the same URL (fresh or already
// migrated): the advisory lock serializes the check-then-apply so every
// caller succeeds — no schema_migrations unique violation — and the table
// ends up with exactly one row per migration version.
func TestNewPostgresStateStoreConcurrentBoot(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres integration test")
	}
	const n = 8
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	var (
		wg    sync.WaitGroup
		start = make(chan struct{})
		errs  = make([]error, n)
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			s, err := NewPostgresStateStore(context.Background(), url)
			if err == nil {
				s.Close()
			}
			errs[i] = err
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent boot %d: %v", i, err)
		}
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect TEST_DATABASE_URL: %v", err)
	}
	defer pool.Close()
	rows, err := pool.Query(ctx, `SELECT version, count(*) FROM schema_migrations GROUP BY version`)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]int{}
	for rows.Next() {
		var v, c int
		if err := rows.Scan(&v, &c); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		seen[v] = c
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(seen) != len(migrations) {
		t.Fatalf("schema_migrations holds %d versions, want %d (%v)", len(seen), len(migrations), seen)
	}
	for _, m := range migrations {
		if seen[m.version] != 1 {
			t.Errorf("migration %d recorded %d times, want exactly 1", m.version, seen[m.version])
		}
	}
}

func TestPostgresStateStoreMigrationIdempotent(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres integration test")
	}
	ctx := context.Background()
	first, err := NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	first.Close()
	second, err := NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatalf("re-running migrations against the same database: %v", err)
	}
	second.Close()
}

// TestPostgresStateStoreBackfillUsesMetadataUpdatedAt imports an object with
// an ancient UpdatedAt and pins that the updated_at column carries the
// metadata's own timestamp (not the import wall clock) and that List orders
// it below a freshly Saved row. Requires a live database (TEST_DATABASE_URL).
func TestPostgresStateStoreBackfillUsesMetadataUpdatedAt(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	ancient := "2024-01-01T00:00:00Z"
	oldID, freshID := itestID(), itestID()

	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(&sessions.Metadata{
		SessionID: oldID, Status: sessions.StatusClosed, Repo: "org/repo",
		StartedAt: ancient, UpdatedAt: ancient,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ds.Put(ctx, sessions.MetadataKey(oldID), data, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BackfillFromStore(ctx, ds); err != nil {
		t.Fatal(err)
	}

	want, err := time.Parse(time.RFC3339, ancient)
	if err != nil {
		t.Fatal(err)
	}
	var got time.Time
	if err := s.pool.QueryRow(ctx, `SELECT updated_at FROM sessions WHERE session_id = $1`, oldID).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if !got.Equal(want) {
		t.Errorf("backfilled updated_at = %v, want %v (metadata timestamp, not cutover time)", got, want)
	}

	if err := s.Save(ctx, &sessions.Metadata{
		SessionID: freshID, Status: sessions.StatusActive, Repo: "org/repo",
		StartedAt: time.Now().UTC().Format(time.RFC3339),
	}); err != nil {
		t.Fatal(err)
	}
	list, err := s.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	iFresh, iOld := indexOf(list, freshID), indexOf(list, oldID)
	if iFresh < 0 || iOld < 0 {
		t.Fatalf("List missing rows: fresh=%d old=%d", iFresh, iOld)
	}
	if iOld < iFresh {
		t.Error("List must order the freshly Saved row above the ancient backfilled row (updated_at DESC)")
	}
}

func indexOf(list []sessions.Metadata, id string) int {
	for i := range list {
		if list[i].SessionID == id {
			return i
		}
	}
	return -1
}
