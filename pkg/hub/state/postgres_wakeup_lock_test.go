package state

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// fakeWakeRow is a pgx.Row carrying a single bool for the SQL-shape tests.
type fakeWakeRow struct {
	val bool
	err error
}

func (r *fakeWakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != 1 {
		return errors.New("fakeWakeRow: expected one scan target")
	}
	target, ok := dest[0].(*bool)
	if !ok {
		return errors.New("fakeWakeRow: scan target is not *bool")
	}
	*target = r.val
	return nil
}

// fakeWakeQuerier records the SQL/args the claim path sends and returns a
// canned row; zero-infra substitute for *pgxpool.Conn.QueryRow.
type fakeWakeQuerier struct {
	sqls []string
	args [][]any
	row  pgx.Row
}

func (f *fakeWakeQuerier) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	f.sqls = append(f.sqls, sql)
	f.args = append(f.args, args)
	return f.row
}

// TestWakeupTickLockSQLShape pins the claim path's SQL discipline without a
// live database: one non-blocking pg_try_advisory_lock statement bound to the
// fixed tick-lock key, with the bool result scanned in (never an error for a
// denied claim — denial is claimed=false, not an error).
func TestWakeupTickLockSQLShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	q := &fakeWakeQuerier{row: &fakeWakeRow{val: true}}
	claimed, err := tryWakeTickLock(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if !claimed {
		t.Fatal("claimed = false, want true for a granted row")
	}
	if len(q.sqls) != 1 || !strings.Contains(q.sqls[0], "pg_try_advisory_lock(") {
		t.Fatalf("unexpected claim SQL: %v", q.sqls)
	}
	if strings.Contains(q.sqls[0], "pg_try_advisory_xact_lock") {
		t.Fatal("claim must use the session-level pg_try_advisory_lock, never the xact-scoped variant")
	}
	if len(q.args) != 1 || len(q.args[0]) != 1 || q.args[0][0] != any(wakeTickLockKey) {
		t.Fatalf("claim args = %v, want exactly [%d] (the fixed key)", q.args[0], wakeTickLockKey)
	}

	// A denied claim scans claimed=false without erroring.
	q2 := &fakeWakeQuerier{row: &fakeWakeRow{val: false}}
	claimed, err = tryWakeTickLock(ctx, q2)
	if err != nil {
		t.Fatalf("denied claim must not error: %v", err)
	}
	if claimed {
		t.Fatal("claimed = true, want false for a denied row")
	}

	// Query failures surface to the caller (which fails open).
	boom := errors.New("boom")
	q3 := &fakeWakeQuerier{row: &fakeWakeRow{err: boom}}
	if _, err := tryWakeTickLock(ctx, q3); !errors.Is(err, boom) {
		t.Fatalf("tryWakeTickLock err = %v, want %v", err, boom)
	}
}

// TestPostgresWakeupTickLockSharesPool pins that the lock rides the state
// store's pool (same-package private-pool reuse, NewPostgresBoardCacheStore
// precedent).
func TestPostgresWakeupTickLockSharesPool(t *testing.T) {
	t.Parallel()
	pgStore := &PostgresStateStore{}
	lock := NewPostgresWakeupTickLock(pgStore)
	if lock.pool != pgStore.pool {
		t.Fatal("tick lock did not share the state store pool (pointer identity)")
	}
}

// --- Integration test (gated on TEST_DATABASE_URL; skipped by just check) ---

// TestPostgresWakeupTickLockContention verifies the cross-replica claim
// semantics against a live database: while replica A holds the claim,
// replica B's TryClaim reports not-claimed; after A releases, B claims.
func TestPostgresWakeupTickLockContention(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	lockA := NewPostgresWakeupTickLock(s)
	lockB := NewPostgresWakeupTickLock(s)

	releaseA, claimedA, err := lockA.TryClaim(ctx)
	if err != nil {
		t.Fatalf("A TryClaim: %v", err)
	}
	if !claimedA {
		t.Fatal("A TryClaim claimed = false, want true on a free lock")
	}

	// B is contended while A holds the claim.
	releaseB, claimedB, err := lockB.TryClaim(ctx)
	if err != nil {
		t.Fatalf("B TryClaim: %v", err)
	}
	if claimedB {
		t.Fatal("B TryClaim claimed = true, want false while A holds the claim")
	}
	if releaseB != nil {
		t.Fatal("B got a non-nil release alongside claimed=false")
	}

	// Release A; B claims next.
	releaseA()
	releaseA() // idempotent: double release must not error or double-unlock
	releaseB, claimedB, err = lockB.TryClaim(ctx)
	if err != nil {
		t.Fatalf("B TryClaim after release: %v", err)
	}
	if !claimedB {
		t.Fatal("B TryClaim claimed = false, want true after A released")
	}
	releaseB()
}
