package state

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// TestBoardPollLeaderLockSQLShape pins the claim path's SQL discipline
// without a live database (mirrors TestWakeupTickLockSQLShape): one
// non-blocking pg_try_advisory_lock statement bound to the fixed sticky
// leader key — distinct from the wake tick-lock key — with the bool result
// scanned in (denial is claimed=false, never an error).
func TestBoardPollLeaderLockSQLShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	if boardPollLeaderLockKey == wakeTickLockKey {
		t.Fatalf("board-poll leader key %d must be distinct from the wake tick-lock key %d",
			boardPollLeaderLockKey, wakeTickLockKey)
	}

	q := &fakeWakeQuerier{row: &fakeWakeRow{val: true}}
	claimed, err := tryBoardPollLock(ctx, q)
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
	if len(q.args) != 1 || len(q.args[0]) != 1 || q.args[0][0] != any(boardPollLeaderLockKey) {
		t.Fatalf("claim args = %v, want exactly [%d] (the fixed leader key)", q.args[0], boardPollLeaderLockKey)
	}

	// A denied claim (a peer holds it) scans claimed=false without erroring.
	q2 := &fakeWakeQuerier{row: &fakeWakeRow{val: false}}
	claimed, err = tryBoardPollLock(ctx, q2)
	if err != nil {
		t.Fatalf("denied claim must not error: %v", err)
	}
	if claimed {
		t.Fatal("claimed = true, want false for a denied row")
	}

	// Query failures surface to the caller (which fails open).
	boom := errors.New("boom")
	q3 := &fakeWakeQuerier{row: &fakeWakeRow{err: boom}}
	if _, err := tryBoardPollLock(ctx, q3); !errors.Is(err, boom) {
		t.Fatalf("tryBoardPollLock err = %v, want %v", err, boom)
	}
}

// TestPostgresBoardPollLeaderLockSharesPool pins that the lock rides the
// state store's pool (same-package private-pool reuse, NewPostgresWakeupTickLock
// precedent).
func TestPostgresBoardPollLeaderLockSharesPool(t *testing.T) {
	t.Parallel()
	pgStore := &PostgresStateStore{}
	lock := NewPostgresBoardPollLeaderLock(pgStore)
	if lock.pool != pgStore.pool {
		t.Fatal("board-poll leader lock did not share the state store pool (pointer identity)")
	}
	if lock.LeaderAlive() {
		t.Fatal("LeaderAlive = true on a freshly constructed lock, want false")
	}
}

// --- Integration test (gated on TEST_DATABASE_URL; skipped by just check) ---

// TestPostgresBoardPollLeaderLockContention verifies the sticky cross-replica
// claim semantics against a live database: while replica A holds the claim,
// A's own TryClaim is holder-idempotent (liveness) and B's reports
// not-claimed; after A releases (simulating pod death), B acquires on its
// next tick.
func TestPostgresBoardPollLeaderLockContention(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	lockA := NewPostgresBoardPollLeaderLock(s)
	lockB := NewPostgresBoardPollLeaderLock(s)

	releaseA, claimedA, err := lockA.TryClaim(ctx)
	if err != nil {
		t.Fatalf("A TryClaim: %v", err)
	}
	if !claimedA {
		t.Fatal("A TryClaim claimed = false, want true on a free lock")
	}
	if !lockA.LeaderAlive() {
		t.Fatal("A LeaderAlive = false while holding a live claim")
	}

	// Holder-idempotent re-claim: A's own liveness check keeps the claim
	// and hands back the same release func.
	releaseA2, claimedA2, err := lockA.TryClaim(ctx)
	if err != nil {
		t.Fatalf("A holder TryClaim: %v", err)
	}
	if !claimedA2 {
		t.Fatal("A holder TryClaim claimed = false, want true (idempotent holder)")
	}
	if releaseA2 == nil {
		t.Fatal("A holder TryClaim returned a nil release")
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

	// A releases (pod death); the lock is genuinely free again.
	releaseA()
	releaseA()  // idempotent: double release must not error or double-unlock
	releaseA2() // the holder-idempotent release func is the same claim: still safe
	if lockA.LeaderAlive() {
		t.Fatal("A LeaderAlive = true after release")
	}

	// B claims on its next tick (failover resumes polling).
	releaseB, claimedB, err = lockB.TryClaim(ctx)
	if err != nil {
		t.Fatalf("B TryClaim after release: %v", err)
	}
	if !claimedB {
		t.Fatal("B TryClaim claimed = false, want true after A released")
	}
	releaseB()
}
