package state

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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

// --- Liveness probe unit tests (no live database) ---

// fakeProbeRow is a pgx.Row carrying a single int (the SELECT 1 probe shape).
type fakeProbeRow struct {
	val int
	err error
}

func (r *fakeProbeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	target, ok := dest[0].(*int)
	if !ok {
		return errors.New("fakeProbeRow: scan target is not *int")
	}
	*target = r.val
	return nil
}

// fakeProbeQuerier records the contexts and SQL the liveness probe sends;
// ctxErrs snapshots ctx.Err() at query time (the probe's defer cancel() has
// fired by the time the caller asserts).
type fakeProbeQuerier struct {
	sqls   []string
	ctxs   []context.Context
	ctxErr []error
	row    pgx.Row
}

func (f *fakeProbeQuerier) QueryRow(ctx context.Context, sql string, _ ...any) pgx.Row {
	f.sqls = append(f.sqls, sql)
	f.ctxs = append(f.ctxs, ctx)
	f.ctxErr = append(f.ctxErr, ctx.Err())
	return f.row
}

// TestBoardPollConnAlive pins the bounded liveness probe: one `SELECT 1`
// round trip on a detached (caller-cancel-immune) context bounded by
// boardPollLivenessTimeout, with any error or unexpected row meaning
// leadership lost.
func TestBoardPollConnAlive(t *testing.T) {
	t.Parallel()

	// Healthy probe: SELECT 1 scans to 1, the probe context carries a
	// bounded deadline within the documented window, and the SQL is the
	// liveness statement (never an advisory-lock call — re-claiming here
	// would race a legitimate peer).
	q := &fakeProbeQuerier{row: &fakeProbeRow{val: 1}}
	if !boardPollConnAlive(context.Background(), q, boardPollLivenessTimeout) {
		t.Fatal("boardPollConnAlive = false on a healthy probe, want true")
	}
	if len(q.sqls) != 1 || q.sqls[0] != boardPollLivenessSQL {
		t.Fatalf("probe SQL = %v, want [%s]", q.sqls, boardPollLivenessSQL)
	}
	deadline, ok := q.ctxs[0].Deadline()
	if !ok {
		t.Fatal("probe context has no deadline: the round trip must be bounded")
	}
	if d := time.Until(deadline); d <= 0 || d > boardPollLivenessTimeout {
		t.Fatalf("probe deadline in %v, want (0, %v]", d, boardPollLivenessTimeout)
	}

	// A failed round trip (closed/half-open connection, dead backend,
	// timeout surfaced by the context) means leadership lost, never a
	// panic or hang.
	boom := errors.New("connection reset by peer")
	if boardPollConnAlive(context.Background(), &fakeProbeQuerier{row: &fakeProbeRow{err: boom}}, boardPollLivenessTimeout) {
		t.Fatal("boardPollConnAlive = true on a probe error, want false (leadership lost)")
	}

	// An already-cancelled caller context must NOT read as leadership
	// loss: the probe detaches from it (WithoutCancel) and stays bounded.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	q3 := &fakeProbeQuerier{row: &fakeProbeRow{val: 1}}
	if !boardPollConnAlive(cancelled, q3, boardPollLivenessTimeout) {
		t.Fatal("boardPollConnAlive = false under a cancelled caller ctx, want true (probe must detach)")
	}
	if q3.ctxErr[0] != nil {
		t.Fatalf("probe ctx err at query time = %v, want nil (detached from the cancelled parent)", q3.ctxErr[0])
	}

	// A probe timeout actually fires: a query that blocks past the timeout
	// yields false instead of hanging the poll tick (short timeout keeps
	// this deterministic and fast).
	if boardPollConnAlive(context.Background(), &blockingProbeQuerier{}, 20*time.Millisecond) {
		t.Fatal("boardPollConnAlive = true on a timed-out probe, want false")
	}
}

// --- Bounded release-path unlock unit tests (no live database) ---

// blockingExecer is a boardPollExecer whose Exec blocks until its context
// expires, then fails like a real client-side cancel would (a black-holed
// backend analogue).
type blockingExecer struct {
	sqls   []string
	args   [][]any
	ctxErr error // ctx.Err() observed at unblock time
}

func (b *blockingExecer) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	b.sqls = append(b.sqls, sql)
	b.args = append(b.args, args)
	<-ctx.Done()
	b.ctxErr = ctx.Err()
	return pgconn.CommandTag{}, ctx.Err()
}

// recordingExecer is a boardPollExecer that records SQL/args and the
// context deadline seen at call time, then succeeds.
type recordingExecer struct {
	sqls     []string
	args     [][]any
	deadline time.Time
}

func (r *recordingExecer) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	r.sqls = append(r.sqls, sql)
	r.args = append(r.args, args)
	r.deadline, _ = ctx.Deadline()
	return pgconn.NewCommandTag("SELECT 1"), nil
}

// TestBoardPollUnlock pins the bounded release-path unlock: one
// pg_advisory_unlock round trip on a detached (caller-cancel-immune)
// context bounded by boardPollLivenessTimeout. A wedged backend must fail
// the Exec at the deadline instead of parking the release forever, which
// would wedge the single board-poll goroutine cluster-wide.
func TestBoardPollUnlock(t *testing.T) {
	t.Parallel()

	// Healthy unlock: the right SQL, the fixed leader key, and a bounded
	// deadline within the documented window, detached from a cancelled
	// caller ctx (release must still attempt the unlock).
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	e := &recordingExecer{}
	boardPollUnlock(cancelled, e)
	if len(e.sqls) != 1 || e.sqls[0] != boardPollUnlockSQL {
		t.Fatalf("unlock SQL = %v, want [%s]", e.sqls, boardPollUnlockSQL)
	}
	if len(e.args) != 1 || len(e.args[0]) != 1 || e.args[0][0] != any(boardPollLeaderLockKey) {
		t.Fatalf("unlock args = %v, want exactly [%d] (the fixed leader key)", e.args[0], boardPollLeaderLockKey)
	}
	if e.deadline.IsZero() {
		t.Fatal("unlock context has no deadline: the round trip must be bounded")
	}
	if d := time.Until(e.deadline); d <= 0 || d > boardPollLivenessTimeout {
		t.Fatalf("unlock deadline in %v, want (0, %v]", d, boardPollLivenessTimeout)
	}

	// A wedged (black-holed) backend: the Exec must unblock at the deadline
	// instead of parking the release forever.
	done := make(chan struct{})
	blocked := &blockingExecer{}
	go func() {
		boardPollUnlock(context.Background(), blocked)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(boardPollLivenessTimeout + 5*time.Second):
		t.Fatal("boardPollUnlock did not return: the unlock Exec is not bounded")
	}
	if blocked.ctxErr != context.DeadlineExceeded {
		t.Fatalf("wedged unlock ended with %v, want context.DeadlineExceeded", blocked.ctxErr)
	}
	if len(blocked.sqls) != 1 || blocked.sqls[0] != boardPollUnlockSQL {
		t.Fatalf("wedged unlock SQL = %v, want [%s]", blocked.sqls, boardPollUnlockSQL)
	}
}

// blockingProbeQuerier is a wakeLockQuerier whose QueryRow blocks until the
// probe context expires, then fails like a real client-side cancel would.
type blockingProbeQuerier struct{}

func (b *blockingProbeQuerier) QueryRow(ctx context.Context, _ string, _ ...any) pgx.Row {
	<-ctx.Done()
	return &fakeProbeRow{err: ctx.Err()}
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

// TestPostgresBoardPollLeaderLockSilentBackendDeath verifies the bounded
// liveness probe against a live database: a Postgres-side backend kill
// (restart/failover/pg_terminate_backend analogue) releases the session-level
// advisory lock without the holder's pgconn ever flipping IsClosed() on its
// own, so the holder's next TryClaim must observe the loss via the probe and
// report claimed=false — a peer can then claim.
func TestPostgresBoardPollLeaderLockSilentBackendDeath(t *testing.T) {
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

	// Kill A's backend server-side, the way a failover or
	// pg_terminate_backend would: Postgres releases the session-level
	// advisory lock; the holder's pgconn stays locally "open" until touched.
	lockA.mu.Lock()
	pinned := lockA.held
	lockA.mu.Unlock()
	if pinned == nil {
		t.Fatal("A holds no pinned connection while claiming leadership")
	}
	var pid int
	if err := pinned.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatalf("pg_backend_pid: %v", err)
	}
	var terminated bool
	if err := s.pool.QueryRow(ctx, "SELECT pg_terminate_backend($1)", pid).Scan(&terminated); err != nil {
		t.Fatalf("pg_terminate_backend: %v", err)
	}
	if !terminated {
		t.Skip("pg_terminate_backend declined (insufficient privileges for this backend)")
	}

	// A's next TryClaim liveness probe must observe the dead backend and
	// report leadership lost — not the stale claimed=true forever.
	releaseA2, claimedA2, err := lockA.TryClaim(ctx)
	if err != nil {
		t.Fatalf("A holder TryClaim after backend kill: %v", err)
	}
	if claimedA2 {
		t.Fatal("A holder TryClaim claimed = true after backend kill, want false (leadership lost)")
	}
	if releaseA2 != nil {
		t.Fatal("A got a non-nil release alongside claimed=false after backend kill")
	}
	if lockA.LeaderAlive() {
		t.Fatal("A LeaderAlive = true after losing leadership")
	}

	// The stale release func A still holds must stay safe to call (idempotent,
	// best-effort on the dead connection) and return the connection to the pool.
	releaseA()

	// B claims on its next tick: the lock is genuinely free after the kill.
	releaseB, claimedB, err := lockB.TryClaim(ctx)
	if err != nil {
		t.Fatalf("B TryClaim after A's backend kill: %v", err)
	}
	if !claimedB {
		t.Fatal("B TryClaim claimed = false, want true after A's backend released the lock")
	}
	releaseB()
}
