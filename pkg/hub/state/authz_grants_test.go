package state

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// --- Migration 010 integrity (zero-infra: embedded FS) ---

func TestAuthzGrantMigrationIntegrity(t *testing.T) {
	t.Parallel()
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) != 17 {
		t.Fatalf("embedded migration count = %d, want 17", len(migrations))
	}
	m := migrations[9]
	if m.version != 10 || m.name != "010_authz_grants.sql" {
		t.Fatalf("tenth migration = %d/%q, want 10/010_authz_grants.sql", m.version, m.name)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS authz_grants",
		"PRIMARY KEY (username, owner, repo)",
		"permission  TEXT NOT NULL",
		"stale_until TIMESTAMPTZ NOT NULL",
	} {
		if !strings.Contains(m.sql, want) {
			t.Errorf("010_authz_grants.sql missing %q", want)
		}
	}
}

// --- MemoryAuthzGrantStore ---

func TestMemoryAuthzGrantStoreRoundTrip(t *testing.T) {
	t.Parallel()
	var m MemoryAuthzGrantStore
	ctx := context.Background()
	if _, ok, err := m.LookupAuthzGrant(ctx, "alice", "o", "r"); ok || err != nil {
		t.Fatalf("empty Lookup = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
	g := AuthzGrant{Username: "alice", Owner: "o", Repo: "r", Permission: "write", StaleUntil: time.Now().Add(time.Hour)}
	if err := m.SaveAuthzGrant(ctx, g); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, ok, err := m.LookupAuthzGrant(ctx, "alice", "o", "r")
	if err != nil || !ok {
		t.Fatalf("Lookup = (ok=%v, err=%v), want (true, nil)", ok, err)
	}
	if got != g {
		t.Fatalf("round-trip mismatch: %+v, want %+v", got, g)
	}
	// Last-write-wins upsert on the same key.
	g.Permission = "admin"
	g.StaleUntil = time.Now().Add(2 * time.Hour)
	if err := m.SaveAuthzGrant(ctx, g); err != nil {
		t.Fatalf("Save (upsert): %v", err)
	}
	got, _, _ = m.LookupAuthzGrant(ctx, "alice", "o", "r")
	if got.Permission != "admin" {
		t.Fatalf("upsert did not overwrite: %+v", got)
	}
	// Other keys are untouched.
	if _, ok, _ := m.LookupAuthzGrant(ctx, "bob", "o", "r"); ok {
		t.Fatal("Save leaked a grant for another user")
	}
	// Delete evicts; deleting an absent row is a no-op.
	if err := m.DeleteAuthzGrant(ctx, "alice", "o", "r"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, ok, _ := m.LookupAuthzGrant(ctx, "alice", "o", "r"); ok {
		t.Fatal("grant survived DeleteAuthzGrant")
	}
	if err := m.DeleteAuthzGrant(ctx, "nobody", "o", "r"); err != nil {
		t.Fatalf("Delete (absent): %v", err)
	}
	// Close is a no-op.
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestMemoryAuthzGrantStoreExpiredLookup(t *testing.T) {
	t.Parallel()
	var m MemoryAuthzGrantStore
	ctx := context.Background()
	// A grant whose stale-grace window has passed must read as absent.
	if err := m.SaveAuthzGrant(ctx, AuthzGrant{Username: "alice", Owner: "o", Repo: "r", Permission: "read", StaleUntil: time.Now().Add(-time.Second)}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if _, ok, err := m.LookupAuthzGrant(ctx, "alice", "o", "r"); ok || err != nil {
		t.Fatalf("expired Lookup = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
}

func TestMemoryAuthzGrantStoreRejectsIncompleteKey(t *testing.T) {
	t.Parallel()
	var m MemoryAuthzGrantStore
	for _, g := range []AuthzGrant{
		{Owner: "o", Repo: "r"},
		{Username: "alice", Repo: "r"},
		{Username: "alice", Owner: "o"},
	} {
		if err := m.SaveAuthzGrant(context.Background(), g); err == nil {
			t.Fatalf("SaveAuthzGrant(%+v) = nil error, want validation error", g)
		}
	}
}

func TestMemoryAuthzGrantStorePrunesExpiredOnSave(t *testing.T) {
	t.Parallel()
	var m MemoryAuthzGrantStore
	ctx := context.Background()
	if err := m.SaveAuthzGrant(ctx, AuthzGrant{Username: "expired", Owner: "o", Repo: "r", Permission: "read", StaleUntil: time.Now().Add(-time.Second)}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := m.SaveAuthzGrant(ctx, AuthzGrant{Username: "fresh", Owner: "o", Repo: "r", Permission: "read", StaleUntil: time.Now().Add(time.Hour)}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	m.mu.Lock()
	n := len(m.byKey)
	m.mu.Unlock()
	if n != 1 {
		t.Fatalf("entries after prune-on-save = %d, want 1 (expired row dropped)", n)
	}
}

func TestMemoryAuthzGrantStoreSizeCap(t *testing.T) {
	t.Parallel()
	var m MemoryAuthzGrantStore
	ctx := context.Background()
	future := time.Now().Add(time.Hour)
	// Over-cap churn hard-clears the map (bounded memory; the store is an
	// optimization, never an authority).
	for i := range maxAuthzGrantMemoryEntries + 10 {
		g := AuthzGrant{Username: "u", Owner: "o", Repo: string(rune(i)), Permission: "read", StaleUntil: future}
		if err := m.SaveAuthzGrant(ctx, g); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	m.mu.Lock()
	n := len(m.byKey)
	m.mu.Unlock()
	if n > maxAuthzGrantMemoryEntries {
		t.Fatalf("grant store size = %d, want <= %d", n, maxAuthzGrantMemoryEntries)
	}
	if _, ok, _ := m.LookupAuthzGrant(ctx, "u", "o", string(rune(maxAuthzGrantMemoryEntries+9))); !ok {
		t.Fatal("most recent grant missing after over-cap save")
	}
}

// --- PostgresAuthzGrantStore (zero-infra SQL/args discipline) ---

// fakeAuthzGrantRow is a pgx.Row serving a canned (permission, stale_until)
// pair (the authz_grants lookup scan shape).
type fakeAuthzGrantRow struct {
	perm       string
	staleUntil time.Time
	err        error
}

func (r *fakeAuthzGrantRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	// dest order per authzGrantLookupSQL: &perm, &staleUntil
	*(dest[0].(*string)) = r.perm
	*(dest[1].(*time.Time)) = r.staleUntil
	return nil
}

// fakeAuthzGrantQuerier is an authzGrantQuerier serving one canned row and
// recording the query args.
type fakeAuthzGrantQuerier struct {
	row    pgx.Row
	gotArg []any
}

func (f *fakeAuthzGrantQuerier) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	f.gotArg = args
	return f.row
}

// fakeAuthzGrantExecer is an authzGrantExecer recording the last write.
type fakeAuthzGrantExecer struct {
	gotSQL  string
	gotArgs []any
}

func (f *fakeAuthzGrantExecer) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.gotSQL, f.gotArgs = sql, args
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func TestLookupAuthzGrantScansRow(t *testing.T) {
	t.Parallel()
	until := time.Now().Add(30 * time.Minute).Truncate(time.Millisecond)
	q := &fakeAuthzGrantQuerier{row: &fakeAuthzGrantRow{perm: "write", staleUntil: until}}
	got, ok, err := lookupAuthzGrant(context.Background(), q, "alice", "o", "r")
	if err != nil || !ok {
		t.Fatalf("lookupAuthzGrant = (ok=%v, err=%v), want (true, nil)", ok, err)
	}
	want := AuthzGrant{Username: "alice", Owner: "o", Repo: "r", Permission: "write", StaleUntil: until}
	if got != want {
		t.Fatalf("grant = %+v, want %+v", got, want)
	}
	if len(q.gotArg) != 3 || q.gotArg[0] != "alice" || q.gotArg[1] != "o" || q.gotArg[2] != "r" {
		t.Fatalf("lookup args = %v, want [alice o r]", q.gotArg)
	}
}

func TestLookupAuthzGrantNoRowsIsAbsent(t *testing.T) {
	t.Parallel()
	q := &fakeAuthzGrantQuerier{row: &fakeAuthzGrantRow{err: pgx.ErrNoRows}}
	if _, ok, err := lookupAuthzGrant(context.Background(), q, "alice", "o", "r"); ok || err != nil {
		t.Fatalf("lookupAuthzGrant(no rows) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
}

func TestSaveAuthzGrantUpsertArgs(t *testing.T) {
	t.Parallel()
	until := time.Now().Add(time.Hour)
	e := &fakeAuthzGrantExecer{}
	g := AuthzGrant{Username: "alice", Owner: "o", Repo: "r", Permission: "write", StaleUntil: until}
	if err := saveAuthzGrant(context.Background(), e, g); err != nil {
		t.Fatalf("saveAuthzGrant: %v", err)
	}
	wantArgs := []any{"alice", "o", "r", "write", until}
	if len(e.gotArgs) != len(wantArgs) {
		t.Fatalf("upsert args = %v, want %v", e.gotArgs, wantArgs)
	}
	for i := range wantArgs {
		if e.gotArgs[i] != wantArgs[i] {
			t.Fatalf("upsert args = %v, want %v", e.gotArgs, wantArgs)
		}
	}
	// Validation runs before any SQL.
	if err := saveAuthzGrant(context.Background(), e, AuthzGrant{Username: "alice"}); err == nil {
		t.Fatal("saveAuthzGrant(incomplete key) = nil error, want validation error")
	}
	// The upsert must be the guarded, stale-grace-bounded statement.
	if !strings.Contains(authzGrantUpsertSQL, "stale_until") || !strings.Contains(authzGrantUpsertSQL, "ON CONFLICT (username, owner, repo)") {
		t.Fatalf("authzGrantUpsertSQL missing expected clauses: %s", authzGrantUpsertSQL)
	}
}

func TestDeleteAuthzGrantArgs(t *testing.T) {
	t.Parallel()
	e := &fakeAuthzGrantExecer{}
	if err := deleteAuthzGrant(context.Background(), e, "alice", "o", "r"); err != nil {
		t.Fatalf("deleteAuthzGrant: %v", err)
	}
	if len(e.gotArgs) != 3 || e.gotArgs[0] != "alice" || e.gotArgs[1] != "o" || e.gotArgs[2] != "r" {
		t.Fatalf("delete args = %v, want [alice o r]", e.gotArgs)
	}
}
