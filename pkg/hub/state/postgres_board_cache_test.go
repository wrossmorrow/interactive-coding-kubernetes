package state

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// --- Migration 002 integrity (zero-infra: embedded FS) ---

func TestBoardCacheMigrationIntegrity(t *testing.T) {
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) != 2 {
		t.Fatalf("embedded migration count = %d, want 2 (001 + 002)", len(migrations))
	}
	m := migrations[1]
	if m.version != 2 || m.name != "002_board_cache.sql" {
		t.Fatalf("second migration = %d/%q, want 2/002_board_cache.sql", m.version, m.name)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS repos",
		"CREATE TABLE IF NOT EXISTS issues",
		"CREATE TABLE IF NOT EXISTS pull_requests",
		"CREATE INDEX IF NOT EXISTS idx_board_repos_next_poll",
		"CREATE INDEX IF NOT EXISTS idx_board_issues_repo_state",
		"CREATE INDEX IF NOT EXISTS idx_board_prs_repo_merged_release",
		"repo              TEXT PRIMARY KEY",
		"release_resolved BOOLEAN NOT NULL DEFAULT false",
	} {
		if !strings.Contains(m.sql, want) {
			t.Errorf("002_board_cache.sql missing %q", want)
		}
	}
	// Both record tables carry the composite (repo, number) primary key.
	if n := strings.Count(m.sql, "PRIMARY KEY (repo, number)"); n != 2 {
		t.Errorf("PRIMARY KEY (repo, number) count = %d, want 2 (issues + pull_requests)", n)
	}
}

// --- Pool sharing (zero-infra: no dial; pgxpool.New parses lazily) ---

// boardPoolClosed probes the pool's private closeChan via reflection: a
// closed channel is immediately readable. This pins that the board cache's
// Close never closes the shared pool (pgxpool exposes no public liveness
// probe that distinguishes open from closed without a server).
func boardPoolClosed(p *pgxpool.Pool) bool {
	v := reflect.ValueOf(p).Elem().FieldByName("closeChan")
	ch := reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).
		Elem().Interface().(chan struct{})
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestNewPostgresBoardCacheStoreSharesPool(t *testing.T) {
	ctx := context.Background()
	// pgxpool.New parses the config and builds the pool without dialing; the
	// fake DSN is never connected to.
	pg, err := pgxpool.New(ctx, "postgres://user@127.0.0.1:1/db")
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	pgStore := &PostgresStateStore{pool: pg}

	s := NewPostgresBoardCacheStore(pgStore)
	if s.pool != pgStore.pool {
		t.Fatal("board cache store did not share the state store pool (pointer identity)")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if boardPoolClosed(s.pool) {
		t.Fatal("Close() closed the shared pool; it must be a no-op")
	}
	// The state store must still see the same (open) pool afterwards.
	if pgStore.pool != pg || boardPoolClosed(pgStore.pool) {
		t.Fatal("shared pool ownership diverged after board cache Close")
	}
}

// --- Upsert SQL shape (zero-infra: fake executor) ---

type fakeBoardExecer struct {
	sqls []string
	args [][]any
	err  error
}

func (f *fakeBoardExecer) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.sqls = append(f.sqls, sql)
	f.args = append(f.args, args)
	return pgconn.NewCommandTag("INSERT 0 1"), f.err
}

func TestUpsertRepoCacheSQLShape(t *testing.T) {
	ctx := context.Background()
	rate := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	ex := &fakeBoardExecer{}
	rec := RepoCacheRecord{
		Repo: "o/r", Forge: "github",
		ETags:            map[string]string{"tags": `W/"t1"`, "policy": `W/"p1"`},
		Tags:             []byte(`["v1.0.0"]`),
		AutomergePolicy:  []byte(`{"blockedPaths":[]}`),
		RateLimitedUntil: rate,
	}
	if err := upsertRepoCache(ctx, ex, rec); err != nil {
		t.Fatal(err)
	}
	if len(ex.sqls) != 1 || !strings.Contains(ex.sqls[0], "INSERT INTO repos") ||
		!strings.Contains(ex.sqls[0], "ON CONFLICT (repo) DO UPDATE SET") {
		t.Fatalf("unexpected upsert SQL: %v", ex.sqls)
	}
	args := ex.args[0]
	if args[0] != "o/r" || args[1] != "github" {
		t.Errorf("args[0..1] = %v/%v, want o/r/github", args[0], args[1])
	}
	etags, _ := args[2].([]byte)
	var gotETags map[string]string
	if err := json.Unmarshal(etags, &gotETags); err != nil {
		t.Fatalf("etags arg %s: %v", etags, err)
	}
	if gotETags["tags"] != `W/"t1"` || gotETags["policy"] != `W/"p1"` {
		t.Errorf("etags arg = %v, want marshalled map", gotETags)
	}
	if string(args[3].([]byte)) != `["v1.0.0"]` {
		t.Errorf("tags arg = %v, want raw JSON passthrough", args[3])
	}
	if string(args[4].([]byte)) != `{"blockedPaths":[]}` {
		t.Errorf("automerge_policy arg = %v, want raw JSON passthrough", args[4])
	}
	if args[5] != nil {
		t.Errorf("not_found_until arg = %v, want nil (zero time)", args[5])
	}
	if args[6] != rate {
		t.Errorf("rate_limited_until arg = %v, want %v", args[6], rate)
	}
	if args[7] != nil || args[8] != nil {
		t.Errorf("next_poll_at/last_polled_at args = %v/%v, want nil (COALESCE now() / NULL)", args[7], args[8])
	}

	// Empty forge defaults to 'github'; empty maps/lists persist as the
	// column defaults '{}' / '[]' (never NULL in a NOT NULL column).
	ex2 := &fakeBoardExecer{}
	if err := upsertRepoCache(ctx, ex2, RepoCacheRecord{Repo: "o/empty"}); err != nil {
		t.Fatal(err)
	}
	args = ex2.args[0]
	if args[1] != "github" {
		t.Errorf("empty forge persisted as %v, want github", args[1])
	}
	if string(args[2].([]byte)) != "{}" || string(args[3].([]byte)) != "[]" {
		t.Errorf("empty etags/tags = %s/%s, want {}/[]", args[2], args[3])
	}
	if b, _ := args[4].([]byte); b != nil {
		t.Errorf("nil automerge_policy arg = %v, want nil (nullable column)", b)
	}

	// A missing repo key is rejected, not written.
	if err := upsertRepoCache(ctx, &fakeBoardExecer{}, RepoCacheRecord{}); err == nil {
		t.Error("expected error for empty repo key")
	}
}

func TestUpsertIssueCacheSQLShape(t *testing.T) {
	ctx := context.Background()
	fetched := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	ex := &fakeBoardExecer{}
	rec := IssueCacheRecord{
		Repo: "o/r", Number: 7, State: "closed", Title: "a title",
		ETag: `W/"i1"`, Data: []byte(`{"number":7}`), FetchedAt: fetched,
	}
	if err := upsertIssueCache(ctx, ex, rec); err != nil {
		t.Fatal(err)
	}
	if len(ex.sqls) != 1 || !strings.Contains(ex.sqls[0], "INSERT INTO issues") ||
		!strings.Contains(ex.sqls[0], "ON CONFLICT (repo, number) DO UPDATE SET") {
		t.Fatalf("unexpected upsert SQL: %v", ex.sqls)
	}
	args := ex.args[0]
	if args[0] != "o/r" || args[1] != 7 || args[2] != "closed" || args[3] != "a title" || args[4] != `W/"i1"` {
		t.Errorf("issue projection args = %v", args[:5])
	}
	if string(args[5].([]byte)) != `{"number":7}` {
		t.Errorf("data arg = %v, want raw JSON passthrough", args[5])
	}
	if args[6] != nil || args[7] != nil {
		t.Errorf("updated_at/closed_at args = %v/%v, want nil (NULL)", args[6], args[7])
	}
	if args[8] != fetched {
		t.Errorf("fetched_at arg = %v, want %v", args[8], fetched)
	}

	// Absent payload persists as JSON 'null' (the column is NOT NULL).
	ex2 := &fakeBoardExecer{}
	if err := upsertIssueCache(ctx, ex2, IssueCacheRecord{Repo: "o/r", Number: 8}); err != nil {
		t.Fatal(err)
	}
	if string(ex2.args[0][5].([]byte)) != "null" {
		t.Errorf("empty data arg = %v, want JSON null", ex2.args[0][5])
	}
	if err := upsertIssueCache(ctx, &fakeBoardExecer{}, IssueCacheRecord{Number: 9}); err == nil {
		t.Error("expected error for empty repo key")
	}
}

func TestUpsertPRCacheSQLShape(t *testing.T) {
	ctx := context.Background()
	fetched := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	ex := &fakeBoardExecer{}
	rec := PRCacheRecord{
		Repo: "o/r", Number: 9, State: "closed", Merged: true,
		HeadSHA: "abc123", MergeCommitSHA: "def456",
		ReleaseTag: "v1.1.0", ReleaseResolved: true,
		ETags: map[string]string{"pr": `W/"1"`, "files": `W/"2"`, "pr-reviews": `W/"3"`},
		Data:  []byte(`{"pull":{"number":9}}`), FetchedAt: fetched,
	}
	if err := upsertPRCache(ctx, ex, rec); err != nil {
		t.Fatal(err)
	}
	if len(ex.sqls) != 1 || !strings.Contains(ex.sqls[0], "INSERT INTO pull_requests") ||
		!strings.Contains(ex.sqls[0], "ON CONFLICT (repo, number) DO UPDATE SET") {
		t.Fatalf("unexpected upsert SQL: %v", ex.sqls)
	}
	args := ex.args[0]
	if args[0] != "o/r" || args[1] != 9 || args[2] != "closed" || args[3] != true ||
		args[4] != "abc123" || args[5] != "def456" || args[6] != "v1.1.0" || args[7] != true {
		t.Errorf("PR projection args = %v", args[:8])
	}
	etags, _ := args[8].([]byte)
	for _, want := range []string{`"pr"`, `"files"`, `"pr-reviews"`} {
		if !strings.Contains(string(etags), want) {
			t.Errorf("etags arg %s missing %s", etags, want)
		}
	}
	if string(args[9].([]byte)) != `{"pull":{"number":9}}` {
		t.Errorf("data arg = %v, want raw JSON passthrough", args[9])
	}
	if args[10] != fetched {
		t.Errorf("fetched_at arg = %v, want %v", args[10], fetched)
	}
	if err := upsertPRCache(ctx, &fakeBoardExecer{}, PRCacheRecord{Number: 1}); err == nil {
		t.Error("expected error for empty repo key")
	}
}

func TestBoardCacheUpsertExecErrorPropagates(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("write rejected")
	ex := &fakeBoardExecer{err: boom}
	if err := upsertRepoCache(ctx, ex, RepoCacheRecord{Repo: "o/r"}); !errors.Is(err, boom) {
		t.Errorf("UpsertRepo err = %v, want %v", err, boom)
	}
	if err := upsertIssueCache(ctx, ex, IssueCacheRecord{Repo: "o/r", Number: 1}); !errors.Is(err, boom) {
		t.Errorf("UpsertIssue err = %v, want %v", err, boom)
	}
	if err := upsertPRCache(ctx, ex, PRCacheRecord{Repo: "o/r", Number: 1}); !errors.Is(err, boom) {
		t.Errorf("UpsertPR err = %v, want %v", err, boom)
	}
}

// --- LoadBoardCache scanning (zero-infra: fake pgx.Rows / querier) ---

type fakeBoardRows struct {
	rows    [][]any // one entry per row; one value per column (dest-typed)
	idx     int
	closed  bool
	scanErr error
	err     error
}

func (f *fakeBoardRows) Next() bool {
	if f.idx >= len(f.rows) {
		return false
	}
	f.idx++
	return true
}
func (f *fakeBoardRows) NextResult() bool                             { return false }
func (f *fakeBoardRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (f *fakeBoardRows) Values() ([]any, error)                       { return nil, nil }
func (f *fakeBoardRows) RawValues() [][]byte                          { return nil }
func (f *fakeBoardRows) Conn() *pgx.Conn                              { return nil }
func (f *fakeBoardRows) TypeMap() *pgtype.Map                         { return nil }
func (f *fakeBoardRows) CommandTag() pgconn.CommandTag                { return pgconn.NewCommandTag("SELECT 1") }
func (f *fakeBoardRows) Err() error                                   { return f.err }
func (f *fakeBoardRows) Close()                                       { f.closed = true }

func (f *fakeBoardRows) Scan(dest ...any) error {
	if f.scanErr != nil {
		return f.scanErr
	}
	if f.idx == 0 || f.idx > len(f.rows) {
		return errors.New("Scan called without a current row")
	}
	row := f.rows[f.idx-1]
	if len(row) != len(dest) {
		return errors.New("column count mismatch")
	}
	for i, d := range dest {
		if err := assignBoardFake(row[i], d); err != nil {
			return err
		}
	}
	return nil
}

func assignBoardFake(src any, dest any) error {
	switch d := dest.(type) {
	case *string:
		v, ok := src.(string)
		if !ok {
			return errors.New("not a string value")
		}
		*d = v
	case *int:
		v, ok := src.(int)
		if !ok {
			return errors.New("not an int value")
		}
		*d = v
	case *bool:
		v, ok := src.(bool)
		if !ok {
			return errors.New("not a bool value")
		}
		*d = v
	case *[]byte:
		if src == nil {
			*d = nil
			return nil
		}
		*d = src.([]byte)
	case **[]byte:
		if src == nil {
			*d = nil
			return nil
		}
		v := src.([]byte)
		*d = &v
	case *time.Time:
		if src == nil {
			return errors.New("cannot scan NULL into non-null time.Time")
		}
		*d = src.(time.Time)
	case **time.Time:
		if src == nil {
			*d = nil
			return nil
		}
		v := src.(time.Time)
		*d = &v
	default:
		return errors.New("unsupported scan destination")
	}
	return nil
}

type fakeBoardQuerier struct {
	sqls  []string
	resps []any // *fakeBoardRows or error, consumed in order
}

func (f *fakeBoardQuerier) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	f.sqls = append(f.sqls, sql)
	if len(f.resps) == 0 {
		return nil, errors.New("unexpected extra query")
	}
	switch r := f.resps[0].(type) {
	case error:
		f.resps = f.resps[1:]
		return nil, r
	case *fakeBoardRows:
		f.resps = f.resps[1:]
		return r, nil
	default:
		return nil, errors.New("bad fake response")
	}
}

func TestLoadBoardCacheScansRows(t *testing.T) {
	nf := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	np := time.Date(2026, 3, 3, 2, 0, 0, 0, time.UTC)
	updated := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	fetched := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	q := &fakeBoardQuerier{resps: []any{
		&fakeBoardRows{rows: [][]any{{
			"o/r", "github", []byte(`{"tags":"W/1"}`), []byte(`["v1"]`), []byte(`{}`),
			nf, nil, np, nil,
		}}},
		&fakeBoardRows{rows: [][]any{{
			"o/r", 7, "closed", "a title", `W/"i1"`, []byte(`{"number":7}`), updated, nil, fetched,
		}}},
		&fakeBoardRows{rows: [][]any{{
			"o/r", 9, "closed", true, "abc", "def", "v1.1.0", true,
			[]byte(`{"pr":"W/1"}`), []byte(`{"pull":{}}`), fetched,
		}}},
	}}

	snap, err := loadBoardCache(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"FROM repos", "FROM issues", "FROM pull_requests"} {
		joined := strings.Join(q.sqls, "\n")
		if !strings.Contains(joined, want) {
			t.Errorf("load SQL missing %q (queries: %v)", want, q.sqls)
		}
	}
	if len(snap.Repos) != 1 || len(snap.Issues) != 1 || len(snap.PRs) != 1 {
		t.Fatalf("snapshot sizes = %d/%d/%d, want 1/1/1", len(snap.Repos), len(snap.Issues), len(snap.PRs))
	}

	repo := snap.Repos[0]
	if repo.Repo != "o/r" || repo.Forge != "github" {
		t.Errorf("repo identity = %v/%v", repo.Repo, repo.Forge)
	}
	if repo.ETags["tags"] != `W/1` {
		t.Errorf("repo etags = %v, want tags=W/1", repo.ETags)
	}
	if string(repo.Tags) != `["v1"]` || string(repo.AutomergePolicy) != `{}` {
		t.Errorf("repo tags/policy = %s/%s", repo.Tags, repo.AutomergePolicy)
	}
	if !repo.NotFoundUntil.Equal(nf) || !repo.NextPollAt.Equal(np) {
		t.Errorf("repo deadlines = %v/%v, want %v/%v", repo.NotFoundUntil, repo.NextPollAt, nf, np)
	}
	if !repo.RateLimitedUntil.IsZero() || !repo.LastPolledAt.IsZero() {
		t.Errorf("NULL deadlines must scan to zero time, got %v/%v", repo.RateLimitedUntil, repo.LastPolledAt)
	}

	issue := snap.Issues[0]
	if issue.Repo != "o/r" || issue.Number != 7 || issue.State != "closed" || issue.Title != "a title" ||
		issue.ETag != `W/"i1"` || string(issue.Data) != `{"number":7}` {
		t.Errorf("issue projections = %+v", issue)
	}
	if !issue.UpdatedAt.Equal(updated) || !issue.ClosedAt.IsZero() || !issue.FetchedAt.Equal(fetched) {
		t.Errorf("issue times = %v/%v/%v", issue.UpdatedAt, issue.ClosedAt, issue.FetchedAt)
	}

	pr := snap.PRs[0]
	if pr.Repo != "o/r" || pr.Number != 9 || pr.State != "closed" || !pr.Merged ||
		pr.HeadSHA != "abc" || pr.MergeCommitSHA != "def" || pr.ReleaseTag != "v1.1.0" ||
		!pr.ReleaseResolved || string(pr.Data) != `{"pull":{}}` || !pr.FetchedAt.Equal(fetched) {
		t.Errorf("PR projections = %+v", pr)
	}
	if pr.ETags["pr"] != `W/1` {
		t.Errorf("PR etags = %v, want pr=W/1", pr.ETags)
	}
}

func TestLoadBoardCachePropagatesErrors(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("query failed")
	if _, err := loadBoardCache(ctx, &fakeBoardQuerier{resps: []any{boom}}); !errors.Is(err, boom) {
		t.Errorf("query error = %v, want %v", err, boom)
	}
	q := &fakeBoardQuerier{resps: []any{
		&fakeBoardRows{rows: [][]any{{"o/r"}}}, // one column vs nine dests
		&fakeBoardRows{},
		&fakeBoardRows{},
	}}
	if _, err := loadBoardCache(ctx, q); err == nil {
		t.Error("expected scan/column-count error")
	}
	scanErr := &fakeBoardRows{rows: [][]any{nil}, scanErr: errors.New("scan failed")}
	q2 := &fakeBoardQuerier{resps: []any{scanErr, &fakeBoardRows{}, &fakeBoardRows{}}}
	if _, err := loadBoardCache(ctx, q2); err == nil {
		t.Error("expected scan error")
	}
	rowsBoom := errors.New("rows failed")
	rowsErr := &fakeBoardRows{err: rowsBoom}
	q3 := &fakeBoardQuerier{resps: []any{rowsErr, &fakeBoardRows{}, &fakeBoardRows{}}}
	if _, err := loadBoardCache(ctx, q3); !errors.Is(err, rowsBoom) ||
		!strings.Contains(err.Error(), "board cache load repos") {
		t.Errorf("rows.Err = %v, want wrapped %v", err, rowsErr)
	}
}

// --- Integration tests (gated on TEST_DATABASE_URL; skipped by just check) ---
//
// Manual verification (CI does not set TEST_DATABASE_URL):
//
//	TEST_DATABASE_URL=postgres://user:pass@host/db \
//	  go test ./pkg/hub/state/ -run BoardCache -v

// boardTestStore builds a board cache store on the shared TEST_DATABASE_URL
// pool and cleans up this run's itest- rows from all three tables.
func boardTestStore(t *testing.T) *PostgresBoardCacheStore {
	t.Helper()
	s := testStore(t)
	ctx := context.Background()
	t.Cleanup(func() {
		for _, tbl := range []string{"pull_requests", "issues", "repos"} {
			if _, err := s.pool.Exec(ctx, `DELETE FROM `+tbl+` WHERE repo LIKE 'itest-%'`); err != nil {
				t.Errorf("cleanup %s: %v", tbl, err)
			}
		}
	})
	return NewPostgresBoardCacheStore(s)
}

func TestPostgresBoardCacheRoundTrip(t *testing.T) {
	s := boardTestStore(t)
	ctx := context.Background()
	repo := "itest-" + uuid.NewString()
	nf := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rl := time.Date(2026, 2, 2, 1, 30, 0, 0, time.UTC)
	np := time.Date(2026, 3, 3, 2, 0, 0, 0, time.UTC)
	lp := time.Date(2026, 3, 3, 1, 0, 0, 0, time.UTC)
	updated := time.Date(2026, 2, 1, 4, 5, 6, 0, time.UTC)
	closed := time.Date(2026, 2, 5, 0, 0, 0, 0, time.UTC)
	fetched := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	if err := s.UpsertRepo(ctx, RepoCacheRecord{
		Repo: repo,
		ETags: map[string]string{
			"tags": `W/"t1"`, "policy": `W/"p1"`, "open_issues": `W/"o1"`,
		},
		Tags:            []byte(`["v1.0.0","v1.1.0"]`),
		AutomergePolicy: []byte(`{"blockedPaths":["charts/**"]}`),
		NotFoundUntil:   nf, RateLimitedUntil: rl, NextPollAt: np, LastPolledAt: lp,
	}); err != nil {
		t.Fatalf("UpsertRepo: %v", err)
	}
	const issueNum, prNum = 11, 12
	if err := s.UpsertIssue(ctx, IssueCacheRecord{
		Repo: repo, Number: issueNum, State: "closed", Title: "a title",
		ETag: `W/"i1"`, Data: []byte(`{"number":11,"state":"closed"}`),
		UpdatedAt: updated, ClosedAt: closed, FetchedAt: fetched,
	}); err != nil {
		t.Fatalf("UpsertIssue: %v", err)
	}
	if err := s.UpsertPR(ctx, PRCacheRecord{
		Repo: repo, Number: prNum, State: "closed", Merged: true,
		HeadSHA: "abc123", MergeCommitSHA: "def456",
		ReleaseTag: "v1.1.0", ReleaseResolved: true,
		ETags:     map[string]string{"pr": `W/"1"`, "files": `W/"2"`, "pr-reviews": `W/"3"`},
		Data:      []byte(`{"pull":{"number":12,"merged":true}}`),
		FetchedAt: fetched,
	}); err != nil {
		t.Fatalf("UpsertPR: %v", err)
	}

	snap, err := s.LoadBoardCache(ctx)
	if err != nil {
		t.Fatalf("LoadBoardCache: %v", err)
	}

	var gotRepo *RepoCacheRecord
	for i := range snap.Repos {
		if snap.Repos[i].Repo == repo {
			gotRepo = &snap.Repos[i]
		}
	}
	if gotRepo == nil {
		t.Fatal("repo row missing after round-trip")
	}
	if gotRepo.Forge != "github" {
		t.Errorf("forge = %q, want github (empty-forge default)", gotRepo.Forge)
	}
	if len(gotRepo.ETags) != 3 || gotRepo.ETags["tags"] != `W/"t1"` ||
		gotRepo.ETags["policy"] != `W/"p1"` || gotRepo.ETags["open_issues"] != `W/"o1"` {
		t.Errorf("repos.etags round-trip = %v", gotRepo.ETags)
	}
	if !bytes.Equal(gotRepo.Tags, []byte(`["v1.0.0","v1.1.0"]`)) {
		t.Errorf("tags round-trip = %s", gotRepo.Tags)
	}
	if !bytes.Equal(gotRepo.AutomergePolicy, []byte(`{"blockedPaths":["charts/**"]}`)) {
		t.Errorf("automerge_policy round-trip = %s", gotRepo.AutomergePolicy)
	}
	for name, got := range map[string]time.Time{
		"not_found_until": gotRepo.NotFoundUntil, "rate_limited_until": gotRepo.RateLimitedUntil,
		"next_poll_at": gotRepo.NextPollAt, "last_polled_at": gotRepo.LastPolledAt,
	} {
		want := map[string]time.Time{
			"not_found_until": nf, "rate_limited_until": rl, "next_poll_at": np, "last_polled_at": lp,
		}[name]
		if !got.Equal(want) {
			t.Errorf("%s round-trip = %v, want %v", name, got, want)
		}
	}

	var gotIssue *IssueCacheRecord
	for i := range snap.Issues {
		if snap.Issues[i].Repo == repo && snap.Issues[i].Number == issueNum {
			gotIssue = &snap.Issues[i]
		}
	}
	if gotIssue == nil {
		t.Fatal("issue row missing after round-trip")
	}
	if gotIssue.State != "closed" || gotIssue.Title != "a title" || gotIssue.ETag != `W/"i1"` {
		t.Errorf("issue projections = %q/%q/%q", gotIssue.State, gotIssue.Title, gotIssue.ETag)
	}
	if !bytes.Equal(gotIssue.Data, []byte(`{"number":11,"state":"closed"}`)) {
		t.Errorf("issue data round-trip = %s", gotIssue.Data)
	}
	if !gotIssue.UpdatedAt.Equal(updated) || !gotIssue.ClosedAt.Equal(closed) || !gotIssue.FetchedAt.Equal(fetched) {
		t.Errorf("issue times = %v/%v/%v, want %v/%v/%v",
			gotIssue.UpdatedAt, gotIssue.ClosedAt, gotIssue.FetchedAt, updated, closed, fetched)
	}

	var gotPR *PRCacheRecord
	for i := range snap.PRs {
		if snap.PRs[i].Repo == repo && snap.PRs[i].Number == prNum {
			gotPR = &snap.PRs[i]
		}
	}
	if gotPR == nil {
		t.Fatal("PR row missing after round-trip")
	}
	if gotPR.State != "closed" || !gotPR.Merged || gotPR.HeadSHA != "abc123" ||
		gotPR.MergeCommitSHA != "def456" || gotPR.ReleaseTag != "v1.1.0" || !gotPR.ReleaseResolved {
		t.Errorf("PR projections = %+v", gotPR)
	}
	if len(gotPR.ETags) != 3 || gotPR.ETags["pr"] != `W/"1"` || gotPR.ETags["files"] != `W/"2"` ||
		gotPR.ETags["pr-reviews"] != `W/"3"` {
		t.Errorf("pull_requests.etags round-trip = %v", gotPR.ETags)
	}
	if !bytes.Equal(gotPR.Data, []byte(`{"pull":{"number":12,"merged":true}}`)) {
		t.Errorf("PR data round-trip = %s", gotPR.Data)
	}
	if !gotPR.FetchedAt.Equal(fetched) {
		t.Errorf("PR fetched_at = %v, want %v", gotPR.FetchedAt, fetched)
	}

	// A second upsert overwrites the first row (last-write-wins, no dupes).
	if err := s.UpsertPR(ctx, PRCacheRecord{
		Repo: repo, Number: prNum, State: "open",
		ReleaseTag: "v2.0.0", ReleaseResolved: true,
		Data: []byte(`{"pull":{"number":12}}`), FetchedAt: fetched,
	}); err != nil {
		t.Fatalf("UpsertPR (overwrite): %v", err)
	}
	snap2, err := s.LoadBoardCache(ctx)
	if err != nil {
		t.Fatalf("LoadBoardCache (after overwrite): %v", err)
	}
	n := 0
	for _, pr := range snap2.PRs {
		if pr.Repo == repo && pr.Number == prNum {
			n++
			if pr.State != "open" || pr.ReleaseTag != "v2.0.0" || pr.Merged || pr.HeadSHA != "" {
				t.Errorf("overwritten PR = %+v, want state=open release_tag=v2.0.0 merged=false", pr)
			}
		}
	}
	if n != 1 {
		t.Errorf("PR rows after overwrite = %d, want 1", n)
	}
}
