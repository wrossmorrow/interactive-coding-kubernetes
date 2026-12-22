package state

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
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
	if len(migrations) != 13 {
		t.Fatalf("embedded migration count = %d, want 13 (001 + 002 + 003 + 004 + 005 + 006 + 007 + 008 + 009 + 010 + 011 + 012 + 013)", len(migrations))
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

	// Migration 003: claim scoping (repos.registered_at) + incremental
	// refresh (changed_at high-water columns with indexes).
	m3 := migrations[2]
	if m3.version != 3 || m3.name != "003_board_claim_scoping.sql" {
		t.Fatalf("third migration = %d/%q, want 3/003_board_claim_scoping.sql", m3.version, m3.name)
	}
	for _, want := range []string{
		"ALTER TABLE repos ADD COLUMN IF NOT EXISTS registered_at TIMESTAMPTZ",
		"ALTER TABLE repos ADD COLUMN IF NOT EXISTS changed_at TIMESTAMPTZ NOT NULL DEFAULT now()",
		"ALTER TABLE issues ADD COLUMN IF NOT EXISTS changed_at TIMESTAMPTZ NOT NULL DEFAULT now()",
		"ALTER TABLE pull_requests ADD COLUMN IF NOT EXISTS changed_at TIMESTAMPTZ NOT NULL DEFAULT now()",
		"CREATE INDEX IF NOT EXISTS idx_board_repos_changed_at",
		"CREATE INDEX IF NOT EXISTS idx_board_issues_changed_at",
		"CREATE INDEX IF NOT EXISTS idx_board_prs_changed_at",
	} {
		if !strings.Contains(m3.sql, want) {
			t.Errorf("003_board_claim_scoping.sql missing %q", want)
		}
	}

	// Migration 004: the partitioned hub_events log (pkg/hub/events
	// PostgresEventLog). Monthly partitions are created in Go, not here.
	m4 := migrations[3]
	if m4.version != 4 || m4.name != "004_hub_events.sql" {
		t.Fatalf("fourth migration = %d/%q, want 4/004_hub_events.sql", m4.version, m4.name)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS hub_events",
		"id         BIGSERIAL",
		"payload    JSONB NOT NULL DEFAULT '{}'::jsonb",
		"PRIMARY KEY (created_at, id)",
		"PARTITION BY RANGE (created_at)",
		"CREATE INDEX IF NOT EXISTS idx_hub_events_repo_created ON hub_events (repo, created_at DESC)",
		"CREATE INDEX IF NOT EXISTS idx_hub_events_session_created ON hub_events (session_id, created_at DESC)",
	} {
		if !strings.Contains(m4.sql, want) {
			t.Errorf("004_hub_events.sql missing %q", want)
		}
	}
	// Static SQL must not create date-named partitions: those are dynamic
	// and owned by events.PostgresEventLog.ensurePartitions.
	if strings.Contains(m4.sql, "PARTITION OF") {
		t.Error("004_hub_events.sql must not create PARTITION OF children (dynamic, created in Go)")
	}

	// Migration 006: the deployments table (state.PostgresDeploymentStore,
	// issue #496), keyed (repo, tag, environment) with a repo/env index.
	m6 := migrations[5]
	if m6.version != 6 || m6.name != "006_deployments.sql" {
		t.Fatalf("sixth migration = %d/%q, want 6/006_deployments.sql", m6.version, m6.name)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS deployments",
		"record      JSONB NOT NULL",
		"PRIMARY KEY (repo, tag, environment)",
		"CREATE INDEX IF NOT EXISTS idx_deployments_repo_env ON deployments (repo, environment)",
	} {
		if !strings.Contains(m6.sql, want) {
			t.Errorf("006_deployments.sql missing %q", want)
		}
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

// TestBoardUpsertSQLCommentsArePostgresValid guards against Go-style `//`
// comments inside SQL string literals: PostgreSQL only recognizes `--` and
// `/* */` comments, so a `//` line inside an upsert statement is a syntax
// error at execution time that shape-matching tests would not catch.
func TestBoardUpsertSQLCommentsArePostgresValid(t *testing.T) {
	for name, sql := range map[string]string{
		"boardUpsertRepoSQL":  boardUpsertRepoSQL,
		"boardUpsertIssueSQL": boardUpsertIssueSQL,
		"boardUpsertPRSQL":    boardUpsertPRSQL,
	} {
		for i, line := range strings.Split(sql, "\n") {
			if strings.Contains(line, "//") {
				t.Errorf("%s line %d contains %q; PostgreSQL has no // comment syntax (use -- or /* */): %s",
					name, i+1, "//", strings.TrimSpace(line))
			}
		}
	}
}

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
	// #444: ETags merge kind-level on conflict — an ETag-less write-through
	// must never erase a polling replica's persisted ETags.
	sqlFlat := strings.Join(strings.Fields(ex.sqls[0]), " ")
	if !strings.Contains(sqlFlat, "etags = repos.etags || EXCLUDED.etags") {
		t.Errorf("repo upsert must merge etags (etags = repos.etags || EXCLUDED.etags), got: %s", ex.sqls[0])
	}
	if strings.Contains(sqlFlat, "etags = EXCLUDED.etags") {
		t.Errorf("repo upsert replaces etags wholesale (clobbers peer ETags, #444): %s", ex.sqls[0])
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
	// #444: an ETag-less write-through must not erase the persisted ETag.
	sqlFlat := strings.Join(strings.Fields(ex.sqls[0]), " ")
	if !strings.Contains(sqlFlat, "etag = COALESCE(NULLIF(EXCLUDED.etag, ''), issues.etag)") {
		t.Errorf("issue upsert must COALESCE an empty incoming etag onto the stored one, got: %s", ex.sqls[0])
	}
	if strings.Contains(sqlFlat, "etag = EXCLUDED.etag") {
		t.Errorf("issue upsert replaces the etag wholesale (clobbers peer ETag, #444): %s", ex.sqls[0])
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
	// #444: per-kind JSONB merge on conflict — a webhook write-through
	// replica without the ETags must not erase the polling replica's.
	sqlFlat := strings.Join(strings.Fields(ex.sqls[0]), " ")
	if !strings.Contains(sqlFlat, "etags = pull_requests.etags || EXCLUDED.etags") {
		t.Errorf("PR upsert must merge etags (etags = pull_requests.etags || EXCLUDED.etags), got: %s", ex.sqls[0])
	}
	if strings.Contains(sqlFlat, "etags = EXCLUDED.etags") {
		t.Errorf("PR upsert replaces etags wholesale (clobbers peer ETags, #444): %s", ex.sqls[0])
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
	args  [][]any
	resps []any // *fakeBoardRows or error, consumed in order
}

func (f *fakeBoardQuerier) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	f.sqls = append(f.sqls, sql)
	f.args = append(f.args, args)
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
	changed := time.Date(2026, 3, 4, 6, 30, 0, 0, time.UTC)
	q := &fakeBoardQuerier{resps: []any{
		&fakeBoardRows{rows: [][]any{{
			"o/r", "github", []byte(`{"tags":"W/1"}`), []byte(`["v1"]`), []byte(`{}`),
			nf, nil, np, nil, changed,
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
	if !repo.ChangedAt.Equal(changed) {
		t.Errorf("repo changed_at = %v, want %v (store-assigned provenance for the repo-row stale guard)", repo.ChangedAt, changed)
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

// --- Work-claiming SQL shape (zero-infra: fake tx / starter) ---

type fakeBoardRow struct {
	repo    string
	scanErr error
}

func (r *fakeBoardRow) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	*(dest[0].(*string)) = r.repo
	return nil
}

// fakeBoardPRRow is a pgx.Row carrying one full pull_requests row (the shape
// scanPRCacheRow scans); the column count / type checks ride the shared
// fakeBoardRows scan.
type fakeBoardPRRow struct {
	rows *fakeBoardRows
}

func (r *fakeBoardPRRow) Scan(dest ...any) error {
	r.rows.Next() // a pgx.Row scans lazily; the fake cursor must advance once
	return r.rows.Scan(dest...)
}

// fakeBoardTx implements the slice of pgx.Tx that claimDueRepoTx and
// updatePRCacheTx use; the embedded nil interface stands in for the rest
// (never called). rows/tags are response queues consumed in order (empty →
// fall back to row / the default UPDATE tag).
type fakeBoardTx struct {
	pgx.Tx
	row       *fakeBoardRow
	rows      []pgx.Row
	tags      []pgconn.CommandTag
	sqls      []string
	args      [][]any
	execErr   error
	commits   int
	rollbacks int
}

func (f *fakeBoardTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	f.sqls = append(f.sqls, sql)
	f.args = append(f.args, args)
	if len(f.rows) > 0 {
		row := f.rows[0]
		f.rows = f.rows[1:]
		return row
	}
	return f.row
}

func (f *fakeBoardTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.sqls = append(f.sqls, sql)
	f.args = append(f.args, args)
	if len(f.tags) > 0 {
		tag := f.tags[0]
		f.tags = f.tags[1:]
		return tag, f.execErr
	}
	return pgconn.NewCommandTag("UPDATE 1"), f.execErr
}

func (f *fakeBoardTx) Commit(context.Context) error   { f.commits++; return nil }
func (f *fakeBoardTx) Rollback(context.Context) error { f.rollbacks++; return nil }

type fakeBoardTxStarter struct {
	tx       *fakeBoardTx
	beginErr error
}

func (f *fakeBoardTxStarter) Begin(context.Context) (pgx.Tx, error) {
	if f.beginErr != nil {
		return nil, f.beginErr
	}
	return f.tx, nil
}

func TestClaimDueRepoSQLShape(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	interval := 15 * time.Minute

	// No due row: pgx.ErrNoRows maps to (false, nil) and the transaction is
	// rolled back without an UPDATE.
	tx := &fakeBoardTx{row: &fakeBoardRow{scanErr: pgx.ErrNoRows}}
	repo, ok, err := claimDueRepo(ctx, &fakeBoardTxStarter{tx: tx}, now, interval)
	if ok || err != nil || repo != "" {
		t.Fatalf("empty claim = (%q, %v, %v), want (\"\", false, nil)", repo, ok, err)
	}
	if tx.commits != 0 || tx.rollbacks != 1 {
		t.Errorf("tx outcomes = commits %d rollbacks %d, want 0/1", tx.commits, tx.rollbacks)
	}
	if len(tx.sqls) != 1 {
		t.Fatalf("tx statements = %v, want just the SELECT", tx.sqls)
	}
	for _, want := range []string{"SELECT repo FROM repos", "next_poll_at <= $1", "rate_limited_until", "registered_at IS NULL OR registered_at > $2", "ORDER BY next_poll_at ASC", "FOR UPDATE SKIP LOCKED"} {
		if !strings.Contains(tx.sqls[0], want) {
			t.Errorf("claim SELECT missing %q: %s", want, tx.sqls[0])
		}
	}
	cutoff := boardClaimCutoff(now, interval)
	if len(tx.args[0]) != 2 || !tx.args[0][0].(time.Time).Equal(now) || !tx.args[0][1].(time.Time).Equal(cutoff) {
		t.Errorf("claim SELECT args = %v, want [%v %v] (now, registration cutoff)", tx.args[0], now, cutoff)
	}

	// One due row: the schedule UPDATE runs with (now, now+interval, repo)
	// and the transaction commits.
	tx2 := &fakeBoardTx{row: &fakeBoardRow{repo: "o/r"}}
	repo, ok, err = claimDueRepo(ctx, &fakeBoardTxStarter{tx: tx2}, now, interval)
	if !ok || err != nil || repo != "o/r" {
		t.Fatalf("due claim = (%q, %v, %v), want (o/r, true, nil)", repo, ok, err)
	}
	if tx2.commits != 1 || tx2.rollbacks != 0 {
		t.Errorf("tx outcomes = commits %d rollbacks %d, want 1/0", tx2.commits, tx2.rollbacks)
	}
	if len(tx2.sqls) != 2 {
		t.Fatalf("tx statements = %v, want SELECT + UPDATE", tx2.sqls)
	}
	if !strings.Contains(tx2.sqls[1], "UPDATE repos SET next_poll_at = $2, last_polled_at = $1 WHERE repo = $3") {
		t.Errorf("schedule UPDATE = %q", tx2.sqls[1])
	}
	upArgs := tx2.args[1]
	if len(upArgs) != 3 || !upArgs[0].(time.Time).Equal(now) ||
		!upArgs[1].(time.Time).Equal(now.Add(interval)) || upArgs[2] != "o/r" {
		t.Errorf("UPDATE args = %v, want [%v %v o/r]", upArgs, now, now.Add(interval))
	}

	// An Exec failure rolls back and surfaces the error.
	tx3 := &fakeBoardTx{row: &fakeBoardRow{repo: "o/r"}, execErr: errors.New("boom")}
	if _, _, err := claimDueRepo(ctx, &fakeBoardTxStarter{tx: tx3}, now, interval); err == nil {
		t.Error("expected error from failed UPDATE")
	}
	if tx3.rollbacks != 1 || tx3.commits != 0 {
		t.Errorf("tx outcomes = commits %d rollbacks %d, want 0/1", tx3.commits, tx3.rollbacks)
	}
}

func TestRegisterReposSQLShape(t *testing.T) {
	ctx := context.Background()
	ex := &fakeBoardExecer{}
	if err := registerBoardRepos(ctx, ex, []string{"o/a", "o/b", " o/a ", "", "  "}); err != nil {
		t.Fatal(err)
	}
	if len(ex.sqls) != 1 {
		t.Fatalf("statements = %d, want 1", len(ex.sqls))
	}
	if !strings.Contains(ex.sqls[0], "INSERT INTO repos (repo, registered_at) VALUES ($1, now()), ($2, now()) ON CONFLICT (repo) DO UPDATE SET registered_at = now()") {
		t.Errorf("register SQL = %q, want an insert that also refreshes registered_at on conflict", ex.sqls[0])
	}
	if len(ex.args[0]) != 2 || ex.args[0][0] != "o/a" || ex.args[0][1] != "o/b" {
		t.Errorf("register args = %v, want [o/a o/b] (blanks + dups dropped)", ex.args[0])
	}

	// Empty input is a no-op; batching keeps statements <= boardRegisterReposBatch.
	ex2 := &fakeBoardExecer{}
	if err := registerBoardRepos(ctx, ex2, nil); err != nil || len(ex2.sqls) != 0 {
		t.Fatalf("empty register = (%d statements, %v), want (0, nil)", len(ex2.sqls), err)
	}
	ex3 := &fakeBoardExecer{}
	repos := make([]string, boardRegisterReposBatch+5)
	for i := range repos {
		repos[i] = fmt.Sprintf("o/r%03d", i)
	}
	if err := registerBoardRepos(ctx, ex3, repos); err != nil {
		t.Fatal(err)
	}
	if len(ex3.sqls) != 2 || len(ex3.args[0]) != boardRegisterReposBatch || len(ex3.args[1]) != 5 {
		t.Fatalf("batched register = %d statements (%d/%d args), want 2 (%d/5)",
			len(ex3.sqls), len(ex3.args[0]), len(ex3.args[1]), boardRegisterReposBatch)
	}

	if err := registerBoardRepos(ctx, &fakeBoardExecer{err: errors.New("boom")}, []string{"o/a"}); err == nil {
		t.Error("expected error from failed register")
	}
}

// TestUpsertRepoCacheSQLShapeKeepsClaimSchedule pins that the cache
// write-through never clobbers the claim schedule or the rate-limit deadline
// on conflict: the UPDATE branch omits next_poll_at / last_polled_at (they
// are written on insert only), so a write-through cannot rewind an in-flight
// ClaimDueRepo claim, omits rate_limited_until, so a non-rate-limited
// replica's routine write-through (zero value) cannot clear a peer replica's
// active rate-limit deadline (the deadline is raised only via the dedicated
// GREATEST upsert in extendRepoRateLimits), and omits registered_at (owned by
// RegisterRepos registration refreshes).
func TestUpsertRepoCacheSQLShapeKeepsClaimSchedule(t *testing.T) {
	ex := &fakeBoardExecer{}
	if err := upsertRepoCache(context.Background(), ex, RepoCacheRecord{Repo: "o/r", NextPollAt: time.Now(), LastPolledAt: time.Now(), RateLimitedUntil: time.Now().Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	setClause := boardUpsertRepoSQL
	if i := strings.Index(setClause, "DO UPDATE SET"); i >= 0 {
		setClause = setClause[i:]
	} else {
		t.Fatal("upsert SQL missing ON CONFLICT branch")
	}
	for _, col := range []string{"next_poll_at", "last_polled_at", "rate_limited_until", "registered_at"} {
		if strings.Contains(setClause, col) {
			t.Errorf("conflict branch writes %s; it must be insert-only (claim/rate-limit-owned)", col)
		}
	}
	if !strings.Contains(setClause, "changed_at        = now()") {
		t.Errorf("conflict branch must bump changed_at (LoadBoardCacheSince high-water), got: %s", setClause)
	}
}

// TestLoadBoardCacheSinceSQLShape pins the incremental refresh contract: a
// non-zero high-water mark renders a "WHERE changed_at > $1" clause with the
// mark as the bound parameter on all three load queries, while a zero mark
// (warm hydration) keeps the unconditional full-table load. This is what
// keeps the per-sweep cross-replica refresh O(delta) instead of reloading the
// full tables on every sweep.
func TestLoadBoardCacheSinceSQLShape(t *testing.T) {
	ctx := context.Background()
	since := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	q := &fakeBoardQuerier{resps: []any{&fakeBoardRows{}, &fakeBoardRows{}, &fakeBoardRows{}}}
	if _, err := loadBoardCacheSince(ctx, q, since); err != nil {
		t.Fatal(err)
	}
	if len(q.sqls) != 3 {
		t.Fatalf("queries = %d, want 3", len(q.sqls))
	}
	for i, sql := range q.sqls {
		if !strings.Contains(sql, "WHERE changed_at > $1") {
			t.Errorf("query %d missing high-water clause: %s", i, sql)
		}
		if len(q.args[i]) != 1 || !q.args[i][0].(time.Time).Equal(since) {
			t.Errorf("query %d args = %v, want [%v]", i, q.args[i], since)
		}
	}

	// Zero since: no WHERE clause and no bound parameter (full load).
	q2 := &fakeBoardQuerier{resps: []any{&fakeBoardRows{}, &fakeBoardRows{}, &fakeBoardRows{}}}
	if _, err := loadBoardCacheSince(ctx, q2, time.Time{}); err != nil {
		t.Fatal(err)
	}
	for i, sql := range q2.sqls {
		// No WHERE clause (full load). The repos query does select the
		// changed_at column — a provenance projection for the repo-row
		// stale guard, not a filter.
		if strings.Contains(sql, "WHERE") {
			t.Errorf("full-load query %d must not filter: %s", i, sql)
		}
		if len(q2.args[i]) != 0 {
			t.Errorf("full-load query %d args = %v, want none", i, q2.args[i])
		}
	}
}

// TestExtendRepoRateLimitsSQLShape pins the batched deadline upsert: one
// statement for the whole repo set (unnest over a text[] parameter, so a 429
// storm costs 1 round-trip instead of 2N), using
// GREATEST(COALESCE(repos.rate_limited_until, $2), $2) so a stale or zero
// incoming value can never lower an existing deadline, and it is an upsert
// (not a bare UPDATE) so a missing repo row is created with the guarded
// deadline instead of the deadline being silently dropped.
func TestExtendRepoRateLimitsSQLShape(t *testing.T) {
	ctx := context.Background()
	until := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	repos := []string{"o/a", "o/b", "o/c"}
	ex := &fakeBoardExecer{}
	if err := extendRepoRateLimits(ctx, ex, repos, until); err != nil {
		t.Fatal(err)
	}
	if len(ex.sqls) != 1 {
		t.Fatalf("statements = %d, want 1 (batched over the whole repo set)", len(ex.sqls))
	}
	sql := ex.sqls[0]
	if !strings.Contains(sql, "INSERT INTO repos (repo, rate_limited_until)") || !strings.Contains(sql, "unnest($1::text[])") || !strings.Contains(sql, "ON CONFLICT (repo) DO UPDATE SET") {
		t.Fatalf("deadline SQL not a batched repo-keyed guarded upsert (a missing row would silently drop the deadline): %q", sql)
	}
	if !strings.Contains(sql, "GREATEST(COALESCE(repos.rate_limited_until, $2), $2)") {
		t.Errorf("deadline SQL lacks monotonic GREATEST semantics (a stale value could lower the deadline): %q", sql)
	}
	if strings.Contains(strings.ToLower(sql), "excluded") {
		t.Errorf("deadline SQL must not read the upsert row: %q", sql)
	}
	if len(ex.args[0]) != 2 {
		t.Fatalf("args = %v, want [repos[] until]", ex.args[0])
	}
	if got, ok := ex.args[0][0].([]string); !ok || !slices.Equal(got, repos) {
		t.Errorf("repo arg = %v, want %v", ex.args[0][0], repos)
	}
	if got, ok := ex.args[0][1].(time.Time); !ok || !got.Equal(until) {
		t.Errorf("deadline arg = %v, want %v", ex.args[0][1], until)
	}

	// Duplicate/blank repo keys are cleaned before binding: one deduplicated
	// array, still a single statement.
	ex2 := &fakeBoardExecer{}
	if err := extendRepoRateLimits(ctx, ex2, []string{"o/a", "o/a", "", " o/a "}, until); err != nil {
		t.Fatal(err)
	}
	if len(ex2.sqls) != 1 || len(ex2.args[0]) != 2 {
		t.Fatalf("dedup statements/args = %d/%v, want 1 statement", len(ex2.sqls), ex2.args[0])
	}
	if got, ok := ex2.args[0][0].([]string); !ok || !slices.Equal(got, []string{"o/a"}) {
		t.Errorf("deduped repo arg = %v, want [o/a]", ex2.args[0][0])
	}

	// A zero deadline is a no-op (cannot extend, never issued); an empty repo
	// list is a no-op too (never issued).
	ex3 := &fakeBoardExecer{}
	if err := extendRepoRateLimits(ctx, ex3, repos, time.Time{}); err != nil || len(ex3.sqls) != 0 {
		t.Errorf("zero deadline = (%d statements, %v), want (0, nil)", len(ex3.sqls), err)
	}
	if err := extendRepoRateLimits(ctx, ex3, nil, until); err != nil || len(ex3.sqls) != 0 {
		t.Errorf("empty repo list = (%d statements, %v), want (0, nil)", len(ex3.sqls), err)
	}
	if len(ex3.sqls) != 0 {
		t.Errorf("degenerate repo lists issued %d statements, want 0", len(ex3.sqls))
	}
	// A non-empty repo list with no usable key (blank/whitespace-only) is
	// rejected: the caller asked to persist a deadline but provided nothing.
	if err := extendRepoRateLimits(ctx, &fakeBoardExecer{}, []string{""}, until); err == nil {
		t.Error("expected error for all-blank repo list")
	}
	if err := extendRepoRateLimits(ctx, &fakeBoardExecer{}, []string{"", " "}, until); err == nil {
		t.Error("expected error for all-blank repo list")
	}
	if err := extendRepoRateLimits(ctx, &fakeBoardExecer{err: errors.New("boom")}, repos, until); err == nil {
		t.Error("expected error from failed deadline upsert")
	}

	// The single-repo method rides the same batched statement.
	ex4 := &fakeBoardExecer{}
	if err := extendRepoRateLimits(ctx, ex4, []string{"o/r"}, until); err != nil || len(ex4.sqls) != 1 {
		t.Fatalf("single-repo = (%d statements, %v), want 1", len(ex4.sqls), err)
	}
	if ex4.sqls[0] != sql {
		t.Errorf("single-repo SQL differs from batched SQL: %q", ex4.sqls[0])
	}
}

// TestUpdatePRSQLShape pins the transactional read-modify-write behind
// UpdatePR (the store-side watermark merge for issue #518): one transaction
// that SELECTs the row FOR UPDATE, applies mutate, and UPDATEs it; a guarded
// INSERT (ON CONFLICT DO NOTHING) for a missing row; the concurrent-insert
// race re-reading under the lock and re-applying mutate to the *stored*
// record; and errors mapped to a rollback. The mutate function stays a
// caller-supplied callback, so the state package never inspects the opaque
// hub payload.
func TestUpdatePRSQLShape(t *testing.T) {
	ctx := context.Background()
	fetched := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	storedRow := func() *fakeBoardPRRow {
		return &fakeBoardPRRow{rows: &fakeBoardRows{rows: [][]any{{
			"o/r", 9, "closed", true, "abc", "def", "v1.1.0", true,
			[]byte(`{"pr":"W/1"}`), []byte(`{"n":1}`), fetched,
		}}}}
	}
	missRow := func() pgx.Row {
		return &fakeBoardPRRow{rows: &fakeBoardRows{scanErr: pgx.ErrNoRows}}
	}
	// mutate: flip state to open, keeping every other field (including the
	// opaque data payload) of the record it is handed.
	mutate := func(existing *PRCacheRecord) PRCacheRecord {
		if existing == nil {
			return PRCacheRecord{Repo: "o/r", Number: 9, State: "open", Data: []byte(`{"n":1}`)}
		}
		out := *existing
		out.State = "open"
		out.ETags = nil
		return out
	}

	t.Run("existing row", func(t *testing.T) {
		tx := &fakeBoardTx{rows: []pgx.Row{storedRow()}}
		if err := updatePRCache(ctx, &fakeBoardTxStarter{tx: tx}, "o/r", 9, mutate); err != nil {
			t.Fatalf("updatePRCache: %v", err)
		}
		if tx.commits != 1 || tx.rollbacks != 0 {
			t.Fatalf("tx outcomes = commits %d rollbacks %d, want 1/0", tx.commits, tx.rollbacks)
		}
		if len(tx.sqls) != 2 {
			t.Fatalf("tx statements = %v, want SELECT FOR UPDATE + UPDATE", tx.sqls)
		}
		if !strings.Contains(tx.sqls[0], "FROM pull_requests WHERE repo = $1 AND number = $2 FOR UPDATE") {
			t.Errorf("read SQL missing keyed FOR UPDATE: %s", tx.sqls[0])
		}
		if !strings.Contains(tx.sqls[1], "UPDATE pull_requests SET") || !strings.Contains(tx.sqls[1], "WHERE repo = $1 AND number = $2") {
			t.Errorf("write SQL missing keyed UPDATE: %s", tx.sqls[1])
		}
		if len(tx.args[0]) != 2 || tx.args[0][0] != "o/r" || tx.args[0][1] != 9 {
			t.Errorf("SELECT args = %v, want [o/r 9]", tx.args[0])
		}
		// The UPDATE carries mutate's result: state flipped, the opaque data
		// payload untouched, and the stored ETag kind surviving the ETag-less
		// mutate result (the store-side merge).
		args := tx.args[1]
		if args[2] != "open" {
			t.Errorf("UPDATE state = %v, want open", args[2])
		}
		if string(args[9].([]byte)) != `{"n":1}` {
			t.Errorf("UPDATE data = %s, want the mutate result's payload", args[9])
		}
		if string(args[8].([]byte)) != `{"pr":"W/1"}` {
			t.Errorf("UPDATE etags = %s, want the stored kind preserved", args[8])
		}
	})

	t.Run("missing row inserts guarded", func(t *testing.T) {
		tx := &fakeBoardTx{rows: []pgx.Row{missRow()}, tags: []pgconn.CommandTag{pgconn.NewCommandTag("INSERT 0 1")}}
		if err := updatePRCache(ctx, &fakeBoardTxStarter{tx: tx}, "o/r", 9, mutate); err != nil {
			t.Fatalf("updatePRCache: %v", err)
		}
		if tx.commits != 1 || tx.rollbacks != 0 {
			t.Fatalf("tx outcomes = commits %d rollbacks %d, want 1/0", tx.commits, tx.rollbacks)
		}
		if len(tx.sqls) != 2 {
			t.Fatalf("tx statements = %v, want SELECT FOR UPDATE + guarded INSERT", tx.sqls)
		}
		if !strings.Contains(tx.sqls[1], "ON CONFLICT (repo, number) DO NOTHING") {
			t.Errorf("insert SQL not conflict-guarded: %s", tx.sqls[1])
		}
		if tx.args[1][2] != "open" {
			t.Errorf("INSERT state = %v, want mutate(nil)'s open", tx.args[1][2])
		}
	})

	t.Run("concurrent insert re-reads under the lock", func(t *testing.T) {
		// Miss → guarded INSERT no-ops (a peer created the row first) → the
		// transaction re-reads FOR UPDATE and applies mutate to the stored
		// record: the peer's payload must not be clobbered by mutate(nil).
		tx := &fakeBoardTx{
			rows: []pgx.Row{missRow(), storedRow()},
			tags: []pgconn.CommandTag{pgconn.NewCommandTag("INSERT 0 0"), pgconn.NewCommandTag("UPDATE 1")},
		}
		if err := updatePRCache(ctx, &fakeBoardTxStarter{tx: tx}, "o/r", 9, mutate); err != nil {
			t.Fatalf("updatePRCache: %v", err)
		}
		if tx.commits != 1 || tx.rollbacks != 0 {
			t.Fatalf("tx outcomes = commits %d rollbacks %d, want 1/0", tx.commits, tx.rollbacks)
		}
		if len(tx.sqls) != 4 {
			t.Fatalf("tx statements = %v, want SELECT + INSERT + SELECT FOR UPDATE + UPDATE", tx.sqls)
		}
		if !strings.Contains(tx.sqls[2], "FOR UPDATE") {
			t.Errorf("re-read not locked: %s", tx.sqls[2])
		}
		if string(tx.args[3][9].([]byte)) != `{"n":1}` || tx.args[3][2] != "open" {
			t.Errorf("final UPDATE = state %v data %s, want mutate(stored row)'s result", tx.args[3][2], tx.args[3][9])
		}
	})

	t.Run("errors roll back", func(t *testing.T) {
		// SELECT failure.
		tx := &fakeBoardTx{rows: []pgx.Row{&fakeBoardPRRow{rows: &fakeBoardRows{scanErr: errors.New("boom")}}}}
		if err := updatePRCache(ctx, &fakeBoardTxStarter{tx: tx}, "o/r", 9, mutate); err == nil {
			t.Fatal("swallowed a SELECT error")
		}
		if tx.rollbacks != 1 || tx.commits != 0 {
			t.Errorf("SELECT-failure tx = commits %d rollbacks %d, want 0/1", tx.commits, tx.rollbacks)
		}
		// INSERT failure.
		tx2 := &fakeBoardTx{rows: []pgx.Row{missRow()}, execErr: errors.New("boom")}
		if err := updatePRCache(ctx, &fakeBoardTxStarter{tx: tx2}, "o/r", 9, mutate); err == nil {
			t.Fatal("swallowed an INSERT error")
		}
		if tx2.rollbacks != 1 || tx2.commits != 0 {
			t.Errorf("INSERT-failure tx = commits %d rollbacks %d, want 0/1", tx2.commits, tx2.rollbacks)
		}
		// A row that vanished between statements (no delete path exists; pin
		// the defensive error) rolls back instead of persisting nothing.
		tx3 := &fakeBoardTx{
			rows: []pgx.Row{missRow(), missRow()},
			tags: []pgconn.CommandTag{pgconn.NewCommandTag("INSERT 0 0")},
		}
		if err := updatePRCache(ctx, &fakeBoardTxStarter{tx: tx3}, "o/r", 9, mutate); err == nil {
			t.Fatal("missing row after a conflict no-op returned no error")
		}
		if tx3.rollbacks != 1 || tx3.commits != 0 {
			t.Errorf("vanished-row tx = commits %d rollbacks %d, want 0/1", tx3.commits, tx3.rollbacks)
		}
	})

	t.Run("validation before the transaction", func(t *testing.T) {
		st := &fakeBoardTxStarter{tx: &fakeBoardTx{}}
		if err := updatePRCache(ctx, st, "", 9, mutate); err == nil {
			t.Fatal("empty repo key returned no error")
		}
		if err := updatePRCache(ctx, st, "o/r", 9, nil); err == nil {
			t.Fatal("nil mutate returned no error")
		}
		if len(st.tx.sqls) != 0 {
			t.Fatalf("validation failure still ran statements: %v", st.tx.sqls)
		}
	})
}
