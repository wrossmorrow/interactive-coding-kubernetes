package state

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// depDoc is a minimal opaque hub-style record document for the round-trip
// tests: the state package only ever treats it as bytes.
func depDoc(repo, tag, env, status string) []byte {
	data, err := json.Marshal(map[string]any{
		"repo":        repo,
		"tag":         tag,
		"environment": env,
		"status":      status,
	})
	if err != nil {
		panic(err)
	}
	return data
}

func newFileDepStore(t *testing.T) *FileDeploymentStore {
	t.Helper()
	s, err := NewFileDeploymentStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// --- FileDeploymentStore (zero-infra JSON fallback) ---

func TestFileDeploymentStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := newFileDepStore(t)
	const repo = "wrossmorrow/interactive-coding-kubernetes"

	// Load of an absent key reports ErrDeploymentNotFound.
	if _, err := s.Load(ctx, repo, "v1.0.0", "production"); !errors.Is(err, ErrDeploymentNotFound) {
		t.Fatalf("Load absent = %v, want ErrDeploymentNotFound", err)
	}

	// Save/Load round-trips the exact document bytes.
	if err := s.Save(ctx, repo, "v1.0.0", "production", depDoc(repo, "v1.0.0", "production", "deploying")); err != nil {
		t.Fatal(err)
	}
	got, err := s.Load(ctx, repo, "v1.0.0", "production")
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(got, &doc); err != nil {
		t.Fatal(err)
	}
	if doc["status"] != "deploying" || doc["tag"] != "v1.0.0" {
		t.Fatalf("round-tripped doc = %v", doc)
	}

	// A second Save on the same key upserts (never duplicates).
	if err := s.Save(ctx, repo, "v1.0.0", "production", depDoc(repo, "v1.0.0", "production", "verified")); err != nil {
		t.Fatal(err)
	}
	got, err = s.Load(ctx, repo, "v1.0.0", "production")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(got, &doc); err != nil {
		t.Fatal(err)
	}
	if doc["status"] != "verified" {
		t.Fatalf("upsert did not replace the record: %v", doc)
	}

	// Distinct keys coexist; repo-scoped and global lists see them.
	if err := s.Save(ctx, repo, "v1.1.0", "staging", depDoc(repo, "v1.1.0", "staging", "failed")); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, "other/repo", "v0.1.0", "production", depDoc("other/repo", "v0.1.0", "production", "rolled_back")); err != nil {
		t.Fatal(err)
	}
	docs, err := s.List(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 2 {
		t.Fatalf("List(repo) = %d docs, want 2", len(docs))
	}
	for _, d := range docs {
		if d.Repo != repo {
			t.Errorf("List(repo) leaked foreign record %q", d.Repo)
		}
	}
	// Projection columns match the document fields.
	tags := []string{docs[0].Tag, docs[1].Tag}
	slices.Sort(tags)
	if tags[0] != "v1.0.0" || tags[1] != "v1.1.0" {
		t.Errorf("List(repo) tags = %v", tags)
	}
	all, err := s.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Fatalf("List(\"\") = %d docs, want 3", len(all))
	}
	// An unknown repo lists empty (nil), not an error.
	empty, err := s.List(ctx, "no/such-repo")
	if err != nil || len(empty) != 0 {
		t.Fatalf("List(unknown) = %v, %v; want empty, nil", empty, err)
	}
}

func TestFileDeploymentStoreRejectsEmptyKey(t *testing.T) {
	ctx := context.Background()
	s := newFileDepStore(t)
	if err := s.Save(ctx, "", "v1", "production", depDoc("org/repo", "v1", "production", "deploying")); err == nil {
		t.Error("Save with empty repo: want error")
	}
	if _, err := s.Load(ctx, "", "v1", "production"); !errors.Is(err, ErrDeploymentNotFound) {
		t.Errorf("Load with empty repo = %v, want ErrDeploymentNotFound", err)
	}
	if err := s.Update(ctx, "", "v1", "production", func([]byte) ([]byte, error) { return nil, nil }); err == nil {
		t.Error("Update with empty repo: want error")
	}
}

// TestFileDeploymentStoreUpdate proves Update is the atomic read-merge-
// write path: mergeFn sees the persisted document (nil on first write),
// its error aborts with no write, and N concurrent appends to the same key
// all survive (no lost updates).
func TestFileDeploymentStoreUpdate(t *testing.T) {
	ctx := context.Background()
	s := newFileDepStore(t)
	const repo = "org/repo"

	// First write: mergeFn receives nil.
	var seenExisting []byte
	var sawExisting bool
	if err := s.Update(ctx, repo, "v1.0.0", "production", func(existing []byte) ([]byte, error) {
		seenExisting = existing
		sawExisting = existing != nil
		return depDoc(repo, "v1.0.0", "production", "deploying"), nil
	}); err != nil {
		t.Fatal(err)
	}
	if sawExisting || seenExisting != nil {
		t.Fatalf("first Update: mergeFn existing = %q, want nil", seenExisting)
	}

	// Second write: mergeFn receives the persisted document.
	if err := s.Update(ctx, repo, "v1.0.0", "production", func(existing []byte) ([]byte, error) {
		if !json.Valid(existing) || !bytes.Contains(existing, []byte("deploying")) {
			t.Errorf("mergeFn existing = %s, want the persisted doc", existing)
		}
		return depDoc(repo, "v1.0.0", "production", "verified"), nil
	}); err != nil {
		t.Fatal(err)
	}

	// A mergeFn error aborts with no write.
	mergeErr := errors.New("merge boom")
	if err := s.Update(ctx, repo, "v1.0.0", "production", func([]byte) ([]byte, error) { return nil, mergeErr }); !errors.Is(err, mergeErr) {
		t.Fatalf("Update mergeFn error = %v, want %v", err, mergeErr)
	}
	docs, err := s.List(ctx, repo)
	if err != nil || len(docs) != 1 {
		t.Fatalf("after merge error: List = %v, %v; want 1 unchanged record", docs, err)
	}
	var doc map[string]any
	if err := json.Unmarshal(docs[0].Doc, &doc); err != nil || doc["status"] != "verified" {
		t.Fatalf("record changed after merge error: %v", docs[0].Doc)
	}
}

// TestFileDeploymentStoreConcurrentUpdate proves the whole load-merge-save
// sequence runs under one critical section: N goroutines appending to the
// same key concurrently each see the previous state, so no increment is
// lost (the pre-Update Load→merge→Save handler sequence lost these).
func TestFileDeploymentStoreConcurrentUpdate(t *testing.T) {
	ctx := context.Background()
	s := newFileDepStore(t)
	const repo, tag, env = "org/repo", "v1.0.0", "production"
	const n = 16

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.Update(ctx, repo, tag, env, func(existing []byte) ([]byte, error) {
				count := 0
				var doc struct {
					Count int `json:"count"`
				}
				if len(existing) > 0 {
					_ = json.Unmarshal(existing, &doc)
					count = doc.Count
				}
				return json.Marshal(map[string]any{
					"repo": repo, "tag": tag, "environment": env, "count": count + 1,
				})
			})
		}()
	}
	wg.Wait()

	docs, err := s.List(ctx, repo)
	if err != nil || len(docs) != 1 {
		t.Fatalf("List = %v, %v; want 1 record", docs, err)
	}
	var doc struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(docs[0].Doc, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Count != n {
		t.Fatalf("final count = %d, want %d (lost updates under concurrent Update)", doc.Count, n)
	}
}

func TestFileDeploymentStoreKeyIsPathSafe(t *testing.T) {
	ctx := context.Background()
	s := newFileDepStore(t)
	// A key with traversal/separator characters must not escape the root.
	evil := "../../escape"
	if err := s.Save(ctx, evil, "v1", "production", depDoc(evil, "v1", "production", "deploying")); err != nil {
		t.Fatal(err)
	}
	docs, err := s.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || docs[0].Repo != evil {
		t.Fatalf("List = %v, want 1 record for %q", docs, evil)
	}
	// The flattened+hashed file name guarantees exactly one file in the
	// root: nothing escaped it.
	entries, err := os.ReadDir(s.root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("root holds %d entries, want exactly 1", len(entries))
	}
}

// --- PostgresDeploymentStore (zero-infra + gated integration) ---

// TestNewPostgresDeploymentStoreSharesPool mirrors the board cache's pool
// sharing test: the deployment store must reuse the state store's pool
// (pointer identity) and its Close must never close that shared pool.
func TestNewPostgresDeploymentStoreSharesPool(t *testing.T) {
	ctx := context.Background()
	// pgxpool.New parses the config and builds the pool without dialing; the
	// fake DSN is never connected to.
	pg, err := pgxpool.New(ctx, "postgres://user@127.0.0.1:1/db")
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	pgStore := &PostgresStateStore{pool: pg}

	s := NewPostgresDeploymentStore(pgStore)
	if s.pool != pgStore.pool {
		t.Fatal("deployment store did not share the state store pool (pointer identity)")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if boardPoolClosed(s.pool) {
		t.Fatal("Close() closed the shared pool; it must be a no-op")
	}
}

// --- advisory-lock key + zero-infra updateDeploymentTx tests ---

// TestAdvisoryLockKey: the Go-side lock key must be unambiguous (the tuple
// mapping must not collide merely because one component ends where the next
// begins) and must tolerate arbitrary bytes, including NUL, since Postgres
// rejects NUL in text parameters (issue #527 — the key never reaches Postgres
// as text, but the hash input must still be well-defined).
func TestAdvisoryLockKey(t *testing.T) {
	if advisoryLockKey("ab", "c") == advisoryLockKey("a", "bc") {
		t.Fatal(`length-prefixed components collided: ("ab","c") == ("a","bc")`)
	}
	if advisoryLockKey("repo", "tag") == advisoryLockKey("tag", "repo") {
		t.Fatal("component order does not affect the key")
	}
	if advisoryLockKey("repo", "") == advisoryLockKey("repo", "\x00") {
		t.Fatal("empty and NUL components must hash differently")
	}
	if advisoryLockKey("repo", "tag", "env") != advisoryLockKey("repo", "tag", "env") {
		t.Fatal("advisoryLockKey must be deterministic")
	}
	_ = advisoryLockKey("a\x00b", "c") // must not panic on NUL bytes
}

// TestUpdateDeploymentTxAdvisoryLockIsInt64 is the zero-infra regression
// test for issue #527: the advisory lock must be taken as
// `SELECT pg_advisory_xact_lock($1)` with a Go-hashed int64 argument. The
// old code passed a NUL-joined text key through hashtextextended, which real
// Postgres rejected with SQLSTATE 22021; a fake tx cannot catch the encoding
// error itself, but asserting the argument type pins the encoding-safe
// call shape.
func TestUpdateDeploymentTxAdvisoryLockIsInt64(t *testing.T) {
	tx := &fakeTx{row: &fakeRow{doc: []byte(`{"status":"deploying"}`)}}
	err := updateDeploymentTx(context.Background(), tx, "wrossmorrow/repo", "v1.0.0", "production",
		func([]byte) ([]byte, error) {
			return depDoc("wrossmorrow/repo", "v1.0.0", "production", "verified"), nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if len(tx.stmts) == 0 || !strings.HasPrefix(tx.stmts[0], "SELECT pg_advisory_xact_lock") {
		t.Fatalf("first statement must be the advisory lock, got %v", tx.stmts)
	}
	if len(tx.args) == 0 || len(tx.args[0]) != 1 {
		t.Fatalf("advisory lock must take exactly one argument, got %v", tx.args)
	}
	if _, ok := tx.args[0][0].(int64); !ok {
		t.Fatalf("advisory lock arg must be int64, got %T (%v)", tx.args[0][0], tx.args[0][0])
	}
	if deploymentUpserts(tx) != 1 || tx.commits != 1 {
		t.Errorf("expected 1 upsert + 1 commit, got upserts=%d commits=%d", deploymentUpserts(tx), tx.commits)
	}
	// No transitional legacy double-lock: the old NUL-joined key was always
	// rejected by Postgres (issue #527), so pre-#530 replicas never held
	// the deployment lock — hashtextextended must not appear at all.
	for _, s := range tx.stmts {
		if strings.Contains(s, "hashtextextended") {
			t.Fatalf("deployment lock must not take the legacy hashtextextended lock, got %q", s)
		}
	}
}

// TestUpdateDeploymentTxReadMergeWrite covers the updateDeploymentTx
// transaction shape with a fake tx: absent row -> mergeFn(nil), present row
// -> mergeFn sees the persisted document; a mergeFn error aborts before any
// write; a lock failure aborts before fn runs.
func TestUpdateDeploymentTxReadMergeWrite(t *testing.T) {
	// Absent row: mergeFn receives nil.
	tx := &fakeTx{row: &fakeRow{err: pgx.ErrNoRows}}
	var sawExisting bool
	err := updateDeploymentTx(context.Background(), tx, "r", "t", "e", func(existing []byte) ([]byte, error) {
		sawExisting = existing != nil
		return depDoc("r", "t", "e", "deploying"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if sawExisting {
		t.Fatal("absent row: mergeFn received a non-nil existing document")
	}
	if n := deploymentUpserts(tx); n != 1 || tx.commits != 1 {
		t.Errorf("expected 1 upsert + 1 commit, got upserts=%d commits=%d", n, tx.commits)
	}

	// Present row: mergeFn sees the persisted document.
	tx = &fakeTx{row: &fakeRow{doc: depDoc("r", "t", "e", "deploying")}}
	var gotExisting []byte
	err = updateDeploymentTx(context.Background(), tx, "r", "t", "e", func(existing []byte) ([]byte, error) {
		gotExisting = existing
		return depDoc("r", "t", "e", "verified"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(gotExisting, []byte("deploying")) {
		t.Fatalf("mergeFn existing = %s, want the persisted doc", gotExisting)
	}

	// mergeFn error: no upsert, no commit.
	mergeErr := errors.New("merge boom")
	tx = &fakeTx{row: &fakeRow{err: pgx.ErrNoRows}}
	if err := updateDeploymentTx(context.Background(), tx, "r", "t", "e", func([]byte) ([]byte, error) { return nil, mergeErr }); !errors.Is(err, mergeErr) {
		t.Fatalf("Update mergeFn error = %v, want %v", err, mergeErr)
	}
	if deploymentUpserts(tx) != 0 || tx.commits != 0 {
		t.Errorf("mergeFn error must abort with no write/commit, got upserts=%d commits=%d", deploymentUpserts(tx), tx.commits)
	}

	// Advisory lock failure: aborts before mergeFn runs.
	lockTx := &lockErrTx{err: errors.New("lock boom")}
	err = updateDeploymentTx(context.Background(), lockTx, "r", "t", "e", func([]byte) ([]byte, error) {
		return nil, errors.New("mergeFn must not run when the advisory lock fails")
	})
	if err == nil || !strings.Contains(err.Error(), "advisory lock") {
		t.Fatalf("expected advisory-lock error wrapping 'advisory lock', got %v", err)
	}
	if lockTx.commits != 0 {
		t.Errorf("expected no commit after lock failure, got %d", lockTx.commits)
	}
}

// deploymentUpserts reports how many Exec calls on tx were the deployments
// upsert (as opposed to the advisory lock acquisition).
func deploymentUpserts(tx *fakeTx) int {
	n := 0
	for _, s := range tx.stmts {
		if strings.HasPrefix(s, "INSERT INTO deployments") {
			n++
		}
	}
	return n
}

// --- Integration tests (gated on TEST_DATABASE_URL; skipped by just check) ---

func depTestStore(t *testing.T) *PostgresDeploymentStore {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres deployment store integration test")
	}
	ctx := context.Background()
	s, err := NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatalf("connect TEST_DATABASE_URL: %v", err)
	}
	t.Cleanup(func() {
		// Clean up this run's rows directly (the interface has no Delete).
		if _, err := s.pool.Exec(ctx, `DELETE FROM deployments WHERE repo LIKE 'itest-%'`); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		s.Close()
	})
	return NewPostgresDeploymentStore(s)
}

func TestPostgresDeploymentStoreRoundTrip(t *testing.T) {
	s := depTestStore(t)
	ctx := context.Background()
	repo := "itest-" + uuid.NewString()

	if _, err := s.Load(ctx, repo, "v1.0.0", "production"); !errors.Is(err, ErrDeploymentNotFound) {
		t.Fatalf("Load absent = %v, want ErrDeploymentNotFound", err)
	}
	if err := s.Save(ctx, repo, "v1.0.0", "production", depDoc(repo, "v1.0.0", "production", "deploying")); err != nil {
		t.Fatal(err)
	}
	// Upsert on the same key replaces, never duplicates.
	if err := s.Save(ctx, repo, "v1.0.0", "production", depDoc(repo, "v1.0.0", "production", "verified")); err != nil {
		t.Fatal(err)
	}
	docs, err := s.List(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 {
		t.Fatalf("List = %d docs, want 1 (upsert must not duplicate)", len(docs))
	}
	if docs[0].Tag != "v1.0.0" || docs[0].Environment != "production" {
		t.Errorf("List projection = %+v", docs[0])
	}
	var doc map[string]any
	if err := json.Unmarshal(docs[0].Doc, &doc); err != nil {
		t.Fatal(err)
	}
	if doc["status"] != "verified" {
		t.Errorf("round-tripped status = %v, want verified", doc["status"])
	}
	got, err := s.Load(ctx, repo, "v1.0.0", "production")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 {
		t.Fatal("Load returned an empty document")
	}
	// Another repo's record stays isolated.
	if err := s.Save(ctx, repo+"-2", "v1.0.0", "production", depDoc(repo+"-2", "v1.0.0", "production", "failed")); err != nil {
		t.Fatal(err)
	}
	scoped, err := s.List(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	if len(scoped) != 1 {
		t.Errorf("scoped List = %d docs, want 1", len(scoped))
	}
}

// TestPostgresDeploymentStoreUpdate exercises the transactional
// read-merge-write path (advisory xact lock + SELECT … FOR UPDATE upsert).
func TestPostgresDeploymentStoreUpdate(t *testing.T) {
	s := depTestStore(t)
	ctx := context.Background()
	repo := "itest-" + uuid.NewString()

	// First write: mergeFn receives nil.
	var sawExisting bool
	if err := s.Update(ctx, repo, "v1.0.0", "production", func(existing []byte) ([]byte, error) {
		sawExisting = existing != nil
		return depDoc(repo, "v1.0.0", "production", "deploying"), nil
	}); err != nil {
		t.Fatal(err)
	}
	if sawExisting {
		t.Fatal("first Update: mergeFn received a non-nil existing document")
	}

	// Second write: mergeFn sees the persisted document and can amend it.
	if err := s.Update(ctx, repo, "v1.0.0", "production", func(existing []byte) ([]byte, error) {
		if !bytes.Contains(existing, []byte("deploying")) {
			t.Errorf("mergeFn existing = %s, want the persisted doc", existing)
		}
		return depDoc(repo, "v1.0.0", "production", "verified"), nil
	}); err != nil {
		t.Fatal(err)
	}
	docs, err := s.List(ctx, repo)
	if err != nil || len(docs) != 1 {
		t.Fatalf("List = %v, %v; want 1 record", docs, err)
	}
	var doc map[string]any
	if err := json.Unmarshal(docs[0].Doc, &doc); err != nil || doc["status"] != "verified" {
		t.Fatalf("after Update: %v", docs[0].Doc)
	}

	// A mergeFn error aborts with no write.
	mergeErr := errors.New("merge boom")
	if err := s.Update(ctx, repo, "v1.0.0", "production", func([]byte) ([]byte, error) { return nil, mergeErr }); !errors.Is(err, mergeErr) {
		t.Fatalf("Update mergeFn error = %v, want %v", err, mergeErr)
	}
	docs, err = s.List(ctx, repo)
	if err != nil || len(docs) != 1 {
		t.Fatalf("after merge error: List = %v, %v; want 1 unchanged record", docs, err)
	}
}
