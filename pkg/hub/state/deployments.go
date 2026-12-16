package state

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrDeploymentNotFound is returned by DeploymentStore.Load when no record
// exists for the (repo, tag, environment) key.
var ErrDeploymentNotFound = errors.New("state: deployment not found")

// DeploymentRecordDoc is one persisted deployment record plus its projected
// (repo, tag, environment) key. Doc holds the exact opaque JSON bytes the
// hub wrote (the hub owns the DeploymentRecord shape; the state package
// never inspects the payload — same convention as the board cache payload
// columns in 002_board_cache.sql).
type DeploymentRecordDoc struct {
	Repo        string
	Tag         string
	Environment string
	Doc         json.RawMessage
}

// DeploymentStore is the post-release deployment-record surface (issue
// #496): CI (or a human) posts deployment state after a release and the hub
// serves it to the UI. Records are keyed by (repo, tag, environment) and
// stored as opaque hub-owned JSON documents — the state package never
// inspects their contents, and pkg/hub owns the DeploymentRecord DTO.
//
// Implementations: PostgresDeploymentStore (shared --database-url pool,
// created by migrations/006_deployments.sql) and FileDeploymentStore (JSON
// file fallback for the object-store-only / no-Postgres path, mirroring the
// DirStore/PostgresStateStore split).
type DeploymentStore interface {
	// Load returns the stored document for the (repo, tag, environment)
	// key, or ErrDeploymentNotFound when no record exists for it.
	Load(ctx context.Context, repo, tag, environment string) ([]byte, error)
	// Save upserts doc under the (repo, tag, environment) key, last-write-
	// wins. The caller guarantees doc is a valid JSON object whose repo/
	// tag/environment fields agree with the key arguments. Callers that
	// merge against the persisted state must use Update instead, so the
	// read-merge-write is a single atomic critical section.
	Save(ctx context.Context, repo, tag, environment string, doc []byte) error
	// Update performs the whole load-merge-save read-modify-write under
	// one critical section (Postgres: a transaction with a key-scoped
	// advisory xact lock; file: the store mutex), so concurrent upserts
	// of the same key cannot lose each other's writes. mergeFn receives
	// the current document bytes for the key (nil when no record exists)
	// and returns the document to store; a mergeFn error aborts with no
	// write.
	Update(ctx context.Context, repo, tag, environment string, mergeFn func(existing []byte) ([]byte, error)) error
	// List returns every record for repo, newest-first where the backend
	// guarantees ordering. repo == "" returns all records.
	List(ctx context.Context, repo string) ([]DeploymentRecordDoc, error)
	// Close releases any resources held by the store.
	Close() error
}

// compile-time proof that both stores implement the interface.
var _ DeploymentStore = (*PostgresDeploymentStore)(nil)
var _ DeploymentStore = (*FileDeploymentStore)(nil)

// PostgresDeploymentStore is the Postgres implementation of
// DeploymentStore: the deployments table created by
// migrations/006_deployments.sql. It rides the connection pool of an
// existing PostgresStateStore built from the same --database-url (same
// package: the private pool is reused directly — no pgxpool.New, no second
// pool). Close is a deliberate no-op: the pool is shared with the state
// store and closed with it.
type PostgresDeploymentStore struct {
	pool *pgxpool.Pool
}

// NewPostgresDeploymentStore builds a deployment store sharing the pool of
// the given PostgresStateStore (same package: the private pool field is read
// directly). The returned store does not own the pool.
func NewPostgresDeploymentStore(s *PostgresStateStore) *PostgresDeploymentStore {
	return &PostgresDeploymentStore{pool: s.pool}
}

// Close implements DeploymentStore: no-op. The pgxpool.Pool is shared with
// the PostgresStateStore that owns it and must never be closed here.
func (s *PostgresDeploymentStore) Close() error { return nil }

// deploymentUpsertSQL is the (repo, tag, environment) upsert: the record
// document is last-write-wins (the hub merges check history before calling
// Save) and updated_at is always now(), so the recency list order is the
// last-write order.
const deploymentUpsertSQL = `INSERT INTO deployments (repo, tag, environment, record, updated_at)
VALUES ($1, $2, $3, $4, now())
ON CONFLICT (repo, tag, environment) DO UPDATE SET
	record     = EXCLUDED.record,
	updated_at = now()`

// Update implements DeploymentStore: atomic read-merge-write in one
// transaction. A transaction-scoped advisory lock keyed on the (repo, tag,
// environment) triple serializes concurrent Updates of the same key
// (including the absent-row create path, which FOR UPDATE alone cannot
// lock); the existing row is then selected FOR UPDATE (mergeFn receives
// nil when absent), mergeFn's result is upserted under the row lock, and
// a mergeFn error aborts with no write.
func (s *PostgresDeploymentStore) Update(ctx context.Context, repo, tag, environment string, mergeFn func([]byte) ([]byte, error)) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	return updateDeploymentTx(ctx, tx, repo, tag, environment, mergeFn)
}

// updateDeploymentTx performs the Update read-merge-write on tx: it first
// takes a transaction-scoped advisory lock keyed on the (repo, tag,
// environment) triple, then selects the existing row FOR UPDATE, upserts
// mergeFn's result under the row lock, and commits the transaction before
// returning.
func updateDeploymentTx(ctx context.Context, tx pgx.Tx, repo, tag, environment string, mergeFn func([]byte) ([]byte, error)) error {
	// The advisory lock is held until commit/rollback and serializes every
	// Update of the same key across transactions; FOR UPDATE alone locks
	// zero rows for an absent record. The lock key is computed in Go and
	// passed as a plain int64: Postgres rejects NUL bytes in text
	// parameters (SQLSTATE 22021), which made the old NUL-joined text key
	// fail every Update against real Postgres (issue #527). Collisions only
	// cause extra serialization across different keys (never incorrectness).
	// No transitional legacy double-lock is needed here: the old NUL-joined
	// key was always rejected by Postgres, so pre-#530 replicas never held
	// the deployment lock and there is no old key domain to double-lock
	// against (see advisoryLockKey doc).
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey(repo, tag, environment)); err != nil {
		return fmt.Errorf("state: advisory lock deployment %s/%s/%s: %w", repo, tag, environment, err)
	}
	var doc []byte
	err := tx.QueryRow(ctx, `SELECT record FROM deployments WHERE repo = $1 AND tag = $2 AND environment = $3 FOR UPDATE`,
		repo, tag, environment).Scan(&doc)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err // ErrNoRows: first write for this key, mergeFn receives nil
	}
	merged, err := mergeFn(doc)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, deploymentUpsertSQL, repo, tag, environment, merged); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Save implements DeploymentStore as an Update with a constant merge fn:
// the plain last-write-wins upsert.
func (s *PostgresDeploymentStore) Save(ctx context.Context, repo, tag, environment string, doc []byte) error {
	return s.Update(ctx, repo, tag, environment, func([]byte) ([]byte, error) { return doc, nil })
}

// Load implements DeploymentStore: returns ErrDeploymentNotFound when no
// row matches the key.
func (s *PostgresDeploymentStore) Load(ctx context.Context, repo, tag, environment string) ([]byte, error) {
	var doc []byte
	err := s.pool.QueryRow(ctx, `SELECT record FROM deployments WHERE repo = $1 AND tag = $2 AND environment = $3`,
		repo, tag, environment).Scan(&doc)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrDeploymentNotFound
	}
	if err != nil {
		return nil, err
	}
	return doc, nil
}

// List implements DeploymentStore: repo == "" lists every record, newest
// updated_at first.
func (s *PostgresDeploymentStore) List(ctx context.Context, repo string) ([]DeploymentRecordDoc, error) {
	query := `SELECT repo, tag, environment, record FROM deployments`
	args := []any{}
	if repo != "" {
		query += ` WHERE repo = $1`
		args = append(args, repo)
	}
	query += ` ORDER BY updated_at DESC`
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DeploymentRecordDoc{}
	for rows.Next() {
		var d DeploymentRecordDoc
		if err := rows.Scan(&d.Repo, &d.Tag, &d.Environment, &d.Doc); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// FileDeploymentStore is the JSON-file fallback DeploymentStore for the
// no-Postgres path (just dev / LocalSpawner + DirStore): one JSON file per
// repo under the rooted directory holds every record for that repo, keyed
// (repo, tag, environment). Writes are atomic (temp file + rename, the
// pkg/sessions.DirStore convention); a mutex serializes the read-modify-
// write sequence within the process. Cross-process concurrency is out of
// scope for the dev/E2E fallback (the Postgres store is the multi-replica
// answer).
type FileDeploymentStore struct {
	mu   sync.Mutex
	root string
}

// NewFileDeploymentStore creates a FileDeploymentStore rooted at dir,
// creating the directory if needed.
func NewFileDeploymentStore(dir string) (*FileDeploymentStore, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("state: resolve deployment store dir: %w", err)
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return nil, fmt.Errorf("state: create deployment store dir: %w", err)
	}
	return &FileDeploymentStore{root: abs}, nil
}

// fileDeploymentFile is the on-disk shape of one repo's deployment file.
type fileDeploymentFile struct {
	Repo    string            `json:"repo"`
	Records []json.RawMessage `json:"records"`
}

// deploymentKeyFields projects the (repo, tag, environment) key out of an
// opaque record document: the hub guarantees agreement between the document
// and the Save key arguments, and Load/List match on the document's own
// fields.
type deploymentKeyFields struct {
	Repo        string `json:"repo"`
	Tag         string `json:"tag"`
	Environment string `json:"environment"`
}

// deploymentFileKey derives the path-safe file name for a repo: the repo
// with non-path-safe characters flattened to '-', truncated, plus a short
// content hash so two distinct repos can never collide onto one file (or
// escape the root).
func deploymentFileKey(repo string) string {
	sum := sha256.Sum256([]byte(repo))
	safe := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			return r
		default:
			return '-'
		}
	}, repo)
	if len(safe) > 64 {
		safe = safe[:64]
	}
	return fmt.Sprintf("%s-%s.json", safe, hex.EncodeToString(sum[:6]))
}

func (f *FileDeploymentStore) path(repo string) string {
	return filepath.Join(f.root, deploymentFileKey(repo))
}

// readRepoFile reads (or initializes) the file holding repo's records. Callers
// must hold f.mu.
func (f *FileDeploymentStore) readRepoFile(repo string) (*fileDeploymentFile, error) {
	data, err := os.ReadFile(f.path(repo))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return &fileDeploymentFile{Repo: repo}, nil
		}
		return nil, err
	}
	var doc fileDeploymentFile
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("state: decode deployment file for %s: %w", repo, err)
	}
	return &doc, nil
}

func (f *FileDeploymentStore) writeRepoFile(repo string, doc *fileDeploymentFile) error {
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(f.root, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return os.Rename(tmpName, f.path(repo))
}

// Update implements DeploymentStore: the whole load-merge-save sequence
// runs under the store mutex — one critical section per process, so
// concurrent upserts of the same (repo, tag, environment) key cannot lose
// updates within the process (cross-process concurrency is out of scope
// for the dev/E2E fallback; the Postgres store is the multi-replica
// answer). mergeFn receives the current document bytes (nil when absent);
// a mergeFn error aborts with no write.
func (f *FileDeploymentStore) Update(_ context.Context, repo, tag, environment string, mergeFn func([]byte) ([]byte, error)) error {
	if repo == "" || tag == "" || environment == "" {
		return errors.New("state: deployment key fields must be non-empty")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	file, err := f.readRepoFile(repo)
	if err != nil {
		return err
	}
	var existing []byte
	for _, rec := range file.Records {
		var k deploymentKeyFields
		if err := json.Unmarshal(rec, &k); err == nil &&
			k.Repo == repo && k.Tag == tag && k.Environment == environment {
			existing = append([]byte(nil), rec...)
			break
		}
	}
	merged, err := mergeFn(existing)
	if err != nil {
		return err
	}
	records := make([]json.RawMessage, 0, len(file.Records)+1)
	replaced := false
	for _, rec := range file.Records {
		var k deploymentKeyFields
		if err := json.Unmarshal(rec, &k); err == nil &&
			k.Repo == repo && k.Tag == tag && k.Environment == environment {
			if replaced {
				continue // duplicate rows for the key (should not happen): collapse
			}
			// Replace in place: the merged document supersedes the old one.
			replaced = true
			records = append(records, merged)
			continue
		}
		records = append(records, rec)
	}
	if !replaced {
		records = append(records, merged)
	}
	return f.writeRepoFile(repo, &fileDeploymentFile{Repo: repo, Records: records})
}

// Save implements DeploymentStore as an Update with a constant merge fn:
// read-modify-write of the repo's file, replacing the record with a
// matching (repo, tag, environment) key or appending the new one.
func (f *FileDeploymentStore) Save(ctx context.Context, repo, tag, environment string, doc []byte) error {
	return f.Update(ctx, repo, tag, environment, func([]byte) ([]byte, error) { return doc, nil })
}

// Load implements DeploymentStore: returns ErrDeploymentNotFound when no
// record for the key exists.
func (f *FileDeploymentStore) Load(_ context.Context, repo, tag, environment string) ([]byte, error) {
	if repo == "" || tag == "" || environment == "" {
		return nil, ErrDeploymentNotFound
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	file, err := f.readRepoFile(repo)
	if err != nil {
		return nil, err
	}
	for _, rec := range file.Records {
		var k deploymentKeyFields
		if err := json.Unmarshal(rec, &k); err != nil {
			continue
		}
		if k.Repo == repo && k.Tag == tag && k.Environment == environment {
			return append([]byte(nil), rec...), nil
		}
	}
	return nil, ErrDeploymentNotFound
}

// List implements DeploymentStore: repo != "" reads that repo's file;
// repo == "" reads every *.json file in the root.
func (f *FileDeploymentStore) List(_ context.Context, repo string) ([]DeploymentRecordDoc, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	collect := func(path string) ([]DeploymentRecordDoc, error) {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var doc fileDeploymentFile
		if err := json.Unmarshal(data, &doc); err != nil {
			return nil, fmt.Errorf("state: decode deployment file %s: %w", path, err)
		}
		out := make([]DeploymentRecordDoc, 0, len(doc.Records))
		for _, rec := range doc.Records {
			var k deploymentKeyFields
			if err := json.Unmarshal(rec, &k); err != nil {
				continue
			}
			out = append(out, DeploymentRecordDoc{Repo: k.Repo, Tag: k.Tag, Environment: k.Environment, Doc: rec})
		}
		return out, nil
	}
	if repo != "" {
		if _, err := os.Stat(f.path(repo)); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil, nil
			}
			return nil, err
		}
		return collect(f.path(repo))
	}
	entries, err := os.ReadDir(f.root)
	if err != nil {
		return nil, err
	}
	var out []DeploymentRecordDoc
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		recs, err := collect(filepath.Join(f.root, e.Name()))
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	return out, nil
}

// Close implements DeploymentStore: no-op. FileDeploymentStore runs no
// goroutines and holds no open handles.
func (f *FileDeploymentStore) Close() error { return nil }
