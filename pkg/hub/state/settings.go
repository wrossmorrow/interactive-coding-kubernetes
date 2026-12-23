// settings.go holds the hub-wide runtime settings store (issue #872,
// Users & Settings Phase 3 PR 3.1 of docs/notes/users-and-settings.md):
// one JSONB row per setting key in hub_settings (migrations/016_settings.sql),
// readable by any authenticated caller and writable only by admin (the hub
// settings API enforces the gate). The first key is "cost_rates" — the
// per-model LLM $/1M-token and compute $/CPU-hr + $/GB-hr rate table applied
// at read/render time over existing session telemetry; the table exists so
// future safe runtime toggles need no Helm redeploy. MemorySettingsStore and
// PostgresSettingsStore implement full behavioral parity.
package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Setting is one hub_settings row: an opaque JSONB value per key with the
// provenance of its last write.
type Setting struct {
	Key       string          `json:"key"`
	Value     json.RawMessage `json:"value"`
	UpdatedBy string          `json:"updated_by"`
	UpdatedAt time.Time       `json:"updated_at"`
}

// ErrSettingNotFound is returned by SettingsStore reads when no row exists
// for the given key (the setting analogue of ErrUserNotFound).
var ErrSettingNotFound = errors.New("state: setting not found")

// SettingsStore is the hub-wide runtime settings registry, implemented with
// full parity by MemorySettingsStore (dev / single-replica) and
// PostgresSettingsStore (shared Postgres pool):
//
//   - GetSetting(ctx, key) (*Setting, error) — ErrSettingNotFound when absent.
//   - PutSetting(ctx, key, value, updatedBy) error — upsert; stamps
//     updated_at on every write.
//   - DeleteSetting(ctx, key) error — ErrSettingNotFound when absent.
type SettingsStore interface {
	GetSetting(ctx context.Context, key string) (*Setting, error)
	PutSetting(ctx context.Context, key string, value json.RawMessage, updatedBy string) error
	DeleteSetting(ctx context.Context, key string) error
}

// --- MemorySettingsStore ---

// MemorySettingsStore is the in-memory SettingsStore (dev mode / tests).
type MemorySettingsStore struct {
	mu   sync.Mutex
	rows map[string]Setting
}

// NewMemorySettingsStore returns an empty in-memory settings store.
func NewMemorySettingsStore() *MemorySettingsStore {
	return &MemorySettingsStore{rows: map[string]Setting{}}
}

// compile-time proof that MemorySettingsStore implements SettingsStore.
var _ SettingsStore = (*MemorySettingsStore)(nil)

func copyRawJSON(raw json.RawMessage) json.RawMessage {
	if raw == nil {
		return nil
	}
	out := make(json.RawMessage, len(raw))
	copy(out, raw)
	return out
}

// GetSetting implements SettingsStore: returns ErrSettingNotFound when the
// key is absent. The returned value is a deep copy.
func (m *MemorySettingsStore) GetSetting(_ context.Context, key string) (*Setting, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSettingNotFound, key)
	}
	row.Value = copyRawJSON(row.Value)
	return &row, nil
}

// PutSetting implements SettingsStore: upserts the row and stamps UpdatedAt
// with the current time (UTC).
func (m *MemorySettingsStore) PutSetting(_ context.Context, key string, value json.RawMessage, updatedBy string) error {
	if len(value) == 0 {
		return errors.New("state: PutSetting requires a non-empty JSON value")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rows[key] = Setting{
		Key:       key,
		Value:     copyRawJSON(value),
		UpdatedBy: updatedBy,
		UpdatedAt: time.Now().UTC(),
	}
	return nil
}

// DeleteSetting implements SettingsStore: returns ErrSettingNotFound when
// the key is absent.
func (m *MemorySettingsStore) DeleteSetting(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.rows[key]; !ok {
		return fmt.Errorf("%w: %s", ErrSettingNotFound, key)
	}
	delete(m.rows, key)
	return nil
}

// --- PostgresSettingsStore ---

// PostgresSettingsStore is the SettingsStore backed by the shared hub
// Postgres pool (hub_settings, migrations/016_settings.sql).
type PostgresSettingsStore struct {
	pool *pgxpool.Pool
}

// NewPostgresSettingsStore returns the Postgres-backed settings store over
// the shared state pool.
func NewPostgresSettingsStore(s *PostgresStateStore) *PostgresSettingsStore {
	return &PostgresSettingsStore{pool: s.pool}
}

// compile-time proof that PostgresSettingsStore implements SettingsStore.
var _ SettingsStore = (*PostgresSettingsStore)(nil)

const settingSelectCols = `key, value, updated_by, updated_at`

const getSettingSQL = `SELECT ` + settingSelectCols + ` FROM hub_settings WHERE key = $1`

const putSettingSQL = `INSERT INTO hub_settings (` + settingSelectCols + `)
VALUES ($1, $2, $3, now())
ON CONFLICT (key) DO UPDATE SET
	value = excluded.value, updated_by = excluded.updated_by, updated_at = now()`

const deleteSettingSQL = `DELETE FROM hub_settings WHERE key = $1`

// scanSettingRow decodes one hub_settings row.
func scanSettingRow(row pgx.Row) (*Setting, error) {
	var (
		s   Setting
		raw []byte
	)
	if err := row.Scan(&s.Key, &raw, &s.UpdatedBy, &s.UpdatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: %s", ErrSettingNotFound, s.Key)
		}
		return nil, err
	}
	s.Value = append(json.RawMessage(nil), raw...)
	return &s, nil
}

// GetSetting implements SettingsStore: returns ErrSettingNotFound when the
// key is absent.
func (s *PostgresSettingsStore) GetSetting(ctx context.Context, key string) (*Setting, error) {
	return scanSettingRow(s.pool.QueryRow(ctx, getSettingSQL, key))
}

// PutSetting implements SettingsStore: upserts the row and stamps
// updated_at = now() on every write.
func (s *PostgresSettingsStore) PutSetting(ctx context.Context, key string, value json.RawMessage, updatedBy string) error {
	if len(value) == 0 {
		return errors.New("state: PutSetting requires a non-empty JSON value")
	}
	_, err := s.pool.Exec(ctx, putSettingSQL, key, []byte(value), updatedBy)
	return err
}

// DeleteSetting implements SettingsStore: returns ErrSettingNotFound when
// the key is absent.
func (s *PostgresSettingsStore) DeleteSetting(ctx context.Context, key string) error {
	tag, err := s.pool.Exec(ctx, deleteSettingSQL, key)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrSettingNotFound, key)
	}
	return nil
}
