// settings_test.go exercises the SettingsStore implementations (issue #872,
// Users & Settings Phase 3 PR 3.1). The parity suite runs the same
// behavioral assertions against MemorySettingsStore always and
// PostgresSettingsStore when TEST_DATABASE_URL is set, mirroring how
// users_test.go exercises UserStore. Postgres integration is skipped by
// `just check` (CI does not set TEST_DATABASE_URL); run it locally via
// `TEST_DATABASE_URL=postgres://... go test ./pkg/hub/state/`.
package state

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// --- Migration 016 integrity (zero-infra: embedded FS) ---

func TestSettingsMigrationIntegrity(t *testing.T) {
	t.Parallel()
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) != 17 {
		t.Fatalf("embedded migration count = %d, want 17", len(migrations))
	}
	m := migrations[15]
	if m.version != 16 || m.name != "016_settings.sql" {
		t.Fatalf("sixteenth migration = %d/%q, want 16/016_settings.sql", m.version, m.name)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS hub_settings",
		"key        TEXT PRIMARY KEY",
		"value      JSONB NOT NULL",
		"updated_by TEXT NOT NULL DEFAULT ''",
		"updated_at TIMESTAMPTZ NOT NULL",
	} {
		if !strings.Contains(m.sql, want) {
			t.Errorf("016_settings.sql missing %q", want)
		}
	}
}

// --- Parity suite: MemorySettingsStore always, PostgresSettingsStore when
// TEST_DATABASE_URL is set (skipped by just check). ---

// settingTestStore opens the Postgres settings store against
// TEST_DATABASE_URL, skipping the test when the variable is unset (mirroring
// userTestStore).
func settingTestStore(t *testing.T) SettingsStore {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres settings store integration test")
	}
	ctx := context.Background()
	s, err := NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatalf("connect TEST_DATABASE_URL: %v", err)
	}
	t.Cleanup(func() {
		// Clean up this run's rows (keys carry a fresh per-run prefix, so
		// the delete targets exactly this run).
		if _, err := s.pool.Exec(ctx, `DELETE FROM hub_settings WHERE key LIKE 'itest-%'`); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		s.Close()
	})
	return NewPostgresSettingsStore(s)
}

// settingStoreBackends lists the stores the parity suite runs against; each
// open func builds a fresh store (and skips inside its own subtest when its
// backend is unavailable).
func settingStoreBackends() []struct {
	name string
	open func(t *testing.T) SettingsStore
} {
	return []struct {
		name string
		open func(t *testing.T) SettingsStore
	}{
		{"memory", func(t *testing.T) SettingsStore { return NewMemorySettingsStore() }},
		{"postgres", func(t *testing.T) SettingsStore { return settingTestStore(t) }},
	}
}

// runSettingsStoreParity runs fn against every backend as its own subtest.
func runSettingsStoreParity(t *testing.T, fn func(t *testing.T, st SettingsStore)) {
	t.Helper()
	for _, be := range settingStoreBackends() {
		t.Run(be.name, func(t *testing.T) {
			fn(t, be.open(t))
		})
	}
}

func TestSettingsStoreParity(t *testing.T) {
	runSettingsStoreParity(t, func(t *testing.T, st SettingsStore) {
		ctx := context.Background()
		key := "itest-cost_rates-" + t.Name()

		// Absent key: ErrSettingNotFound.
		if _, err := st.GetSetting(ctx, key); !errors.Is(err, ErrSettingNotFound) {
			t.Fatalf("GetSetting(missing) err = %v, want ErrSettingNotFound", err)
		}
		// Empty value is rejected in both stores.
		if err := st.PutSetting(ctx, key, nil, "alice"); err == nil {
			t.Fatal("PutSetting(nil value) err = nil, want error")
		}

		// Put + Get round trip with provenance.
		value := json.RawMessage(`{"models":{"default":{"input":3}},"compute":{"cpuPerHour":0.05}}`)
		if err := st.PutSetting(ctx, key, value, "alice"); err != nil {
			t.Fatalf("PutSetting: %v", err)
		}
		got, err := st.GetSetting(ctx, key)
		if err != nil {
			t.Fatalf("GetSetting: %v", err)
		}
		if got.Key != key || got.UpdatedBy != "alice" {
			t.Fatalf("GetSetting = %+v, want key %q updated_by alice", got, key)
		}
		if !jsonEqual(got.Value, value) {
			t.Fatalf("GetSetting value = %s, want %s", got.Value, value)
		}
		if got.UpdatedAt.IsZero() || got.UpdatedAt.After(time.Now().Add(time.Minute)) {
			t.Fatalf("GetSetting updated_at = %v, want a sane stamped time", got.UpdatedAt)
		}

		// Upsert overwrites value + provenance and re-stamps updated_at.
		first := got.UpdatedAt
		time.Sleep(10 * time.Millisecond)
		value2 := json.RawMessage(`{"models":{},"compute":{"cpuPerHour":0.1,"gbPerHour":0.01}}`)
		if err := st.PutSetting(ctx, key, value2, "bob"); err != nil {
			t.Fatalf("PutSetting(upsert): %v", err)
		}
		got2, err := st.GetSetting(ctx, key)
		if err != nil {
			t.Fatalf("GetSetting(after upsert): %v", err)
		}
		if got2.UpdatedBy != "bob" || !jsonEqual(got2.Value, value2) {
			t.Fatalf("GetSetting(after upsert) = %+v, want bob/%s", got2, value2)
		}
		if !got2.UpdatedAt.After(first) {
			t.Fatalf("upsert updated_at = %v, want after %v", got2.UpdatedAt, first)
		}

		// Mutating the returned value must not corrupt the store.
		got2.Value[0] = 'X'
		got3, err := st.GetSetting(ctx, key)
		if err != nil {
			t.Fatalf("GetSetting(after mutate): %v", err)
		}
		if !jsonEqual(got3.Value, value2) {
			t.Fatalf("stored value mutated through the returned copy: %s", got3.Value)
		}

		// Delete removes the row; a second delete reports not found.
		if err := st.DeleteSetting(ctx, key); err != nil {
			t.Fatalf("DeleteSetting: %v", err)
		}
		if _, err := st.GetSetting(ctx, key); !errors.Is(err, ErrSettingNotFound) {
			t.Fatalf("GetSetting(after delete) err = %v, want ErrSettingNotFound", err)
		}
		if err := st.DeleteSetting(ctx, key); !errors.Is(err, ErrSettingNotFound) {
			t.Fatalf("DeleteSetting(missing) err = %v, want ErrSettingNotFound", err)
		}
	})
}

// jsonEqual compares two JSON documents semantically.
func jsonEqual(a, b json.RawMessage) bool {
	var ja, jb any
	if err := json.Unmarshal(a, &ja); err != nil {
		return false
	}
	if err := json.Unmarshal(b, &jb); err != nil {
		return false
	}
	ab, _ := json.Marshal(ja)
	bb, _ := json.Marshal(jb)
	return string(ab) == string(bb)
}
