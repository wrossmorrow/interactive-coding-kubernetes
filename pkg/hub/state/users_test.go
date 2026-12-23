// users_test.go exercises the UserStore implementations (issue #869,
// Users & Settings Phase 1 PR 1.1). The parity suite runs the same
// behavioral assertions against MemoryUserStore always and
// PostgresUserStore when TEST_DATABASE_URL is set, mirroring how jobs_test.go
// exercises JobStore. Postgres integration is skipped by `just check` (CI
// does not set TEST_DATABASE_URL); run it locally via
// `TEST_DATABASE_URL=postgres://... go test ./pkg/hub/state/`.
package state

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// --- Migration 015 integrity (zero-infra: embedded FS) ---

func TestUserMigrationIntegrity(t *testing.T) {
	t.Parallel()
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) != 18 {
		t.Fatalf("embedded migration count = %d, want 18", len(migrations))
	}
	m := migrations[14]
	if m.version != 15 || m.name != "015_users.sql" {
		t.Fatalf("fifteenth migration = %d/%q, want 15/015_users.sql", m.version, m.name)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS users",
		"id            TEXT PRIMARY KEY",
		"github_login  TEXT NOT NULL DEFAULT ''",
		"slack_user_id TEXT NOT NULL DEFAULT ''",
		"role          TEXT NOT NULL DEFAULT 'readonly'",
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_users_github_login",
		"ON users (LOWER(github_login))",
		"WHERE github_login <> ''",
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_users_slack_user_id",
		"ON users (slack_user_id)",
	} {
		if !strings.Contains(m.sql, want) {
			t.Errorf("015_users.sql missing %q", want)
		}
	}
	// 018 adds the Slack-link provenance column (issue #883).
	m18 := migrations[17]
	if m18.version != 18 || m18.name != "018_users_slack_link_source.sql" {
		t.Fatalf("eighteenth migration = %d/%q, want 18/018_users_slack_link_source.sql", m18.version, m18.name)
	}
	if !strings.Contains(m18.sql, "ALTER TABLE users ADD COLUMN IF NOT EXISTS slack_link_source TEXT NOT NULL DEFAULT ''") {
		t.Errorf("018_users_slack_link_source.sql missing the slack_link_source ALTER: %q", m18.sql)
	}
}

// --- Parity suite: MemoryUserStore always, PostgresUserStore when
// TEST_DATABASE_URL is set (skipped by just check). ---

// userTestStore opens the Postgres user store against TEST_DATABASE_URL,
// skipping the test when the variable is unset (mirroring jobTestStore).
func userTestStore(t *testing.T) UserStore {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres user store integration test")
	}
	ctx := context.Background()
	s, err := NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatalf("connect TEST_DATABASE_URL: %v", err)
	}
	t.Cleanup(func() {
		// Clean up this run's rows (unique identities carry a fresh
		// per-run suffix, so the delete targets exactly this run).
		if _, err := s.pool.Exec(ctx, `DELETE FROM users WHERE github_login LIKE 'itest-%'`); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		s.Close()
	})
	return NewPostgresUserStore(s)
}

// userStoreBackends lists the stores the parity suite runs against; each
// open func builds a fresh store (and skips inside its own subtest when
// its backend is unavailable).
func userStoreBackends() []struct {
	name string
	open func(t *testing.T) UserStore
} {
	return []struct {
		name string
		open func(t *testing.T) UserStore
	}{
		{"memory", func(t *testing.T) UserStore { return NewMemoryUserStore() }},
		{"postgres", func(t *testing.T) UserStore { return userTestStore(t) }},
	}
}

// runUserStoreParity runs fn against every backend as its own subtest.
func runUserStoreParity(t *testing.T, fn func(t *testing.T, st UserStore)) {
	t.Helper()
	for _, be := range userStoreBackends() {
		t.Run(be.name, func(t *testing.T) {
			fn(t, be.open(t))
		})
	}
}

// itestLogin builds a unique itest GitHub login (also satisfies the
// userTestStore cleanup's LIKE 'itest-%' filter).
func itestLogin(t *testing.T) string {
	t.Helper()
	return "itest-" + strings.ToLower(uuid.NewString()[:8])
}

func TestUserStoreCreateGetParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		login := itestLogin(t)
		slack := "U" + strings.ToUpper(uuid.NewString()[:8])

		u := &User{
			DisplayName: "Alice",
			GitHubLogin: login,
			Email:       "alice@example.invalid",
			SlackUserID: slack,
			Role:        UserRoleMember,
			AddedBy:     "bootstrap",
		}
		created, err := st.CreateUser(ctx, u)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := uuid.Parse(created.ID); err != nil {
			t.Fatalf("assigned id %q is not a UUIDv7: %v", created.ID, err)
		}
		if created.AddedAt.IsZero() || created.UpdatedAt.IsZero() {
			t.Fatalf("timestamps not stamped: %+v", created)
		}
		if created.LastLoginAt != nil {
			t.Fatalf("LastLoginAt must start unset: %+v", created)
		}

		if _, err := st.GetUser(ctx, uuid.NewString()); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("GetUser(missing) = %v, want ErrUserNotFound", err)
		}
		got, err := st.GetUser(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.DisplayName != u.DisplayName || got.GitHubLogin != login || got.Email != u.Email ||
			got.SlackUserID != slack || got.Role != UserRoleMember || got.AddedBy != "bootstrap" {
			t.Fatalf("round trip mismatch: %+v", got)
		}
		// Handing out a copy: mutating the returned user must not touch the store.
		got.DisplayName = "tampered"
		again, err := st.GetUser(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if again.DisplayName != "Alice" {
			t.Fatalf("store aliased a handed-out copy: %+v", again)
		}

		// Duplicate id is rejected.
		dup := &User{ID: created.ID, Role: UserRoleReadOnly}
		if _, err := st.CreateUser(ctx, dup); err == nil {
			t.Fatal("duplicate id must fail")
		}
		// Case-insensitive GitHub-login collision is ErrUserConflict.
		collision := &User{GitHubLogin: strings.ToUpper(login), Role: UserRoleReadOnly}
		if _, err := st.CreateUser(ctx, collision); !errors.Is(err, ErrUserConflict) {
			t.Fatalf("duplicate github login = %v, want ErrUserConflict", err)
		}
		// Slack collision is ErrUserConflict.
		slackCollision := &User{GitHubLogin: itestLogin(t), SlackUserID: slack, Role: UserRoleReadOnly}
		if _, err := st.CreateUser(ctx, slackCollision); !errors.Is(err, ErrUserConflict) {
			t.Fatalf("duplicate slack user = %v, want ErrUserConflict", err)
		}
		// Unknown role is rejected at create.
		bad := &User{GitHubLogin: itestLogin(t), Role: UserRole("bogus")}
		if _, err := st.CreateUser(ctx, bad); err == nil {
			t.Fatal("unknown role must fail at create")
		}
	})
}

func TestUserStoreBootstrapParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		login := itestLogin(t)

		// Idempotent seed: the same admin twice is one row, and a repeat
		// seed never downgrades an existing bootstrap admin.
		seeds := []User{{
			DisplayName: "Root", GitHubLogin: login,
			Role: UserRoleAdmin, AddedBy: "bootstrap",
		}}
		if err := st.UpsertBootstrapUsers(ctx, seeds); err != nil {
			t.Fatal(err)
		}
		first, err := st.LookupByGitHub(ctx, login)
		if err != nil {
			t.Fatal(err)
		}
		if first.Role != UserRoleAdmin || first.AddedBy != "bootstrap" {
			t.Fatalf("seeded admin mismatch: %+v", first)
		}
		if err := st.UpsertBootstrapUsers(ctx, []User{{
			DisplayName: "Root", GitHubLogin: strings.ToUpper(login),
			Role: UserRoleAdmin, AddedBy: "bootstrap",
		}}); err != nil {
			t.Fatalf("repeat seed must be idempotent: %v", err)
		}
		users, err := st.ListUsers(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var matches int
		for _, u := range users {
			if strings.EqualFold(u.GitHubLogin, login) {
				matches++
			}
		}
		if matches != 1 {
			t.Fatalf("repeat seed created %d rows for one login, want 1", matches)
		}
		// A member seed for the same login must never downgrade the admin.
		if err := st.UpsertBootstrapUsers(ctx, []User{{
			DisplayName: "Root", GitHubLogin: login, Role: UserRoleMember,
		}}); err != nil {
			t.Fatal(err)
		}
		after, err := st.LookupByGitHub(ctx, login)
		if err != nil {
			t.Fatal(err)
		}
		if after.Role != UserRoleAdmin {
			t.Fatalf("bootstrap member seed downgraded the admin: %+v", after)
		}
		if !after.AddedAt.Equal(first.AddedAt) || after.AddedBy != first.AddedBy {
			t.Fatalf("bootstrap provenance must survive reseed: %+v vs %+v", after, first)
		}

		// A non-admin existing row IS refreshed (profile + role upgrade).
		memberLogin := itestLogin(t)
		if err := st.UpsertBootstrapUsers(ctx, []User{{
			DisplayName: "Bob", GitHubLogin: memberLogin, Role: UserRoleReadOnly,
		}}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertBootstrapUsers(ctx, []User{{
			DisplayName: "Bob B.", GitHubLogin: memberLogin, Role: UserRoleMember, Email: "bob@example.invalid",
		}}); err != nil {
			t.Fatal(err)
		}
		refreshed, err := st.LookupByGitHub(ctx, memberLogin)
		if err != nil {
			t.Fatal(err)
		}
		if refreshed.Role != UserRoleMember || refreshed.DisplayName != "Bob B." ||
			refreshed.Email != "bob@example.invalid" {
			t.Fatalf("bootstrap refresh mismatch: %+v", refreshed)
		}

		// A seed carrying NO display name must not blank the existing one:
		// buildBootstrapUsers stamps no display name, so a runtime rename on
		// a bootstrap-seeded row has to survive every hub restart instead of
		// being silently wiped by the re-seed.
		if err := st.UpsertBootstrapUsers(ctx, []User{{
			GitHubLogin: memberLogin, Role: UserRoleMember,
		}}); err != nil {
			t.Fatal(err)
		}
		preserved, err := st.LookupByGitHub(ctx, memberLogin)
		if err != nil {
			t.Fatal(err)
		}
		if preserved.DisplayName != "Bob B." {
			t.Fatalf("display-name-less seed blanked the runtime display name: %+v", preserved)
		}

		// A seed carrying an explicit id matches the existing row by id even
		// when its GitHub login differs (the contract's "login or id"
		// matching): the row is refreshed, not re-inserted or failed.
		idMatched, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleMember})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertBootstrapUsers(ctx, []User{{
			ID: idMatched.ID, DisplayName: "Seeded", GitHubLogin: itestLogin(t), Role: UserRoleAdmin,
		}}); err != nil {
			t.Fatalf("seed matching an existing id must refresh that row: %v", err)
		}
		users, err = st.ListUsers(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var idMatches int
		for _, u := range users {
			if u.ID == idMatched.ID {
				idMatches++
			}
		}
		if idMatches != 1 {
			t.Fatalf("id-matched seed produced %d rows for id %s, want 1", idMatches, idMatched.ID)
		}
		refreshedByID, err := st.GetUser(ctx, idMatched.ID)
		if err != nil {
			t.Fatal(err)
		}
		if refreshedByID.DisplayName != "Seeded" || refreshedByID.Role != UserRoleAdmin {
			t.Fatalf("id-matched seed did not refresh the row: %+v", refreshedByID)
		}

		// Entries must carry a login and a valid role.
		if err := st.UpsertBootstrapUsers(ctx, []User{{Role: UserRoleMember}}); err == nil {
			t.Fatal("seed without github login must fail")
		}
		if err := st.UpsertBootstrapUsers(ctx, []User{{GitHubLogin: itestLogin(t), Role: UserRole("bogus")}}); err == nil {
			t.Fatal("seed with unknown role must fail")
		}
	})
}

// TestUserStoreBootstrapBatchAtomicParity pins the batch failure semantics
// of UpsertBootstrapUsers: when a later entry in a batch conflicts, the
// earlier entries of the SAME batch must not remain applied (the Postgres
// store rolls the whole transaction back; the memory store must not leave
// a half-applied prefix behind).
func TestUserStoreBootstrapBatchAtomicParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		// An existing user owning a Slack id the batch will also claim.
		takenSlack := "U" + strings.ToUpper(uuid.NewString()[:8])
		if _, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), SlackUserID: takenSlack, Role: UserRoleMember}); err != nil {
			t.Fatal(err)
		}
		firstLogin, secondLogin := itestLogin(t), itestLogin(t)
		err := st.UpsertBootstrapUsers(ctx, []User{
			{DisplayName: "First", GitHubLogin: firstLogin, Role: UserRoleMember},
			{DisplayName: "Second", GitHubLogin: secondLogin, SlackUserID: takenSlack, Role: UserRoleMember},
		})
		if !errors.Is(err, ErrUserConflict) {
			t.Fatalf("batch conflict = %v, want ErrUserConflict", err)
		}
		// The first entry of the failed batch must have rolled back too.
		if _, err := st.LookupByGitHub(ctx, firstLogin); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("failed batch left entry 1 applied: %+v", err)
		}
		// The conflicting entry is still absent, and the seed is retryable:
		// re-running without the conflict applies the whole batch.
		if _, err := st.LookupByGitHub(ctx, secondLogin); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("conflicting entry was applied: %+v", err)
		}
		if err := st.UpsertBootstrapUsers(ctx, []User{
			{DisplayName: "First", GitHubLogin: firstLogin, Role: UserRoleMember},
		}); err != nil {
			t.Fatalf("retry after rollback: %v", err)
		}
		if got, err := st.LookupByGitHub(ctx, firstLogin); err != nil || got.Role != UserRoleMember {
			t.Fatalf("retry did not seed entry 1: (%+v, %v)", got, err)
		}
	})
}

// TestUserStoreBootstrapIdMatchForeignLoginParity pins the Memory/Postgres
// parity of the id-matched refresh path when the seed's GitHub login
// belongs to a *different* existing row: the refresh never rewrites the
// stored row's github_login (the Postgres bootstrap UPDATE omits the
// column entirely), so a login conflict against a foreign row must NOT
// abort the batch — the id-matched row is refreshed with its stored login
// intact.
func TestUserStoreBootstrapIdMatchForeignLoginParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		ownerLogin, targetLogin := itestLogin(t), itestLogin(t)
		owner, err := st.CreateUser(ctx, &User{GitHubLogin: ownerLogin, Role: UserRoleMember})
		if err != nil {
			t.Fatal(err)
		}
		target, err := st.CreateUser(ctx, &User{GitHubLogin: targetLogin, Role: UserRoleReadOnly})
		if err != nil {
			t.Fatal(err)
		}
		// A seed carrying target's id but owner's login: the refresh keeps
		// target's stored login, so no unique-index violation is possible
		// and the batch must succeed on both backends.
		if err := st.UpsertBootstrapUsers(ctx, []User{{
			ID: target.ID, DisplayName: "Refreshed", GitHubLogin: ownerLogin, Role: UserRoleMember,
		}}); err != nil {
			t.Fatalf("id-matched refresh must not conflict on a foreign login: %v", err)
		}
		got, err := st.GetUser(ctx, target.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.GitHubLogin != targetLogin || got.DisplayName != "Refreshed" || got.Role != UserRoleMember {
			t.Fatalf("id-matched refresh mismatch: %+v", got)
		}
		unchanged, err := st.GetUser(ctx, owner.ID)
		if err != nil {
			t.Fatal(err)
		}
		if unchanged.DisplayName != "" || unchanged.Role != UserRoleMember || unchanged.GitHubLogin != ownerLogin {
			t.Fatalf("refresh touched the foreign-login owner row: %+v", unchanged)
		}
	})
}

func TestUserStoreLookupParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		login := itestLogin(t)
		slack := "U" + strings.ToUpper(uuid.NewString()[:8])
		if _, err := st.CreateUser(ctx, &User{
			GitHubLogin: login, SlackUserID: slack, Role: UserRoleMember,
		}); err != nil {
			t.Fatal(err)
		}
		// Case-insensitive GitHub lookup (login is already lowercase, so
		// ToUpper is a true mixed-case probe).
		for _, probe := range []string{login, strings.ToUpper(login), strings.ToUpper(login[:1]) + login[1:]} {
			got, err := st.LookupByGitHub(ctx, probe)
			if err != nil {
				t.Fatalf("LookupByGitHub(%q): %v", probe, err)
			}
			if got.GitHubLogin != login {
				t.Fatalf("LookupByGitHub(%q) = %+v", probe, got)
			}
		}
		if _, err := st.LookupByGitHub(ctx, itestLogin(t)); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("LookupByGitHub(missing) = %v, want ErrUserNotFound", err)
		}
		if _, err := st.LookupByGitHub(ctx, ""); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("LookupByGitHub(empty) = %v, want ErrUserNotFound", err)
		}
		// Slack lookup is exact.
		got, err := st.LookupBySlack(ctx, slack)
		if err != nil {
			t.Fatal(err)
		}
		if got.GitHubLogin != login {
			t.Fatalf("LookupBySlack = %+v", got)
		}
		if _, err := st.LookupBySlack(ctx, strings.ToLower(slack)); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("LookupBySlack must be exact: %v", err)
		}
		if _, err := st.LookupBySlack(ctx, ""); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("LookupBySlack(empty) = %v, want ErrUserNotFound", err)
		}
	})
}

func TestUserStoreUpdateDeleteParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		login := itestLogin(t)
		created, err := st.CreateUser(ctx, &User{
			DisplayName: "Carol", GitHubLogin: login, Role: UserRoleReadOnly, AddedBy: "bootstrap",
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.UpdateUser(ctx, uuid.NewString(), func(*User) (*User, error) {
			t.Fatal("fn must not run for an absent user")
			return nil, nil
		}); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("UpdateUser(missing) = %v, want ErrUserNotFound", err)
		}
		// fn error aborts with no write.
		sentinel := errors.New("boom")
		if _, err := st.UpdateUser(ctx, created.ID, func(u *User) (*User, error) {
			u.Role = UserRoleAdmin
			return nil, sentinel
		}); !errors.Is(err, sentinel) {
			t.Fatalf("UpdateUser fn error = %v, want sentinel", err)
		}
		unchanged, err := st.GetUser(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if unchanged.Role != UserRoleReadOnly {
			t.Fatalf("aborted update wrote: %+v", unchanged)
		}
		// (nil, nil) is a no-op.
		if out, err := st.UpdateUser(ctx, created.ID, func(*User) (*User, error) { return nil, nil }); err != nil || out != nil {
			t.Fatalf("no-op update = (%v, %v), want (nil, nil)", out, err)
		}
		// Role bump with provenance preserved and UpdatedAt stamped.
		bumped, err := st.UpdateUser(ctx, created.ID, func(u *User) (*User, error) {
			u.Role = UserRoleMember
			u.DisplayName = "Carol C."
			u.AddedBy = "tamper" // immutable: the store must ignore this
			u.AddedAt = time.Time{}
			return u, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if bumped.Role != UserRoleMember || bumped.DisplayName != "Carol C." {
			t.Fatalf("update mismatch: %+v", bumped)
		}
		if bumped.AddedBy != "bootstrap" || !bumped.AddedAt.Equal(unchanged.AddedAt) {
			t.Fatalf("provenance not preserved: %+v", bumped)
		}
		// A fn that changes LastLoginAt: both stores must persist fn's
		// LastLoginAt (the memory store persists fn's result wholesale, so
		// PostgresUserStore's UPDATE must write last_login_at too).
		at := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
		touched, err := st.UpdateUser(ctx, created.ID, func(u *User) (*User, error) {
			u.LastLoginAt = &at
			return u, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if touched.LastLoginAt == nil || !touched.LastLoginAt.Equal(at) {
			t.Fatalf("UpdateUser result LastLoginAt = %v, want %v", touched.LastLoginAt, at)
		}
		persisted, err := st.GetUser(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if persisted.LastLoginAt == nil || !persisted.LastLoginAt.Equal(at) {
			t.Fatalf("fn's LastLoginAt not persisted: %+v, want %v", persisted.LastLoginAt, at)
		}
		// Identity collision on update is ErrUserConflict.
		other, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleReadOnly})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.UpdateUser(ctx, other.ID, func(u *User) (*User, error) {
			u.GitHubLogin = login // belongs to created
			return u, nil
		}); !errors.Is(err, ErrUserConflict) {
			t.Fatalf("update collision = %v, want ErrUserConflict", err)
		}
		// Delete + absent deletes.
		if err := st.DeleteUser(ctx, created.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := st.GetUser(ctx, created.ID); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("GetUser after delete = %v, want ErrUserNotFound", err)
		}
		if err := st.DeleteUser(ctx, created.ID); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("re-delete = %v, want ErrUserNotFound", err)
		}
		// The freed GitHub login can now be reused.
		reused, err := st.CreateUser(ctx, &User{GitHubLogin: login, Role: UserRoleReadOnly})
		if err != nil {
			t.Fatalf("freed login not reusable: %v", err)
		}
		if reused.ID == created.ID {
			t.Fatal("reused user kept the deleted id")
		}
	})
}

func TestUserStoreListOrderingParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var want []string
		for i, role := range []UserRole{UserRoleReadOnly, UserRoleMember, UserRoleAdmin} {
			login := itestLogin(t)
			u := &User{GitHubLogin: login, Role: role, AddedAt: base.Add(time.Duration(i) * time.Hour)}
			created, err := st.CreateUser(ctx, u)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, created.ID)
		}
		users, err := st.ListUsers(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var seen []string
		for _, u := range users {
			seen = append(seen, u.ID)
		}
		// Our three rows appear in added_at ASC order (other rows the suite
		// or backend may hold are tolerated, but our relative order is pinned).
		last := -1
		for _, id := range want {
			idx := -1
			for i, got := range seen {
				if got == id {
					idx = i
					break
				}
			}
			if idx < last {
				t.Fatalf("ListUsers not ordered added_at ASC: %v", seen)
			}
			last = idx
		}
	})
}

func TestUserStoreTouchLastLoginParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		created, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleMember})
		if err != nil {
			t.Fatal(err)
		}
		at := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
		if err := st.TouchLastLogin(ctx, created.ID, at); err != nil {
			t.Fatal(err)
		}
		got, err := st.GetUser(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.LastLoginAt == nil || !got.LastLoginAt.Equal(at) {
			t.Fatalf("LastLoginAt = %v, want %v", got.LastLoginAt, at)
		}
		if err := st.TouchLastLogin(ctx, uuid.NewString(), at); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("TouchLastLogin(missing) = %v, want ErrUserNotFound", err)
		}
	})
}

// --- MemoryUserStore-only: throttled TouchLastLogin ---

// TestMemoryUserStoreTouchThrottle pins the memory store's ≤ once per
// userTouchThrottle behavior with an injected clock: back-to-back touches
// keep the first recorded login time, and a touch past the window records
// the new one. A zero at falls back to the store clock.
func TestMemoryUserStoreTouchThrottle(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	advance := func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		now = now.Add(d)
	}
	s := NewMemoryUserStore()
	s.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	ctx := context.Background()
	u, err := s.CreateUser(ctx, &User{GitHubLogin: "alice", Role: UserRoleMember})
	if err != nil {
		t.Fatal(err)
	}
	first := now.Add(-time.Minute)
	if err := s.TouchLastLogin(ctx, u.ID, first); err != nil {
		t.Fatal(err)
	}
	// Second touch inside the throttle window: no write, LastLoginAt stays.
	advance(time.Second)
	if err := s.TouchLastLogin(ctx, u.ID, now); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetUser(ctx, u.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.LastLoginAt.Equal(first) {
		t.Fatalf("throttled touch overwrote LastLoginAt: %v, want %v", got.LastLoginAt, first)
	}
	// Just under the window: still throttled (elapsed since the first touch
	// is 1s + 298s = 4m59s < 5m).
	advance(userTouchThrottle - 2*time.Second)
	second := now
	if err := s.TouchLastLogin(ctx, u.ID, second); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetUser(ctx, u.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.LastLoginAt.Equal(first) {
		t.Fatalf("touch just under the window overwrote LastLoginAt: %v, want %v", got.LastLoginAt, first)
	}
	// Past the window (elapsed exactly 5m): recorded, and a zero at falls
	// back to the store clock.
	advance(time.Second)
	third := now
	if err := s.TouchLastLogin(ctx, u.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetUser(ctx, u.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastLoginAt == nil || !got.LastLoginAt.Equal(third) {
		t.Fatalf("post-window touch = %v, want %v", got.LastLoginAt, third)
	}
	// Missing users are still ErrUserNotFound (the throttle never masks it).
	if err := s.TouchLastLogin(ctx, fmt.Sprintf("missing-%s", uuid.NewString()), now); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("TouchLastLogin(missing) = %v, want ErrUserNotFound", err)
	}
}

// clearAdminUsers deletes every admin-role row from st so the last-admin
// guard tests start from a known population. The #883 last-admin guard
// (by design) refuses any API path that would vacate the hub, so the zero-
// admin baseline is reset through the concrete backend instead (these are
// internal tests); without the guard the old DeleteUser path still works.
func clearAdminUsers(t *testing.T, st UserStore) {
	t.Helper()
	ctx := context.Background()
	switch s := st.(type) {
	case *MemoryUserStore:
		s.mu.Lock()
		for id, u := range s.users {
			if u.Role == UserRoleAdmin {
				delete(s.users, id)
				delete(s.lastTouch, id)
			}
		}
		s.mu.Unlock()
	case *PostgresUserStore:
		if _, err := s.pool.Exec(ctx, `DELETE FROM users WHERE role = 'admin'`); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("clearAdminUsers: unsupported store type %T", st)
	}
}

// setRole is a one-line role change through UpdateUser.
func setRole(t *testing.T, st UserStore, id string, role UserRole) error {
	t.Helper()
	_, err := st.UpdateUser(context.Background(), id, func(u *User) (*User, error) {
		u.Role = role
		return u, nil
	})
	return err
}

// TestUserStoreLastAdminGuardParity pins the issue #883 store guard:
// UpdateUser refuses a change that would demote the last admin user
// (ErrLastAdmin) without persisting anything; other demotions and
// non-role changes on the sole admin still succeed.
func TestUserStoreLastAdminGuardParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		clearAdminUsers(t, st)
		a, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleAdmin})
		if err != nil {
			t.Fatal(err)
		}
		b, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleAdmin})
		if err != nil {
			t.Fatal(err)
		}
		// Demoting a is allowed (b remains admin); demoting b — the last
		// admin — is refused and writes nothing.
		if err := setRole(t, st, a.ID, UserRoleMember); err != nil {
			t.Fatalf("demoting a non-last admin = %v, want nil", err)
		}
		if err := setRole(t, st, b.ID, UserRoleMember); !errors.Is(err, ErrLastAdmin) {
			t.Fatalf("demoting the last admin = %v, want ErrLastAdmin", err)
		}
		if got, err := st.GetUser(ctx, b.ID); err != nil || got.Role != UserRoleAdmin {
			t.Fatalf("refused demotion wrote the row: %+v (%v)", got, err)
		}
		// A non-role change on the sole admin still passes.
		if _, err := st.UpdateUser(ctx, b.ID, func(u *User) (*User, error) {
			u.DisplayName = "Still Admin"
			return u, nil
		}); err != nil {
			t.Fatalf("profile edit on the sole admin = %v, want nil", err)
		}
		// Restoring a to admin makes b demotable again.
		if err := setRole(t, st, a.ID, UserRoleAdmin); err != nil {
			t.Fatal(err)
		}
		if err := setRole(t, st, b.ID, UserRoleMember); err != nil {
			t.Fatalf("demotion with another admin present = %v, want nil", err)
		}
	})
}

// TestUserStoreConcurrentAdminDemotionParity pins the issue #883 race:
// two admins demoting each other concurrently must not vacate the hub —
// exactly one demotion lands, the loser is refused with ErrLastAdmin, and
// exactly one admin remains (the memory store's mutex and the Postgres
// store's demotion-scoped advisory lock serialize the population count).
func TestUserStoreConcurrentAdminDemotionParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		clearAdminUsers(t, st)
		a, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleAdmin})
		if err != nil {
			t.Fatal(err)
		}
		b, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleAdmin})
		if err != nil {
			t.Fatal(err)
		}
		errs := make([]error, 2)
		var wg sync.WaitGroup
		for i, id := range []string{a.ID, b.ID} {
			wg.Add(1)
			go func(i int, id string) {
				defer wg.Done()
				_, errs[i] = st.UpdateUser(ctx, id, func(u *User) (*User, error) {
					u.Role = UserRoleMember
					return u, nil
				})
			}(i, id)
		}
		wg.Wait()
		succeeded := 0
		for i, err := range errs {
			switch {
			case err == nil:
				succeeded++
			case errors.Is(err, ErrLastAdmin):
			default:
				t.Fatalf("concurrent demotion %d = %v, want nil or ErrLastAdmin", i, err)
			}
		}
		if succeeded != 1 {
			t.Fatalf("%d of 2 concurrent demotions succeeded, want exactly 1 (errs: %v, %v)", succeeded, errs[0], errs[1])
		}
		admins := 0
		for _, id := range []string{a.ID, b.ID} {
			if got, err := st.GetUser(ctx, id); err == nil && got.Role == UserRoleAdmin {
				admins++
			}
		}
		if admins != 1 {
			t.Fatalf("admin population after the race = %d, want 1", admins)
		}
	})
}

// TestUserStoreLastAdminDeleteGuardParity pins the issue #883 delete
// guard: DeleteUser refuses to remove the last admin user (ErrLastAdmin)
// without deleting the row; deleting a non-last admin and any non-admin
// user always succeeds.
func TestUserStoreLastAdminDeleteGuardParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		clearAdminUsers(t, st)
		a, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleAdmin})
		if err != nil {
			t.Fatal(err)
		}
		b, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleAdmin})
		if err != nil {
			t.Fatal(err)
		}
		member, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleMember})
		if err != nil {
			t.Fatal(err)
		}
		// Deleting a (b remains admin) is allowed; deleting b — the last
		// admin — is refused and removes nothing.
		if err := st.DeleteUser(ctx, a.ID); err != nil {
			t.Fatalf("deleting a non-last admin = %v, want nil", err)
		}
		if err := st.DeleteUser(ctx, b.ID); !errors.Is(err, ErrLastAdmin) {
			t.Fatalf("deleting the last admin = %v, want ErrLastAdmin", err)
		}
		if got, err := st.GetUser(ctx, b.ID); err != nil || got.Role != UserRoleAdmin {
			t.Fatalf("refused deletion wrote the row: %+v (%v)", got, err)
		}
		// A non-admin deletion is never guarded.
		if err := st.DeleteUser(ctx, member.ID); err != nil {
			t.Fatalf("deleting a member = %v, want nil", err)
		}
		// Absent users remain ErrUserNotFound (the guard never masks it).
		if err := st.DeleteUser(ctx, fmt.Sprintf("missing-%s", uuid.NewString())); !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("DeleteUser(missing) = %v, want ErrUserNotFound", err)
		}
	})
}

// TestUserStoreConcurrentAdminDeleteParity pins the issue #883 race on
// the delete path: two admins deleting each other concurrently must not
// vacate the hub — exactly one deletion lands, the loser is refused
// (ErrLastAdmin or ErrUserNotFound once the winner removed the row), and
// exactly one admin remains.
func TestUserStoreConcurrentAdminDeleteParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		clearAdminUsers(t, st)
		a, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleAdmin})
		if err != nil {
			t.Fatal(err)
		}
		b, err := st.CreateUser(ctx, &User{GitHubLogin: itestLogin(t), Role: UserRoleAdmin})
		if err != nil {
			t.Fatal(err)
		}
		errs := make([]error, 2)
		var wg sync.WaitGroup
		for i, id := range []string{a.ID, b.ID} {
			wg.Add(1)
			go func(i int, id string) {
				defer wg.Done()
				errs[i] = st.DeleteUser(ctx, id)
			}(i, id)
		}
		wg.Wait()
		succeeded := 0
		for i, err := range errs {
			switch {
			case err == nil:
				succeeded++
			case errors.Is(err, ErrLastAdmin), errors.Is(err, ErrUserNotFound):
			default:
				t.Fatalf("concurrent delete %d = %v, want nil, ErrLastAdmin, or ErrUserNotFound", i, err)
			}
		}
		if succeeded != 1 {
			t.Fatalf("%d of 2 concurrent deletes succeeded, want exactly 1 (errs: %v, %v)", succeeded, errs[0], errs[1])
		}
		admins := 0
		for _, id := range []string{a.ID, b.ID} {
			if got, err := st.GetUser(ctx, id); err == nil && got.Role == UserRoleAdmin {
				admins++
			}
		}
		if admins != 1 {
			t.Fatalf("admin population after the race = %d, want 1", admins)
		}
	})
}

// TestUserStoreSlackLinkProvenanceParity pins the issue #883 fix: a
// seed-carried Slack id stays re-appliable while the link is flag-sourced,
// but a runtime unlink/re-link (SlackLinkSource "runtime") survives every
// simulated restart re-seed instead of silently reverting.
func TestUserStoreSlackLinkProvenanceParity(t *testing.T) {
	runUserStoreParity(t, func(t *testing.T, st UserStore) {
		ctx := context.Background()
		login := itestLogin(t)
		flagSlack := "U" + strings.ToUpper(uuid.NewString()[:8])
		seed := []User{{GitHubLogin: login, Role: UserRoleMember, SlackUserID: flagSlack}}
		if err := st.UpsertBootstrapUsers(ctx, seed); err != nil {
			t.Fatal(err)
		}
		row, err := st.LookupByGitHub(ctx, login)
		if err != nil {
			t.Fatal(err)
		}
		if row.SlackUserID != flagSlack || row.SlackLinkSource != SlackLinkSourceFlag {
			t.Fatalf("seeded row = %+v, want slack %s with flag provenance", row, flagSlack)
		}
		// Runtime unlink, then a simulated hub restart: the re-seed must
		// not re-apply the flag id.
		if _, err := st.UpdateUser(ctx, row.ID, func(u *User) (*User, error) {
			u.SlackUserID = ""
			u.SlackLinkSource = SlackLinkSourceRuntime
			return u, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertBootstrapUsers(ctx, seed); err != nil {
			t.Fatal(err)
		}
		if row, err = st.LookupByGitHub(ctx, login); err != nil || row.SlackUserID != "" || row.SlackLinkSource != SlackLinkSourceRuntime {
			t.Fatalf("restart re-seed clobbered the runtime unlink: %+v (%v)", row, err)
		}
		// A runtime re-link to a different id also survives the re-seed.
		runtimeSlack := "U" + strings.ToUpper(uuid.NewString()[:8])
		if _, err := st.UpdateUser(ctx, row.ID, func(u *User) (*User, error) {
			u.SlackUserID = runtimeSlack
			u.SlackLinkSource = SlackLinkSourceRuntime
			return u, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertBootstrapUsers(ctx, seed); err != nil {
			t.Fatal(err)
		}
		if row, err = st.LookupByGitHub(ctx, login); err != nil || row.SlackUserID != runtimeSlack {
			t.Fatalf("restart re-seed clobbered the runtime re-link: %+v (%v)", row, err)
		}
	})
}
