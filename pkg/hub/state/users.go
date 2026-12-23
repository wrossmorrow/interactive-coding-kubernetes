// users.go holds the hub-known User model and UserStore (issue #869,
// Phase 1 PR 1.1 of docs/notes/users-and-settings.md): the persistence
// foundation for hub identity — one hub-known human per row, linking the
// GitHub login (unique case-insensitively) and the Slack user id (unique)
// with the hub-level UserRole. This file lays down the model, the
// MemoryUserStore, and the PostgresUserStore with full behavioral parity.
// The runtime consumers landed in Phase 1 PR 1.2 (issue #870): the auth
// middleware resolves roles and records last-login via the store, cmd/session-hub
// seeds it idempotently from auth.adminUsers/auth.allowedUsers and the
// static --slack-user-map, the Slack listener augments its static user map
// with LookupBySlack, and POST /api/sessions fails closed for readonly
// callers. The store remains nil in DirStore/dev mode, which keeps the
// static allowlist behavior unchanged.
package state

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// UserRole defines hub-level capabilities independent of per-repo GitHub
// permissions (--auth-repo-scope):
//
//   - admin: full hub admin (PermAdmin on all repos), access to
//     Settings → Users and hub-wide settings, and repo-less session creation.
//   - member: standard collaborator; --auth-repo-scope=true continues to
//     enforce per-repo GitHub permissions (read/write/admin). Allowed to
//     create repo-less sessions when enabled.
//   - readonly: strict viewer — may browse Factory, Flow, Metrics, Sessions,
//     and Tasks for repos they can read, and cannot create any session or
//     mutate issues, tasks, releases, or egress grants.
type UserRole string

// The hub-level user roles.
const (
	UserRoleAdmin    UserRole = "admin"
	UserRoleMember   UserRole = "member"
	UserRoleReadOnly UserRole = "readonly"
)

// The Slack-link provenance values of User.SlackLinkSource.
const (
	SlackLinkSourceFlag    = "flag"    // stamped or refreshed by the startup seed
	SlackLinkSourceRuntime = "runtime" // linked or unlinked through the admin API
)

// User is a hub-known human identity linking GitHub and Slack accounts. ID
// is a UUIDv7 assigned by CreateUser/UpsertBootstrapUsers when empty.
// GitHubLogin is unique (case-insensitive) and SlackUserID unique when
// non-empty (the partial unique indexes in migrations/015_users.sql).
// AddedBy and AddedAt are immutable after creation (the identity's
// provenance); Role and the profile fields are mutable via UpdateUser.
type User struct {
	ID          string     `json:"id"`                     // UUIDv7
	DisplayName string     `json:"display_name,omitempty"` // friendly name
	GitHubLogin string     `json:"github_login,omitempty"` // unique (case-insensitive) when non-empty
	Email       string     `json:"email,omitempty"`
	SlackUserID string     `json:"slack_user_id,omitempty"` // e.g. U01234567; unique when non-empty
	Role        UserRole   `json:"role"`
	AddedBy     string     `json:"added_by,omitempty"` // GitHub login or "bootstrap"
	AddedAt     time.Time  `json:"added_at"`
	LastLoginAt *time.Time `json:"last_login_at,omitempty"`
	UpdatedAt   time.Time  `json:"updated_at"`

	// SlackLinkSource is how the current SlackUserID link came to be
	// (SlackLinkSourceFlag from the startup seed, SlackLinkSourceRuntime
	// from the admin API, "" when never linked): the bootstrap re-seed
	// never re-applies a seed's Slack id over a runtime-owned link, so a
	// runtime unlink/re-link survives restarts (issue #883).
	SlackLinkSource string `json:"slack_link_source,omitempty"`
}

// ErrUserNotFound is returned by UserStore reads when no user exists for
// the given id/identity (the user analogue of ErrJobNotFound).
var ErrUserNotFound = errors.New("state: user not found")

// ErrUserConflict is returned when an insert or update collides on the
// GitHub-login (case-insensitive) or Slack-user-id uniqueness enforced by
// the partial unique indexes from migrations/015_users.sql: Postgres maps
// those indexes' 23505 violations to this error, and MemoryUserStore
// enforces the same keys. A duplicate id remains a raw primary-key error.
var ErrUserConflict = errors.New("state: user identity conflict")

// ErrLastAdmin is returned by UpdateUser and DeleteUser when the write
// would demote or delete the last admin user (issue #883): the per-row
// admin guards see the caller and target rows only, so both stores
// evaluate the post-change admin population inside their serialization
// lock and refuse the write. Demotion and deletion share the check (and,
// in Postgres, the same demotion-scoped advisory lock), so a concurrent
// demote+delete pair cannot vacate the hub either.
var ErrLastAdmin = errors.New("state: refusing demotion or deletion that would leave zero admin users")

// userTouchThrottle bounds how often a single user's last_login_at is
// rewritten by TouchLastLogin in the memory store (at most once per 5
// minutes per user), so high-frequency auth middleware reads do not
// amplify into per-request writes.
const userTouchThrottle = 5 * time.Minute

// userRoleValid reports whether r is one of the three known roles.
func userRoleValid(r UserRole) bool {
	switch r {
	case UserRoleAdmin, UserRoleMember, UserRoleReadOnly:
		return true
	default:
		return false
	}
}

// copyUser returns an independent copy of u (deep-copying the last-login
// timestamp), so store internals can never be mutated through a handed-out
// value.
func copyUser(u User) User {
	out := u
	if u.LastLoginAt != nil {
		last := *u.LastLoginAt
		out.LastLoginAt = &last
	}
	return out
}

// stampUser fills in the fields a persisted user must have (UUIDv7 id when
// empty, current time for zero timestamps); both store implementations
// share this discipline.
func stampUser(u *User) error {
	if u.ID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("state: generate user id: %w", err)
		}
		u.ID = id.String()
	}
	now := time.Now().UTC()
	if u.AddedAt.IsZero() {
		u.AddedAt = now
	}
	if u.UpdatedAt.IsZero() {
		u.UpdatedAt = now
	}
	return nil
}

// userLoginKey is the case-insensitive identity key of a GitHub login, the
// memory-store analogue of the LOWER(github_login) partial unique index.
func userLoginKey(login string) string {
	return strings.ToLower(login)
}

// UserStore is the hub-known user registry (issue #869): CRUD over the
// User entity keyed by UUID id plus the GitHub-login (case-insensitive) and
// Slack-user-id identities, with idempotent bootstrap seeding from the
// static operator flags. Implementations hand out copies; callers may
// freely mutate what they get back.
//
// Implementations: MemoryUserStore (map-backed; tests and future
// non-Postgres deployments) and PostgresUserStore (shared --database-url
// pool; durable and multi-replica).
type UserStore interface {
	// UpsertBootstrapUsers idempotently seeds users from the static
	// operator configuration (auth.adminUsers as admin, auth.allowedUsers
	// as member, static Slack mappings): entries match existing rows by
	// GitHub login (case-insensitive) or id. An existing admin is never
	// downgraded (no admin lockout through repeated seeds); a non-admin
	// existing row is refreshed with the seed's role, and its profile
	// fields (display name, email, Slack id) are applied only when the
	// seed carries a non-empty value — buildBootstrapUsers stamps no
	// display name or email, so a runtime profile edit on a
	// bootstrap-seeded row must survive every hub restart instead of
	// being blanked by a display-name-less seed. The seed's Slack id is
	// likewise never applied over a runtime-owned link (issue #883).
	// Every entry must carry a non-empty GitHub login and a valid role.
	UpsertBootstrapUsers(ctx context.Context, users []User) error
	// CreateUser persists u. An empty u.ID is assigned a UUIDv7 and empty
	// timestamps are stamped with the current time (both written back to u
	// and returned). The role must be one of the three known roles; a
	// duplicate id is an error (raw primary-key error), and a collision on
	// the GitHub-login or Slack identity is ErrUserConflict.
	CreateUser(ctx context.Context, u *User) (*User, error)
	// UpdateUser atomically loads the user for id, runs fn under a single
	// serialization lock, and persists the user fn returns when it is non-
	// nil: ErrUserNotFound when the user is absent (fn is not called); an
	// fn error is returned without persisting; fn returning (nil, nil) is
	// a no-op returning (nil, nil). The returned user's ID must be empty or
	// equal to id. The store stamps UpdatedAt and preserves the immutable
	// AddedBy/AddedAt provenance; an identity collision is ErrUserConflict,
	// and a demotion that would leave zero admin users is ErrLastAdmin.
	UpdateUser(ctx context.Context, id string, fn func(*User) (*User, error)) (*User, error)
	// DeleteUser removes the user for id; ErrUserNotFound when absent.
	// Deleting an admin that would vacate every hub admin (no other admin
	// remains after the delete) is ErrLastAdmin, evaluated under the same
	// serialization point as UpdateUser's demotion guard so a concurrent
	// demote+delete pair cannot bypass the admin floor (issue #883).
	DeleteUser(ctx context.Context, id string) error
	// GetUser returns a copy of the user for id, or ErrUserNotFound.
	GetUser(ctx context.Context, id string) (*User, error)
	// LookupByGitHub resolves the user by GitHub login, case-insensitively
	// (the memory analogue of the LOWER(github_login) unique index). An
	// empty login or no match is ErrUserNotFound.
	LookupByGitHub(ctx context.Context, login string) (*User, error)
	// LookupBySlack resolves the user by Slack user id (exact match). An
	// empty id or no match is ErrUserNotFound.
	LookupBySlack(ctx context.Context, slackUserID string) (*User, error)
	// ListUsers returns copies of every user, ordered added_at ASC (ties by
	// id).
	ListUsers(ctx context.Context) ([]User, error)
	// TouchLastLogin records the login time for id. MemoryUserStore
	// throttles the write (at most once per userTouchThrottle per user) so
	// high-frequency auth middleware reads do not amplify writes; callers
	// must not rely on sub-throttle precision. ErrUserNotFound when the
	// user is absent.
	TouchLastLogin(ctx context.Context, id string, at time.Time) error
}

// compile-time proof that both stores implement the interface.
var _ UserStore = (*MemoryUserStore)(nil)
var _ UserStore = (*PostgresUserStore)(nil)

// --- MemoryUserStore ---

// MemoryUserStore is the map-backed UserStore: mutex-guarded, copy-in/copy-
// out (callers never alias store internals), ErrUserNotFound for missing
// users, the case-insensitive GitHub / Slack uniqueness the Postgres
// partial unique indexes enforce, and a throttled TouchLastLogin. It is the
// test double for the Postgres implementation and the no-database
// in-process path.
type MemoryUserStore struct {
	mu        sync.Mutex
	users     map[string]User
	lastTouch map[string]time.Time // per-user throttle stamps (id → last write time)
	now       func() time.Time     // injectable clock for tests; nil → time.Now
}

// NewMemoryUserStore creates an empty in-memory user store.
func NewMemoryUserStore() *MemoryUserStore {
	return &MemoryUserStore{users: map[string]User{}, lastTouch: map[string]time.Time{}}
}

// clock returns the store's current time (time.Now unless a test injected
// one via the unexported now field).
func (m *MemoryUserStore) clock() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}

// userHasOtherAdminLocked reports whether any user other than id carries
// the admin role. The caller must hold m.mu.
func userHasOtherAdminLocked(users map[string]User, id string) bool {
	for uid, u := range users {
		if uid != id && u.Role == UserRoleAdmin {
			return true
		}
	}
	return false
}

// findUserLocked returns a copy of the user in users matching id or (when
// non-empty) the case-insensitive GitHub login; nil when no row matches.
// The users map is a parameter (not m.users) so UpsertBootstrapUsers can
// resolve against a scratch copy and commit the batch atomically. The
// caller must hold m.mu.
func findUserLocked(users map[string]User, id, loginKey string) *User {
	if id != "" {
		if u, ok := users[id]; ok {
			cp := copyUser(u)
			return &cp
		}
	}
	if loginKey != "" {
		for _, u := range users {
			if userLoginKey(u.GitHubLogin) == loginKey {
				cp := copyUser(u)
				return &cp
			}
		}
	}
	return nil
}

// checkIdentityFreeLocked reports ErrUserConflict when loginKey or
// slackID already belongs to a different user id in users. The users map
// is a parameter for the same scratch-copy reason as findUserLocked. The
// caller must hold m.mu.
func checkIdentityFreeLocked(users map[string]User, id, loginKey, slackID string) error {
	if loginKey != "" {
		for otherID, u := range users {
			if otherID != id && userLoginKey(u.GitHubLogin) == loginKey {
				return fmt.Errorf("state: github login %q already belongs to user %s: %w", u.GitHubLogin, otherID, ErrUserConflict)
			}
		}
	}
	if slackID != "" {
		for otherID, u := range users {
			if otherID != id && u.SlackUserID == slackID {
				return fmt.Errorf("state: slack user %q already belongs to user %s: %w", u.SlackUserID, otherID, ErrUserConflict)
			}
		}
	}
	return nil
}

// UpsertBootstrapUsers implements UserStore: under the store mutex, each
// entry matches an existing row by id or case-insensitive GitHub login; an
// existing admin is left untouched (no admin downgrade), a non-admin
// existing row is refreshed with the seed's role and its display name,
// email, and Slack id applied only when the seed carries a non-empty value
// (bootstrap seeds carry no display name, so a runtime rename on a
// bootstrap-seeded row survives the re-seed), and an absent row is
// inserted with stamped id/timestamps. The whole batch is applied to a
// scratch copy and committed only on success — a mid-batch conflict leaves
// the store untouched, matching PostgresUserStore's transactional rollback.
// A seed-carried Slack id is never applied over a runtime-owned link
// (issue #883): a runtime unlink/re-link survives the restart re-seed.
func (m *MemoryUserStore) UpsertBootstrapUsers(_ context.Context, users []User) error {
	for _, in := range users {
		if in.GitHubLogin == "" {
			return errors.New("state: UpsertBootstrapUsers requires a github login per entry")
		}
		if !userRoleValid(in.Role) {
			return fmt.Errorf("state: UpsertBootstrapUsers unknown role %q", in.Role)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// Scratch copy: entries are applied here and the copy is swapped in
	// only after every entry succeeds, so a conflict on entry N cannot
	// leave the applied prefix of entries 1..N-1 behind (the Postgres
	// store's transaction rolls the whole batch back on the same failure).
	scratch := make(map[string]User, len(m.users)+len(users))
	for id, u := range m.users {
		scratch[id] = copyUser(u)
	}
	for _, in := range users {
		loginKey := userLoginKey(in.GitHubLogin)
		if existing := findUserLocked(scratch, in.ID, loginKey); existing != nil {
			if existing.Role == UserRoleAdmin {
				continue // never downgrade a bootstrap admin
			}
			if in.DisplayName != "" {
				existing.DisplayName = in.DisplayName
			}
			if in.Email != "" {
				existing.Email = in.Email
			}
			// Issue #883: the seed never re-applies a Slack id over a runtime-owned link.
			if in.SlackUserID != "" && existing.SlackLinkSource != SlackLinkSourceRuntime {
				existing.SlackUserID = in.SlackUserID
				existing.SlackLinkSource = SlackLinkSourceFlag
			}
			existing.Role = in.Role
			existing.UpdatedAt = m.clock().UTC()
			// Check the identity that will actually be stored: the refresh
			// never rewrites github_login (PostgresUserStore's bootstrap
			// UPDATE omits the column), so the login leg must use the
			// existing row's login, not the seed's — a seed carrying an
			// id plus a login owned by another row must still refresh.
			if err := checkIdentityFreeLocked(scratch, existing.ID, userLoginKey(existing.GitHubLogin), existing.SlackUserID); err != nil {
				return err
			}
			scratch[existing.ID] = copyUser(*existing)
			continue
		}
		user := in
		if err := stampUser(&user); err != nil {
			return err
		}
		if user.SlackUserID != "" && user.SlackLinkSource == "" {
			user.SlackLinkSource = SlackLinkSourceFlag
		}
		if err := checkIdentityFreeLocked(scratch, user.ID, loginKey, user.SlackUserID); err != nil {
			return err
		}
		scratch[user.ID] = copyUser(user)
	}
	m.users = scratch
	return nil
}

// CreateUser implements UserStore: assigns an id and timestamps when empty,
// stores a deep copy, and rejects a duplicate id or identity collision.
func (m *MemoryUserStore) CreateUser(_ context.Context, u *User) (*User, error) {
	if u == nil {
		return nil, errors.New("state: CreateUser requires non-nil user")
	}
	if !userRoleValid(u.Role) {
		return nil, fmt.Errorf("state: unknown user role %q", u.Role)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.users == nil {
		m.users = map[string]User{}
	}
	if u.ID != "" {
		if _, ok := m.users[u.ID]; ok {
			return nil, fmt.Errorf("state: user %s already exists", u.ID)
		}
	}
	if err := stampUser(u); err != nil {
		return nil, err
	}
	if err := checkIdentityFreeLocked(m.users, u.ID, userLoginKey(u.GitHubLogin), u.SlackUserID); err != nil {
		return nil, err
	}
	m.users[u.ID] = copyUser(*u)
	cp := copyUser(*u)
	return &cp, nil
}

// UpdateUser implements UserStore: the whole load → fn → save sequence runs
// under the store mutex. fn is never called for an absent user
// (ErrUserNotFound); fn returning (nil, nil) is a no-op; the immutable
// AddedBy/AddedAt provenance is preserved and UpdatedAt is stamped.
func (m *MemoryUserStore) UpdateUser(_ context.Context, id string, fn func(*User) (*User, error)) (*User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	stored, ok := m.users[id]
	if !ok {
		return nil, ErrUserNotFound
	}
	existing := copyUser(stored)
	out, err := fn(&existing)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	if out.ID != "" && out.ID != id {
		return nil, fmt.Errorf("state: update result user id %q does not match %q", out.ID, id)
	}
	if !userRoleValid(out.Role) {
		return nil, fmt.Errorf("state: unknown user role %q", out.Role)
	}
	// Issue #883: refuse a demotion that would vacate every hub admin —
	// evaluated under the store mutex; the target is still admin until
	// the write, so it is excluded from the count.
	if stored.Role == UserRoleAdmin && out.Role != UserRoleAdmin && !userHasOtherAdminLocked(m.users, id) {
		return nil, ErrLastAdmin
	}
	user := *out
	user.ID = id
	user.AddedBy = stored.AddedBy // provenance is immutable
	user.AddedAt = stored.AddedAt
	user.UpdatedAt = m.clock().UTC()
	if err := checkIdentityFreeLocked(m.users, id, userLoginKey(user.GitHubLogin), user.SlackUserID); err != nil {
		return nil, err
	}
	m.users[id] = copyUser(user)
	cp := copyUser(user)
	return &cp, nil
}

// DeleteUser implements UserStore: ErrUserNotFound when the user is absent
// and ErrLastAdmin when the user is the last hub admin (issue #883, the
// delete analogue of UpdateUser's demotion guard — evaluated under the
// same store mutex so a concurrent demote+delete cannot vacate the hub).
func (m *MemoryUserStore) DeleteUser(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	stored, ok := m.users[id]
	if !ok {
		return ErrUserNotFound
	}
	// Issue #883: refuse a deletion that would vacate every hub admin —
	// the target is still in the map until deleted, so it is excluded.
	if stored.Role == UserRoleAdmin && !userHasOtherAdminLocked(m.users, id) {
		return ErrLastAdmin
	}
	delete(m.users, id)
	delete(m.lastTouch, id)
	return nil
}

// GetUser implements UserStore: returns ErrUserNotFound for a missing id.
func (m *MemoryUserStore) GetUser(_ context.Context, id string) (*User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[id]
	if !ok {
		return nil, ErrUserNotFound
	}
	cp := copyUser(u)
	return &cp, nil
}

// LookupByGitHub implements UserStore: case-insensitive match, ErrUserNotFound
// for an empty login or no match.
func (m *MemoryUserStore) LookupByGitHub(_ context.Context, login string) (*User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if login == "" {
		return nil, ErrUserNotFound
	}
	key := userLoginKey(login)
	for _, u := range m.users {
		if userLoginKey(u.GitHubLogin) == key {
			cp := copyUser(u)
			return &cp, nil
		}
	}
	return nil, ErrUserNotFound
}

// LookupBySlack implements UserStore: exact match, ErrUserNotFound for an
// empty id or no match.
func (m *MemoryUserStore) LookupBySlack(_ context.Context, slackUserID string) (*User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if slackUserID == "" {
		return nil, ErrUserNotFound
	}
	for _, u := range m.users {
		if u.SlackUserID == slackUserID {
			cp := copyUser(u)
			return &cp, nil
		}
	}
	return nil, ErrUserNotFound
}

// ListUsers implements UserStore: added_at ASC (ties by id), as copies.
func (m *MemoryUserStore) ListUsers(_ context.Context) ([]User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]User, 0, len(m.users))
	for _, u := range m.users {
		out = append(out, copyUser(u))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].AddedAt.Equal(out[j].AddedAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].AddedAt.Before(out[j].AddedAt)
	})
	return out, nil
}

// TouchLastLogin implements UserStore: throttled to at most one write per
// user per userTouchThrottle (measured with the store clock), so auth
// middleware calling it on every authenticated request does not amplify
// writes. Throttled calls are a no-op success (the stored LastLoginAt is
// already recent enough).
func (m *MemoryUserStore) TouchLastLogin(_ context.Context, id string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[id]
	if !ok {
		return ErrUserNotFound
	}
	now := m.clock()
	if last, ok := m.lastTouch[id]; ok && now.Sub(last) < userTouchThrottle {
		return nil // throttled: the stored LastLoginAt is recent enough
	}
	m.lastTouch[id] = now
	if at.IsZero() {
		at = now
	}
	u.LastLoginAt = &at
	m.users[id] = copyUser(u)
	return nil
}

// --- PostgresUserStore ---

// PostgresUserStore is the Postgres implementation of UserStore: the users
// table created by migrations/015_users.sql. It runs on the pool shared
// with an existing PostgresStateStore built from the same --database-url
// (NewPostgresUserStore; no second pool, mirroring NewPostgresJobStore).
type PostgresUserStore struct {
	pool *pgxpool.Pool
}

// NewPostgresUserStore builds a user store sharing the pool of the given
// PostgresStateStore (same package: the private pool field is read
// directly). The returned store does not own the pool.
func NewPostgresUserStore(s *PostgresStateStore) *PostgresUserStore {
	return &PostgresUserStore{pool: s.pool}
}

// userSelectCols is the shared column list of every user read.
const userSelectCols = `id, display_name, github_login, email, slack_user_id, slack_link_source, role,
	added_by, added_at, last_login_at, updated_at`

// userRow is one scanned users row: the shared decode target of every user
// read (plain and RETURNING queries project the same columns in the same
// order).
type userRow struct {
	id, displayName, githubLogin, email, slackUserID, role string
	addedBy                                                string
	addedAt, updatedAt                                     time.Time
	lastLoginAt                                            *time.Time
	slackLinkSource                                        string
}

// scanUserDest returns the scan destinations for one row, in
// userSelectCols order:
//
//	var r userRow
//	err := row.Scan(scanUserDest(&r)...)
func scanUserDest(r *userRow) []any {
	return []any{&r.id, &r.displayName, &r.githubLogin, &r.email, &r.slackUserID, &r.slackLinkSource,
		&r.role, &r.addedBy, &r.addedAt, &r.lastLoginAt, &r.updatedAt}
}

// user assembles the scanned row into a User.
func (r *userRow) user() *User {
	u := &User{
		ID:          r.id,
		DisplayName: r.displayName,
		GitHubLogin: r.githubLogin,
		Email:       r.email,
		SlackUserID: r.slackUserID,
		Role:        UserRole(r.role),
		AddedBy:     r.addedBy,
		AddedAt:     r.addedAt,
		LastLoginAt: r.lastLoginAt,
		UpdatedAt:   r.updatedAt,
	}
	u.SlackLinkSource = r.slackLinkSource
	return u
}

// scanUserRow scans one user row and maps a missing row to ErrUserNotFound.
func scanUserRow(row pgx.Row) (*User, error) {
	var r userRow
	err := row.Scan(scanUserDest(&r)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrUserNotFound
	}
	if err != nil {
		return nil, err
	}
	return r.user(), nil
}

// scanUsers collects a multi-row user read.
func scanUsers(rows pgx.Rows) ([]User, error) {
	out := []User{}
	for rows.Next() {
		var r userRow
		if err := rows.Scan(scanUserDest(&r)...); err != nil {
			return nil, err
		}
		out = append(out, *r.user())
	}
	return out, rows.Err()
}

// mapUserUniqueViolation maps a Postgres unique violation (SQLSTATE 23505)
// on the users identity indexes (idx_users_github_login /
// idx_users_slack_user_id) to ErrUserConflict, so callers can use
// errors.Is portably across the Memory and Postgres stores. Any other
// error is returned unchanged — in particular, a users_pkey (duplicate id)
// violation stays a raw error, per the CreateUser contract.
func mapUserUniqueViolation(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" &&
		(pgErr.ConstraintName == "idx_users_github_login" || pgErr.ConstraintName == "idx_users_slack_user_id") {
		return fmt.Errorf("state: user identity (%s): %w", pgErr.ConstraintName, ErrUserConflict)
	}
	return err
}

// getUserSQL is the single-row read (GetUser and the Update's SELECT ... FOR UPDATE).
const getUserSQL = `SELECT ` + userSelectCols + ` FROM users WHERE id = $1`

// getUserForUpdateSQL locks the row for the Update read-modify-write.
const getUserForUpdateSQL = `SELECT ` + userSelectCols + ` FROM users WHERE id = $1 FOR UPDATE`

// lookupUserByGitHubSQL is the case-insensitive identity read, served by
// the idx_users_github_login partial unique index.
const lookupUserByGitHubSQL = `SELECT ` + userSelectCols + ` FROM users
WHERE LOWER(github_login) = LOWER($1)`

// lookupUserBySlackSQL is the exact Slack identity read, served by the
// idx_users_slack_user_id partial unique index.
const lookupUserBySlackSQL = `SELECT ` + userSelectCols + ` FROM users
WHERE slack_user_id = $1`

// listUsersSQL serves ListUsers: added_at ASC (ties by id). No dedicated
// index: the registry is bounded by the operator's collaborator list.
const listUsersSQL = `SELECT ` + userSelectCols + ` FROM users
ORDER BY added_at ASC, id ASC`

// userInsertSQL is the plain insert used by CreateUser and the absent-row
// path of UpsertBootstrapUsers; the partial unique indexes from
// 015_users.sql reject a second row for the same identity (mapped to
// ErrUserConflict), while a duplicate id fails on the users_pkey primary
// key and surfaces as the raw error.
const userInsertSQL = `INSERT INTO users (` + userSelectCols + `)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`

// updateUsersSQL persists fn's result under the row lock; the store stamps
// updated_at = now() and the RETURNING clause hands back the committed row.
// The immutable identity columns (id, added_by, added_at) are not written.
// last_login_at IS written from fn's result: MemoryUserStore persists fn's
// returned user wholesale, so both stores must honor a fn that changes it
// (fn's result carries the stored value unchanged when it does not).
const updateUsersSQL = `UPDATE users SET
	display_name = $2, github_login = $3, email = $4, slack_user_id = $5, slack_link_source = $6, role = $7,
	last_login_at = $8, updated_at = now()
WHERE id = $1
RETURNING ` + userSelectCols

// GetUser implements UserStore: returns ErrUserNotFound for a missing id.
func (s *PostgresUserStore) GetUser(ctx context.Context, id string) (*User, error) {
	return scanUserRow(s.pool.QueryRow(ctx, getUserSQL, id))
}

// CreateUser implements UserStore: assigns an id and timestamps when empty
// (both written back to u), then inserts. A duplicate id fails on the
// primary key; a duplicate GitHub/Slack identity fails on the partial
// unique indexes (mapped to ErrUserConflict).
func (s *PostgresUserStore) CreateUser(ctx context.Context, u *User) (*User, error) {
	if u == nil {
		return nil, errors.New("state: CreateUser requires non-nil user")
	}
	if !userRoleValid(u.Role) {
		return nil, fmt.Errorf("state: unknown user role %q", u.Role)
	}
	if err := stampUser(u); err != nil {
		return nil, err
	}
	_, err := s.pool.Exec(ctx, userInsertSQL,
		u.ID, u.DisplayName, u.GitHubLogin, u.Email, u.SlackUserID, u.SlackLinkSource, string(u.Role),
		u.AddedBy, u.AddedAt, u.LastLoginAt, u.UpdatedAt)
	if err != nil {
		return nil, mapUserUniqueViolation(err)
	}
	cp := copyUser(*u)
	return &cp, nil
}

// UpsertBootstrapUsers implements UserStore in one transaction: each entry
// takes a transaction-scoped advisory lock keyed on its (case-insensitive)
// GitHub login so concurrent hub replicas serialize on the same identity;
// the existing row (if any) is then selected FOR UPDATE — by id first, then
// by case-insensitive GitHub login, matching the UserStore contract and
// MemoryUserStore's findUserLocked order — an admin is left untouched (no
// admin downgrade through repeated seeds), a non-admin is refreshed with
// the seed's role and its display name, email, and Slack id applied only
// when the seed carries a non-empty value — and an absent entry is
// inserted with stamped id/timestamps. A seed-carried Slack id is never
// applied over a runtime-owned link (issue #883).
func (s *PostgresUserStore) UpsertBootstrapUsers(ctx context.Context, users []User) error {
	for _, in := range users {
		if in.GitHubLogin == "" {
			return errors.New("state: UpsertBootstrapUsers requires a github login per entry")
		}
		if !userRoleValid(in.Role) {
			return fmt.Errorf("state: UpsertBootstrapUsers unknown role %q", in.Role)
		}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	for _, in := range users {
		loginKey := userLoginKey(in.GitHubLogin)
		// The advisory lock is held until commit/rollback and serializes
		// every seed of the same identity across replicas (FOR UPDATE alone
		// locks zero rows for an absent row; a lost insert race is
		// backstopped by the unique indexes → ErrUserConflict).
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey("users", loginKey)); err != nil {
			return fmt.Errorf("state: advisory lock user %s: %w", in.GitHubLogin, err)
		}
		// Match an existing row by id first, then by case-insensitive GitHub
		// login (the memory store's findUserLocked order and the documented
		// contract). Skipping the id lookup would let a seed carrying an
		// explicit id collide with an unrelated existing row's id on insert
		// (raw users_pkey 23505) instead of refreshing that row.
		var existing userRow
		found := false
		if in.ID != "" {
			err := tx.QueryRow(ctx, getUserForUpdateSQL, in.ID).Scan(scanUserDest(&existing)...)
			switch {
			case err == nil:
				found = true
			case errors.Is(err, pgx.ErrNoRows):
			default:
				return err
			}
		}
		if !found {
			err := tx.QueryRow(ctx, lookupUserByGitHubSQL+" FOR UPDATE", in.GitHubLogin).Scan(scanUserDest(&existing)...)
			switch {
			case err == nil:
				found = true
			case errors.Is(err, pgx.ErrNoRows):
			default:
				return err
			}
		}
		if !found {
			user := in
			if user.ID == "" {
				id, idErr := uuid.NewV7()
				if idErr != nil {
					return fmt.Errorf("state: generate user id: %w", idErr)
				}
				user.ID = id.String()
			}
			now := time.Now().UTC()
			if user.AddedAt.IsZero() {
				user.AddedAt = now
			}
			user.UpdatedAt = now
			if user.SlackUserID != "" && user.SlackLinkSource == "" {
				user.SlackLinkSource = SlackLinkSourceFlag
			}
			if _, err := tx.Exec(ctx, userInsertSQL,
				user.ID, user.DisplayName, user.GitHubLogin, user.Email, user.SlackUserID, user.SlackLinkSource, string(user.Role),
				user.AddedBy, user.AddedAt, user.LastLoginAt, user.UpdatedAt); err != nil {
				return mapUserUniqueViolation(err)
			}
			continue
		}
		if UserRole(existing.role) == UserRoleAdmin {
			continue // never downgrade a bootstrap admin
		}
		displayName, email, slack := existing.displayName, existing.email, existing.slackUserID
		slackSource := existing.slackLinkSource
		if in.DisplayName != "" {
			displayName = in.DisplayName
		}
		if in.Email != "" {
			email = in.Email
		}
		if in.SlackUserID != "" && slackSource != SlackLinkSourceRuntime {
			slack = in.SlackUserID
			slackSource = SlackLinkSourceFlag
		}
		if _, err := tx.Exec(ctx, `UPDATE users SET
	display_name = $2, email = $3, slack_user_id = $4, slack_link_source = $5, role = $6, updated_at = now()
WHERE id = $1`, existing.id, displayName, email, slack, slackSource, string(in.Role)); err != nil {
			return mapUserUniqueViolation(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("state: commit bootstrap users: %w", err)
	}
	return nil
}

// UpdateUser implements PostgresUserStore: atomic read-modify-write in one
// transaction. A transaction-scoped advisory lock keyed on the user id
// serializes concurrent Updates (the memory analogue of MemoryUserStore's
// mutex); the row is selected FOR UPDATE (absent → ErrUserNotFound, fn is
// not called), fn's non-nil result is written under the row lock, an fn
// error aborts with no write, and a nil result is a no-op returning
// (nil, nil). The immutable added_by/added_at provenance is preserved,
// updated_at is stamped by the store, and an identity collision is
// ErrUserConflict.
func (s *PostgresUserStore) UpdateUser(ctx context.Context, id string, fn func(*User) (*User, error)) (*User, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey(id)); err != nil {
		return nil, fmt.Errorf("state: advisory lock user %s: %w", id, err)
	}
	existing, err := scanUserRow(tx.QueryRow(ctx, getUserForUpdateSQL, id))
	if err != nil {
		return nil, err // ErrUserNotFound or a load error: fn is never called
	}
	out, err := fn(existing)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	if out.ID != "" && out.ID != id {
		return nil, fmt.Errorf("state: update result user id %q does not match %q", out.ID, id)
	}
	if !userRoleValid(out.Role) {
		return nil, fmt.Errorf("state: unknown user role %q", out.Role)
	}
	// Issue #883: refuse a demotion that would vacate every hub admin. A
	// demotion-scoped advisory lock serializes demotions across replicas;
	// the target row is still admin in the table until the UPDATE below,
	// so <= 1 admin means this update would be the last one out.
	if existing.Role == UserRoleAdmin && out.Role != UserRoleAdmin {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey("users-admin-demote")); err != nil {
			return nil, fmt.Errorf("state: admin demotion lock: %w", err)
		}
		var admins int
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM users WHERE role = $1`, string(UserRoleAdmin)).Scan(&admins); err != nil {
			return nil, err
		}
		if admins <= 1 {
			return nil, ErrLastAdmin // rollback via defer: nothing written
		}
	}
	result, err := scanUserRow(tx.QueryRow(ctx, updateUsersSQL,
		id, out.DisplayName, out.GitHubLogin, out.Email, out.SlackUserID, out.SlackLinkSource, string(out.Role), out.LastLoginAt))
	if err != nil {
		return nil, mapUserUniqueViolation(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("state: commit update user %s: %w", id, err)
	}
	return result, nil
}

// DeleteUser implements UserStore in one transaction with the same lock
// discipline as UpdateUser: the per-user advisory lock serializes
// concurrent Update/Delete pairs on the same row, the row is selected FOR
// UPDATE (absent → ErrUserNotFound), and an admin target additionally
// takes the demotion-scoped advisory lock shared with UpdateUser's
// demotion guard before counting the admin population — so deleting the
// last admin, or a concurrent demote+delete pair vacating the hub, is
// refused with ErrLastAdmin (issue #883).
func (s *PostgresUserStore) DeleteUser(ctx context.Context, id string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey(id)); err != nil {
		return fmt.Errorf("state: advisory lock user %s: %w", id, err)
	}
	var role string
	err = tx.QueryRow(ctx, `SELECT role FROM users WHERE id = $1 FOR UPDATE`, id).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrUserNotFound
	}
	if err != nil {
		return err
	}
	// Issue #883: the target row is still admin in the table until the
	// DELETE below, so <= 1 admin means this delete would be the last one
	// out — the same check and lock UpdateUser's demotion guard uses.
	if UserRole(role) == UserRoleAdmin {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey("users-admin-demote")); err != nil {
			return fmt.Errorf("state: admin deletion lock: %w", err)
		}
		var admins int
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM users WHERE role = $1`, string(UserRoleAdmin)).Scan(&admins); err != nil {
			return err
		}
		if admins <= 1 {
			return ErrLastAdmin // rollback via defer: nothing written
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM users WHERE id = $1`, id); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("state: commit delete user %s: %w", id, err)
	}
	return nil
}

// LookupByGitHub implements UserStore: case-insensitive match via the
// idx_users_github_login partial unique index; ErrUserNotFound for an empty
// login or no match.
func (s *PostgresUserStore) LookupByGitHub(ctx context.Context, login string) (*User, error) {
	if login == "" {
		return nil, ErrUserNotFound
	}
	return scanUserRow(s.pool.QueryRow(ctx, lookupUserByGitHubSQL, login))
}

// LookupBySlack implements UserStore: exact match via the
// idx_users_slack_user_id partial unique index; ErrUserNotFound for an
// empty id or no match.
func (s *PostgresUserStore) LookupBySlack(ctx context.Context, slackUserID string) (*User, error) {
	if slackUserID == "" {
		return nil, ErrUserNotFound
	}
	return scanUserRow(s.pool.QueryRow(ctx, lookupUserBySlackSQL, slackUserID))
}

// ListUsers implements UserStore: added_at ASC (ties by id).
func (s *PostgresUserStore) ListUsers(ctx context.Context) ([]User, error) {
	rows, err := s.pool.Query(ctx, listUsersSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanUsers(rows)
}

// TouchLastLogin implements UserStore: a plain single-column update (the
// hub-side auth middleware decides when login events are worth recording;
// the memory store adds the throttle on top). updated_at is deliberately
// not stamped — last_login_at is the login signal, not a profile mutation.
// ErrUserNotFound when the user is absent.
func (s *PostgresUserStore) TouchLastLogin(ctx context.Context, id string, at time.Time) error {
	if at.IsZero() {
		at = time.Now().UTC()
	}
	tag, err := s.pool.Exec(ctx, `UPDATE users SET last_login_at = $2 WHERE id = $1`, id, at)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrUserNotFound
	}
	return nil
}
