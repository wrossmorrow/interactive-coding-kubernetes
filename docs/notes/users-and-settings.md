# Users & Settings — Hub Identity, Roles, and Runtime Configuration

**Status:** Design note (ready for Phase 1 implementation)

## Motivation

Today, user identity and hub configuration are split across static Helm flags (`auth.allowedUsers`, `auth.adminUsers`, Slack user env maps), `oauth2-proxy` logs, and browser `localStorage`. As collaborators join and features like cost estimation grow, that split creates four recurring friction points:

1. **No login visibility inside `session-hub`.** Seeing whether a collaborator signed in requires checking `oauth2-proxy` logs or the `authz_grants` cache (`stale_until`).
2. **Split Slack ↔ GitHub identity.** Browser-created sessions stamp `sessions.Metadata.Author`, Slack threads stamp `notify_threads.created_by`, and `Task`/`Job` rows carry no creator field at all.
3. **Redeploys for routine collaborator changes.** Inviting or revoking a viewer requires editing Helm values and rolling pods.
4. **No home for runtime settings.** Cost rate tables (LLM \$ + Compute \$) and safe runtime toggles have no shared admin surface.

### Why Postgres Instead of a K8s CRD

CRDs work best for declarative cluster and infrastructure reconciliation (`AgenticRunner`, `EgressGrant`). Users and settings carry live runtime state (`last_login_at`, UI-driven invites, role edits, personal preferences) and join naturally with `sessions`, `tasks`, `jobs`, and `authz_grants` that already live in Postgres.

`auth.adminUsers` (and `auth.allowedUsers`) in Helm/flags stay purely as an **idempotent bootstrap seed** so operators can never lock themselves out through database edits.

---

## User Model & Schema (`pkg/hub/state/users.go`)

```go
// UserRole defines hub-level capabilities independent of per-repo GitHub
// permissions (--auth-repo-scope).
type UserRole string

const (
	UserRoleAdmin    UserRole = "admin"    // full hub admin + Settings/Users + repo-less sessions
	UserRoleMember   UserRole = "member"   // repo-scoped collaborator; GitHub perms govern writes
	UserRoleReadOnly UserRole = "readonly" // strict viewer: read-only across readable repos
)

// User is a hub-known human identity linking GitHub and Slack accounts.
type User struct {
	ID          string     `json:"id"`                      // UUIDv7
	DisplayName string     `json:"display_name,omitempty"`  // friendly name
	GitHubLogin string     `json:"github_login,omitempty"`  // unique (case-insensitive) when non-empty
	Email       string     `json:"email,omitempty"`
	SlackUserID string     `json:"slack_user_id,omitempty"` // e.g. U01234567; unique when non-empty
	Role        UserRole   `json:"role"`
	AddedBy     string     `json:"added_by,omitempty"`      // GitHub login or "bootstrap"
	AddedAt     time.Time  `json:"added_at"`
	LastLoginAt *time.Time `json:"last_login_at,omitempty"`
	UpdatedAt   time.Time  `json:"updated_at"`
}
```

### Role Semantics

- **`admin`:** full hub admin (`PermAdmin` on all repos), access to **Settings → Users** and hub-wide settings, and repo-less session creation.
- **`member`:** standard collaborator; `--auth-repo-scope=true` continues to enforce per-repo GitHub permissions (`read` / `write` / `admin`). Allowed to create repo-less sessions when enabled.
- **`readonly`:** strict read-only viewer — may browse Factory, Flow, Metrics, Sessions, and Tasks for repos they can read, and **cannot** create any session (closing the repo-less interactive/analyst session creation gap) or mutate issues, tasks, releases, or egress grants.

### Postgres Migration (`pkg/hub/state/migrations/015_users.sql`)

```sql
CREATE TABLE IF NOT EXISTS users (
    id            TEXT PRIMARY KEY,
    display_name  TEXT NOT NULL DEFAULT '',
    github_login  TEXT NOT NULL DEFAULT '',
    email         TEXT NOT NULL DEFAULT '',
    slack_user_id TEXT NOT NULL DEFAULT '',
    role          TEXT NOT NULL DEFAULT 'readonly',
    added_by      TEXT NOT NULL DEFAULT '',
    added_at      TIMESTAMPTZ NOT NULL,
    last_login_at TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_github_login
    ON users (LOWER(github_login))
    WHERE github_login <> '';

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_slack_user_id
    ON users (slack_user_id)
    WHERE slack_user_id <> '';
```

### `UserStore` Interface

Implemented with full parity by `MemoryUserStore` and `PostgresUserStore`:

- `UpsertBootstrapUsers(ctx, users []User) error` — idempotent startup seeding; never downgrades an existing bootstrap admin; re-applies the seed's role, but only overwrites profile fields (display name, email, Slack id) the seed carries a non-empty value for, so runtime profile edits on bootstrap rows survive restarts.
- `CreateUser(ctx, *User) (*User, error)` — assigns UUIDv7 if empty.
- `UpdateUser(ctx, id, fn) (*User, error)` — CAS / locked update.
- `DeleteUser(ctx, id) error`
- `GetUser(ctx, id) (*User, error)` — returns `ErrUserNotFound` when absent.
- `LookupByGitHub(ctx, login) (*User, error)` — case-insensitive.
- `LookupBySlack(ctx, slackUserID) (*User, error)`
- `ListUsers(ctx) ([]User, error)`
- `TouchLastLogin(ctx, id, at) error` — throttled/debounced in memory (e.g. at most once per 5 minutes per user) so high-frequency reads do not amplify DB writes.

---

## Auth, Slack & Attribution Integration

### Allowlist, Role Enforcement & Login Tracking (`pkg/hub/auth.go`, `pkg/hub/server.go`)

- On startup, seed `auth.adminUsers` (as `admin`), `auth.allowedUsers` (as `member` if not already `admin`), and any static Slack user mappings into `UserStore`.
- When `UserStore` is configured, auth middleware checks `LookupByGitHub` alongside the bootstrap allowlist, attaches `UserRole` to request context, and triggers throttled `TouchLastLogin`.
- `POST /api/sessions` fails closed (`403`) when the caller's role is `readonly`, closing the repo-less interactive/analyst session creation gap while leaving `member` and `admin` behavior unchanged.

### Unified Slack ↔ GitHub Identity (`pkg/hub/slackbot/`)

- Replace/augment static Slack→GitHub user maps with `UserStore.LookupBySlack(ctx, slackUserID)`.
- Stamp the resolved `github_login` onto `sessions.Metadata.Author` for Slack-initiated `/plan` and `/audit` sessions.
- Optionally add `created_by` on `state.Task` (`pkg/hub/state/tasks.go`) in a later phase so browser and Slack tasks share one attribution field.

---

## Settings Model & Cost Rate Table

Split settings cleanly into two scopes:

### 1. Personal / Client Preferences (`localStorage`)

Zero backend required; scoped per browser:

- Theme (`dark` / `light` / `auto`)
- Default transcript toggles (`show-thinking`, `expand-tools`)
- Personal display defaults

### 2. Hub-Wide Settings (Postgres `hub_settings`, `pkg/hub/state/migrations/016_settings.sql`)

```sql
CREATE TABLE IF NOT EXISTS hub_settings (
    key        TEXT PRIMARY KEY,
    value      JSONB NOT NULL,
    updated_by TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL
);
```

Readable by authenticated users; writable only by `admin`.

- **`cost_rates`:** configurable per-model \$/1M token rates (`input`, `output`, `cache_read`, `cache_write`) plus compute rates (\$/CPU-hour, \$/GB-hour). Applied at read/render time over existing session telemetry (`tokens`, `cpu_sec`, `peak_mem_bytes`, wall duration) to show **LLM \$ vs. Compute \$** per session, per task/card, and per release — zero migrations to `sessions`, `tasks`, or `jobs`.
- **Future runtime toggles:** safe hub-wide knobs (e.g. wave wrap-up, release watch, auto-unblock, default model) can live in `hub_settings` later so operators don't need Helm redeploys for routine adjustments.

---

## Settings UI Pane (`#settings`, zero-build SPA)

Add `#settings` as a canonical hash view matching `#factory`, `#flow`, `#metrics`, and `#sessions`:

- **Profile & Display** (all signed-in users): whoami card (`DisplayName`, `GitHubLogin`, linked `SlackUserID`, `Role`), theme, and transcript defaults.
- **Cost Estimation Rates** (read-only for non-admins, editable for `admin`): per-model token rates and compute rates, with sensible defaults and a reset action.
- **Users** (`admin`-only): table showing `DisplayName`, `GitHubLogin`, `SlackUserID`, `Role`, `AddedAt`, and `LastLoginAt`, plus inline Add / Edit Role / Link Slack / Remove controls. Guards prevent an admin from deleting or demoting themselves, from deleting or demoting any bootstrap-seeded user (`AddedBy == "bootstrap"`, of any role — `UpsertBootstrapUsers` re-inserts rows absent from `auth.allowedUsers` on every hub startup, so a database-side removal would silently resurrect; remove such entries from the Helm/startup auth flags instead), and from promoting a bootstrap-provenance member to admin (the guards key off immutable `AddedBy`, which would move rows between the protected and manageable classes with no in-product path back), and from changing the role between non-admin roles on any bootstrap-seeded row (the startup re-seed re-applies the flag-derived role, so such an edit would silently revert on the next restart — roles on bootstrap rows are flag-owned). Profile deltas (display name, email, Slack) stay allowed on bootstrap rows: display-name/email edits persist because the seed carries neither (the re-seed never blanks a field the seed leaves empty). A Slack delta stamps runtime provenance (`slack_link_source`, migration 018, issue #883), so a runtime unlink/re-link survives the restart re-seed instead of silently reverting to the flag id; only flag-sourced links are re-applied on restart. Demotions are also population-guarded: the store refuses any role change or deletion that would vacate every hub admin (post-change count evaluated inside the store's serialization lock, shared by the demotion and delete paths), closing the concurrent double-demotion and mutual-deletion races the per-row guards cannot see (issue #883). PATCH field deltas apply inside the store's serialization lock so concurrent edits never clobber each other.

---

## Phased Rollout Plan

Each PR stays small, single-concern, and within the automerge cap (10 files / 500 lines) where possible.

### Phase 1 — `UserStore` + Bootstrap + Login Tracking

- **PR 1.1:** `pkg/hub/state/users.go` + `pkg/hub/state/migrations/015_users.sql`
  - `User`, `UserRole`, `UserStore`, `MemoryUserStore`, `PostgresUserStore`, parity tests.
- **PR 1.2:** Auth & Slack integration
  - Startup bootstrap seeding from `auth.adminUsers` / `auth.allowedUsers`.
  - Auth middleware `LookupByGitHub` + throttled `TouchLastLogin` + `UserRole` on context.
  - `readonly` `403` gate on `POST /api/sessions` (including repo-less creates).
  - `LookupBySlack` seam for Slack `/plan` and `/audit` attribution.

### Phase 2 — Settings Pane & Users Admin UI

- **PR 2.1:** Admin Users API + `#settings` view
  - `GET /api/me` enriched with `role` and `slack_user_id`.
  - `GET/POST/PATCH/DELETE /api/admin/users` (strictly `admin`-only).
  - Zero-build `#settings` view with Profile & Display and admin Users table.

### Phase 3 — Cost Rates & Rollups

- **PR 3.1:** `hub_settings` (`cost_rates`) + cost display
  - `pkg/hub/state/settings.go` + `016_settings.sql` + `GET/PUT /api/settings/cost-rates` (admin write).
  - Settings UI editor for token & compute rates.
  - Derived **LLM \$ / Compute \$** rollups in Metrics, Factory cards, and Flow releases.

### Phase 4 (Optional) — Task Attribution

- Add optional `created_by` on `state.Task` and stamp the resolved user across browser and Slack creation/submission paths.

---

## Invariants & Security Notes

- **No admin lockout.** Bootstrap `auth.adminUsers` entries always resolve to `admin` even if removed or altered in Postgres.
- **Strict admin gating.** All `/api/admin/*` and hub-setting write endpoints require `admin` (`403` otherwise). User APIs never return tokens or secrets.
- **Backward-compatible when unconfigured.** When `UserStore` is nil (e.g. local `DirStore` / dev mode), existing static `auth.allowedUsers` / `auth.adminUsers` behavior continues unchanged.
- **Automerge paths.** `pkg/hub/auth.go` and `pkg/hub/server.go` are **not** in `.github/automerge-policy.json` `blockedPaths`. If follow-up PRs touch `charts/**` or `pkg/hub/tokens.go`, flag them for human review.
