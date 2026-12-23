-- 015_users.sql — hub-known user identities (issue #869, Users & Settings
-- Phase 1 PR 1.1 from docs/notes/users-and-settings.md). One row per
-- hub-known human, linking the GitHub login (unique case-insensitively) and
-- the Slack user id (unique) with the hub-level UserRole. This is the
-- persistence foundation for login visibility, unified Slack↔GitHub
-- identity, and runtime user administration; the auth wiring lands in
-- PR 1.2. Bootstrap seeds come from the static auth.adminUsers /
-- auth.allowedUsers flags and are upserted idempotently, so operators can
-- never lock themselves out through database edits.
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