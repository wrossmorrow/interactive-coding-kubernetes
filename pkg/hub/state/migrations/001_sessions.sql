-- 001_sessions.sql — initial sessions state schema.
-- DDL is IF NOT EXISTS so it is idempotent even if applied twice; the
-- schema_migrations table (below) is the authoritative record of applied
-- migration versions.

CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sessions (
    session_id   TEXT PRIMARY KEY,
    session_kind TEXT,
    status       TEXT,
    repo         TEXT,
    issue_number INT,
    pr_number    INT,
    archived     BOOLEAN NOT NULL DEFAULT false,
    started_at   TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ,
    ended_at     TIMESTAMPTZ,
    metadata     JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sessions_repo_issue       ON sessions (repo, issue_number);
CREATE INDEX IF NOT EXISTS idx_sessions_repo_pr          ON sessions (repo, pr_number);
CREATE INDEX IF NOT EXISTS idx_sessions_archived_updated ON sessions (archived, updated_at DESC);