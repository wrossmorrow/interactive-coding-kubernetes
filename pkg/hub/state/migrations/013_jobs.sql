-- 013_jobs.sql — hub-owned execution ledger (issue #793, JobStore Phase 1.1
-- from docs/notes/job-store.md). One row per provider execution attempt:
-- a Job records what ran (Kind), where (Repo + TaskID/SessionID links),
-- how it went (monotonic Status + Conclusion/Summary), and the provider-
-- specific coordinates (ExternalRef JSONB, mirrored in the promoted
-- provider/external_id/attempt columns so the partial unique index
-- enforces O(1) idempotent upserts across concurrent webhook deliveries
-- and archive ingests). Note: the design note says 012_jobs.sql, but 012
-- is already taken by 012_notify_threads_created_by.sql. No telemetry
-- columns here by design — tokens/CPU/memory stay exclusively on sessions.
CREATE TABLE IF NOT EXISTS jobs (
    id           TEXT PRIMARY KEY,
    repo         TEXT NOT NULL,
    task_id      TEXT NOT NULL DEFAULT '',
    session_id   TEXT NOT NULL DEFAULT '',
    kind         TEXT NOT NULL,
    status       TEXT NOT NULL,
    conclusion   TEXT NOT NULL DEFAULT '',
    summary      TEXT NOT NULL DEFAULT '',
    provider     TEXT NOT NULL DEFAULT '',
    external_id  TEXT NOT NULL DEFAULT '',
    attempt      INT  NOT NULL DEFAULT 1,
    external_ref JSONB,
    created_at   TIMESTAMPTZ NOT NULL,
    started_at   TIMESTAMPTZ,
    ended_at     TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_external_ref
    ON jobs (provider, repo, external_id, attempt)
    WHERE provider <> '' AND external_id <> '';

CREATE INDEX IF NOT EXISTS idx_jobs_task_created
    ON jobs (task_id, created_at)
    WHERE task_id <> '';

CREATE INDEX IF NOT EXISTS idx_jobs_repo_created
    ON jobs (repo, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_jobs_session
    ON jobs (session_id)
    WHERE session_id <> '';