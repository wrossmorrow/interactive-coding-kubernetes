-- 016_settings.sql — hub-wide runtime settings (issue #872, Users & Settings
-- Phase 3 PR 3.1 from docs/notes/users-and-settings.md). One row per setting
-- key: the value is opaque JSONB owned by the key's reader/writer (today:
-- "cost_rates" — per-model LLM $/1M-token rates + compute $/CPU-hr and
-- $/GB-hr rates). Readable by any authenticated caller; writable only by
-- admin (the hub settings API enforces the gate). updated_by records the
-- admin login of the last write; updated_at is stamped by the store on
-- every write.
CREATE TABLE IF NOT EXISTS hub_settings (
    key        TEXT PRIMARY KEY,
    value      JSONB NOT NULL,
    updated_by TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL
);