-- 007_notify_threads.sql — Slack thread correlation for the hub outbound
-- notifier (pkg/hub/notify, issue #505). DDL is IF NOT EXISTS per the
-- 001/002 convention (idempotent if applied twice); schema_migrations
-- remains the authoritative record of applied versions.
--
-- One row per correlation key (a session id; PR-keyed threads would use
-- repo#PRNumber): the Slack channel and root-message ts that later filtered
-- events for the same session reply into via thread_ts. The notifier's
-- leader lock means a single writer in practice, so the schema stays
-- trivially keyed. updated_at is bumped on every upsert and drives the TTL
-- (the notifier treats rows older than its TTL as absent and opens a fresh
-- root). Persisting here (instead of only in the notifier's in-memory map)
-- gives thread continuity across hub restarts and replica changes.
CREATE TABLE IF NOT EXISTS notify_threads (
    thread_key TEXT PRIMARY KEY,
    channel    TEXT NOT NULL DEFAULT '',
    thread_ts  TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);