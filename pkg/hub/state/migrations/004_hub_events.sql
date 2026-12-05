-- 004_hub_events.sql — durable, cross-replica hub event log (pkg/hub/events
-- PostgresEventLog). DDL is IF NOT EXISTS per the 001/002 convention
-- (idempotent if applied twice); schema_migrations remains the authoritative
-- record of applied versions.
--
-- hub_events is RANGE-partitioned by created_at so a retention pruner can
-- detach/drop whole monthly partitions later (its own issue). The primary key
-- must include the partition key, so it is (created_at, id); the BIGSERIAL
-- sequence on the partitioned parent is shared, giving one globally
-- increasing id usable as the SSE Last-Event-ID cursor.
--
-- Monthly partition children are deliberately NOT created here: partition
-- names are date-dependent (hub_events_YYYY_MM) and dynamic, so
-- events.PostgresEventLog.ensurePartitions creates the current and next
-- month's partitions in Go at construction and hourly.
CREATE TABLE IF NOT EXISTS hub_events (
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    id         BIGSERIAL,
    type       TEXT NOT NULL DEFAULT '',
    repo       TEXT,
    session_id TEXT,
    payload    JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (created_at, id)
) PARTITION BY RANGE (created_at);

-- Recency indexes for filtered reads (repo/session timelines) and the future
-- pruner. Created on the partitioned parent so every child inherits them.
CREATE INDEX IF NOT EXISTS idx_hub_events_repo_created ON hub_events (repo, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_hub_events_session_created ON hub_events (session_id, created_at DESC);