-- 006_deployments.sql — post-release deployment records (state.
-- PostgresDeploymentStore, issue #496). DDL is IF NOT EXISTS per the
-- 001/002 convention (idempotent if applied twice); schema_migrations
-- remains the authoritative record of applied versions.
--
-- One row per (repo, tag, environment) deployment: the record column is an
-- opaque hub-owned JSONB document (pkg/hub marshals its own DeploymentRecord
-- DTO; the state package never inspects it), with the ingest key projected
-- into columns so the upsert conflict target and the repo/env reads are
-- index-served. updated_at is bumped by every upsert and powers the
-- recency-ordered list reads.
CREATE TABLE IF NOT EXISTS deployments (
    repo        TEXT NOT NULL,
    tag         TEXT NOT NULL,
    environment TEXT NOT NULL,
    record      JSONB NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (repo, tag, environment)
);

CREATE INDEX IF NOT EXISTS idx_deployments_repo_env ON deployments (repo, environment);