-- 009_tasks.sql — hub-owned planner-draft Task model and TaskStore
-- (pkg/hub/state/tasks.go, issue #696). DDL is IF NOT EXISTS per the
-- 001/002 convention (idempotent if applied twice); schema_migrations
-- remains the authoritative record of applied versions.
--
-- One row per planner draft task: the draft's lifecycle status
-- (draft → submitted → queued → solving → in_review → done | abandoned),
-- the planner session that authored it, the "Depends on:" titles lifted
-- out of the body (external_depends_on), and the created GitHub issue/PR
-- linkage (external_ref, NULL until submitted). created_at/updated_at are
-- stamped by the store on every write.
CREATE TABLE IF NOT EXISTS tasks (
    id                 TEXT PRIMARY KEY,
    repo               TEXT NOT NULL,
    title              TEXT NOT NULL,
    body               TEXT NOT NULL DEFAULT '',
    status             TEXT NOT NULL,
    planner_session_id TEXT NOT NULL,
    external_depends_on JSONB NOT NULL DEFAULT '[]',
    external_ref       JSONB,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_tasks_planner_session ON tasks (planner_session_id);

-- First-class dependency graph between tasks (SetDependencies/ListDependents).
-- FK integrity in both directions (ON DELETE CASCADE prunes the graph with
-- the task), and the depends_on_task_id index serves the reverse lookup
-- (ListDependents: which tasks block this one).
CREATE TABLE IF NOT EXISTS task_dependencies (
    task_id            TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    depends_on_task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (task_id, depends_on_task_id)
);

CREATE INDEX IF NOT EXISTS idx_task_dependencies_depends_on ON task_dependencies (depends_on_task_id);

-- Outbound notification receipts: one row per delivered message so an
-- inbound reply can be resolved back to its task (LookupByNotification).
-- The unique index makes (provider, target_id, message_id) a natural key
-- (duplicate delivery of the same message is rejected at the schema level).
CREATE TABLE IF NOT EXISTS task_notifications (
    task_id    TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    provider   TEXT NOT NULL,
    target_id  TEXT NOT NULL,
    message_id TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_task_notifications_key ON task_notifications (provider, target_id, message_id);

CREATE INDEX IF NOT EXISTS idx_task_notifications_task ON task_notifications (task_id);
