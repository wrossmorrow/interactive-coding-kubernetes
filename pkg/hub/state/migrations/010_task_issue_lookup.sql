-- 010_task_issue_lookup.sql — reverse lookup from a linked GitHub issue
-- back to its Task row (TaskStore.LookupByIssueRef, pkg/hub/state/tasks.go,
-- issue #728). The lifecycle transition (issue close → task done) runs on
-- every webhook "closed" delivery and every poll state flip, so the
-- external_ref JSONB lookup gets a covering expression index: the JSONB
-- fields are compared as text (canonical integer number forms), matching
-- the query exactly. DDL is IF NOT EXISTS per the 001/002 convention
-- (idempotent if applied twice).
CREATE INDEX IF NOT EXISTS idx_tasks_external_ref_issue
    ON tasks ((external_ref->>'provider'), (external_ref->>'number'));