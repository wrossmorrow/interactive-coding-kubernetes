-- 014_jobs_error.sql — split Job.Summary into a human-readable outcome
-- summary and a dedicated failure-reason column (issue #825). The jobs
-- table (013_jobs.sql) previously conflated the two in summary: archive
-- ingestion wrote the machine error string there, leaving successful jobs
-- with an empty summary even when the archived transcript carried a
-- structured agent-response summary. Additive and idempotent: existing rows
-- keep the prior value in summary (harmless — it is only ever read as the
-- human summary now); the archive-enrich path in pkg/hub routes the failure
-- reason to error going forward.
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS error TEXT NOT NULL DEFAULT '';