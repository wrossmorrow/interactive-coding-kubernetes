-- 010_authz_grants.sql — persisted positive repo-permission grants for
-- --auth-repo-scope hubs (pkg/hub/state/authz_grants.go, issue #721).
-- DDL is IF NOT EXISTS per the 001/002 convention (idempotent if applied
-- twice); schema_migrations remains the authoritative record of applied
-- versions.
--
-- One row per confirmed positive (user, repo) grant: the GitHub permission
-- string (read/triage/write/maintain/admin) and the end of its bounded
-- stale-grace window. A cold hub restart during a GitHub rate-limit window
-- may serve these rows within stale_until instead of failing closed; rows
-- are deleted by the hub on definitive denials so revocations converge.
-- Negative results are never written.
CREATE TABLE IF NOT EXISTS authz_grants (
    username    TEXT NOT NULL,
    owner       TEXT NOT NULL,
    repo        TEXT NOT NULL,
    permission  TEXT NOT NULL,
    stale_until TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (username, owner, repo)
);