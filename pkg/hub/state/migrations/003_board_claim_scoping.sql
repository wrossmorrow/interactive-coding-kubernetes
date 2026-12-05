-- 003_board_claim_scoping.sql — bound orphan repo rows and make the
-- per-sweep board-cache refresh incremental. Two additions to the 002
-- board-cache schema:
--
--   1. repos.registered_at: refreshed by RegisterRepos on every sweep.
--      ClaimDueRepo only claims rows registered within the last 2 poll
--      intervals, so repos that dropped out of every replica's repo set
--      stop being GitHub-polled instead of being polled forever. NULL
--      (a row that never went through RegisterRepos) stays exempt.
--   2. changed_at on all three tables: bumped by the cache upserts on
--      both insert and conflict. The per-sweep cross-replica refresh
--      (LoadBoardCacheSince) queries only rows newer than its
--      high-water mark, so steady-state cost is O(delta), not O(total
--      history). Existing rows receive the ALTER-time now(), so the
--      first refresh after the upgrade re-reads everything once.
--
-- DDL is IF NOT EXISTS per the 001/002 convention; schema_migrations
-- remains the authoritative record of applied versions.

ALTER TABLE repos ADD COLUMN IF NOT EXISTS registered_at TIMESTAMPTZ;
ALTER TABLE repos ADD COLUMN IF NOT EXISTS changed_at TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE issues ADD COLUMN IF NOT EXISTS changed_at TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE pull_requests ADD COLUMN IF NOT EXISTS changed_at TIMESTAMPTZ NOT NULL DEFAULT now();

CREATE INDEX IF NOT EXISTS idx_board_repos_changed_at ON repos (changed_at);
CREATE INDEX IF NOT EXISTS idx_board_issues_changed_at ON issues (changed_at);
CREATE INDEX IF NOT EXISTS idx_board_prs_changed_at ON pull_requests (changed_at);