-- 002_board_cache.sql — PR board watcher cache tables (state.BoardCacheStore).
-- DDL is IF NOT EXISTS per the 001_sessions.sql convention (idempotent even
-- if applied twice); schema_migrations remains the authoritative record of
-- applied versions. Payload columns are opaque JSONB: the hub (pkg/hub)
-- marshals its own watcher records into them and the state package never
-- inspects their contents.

-- Per-repo watcher cache: per-kind ETags ("tags", "policy", "open_issues"),
-- the tag list, the automerge policy (nullable: absent = no policy), and the
-- negative-cache / rate-limit / poll deadlines. next_poll_at / last_polled_at
-- drive horizontal peer work claiming (RegisterRepos/ClaimDueRepo with FOR
-- UPDATE SKIP LOCKED); the cache upserts only write them on insert so a
-- write-through never clobbers an in-flight claim schedule.
CREATE TABLE IF NOT EXISTS repos (
    repo              TEXT PRIMARY KEY,
    forge             TEXT NOT NULL DEFAULT 'github',
    etags             JSONB NOT NULL DEFAULT '{}'::jsonb,
    tags              JSONB NOT NULL DEFAULT '[]'::jsonb,
    automerge_policy  JSONB,
    not_found_until   TIMESTAMPTZ,
    rate_limited_until TIMESTAMPTZ,
    next_poll_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_polled_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_board_repos_next_poll ON repos (next_poll_at);

-- Per-issue watcher cache: the cached issue JSON (opaque hub payload) plus
-- forge-agnostic projection columns.
CREATE TABLE IF NOT EXISTS issues (
    repo       TEXT NOT NULL,
    number     INT NOT NULL,
    state      TEXT NOT NULL DEFAULT '',
    title      TEXT NOT NULL DEFAULT '',
    etag       TEXT NOT NULL DEFAULT '',
    data       JSONB NOT NULL,
    updated_at TIMESTAMPTZ,
    closed_at  TIMESTAMPTZ,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (repo, number)
);

CREATE INDEX IF NOT EXISTS idx_board_issues_repo_state ON issues (repo, state);

-- Per-PR watcher cache: the cached PR bundle JSON (opaque hub payload) plus
-- projections including the resolved release chip (release_tag with
-- release_resolved marking a completed — possibly negative — crawl).
CREATE TABLE IF NOT EXISTS pull_requests (
    repo             TEXT NOT NULL,
    number           INT NOT NULL,
    state            TEXT NOT NULL DEFAULT '',
    merged           BOOLEAN NOT NULL DEFAULT false,
    head_sha         TEXT NOT NULL DEFAULT '',
    merge_commit_sha TEXT NOT NULL DEFAULT '',
    release_tag      TEXT NOT NULL DEFAULT '',
    release_resolved BOOLEAN NOT NULL DEFAULT false,
    etags            JSONB NOT NULL DEFAULT '{}'::jsonb,
    data             JSONB NOT NULL,
    fetched_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (repo, number)
);

CREATE INDEX IF NOT EXISTS idx_board_prs_repo_merged_release ON pull_requests (repo, merged, release_resolved);