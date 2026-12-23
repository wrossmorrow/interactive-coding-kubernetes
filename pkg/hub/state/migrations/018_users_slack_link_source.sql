-- 018_users_slack_link_source.sql — Slack-link provenance (issue #883).
-- slack_link_source records how the current SlackUserID link came to be:
-- 'flag' when the startup seed stamped or refreshed it, 'runtime' when the
-- admin API linked or unlinked it, '' when the row never carried a link —
-- so the bootstrap re-seed only re-applies flag-sourced links and never
-- clobbers a runtime unlink. NOT NULL DEFAULT '' follows the 015/017
-- convention; legacy rows keep '' and take the seed id on the next re-seed.
ALTER TABLE users ADD COLUMN IF NOT EXISTS slack_link_source TEXT NOT NULL DEFAULT '';