-- 008_notify_threads_reverse_idx.sql — reverse-lookup index for the
-- notify_threads table (issue #532). 007 keyed the table on thread_key,
-- serving the forward lookup (key → (channel, thread_ts)); the inbound Slack
-- path needs the reverse direction (channel, thread_ts → key), which cannot
-- ride the thread_key primary key. Same TTL-cutoff predicate as the forward
-- lookup (the cutoff is computed in Go against updated_at, never the DB
-- clock), so the index covers exactly the live rows the lookup scans.
CREATE INDEX IF NOT EXISTS idx_notify_threads_channel_ts ON notify_threads (channel, thread_ts);