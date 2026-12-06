-- 005_hub_events_id_index.sql — id-leading index for the hub_events hot read
-- path (pkg/hub/events PostgresEventLog). The fetch (id > $1 [AND id <= $2]
-- ORDER BY id LIMIT n), the replay batch reads, and the anchorLiveTail
-- MAX(id) probe all filter/order on id alone; the 004 indexes
-- ((repo, created_at DESC) and (session_id, created_at DESC)) cannot serve
-- them, so every per-subscriber poll/NOTIFY fetch seq-scanned the monthly
-- partitions. Created on the partitioned parent so every current and future
-- monthly partition inherits it.
CREATE INDEX IF NOT EXISTS idx_hub_events_id ON hub_events (id);