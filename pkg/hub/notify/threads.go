package notify

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"
)

// ThreadStore persists the session/PR → Slack-thread mapping so a session's
// event sequence (created → needs-attention → resumed → closed) threads into
// one root message, and the mapping survives notifier restarts when backed
// by Postgres (state.NewPostgresNotifyThreadStore, issue #505). The plain
// (channel, thread_ts, created_by) values keep the interface implementable
// outside this package (pkg/hub/state satisfies it structurally without
// importing notify).
//
// Implementations must be safe for concurrent use. Entries older than the
// configured TTL are treated as absent (a fresh root is opened); pruning of
// expired rows/entries is an implementation detail. Errors never carry the
// webhook URL: the notifier treats a store failure as "no mapping" (fail
// open — a duplicate root is better than a silent notifier).
type ThreadStore interface {
	// Lookup returns the stored (channel, thread_ts) reference for key when
	// one exists and is within its TTL, together with the entry's creator
	// (createdBy): the Slack member ID recorded at Put time by the
	// listeners that know the invoking user (slackbot runPlan/runAudit,
	// issue #786), or "" when the row has no creator (notifier-authored
	// roots, pre-#786 rows). ok=false with a nil error means no (or
	// expired) entry.
	Lookup(ctx context.Context, key string) (channel, threadTS, createdBy string, ok bool, err error)
	// LookupByThread is the reverse lookup (issue #532): an inbound Slack
	// thread reply arrives as (channel, thread_ts) and must be resolved to
	// the correlated session/PR key. Same TTL semantics as Lookup: an
	// expired or absent entry is ok=false with a nil error. Plain strings
	// keep this implementable outside the package (pkg/hub/state
	// satisfies it structurally without importing notify).
	LookupByThread(ctx context.Context, channel, threadTS string) (key string, ok bool, err error)
	// LookupAllByThread returns every live (unexpired) key mapped to the
	// (channel, thread_ts) thread, newest-first by updated_at (ties broken
	// lexicographically for determinism). Same TTL semantics as Lookup:
	// expired or absent entries are excluded and errors never carry the
	// webhook URL. Issue #593: a /plan thread accumulates a session key
	// plus issue:/pr: alias keys; target consumers (!solve/!fix/!create)
	// need the newest target-shaped key while LookupByThread deliberately
	// keeps preferring the session key for reply forwarding.
	LookupAllByThread(ctx context.Context, channel, threadTS string) (keys []string, err error)
	// Put upserts the reference for key, (re)starting its TTL, and records
	// createdBy as the entry's creator ("" = no creator: notifier-authored
	// roots and draft/task seam keys record ""; the slackbot listeners pass
	// the invoking Slack member ID so a later needs-attention / approved-not-
	// automergeable alert can @-mention the human whose conversation started
	// the thread, issue #786). A non-empty createdBy wins, but an empty one
	// never clobbers a previously stored non-empty creator (review on #791):
	// a fresh-root Put with "" — e.g. after a Lookup error left the notifier
	// unable to resolve the stored creator — must not discard the mention
	// target. Alias/mirror writers (mirrorIssueThread, aliasIssueThread)
	// propagate the source row's creator so the issue:/pr: keys inherit it
	// through the alias chain.
	Put(ctx context.Context, key, channel, threadTS, createdBy string) error
}

// maxThreadKeys bounds the in-memory store so a long-lived hub cannot leak
// keys (same pattern as the dedup map).
const maxThreadKeys = 4096

// memoryThreadStore is the per-replica fallback ThreadStore: an in-memory
// map with a TTL. Known limitation (documented for issue #505): without
// Postgres the mapping is per-replica and per-process — a replica change or
// hub restart may re-root a conversation with a fresh root message.
type memoryThreadStore struct {
	mu  sync.Mutex
	ttl time.Duration
	now func() time.Time
	m   map[string]memoryThread
}

type memoryThread struct {
	channel   string
	threadTS  string
	createdBy string
	at        time.Time
}

func newMemoryThreadStore(ttl time.Duration, now func() time.Time) *memoryThreadStore {
	return &memoryThreadStore{ttl: ttl, now: now, m: map[string]memoryThread{}}
}

// NewMemoryThreadStore returns a fresh in-memory per-replica ThreadStore.
// It is exported so sibling hub surfaces (e.g. the pkg/hub/slackbot inbound
// listener, issue #533) can share the exact same mapping instance with a
// Notifier when no Postgres-backed store is configured: /plan roots recorded
// by the listener must be visible to the notifier's thread correlation.
func NewMemoryThreadStore(ttl time.Duration) ThreadStore {
	if ttl <= 0 {
		ttl = DefaultThreadTTL
	}
	return newMemoryThreadStore(ttl, time.Now)
}

func (s *memoryThreadStore) Lookup(_ context.Context, key string) (string, string, string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[key]
	if !ok {
		return "", "", "", false, nil
	}
	if s.now().Sub(e.at) >= s.ttl {
		delete(s.m, key)
		return "", "", "", false, nil
	}
	return e.channel, e.threadTS, e.createdBy, true, nil
}

// LookupByThread implements the reverse lookup: scan the (small) map for
// the entry matching (channel, thread_ts) with the same TTL semantics as
// Lookup (expired entries are dropped and read as absent). When several keys
// map to the same thread — the issue:/pr: planner-thread aliases (#553)
// duplicate the session key's forward mapping by design — the least
// "#"-containing key wins, deterministically (lexicographic smallest within
// each class): "#" keys are notification roots that
// slackbot.forwardThreadReply silently drops, so a planner-thread reply must
// never resolve to one while a session key also maps to the thread.
func (s *memoryThreadStore) LookupByThread(_ context.Context, channel, threadTS string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var best string
	bestPref, found := 0, false
	for k, e := range s.m {
		if e.channel != channel || e.threadTS != threadTS {
			continue
		}
		if s.now().Sub(e.at) >= s.ttl {
			delete(s.m, k)
			continue
		}
		// Least "#"-containing key wins: pref 0 = session key (preferred),
		// 1 = "#" notification-root key.
		pref := 1
		if !strings.Contains(k, "#") {
			pref = 0
		}
		if !found || pref < bestPref || (pref == bestPref && k < best) {
			best, bestPref, found = k, pref, true
		}
	}
	if !found {
		return "", false, nil
	}
	return best, true, nil
}

// LookupAllByThread implements the issue #593 reverse lookup: every live key
// mapped to (channel, thread_ts), newest-first by entry time (ties broken by
// key for determinism). Expired entries are dropped on read, exactly like
// LookupByThread; a thread with no live keys yields an empty slice and a nil
// error.
func (s *memoryThreadStore) LookupAllByThread(_ context.Context, channel, threadTS string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	type live struct {
		key string
		at  time.Time
	}
	var found []live
	for k, e := range s.m {
		if e.channel != channel || e.threadTS != threadTS {
			continue
		}
		if s.now().Sub(e.at) >= s.ttl {
			delete(s.m, k)
			continue
		}
		found = append(found, live{key: k, at: e.at})
	}
	sort.Slice(found, func(i, j int) bool {
		if found[i].at.Equal(found[j].at) {
			return found[i].key < found[j].key
		}
		return found[i].at.After(found[j].at)
	})
	keys := make([]string, 0, len(found))
	for _, e := range found {
		keys = append(keys, e.key)
	}
	return keys, nil
}

func (s *memoryThreadStore) Put(_ context.Context, key, channel, threadTS, createdBy string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.m) > maxThreadKeys {
		now := s.now()
		for k, e := range s.m {
			if now.Sub(e.at) >= s.ttl {
				delete(s.m, k)
			}
		}
	}
	// Keep-old-on-empty (issue #786 follow-up, review on #791): an empty
	// incoming creator never clobbers a stored non-empty one — a fresh-root
	// Put after a Lookup error must not discard the mention target. Mirrors
	// the Postgres upsert's COALESCE(NULLIF(EXCLUDED.created_by, ''), ...)
	// so both stores stay in parity.
	if createdBy == "" {
		if e, ok := s.m[key]; ok && e.createdBy != "" {
			createdBy = e.createdBy
		}
	}
	s.m[key] = memoryThread{channel: channel, threadTS: threadTS, createdBy: createdBy, at: s.now()}
	return nil
}
