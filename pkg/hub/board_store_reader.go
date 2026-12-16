package hub

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// ---------- Store-backed GET /api/board read path (--role=web, issue #520) ----------
//
// Stateless web replicas keep NO board RAM mirror: GET /api/board builds
// cards directly from the shared BoardCacheStore (Postgres) snapshot,
// stitched with local session metas. Loads are coalesced singleflight-style
// and the decoded view is cached only for a short TTL — a persistent
// per-replica mirror (the waffling root cause this role split removes) is
// deliberately never kept.

// defaultBoardStoreReadTTL bounds how long one decoded store snapshot backs
// GET /api/board before the next request reloads it. It exists only to
// coalesce request bursts (SSE re-renders, dashboards) onto one store load;
// staleness within the window is acceptable for a read-only board view.
const defaultBoardStoreReadTTL = 2 * time.Second

// boardStoreReader is the stateless, store-backed board read path: it loads
// BoardCacheStore snapshots on demand and applies them to throwaway,
// fetcher-less TaskWatcher views so the existing card pipeline
// (buildCards + applyCache + tag/release exposure) is reused verbatim.
type boardStoreReader struct {
	store state.BoardCacheStore
	ttl   time.Duration

	mu       sync.Mutex
	cached   *TaskWatcher
	cachedAt time.Time
	// inflight, when non-nil, is the channel a concurrent identical load
	// parks on instead of stampeding the store (singleflight coalescing).
	inflight chan struct{}
}

// newBoardStoreReader builds a reader over the shared board cache store.
func newBoardStoreReader(store state.BoardCacheStore) *boardStoreReader {
	return &boardStoreReader{store: store, ttl: defaultBoardStoreReadTTL}
}

// View returns a read-only task view hydrated from the shared board cache
// store. The first caller (or any caller past the short TTL) loads the store
// snapshot; callers arriving while that load is in flight wait for it
// instead of issuing a second store load. The returned watcher has no
// fetcher and is never started: callers read cards from it via BoardCards /
// LatestTags / TagsByRepo. No persistent mirror is kept — the cached view is
// replaced wholesale on every reload.
func (r *boardStoreReader) View(ctx context.Context) (*TaskWatcher, error) {
	for {
		r.mu.Lock()
		if r.cached != nil && time.Since(r.cachedAt) < r.ttl {
			view := r.cached
			r.mu.Unlock()
			return view, nil
		}
		if r.inflight != nil {
			// Another goroutine is loading: wait for it, then re-check the
			// cache (a successful load populated r.cached; a failed one lets
			// this caller retry the store).
			ch := r.inflight
			r.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ch:
			}
			continue
		}
		ch := make(chan struct{})
		r.inflight = ch
		r.mu.Unlock()

		snap, err := r.store.LoadBoardCache(ctx)
		var view *TaskWatcher
		if err == nil {
			view = boardViewFromSnapshot(snap)
		}

		r.mu.Lock()
		r.inflight = nil
		if err == nil {
			r.cached = view
			r.cachedAt = time.Now()
		}
		r.mu.Unlock()
		close(ch)

		if err != nil {
			return nil, err
		}
		return view, nil
	}
}

// boardViewFromSnapshot applies a store snapshot to a throwaway, fetcher-less
// TaskWatcher (nil hub, nil fetcher, never started) so the board card
// pipeline can reuse the watcher's applyBoardSnapshotLocked decode and the
// BoardCards/LatestTags/TagsByRepo exposure verbatim. The watcher is
// read-only: it is discarded after the view is built and never polled, so
// no write-through, invalidation flush, or broadcast can fire from it.
func boardViewFromSnapshot(snap *state.BoardCacheSnapshot) *TaskWatcher {
	w := NewTaskWatcher(nil, nil, 0)
	w.mu.Lock()
	w.applyBoardSnapshotLocked(snap, nil)
	hydrateOpenIssuesFromSnapshotLocked(w, snap)
	w.mu.Unlock()
	return w
}

// hydrateOpenIssuesFromSnapshotLocked repopulates w.openIssuesData from the
// snapshot's issue rows: the board cache deliberately persists no per-repo
// open-issue list (the repos row carries no payload column for it, so no
// open_issues ETag is stored either), and boardViews synthesizes zero-session
// backlog cards exclusively from openIssuesData. Without this hydration an
// open issue with no session silently vanishes from every store-backed board
// view (role=web replicas), while role=all keeps it via the live poller.
//
// The reconstruction is approximate by design: an issue-cache row is open iff
// its cached payload says so, so the synthesized list contains every open
// issue ever cached — not an authoritative live open-issue set. That is
// strictly better than an empty list for the only consumer that matters here
// (backlog card synthesis; applyBlockedBy fails open on an empty list
// anyway), and issues that have a session card are suppressed as duplicates
// by boardViews. Only open-state rows are hydrated, so closed issues never
// resurrect as backlog cards. The resulting map is read-only: the view is
// never polled or written through, and the live poller on the ingestor owns
// the authoritative list for its own board.
func hydrateOpenIssuesFromSnapshotLocked(w *TaskWatcher, snap *state.BoardCacheSnapshot) {
	seen := make(map[string]map[int]bool)
	for repo, issues := range w.openIssuesData {
		set := make(map[int]bool, len(issues))
		for _, iss := range issues {
			set[iss.Number] = true
		}
		seen[repo] = set
	}
	for _, rec := range snap.Issues {
		if !forgeIsGitHub(rec.Forge) {
			continue
		}
		var info IssueInfo
		if len(rec.Data) > 0 {
			if json.Unmarshal(rec.Data, &info) != nil {
				continue // undecodable payload: no basis for a backlog card
			}
		}
		if info.Number == 0 {
			info.Number = rec.Number
		}
		if info.Number <= 0 {
			continue
		}
		if info.State == "" {
			info.State = rec.State
		}
		if info.State != "open" {
			continue // closed rows never belong on the open-issue list
		}
		if info.Title == "" {
			info.Title = rec.Title
		}
		if seen[rec.Repo] == nil {
			seen[rec.Repo] = map[int]bool{}
		}
		if seen[rec.Repo][info.Number] {
			continue
		}
		seen[rec.Repo][info.Number] = true
		iss := info
		w.openIssuesData[rec.Repo] = append(w.openIssuesData[rec.Repo], iss)
	}
}
