package hub

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// gatedSinceStore blocks the FIRST LoadBoardCacheSince caller inside the
// load until the test releases it, letting every later caller pass straight
// through. It deterministically reproduces the concurrent-caller
// interleaving of refreshUnclaimedRepos (per-sweep PollOnce + board_updated
// peer-sync catch-up): caller X computes an earlier mark and parks inside
// the store, caller Y computes a strictly later mark and completes, and the
// test then releases X so its earlier mark is stored last.
type gatedSinceStore struct {
	state.BoardCacheStore
	gate    chan struct{}
	entered chan struct{}
	release chan struct{}
}

func newGatedSinceStore(base state.BoardCacheStore) *gatedSinceStore {
	return &gatedSinceStore{
		BoardCacheStore: base,
		gate:            make(chan struct{}, 1),
		entered:         make(chan struct{}),
		release:         make(chan struct{}),
	}
}

func (s *gatedSinceStore) LoadBoardCacheSince(ctx context.Context, since time.Time) (*state.BoardCacheSnapshot, error) {
	select {
	case s.gate <- struct{}{}:
		// First caller: claim the gate, signal entry, and block until
		// released. Later callers find the gate taken and pass through.
		close(s.entered)
		<-s.release
	default:
	}
	return s.BoardCacheStore.LoadBoardCacheSince(ctx, since)
}

// TestRefreshUnclaimedReposWatermarkMonotonic guards the high-water mark
// against the concurrent-caller race: refreshUnclaimedRepos has two callers
// (the PollOnce sweep and the peer-sync catch-up loop), and if an out-of-
// order store leaves the caller with the EARLIER mark storing last, the
// watermark regresses — every later refresh then re-decodes the overlap
// window until the marks re-converge, and monotonicity-dependent callers
// break silently. The mark must only ever advance.
func TestRefreshUnclaimedReposWatermarkMonotonic(t *testing.T) {
	t.Parallel()
	store := newGatedSinceStore(state.NewMemoryBoardCacheStore())
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))
	ctx := context.Background()

	// Caller X enters the load first and parks inside the store; its mark
	// (captured before the store call) is strictly earlier than any mark
	// computed after this point.
	doneX := make(chan struct{})
	go func() {
		defer close(doneX)
		w.refreshUnclaimedRepos(ctx, nil)
	}()
	<-store.entered

	// Caller Y (peer-sync catch-up) computes its strictly later mark and
	// runs to completion while X is still inside the store.
	w.refreshUnclaimedRepos(ctx, nil)
	w.mu.Lock()
	afterY := w.boardWatermark
	w.mu.Unlock()
	if afterY.IsZero() {
		t.Fatal("watermark did not advance after the completed caller")
	}

	// Release X: its earlier mark must not regress the watermark.
	close(store.release)
	<-doneX
	w.mu.Lock()
	final := w.boardWatermark
	w.mu.Unlock()
	if final.Before(afterY) {
		t.Fatalf("watermark regressed: %v after the out-of-order store, want monotonic (>= %v)", final, afterY)
	}
}

// mustMarshalJSON is a test helper: marshals v or fails the test.
func mustMarshalJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

// TestApplyBoardSnapshotRepoRowStaleGuard pins the repo-row freshness
// guard (#441 review): the repos row is last-write-wins across replicas and
// carries no payload-level version, so applyBoardSnapshotLocked age-checks
// its store-assigned changed_at stamp against the replica's last local
// repo-row write (repoLocalAt). A row stamped at or before that write is
// older than the local state and must never overwrite the local tags,
// automerge policy, or ETags — even outside a sweep, where the peer-sync
// catch-up has no fetchTags/fetchPolicy repair path.
func TestApplyBoardSnapshotRepoRowStaleGuard(t *testing.T) {
	t.Parallel()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(state.NewMemoryBoardCacheStore()))
	ctx := context.Background()

	// Local state for o/r as if this replica fetched and wrote through it:
	// upsertRepoCache stamps repoLocalAt at "now".
	localPolicy := &AutomergePolicy{BlockedPaths: []string{"keep"}}
	w.mu.Lock()
	w.tagsData["o/r"] = []BoardRelease{{Tag: "v9.9.9"}}
	w.policyData["o/r"] = localPolicy
	w.etags["tags:o/r"] = `W/"local-tags"`
	w.etags["policy:o/r"] = `W/"local-policy"`
	w.mu.Unlock()
	w.upsertRepoCache(ctx, "o/r")

	w.mu.Lock()
	local := w.repoLocalAt["o/r"]
	w.mu.Unlock()
	if local.IsZero() {
		t.Fatal("upsertRepoCache did not stamp repoLocalAt")
	}

	// A peer's row stamped BEFORE the local write (an out-of-order upsert or
	// a lagging fetch) must be skipped wholesale.
	staleTags := mustMarshalJSON(t, []BoardRelease{{Tag: "v1.0.0"}})
	stalePolicy := mustMarshalJSON(t, &AutomergePolicy{})
	stale := &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:            "o/r",
		Forge:           boardCacheForge,
		ETags:           map[string]string{"tags": `W/"stale-tags"`, "policy": `W/"stale-policy"`},
		Tags:            staleTags,
		AutomergePolicy: stalePolicy,
		ChangedAt:       local.Add(-time.Hour),
	}}}
	if w.applyBoardSnapshotLocked(stale, nil) {
		t.Error("stale repo row reported a change; it must be skipped")
	}
	w.mu.Lock()
	if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v9.9.9" {
		t.Errorf("stale row overwrote local tags: %+v, want v9.9.9", got)
	}
	if p := w.policyData["o/r"]; p == nil || len(p.BlockedPaths) != 1 || p.BlockedPaths[0] != "keep" {
		t.Errorf("stale row overwrote local policy: %+v", p)
	}
	if w.etags["tags:o/r"] != `W/"local-tags"` || w.etags["policy:o/r"] != `W/"local-policy"` {
		t.Errorf("stale row overwrote local ETags: tags=%q policy=%q", w.etags["tags:o/r"], w.etags["policy:o/r"])
	}
	w.mu.Unlock()

	// The guard is scoped to the repo row only: issue records for the same
	// repo still flow through with their own stale-record guards.
	issueSnap := &state.BoardCacheSnapshot{Issues: []state.IssueCacheRecord{{
		Repo: "o/r", Forge: boardCacheForge, Number: 1,
		Data: mustMarshalJSON(t, &IssueInfo{Number: 1, State: "open"}),
	}}}
	if !w.applyBoardSnapshotLocked(issueSnap, nil) {
		t.Error("issue record must apply despite the stale repo row guard")
	}
	w.mu.Lock()
	if w.issueData["o/r#1"] == nil {
		t.Error("issue record not applied")
	}
	w.mu.Unlock()

	// A row stamped AFTER the local write applies normally.
	fresh := &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:            "o/r",
		Forge:           boardCacheForge,
		ETags:           map[string]string{"tags": `W/"fresh-tags"`},
		Tags:            staleTags,
		AutomergePolicy: stalePolicy,
		ChangedAt:       local.Add(time.Minute),
	}}}
	if !w.applyBoardSnapshotLocked(fresh, nil) {
		t.Error("fresh repo row must apply and report the payload change")
	}
	w.mu.Lock()
	if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v1.0.0" {
		t.Errorf("fresh row not applied: %+v", got)
	}
	if w.etags["tags:o/r"] != `W/"fresh-tags"` {
		t.Errorf("fresh ETag not applied: %q", w.etags["tags:o/r"])
	}
	w.mu.Unlock()

	// A row with an unknown (zero) changed_at always applies: never
	// upserted through the store, there is no stamp to age-check.
	zero := &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:  "o/r",
		Forge: boardCacheForge,
		Tags:  mustMarshalJSON(t, []BoardRelease{{Tag: "v0.0.1"}}),
	}}}
	if !w.applyBoardSnapshotLocked(zero, nil) {
		t.Error("zero-changed_at repo row must apply (no stamp to age-check)")
	}

	// A repo this replica never fetched/wrote locally (repoLocalAt zero):
	// even an old-stamped row applies — the store row is the only source.
	unfetched := &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:      "o/other",
		Forge:     boardCacheForge,
		Tags:      mustMarshalJSON(t, []BoardRelease{{Tag: "v2.0.0"}}),
		ChangedAt: local.Add(-24 * time.Hour),
	}}}
	if !w.applyBoardSnapshotLocked(unfetched, nil) {
		t.Error("repo row for a never-locally-fetched repo must apply")
	}
	w.mu.Lock()
	if got := w.tagsData["o/other"]; len(got) != 1 || got[0].Tag != "v2.0.0" {
		t.Errorf("never-fetched repo row not applied: %+v", got)
	}
	w.mu.Unlock()
}

// TestApplyBoardSnapshotRepoAppliedHighWaterMark pins the applied-row
// high-water-mark guard (#441 review follow-up): repoLocalAt only covers
// this replica's own write-throughs, so concurrent refreshers (PollOnce and
// the peer-sync catch-up) loading v1/v2 of the same repo row outside w.mu
// could apply them out of order and regress tags/policy/ETags to v1. Each
// applied stamped store row must advance repoAppliedAt, and a row not
// strictly newer than that mark must be skipped.
func TestApplyBoardSnapshotRepoAppliedHighWaterMark(t *testing.T) {
	t.Parallel()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(state.NewMemoryBoardCacheStore()))
	base := time.Now()

	repoSnap := func(tag, etag string, changedAt time.Time) *state.BoardCacheSnapshot {
		return &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
			Repo:      "o/r",
			Forge:     boardCacheForge,
			ETags:     map[string]string{"tags": etag},
			Tags:      mustMarshalJSON(t, []BoardRelease{{Tag: tag}}),
			ChangedAt: changedAt,
		}}}
	}

	// v2 applies first (the newer store commit wins the apply race).
	v2At := base
	v1At := base.Add(-time.Minute)
	if !w.applyBoardSnapshotLocked(repoSnap("v2.0.0", `W/"v2"`, v2At), nil) {
		t.Fatal("v2 repo row must apply")
	}
	w.mu.Lock()
	if got := w.repoAppliedAt["o/r"]; !got.Equal(v2At) {
		t.Fatalf("repoAppliedAt = %v, want %v", got, v2At)
	}
	w.mu.Unlock()

	// The out-of-order v1 apply (an older row loaded before v2 committed,
	// applied after) must be skipped: no tag/policy/ETag regression and no
	// reported change.
	if w.applyBoardSnapshotLocked(repoSnap("v1.0.0", `W/"v1"`, v1At), nil) {
		t.Error("out-of-order v1 repo row reported a change; it must be skipped")
	}
	w.mu.Lock()
	if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v2.0.0" {
		t.Errorf("out-of-order v1 row regressed tags: %+v, want v2.0.0", got)
	}
	if w.etags["tags:o/r"] != `W/"v2"` {
		t.Errorf("out-of-order v1 row regressed ETag: %q", w.etags["tags:o/r"])
	}
	w.mu.Unlock()

	// A re-read of the SAME row (the overlap-window idempotent re-load) is
	// skipped too: it is not strictly newer than the mark.
	if w.applyBoardSnapshotLocked(repoSnap("v2.0.0", `W/"v2"`, v2At), nil) {
		t.Error("duplicate re-read of the same repo row must be skipped")
	}

	// A strictly newer row still applies and advances the mark.
	if !w.applyBoardSnapshotLocked(repoSnap("v3.0.0", `W/"v3"`, v2At.Add(time.Minute)), nil) {
		t.Fatal("newer repo row must apply")
	}
	w.mu.Lock()
	if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v3.0.0" {
		t.Errorf("newer row not applied: %+v", got)
	}
	if got := w.repoAppliedAt["o/r"]; got != v2At.Add(time.Minute) {
		t.Errorf("repoAppliedAt = %v, want %v", got, v2At.Add(time.Minute))
	}
	w.mu.Unlock()

	// An unstamped (zero changed_at) row always applies and never moves the
	// mark: without a store stamp there is no ordering claim.
	if !w.applyBoardSnapshotLocked(repoSnap("v0.0.1", "", time.Time{}), nil) {
		t.Fatal("zero-changed_at repo row must apply (no stamp to age-check)")
	}
	w.mu.Lock()
	if got := w.repoAppliedAt["o/r"]; got != v2At.Add(time.Minute) {
		t.Errorf("unstamped row moved repoAppliedAt: %v, want %v", got, v2At.Add(time.Minute))
	}
	w.mu.Unlock()

	// The mark is per-repo: a newer row for another repo does not block a
	// first-applied (older but still newest) row for this one.
	if !w.applyBoardSnapshotLocked(&state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:      "o/s",
		Forge:     boardCacheForge,
		Tags:      mustMarshalJSON(t, []BoardRelease{{Tag: "v1.5.0"}}),
		ChangedAt: v1At,
	}}}, nil) {
		t.Fatal("first row for a fresh repo must apply")
	}
}
