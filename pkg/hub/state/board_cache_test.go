package state

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

func sampleRepoRecord() RepoCacheRecord {
	return RepoCacheRecord{
		Repo:          "o/r",
		Forge:         "github",
		ETags:         map[string]string{"tags": "etag-1"},
		Tags:          []byte(`[{"tag":"v1.0.0"}]`),
		NotFoundUntil: time.Now().Add(time.Minute),
		LastPolledAt:  time.Now().UTC().Truncate(time.Second),
	}
}

func TestMemoryBoardCacheStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	repo := sampleRepoRecord()
	issue := IssueCacheRecord{Repo: "o/r", Number: 7, State: "open", Title: "t", ETag: "ie", Data: []byte(`{"number":7}`), FetchedAt: time.Now()}
	pr := PRCacheRecord{Repo: "o/r", Number: 9, State: "closed", Merged: true, HeadSHA: "h1", MergeCommitSHA: "m1", ReleaseTag: "v1.0.0", ReleaseResolved: true, ETags: map[string]string{"pr": "pe"}, Data: []byte(`{"pull":{}}`), FetchedAt: time.Now()}
	if err := store.UpsertRepo(ctx, repo); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertIssue(ctx, issue); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPR(ctx, pr); err != nil {
		t.Fatal(err)
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 1 || len(snap.Issues) != 1 || len(snap.PRs) != 1 {
		t.Fatalf("snapshot = repos %d issues %d prs %d, want 1/1/1", len(snap.Repos), len(snap.Issues), len(snap.PRs))
	}
	gotRepo := snap.Repos[0]
	if gotRepo.Repo != repo.Repo || gotRepo.Forge != repo.Forge || gotRepo.ETags["tags"] != "etag-1" || string(gotRepo.Tags) != string(repo.Tags) {
		t.Fatalf("repo record round-trip mismatch: %+v", gotRepo)
	}
	if !gotRepo.NotFoundUntil.Equal(repo.NotFoundUntil) {
		t.Fatalf("NotFoundUntil = %v, want %v", gotRepo.NotFoundUntil, repo.NotFoundUntil)
	}
	if gotIssue := snap.Issues[0]; gotIssue.Number != 7 || gotIssue.ETag != "ie" || string(gotIssue.Data) != string(issue.Data) {
		t.Fatalf("issue record round-trip mismatch: %+v", gotIssue)
	}
	if gotPR := snap.PRs[0]; !gotPR.Merged || gotPR.MergeCommitSHA != "m1" || gotPR.ReleaseTag != "v1.0.0" || !gotPR.ReleaseResolved || gotPR.ETags["pr"] != "pe" {
		t.Fatalf("PR record round-trip mismatch: %+v", gotPR)
	}
}

func TestMemoryBoardCacheStoreLastWriteWins(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	base := sampleRepoRecord()
	base.ETags["tags"] = "etag-1"
	if err := store.UpsertRepo(ctx, base); err != nil {
		t.Fatal(err)
	}
	base.ETags["tags"] = "etag-2"
	base.LastPolledAt = base.LastPolledAt.Add(time.Hour)
	if err := store.UpsertRepo(ctx, base); err != nil {
		t.Fatal(err)
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 1 || snap.Repos[0].ETags["tags"] != "etag-2" {
		t.Fatalf("last write lost: %+v", snap.Repos)
	}
}

// TestMemoryBoardCacheStoreETagsMergePreserved pins the in-memory mirror of
// the Postgres ETag-preserving merge (#444): an upsert that carries no
// ETags (a webhook write-through from a replica that never polled the repo)
// must never erase ETags another writer persisted, and an incoming ETag for
// a kind both writers hold wins.
func TestMemoryBoardCacheStoreETagsMergePreserved(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()

	// Repo: a poller persists tags+policy ETags; an ETag-less write-through
	// lands; then a partial write-through (fresh tags, no policy).
	if err := store.UpsertRepo(ctx, RepoCacheRecord{Repo: "o/r", ETags: map[string]string{"tags": `W/"t1"`, "policy": `W/"p1"`}}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRepo(ctx, RepoCacheRecord{Repo: "o/r", ETags: map[string]string{}}); err != nil {
		t.Fatal(err)
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := snap.Repos[0].ETags; got["tags"] != `W/"t1"` || got["policy"] != `W/"p1"` {
		t.Fatalf("ETag-less repo upsert erased persisted ETags: %v", got)
	}
	if err := store.UpsertRepo(ctx, RepoCacheRecord{Repo: "o/r", ETags: map[string]string{"tags": `W/"t2"`}}); err != nil {
		t.Fatal(err)
	}
	snap, _ = store.LoadBoardCache(ctx)
	if got := snap.Repos[0].ETags; got["tags"] != `W/"t2"` || got["policy"] != `W/"p1"` {
		t.Fatalf("partial repo upsert: incoming kind must win, untouched kinds survive: %v", got)
	}

	// PR: same kind-level merge across all five watcher etag kinds.
	if err := store.UpsertPR(ctx, PRCacheRecord{Repo: "o/r", Number: 9, ETags: map[string]string{
		"pr": "a", "files": "b", "pr-reviews": "c", "checks": "d", "runs": "e",
	}}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPR(ctx, PRCacheRecord{Repo: "o/r", Number: 9}); err != nil {
		t.Fatal(err)
	}
	snap, _ = store.LoadBoardCache(ctx)
	want := map[string]string{"pr": "a", "files": "b", "pr-reviews": "c", "checks": "d", "runs": "e"}
	for kind, v := range want {
		if snap.PRs[0].ETags[kind] != v {
			t.Fatalf("ETag-less PR upsert lost kind %q: %v", kind, snap.PRs[0].ETags)
		}
	}
	if err := store.UpsertPR(ctx, PRCacheRecord{Repo: "o/r", Number: 9, ETags: map[string]string{"pr": "z"}}); err != nil {
		t.Fatal(err)
	}
	snap, _ = store.LoadBoardCache(ctx)
	want["pr"] = "z"
	for kind, v := range want {
		if snap.PRs[0].ETags[kind] != v {
			t.Fatalf("partial PR upsert: %s = %q, want %q", kind, snap.PRs[0].ETags[kind], v)
		}
	}

	// Issue: an incoming empty ETag keeps the stored one; non-empty wins.
	if err := store.UpsertIssue(ctx, IssueCacheRecord{Repo: "o/r", Number: 7, ETag: `W/"i1"`}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertIssue(ctx, IssueCacheRecord{Repo: "o/r", Number: 7}); err != nil {
		t.Fatal(err)
	}
	snap, _ = store.LoadBoardCache(ctx)
	if snap.Issues[0].ETag != `W/"i1"` {
		t.Fatalf("ETag-less issue upsert erased the stored ETag: %q", snap.Issues[0].ETag)
	}
	if err := store.UpsertIssue(ctx, IssueCacheRecord{Repo: "o/r", Number: 7, ETag: `W/"i2"`}); err != nil {
		t.Fatal(err)
	}
	snap, _ = store.LoadBoardCache(ctx)
	if snap.Issues[0].ETag != `W/"i2"` {
		t.Fatalf("incoming issue ETag must win: %q", snap.Issues[0].ETag)
	}
}

// TestMemoryBoardCacheStoreCopyOnReturn verifies the copy-on-return
// discipline: mutating a returned snapshot (or the record passed to an
// upsert afterwards) must not corrupt the store.
func TestMemoryBoardCacheStoreCopyOnReturn(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	rec := sampleRepoRecord()
	if err := store.UpsertRepo(ctx, rec); err != nil {
		t.Fatal(err)
	}
	// Mutate the input record after upsert: the stored copy must be immune.
	rec.ETags["tags"] = "tampered"
	rec.Tags[0] = 'X'
	// Mutate the returned snapshot: the next load must be unaffected.
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snap.Repos[0].ETags["tags"] = "tampered"
	snap.Repos[0].Tags = nil
	snap2, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := snap2.Repos[0]
	if got.ETags["tags"] != "etag-1" || string(got.Tags) != string(sampleRepoRecord().Tags) {
		t.Fatalf("store corrupted by caller mutation: %+v", got)
	}
}

// TestMemoryBoardCacheStoreZeroValue verifies the zero value is usable and
// the store is safe for concurrent upserts/loads (run under -race).
func TestMemoryBoardCacheStoreZeroValue(t *testing.T) {
	ctx := context.Background()
	var store MemoryBoardCacheStore
	snap, err := store.LoadBoardCache(ctx)
	if err != nil || snap == nil {
		t.Fatalf("zero-value LoadBoardCache = (%v, %v), want empty snapshot, nil", snap, err)
	}
	if len(snap.Repos)+len(snap.Issues)+len(snap.PRs) != 0 {
		t.Fatalf("zero-value snapshot not empty: %+v", snap)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_ = store.UpsertRepo(ctx, RepoCacheRecord{Repo: "o/r", ETags: map[string]string{"tags": "e"}})
			_ = store.UpsertIssue(ctx, IssueCacheRecord{Repo: "o/r", Number: i, Data: []byte("d")})
			_ = store.UpsertPR(ctx, PRCacheRecord{Repo: "o/r", Number: i, Data: []byte("d")})
			if _, err := store.LoadBoardCache(ctx); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	snap, err = store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Issues) != 8 || len(snap.PRs) != 8 {
		t.Fatalf("concurrent upserts lost: issues %d prs %d, want 8/8", len(snap.Issues), len(snap.PRs))
	}
}

// ---------- Work claiming (RegisterRepos / ClaimDueRepo) ----------

func TestMemoryBoardCacheStoreSetClock(t *testing.T) {
	ctx := context.Background()
	fake := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	store := NewMemoryBoardCacheStore()
	// Default (no clock set): registration timestamps come from the real
	// clock and are approximately now.
	pre := time.Now().Add(-time.Minute)
	if err := store.RegisterRepos(ctx, []string{"o/real"}); err != nil {
		t.Fatal(err)
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 1 || !snap.Repos[0].RegisteredAt.After(pre) {
		t.Fatalf("default clock: RegisteredAt = %v, want approximately time.Now", snap.Repos[0].RegisteredAt)
	}

	// With a clock installed: RegisterRepos and the changedAt stamps use it.
	store.SetClock(func() time.Time { return fake })
	if err := store.RegisterRepos(ctx, []string{"o/fake"}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRepo(ctx, RepoCacheRecord{Repo: "o/fake"}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertIssue(ctx, IssueCacheRecord{Repo: "o/fake", Number: 1}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPR(ctx, PRCacheRecord{Repo: "o/fake", Number: 2}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdatePR(ctx, "o/fake", 2, func(existing *PRCacheRecord) PRCacheRecord {
		if existing == nil {
			t.Fatal("UpdatePR: expected the upserted row")
		}
		return PRCacheRecord{Repo: "o/fake", Number: 2}
	}); err != nil {
		t.Fatal(err)
	}
	snap, err = store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 2 {
		t.Fatalf("snapshot repos = %d, want 2", len(snap.Repos))
	}
	for _, rec := range snap.Repos {
		if rec.Repo != "o/fake" {
			continue
		}
		if !rec.RegisteredAt.Equal(fake) || !rec.ChangedAt.Equal(fake) {
			t.Fatalf("injected clock: RegisteredAt = %v, ChangedAt = %v, want both %v", rec.RegisteredAt, rec.ChangedAt, fake)
		}
	}
	for _, rec := range snap.Issues {
		if !rec.FetchedAt.IsZero() {
			// Sanity: the store must not have rewritten the payload timestamps.
			t.Fatalf("issue payload mutated: %+v", rec)
		}
	}
	if len(snap.PRs) != 1 || len(snap.Issues) != 1 {
		t.Fatalf("snapshot = prs %d issues %d, want 1/1", len(snap.PRs), len(snap.Issues))
	}

	// Nil clock restores the real-clock default.
	store.SetClock(nil)
	pre = time.Now().Add(-time.Minute)
	if err := store.RegisterRepos(ctx, []string{"o/again"}); err != nil {
		t.Fatal(err)
	}
	snap, err = store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range snap.Repos {
		if rec.Repo == "o/again" && !rec.RegisteredAt.After(pre) {
			t.Fatalf("nil clock: RegisteredAt = %v, want approximately time.Now", rec.RegisteredAt)
		}
	}
}

func TestMemoryBoardCacheRegisterReposIdempotent(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	if err := store.RegisterRepos(ctx, []string{"o/a", "o/b", " o/c ", ""}); err != nil {
		t.Fatal(err)
	}
	// Second registration refreshes the liveness signal but must not clobber
	// the claim schedule: existing rows keep their schedule and payloads (the
	// Postgres ON CONFLICT DO UPDATE SET registered_at = now() equivalent).
	if err := store.RegisterRepos(ctx, []string{"o/a", "o/b", "o/c"}); err != nil {
		t.Fatal(err)
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]RepoCacheRecord{}
	for _, rec := range snap.Repos {
		got[rec.Repo] = rec
	}
	if len(got) != 3 {
		t.Fatalf("registered repos = %d (%v), want 3 (blank skipped, deduped)", len(got), got)
	}
	for repo, rec := range got {
		if rec.NextPollAt.IsZero() {
			t.Errorf("repo %s: NextPollAt = zero, want now (immediately claimable)", repo)
		}
		if !rec.LastPolledAt.IsZero() {
			t.Errorf("repo %s: LastPolledAt = %v, want zero", repo, rec.LastPolledAt)
		}
	}
}

func TestMemoryBoardCacheClaimOrder(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	// Seed rows with explicit, distinct schedules via UpsertRepo (a new row
	// takes the incoming schedule). "z" and "a" tie on NextPollAt to pin the
	// deterministic name tie-break.
	for _, rec := range []RepoCacheRecord{
		{Repo: "o/b", NextPollAt: base.Add(2 * time.Hour)},
		{Repo: "o/z", NextPollAt: base.Add(time.Hour)},
		{Repo: "o/a", NextPollAt: base.Add(time.Hour)},
		{Repo: "o/late", NextPollAt: base.Add(3 * time.Hour)},
	} {
		if err := store.UpsertRepo(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	// "o/late" is not due yet at base+90m; "o/z"/"o/a" tie at base+1h, so
	// the name tie-break must pick "o/a" first. Advance "now" across the
	// seeded schedules as claims consume them.
	type wantClaim struct {
		now  time.Time
		repo string
	}
	for i, w := range []wantClaim{
		{base.Add(90 * time.Minute), "o/a"}, // tie at base+1h broken by name
		{base.Add(2 * time.Hour), "o/z"},    // earliest remaining due row
		{base.Add(2 * time.Hour), "o/b"},    // due exactly at base+2h
	} {
		repo, ok, err := store.ClaimDueRepo(ctx, w.now, 2*time.Hour)
		if err != nil || !ok {
			t.Fatalf("claim #%d = (%q, %v, %v), want (%q, true, nil)", i+1, repo, ok, err, w.repo)
		}
		if repo != w.repo {
			t.Fatalf("claim #%d = %q, want %q", i+1, repo, w.repo)
		}
	}
	// After the three claims (2h interval) the scheduled rows sit at
	// base+3h30m / base+4h, so nothing is due at base+3h-1m; o/late
	// (base+3h) is the earliest due row at base+3h.
	if _, ok, err := store.ClaimDueRepo(ctx, base.Add(3*time.Hour-time.Minute), 2*time.Hour); ok || err != nil {
		t.Fatalf("claim = (%v, %v), want (false, nil): nothing due", ok, err)
	}
	if repo, ok, err := store.ClaimDueRepo(ctx, base.Add(3*time.Hour), 2*time.Hour); !ok || err != nil || repo != "o/late" {
		t.Fatalf("claim at base+3h = (%q, %v, %v), want (o/late, true, nil)", repo, ok, err)
	}
}

func TestMemoryBoardCacheClaimSkipsRateLimited(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	if err := store.UpsertRepo(ctx, RepoCacheRecord{
		Repo: "o/limited", NextPollAt: base, RateLimitedUntil: base.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRepo(ctx, RepoCacheRecord{Repo: "o/ok", NextPollAt: base}); err != nil {
		t.Fatal(err)
	}
	// While rate-limited, only the un-limited repo is claimable.
	if repo, ok, err := store.ClaimDueRepo(ctx, base, time.Minute); !ok || err != nil || repo != "o/ok" {
		t.Fatalf("claim = (%q, %v, %v), want (o/ok, true, nil)", repo, ok, err)
	}
	if _, ok, err := store.ClaimDueRepo(ctx, base, time.Minute); ok || err != nil {
		t.Fatalf("claim while o/limited is rate-limited = (%v, %v), want (false, nil)", ok, err)
	}
	// Once the deadline passes the repo becomes claimable again.
	if repo, ok, err := store.ClaimDueRepo(ctx, base.Add(time.Hour), time.Minute); !ok || err != nil || repo != "o/limited" {
		t.Fatalf("claim after rate-limit expiry = (%q, %v, %v), want (o/limited, true, nil)", repo, ok, err)
	}
}

// TestMemoryBoardCacheExtendRepoRateLimitMonotonic verifies the memory
// store's deadline semantics: ExtendRepoRateLimit only ever raises the
// deadline (a stale/zero value cannot lower it), and a routine write-through
// upsert never clears an existing deadline (a non-rate-limited replica sends
// a zero RateLimitedUntil and must not clobber a peer's active backoff).
func TestMemoryBoardCacheExtendRepoRateLimitMonotonic(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	if err := store.RegisterRepos(ctx, []string{"o/r"}); err != nil {
		t.Fatal(err)
	}
	deadline := base.Add(time.Hour)
	if err := store.ExtendRepoRateLimit(ctx, "o/r", deadline); err != nil {
		t.Fatal(err)
	}
	// A stale (older) or zero deadline cannot lower the stored value.
	if err := store.ExtendRepoRateLimit(ctx, "o/r", base.Add(30*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := store.ExtendRepoRateLimit(ctx, "o/r", time.Time{}); err != nil {
		t.Fatal(err)
	}
	// A routine write-through upsert (zero RateLimitedUntil, as sent by a
	// non-rate-limited replica) keeps the existing deadline.
	if err := store.UpsertRepo(ctx, RepoCacheRecord{Repo: "o/r", ETags: map[string]string{"tags": "e1"}}); err != nil {
		t.Fatal(err)
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 1 || !snap.Repos[0].RateLimitedUntil.Equal(deadline) {
		t.Fatalf("deadline = %+v, want %v (monotonic, never cleared by upsert)", snap.Repos, deadline)
	}
	// A later deadline still extends.
	later := base.Add(2 * time.Hour)
	if err := store.ExtendRepoRateLimit(ctx, "o/r", later); err != nil {
		t.Fatal(err)
	}
	snap, err = store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 1 || !snap.Repos[0].RateLimitedUntil.Equal(later) {
		t.Fatalf("deadline = %+v, want %v (extended)", snap.Repos, later)
	}
	// Extending an unknown repo creates a guarded row (claim skips it).
	if err := store.ExtendRepoRateLimit(ctx, "o/new", deadline); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := store.ClaimDueRepo(ctx, base, time.Minute); ok || err != nil {
		t.Fatalf("claim with only a rate-limited row = (%v, %v), want (false, nil)", ok, err)
	}
}

// TestMemoryBoardCacheExtendRepoRateLimitsBatched verifies the batched form
// carries the same semantics as the single-repo one for every repo: monotonic
// (a stale deadline cannot lower a stored one), blank keys skipped, duplicates
// harmless, and unknown repos created as guarded rows (claim skips them).
func TestMemoryBoardCacheExtendRepoRateLimitsBatched(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	deadline := base.Add(time.Hour)
	if err := store.ExtendRepoRateLimits(ctx, []string{"o/a", "", "o/b", "o/a"}, deadline); err != nil {
		t.Fatal(err)
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 2 {
		t.Fatalf("repos = %+v, want exactly o/a and o/b (blank/duplicate keys skipped)", snap.Repos)
	}
	for _, rec := range snap.Repos {
		if !rec.RateLimitedUntil.Equal(deadline) {
			t.Fatalf("%s deadline = %v, want %v", rec.Repo, rec.RateLimitedUntil, deadline)
		}
	}
	// Every extended repo is guarded: claim skips all of them.
	if _, ok, err := store.ClaimDueRepo(ctx, base, time.Minute); ok || err != nil {
		t.Fatalf("claim with only rate-limited rows = (%v, %v), want (false, nil)", ok, err)
	}
	// A stale (older) or zero deadline cannot lower the stored values.
	if err := store.ExtendRepoRateLimits(ctx, []string{"o/a", "o/b"}, base.Add(30*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := store.ExtendRepoRateLimits(ctx, []string{"o/a", "o/b"}, time.Time{}); err != nil {
		t.Fatal(err)
	}
	// A later deadline still extends every repo in the batch.
	later := base.Add(2 * time.Hour)
	if err := store.ExtendRepoRateLimits(ctx, []string{"o/a", "o/b"}, later); err != nil {
		t.Fatal(err)
	}
	snap, err = store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range snap.Repos {
		if !rec.RateLimitedUntil.Equal(later) {
			t.Fatalf("%s deadline = %v, want %v (batched extension)", rec.Repo, rec.RateLimitedUntil, later)
		}
	}
	// Empty and all-blank batches are no-ops.
	if err := store.ExtendRepoRateLimits(ctx, nil, later); err != nil {
		t.Fatal(err)
	}
	if err := store.ExtendRepoRateLimits(ctx, []string{""}, later); err != nil {
		t.Fatal(err)
	}
	snap, err = store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 2 {
		t.Fatalf("repos = %+v, want the degenerate batches to change nothing", snap.Repos)
	}
}

func TestMemoryBoardCacheClaimEmptyAndAdvance(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	// Empty store: nothing due, nil error.
	if repo, ok, err := store.ClaimDueRepo(ctx, time.Now(), time.Minute); ok || err != nil || repo != "" {
		t.Fatalf("empty-store claim = (%q, %v, %v), want (\"\", false, nil)", repo, ok, err)
	}
	base := time.Now()
	if err := store.RegisterRepos(ctx, []string{"o/r"}); err != nil {
		t.Fatal(err)
	}
	// Registered a moment ago: not due relative to a past "now".
	if _, ok, err := store.ClaimDueRepo(ctx, base.Add(-time.Hour), time.Minute); ok || err != nil {
		t.Fatalf("pre-registration-time claim = (%v, %v), want (false, nil)", ok, err)
	}
	// Claim advances next_poll_at by the interval and stamps last_polled_at
	// ("now" is after registration, so the row is due).
	now := time.Now().Add(time.Second)
	repo, ok, err := store.ClaimDueRepo(ctx, now, 15*time.Minute)
	if !ok || err != nil || repo != "o/r" {
		t.Fatalf("claim = (%q, %v, %v), want (o/r, true, nil)", repo, ok, err)
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rec := snap.Repos[0]
	if !rec.NextPollAt.Equal(now.Add(15 * time.Minute)) {
		t.Errorf("NextPollAt = %v, want %v", rec.NextPollAt, now.Add(15*time.Minute))
	}
	if !rec.LastPolledAt.Equal(now) {
		t.Errorf("LastPolledAt = %v, want %v", rec.LastPolledAt, now)
	}
	// A cache write-through with no schedule must not clobber the claim.
	if err := store.UpsertRepo(ctx, RepoCacheRecord{Repo: "o/r", ETags: map[string]string{"tags": "e"}}); err != nil {
		t.Fatal(err)
	}
	snap, _ = store.LoadBoardCache(ctx)
	if !snap.Repos[0].NextPollAt.Equal(now.Add(15*time.Minute)) || !snap.Repos[0].LastPolledAt.Equal(now) {
		t.Errorf("write-through clobbered the claim schedule: %+v", snap.Repos[0])
	}
	// Still not due within the interval.
	if _, ok, err := store.ClaimDueRepo(ctx, now.Add(14*time.Minute), time.Minute); ok || err != nil {
		t.Fatalf("claim within interval = (%v, %v), want (false, nil)", ok, err)
	}
}

// TestMemoryBoardCacheClaimSkipsStaleRegistrations pins the orphan-repo fix:
// a repo row whose registration has gone stale (not re-registered within the
// last 2 poll intervals — it dropped out of every replica's repo set) is due
// but never claimed again, while a still-registered repo keeps being claimed
// and a re-registration makes a stale row claimable once more.
func TestMemoryBoardCacheClaimSkipsStaleRegistrations(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	interval := 15 * time.Millisecond
	if err := store.RegisterRepos(ctx, []string{"o/kept", "o/gone"}); err != nil {
		t.Fatal(err)
	}
	// Wait well past 2 intervals: both rows are due, both registrations are
	// stale — then re-register only the repo a watcher still knows.
	time.Sleep(150 * time.Millisecond)
	if err := store.RegisterRepos(ctx, []string{"o/kept"}); err != nil {
		t.Fatal(err)
	}
	repo, ok, err := store.ClaimDueRepo(ctx, time.Now(), interval)
	if !ok || err != nil || repo != "o/kept" {
		t.Fatalf("claim = (%q, %v, %v), want (o/kept, true, nil)", repo, ok, err)
	}
	// o/gone is due but its registration is stale: it must never be claimed
	// again while unregistered.
	if _, ok, err := store.ClaimDueRepo(ctx, time.Now(), interval); ok || err != nil {
		t.Fatalf("stale-registration claim = (%v, %v), want (false, nil)", ok, err)
	}
	// A returning watcher re-registers it: claimable again (the refreshed
	// registration passes the freshness window).
	if err := store.RegisterRepos(ctx, []string{"o/gone"}); err != nil {
		t.Fatal(err)
	}
	if repo, ok, err := store.ClaimDueRepo(ctx, time.Now(), interval); !ok || err != nil || repo != "o/gone" {
		t.Fatalf("re-registered claim = (%q, %v, %v), want (o/gone, true, nil)", repo, ok, err)
	}
}

// TestMemoryBoardCacheLoadBoardCacheSince pins the incremental refresh
// contract: only records changed after the high-water mark are returned,
// while LoadBoardCache (and a zero since) still return everything.
func TestMemoryBoardCacheLoadBoardCacheSince(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()
	if err := store.UpsertIssue(ctx, IssueCacheRecord{Repo: "o/r", Number: 1, Title: "v1"}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPR(ctx, PRCacheRecord{Repo: "o/r", Number: 2}); err != nil {
		t.Fatal(err)
	}
	// High-water mark after the seed writes; only later changes are returned.
	time.Sleep(time.Millisecond)
	hwm := time.Now()
	if err := store.UpsertIssue(ctx, IssueCacheRecord{Repo: "o/r", Number: 1, Title: "v2"}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRepo(ctx, RepoCacheRecord{Repo: "o/r", Tags: []byte(`["v1.0.0"]`)}); err != nil {
		t.Fatal(err)
	}

	snap, err := store.LoadBoardCacheSince(ctx, hwm)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Issues) != 1 || snap.Issues[0].Title != "v2" {
		t.Errorf("issues since mark = %+v, want only the changed issue (v2)", snap.Issues)
	}
	if len(snap.Repos) != 1 || snap.Repos[0].Repo != "o/r" {
		t.Errorf("repos since mark = %+v, want the changed repo row", snap.Repos)
	}
	// The repo row carries the store-assigned changed_at stamp (the
	// provenance the hub's repo-row stale guard age-checks).
	if snap.Repos[0].ChangedAt.IsZero() || snap.Repos[0].ChangedAt.Before(hwm) {
		t.Errorf("repo ChangedAt = %v, want a stamp after the high-water mark %v", snap.Repos[0].ChangedAt, hwm)
	}
	if len(snap.PRs) != 0 {
		t.Errorf("PRs since mark = %+v, want none (unchanged since the mark)", snap.PRs)
	}

	// The full load still returns everything, and a zero since matches it.
	full, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(full.Repos) != 1 || len(full.Issues) != 1 || len(full.PRs) != 1 {
		t.Fatalf("full load = %d/%d/%d, want 1/1/1", len(full.Repos), len(full.Issues), len(full.PRs))
	}
	zero, err := store.LoadBoardCacheSince(ctx, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(zero.Repos) != 1 || len(zero.Issues) != 1 || len(zero.PRs) != 1 {
		t.Fatalf("zero-since load = %d/%d/%d, want 1/1/1", len(zero.Repos), len(zero.Issues), len(zero.PRs))
	}
}

// loadStoredPRForTest fetches one PR row from a board cache store by key;
// ok is false when no row exists.
func loadStoredPRForTest(t *testing.T, store BoardCacheStore, repo string, number int) (PRCacheRecord, bool) {
	t.Helper()
	snap, err := store.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatalf("load board cache: %v", err)
	}
	for _, rec := range snap.PRs {
		if rec.Repo == repo && rec.Number == number {
			return rec, true
		}
	}
	return PRCacheRecord{}, false
}

// TestMemoryBoardCacheUpdatePR pins the atomic read-modify-write: mutate
// sees a copy of the stored row (nil on a missing row), its result is
// persisted under the same lock, and concurrent writers cannot interleave
// between the read and the write (every bump survives, even under -race).
func TestMemoryBoardCacheUpdatePR(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBoardCacheStore()

	// Missing row: mutate receives nil and its result creates the row.
	sawExisting := false
	seed := PRCacheRecord{Repo: "o/r", Number: 9, State: "open",
		ETags: map[string]string{"pr": "pe"}, Data: []byte(`{"n":1}`)}
	if err := store.UpdatePR(ctx, "o/r", 9, func(existing *PRCacheRecord) PRCacheRecord {
		sawExisting = existing != nil
		return seed
	}); err != nil {
		t.Fatal(err)
	}
	if sawExisting {
		t.Fatal("UpdatePR on a missing row passed a non-nil existing record")
	}
	got, ok := loadStoredPRForTest(t, store, "o/r", 9)
	if !ok || got.State != "open" || string(got.Data) != `{"n":1}` || got.ETags["pr"] != "pe" {
		t.Fatalf("row after insert-path UpdatePR = %+v", got)
	}

	// Existing row: mutate receives the stored row; stored ETag kinds an
	// ETag-less mutate result omits survive, an incoming kind wins.
	if err := store.UpdatePR(ctx, "o/r", 9, func(existing *PRCacheRecord) PRCacheRecord {
		out := *existing
		out.ETags = map[string]string{"files": "fe"}
		out.State = "closed"
		return out
	}); err != nil {
		t.Fatal(err)
	}
	got, _ = loadStoredPRForTest(t, store, "o/r", 9)
	if got.State != "closed" || got.ETags["pr"] != "pe" || got.ETags["files"] != "fe" {
		t.Fatalf("row after mutate = %+v, want state=closed and both ETag kinds", got)
	}
	if err := store.UpdatePR(ctx, "o/r", 9, func(existing *PRCacheRecord) PRCacheRecord {
		out := *existing
		out.ETags = nil
		return out
	}); err != nil {
		t.Fatal(err)
	}
	got, _ = loadStoredPRForTest(t, store, "o/r", 9)
	if got.ETags["pr"] != "pe" || got.ETags["files"] != "fe" {
		t.Fatalf("ETag-less mutate result erased stored kinds: %+v", got.ETags)
	}

	// Keyed isolation: an update to o/r#9 must not touch o/r#10.
	if err := store.UpsertPR(ctx, PRCacheRecord{Repo: "o/r", Number: 10, Data: []byte(`{"n":0}`)}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdatePR(ctx, "o/r", 9, func(existing *PRCacheRecord) PRCacheRecord { return *existing }); err != nil {
		t.Fatal(err)
	}
	ten, _ := loadStoredPRForTest(t, store, "o/r", 10)
	if string(ten.Data) != `{"n":0}` {
		t.Fatalf("o/r#10 mutated by an o/r#9 UpdatePR: %+v", ten)
	}

	// Concurrent interleaved writers: every bump inside UpdatePR must
	// survive — a read-modify-write with a race window would lose updates.
	const writers = 64
	raced := NewMemoryBoardCacheStore()
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = raced.UpdatePR(ctx, "o/r", 1, func(existing *PRCacheRecord) PRCacheRecord {
				var box struct {
					N int `json:"n"`
				}
				if existing != nil {
					_ = json.Unmarshal(existing.Data, &box)
				}
				b, _ := json.Marshal(struct {
					N int `json:"n"`
				}{N: box.N + 1})
				return PRCacheRecord{Repo: "o/r", Number: 1, Data: b}
			})
		}()
	}
	wg.Wait()
	final, _ := loadStoredPRForTest(t, raced, "o/r", 1)
	var box struct {
		N int `json:"n"`
	}
	if err := json.Unmarshal(final.Data, &box); err != nil {
		t.Fatalf("decode final watermark: %v", err)
	}
	if box.N != writers {
		t.Fatalf("final watermark = %d, want %d (lost updates under concurrent UpdatePR)", box.N, writers)
	}
}
