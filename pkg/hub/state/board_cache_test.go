package state

import (
	"context"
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
