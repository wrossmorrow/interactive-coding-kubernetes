package hub

import (
	"context"
	"sync"
	"testing"
)

// fastPathRaceFetcher is a minimal BoardFetcher whose FetchTags returns a
// caller-swappable tag list and whose FetchCompareCommits blocks on a gate
// for one keyed range, reproducing the in-flight compare window from the
// #720 review: a fast-path build for an older tag set is still blocked in
// its network compare while a newer additive tag-set change lands.
type fastPathRaceFetcher struct {
	mu             sync.Mutex
	tags           []BoardRelease
	compareCommits map[string][]string
	// gateRange keys a compare range that blocks: the fetcher signals
	// blocked on entered and waits for gate before returning.
	gateRange string
	gate      chan struct{}
	entered   chan struct{}
}

func (f *fastPathRaceFetcher) setTags(tags ...BoardRelease) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tags = append([]BoardRelease(nil), tags...)
}

func tagList(names ...string) []BoardRelease {
	out := make([]BoardRelease, 0, len(names))
	for _, n := range names {
		out = append(out, BoardRelease{Tag: n, Name: n})
	}
	return out
}

func (f *fastPathRaceFetcher) FetchTags(context.Context, string, string) ([]BoardRelease, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tags, "", false, nil
}

func (f *fastPathRaceFetcher) FetchCompareCommits(_ context.Context, _, base, head string) ([]string, bool, error) {
	key := base + "..." + head
	f.mu.Lock()
	gated := key == f.gateRange
	var out []string
	if commits, ok := f.compareCommits[key]; ok {
		out = append([]string(nil), commits...)
	}
	f.mu.Unlock()
	if gated {
		select {
		case f.entered <- struct{}{}:
		default:
		}
		<-f.gate
	}
	return out, false, nil
}

func (f *fastPathRaceFetcher) FetchPull(context.Context, string, int, string) (*PullInfo, string, bool, error) {
	return nil, "", false, nil
}
func (f *fastPathRaceFetcher) FetchPullFiles(context.Context, string, int, string) ([]PullFileDetail, string, bool, error) {
	return nil, "", false, nil
}
func (f *fastPathRaceFetcher) FetchReviews(context.Context, string, int, string) ([]PullReview, string, bool, error) {
	return nil, "", false, nil
}
func (f *fastPathRaceFetcher) FetchIssue(context.Context, string, int, string) (*IssueInfo, string, bool, error) {
	return nil, "", false, nil
}
func (f *fastPathRaceFetcher) FetchOpenIssues(context.Context, string, string) ([]IssueInfo, string, bool, error) {
	return nil, "", false, nil
}
func (f *fastPathRaceFetcher) FetchCheckRuns(context.Context, string, string, string) ([]CheckRunInfo, string, bool, error) {
	return nil, "", false, nil
}
func (f *fastPathRaceFetcher) FetchActionsRuns(context.Context, string, string, string) ([]ActionsRunInfo, string, bool, error) {
	return nil, "", false, nil
}
func (f *fastPathRaceFetcher) FetchAutomergePolicy(context.Context, string, string) (*AutomergePolicy, string, bool, error) {
	return nil, "", false, nil
}
func (f *fastPathRaceFetcher) FetchCompare(context.Context, string, string, string) (int, error) {
	return 0, nil
}

// TestResolveFastPathTagsStalePublishDropped: the #720 review race — build
// A for tag set S2 blocks inside FetchCompareCommits while a newer additive
// change to S3 runs fetchTags and publishes its (wider) fast path; when A
// unblocks it must NOT clobber the newer state with the stale S1->S2 ranges
// (a blind publish would mark the PRs unique to the v1.2.0 range unreleased
// until the next tag change or an explicit resync).
func TestResolveFastPathTagsStalePublishDropped(t *testing.T) {
	t.Parallel()
	f := &fastPathRaceFetcher{
		compareCommits: map[string][]string{
			"v1.0.0...v1.1.0": {"mX"},
			"v1.1.0...v1.2.0": {"m20"},
		},
		gateRange: "v1.0.0...v1.1.0",
		gate:      make(chan struct{}),
		entered:   make(chan struct{}, 1),
	}
	f.setTags(tagList("v1.0.0")...)
	w := NewTaskWatcher(nil, f, 0)
	ctx := context.Background()

	// Seed the tag cache with S1 (first populate builds no fast path).
	if !w.fetchTags(ctx, "o/r") {
		t.Fatal("first fetchTags: changed = false, want true")
	}

	// S1 -> S2 (additive). The build blocks inside the gated compare.
	f.setTags(tagList("v1.1.0", "v1.0.0")...)
	done := make(chan bool, 1)
	go func() {
		w.fetchTags(ctx, "o/r")
		done <- true
	}()
	<-f.entered // the S1->S2 compare is in flight

	// v1.2.0 lands: a concurrent fetchTags sees S2 -> S3 (additive) and
	// publishes the wider fast path while the first build is still blocked.
	f.setTags(tagList("v1.2.0", "v1.1.0", "v1.0.0")...)
	if !w.fetchTags(ctx, "o/r") {
		t.Fatal("second fetchTags: changed = false, want true")
	}
	w.mu.Lock()
	fast := w.releaseFast["o/r"]
	if fast == nil || len(fast.addedTags) != 1 || fast.addedTags[0] != "v1.2.0" {
		w.mu.Unlock()
		t.Fatalf("after S2->S3 build: releaseFast = %+v, want the v1.2.0 fast path", fast)
	}
	w.mu.Unlock()

	// Unblock the stale S1->S2 build: its publish must be dropped.
	close(f.gate)
	<-done

	w.mu.Lock()
	defer w.mu.Unlock()
	fast = w.releaseFast["o/r"]
	if fast == nil {
		t.Fatal("releaseFast = nil, want the newer v1.2.0 fast path preserved")
	}
	if len(fast.addedTags) != 1 || fast.addedTags[0] != "v1.2.0" {
		t.Fatalf("releaseFast.addedTags = %v, want [v1.2.0] (the stale S1->S2 build must be dropped, not published over the newer fast path)", fast.addedTags)
	}
	if len(fast.ranges) != 1 || fast.ranges[0].tag != "v1.2.0" {
		t.Fatalf("releaseFast.ranges = %+v, want only the v1.2.0 range", fast.ranges)
	}
}
