package hub_test

import (
	"context"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestServerLatestTagSeam pins the LatestTag seam the Slack /audit command
// consumes (issue #578): the watcher's newest known tag when present, and
// ("", false) when no watcher is attached or the repo is unknown.
func TestServerLatestTagSeam(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	// No watcher attached (role=web/ingestor shape): never resolves.
	if tag, ok := srv.LatestTag("o/r"); ok || tag != "" {
		t.Fatalf("LatestTag with no watcher = (%q, %v), want (\"\", false)", tag, ok)
	}

	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "ship it", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Newest first, as the API returns them; LatestTag reports the head entry.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.2.3", Name: "v1.2.3"},
		{Tag: "v1.0.0", Name: "v1.0.0"},
	}
	fetcher.compares["o/r#msha#v1.2.3"] = 0
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	if tag, ok := srv.LatestTag("o/r"); !ok || tag != "v1.2.3" {
		t.Fatalf("LatestTag = (%q, %v), want (v1.2.3, true)", tag, ok)
	}
	if tag, ok := srv.LatestTag("o/unknown"); ok || tag != "" {
		t.Fatalf("LatestTag for an unknown repo = (%q, %v), want (\"\", false)", tag, ok)
	}
}
