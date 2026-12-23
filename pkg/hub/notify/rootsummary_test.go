package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// ---------- /plan root live summary (issue #574) ----------

// rootChatUpdatePath is the Web API endpoint the root summary updates via.
const rootChatUpdatePath = "/api/chat.update"

// waitForUpdates blocks until at least n requests to path arrived and
// returns their decoded bodies in arrival order. Alerts and root updates
// share the notifier goroutine and the stub's arrival channel, so the poll
// loop tolerates interleaved posts of either kind.
func waitForUpdates(t *testing.T, s *slackStub, path string, n int) []map[string]any {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		s.mu.Lock()
		var got []map[string]any
		for i, p := range s.paths {
			if p == path {
				got = append(got, s.bodies[i])
			}
		}
		s.mu.Unlock()
		if len(got) >= n {
			return got
		}
		select {
		case <-s.arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for %d requests to %s, got %d", n, path, len(got))
		}
	}
}

// expectNoUpdates fails if any request to path was ever recorded.
func expectNoUpdates(t *testing.T, s *slackStub, path string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, p := range s.paths {
		if p == path {
			t.Fatalf("unexpected request to %s: %v", path, s.bodies[i])
		}
	}
}

// countUpdates counts the recorded requests to path.
func (s *slackStub) countUpdates(path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, p := range s.paths {
		if p == path {
			n++
		}
	}
	return n
}

// totalRequests returns the total number of recorded requests (posts and
// chat.updates alike) — a barrier baseline for ordering-sensitive checks.
func (s *slackStub) totalRequests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.paths)
}

// noBodyContainsDone fails if any recorded request body to path contains
// the done emoji ✅ (used to prove no chat.update ever renders a bullet as
// done — issue #581).
func noBodyContainsDone(t *testing.T, s *slackStub, path string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, p := range s.paths {
		if p == path {
			if text, _ := s.bodies[i]["text"].(string); strings.Contains(text, emojiDone) {
				t.Fatalf("request to %s rendered the done emoji %s: %v", path, emojiDone, s.bodies[i]["text"])
			}
		}
	}
}

// pathsOf returns a copy of the recorded request paths.
func (s *slackStub) pathsOf() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.paths...)
}

func prHeadPayload(prNumber int, action, head string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":      "pr_merged",
		"repo":      "o/r",
		"pr_number": prNumber,
		"title":     "solve PR",
		"html_url":  fmt.Sprintf("https://github.com/o/r/pull/%d", prNumber),
		"action":    action,
		"head":      head,
	})
	return b
}

// sessionUpdatedWithIssue builds a session_updated payload carrying an
// issue_number (the fallback match for the root summary).
func sessionUpdatedWithIssue(t *testing.T, sessionID, status string, issueNumber int) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(map[string]any{
		"type":    "session_updated",
		"session": map[string]any{"session_id": sessionID, "status": status, "repo": "o/r", "issue_number": issueNumber},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// newRootSummaryHarness wires a bot-token notifier on the httptest Slack
// API with one pre-recorded /plan root for planner session "s1"
// (C1 @ 100.0001), mirroring what slackbot.runPlan records.
func newRootSummaryHarness(t *testing.T, evtLog events.EventLog) (*Notifier, *slackStub) {
	t.Helper()
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	if err := threads.Put(context.Background(), "s1", "C1", "100.0001", ""); err != nil {
		t.Fatal(err)
	}
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	return n, stub
}

func TestRootSummaryIssueCreatedUpdatesRootWithBullet(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	n, stub := newRootSummaryHarness(t, evtLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix the widget", "s1", false, false),
	})
	ups := waitForUpdates(t, stub, rootChatUpdatePath, 1)
	u := ups[0]
	if got := u["ts"]; got != "100.0001" {
		t.Errorf("chat.update ts = %v, want the /plan root ts 100.0001", got)
	}
	if got := u["channel"]; got != "C1" {
		t.Errorf("chat.update channel = %v, want C1", got)
	}
	if v, ok := u["unfurl_links"].(bool); !ok || v {
		t.Errorf("chat.update unfurl_links = %v (%T), want false", u["unfurl_links"], u["unfurl_links"])
	}
	text, _ := u["text"].(string)
	// The number is the link; the title rides along after it.
	for _, want := range []string{
		"*Planning o/r*",
		"\u2022 <https://github.com/o/r/issues/5|#5> \u2014 Fix the widget",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("root text %q missing %q", text, want)
		}
	}
	// The alert path is unaffected: exactly one chat.update alongside the
	// issue_created alert post.
	if stub.countUpdates(rootChatUpdatePath) != 1 {
		t.Errorf("chat.update count = %d, want 1", stub.countUpdates(rootChatUpdatePath))
	}
}

func TestRootSummarySecondIssueAppendsBulletInOneUpdate(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	n, stub := newRootSummaryHarness(t, evtLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "First", "s1", false, false),
	})
	waitForUpdates(t, stub, rootChatUpdatePath, 1)
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(6, "Second", "s1", false, false),
	})
	ups := waitForUpdates(t, stub, rootChatUpdatePath, 2)
	text, _ := ups[1]["text"].(string)
	if got := strings.Count(text, "\u2022 "); got != 2 {
		t.Errorf("second root update has %d bullets, want 2: %q", got, text)
	}
	for _, want := range []string{"<https://github.com/o/r/issues/5|#5>", "<https://github.com/o/r/issues/6|#6>"} {
		if !strings.Contains(text, want) {
			t.Errorf("root update missing bullet %q: %q", want, text)
		}
	}
	// The order is the planning order: #5's bullet precedes #6's.
	if i5, i6 := strings.Index(text, "#5>"), strings.Index(text, "#6>"); i5 < 0 || i5 > i6 {
		t.Errorf("bullets out of order: %q", text)
	}
}

func TestRootSummaryStateEmojiFlips(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	n, stub := newRootSummaryHarness(t, evtLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix it", "s1", false, false),
	})
	if u := waitForUpdates(t, stub, rootChatUpdatePath, 1)[0]; strings.Contains(u["text"].(string), emojiSolving) {
		t.Fatalf("fresh bullet must not carry a state emoji: %v", u["text"])
	}

	// solve_started flips the bullet to the solving emoji and records the
	// solve session for the session_updated match.
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "solve_started", Repo: "o/r", SessionID: "solve1",
		Payload: solveStartedPayload(5, "solve1"),
	})
	if u := waitForUpdates(t, stub, rootChatUpdatePath, 2)[1]; !strings.Contains(u["text"].(string), "\u2022 "+emojiSolving+" <https://github.com/o/r/issues/5|#5>") {
		t.Errorf("solve_started must flip the bullet to %s: %v", emojiSolving, u["text"])
	}

	// pr_opened with a bot/issue-<N> head stitches to the issue but must
	// NOT flip the bullet to ✅ (issue #581): the PR is unreviewed and
	// unmerged, so the bullet keeps 🔄 and no body change is pushed.
	// The solve_started alert (4th request) must land before the barrier:
	// otherwise the barrier can read 3 and waitForPosts(barrier+1) below is
	// satisfied by the solve_started alert itself, before pr_opened's
	// maintenance has run (vacuous pass).
	stub.waitForPosts(t, 4)
	barrier := stub.totalRequests()
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "pr_opened", Repo: "o/r",
		Payload: prHeadPayload(9, "opened", "bot/issue-5"),
	})
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "egress_denied", SessionID: "s1",
		Payload: egressDeniedPayload("example.com", "fqPR581"),
	})
	// The egress alert posts after pr_opened's summary maintenance ran,
	// so the barrier proves the pr_opened step is done.
	stub.waitForPosts(t, barrier+1)
	if ups := stub.countUpdates(rootChatUpdatePath); ups != 2 {
		t.Errorf("chat.update count after pr_opened = %d, want 2 (pr_opened must not change the body)", ups)
	}
	noBodyContainsDone(t, stub, rootChatUpdatePath)

	// session_updated needs-attention for the recorded solve session → ❌.
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "solve1",
		Payload: sessionUpdatedPayload(t, "solve1", "needs-attention"),
	})
	if u := waitForUpdates(t, stub, rootChatUpdatePath, 3)[2]; !strings.Contains(u["text"].(string), emojiFailed) {
		t.Errorf("needs-attention solve session must flip the bullet to %s: %v", emojiFailed, u["text"])
	}

	// pr_merged with a bot/issue-<N> head stitches to the issue → ✅ (the
	// only merge-gated flip, issue #581).
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "pr_merged", Repo: "o/r",
		Payload: prHeadPayload(9, "merged", "bot/issue-5"),
	})
	if u := waitForUpdates(t, stub, rootChatUpdatePath, 4)[3]; !strings.Contains(u["text"].(string), emojiDone) {
		t.Errorf("pr_merged bot/issue-5 must flip the bullet to %s: %v", emojiDone, u["text"])
	}
}

// TestRootSummaryClosedSessionKeepsEmoji covers issue #581: a closed solve
// session only means the agent run finished — it must NOT flip the bullet
// to ✅. Both match paths (recorded solve session and the issue_number
// fallback) leave the body unchanged, so no chat.update is pushed.
func TestRootSummaryClosedSessionKeepsEmoji(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	n, stub := newRootSummaryHarness(t, evtLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix it", "s1", false, false),
	})
	waitForUpdates(t, stub, rootChatUpdatePath, 1)
	// solve_started records the solve session and flips to 🔄.
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "solve_started", Repo: "o/r", SessionID: "solve1",
		Payload: solveStartedPayload(5, "solve1"),
	})
	if u := waitForUpdates(t, stub, rootChatUpdatePath, 2)[1]; !strings.Contains(u["text"].(string), emojiSolving) {
		t.Fatalf("solve_started must flip the bullet to %s: %v", emojiSolving, u["text"])
	}

	// The solve_started alert (4th request) must land before the barrier:
	// otherwise the barrier can read 3 and waitForPosts(barrier+1) below is
	// satisfied by the solve_started alert itself, before the closed
	// events' maintenance has run (vacuous pass).
	stub.waitForPosts(t, 4)
	barrier := stub.totalRequests()
	// Solve-session match: the recorded solve session closes — the bullet
	// keeps 🔄 (a finished run is not a merged change, issue #581).
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "solve1",
		Payload: sessionUpdatedPayload(t, "solve1", "closed"),
	})
	// Fallback match: no solve session recorded — the session_updated's
	// issue_number (5) resolves the bullet instead; still no ✅.
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", SessionID: "other",
		Payload: sessionUpdatedWithIssue(t, "other", "closed", 5),
	})
	// The second (fallback-match) closed event's own alert post is recorded
	// only after both closed events' summary maintenance ran (maintenance
	// precedes delivery), proving they were processed: no extra chat.update
	// may exist and no pushed body may carry the done emoji.
	stub.waitForPosts(t, barrier+2)
	if ups := stub.countUpdates(rootChatUpdatePath); ups != 2 {
		t.Errorf("chat.update count = %d, want 2 (closed sessions must not change the body)", ups)
	}
	noBodyContainsDone(t, stub, rootChatUpdatePath)
	// Sanity: the solve session's name/emoji state stays 🔄 in the tracker.
	// The bucket is keyed by the canonical thread root (issue #893): the
	// harness seeds s1 → C1/100.0001, so the state lives under the shared
	// root key, not the raw session id.
	if text, _ := n.summaries.render(threadRootKey("C1", "100.0001")); strings.Contains(text, emojiDone) || !strings.Contains(text, emojiSolving) {
		t.Errorf("bullet must keep %s after a closed session: %q", emojiSolving, text)
	}
}

func TestRootSummaryNoUpdateWhenBodyUnchanged(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	n, stub := newRootSummaryHarness(t, evtLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix it", "s1", false, false),
	})
	waitForUpdates(t, stub, rootChatUpdatePath, 1)
	// A repeat of the same issue_created (dedup suppresses the alert, but
	// the summary maintenance still runs) must not re-update: the body is
	// unchanged. An unrelated event whose alert still delivers proves the
	// observation point: after its post arrived, no extra update may exist.
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix it", "s1", false, false),
	})
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "egress_denied", SessionID: "s1",
		Payload: egressDeniedPayload("example.com", "fqDENY"),
	})
	// The egress alert posts after the repeat's summary maintenance ran,
	// so exactly one chat.update may exist by then.
	stub.waitForPosts(t, 2)
	if ups := stub.countUpdates(rootChatUpdatePath); ups != 1 {
		t.Fatalf("chat.update count = %d, want 1 (unchanged body must not re-update)", ups)
	}
}

func TestRootSummaryNoThreadMappingSkipsUpdate(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	// Empty thread store: session "s2" has no /plan root recorded.
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s2",
		Payload: issueCreatedPayload(5, "Fix it", "s2", false, false),
	})
	// The alert roots normally via chat.postMessage…
	stub.waitForPosts(t, 1)
	// …but with no thread mapping for s2 no chat.update fires.
	expectNoUpdates(t, stub, rootChatUpdatePath)
}

func TestRootSummaryInertWithoutBotToken(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	// Webhook-only transport: no bot token, so chat.update is impossible.
	n := newTestNotifier(t, evtLog, srv.URL, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix it", "s1", false, false),
	})
	stub.waitForPosts(t, 1) // the webhook alert still delivers
	expectNoUpdates(t, stub, "/chat.update")
	for _, p := range stub.pathsOf() {
		if strings.Contains(p, "chat.update") {
			t.Fatalf("webhook-only transport must never call chat.update (saw %q)", p)
		}
	}
}

func TestRootSummaryChatUpdateSkipsStaleRoot(t *testing.T) {
	for _, slackErr := range []string{"msg_ts", "message_not_found"} {
		t.Run(slackErr, func(t *testing.T) {
			evtLog := events.NewMemoryEventLog(64)
			// The stub rejects every request with the stale-thread vocabulary
			// (deleted/aged-out root, incl. chat.update's message_not_found):
			// the update is skipped, not retried.
			stub, srv := newSlackStub(t, `{"ok":false,"error":"`+slackErr+`"}`)
			threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
			if err := threads.Put(context.Background(), "s1", "C1", "100.0001", ""); err != nil {
				t.Fatal(err)
			}
			n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n.Start(ctx)

			mustPublish(t, ctx, evtLog, events.Event{
				Type: "issue_created", Repo: "o/r", SessionID: "s1",
				Payload: issueCreatedPayload(5, "Fix it", "s1", false, false),
			})
			waitForUpdates(t, stub, rootChatUpdatePath, 1)
			// The root is gone: the body is recorded as rendered so a later
			// event with an unchanged body does not re-attempt a doomed
			// chat.update (review on #576). Poll until the attempt has
			// landed (the stub never answers ok, so changed flips to false
			// only via the stale-path markRendered).
			deadline := time.After(5 * time.Second)
			// The bucket is keyed by the canonical thread root (issue #893).
			rootKey := threadRootKey("C1", "100.0001")
			for {
				if _, changed := n.summaries.render(rootKey); !changed {
					break
				}
				select {
				case <-deadline:
					t.Fatal("a stale-rejected root must be marked rendered to stop doomed retries")
				case <-time.After(5 * time.Millisecond):
				}
			}
			// A repeat of the same issue_created (dedup suppresses the alert,
			// the summary maintenance still runs) must not re-update.
			mustPublish(t, ctx, evtLog, events.Event{
				Type: "issue_created", Repo: "o/r", SessionID: "s1",
				Payload: issueCreatedPayload(5, "Fix it", "s1", false, false),
			})
			mustPublish(t, ctx, evtLog, events.Event{
				Type: "egress_denied", SessionID: "s1",
				Payload: egressDeniedPayload("example.com", "fqDENY"),
			})
			stub.waitForPosts(t, 2) // the alert posts after maintenance ran
			if ups := stub.countUpdates(rootChatUpdatePath); ups != 1 {
				t.Errorf("chat.update count = %d, want 1 (a vanished root must not be retried)", ups)
			}
		})
	}
}

// ---------- startup rehydrate (issue #597) ----------

// gapEventLog wraps an EventLog and publishes one extra event the first
// time Subscribe is called — simulating an event landing between the
// replay List and the Subscribe, the window the replay cursor must close.
type gapEventLog struct {
	events.EventLog
	gap  events.Event
	once sync.Once
}

func (g *gapEventLog) Subscribe(ctx context.Context, afterCursor string) (<-chan events.Event, error) {
	g.once.Do(func() {
		_, _ = g.EventLog.Publish(context.Background(), g.gap)
	})
	return g.EventLog.Subscribe(ctx, afterCursor)
}

// TestRootSummaryRehydrateRebuildsRootAfterRestart is the issue #597 core
// scenario: the pre-rollout events (two bullets, the first being solved)
// are already in the event log and the thread mapping survives, so a fresh
// Notifier over the same EventLog + ThreadStore rebuilds the tracker on
// Start and pushes exactly one chat.update carrying both bullets and the
// pre-rollout state emoji.
func TestRootSummaryRehydrateRebuildsRootAfterRestart(t *testing.T) {
	evtLog := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	// Pre-rollout: two planned issues, #5 gets solved, its solve session
	// later closes — the bullet keeps 🔄 (issue #581: only a merge flips ✅).
	mustPublish(t, ctx0, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "First", "s1", false, false)})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(6, "Second", "s1", false, false)})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "solve1",
		Payload: solveStartedPayload(5, "solve1")})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "session_updated", SessionID: "solve1",
		Payload: sessionUpdatedPayload(t, "solve1", "closed")})

	// The thread mapping survives the restart (Postgres backing in prod).
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	if err := threads.Put(ctx0, "s1", "C1", "100.0001", ""); err != nil {
		t.Fatal(err)
	}
	stub, srv := newSlackStub(t)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx) // rehydrate is synchronous inside Start; the rebuild push runs on the notifier goroutine

	ups := waitForUpdates(t, stub, rootChatUpdatePath, 1)
	if cnt := stub.countUpdates(rootChatUpdatePath); cnt != 1 {
		t.Fatalf("chat.update count = %d, want exactly 1 (one push per seeded root)", cnt)
	}
	if got, _ := ups[0]["ts"].(string); got != "100.0001" {
		t.Errorf("chat.update ts = %q, want the surviving /plan root ts 100.0001", got)
	}
	text, _ := ups[0]["text"].(string)
	for _, want := range []string{
		"\u2022 " + emojiSolving + " <https://github.com/o/r/issues/5|#5> \u2014 First",
		"\u2022 <https://github.com/o/r/issues/6|#6> \u2014 Second",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("rehydrated root text %q missing %q", text, want)
		}
	}
	if strings.Contains(text, emojiDone) {
		t.Errorf("a never-merged bullet must not render done: %q", text)
	}
	// A live event after the restart still maintains the summary on top of
	// the rehydrated state (the tracker is not frozen post-restart).
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_merged", Repo: "o/r",
		Payload: prHeadPayload(9, "merged", "bot/issue-5")})
	ups = waitForUpdates(t, stub, rootChatUpdatePath, 2)
	text, _ = ups[1]["text"].(string)
	if !strings.Contains(text, emojiDone) {
		t.Errorf("post-restart pr_merged must flip the rehydrated bullet to %s: %q", emojiDone, text)
	}
}

// TestRootSummaryRehydrateClosesReplayGap covers the cursor: an event
// published between the replay List and the Subscribe (injected here via a
// wrapping EventLog) must be applied exactly once — the rebuilt root
// carries the pre-rollout bullet alone until the gap event streams through
// the post-cursor Subscribe, then exactly one more push adds its bullet.
func TestRootSummaryRehydrateClosesReplayGap(t *testing.T) {
	base := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	mustPublish(t, ctx0, base, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Pre-rollout", "s1", false, false)})
	gapLog := &gapEventLog{EventLog: base, gap: events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(7, "Gap event", "s1", false, false)}}

	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	if err := threads.Put(ctx0, "s1", "C1", "100.0001", ""); err != nil {
		t.Fatal(err)
	}
	stub, srv := newSlackStub(t)
	n := newBotTestNotifier(t, gapLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// First push: the rehydrated pre-rollout bullet only.
	ups := waitForUpdates(t, stub, rootChatUpdatePath, 1)
	if text, _ := ups[0]["text"].(string); !strings.Contains(text, "Pre-rollout") || strings.Contains(text, "Gap event") {
		t.Fatalf("rebuild push = %q, want the pre-rollout bullet without the gap event", text)
	}
	// Second push: the gap event applied exactly once via the cursor
	// Subscribe — no lost event, no duplicated bullet.
	ups = waitForUpdates(t, stub, rootChatUpdatePath, 2)
	text, _ := ups[1]["text"].(string)
	for _, want := range []string{"Pre-rollout", "Gap event"} {
		if !strings.Contains(text, want) {
			t.Errorf("post-gap root text %q missing %q", text, want)
		}
	}
	if got := strings.Count(text, "\u2022 "); got != 2 {
		t.Errorf("post-gap root has %d bullets, want 2 (the gap event applied exactly once): %q", got, text)
	}
}

// TestRootSummaryRehydrateOrderingKeepsMergedDone pins the replay ordering:
// the per-type List results merge in global ascending event-ID order, so a
// pr_merged replayed after a later session_updated(closed) still ends with
// the ✅ (a closed solve session must not stomp it, issue #581).
func TestRootSummaryRehydrateOrderingKeepsMergedDone(t *testing.T) {
	evtLog := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	mustPublish(t, ctx0, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix it", "s1", false, false)})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "solve1",
		Payload: solveStartedPayload(5, "solve1")})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "session_updated", SessionID: "solve1",
		Payload: sessionUpdatedPayload(t, "solve1", "closed")})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "pr_merged", Repo: "o/r",
		Payload: prHeadPayload(9, "merged", "bot/issue-5")})

	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	if err := threads.Put(ctx0, "s1", "C1", "100.0001", ""); err != nil {
		t.Fatal(err)
	}
	stub, srv := newSlackStub(t)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	ups := waitForUpdates(t, stub, rootChatUpdatePath, 1)
	if cnt := stub.countUpdates(rootChatUpdatePath); cnt != 1 {
		t.Fatalf("chat.update count = %d, want exactly 1", cnt)
	}
	text, _ := ups[0]["text"].(string)
	if !strings.Contains(text, emojiDone) {
		t.Errorf("replayed pr_merged after a closed session must keep %s: %q", emojiDone, text)
	}
}

// TestRootSummaryRehydrateWithoutMappingIsSilent: replay rebuilds the
// tracker but pushes nothing — without a thread mapping there is no /plan
// root to update (fresh installs, non-Slack sessions).
func TestRootSummaryRehydrateWithoutMappingIsSilent(t *testing.T) {
	evtLog := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	mustPublish(t, ctx0, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix it", "s1", false, false)})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "solve1",
		Payload: solveStartedPayload(5, "solve1")})

	stub, srv := newSlackStub(t)
	// Empty thread store: session "s1" has no /plan root recorded.
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// The tracker was rehydrated (bullets exist) but zero requests fired:
	// no chat.update and no alert posts (replay bypasses the alert path).
	if keys := n.summaries.keysWithBullets(); len(keys) != 1 || keys[0] != "s1" {
		t.Errorf("rehydrated keys = %v, want [s1]", keys)
	}
	expectNoUpdates(t, stub, rootChatUpdatePath)
	if total := stub.totalRequests(); total != 0 {
		t.Fatalf("replay without a thread mapping must not post anything, saw %d requests", total)
	}
}

// TestRootSummaryRehydrateInertWithoutBotToken mirrors
// TestRootSummaryInertWithoutBotToken: the webhook-only transport replays
// nothing — no tracker state, no chat.update.
func TestRootSummaryRehydrateInertWithoutBotToken(t *testing.T) {
	evtLog := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	mustPublish(t, ctx0, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix it", "s1", false, false)})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "solve1",
		Payload: solveStartedPayload(5, "solve1")})

	stub, srv := newSlackStub(t)
	n := newTestNotifier(t, evtLog, srv.URL, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	if keys := n.summaries.keysWithBullets(); len(keys) != 0 {
		t.Errorf("webhook-only transport rehydrated %v, want an empty tracker", keys)
	}
	expectNoUpdates(t, stub, rootChatUpdatePath)
	if total := stub.totalRequests(); total != 0 {
		t.Fatalf("inert rehydrate must not post anything, saw %d requests", total)
	}
}

// ---------- replay horizon: the replay must not re-alert (issue #597 review) ----------

// TestRehydrateReplayDoesNotReAlertPreRestartTail pins the replay horizon:
// Subscribe(cursor) replays every event above the max root-summary ID —
// including alert types (pr_review here) the previous process already
// alerted on. Replayed events at or below the horizon maintain the tracker
// but never re-alert; only events published after this process started flow
// through the alert path.
func TestRehydrateReplayDoesNotReAlertPreRestartTail(t *testing.T) {
	evtLog := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	// The last root-summary event, then an alert-type tail after it (the
	// window Subscribe replays on every restart).
	mustPublish(t, ctx0, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "First", "s1", false, false)})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "pr_review", Repo: "o/r",
		Payload: prLifecyclePayload(9, "changes_requested", "Stale review", "rev1")})

	stub, srv := newSlackStub(t)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// The tracker rehydrated (synchronous List inside Start) but nothing
	// posted: the replayed pr_review is pre-restart and must stay quiet.
	if keys := n.summaries.keysWithBullets(); len(keys) != 1 || keys[0] != "s1" {
		t.Fatalf("rehydrated keys = %v, want [s1]", keys)
	}

	// A post-startup pr_review (a distinct PR, so distinct dedup keys) must
	// alert; the event stream is ordered, so its arrival proves every
	// replayed event was already consumed (and silently maintained).
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_review", Repo: "o/r",
		Payload: prLifecyclePayload(10, "approved", "Fresh review", "rev2")})
	stub.waitForPosts(t, 1)

	if total := stub.totalRequests(); total != 1 {
		t.Fatalf("total requests = %d, want 1 (the replayed pre-restart pr_review must not re-alert)", total)
	}
	stub.mu.Lock()
	text, _ := stub.bodies[0]["text"].(string)
	stub.mu.Unlock()
	if !strings.Contains(text, "pull/10") {
		t.Errorf("the only post is the post-startup review: %q", text)
	}
	if strings.Contains(text, "pull/9") {
		t.Errorf("replayed pre-restart review leaked into a post: %q", text)
	}
}

// TestRehydrateDoesNotRerootPreRestartPlannerSession covers the second half
// of the replay-horizon finding: a planner_session_started replayed from the
// pre-restart tail must not re-run rootPlannerSession (the in-memory thread
// store lost the mapping on restart, so a second root would post). Tracker
// seeding for the replayed session still happens, and genuinely new planner
// sessions still root.
func TestRehydrateDoesNotRerootPreRestartPlannerSession(t *testing.T) {
	evtLog := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	mustPublish(t, ctx0, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "pl-1",
		Payload: plannerSessionStartedPayload("pl-1", "plan the work", "o/r")})

	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now) // mapping lost on restart
	stub, srv := newSlackStub(t)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// A post-startup planner session roots exactly once (its arrival
	// synchronizes past the replayed pl-1 event).
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "pl-2",
		Payload: plannerSessionStartedPayload("pl-2", "plan two", "o/r")})
	waitForMapping(t, threads, "pl-2", "C1", tsAt(1))

	if total := stub.totalRequests(); total != 1 {
		t.Fatalf("total requests = %d, want 1 (the replayed planner session must not re-root)", total)
	}
	stub.mu.Lock()
	text, _ := stub.bodies[0]["text"].(string)
	stub.mu.Unlock()
	if !strings.Contains(text, "plan two") {
		t.Errorf("the only root is the post-startup planner: %q", text)
	}
	// The replayed session was still applied to the tracker (seeding).
	n.summaries.mu.Lock()
	_, seeded := n.summaries.sessions["pl-1"]
	n.summaries.mu.Unlock()
	if !seeded {
		t.Error("replayed planner_session_started must still seed the tracker")
	}
}

// leapfrogEventLog simulates the multi-writer leapfrog (issue #597
// review): another writer (e.g. a role=web replica) publishes an
// alert-type event and then a root-summary event after this process has
// captured its replay horizon (the Newest List) but before the per-type
// rehydrate Lists run. The root-summary event lands in the Lists and
// advances the rehydrate cursor past the alert-type event.
type leapfrogEventLog struct {
	events.EventLog
	alert, root events.Event
	once        sync.Once
}

func (l *leapfrogEventLog) List(ctx context.Context, f events.EventFilter) ([]events.Event, error) {
	evs, err := l.EventLog.List(ctx, f)
	if f.Newest {
		l.once.Do(func() {
			_, _ = l.EventLog.Publish(context.Background(), l.alert)
			_, _ = l.EventLog.Publish(context.Background(), l.root)
		})
	}
	return evs, err
}

// TestRehydrateCursorLeapfrogStillDeliversPostHorizonAlert pins the
// leapfrog fix: an alert-type event B published after the horizon capture
// but before the per-type Lists (so the rehydrate cursor lands beyond B)
// must still alert. Subscribing from the rehydrate cursor alone would skip
// B — it was published after this process captured its horizon (this
// process was not serving yet), so on the shared-log multi-writer path no
// other ingestor would ever alert on it. Subscribing from the lower anchor
// (the horizon) delivers it; it is above the horizon, so it is not
// suppressed as a replay.
func TestRehydrateCursorLeapfrogStillDeliversPostHorizonAlert(t *testing.T) {
	base := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	// A pre-restart root-summary event: it defines the horizon tail.
	mustPublish(t, ctx0, base, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "First", "s1", false, false)})
	// B (alert-type) then C (root-summary) land between the horizon capture
	// and the per-type Lists: C advances the rehydrate cursor past B.
	logWrap := &leapfrogEventLog{EventLog: base,
		alert: events.Event{Type: "pr_review", Repo: "o/r",
			Payload: prLifecyclePayload(10, "approved", "Fresh review", "rev1")},
		root: events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s2",
			Payload: issueCreatedPayload(8, "Mid-window", "s2", false, false)}}

	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	if err := threads.Put(ctx0, "s1", "C1", "100.0001", ""); err != nil {
		t.Fatal(err)
	}
	stub, srv := newSlackStub(t)
	n := newBotTestNotifier(t, logWrap, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// The leapfrogged pr_review (pull/10, published after the horizon) must
	// still alert despite the rehydrate cursor having passed its ID. The
	// rebuild push for s1 may arrive first, so poll every recorded body.
	var alert string
	deadline := time.After(5 * time.Second)
	for alert == "" {
		stub.mu.Lock()
		for _, b := range stub.bodies {
			text, _ := b["text"].(string)
			if strings.Contains(text, "pull/10") {
				alert = text
			}
		}
		stub.mu.Unlock()
		if alert != "" {
			break
		}
		select {
		case <-stub.arrived:
		case <-deadline:
			stub.mu.Lock()
			bodies := append([]map[string]any(nil), stub.bodies...)
			stub.mu.Unlock()
			t.Fatalf("the leapfrogged pr_review never alerted (bodies: %v)", bodies)
		}
	}
}

// TestStartDoesNotBlockOnUnreachableSlack pins the startup-availability
// finding: the rebuild pushes run on the notifier goroutine under a bounded
// deadline, so a stalled chat.update (unreachable Slack) never delays Start's
// return — the HTTP listener binds — and the run loop resumes after the push
// loop completes.
func TestStartDoesNotBlockOnUnreachableSlack(t *testing.T) {
	evtLog := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	mustPublish(t, ctx0, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "First", "s1", false, false)})
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	if err := threads.Put(ctx0, "s1", "C1", "100.0001", ""); err != nil {
		t.Fatal(err)
	}

	// A Slack stub whose FIRST request (the rebuild push) stalls until the
	// test releases it: with the pushes back on the Start critical path this
	// test would hang.
	gate := make(chan struct{})
	received := make(chan map[string]any, 8)
	var stall sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		stall.Do(func() { <-gate })
		body, _ := io.ReadAll(req.Body)
		var parsed map[string]any
		_ = json.Unmarshal(body, &parsed)
		received <- parsed
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true,"channel":"C1","ts":"100.0001"}`)
	}))
	defer srv.Close()

	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDone := make(chan struct{})
	go func() {
		n.Start(ctx)
		close(startDone)
	}()
	select {
	case <-startDone:
	case <-time.After(5 * time.Second):
		close(gate) // release the stalled handler so srv.Close can finish
		t.Fatal("Start blocked on the stalled rebuild push")
	}

	// Release the stalled push, then a live event drives the next update:
	// the notifier goroutine resumed after the push loop and streams.
	close(gate)
	select {
	case first := <-received:
		if text, _ := first["text"].(string); !strings.Contains(text, "#5") {
			t.Errorf("rebuild push = %q, want the rehydrated bullet", text)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("rebuild push never arrived")
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(6, "Sixth", "s1", false, false)})
	select {
	case second := <-received:
		if text, _ := second["text"].(string); !strings.Contains(text, "Sixth") {
			t.Errorf("post-push update = %q, want the live bullet appended", text)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the run loop never resumed after the rebuild pushes")
	}
}

// ---------- rootSummary tracker unit tests ----------

func TestRootSummaryBulletEscapesAndCapsTitle(t *testing.T) {
	s := newRootSummary()
	long := strings.Repeat("x", 400)
	s.noteIssueCreated("s1", "o/r", 5, "https://github.com/o/r/issues/5", "<b>"+long)
	text, changed := s.render("s1")
	if !changed {
		t.Fatal("fresh session must render as changed")
	}
	if !strings.Contains(text, "&lt;b&gt;") {
		t.Errorf("bullet title must be escaped: %q", text)
	}
	if strings.Contains(text, "<b>") {
		t.Errorf("unescaped mrkdwn leaked into the bullet: %q", text)
	}
	// Title capped like the issue_created alert line (256 runes).
	if !strings.Contains(text, "\u2026") {
		t.Errorf("giant title must be capped with an ellipsis: %q", text)
	}
	// Session name (recorded via session_updated) wins the header — and a
	// "Slack /plan" name renders the issue #664 shape: the stored name's
	// token becomes the bold "*Issue Planning*" title, the prompt and repo
	// follow unbolded, and the raw token never appears.
	s.noteSessionUpdated("s1", "", "Slack /plan: do the thing", "closed", "o/r", 0)
	text, _ = s.render("s1")
	if !strings.Contains(text, "*Issue Planning* \u2014 do the thing \u2014 o/r") {
		t.Errorf("header must render the Slack /plan session name as the Issue Planning title: %q", text)
	}
	if strings.Contains(text, "Slack /plan") {
		t.Errorf("the internal session-name token must not appear in the root: %q", text)
	}
}

func TestRootSummaryBounds(t *testing.T) {
	s := newRootSummary()
	// Bullet cap: the oldest bullet is dropped past maxRootBullets, and its
	// solve-session index entry goes with it (review on #576).
	s.noteIssueCreated("s1", "o/r", 1, "", "issue")
	s.noteSolveStarted("o/r", 1, "solveEvicted")
	for i := 1; i <= maxRootBullets+5; i++ {
		s.noteIssueCreated("s1", "o/r", i, "", "issue")
	}
	s.mu.Lock()
	n := len(s.sessions["s1"].bullets)
	if _, gone := s.byIssue[issueIndexKey("o/r", 1)]; gone {
		t.Error("evicted bullet must be removed from the issue index")
	}
	if _, gone := s.bySolve["solveEvicted"]; gone {
		t.Error("evicted bullet must be removed from the solve-session index")
	}
	s.mu.Unlock()
	if key := s.noteSessionUpdated("solveEvicted", "", "", "closed", "o/r", 1); key != "" {
		t.Errorf("session_updated for an evicted bullet's solve session returned %q, want \"\"", key)
	}
	if n != maxRootBullets {
		t.Errorf("bullet count = %d, want the cap %d", n, maxRootBullets)
	}
	// Session cap: the oldest session is evicted past maxRootSummaries.
	for i := 0; i < maxRootSummaries+5; i++ {
		s.noteIssueCreated(fmt.Sprintf("s%d", i), "o/r", 1000+i, "", "issue")
	}
	s.mu.Lock()
	if _, gone := s.sessions["s1"]; gone {
		t.Error("oldest session must be evicted")
	}
	if _, gone := s.byIssue[issueIndexKey("o/r", 1001)]; gone {
		t.Error("evicted session's bullets must leave the issue index")
	}
	s.mu.Unlock()
	// Issue indexing still resolves for a surviving session after eviction.
	if key := s.noteSolveStarted("o/r", 1000+maxRootSummaries+4, "sx"); key != fmt.Sprintf("s%d", maxRootSummaries+4) {
		t.Errorf("solve for a surviving bullet returned %q, want the newest session key", key)
	}
	if key := s.noteSolveStarted("o/r", 999999, "sy"); key != "" {
		t.Errorf("solve for an untracked issue returned %q, want \"\"", key)
	}
}

func TestRootSummaryBodyBudgetElidesOverflow(t *testing.T) {
	s := newRootSummary()
	// 80 max-width bullets are far past Slack's mrkdwn limit; the body
	// must stop at the budget and elide the rest into one "and N more"
	// line instead (review on #576).
	long := strings.Repeat("x", rootBulletTitleCap)
	for i := 1; i <= 80; i++ {
		s.noteIssueCreated("s1", "o/r", i, "", long)
	}
	text, changed := s.render("s1")
	if !changed {
		t.Fatal("fresh session must render as changed")
	}
	if len(text) > rootBodyBudget+200 {
		t.Errorf("rendered body = %d bytes, want within %d+%d", len(text), rootBodyBudget, 200)
	}
	if bullets := strings.Count(text, "\u2022 "); bullets >= 80 {
		t.Errorf("body must elide overflow bullets, saw %d of 80", bullets)
	}
	if !strings.Contains(text, "more issue(s)") {
		t.Errorf("elided body must carry the overflow line: %q", text)
	}
	if !strings.Contains(text, "<https://github.com/o/r/issues/1|#1>") {
		t.Error("the oldest bullet (kept first) must be #1")
	}
}

func TestRootSummaryNoMatchIsNoop(t *testing.T) {
	s := newRootSummary()
	if text, changed := s.render("nope"); text != "" || changed {
		t.Errorf("unmapped session render = (%q, %v), want (\"\", false)", text, changed)
	}
	if key := s.noteSolveStarted("o/r", 1, "sx"); key != "" {
		t.Errorf("solve for an untracked issue returned %q, want \"\"", key)
	}
	if key := s.noteSessionUpdated("sx", "", "", "closed", "o/r", 1); key != "" {
		t.Errorf("session update for an untracked issue returned %q, want \"\"", key)
	}
	if key := s.noteIssueCreated("", "o/r", 1, "", "t"); key != "" {
		t.Errorf("issue_created without a session returned %q, want \"\"", key)
	}
	if key := s.notePREvent("o/r", 0); key != "" {
		t.Errorf("PR event without an issue returned %q, want \"\"", key)
	}
}

// TestAuditRootGoesThroughSummaryPath: the planner_session_started root
// for a pre-release audit session (issue #589) is recorded under the
// session id by the notifier itself, so a HOLD issue_created for the same
// session then updates that root through the same noteIssueCreated /
// chat.update path as a /plan root — no separate audit summary shape.
func TestAuditRootGoesThroughSummaryPath(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "audit-1",
		Payload: plannerSessionStartedPayload("audit-1", "Pre-release audit (v1.2.3..HEAD)", "o/r")})
	waitForMapping(t, threads, "audit-1", "C1", tsAt(1))

	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r",
		Payload: issueCreatedPayload(9, "Fix the flake", "audit-1", false, false)})
	updates := waitForUpdates(t, stub, rootChatUpdatePath, 1)
	body, _ := updates[0]["text"].(string)
	if !strings.Contains(body, "Fix the flake") || !strings.Contains(body, "\u2022") {
		t.Fatalf("chat.update body missing the issue bullet: %q", body)
	}
	// The chat.update refresh re-renders the audit root with the shared
	// AuditRootText header (issue #665): bold "Pre-release audit", plain
	// repo and version range — identical to the initial root post.
	if header := strings.SplitN(body, "\n", 2)[0]; header != "*Pre-release audit* — o/r (v1.2.3..HEAD)" {
		t.Fatalf("chat.update header = %q, want %q", header, "*Pre-release audit* — o/r (v1.2.3..HEAD)")
	}
	if ts, _ := updates[0]["ts"].(string); ts != tsAt(1) {
		t.Fatalf("chat.update ts = %q, want %q — the audit root", ts, tsAt(1))
	}
}

// ---------- planner_session_started seeding (issue #586) ----------

// TestRootSummaryPlannerStartedSeedsHeader: a planner_session_started event
// seeds the tracker so the first issue_created bullet renders under the
// planner session's name (the /plan-shaped header), and the bullet update
// lands on the root the notifier posted for that session.
func TestRootSummaryPlannerStartedSeedsHeader(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "planner_session_started", Repo: "o/r", SessionID: "pl-1",
		Payload: plannerSessionStartedPayload("pl-1", "plan the work", "o/r"),
	})
	// Wait for the root post (and its thread mapping) before the issue
	// event: the chat.update below targets the ts the root post recorded.
	waitForMapping(t, threads, "pl-1", "C1", tsAt(1))

	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(7, "Do the thing", "pl-1", false, false),
	})
	ups := waitForUpdates(t, stub, rootChatUpdatePath, 1)
	text, _ := ups[0]["text"].(string)
	for _, want := range []string{
		"*plan the work* \u2014 o/r",
		"\u2022 <https://github.com/o/r/issues/7|#7> \u2014 Do the thing",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("root text %q missing %q", text, want)
		}
	}
}

// TestSlackPlanRootHeader pins the shared /plan root render (issue #664):
// "*Issue Planning* — <prompt> — <repo>", the repo segment omitted when
// empty, and escape-then-capped dynamic values (200 runes prompt, 256 repo).
func TestSlackPlanRootHeader(t *testing.T) {
	if got, want := SlackPlanRootHeader("do the thing", "o/r"), "*Issue Planning* \u2014 do the thing \u2014 o/r"; got != want {
		t.Errorf("header = %q, want %q", got, want)
	}
	if got, want := SlackPlanRootHeader("do the thing", ""), "*Issue Planning* \u2014 do the thing"; got != want {
		t.Errorf("empty repo = %q, want the repo segment omitted: %q", got, want)
	}
	got := SlackPlanRootHeader("<b>"+strings.Repeat("x", 400), strings.Repeat("<r>", 400))
	if strings.Contains(got, "<b>") || strings.Contains(got, "<r>") {
		t.Errorf("dynamic values must be escaped: %q", got)
	}
	if !strings.Contains(got, "\u2026") {
		t.Errorf("oversized prompt/repo must be capped with an ellipsis: %q", got)
	}
}

// TestSlackPlanSeedPreservesStoredName pins the cap reconciliation from
// the issue #664 review: slackbot.runPlan stores "Slack /plan: " + up to
// SlackPlanPromptCap prompt runes and posts the header from that same line,
// so the seed must keep the stored name intact (not re-cap it at the
// generic 200 runes) or the first chat.update would re-render a truncated
// prompt and visibly rewrite the root for long prompts.
func TestSlackPlanSeedPreservesStoredName(t *testing.T) {
	s := newRootSummary()
	promptLine := strings.Repeat("p", SlackPlanPromptCap)
	s.noteSessionStarted("s1", "Slack /plan: "+promptLine, "o/r")
	s.noteIssueCreated("s1", "o/r", 7, "", "Do the thing")
	text, changed := s.render("s1")
	if !changed {
		t.Fatal("render after issue_created = unchanged, want changed")
	}
	want := "*Issue Planning* \u2014 " + promptLine + " \u2014 o/r\n"
	if !strings.HasPrefix(text, want) {
		t.Errorf("header = %q, want the stored-name prompt seeded intact (%q prefix)", text, want)
	}
}

// TestSlackPlanHeaderRequiresDelimiter pins the issue #664 review finding:
// the header branch keys on the genuine "Slack /plan[: ...]" stored-name
// form, so a UI-created session merely starting with "Slack /plan" (e.g.
// "Slack /planetarium") renders through the generic name branch instead of
// having the prefix runes stripped as the internal token.
func TestSlackPlanHeaderRequiresDelimiter(t *testing.T) {
	for _, name := range []string{"Slack /planetarium", "Slack /planner"} {
		s := newRootSummary()
		s.noteSessionStarted("s1", name, "o/r")
		s.noteIssueCreated("s1", "o/r", 7, "", "Do the thing")
		text, changed := s.render("s1")
		if !changed {
			t.Fatalf("render after issue_created for %q = unchanged, want changed", name)
		}
		want := "*" + name + "* \u2014 o/r\n"
		if !strings.HasPrefix(text, want) {
			t.Errorf("header for %q = %q, want the generic name branch %q", name, text, want)
		}
	}
	// The genuine stored-name forms still take the /plan branch.
	for _, name := range []string{"Slack /plan: do the thing", "Slack /plan"} {
		if !isSlackPlanName(name) {
			t.Errorf("isSlackPlanName(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"Slack /planetarium", "not a plan", ""} {
		if isSlackPlanName(name) {
			t.Errorf("isSlackPlanName(%q) = true, want false", name)
		}
	}
}

// TestRootSummarySlackPlanRootHeader pins issue #664 end to end: a Slack
// /plan session (stored name "Slack /plan: <prompt>") seeded via
// planner_session_started and given a bullet renders its chat.update body
// with the "*Issue Planning* — <prompt> — <repo>" header — the same shape
// slackbot.runPlan posts — and never the internal "Slack /plan" token.
func TestRootSummarySlackPlanRootHeader(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	n, stub := newRootSummaryHarness(t, evtLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "s1",
		Payload: plannerSessionStartedPayload("s1", "Slack /plan: do the thing", "o/r")})
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fix the widget", "s1", false, false)})
	ups := waitForUpdates(t, stub, rootChatUpdatePath, 1)
	text, _ := ups[0]["text"].(string)
	if !strings.HasPrefix(text, "*Issue Planning* \u2014 do the thing \u2014 o/r\n") {
		t.Errorf("chat.update body = %q, want the *Issue Planning* header", text)
	}
	if strings.Contains(text, "Slack /plan") {
		t.Errorf("the internal session-name token must not appear in the root: %q", text)
	}
}

// TestNoteSessionStartedUnit: noteSessionStarted seeds (or refreshes) the
// tracked planner root without touching bullets, and caps the client-
// supplied name/repo (issue #586 review): header() renders both uncapped
// elsewhere in the budget (rootBodyBudget truncates only bullets), so an
// oversized seed must not reach the rendered body.
func TestNoteSessionStartedUnit(t *testing.T) {
	s := newRootSummary()
	if key := s.noteSessionStarted("", "x", "o/r"); key != "" {
		t.Errorf("empty session id returned %q, want \"\"", key)
	}
	key := s.noteSessionStarted("pl-1", "Plan the work", "o/r")
	if key != "pl-1" {
		t.Fatalf("key = %q, want pl-1", key)
	}
	if text, changed := s.render("pl-1"); text != "" || changed {
		t.Errorf("a bullet-less seeded session must not render, got (%q, %v)", text, changed)
	}
	s.noteIssueCreated("pl-1", "o/r", 7, "", "Do the thing")
	text, changed := s.render("pl-1")
	if !changed {
		t.Fatal("render after issue_created = unchanged, want changed")
	}
	for _, want := range []string{"*Plan the work* \u2014 o/r", "#7> \u2014 Do the thing"} {
		if !strings.Contains(text, want) {
			t.Errorf("rendered text %q missing %q", text, want)
		}
	}
	// A repeat seed keeps the first-observed name (matching the
	// session_updated name rule) and the repo, without duplicating entries.
	s.noteSessionStarted("pl-1", "renamed", "other/r")
	if text, _ := s.render("pl-1"); !strings.Contains(text, "*Plan the work* \u2014 o/r") {
		t.Errorf("repeat seed changed the header, got %q", text)
	}
}

// TestNoteSessionStartedCapsSeedValues: a create request carrying a
// multi-KB repo (the 1MB body cap is the only bound) must not push the
// rendered header past Slack's limits — the seed flattens and caps the
// name (200 runes) and repo (256 runes) like the header's other values.
func TestNoteSessionStartedCapsSeedValues(t *testing.T) {
	s := newRootSummary()
	s.noteSessionStarted("pl-1", strings.Repeat("n", 3000), strings.Repeat("r\n", 3000))
	s.noteIssueCreated("pl-1", "o/r", 1, "", "issue")
	text, changed := s.render("pl-1")
	if !changed {
		t.Fatal("render after issue_created = unchanged, want changed")
	}
	if r := []rune(strings.SplitN(text, "\n", 2)[0]); len(r) > 470 {
		t.Errorf("header line = %d runes, want the seeded name/repo capped", len(r))
	}
	if !strings.Contains(text, "\u2026") {
		t.Error("oversized seed must be truncated with an ellipsis")
	}
}

// ---------- fork lineage shares one root summary (issue #893) ----------

// waitForUpdateText blocks until some recorded request body to path
// contains want and returns the newest matching body.
func waitForUpdateText(t *testing.T, s *slackStub, path, want string) string {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		s.mu.Lock()
		var got string
		found := false
		for i, p := range s.paths {
			if p != path {
				continue
			}
			if text, _ := s.bodies[i]["text"].(string); strings.Contains(text, want) {
				got, found = text, true
			}
		}
		s.mu.Unlock()
		if found {
			return got
		}
		select {
		case <-s.arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for a request to %s containing %q", path, want)
		}
	}
}

// TestRootSummaryForkIssueCreatedPreservesParentRoot: a forked planner
// session inheriting the parent's Slack root (forkSession copies the
// ThreadStore mapping, issue #780) reports a follow-up issue — the shared
// root's chat.update must keep the parent's seeded header and every prior
// bullet (including merged ✅ state) and append the fork's new bullet,
// instead of collapsing the root to the fork's single bullet (issue #893).
func TestRootSummaryForkIssueCreatedPreservesParentRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	n, stub := newRootSummaryHarness(t, evtLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := n.threads.Put(ctx, "fork1", "C1", "100.0001", ""); err != nil {
		t.Fatal(err)
	}
	n.Start(ctx)

	// Parent plan: seeded /plan header plus three planned issues, the
	// first two merged (✅).
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "s1",
		Payload: plannerSessionStartedPayload("s1", "Slack /plan: do the thing", "o/r")})
	for _, iss := range []struct {
		num   int
		title string
	}{{5, "Fifth"}, {6, "Sixth"}, {7, "Seventh"}} {
		mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
			Payload: issueCreatedPayload(iss.num, iss.title, "s1", false, false)})
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "solve5",
		Payload: solveStartedPayload(5, "solve5")})
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_merged", Repo: "o/r",
		Payload: prHeadPayload(9, "merged", "bot/issue-5")})
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_merged", Repo: "o/r",
		Payload: prHeadPayload(10, "merged", "bot/issue-6")})

	// The fork reports a follow-up issue onto the shared root.
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "fork1",
		Payload: issueCreatedPayload(8, "Eighth", "fork1", false, false)})

	text := waitForUpdateText(t, stub, rootChatUpdatePath, "#8>")
	if !strings.HasPrefix(text, "*Issue Planning* \u2014 do the thing \u2014 o/r\n") {
		t.Errorf("fork update lost the parent header: %q", text)
	}
	for _, want := range []string{
		"\u2022 " + emojiDone + " <https://github.com/o/r/issues/5|#5> \u2014 Fifth",
		"\u2022 " + emojiDone + " <https://github.com/o/r/issues/6|#6> \u2014 Sixth",
		"\u2022 <https://github.com/o/r/issues/7|#7> \u2014 Seventh",
		"\u2022 <https://github.com/o/r/issues/8|#8> \u2014 Eighth",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("fork update %q missing %q", text, want)
		}
	}
	if got := strings.Count(text, "\u2022 "); got != 4 {
		t.Errorf("fork update has %d bullets, want 4 (parent's three + the fork's): %q", got, text)
	}
	// Planning order survives the fold: #5 < #6 < #7 < #8.
	prev := -1
	for _, ref := range []string{"#5>", "#6>", "#7>", "#8>"} {
		i := strings.Index(text, ref)
		if i < 0 || i <= prev {
			t.Fatalf("bullets out of order at %q: %q", ref, text)
		}
		prev = i
	}
}

// TestRootSummaryForkLineageStateEventsShareRoot: solve_started on a
// parent issue and pr_merged on a fork issue update the same shared root
// without clobbering each other's emoji state (issue #893).
func TestRootSummaryForkLineageStateEventsShareRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	n, stub := newRootSummaryHarness(t, evtLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := n.threads.Put(ctx, "fork1", "C1", "100.0001", ""); err != nil {
		t.Fatal(err)
	}
	n.Start(ctx)

	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Parent issue", "s1", false, false)})
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "fork1",
		Payload: issueCreatedPayload(6, "Fork issue", "fork1", false, false)})
	// Solve on the parent's issue, merge on the fork's issue: both flips
	// land on the one shared bucket.
	mustPublish(t, ctx, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "solve5",
		Payload: solveStartedPayload(5, "solve5")})
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_merged", Repo: "o/r",
		Payload: prHeadPayload(9, "merged", "bot/issue-6")})

	text := waitForUpdateText(t, stub, rootChatUpdatePath, emojiDone)
	for _, want := range []string{
		"\u2022 " + emojiSolving + " <https://github.com/o/r/issues/5|#5> \u2014 Parent issue",
		"\u2022 " + emojiDone + " <https://github.com/o/r/issues/6|#6> \u2014 Fork issue",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("shared root update %q missing %q", text, want)
		}
	}
	if got := strings.Count(text, "\u2022 "); got != 2 {
		t.Errorf("shared root has %d bullets, want 2: %q", got, text)
	}
}

// TestRootSummaryRehydrateForkLineageMergesOnce: the startup rehydrate
// (issue #597) replays interleaved parent + fork events sharing one
// (ch, ts) in the ThreadStore and must rebuild a single merged root — the
// original header plus all bullets with their state — pushing exactly once
// (issue #893).
func TestRootSummaryRehydrateForkLineageMergesOnce(t *testing.T) {
	evtLog := events.NewMemoryEventLog(1000)
	ctx0 := context.Background()
	mustPublish(t, ctx0, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "s1",
		Payload: plannerSessionStartedPayload("s1", "Slack /plan: do the thing", "o/r")})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fifth", "s1", false, false)})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "fork1",
		Payload: issueCreatedPayload(6, "Sixth", "fork1", false, false)})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "solve_started", Repo: "o/r", SessionID: "solve5",
		Payload: solveStartedPayload(5, "solve5")})
	mustPublish(t, ctx0, evtLog, events.Event{Type: "pr_merged", Repo: "o/r",
		Payload: prHeadPayload(9, "merged", "bot/issue-5")})

	// Both sessions map to the one /plan root (fork inherits it, issue #780).
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	for _, key := range []string{"s1", "fork1"} {
		if err := threads.Put(ctx0, key, "C1", "100.0001", ""); err != nil {
			t.Fatal(err)
		}
	}
	stub, srv := newSlackStub(t)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	if cnt := stub.countUpdates(rootChatUpdatePath); cnt != 1 {
		// Poll once so a missing push does not fail before the rebuild runs.
		waitForUpdates(t, stub, rootChatUpdatePath, 1)
		if cnt = stub.countUpdates(rootChatUpdatePath); cnt != 1 {
			t.Fatalf("chat.update count = %d, want exactly 1 (one merged root per fork lineage)", cnt)
		}
	}
	stub.mu.Lock()
	var text string
	for i, p := range stub.paths {
		if p == rootChatUpdatePath {
			text, _ = stub.bodies[i]["text"].(string)
		}
	}
	stub.mu.Unlock()
	if !strings.HasPrefix(text, "*Issue Planning* \u2014 do the thing \u2014 o/r\n") {
		t.Errorf("rehydrated root lost the seeded header: %q", text)
	}
	for _, want := range []string{
		"\u2022 " + emojiDone + " <https://github.com/o/r/issues/5|#5> \u2014 Fifth",
		"\u2022 <https://github.com/o/r/issues/6|#6> \u2014 Sixth",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("rehydrated root %q missing %q", text, want)
		}
	}
	// One canonical bucket per Slack root, not one per session (issue #893).
	if keys := n.summaries.keysWithBullets(); len(keys) != 1 || keys[0] != threadRootKey("C1", "100.0001") {
		t.Errorf("rehydrated keys = %v, want the single canonical thread root", keys)
	}
}

// TestRootSummaryPreThreadSeedMigratesToThreadRoot: maintainRootSummary can
// seed the tracker under the raw session id before the thread mapping
// exists (rootPlannerSession records it after the root post). The mapping
// then appears (parent + fork both mapped to it) and subsequent issue
// events must migrate the header into the canonical thread bucket — one
// shared root carrying the seeded header and every bullet (issue #893).
func TestRootSummaryPreThreadSeedMigratesToThreadRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// The planner session roots through the notifier: the tracker seeds
	// under the raw session id first, the mapping is recorded after.
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_session_started", Repo: "o/r", SessionID: "pl-1",
		Payload: plannerSessionStartedPayload("pl-1", "plan the work", "o/r")})
	waitForMapping(t, threads, "pl-1", "C1", tsAt(1))
	// The fork inherits the mapping (issue #780).
	if err := threads.Put(ctx, "fork-1", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}

	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(5, "Fifth", "pl-1", false, false)})
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "fork-1",
		Payload: issueCreatedPayload(6, "Sixth", "fork-1", false, false)})

	text := waitForUpdateText(t, stub, rootChatUpdatePath, "#6>")
	for _, want := range []string{
		"*plan the work* \u2014 o/r",
		"\u2022 <https://github.com/o/r/issues/5|#5> \u2014 Fifth",
		"\u2022 <https://github.com/o/r/issues/6|#6> \u2014 Sixth",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("migrated root %q missing %q", text, want)
		}
	}
	// The raw pre-thread bucket migrated into the canonical one: nothing
	// is tracked under the raw session id anymore.
	if text, _ := n.summaries.render("pl-1"); text != "" {
		t.Errorf("pre-thread bucket must migrate into the canonical root, got %q", text)
	}
}

// TestRootSummarySessionUpdatedFillsNameAfterThreadMigration: the
// session_updated best-effort header name fill must probe the canonical
// (thread:) bucket key — once an earlier event migrated the bucket off the
// raw planner session id, the raw-id lookup always misses and the name can
// never be picked up (review on #893).
func TestRootSummarySessionUpdatedFillsNameAfterThreadMigration(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Seed a bullet under the raw session id with no planner_session_started
	// seed, so the bucket has no header name yet.
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(5, "Fifth", "pl-1", false, false)})
	waitForMapping(t, threads, "pl-1", "C1", tsAt(1))
	if err := threads.Put(ctx, "fork-1", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}

	// A fork-side issue_created migrates the bucket into the canonical
	// thread key: the raw planner session id no longer keys it.
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "fork-1",
		Payload: issueCreatedPayload(6, "Sixth", "fork-1", false, false)})
	waitForUpdateText(t, stub, rootChatUpdatePath, "#6>")

	// A session_updated now carries the session name (a late Slack /plan
	// name). The fill must find the bucket under its canonical key and the
	// next chat.update must render the named header.
	nb, err := json.Marshal(map[string]any{
		"type": "session_updated",
		"session": map[string]any{"session_id": "pl-1", "session_name": "Slack /plan: do the thing",
			"status": "closed", "repo": "o/r", "issue_number": 5},
	})
	if err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", Repo: "o/r", SessionID: "pl-1", Payload: nb})

	text := waitForUpdateText(t, stub, rootChatUpdatePath, "*Issue Planning*")
	if !strings.HasPrefix(text, "*Issue Planning* \u2014 do the thing \u2014 o/r\n") {
		t.Errorf("session_updated name fill lost after thread migration: %q", text)
	}
	for _, want := range []string{
		"\u2022 <https://github.com/o/r/issues/5|#5> \u2014 Fifth",
		"\u2022 <https://github.com/o/r/issues/6|#6> \u2014 Sixth",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("post-migration update %q missing %q", text, want)
		}
	}
}

// TestRootSummaryStaleRerootMigratesCanonicalBucket: the alert path's
// stale-thread recovery re-posts a fresh top-level root and recordThread()
// re-Puts the session mapping with a new ts. The accumulated canonical
// bucket must migrate from the dead (ch, OLDTS) key to the new
// (ch, NEWTS) key — one bucket under the re-rooted root carrying the prior
// bullets and their state — instead of orphaning it and restarting the
// summary empty (issue #893 review).
func TestRootSummaryStaleRerootMigratesCanonicalBucket(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// The planner session's root lives under the old ts; a bullet
	// accumulates there.
	if err := threads.Put(ctx, "pl-1", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(5, "Fifth", "pl-1", false, false)})
	waitForUpdateText(t, stub, rootChatUpdatePath, "#5>")

	// The alert path's stale-thread re-root: a fresh root post refreshes
	// the mapping to a new ts (recordThread in notify.go).
	if err := threads.Put(ctx, "pl-1", "C1", tsAt(9), ""); err != nil {
		t.Fatal(err)
	}

	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(6, "Sixth", "pl-1", false, false)})

	text := waitForUpdateText(t, stub, rootChatUpdatePath, "#6>")
	// The migrated body keeps the pre-re-root bullet and renders onto the
	// re-rooted root's ts, not the dead one.
	for _, want := range []string{
		"\u2022 <https://github.com/o/r/issues/5|#5> \u2014 Fifth",
		"\u2022 <https://github.com/o/r/issues/6|#6> \u2014 Sixth",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("re-rooted summary %q missing %q", text, want)
		}
	}
	stub.mu.Lock()
	var pushedTS string
	for i, p := range stub.paths {
		if p != rootChatUpdatePath {
			continue
		}
		if body, _ := stub.bodies[i]["text"].(string); strings.Contains(body, "#6>") {
			if ts, _ := stub.bodies[i]["ts"].(string); ts != "" {
				pushedTS = ts
			}
		}
	}
	stub.mu.Unlock()
	if pushedTS != tsAt(9) {
		t.Errorf("post-re-root chat.update targeted ts %q, want %q", pushedTS, tsAt(9))
	}
	// The dead-ts bucket is gone and exactly one canonical bucket remains.
	if got, _ := n.summaries.render(threadRootKey("C1", tsAt(1))); got != "" {
		t.Errorf("dead-ts bucket must migrate, still holds %q", got)
	}
	if keys := n.summaries.keysWithBullets(); len(keys) != 1 || keys[0] != threadRootKey("C1", tsAt(9)) {
		t.Errorf("keys = %v, want the single re-rooted canonical key", keys)
	}
}

// waitForUpdateAtTS blocks until some recorded request body to path has ts
// want and its text contains wantSub; returns the newest matching text.
func waitForUpdateAtTS(t *testing.T, s *slackStub, path, want, wantSub string) string {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		s.mu.Lock()
		var got string
		found := false
		for i, p := range s.paths {
			if p != path {
				continue
			}
			if ts, _ := s.bodies[i]["ts"].(string); ts != want {
				continue
			}
			if text, _ := s.bodies[i]["text"].(string); strings.Contains(text, wantSub) {
				got, found = text, true
			}
		}
		s.mu.Unlock()
		if found {
			return got
		}
		select {
		case <-s.arrived:
		case <-deadline:
			t.Fatalf("timed out waiting for a request to %s at ts %q containing %q", path, want, wantSub)
		}
	}
}

// expectNoUpdateWithText fails if any recorded request body to path has ts
// want and its text contains wantSub (a zombie push to a dead root).
func expectNoUpdateWithText(t *testing.T, s *slackStub, path, want, wantSub string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, p := range s.paths {
		if p != path {
			continue
		}
		if ts, _ := s.bodies[i]["ts"].(string); ts != want {
			continue
		}
		if text, _ := s.bodies[i]["text"].(string); strings.Contains(text, wantSub) {
			t.Fatalf("unexpected request to %s at ts %q containing %q: %v", path, want, wantSub, s.bodies[i])
		}
	}
}

// TestRootSummaryStaleRerootNoopRepeatRepublishesBody: the bucket rename
// on a stale-thread re-root moves state to a DIFFERENT Slack root message,
// so the preserved "rendered" body (last pushed to the dead root) must be
// reset — otherwise a migrating event that changes no content (an identical
// issue_created repeat) compares equal, pushes nothing, and the freshly
// re-rooted root never receives a summary body (review on #893).
func TestRootSummaryStaleRerootNoopRepeatRepublishesBody(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	if err := threads.Put(ctx, "pl-1", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(5, "Fifth", "pl-1", false, false)})
	waitForUpdateText(t, stub, rootChatUpdatePath, "#5>")
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(6, "Sixth", "pl-1", false, false)})
	waitForUpdateText(t, stub, rootChatUpdatePath, "#6>")

	// Stale-thread re-root: the mapping flips to a fresh ts.
	if err := threads.Put(ctx, "pl-1", "C1", tsAt(9), ""); err != nil {
		t.Fatal(err)
	}

	// An identical repeat of issue #6 changes no content: only the bucket
	// key moves (dead ts1 -> ts9). The re-rooted root must still receive
	// the full body via a re-render, not a text==rendered no-op.
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(6, "Sixth", "pl-1", false, false)})
	text := waitForUpdateAtTS(t, stub, rootChatUpdatePath, tsAt(9), "#6>")
	for _, want := range []string{
		"\u2022 <https://github.com/o/r/issues/5|#5> \u2014 Fifth",
		"\u2022 <https://github.com/o/r/issues/6|#6> \u2014 Sixth",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("no-op repeat re-push at the re-rooted ts %q missing %q", text, want)
		}
	}
}

// TestRootSummaryForkSiblingJoinsLiveRootAfterStaleReroot: the alert path's
// stale-thread recovery migrates EVERY live row off the dead (ch, ts) in
// the ThreadStore itself (migrateThreadSiblings, review on #893), so a fork
// sibling's next event resolves to the live re-rooted thread directly — no
// in-memory redirect state is needed and the shared bucket folds into the
// re-rooted root instead of re-seeding a zombie under the dead key whose
// chat.update always fails stale.
func TestRootSummaryForkSiblingJoinsLiveRootAfterStaleReroot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// Planner and fork share one /plan root (the fork inherits the
	// mapping, issue #780); both bullets accumulate in the one bucket.
	for _, key := range []string{"pl-1", "fork-1"} {
		if err := threads.Put(ctx, key, "C1", tsAt(1), ""); err != nil {
			t.Fatal(err)
		}
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(5, "Fifth", "pl-1", false, false)})
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "fork-1",
		Payload: issueCreatedPayload(6, "Sixth", "fork-1", false, false)})
	waitForUpdateText(t, stub, rootChatUpdatePath, "#6>")

	// Stale-thread re-root: as deliver's recovery now does, migrate every
	// live row off the dead ts onto the fresh root (pl-1's own row via
	// recordThread, the fork sibling via migrateThreadSiblings).
	if err := threads.Put(ctx, "pl-1", "C1", tsAt(9), ""); err != nil {
		t.Fatal(err)
	}
	if err := threads.Put(ctx, "fork-1", "C1", tsAt(9), ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(7, "Seventh", "pl-1", false, false)})
	waitForUpdateAtTS(t, stub, rootChatUpdatePath, tsAt(9), "#7>")

	// fork-1 resolves the migrated row and joins the live re-rooted bucket.
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "fork-1",
		Payload: issueCreatedPayload(8, "Eighth", "fork-1", false, false)})
	text := waitForUpdateAtTS(t, stub, rootChatUpdatePath, tsAt(9), "#8>")
	for _, want := range []string{
		"\u2022 <https://github.com/o/r/issues/5|#5> \u2014 Fifth",
		"\u2022 <https://github.com/o/r/issues/6|#6> \u2014 Sixth",
		"\u2022 <https://github.com/o/r/issues/7|#7> \u2014 Seventh",
		"\u2022 <https://github.com/o/r/issues/8|#8> \u2014 Eighth",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("fork sibling's post-reroot update at the live ts %q missing %q", text, want)
		}
	}
	// No zombie push ever targeted the dead root with the sibling's bullet.
	expectNoUpdateWithText(t, stub, rootChatUpdatePath, tsAt(1), "#8>")
	// Exactly one bucket, under the live re-rooted key.
	if keys := n.summaries.keysWithBullets(); len(keys) != 1 || keys[0] != threadRootKey("C1", tsAt(9)) {
		t.Errorf("keys = %v, want the single live re-rooted canonical key", keys)
	}
}

// TestRootSummaryRawKeyGuardedBucketSurvivesStaleReroot pins the shared fold
// path (review on #894): updateRoot's raw-key guard must record the canonical
// key exactly like canonicalRootKey does. Without the registration, a bucket
// the guard folded (the path a transient upstream lookup error leaves behind)
// keeps no remembered canonical key, so a later stale-thread re-root sees
// prev == "" and cannot detect the drift — the folded bucket stays orphaned
// under the dead ts and the re-rooted root restarts empty.
func TestRootSummaryRawKeyGuardedBucketSurvivesStaleReroot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx := context.Background()

	// The first bullet lands while the session has no thread mapping:
	// canonicalRootKey falls back to the raw session id, and the bucket
	// seeds there.
	if key := n.applyRootEvent(ctx, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(5, "Fifth", "pl-1", false, false)}); key != "pl-1" {
		t.Fatalf("applyRootEvent key = %q, want the raw session id (unmapped fallback)", key)
	}
	if text, _ := n.summaries.render("pl-1"); text == "" {
		t.Fatal("the unmapped fallback must seed the bucket under the raw session id")
	}

	// The mapping appears, but the bucket stayed under the raw key (the
	// transient upstream lookup error the guard exists for): updateRoot's
	// raw-key guard folds it into the canonical thread: key AND records the
	// canonical key for future drift detection.
	if err := threads.Put(ctx, "pl-1", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}
	n.updateRoot(ctx, "pl-1")
	if keys := n.summaries.keysWithBullets(); len(keys) != 1 || keys[0] != threadRootKey("C1", tsAt(1)) {
		t.Fatalf("after the guard fold, keys = %v, want the single canonical key", keys)
	}

	// Stale-thread re-root: the mapping flips to a fresh ts. Because the
	// guard recorded the canonical key, canonicalRootKey detects the drift
	// and migrates the folded bucket onto the re-rooted root instead of
	// orphaning it under the dead ts.
	if err := threads.Put(ctx, "pl-1", "C1", tsAt(9), ""); err != nil {
		t.Fatal(err)
	}
	key := n.applyRootEvent(ctx, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(6, "Sixth", "pl-1", false, false)})
	if key != threadRootKey("C1", tsAt(9)) {
		t.Fatalf("applyRootEvent key = %q, want the re-rooted canonical key", key)
	}
	n.updateRoot(ctx, key)

	// The migrated body keeps the guard-folded bullet and pushes onto the
	// re-rooted root's ts, never the dead one.
	text := waitForUpdateAtTS(t, stub, rootChatUpdatePath, tsAt(9), "#6>")
	for _, want := range []string{
		"\u2022 <https://github.com/o/r/issues/5|#5> \u2014 Fifth",
		"\u2022 <https://github.com/o/r/issues/6|#6> \u2014 Sixth",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("re-rooted summary %q missing %q", text, want)
		}
	}
	if keys := n.summaries.keysWithBullets(); len(keys) != 1 || keys[0] != threadRootKey("C1", tsAt(9)) {
		t.Errorf("keys = %v, want the single re-rooted canonical key (dead-ts bucket must not survive)", keys)
	}
}

// TestRootSummarySolveSideEventsAfterStaleRerootReachLiveRoot: a
// stale-thread re-root in deliver() is followed SOLELY by solve-side
// events (solve_started, pr_merged — no planner-side event re-canonicalizes
// the session). Those events return the bullet's recorded owner directly
// (no canonicalRootKey), so the re-root source must migrate the in-memory
// bucket alongside the ThreadStore rows: otherwise updateRoot keeps
// pushing to the dead (ch, ts), hits errStaleThread, and marks the DEAD
// bucket rendered, stranding the freshly re-rooted root without a summary
// (review on #894). The stub also rejects chat.update at the dead ts
// (message_not_found), so a zombie push can never masquerade as success.
func TestRootSummarySolveSideEventsAfterStaleRerootReachLiveRoot(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	var mu sync.Mutex
	var paths []string
	var bodies []map[string]any
	arrived := make(chan struct{}, 128)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		raw, _ := io.ReadAll(req.Body)
		var parsed map[string]any
		_ = json.Unmarshal(raw, &parsed)
		mu.Lock()
		paths = append(paths, req.URL.Path)
		bodies = append(bodies, parsed)
		mu.Unlock()
		select {
		case arrived <- struct{}{}:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		_, hasTS := parsed["thread_ts"]
		switch {
		case req.URL.Path == rootChatUpdatePath:
			if ts, _ := parsed["ts"].(string); ts == tsAt(1) {
				// The dead root is gone: a chat.update to it never succeeds.
				_, _ = w.Write([]byte(`{"ok":false,"error":"message_not_found"}`))
				return
			}
			_, _ = w.Write([]byte(`{"ok":true,"channel":"C1","ts":"` + tsAt(2) + `"}`))
		case hasTS:
			// The stored thread_ts is stale: reject the threaded post.
			_, _ = w.Write([]byte(`{"ok":false,"error":"msg_ts"}`))
		default:
			// The re-root's fresh top-level post lands at tsAt(2).
			_, _ = w.Write([]byte(`{"ok":true,"channel":"C1","ts":"` + tsAt(2) + `"}`))
		}
	}))
	t.Cleanup(srv.Close)

	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	if err := threads.Put(context.Background(), "pl-1", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}
	// needs-attention only: solve_started / pr_merged run root-summary
	// maintenance only (no alert delivery); the session_updated is the
	// re-root trigger.
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "needs-attention", func(c *Config) { c.ThreadStore = threads })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	textOf := func(m map[string]any) string { s, _ := m["text"].(string); return s }
	waitUpdate := func(what string, match func(i int, path string, body map[string]any) bool) {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			mu.Lock()
			found := false
			for i := range paths {
				if match(i, paths[i], bodies[i]) {
					found = true
					break
				}
			}
			mu.Unlock()
			if found {
				return
			}
			select {
			case <-arrived:
			case <-deadline:
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}
	isUpdateAtTS := func(path string, body map[string]any, want string) bool {
		return path == rootChatUpdatePath && body["ts"] == want
	}

	// Seed the canonical bucket under the original root: the doomed
	// chat.update at tsAt(1) is the pre-re-root push.
	mustPublish(t, ctx, evtLog, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "pl-1",
		Payload: issueCreatedPayload(5, "Fifth", "pl-1", false, false)})
	waitUpdate("the seeded bullet's chat.update", func(i int, path string, body map[string]any) bool {
		return isUpdateAtTS(path, body, tsAt(1)) && strings.Contains(textOf(body), "#5>")
	})

	// Stale-thread re-root: the threaded alert post is rejected, the fresh
	// top-level root lands at tsAt(2), and the re-root source must migrate
	// the bucket AND push the summary onto the live root immediately.
	mustPublish(t, ctx, evtLog, events.Event{Type: "session_updated", SessionID: "pl-1",
		Payload: sessionUpdatedPayload(t, "pl-1", "needs-attention")})
	waitUpdate("the re-rooted root's immediate summary push", func(i int, path string, body map[string]any) bool {
		return isUpdateAtTS(path, body, tsAt(2)) && strings.Contains(textOf(body), "#5>")
	})

	// Solve-side events only: solve_started flips the bullet to the solving
	// emoji and pr_merged to done — both on the LIVE re-rooted ts.
	mustPublish(t, ctx, evtLog, events.Event{Type: "solve_started", Repo: "o/r",
		Payload: solveStartedPayload(5, "sv-1")})
	waitUpdate("solve_started's summary push", func(i int, path string, body map[string]any) bool {
		return isUpdateAtTS(path, body, tsAt(2)) && strings.Contains(textOf(body), emojiSolving)
	})
	mustPublish(t, ctx, evtLog, events.Event{Type: "pr_merged", Repo: "o/r",
		Payload: prHeadPayload(9, "merged", "bot/issue-5")})
	waitUpdate("pr_merged's summary push", func(i int, path string, body map[string]any) bool {
		return isUpdateAtTS(path, body, tsAt(2)) && strings.Contains(textOf(body), emojiDone)
	})

	// No zombie push: after the first chat.update to the live root, no
	// chat.update may ever target the dead ts again.
	mu.Lock()
	liveIdx := -1
	for i := range paths {
		if isUpdateAtTS(paths[i], bodies[i], tsAt(2)) {
			liveIdx = i
			break
		}
	}
	for i := liveIdx + 1; i < len(paths); i++ {
		if isUpdateAtTS(paths[i], bodies[i], tsAt(1)) {
			mu.Unlock()
			t.Fatalf("chat.update to the dead ts %q after the re-root: %v", tsAt(1), bodies[i])
		}
	}
	mu.Unlock()
	// The bucket lives under the live canonical key only.
	if got, _ := n.summaries.render(threadRootKey("C1", tsAt(1))); got != "" {
		t.Errorf("dead-ts bucket must be empty after the re-root, holds %q", got)
	}
	if keys := n.summaries.keysWithBullets(); len(keys) != 1 || keys[0] != threadRootKey("C1", tsAt(2)) {
		t.Errorf("keys = %v, want the single re-rooted canonical key", keys)
	}
}

// TestRootSummaryStaleCanonicalChatUpdateRehomesOnce: the
// belt-and-suspenders guard in updateRoot's errStaleThread branch (review
// on #894) for a thread row re-Put by a writer OUTSIDE deliver's
// stale-thread recovery. A solve-side event returns the dead canonical key
// as the bullet owner; the chat.update to it is rejected as stale, but the
// session's ThreadStore row now resolves to a fresh live root — updateRoot
// must fold the bucket onto that key and retry the push exactly once,
// instead of stranding the summary on the dead root.
func TestRootSummaryStaleCanonicalChatUpdateRehomesOnce(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	var mu sync.Mutex
	var bodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		raw, _ := io.ReadAll(req.Body)
		var parsed map[string]any
		_ = json.Unmarshal(raw, &parsed)
		mu.Lock()
		bodies = append(bodies, parsed)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if req.URL.Path == rootChatUpdatePath {
			if ts, _ := parsed["ts"].(string); ts == tsAt(1) {
				// The original root is gone; only the re-homed live root
				// accepts a chat.update.
				_, _ = w.Write([]byte(`{"ok":false,"error":"message_not_found"}`))
				return
			}
		}
		_, _ = w.Write([]byte(`{"ok":true,"channel":"C1","ts":"1700000000.000100"}`))
	}))
	t.Cleanup(srv.Close)

	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	if err := threads.Put(context.Background(), "s1", "C1", tsAt(1), ""); err != nil {
		t.Fatal(err)
	}
	// No Start(): drive applyRootEvent/updateRoot directly (the sibling
	// guard test's style) so the external re-Put lands deterministically
	// between the seed push and the solve-side event.
	n := newBotTestNotifier(t, evtLog, srv.URL+"/api/", "", func(c *Config) { c.ThreadStore = threads })
	ctx := context.Background()

	// Seed the canonical bucket under the original root and push it: the
	// chat.update at tsAt(1) is rejected stale, but the row still resolves
	// there, so the guard correctly does NOT rehome — the body is marked
	// rendered on the dead bucket.
	key := n.applyRootEvent(ctx, events.Event{Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fifth", "s1", false, false)})
	if key != threadRootKey("C1", tsAt(1)) {
		t.Fatalf("applyRootEvent key = %q, want the canonical dead key", key)
	}
	n.updateRoot(ctx, key)
	mu.Lock()
	if len(bodies) != 1 || bodies[0]["ts"] != tsAt(1) {
		mu.Unlock()
		t.Fatalf("seed push bodies = %v, want a single chat.update at %q", bodies, tsAt(1))
	}
	mu.Unlock()

	// An external writer (outside deliver's stale-thread recovery) re-Puts
	// the thread row onto a fresh root.
	if err := threads.Put(ctx, "s1", "C1", tsAt(9), ""); err != nil {
		t.Fatal(err)
	}

	// A solve-side event returns the dead canonical key as the owner: the
	// chat.update to tsAt(1) is rejected stale, and the guard must fold and
	// retry exactly once onto tsAt(9) — bounded, no loop.
	solveKey := n.applyRootEvent(ctx, events.Event{Type: "solve_started", Repo: "o/r",
		Payload: solveStartedPayload(5, "sv-1")})
	if solveKey != key {
		t.Fatalf("solve_started owner = %q, want the dead canonical key %q", solveKey, key)
	}
	n.updateRoot(ctx, solveKey)

	mu.Lock()
	retries := 0
	var retryText string
	for _, b := range bodies {
		if ts, _ := b["ts"].(string); ts == tsAt(9) {
			retries++
			retryText, _ = b["text"].(string)
		}
	}
	mu.Unlock()
	if retries != 1 {
		t.Fatalf("rehome retry count = %d, want exactly 1 (bounded, no loop)", retries)
	}
	if !strings.Contains(retryText, emojiSolving) || !strings.Contains(retryText, "#5>") {
		t.Fatalf("rehome retry body = %q, want the solving bullet", retryText)
	}
	if got, _ := n.summaries.render(threadRootKey("C1", tsAt(1))); got != "" {
		t.Errorf("dead-ts bucket must fold away, holds %q", got)
	}
	if keys := n.summaries.keysWithBullets(); len(keys) != 1 || keys[0] != threadRootKey("C1", tsAt(9)) {
		t.Errorf("keys = %v, want the single re-homed canonical key", keys)
	}
}

// TestRootSummaryRejectsThreadShapedSessionID: POST /api/board/issues
// accepts an arbitrary client-supplied session_id (only TrimSpace-
// validated; unknown sessions pass through under enforceAuthz), so an
// issue_created / session_updated can carry a raw string shaped like
// thread:<ch>|<ts> (issue #894 review). canonicalRootKey must fail closed
// on that shape: it cannot seed or mutate a canonical bucket — including
// the bucket of a real /plan root whose canonical key the id copies —
// and updateRoot must never chat.update to an (ch, ts) riding inside a
// client-supplied session id without a ThreadStore lookup.
func TestRootSummaryRejectsThreadShapedSessionID(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	n, stub := newRootSummaryHarness(t, evtLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n.Start(ctx)

	// A legitimate planner bullet: the C1 @ 100.0001 bucket exists under
	// its canonical key.
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: "s1",
		Payload: issueCreatedPayload(5, "Fifth", "s1", false, false),
	})
	waitForUpdateText(t, stub, rootChatUpdatePath, "#5>")
	canonical := threadRootKey("C1", "100.0001")
	before, _ := n.summaries.render(canonical)
	if !strings.Contains(before, "#5>") {
		t.Fatalf("canonical bucket missing seeded bullet: %q", before)
	}

	// Unit-level guard: canonicalRootKey rejects the canonical key shape
	// outright, mapped or not.
	if got := n.canonicalRootKey(ctx, canonical); got != "" {
		t.Errorf("canonicalRootKey(%q) = %q, want \"\" (fail closed)", canonical, got)
	}

	// 1. A session_id copying an existing canonical key must not mutate
	// that bucket with an extra bullet.
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: canonical,
		Payload: issueCreatedPayload(7, "Hijacked", canonical, false, false),
	})
	// 2. A canonical-shaped id unknown to ThreadStore must not seed a new
	// bucket nor drive chat.update to the (ch, ts) it carries.
	forged := threadRootKey("C2", "999.9999")
	if got := n.canonicalRootKey(ctx, forged); got != "" {
		t.Errorf("canonicalRootKey(%q) = %q, want \"\" (fail closed)", forged, got)
	}
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "issue_created", Repo: "o/r", SessionID: forged,
		Payload: issueCreatedPayload(8, "Forged", forged, false, false),
	})
	// 3. A session_updated with a canonical-shaped id must not fall back
	// from the empty nameKey to the raw id (which would seed a bucket
	// under the canonical namespace).
	nb, err := json.Marshal(map[string]any{
		"type": "session_updated",
		"session": map[string]any{"session_id": forged, "session_name": "Impostor",
			"status": "needs-attention", "repo": "o/r", "issue_number": 9},
	})
	if err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "session_updated", Repo: "o/r", SessionID: forged, Payload: nb,
	})

	// Barrier: the egress alert post lands after all three forged events'
	// maintenance ran (the notifier goroutine processes events in order),
	// so the checks below see their final state.
	mustPublish(t, ctx, evtLog, events.Event{
		Type: "egress_denied", SessionID: "s1",
		Payload: egressDeniedPayload("example.com", "bnd894barrier"),
	})
	waitForUpdateText(t, stub, "/api/chat.postMessage", "bnd894barrier")

	// No chat.update may have reached the victim root or the forged
	// (ch, ts) with forged content.
	stub.mu.Lock()
	for i, p := range stub.paths {
		if p != rootChatUpdatePath {
			continue
		}
		ch, _ := stub.bodies[i]["channel"].(string)
		text, _ := stub.bodies[i]["text"].(string)
		for _, bad := range []string{"Hijacked", "Forged", "Impostor"} {
			if ch == "C2" || strings.Contains(text, bad) {
				t.Errorf("thread-shaped session_id drove chat.update: %v", stub.bodies[i])
			}
		}
	}
	stub.mu.Unlock()

	// The victim bucket is untouched, no bucket exists under the forged
	// key, and no name fill landed there.
	if text, _ := n.summaries.render(canonical); text != before {
		t.Errorf("canonical bucket mutated by thread-shaped session_id: %q (was %q)", text, before)
	}
	if text, _ := n.summaries.render(forged); text != "" {
		t.Errorf("thread-shaped session_id seeded a canonical bucket: %q", text)
	}
}
