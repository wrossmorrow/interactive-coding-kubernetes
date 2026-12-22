// Task-backed draft fan-out tests (issue #699): a planner_turn_end for a
// session with TaskStore tasks renders one "*Draft i/N*" message per task
// (the durable rows, not the transcript's HTML draft blocks), records the
// task_notifications receipts, and chat.update's the existing messages in
// place on a later re-render. Zero tasks keeps the transcript fallback.

package notify

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// taskDraftNotifier wires the task-backed fan-out over a slackStub sink,
// memory ThreadStore, and MemoryTaskStore (Bot Token transport so the
// chat.update re-render path is exercised).
func taskDraftNotifier(t *testing.T, evtLog events.EventLog, tasks *state.MemoryTaskStore, mut ...func(*Config)) (*slackStub, ThreadStore) {
	t.Helper()
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	newTestNotifier(t, evtLog, srv.URL, "planner_turn_end", append([]func(*Config){
		func(c *Config) {
			c.SlackBotToken = "xoxb-test-token"
			c.SlackChannel = "C1"
			c.SlackAPIBaseURL = srv.URL
			c.ThreadStore = threads
			c.TaskDrafts = tasks
			c.DedupCooldown = time.Nanosecond // allow the re-render publish
		},
	}, mut...)...).Start(context.Background())
	return stub, threads
}

// stubWaitFor polls cond until true or 5s elapse (waitForPosts fires on
// request ARRIVAL, but post-failure bookkeeping — seam keys, receipts —
// lands a beat later).
func stubWaitFor(t *testing.T, name string, cond func() bool) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		if cond() {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for %s", name)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// seedTaskDrafts creates a two-task chain in sessionID: "Task A" then
// "Task B" with a verbatim "Depends on: Task A" external dependency line.
func seedTaskDrafts(t *testing.T, tasks *state.MemoryTaskStore, sessionID string) (a, b *state.Task) {
	t.Helper()
	ctx := context.Background()
	a = &state.Task{ID: "01a0-0000-7000-8000-0000000000aa", Repo: "o/r", Title: "Task A",
		Status: state.TaskStatusDraft, PlannerSessionID: sessionID}
	if err := tasks.CreateTask(ctx, a); err != nil {
		t.Fatal(err)
	}
	b = &state.Task{ID: "01a0-0000-7000-8000-0000000000bb", Repo: "o/r", Title: "Task B",
		Status: state.TaskStatusDraft, PlannerSessionID: sessionID,
		ExternalDependsOn: []string{"Depends on: Task A"}}
	if err := tasks.CreateTask(ctx, b); err != nil {
		t.Fatal(err)
	}
	return a, b
}

// pathOf returns the URL path of the i-th recorded stub request.
func (s *slackStub) bodyOf(t *testing.T, i int) map[string]any {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if i >= len(s.bodies) {
		t.Fatalf("only %d requests recorded, want > %d", len(s.bodies), i)
	}
	return s.bodies[i]
}

// TestTaskDraftFanOutOneMessagePerTaskWithReceipts: a session with two
// tasks posts the overview plus one "*Draft i/2*" message per task — the
// titles come from the task rows (the transcript carries NO draft blocks),
// each draft is threaded under the session root, and every post records
// both the seam key ("#task:<id>") and the task_notifications receipt.
func TestTaskDraftFanOutOneMessagePerTaskWithReceipts(t *testing.T) {
	ctx := context.Background()
	evtLog := events.NewMemoryEventLog(64)
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	a, b := seedTaskDrafts(t, tasks, "s1")
	stub, threads := taskDraftNotifier(t, evtLog, tasks)
	if err := threads.Put(ctx, "s1", "C1", tsAt(99), ""); err != nil {
		t.Fatal(err)
	}
	// The transcript carries NO draft blocks — the tasks alone drive the
	// fan-out (issue #699).
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", "Planned a chain, no draft blocks here.")})
	stub.waitForPosts(t, 3)
	overview := draftSectionText(t, draftStubBody(t, stub, 0))
	if !strings.Contains(overview, "2 drafts below \u2014 reply `!submit [solve|queue]` or add reactions to create/solve them") {
		t.Errorf("overview missing the fan-out hint: %q", overview)
	}
	d1 := draftSectionText(t, draftStubBody(t, stub, 1))
	if !strings.Contains(d1, "*Draft 1/2*") || !strings.Contains(d1, "Task A") {
		t.Errorf("draft 1 missing the label/title: %q", d1)
	}
	if ts, ok := stub.threadTSOf(t, 1); !ok || ts != tsAt(99) {
		t.Errorf("draft 1 thread_ts = %q %t, want %s", ts, ok, tsAt(99))
	}
	d2 := draftSectionText(t, draftStubBody(t, stub, 2))
	if !strings.Contains(d2, "*Draft 2/2*") || !strings.Contains(d2, "Task B") || !strings.Contains(d2, "Depends on: Task A") {
		t.Errorf("draft 2 missing the label/title/depends line: %q", d2)
	}
	// Seam keys + task notification receipts recorded for both drafts
	// (the recording lands right after the post arrives: poll).
	stubWaitFor(t, "task seam keys", func() bool {
		_, _, _, aok, _ := threads.Lookup(ctx, draftseam.TaskKey("s1", a.ID))
		_, _, _, bok, _ := threads.Lookup(ctx, draftseam.TaskKey("s1", b.ID))
		return aok && bok
	})
	for _, task := range []*state.Task{a, b} {
		key := draftseam.TaskKey("s1", task.ID)
		ch, ts, _, ok, err := threads.Lookup(ctx, key)
		if err != nil || !ok {
			t.Fatalf("seam key %s not recorded (found=%t err=%v)", key, ok, err)
		}
		if ch != "C1" {
			t.Errorf("seam key %s channel = %q, want C1", key, ch)
		}
		resolved, err := tasks.LookupByNotification(ctx, "slack", ch, ts)
		if err != nil {
			t.Fatalf("LookupByNotification(%s %s): %v", ch, ts, err)
		}
		if resolved == nil || resolved.ID != task.ID {
			t.Errorf("receipt for %s resolved to %v", task.ID, resolved)
		}
	}
}

// TestTaskDraftFanOutReRenderChatUpdatesInPlace: a second planner turn
// for the same session (planner re-drafted: the task titles changed) must
// chat.update the two existing draft messages in place — no new draft
// posts — carrying the new titles.
func TestTaskDraftFanOutReRenderChatUpdatesInPlace(t *testing.T) {
	ctx := context.Background()
	evtLog := events.NewMemoryEventLog(64)
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	a, b := seedTaskDrafts(t, tasks, "s1")
	stub, threads := taskDraftNotifier(t, evtLog, tasks)
	if err := threads.Put(ctx, "s1", "C1", tsAt(99), ""); err != nil {
		t.Fatal(err)
	}
	first := plannerTurnEndFullPayload("s1", "Planned a chain.")
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1", Payload: first})
	stub.waitForPosts(t, 3)
	// Re-draft: the titles change on the durable rows.
	if _, err := tasks.UpdateTask(ctx, a.ID, func(t *state.Task) (*state.Task, error) {
		t.Title = "Task A v2"
		return t, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.UpdateTask(ctx, b.ID, func(t *state.Task) (*state.Task, error) {
		t.Title = "Task B v2"
		return t, nil
	}); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", "Re-drafted the chain.")})
	// The second round must land exactly three more requests: the overview
	// post + the two chat.updates. No new draft posts (poll: the arrival
	// signal precedes the bookkeeping).
	stubWaitFor(t, "round-2 chat.updates", func() bool {
		stub.mu.Lock()
		defer stub.mu.Unlock()
		if len(stub.paths) < 6 {
			return false
		}
		return stub.paths[4] == "/chat.update" && stub.paths[5] == "/chat.update"
	})
	time.Sleep(100 * time.Millisecond) // settle any straggler post
	if n := stub.n; n != 6 {
		t.Fatalf("round 2 posted %d requests total, want 6 (3 round-1 posts + overview post + 2 chat.updates)", n)
	}
	// The draft updates carry the new titles.
	var foundA, foundB bool
	for _, i := range []int{4, 5} {
		body := draftStubBody(t, stub, i)
		s := draftSectionText(t, body)
		if strings.Contains(s, "Task A v2") {
			foundA = true
		}
		if strings.Contains(s, "Task B v2") {
			foundB = true
		}
	}
	if !foundA || !foundB {
		t.Errorf("re-render did not chat.update both draft messages (foundA=%t foundB=%t)", foundA, foundB)
	}
}

// TestTaskDraftFanOutZeroTasksUsesTranscriptFallback: with no tasks for
// the session the transcript's marked draft blocks still render (the
// pre-#699 fan-out) and no task notifications are recorded.
func TestTaskDraftFanOutZeroTasksUsesTranscriptFallback(t *testing.T) {
	ctx := context.Background()
	evtLog := events.NewMemoryEventLog(64)
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	stub, threads := taskDraftNotifier(t, evtLog, tasks)
	if err := threads.Put(ctx, "s1", "C1", tsAt(99), ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", draftChainSummary(2))})
	stub.waitForPosts(t, 3)
	d1 := draftSectionText(t, draftStubBody(t, stub, 1))
	if !strings.Contains(d1, "*Draft 1/2*") || !strings.Contains(d1, "Draft issue 1") {
		t.Errorf("transcript fallback draft 1 wrong: %q", d1)
	}
	// The transcript seam key (the "#draft:" shape) is what got recorded,
	// not any "#task:" key — the fan-out stayed on the legacy path. The
	// draft replies are requests 2 and 3 (the overview is 1), so their seam
	// entries live under tsAt(2)/tsAt(3).
	foundDraftSeam := false
	for _, ts := range []string{tsAt(2), tsAt(3)} {
		listed, err := threads.LookupAllByThread(ctx, "C1", ts)
		if err != nil {
			t.Fatalf("LookupAllByThread(%s): %v", ts, err)
		}
		for _, key := range listed {
			if strings.Contains(key, "#draft:") {
				foundDraftSeam = true
			}
			if strings.Contains(key, "#task:") {
				t.Errorf("zero-task session recorded a task seam key: %s", key)
			}
		}
	}
	if !foundDraftSeam {
		t.Errorf("transcript fallback did not record a #draft: seam key")
	}
}

// TestTaskDraftFanOutCarriesDraftDeepLink (issue #816): with a PublicURL
// configured, each task-backed draft message deep-links the hub session
// view with THAT task's draft selected ("#s/<sessionID>?draft=<taskID>").
func TestTaskDraftFanOutCarriesDraftDeepLink(t *testing.T) {
	ctx := context.Background()
	evtLog := events.NewMemoryEventLog(64)
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	a, b := seedTaskDrafts(t, tasks, "s1")
	stub, threads := taskDraftNotifier(t, evtLog, tasks, func(c *Config) {
		c.PublicURL = "https://hub.example/"
	})
	if err := threads.Put(ctx, "s1", "C1", tsAt(99), ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", "Planned a chain.")})
	stub.waitForPosts(t, 3)
	for i, task := range []*state.Task{a, b} {
		text := draftSectionText(t, draftStubBody(t, stub, i+1))
		want := "<https://hub.example/#s/s1?draft=" + task.ID + "|View full draft>"
		if !strings.Contains(text, want) {
			t.Errorf("draft %d missing its deep link %q: %q", i+1, want, text)
		}
		if len([]rune(text)) > draftMessageMaxRunes {
			t.Errorf("draft %d over the rune cap with its link: %d runes", i+1, len([]rune(text)))
		}
	}
}

// TestTaskDraftReRenderKeepsDraftDeepLink (issue #816): the update-in-place
// (chat.update) path re-renders from the same task facts, so the re-drafted
// message still carries its ?draft=<taskID> link alongside the new title.
func TestTaskDraftReRenderKeepsDraftDeepLink(t *testing.T) {
	ctx := context.Background()
	evtLog := events.NewMemoryEventLog(64)
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	a, b := seedTaskDrafts(t, tasks, "s1")
	stub, threads := taskDraftNotifier(t, evtLog, tasks, func(c *Config) {
		c.PublicURL = "https://hub.example"
	})
	if err := threads.Put(ctx, "s1", "C1", tsAt(99), ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", "Planned a chain.")})
	stub.waitForPosts(t, 3)
	if _, err := tasks.UpdateTask(ctx, a.ID, func(t *state.Task) (*state.Task, error) {
		t.Title = "Task A v2"
		return t, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.UpdateTask(ctx, b.ID, func(t *state.Task) (*state.Task, error) {
		t.Title = "Task B v2"
		return t, nil
	}); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", "Re-drafted the chain.")})
	stubWaitFor(t, "round-2 chat.updates", func() bool {
		stub.mu.Lock()
		defer stub.mu.Unlock()
		return len(stub.paths) >= 6 && stub.paths[4] == "/chat.update" && stub.paths[5] == "/chat.update"
	})
	wantA := "<https://hub.example/#s/s1?draft=" + a.ID + "|View full draft>"
	wantB := "<https://hub.example/#s/s1?draft=" + b.ID + "|View full draft>"
	var foundA, foundB bool
	for _, i := range []int{4, 5} {
		s := draftSectionText(t, draftStubBody(t, stub, i))
		if strings.Contains(s, "Task A v2") {
			foundA = strings.Contains(s, wantA)
		}
		if strings.Contains(s, "Task B v2") {
			foundB = strings.Contains(s, wantB)
		}
	}
	if !foundA || !foundB {
		t.Errorf("re-rendered draft messages lost their deep links (foundA=%t foundB=%t)", foundA, foundB)
	}
}

// TestTaskDraftNoLinkWithoutPublicURL (issue #816): with no PublicURL the
// draft messages stay the pre-#816 compact render — no deep link line.
func TestTaskDraftNoLinkWithoutPublicURL(t *testing.T) {
	ctx := context.Background()
	evtLog := events.NewMemoryEventLog(64)
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	seedTaskDrafts(t, tasks, "s1")
	stub, threads := taskDraftNotifier(t, evtLog, tasks)
	if err := threads.Put(ctx, "s1", "C1", tsAt(99), ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", "Planned a chain.")})
	stub.waitForPosts(t, 3)
	for i := 1; i <= 2; i++ {
		text := draftSectionText(t, draftStubBody(t, stub, i))
		if strings.Contains(text, "View full draft") || strings.Contains(text, "?draft=") {
			t.Errorf("draft %d gained a deep link without a PublicURL: %q", i, text)
		}
	}
}
