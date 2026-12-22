package hub

// Hub-owned wave close-out event tests (issue #845): stamp success publishes
// exactly one wave_wrapup event (live-state and closed-fork paths), the
// flag off / already-stamped paths publish nothing, and a delivery failure
// never suppresses the published event (fail-open discipline).

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// listWaveWrapUpEvents returns the wave_wrapup events in the server's log.
func listWaveWrapUpEvents(t *testing.T, srv *Server) []events.Event {
	t.Helper()
	evs, err := srv.eventLog.List(context.Background(), events.EventFilter{Type: "wave_wrapup"})
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

// decodeWaveWrapUpPayload decodes the wave_wrapup payload of one event.
func decodeWaveWrapUpPayload(t *testing.T, ev events.Event) waveWrapUpEventPayload {
	t.Helper()
	var p waveWrapUpEventPayload
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		t.Fatalf("decode wave_wrapup payload %s: %v", ev.Payload, err)
	}
	return p
}

// TestWaveWrapUpEventPublishedOnLivePath: a completed wave on an active
// planner stamps WaveWrapUpAt and publishes exactly one wave_wrapup event
// keyed to the planner session, carrying the stamp and the terminal task
// facts (status + repo-qualified ref).
func TestWaveWrapUpEventPublishedOnLivePath(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-ev-1", 1, state.TaskStatusSolving)
	seedWaveTask(t, tasks, "task-ev-2", 2, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if evs := listWaveWrapUpEvents(t, srv); len(evs) != 0 {
		t.Fatalf("wave_wrapup events = %d, want 0 while the wave is incomplete", len(evs))
	}

	srv.markTaskDoneForIssue(ctx, "o/r", 2, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 (sanity: the wrap-up fired)", n)
	}
	evs := listWaveWrapUpEvents(t, srv)
	if len(evs) != 1 {
		t.Fatalf("wave_wrapup events = %d, want exactly 1 on wave completion", len(evs))
	}
	ev := evs[0]
	if ev.SessionID != "sess-wave" || ev.Repo != "o/r" {
		t.Fatalf("event envelope = (session_id=%q, repo=%q), want (sess-wave, o/r)", ev.SessionID, ev.Repo)
	}
	p := decodeWaveWrapUpPayload(t, ev)
	if p.WrappedAt == "" {
		t.Fatal("payload wrapped_at is empty; want the WaveWrapUpAt stamp")
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt != p.WrappedAt {
		t.Fatalf("payload wrapped_at = %q, want the stamped WaveWrapUpAt %q", p.WrappedAt, meta.WaveWrapUpAt)
	}
	if len(p.Tasks) != 2 {
		t.Fatalf("payload tasks = %d, want 2", len(p.Tasks))
	}
	for _, ft := range p.Tasks {
		if ft.Status != string(state.TaskStatusDone) {
			t.Errorf("task status = %q, want done", ft.Status)
		}
	}
	// Refs are repo-qualified from the session's Repo (tasks carry none).
	if p.Tasks[0].Ref != "o/r#1" || p.Tasks[1].Ref != "o/r#2" {
		t.Errorf("payload task refs = (%q, %q), want (o/r#1, o/r#2)", p.Tasks[0].Ref, p.Tasks[1].Ref)
	}
}

// TestWaveWrapUpEventPublishedOnClosedForkPath: the closed-session delivery
// path publishes the close-out event on stamp success, keyed to the ORIGINAL
// planner session (the fork inherits the thread mapping).
func TestWaveWrapUpEventPublishedOnClosedForkPath(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusClosed)
	seedWaveTask(t, tasks, "task-evcf-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := sp.spawnCount(); n != 1 {
		t.Fatalf("spawner spawns = %d, want 1 (sanity: the fork fired)", n)
	}
	evs := listWaveWrapUpEvents(t, srv)
	if len(evs) != 1 {
		t.Fatalf("wave_wrapup events = %d, want exactly 1 on the closed-fork path", len(evs))
	}
	if evs[0].SessionID != "sess-wave" || evs[0].Repo != "o/r" {
		t.Fatalf("event envelope = (session_id=%q, repo=%q), want (sess-wave, o/r)", evs[0].SessionID, evs[0].Repo)
	}
	p := decodeWaveWrapUpPayload(t, evs[0])
	if p.WrappedAt == "" || len(p.Tasks) != 1 || p.Tasks[0].Status != string(state.TaskStatusDone) || p.Tasks[0].Ref != "o/r#1" {
		t.Fatalf("payload = %+v, want {wrapped_at set, tasks: [done o/r#1]}", p)
	}
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 (sanity)", n)
	}
}

// TestWaveWrapUpEventNotPublishedWhenFlagOff: with cfg.TasksWaveWrapUp off,
// a completed wave publishes nothing (zero behavior change).
func TestWaveWrapUpEventNotPublishedWhenFlagOff(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, _, _ := waveWrapFixture(t, false, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-evoff-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if evs := listWaveWrapUpEvents(t, srv); len(evs) != 0 {
		t.Fatalf("wave_wrapup events = %d, want 0 with the flag off", len(evs))
	}
}

// TestWaveWrapUpEventNotRepublishedWhenStampAlreadySet: a duplicate
// completion signal after the wave wrapped up publishes no second event —
// at-most-once comes free from the WaveWrapUpAt stamp.
func TestWaveWrapUpEventNotRepublishedWhenStampAlreadySet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, _, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-evdup-1", 1, state.TaskStatusDone)

	srv.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-evdup-1"))
	waitWaveWrapUps(t, srv)
	if evs := listWaveWrapUpEvents(t, srv); len(evs) != 1 {
		t.Fatalf("wave_wrapup events = %d, want 1 after the first signal", len(evs))
	}
	// Duplicate/overlapping completion signal: the stamp blocks re-entry.
	srv.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-evdup-1"))
	waitWaveWrapUps(t, srv)
	if evs := listWaveWrapUpEvents(t, srv); len(evs) != 1 {
		t.Fatalf("wave_wrapup events = %d, want still 1 (the stamp must gate re-publish)", len(evs))
	}
}

// TestWaveWrapUpEventPublishedDespiteDeliveryFailure: a wrap-up delivery
// failure (paused planner whose resume fails) does not suppress the
// published close-out event — publishing is fail-open and independent of
// delivery, per issue #845.
func TestWaveWrapUpEventPublishedDespiteDeliveryFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusPaused)
	srv.spawner = &waveWrapSpawnFailSpawner{inner: srv.spawner.(*waveWrapSpawner)}
	seedWaveTask(t, tasks, "task-evdf-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 (sanity: the delivery failed)", n)
	}
	evs := listWaveWrapUpEvents(t, srv)
	if len(evs) != 1 {
		t.Fatalf("wave_wrapup events = %d, want 1 (a delivery failure must not suppress the event)", len(evs))
	}
	if evs[0].SessionID != "sess-wave" {
		t.Fatalf("event session_id = %q, want sess-wave", evs[0].SessionID)
	}
}
