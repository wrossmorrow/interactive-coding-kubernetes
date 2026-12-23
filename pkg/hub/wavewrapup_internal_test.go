package hub

// Planner wave wrap-up tests (issue #778): the done transition fires the
// wrap-up only when EVERY task the planner authored is terminal with at
// least one done; abandoned tasks never block; a stuck in_review card holds
// the wave back; the flag off is a zero-change no-op; active sessions get
// the prompt through the internal dispatch path (with the daemon-wait
// retry loop riding out transient failures); paused sessions resume-then-
// deliver exactly once; closed sessions are skipped untouched; and the
// hub-owned WaveWrapUpAt stamp keeps duplicate completion signals from
// delivering twice.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// waveWrapDaemon is a fake pi-sessiond: it records every accepted prompt
// and can fail the first N requests with 503 (exercising the delivery's
// daemon-wait retry loop).
type waveWrapDaemon struct {
	mu        sync.Mutex
	prompts   []string
	failFirst int
}

func (d *waveWrapDaemon) handle(w http.ResponseWriter, r *http.Request) {
	var cmd struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	}
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	d.mu.Lock()
	fail := d.failFirst > 0
	if fail {
		d.failFirst--
	}
	d.mu.Unlock()
	if fail {
		http.Error(w, "daemon starting up", http.StatusServiceUnavailable)
		return
	}
	d.mu.Lock()
	d.prompts = append(d.prompts, cmd.Message)
	d.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"success":true}`))
}

func (d *waveWrapDaemon) promptCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.prompts)
}

func (d *waveWrapDaemon) lastPrompt() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.prompts) == 0 {
		return ""
	}
	return d.prompts[len(d.prompts)-1]
}

// waveWrapSpawner is a Spawner whose endpoints all point at the fake
// daemon; Spawn marks the session running (the paused-resume path).
type waveWrapSpawner struct {
	mu       sync.Mutex
	endpoint string
	running  map[string]bool
	spawns   int
	specs    []SpawnSpec
}

func (s *waveWrapSpawner) Spawn(_ context.Context, spec SpawnSpec) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.spawns++
	s.specs = append(s.specs, spec)
	s.running[spec.SessionID] = true
	return s.endpoint, nil
}

// spawnSpecs returns the recorded SpawnSpecs in call order.
func (s *waveWrapSpawner) spawnSpecs() []SpawnSpec {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]SpawnSpec(nil), s.specs...)
}

func (s *waveWrapSpawner) Endpoint(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running[id] {
		return s.endpoint, true
	}
	return "", false
}

func (s *waveWrapSpawner) Running(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running[id]
}

func (s *waveWrapSpawner) spawnCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spawns
}

func (s *waveWrapSpawner) WaitExit(context.Context, string) {}
func (s *waveWrapSpawner) Stop(_ context.Context, id string) error {
	s.mu.Lock()
	delete(s.running, id)
	s.mu.Unlock()
	return nil
}
func (s *waveWrapSpawner) CloseAll() error { return nil }

// waveWrapFixture builds a task-lifecycle server with the wrap-up flag as
// given, a planner session (sess-wave) at the status passed in, a fake
// daemon spawner, and fast delivery timings.
func waveWrapFixture(t *testing.T, flagOn bool, status sessions.Status) (*Server, *state.MemoryTaskStore, *waveWrapDaemon, *waveWrapSpawner) {
	t.Helper()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	srv.tasksWaveWrapUp = flagOn
	srv.waveWrapUpWaitTimeout = 5 * time.Second
	srv.waveWrapUpRetryEvery = 5 * time.Millisecond
	daemon := &waveWrapDaemon{}
	daemonSrv := httptest.NewServer(http.HandlerFunc(daemon.handle))
	t.Cleanup(daemonSrv.Close)
	sp := &waveWrapSpawner{endpoint: daemonSrv.URL, running: map[string]bool{}}
	if status == sessions.StatusActive || status == sessions.StatusNeedsAttention {
		// Active sessions have a live sandbox: the prompt path resolves the
		// endpoint directly (no resume needed). Paused fixtures stay un-
		// running so the resume path goes through Spawn.
		sp.running["sess-wave"] = true
	}
	srv.spawner = sp
	meta := sessions.Metadata{
		SessionID:   "sess-wave",
		SessionKind: sessions.KindPlanner,
		Status:      status,
		Repo:        "o/r",
	}
	// state.Save writes through to the store and keeps the index in sync.
	if err := srv.state.Save(context.Background(), &meta); err != nil {
		t.Fatal(err)
	}
	return srv, tasks, daemon, sp
}

// seedWaveTask creates a task for the planner session at the given status
// with an ExternalRef on issue `number` of o/r.
func seedWaveTask(t *testing.T, tasks *state.MemoryTaskStore, id string, number int, status state.TaskStatus) {
	t.Helper()
	task := seedTaskRow(t, tasks, id, "sess-wave", "Task "+id, "body")
	if _, err := tasks.UpdateTask(context.Background(), task.ID, func(cur *state.Task) (*state.Task, error) {
		cur.Status = status
		cur.ExternalRef = &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   number,
			URL:      "https://github.com/o/r/issues/" + strconv.Itoa(number),
		}
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
}

// waitWaveWrapUps blocks until every in-flight wrap-up delivery goroutine
// has finished (or the generous test deadline expires).
func waitWaveWrapUps(t *testing.T, srv *Server) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		srv.waveWrapUpWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for wave wrap-up deliveries")
	}
}

func loadWaveMeta(t *testing.T, srv *Server) *sessions.Metadata {
	t.Helper()
	meta, err := srv.state.Get(context.Background(), "sess-wave")
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

// TestWaveWrapFiresOnlyWhenEveryWaveTaskIsTerminal: completing one task of
// a two-task wave delivers nothing; completing the last task delivers the
// wrap-up prompt exactly once (active delivery through the internal
// dispatch path), and stamps WaveWrapUpAt.
func TestWaveWrapFiresOnlyWhenEveryWaveTaskIsTerminal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-wave-1", 1, state.TaskStatusSolving)
	seedWaveTask(t, tasks, "task-wave-2", 2, state.TaskStatusSolving)

	// First close: task 1 done, but task 2 is still solving — no wrap-up.
	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	if got := lifecycleStatus(t, tasks, "task-wave-1"); got != state.TaskStatusDone {
		t.Fatalf("task-wave-1 status = %q, want done", got)
	}
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 while the wave is incomplete", n)
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q, want empty while the wave is incomplete", meta.WaveWrapUpAt)
	}

	// Second close completes the wave: exactly one wrap-up prompt lands.
	srv.markTaskDoneForIssue(ctx, "o/r", 2, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1 on wave completion", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, "get_session_progress") || !strings.Contains(p, "create_draft") {
		t.Fatalf("wrap-up prompt missing required instructions: %q", p)
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt is empty after wrap-up delivery")
	}
}

// TestWaveWrapAbandonedNeverBlocks: a wave whose only other task was
// abandoned completes on the first done transition.
func TestWaveWrapAbandonedNeverBlocks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-ab-live", 1, state.TaskStatusSolving)
	seedWaveTask(t, tasks, "task-ab-dead", 2, state.TaskStatusAbandoned)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 (abandoned task must not block the wave)", n)
	}
}

// TestWaveWrapStuckInReviewHoldsWave: a PR closed unmerged leaves the task
// in in_review; the wave does NOT fire and the planner surfaces the loose
// end inside the wrap-up.
func TestWaveWrapStuckInReviewHoldsWave(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-ir-1", 1, state.TaskStatusSolving)
	seedWaveTask(t, tasks, "task-ir-2", 2, state.TaskStatusInReview)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 while a task is stuck in in_review", n)
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q, want empty while the wave is incomplete", meta.WaveWrapUpAt)
	}
}

// TestWaveWrapFlagOffIsNoOp: with the flag off (the default), a completed
// wave changes nothing — no prompt, no stamp.
func TestWaveWrapFlagOffIsNoOp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, false, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-off-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 with the flag off", n)
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q, want empty with the flag off", meta.WaveWrapUpAt)
	}
}

// TestWaveWrapPausedResumesThenDelivers: a paused planner is resumed
// exactly once through the rejoin core, then receives the prompt — no
// duplicated prompt after the resume.
func TestWaveWrapPausedResumesThenDelivers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusPaused)
	seedWaveTask(t, tasks, "task-p-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1 after resume-then-deliver", n)
	}
	if n := sp.spawnCount(); n != 1 {
		t.Fatalf("spawner spawns = %d, want exactly 1 (resume exactly once)", n)
	}
	meta := loadWaveMeta(t, srv)
	if meta.Status != sessions.StatusActive {
		t.Fatalf("session status = %q after resume, want active", meta.Status)
	}
	if meta.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt is empty after paused wrap-up delivery")
	}
}

// TestWaveWrapPausedResumeFailureDegrades: when the rejoin fails, the
// wrap-up degrades to a logged skip — the session is left paused and no
// prompt is delivered (the operator resume-link fallback).
func TestWaveWrapPausedResumeFailureDegrades(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusPaused)
	// A paused planner whose rejoin fails (Spawn refused) degrades to a
	// logged skip: the session stays paused, untouched, no prompt lands.
	srv.spawner = &waveWrapSpawnFailSpawner{inner: srv.spawner.(*waveWrapSpawner)}
	seedWaveTask(t, tasks, "task-pf-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 when the resume fails", n)
	}
	if m := loadWaveMeta(t, srv); m.Status != sessions.StatusPaused {
		t.Fatalf("session status = %q after failed resume, want paused (untouched)", m.Status)
	}
}

// waveWrapSpawnFailSpawner refuses Spawn (the rejoin fails), delegating
// the read-only lookups to the inner spawner.
type waveWrapSpawnFailSpawner struct{ inner *waveWrapSpawner }

func (s *waveWrapSpawnFailSpawner) Spawn(context.Context, SpawnSpec) (string, error) {
	return "", http.ErrServerClosed
}
func (s *waveWrapSpawnFailSpawner) Endpoint(id string) (string, bool) { return s.inner.Endpoint(id) }
func (s *waveWrapSpawnFailSpawner) Running(id string) bool            { return s.inner.Running(id) }
func (s *waveWrapSpawnFailSpawner) WaitExit(context.Context, string)  {}
func (s *waveWrapSpawnFailSpawner) Stop(context.Context, string) error {
	return s.inner.Stop(context.Background(), "")
}
func (s *waveWrapSpawnFailSpawner) CloseAll() error { return nil }

// TestWaveWrapClosedSessionForksAndDelivers: closed is terminal for direct
// delivery, so the hook stamps WaveWrapUpAt on the ORIGINAL session, forks
// it in-process (kind + ForkedFrom preserved), and delivers the wrap-up
// prompt to the fork through the active-state path (issue #780).
func TestWaveWrapClosedSessionForksAndDelivers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusClosed)
	seedWaveTask(t, tasks, "task-c-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := sp.spawnCount(); n != 1 {
		t.Fatalf("spawner spawns = %d, want 1 (the wrap-up fork)", n)
	}
	spec := sp.spawnSpecs()[0]
	if spec.SessionID == "sess-wave" {
		t.Fatal("wrap-up must spawn a fresh fork session, not re-spawn the closed planner")
	}
	if spec.SessionKind != sessions.KindPlanner {
		t.Fatalf("fork spawn spec kind = %q, want planner", spec.SessionKind)
	}
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 delivered to the fork", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, "get_session_progress") || !strings.Contains(p, "create_draft") {
		t.Fatalf("fork wrap-up prompt missing required instructions: %q", p)
	}
	// The fork's linkage/tasks are empty, so the fork prompt must point the
	// verification step at the ORIGINAL session's ID (issue #780 review).
	if p := daemon.lastPrompt(); !strings.Contains(p, waveWrapUpForkPromptSuffix("sess-wave")) {
		t.Fatalf("fork wrap-up prompt missing the original-session get_session_progress pointer (sess-wave): %q", p)
	}
	orig := loadWaveMeta(t, srv)
	if orig.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt is empty on the original session")
	}
	if orig.Status != sessions.StatusClosed {
		t.Fatalf("original status = %q, want closed (untouched)", orig.Status)
	}
	fork, err := srv.state.Get(ctx, spec.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if fork.ForkedFrom != "sess-wave" {
		t.Fatalf("fork forked_from = %q, want sess-wave", fork.ForkedFrom)
	}
	if fork.SessionKind != sessions.KindPlanner {
		t.Fatalf("fork session kind = %q, want planner", fork.SessionKind)
	}
	if fork.Status != sessions.StatusActive {
		t.Fatalf("fork status = %q, want active", fork.Status)
	}
}

// TestWaveWrapClosedForkInheritsThreadMapping: the fork copies the closed
// planner's Slack thread mapping so the fork's events thread onto the
// original root (issue #780).
func TestWaveWrapClosedForkInheritsThreadMapping(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusClosed)
	threads := notify.NewMemoryThreadStore(time.Hour)
	srv.notifyThreadStore = threads
	if err := threads.Put(ctx, "sess-wave", "C-wave", "111.222", ""); err != nil {
		t.Fatal(err)
	}
	seedWaveTask(t, tasks, "task-cf-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 delivered to the fork", n)
	}
	ch, tsRef, _, ok, err := threads.Lookup(ctx, sp.spawnSpecs()[0].SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || ch != "C-wave" || tsRef != "111.222" {
		t.Fatalf("fork thread mapping = (%q, %q, ok=%v), want (C-wave, 111.222, true)", ch, tsRef, ok)
	}
}

// TestWaveWrapClosedRepeatSignalForksOnce: the WaveWrapUpAt guard on the
// ORIGINAL session (stamped before the fork) blocks a second fork/prompt
// when a later completion signal for the same wave arrives (issue #780).
func TestWaveWrapClosedRepeatSignalForksOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusClosed)
	seedWaveTask(t, tasks, "task-c2-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := sp.spawnCount(); n != 1 || daemon.promptCount() != 1 {
		t.Fatalf("after first signal: spawns=%d prompts=%d, want 1/1", sp.spawnCount(), daemon.promptCount())
	}

	// Late/overlapping completion signal: direct hook re-entry with the
	// already-done task must not fork again.
	done := getTaskPtr(t, tasks, "task-c2-1")
	srv.maybeWaveWrapUp(ctx, done)
	waitWaveWrapUps(t, srv)
	if n := sp.spawnCount(); n != 1 {
		t.Fatalf("spawner spawns = %d, want still 1 (WaveWrapUpAt must block a second fork)", n)
	}
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want still 1", n)
	}
}

// TestWaveWrapAtMostOnceUnderDuplicateSignals: after the wrap-up lands, a
// duplicate completion signal (a repeat close — CAS no-op — plus a direct
// re-entry simulating a webhook + poll overlap that both observed the
// final transition) must not deliver a second prompt.
func TestWaveWrapAtMostOnceUnderDuplicateSignals(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-dup-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 after the first completion", n)
	}

	// Duplicate close signal: the CAS guard makes it a no-op before the
	// hook even runs.
	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	// Late/overlapping completion signal that bypasses the CAS: direct
	// hook re-entry with the already-done task.
	done := getTaskPtr(t, tasks, "task-dup-1")
	srv.maybeWaveWrapUp(ctx, done)
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want still 1 (WaveWrapUpAt must block re-delivery)", n)
	}
}

// closeRaceStateStore simulates the close race (issue #780 review): the
// first Update on the target session flips it to closed in the store
// BEFORE delegating, so the guarded stamp fn observes a planner that was
// closed in the window between maybeWaveWrapUp's snapshot load and its
// guarded Update.
type closeRaceStateStore struct {
	state.SessionStateStore
	once sync.Once
	id   string
}

func (s *closeRaceStateStore) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	s.once.Do(func() {
		if id != s.id {
			return
		}
		m, err := s.SessionStateStore.Get(ctx, id)
		if err != nil {
			return
		}
		m.Status = sessions.StatusClosed
		_ = s.SessionStateStore.Save(ctx, m)
	})
	return s.SessionStateStore.Update(ctx, id, fn)
}

// TestWaveWrapCloseRaceRoutesThroughFork: a planner closed in the window
// between the snapshot load and the guarded stamp Update must NOT have its
// wrap-up silently dropped — the hook routes it through the same closed-fork
// path (stamp on the original, fork, deliver to the fork), because the done
// transition already fired and no later completion signal will arrive.
func TestWaveWrapCloseRaceRoutesThroughFork(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-crace-1", 1, state.TaskStatusSolving)
	// The planner closes between the snapshot load and the guarded stamp.
	srv.state = &closeRaceStateStore{SessionStateStore: srv.state, id: "sess-wave"}

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)

	if n := sp.spawnCount(); n != 1 {
		t.Fatalf("spawner spawns = %d, want 1 (close race must fork, not drop the wrap-up)", n)
	}
	spec := sp.spawnSpecs()[0]
	if spec.SessionID == "sess-wave" {
		t.Fatal("close race must spawn a fresh fork session, not re-spawn the closed planner")
	}
	if spec.SessionKind != sessions.KindPlanner {
		t.Fatalf("fork spawn spec kind = %q, want planner", spec.SessionKind)
	}
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 delivered to the fork", n)
	}
	orig := loadWaveMeta(t, srv)
	if orig.Status != sessions.StatusClosed {
		t.Fatalf("original status = %q, want closed (untouched)", orig.Status)
	}
	if orig.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt is empty on the original session after the close-race fork")
	}
	fork, err := srv.state.Get(ctx, spec.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if fork.ForkedFrom != "sess-wave" || fork.SessionKind != sessions.KindPlanner || fork.Status != sessions.StatusActive {
		t.Fatalf("fork meta = (forked_from=%q, kind=%q, status=%q), want (sess-wave, planner, active)", fork.ForkedFrom, fork.SessionKind, fork.Status)
	}
}

// TestWaveWrapConcurrentCompletionSignalsStampOnce: two goroutines racing
// the hook on the same completed wave (webhook + poll overlap) deliver the
// prompt exactly once — the state.Update stamp is the guard.
func TestWaveWrapConcurrentCompletionSignalsStampOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-race-1", 1, state.TaskStatusDone)
	task := getTaskPtr(t, tasks, "task-race-1")

	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			srv.maybeWaveWrapUp(ctx, task)
		}()
	}
	wg.Wait()
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1 under concurrent completion signals", n)
	}
}

// TestWaveWrapDeliveryRetriesTransientFailures: the daemon-wait retry loop
// rides out transient (503) daemon failures until one succeeds — the
// prompt lands exactly once.
func TestWaveWrapDeliveryRetriesTransientFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	daemon.failFirst = 2
	seedWaveTask(t, tasks, "task-retry-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 after transient retries", n)
	}
}

// TestWaveWrapPRMergeCompletionAlsoFires: the merged-PR half of the
// lifecycle fires the hook too (a merged PR advancing the last task).
func TestWaveWrapPRMergeCompletionAlsoFires(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-pr-1", 1, state.TaskStatusInReview)

	ok := srv.markTaskDoneForPR(ctx, "o/r", 1, &PullInfo{Number: 1, Merged: true})
	if !ok {
		t.Fatal("markTaskDoneForPR reported a transient failure")
	}
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 on merged-PR wave completion", n)
	}
}

// TestWaveWrapAbandonDraftCompletesWave: the last unsubmitted draft is
// abandoned via abandon_draft (the only producer of TaskStatusAbandoned)
// after its sibling already merged — the wave becomes fully terminal on
// that seam, and the wrap-up must fire there too (no later done transition
// would ever run the tasklifecycle.go hook).
func TestWaveWrapAbandonDraftCompletesWave(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-ad-done", 1, state.TaskStatusDone)
	seedWaveTask(t, tasks, "task-ad-draft", 2, state.TaskStatusDraft)

	tok := &MCPToken{ID: "test-abandon", SessionOwnerID: "sess-wave", Repos: []string{"o/r"}}
	args, err := json.Marshal(map[string]any{"task_id": "task-ad-draft"})
	if err != nil {
		t.Fatal(err)
	}
	res := srv.mcpAbandonDraft(ctx, tok, args)
	if res.IsError {
		t.Fatalf("abandon_draft failed: %+v", res)
	}
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 (abandon_draft completing the wave must fire the wrap-up)", n)
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt is empty after an abandon-completed wrap-up")
	}
}

// TestWaveWrapAbandonDraftIncompleteWaveDoesNotFire: abandoning a draft
// while another task is still solving leaves the wave incomplete — no
// prompt and no stamp until the wave actually completes.
func TestWaveWrapAbandonDraftIncompleteWaveDoesNotFire(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-ai-live", 1, state.TaskStatusSolving)
	seedWaveTask(t, tasks, "task-ai-draft", 2, state.TaskStatusDraft)

	tok := &MCPToken{ID: "test-abandon", SessionOwnerID: "sess-wave", Repos: []string{"o/r"}}
	args, err := json.Marshal(map[string]any{"task_id": "task-ai-draft"})
	if err != nil {
		t.Fatal(err)
	}
	if res := srv.mcpAbandonDraft(ctx, tok, args); res.IsError {
		t.Fatalf("abandon_draft failed: %+v", res)
	}
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 while a task is still solving", n)
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q, want empty while the wave is incomplete", meta.WaveWrapUpAt)
	}
}

// TestWaveWrapPauseDuringDeliveryResumesAndDelivers: a planner active at
// snapshot time but paused (idle reaper or a human /pause) before the
// dispatch reaches the daemon answers 409 session_inactive/paused; the
// delivery reloads the row, resumes exactly once, and delivers — the
// already-stamped wrap-up is not forfeited on a resumable session.
func TestWaveWrapPauseDuringDeliveryResumesAndDelivers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-pd-1", 1, state.TaskStatusSolving)

	// Snapshot as maybeWaveWrapUp would take it: active planner + tasks.
	snapshot, err := srv.loadMetadata(ctx, "sess-wave")
	if err != nil {
		t.Fatal(err)
	}
	tasksList, err := srv.tasks.ListTasks(ctx, "sess-wave")
	if err != nil {
		t.Fatal(err)
	}
	prompt := BuildWaveWrapUpPrompt(snapshot, tasksList)

	// The planner pauses between the snapshot and the dispatch (status
	// flipped and the sandbox reaped) — the pre-stamp snapshot in the
	// caller still says active.
	if _, err := srv.state.Update(ctx, "sess-wave", func(m *sessions.Metadata) (*sessions.Metadata, error) {
		m.Status = sessions.StatusPaused
		return m, nil
	}); err != nil {
		t.Fatal(err)
	}
	sp.Stop(ctx, "sess-wave")

	srv.deliverWaveWrapUp(ctx, "sess-wave", snapshot, prompt, waveWrapUpForkPromptSuffix("sess-wave"))
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 (pause-during-delivery must resume-then-deliver)", n)
	}
	if n := sp.spawnCount(); n != 1 {
		t.Fatalf("spawner spawns = %d, want exactly 1 (resume exactly once)", n)
	}
	if m := loadWaveMeta(t, srv); m.Status != sessions.StatusActive {
		t.Fatalf("session status = %q after mid-delivery resume, want active", m.Status)
	}
}

// TestWaveWrapCloseDuringDeliveryForksAndDelivers: a planner closed AFTER
// the WaveWrapUpAt stamp but before/during the dispatch (issue #780 review)
// answers 409 session_inactive/closed; the delivery must take the
// closed-fork path (fork, deliver to the fork) instead of fail-fasting and
// permanently forfeiting the already-stamped wrap-up.
func TestWaveWrapCloseDuringDeliveryForksAndDelivers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-cd-1", 1, state.TaskStatusSolving)

	// Snapshot as maybeWaveWrapUp would take it: active planner + tasks.
	snapshot, err := srv.loadMetadata(ctx, "sess-wave")
	if err != nil {
		t.Fatal(err)
	}
	tasksList, err := srv.tasks.ListTasks(ctx, "sess-wave")
	if err != nil {
		t.Fatal(err)
	}
	prompt := BuildWaveWrapUpPrompt(snapshot, tasksList)

	// The planner closes between the stamp/snapshot and the dispatch.
	if _, err := srv.state.Update(ctx, "sess-wave", func(m *sessions.Metadata) (*sessions.Metadata, error) {
		m.Status = sessions.StatusClosed
		return m, nil
	}); err != nil {
		t.Fatal(err)
	}
	sp.Stop(ctx, "sess-wave")

	srv.deliverWaveWrapUp(ctx, "sess-wave", snapshot, prompt, waveWrapUpForkPromptSuffix("sess-wave"))
	if n := sp.spawnCount(); n != 1 {
		t.Fatalf("spawner spawns = %d, want 1 (close-during-delivery must fork, not forfeit the wrap-up)", n)
	}
	spec := sp.spawnSpecs()[0]
	if spec.SessionID == "sess-wave" {
		t.Fatal("close-during-delivery must spawn a fresh fork session, not re-spawn the closed planner")
	}
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 delivered to the fork", n)
	}
	// The fork prompt must point the verification step at the ORIGINAL
	// session's ID (issue #780 review).
	if p := daemon.lastPrompt(); !strings.Contains(p, waveWrapUpForkPromptSuffix("sess-wave")) {
		t.Fatalf("close-during-delivery fork prompt missing the original-session get_session_progress pointer (sess-wave): %q", p)
	}
	orig := loadWaveMeta(t, srv)
	if orig.Status != sessions.StatusClosed {
		t.Fatalf("original status = %q, want closed (untouched)", orig.Status)
	}
	fork, err := srv.state.Get(ctx, spec.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if fork.ForkedFrom != "sess-wave" || fork.SessionKind != sessions.KindPlanner || fork.Status != sessions.StatusActive {
		t.Fatalf("fork meta = (forked_from=%q, kind=%q, status=%q), want (sess-wave, planner, active)", fork.ForkedFrom, fork.SessionKind, fork.Status)
	}
}

// TestWaveWrapForkClosedDuringDeliveryDoesNotRefork: a close landing while
// the closed-fork path is delivering to its OWN fork fails fast with no
// second fork — the fork's meta carries ForkedFrom, and re-forking would
// risk a fork chain (issue #780 review: the recovery is bounded to one
// level).
func TestWaveWrapForkClosedDuringDeliveryDoesNotRefork(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, _, daemon, sp := waveWrapFixture(t, true, sessions.StatusActive)
	// A wave-wrap-up fork (as waveWrapUpClosedFork would create) closed
	// while its delivery is in flight.
	fork := sessions.Metadata{
		SessionID:   "sess-fork",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        "o/r",
		ForkedFrom:  "sess-wave",
	}
	if err := srv.state.Save(ctx, &fork); err != nil {
		t.Fatal(err)
	}

	// The fork delivery carries no further suffix (already baked into the
	// prompt; a fork is never re-forked).
	srv.deliverWaveWrapUp(ctx, "sess-fork", &fork, "wrap up the wave", "")
	if n := sp.spawnCount(); n != 0 {
		t.Fatalf("spawner spawns = %d, want 0 (a fork is never re-forked)", n)
	}
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 (the close is terminal for the fork)", n)
	}
}

// TestWaveWrapSplitTopologyIngestorDelegatesResumeAndFork covers the
// --role=ingestor → --role=web split topology (issue #787): the ingestor
// tier owns the TaskWatcher but no Spawner, so a paused planner resumes via
// the web tier's internal /rejoin route and a closed planner forks via the
// web tier's internal /fork route — both then receive the wrap-up prompt
// through the remote prompt hop, instead of degrading to logged skips.
func TestWaveWrapSplitTopologyIngestorDelegatesResumeAndFork(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// Both tiers share the session store + task store (the split topology's
	// shared backing); the web tier owns the Spawner, the ingestor owns none.
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	daemon := &waveWrapDaemon{}
	daemonSrv := httptest.NewServer(http.HandlerFunc(daemon.handle))
	t.Cleanup(daemonSrv.Close)
	sp := &waveWrapSpawner{endpoint: daemonSrv.URL, running: map[string]bool{}}

	webSrv := NewServer(Config{Store: store, Tasks: tasks, Spawner: sp, InternalDispatchToken: "split-secret"})
	webListener := httptest.NewServer(webSrv.Routes())
	t.Cleanup(webListener.Close)

	ing := NewServer(Config{Store: store, Tasks: tasks, InternalDispatchToken: "split-secret", WebInternalURL: webListener.URL})
	ing.tasksWaveWrapUp = true
	ing.waveWrapUpWaitTimeout = 5 * time.Second
	ing.waveWrapUpRetryEvery = 5 * time.Millisecond
	if ing.spawner != nil {
		t.Fatal("the ingestor tier must have no spawner wired")
	}

	seedSplitPlanner := func(id string, status sessions.Status) {
		meta := sessions.Metadata{SessionID: id, SessionKind: sessions.KindPlanner, Status: status, Repo: "o/r"}
		if err := ing.state.Save(ctx, &meta); err != nil {
			t.Fatal(err)
		}
	}
	seedSplitTask := func(plannerID, taskID string, number int) {
		task := seedTaskRow(t, tasks, taskID, plannerID, "Task "+taskID, "body")
		if _, err := tasks.UpdateTask(ctx, task.ID, func(cur *state.Task) (*state.Task, error) {
			cur.Status = state.TaskStatusDone
			cur.ExternalRef = &state.TaskExternalRef{
				Provider: taskSubmitExternalProvider,
				Number:   number,
				URL:      "https://github.com/o/r/issues/" + strconv.Itoa(number),
			}
			return cur, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	seedSplitPlanner("sess-split-paused", sessions.StatusPaused)
	seedSplitTask("sess-split-paused", "task-split-p", 1)
	seedSplitPlanner("sess-split-closed", sessions.StatusClosed)
	seedSplitTask("sess-split-closed", "task-split-c", 2)

	// Paused planner: the ingestor stamps WaveWrapUpAt, delegates the
	// resume to the web tier's rejoin route (bearer gate), and the wrap-up
	// prompt reaches the daemon through the remote prompt hop.
	ing.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-split-p"))
	waitWaveWrapUps(t, ing)
	if n := sp.spawnCount(); n != 1 || sp.spawnSpecs()[0].SessionID != "sess-split-paused" {
		t.Fatalf("spawn specs = %+v, want exactly one resume spawn of sess-split-paused", sp.spawnSpecs())
	}
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 (paused wrap-up delivered via the web tier)", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, "get_session_progress") {
		t.Fatalf("paused wrap-up prompt missing required instructions: %q", p)
	}
	if m, err := webSrv.state.Get(ctx, "sess-split-paused"); err != nil || m.Status != sessions.StatusActive {
		t.Fatalf("web-tier paused planner = (%+v, %v), want status active after the delegated resume", m, err)
	}

	// Closed planner: the ingestor stamps the ORIGINAL, delegates the fork
	// to the web tier's fork route, and the fork receives the wrap-up prompt
	// (pointed at the original session for step-1 verification).
	ing.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-split-c"))
	waitWaveWrapUps(t, ing)
	if n := sp.spawnCount(); n != 2 {
		t.Fatalf("spawner spawns = %d, want 2 (one resume + one closed-fork spawn)", n)
	}
	forkSpec := sp.spawnSpecs()[1]
	if forkSpec.SessionID == "sess-split-closed" || forkSpec.SessionKind != sessions.KindPlanner {
		t.Fatalf("fork spawn spec = %+v, want a fresh planner-kind session", forkSpec)
	}
	if n := daemon.promptCount(); n != 2 {
		t.Fatalf("daemon prompts = %d, want 2 (closed wrap-up delivered to the fork)", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, waveWrapUpForkPromptSuffix("sess-split-closed")) {
		t.Fatalf("fork wrap-up prompt missing the original-session pointer (sess-split-closed): %q", p)
	}
	orig, err := ing.state.Get(ctx, "sess-split-closed")
	if err != nil {
		t.Fatal(err)
	}
	if orig.Status != sessions.StatusClosed || orig.WaveWrapUpAt == "" {
		t.Fatalf("original = (status=%q, WaveWrapUpAt=%q), want (closed, stamped)", orig.Status, orig.WaveWrapUpAt)
	}
	fork, err := webSrv.state.Get(ctx, forkSpec.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if fork.ForkedFrom != "sess-split-closed" || fork.SessionKind != sessions.KindPlanner || fork.Status != sessions.StatusActive {
		t.Fatalf("fork meta = (forked_from=%q, kind=%q, status=%q), want (sess-split-closed, planner, active)", fork.ForkedFrom, fork.SessionKind, fork.Status)
	}
}

// TestWaveCompleteTable pins the waveComplete predicate directly.
func TestWaveCompleteTable(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		tasks []state.Task
		want  bool
	}{
		{"empty", nil, false},
		{"single done", []state.Task{{Status: state.TaskStatusDone}}, true},
		{"done + abandoned", []state.Task{{Status: state.TaskStatusDone}, {Status: state.TaskStatusAbandoned}}, true},
		{"all abandoned", []state.Task{{Status: state.TaskStatusAbandoned}}, false},
		{"done + in_review", []state.Task{{Status: state.TaskStatusDone}, {Status: state.TaskStatusInReview}}, false},
		{"done + solving", []state.Task{{Status: state.TaskStatusDone}, {Status: state.TaskStatusSolving}}, false},
		{"done + draft", []state.Task{{Status: state.TaskStatusDone}, {Status: state.TaskStatusDraft}}, false},
	}
	for _, c := range cases {
		if got := waveComplete(c.tasks); got != c.want {
			t.Errorf("waveComplete(%s) = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestBuildWaveWrapUpPromptContent pins the prompt's required guidance:
// the wave task list, the get_session_progress verification step, the
// draft-only follow-up rule (never auto-submit), and the concise close-out.
func TestBuildWaveWrapUpPromptContent(t *testing.T) {
	t.Parallel()
	meta := &sessions.Metadata{SessionID: "sess-wave", Repo: "o/r"}
	tasks := []state.Task{
		{Repo: "o/r", Title: "Add retries", Status: state.TaskStatusDone, ExternalRef: &state.TaskExternalRef{Number: 3}},
		{Repo: "", Title: "Docs pass", Status: state.TaskStatusAbandoned},
	}
	prompt := BuildWaveWrapUpPrompt(meta, tasks)
	for _, want := range []string{
		"o/r#3", "Add retries", "[done]", "[abandoned]", "Docs pass",
		"get_session_progress", "merged into main",
		"create_draft", "update_draft", "human review", "do NOT submit",
		"concise wrap-up",
	} {
		if !strings.Contains(prompt, want) {
			t.Errorf("wrap-up prompt missing %q:\n%s", want, prompt)
		}
	}
}

// TestWaveWrapUpForkPromptSuffixContent pins the fork-path prompt pointer
// (issue #780 review): the suffix must name the ORIGINAL session's ID for
// get_session_progress, so the fork's verification step is not vacuous on
// the closed-fork path (the fork's own linkage/tasks are empty).
func TestWaveWrapUpForkPromptSuffixContent(t *testing.T) {
	t.Parallel()
	suffix := waveWrapUpForkPromptSuffix("sess-original")
	for _, want := range []string{"fork", "sess-original", `get_session_progress`, `session_id "sess-original"`} {
		if !strings.Contains(suffix, want) {
			t.Errorf("fork prompt suffix missing %q:\n%s", want, suffix)
		}
	}
}

// TestWaveWrapNewWaveReArmsAfterDraft (issue #865): the wrap-up is
// at-most-once PER WAVE. Wave 1 completes and stamps WaveWrapUpAt; the
// planner then authors a Wave 2 follow-up via mcpCreateDraft, which clears
// the stamp; Wave 2 completes and the wrap-up fires a second time with a
// fresh stamp. A duplicate completion signal after the Wave 2 wrap-up must
// NOT fire a third time.
func TestWaveWrapNewWaveReArmsAfterDraft(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-rw-1", 1, state.TaskStatusSolving)

	// Wave 1 completes: wrap-up fires once and stamps.
	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 after Wave 1 completion", n)
	}
	stamp1 := loadWaveMeta(t, srv).WaveWrapUpAt
	if stamp1 == "" {
		t.Fatal("WaveWrapUpAt is empty after Wave 1 wrap-up")
	}

	// The planner authors a Wave 2 follow-up draft: the stamp clears.
	tok := &MCPToken{ID: "test-rw-draft", SessionOwnerID: "sess-wave", Repos: []string{"o/r"}}
	args, err := json.Marshal(map[string]any{"title": "Wave 2 follow-up", "body": "## Problem\n\nfollow-up body"})
	if err != nil {
		t.Fatal(err)
	}
	if res := srv.mcpCreateDraft(ctx, tok, args); res.IsError {
		t.Fatalf("create_draft failed: %+v", res)
	}
	if m := loadWaveMeta(t, srv); m.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q after creating a Wave 2 draft, want cleared", m.WaveWrapUpAt)
	}

	// Find the created draft and abandon it to complete Wave 2 (the only
	// other task is already done), re-firing the wrap-up on the new wave.
	list, err := tasks.ListTasks(ctx, "sess-wave")
	if err != nil {
		t.Fatal(err)
	}
	var draftID string
	for _, tl := range list {
		if tl.Status == state.TaskStatusDraft {
			draftID = tl.ID
		}
	}
	if draftID == "" {
		t.Fatal("no draft task found after create_draft")
	}
	// The Wave 2 draft's CreatedAt is the current time and the re-stamp
	// lands after it, so the fresh RFC3339Nano stamp is observably newer
	// than stamp1 without any sleep.
	abandonArgs, err := json.Marshal(map[string]any{"task_id": draftID})
	if err != nil {
		t.Fatal(err)
	}
	if res := srv.mcpAbandonDraft(ctx, tok, abandonArgs); res.IsError {
		t.Fatalf("abandon_draft failed: %+v", res)
	}
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 2 {
		t.Fatalf("daemon prompts = %d, want 2 (Wave 2 completion must re-fire the wrap-up)", n)
	}
	stamp2 := loadWaveMeta(t, srv).WaveWrapUpAt
	if stamp2 == "" {
		t.Fatal("WaveWrapUpAt is empty after Wave 2 wrap-up")
	}
	if stamp2 == stamp1 {
		t.Fatalf("WaveWrapUpAt = %q unchanged; want a fresh stamp for the new wave", stamp2)
	}

	// Duplicate completion signal after Wave 2 wrapped up: no third fire.
	srv.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-rw-1"))
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 2 {
		t.Fatalf("daemon prompts = %d, want still 2 (WaveWrapUpAt must block a third fire)", n)
	}
}

// TestClearWaveWrapUpStampNoOps pins clearWaveWrapUpStamp's guard and
// no-op-write behavior (issue #865): a no-op with the flag off (stamp
// untouched, no error path), a no-op when the stamp is already empty, and a
// clear when the stamp is set.
func TestClearWaveWrapUpStampNoOps(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stampNow := func(t *testing.T, srv *Server) {
		t.Helper()
		if _, err := srv.state.Update(ctx, "sess-wave", func(m *sessions.Metadata) (*sessions.Metadata, error) {
			m.WaveWrapUpAt = "2026-01-01T00:00:00Z"
			return m, nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Flag off: the helper is a no-op — the stamp survives.
	off, _, _, _ := waveWrapFixture(t, false, sessions.StatusActive)
	stampNow(t, off)
	off.clearWaveWrapUpStamp(ctx, "sess-wave")
	if m := loadWaveMeta(t, off); m.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt cleared with the flag off; want no-op")
	}

	// Flag on: a set stamp is cleared; a second call on the empty stamp is
	// a no-op (no error path, stamp stays empty).
	on, _, _, _ := waveWrapFixture(t, true, sessions.StatusActive)
	stampNow(t, on)
	on.clearWaveWrapUpStamp(ctx, "sess-wave")
	if m := loadWaveMeta(t, on); m.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q, want cleared", m.WaveWrapUpAt)
	}
	on.clearWaveWrapUpStamp(ctx, "sess-wave")
	if m := loadWaveMeta(t, on); m.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q after the already-empty no-op call, want empty", m.WaveWrapUpAt)
	}
}

// staggeredTaskStore wraps a TaskStore and, from the Nth ListTasks call
// onward, appends a synthetic non-terminal draft to the addressed planner's
// listing — simulating a draft committed between maybeWaveWrapUp's snapshot
// ListTasks and the stamp's guarded Update (the TOCTOU seam the issue #865
// review flagged: the snapshot wave looks complete, but a late draft reopens
// it before the stamp commits).
type staggeredTaskStore struct {
	state.TaskStore
	mu        sync.Mutex
	calls     int
	inject    bool
	afterCall int
	injectID  string
	plannerID string
}

func (w *staggeredTaskStore) ListTasks(ctx context.Context, plannerID string) ([]state.Task, error) {
	tasks, err := w.TaskStore.ListTasks(ctx, plannerID)
	if err != nil {
		return tasks, err
	}
	w.mu.Lock()
	w.calls++
	inject := w.inject && plannerID == w.plannerID && w.calls >= w.afterCall
	w.mu.Unlock()
	if inject {
		tasks = append(tasks, state.Task{
			ID:               w.injectID,
			PlannerSessionID: plannerID,
			Title:            "late draft",
			Status:           state.TaskStatusDraft,
		})
	}
	return tasks, nil
}

func (w *staggeredTaskStore) setInject(on bool) {
	w.mu.Lock()
	w.inject = on
	w.mu.Unlock()
}

// TestWaveWrapStampRefusesWhenWaveReopensBeforeStamp (issue #865 review,
// TOCTOU): a draft committed after maybeWaveWrapUp's snapshot but before the
// guarded stamp Update — so clearWaveWrapUpStamp found the stamp still empty
// and cleared nothing — must be seen by the re-check inside the stamp's own
// Update: the stamp is refused, nothing is delivered, and the next completion
// signal wraps the (now-settled) wave with a fresh stamp.
func TestWaveWrapStampRefusesWhenWaveReopensBeforeStamp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-toc-1", 1, state.TaskStatusSolving)
	if _, err := tasks.UpdateTask(ctx, "task-toc-1", func(cur *state.Task) (*state.Task, error) {
		cur.Status = state.TaskStatusDone
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
	wrap := &staggeredTaskStore{
		TaskStore: tasks, inject: true, afterCall: 2,
		injectID: "task-toc-late", plannerID: "sess-wave",
	}
	srv.tasks = wrap

	// First completion signal: the snapshot (call 1) sees a complete wave,
	// but the re-check under the stamp guard (call 2) sees the late draft.
	srv.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-toc-1"))
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 (a wave reopened at stamp time must not deliver)", n)
	}
	if m := loadWaveMeta(t, srv); m.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q, want empty (the stamp must be refused for a wave reopened by a late draft)", m.WaveWrapUpAt)
	}

	// With the seam closed, the next completion signal wraps the wave and
	// stamps it — the refusal is a deferral, not a permanent block.
	wrap.setInject(false)
	srv.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-toc-1"))
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 after the wave settles", n)
	}
	if m := loadWaveMeta(t, srv); m.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt is empty after the settled wave's wrap-up")
	}
}

// TestSubmitClearsWrapUpStampOnlyOnNewIssue (issue #865 review): the
// WaveWrapUpAt clear runs ONLY where a batch actually files a new issue.
// An all-reused batch (the normal retry-after-wrap-up case, including done
// tasks from the wave that already wrapped up) must preserve the guard, and
// a batch that files a genuinely new issue must clear it.
func TestSubmitClearsWrapUpStampOnlyOnNewIssue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	srv.tasksWaveWrapUp = true
	seedTaskSession(t, store, "sess-wrap-submit")
	seedTaskRow(t, tasks, "task-ws-1", "sess-wrap-submit", "Wave 1 task", "## Problem\nW1.")

	stampSession := func(t *testing.T) {
		t.Helper()
		if _, err := srv.state.Update(ctx, "sess-wrap-submit", func(m *sessions.Metadata) (*sessions.Metadata, error) {
			m.WaveWrapUpAt = "2026-01-01T00:00:00Z"
			return m, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	loadStamp := func(t *testing.T) string {
		t.Helper()
		m, err := srv.state.Get(ctx, "sess-wrap-submit")
		if err != nil {
			t.Fatal(err)
		}
		return m.WaveWrapUpAt
	}

	// Submit Wave 1 so a later batch over the same task takes the reuse
	// branch (external_ref / ledger hit).
	if _, err := srv.SubmitTasks(ctx, "sess-wrap-submit", "", nil); err != nil {
		t.Fatal(err)
	}

	// All-reused batch: no new issue exists, so the guard must survive.
	stampSession(t)
	subs, err := srv.SubmitTasks(ctx, "sess-wrap-submit", "", nil)
	if err != nil || len(subs) != 1 || !subs[0].Reused {
		t.Fatalf("subs = %+v err = %v, want a reused submission", subs, err)
	}
	if got := loadStamp(t); got == "" {
		t.Fatal("WaveWrapUpAt cleared by an all-reused submit; want the stamp preserved")
	}

	// A batch that actually files a new issue re-arms the wrap-up.
	seedTaskRow(t, tasks, "task-ws-2", "sess-wrap-submit", "Wave 2 task", "## Problem\nW2.")
	stampSession(t)
	subs, err = srv.SubmitTasks(ctx, "sess-wrap-submit", "", nil)
	if err != nil || len(subs) != 2 {
		t.Fatalf("subs = %+v err = %v, want the reused + newly created submissions", subs, err)
	}
	if got := loadStamp(t); got != "" {
		t.Fatalf("WaveWrapUpAt = %q after filing a new issue; want the stamp cleared for the new wave", got)
	}
}

// TestBoardCreateIssueKeepsWrapUpStamp (issue #865 review): the board
// create-issue path must NOT clear WaveWrapUpAt — the lazy Task row it mints
// is unlinked (issue #768), so the wave task list never changes and a clear
// would only disarm the at-most-once guard for the already-wrapped wave.
func TestBoardCreateIssueKeepsWrapUpStamp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	ghSrv := httptest.NewServer(gh.handler())
	t.Cleanup(ghSrv.Close)
	srv, store, _ := newTaskSubmitServer(t, gh.handler())
	srv.tasksWaveWrapUp = true
	srv.auth = AuthConfig{Mode: AuthModeProxyHeaders}
	seedTaskSession(t, store, "sess-wave")
	if _, err := srv.state.Update(ctx, "sess-wave", func(m *sessions.Metadata) (*sessions.Metadata, error) {
		m.WaveWrapUpAt = "2026-01-01T00:00:00Z"
		return m, nil
	}); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/board/issues", strings.NewReader(`{
		"repo": "o/r",
		"title": "follow-up",
		"body": "body",
		"session_id": "sess-wave"
	}`))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(context.WithValue(req.Context(), identityContextKey{}, Identity{User: "alice", AccessToken: "test-token"}))
	rec := httptest.NewRecorder()
	srv.handleBoardCreateIssue(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d body = %s, want 201", rec.Code, rec.Body.String())
	}
	m, err := srv.state.Get(ctx, "sess-wave")
	if err != nil {
		t.Fatal(err)
	}
	if m.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt cleared by board create-issue; want the stamp preserved (the minted task row is unlinked)")
	}
}

// TestWaveWrapClosedForkStampRefusesWhenWaveReopensBeforeStamp (issue #865
// review, TOCTOU on the closed-fork path): a draft committed between the
// snapshot and the closed-fork stamp's guarded Update — reachable when the
// close lands mid-hook while the daemon is still finishing — must be seen
// by the re-check inside waveWrapUpClosedFork's own Update: the stamp is
// refused, no fork/spawn happens, and the next completion signal forks and
// delivers with a fresh stamp (the reopened wave's wrap-up is never
// forfeited to the already-wrapped wave).
func TestWaveWrapClosedForkStampRefusesWhenWaveReopensBeforeStamp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusClosed)
	seedWaveTask(t, tasks, "task-tocf-1", 1, state.TaskStatusSolving)
	if _, err := tasks.UpdateTask(ctx, "task-tocf-1", func(cur *state.Task) (*state.Task, error) {
		cur.Status = state.TaskStatusDone
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
	wrap := &staggeredTaskStore{
		TaskStore: tasks, inject: true, afterCall: 2,
		injectID: "task-tocf-late", plannerID: "sess-wave",
	}
	srv.tasks = wrap

	// First completion signal on the closed snapshot: the snapshot (call 1)
	// sees a complete wave, but the closed-fork stamp's re-check (call 2)
	// sees the late draft — the stamp is refused, nothing forks or delivers.
	srv.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-tocf-1"))
	waitWaveWrapUps(t, srv)
	if n := sp.spawnCount(); n != 0 {
		t.Fatalf("spawner spawns = %d, want 0 (a wave reopened at closed-fork stamp time must not fork)", n)
	}
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0", n)
	}
	if m := loadWaveMeta(t, srv); m.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q, want empty (the stamp must be refused for a wave reopened by a late draft)", m.WaveWrapUpAt)
	}

	// With the seam closed, the next completion signal takes the normal
	// closed-fork path — the refusal is a deferral, not a permanent block.
	wrap.setInject(false)
	srv.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-tocf-1"))
	waitWaveWrapUps(t, srv)
	if n := sp.spawnCount(); n != 1 {
		t.Fatalf("spawner spawns = %d, want 1 after the wave settles", n)
	}
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 delivered to the fork", n)
	}
	if m := loadWaveMeta(t, srv); m.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt is empty after the settled wave's closed-fork wrap-up")
	}
}

// TestClearWaveWrapUpStampSurvivesCanceledContext (issue #865 review): the
// stamp clear must not ride the caller's request-scoped context — a client
// disconnect (or any cancel) between the new wave's task commit and the
// clear Update must not strand the stale WaveWrapUpAt, since nothing
// re-arms it later. The helper detaches (bounded WithoutCancel) internally,
// so an already-canceled caller ctx still clears the stamp.
func TestClearWaveWrapUpStampSurvivesCanceledContext(t *testing.T) {
	t.Parallel()
	srv, _, _, _ := waveWrapFixture(t, true, sessions.StatusActive)
	ctx := context.Background()
	if _, err := srv.state.Update(ctx, "sess-wave", func(m *sessions.Metadata) (*sessions.Metadata, error) {
		m.WaveWrapUpAt = "2026-01-01T00:00:00Z"
		return m, nil
	}); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	srv.clearWaveWrapUpStamp(canceled, "sess-wave")
	if m := loadWaveMeta(t, srv); m.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q after a canceled-ctx clear; want cleared (the clear must be request-detached)", m.WaveWrapUpAt)
	}
}

// TestMergeHubMetadataPreservesWaveWrapUpAt pins the ingest invariant
// (issue #778, requirement 5): a daemon flush never carries the hub-owned
// WaveWrapUpAt stamp, so mergeHubMetadata must keep it — otherwise a flush
// would clear the at-most-once guard and let a duplicate completion signal
// re-trigger the wrap-up.
func TestMergeHubMetadataPreservesWaveWrapUpAt(t *testing.T) {
	t.Parallel()
	existing := &sessions.Metadata{SessionID: "sess-wave", WaveWrapUpAt: "2026-01-01T00:00:00Z"}
	incoming := &sessions.Metadata{SessionID: "sess-wave"}
	mergeHubMetadata(incoming, existing, false)
	if incoming.WaveWrapUpAt != existing.WaveWrapUpAt {
		t.Fatalf("WaveWrapUpAt = %q after merge, want %q preserved", incoming.WaveWrapUpAt, existing.WaveWrapUpAt)
	}
}

// TestWaveWrapStampStaleTable pins the waveStampIsStale predicate directly
// (issue #867): a stamp is stale when any wave task postdates it; an empty
// stamp is never stale and an unparseable stamp always is.
func TestWaveWrapStampStaleTable(t *testing.T) {
	t.Parallel()
	const stamp = "2026-01-01T12:00:00Z"
	before := state.Task{CreatedAt: time.Date(2026, 1, 1, 11, 59, 59, 0, time.UTC)}
	at := state.Task{CreatedAt: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	after := state.Task{CreatedAt: time.Date(2026, 1, 1, 12, 0, 1, 0, time.UTC)}
	zero := state.Task{}
	cases := []struct {
		name  string
		stamp string
		tasks []state.Task
		want  bool
	}{
		{"empty stamp never stale", "", []state.Task{after}, false},
		{"blank stamp never stale", "  ", []state.Task{after}, false},
		{"no tasks", stamp, nil, false},
		{"all tasks predate stamp", stamp, []state.Task{before, at}, false},
		{"zero CreatedAt never stale", stamp, []state.Task{zero}, false},
		{"one task postdates stamp", stamp, []state.Task{before, after}, true},
		{"unparseable stamp is stale", "not-a-timestamp", []state.Task{before}, true},
		// Fractional-second (RFC3339Nano) stamps: a task created in the
		// stamp's own second BEFORE the stamp must not look post-stamp
		// (the same-second duplicate-skip guarantee), while one created
		// after the fractional stamp still is stale.
		{"task pre-stamp within stamp second (fractional)", "2026-01-01T12:00:00.900000000Z", []state.Task{{CreatedAt: time.Date(2026, 1, 1, 12, 0, 0, 400000000, time.UTC)}}, false},
		{"task post-stamp within stamp second (fractional)", "2026-01-01T12:00:00.900000000Z", []state.Task{{CreatedAt: time.Date(2026, 1, 1, 12, 0, 0, 950000000, time.UTC)}}, true},
	}
	for _, c := range cases {
		if got := waveStampIsStale(c.stamp, c.tasks); got != c.want {
			t.Errorf("waveStampIsStale(%q, %d tasks) = %v, want %v", c.name, len(c.tasks), got, c.want)
		}
	}
}

// TestWaveStampNanoRoundTripSameSecond pins the stamp-resolution fix for the
// same-second duplicate-skip hole: a stamp written at RFC3339Nano resolution
// must round-trip through time.Parse(time.RFC3339, ...) without flooring, so
// a task created within the stamp's own wall-clock second BEFORE the stamp
// is not spuriously post-stamp (which would re-arm and re-deliver a duplicate
// wrap-up). At RFC3339 second resolution the -500ms task below floors AFTER
// the truncated stamp and the guard fails open.
func TestWaveStampNanoRoundTripSameSecond(t *testing.T) {
	t.Parallel()
	stampTime := time.Date(2026, 1, 1, 12, 0, 0, 700_000_000, time.UTC)
	stamp := stampTime.Format(time.RFC3339Nano)
	parsed, err := time.Parse(time.RFC3339, stamp)
	if err != nil {
		t.Fatalf("time.Parse(RFC3339, %q) failed: %v", stamp, err)
	}
	if !parsed.Equal(stampTime) {
		t.Fatalf("round-trip %q parsed to %v, want %v (stamp lost sub-second resolution)", stamp, parsed, stampTime)
	}
	pre := state.Task{CreatedAt: stampTime.Add(-500 * time.Millisecond)}
	if waveStampIsStale(stamp, []state.Task{pre}) {
		t.Errorf("waveStampIsStale(%q, task 500ms pre-stamp, same second) = true, want false", stamp)
	}
	post := state.Task{CreatedAt: stampTime.Add(500 * time.Millisecond)}
	if !waveStampIsStale(stamp, []state.Task{post}) {
		t.Errorf("waveStampIsStale(%q, task 500ms post-stamp) = false, want true", stamp)
	}
}

// seedWaveTaskAfter stamps a wave-2 task committed at `createdAt` (pinned
// so the test can place it after a wave stamp) with an ExternalRef on issue
// `number` of o/r.
func seedWaveTaskAfter(t *testing.T, tasks *state.MemoryTaskStore, id string, number int, createdAt time.Time) {
	t.Helper()
	if err := tasks.CreateTask(context.Background(), &state.Task{
		ID:               id,
		Repo:             "o/r",
		Title:            "Task " + id,
		Body:             "body",
		Status:           state.TaskStatusSolving,
		PlannerSessionID: "sess-wave",
		ExternalRef: &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   number,
			URL:      "https://github.com/o/r/issues/" + strconv.Itoa(number),
		},
		CreatedAt: createdAt,
	}); err != nil {
		t.Fatal(err)
	}
}

// TestWaveWrapStaleStampSelfHealsAfterFailedClear (issue #867): when a
// clearWaveWrapUpStamp store error leaves the previous wave's stamp set
// while a new wave's task is already committed, the next wave's completion
// must still fire the wrap-up — the guarded stamp Update treats the
// stamp-as-predating-the-wave as stale and re-arms with a fresh stamp.
// Duplicate completion signals within the already-re-armed wave still skip
// (per-wave at-most-once preserved).
func TestWaveWrapStaleStampSelfHealsAfterFailedClear(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	seedWaveTask(t, tasks, "task-sh-1", 1, state.TaskStatusSolving)

	// Wave 1 completes: the wrap-up fires once and stamps.
	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 after Wave 1 completion", n)
	}
	stamp1 := loadWaveMeta(t, srv).WaveWrapUpAt
	if stamp1 == "" {
		t.Fatal("WaveWrapUpAt is empty after Wave 1 wrap-up")
	}

	// Simulate the failed-clear state: the Wave 2 task commits AFTER the
	// stamp, but the clearWaveWrapUpStamp clear never landed (genuine store
	// error) and the stale stamp is still set.
	stampTime, err := time.Parse(time.RFC3339, stamp1)
	if err != nil {
		t.Fatal(err)
	}
	seedWaveTaskAfter(t, tasks, "task-sh-2", 2, stampTime.Add(time.Second))
	if m := loadWaveMeta(t, srv); m.WaveWrapUpAt != stamp1 {
		t.Fatalf("WaveWrapUpAt = %q, want the stale stamp %q still set", m.WaveWrapUpAt, stamp1)
	}

	// Completing Wave 2 must still fire the wrap-up. The seeded Wave 2 task
	// carries a deliberately future CreatedAt (stamp+1s), so wait past it:
	// the re-stamp must land after the wave's newest task, or the fresh stamp
	// would itself read as stale on the duplicate-signal check below.
	time.Sleep(1100 * time.Millisecond)
	srv.markTaskDoneForIssue(ctx, "o/r", 2, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 2 {
		t.Fatalf("daemon prompts = %d, want 2 (a stale stamp must not suppress the next wave's wrap-up)", n)
	}
	stamp2 := loadWaveMeta(t, srv).WaveWrapUpAt
	if stamp2 == "" || stamp2 == stamp1 {
		t.Fatalf("WaveWrapUpAt = %q after Wave 2 wrap-up, want a fresh stamp distinct from %q", stamp2, stamp1)
	}

	// Per-wave at-most-once preserved: a duplicate completion signal for
	// Wave 2 (every task now predates the fresh stamp) must not fire a
	// third time.
	srv.maybeWaveWrapUp(ctx, getTaskPtr(t, tasks, "task-sh-1"))
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 2 {
		t.Fatalf("daemon prompts = %d, want still 2 (WaveWrapUpAt must still block re-delivery within a wave)", n)
	}
}

// TestWaveWrapClosedForkStaleStampSelfHealsAfterFailedClear (issue #867,
// closed-fork sibling): the same failed-clear residual on a CLOSED planner
// must self-heal through waveWrapUpClosedFork's guarded stamp — a stale
// stamp predating Wave 2's tasks re-arms the wrap-up and Wave 2's
// completion forks and delivers again.
func TestWaveWrapClosedForkStaleStampSelfHealsAfterFailedClear(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusClosed)
	seedWaveTask(t, tasks, "task-shc-1", 1, state.TaskStatusSolving)

	// Wave 1 completes on the closed planner: stamp on the original,
	// fork, deliver.
	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := sp.spawnCount(); n != 1 || daemon.promptCount() != 1 {
		t.Fatalf("after Wave 1: spawns = %d, prompts = %d, want 1/1", sp.spawnCount(), daemon.promptCount())
	}
	stamp1 := loadWaveMeta(t, srv).WaveWrapUpAt
	if stamp1 == "" {
		t.Fatal("WaveWrapUpAt is empty on the original after Wave 1 closed-fork wrap-up")
	}

	// Simulate the failed-clear state: Wave 2's task commits after the
	// stamp; the stale stamp survives.
	stampTime, err := time.Parse(time.RFC3339, stamp1)
	if err != nil {
		t.Fatal(err)
	}
	seedWaveTaskAfter(t, tasks, "task-shc-2", 2, stampTime.Add(time.Second))

	// Completing Wave 2 must fork and deliver again (self-heal). Wait past
	// the seeded Wave 2 task's future CreatedAt (stamp+1s) so the re-stamp
	// lands after the wave's newest task.
	time.Sleep(1100 * time.Millisecond)
	srv.markTaskDoneForIssue(ctx, "o/r", 2, "completed")
	waitWaveWrapUps(t, srv)
	if n := sp.spawnCount(); n != 2 {
		t.Fatalf("spawner spawns = %d, want 2 (a stale stamp must not suppress the next wave's closed-fork wrap-up)", n)
	}
	if n := daemon.promptCount(); n != 2 {
		t.Fatalf("daemon prompts = %d, want 2 delivered to the second fork", n)
	}
	stamp2 := loadWaveMeta(t, srv).WaveWrapUpAt
	if stamp2 == "" || stamp2 == stamp1 {
		t.Fatalf("WaveWrapUpAt = %q after Wave 2 closed-fork wrap-up, want a fresh stamp distinct from %q", stamp2, stamp1)
	}
}
