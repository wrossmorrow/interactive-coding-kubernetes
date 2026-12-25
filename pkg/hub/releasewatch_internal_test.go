package hub

// Release watch tests (issue #850): a release cut from an audit session arms
// a hub-side watcher over the release/deploy ledger rows and the deployment
// records for the tag, and the watcher wakes the audit session on settle (all
// observations terminal + at least one positive observation + quiet window),
// on fast-fail (a failed job, a genuinely cancelled job — a skipped/neutral
// no-op cancelled row is NOT failure evidence, issue #934 — or a failed
// deployment record; grace never blocks it), or on timeout
// (nothing terminal by the budget, which catches both a ghost-wedged run and
// a silent zero-workflow miss). Delivery reuses the wave wrap-up's
// split-topology-safe path (active → prompt, paused → resume-then-prompt,
// closed → fork), the watch is at-most-once per (repo, tag), the closed
// path must not consume the wave wrap-up's WaveWrapUpAt guard, a permanently
// failing store read still terminates at the timeout bound, a single
// failing source still fast-fails on the surviving source's FAILED
// observation but never settles prematurely, a rolled_back deployment
// record fast-fails, and the settle verdict is pinned to the cut:
// a stale pre-cut deployment record and an other-tag deployment record must
// not supply the observation that settles this (repo, tag) watch (a false
// SETTLED would mask the zero-workflow miss).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const releaseWatchRepo = "o/r"
const releaseWatchTag = "v1.2.3"
const releaseWatchSession = "sess-audit"

// releaseWatchFixture builds a server with the release watch on, shrunk
// windows (so a test never waits a real minute), a wired JobStore, the audit
// session at the status passed in, and the fake daemon/spawner pair the wave
// wrap-up tests use.
func releaseWatchFixture(t *testing.T, status sessions.Status) (*Server, *state.MemoryJobStore, *waveWrapDaemon, *waveWrapSpawner) {
	t.Helper()
	srv, _, _ := newTaskSubmitServer(t, nil)
	srv.releaseWatch = true
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   10 * time.Millisecond,
		quiet:   10 * time.Millisecond,
		timeout: 300 * time.Millisecond,
		poll:    time.Millisecond,
	}
	srv.waveWrapUpWaitTimeout = 5 * time.Second
	srv.waveWrapUpRetryEvery = 5 * time.Millisecond
	jobs := state.NewMemoryJobStore()
	t.Cleanup(func() { _ = jobs.Close() })
	srv.jobs = jobs

	daemon := &waveWrapDaemon{}
	daemonSrv := httptest.NewServer(http.HandlerFunc(daemon.handle))
	t.Cleanup(daemonSrv.Close)
	sp := &waveWrapSpawner{endpoint: daemonSrv.URL, running: map[string]bool{}}
	if status == sessions.StatusActive || status == sessions.StatusNeedsAttention {
		// Active sessions have a live sandbox: the prompt path resolves the
		// endpoint directly. Paused/closed fixtures stay un-running so the
		// resume/fork paths go through Spawn.
		sp.running[releaseWatchSession] = true
	}
	srv.spawner = sp

	meta := sessions.Metadata{
		SessionID:   releaseWatchSession,
		SessionKind: sessions.KindPlanner,
		Status:      status,
		Repo:        releaseWatchRepo,
	}
	if err := srv.state.Save(context.Background(), &meta); err != nil {
		t.Fatal(err)
	}
	return srv, jobs, daemon, sp
}

// waitReleaseWatches blocks until every armed watch (and any closed-fork
// delivery it spawned) has finished, or the generous deadline expires.
func waitReleaseWatches(t *testing.T, srv *Server) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		srv.releaseWatchWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for release-watch goroutines")
	}
}

// releaseWatchCut is the fixture's cut time: a minute ago, so a ledger row
// stamped just after it sits inside the `since` cutoff and its quiet window
// has already elapsed for the settled path.
func releaseWatchCut() time.Time { return time.Now().Add(-time.Minute) }

// armReleaseWatchForCut arms the watch for the fixture session at the
// fixture cut time.
func armReleaseWatchForCut(t *testing.T, srv *Server) time.Time {
	t.Helper()
	cut := releaseWatchCut()
	srv.armReleaseWatch(releaseWatchRepo, releaseWatchTag, releaseWatchSession, cut)
	return cut
}

var releaseWatchJobRuns int
var releaseWatchJobRunsMu sync.Mutex

// seedReleaseJobAt creates one ledger row of the given kind/status for the
// fixture repo, last updated at the given time.
func seedReleaseJobAt(t *testing.T, jobs *state.MemoryJobStore, kind state.JobKind, status state.JobStatus, updatedAt time.Time) {
	t.Helper()
	seedReleaseJobAtRef(t, jobs, kind, status, updatedAt, "")
}

// seedReleaseJobAtRef creates one ledger row carrying the given git ref in
// ExternalRef.Ref (the tag on tag-triggered runs, issue #927), last updated
// at the given time.
func seedReleaseJobAtRef(t *testing.T, jobs *state.MemoryJobStore, kind state.JobKind, status state.JobStatus, updatedAt time.Time, ref string) {
	t.Helper()
	seedReleaseJobConclusion(t, jobs, kind, status, "", updatedAt, ref)
}

// seedReleaseJobConclusion creates one ledger row with the given terminal
// conclusion and git ref (ExternalRef.Ref), last updated at the given time —
// the shape a webhook-delivered row carries when the run completed (issue
// #822/#934: a skipped no-op is a cancelled row with conclusion "skipped").
func seedReleaseJobConclusion(t *testing.T, jobs *state.MemoryJobStore, kind state.JobKind, status state.JobStatus, conclusion string, updatedAt time.Time, ref string) {
	t.Helper()
	releaseWatchJobRunsMu.Lock()
	releaseWatchJobRuns++
	n := releaseWatchJobRuns
	releaseWatchJobRunsMu.Unlock()
	if _, err := jobs.CreateJob(context.Background(), &state.Job{
		Repo:       releaseWatchRepo,
		Kind:       kind,
		Status:     status,
		Conclusion: conclusion,
		Summary:    "seeded " + string(status),
		CreatedAt:  updatedAt,
		UpdatedAt:  updatedAt,
		ExternalRef: &state.JobExternalRef{
			Provider: string(state.JobProviderGitHubActions),
			RunID:    strconv.Itoa(n),
			Attempt:  1,
			Workflow: "release.yml",
			Ref:      ref,
		},
	}); err != nil {
		t.Fatal(err)
	}
}

// seedReleaseJobWithTag stamps a ledger row carrying the dispatch-cut shape
// (issue #933): the release tag on ExternalRef.Tag while Ref keeps the
// dispatch ref — the tag-attributable evidence the watch must count by Tag
// (falling back to Ref only for rows written before Tag existed).
func seedReleaseJobWithTag(t *testing.T, jobs *state.MemoryJobStore, kind state.JobKind, status state.JobStatus, updatedAt time.Time, tag, ref string) {
	t.Helper()
	releaseWatchJobRunsMu.Lock()
	releaseWatchJobRuns++
	n := releaseWatchJobRuns
	releaseWatchJobRunsMu.Unlock()
	if _, err := jobs.CreateJob(context.Background(), &state.Job{
		Repo:      releaseWatchRepo,
		Kind:      kind,
		Status:    status,
		Summary:   "seeded " + string(status),
		CreatedAt: updatedAt,
		UpdatedAt: updatedAt,
		ExternalRef: &state.JobExternalRef{
			Provider: string(state.JobProviderGitHubActions),
			RunID:    strconv.Itoa(n),
			Attempt:  1,
			Workflow: "release.yml",
			Ref:      ref,
			Tag:      tag,
		},
	}); err != nil {
		t.Fatal(err)
	}
}

// seedReleaseJob creates a ledger row stamped just after the fixture cut
// time, so it is inside the watch's `since` cutoff and its quiet window has
// already elapsed.
func seedReleaseJob(t *testing.T, jobs *state.MemoryJobStore, kind state.JobKind, status state.JobStatus) {
	t.Helper()
	seedReleaseJobAt(t, jobs, kind, status, releaseWatchCut().Add(time.Second))
}

// loadReleaseMeta reads the fixture session row.
func loadReleaseMeta(t *testing.T, srv *Server, id string) *sessions.Metadata {
	t.Helper()
	meta, err := srv.state.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

// TestReleaseWatchSettledDelivers: once every release/deploy observation is
// terminal and the quiet window has passed, the audit session is woken
// exactly once with the SETTLED verdict hint.
func TestReleaseWatchSettledDelivers(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)
	seedReleaseJob(t, jobs, state.JobKindDeploy, state.JobStatusSucceeded)

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1 on settle", n)
	}
	p := daemon.lastPrompt()
	for _, want := range []string{
		releaseWatchOutcomeSettled,
		"get_release_status",
		".github/workflows/",
		"RELEASE VERIFIED",
		"RELEASE FAILED",
		"RELEASE INCOMPLETE",
		"create_draft",
	} {
		if !strings.Contains(p, want) {
			t.Errorf("release-watch prompt missing %q:\n%s", want, p)
		}
	}
}

// TestReleaseWatchFastFailDeliversImmediately: a failed ledger row — or a
// genuinely cancelled one (a concurrency supersession / operator re-push,
// the shape that carries no skipped/neutral no-op conclusion; issue #934
// exempts only the no-op vocabulary from the cancelled fast-fail) — delivers
// right away; with the grace and timeout windows an hour out, the FAILED
// verdict is the only path that could have fired.
func TestReleaseWatchFastFailDeliversImmediately(t *testing.T) {
	t.Parallel()
	for _, status := range []state.JobStatus{state.JobStatusFailed, state.JobStatusCancelled} {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()
			srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
			srv.releaseWatchTiming = releaseWatchTiming{
				grace:   time.Hour,
				quiet:   time.Hour,
				timeout: time.Hour,
				poll:    time.Millisecond,
			}
			seedReleaseJob(t, jobs, state.JobKindRelease, status)

			armReleaseWatchForCut(t, srv)
			waitReleaseWatches(t, srv)

			if n := daemon.promptCount(); n != 1 {
				t.Fatalf("daemon prompts = %d, want 1 (fast-fail must not wait for grace)", n)
			}
			if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeFailed) {
				t.Fatalf("fast-fail prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeFailed, p)
			}
		})
	}
}

// TestReleaseWatchTimeoutDeliversWithNothingObserved: a tag whose
// workflows never fired (missed webhook, ghost-wedged run) reaches the
// timeout with zero observations and is still woken — that miss is the whole
// point of the watcher.
func TestReleaseWatchTimeoutDeliversWithNothingObserved(t *testing.T) {
	t.Parallel()
	srv, _, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   time.Millisecond,
		quiet:   time.Millisecond,
		timeout: 20 * time.Millisecond,
		poll:    time.Millisecond,
	}

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 TIMEOUT delivery on an empty ledger", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeTimeout) {
		t.Fatalf("timeout prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchQuiescenceDefersSettle: a row still moving (a running job
// plus a quiet window measured from its last update) keeps the watch armed
// instead of settling on a stale terminal row.
func TestReleaseWatchQuiescenceDefersSettle(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   0,
		quiet:   time.Minute,
		timeout: 30 * time.Millisecond,
		poll:    time.Millisecond,
	}
	// A row still moving: last updated now, so the one-minute quiet window
	// never elapses inside the test budget.
	seedReleaseJobAt(t, jobs, state.JobKindRelease, state.JobStatusSucceeded, time.Now().UTC())

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	// The quiet window never elapses, so the timeout verdict fires instead —
	// and it is the only delivery.
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeTimeout) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchAtMostOncePerRepoTag: a second arming for the same
// (repo, tag) is ignored WHILE the watch is running, a duplicate settle
// signal for an already delivered watch delivers nothing (w.deliverd is the
// per-watch guard), and the finished watch prunes its registry entry (issue
// #858 review: the entry used to leak and silently block re-cuttings).
func TestReleaseWatchAtMostOncePerRepoTag(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)

	cut := armReleaseWatchForCut(t, srv)
	// Capture the armed watch, then assert the duplicate arming is a no-op
	// while it is running (registry dedup on repo+tag, same pointer).
	srv.releaseWatchMu.Lock()
	w := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	srv.releaseWatchMu.Unlock()
	if w == nil {
		t.Fatal("release watch registry lost the armed watch")
	}
	srv.armReleaseWatch(releaseWatchRepo, releaseWatchTag, releaseWatchSession, cut)
	srv.releaseWatchMu.Lock()
	still := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	n := len(srv.releaseWatches)
	srv.releaseWatchMu.Unlock()
	if still != w || n != 1 {
		t.Fatalf("duplicate (repo, tag) arming while active must be ignored (entry = armed watch: %v, len = %d)", still == w, n)
	}
	waitReleaseWatches(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1 after the first settle", n)
	}

	// The finished watch pruned its registry entry (no leak, and a re-cut
	// of the tag can arm afresh).
	srv.releaseWatchMu.Lock()
	pruned := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	srv.releaseWatchMu.Unlock()
	if pruned != nil {
		t.Fatal("finished watch must prune its registry entry")
	}

	// A duplicate settle signal for the same (captured) watch is refused
	// too: w.deliverd is the per-arming at-most-once guard.
	if delivered := srv.deliverReleaseWatch(context.Background(), w, releaseWatchOutcomeSettled); delivered {
		t.Fatal("deliverReleaseWatch reported a delivery for an already-delivered watch")
	}
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want still exactly 1 after the duplicate signal", n)
	}
}

// TestArmReleaseWatchForCutWrapper pins the exported wrapper's delegation
// contract (issue #961): ArmReleaseWatchForCut forwards to armReleaseWatch
// with the current UTC time as the cut, so with cfg.ReleaseWatch on it arms
// the (repo, tag) watch (registry entry, cutAt ≈ now, dedup while running),
// and with the flag off — like the seam wired into slackbot.Listener — it is
// a complete no-op. Empty inputs are no-ops as well.
func TestArmReleaseWatchForCutWrapper(t *testing.T) {
	t.Parallel()

	// Flag on: the wrapper arms through the single arbiter.
	srv, _, _, _ := releaseWatchFixture(t, sessions.StatusActive)
	before := time.Now().UTC()
	srv.ArmReleaseWatchForCut(releaseWatchRepo, releaseWatchTag, releaseWatchSession)
	after := time.Now().UTC()
	srv.releaseWatchMu.Lock()
	w := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	n := len(srv.releaseWatches)
	srv.releaseWatchMu.Unlock()
	if w == nil || n != 1 {
		t.Fatalf("ArmReleaseWatchForCut must arm the watch (entry = %v, len = %d)", w, n)
	}
	if w.repo != releaseWatchRepo || w.tag != releaseWatchTag || w.sessionID != releaseWatchSession {
		t.Fatalf("armed watch carries %+v, want the (repo, tag, session) passed to the wrapper", w)
	}
	if w.cutAt.Before(before) || w.cutAt.After(after) {
		t.Fatalf("wrapper cutAt = %v, want within [%v, %v] (time.Now().UTC() passthrough)", w.cutAt, before, after)
	}
	// Dedup still applies through the wrapper while the watch runs.
	srv.ArmReleaseWatchForCut(releaseWatchRepo, releaseWatchTag, releaseWatchSession)
	srv.releaseWatchMu.Lock()
	again := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	n = len(srv.releaseWatches)
	srv.releaseWatchMu.Unlock()
	if again != w || n != 1 {
		t.Fatalf("duplicate wrapper arming while active must be ignored (entry = armed watch: %v, len = %d)", again == w, n)
	}
	waitReleaseWatches(t, srv)

	// Empty repo/tag/session stay no-ops.
	srv.ArmReleaseWatchForCut("", releaseWatchTag, releaseWatchSession)
	srv.ArmReleaseWatchForCut(releaseWatchRepo, "", releaseWatchSession)
	srv.ArmReleaseWatchForCut(releaseWatchRepo, releaseWatchTag, "")
	srv.releaseWatchMu.Lock()
	n = len(srv.releaseWatches)
	srv.releaseWatchMu.Unlock()
	if n != 0 {
		t.Fatalf("empty-input wrapper calls armed %d watches, want 0", n)
	}

	// Flag off: the wrapper is a complete no-op (cfg.ReleaseWatch gate).
	off, _, _, _ := releaseWatchFixture(t, sessions.StatusActive)
	off.releaseWatch = false
	off.ArmReleaseWatchForCut(releaseWatchRepo, releaseWatchTag, releaseWatchSession)
	off.releaseWatchMu.Lock()
	n = len(off.releaseWatches)
	off.releaseWatchMu.Unlock()
	if n != 0 {
		t.Fatalf("wrapper armed %d watches with the flag off, want 0", n)
	}
}

// TestReleaseWatchRecutRearmsAfterCompletion: after a watch completes, a
// re-cut of the same tag arms a FRESH watch that delivers again (issue #858
// review): re-cutting a tag after a failed/incomplete release must not be
// silently ignored for the hub process lifetime.
func TestReleaseWatchRecutRearmsAfterCompletion(t *testing.T) {
	t.Parallel()
	srv, _, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)

	// First cut: empty ledger, so it reaches TIMEOUT at the budget.
	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 from the first watch", n)
	}

	// The re-cut arms a fresh watch (the pruned registry entry no longer
	// dedups it away) and delivers its own verdict.
	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)
	if n := daemon.promptCount(); n != 2 {
		t.Fatalf("daemon prompts = %d, want 2 (a re-cut after the first watch completed must arm a fresh watch)", n)
	}
}

// TestReleaseWatchRecutArmsWhileDeliveryInFlight: a re-cut of the same tag
// must arm a FRESH watch while the previous watch is still finishing its
// synchronous delivery (registry entry present, w.deliverd already claimed)
// — the delivery can block up to waveWrapUpWaitTimeout in the daemon-wait
// retry loop, and deduping on the mere presence of the entry silently dropped
// the re-cut for the process lifetime (issue #858 review).
func TestReleaseWatchRecutArmsWhileDeliveryInFlight(t *testing.T) {
	t.Parallel()
	srv, _, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)

	// Stand in for the previous watch: delivered, goroutine still inside
	// deliverReleaseWatch (simulated by the entry not yet pruned).
	stale := &releaseWatch{
		repo:      releaseWatchRepo,
		tag:       releaseWatchTag,
		sessionID: releaseWatchSession,
		cutAt:     releaseWatchCut(),
		timing:    srv.releaseWatchTiming,
		deliverd:  true,
	}
	srv.releaseWatchMu.Lock()
	if srv.releaseWatches == nil {
		srv.releaseWatches = map[string]*releaseWatch{}
	}
	srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag] = stale
	srv.releaseWatchMu.Unlock()

	// The re-cut must arm afresh instead of being deduped away.
	armReleaseWatchForCut(t, srv)
	srv.releaseWatchMu.Lock()
	fresh := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	srv.releaseWatchMu.Unlock()
	if fresh == nil || fresh == stale {
		t.Fatal("a re-cut while the previous delivery is in flight must replace the entry with a fresh watch")
	}
	waitReleaseWatches(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 from the freshly armed re-cut watch", n)
	}
	srv.releaseWatchMu.Lock()
	leftover := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	srv.releaseWatchMu.Unlock()
	if leftover != nil {
		t.Fatal("the finished re-cut watch must prune its registry entry")
	}
}

// failingLedgerJobs fails every ledger read, so the watch loop can only
// leave via the read-error + timeout-budget backstop branch.
type failingLedgerJobs struct{ state.JobStore }

func (failingLedgerJobs) ListJobsByRepoKinds(context.Context, string, []state.JobKind, time.Time, int) ([]state.Job, error) {
	return nil, errors.New("ledger read down")
}

// TestReleaseWatchTimeoutGiveUpLogsOnUndeliveredVerdict: on the TIMEOUT
// backstop — budget expired with reads still failing — an undelivered verdict
// must log a watch-level give-up line with the same shape as the
// delivery-failure branch (issue #858 review), not exit silently.
func TestReleaseWatchTimeoutGiveUpLogsOnUndeliveredVerdict(t *testing.T) {
	srv, _, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.jobs = failingLedgerJobs{srv.jobs}
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   5 * time.Millisecond,
		quiet:   5 * time.Millisecond,
		timeout: 30 * time.Millisecond,
		poll:    5 * time.Millisecond,
	}

	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(old) })

	// A nonexistent audit session makes the TIMEOUT delivery fail too, so
	// the backstop branch exits with the verdict undelivered.
	srv.armReleaseWatch(releaseWatchRepo, releaseWatchTag, "sess-missing", releaseWatchCut())
	waitReleaseWatches(t, srv)

	want := fmt.Sprintf("release watch: TIMEOUT verdict for %s@%s undelivered past the timeout budget; giving up", releaseWatchRepo, releaseWatchTag)
	if !strings.Contains(buf.String(), want) {
		t.Fatalf("missing give-up log line %q in:\n%s", want, buf.String())
	}
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 (the audit session does not exist)", n)
	}
}

// TestReleaseWatchFlagOffIsNoOp: with the flag off (the default), a release
// cut from an audit session arms nothing and wakes nobody.
func TestReleaseWatchFlagOffIsNoOp(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.releaseWatch = false
	seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusFailed)

	srv.publishReleaseCreated(releaseWatchRepo, releaseWatchTag, "https://github.com/o/r/releases/tag/v1.2.3", releaseWatchSession, "")
	waitReleaseWatches(t, srv)
	time.Sleep(20 * time.Millisecond)

	if n := len(srv.releaseWatches); n != 0 {
		t.Fatalf("armed watches = %d, want 0 with the flag off", n)
	}
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 with the flag off", n)
	}
}

// TestReleaseWatchArmedByPublishReleaseCreated: the release_created publish
// path arms the watch for both origin shapes — an empty session id arms
// nothing, and the session-carrying cut does.
func TestReleaseWatchArmedByPublishReleaseCreated(t *testing.T) {
	t.Parallel()
	srv, _, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   time.Hour, // no settle path: only a fast-fail could deliver
		quiet:   time.Hour,
		timeout: time.Hour,
		poll:    time.Millisecond,
	}

	// A cut with no session id (tag-only, no audit origin) arms nothing.
	srv.publishReleaseCreated(releaseWatchRepo, "v9.9.9", "", "", "")
	if n := len(srv.releaseWatches); n != 0 {
		t.Fatalf("armed watches = %d, want 0 for a cut with no session id", n)
	}

	// The audit-originated cut arms the watch for (repo, tag).
	srv.publishReleaseCreated(releaseWatchRepo, releaseWatchTag, "https://example.invalid/r", releaseWatchSession, "slack")
	if _, ok := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]; !ok {
		t.Fatal("publishReleaseCreated did not arm a release watch for the audit session cut")
	}
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 before any observation lands", n)
	}
	// Retire the watch (the windows are an hour out, so it would otherwise
	// outlive the test) and wait for the goroutine to unwind.
	srv.releaseWatchMu.Lock()
	srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag].deliverd = true
	srv.releaseWatchMu.Unlock()
	waitReleaseWatches(t, srv)
}

// TestReleaseWatchSplitTopologyDispatch pins the three delivery states
// through the wave wrap-up's state-aware path: active → prompt, paused →
// resume-then-prompt exactly once, closed → fork the closed session and
// prompt the fork (without consuming the wave wrap-up's WaveWrapUpAt guard).
func TestReleaseWatchSplitTopologyDispatch(t *testing.T) {
	t.Parallel()

	t.Run("active", func(t *testing.T) {
		t.Parallel()
		srv, jobs, daemon, sp := releaseWatchFixture(t, sessions.StatusActive)
		seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)

		armReleaseWatchForCut(t, srv)
		waitReleaseWatches(t, srv)

		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want 1 on the active path", n)
		}
		if n := sp.spawnCount(); n != 0 {
			t.Fatalf("spawner spawns = %d, want 0 (an active session needs no resume)", n)
		}
	})

	t.Run("paused", func(t *testing.T) {
		t.Parallel()
		srv, jobs, daemon, sp := releaseWatchFixture(t, sessions.StatusPaused)
		seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)

		armReleaseWatchForCut(t, srv)
		waitReleaseWatches(t, srv)

		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want exactly 1 after resume-then-prompt", n)
		}
		if n := sp.spawnCount(); n != 1 {
			t.Fatalf("spawner spawns = %d, want exactly 1 (resume exactly once)", n)
		}
		if meta := loadReleaseMeta(t, srv, releaseWatchSession); meta.Status != sessions.StatusActive {
			t.Fatalf("session status = %q after resume, want active", meta.Status)
		}
	})

	t.Run("closed", func(t *testing.T) {
		t.Parallel()
		srv, jobs, daemon, sp := releaseWatchFixture(t, sessions.StatusClosed)
		seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)

		armReleaseWatchForCut(t, srv)
		waitReleaseWatches(t, srv)

		if n := sp.spawnCount(); n != 1 {
			t.Fatalf("spawner spawns = %d, want 1 (the closed-session fork)", n)
		}
		spec := sp.spawnSpecs()[0]
		if spec.SessionID == releaseWatchSession {
			t.Fatal("release watch must fork a fresh session, not re-spawn the closed audit session")
		}
		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want 1 delivered to the fork", n)
		}
		p := daemon.lastPrompt()
		if !strings.Contains(p, releaseWatchForkPromptSuffix(releaseWatchSession)) {
			t.Fatalf("fork prompt missing the original-session pointer:\n%s", p)
		}
		// The closed path must NOT consume the wave wrap-up guard: the
		// release watch carries its own in-memory at-most-once.
		if meta := loadReleaseMeta(t, srv, releaseWatchSession); meta.WaveWrapUpAt != "" {
			t.Fatalf("WaveWrapUpAt = %q, want empty (the release watch must not consume the wave wrap-up guard)", meta.WaveWrapUpAt)
		}
		if fork := loadReleaseMeta(t, srv, spec.SessionID); fork.ForkedFrom != releaseWatchSession {
			t.Fatalf("fork forked_from = %q, want %s", fork.ForkedFrom, releaseWatchSession)
		}
	})
}

// TestReleaseWatchCloseDuringDeliveryForksUsesWatchSuffix: an audit session
// closed AFTER the live-path snapshot but before/during the dispatch answers
// 409 session_inactive/closed; the close-during-delivery recovery forks it
// and delivers to the fork — and that fork must get the release watch's own
// fork suffix (pointing get_release_status at this repo/tag and the original
// session), NOT the planner-specific waveWrapUpForkPromptSuffix (issue #858
// review: the shared deliverWaveWrapUp used to hard-code the wrap-up suffix).
func TestReleaseWatchCloseDuringDeliveryForksUsesWatchSuffix(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, _, _, _ := releaseWatchFixture(t, sessions.StatusActive)

	// A fake web-tier internal listener with exactly the close-during-
	// delivery behavior: the audit session (active in the hub store at the
	// snapshot, so the live path is taken) answers 409 session_inactive/
	// closed on prompt, its fork answers the release-verify prompt, and the
	// fork route hands back an active fork of the audit session.
	const forkID = "fork-audit-1"
	var (
		mu          sync.Mutex
		auditHits   int
		forkPrompts []string
	)
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		segs := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(segs) != 4 || segs[0] != "internal" || segs[1] != "sessions" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		id, action := segs[2], segs[3]
		switch action {
		case "prompt":
			var req struct {
				Prompt string `json:"prompt"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			defer mu.Unlock()
			switch id {
			case releaseWatchSession:
				auditHits++
				writeJSON(w, http.StatusConflict, map[string]any{
					"success": false,
					"error":   "session is closed; resume it before prompting",
					"status":  string(sessions.StatusClosed),
					"code":    DispatchCodeSessionInactive,
				})
			case forkID:
				forkPrompts = append(forkPrompts, req.Prompt)
				writeJSON(w, http.StatusOK, map[string]any{"success": true})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		case "fork":
			if id != releaseWatchSession {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			writeJSON(w, http.StatusOK, sessions.Metadata{
				SessionID:  forkID,
				Status:     sessions.StatusActive,
				Repo:       releaseWatchRepo,
				ForkedFrom: releaseWatchSession,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(web.Close)
	srv.webInternalURL = web.URL

	w := &releaseWatch{
		repo:      releaseWatchRepo,
		tag:       releaseWatchTag,
		sessionID: releaseWatchSession,
		cutAt:     releaseWatchCut(),
		timing:    srv.releaseWatchTiming.withDefaults(),
	}
	if !srv.deliverReleaseWatch(ctx, w, releaseWatchOutcomeSettled) {
		t.Fatal("deliverReleaseWatch reported no delivery")
	}

	mu.Lock()
	defer mu.Unlock()
	if auditHits != 1 {
		t.Fatalf("audit-session prompt attempts = %d, want 1 (the close-during-delivery 409)", auditHits)
	}
	if len(forkPrompts) != 1 {
		t.Fatalf("fork prompts = %d, want 1 delivered to the close-during-delivery fork", len(forkPrompts))
	}
	p := forkPrompts[0]
	if !strings.Contains(p, releaseWatchForkPromptSuffix(releaseWatchSession)) {
		t.Fatalf("fork prompt missing the release watch's own fork suffix:\n%s", p)
	}
	// The planner-specific wave wrap-up suffix must NOT ride along: it
	// would tell the fork to call get_session_progress (empty linkage),
	// contradicting the release-verify instructions.
	if strings.Contains(p, waveWrapUpForkPromptSuffix(releaseWatchSession)) || strings.Contains(p, "get_session_progress") {
		t.Fatalf("fork prompt carries the planner-specific wave wrap-up instructions:\n%s", p)
	}
	if !strings.Contains(p, releaseWatchOutcomeSettled) || !strings.Contains(p, "get_release_status") {
		t.Fatalf("fork prompt missing the release-verify verdict/get_release_status instructions:\n%s", p)
	}
}

// flakyMetadataState is a SessionStateStore wrapper that fails Get for one
// session id up to failCount times (failCount < 0 = every call) before
// delegating to the wrapped store: it simulates a transient (or permanent)
// metadata-store read failure at the release watch's delivery tick.
type flakyMetadataState struct {
	state.SessionStateStore
	mu        sync.Mutex
	id        string
	failCount int
	attempts  int
}

func (f *flakyMetadataState) Get(ctx context.Context, id string) (*sessions.Metadata, error) {
	if id == f.id {
		f.mu.Lock()
		f.attempts++
		fail := f.failCount < 0 || f.attempts <= f.failCount
		f.mu.Unlock()
		if fail {
			return nil, errors.New("transient metadata store failure")
		}
	}
	return f.SessionStateStore.Get(ctx, id)
}

func (f *flakyMetadataState) getAttempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempts
}

// TestReleaseWatchTransientMetadataFailureRetries: a transient metadata-store
// read failure at the verdict tick must not consume the verdict (issue #858
// review): deliverReleaseWatch used to claim w.deliverd before loading the
// session metadata and watchRelease ignored the failed return, so a single
// read error dropped the verification permanently. The watch must retry on
// the next poll within the timeout budget and deliver once the read
// recovers.
func TestReleaseWatchTransientMetadataFailureRetries(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   10 * time.Millisecond,
		quiet:   10 * time.Millisecond,
		timeout: 300 * time.Millisecond,
		poll:    time.Millisecond,
	}
	// A fresh cut so the timeout budget is still live when the first
	// delivery attempt fails; the settle observation lands just after it
	// (its quiet window elapses within the budget).
	cut := time.Now().UTC()
	fail := &flakyMetadataState{SessionStateStore: srv.state, id: releaseWatchSession, failCount: 1}
	srv.state = fail
	seedReleaseJobAt(t, jobs, state.JobKindRelease, state.JobStatusSucceeded, cut.Add(5*time.Millisecond))
	srv.armReleaseWatch(releaseWatchRepo, releaseWatchTag, releaseWatchSession, cut)

	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 (a transient metadata read failure must retry, not drop the verdict)", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeSettled) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeSettled, p)
	}
	if n := fail.getAttempts(); n < 2 {
		t.Fatalf("metadata reads = %d, want >= 2 (the watch must retry after the transient failure)", n)
	}
}

// TestReleaseWatchPermanentMetadataFailureTerminatesAtTimeout: a session
// whose metadata can never be read must not spin the watcher forever, and
// must not consume the at-most-once flag on the failed reads: the watch
// retries while the timeout budget remains and terminates once the budget
// has expired, without any delivery.
func TestReleaseWatchPermanentMetadataFailureTerminatesAtTimeout(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   10 * time.Millisecond,
		quiet:   10 * time.Millisecond,
		timeout: 30 * time.Millisecond,
		poll:    time.Millisecond,
	}
	cut := time.Now().UTC()
	fail := &flakyMetadataState{SessionStateStore: srv.state, id: releaseWatchSession, failCount: -1}
	srv.state = fail
	seedReleaseJobAt(t, jobs, state.JobKindRelease, state.JobStatusSucceeded, cut.Add(5*time.Millisecond))
	srv.armReleaseWatch(releaseWatchRepo, releaseWatchTag, releaseWatchSession, cut)

	// The wait proves the goroutine terminates at the budget bound instead
	// of looping on the permanently failing read.
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 (an unreadable session cannot be delivered to)", n)
	}
	if n := fail.getAttempts(); n < 2 {
		t.Fatalf("metadata reads = %d, want >= 2 (the watch must retry while budget remains)", n)
	}
	srv.releaseWatchMu.Lock()
	defer srv.releaseWatchMu.Unlock()
	if w := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]; w != nil && w.deliverd {
		t.Fatal("a failed delivery must not consume the at-most-once delivered flag")
	}
}

// TestBuildReleaseVerifyPromptCarriesCutAndVerdict pins the prompt's
// load-bearing pieces: the hub-side verdict hint, the RFC3339 cut time as the
// get_release_status `since` value, and the three verdict lines.
func TestBuildReleaseVerifyPromptCarriesCutAndVerdict(t *testing.T) {
	t.Parallel()
	cut := time.Date(2026, 12, 22, 9, 30, 0, 0, time.UTC).Format(time.RFC3339)
	p := BuildReleaseVerifyPrompt("o/r", "v1.2.3", releaseWatchOutcomeSettled, cut)
	for _, want := range []string{
		releaseWatchOutcomeSettled,
		`"o/r"`,
		`"v1.2.3"`,
		cut,
		"RELEASE VERIFIED",
		"RELEASE FAILED",
		"RELEASE INCOMPLETE",
		"create_draft",
	} {
		if !strings.Contains(p, want) {
			t.Errorf("prompt missing %q:\n%s", want, p)
		}
	}
}

// failingJobStore fails every ledger query, simulating a JobStore that is
// misconfigured or unreachable for the process lifetime.
type failingJobStore struct {
	state.JobStore
}

func (failingJobStore) ListJobsByRepoKinds(ctx context.Context, repo string, kinds []state.JobKind, since time.Time, limit int) ([]state.Job, error) {
	return nil, errors.New("store unavailable")
}

// TestReleaseWatchStoreFailureStillTimesOut: a store read that keeps
// failing must not wedge the watch past its documented timeout bound — the
// loop delivers TIMEOUT exactly once and terminates instead of polling and
// logging forever.
func TestReleaseWatchStoreFailureStillTimesOut(t *testing.T) {
	t.Parallel()
	srv, _, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.jobs = failingJobStore{}
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   time.Millisecond,
		quiet:   time.Millisecond,
		timeout: 20 * time.Millisecond,
		poll:    time.Millisecond,
	}

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 TIMEOUT delivery under a permanently failing store read", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeTimeout) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// blockingJobStore blocks every ledger read until the read context is cut
// off, simulating a stalled store read (an unreachable Postgres, a wedged
// GCS call) that ignores anything but its context deadline.
type blockingJobStore struct {
	state.JobStore
}

func (blockingJobStore) ListJobsByRepoKinds(ctx context.Context, repo string, kinds []state.JobKind, since time.Time, limit int) ([]state.Job, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestReleaseWatchStalledStoreReadIsCutOffByReadTimeout: a store read that
// blocks forever must be cut off by the watcher's bounded read context
// (issue #858 review): unbounded context.Background() reads used to let a
// stalled store pin the watcher goroutine (and releaseWatchWG) indefinitely
// past the timeout budget. The watch must still reach TIMEOUT quickly.
func TestReleaseWatchStalledStoreReadIsCutOffByReadTimeout(t *testing.T) {
	t.Parallel()
	srv, _, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.jobs = blockingJobStore{}
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   time.Millisecond,
		quiet:   time.Millisecond,
		timeout: 20 * time.Millisecond,
		poll:    time.Millisecond,
	}

	start := time.Now()
	armReleaseWatchForCut(t, srv)
	// waitReleaseWatches fails the test at 20s if the watcher wedged; the
	// bounded read context must cut the stalled read off long before that.
	waitReleaseWatches(t, srv)
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("watcher took %v; the stalled store read must be cut off by the bounded read context", elapsed)
	}

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 TIMEOUT delivery after the stalled read is cut off", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeTimeout) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchRolledBackDeploymentFastFails: a rolled_back deployment
// record is the deploy system explicitly signaling failure, so it must
// fast-fail (FAILED hint) rather than settle with SETTLED. With the grace,
// quiet, and timeout windows an hour out, the FAILED verdict is the only
// path that could have fired.
func TestReleaseWatchRolledBackDeploymentFastFails(t *testing.T) {
	t.Parallel()
	srv, _, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   time.Hour,
		quiet:   time.Hour,
		timeout: time.Hour,
		poll:    time.Millisecond,
	}
	updatedAt := releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339)
	doc, err := json.Marshal(DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         releaseWatchTag,
		Environment: "production",
		Status:      DeploymentStatusRolledBack,
		UpdatedAt:   updatedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.deployments = &stubDeploymentStore{docs: []state.DeploymentRecordDoc{{
		Repo:        releaseWatchRepo,
		Tag:         releaseWatchTag,
		Environment: "production",
		Doc:         doc,
	}}}

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 (a rolled_back deployment must fast-fail past grace)", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeFailed) {
		t.Fatalf("rolled-back prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeFailed, p)
	}
}

// stubDeploymentStore serves a fixed record list for the release-watch
// tests (only List is consulted).
type stubDeploymentStore struct {
	state.DeploymentStore
	docs []state.DeploymentRecordDoc
}

func (s *stubDeploymentStore) List(ctx context.Context, repo string) ([]state.DeploymentRecordDoc, error) {
	return s.docs, nil
}

// seedDeploymentRecords serves the given records through a stub DeploymentStore.
func seedDeploymentRecords(t *testing.T, srv *Server, records ...DeploymentRecord) {
	t.Helper()
	docs := make([]state.DeploymentRecordDoc, 0, len(records))
	for _, rec := range records {
		doc, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		docs = append(docs, state.DeploymentRecordDoc{
			Repo:        rec.Repo,
			Tag:         rec.Tag,
			Environment: rec.Environment,
			Doc:         doc,
		})
	}
	srv.deployments = &stubDeploymentStore{docs: docs}
}

// TestReleaseWatchStalePreCutDeploymentRecordDoesNotSettle: a verified
// deployment record for the watched tag persisted by a previous incarnation
// of the release (re-cut on the same tag) is arbitrarily old pre-cut evidence:
// it must be pinned out of both the observation set and the settle
// corroboration, so the watch cannot deliver SETTLED on it and instead
// reaches the timeout.
func TestReleaseWatchStalePreCutDeploymentRecordDoesNotSettle(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	// An unrelated-in-time ledger row lands after the cut (untagged, so it
	// alone cannot attribute this tag's settle).
	seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)
	// A verified record for this tag from before the cut.
	staleAt := releaseWatchCut().Add(-time.Hour).UTC().Format(time.RFC3339)
	seedDeploymentRecords(t, srv, DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         releaseWatchTag,
		Environment: "production",
		Status:      DeploymentStatusVerified,
		UpdatedAt:   staleAt,
	})

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1", n)
	}
	p := daemon.lastPrompt()
	if strings.Contains(p, releaseWatchOutcomeSettled) {
		t.Fatalf("stale pre-cut deployment record must not settle the watch:\n%s", p)
	}
	if !strings.Contains(p, releaseWatchOutcomeTimeout) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchOtherTagDeploymentDoesNotSettleUntaggedLedger: ledger jobs
// carry no tag, so a repo+kind+since ledger row created after the cut for
// ANY tag must not settle the watch on its own when the repo is
// deploy-tracking (a second release, or a chart/container deploy of another
// tag, landed in the window): without a post-cut record for THIS tag the
// watch holds the settle and reaches the timeout instead. A tagged no-op
// row (skipped/neutral) or a tagged stale_queued reaper row likewise cannot
// supply the tag-scoped evidence for an untagged positive (issue #946 — see
// TestReleaseWatchTaggedNoOpDoesNotCrossCorroborate).
func TestReleaseWatchOtherTagDeploymentDoesNotSettleUntaggedLedger(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)
	seedDeploymentRecords(t, srv, DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         "v9.9.9", // another tag's post-cut deploy in the same repo
		Environment: "production",
		Status:      DeploymentStatusVerified,
		UpdatedAt:   releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339),
	})

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1", n)
	}
	p := daemon.lastPrompt()
	if strings.Contains(p, releaseWatchOutcomeSettled) {
		t.Fatalf("other-tag deployment record must not corroborate this tag's settle:\n%s", p)
	}
	if !strings.Contains(p, releaseWatchOutcomeTimeout) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchPostCutDeploymentCorroboratesSettle: the corroboration
// gate must not wedge the healthy path — a post-cut verified record for this
// tag supplies the tag-scoped evidence the untagged ledger rows lack, and the
// watch settles with SETTLED as before.
func TestReleaseWatchPostCutDeploymentCorroboratesSettle(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)
	seedDeploymentRecords(t, srv, DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         releaseWatchTag,
		Environment: "production",
		Status:      DeploymentStatusVerified,
		UpdatedAt:   releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339),
	})

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1 on the corroborated settle", n)
	}
	p := daemon.lastPrompt()
	if !strings.Contains(p, releaseWatchOutcomeSettled) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeSettled, p)
	}
}

// TestReleaseWatchTagMatchedLedgerRowSettlesDeployTrackingRepo: a ledger row
// carrying the watched tag as its git ref (ExternalRef.Ref) is tag-attributable
// evidence (issue #927): a deploy-tracking repo whose deployment records are
// all for ANOTHER tag settles on the tag-matched row alone — no deployment
// record for this tag is needed.
func TestReleaseWatchTagMatchedLedgerRowSettlesDeployTrackingRepo(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	seedReleaseJobAtRef(t, jobs, state.JobKindRelease, state.JobStatusSucceeded, releaseWatchCut().Add(time.Second), releaseWatchTag)
	// Deploy-tracking: the repo posts a post-cut deployment record — but for
	// another tag, so the only tag-scoped evidence for THIS cut is the
	// tag-matched ledger row.
	seedDeploymentRecords(t, srv, DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         "v9.9.9",
		Environment: "production",
		Status:      DeploymentStatusVerified,
		UpdatedAt:   releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339),
	})

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1 on the tag-matched settle", n)
	}
	p := daemon.lastPrompt()
	if !strings.Contains(p, releaseWatchOutcomeSettled) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeSettled, p)
	}
}

// TestReleaseWatchPreCutTagMatchedRowDoesNotSettle: the cut pin holds on the
// ledger side too (issue #927): a tag-matched row created BEFORE the cut — a
// previous incarnation of a re-cut tag — is out of the scan's since=cutoff,
// so it neither observes nor corroborates the settle, and the watch reaches
// the timeout instead.
func TestReleaseWatchPreCutTagMatchedRowDoesNotSettle(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	// A tag-matched row from before the cut (stale re-cut evidence).
	seedReleaseJobAtRef(t, jobs, state.JobKindRelease, state.JobStatusSucceeded, releaseWatchCut().Add(-time.Hour), releaseWatchTag)
	// Deploy-tracking with an unrelated other-tag record post-cut, so the
	// watch has an observation but no tag-scoped corroboration for this cut.
	seedDeploymentRecords(t, srv, DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         "v9.9.9",
		Environment: "production",
		Status:      DeploymentStatusVerified,
		UpdatedAt:   releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339),
	})

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1", n)
	}
	p := daemon.lastPrompt()
	if strings.Contains(p, releaseWatchOutcomeSettled) {
		t.Fatalf("a pre-cut tag-matched row must not corroborate this cut's settle:\n%s", p)
	}
	if !strings.Contains(p, releaseWatchOutcomeTimeout) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchOtherTagRefRowDoesNotSettleDeployTrackingRepo: a ledger row
// carrying a DIFFERENT tag's git ref is not this tag's evidence (issue #927):
// for a deploy-tracking repo it behaves exactly like an untagged row — the
// watch holds the settle and reaches the timeout.
func TestReleaseWatchOtherTagRefRowDoesNotSettleDeployTrackingRepo(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	seedReleaseJobAtRef(t, jobs, state.JobKindRelease, state.JobStatusSucceeded, releaseWatchCut().Add(time.Second), "v9.9.9")
	seedDeploymentRecords(t, srv, DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         "v9.9.9",
		Environment: "production",
		Status:      DeploymentStatusVerified,
		UpdatedAt:   releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339),
	})

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1", n)
	}
	p := daemon.lastPrompt()
	if strings.Contains(p, releaseWatchOutcomeSettled) {
		t.Fatalf("a ledger row for another tag's ref must not corroborate this tag's settle:\n%s", p)
	}
	if !strings.Contains(p, releaseWatchOutcomeTimeout) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchTagFieldRowSettlesDeployTrackingRepo covers issue #933:
// a dispatch-cut release records the tag on ExternalRef.Tag (Ref keeps the
// dispatch ref), so the watch's tag-scoped corroboration reads the Tag — a
// tag-only-Tag ledger row corroborates the settle of a deploy-tracking repo
// exactly like a tag-matched Ref did.
func TestReleaseWatchTagFieldRowSettlesDeployTrackingRepo(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	// Dispatch-cut shape: the cut tag on Tag, the dispatch ref on Ref.
	seedReleaseJobWithTag(t, jobs, state.JobKindRelease, state.JobStatusSucceeded, releaseWatchCut().Add(time.Second), releaseWatchTag, "main")
	// Deploy-tracking: a post-cut deployment record for ANOTHER tag — the
	// only tag-scoped evidence for this cut is the Tag-field row.
	seedDeploymentRecords(t, srv, DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         "v9.9.9",
		Environment: "production",
		Status:      DeploymentStatusVerified,
		UpdatedAt:   releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339),
	})

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1 on the Tag-field settle", n)
	}
	p := daemon.lastPrompt()
	if !strings.Contains(p, releaseWatchOutcomeSettled) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeSettled, p)
	}
}

// TestReleaseWatchOtherTagFieldRowDoesNotSettleDeployTrackingRepo: the mirror
// guard (issue #933) — a ledger row tagged for a DIFFERENT cut is not this
// tag's evidence even though it carries a Tag: the watch holds the settle
// and reaches the timeout.
func TestReleaseWatchOtherTagFieldRowDoesNotSettleDeployTrackingRepo(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	seedReleaseJobWithTag(t, jobs, state.JobKindRelease, state.JobStatusSucceeded, releaseWatchCut().Add(time.Second), "v9.9.9", "main")
	seedDeploymentRecords(t, srv, DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         "v9.9.9",
		Environment: "production",
		Status:      DeploymentStatusVerified,
		UpdatedAt:   releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339),
	})

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1", n)
	}
	p := daemon.lastPrompt()
	if strings.Contains(p, releaseWatchOutcomeSettled) {
		t.Fatalf("a ledger row tagged for another cut must not corroborate this tag's settle:\n%s", p)
	}
	if !strings.Contains(p, releaseWatchOutcomeTimeout) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchTagMatchedFailedRowFastFails: a failed tag-matched ledger
// row fast-fails like any other failure evidence (issue #927): with the grace,
// quiet, and timeout windows an hour out, the FAILED verdict is the only path
// that could have fired.
func TestReleaseWatchTagMatchedFailedRowFastFails(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   time.Hour,
		quiet:   time.Hour,
		timeout: time.Hour,
		poll:    time.Millisecond,
	}
	seedReleaseJobAtRef(t, jobs, state.JobKindRelease, state.JobStatusFailed, releaseWatchCut().Add(time.Second), releaseWatchTag)

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 (a failed tag-matched row must fast-fail past grace)", n)
	}
	if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeFailed) {
		t.Fatalf("fast-fail prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeFailed, p)
	}
}

// failingDeploymentStore fails every deployment-record query, simulating a
// DeploymentStore outage for the process lifetime.
type failingDeploymentStore struct {
	state.DeploymentStore
}

func (failingDeploymentStore) List(ctx context.Context, repo string) ([]state.DeploymentRecordDoc, error) {
	return nil, errors.New("deployment store unavailable")
}

// releaseWatchVerdictHint is the backtick-quoted verdict-hint form the
// delivered prompt embeds ("...hub-side verdict: `SETTLED` (cut at ...)");
// the instruction text also mentions the literal strings RELEASE VERIFIED /
// RELEASE FAILED / RELEASE INCOMPLETE, so absence/presence assertions on a
// bare outcome word would false-positive — the quoted form pins the actual
// hub-side verdict.
func releaseWatchVerdictHint(outcome string) string { return "`" + outcome + "`" }

// TestReleaseWatchSkippedNoOpDoesNotFastFailOrBlockSettle: under the #925
// catch-all population, an `if:`-gated skipped run (#822) or a neutral
// conclusion of an incidental workflow in tag context is a gated no-op, not
// failure evidence (issue #934): it does not fast-fail a healthy cut, and
// the watch still settles with SETTLED once the succeeded pipeline's row has
// had its quiet window.
func TestReleaseWatchSkippedNoOpDoesNotFastFailOrBlockSettle(t *testing.T) {
	t.Parallel()
	for _, conclusion := range []string{"skipped", "neutral"} {
		t.Run(conclusion, func(t *testing.T) {
			t.Parallel()
			srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
			seedReleaseJobConclusion(t, jobs, state.JobKindRelease, state.JobStatusCancelled, conclusion, releaseWatchCut().Add(time.Second), releaseWatchTag)
			seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)

			armReleaseWatchForCut(t, srv)
			waitReleaseWatches(t, srv)

			if n := daemon.promptCount(); n != 1 {
				t.Fatalf("daemon prompts = %d, want exactly 1 on settle", n)
			}
			p := daemon.lastPrompt()
			if strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeFailed)) {
				t.Fatalf("a %q no-op row must not fast-fail a healthy cut:\n%s", conclusion, p)
			}
			if !strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeSettled)) {
				t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeSettled, p)
			}
		})
	}
}

// TestReleaseWatchNoOpOnlyLedgerNeverSettles: a watch whose ONLY observations
// are non-failure no-op rows must not settle as verified (issue #934's
// false-SETTLED guard): the no-op rows are terminal and count toward the
// quiet window, but with no positive artifact observation the settle is held
// and the watch lands TIMEOUT — the right verdict for a cut whose artifact
// pipelines never fired.
func TestReleaseWatchNoOpOnlyLedgerNeverSettles(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   10 * time.Millisecond,
		quiet:   10 * time.Millisecond,
		timeout: 100 * time.Millisecond,
		poll:    time.Millisecond,
	}
	seedReleaseJobConclusion(t, jobs, state.JobKindRelease, state.JobStatusCancelled, "skipped", releaseWatchCut().Add(time.Second), releaseWatchTag)

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1", n)
	}
	p := daemon.lastPrompt()
	if strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeSettled)) {
		t.Fatalf("an all-no-op ledger must never settle as verified:\n%s", p)
	}
	if strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeFailed)) {
		t.Fatalf("an all-no-op ledger must not fast-fail:\n%s", p)
	}
	if !strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeTimeout)) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchDecideNoOpWeighting pins the pure verdict step of the
// issue #934 rule: a genuinely cancelled row still fast-fails past grace;
// a no-op row is terminal and counts toward the quiet window but is neither
// fast-fail evidence nor the positive observation that settles a watch; an
// all-no-op ledger never settles and lands TIMEOUT at the budget.
func TestReleaseWatchDecideNoOpWeighting(t *testing.T) {
	t.Parallel()
	cut := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := &releaseWatch{
		repo:  releaseWatchRepo,
		tag:   releaseWatchTag,
		cutAt: cut,
		timing: releaseWatchTiming{
			grace:   10 * time.Second,
			quiet:   10 * time.Second,
			timeout: time.Minute,
			poll:    time.Millisecond,
		},
	}
	at := func(d time.Duration) time.Time { return cut.Add(d) }
	noOp := releaseWatchObservation{Label: "release/lint.yml=cancelled", Terminal: true, NoOp: true, UpdatedAt: at(5 * time.Second)}
	succeeded := releaseWatchObservation{Label: "release/containers.yml=succeeded", Terminal: true, UpdatedAt: at(5 * time.Second)}
	cancelled := releaseWatchObservation{Label: "release/containers.yml=cancelled", Terminal: true, Failed: true, UpdatedAt: at(5 * time.Second)}

	// A genuinely cancelled row fast-fails immediately — grace does not
	// block it, and a co-present no-op row changes nothing.
	if d := releaseWatchDecide(w, []releaseWatchObservation{noOp, cancelled}, releaseWatchScope{}, at(time.Second)); d.Outcome != releaseWatchOutcomeFailed || !d.Done {
		t.Fatalf("decide(cancelled) = %+v, want immediate FAILED", d)
	}

	// A no-op row is terminal and holds the quiet window: the healthy cut
	// is not settled before quiet elapses from the LAST update...
	if d := releaseWatchDecide(w, []releaseWatchObservation{noOp, succeeded}, releaseWatchScope{}, at(12*time.Second)); d.Done {
		t.Fatalf("decide within quiet = %+v, want no verdict yet", d)
	}
	// ...and settles once it has, past grace.
	if d := releaseWatchDecide(w, []releaseWatchObservation{noOp, succeeded}, releaseWatchScope{}, at(16*time.Second)); d.Outcome != releaseWatchOutcomeSettled || !d.Done {
		t.Fatalf("decide(quiet elapsed) = %+v, want SETTLED", d)
	}

	// An all-no-op ledger is never a settle candidate even past quiet and
	// grace: it stays undecided until the timeout budget expires.
	if d := releaseWatchDecide(w, []releaseWatchObservation{noOp}, releaseWatchScope{}, at(30*time.Second)); d.Done {
		t.Fatalf("decide(all-no-op) = %+v, want no verdict before the budget", d)
	}
	if d := releaseWatchDecide(w, []releaseWatchObservation{noOp}, releaseWatchScope{}, at(61*time.Second)); d.Outcome != releaseWatchOutcomeTimeout || !d.Done {
		t.Fatalf("decide(all-no-op, budget expired) = %+v, want TIMEOUT", d)
	}

	// The no-op conclusion vocabulary itself.
	for _, c := range []string{"skipped", " Skipped ", "NEUTRAL", "neutral"} {
		if !jobConclusionIsNoOp(c) {
			t.Errorf("jobConclusionIsNoOp(%q) = false, want true", c)
		}
	}
	for _, c := range []string{"", "cancelled", "success", "failure", "timed_out", "stale_queued"} {
		if jobConclusionIsNoOp(c) {
			t.Errorf("jobConclusionIsNoOp(%q) = true, want false", c)
		}
	}
}

// TestReleaseWatchTaggedNoOpDoesNotCrossCorroborate pins the #946 settle
// rule: for a deploy-tracking repo the positive observation must itself be
// tag-attributable — a tagged skipped no-op (the #927 corroboration shape)
// plus an untagged post-cut succeeded row (the #934 positive shape) is
// corroboration and positive evidence from DIFFERENT cuts and must not
// settle; the watch lands TIMEOUT instead.
func TestReleaseWatchTaggedNoOpDoesNotCrossCorroborate(t *testing.T) {
	t.Parallel()
	srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
	// Tagged skipped no-op: the tag-scoped evidence under the old counting.
	seedReleaseJobConclusion(t, jobs, state.JobKindRelease, state.JobStatusCancelled, "skipped", releaseWatchCut().Add(time.Second), releaseWatchTag)
	// Untagged post-cut succeeded row: the positive under the old rule.
	seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)
	// Deploy-tracking: the repo posts a deployment record — for another tag.
	seedDeploymentRecords(t, srv, DeploymentRecord{
		Repo:        releaseWatchRepo,
		Tag:         "v9.9.9",
		Environment: "production",
		Status:      DeploymentStatusVerified,
		UpdatedAt:   releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339),
	})

	armReleaseWatchForCut(t, srv)
	waitReleaseWatches(t, srv)

	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1", n)
	}
	p := daemon.lastPrompt()
	if strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeSettled)) {
		t.Fatalf("a tagged no-op plus an untagged success from a different cut must not settle:\n%s", p)
	}
	if strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeFailed)) {
		t.Fatalf("a skipped no-op must not fast-fail:\n%s", p)
	}
	if !strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeTimeout)) {
		t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
	}
}

// TestReleaseWatchStaleQueuedReaperRowIsNonObservation pins the #946
// stale_queued rule: the reaper's provisional cancellation (issue #831) is
// not an observation of the run — it never fast-fails (a phantom queued row
// the reaper reclaimed must not deliver FAILED as if a release artifact had
// been cancelled), never counts as the positive observation, and never
// supplies tag-scoped corroboration — while genuinely cancelled artifact
// rows keep the FAILED fast-fail and the marker still ages out (terminal,
// counts toward the quiet window) beside a real positive observation.
func TestReleaseWatchStaleQueuedReaperRowIsNonObservation(t *testing.T) {
	t.Run("stale_queued alone is neither failure nor positive evidence", func(t *testing.T) {
		t.Parallel()
		srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
		seedReleaseJobConclusion(t, jobs, state.JobKindRelease, state.JobStatusCancelled, state.JobConclusionStaleQueued, releaseWatchCut().Add(time.Second), releaseWatchTag)

		armReleaseWatchForCut(t, srv)
		waitReleaseWatches(t, srv)

		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want exactly 1 TIMEOUT (only the budget can deliver)", n)
		}
		p := daemon.lastPrompt()
		if strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeFailed)) {
			t.Fatalf("a stale_queued reaper row must not fast-fail:\n%s", p)
		}
		if strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeSettled)) {
			t.Fatalf("a stale_queued reaper row is not a positive observation:\n%s", p)
		}
		if !strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeTimeout)) {
			t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
		}
	})

	t.Run("tagged stale_queued does not corroborate an untagged success", func(t *testing.T) {
		t.Parallel()
		srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
		// Tagged reaper cancellation: under the old counting this supplied
		// the tag-scoped evidence an untagged success lacked.
		seedReleaseJobConclusion(t, jobs, state.JobKindRelease, state.JobStatusCancelled, state.JobConclusionStaleQueued, releaseWatchCut().Add(time.Second), releaseWatchTag)
		seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)
		seedDeploymentRecords(t, srv, DeploymentRecord{
			Repo:        releaseWatchRepo,
			Tag:         "v9.9.9",
			Environment: "production",
			Status:      DeploymentStatusVerified,
			UpdatedAt:   releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339),
		})

		armReleaseWatchForCut(t, srv)
		waitReleaseWatches(t, srv)

		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want exactly 1", n)
		}
		p := daemon.lastPrompt()
		if strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeSettled)) {
			t.Fatalf("a stale_queued reaper row must not supply the tag-scoped corroboration or the positive observation:\n%s", p)
		}
		if !strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeTimeout)) {
			t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
		}
	})

	t.Run("genuinely cancelled artifact row still fast-fails", func(t *testing.T) {
		t.Parallel()
		srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
		srv.releaseWatchTiming = releaseWatchTiming{
			grace:   time.Hour,
			quiet:   time.Hour,
			timeout: time.Hour,
			poll:    time.Millisecond,
		}
		// A cancelled row carrying a non-marker, non-no-op conclusion (the
		// concurrency-supersession / operator re-push shape) is genuinely
		// cancelled artifact work and keeps the FAILED fast-fail.
		seedReleaseJobConclusion(t, jobs, state.JobKindRelease, state.JobStatusCancelled, "cancelled", releaseWatchCut().Add(time.Second), releaseWatchTag)

		armReleaseWatchForCut(t, srv)
		waitReleaseWatches(t, srv)

		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want 1 (a genuinely cancelled row must fast-fail past grace)", n)
		}
		if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeFailed) {
			t.Fatalf("fast-fail prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeFailed, p)
		}
	})

	t.Run("stale_queued ages out beside a real positive observation", func(t *testing.T) {
		t.Parallel()
		srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
		// Ledger-only repo (no deployment records): the marker stays terminal
		// and counts toward the quiet window, and the watch settles on the
		// succeeded row as before.
		seedReleaseJobConclusion(t, jobs, state.JobKindRelease, state.JobStatusCancelled, state.JobConclusionStaleQueued, releaseWatchCut().Add(time.Second), releaseWatchTag)
		seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)

		armReleaseWatchForCut(t, srv)
		waitReleaseWatches(t, srv)

		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want exactly 1 on settle", n)
		}
		p := daemon.lastPrompt()
		if strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeFailed)) {
			t.Fatalf("a stale_queued reaper row must not fast-fail a healthy cut:\n%s", p)
		}
		if !strings.Contains(p, releaseWatchVerdictHint(releaseWatchOutcomeSettled)) {
			t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeSettled, p)
		}
	})
}

// TestReleaseWatchDecideTagScopedPositive pins the #946 settle rule in the
// pure verdict step: for a deploy-tracking repo the positive observation must
// itself be tag-attributable — tag-scoped corroboration or a tag-scoped no-op
// row cannot settle alongside an untagged positive from a different cut —
// while the ledger-only fallback (no deployment records) is unchanged.
func TestReleaseWatchDecideTagScopedPositive(t *testing.T) {
	t.Parallel()
	cut := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := &releaseWatch{
		repo:  releaseWatchRepo,
		tag:   releaseWatchTag,
		cutAt: cut,
		timing: releaseWatchTiming{
			grace:   10 * time.Second,
			quiet:   10 * time.Second,
			timeout: time.Minute,
			poll:    time.Millisecond,
		},
	}
	at := func(d time.Duration) time.Time { return cut.Add(d) }
	tagScopedSucceeded := releaseWatchObservation{Label: "release/containers.yml=succeeded", Terminal: true, TagScoped: true, UpdatedAt: at(5 * time.Second)}
	untaggedSucceeded := releaseWatchObservation{Label: "release/containers.yml=succeeded", Terminal: true, UpdatedAt: at(5 * time.Second)}
	tagScopedNoOp := releaseWatchObservation{Label: "release/lint.yml=cancelled", Terminal: true, NoOp: true, TagScoped: true, UpdatedAt: at(5 * time.Second)}
	// Deploy-tracking with tag-scoped corroboration (TagRecords) on the table.
	deployTracking := releaseWatchScope{RepoRecords: 1, TagRecords: 1}

	// An untagged positive never settles a deploy-tracking repo, even past
	// grace and quiet with the settle corroborated.
	if d := releaseWatchDecide(w, []releaseWatchObservation{untaggedSucceeded}, deployTracking, at(16*time.Second)); d.Done {
		t.Fatalf("decide(untagged positive, deploy-tracking) = %+v, want no verdict", d)
	}
	// ...nor does a tag-scoped NO-OP row supply the evidence: corroboration
	// and positive from different cuts never cross-settle.
	if d := releaseWatchDecide(w, []releaseWatchObservation{tagScopedNoOp, untaggedSucceeded}, deployTracking, at(16*time.Second)); d.Done {
		t.Fatalf("decide(tagged no-op + untagged positive) = %+v, want no verdict", d)
	}
	// The tag-scoped positive settles.
	if d := releaseWatchDecide(w, []releaseWatchObservation{tagScopedNoOp, tagScopedSucceeded}, deployTracking, at(16*time.Second)); d.Outcome != releaseWatchOutcomeSettled || !d.Done {
		t.Fatalf("decide(tag-scoped positive) = %+v, want SETTLED", d)
	}
	// The ledger-only fallback is unchanged: an untagged positive with a
	// no-op row settles (issue #934 behavior preserved).
	if d := releaseWatchDecide(w, []releaseWatchObservation{tagScopedNoOp, untaggedSucceeded}, releaseWatchScope{}, at(16*time.Second)); d.Outcome != releaseWatchOutcomeSettled || !d.Done {
		t.Fatalf("decide(ledger-only, untagged positive) = %+v, want SETTLED", d)
	}
}

// TestJobRowIsNonObservation pins the row-vocabulary test behind both
// non-observation weightings (issues #934, #946): only CANCELLED rows carrying
// the gated no-op conclusions or the stale_queued reaper marker are non-
// observations; every other conclusion (and every other status) is an
// observation of the run.
func TestJobRowIsNonObservation(t *testing.T) {
	t.Parallel()
	for _, c := range []string{"skipped", " Skipped ", "NEUTRAL", "neutral", state.JobConclusionStaleQueued, " stale_queued "} {
		if !jobRowIsNonObservation(state.JobStatusCancelled, c) {
			t.Errorf("jobRowIsNonObservation(cancelled, %q) = false, want true", c)
		}
	}
	for _, c := range []string{"", "cancelled", "success", "failure", "timed_out", "action_required"} {
		if jobRowIsNonObservation(state.JobStatusCancelled, c) {
			t.Errorf("jobRowIsNonObservation(cancelled, %q) = true, want false", c)
		}
	}
	// The marker/vocabulary weight only on cancelled rows: a stale_queued or
	// skipped conclusion on any other status is not a reaper/no-op artifact.
	for _, st := range []state.JobStatus{state.JobStatusQueued, state.JobStatusRunning, state.JobStatusSucceeded, state.JobStatusFailed} {
		for _, c := range []string{"skipped", "neutral", state.JobConclusionStaleQueued} {
			if jobRowIsNonObservation(st, c) {
				t.Errorf("jobRowIsNonObservation(%s, %q) = true, want false", st, c)
			}
		}
	}
}

// TestReleaseWatchPartialSourceFailureVerdicts pins the partial-read
// contract of watchRelease (issue #858 review): when one observation source
// errors, the healthy source's observations are not discarded — an
// unambiguous FAILED fast-fail still delivers promptly, while SETTLED stays
// gated on a clean read (a DeploymentStore outage cannot zero out
// RepoRecords and bypass the tag-scoped corroboration) and instead the watch
// reaches its timeout bound with TIMEOUT.
func TestReleaseWatchPartialSourceFailureVerdicts(t *testing.T) {
	t.Run("failing job store keeps the failed deployment fast-fail", func(t *testing.T) {
		t.Parallel()
		srv, _, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
		// Windows an hour out: with a clean read only the FAILED
		// fast-fail could deliver, and the surviving (deployment)
		// source supplies it despite the failing JobStore.
		srv.releaseWatchTiming = releaseWatchTiming{
			grace:   time.Hour,
			quiet:   time.Hour,
			timeout: time.Hour,
			poll:    time.Millisecond,
		}
		srv.jobs = failingJobStore{}
		updatedAt := releaseWatchCut().Add(time.Second).UTC().Format(time.RFC3339)
		seedDeploymentRecords(t, srv, DeploymentRecord{
			Repo:        releaseWatchRepo,
			Tag:         releaseWatchTag,
			Environment: "production",
			Status:      DeploymentStatusRolledBack,
			UpdatedAt:   updatedAt,
		})

		armReleaseWatchForCut(t, srv)
		waitReleaseWatches(t, srv)

		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want 1 (a FAILED fast-fail must not wait for grace or a clean read)", n)
		}
		if p := daemon.lastPrompt(); !strings.Contains(p, releaseWatchOutcomeFailed) {
			t.Fatalf("partial-failure prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeFailed, p)
		}
	})

	t.Run("failing deployment store does not settle on the succeeded ledger row", func(t *testing.T) {
		t.Parallel()
		srv, jobs, daemon, _ := releaseWatchFixture(t, sessions.StatusActive)
		srv.releaseWatchTiming = releaseWatchTiming{
			grace:   time.Millisecond,
			quiet:   time.Millisecond,
			timeout: 50 * time.Millisecond,
			poll:    time.Millisecond,
		}
		srv.deployments = failingDeploymentStore{}
		seedReleaseJob(t, jobs, state.JobKindRelease, state.JobStatusSucceeded)

		armReleaseWatchForCut(t, srv)
		waitReleaseWatches(t, srv)

		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want exactly 1 TIMEOUT at the budget", n)
		}
		p := daemon.lastPrompt()
		if strings.Contains(p, releaseWatchOutcomeSettled) {
			t.Fatalf("a failing DeploymentStore must not yield a premature SETTLED (empty scope bypasses corroboration):\n%s", p)
		}
		if !strings.Contains(p, releaseWatchOutcomeTimeout) {
			t.Fatalf("prompt missing the %q verdict hint:\n%s", releaseWatchOutcomeTimeout, p)
		}
	})
}
