package hub

// Planner wave wrap-up (issue #778): when a planner session drafts a wave
// of tasks (e.g. 5 issues via Slack /plan) and /solve sessions carry them
// to merge, the planner is never re-engaged — findings and loose ends go
// untriaged and the originator gets no close-out. This hook closes the
// loop: on an actual CAS-verified transition to TaskStatusDone
// (markTaskDoneForIssue / markTaskDoneForPR) or to TaskStatusAbandoned
// (mcpAbandonDraft — the only producer of abandoned; a wave whose last
// unsubmitted draft is abandoned after its siblings merged completes
// there, with no later done transition to fire from), if EVERY task
// carrying the transitioned task's PlannerSessionID is terminal (done or
// abandoned) with at least one done, the hub delivers a wrap-up prompt to
// the planner session:
//
//   - it calls get_session_progress (issue #681) and verifies every
//     submitted issue's PR actually merged into main;
//   - triages [INFO] review findings and loose ends into follow-up issue
//     drafts (create_draft / update_draft) — TaskStore drafts for human
//     review only, never auto-submitted;
//   - ends with one concise close-out that the existing planner_turn_end
//     notifier (issue #554) delivers to the originating Slack thread.
//
// The hook mirrors the flag-gated unblockDependentsOnDone pattern (issue
// #733, pkg/hub/taskunblock.go): gated on cfg.TasksWaveWrapUp
// (--tasks-wave-wrap-up / SESSION_PLANNER_WAVE_WRAPUP, default off = zero
// behavior change), runs hub-side only on the actual done/abandoned
// transitions (plus the turn-end HOLD-verdict re-check for audits), and is best-effort — every failure logs and returns; nothing
// here blocks the webhook/poll path.
//
// State-aware delivery for the two live completion states:
//
//   - active (or needs-attention): the prompt goes through the internal
//     dispatch surface (DispatchClient.PromptSession — in-process for
//     role=all parity) inside the daemon-wait retry loop from
//     slackbot.Listener.waitForDaemonAndPrompt (StartupTransient errors
//     retry until the wait budget expires; anything else fails fast so an
//     already-delivered prompt is never duplicated);
//   - paused: resume via the dispatch surface (DispatchClient.ResumeSession
//     — in-process for role=all, delegated to the web tier's internal
//     listener over HTTP on the split topology, issue #787; the issue #631
//     auto-resume discipline — resume exactly once, before the retry loop,
//     so a resumed session never receives a duplicated prompt; a resume
//     failure degrades to a logged skip, leaving the session paused for
//     the resume link) and then deliver. A pause that lands after the
//     snapshot (idle reaper or a human /pause between the status check
//     and the daemon call) surfaces as a 409 session_inactive/paused on
//     dispatch: delivery reloads the row and takes the same resume-once-
//     then-deliver path, so a resumable session doesn't forfeit the
//     already-stamped wrap-up;
//   - closed (issue #780): closed is terminal for direct delivery (prompt/
//     rejoin routes 409), so the hook stamps the at-most-once WaveWrapUpAt
//     guard on the ORIGINAL session, forks it through the dispatch surface
//     (DispatchClient.ForkSession — in-process for role=all, delegated to
//     the web tier's Spawner on the split topology, issue #787; the fork
//     keeps the planner kind, transcript, workspace bundle, and Slack
//     thread mapping), and delivers the wrap-up prompt to
//     the fork through the active-state path. The stamp lives on the
//     original session BEFORE the fork, so a later completion signal for the
//     same wave never forks again; a fork/spawn failure degrades to a logged
//     skip. A close that lands DURING delivery (after the stamp, before or
//     during the dispatch retry loop — on the live path or the closed-fork
//     path) takes the same fork-and-deliver recovery on the 409
//     session_inactive/closed, so the already-stamped wrap-up is never
//     forfeited to a mid-delivery close; a close of the fork itself fails
//     fast with an operator-visible log (no fork-of-fork).
//
// A stuck in_review card (PR closed unmerged / issue left open) does NOT
// fire the wave: waveComplete requires every task terminal, so the
// planner surfaces such loose ends inside the wrap-up instead of the hub
// papering over them. Abandoned tasks never block completion.
//
// Audit close-out (issue #779): pre-release audit sessions (session-name
// prefix auditSessionNamePrefix) participate in the same hook, verdict-
// gated on the hub-recorded Verdict: only a HOLD audit participates, and
// its authored follow-up tasks must ALL be terminal for the wrap-up to fire
// (a HOLD audit with zero tasks never fires — there is nothing to wait on;
// READY and verdictless audits never fire). Audit sessions get the audit
// close-out prompt variant (BuildAuditWaveWrapUpPrompt): re-run the
// release-readiness check against the merged main (get_session_progress plus
// the audit's own transcript, inherited through the fork), confirm or report
// the previous blockers, and end with a fresh READY/HOLD-shaped verdict line
// so auditVerdictFromText parses it and the ingest verdict-update path stays
// authoritative. A closed HOLD audit still routes through the closed-fork
// path (the fork keeps the audit name prefix and the audit root's Slack
// thread mapping, so the issue #665 AuditRootText chat.update refresh keys
// on the same root). Because the fresh close-out verdict lands on the fork
// while the thread also maps the closed original, the ingest verdict-update
// path propagates it onto the fork's ForkedFrom source (pkg/hub/ingest.go),
// so slackbot's !release audit+READY gate never reads a stale HOLD verdict.
// The verdict gate is otherwise only re-entered on task done/abandon
// transitions; a HOLD verdict newly recorded at turn end (the completion-
// before-verdict race, where every follow-up reached terminal while the
// audit was still verdictless) also re-evaluates the gate via
// handleInternalTurnEnd (pkg/hub/ingest.go), so the close-out is never
// permanently forfeited.
//
// At-most-once per wave: the hub stamps the hub-owned WaveWrapUpAt metadata
// field (sessions.Metadata) under a state.Update transaction BEFORE
// delivery, so duplicate completion signals (webhook + poll overlap, late
// close signals) and post-wrap-up transitions within the same wave cannot
// re-trigger. A genuinely new wave — a new draft via create_draft, or a
// task submission that actually files a new issue (issue #865) — clears
// the stamp via clearWaveWrapUpStamp, re-arming the wrap-up for the next
// wave. If that clear fails with a genuine store error, the next wave is
// still re-armed structurally (issue #867): the stamp Update fns treat a
// stamp that predates the wave's newest tasks as stale (waveStampIsStale)
// and stamp afresh, so a failed clear can never silently suppress the
// next wave's wrap-up. The stamp is written at RFC3339Nano resolution so the
// staleness comparison never under-resolves Task.CreatedAt (nanosecond
// precision) within the stamp's own second. The stamp Update fn (live-state and closed-fork alike) re-verifies
// waveComplete under the guard (a late draft landing between the snapshot
// and the stamp refuses the stamp instead of forfeiting the new wave's
// wrap-up). The field
// survives daemon flushes per the mergeHubMetadata hub-owned-fields
// invariant (pkg/hub/ingest.go). Delivery runs on a request-detached
// goroutine (the webhook/poll handler must not block on the daemon-wait
// loop); waveWrapUpWG tracks the in-flight deliveries for tests.
//
// Hub-owned close-out (issue #845): when the WaveWrapUpAt stamp succeeds
// (live-state and closed-fork paths alike), the hook publishes a
// wave_wrapup hub event carrying the stamp and the terminal task facts
// (status + repo-qualified ref per task). The notifier renders it as one
// deterministic tally line in the planner's /plan thread — the thread-
// visible completion signal that does not depend on the wrap-up turn's
// model output. Publishing is best-effort (fail-open, same discipline as
// the rest of the hook) and never gates the wrap-up delivery.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const (
	// defaultWaveWrapUpWaitTimeout / defaultWaveWrapUpRetryEvery bound the
	// wrap-up delivery's daemon-wait retry loop, mirroring the slackbot
	// listener's /plan prompt-wait defaults.
	defaultWaveWrapUpWaitTimeout = 2 * time.Minute
	defaultWaveWrapUpRetryEvery  = 2 * time.Second

	// clearWaveWrapUpStampTimeout bounds the request-detached WaveWrapUpAt
	// clear (issue #865 review): the clear is a single guarded Update, so a
	// short bound is plenty, and it keeps a wedged store from pinning the
	// detached context indefinitely.
	clearWaveWrapUpStampTimeout = 30 * time.Second
)

// waveComplete reports whether a planner wave has fully landed: EVERY task
// is terminal (done or abandoned) with at least one done. Abandoned tasks
// never block completion, and any non-terminal task — including a stuck
// in_review card (PR closed unmerged / issue left open) — holds the wave
// back: the planner surfaces such loose ends inside the wrap-up, and a
// half-landed wave has nothing coherent to wrap up.
func waveComplete(tasks []state.Task) bool {
	done := false
	for _, t := range tasks {
		switch t.Status {
		case state.TaskStatusDone:
			done = true
		case state.TaskStatusAbandoned:
			// Never blocks the wave.
		default:
			return false
		}
	}
	return done
}

// waveStampIsStale reports whether a WaveWrapUpAt stamp is stale relative
// to a planner's current wave tasks (issue #867): a task whose CreatedAt is
// AFTER the stamp means the wave contains work authored after the previous
// wave wrapped up — a genuinely new wave whose clearWaveWrapUpStamp re-arm
// (issue #865) never landed, because that clear is a best-effort guarded
// Update and a genuine store error can leave the stamp set. Treating such a
// stamp as stale re-arms the wrap-up structurally, so a failed clear cannot
// silently suppress the next wave's wrap-up. The per-wave at-most-once
// guarantee is preserved: duplicate completion signals within one wave see
// only tasks that predate the stamp and still skip. An empty stamp is never
// stale; an unparseable one is (a corrupt stamp must not suppress the
// wrap-up); tasks with a zero CreatedAt never mark a stamp stale. Stamps
// are written at RFC3339Nano resolution (time.Parse(time.RFC3339, ...) also
// accepts the fractional seconds), so a task created within the stamp's own
// wall-clock second compares correctly and is not spuriously post-stamp.
func waveStampIsStale(stamp string, tasks []state.Task) bool {
	if strings.TrimSpace(stamp) == "" {
		return false
	}
	stampTime, err := time.Parse(time.RFC3339, stamp)
	if err != nil {
		return true
	}
	for _, t := range tasks {
		if t.CreatedAt.After(stampTime) {
			return true
		}
	}
	return false
}

// waveTaskRef renders a task's repo-qualified ref ("owner/repo#N"): the
// task's own Repo when it carries one, else the planner session's Repo, with
// the external-ref number appended when present. Shared by the prompt task
// list (waveTaskListBlock) and the wave_wrapup close-out event (issue #845)
// so the two renders cannot drift.
func waveTaskRef(meta *sessions.Metadata, t state.Task) string {
	ref := strings.TrimSpace(t.Repo)
	if ref == "" && meta != nil {
		ref = strings.TrimSpace(meta.Repo)
	}
	if t.ExternalRef != nil && t.ExternalRef.Number > 0 {
		ref += "#" + strconv.Itoa(t.ExternalRef.Number)
	}
	return ref
}

// waveTaskListBlock renders the task-list section shared by both wrap-up
// prompt variants: a "<heading>:" line, one "- [<status>] <ref> — <title>"
// line per task (repo-qualified via the session's Repo when the task carries
// none), and a trailing blank line. Empty (no tasks) renders nothing.
func waveTaskListBlock(heading string, meta *sessions.Metadata, tasks []state.Task) string {
	if len(tasks) == 0 {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s:\n", heading)
	for _, t := range tasks {
		fmt.Fprintf(&b, "- [%s] %s — %s\n", t.Status, waveTaskRef(meta, t), strings.TrimSpace(t.Title))
	}
	b.WriteString("\n")
	return b.String()
}

// BuildWaveWrapUpPrompt constructs the wrap-up prompt injected into the
// planner session when its wave completes (mirroring BuildWakeupPrompt,
// pkg/hub/wakeup.go): it instructs the planner to verify the wave actually
// merged (get_session_progress, issue #681), compare the outcome against
// its own plan, triage [INFO] findings and loose ends into draft-only
// follow-ups, and end with one concise close-out.
func BuildWaveWrapUpPrompt(meta *sessions.Metadata, tasks []state.Task) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Every task drafted in this session's wave has reached a terminal state. Wrap the wave up:\n\n")
	b.WriteString(waveTaskListBlock("Wave tasks", meta, tasks))
	b.WriteString("Instructions:\n")
	fmt.Fprintf(&b, "1. Call the `get_session_progress` MCP tool for this session and verify that every submitted issue's PR actually merged into main (e.g. `gh pr view <n> --json state,mergedAt,baseRefName`). Investigate and surface any task marked done whose PR did not merge.\n")
	b.WriteString("2. Compare the merged changes against the original plan you drafted in this session's transcript: state whether the wave satisfied the plan and note any deviations.\n")
	b.WriteString("3. Triage `[INFO]` review findings and loose ends across the wave's PRs into follow-up issue drafts using `create_draft` / `update_draft`. These drafts are for human review ONLY — do NOT submit them yourself; issue submission stays on the user's submit path.\n")
	b.WriteString("4. Start your final message with an explicit terminal close-out line that distinguishes the two outcomes: `wave wrapped up — all clear` when nothing needs follow-up, or `wave wrapped up with N follow-ups` (N = the number of drafts you created) when something does — so the thread reads as finished rather than dead (issue #845).\n")
	b.WriteString("5. End your final message with one concise wrap-up summary of what landed; the existing planner turn-end notifier delivers it to the originating thread automatically.\n")
	return b.String()
}

// BuildAuditWaveWrapUpPrompt constructs the audit close-out variant of the
// wrap-up prompt (issue #779), delivered to a HOLD-verdict pre-release audit
// session once every follow-up the audit authored is terminal. It instructs
// the auditor to re-run the release-readiness check against the merged main
// (get_session_progress plus the audit's own findings, inherited through the
// transcript/fork), confirm the previous blockers are resolved or report the
// remaining ones, and end with a fresh READY/HOLD-shaped verdict line — the
// same marker slackbot.auditPromptText pins (TestAuditPromptTextMarkers) —
// so auditVerdictFromText parses the fresh verdict and the ingest
// verdict-update path (pkg/hub/ingest.go, issue #638) stays authoritative.
func BuildAuditWaveWrapUpPrompt(meta *sessions.Metadata, tasks []state.Task) string {
	var b strings.Builder
	fmt.Fprintf(&b, "This pre-release audit ended with a `HOLD` verdict, and every follow-up the audit authored has reached a terminal state. Re-run the release-readiness check against the merged main and close out the audit. This is read-only: inspect, do not modify files, commit, push, or open PRs.\n\n")
	b.WriteString(waveTaskListBlock("Blocking follow-ups authored by this audit", meta, tasks))
	b.WriteString("Instructions:\n")
	b.WriteString("1. Call the `get_session_progress` MCP tool for this session and verify that every blocking follow-up's PR actually merged into main (e.g. `gh pr view <n> --json state,mergedAt,baseRefName`). Investigate and surface any follow-up marked done whose PR did not merge.\n")
	b.WriteString("2. Re-inspect the merged main against the findings in this session's transcript (inherited through the fork): identify every blocker behind the previous HOLD verdict.\n")
	b.WriteString("3. Re-run the release-readiness check on the merged main: confirm the previous blockers are resolved (READY candidate), or report the remaining blockers.\n")
	b.WriteString("4. For each remaining blocker, emit a marked issue-draft block:\n")
	b.WriteString("<!-- BEGIN issue-draft -->\n")
	b.WriteString("Title: <short title>\n")
	b.WriteString("## Problem\n")
	b.WriteString("<problem + evidence>\n")
	b.WriteString("<!-- END issue-draft -->\n")
	b.WriteString("These drafts are for human review ONLY — do NOT submit them yourself; issue submission stays on the user's submit path.\n")
	b.WriteString("5. Start your final message with an explicit terminal close-out line that distinguishes the two outcomes: `wave wrapped up — all clear` when nothing remains, or `wave wrapped up with N follow-ups` (N = remaining blockers plus emitted drafts) when something does (issue #845).\n")
	b.WriteString("6. End your final message with a verdict line: `READY` or `HOLD`.\n")
	return b.String()
}

// waveWrapUpPromptFor selects the wrap-up prompt for a session (issue #779):
// pre-release audit sessions get the audit close-out variant (only reachable
// for HOLD-verdict audits — maybeWaveWrapUp verdict-gates before delivery),
// every other planner keeps the generic wave wrap-up.
func waveWrapUpPromptFor(meta *sessions.Metadata, tasks []state.Task) string {
	if isAuditSessionMeta(meta) {
		return BuildAuditWaveWrapUpPrompt(meta, tasks)
	}
	return BuildWaveWrapUpPrompt(meta, tasks)
}

// waveWrapUpForkPromptSuffix is appended to the wrap-up prompt when it is
// delivered to a FORK (the closed-session path, issue #780): the fork
// inherits the source's transcript but none of the hub-owned linkage
// (IssueRefs/IssueNumbers/SubmittedDrafts) and the wave's Tasks are keyed by
// the ORIGINAL planner's session ID, so get_session_progress / list_linked_*
// called on the fork return empty. Pointing the prompt at the original
// session's ID keeps the merge-verification step meaningful on the fork path
// (the fork's repo-scoped MCP token authorizes reads of the original
// session in the same repo).
func waveWrapUpForkPromptSuffix(sourceID string) string {
	return fmt.Sprintf("\n\nNote: this session is a fork of the original planner session %s, which is closed. The wave's tasks, linked issues/PRs, and drafts are keyed to the original session (not this fork), so call `get_session_progress` with session_id %q — the original session — for the step-1 verification.", sourceID, sourceID)
}

// waveWrapUpEventTask is one terminal task fact in a wave_wrapup payload
// (issue #845): the task's terminal status and its repo-qualified ref (the
// same ref waveTaskListBlock renders — "" when the task carries neither a
// repo nor an external ref).
type waveWrapUpEventTask struct {
	Status string `json:"status"`
	Ref    string `json:"ref"`
}

// waveWrapUpEventPayload is the wave_wrapup event body (issue #845): the
// at-most-once WaveWrapUpAt stamp plus the terminal task facts the
// notifier needs to render the close-out tally (counts by terminal status
// plus repo-qualified per-task refs). The session id and repo ride the
// event envelope.
type waveWrapUpEventPayload struct {
	WrappedAt string                `json:"wrapped_at"`
	Tasks     []waveWrapUpEventTask `json:"tasks"`
}

// publishWaveWrapUpEvent emits the hub-owned wave close-out signal
// (issue #845) after the at-most-once-per-wave WaveWrapUpAt stamp succeeds,
// on both the live-state path and the closed-fork path: the Slack-visible
// completion signal that does not depend on the model ending its wrap-up
// turn with a summary. Best-effort and fail-open — publishEvent logs
// failures and nothing here gates the wrap-up delivery. Dedup/at-most-once
// come free from the stamp: at-most-once per wave — one wrap-up per wave,
// stamped once; a genuinely new wave (new draft or newly filed issue) clears
// the stamp first (clearWaveWrapUpStamp, issue #865), so a Wave 2+ wrap-up
// still fires and re-publishes.
func (s *Server) publishWaveWrapUpEvent(plannerID string, meta *sessions.Metadata, tasks []state.Task, stampedAt string) {
	facts := make([]waveWrapUpEventTask, 0, len(tasks))
	for _, t := range tasks {
		facts = append(facts, waveWrapUpEventTask{Status: string(t.Status), Ref: waveTaskRef(meta, t)})
	}
	b, err := json.Marshal(waveWrapUpEventPayload{WrappedAt: stampedAt, Tasks: facts})
	if err != nil {
		log.Printf("wave wrap-up: marshal close-out event for planner %s: %v", plannerID, err)
		return
	}
	var repo string
	if meta != nil {
		repo = strings.TrimSpace(meta.Repo)
	}
	s.publishEvent(events.Event{Type: "wave_wrapup", Repo: repo, SessionID: plannerID, Payload: json.RawMessage(b)})
}

// maybeWaveWrapUp is the wave-completion hook (issue #778), called on the
// CAS-verified queued/solving/in_review → done transitions in
// markTaskDoneForIssue and markTaskDoneForPR, on the draft → abandoned
// transition in mcpAbandonDraft, and (for a newly recorded HOLD audit
// verdict, issue #779 review) from the turn-end verdict path in
// handleInternalTurnEnd: when the transition completes
// the planner's wave (waveComplete over TaskStore.ListTasks), it stamps the
// at-most-once-per-wave WaveWrapUpAt guard and delivers
// BuildWaveWrapUpPrompt to the planner on a request-detached goroutine. The
// guard dedups duplicate completion signals within the same wave; a
// genuinely new wave (new draft created, or a task submission that files a
// new issue) clears the stamp first via clearWaveWrapUpStamp (issue #865),
// re-arming the wrap-up — and if that clear fails, the stamp Update fns
// treat a stamp predating the wave's newest tasks as stale and re-arm
// anyway (waveStampIsStale, issue #867). Both stamp Update fns (live-state
// and closed-fork alike) also re-verify waveComplete under the guard so a
// late draft landing after the snapshot refuses the stamp instead of
// forfeiting the new wave's wrap-up. No-op with the flag
// off (cfg.TasksWaveWrapUp); every failure logs and returns.
func (s *Server) maybeWaveWrapUp(ctx context.Context, doneTask *state.Task) {
	if s == nil || s.tasks == nil || !s.tasksWaveWrapUp || s.state == nil {
		return
	}
	plannerID := strings.TrimSpace(doneTask.PlannerSessionID)
	if plannerID == "" {
		return
	}
	tasks, err := s.tasks.ListTasks(ctx, plannerID)
	if err != nil {
		log.Printf("wave wrap-up: list tasks for planner %s: %v", plannerID, err)
		return
	}
	if !waveComplete(tasks) {
		// The wave is not complete (or a stuck in_review card holds it
		// back): the planner surfaces loose ends inside the wrap-up, so
		// this is a deliberate no-op, not a failure. A HOLD audit that
		// authored zero tasks lands here too — nothing to wait on.
		return
	}
	meta, err := s.loadMetadata(ctx, plannerID)
	if err != nil {
		log.Printf("wave wrap-up: load planner session %s: %v", plannerID, err)
		return
	}
	if isAuditSessionMeta(meta) && meta.Verdict != "HOLD" {
		// Issue #779: audit sessions participate in the wrap-up only on a
		// HOLD verdict — READY audits need no close-out, and a verdictless
		// audit has not produced its verdict yet.
		log.Printf("wave wrap-up: audit session %s verdict %q (not HOLD); skipping wrap-up", plannerID, meta.Verdict)
		return
	}
	switch {
	case meta.Status == sessions.StatusClosed:
		// Closed is terminal for direct delivery: route the wrap-up
		// through a fork (issue #780) instead of skipping it.
		s.waveWrapUpClosedFork(ctx, plannerID, meta, tasks)
		return
	case meta.SessionKind.IsAutomated():
		log.Printf("wave wrap-up: skipping automated session %s", plannerID)
		return
	case meta.Status == sessions.StatusStarting:
		// Provisioning is still in flight; there is no daemon to prompt
		// and no safe rejoin (the rejoin core 409s on starting).
		log.Printf("wave wrap-up: planner %s is still provisioning; skipping wrap-up delivery", plannerID)
		return
	}
	// At-most-once guard: stamp WaveWrapUpAt BEFORE delivery under the
	// guarded read-modify-write Update, so concurrent duplicate completion
	// signals (webhook + poll overlap, late close signals) and any later
	// transition find the stamp already set and skip. An automated row that
	// raced in since the snapshot is refused here too; a planner CLOSED in
	// the window between the snapshot load and this guarded Update is
	// recorded (racedClosed) so the caller can route the wrap-up through
	// the closed-fork path instead of silently dropping it — the done
	// transition already fired, so no later completion signal will arrive.
	//
	// The fn also re-verifies wave completion (issue #865 review, TOCTOU): a
	// draft committed after the snapshot ListTasks but before this stamp —
	// and thus after clearWaveWrapUpStamp found the stamp still empty —
	// would otherwise be absorbed into the already-wrapped wave, stamped and
	// silently forfeited. Re-listing here (under the Update, so it is the
	// last check before the stamp commits) refuses the stamp when the wave is
	// no longer complete; the new wave's own completion signal re-enters the
	// hook and wraps up with a fresh stamp. A transient re-list failure is
	// fail-open (stamp from the snapshot, as before the re-check existed).
	//
	// A set stamp is NOT an unconditional skip (issue #867): the
	// clearWaveWrapUpStamp clear is best-effort, so a genuine store error can leave the
	// previous wave's stamp set while a new wave's task is already committed.
	// When the re-listed wave contains a task created AFTER the stamp
	// (waveStampIsStale), the stamp is stale — the wave is genuinely new —
	// and the fn stamps afresh instead of skipping. Duplicate completion
	// signals within the already-wrapped wave still see only tasks predating
	// the stamp and skip, keeping the per-wave at-most-once guarantee.
	var racedClosed, waveReopened bool
	var stampAt string
	stamped, err := s.state.Update(ctx, plannerID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, nil
		}
		if existing.SessionKind.IsAutomated() {
			return nil, nil
		}
		if existing.Status == sessions.StatusClosed {
			racedClosed = true
			return nil, nil
		}
		fresh, ferr := s.tasks.ListTasks(ctx, plannerID)
		if ferr != nil {
			log.Printf("wave wrap-up: re-list tasks under the stamp guard for planner %s: %v (stamping from the snapshot; fail-open)", plannerID, ferr)
			if existing.WaveWrapUpAt != "" {
				// Already stamped and staleness is unevaluable: keep the
				// duplicate skip rather than risk a re-stamp.
				return nil, nil
			}
		} else if existing.WaveWrapUpAt != "" {
			if !waveStampIsStale(existing.WaveWrapUpAt, fresh) {
				// The stamp postdates every task in the wave: a duplicate
				// completion signal for the wave already wrapped up.
				return nil, nil
			}
			// Self-healing re-arm (issue #867): the stamp predates the
			// wave's newest tasks, so the clear that was supposed to disarm
			// it (clearWaveWrapUpStamp, issue #865) never landed. The wave
			// is genuinely new; re-arm with a fresh stamp below.
			log.Printf("wave wrap-up: planner %s WaveWrapUpAt %q predates the wave's current tasks; treating it as stale and re-arming (issue #867 self-heal after a failed stamp clear)", plannerID, existing.WaveWrapUpAt)
		}
		if ferr == nil && !waveComplete(fresh) {
			waveReopened = true
			return nil, nil
		}
		// RFC3339Nano, not RFC3339: second resolution would floor the stamp
		// and make same-second tasks look post-stamp to waveStampIsStale,
		// re-arming a duplicate wrap-up within the stamp's own second.
		stampAt = time.Now().UTC().Format(time.RFC3339Nano)
		existing.WaveWrapUpAt = stampAt
		return existing, nil
	})
	if err != nil {
		log.Printf("wave wrap-up: stamp planner %s: %v", plannerID, err)
		return
	}
	if stamped == nil {
		switch {
		case waveReopened:
			// Refused, not duplicate: the wave is no longer complete at stamp
			// time (a task landed between the snapshot and the stamp), so no
			// wrap-up is due. Distinguished from the already-stamped case so
			// the caller never delivers and the log reads as a deferral.
			log.Printf("wave wrap-up: planner %s wave no longer complete at stamp time (new task landed after the snapshot); wrap-up deferred to the new wave", plannerID)
			return
		case racedClosed:
			// Closed between the snapshot and the stamp: take the same
			// closed-fork path the snapshot-time closed case uses (its own
			// guarded stamp keeps this at-most-once under repeats).
			log.Printf("wave wrap-up: planner %s closed between snapshot and stamp; routing wrap-up through the closed-fork path", plannerID)
			s.waveWrapUpClosedFork(ctx, plannerID, meta, tasks)
			return
		default:
			log.Printf("wave wrap-up: planner %s already stamped WaveWrapUpAt; duplicate completion signal ignored", plannerID)
			return
		}
	}
	// Hub-owned close-out signal (issue #845): published on stamp success
	// (the live and close-race paths both funnel through here), best-effort
	// — it never gates the delivery below.
	s.publishWaveWrapUpEvent(plannerID, meta, tasks, stampAt)
	prompt := waveWrapUpPromptFor(meta, tasks)
	log.Printf("wave wrap-up: planner %s wave complete (%d tasks); delivering wrap-up prompt (status %s)", plannerID, len(tasks), meta.Status)
	// Detach from the webhook/poll request: the daemon-wait retry loop may
	// legitimately wait for the spawn window, and a canceled GitHub
	// delivery must not poison it (the #743-review discipline).
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.waveWrapUpWaitTimeout)
	s.waveWrapUpWG.Add(1)
	go func() {
		defer s.waveWrapUpWG.Done()
		defer cancel()
		s.deliverWaveWrapUp(wctx, plannerID, meta, prompt, waveWrapUpForkPromptSuffix(plannerID))
	}()
}

// clearWaveWrapUpStamp re-arms the wave wrap-up for a genuinely new wave
// (issue #865): when a planner authors follow-up work — a new draft via
// create_draft (mcpCreateDraft), or a task submission that actually files a
// new issue (submitTaskDrafts' created branch) — the WaveWrapUpAt stamp
// from the previous wave must not short-circuit
// maybeWaveWrapUp, so the stamp is cleared under the same guarded
// read-modify-write Update (no-op write when already empty). The Update
// runs on a request-detached, bounded context (issue #865 review): both
// callers pass their request-scoped ctx (the MCP tool call, the
// /internal submit route), but by the time the clear runs the new wave's
// task is already committed — a caller disconnect or a store error
// mid-clear must not leave the stale stamp in place, because nothing
// re-arms it later and the next wave's wrap-up would be suppressed
// permanently. If the clear does fail (a genuine store error — the
// canceled-context arm is closed by the detach below), the failure is no
// longer fatal (issue #867): the stamp Update fns in maybeWaveWrapUp and
// waveWrapUpClosedFork treat a stamp predating the wave's newest tasks as
// stale (waveStampIsStale) and re-arm with a fresh stamp, so the residual
// suppression window is self-healing rather than durable. The wrap-up stays at-most-once PER WAVE: duplicate completion signals within the same
// wave still fire at most once, and the next wrap-up re-stamps. Deliberately
// NOT called from handleBoardCreateIssue: the lazy Task row minted there is
// unlinked (issue #768), so the wave list never changes and clearing would
// only disarm the guard for an unchanged, all-terminal wave. No-op with
// the flag off (cfg.TasksWaveWrapUp); best-effort — a store error logs and
// returns, never propagates to the caller.
func (s *Server) clearWaveWrapUpStamp(ctx context.Context, sessionID string) {
	if s == nil || s.state == nil || !s.tasksWaveWrapUp {
		return
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	// Detach from the request-scoped caller (issue #865 review): the clear
	// must survive a caller disconnect/cancel between the new wave's task
	// commit and this Update, so the clear rides a bounded, request-
	// detached context (same discipline as the delivery goroutines below).
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), clearWaveWrapUpStampTimeout)
	defer cancel()
	if _, err := s.state.Update(actx, sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, nil
		}
		if existing.WaveWrapUpAt == "" {
			// Already clear: no-op write (no store round-trip churn).
			return nil, nil
		}
		existing.WaveWrapUpAt = ""
		return existing, nil
	}); err != nil {
		log.Printf("wave wrap-up: clear WaveWrapUpAt stamp on planner %s: %v", sessionID, err)
	}
}

// forkClosedAndDeliver is the closed-session delivery core shared by the
// wave wrap-up (issue #780) and the release watch (issue #850): closed is
// terminal for direct prompt/rejoin (the routes 409), so the hook forks the
// closed session through the dispatch surface (DispatchClient.ForkSession —
// in-process for role=all, delegated to the web tier's Spawner on the split
// topology, issue #787) and delivers prompt to the fork through the
// active-state path on a request-detached goroutine tracked by wg (the fork
// spawn + daemon-wait retry loop must outlive the caller). The fork inherits
// the transcript, so the prompt can reference the original work without
// replay; forkPromptSuffix ("" for none) is appended to the forked prompt.
//
// The caller owns the at-most-once guard and any post-stamp publish: stamp
// runs on the SOURCE session before the fork and gates the delivery — a false
// result (the guard was already taken) skips the fork entirely. This helper
// never consumes a guard of its own, so a caller whose at-most-once lives
// elsewhere (the release watch's in-memory per-(repo, tag) flag) can reuse it
// without burning another hook's stamp. label prefixes the log lines so the
// callers stay distinguishable in the operator log.
//
// A replica with neither a Spawner nor a remote dispatch base, or a
// fork/spawn failure, degrades to a logged skip: the caller's guard stays as
// it was, and the operator can fork manually.
func (s *Server) forkClosedAndDeliver(ctx context.Context, wg *sync.WaitGroup, label, id, prompt, forkPromptSuffix string, stamp func(context.Context) (bool, error)) {
	if s.spawner == nil && strings.TrimSpace(s.webInternalURL) == "" {
		// In-process dispatch with no Spawner: the fork cannot be spawned
		// on this replica and there is no web tier to delegate to.
		log.Printf("%s: session %s is closed but this replica has no spawner wired and no web-tier dispatch base; skipping fork-based delivery", label, id)
		return
	}
	stamped, err := stamp(ctx)
	if err != nil {
		log.Printf("%s: stamp the guard on closed session %s: %v", label, id, err)
		return
	}
	if !stamped {
		return
	}
	log.Printf("%s: session %s is closed; forking for delivery", label, id)
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.waveWrapUpWaitTimeout)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer cancel()
		fork, ferr := s.Dispatch().ForkSession(wctx, id)
		if ferr != nil {
			log.Printf("%s: fork of closed session %s failed: %v (delivery undelivered; the source guard stays as stamped)", label, id, ferr)
			return
		}
		log.Printf("%s: created fork %s of closed session %s; delivering prompt to the fork", label, fork.SessionID, id)
		// The fork is active with a live sandbox: the active-state delivery
		// path (internal dispatch + daemon-wait retry loop) applies as-is.
		// The suffix is already baked into the prompt; the fork's meta
		// carries ForkedFrom, so a close of the fork never re-forks (no
		// suffix needed on this hop).
		s.deliverWaveWrapUp(wctx, fork.SessionID, fork, prompt+forkPromptSuffix, "")
	}()
}

// waveWrapUpClosedFork is the wave wrap-up's closed-session delivery path
// (issue #780): it stamps the at-most-once WaveWrapUpAt guard on the ORIGINAL
// session, publishes the hub-owned close-out event, and hands the wrap-up
// prompt to forkClosedAndDeliver. The fork inherits the transcript, so the
// prompt can reference the original plan without replay; the fork prompt
// points get_session_progress at the ORIGINAL session (the fork's
// linkage/tasks are empty; see waveWrapUpForkPromptSuffix).
//
// At-most-once: the stamp lives on the source BEFORE forking (a fork is a
// fresh session), so a later completion signal for the same wave never forks
// again. The stamp Update fn mirrors the live path's TOCTOU re-check (issue
// #865 review): it re-lists the wave's tasks under the guard and refuses the
// stamp when the wave is no longer complete — a draft committed between the
// snapshot and this stamp would otherwise be absorbed into the already-
// wrapped wave and silently forfeit the reopened wave 2's wrap-up — and it
// mirrors the live path's stale-stamp self-heal (issue #867): a stamp
// predating the wave's newest tasks is treated as stale and re-armed instead
// of skipped. The refusal deliberately forfeits nothing: a closed-then-
// completed wave 2 re-enters maybeWaveWrapUp from its own done/abandoned
// transition.
func (s *Server) waveWrapUpClosedFork(ctx context.Context, id string, meta *sessions.Metadata, tasks []state.Task) {
	var stampAt string
	var waveReopened bool
	stamp := func(ctx context.Context) (bool, error) {
		stamped, err := s.state.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil || existing.Status != sessions.StatusClosed || existing.SessionKind.IsAutomated() {
				return nil, nil
			}
			// Re-verify wave completion under the guard, mirroring the
			// live-state stamp (issue #865 review, TOCTOU): a draft
			// committed between the snapshot ListTasks and this stamp —
			// reachable when the close lands mid-hook while the daemon is
			// still finishing — must not be absorbed into the already-
			// wrapped wave. Re-listing here (under the Update, so it is the
			// last check before the stamp commits) refuses the stamp when
			// the wave is no longer complete; the reopened wave's own
			// completion signal re-enters the hook and wraps up with a fresh
			// stamp. A transient re-list failure is fail-open (stamp from
			// the snapshot, as before the re-check existed). A set stamp is
			// NOT an unconditional skip (issue #867): a stamp predating the
			// wave's newest tasks is stale (the clearWaveWrapUpStamp clear
			// never landed) and re-arms with a fresh stamp.
			fresh, ferr := s.tasks.ListTasks(ctx, id)
			if ferr != nil {
				log.Printf("wave wrap-up: re-list tasks under the closed-fork stamp guard for planner %s: %v (stamping from the snapshot; fail-open)", id, ferr)
				if existing.WaveWrapUpAt != "" {
					// Already stamped and staleness is unevaluable: keep the
					// duplicate skip rather than risk a re-stamp.
					return nil, nil
				}
			} else if existing.WaveWrapUpAt != "" {
				if !waveStampIsStale(existing.WaveWrapUpAt, fresh) {
					// The stamp postdates every task in the wave: a duplicate
					// completion signal for the wave already wrapped up.
					return nil, nil
				}
				// Self-healing re-arm (issue #867), mirroring the live path.
				log.Printf("wave wrap-up: planner %s WaveWrapUpAt %q predates the wave's current tasks; treating it as stale and re-arming on the closed-fork path (issue #867 self-heal after a failed stamp clear)", id, existing.WaveWrapUpAt)
			}
			if ferr == nil && !waveComplete(fresh) {
				waveReopened = true
				return nil, nil
			}
			// RFC3339Nano, not RFC3339: second resolution would floor the
			// stamp and make same-second tasks look post-stamp to
			// waveStampIsStale, re-arming a duplicate wrap-up within the
			// stamp's own second.
			stampAt = time.Now().UTC().Format(time.RFC3339Nano)
			existing.WaveWrapUpAt = stampAt
			return existing, nil
		})
		if err != nil {
			return false, err
		}
		if stamped == nil {
			if waveReopened {
				// Refused, not duplicate: a new task landed between the
				// snapshot and the stamp, so the wave is no longer complete
				// and no wrap-up is due. Distinguished from the already-
				// stamped case so the log reads as a deferral.
				log.Printf("wave wrap-up: planner %s wave no longer complete at closed-fork stamp time (new task landed after the snapshot); wrap-up deferred to the new wave", id)
			} else {
				log.Printf("wave wrap-up: planner %s already stamped WaveWrapUpAt; duplicate completion signal ignored", id)
			}
			return false, nil
		}
		// Hub-owned close-out signal (issue #845): published on stamp success,
		// keyed to the ORIGINAL session (the fork inherits the thread mapping),
		// best-effort — it never gates the fork/delivery.
		s.publishWaveWrapUpEvent(id, meta, tasks, stampAt)
		return true, nil
	}
	s.forkClosedAndDeliver(ctx, &s.waveWrapUpWG, "wave wrap-up", id, waveWrapUpPromptFor(meta, tasks), waveWrapUpForkPromptSuffix(id), stamp)
}

// deliverWaveWrapUp delivers the wrap-up prompt with the
// slackbot.Listener.waitForDaemonAndPrompt discipline: a paused planner is
// resumed exactly once through the dispatch surface (DispatchClient.
// ResumeSession — in-process for role=all, delegated to the web tier's
// internal listener on the split topology, issue #787; issue #631 auto-resume
// discipline — a resume failure degrades to a logged skip, and a resumed
// session never receives a duplicated prompt because the resume happens
// before the retry loop, never inside it), then the prompt goes through
// the internal dispatch surface (DispatchClient.PromptSession — in-process
// for role=all parity, so the LocalSpawner E2E stays the k8s proxy). Only
// StartupTransient errors retry, until the wait budget expires; anything
// else fails fast so a delivered prompt is never duplicated and a terminal
// session never burns the wait window. A pause that lands mid-delivery
// (session_inactive/paused on dispatch) takes the same resume-once path so
// the already-stamped wrap-up isn't forfeited on a resumable session, and a
// close that lands mid-delivery (session_inactive/closed on dispatch) takes
// the closed-fork path (issue #780 review) so it isn't forfeited either —
// except on a fork, which is never re-forked (the fork's close fails fast
// with an operator-visible log).
//
// forkPromptSuffix is the caller's fork-prompt note ("" for none): the
// close-during-delivery recovery forks the closing session and delivers
// prompt+forkPromptSuffix to the fork, so each hook's fork gets ITS OWN
// suffix (the wave wrap-up's waveWrapUpForkPromptSuffix vs the release
// watch's releaseWatchForkPromptSuffix) instead of a hard-coded planner-
// specific one — the suffixes are not interchangeable (issue #858 review).
func (s *Server) deliverWaveWrapUp(ctx context.Context, id string, meta *sessions.Metadata, prompt, forkPromptSuffix string) {
	// resumed records that this delivery has already gone through the
	// resume path (the paused-snapshot resume above, or the
	// pause-during-delivery resume below): the resume is at-most-once per
	// delivery, so a session that keeps getting paused (or closes) cannot
	// loop it.
	resumed := false
	if meta.Status == sessions.StatusPaused {
		if err := s.Dispatch().ResumeSession(ctx, id); err != nil {
			// Degrade like the Slack auto-resume path (which falls back to
			// the resume-link reply): the wave is stamped, the session is
			// left paused, and the log line is the operator's signal.
			log.Printf("wave wrap-up: resume of paused planner %s failed: %v (wrap-up undelivered; resume the session to retry manually)", id, err)
			return
		}
		// Reload the resumed row for the fields downstream branches read
		// (ForkedFrom on the close-during-delivery path); the delivery
		// proceeds on the now-active session either way.
		if fresh, ferr := s.loadMetadata(ctx, id); ferr == nil && fresh != nil {
			meta = fresh
		}
		resumed = true
	}
	deadline := time.Now().Add(s.waveWrapUpWaitTimeout)
	for {
		err := s.Dispatch().PromptSession(ctx, id, prompt)
		if err == nil {
			log.Printf("wave wrap-up: delivered wrap-up prompt to planner %s", id)
			return
		}
		var de *DispatchError
		if !resumed && errors.As(err, &de) && de.Status == http.StatusConflict &&
			de.Code == DispatchCodeSessionInactive && de.SessionStatus == string(sessions.StatusPaused) &&
			time.Now().Before(deadline) {
			// Paused during delivery: the planner was active at the
			// maybeWaveWrapUp snapshot but an idle reaper or a human /pause
			// landed before this dispatch reached the daemon. WaveWrapUpAt
			// was stamped before delivery, so failing fast here would
			// forfeit the wrap-up on a resumable session. Reload the fresh
			// row and take the same resume-once-then-deliver path as the
			// paused-snapshot case; a session closed (or unpaused) in the
			// interim falls through to normal classification below.
			fresh, ferr := s.loadMetadata(ctx, id)
			if ferr == nil && fresh != nil && fresh.Status == sessions.StatusPaused {
				if rerr := s.Dispatch().ResumeSession(ctx, id); rerr != nil {
					log.Printf("wave wrap-up: resume of planner %s after pause-during-delivery failed: %v (wrap-up undelivered; resume the session to retry manually)", id, rerr)
					return
				}
				resumed = true
				meta = fresh
				log.Printf("wave wrap-up: planner %s paused during delivery; resumed and retrying", id)
				continue
			}
		}
		if errors.As(err, &de) && de.Status == http.StatusConflict &&
			de.Code == DispatchCodeSessionInactive && de.SessionStatus == string(sessions.StatusClosed) &&
			time.Now().Before(deadline) {
			// Closed during delivery: a close landing after the WaveWrapUpAt
			// stamp but before/during this dispatch (on the live path, or on
			// the closed-fork path while the fork's daemon is still spawning)
			// would fail fast and permanently forfeit the already-stamped
			// wrap-up — the same defect class issue #780 closes at the
			// snapshot seam. Recover the way the snapshot-time closed case
			// does: fork the session and deliver to the fork. A close of the
			// fork ITSELF fails fast (a fork is never re-forked — that would
			// risk a fork chain), and a replica with neither a spawner nor a
			// remote dispatch base cannot fork either; both degrade to an
			// operator-visible log line with the stamp left standing. On the
			// split topology the fork is dispatched to the web tier
			// (DispatchClient.ForkSession, issue #787) and its own 404/503
			// failures surface as logged skips here.
			if strings.TrimSpace(meta.ForkedFrom) != "" {
				log.Printf("wave wrap-up: fork %s of closed planner %s closed during delivery; wrap-up undelivered (WaveWrapUpAt stays stamped on the source; the fork is not re-forked)", id, meta.ForkedFrom)
				return
			}
			if s.spawner == nil && strings.TrimSpace(s.webInternalURL) == "" {
				log.Printf("wave wrap-up: planner %s closed during delivery and this replica has no spawner wired and no web-tier dispatch base; wrap-up undelivered (WaveWrapUpAt stays stamped; fork manually to retry)", id)
				return
			}
			log.Printf("wave wrap-up: planner %s closed during delivery; routing wrap-up through the closed-fork path", id)
			fork, ferr := s.Dispatch().ForkSession(ctx, id)
			if ferr != nil {
				log.Printf("wave wrap-up: fork of %s after close-during-delivery failed: %v (wrap-up undelivered; WaveWrapUpAt stays stamped on the source)", id, ferr)
				return
			}
			log.Printf("wave wrap-up: created fork %s of %s; delivering wrap-up prompt to the fork", fork.SessionID, id)
			// The fork is active with a live sandbox: the active-state
			// delivery path applies. The fork's meta carries ForkedFrom, so a
			// close of the fork itself lands in the no-refork branch above —
			// the recursion here is bounded to one level (no suffix on this
			// hop). The caller-supplied forkPromptSuffix points the fork back
			// at the ORIGINAL session (the fork's hub-owned linkage is empty;
			// each hook passes its own suffix — waveWrapUpForkPromptSuffix for
			// the wrap-up, releaseWatchForkPromptSuffix for the release watch).
			s.deliverWaveWrapUp(ctx, fork.SessionID, fork, prompt+forkPromptSuffix, "")
			return
		}
		if errors.As(err, &de) && de.StartupTransient() && time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
				log.Printf("wave wrap-up: delivery to planner %s canceled: %v", id, ctx.Err())
				return
			case <-time.After(s.waveWrapUpRetryEvery):
			}
			continue
		}
		log.Printf("wave wrap-up: wrap-up prompt delivery to planner %s failed: %v", id, err)
		return
	}
}
