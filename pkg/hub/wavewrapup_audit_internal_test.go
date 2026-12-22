package hub

// Audit wave wrap-up tests (issue #779): a HOLD-verdict pre-release audit
// session participates in the wave wrap-up like any planner — its authored
// follow-ups must ALL be terminal for the close-out to fire — but only on a
// HOLD verdict (READY and verdictless audits never fire), with zero authored
// tasks it never fires, and it receives the audit close-out prompt variant
// carrying the load-bearing READY/HOLD + issue-draft markers pinned by
// slackbot's TestAuditPromptTextMarkers. The closed-audit fork keeps the
// audit name prefix and the audit root's Slack thread mapping so the issue
// #665 AuditRootText chat.update refresh stays keyed on the same root.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const auditFixtureName = "Pre-release audit (v1.2.3..HEAD)"

// markAuditWaveFixture stamps the wrap-up fixture session (sess-wave) as a
// pre-release audit session with the given ingested verdict.
func markAuditWaveFixture(t *testing.T, srv *Server, verdict string) {
	t.Helper()
	if _, err := srv.state.Update(context.Background(), "sess-wave", func(m *sessions.Metadata) (*sessions.Metadata, error) {
		m.SessionName = auditFixtureName
		m.Verdict = verdict
		return m, nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestAuditWaveWrapHoldVerdictFiresWithAuditPrompt: a HOLD audit whose two
// authored follow-ups all reach done receives the audit close-out prompt
// exactly once (audit markers, not the generic wrap-up close-out), and the
// WaveWrapUpAt guard is stamped like any planner's.
func TestAuditWaveWrapHoldVerdictFiresWithAuditPrompt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	markAuditWaveFixture(t, srv, "HOLD")
	seedWaveTask(t, tasks, "task-au-1", 1, state.TaskStatusSolving)
	seedWaveTask(t, tasks, "task-au-2", 2, state.TaskStatusSolving)

	// First close: one follow-up still solving — no wrap-up yet.
	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 while the audit's follow-ups are incomplete", n)
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q, want empty while the audit's follow-ups are incomplete", meta.WaveWrapUpAt)
	}

	// Second close completes the close-out set: exactly one audit prompt.
	srv.markTaskDoneForIssue(ctx, "o/r", 2, "completed")
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want exactly 1 on HOLD-audit close-out", n)
	}
	p := daemon.lastPrompt()
	// The audit markers pinned by slackbot's TestAuditPromptTextMarkers ride
	// along on the close-out prompt.
	for _, want := range []string{
		"End your final message with a verdict line: `READY` or `HOLD`.",
		"<!-- BEGIN issue-draft -->",
		"<!-- END issue-draft -->",
		"get_session_progress",
		"release-readiness",
		"HOLD",
	} {
		if !strings.Contains(p, want) {
			t.Errorf("audit wrap-up prompt missing %q:\n%s", want, p)
		}
	}
	// The generic wrap-up's concise close-out instruction is replaced by the
	// verdict line on the audit variant.
	if strings.Contains(p, "concise wrap-up") {
		t.Errorf("audit wrap-up prompt must not carry the generic close-out instruction:\n%s", p)
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt is empty after the audit wrap-up delivery")
	}
}

// TestAuditWaveWrapNonHoldVerdictNeverFires: READY and verdictless audit
// sessions never participate — a completed task wave changes nothing.
func TestAuditWaveWrapNonHoldVerdictNeverFires(t *testing.T) {
	t.Parallel()
	for _, verdict := range []string{"READY", ""} {
		t.Run("verdict="+verdict, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
			markAuditWaveFixture(t, srv, verdict)
			seedWaveTask(t, tasks, "task-nv-1", 1, state.TaskStatusSolving)

			srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
			waitWaveWrapUps(t, srv)
			if n := daemon.promptCount(); n != 0 {
				t.Fatalf("daemon prompts = %d, want 0 for a %q-verdict audit", n, verdict)
			}
			if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt != "" {
				t.Fatalf("WaveWrapUpAt = %q, want empty for a %q-verdict audit", meta.WaveWrapUpAt, verdict)
			}
		})
	}
}

// TestAuditWaveWrapZeroTaskHoldNeverFires: a HOLD audit that authored no
// tasks has nothing to wait on — even a direct hook signal for its session
// is a no-op (no prompt, no stamp).
func TestAuditWaveWrapZeroTaskHoldNeverFires(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, _, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
	markAuditWaveFixture(t, srv, "HOLD")

	// Direct hook re-entry with a synthetic done task keyed to the audit
	// session: ListTasks returns empty, waveComplete is false, nothing fires.
	srv.maybeWaveWrapUp(ctx, &state.Task{PlannerSessionID: "sess-wave"})
	waitWaveWrapUps(t, srv)
	if n := daemon.promptCount(); n != 0 {
		t.Fatalf("daemon prompts = %d, want 0 for a zero-task HOLD audit", n)
	}
	if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt != "" {
		t.Fatalf("WaveWrapUpAt = %q, want empty for a zero-task HOLD audit", meta.WaveWrapUpAt)
	}
}

// TestAuditWaveWrapClosedForkKeepsAuditRootThread: a closed HOLD audit
// routes through the closed-fork path, and the fork (a) keeps the audit
// name prefix — the isAuditSessionMeta/auditSessionNamePrefix routing and
// the issue #665 AuditRootText render key on it — (b) inherits the audit
// root's Slack thread mapping so its events and the chat.update root refresh
// stay on the original root, and (c) receives the audit close-out prompt
// with the original-session get_session_progress pointer.
func TestAuditWaveWrapClosedForkKeepsAuditRootThread(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, tasks, daemon, sp := waveWrapFixture(t, true, sessions.StatusClosed)
	markAuditWaveFixture(t, srv, "HOLD")
	threads := notify.NewMemoryThreadStore(time.Hour)
	srv.notifyThreadStore = threads
	if err := threads.Put(ctx, "sess-wave", "C-audit", "222.333", ""); err != nil {
		t.Fatal(err)
	}
	seedWaveTask(t, tasks, "task-af-1", 1, state.TaskStatusSolving)

	srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
	waitWaveWrapUps(t, srv)
	if n := sp.spawnCount(); n != 1 {
		t.Fatalf("spawner spawns = %d, want 1 (the audit wrap-up fork)", n)
	}
	forkID := sp.spawnSpecs()[0].SessionID

	// The fork keeps the audit name prefix so the UI/notify audit keys and
	// the ingest verdict-update path (auditVerdictFromText at turn end)
	// keep working on the fork's fresh verdict.
	fork, err := srv.state.Get(ctx, forkID)
	if err != nil {
		t.Fatal(err)
	}
	if !isAuditSessionMeta(fork) {
		t.Fatalf("fork session name %q lost the audit prefix", fork.SessionName)
	}
	// The fork re-threads onto the audit root (issue #665 chat.update
	// refresh keys on the recorded root, not the fork's own name).
	ch, tsRef, _, ok, err := threads.Lookup(ctx, forkID)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || ch != "C-audit" || tsRef != "222.333" {
		t.Fatalf("fork thread mapping = (%q, %q, ok=%v), want (C-audit, 222.333, true)", ch, tsRef, ok)
	}
	// The fork receives the audit close-out prompt plus the original-session
	// pointer (the fork's linkage/tasks are empty).
	if n := daemon.promptCount(); n != 1 {
		t.Fatalf("daemon prompts = %d, want 1 delivered to the fork", n)
	}
	p := daemon.lastPrompt()
	if !strings.Contains(p, "End your final message with a verdict line: `READY` or `HOLD`.") {
		t.Errorf("fork audit wrap-up prompt missing the verdict-line marker:\n%s", p)
	}
	if !strings.Contains(p, waveWrapUpForkPromptSuffix("sess-wave")) {
		t.Errorf("fork audit wrap-up prompt missing the original-session pointer (sess-wave):\n%s", p)
	}
	orig := loadWaveMeta(t, srv)
	if orig.WaveWrapUpAt == "" {
		t.Fatal("WaveWrapUpAt is empty on the original audit session")
	}
}

// postTurnEndSignal drives the daemon turn-end signal (POST
// /internal/sessions/{id}/turn-end) against the fixture server with a
// freshly issued daemon token, so tests can exercise the ingest verdict
// record path in-process.
func postTurnEndSignal(t *testing.T, srv *Server, id, summary string) {
	t.Helper()
	tok := srv.tokens.Issue(id)
	b, err := json.Marshal(map[string]string{"type": "turn_end", "summary": summary})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/internal/sessions/"+id+"/turn-end", strings.NewReader(string(b)))
	req.Header.Set("Authorization", "Bearer "+tok)
	// Route through a mux so the handler sees the {id} path value (httptest
	// requests carry no routing context of their own).
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/sessions/{id}/turn-end", srv.handleInternalTurnEnd)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("turn-end status = %d, want 200", w.Code)
	}
}

// TestAuditWaveWrapVerdictRecordedAfterCompletionRechecksGate covers the
// issue #779 review edge: if EVERY follow-up the HOLD audit authored
// reaches terminal BEFORE the audit's verdict turn-end records HOLD, the
// done transition skips the verdict gate (verdictless) and no later
// completion signal would ever fire — the close-out would be permanently
// forfeited. Recording the verdict at turn end must re-evaluate the gate
// and take the wrap-up; a READY verdict record must not.
func TestAuditWaveWrapVerdictRecordedAfterCompletionRechecksGate(t *testing.T) {
	t.Parallel()

	t.Run("HOLD record after completion fires the close-out", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
		// Verdictless audit: the done transition below must NOT fire the hook.
		markAuditWaveFixture(t, srv, "")
		seedWaveTask(t, tasks, "task-vr-1", 1, state.TaskStatusSolving)
		srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
		waitWaveWrapUps(t, srv)
		if n := daemon.promptCount(); n != 0 {
			t.Fatalf("daemon prompts = %d, want 0 for a verdictless audit", n)
		}

		// The audit's turn end records HOLD after the wave already completed:
		// the verdict path re-evaluates the gate and delivers the close-out.
		postTurnEndSignal(t, srv, "sess-wave", "Audit complete.\n\n## Final verdict: **HOLD**\n")
		if got := loadWaveMeta(t, srv).Verdict; got != "HOLD" {
			t.Fatalf("recorded verdict = %q, want HOLD", got)
		}
		waitWaveWrapUps(t, srv)
		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want 1 (the verdict-record re-check fires the close-out)", n)
		}
		if p := daemon.lastPrompt(); !strings.Contains(p, "End your final message with a verdict line: `READY` or `HOLD`.") {
			t.Errorf("re-check delivery must use the audit close-out prompt:\n%s", p)
		}
		if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt == "" {
			t.Fatal("WaveWrapUpAt is empty after the verdict-record re-check")
		}

		// A repeated HOLD turn-end (e.g. a later turn of the same audit) is a
		// no-op: the at-most-once stamp keeps the close-out single-delivery.
		postTurnEndSignal(t, srv, "sess-wave", "Follow-up turn.\n\n## Final verdict: **HOLD**\n")
		waitWaveWrapUps(t, srv)
		if n := daemon.promptCount(); n != 1 {
			t.Fatalf("daemon prompts = %d, want 1 (the stamp keeps a repeated HOLD a no-op)", n)
		}
	})

	t.Run("READY record after completion does not fire", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		srv, tasks, daemon, _ := waveWrapFixture(t, true, sessions.StatusActive)
		markAuditWaveFixture(t, srv, "")
		seedWaveTask(t, tasks, "task-vr-2", 1, state.TaskStatusSolving)
		srv.markTaskDoneForIssue(ctx, "o/r", 1, "completed")
		waitWaveWrapUps(t, srv)

		postTurnEndSignal(t, srv, "sess-wave", "Audit complete.\n\n## Final verdict: **READY**\n")
		waitWaveWrapUps(t, srv)
		if n := daemon.promptCount(); n != 0 {
			t.Fatalf("daemon prompts = %d, want 0 for a READY-verdict audit", n)
		}
		if meta := loadWaveMeta(t, srv); meta.WaveWrapUpAt != "" {
			t.Fatalf("WaveWrapUpAt = %q, want empty for a READY-verdict audit", meta.WaveWrapUpAt)
		}
	})
}

// TestBuildAuditWaveWrapUpPromptContent pins the audit close-out prompt:
// the HOLD framing, the follow-up list, the merged-main verification and
// release-readiness re-check, the draft-only issue-draft block, the
// load-bearing verdict-line marker, and verdict lines in the shapes the
// prompt instructs parsing back through auditVerdictFromText (issue #779).
func TestBuildAuditWaveWrapUpPromptContent(t *testing.T) {
	t.Parallel()
	meta := &sessions.Metadata{SessionID: "sess-audit", SessionName: auditFixtureName, Repo: "o/r"}
	tasks := []state.Task{
		{Repo: "o/r", Title: "Fix the retry leak", Status: state.TaskStatusDone, ExternalRef: &state.TaskExternalRef{Number: 7}},
	}
	prompt := BuildAuditWaveWrapUpPrompt(meta, tasks)
	for _, want := range []string{
		"HOLD", "release-readiness", "merged into main", "get_session_progress",
		"o/r#7", "Fix the retry leak", "[done]",
		"<!-- BEGIN issue-draft -->", "<!-- END issue-draft -->",
		"human review", "do NOT submit",
		"End your final message with a verdict line: `READY` or `HOLD`.",
	} {
		if !strings.Contains(prompt, want) {
			t.Errorf("audit wrap-up prompt missing %q:\n%s", want, prompt)
		}
	}
	// The verdict-line shapes the prompt instructs must parse through the
	// hub's audit verdict parser so the ingest verdict-update path stays
	// authoritative on the fresh verdict (issue #638/#779).
	for text, want := range map[string]string{
		"Blockers resolved; the release is clear.\n`READY`": "READY",
		"One blocker remains in the config path.\nHOLD":     "HOLD",
		"Final verdict: **READY**":                          "READY",
		"Still blocked in the config path.\n`HOLD`":         "HOLD",
		"No verdict here, just prose about readiness":       "",
	} {
		if got := auditVerdictFromText(text); got != want {
			t.Errorf("auditVerdictFromText(%q) = %q, want %q", text, got, want)
		}
	}
}

// TestWaveWrapUpPromptForSelectsAuditVariant pins the prompt selection
// (issue #779): audit sessions get the audit close-out variant, every other
// planner keeps the generic wave wrap-up.
func TestWaveWrapUpPromptForSelectsAuditVariant(t *testing.T) {
	t.Parallel()
	tasks := []state.Task{{Repo: "o/r", Title: "T", Status: state.TaskStatusDone}}
	audit := &sessions.Metadata{SessionID: "a", SessionName: auditFixtureName}
	if p := waveWrapUpPromptFor(audit, tasks); !strings.Contains(p, "release-readiness") {
		t.Errorf("audit prompt variant not selected:\n%s", p)
	}
	plain := &sessions.Metadata{SessionID: "p", SessionName: "Planning work"}
	if p := waveWrapUpPromptFor(plain, tasks); !strings.Contains(p, "concise wrap-up") {
		t.Errorf("generic prompt not selected for a non-audit planner:\n%s", p)
	}
}
