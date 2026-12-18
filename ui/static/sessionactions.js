// sessionactions.js — session lifecycle actions (issue #610): staged-prompt
// persistence (issue #350), pause/close/rejoin session handlers, and the
// cancel machinery (cancellingSessions, CANCEL_LOCK_TIMEOUT_MS, cancel lock
// release, cancelAutomatedSession, issue #294). Classic script extracted
// verbatim from app.js; loaded AFTER app.js and shares its global scope, so
// app.js helpers ($, H, autoGrow, startBusy/stopBusy, notice, toast,
// loadSessions, selectSession, paintTopbar, canCancelAutomatedRun) resolve
// at call time.
"use strict";

// Staged-prompt persistence (issue #350): prompts staged before create (the
// Pre-release Audit prompt) survive reloads and slow provisioning via
// sessionStorage, keyed per session id; they are restored into the composer
// once the session is live and cleared once actually sent.
const stagedPromptKey = (id) => `piworkbench.staged.${id}`;
function persistStagedPrompt(id, prompt) {
  try { if (typeof sessionStorage !== "undefined") sessionStorage.setItem(stagedPromptKey(id), prompt); } catch {}
}
function restoreStagedPrompt(id) {
  try { if (typeof sessionStorage !== "undefined") return sessionStorage.getItem(stagedPromptKey(id)); } catch {}
  return null;
}
function clearStagedPrompt(id) {
  try { if (typeof sessionStorage !== "undefined") sessionStorage.removeItem(stagedPromptKey(id)); } catch {}
}

// stagePromptIntoInput restores a persisted staged prompt into the composer,
// but only when the composer is empty (never clobber a draft the user typed).
function stagePromptIntoInput(id) {
  if (!id) return;
  const prompt = restoreStagedPrompt(id);
  if (!prompt) return;
  const inp = $("#input");
  if (inp && !inp.value) { inp.value = prompt; autoGrow(); }
}

async function pauseCurrentSession() {
  if (!H.currentId) return;
  const id = H.currentId;
  startBusy("Pausing session and saving workspace…");
  try {
    const r = await fetch(`/api/sessions/${encodeURIComponent(id)}/pause`, {
      method: "POST", headers: { "Content-Type": "application/json" }, body: "{}",
    });
    if (!r.ok) { notice("error", "pause failed"); return; }
    await loadSessions();
    await selectSession(id, true);
  } finally {
    stopBusy();
  }
}

async function closeCurrentSession() {
  if (!H.currentId) return;
  await closeSessionById(H.currentId);
}

async function closeSessionById(id) {
  startBusy("Closing and compacting session archive…");
  try {
    const r = await fetch(`/api/sessions/${encodeURIComponent(id)}/close`, {
      method: "POST", headers: { "Content-Type": "application/json" }, body: "{}",
    });
    if (!r.ok) { notice("error", "close failed"); return; }
    await loadSessions();
    await selectSession(id, true);
  } finally {
    stopBusy();
  }
}

// Session ids whose cancel request was accepted by the hub (HTTP 202). Kept
// at module level so paintTopbar re-renders keep the disabled "Cancelling…"
// state until the session_updated closed repaint replaces the button.
const cancellingSessions = new Set();

// Upper bound on the "Cancelling…" lock (issue #294 review). If the hub's
// closed repaint never arrives (dropped SSE, hub restart, a stuck archiver),
// releasing the lock after this timeout returns the button to a retryable
// "Cancel run" state instead of leaving it disabled forever. Overridable via
// window.CANCEL_LOCK_TIMEOUT_MS so the UI test suite can run it fast;
// browsers never set it, so production keeps the 5-minute window.
const CANCEL_LOCK_TIMEOUT_MS = (typeof window !== "undefined" && window.CANCEL_LOCK_TIMEOUT_MS > 0)
  ? window.CANCEL_LOCK_TIMEOUT_MS
  : 5 * 60 * 1000;

// Arm the lock-release timeout for a session id. When it fires and the id is
// STILL locked (the session never reached closed), drop it and repaint any
// visible view so the user regains a retryable "Cancel run" button. If the
// closed repaint already replaced the button, the id stays in the set
// harmlessly (no cancel button renders for a closed session).
function releaseCancelLock(id) {
  const timer = setTimeout(() => {
    if (!cancellingSessions.delete(id)) return; // already released
    if (H.currentId === id && H.currentMeta && canCancelAutomatedRun(H.currentMeta)) paintTopbar(H.currentMeta);
    if (isBoardFamilyView()) void loadBoard();
  }, CANCEL_LOCK_TIMEOUT_MS);
  // node:test env: never hold the test event loop open for a pending lock.
  if (timer && typeof timer.unref === "function") timer.unref();
}

// Cancel the GitHub Actions run backing an active automated CI session
// (issue #294). Modeled on closeSessionById: 202 means the request is queued
// (the runner still archives), 200 with finalized_stale means the run already
// ended on GitHub and the hub closed the session (refresh), and any error
// toasts the hub's message outside the transcript (notice() entries live in
// the transcript, which is invisible in the factory/board view and wiped by
// repaints) and leaves the button enabled for a retry.
// Returns true when the request was accepted (202/200) so callers can lock
// their button into the "Cancelling…" state, false on error.
async function cancelAutomatedSession(id, runId = "") {
  let r;
  try {
    r = await fetch(`/api/sessions/${encodeURIComponent(id)}/cancel`, {
      method: "POST", headers: { "Content-Type": "application/json" }, body: "{}",
    });
  } catch (e) {
    toast(`cancel failed: ${e.message}`, "error");
    return false;
  }
  if (r.status === 202) {
    cancellingSessions.add(id);
    releaseCancelLock(id);
    toast(`Cancel requested for run #${runId} — waiting for runner to finish archiving`);
    if (H.currentId === id && H.currentMeta) paintTopbar(H.currentMeta);
    return true;
  }
  if (r.ok) {
    // Toast AFTER the refresh: the notice must not be a transcript entry,
    // which selectSession's clearTranscript would wipe before it is seen.
    //
    // The refreshes are guarded (review #295): even if one of them rejects
    // (transient network failure), the hub already finalized the run, so a
    // failure must not escape cancelAutomatedSession — that would leave the
    // caller's optimistic lock stuck on "Cancelling…" until the lock timeout
    // with no toast. Swallow it with an error toast instead; the finally
    // releases the lock and repaints, restoring a retryable/closed state.
    try {
      await loadSessions();
      await selectSession(id, true);
      // In the factory/board view loadSessions only repaints the sidebar and
      // selectSession leaves the view untouched, so without an explicit repaint
      // the card from the Cancel run click would keep its stale pre-cancel
      // state until the next SSE/board refresh. Repaint the board here so it
      // promptly returns to the closed/stale card.
      if (isBoardFamilyView()) void loadBoard();
      toast("Run already ended on GitHub; marked session closed.");
    } catch (e) {
      toast(`cancel: run ended on GitHub, but refresh failed: ${e.message}`, "error");
    } finally {
      // Hub-side finalization is complete, so no lock is needed anymore:
      // drop the id (no stale entry for a closed session) and repaint the
      // topbar so the button returns to a retryable "Cancel run" when the
      // refresh above failed, instead of sticking on "Cancelling…".
      if (cancellingSessions.delete(id) && H.currentId === id && H.currentMeta) paintTopbar(H.currentMeta);
    }
    return true;
  }
  const j = await r.json().catch(() => ({}));
  toast(`cancel failed: ${j.error || r.statusText || ("HTTP " + r.status)}`, "error");
  return false;
}

async function rejoinSession(id) {
  startBusy("Provisioning sandbox pod & restoring workspace…");
  try {
    const r = await fetch(`/api/sessions/${encodeURIComponent(id)}/rejoin`, {
      method: "POST", headers: { "Content-Type": "application/json" }, body: "{}",
    });
    if (!r.ok) {
      const j = await r.json().catch(() => ({}));
      notice("error", "rejoin failed: " + (j.error || r.statusText));
      return;
    }
    await loadSessions();
    await selectSession(id, true);
  } finally {
    stopBusy();
  }
}
