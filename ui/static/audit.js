// audit.js — pre-release audit (issue #288): the audit opener
// (pickPreReleaseAuditRepo, auditPromptText, openPreReleaseAuditModal) and the
// per-session verdict state (auditVerdict, auditVerdictFromText,
// isAuditSessionMeta, maybeRecordAuditVerdict) feeding the topbar "Cut
// release" affordance. Classic script extracted verbatim from app.js; loaded
// AFTER app.js (before metrics.js, which invokes boot()) and shares its
// global scope, so cross-script symbols — app.js core (paintTopbar,
// VIEWS/currentView, showOnlyModal, $) and newsession.js
// (applyNmKindDefaults, pinRepoFieldForAudit, modalOpenSeq,
// preReleaseAuditPending/preReleaseAuditPrompt) — resolve at call time.
// The app.js core call sites (agent-event handling, selectSession,
// loadArchivedTranscript, resyncActive, paintTopbar) keep touching the
// auditVerdict bindings declared here unchanged.
"use strict";

// pickPreReleaseAuditRepo selects the repo for a pre-release audit: the active
// board repo filter when set, otherwise the first repo with an unreleased
// merged card, otherwise "" (repo field left empty).
function pickPreReleaseAuditRepo() {
  if (boardFilters.repo && boardFilters.repo !== "all") return boardFilters.repo;
  const cards = lastBoardData && Array.isArray(lastBoardData.cards) ? lastBoardData.cards : [];
  for (const c of cards) {
    if (c && c.repo && c.pr && c.pr.merged === true && !c.release) return c.repo;
  }
  return "";
}

// auditPromptText builds the staged audit prompt for repo + last tag
// (lastTag may be "" when the repo has no known tag).
function auditPromptText(repo, lastTag) {
  const scope = repo || "the current repository";
  const scopeSection = !lastTag
    ? [
      "- `git log --oneline`",
      "- `git diff --stat`, then the full diff for suspect areas",
      "- the repo's AGENTS.md invariants",
    ]
    : [
      `- First check the tag's ancestry: \`git merge-base --is-ancestor ${lastTag} HEAD\``,
      `- If it IS an ancestor: \`git log --oneline ${lastTag}..HEAD\` and \`git diff ${lastTag}..HEAD --stat\`, then the full diff for suspect areas`,
      `- If it is NOT an ancestor (detached tag or branch-off release): run \`git merge-base ${lastTag} HEAD\` to find a common ancestor`,
      "  - With one: use `git log --oneline <merge-base>..HEAD` and `git diff <merge-base>..HEAD --stat` as the unreleased scope, and note in your final verdict that the latest tag is a detached reference, not on the default-branch history",
      `  - Without one: use \`git diff ${lastTag} --stat\` and full \`git log --oneline\`, and note in your final verdict that the latest tag is a detached reference, not on the default-branch history`,
      "- the repo's AGENTS.md invariants",
    ];
  const introLine = !lastTag
    ? "Everything merged since the first tag ever is unreleased. Inspect:"
    : `Everything merged since ${lastTag} is unreleased only when ${lastTag} is an ancestor of HEAD; check ancestry first. Inspect:`;
  return [
    `You are running a pre-release audit of ${scope}. This is read-only: inspect, do not modify files, commit, push, or open PRs.`,
    "",
    introLine,
    ...scopeSection,
    "",
    "Focus on:",
    "(a) cross-PR interactions between the merged commits,",
    "(b) scale/N+1/perf regressions,",
    "(c) config/secret/hygiene leaks (tokens, hardcoded credentials, `.github`/chart drift),",
    "(d) backwards-compatibility breaks (API/chart values/CLI flags).",
    "",
    "End your final message with a verdict line: `READY` or `HOLD`.",
    "Do not run builds, linters, or test suites in this session; assume CI has already validated the merged changes.",
    "If static code inspection gives concrete reason to doubt a change is sound or verified despite CI, end with `HOLD` and emit a blocking follow-up (issue-draft below) until it is confirmed.",
    "For each blocking follow-up, emit a marked issue-draft block:",
    "<!-- BEGIN issue-draft -->",
    "Title: <short title>",
    "## Problem",
    "<problem + evidence>",
    "<!-- END issue-draft -->",
  ].join("\n");
}

// openPreReleaseAuditModal opens the new-session dialog pre-selected to a
// planner session for a pre-release audit of the chosen repo.
function openPreReleaseAuditModal() {
  preReleaseAuditPending = true;
  const repo = pickPreReleaseAuditRepo();
  const tags = lastBoardData && lastBoardData.latest_tags ? lastBoardData.latest_tags : {};
  const lastTag = repo ? String(tags[repo] || "").trim() : "";
  preReleaseAuditPrompt = auditPromptText(repo, lastTag);
  modalOpenSeq++;
  showOnlyModal("new-modal");
  $("#nm-kind").value = "planner";
  applyNmKindDefaults();
  $("#nm-name").value = lastTag ? `Pre-release audit (${lastTag}..HEAD)` : "Pre-release audit (HEAD)";
  const repoEl = $("#nm-repo");
  if (repoEl) repoEl.value = repo;
  pinRepoFieldForAudit(repo);
  const nameEl = $("#nm-name");
  if (nameEl && nameEl.focus) nameEl.focus();
}

// ---------------------------------------------------------------- pre-release audit verdict → cut release (issue #288)

// Per-session Pre-release Audit verdict state, reset on session switch (and
// on the start of a new run; re-derived from replayed history on resync per
// issue #314): "READY" | "HOLD" | null. Only READY produces a topbar
// affordance; HOLD is recorded but inert.
let auditVerdict = null;
let auditLastAssistantText = "";
let auditFirstUserText = "";

// auditVerdictFromText extracts the audit verdict from an assistant message:
// it normalizes the last non-empty line and requires a case-sensitive READY
// or HOLD at the start of the normalized line (word boundary, so a trailing
// note like "READY - all clear" is fine but "READINESS" is not). Normalization
// (repeated to a fixed point): strip a leading markdown heading marker
// (#-##), a leading case-insensitive "verdict"/"final verdict" label with an
// optional ":" or "-", and surrounding markdown emphasis/backticks (*, **, _,
// __, `). Returns "READY", "HOLD", or null.
function auditVerdictFromText(text) {
  const lines = String(text || "").split("\n");
  for (let i = lines.length - 1; i >= 0; i--) {
    let line = lines[i].trim();
    if (!line) continue;
    let prev;
    do {
      prev = line;
      line = line
        .replace(/^#{1,6}\s+/, "")
        .replace(/^(?:final\s+verdict|verdict)\s*[:\-]?\s*/i, "")
        .replace(/^[* `_]+|[* `_]+$/g, "")
        .trim();
    } while (line !== prev);
    if (/^READY\b/.test(line)) return "READY";
    if (/^HOLD\b/.test(line)) return "HOLD";
    return null;
  }
  return null;
}

// isAuditSessionMeta identifies a planner session that runs the staged
// Pre-release Audit prompt: by name (matching openPreReleaseAuditModal) or by
// the audit prompt's opening line in the first user message.
function isAuditSessionMeta(meta) {
  if (!meta || String(meta.session_kind || "") !== "planner") return false;
  if (String(meta.session_name || "").startsWith("Pre-release audit")) return true;
  return String(auditFirstUserText || "").includes("You are running a pre-release audit");
}

// maybeRecordAuditVerdict records the verdict of a completed audit run on the
// current session and repaints the topbar so a READY verdict surfaces the
// "Cut release" affordance.
function maybeRecordAuditVerdict() {
  const meta = H.currentMeta;
  if (!meta || meta.session_id !== H.currentId) return;
  if (!isAuditSessionMeta(meta)) return;
  const verdict = auditVerdictFromText(auditLastAssistantText);
  if (!verdict || auditVerdict === verdict) return;
  auditVerdict = verdict;
  if (currentView() === VIEWS.SESSIONS) paintTopbar(meta);
}
