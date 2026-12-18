// newsession.js — the new-session modal (issue #611): #new-modal wiring —
// thinking-level options (THINKING_LEVELS, updateThinkingOptions), model/repo
// catalog loads (loadModels, loadRepos), audit repo pinning, kind defaults,
// openNewPlannerModal, and the #new-modal submit handler. Classic script
// extracted verbatim from app.js; loaded AFTER app.js (before metrics.js, which
// invokes boot()) and shares its global scope, so cross-script symbols —
// preReleaseAuditPending/preReleaseAuditPrompt (board.js), persistStagedPrompt
// (sessionactions.js), loadSessions/selectSession (app.js) — resolve at call
// time (sessionactions.js/k8sevents.js pattern).
// ---------------------------------------------------------------- new session modal

// THINKING_LEVELS mirrors the hub/pi --thinking levels. Empty select value =
// inherit pi's default (no --thinking flag sent at create time).
const THINKING_LEVELS = ["off", "minimal", "low", "medium", "high", "xhigh", "max"];

// updateThinkingOptions repopulates the #nm-thinking select from the selected
// model's reasoning flag in H.models: non-reasoning models only offer
// "default"/"off". Unknown models (e.g. the catalog is empty) assume
// reasoning support. A previously selected level that is no longer available
// resets to "default".
function updateThinkingOptions() {
  const sel = $("#nm-thinking");
  if (!sel) return;
  const prev = sel.value;
  const [provider, modelId] = ($("#nm-model").value || "|").split("|");
  const m = H.models.find((x) => `${x.provider}|${x.id}` === `${provider}|${modelId}`);
  const reasoning = !m || m.reasoning !== false;
  sel.textContent = "";
  const def = el("option", "", "default");
  def.value = "";
  sel.append(def);
  const levels = reasoning ? THINKING_LEVELS : ["off"];
  for (const lvl of levels) {
    const opt = el("option", "", lvl);
    opt.value = lvl;
    sel.append(opt);
  }
  sel.value = prev === "" || levels.includes(prev) ? prev : "";
}

async function loadModels() {
  const r = await fetch("/api/models");
  if (!r.ok) return;
  const data = await r.json();
  H.models = data.models || [];
  H.defaultModel = data.defaultModel || "";
  const sel = $("#nm-model");
  sel.textContent = "";
  for (const m of H.models) {
    const opt = el("option", "", `${m.name || m.id} (${m.provider}/${m.id})`);
    opt.value = `${m.provider}|${m.id}`;
    if (m.id === H.defaultModel) opt.selected = true;
    sel.append(opt);
  }
  updateThinkingOptions();
}
$("#nm-model").addEventListener("change", updateThinkingOptions);

async function loadRepos() {
  // Fail-open: the repo field stays usable as free text when /api/repos
  // is unavailable (e.g. GitHub App not configured).
  try {
    const r = await fetch("/api/repos");
    if (!r.ok) return;
    const data = await r.json();
    const dl = $("#repo-list");
    if (!dl || !data.repos || data.repos.length === 0) return;
    dl.textContent = "";
    for (const repo of data.repos) {
      const opt = el("option", "", repo);
      opt.value = repo;
      dl.append(opt);
    }
  } catch { /* ignore: free-text input keeps working */ }
}

// pinRepoFieldForAudit disables the Repo field and adds a pinned hint so the
// staged audit prompt (which embeds the repo scope) can't be desynced from the
// session's repo. Callers pass the pre-selected repo (may be "").
function pinRepoFieldForAudit(repo) {
  const repoEl = $("#nm-repo");
  if (!repoEl) return;
  repoEl.disabled = true;
  const hint = repo ? `Pinned to ${repo} for this audit` : "Pinned for this audit";
  repoEl.title = hint;
  repoEl.placeholder = hint;
}

// unpinRepoField re-enables the Repo field and restores its default hint.
function unpinRepoField() {
  const repoEl = $("#nm-repo");
  if (!repoEl) return;
  repoEl.disabled = false;
  repoEl.title = "";
  repoEl.placeholder = "owner/repo (optional)";
}

$("#btn-new").onclick = () => {
  preReleaseAuditPending = false;
  preReleaseAuditPrompt = "";
  unpinRepoField();
  modalOpenSeq++;
  showOnlyModal("new-modal");
  $("#nm-name").focus();
};
$("#nm-cancel").onclick = dismissModal;
function applyNmKindDefaults() {
  const kind = $("#nm-kind").value;
  const isAnalyst = kind === "analyst";
  const isPlanner = kind === "planner";
  $("#nm-repo-wrap").hidden = isAnalyst;
  if (isAnalyst) $("#nm-toolchain").value = "python";
  if (isPlanner) $("#nm-toolchain").value = "agent";
}
$("#nm-kind").addEventListener("change", applyNmKindDefaults);

// openNewPlannerModal opens the new-session dialog pre-selected to a Plan
// Task (the planner issue-drafter kind).
function openNewPlannerModal() {
  preReleaseAuditPending = false;
  preReleaseAuditPrompt = "";
  unpinRepoField();
  modalOpenSeq++;
  showOnlyModal("new-modal");
  $("#nm-kind").value = "planner";
  applyNmKindDefaults();
  const nameEl = $("#nm-name");
  if (nameEl && nameEl.focus) nameEl.focus();
}

$("#new-modal").addEventListener("submit", async (e) => {
  e.preventDefault();
  const [provider, model] = ($("#nm-model").value || "|").split("|");
  const kind = $("#nm-kind").value || "interactive";
  const payload = {
    kind,
    name: $("#nm-name").value.trim(),
    repo: kind === "analyst" ? "" : $("#nm-repo").value.trim(),
    toolchain: $("#nm-toolchain").value,
    size: $("#nm-size").value,
    provider,
    model,
  };
  // Empty = inherit pi's default; omit the field so no --thinking flag is sent.
  const thinking = $("#nm-thinking") ? $("#nm-thinking").value : "";
  if (thinking) payload.thinking_level = thinking;
  $("#modal-backdrop").hidden = true;
  $("#new-modal").hidden = true;
  try {
    const r = await fetch("/api/sessions", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!r.ok) {
      const j = await r.json().catch(() => ({}));
      notice("error", "create session failed: " + (j.error || r.statusText));
      return;
    }
    const created = await r.json();
    $("#nm-name").value = "";
    if (preReleaseAuditPending && kind === "planner") {
      // Persist the staged audit prompt (before the audit-pending state is
      // reset below): selectSession restores it into the composer once the
      // session is live, and sessionStorage carries it across reloads and
      // slow provisioning (issue #350). A planner kind switched away inside
      // the modal is not an audit session, so the staged prompt is dropped.
      persistStagedPrompt(created.session_id, preReleaseAuditPrompt);
    }
    // No blocking spinner (issue #350): provisioning is detached — the create
    // POST returns as soon as the hub has the session; the provision banner
    // (starting status) or the live attach carries the rest.
    await loadSessions();
    await selectSession(created.session_id, true);
  } finally {
    preReleaseAuditPending = false;
    preReleaseAuditPrompt = "";
  }
});
