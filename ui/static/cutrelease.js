// cutrelease.js — cut-release modal shell (issue #613): tag suggestion,
// modal opening, tag/workflow mode resolution, and the mode toggle + cancel
// wiring for #cut-release-modal. The form submit handler (tag/release POST or
// workflow dispatch) is still in app.js pending the follow-up split.
// suggestNextTag returns the same-prefix next patch version of a tag
// ("v1.2.3" -> "v1.2.4", "v1.2.3-rc.1" -> "v1.2.4", "1.2.3" -> "1.2.4"),
// dropping any pre-release suffix; "" when the tag is not a full semver tag.
function suggestNextTag(lastTag) {
  const tag = String(lastTag || "").trim();
  const m = tag.match(/^v?(\d+)\.(\d+)\.(\d+)(-.+)?$/);
  if (!m) return "";
  const prefix = tag.startsWith("v") ? "v" : "";
  return `${prefix}${m[1]}.${m[2]}.${Number(m[3]) + 1}`;
}

// resolveLatestTag reads the repo's latest tag from the last board payload,
// falling back to a one-shot GET /api/board when it is absent/stale.
async function resolveLatestTag(repo) {
  if (!repo) return "";
  const tags = lastBoardData && lastBoardData.latest_tags ? lastBoardData.latest_tags : {};
  const known = String(tags[repo] || "").trim();
  if (known) return known;
  try {
    const r = await fetch("/api/board");
    if (!r.ok) return "";
    const d = await r.json().catch(() => ({}));
    const t = d && d.latest_tags ? String(d.latest_tags[repo] || "").trim() : "";
    return t;
  } catch { return ""; }
}

// openCutReleaseModal opens the cut-release dialog for an audit READY verdict:
// read-only repo display (editable input fallback when the session meta has no
// repo), tag pre-filled with the next patch version, and optional advanced
// target_commitish. When the repo has a release workflow
// (.github/workflows/release.yml|yaml, detected via
// GET /api/board/workflow-dispatch-target), the modal switches into dispatch
// mode and submits via POST /api/board/workflow-dispatches; the "Create
// release + tag instead" escape hatch forces the tag path back.
// Otherwise (the default), submitting creates a lightweight git tag only via
// POST /api/board/tags — the tag push fires on: push: tags: workflows with no
// duplicate release drafts. With the Advanced "Also create GitHub Release"
// toggle checked, the modal additionally POSTs /api/board/releases with the
// same tag_name afterwards (tag first, so each failure is individually
// visible).
let cutReleaseRepo = "";
let cutReleaseWorkflow = null; // {workflow, path, name} when dispatch mode is available
let cutReleaseSeq = 0; // bumped per open so a late detection fetch cannot repaint a newer modal
// cutReleaseTagCreated tracks that the tag POST already succeeded for this
// modal session: if the follow-up release POST then fails (403/422), a retry
// must skip the tag step (GitHub would answer 422 "Reference already
// exists") and re-attempt only the release.
let cutReleaseTagCreated = false;
async function openCutReleaseModal(sessionId, fallbackRepo) {
  const seq = ++cutReleaseSeq;
  const modalSeq = ++modalOpenSeq;
  const meta = (sessionId && H.sessions.get(sessionId)) || (sessionId === H.currentId ? H.currentMeta : null);
  const repo = String((meta && meta.repo) || fallbackRepo || (sessionId === H.currentId && H.currentMeta && H.currentMeta.repo) || "").trim();
  cutReleaseRepo = repo;
  cutReleaseWorkflow = null;
  const display = $("#cr-repo-display");
  const inputWrap = $("#cr-repo-input-wrap");
  const input = $("#cr-repo");
  if (display) { display.textContent = repo; display.hidden = !repo; }
  if (inputWrap) inputWrap.hidden = !!repo;
  if (input && !repo) input.value = "";
  const tagInput = $("#cr-tag");
  const hint = $("#cr-tag-hint");
  if (tagInput) tagInput.value = "";
  if (hint) { hint.hidden = true; hint.textContent = ""; }
  const commitish = $("#cr-commitish");
  if (commitish) commitish.value = "";
  const workflowLine = $("#cr-workflow");
  if (workflowLine) { workflowLine.hidden = true; workflowLine.textContent = ""; }
  const refInput = $("#cr-ref");
  if (refInput) refInput.value = "main";
  const dryRun = $("#cr-dry-run");
  if (dryRun) dryRun.checked = false;
  const forceTag = $("#cr-force-tag");
  if (forceTag) forceTag.checked = false;
  const alsoRelease = $("#cr-also-release");
  if (alsoRelease) alsoRelease.checked = false;
  cutReleaseTagCreated = false;
  applyCutReleaseMode();
  const errBox = $("#cr-error");
  if (errBox) { errBox.hidden = true; errBox.textContent = ""; }
  const latest = await resolveLatestTag(repo);
  // Last click wins: if another modal opened while the tag fetch was in flight,
  // abort so this late-resolving fetch cannot paint a superseded modal (#317).
  if (modalSeq !== modalOpenSeq) return;
  const next = suggestNextTag(latest);
  if (tagInput) tagInput.value = next;
  if (hint && !next) {
    hint.hidden = false;
    hint.textContent = latest
      ? `latest tag ${latest} is not a full semver tag — enter one manually`
      : `no full-semver tag known for ${repo || "this repo"} — enter one manually`;
  }
  showOnlyModal("cut-release-modal");
  if (tagInput && tagInput.focus) tagInput.focus();
  if (repo) {
    // Detect the repo's release workflow; on failure or found:false the modal
    // stays in tag mode unchanged.
    try {
      const r = await fetch(`/api/board/workflow-dispatch-target?repo=${encodeURIComponent(repo)}`);
      if (r.ok && cutReleaseSeq === seq) {
        const d = await r.json().catch(() => ({}));
        if (d && d.found && d.workflow) {
          cutReleaseWorkflow = { workflow: String(d.workflow), path: String(d.path || ""), name: String(d.name || "") };
          applyCutReleaseMode();
        }
      }
    } catch { /* keep tag mode */ }
  }
}

// cutReleaseDispatchMode reports whether the modal is in dispatch mode: a
// release workflow was detected AND the "Create release + tag instead"
// escape hatch is unchecked.
function cutReleaseDispatchMode() {
  const forceTag = $("#cr-force-tag");
  return !!cutReleaseWorkflow && !(forceTag && forceTag.checked);
}

// applyCutReleaseMode toggles the cut-release modal between tag mode
// (POST /api/board/tags, plus an optional POST /api/board/releases via the
// "Also create GitHub Release" toggle) and dispatch mode
// (POST /api/board/workflow-dispatches with {ref, inputs: {version, dry_run}}).
function applyCutReleaseMode() {
  const dispatch = cutReleaseDispatchMode();
  const set = (sel, hidden) => { const e = $(sel); if (e) e.hidden = hidden; };
  const workflowLine = $("#cr-workflow");
  if (workflowLine) {
    workflowLine.hidden = !cutReleaseWorkflow;
    workflowLine.textContent = cutReleaseWorkflow ? `release workflow ${cutReleaseWorkflow.workflow}` : "";
  }
  set("#cr-ref-wrap", !dispatch);
  set("#cr-dry-run-wrap", !dispatch);
  set("#cr-commitish-wrap", dispatch);
  set("#cr-also-release-wrap", dispatch);
  set("#cr-force-tag-wrap", !cutReleaseWorkflow);
}
$("#cr-force-tag").addEventListener("change", applyCutReleaseMode);
$("#cr-cancel").onclick = () => {
  cutReleaseTagCreated = false;
  dismissModal();
};
