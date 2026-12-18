// fork.js — the #fork-modal surface (issue #609): forkTargetId, toolchain
// options, model-select fill, openForkModal, and the fork-modal submit
// handler. Classic script extracted verbatim from app.js; loaded AFTER
// app.js and shares its global scope, so app.js helpers ($, el, H,
// showOnlyModal, dismissModal, startBusy/stopBusy, notice, loadSessions,
// selectSession) resolve at call time.
"use strict";

// ---------------------------------------------------------------- fork modal

let forkTargetId = null;

const FORK_TOOLCHAIN_OPTIONS = [
  ["", "same as source (auto)"],
  ["agent", "agent (base)"],
  ["golang", "golang"],
  ["python", "python"],
  ["rust", "rust"],
  ["java21", "java21"],
  ["java17", "java17"],
];

function forkModelOptionValue(provider, model) {
  return `${provider || ""}|${model || ""}`;
}

function fillModelSelect(sel, srcProvider, srcModel) {
  sel.textContent = "";
  const wanted = forkModelOptionValue(srcProvider, srcModel);
  let found = false;
  for (const m of H.models) {
    const opt = el("option", "", `${m.name || m.id} (${m.provider}/${m.id})`);
    opt.value = forkModelOptionValue(m.provider, m.id);
    if (opt.value === wanted) { opt.selected = true; found = true; }
    sel.append(opt);
  }
  if (!found) {
    // Source model is not in the catalog (e.g. archived ARC session): surface
    // it as an extra option so the fork can re-create the source's model.
    const opt = el("option", "", `${srcModel}${srcProvider ? ` (${srcProvider})` : ""}`);
    opt.value = wanted;
    opt.selected = true;
    sel.append(opt);
  }
}

function openForkModal(meta) {
  forkTargetId = meta.session_id;
  $("#fm-name").value = meta.session_name ? meta.session_name + " (fork)" : "";

  // Toolchain: pre-select the source's value. Standard values are covered by
  // the static options; anything else (e.g. ARC-versioned "go-1.26") gets a
  // dynamic option, and an empty source falls back to "same as source".
  const tcSel = $("#fm-toolchain");
  const tcVal = (meta.toolchain || "").trim();
  tcSel.textContent = "";
  for (const [value, label] of FORK_TOOLCHAIN_OPTIONS) {
    const opt = el("option", "", label);
    opt.value = value;
    tcSel.append(opt);
  }
  if (tcVal && !FORK_TOOLCHAIN_OPTIONS.some(([v]) => v === tcVal)) {
    const opt = el("option", "", tcVal);
    opt.value = tcVal;
    tcSel.append(opt);
  }
  tcSel.value = tcVal;

  // Size: pre-select the source's value; empty means "auto (same as source)".
  $("#fm-size").value = meta.size || "";

  // Model: pre-select the source's model from its model_config. When the
  // source didn't record one, fall back to the catalog default.
  const srcProvider = (meta.model_config?.provider || "").trim();
  const srcModel = (meta.model_config?.modelId || "").trim();
  const defaultModel = H.models.find((m) => m.id === H.defaultModel);
  if (srcModel) {
    fillModelSelect($("#fm-model"), srcProvider, srcModel);
  } else if (defaultModel) {
    fillModelSelect($("#fm-model"), defaultModel.provider, defaultModel.id);
  } else {
    const sel = $("#fm-model");
    sel.textContent = "";
    const opt = el("option", "", "(none)");
    opt.value = "";
    sel.append(opt);
  }

  // The fork carries the source's rescued WIP patch into the new sandbox;
  // tell the user when one exists.
  $("#fm-wip-note").hidden = !meta.has_wip_patch;

  modalOpenSeq++;
  showOnlyModal("fork-modal");
  $("#fm-name").focus();
}

$("#fm-cancel").onclick = dismissModal;

$("#fork-modal").addEventListener("submit", async (e) => {
  e.preventDefault();
  const id = forkTargetId;
  const payload = {
    name: $("#fm-name").value.trim(),
    toolchain: $("#fm-toolchain").value,
    size: $("#fm-size").value,
    provider: "",
    model: "",
  };
  const mv = $("#fm-model").value;
  if (mv) {
    const [provider, model] = mv.split("|");
    payload.provider = provider || "";
    payload.model = model || "";
  }
  $("#modal-backdrop").hidden = true;
  $("#fork-modal").hidden = true;
  if (!id) return;
  startBusy("Forking session & provisioning sandbox pod…");
  try {
    const r = await fetch(`/api/sessions/${encodeURIComponent(id)}/fork`, {
      method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload),
    });
    if (!r.ok) {
      const j = await r.json().catch(() => ({}));
      notice("error", "fork failed: " + (j.error || r.statusText));
      return;
    }
    const created = await r.json();
    await loadSessions();
    await selectSession(created.session_id, true);
  } finally {
    stopBusy();
  }
});
