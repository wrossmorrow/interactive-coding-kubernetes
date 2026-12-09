// egress-panel — EgressGrant escalation surface (issue #363).
//
// Lists pending egress.agentrunner.dev/v1alpha1 EgressGrant escalations via
// the hub (/api/egress-grants) with one-click Approve/Deny actions. Approval
// is attributed by the hub's existing proxy-headers auth: the resolved user
// becomes spec.approvedBy on the grant CR. The hub is not the grant writer —
// this panel only reads and transitions pending grants; it never creates or
// extends them. Zero-build: relies on app.js helpers ($, el, showOnlyModal,
// dismissModal, toast, MODAL_PANEL_IDS).
"use strict";

// Join app.js's modal-exclusivity registry so showOnlyModal/dismissModal
// manage this panel like the other backdrop panels.
if (typeof MODAL_PANEL_IDS !== "undefined" && !MODAL_PANEL_IDS.includes("egress-modal")) {
  MODAL_PANEL_IDS.push("egress-modal");
}

const egressGrantRef = (g) => `${g.namespace}/${g.name}`;

// Shared read-side summary for #tb-egress and sidebar card correlation (issue #367).
const egressSummary = {
  checked: false,
  enabled: false,
  pendingCount: 0,
  pendingByPodSuffix: new Map(),
};
let egressSummaryInFlight = null;
let egressSummaryTimer = 0;
let egressApplySeq = 0;

// sanitizeSessionPodSuffix mirrors pkg/k8s/render.go:PodName so grant reason
// correlation matches the pod name created for a session ID.
function sanitizeSessionPodSuffix(sessionId) {
  let s = String(sessionId || "").toLowerCase().replace(/[^a-z0-9-]/g, "").replace(/^-+|-+$/g, "");
  if (s.length > 48) s = s.slice(0, 48);
  return s;
}

// extractPodSuffixFromGrant searches reason, requestedBy, then source for
// a sandbox pod name `pi-sess-<sanitized-id>`.
function extractPodSuffixFromGrant(g) {
  if (!g) return "";
  for (const field of [g.reason, g.requestedBy, g.source]) {
    const m = /pi-sess-([a-z0-9][a-z0-9-]*)/i.exec(String(field || ""));
    if (m) {
      let suffix = m[1].toLowerCase().replace(/-+$/g, "");
      if (suffix.length > 48) suffix = suffix.slice(0, 48);
      if (suffix) return suffix;
    }
  }
  return "";
}

// pendingEgressGrantRefForSession returns "<namespace>/<name>" if a fetched
// pending EgressGrant correlates to sessionId via its pod name.
function pendingEgressGrantRefForSession(sessionId) {
  const suffix = sanitizeSessionPodSuffix(sessionId);
  if (!suffix) return "";
  return egressSummary.pendingByPodSuffix.get(suffix) || "";
}

function paintEgressHeader() {
  const btn = $("#tb-egress");
  if (!btn) return;
  if (!egressSummary.enabled) {
    btn.hidden = true;
    btn.classList.remove("has-pending");
    return;
  }
  btn.hidden = false;
  btn.textContent = egressSummary.pendingCount > 0 ? `egress (${egressSummary.pendingCount})` : "egress";
  btn.classList.toggle("has-pending", egressSummary.pendingCount > 0);
  btn.title = egressSummary.pendingCount > 0
    ? `${egressSummary.pendingCount} pending egress grant escalation(s)`
    : "Egress grant escalations (none pending)";
}

function applyEgressGrantsState(data) {
  egressApplySeq++;
  clearTimeout(egressSummaryTimer);
  egressSummaryTimer = 0;
  egressSummary.checked = true;
  egressSummary.enabled = Boolean(data && data.enabled);
  const bySuffix = new Map();
  let pendingCount = 0;
  if (egressSummary.enabled && data && Array.isArray(data.grants)) {
    for (const g of data.grants) {
      if (!g || (g.state || "pending") !== "pending") continue;
      pendingCount++;
      const suffix = extractPodSuffixFromGrant(g);
      if (suffix && !bySuffix.has(suffix)) {
        bySuffix.set(suffix, egressGrantRef(g));
      }
    }
  }
  egressSummary.pendingCount = pendingCount;
  egressSummary.pendingByPodSuffix = bySuffix;
  paintEgressHeader();
  if (typeof paintSidebar === "function") paintSidebar();
}

// refreshEgressSummary refreshes the header count and sidebar correlation in
// the background without surfacing fetch failures as toasts.
async function refreshEgressSummary() {
  clearTimeout(egressSummaryTimer);
  egressSummaryTimer = 0;
  if (egressSummaryInFlight) return egressSummaryInFlight;
  egressSummaryInFlight = (async () => {
    const seq = egressApplySeq;
    try {
      const data = await loadEgressGrants();
      if (seq !== egressApplySeq) return;
      applyEgressGrantsState(data);
    } catch {
      if (seq !== egressApplySeq) return;
      // Transient failure: preserve last-known state and leave `checked` false
      // so subsequent SSE events retry instead of latching #tb-egress hidden
      // for the page lifetime.
      egressSummary.checked = false;
      paintEgressHeader();
    } finally {
      egressSummaryInFlight = null;
    }
  })();
  return egressSummaryInFlight;
}

function scheduleEgressSummaryRefresh() {
  if (egressSummary.checked && !egressSummary.enabled) return;
  clearTimeout(egressSummaryTimer);
  const delay = (typeof window !== "undefined" && window.REFRESH_DEBOUNCE_MS > 0)
    ? window.REFRESH_DEBOUNCE_MS
    : 3000;
  egressSummaryTimer = setTimeout(() => {
    egressSummaryTimer = 0;
    void refreshEgressSummary();
  }, delay);
}

// loadEgressGrants fetches the current grant list (live from the API; the
// panel refreshes on open and after every decision).
async function loadEgressGrants() {
  const r = await fetch("/api/egress-grants", { headers: { Accept: "application/json" } });
  if (!r.ok) throw new Error(`HTTP ${r.status}`);
  return r.json();
}

// decideEgressGrant posts one approve/deny decision for a grant, then
// repaints the panel from the refreshed list. On failure the button is
// re-enabled and the error is surfaced.
async function decideEgressGrant(g, decision, btn) {
  const prev = btn.textContent;
  btn.disabled = true;
  btn.textContent = decision === "approve" ? "Approving…" : "Denying…";
  try {
    const r = await fetch(`/api/egress-grants/${g.namespace}/${g.name}/${decision}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}",
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok || !data.success) throw new Error(data.error || `HTTP ${r.status}`);
    toast(`egress grant ${egressGrantRef(g)} ${decision === "approve" ? "approved" : "denied"}`, "info");
    await refreshEgressPanel(null);
  } catch (err) {
    toast(`egress grant ${decision} failed: ${err.message}`, "error");
    btn.disabled = false;
    btn.textContent = prev;
  }
}

// renderEgressGrantRow builds one grant row: host(s), requester (the sandbox
// identity that recorded the escalation), reason, expiry, scope, and the
// Approve/Deny buttons for pending grants.
function renderEgressGrantRow(g) {
  const row = el("div", "egress-grant");
  const head = el("div", "egress-grant-head");
  head.append(el("span", "egress-grant-ref", egressGrantRef(g)));
  head.append(el("span", "badge egress-grant-state " + g.state, g.state || "pending"));
  row.append(head);

  const field = (label, value) => {
    if (!value) return;
    const div = el("div", "egress-grant-row");
    div.append(el("span", "egress-grant-label", label + " "), el("span", "egress-grant-value", String(value)));
    row.append(div);
  };
  const hosts = [...(g.hosts || []), ...(g.adminOnlyHosts || [])];
  field("hosts:", hosts.join(", "));
  field("requester:", g.requestedBy);
  field("reason:", g.reason);
  const expiry = g.expiresAt ? `${g.expiresAt} (ttl ${g.ttl || "?"})` : (g.ttl ? `ttl ${g.ttl}` : "");
  field("expires:", expiry);
  if (g.scopeServiceAccount) field("scope:", g.scopeServiceAccount);
  if (g.approvedBy) field("approved by:", g.approvedBy);

  if ((g.state || "pending") === "pending") {
    const actions = el("div", "egress-grant-actions");
    const approve = el("button", "btn primary egress-grant-approve", "Approve");
    approve.type = "button";
    approve.onclick = () => decideEgressGrant(g, "approve", approve);
    const deny = el("button", "btn egress-grant-deny", "Deny");
    deny.type = "button";
    deny.onclick = () => decideEgressGrant(g, "deny", deny);
    actions.append(approve, deny);
    row.append(actions);
  }
  return row;
}

// refreshEgressPanel repaints #egress-modal-body from a fresh
// /api/egress-grants fetch. focusRef (namespace/name) filters the list to
// the single grant a session card cross-links to; empty shows everything.
async function refreshEgressPanel(focusRef) {
  const body = $("#egress-modal-body");
  if (!body) return;
  body.replaceChildren();
  body.append(el("div", "dim", "loading…"));
  const seq = egressApplySeq;
  try {
    const data = await loadEgressGrants();
    if (seq === egressApplySeq) applyEgressGrantsState(data);
    body.replaceChildren();
    if (!data.enabled) {
      body.append(el("div", "dim", "Egress escalations are not enabled on this hub (no envoy egress stack wired)."));
      return;
    }
    // Partial-failure indicator (issue #369): the hub answers 200 with the
    // grants it could list plus per-namespace errors for the ones it could
    // not, so a failing namespace never hides the healthy ones.
    const nsErrs = data.namespaceErrors || [];
    if (nsErrs.length) {
      body.append(el("div", "egress-grant-error", `some namespaces could not be listed: ${nsErrs.join("; ")}`));
    }
    let grants = data.grants || [];
    if (focusRef) grants = grants.filter((g) => egressGrantRef(g) === focusRef);
    if (!grants.length) {
      body.append(el("div", "dim", focusRef ? `no egress grant ${focusRef}` : "no egress grants"));
      return;
    }
    // Pending first, then newest.
    grants = grants.slice().sort((a, b) => {
      const pa = (a.state || "pending") === "pending" ? 0 : 1;
      const pb = (b.state || "pending") === "pending" ? 0 : 1;
      if (pa !== pb) return pa - pb;
      return String(a.createdAt || "").localeCompare(String(b.createdAt || ""));
    });
    for (const g of grants) body.append(renderEgressGrantRow(g));
  } catch (err) {
    body.replaceChildren();
    body.append(el("div", "egress-grant-error", `failed to load egress grants: ${err.message}`));
  }
}

// openEgressPanel shows the Egress requests panel and refreshes it. focusRef
// (optional "namespace/name") scopes the panel to one cross-linked grant.
function openEgressPanel(focusRef) {
  showOnlyModal("egress-modal");
  refreshEgressPanel(focusRef || null);
}

const egressHeaderBtn = $("#tb-egress");
if (egressHeaderBtn) egressHeaderBtn.onclick = () => openEgressPanel();

const egressCloseBtn = $("#egress-modal-close");
if (egressCloseBtn) egressCloseBtn.onclick = () => dismissModal();