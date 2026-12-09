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
  try {
    const data = await loadEgressGrants();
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

const egressCloseBtn = $("#egress-modal-close");
if (egressCloseBtn) egressCloseBtn.onclick = () => dismissModal();