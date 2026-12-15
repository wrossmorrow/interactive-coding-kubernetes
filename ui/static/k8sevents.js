// k8s-events — live Kubernetes pod-event surface (issue #427): the #tb-events
// chip + #k8s-events-modal and the inline feed in the provisioning banner.
// One-shot boot check + open-only polling: the ~3s interval runs ONLY while
// the modal or a 'starting' banner is open (a leaked interval hangs `node --test`).
"use strict";

if (typeof MODAL_PANEL_IDS !== "undefined" && !MODAL_PANEL_IDS.includes("k8s-events-modal")) {
  MODAL_PANEL_IDS.push("k8s-events-modal");
}

// Overridable via window.K8S_EVENTS_POLL_MS for the test suite; browsers never set it.
const K8S_EVENTS_POLL_MS = (typeof window !== "undefined" && window.K8S_EVENTS_POLL_MS > 0)
  ? window.K8S_EVENTS_POLL_MS
  : 3000;

// `checked` is set only after an authoritative response: an enabled:false
// answer latches the surface closed (LocalSpawner/dev installs never render
// the chip or banner feed); transient fetch errors leave `checked` false so
// the next surface open / banner arm retries (egress.js pattern).
const k8sEvents = { checked: false, enabled: false, namespaces: [], warnCount: 0 };
let k8sEventsBootInFlight = null;
let k8sEventsTimer = 0;
let k8sEventsSeq = 0;

// Pod-scoped event timeline rendered inline in the provisioning banner.
const k8sEventsProvision = { podName: "", events: [], active: false };

// Object scope (issue #498): when the flow deployment drawer opens this
// modal via its quick-filter link, queries narrow to that workload and the
// namespace dropdown preselects its namespace. The backend object filter is
// family-aware (exact name plus "<name>-<suffix>" Pods/ReplicaSets), so the
// scoped view covers rollout-failure events, not just events recorded on the
// Deployment object. Every plain open (chip click, headline click) passes no
// scope and clears it.
let k8sEventsObjectScope = "";

// k8sEventsPodName mirrors pkg/k8s.PodName(sessionID) (egress.js pattern).
function k8sEventsPodName(sessionId) {
  let s = String(sessionId || "").toLowerCase().replace(/[^a-z0-9-]/g, "").replace(/^-+|-+$/g, "");
  if (s.length > 48) s = s.slice(0, 48);
  if (!s) s = "session";
  return "pi-sess-" + s;
}

async function k8sEventsGet(params) {
  const parts = [];
  for (const [k, v] of Object.entries(params || {})) {
    if (v === undefined || v === null || v === "") continue;
    parts.push(encodeURIComponent(k) + "=" + encodeURIComponent(v));
  }
  const r = await fetch("/api/k8s-events" + (parts.length ? "?" + parts.join("&") : ""), { headers: { Accept: "application/json" } });
  if (!r.ok) throw new Error(`HTTP ${r.status}`);
  return r.json();
}

function k8sEventsPaintChip() {
  const btn = $("#tb-events");
  if (!btn) return;
  if (!k8sEvents.enabled) {
    btn.hidden = true;
    btn.classList.remove("has-warnings");
    return;
  }
  btn.hidden = false;
  btn.textContent = k8sEvents.warnCount > 0 ? `events (${k8sEvents.warnCount})` : "events";
  btn.classList.toggle("has-warnings", k8sEvents.warnCount > 0);
  btn.title = k8sEvents.warnCount > 0 ? `${k8sEvents.warnCount} Kubernetes warning event(s)` : "Kubernetes events (no warnings)";
}

// One-shot boot probe (the #tb-egress pattern): GET ?type=Warning learns
// `enabled`, fills the modal's namespace dropdown, paints the #tb-events count.
async function k8sEventsBootCheck() {
  let data;
  try {
    data = await k8sEventsGet({ type: "Warning" });
  } catch {
    k8sEventsBootInFlight = null; // transient: do not latch disabled
    return false;
  }
  k8sEventsBootInFlight = null;
  k8sEvents.checked = true;
  if (!data || data.enabled !== true) {
    k8sEvents.enabled = false;
    k8sEventsPaintChip();
    return false;
  }
  k8sEvents.enabled = true;
  k8sEvents.namespaces = Array.isArray(data.namespaces) ? data.namespaces.slice() : [];
  k8sEvents.warnCount = Array.isArray(data.events) ? data.events.length : 0;
  k8sEventsPaintChip();
  k8sEventsPopulateNamespaces();
  return true;
}

// Retries a never-confirmed boot check; never re-probes an enabled:false latch.
function k8sEventsEnsureEnabled() {
  if (k8sEvents.enabled) return Promise.resolve(true);
  if (k8sEvents.checked) return Promise.resolve(false);
  if (!k8sEventsBootInFlight) k8sEventsBootInFlight = k8sEventsBootCheck();
  return k8sEventsBootInFlight;
}

function k8sEventsPopulateNamespaces() {
  const sel = $("#ke-namespace");
  if (!sel) return;
  const prev = sel.value;
  sel.replaceChildren();
  const all = el("option");
  all.textContent = "All namespaces";
  all.value = "";
  sel.append(all);
  for (const ns of k8sEvents.namespaces) {
    const opt = el("option");
    opt.textContent = ns;
    opt.value = ns;
    sel.append(opt);
  }
  sel.value = k8sEvents.namespaces.includes(prev) ? prev : "";
}

// One compact event row (time, type, reason, object, message, count) —
// textContent throughout, no HTML interpolation; Warning rows emphasized.
// headlineOnly trims it to time/type/reason/×count for the banner headline
// (no object, no message caption) — the modal keeps the full detail line.
function k8sEventsRow(ev, { headlineOnly = false } = {}) {
  const row = el("div", "k8s-event" + (ev.type === "Warning" ? " k8s-event-warning" : ""));
  // Keep the UTC clock part of an RFC3339 timestamp for compact rows.
  const tmatch = /T(\d{2}:\d{2}:\d{2})/.exec(String(ev.time || ""));
  row.append(el("span", "k8s-event-time", tmatch ? tmatch[1] : String(ev.time || "")));
  row.append(el("span", "badge k8s-event-type", ev.type === "Warning" ? "warning" : "normal"));
  if (ev.reason) row.append(el("span", "k8s-event-reason", ev.reason));
  if (!headlineOnly) {
    const obj = [ev.namespace, ev.objectName].filter(Boolean).join("/");
    if (obj) row.append(el("span", "k8s-event-object", obj));
  }
  if (ev.count > 1) row.append(el("span", "k8s-event-count", "×" + ev.count));
  if (!headlineOnly && ev.message) row.append(el("span", "k8s-event-message", oneLine(ev.message, 160)));
  return row;
}

// Namespace "" = "All" (omitted); warnings-only (default on) = type=Warning.
// The issue #498 object scope (deployment drawer quick filter) rides as an
// extra object= param when set.
function k8sEventsModalParams() {
  const params = {};
  const warn = $("#ke-warn-only");
  if (!warn || warn.checked !== false) params.type = "Warning";
  const sel = $("#ke-namespace");
  if (sel && sel.value) params.namespace = sel.value;
  if (k8sEventsObjectScope) params.object = k8sEventsObjectScope;
  return params;
}

async function k8sEventsRefreshModal({ quiet = false } = {}) {
  const body = $("#k8s-events-body");
  if (!body) return;
  const seq = ++k8sEventsSeq;
  const params = k8sEventsModalParams();
  // Explicit open / filter changes paint a loading placeholder; 3s background
  // poll ticks refresh in-place so the modal never flashes "loading…".
  if (!quiet) {
    body.replaceChildren();
    body.append(el("div", "dim", "loading…"));
  }
  try {
    const data = await k8sEventsGet(params);
    if (seq !== k8sEventsSeq || !k8sEventsModalIsOpen()) return;
    if (!data || data.enabled !== true) {
      k8sEvents.checked = true;
      k8sEvents.enabled = false;
      k8sEventsPaintChip();
      body.replaceChildren();
      body.append(el("div", "dim", "Kubernetes events are not enabled on this hub (LocalSpawner)."));
      return;
    }
    k8sEvents.namespaces = Array.isArray(data.namespaces) ? data.namespaces.slice() : k8sEvents.namespaces;
    const events = Array.isArray(data.events) ? data.events : [];
    // The chip badge tracks the all-namespaces Warning count; only refresh it
    // for the unfiltered warnings-only query so a scoped filter never skews it.
    if (params.type === "Warning" && !params.namespace) {
      k8sEvents.warnCount = events.length;
      k8sEventsPaintChip();
    }
    const prevScrollTop = quiet ? body.scrollTop : 0;
    body.replaceChildren();
    if (!events.length) {
      body.append(el("div", "dim", "no matching events"));
      return;
    }
    for (const ev of events) body.append(k8sEventsRow(ev));
    if (quiet) body.scrollTop = prevScrollTop;
  } catch {
    if (seq !== k8sEventsSeq) return;
    // Preserve already-rendered rows (or "no matching events") across transient
    // poll errors; only replace empty state or a superseded "loading…" stub.
    const first = body.children && body.children[0];
    if (quiet && first && first.textContent !== "loading…") return;
    body.replaceChildren();
    body.append(el("div", "k8s-events-error", "failed to load Kubernetes events"));
  }
}

const k8sEventsModalIsOpen = () => { const m = $("#k8s-events-modal"); return Boolean(m) && m.hidden === false; };

// Single owner of the poll interval: runs ONLY while a surface is active.
function k8sEventsSyncTimers() {
  const want = k8sEvents.enabled && (k8sEventsModalIsOpen() || k8sEventsProvision.active);
  if (want && !k8sEventsTimer) {
    k8sEventsTimer = setInterval(k8sEventsPollTick, K8S_EVENTS_POLL_MS);
    if (k8sEventsTimer && typeof k8sEventsTimer.unref === "function") k8sEventsTimer.unref();
  } else if (!want && k8sEventsTimer) {
    clearInterval(k8sEventsTimer);
    k8sEventsTimer = 0;
  }
}

function k8sEventsPollTick() {
  if (k8sEventsModalIsOpen()) void k8sEventsRefreshModal({ quiet: true });
  if (k8sEventsProvision.active) void k8sEventsRefreshProvisionFeed();
  k8sEventsSyncTimers(); // re-derive: the state may have moved on since the last sync
}

// Apply a drawer-scoped namespace selection to the <select>. The quick-filter
// link (issue #498) may scope a namespace that is not in the
// k8s-event-namespaces dropdown (independent hub flags). A real <select>
// refuses a non-matching value assignment, so inject a temporary option
// first — otherwise the query silently loses the namespace.
function k8sEventsApplyNamespaceScope(scope) {
  const sel = $("#ke-namespace");
  if (!sel) return;
  const ns = scope && scope.namespace ? String(scope.namespace) : "";
  if (ns) {
    let found = false;
    for (const o of sel.children) if (o && o.value === ns) { found = true; break; }
    if (!found) {
      const opt = el("option");
      opt.textContent = ns;
      opt.value = ns;
      sel.append(opt);
    }
    sel.value = ns;
  } else {
    // Plain open (no scope): reset to "All namespaces" so a previous
    // drawer-scoped selection doesn't linger.
    sel.value = "";
  }
}

function openK8sEventsModal(scope) {
  k8sEventsObjectScope = String((scope && scope.object) || "");
  showOnlyModal("k8s-events-modal");
  k8sEventsPopulateNamespaces();
  k8sEventsApplyNamespaceScope(scope);
  void k8sEventsEnsureEnabled().then((on) => {
    if (!k8sEventsModalIsOpen()) return;
    if (!on) {
      const body = $("#k8s-events-body");
      if (body) { body.replaceChildren(); body.append(el("div", "dim", "Kubernetes events are not enabled on this hub.")); }
      return;
    }
    // If the boot probe was still in flight at open time, its completion
    // re-populated the <select> (replaceChildren), which wipes the scoped
    // injection above; re-apply the scope before the first refresh so the
    // query stays scoped to the drawer's namespace instead of silently
    // broadening to all namespaces.
    k8sEventsApplyNamespaceScope(scope);
    void k8sEventsRefreshModal();
    k8sEventsSyncTimers();
  });
}

// Last Warning/status reason for the banner slow message, or "" (no events yet).
function k8sEventsProvisionReason() {
  const evs = k8sEventsProvision.events;
  for (let i = evs.length - 1; i >= 0; i--) {
    const ev = evs[i];
    if (!ev || !ev.reason) continue;
    return oneLine(ev.message ? `${ev.reason}: ${ev.message}` : String(ev.reason), 140);
  }
  return "";
}

// Pod-scoped timeline (?object=pi-sess-…, no namespace param: the backend
// matches across all configured namespaces) rendered in the banner.
async function k8sEventsRefreshProvisionFeed() {
  const st = k8sEventsProvision;
  if (!st.active || !st.podName) return;
  const podName = st.podName;
  try {
    const data = await k8sEventsGet({ object: podName });
    if (!k8sEventsProvision.active || k8sEventsProvision.podName !== podName) return; // stale
    if (!data || data.enabled !== true) {
      k8sEvents.checked = true;
      k8sEvents.enabled = false;
      k8sEventsPaintChip();
      k8sEventsProvision.active = false;
      k8sEventsSyncTimers();
      return;
    }
    k8sEventsProvision.events = Array.isArray(data.events) ? data.events : [];
    const box = $("#provision-events");
    if (!box) return;
    box.replaceChildren();
    // Only the latest event (payload is ascending by time) as a headline that
    // opens the detailed modal on click — the banner is not a log surface.
    const latest = k8sEventsProvision.events[k8sEventsProvision.events.length - 1];
    if (latest) {
      const row = k8sEventsRow(latest, { headlineOnly: true });
      row.classList.add("k8s-event-headline");
      row.title = "Open the Kubernetes events modal";
      row.onclick = () => openK8sEventsModal();
      row.append(el("span", "k8s-event-all", "view all…"));
      box.append(row);
    }
    box.hidden = !latest;
  } catch {
    // Transient failure: keep the last rendered timeline; the next tick retries.
  }
}

// Arms the inline banner feed for a 'starting' session; no-op when disabled.
function k8sEventsArmProvisionFeed(sessionId) {
  k8sEventsProvision.podName = k8sEventsPodName(sessionId);
  k8sEventsProvision.events = [];
  k8sEventsProvision.active = true;
  const box = $("#provision-events");
  if (box) {
    box.replaceChildren();
    box.hidden = true;
  }
  void k8sEventsEnsureEnabled().then((on) => {
    if (!on || !k8sEventsProvision.active) return;
    void k8sEventsRefreshProvisionFeed();
    k8sEventsSyncTimers();
  });
}

// Full teardown (banner hidden / view left): clears timer and rendered rows.
function k8sEventsStopProvisionFeed() {
  k8sEventsProvision.active = false;
  k8sEventsProvision.podName = "";
  k8sEventsProvision.events = [];
  const box = $("#provision-events");
  if (box) {
    box.replaceChildren();
    box.hidden = true;
  }
  k8sEventsSyncTimers();
}

// Failed-provisioning teardown: stop polling but KEEP the last Warning
// event(s) rendered so the failure cause stays legible without kubectl.
function k8sEventsRetainProvisionFeed() {
  k8sEventsProvision.active = false;
  k8sEventsSyncTimers();
}

// Wrap dismissModal (close button, Escape, backdrop all route through it) so
// the poll interval is re-derived the moment the modal closes.
if (typeof dismissModal === "function") {
  const k8sEventsBaseDismissModal = dismissModal;
  dismissModal = function k8sEventsDismissModal() {
    k8sEventsBaseDismissModal();
    k8sEventsSyncTimers();
  };
}

const k8sEventsHeaderBtn = $("#tb-events");
if (k8sEventsHeaderBtn) k8sEventsHeaderBtn.onclick = () => openK8sEventsModal();
const k8sEventsCloseBtn = $("#k8s-events-modal-close");
if (k8sEventsCloseBtn) k8sEventsCloseBtn.onclick = () => dismissModal();
const k8sEventsNsSelect = $("#ke-namespace");
if (k8sEventsNsSelect) k8sEventsNsSelect.addEventListener("change", () => void k8sEventsRefreshModal());
const k8sEventsWarnToggle = $("#ke-warn-only");
if (k8sEventsWarnToggle) k8sEventsWarnToggle.addEventListener("change", () => void k8sEventsRefreshModal());

// One-shot boot check; polling starts only when a surface opens.
void k8sEventsBootCheck();