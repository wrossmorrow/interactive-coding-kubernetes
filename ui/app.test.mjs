// Unit tests for the Escape keybinding, Stop button, and /abort slash command
// in the ui/static classic scripts (issues #12, #217).
//
// The UI is three classic scripts (app.js, board.js, metrics.js) loaded in
// order, sharing one global scope. They boot immediately, so each test runs
// them in a fresh node:vm context with a minimal fake DOM + fetch/EventSource
// stubs. The boot sequence and early paint are driven to completion before real
// user interactions (Escape keydown, Stop button click, /abort in the input)
// are simulated through the DOM stubs.

import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import vm from "node:vm";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const UI_SCRIPTS = ["app.js", "egress.js", "k8sevents.js", "board.js", "flow.js", "fork.js", "sessionactions.js", "newsession.js", "audit.js", "cutrelease.js", "settings.js", "metrics.js"];
const readUI = (f) => readFileSync(path.join(__dirname, "static", f), "utf8");

const baseMeta = {
  session_id: "sess_1",
  session_name: "test-session",
  running: true,
  status: "active",
  session_kind: "interactive",
  repo: "owner/repo",
  branch: "main",
  toolchain: "agent",
  pr_number: null,
  wake_policy: "evaluate-and-stage",
  updated_at: "2025-01-01T00:00:00Z",
};

class ClassList {
  constructor(el) { this.el = el; }
  _set() { return new Set((this.el.className || "").split(/\s+/).filter(Boolean)); }
  contains(c) { return this._set().has(c); }
  add(c) { const s = this._set(); s.add(c); this.el.className = [...s].join(" "); }
  remove(c) { const s = this._set(); s.delete(c); this.el.className = [...s].join(" "); }
  toggle(c, force) {
    const s = this._set();
    const on = force === undefined ? !s.has(c) : !!force;
    if (on) s.add(c); else s.delete(c);
    this.el.className = [...s].join(" ");
  }
}

// Minimal selector matcher for FakeElement.closest(): supports comma groups
// of simple type/class selectors ("button, a", ".bsess", "input.board-x").
function fakeElMatches(el, selector) {
  return String(selector).split(",").some((part) => {
    const m = /^([a-zA-Z][a-zA-Z0-9]*)?((?:\.[\w-]+)*)$/.exec(part.trim());
    if (!m) return false;
    if (m[1] && el.tagName !== m[1].toUpperCase()) return false;
    const classes = (m[2] || "").slice(1).split(".").filter(Boolean);
    return classes.every((c) => el.classList.contains(c));
  });
}

// Harness focus simulation (issue #357): the fake document tracks
// activeElement; FakeElement.focus() sets it so Card Detail repaint tests can
// assert focus restoration in node. Tests run sequentially, so one module-
// level pointer to the current fake document is enough.
let fakeActiveDocument = null;

class FakeElement {
  constructor(tag = "div") {
    this.tagName = tag.toUpperCase();
    this.children = [];
    this.listeners = new Map();
    this.style = {};
    this.attrs = {};
    this.className = "";
    this.value = "";
    this._text = "";
    this.hidden = false;
    this.disabled = false;
    this.type = "";
    this.title = "";
    this.id = "";
    this.scrollHeight = 0;
    this.scrollTop = 0;
    this.clientHeight = 0;
    this.offsetWidth = 0;
    this.offsetHeight = 0;
    this.classList = new ClassList(this);
    this.onclick = null;
    this.onchange = null;
    this.onsubmit = null;
  }
  get textContent() { return this._text; }
  set textContent(v) {
    this._text = typeof v === "string" ? v : String(v ?? "");
    // Clearing content detaches children (like the real DOM); mark them so
    // isConnected() on a stale card subtree reports false.
    for (const c of this.children) if (c instanceof FakeElement) c._detached = true;
    this.children = [];
  }
  // Fake-DOM equivalent of the real isConnected: an element is connected
  // unless its ancestor chain (via append() parent tracking) passes through
  // a cleared/detached element.
  get isConnected() {
    let n = this;
    while (n instanceof FakeElement) {
      if (n._detached) return false;
      if (!(n.parentNode instanceof FakeElement)) return true;
      n = n.parentNode;
    }
    return false;
  }
  get childElementCount() { return this.children.length; }
  // Real-DOM fidelity (issue #915 follow-up review): append() MOVES an
  // already-attached node (removes its previous copy) instead of pushing a
  // duplicate — mirroring the browser, where re-appending the same element
  // relocates it. This lets finalizeAssistant re-attach reuse faithfully and
  // prune regressions surface as real detachments.
  append(...nodes) {
    for (const n of nodes) {
      if (n == null) continue;
      if (n instanceof FakeElement) {
        if (n.parentNode instanceof FakeElement) {
          const old = n.parentNode.children.indexOf(n);
          if (old >= 0) n.parentNode.children.splice(old, 1);
        }
        n.parentNode = this; n._detached = false;
        this.children.push(n);
      } else {
        this.children.push({ text: String(n) });
      }
    }
  }
  // Real-DOM fidelity (issue #915): remove() detaches the element from its
  // parent so pruned transcript blocks actually leave the tree that
  // textTree/findChildrenByClass walk. Stale references report isConnected
  // === false, mirroring the browser.
  remove() {
    if (this.parentNode instanceof FakeElement) {
      const i = this.parentNode.children.indexOf(this);
      if (i >= 0) this.parentNode.children.splice(i, 1);
    }
    this.parentNode = null;
    this._detached = true;
  }
  replaceChildren(...nodes) {
    for (const c of this.children) if (c instanceof FakeElement) c._detached = true;
    this.children = [];
    this.append(...nodes);
  }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === "class") this.className = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  removeAttribute(k) { delete this.attrs[k]; if (k === "class") this.className = ""; }
  addEventListener(type, fn) {
    if (!this.listeners.has(type)) this.listeners.set(type, []);
    this.listeners.get(type).push(fn);
  }
  removeEventListener(type, fn) {
    const arr = this.listeners.get(type) || [];
    this.listeners.set(type, arr.filter((f) => f !== fn));
  }
  _fire(type, evt) { for (const fn of [...(this.listeners.get(type) || [])]) fn(evt); }
  click() {
    // Browsers never dispatch click on disabled controls; mirror that so
    // disabled-button tests exercise the same path as production.
    if (this.disabled) return;
    if (typeof this.onclick === "function") this.onclick({ target: this, currentTarget: this });
    // stopPropagation/preventDefault no-ops: app.js copy buttons call them
    // (issue #476); the fake DOM does not bubble, so both are inert here.
    this._fire("click", { target: this, currentTarget: this, stopPropagation() {}, preventDefault() {} });
  }
  focus() { if (fakeActiveDocument) fakeActiveDocument.activeElement = this; }
  getBoundingClientRect() { return { left: 0, top: 0, right: 0, bottom: 0, width: 0, height: 0 }; }
  // Walks self + ancestors (via append() parent tracking) so handlers can
  // guard inner-control clicks with e.target.closest("button, a, ...") (issue #280).
  closest(selector) {
    let n = this;
    while (n instanceof FakeElement) {
      if (fakeElMatches(n, selector)) return n;
      n = n.parentNode;
    }
    return null;
  }
  querySelector() { return null; }
  querySelectorAll() { return []; }
  set innerHTML(_v) {}
  get innerHTML() { return ""; }
}

function makeEnv({ metaOverride = {}, transcriptResponses = null, secondMeta = null, repoList = null, repoListStatus = 200, holdRepos = false, meResponse = undefined, adminUsersResponse = null, boardResponse = null, boardStatus = 200, boardFailMsg = null, boardPageResolver = null, storedView = null, hash = "", sessionsList = null, boardActionFail = null, boardActionFailMsg = "forbidden: github actions require proxy-headers auth", boardActionFailWhen = null, boardIssueWarning = null, metricsRecords = null, metricsStatus = 200, archivedMetricsSamples = null, archivedMetricsStatus = 200, holdMetrics = false, holdArchivedMetrics = false, thinkingLevels = null, cmdState = null, modelsResponse = null, refreshDebounceMs = 25,
  prDiffStatus = 200, prDiffBody = null, prActionFail = null, prActionFailMsg = "PR has merge conflicts", confirmAnswer = true,
  cancelStatus = 202, cancelErrorMsg = "github actions write scope missing", cancelLockMs = 5 * 60 * 1000, closedBoardResponse = null, cancelRefreshFail = false,
  workflowDispatchTarget = null, createStatus = null, provisionSlowMs = null, sessionStorage: sharedSessionStorage = null,
  egressGrants = null, egressDecisionFail = null, settingsActionFailMsg = null, costRatesResponse = null,
  k8sEventsResponse = null, k8sEventsPollMs = 50,
  plannerTasks = null, plannerTasksTransientFails = 0, resolveTasks = null, taskJobs = null, repoJobs = null, holdRepoJobs = false, taskSubmitFail = null, taskSubmitFailMsg = "task submission failed", taskEditFail = null, taskEditFailMsg = "task edit failed", taskSubmitBlockedBy = null, taskSubmitBlockedAlsoQueued = false, taskSubmitBlockedNew = false, taskSubmitBlockedLabelFailed = false, transcriptBodiesById = null } = {}) {
  const meta = { ...baseMeta, ...metaOverride };
  const second = secondMeta ? { ...baseMeta, ...secondMeta } : null;
  // When set, transcript fetches for the boot session wait on the gate
  // until releaseTranscripts() resolves it (used to hold an in-flight
  // refreshAutomatedTranscript response).
  let transcriptGate = null;
  // When set, the /api/repos fetch waits on the gate until releaseRepos()
  // resolves it (used to hold a slow cold-cache /api/repos fetch).
  let repoGate = null;
  // Mutable override for the /api/board status so tests can flip the board
  // endpoint to failing mid-test (e.g. a transient refresh failure after a
  // PR action succeeds — the card detail must keep a retry path).
  let boardStatusOverride = null;
  // When cancelStatus is 200 (finalized_stale) and closedBoardResponse is set,
  // the NEXT /api/board fetch after the cancel returns this payload: the hub
  // would report the session closed on the board too, so the app's repaint
  // after the stale-cancel refresh must show the closed card.
  let pendingClosedBoard = null;
  // When cancelRefreshFail is armed, the /api/sessions list fetch that
  // immediately follows a 200 (finalized_stale) cancel rejects once, simulating
  // the transient network failure that cancelAutomatedSession's 200 path must
  // survive without stranding the button on "Cancelling…" (review #295).
  // Armed by the 200 cancel response itself, so boot-time fetches succeed.
  let failNextSessionList = false;
  // When armed, the /api/sessions/{id}/cancel POST awaits its gate until
  // releaseCancel() resolves it (used to hold a cancel request in flight so a
  // board repaint can rebuild the card button — review #295 in-flight race).
  let cancelGate = null;
  // When armed, every transcript fetch waits on its own per-fetch gate
  // (appended to transcriptFetchGates, in issue order). releaseTranscriptFetch(i)
  // resolves gate i individually so tests can resolve concurrent fetches out of order.
  let transcriptFetchGates = null;
  // When armed, every /api/cmd get_messages (resyncActive's snapshot read)
  // awaits its gate until releaseResyncMessages() resolves it, so a test can
  // hold one resync in flight and fire a second overlapping one (issue #915
  // generation-guard test).
  let messagesGate = null;
  // When an id is armed here, the /api/sessions/{id} fetch awaits its gate
  // (used to resolve the restore / explicit-selection fetches out of order).
  // When armed, the /s/{id}/api/metrics fetch waits on the gate until
  // releaseMetrics() resolves it (used to hold an in-flight pollMetrics response).
  let metricsGate = null;
  if (holdMetrics) {
    let resolve;
    metricsGate = { promise: new Promise((r) => { resolve = r; }), resolve };
  }
  // When armed, the /api/sessions/{id}/metrics fetch waits on the gate until
  // releaseArchivedMetrics() resolves it (used to hold an in-flight archived
  // popover response).
  let archivedMetricsGate = null;
  if (holdArchivedMetrics) {
    let resolve;
    archivedMetricsGate = { promise: new Promise((r) => { resolve = r; }), resolve };
  }
  // When armed, the /api/board/issues POST waits on the gate until
  // releaseIssues() resolves it (used to mutate modal state while an issue
  // submit is in flight, issue #269 review).
  let issuesGate = null;
  // When armed, POST /api/sessions/{id}/tasks/submit awaits its gate until
  // releaseTaskSubmit() resolves it (used to mutate picker state while a
  // task-backed submit is in flight, issue #713 review).
  let taskSubmitGate = null;
  // When armed (holdRepoJobs option), GET /api/jobs awaits this gate until
  // releaseRepoJobs() resolves it — used to hold a repo-window hydration in
  // flight while a per-task jobs read settles (issue #804 review: the
  // repo-window subset must not clobber complete per-task rows).
  let repoJobsGate = null;
  if (holdRepoJobs) {
    let resolve;
    repoJobsGate = { promise: new Promise((r) => { resolve = r; }), resolve };
  }
  // Issue #734 review: transient-failure counter for the planner tasks read
  // — the first plannerTasksTransientFails GETs reject (network down) so
  // tests can exercise the retry/backoff path. plannerTaskGets counts every
  // tasks GET (including failures) for revalidation assertions.
  let plannerTaskGets = 0;
  // Issue #734 review: hold the planner tasks GETs until releasePlannerTasks()
  // resolves them, so tests can invalidate the task-summary cache while a
  // fetch is in flight (the batch-must-not-clobber race).
  let plannerTasksGate = null;
  // When armed, POST /api/sessions/{id}/settings awaits its gate until
  // releaseSettings() resolves it (issue #380 review: hold a Link Issue #
  // POST in flight across an SSE board repaint).
  let settingsGate = null;
  // When armed, POST /s/{id}/api/flush awaits its gate until releaseFlush()
  // resolves it (issue #317 modal-race regression test: hold the submit-issue
  // draft fetch in flight while a newer modal opens).
  let flushGate = null;
  // When armed, GET /api/board awaits its gate until releaseBoard() resolves
  // it (issue #317: hold resolveLatestTag's fetch in flight).
  let boardGate = null;
  // Per-page hold gate for boardPageResolver's {__hold} sentinel (issue #711
  // review): the fetch that received the sentinel awaits this gate until
  // releaseBoardPage() resolves, so a test can hold one page fetch in flight
  // while a filter change fires a newer loadBoard().
  let boardPageGate = null;
  const sessionGates = new Map();
  const calls = [];
  // Records every navigator.clipboard.writeText payload (issue #476 copy
  // button tests); exposed as env.clipboardWrites.
  const clipboardWrites = [];
  const elements = new Map();
  const eventSources = [];
  const transcriptBodies = transcriptResponses ? [...transcriptResponses] : null;
  // Optional per-session transcript pools (session_id -> bodies), used by
  // multi-session tests (e.g. the openCellKeys session-switch regression).
  const transcriptById = transcriptBodiesById ? { ...transcriptBodiesById } : null;

  const getEl = (sel) => {
    if (!elements.has(sel)) elements.set(sel, new FakeElement("div"));
    return elements.get(sel);
  };
  // Element ids whose static HTML starts them hidden.
  for (const sel of [
    "#working", "#spinner", "#modal-backdrop", "#menu", "#dialog",
    "#archive-banner", "#busy-banner", "#provision-banner", "#conn", "#jump", "#editor",
    "#sb-filter-meta", "#tb-badge", "#popup", "#tb-menu", "#tb-menu-dot",
    "#auth-user", "#auth-logout",
    "#board", "#flow-view", "#policy-modal", "#release-modal", "#cut-release-modal",
    "#cr-workflow", "#cr-ref-wrap", "#cr-dry-run-wrap", "#cr-force-tag-wrap",
    "#view-menu", "#egress-modal", "#tb-egress",
    "#tb-events", "#k8s-events-modal", "#provision-events", "#deploy-modal",
    "#drafts-panel", "#session-tabs", "#settings-view",
  ]) getEl(sel).hidden = true;

  const document = {
    querySelector: (sel) => getEl(sel),
    createElement: (tag) => new FakeElement(tag),
    createElementNS: (_ns, tag) => new FakeElement(tag),
    body: new FakeElement("body"),
    // documentElement backs the data-theme attribute set by #tb-theme (issue #324).
    documentElement: new FakeElement("html"),
    listeners: new Map(),
    addEventListener(type, fn) {
      if (!this.listeners.has(type)) this.listeners.set(type, []);
      this.listeners.get(type).push(fn);
    },
    removeEventListener(type, fn) {
      const arr = this.listeners.get(type) || [];
      this.listeners.set(type, arr.filter((f) => f !== fn));
    },
    _fire(type, evt) { for (const fn of [...(this.listeners.get(type) || [])]) fn(evt); },
  };
  // activeElement starts on <body>, like a real document before any focus
  // (issue #357 focus-restoration tests).
  document.activeElement = document.body;
  fakeActiveDocument = document;

  const fakeWindow = {
    marked: undefined,
    DOMPurify: undefined,
    innerHeight: 800,
    innerWidth: 1280,
    prompt: () => null,
    // Shrink app.js's board/metrics refresh debounce so the debounce tests
    // finish in ~25ms instead of the production 3000ms.
    REFRESH_DEBOUNCE_MS: refreshDebounceMs,
    // Shrink board.js's board_updated burst-coalescing debounce so the
    // coalescing test finishes in ~50ms instead of the production 300ms.
    BOARD_UPDATE_DEBOUNCE_MS: 50,
    // confirm() stub for the Squash & Merge dialog (issue #286); tests arm
    // confirmAnswer:false to exercise the cancel path.
    confirm: () => confirmAnswer,
    // Shrink app.js's "Cancelling…" cancel-lock timeout so the lock-release
    // test finishes in ~20ms instead of the production 5 minutes (issue #294 review).
    CANCEL_LOCK_TIMEOUT_MS: cancelLockMs,
    // Shrink k8sevents.js's events poll interval so the events-modal tests
    // finish in ~50ms per tick instead of the production 3s (issue #427).
    K8S_EVENTS_POLL_MS: k8sEventsPollMs,
    // Shrink app.js's provisioning slow-message threshold so the provisioning
    // banner test finishes fast instead of waiting the production 25s (issue #350).
    ...(provisionSlowMs != null ? { PROVISION_SLOW_MS: provisionSlowMs } : {}),
  };

  // fakeLocation with a recording hash setter (issue #756): every hash write
  // (selectSession's "s/<id>", setView's canonical view hash, board.js's
  // #task/ links) is appended to historyPushes so routing tests can assert
  // the history entries the app produces. locationHash is shared with the
  // history stub so replaceState can rewrite the fragment in place (issue
  // #757 filter→URL sync), recording each write in historyReplaces.
  const historyPushes = [];
  const historyReplaces = [];
  let locationHash = hash;
  const fakeLocation = {
    get hash() { return locationHash; },
    set hash(v) {
      const nv = String(v);
      // Browser fidelity: assigning a fragment identical to the current
      // one is a no-op — it creates no history entry (e.g. selectSession
      // re-writing the same "s/<id>" that Back/Forward just restored).
      const norm = (s) => (s.startsWith("#") ? s.slice(1) : s);
      if (norm(nv) !== norm(locationHash)) historyPushes.push(nv.startsWith("#") ? nv : `#${nv}`);
      locationHash = nv;
    },
  };
  // Minimal history stub (issue #756): pushState records the url hash the
  // same way the fakeLocation setter records assignments; replaceState
  // (issue #757) records the written fragment in historyReplaces AND updates
  // the location hash in place — no new history entry, no hashchange, exactly
  // like the browser.
  const historyStub = {
    entries: [],
    pushState(_state, _title, url) {
      const s = url == null ? "" : String(url);
      const i = s.indexOf("#");
      const entry = i >= 0 ? s.slice(i) : "";
      historyPushes.push(entry || "#");
      historyStub.entries.push(entry);
    },
    replaceState(_state, _title, url) {
      const s = url == null ? "" : String(url);
      historyStub.entries.push(s);
      historyReplaces.push(s);
      const i = s.indexOf("#");
      if (i >= 0) locationHash = s.slice(i);
    },
  };

  const ok = (data) => ({ ok: true, statusText: "OK", json: async () => data });
  const fetchImpl = async (url, opts = {}) => {
    const method = opts.method || "GET";
    const body = opts.body ? JSON.parse(opts.body) : null;
    calls.push({ url, method, body });
    if (url === `/s/${meta.session_id}/api/metrics`) {
      if (metricsGate) await metricsGate.promise;
      if (metricsStatus !== 200) return { ok: false, status: metricsStatus, statusText: "Not Found", json: async () => ({ success: false, error: "not found" }) };
      return ok({ records: metricsRecords || [] });
    }
    if (url === `/api/sessions/${meta.session_id}/metrics`) {
      if (archivedMetricsGate) await archivedMetricsGate.promise;
      if (archivedMetricsStatus !== 200) return { ok: false, status: archivedMetricsStatus, statusText: "Not Found", json: async () => ({ success: false, error: "not found" }) };
      return ok({ sessionId: meta.session_id, samples: archivedMetricsSamples || [] });
    }
    if (url === "/api/me") return ok(meResponse === undefined ? { authMode: "none" } : meResponse);
    // Issue #871: admin Users API (GET list by default; mutations are
    // stubbed per-test via env.context.fetch overrides).
    if (url === "/api/admin/users") return ok(adminUsersResponse || { success: true, users: [] });
    // Issue #363/#367: EgressGrant escalation surface (GET list + approve/deny).
    // Issue #427: live Kubernetes events surface (GET /api/k8s-events with
    // type/namespace/object filters). Default null → enabled:false (LocalSpawner).
    if (url.startsWith("/api/k8s-events")) {
      const payload = await (typeof k8sEventsResponse === "function" ? k8sEventsResponse(url) : k8sEventsResponse);
      if (payload && payload._failNet) throw new Error("network down");
      if (payload && payload._failStatus) {
        return { ok: false, status: payload._failStatus, statusText: "Bad Gateway", json: async () => ({ error: "events unavailable" }) };
      }
      return ok(payload === null ? { enabled: false, namespaces: [], events: [] } : payload);
    }
    if (url === "/api/egress-grants" && method === "GET") {
      const payload = await (typeof egressGrants === "function" ? egressGrants() : egressGrants);
      if (payload && payload._failStatus) {
        return { ok: false, status: payload._failStatus, statusText: "Bad Gateway", json: async () => ({ success: false, error: "egress grants failed" }) };
      }
      return ok(payload === null ? { enabled: false, grants: [] } : payload);
    }
    if (/^\/api\/egress-grants\/[^/]+\/[^/]+\/(approve|deny)$/.test(url) && method === "POST") {
      const parts = url.split("/");
      const decision = parts[parts.length - 1];
      if (egressDecisionFail) {
        return { ok: false, status: egressDecisionFail, statusText: "Forbidden", json: async () => ({ success: false, error: "egress grant actions require an authenticated identity" }) };
      }
      return ok({ success: true, grant: { namespace: parts[3], name: parts[4], state: decision === "approve" ? "approved" : "denied" } });
    }
    if (url === `/api/sessions/${meta.session_id}/settings` && method === "POST") {
        if (settingsGate) await settingsGate.promise;
        if (settingsActionFailMsg) return { ok: false, status: 403, statusText: "Forbidden", json: async () => ({ success: false, error: settingsActionFailMsg }) };
        return ok({ ...meta, ...(body || {}) });
    }
    if (/^\/api\/sessions\/[^/]+\/(archive|unarchive)$/.test(url) && method === "POST") {
      const id = url.split("/")[3];
      const verb = url.endsWith("/archive") ? "archive" : "unarchive";
      return ok({ session_id: id, archived: verb === "archive", archived_at: verb === "archive" ? "2025-01-02T00:00:00Z" : "" });
    }
    if (url === "/api/board/issues" || url === "/api/board/solve" || url === "/api/board/fix" || url === "/api/board/releases" || url === "/api/board/tags" || url === "/api/board/workflow-dispatches") {
      if (issuesGate) await issuesGate.promise;
      if (boardActionFail && (!boardActionFailWhen || boardActionFailWhen(url))) return { ok: false, status: boardActionFail, statusText: "Forbidden", json: async () => ({ success: false, error: boardActionFailMsg }) };
      if (url === "/api/board/workflow-dispatches") return ok({ success: true, repo: body ? body.repo : "", workflow: body ? body.workflow : "", ref: body ? body.ref : "" });
      if (url === "/api/board/tags") return ok({ success: true, tag_name: body ? body.tag_name : "", ref: `refs/tags/${(body && body.tag_name) || "v0.0.0"}` });
      if (url === "/api/board/releases") return ok({ success: true, tag_name: body ? body.tag_name : "", html_url: `https://github.com/${(body && body.repo) || "owner/repo"}/releases/tag/${(body && body.tag_name) || "v0.0.0"}` });
      if (url === "/api/board/issues" && boardIssueWarning) return ok({ success: true, issue_number: 42, html_url: "https://github.com/owner/repo/issues/42", queued_solve: true, queued_solve_warning: boardIssueWarning });
      return ok({ success: true, issue_number: 42, html_url: "https://github.com/owner/repo/issues/42", comment_url: "https://github.com/owner/repo/issues/42#issuecomment-1" });
    }
    if (url.startsWith("/api/board/workflow-dispatch-target")) {
      return ok(workflowDispatchTarget || { found: false });
    }
    if (url === `/s/${meta.session_id}/api/flush` && method === "POST") {
      if (flushGate) await flushGate.promise;
      return ok({ flushed: true });
    }
    if (url.split("?")[0] === "/api/board") {
      if (boardGate) await boardGate.promise;
      const status = boardStatusOverride != null ? boardStatusOverride : boardStatus;
      if (status !== 200) return { ok: false, status, statusText: "Unavailable", json: async () => ({ success: false, error: boardFailMsg || "board unavailable" }) };
      // Pagination-aware override (issue #711 tests): the resolver receives
      // the full URL (query included) and returns a page payload, a
      // {__fail: status} sentinel, or null to fall through to boardResponse.
      if (boardPageResolver) {
        const paged = boardPageResolver(url);
        if (paged != null) {
          if (paged.__fail) return { ok: false, status: paged.__fail, statusText: "Unavailable", json: async () => ({ success: false, error: "board unavailable" }) };
          if (paged.__hold) {
            if (!boardPageGate) {
              let resolve;
              const promise = new Promise((r) => { resolve = r; });
              boardPageGate = { promise, resolve };
            }
            await boardPageGate.promise;
            const { __hold, ...payload } = paged;
            return ok(payload);
          }
          return ok(paged);
        }
      }
      if (pendingClosedBoard) {
        const closed = pendingClosedBoard;
        pendingClosedBoard = null;
        return ok(closed);
      }
      return ok(boardResponse !== null ? boardResponse : { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [] });
    }
    if (url.startsWith("/api/board/pr-diff")) {
      if (prDiffStatus !== 200) return { ok: false, status: prDiffStatus, statusText: "Service Unavailable", json: async () => ({ success: false, error: "github app not configured" }) };
      return ok(prDiffBody !== null ? prDiffBody : { configured: true, files: [] });
    }
    if (url === "/api/board/pr/review" || url === "/api/board/pr/automerge" || url === "/api/board/pr/merge") {
      if (prActionFail) return { ok: false, status: prActionFail, statusText: "Bad Request", json: async () => ({ success: false, error: prActionFailMsg }) };
      return ok({ success: true });
    }
    if (url === "/api/models") return ok(modelsResponse || { models: [], defaultModel: "" });
    if (/^\/api\/sessions\/[^/]+\/cancel$/.test(url) && method === "POST") {
      if (cancelGate) await cancelGate.promise;
      if (cancelStatus === 200) {
        // Simulate the hub finalizing an already-ended run: the session
        // now reads back as closed, so the post-cancel refresh paints Fork.
        Object.assign(meta, { status: "closed", running: false });
        if (closedBoardResponse) pendingClosedBoard = closedBoardResponse;
        if (cancelRefreshFail) failNextSessionList = true;
        return ok({ status: "closed", finalized_stale: true });
      }
      if (cancelStatus >= 400) return { ok: false, status: cancelStatus, statusText: "Forbidden", json: async () => ({ error: cancelErrorMsg }) };
      return { ok: true, status: 202, statusText: "Accepted", json: async () => ({ status: "cancelling" }) };
    }
    if (url === "/api/repos") {
      if (repoGate) await repoGate.promise;
      if (repoListStatus !== 200) return { ok: false, status: repoListStatus, statusText: "Unavailable", json: async () => ({ configured: false, repos: [], error: "github app not configured" }) };
      return ok({ configured: true, repos: repoList || [] });
    }
    if (url === "/api/sessions" && method === "POST") {
      const created = { session_id: meta.session_id, session_name: body ? body.name : "", repo: body ? body.repo : "", kind: body ? body.kind : "interactive" };
      // Detached provisioning (issue #350): the create stub only reports a
      // status when the test arms one (e.g. "starting"); existing create tests
      // read only created.session_id and keep working unchanged.
      if (createStatus) created.status = createStatus;
      return ok(created);
    }
    if (url === "/api/sessions") {
      if (failNextSessionList) { failNextSessionList = false; throw new Error("network down"); }
      return ok({ sessions: sessionsList !== null ? sessionsList : [meta] });
    }
    if (url === `/api/sessions/${meta.session_id}`) {
      const g = sessionGates.get(meta.session_id);
      if (g) await g.promise;
      return ok(meta);
    }
    if (second && url === `/api/sessions/${second.session_id}`) {
      const g = sessionGates.get(second.session_id);
      if (g) await g.promise;
      return ok(second);
    }
    // Issue #747: card-level task resolution surface. GET /api/tasks/resolve
    // returns the armed resolveTasks rows ([] when unset, so boards with no
    // backfilled tasks stay chip-free); "404" arms the viewer-gate refusal.
    if (url.split("?")[0] === "/api/tasks/resolve" && method === "GET") {
      const spec = typeof resolveTasks === "function" ? resolveTasks(url) : resolveTasks;
      if (spec === "404") return { ok: false, status: 404, statusText: "Not Found", json: async () => ({ error: "not found" }) };
      return ok({ tasks: Array.isArray(spec) ? spec : [] });
    }
    // Issue #796: JobStore execution-history read surfaces. GET
    // /api/tasks/{id}/jobs returns the armed per-task rows and GET
    // /api/jobs?repo= the armed repo rows ([] when unset, so boards render
    // unchanged); "404" arms the repo-scope refusal on /api/jobs.
    if (/^\/api\/tasks\/[^/]+\/jobs$/.test(url.split("?")[0]) && method === "GET") {
      const tid = decodeURIComponent(url.split("?")[0].split("/")[3]);
      const spec = typeof taskJobs === "function" ? taskJobs(tid, url) : taskJobs;
      if (spec === "404") return { ok: false, status: 404, statusText: "Not Found", json: async () => ({ error: "not found" }) };
      return ok({ jobs: Array.isArray(spec) ? spec : [] });
    }
    if (url.split("?")[0] === "/api/jobs" && method === "GET") {
      if (repoJobsGate) await repoJobsGate.promise;
      const spec = typeof repoJobs === "function" ? repoJobs(url) : repoJobs;
      if (spec === "404") return { ok: false, status: 404, statusText: "Not Found", json: async () => ({ error: "not found" }) };
      return ok({ jobs: Array.isArray(spec) ? spec : [] });
    }
    // Issue #699: TaskStore-backed submit surface. GET tasks returns the
    // armed plannerTasks rows ([] when unset, so legacy tests keep falling
    // back to transcript draft parsing); POST tasks/submit and
    // POST tasks/{task_id} mirror the hub routes with armable failures.
    if (/^\/api\/sessions\/[^/]+\/tasks$/.test(url) && method === "GET") {
      plannerTaskGets += 1;
      if (plannerTasksGate) await plannerTasksGate.promise;
      if (plannerTasksTransientFails > 0) { plannerTasksTransientFails -= 1; throw new Error("network down"); }
      const spec = typeof plannerTasks === "function" ? plannerTasks(plannerTaskGets, url) : plannerTasks;
      if (spec === "404") return { ok: false, status: 404, statusText: "Not Found", json: async () => ({ error: "session not found" }) };
      return ok({ sessionId: meta.session_id, tasks: Array.isArray(spec) ? spec : [] });
    }
    if (/^\/api\/sessions\/[^/]+\/tasks\/submit$/.test(url) && method === "POST") {
      if (taskSubmitGate) await taskSubmitGate.promise;
      if (taskSubmitFail) return { ok: false, status: taskSubmitFail, statusText: "Bad Request", json: async () => ({ success: false, error: taskSubmitFailMsg }) };
      const ids = (body && Array.isArray(body.task_ids)) ? body.task_ids : [];
      // taskSubmitBlockedAlsoQueued mirrors the hub's reuse branch: a blocked
      // re-dispatch can carry queued=true from the prior dispatch (#737 review).
      // taskSubmitBlockedNew mirrors the create branch: a freshly created issue
      // gated on first dispatch (reused is absent/false).
      // taskSubmitBlockedLabelFailed mirrors a create-branch gate where the
      // queued-solve label failed: blocked_by with queued=false (#737 review).
      const blocked = taskSubmitBlockedBy
        ? (taskSubmitBlockedLabelFailed
          ? { blocked_by: taskSubmitBlockedBy, queued: false, queue_label_failed: true }
          : taskSubmitBlockedNew
            ? { blocked_by: taskSubmitBlockedBy, queued: true }
            : { reused: true, blocked_by: taskSubmitBlockedBy, ...(taskSubmitBlockedAlsoQueued ? { queued: true } : {}) })
        : {};
      return ok({ success: true, submissions: ids.map((id, i) => ({ ...blocked, title: `task ${id}`, issue_number: 41 + i, html_url: `https://github.com/owner/repo/issues/${41 + i}` })) });
    }
    if (/^\/api\/sessions\/[^/]+\/tasks\/[^/]+$/.test(url) && method === "POST") {
      if (taskEditFail) return { ok: false, status: taskEditFail, statusText: "Conflict", json: async () => ({ success: false, error: taskEditFailMsg }) };
      const id = decodeURIComponent(url.split("/").pop());
      return ok({ success: true, task: { id, title: (body && body.title) || "", body: (body && body.body) || "", status: "draft" } });
    }
    const tMatch = transcriptById ? /^\/api\/sessions\/([^/]+)\/transcript$/.exec(url) : null;
    const tPool = tMatch && transcriptById[decodeURIComponent(tMatch[1])] !== undefined ? transcriptById[decodeURIComponent(tMatch[1])] : null;
    if (url === `/api/sessions/${meta.session_id}/transcript` || tPool) {
      // Assign the body at issue time (fetch entry) so concurrent fetches are
      // stamped with distinct bodies even if they resolve out of order.
      const pool = tPool || transcriptBodies;
      const body = pool && pool.length > 1
        ? pool.shift()
        : pool && pool.length === 1
          ? pool[0]
          : { messages: [] };
      if (transcriptGate) await transcriptGate.promise;
      if (transcriptFetchGates) {
        let resolve;
        const p = new Promise((r) => { resolve = r; });
        transcriptFetchGates.push({ promise: p, resolve });
        await p;
      }
      return ok(body);
    }
    if (url.endsWith("/api/cmd")) {
      if (body && body.type === "get_available_thinking_levels" && thinkingLevels) return ok({ success: true, data: { levels: thinkingLevels } });
      if (body && body.type === "get_state" && cmdState) return ok({ success: true, data: cmdState });
      if (body && body.type === "get_messages") {
        // Resync replays messages via get_messages; serve the configured
        // transcriptResponses body (issue #314) so the audit trackers can be
        // re-derived from replayed history. When armed, wait on the
        // messagesGate first (issue #915 overlapping-resync test).
        if (messagesGate) await messagesGate.promise;
        const tb = transcriptBodies && transcriptBodies.length > 1
          ? transcriptBodies.shift()
          : transcriptBodies && transcriptBodies.length === 1
            ? transcriptBodies[0]
            : { messages: [] };
        return ok({ success: true, data: { messages: (tb && tb.messages) || [] } });
      }
      return ok({ success: true, data: { isStreaming: false } });
    }
    if (url.endsWith("/api/info")) return ok({ cwd: "/home/pi", branch: "main" });
    // Issue #872: hub settings cost-rates surface (GET). Default null table:
    // cost rollups fail closed to "hidden" unless a test seeds rates.
    if (url === "/api/settings/cost-rates") {
      return ok(costRatesResponse || { success: true, cost_rates: null, defaults: null });
    }
    return ok({});
  };

  class FakeEventSource {
    constructor(url) {
      this.url = url;
      this.onopen = null; this.onmessage = null; this.onerror = null;
      this.readyState = 0;
      eventSources.push(this);
    }
    close() { this.readyState = 2; }
  }

  // matchMedia stub (issue #326 review): tracks change listeners on
  // prefers-color-scheme so tests can simulate an OS scheme flip. Defaults to
  // "system dark" so behavior matches a harness without matchMedia.
  let systemLight = false;
  const mediaListeners = [];
  const matchMediaImpl = (query) => {
    const isLight = query === "(prefers-color-scheme: light)";
    return {
      get matches() { return isLight ? systemLight : false; },
      addEventListener(type, fn) { if (isLight && type === "change") mediaListeners.push(fn); },
      removeEventListener(type, fn) {
        if (isLight && type === "change") {
          const i = mediaListeners.indexOf(fn);
          if (i >= 0) mediaListeners.splice(i, 1);
        }
      },
    };
  };

  // sessionStorage fake (issue #350): Map-backed, bindable as a bare vm
  // context global (app.js references bare sessionStorage). A shared map lets
  // a second makeEnv simulate a page reload carrying the staged prompts.
  const ssMap = sharedSessionStorage || new Map();
  const sessionStorageImpl = {
    getItem: (k) => (ssMap.has(k) ? ssMap.get(k) : null),
    setItem: (k, v) => { ssMap.set(k, String(v)); },
    removeItem: (k) => { ssMap.delete(k); },
  };

  const context = vm.createContext({
    console,
    document,
    matchMedia: matchMediaImpl,
    window: fakeWindow,
    location: fakeLocation,
    history: historyStub,
    sessionStorage: sessionStorageImpl,
    localStorage: (() => {
      const map = new Map();
      return {
        getItem: (k) => (map.has(k) ? map.get(k) : null),
        setItem: (k, v) => { map.set(k, String(v)); },
        removeItem: (k) => { map.delete(k); },
        _map: map,
      };
    })(),
    navigator: { clipboard: { writeText: async (text) => { clipboardWrites.push(String(text)); } } },
    fetch: fetchImpl,
    confirm: () => confirmAnswer,
    EventSource: FakeEventSource,
    performance: { now: () => Date.now() },
    requestAnimationFrame: (cb) => setTimeout(cb, 0),
    setTimeout, clearTimeout, setInterval, clearInterval,
  });

  // Issue #734 review test knob: a Date.now() offset lets tests age the
  // task-chip cache TTL / transient-failure backoff windows without real-time
  // waits. Offset starts at 0, so boot behavior is unchanged until a test
  // calls env.advanceClock(ms).
  vm.runInContext(`
    const __chipClockReal = Date.now.bind(Date);
    let __chipClockOffset = 0;
    Date.now = () => __chipClockReal() + __chipClockOffset;
    globalThis.__advanceChipClock = (ms) => { __chipClockOffset += ms; };
  `, context);

  return {
    context, document, eventSources, calls, meta, location: fakeLocation, clipboardWrites, historyPushes, historyReplaces,
    // Ages the vm-context Date.now() by ms so TTL/backoff windows expire (issue #734 review).
    advanceClock(ms) { vm.runInContext(`__advanceChipClock(${ms})`, context); },
    storage: context.localStorage._map,
    sessionStorage: ssMap,
    storageView() { const v = context.localStorage.getItem("piworkbench.view"); return v == null ? null : JSON.parse(v); },
    element(sel) { return getEl(sel); },
    fireSessionEvent(ev) {
      const es = eventSources[eventSources.length - 1];
      assert.ok(es, "expected a session EventSource");
      es.onmessage({ data: JSON.stringify(ev) });
    },
    fireHubEvent(ev) {
      const es = eventSources.find((e) => e.url === "/api/hub/events");
      assert.ok(es, "expected a hub EventSource");
      es.onmessage({ data: JSON.stringify(ev) });
    },
    // Simulates a browser hashchange after the test mutates env.location.hash
    // (issue #280 card detail routing).
    fireHashChange() {
      if (typeof fakeWindow.onhashchange === "function") fakeWindow.onhashchange();
    },
    boardCalls() { return calls.filter((c) => c.url.split("?")[0] === "/api/board").length; },
    k8sEventsCalls() { return calls.filter((c) => c.url.startsWith("/api/k8s-events")); },
    setBoardStatus(status) { boardStatusOverride = status; },
    // Swap the /api/board payload mid-test (transient hub cache-rebuild
    // scenarios: empty or repo-drop payloads on a later refetch).
    setBoardResponse(b) { boardResponse = b; },
    boardActionCalls() { return calls.filter((c) => c.url === "/api/board/solve" || c.url === "/api/board/fix" || c.url === "/api/board/issues" || c.url === "/api/board/releases" || c.url === "/api/board/tags" || c.url === "/api/board/workflow-dispatches"); },
    prDiffCalls() { return calls.filter((c) => c.url.startsWith("/api/board/pr-diff")); },
    prActionCalls() { return calls.filter((c) => c.url === "/api/board/pr/review" || c.url === "/api/board/pr/automerge" || c.url === "/api/board/pr/merge"); },
    settingsCalls() { return calls.filter((c) => c.url === `/api/sessions/${meta.session_id}/settings` && c.method === "POST"); },
    archiveCalls() { return calls.filter((c) => /\/api\/sessions\/[^/]+\/(archive|unarchive)$/.test(c.url) && c.method === "POST"); },
    cancelCalls() { return calls.filter((c) => /\/api\/sessions\/[^/]+\/cancel$/.test(c.url) && c.method === "POST"); },
    abortCalls() { return calls.filter((c) => c.body && c.body.type === "abort"); },
    metricsCalls() { return calls.filter((c) => c.url === `/s/${meta.session_id}/api/metrics`); },
    archivedMetricsCalls() { return calls.filter((c) => c.url === `/api/sessions/${meta.session_id}/metrics`); },
    holdTranscripts() {
      if (transcriptGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      transcriptGate = { promise, resolve };
    },
    holdRepos() {
      if (repoGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      repoGate = { promise, resolve };
    },
    holdCancel() {
      if (cancelGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      cancelGate = { promise, resolve };
    },
    holdPlannerTasks() {
      if (plannerTasksGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      plannerTasksGate = { promise, resolve };
    },
    releasePlannerTasks() {
      if (!plannerTasksGate) return;
      const g = plannerTasksGate;
      plannerTasksGate = null;
      g.resolve();
    },
    releaseCancel() {
      if (!cancelGate) return;
      const g = cancelGate;
      cancelGate = null;
      g.resolve();
    },
    releaseRepos() {
      if (!repoGate) return;
      const g = repoGate;
      repoGate = null;
      g.resolve();
    },
    releaseTranscripts() {
      if (!transcriptGate) return;
      const g = transcriptGate;
      transcriptGate = null;
      g.resolve();
    },
    releaseMetrics() {
      if (!metricsGate) return;
      const g = metricsGate;
      metricsGate = null;
      g.resolve();
    },
    releaseArchivedMetrics() {
      if (!archivedMetricsGate) return;
      const g = archivedMetricsGate;
      archivedMetricsGate = null;
      g.resolve();
    },
    holdIssues() {
      if (issuesGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      issuesGate = { promise, resolve };
    },
    releaseIssues() {
      if (!issuesGate) return;
      const g = issuesGate;
      issuesGate = null;
      g.resolve();
    },
    holdTaskSubmit() {
      if (taskSubmitGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      taskSubmitGate = { promise, resolve };
    },
    releaseTaskSubmit() {
      if (!taskSubmitGate) return;
      const g = taskSubmitGate;
      taskSubmitGate = null;
      g.resolve();
    },
    holdSettings() {
      if (settingsGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      settingsGate = { promise, resolve };
    },
    releaseSettings() {
      if (!settingsGate) return;
      const g = settingsGate;
      settingsGate = null;
      g.resolve();
    },
    holdFlush() {
      if (flushGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      flushGate = { promise, resolve };
    },
    releaseFlush() {
      if (!flushGate) return;
      const g = flushGate;
      flushGate = null;
      g.resolve();
    },
    holdBoard() {
      if (boardGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      boardGate = { promise, resolve };
    },
    releaseBoard() {
      if (!boardGate) return;
      const g = boardGate;
      boardGate = null;
      g.resolve();
    },
    releaseRepoJobs() {
      if (!repoJobsGate) return;
      const g = repoJobsGate;
      repoJobsGate = null;
      g.resolve();
    },
    releaseBoardPage() {
      if (!boardPageGate) return;
      const g = boardPageGate;
      boardPageGate = null;
      g.resolve();
    },
    holdSessionFetch(id) {
      if (sessionGates.has(id)) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      sessionGates.set(id, { promise, resolve });
    },
    // Issue #915: hold /api/cmd get_messages responses so two resyncActive()
    // calls overlap and the generation guard is exercised.
    holdResyncMessages() {
      if (messagesGate) return;
      let resolve;
      const promise = new Promise((r) => { resolve = r; });
      messagesGate = { promise, resolve };
    },
    releaseResyncMessages() {
      if (!messagesGate) return;
      const g = messagesGate;
      messagesGate = null;
      g.resolve();
    },
    releaseSessionFetch(id) {
      const g = sessionGates.get(id);
      if (!g) return;
      sessionGates.delete(id);
      g.resolve();
    },
    holdTranscriptFetches() {
      if (transcriptFetchGates) return;
      transcriptFetchGates = [];
    },
    pendingTranscriptFetches() {
      return transcriptFetchGates ? transcriptFetchGates.length : 0;
    },
    releaseTranscriptFetch(index) {
      const g = transcriptFetchGates && transcriptFetchGates[index];
      if (g) g.resolve();
    },
    setSystemLight(v) {
      systemLight = v;
      for (const fn of [...mediaListeners]) fn({ matches: systemLight });
    },
  };
}

async function bootApp(opts) {
  const env = makeEnv(opts);
  if (opts && opts.storedView) env.storage.set("piworkbench.view", JSON.stringify(opts.storedView));
  if (opts && opts.storedSidebarCollapsed != null) env.storage.set("piworkbench.sidebarCollapsed", JSON.stringify(opts.storedSidebarCollapsed));
  if (opts && opts.boardFilters) env.storage.set("piworkbench.boardFilters", JSON.stringify(opts.boardFilters));
  if (opts && opts.storedMetricsFilters) env.storage.set("piworkbench.metricsFilters", JSON.stringify(opts.storedMetricsFilters));
  if (opts && opts.storedTheme != null) env.storage.set("piworkbench.theme", JSON.stringify(opts.storedTheme));
  if (opts && opts.hash) env.location.hash = opts.hash;
  if (opts && opts.holdTranscripts) env.holdTranscripts();
  if (opts && opts.holdRepos) env.holdRepos();
  for (const f of UI_SCRIPTS) {
    vm.runInContext(readUI(f), env.context, { filename: f });
    // Browser fidelity: a microtask checkpoint runs between classic <script>
    // evaluations (the parser is single-task, so timers/macrotasks cannot
    // interleave), letting any microtask a script queues drain BEFORE the next
    // script evaluates. Drain here so tests catch boot code that (incorrectly)
    // depends on later scripts already existing.
    await drainMicrotasks();
  }
  // Boot sentinel: for factory/metrics views wait until the view is active
  // and its panel is shown; for sessions views wait until the topbar paints
  // the selected session's name.
  const storedView = (opts && opts.storedView) || null;
  // Deep-link boot override (issue #514) mirrors bootView(): a #task/ or #s/
  // hash picks the boot view when the stored preference disagrees, so wait
  // for the panel that view actually renders.
  let bootViewName = storedView || "sessions";
  if (opts && opts.hash) {
    const hashView = opts.hash.replace(/^#/, "").split("?")[0];
    if (opts.hash.startsWith("#task/") && bootViewName !== "factory" && bootViewName !== "flow") bootViewName = "factory";
    else if (opts.hash.startsWith("#s/") && bootViewName !== "sessions") bootViewName = "sessions";
    // Issue #756: canonical view hashes (#factory?…/#flow?…/#metrics/#sessions)
    // name the boot view, mirroring bootView()'s hash-over-store precedence.
    else if (hashView === "settings") bootViewName = "settings";
    else if (["factory", "flow", "metrics", "sessions"].includes(hashView)) bootViewName = hashView;
  }
  const title = (opts && opts.metaOverride && opts.metaOverride.session_name) || baseMeta.session_name;
  for (let i = 0; i < 200; i++) {
    if (bootViewName === "factory") {
      if (env.element("#view-factory").classList.contains("active") && env.element("#board").hidden === false) return env;
    } else if (bootViewName === "metrics") {
      if (env.element("#view-metrics").classList.contains("active") && env.element("#metrics").hidden === false) return env;
    } else if (bootViewName === "flow") {
      if (env.element("#view-flow").classList.contains("active") && env.element("#flow-view").hidden === false) return env;
    } else if (bootViewName === "settings") {
      if (env.element("#settings-view").hidden === false) return env;
    } else if (env.element("#tb-title").textContent === title) {
      return env;
    }
    await new Promise((r) => setTimeout(r, 5));
  }
  throw new Error("boot did not complete");
}

// Drain pending microtasks (a browser-style checkpoint) WITHOUT giving the
// event loop a chance to run timers/macrotasks: classic <script> tags in one
// document parse within a single task, so only microtasks can interleave.
// Each `await null` yields and lets queued microtasks (and anything they
// queue) run; the bound handles finite chains.
async function drainMicrotasks() {
  for (let i = 0; i < 100; i++) await null;
}

const ENTER = { key: "Enter", shiftKey: false, isComposing: false, altKey: false, preventDefault() {} };
const ESC = { key: "Escape", preventDefault() {} };

test("streaming toggles the Stop button and spinner", async () => {
  const env = await bootApp();
  assert.equal(env.element("#working").hidden, true, "working row hidden before streaming");
  assert.equal(env.element("#spinner").textContent, "");
  env.fireSessionEvent({ type: "agent_start" });
  assert.equal(env.element("#working").hidden, false, "working row visible while streaming");
  assert.equal(env.element("#spinner").textContent, "● working…");
});

// Regression: boot is invoked at the end of the final script (metrics.js) so
// real network latency (macrotasks) between downloading app.js, board.js, and
// metrics.js in a browser cannot race ahead of metrics.js/board.js evaluation
// and throw ReferenceError on paintMetricsChip or loadBoard.
test("boot completes even with network delays (macrotasks) between script loads", async () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  // Simulate browser macrotask/network gaps while subsequent <script> tags fetch.
  await drainMicrotasks();
  await new Promise((r) => setTimeout(r, 15));
  vm.runInContext(readUI("board.js"), env.context, { filename: "board.js" });
  await drainMicrotasks();
  await new Promise((r) => setTimeout(r, 15));
  vm.runInContext(readUI("sessionactions.js"), env.context, { filename: "sessionactions.js" });
  await drainMicrotasks();
  await new Promise((r) => setTimeout(r, 15));
  vm.runInContext(readUI("newsession.js"), env.context, { filename: "newsession.js" });
  await drainMicrotasks();
  await new Promise((r) => setTimeout(r, 15));
  vm.runInContext(readUI("audit.js"), env.context, { filename: "audit.js" });
  await drainMicrotasks();
  await new Promise((r) => setTimeout(r, 15));
  vm.runInContext(readUI("metrics.js"), env.context, { filename: "metrics.js" });
  for (let i = 0; i < 200 && env.element("#tb-title").textContent !== baseMeta.session_name; i++) {
    await new Promise((r) => setTimeout(r, 5));
  }
  assert.equal(env.element("#tb-title").textContent, baseMeta.session_name,
    "boot completed: title painted after all scripts evaluated");
  assert.equal(env.element("#f-bell").textContent, "\ud83d\udd15",
    "paintFooter ran after all three scripts evaluated (metrics.js symbols resolved)");
});

test("Stop button click sends cmd(\"abort\")", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "agent_start" });
  env.element("#stop-btn").click();
  const aborts = env.abortCalls();
  assert.equal(aborts.length, 1);
  assert.equal(aborts[0].method, "POST");
  assert.ok(aborts[0].url.endsWith("/s/sess_1/api/cmd"));
});

test("Escape while streaming sends cmd(\"abort\")", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "agent_start" });
  env.document._fire("keydown", ESC);
  assert.equal(env.abortCalls().length, 1);
});

test("Escape with the modal open dismisses it and does not abort", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "agent_start" });
  env.element("#modal-backdrop").hidden = false;
  env.document._fire("keydown", ESC);
  assert.equal(env.element("#modal-backdrop").hidden, true, "modal dismissed");
  assert.equal(env.abortCalls().length, 0);
});

test("Escape with the popup menu open dismisses it and does not abort", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "agent_start" });
  env.element("#menu").hidden = false;
  env.document._fire("keydown", ESC);
  assert.equal(env.element("#menu").hidden, true, "menu dismissed");
  assert.equal(env.abortCalls().length, 0);
});

// ------------------------------------------------- narrow view bubble (issue #333)
// The harness pins window.innerWidth to 1280 and stubs matchMedia, so the
// narrow UI is driven directly (hidden state + clicks) instead of relying on
// the 640px media query — production show/hide is pure CSS.

test("narrow bubble label tracks the current view on boot and view switches", async () => {
  const env = await bootApp();
  assert.equal(env.element("#view-bubble-label").textContent, "sessions", "sessions is the default view");
  assert.equal(env.element("#view-menu-sessions").classList.contains("active"), true, "sessions menu item marked active at boot");
  assert.equal(env.element("#view-menu-sessions").getAttribute("aria-current"), "page");
  env.element("#view-factory").click();
  assert.equal(env.element("#view-bubble-label").textContent, "factory");
  assert.equal(env.element("#view-menu-sessions").getAttribute("aria-current"), null, "previous active item unmarked");
  env.element("#view-metrics").click();
  assert.equal(env.element("#view-bubble-label").textContent, "metrics");
  assert.equal(env.element("#view-menu-metrics").classList.contains("active"), true);
  env.element("#view-flow").click();
  assert.equal(env.element("#view-bubble-label").textContent, "flow");
  assert.equal(env.element("#view-menu-metrics").getAttribute("aria-current"), null);
  env.element("#view-sessions").click();
  assert.equal(env.element("#view-bubble-label").textContent, "sessions");
});

test("narrow bubble boots labelled with the stored view", async () => {
  const env = await bootApp({ storedView: "factory" });
  assert.equal(env.element("#view-bubble-label").textContent, "factory", "applyView(currentView()) labels the bubble at boot");
});

// ── Canonical view hashes + history-aware view switching (issue #756) ──

// Pure-helper tests run against app.js alone (boot() lives in the final
// script, metrics.js, so loading only app.js evaluates no boot side effects).
test("parseViewHash/formatViewHash: round-trip, default omission, backward-compat deep links (issue #756)", async () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const r = JSON.parse(vm.runInContext(`JSON.stringify({
    empty: parseViewHash(""),
    unknown: parseViewHash("#weird"),
    session: parseViewHash("#s/sess_9"),
    task: parseViewHash("#task/alpha/repo/issue:42"),
    factoryParams: parseViewHash("#factory?repo=alpha/repo&state=open&q=ci"),
    flowParams: parseViewHash("flow?repo=beta%2Frepo&win=5"),
    plainFactory: formatViewHash(VIEWS.FACTORY),
    factoryOmit: formatViewHash(VIEWS.FACTORY, { repo: "", state: "open", sort: "", q: "ci" }),
    flowFmt: formatViewHash(VIEWS.FLOW, { repo: "beta/repo", win: 5, sort: "" }),
    metricsFmt: formatViewHash(VIEWS.METRICS, {}),
    sessionsFmt: formatViewHash(VIEWS.SESSIONS),
    roundTrip: parseViewHash("#" + formatViewHash(VIEWS.FACTORY, { state: "open", q: "ci" })).params,
  })`, env.context));
  assert.equal(r.empty.view, null, "empty hash carries no view intent (callers fall back to the stored preference)");
  assert.equal(r.unknown.view, null, "unrecognized hash carries no view intent — it must not outrank the stored view");
  assert.equal(r.session.view, "sessions");
  assert.equal(r.session.sessionId, "sess_9", "#s/<id> sessionId deep link");
  assert.equal(r.task.view, null, "#task/ carries no view of its own");
  assert.equal(r.task.task, "alpha/repo/issue:42", "verbatim rest-of-hash");
  assert.equal(r.factoryParams.view, "factory");
  assert.deepEqual(r.factoryParams.params, { repo: "alpha/repo", state: "open", q: "ci" });
  assert.equal(r.flowParams.view, "flow");
  assert.equal(r.flowParams.params.repo, "beta/repo", "percent-decoded param values");
  assert.equal(r.flowParams.params.win, "5");
  assert.equal(r.plainFactory, "factory", "all-default params omitted");
  assert.equal(r.factoryOmit, "factory?state=open&q=ci", "default-valued repo/sort omitted");
  assert.equal(r.flowFmt, "flow?repo=beta%2Frepo&win=5", "non-default params kept, escaped");
  assert.equal(r.metricsFmt, "metrics");
  assert.equal(r.sessionsFmt, "sessions", "plain #sessions canonical form");
  assert.deepEqual(r.roundTrip, { state: "open", q: "ci" }, "format→parse round-trip preserves params");
});

test("boot: #factory params outrank the stored view key (issue #756)", async () => {
  const env = await bootApp({ storedView: "metrics", hash: "#factory?repo=alpha/repo&state=open&q=ci" });
  assert.equal(env.storageView(), "factory", "URL hash outranks piworkbench.view at boot");
  assert.equal(env.element("#board").hidden, false, "factory panel rendered");
  assert.equal(env.element("#view-factory").classList.contains("active"), true);
});

test("boot: #flow?repo=&win= outranks the stored view key (issue #756)", async () => {
  const env = await bootApp({ storedView: "factory", hash: "#flow?repo=beta/repo&win=5" });
  assert.equal(env.storageView(), "flow", "URL hash outranks piworkbench.view at boot");
  assert.equal(env.element("#flow-view").hidden, false, "flow panel rendered");
});

test("boot: an unrecognized hash keeps the stored view preference (issue #756 review)", async () => {
  const env = await bootApp({ storedView: "factory", hash: "#factoryx" });
  assert.equal(env.storageView(), "factory", "a truncated/stale fragment must not override piworkbench.view at boot");
  assert.equal(env.element("#view-factory").classList.contains("active"), true, "the stored factory view stays active");
});

test("boot: a bare '#' hash keeps the stored view preference (issue #756 review)", async () => {
  const env = await bootApp({ storedView: "metrics", hash: "#" });
  assert.equal(env.storageView(), "metrics", "a bare '#' is not an explicit view deep link");
  assert.equal(env.element("#view-metrics").classList.contains("active"), true);
});

test("hashchange Back onto '#s/<id>' selects the named session (issue #756 review)", async () => {
  const second = { session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "review", repo: "owner/repo", branch: "main" };
  const env = await bootApp({ secondMeta: second, sessionsList: [{ ...baseMeta }, { ...second }] });
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "boot" });
  assert.equal(env.location.hash, "s/sess_1", "the boot session owns the #s/ hash");
  // The user selects the second session (history entry "#s/sess_2"), then
  // presses Back onto the first session's deep link: the browser restores
  // "#s/sess_1" and fires hashchange with the view already on sessions.
  vm.runInContext("selectSession('sess_2', true)", env.context);
  await waitFor(() => env.element("#tb-title").textContent === second.session_name, { what: "sess_2 paint" });
  env.location.hash = "#s/sess_1";
  const pushesBefore = env.historyPushes.length;
  env.fireHashChange();
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "hash-driven restore of sess_1" });
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_1", "the hash-named session is selected, not left stale");
  assert.equal(env.element("#tb-title").textContent, baseMeta.session_name, "topbar matches the hash-named session");
  assert.equal(env.historyPushes.length, pushesBefore, "re-writing the same fragment adds no history entry");
});

test("sessions pill with no selection writes one history entry, not a superseded 'sessions' one (issue #756 review)", async () => {
  // Boot on the factory view: no session is selected (H.currentId is null),
  // so clicking the sessions pill chains into restoreInitialSession(), which
  // selects sess_1 and writes "#s/sess_1" — the bare "sessions" entry that
  // would be superseded immediately must not be written.
  const env = await bootApp({ storedView: "factory" });
  assert.equal(vm.runInContext("H.currentId", env.context), null, "factory boot selects no session");
  env.element("#view-sessions").click();
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "sessions restore" });
  assert.deepEqual(env.historyPushes.filter((p) => p !== "#"), ["#s/sess_1"], "only the resolved session entry lands in history");
});

test("setView writes canonical view hashes and drops a stale #s/<id> (issue #756)", async () => {
  const env = await bootApp();
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "boot" });
  assert.equal(env.location.hash, "s/sess_1", "session selection owns the #s/ hash at boot");
  env.element("#view-metrics").click();
  assert.equal(env.location.hash, "metrics", "stale #s/<id> replaced by the canonical hash");
  env.element("#view-flow").click();
  assert.equal(env.location.hash, "flow", "switch to flow writes #flow");
  env.element("#view-factory").click();
  assert.equal(env.location.hash, "factory", "switch to factory writes #factory");
  env.element("#view-sessions").click();
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "sessions repaint" });
  assert.equal(env.location.hash, "s/sess_1", "returning to sessions restores the #s/<id> fragment");
});

test("hashchange (Back/Forward) routes between views without new history entries (issue #756)", async () => {
  const env = await bootApp();
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "boot" });
  // Forward into factory via the pill row: the switch writes the canonical
  // #factory hash (a history entry), replacing the #s/ fragment.
  env.element("#view-factory").click();
  assert.equal(env.location.hash, "factory", "the switch recorded the canonical factory hash");
  // Back from factory to the sessions deep link: the browser restores
  // "#s/sess_1" and fires hashchange; the app must follow the hash without
  // writing a new history entry (no pushHash on hashchange-driven switches).
  env.location.hash = "#s/sess_1";
  const pushesAfterNav = env.historyPushes.length;
  env.fireHashChange();
  await waitFor(() => env.element("#scroll").hidden === false, { what: "sessions pane restored" });
  assert.equal(env.storageView(), "sessions", "hashchange routes back to the sessions view");
  assert.equal(env.location.hash, "#s/sess_1", "the restored fragment is left untouched");
  assert.equal(env.historyPushes.length, pushesAfterNav, "no duplicate history entry on a Back navigation");
  // Forward again to a canonical view hash.
  env.location.hash = "#metrics";
  const pushes2 = env.historyPushes.length;
  env.fireHashChange();
  assert.equal(env.storageView(), "metrics", "hashchange routes into metrics");
  assert.equal(env.historyPushes.length, pushes2, "no history entry added for the Forward navigation");
  // A bare empty hash must not yank the metrics view out of itself.
  env.location.hash = "";
  const pushes3 = env.historyPushes.length;
  env.fireHashChange();
  assert.equal(env.storageView(), "metrics", "empty hash keeps the current view");
  assert.equal(env.historyPushes.length, pushes3);
});

// ── View filters sync to URL query params via replaceState (issue #757) ──

test("formatViewHash omits view-default params so canonical hashes stay bare (issue #757)", async () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const r = JSON.parse(vm.runInContext(`JSON.stringify({
    factoryDefaults: formatViewHash(VIEWS.FACTORY, { repo: "all", state: "all", sort: "default", q: "" }),
    flowDefaults: formatViewHash(VIEWS.FLOW, { repo: "all", win: "5", sort: "asc" }),
    metricsDefaults: formatViewHash(VIEWS.METRICS, { repo: "all", win: "all" }),
    factoryMixed: formatViewHash(VIEWS.FACTORY, { repo: "all", state: "closed", sort: "default", q: "ci" }),
  })`, env.context));
  assert.equal(r.factoryDefaults, "factory", "all-default factory params omit to the bare hash");
  assert.equal(r.flowDefaults, "flow", "all-default flow params omit to the bare hash");
  assert.equal(r.metricsDefaults, "metrics", "all-default metrics params omit to the bare hash");
  assert.equal(r.factoryMixed, "factory?state=closed&q=ci", "only deviating params survive");
});

const urlFilterCard = {
  repo: "owner/repo",
  issue_number: 42,
  issue: { number: 42, title: "URL filter card", state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/42" },
  pr_number: 0, pr: null, checks: [], main_build: null, policy: null,
  sessions: [{ session_id: "sess_url_1", session_name: "url-1", session_kind: "interactive", status: "active", updated_at: "2025-01-03T00:00:00Z" }],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};
const urlFilterBoard = { generated_at: "2025-01-03T00:00:00Z", github_configured: true, repos: ["owner/repo"], cards: [urlFilterCard] };

test("factory filter changes sync #factory?… via replaceState without new history entries (issue #757)", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: urlFilterBoard });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-filter-state").length === 1, { what: "filter bar" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const stateSel = findChildrenByClass(env.element("#board"), "board-filter-state")[0];
  const repoSel = findChildrenByClass(env.element("#board"), "board-filter-repo")[0];
  const sortSel = findChildrenByClass(env.element("#board"), "board-filter-sort")[0];
  const search = findChildrenByClass(env.element("#board"), "board-filter-search")[0];
  assert.equal(env.location.hash, "", "the stored-view factory boot starts with no hash");
  const pushesBefore = env.historyPushes.length;

  stateSel.value = "closed";
  stateSel._fire("change");
  assert.equal(env.location.hash, "#factory?state=closed", "state param lands in the URL via replaceState");
  assert.equal(env.historyPushes.length, pushesBefore, "a filter change adds no history entry");

  repoSel.value = "owner/repo";
  repoSel._fire("change");
  assert.equal(env.location.hash, "#factory?repo=owner%2Frepo&state=closed", "repo param appends (escaped), defaults omitted");

  sortSel.value = "created-asc";
  sortSel._fire("change");
  search.value = "ci";
  search._fire("input");
  assert.equal(env.historyPushes.length, pushesBefore, "search typing stays replaceState-only");
  assert.equal(env.location.hash, "#factory?repo=owner%2Frepo&state=closed&sort=created-asc&q=ci", "params serialize in VIEW_HASH_PARAMS order");

  // The localStorage persistence path is untouched: same key/shape as before.
  assert.deepEqual(JSON.parse(env.storage.get("piworkbench.boardFilters")), {
    state: "closed", repo: "owner/repo", search: "ci", sort: "created-asc",
  }, "boardFilters localStorage persistence intact");

  // Clear resets to the bare canonical hash (all defaults omitted).
  findButtonByText(env.element("#board"), "Clear").click();
  assert.equal(env.location.hash, "#factory", "Clear restores the bare #factory hash");
  assert.deepEqual(JSON.parse(env.storage.get("piworkbench.boardFilters")), {
    state: "all", repo: "all", search: "", sort: "default",
  }, "Clear persists the default filters");
});

test("boot applies #factory?repo=&state=&sort=&q= params to the board filters (issue #757)", async () => {
  const env = await bootApp({ hash: "#factory?repo=owner/repo&state=closed&q=ci&sort=created-asc", boardResponse: urlFilterBoard });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-filter-state").length === 1, { what: "filter bar" });
  const stateSel = findChildrenByClass(env.element("#board"), "board-filter-state")[0];
  const repoSel = findChildrenByClass(env.element("#board"), "board-filter-repo")[0];
  const sortSel = findChildrenByClass(env.element("#board"), "board-filter-sort")[0];
  const search = findChildrenByClass(env.element("#board"), "board-filter-search")[0];
  assert.equal(stateSel.value, "closed", "state param applied to the state select");
  assert.equal(repoSel.value, "owner/repo", "repo param applied to the repo select");
  assert.equal(sortSel.value, "created-asc", "sort param applied to the sort select");
  assert.equal(search.value, "ci", "q param applied to the search box");
});

test("same-view factory hashchange re-applies params; omitted params fall back to localStorage (issue #757)", async () => {
  const env = await bootApp({ storedView: "factory", boardFilters: { state: "backlog", repo: "all", search: "", sort: "default" }, boardResponse: urlFilterBoard });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-filter-state").length === 1, { what: "filter bar" });
  const stateSel = findChildrenByClass(env.element("#board"), "board-filter-state")[0];
  const search = findChildrenByClass(env.element("#board"), "board-filter-search")[0];
  assert.equal(stateSel.value, "backlog", "localStorage filters boot the view");
  // Back/Forward between filter states (or an edited URL) lands on the same
  // view with different params: the app re-applies them.
  env.location.hash = "#factory?state=closed&q=ci";
  env.fireHashChange();
  assert.equal(stateSel.value, "closed", "hash-driven state re-apply");
  assert.equal(search.value, "ci", "q param re-applied to the search box");
  assert.equal(vm.runInContext(`JSON.parse(localStorage.getItem("piworkbench.boardFilters")).state`, env.context), "closed", "re-applied filters persist");
  // Back onto the bare hash: omitted params fall back to localStorage —
  // which still holds the re-applied state=closed.
  env.location.hash = "#factory";
  env.fireHashChange();
  assert.equal(stateSel.value, "closed", "omitted state falls back to localStorage (state=closed)");
});

test("cross-view hashchange applies the destination view's params (issue #757 review)", async () => {
  // PR #760 review: a cross-view hashchange carrying filter params (edited
  // address bar, or Back/Forward onto a params-bearing entry) must not just
  // switch the view — the module-eval boot parse only exists at page load, so
  // the router has to apply the destination view's params after the switch or
  // the URL and UI silently diverge (and the next saveXState()/replaceState
  // rewrites the deep link away).
  const env = await bootApp({ storedView: "factory", boardResponse: urlFilterBoard });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-filter-state").length === 1, { what: "filter bar" });
  // factory → "#flow?win=10": the flow view mounts with the deep-linked win.
  env.location.hash = "#flow?win=10";
  env.fireHashChange();
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "board-filter-window").length === 1, { what: "flow chrome" });
  assert.equal(vm.runInContext("flowState.win", env.context), "10", "cross-view switch applies the flow win param");
  assert.equal(findChildrenByClass(env.element("#flow-view"), "board-filter-window")[0].value, "10", "flow window select shows the deep-linked win");
  // flow → "#factory?state=closed": the factory view mounts with the state
  // applied (state routes through loadBoard as usual).
  env.location.hash = "#factory?state=closed";
  env.fireHashChange();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-filter-state").length === 1, { what: "factory filter bar" });
  assert.equal(vm.runInContext("boardFilters.state", env.context), "closed", "cross-view switch applies the factory state param");
  assert.equal(findChildrenByClass(env.element("#board"), "board-filter-state")[0].value, "closed", "factory state select shows the deep-linked state");
});

test("a failed hash-driven factory filter refetch reverts filters, select, URL and toasts (issue #757 review)", async () => {
  // PR #760 review: the hashchange-driven re-apply uses the same fail-open
  // revert as the mounted selects — a failed server-side (state/repo)
  // refetch must not leave localStorage/URL/selects claiming a filter the
  // mounted board is not showing.
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("state") === "closed") return { __fail: 500 };
      return boardFilterCardsResponse();
    },
  });
  await waitFor(() => boardCardEls(env).length === 3, { what: "board cards" });
  env.location.hash = "#factory?state=closed";
  env.fireHashChange();
  await waitFor(() => findChildrenByClass(env.element("#toast-stack"), "toast").length >= 1, { what: "revert toast" });
  const { state } = filterBarSelects(env);
  assert.equal(state.value, "all", "state select reverts to the mounted filter");
  assert.equal(vm.runInContext("boardFilters.state", env.context), "all", "boardFilters revert");
  assert.equal(storageBoardFilters(env).state, "all", "reverted filters persist");
  assert.equal(env.location.hash, "#factory", "URL reverts to the previous filters' canonical hash");
  assert.equal(boardCardEls(env).length, 3, "the mounted board stays mounted");
  assert.ok(!textTree(env.element("#board")).includes("Board unavailable"), "no error state wipes the board");
  assert.ok(textTree(env.element("#toast-stack")).includes("reverted"), "revert toast is surfaced");
});

test("flow filter changes sync the URL via replaceState; hashchange re-applies (issue #757)", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: urlFilterBoard });
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "board-filter-window").length === 1, { what: "flow chrome" });
  const winSel = findChildrenByClass(env.element("#flow-view"), "board-filter-window")[0];
  const sortSel = findChildrenByClass(env.element("#flow-view"), "board-filter-sort")[0];
  const pushesBefore = env.historyPushes.length;
  winSel.value = "10";
  winSel.onchange();
  assert.equal(env.location.hash, "#flow?win=10", "win param lands in the URL via replaceState");
  sortSel.value = "desc";
  sortSel.onchange();
  assert.equal(env.location.hash, "#flow?win=10&sort=desc", "params append in VIEW_HASH_PARAMS order");
  assert.equal(env.historyPushes.length, pushesBefore, "no new history entries for filter churn");
  assert.deepEqual(JSON.parse(env.storage.get("piworkbench.flowState")), { repo: "all", win: "10", sort: "desc" }, "flowState localStorage persistence intact");
  // Back to defaults → bare #flow (all defaults omitted).
  vm.runInContext(`localStorage.setItem("piworkbench.flowState", JSON.stringify({ repo: "all", win: "5", sort: "asc" }))`, env.context);
  winSel.value = "5";
  winSel.onchange();
  sortSel.value = "asc";
  sortSel.onchange();
  assert.equal(env.location.hash, "#flow", "all-default filters restore the bare #flow hash");
  // Back/Forward onto a params-changed entry re-applies; omitted params fall
  // back to localStorage.
  vm.runInContext(`localStorage.setItem("piworkbench.flowState", JSON.stringify({ repo: "all", win: "10", sort: "asc" }))`, env.context);
  env.location.hash = "#flow?win=All";
  env.fireHashChange();
  assert.equal(winSel.value, "All", "hashchange re-applies the win param");
  // Omitted params fall back to localStorage: seed win=10 (the re-apply
  // above persisted win=All) and Back onto the bare hash.
  vm.runInContext(`localStorage.setItem("piworkbench.flowState", JSON.stringify({ repo: "all", win: "10", sort: "asc" }))`, env.context);
  env.location.hash = "#flow";
  env.fireHashChange();
  assert.equal(winSel.value, "10", "omitted win falls back to localStorage (win=10)");
});

test("boot applies #flow?repo=&win= params to the flow filters (issue #757)", async () => {
  const env = await bootApp({ hash: "#flow?repo=owner/repo&win=All", boardResponse: urlFilterBoard });
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "board-filter-window").length === 1, { what: "flow chrome" });
  const winSel = findChildrenByClass(env.element("#flow-view"), "board-filter-window")[0];
  const repoSel = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];
  assert.equal(winSel.value, "All", "boot-time win param applied");
  assert.equal(repoSel.value, "owner/repo", "boot-time repo param applied");
});

test("a failed hash-driven flow repo refetch reverts flowState, URL, select and toasts (issue #757 review)", async () => {
  // PR #760 review: the hashchange-driven repo change uses the same fail-open
  // revert as the mounted repo select — a failed refetch must not leave
  // flowState/localStorage/URL/selects claiming the new repo while the canvas
  // still renders the old repo's DAG.
  const env = await bootApp({
    storedView: "flow",
    boardPageResolver: (url) => {
      if (boardQuery(url).get("repo") === "beta/repo") return { __fail: 500 };
      return flowBoardFixture();
    },
  });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  env.location.hash = "#flow?repo=beta/repo";
  env.fireHashChange();
  await waitFor(() => findChildrenByClass(env.element("#toast-stack"), "toast").length >= 1, { what: "revert toast" });
  assert.equal(vm.runInContext("flowState.repo", env.context), "all", "flowState reverts to the mounted repo");
  const sel = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];
  assert.equal(sel.value, "all", "repo select reverts to the mounted repo");
  assert.equal(JSON.parse(env.storage.get("piworkbench.flowState")).repo, "all", "reverted selection persists");
  assert.equal(env.location.hash, "#flow", "URL reverts to the previous repo's canonical hash");
  assert.ok(textTree(env.element("#toast-stack")).includes("beta/repo"), "toast names the failed repo");
  assert.ok(flowNodeEls(env).length >= 1, "the mounted DAG stays mounted");
  assert.ok(!textTree(env.element("#flow-view")).includes("Board unavailable"), "no error state wipes the DAG");
});

test("metrics filter changes sync the URL via replaceState (issue #757)", async () => {
  const env = await bootApp({ storedView: "metrics" });
  await waitFor(() => findChildrenByClass(env.element("#metrics"), "metrics-filter-window").length === 1, { what: "metrics chrome" });
  const winSel = findChildrenByClass(env.element("#metrics"), "metrics-filter-window")[0];
  const pushesBefore = env.historyPushes.length;
  winSel.value = "24h";
  winSel._fire("change");
  assert.equal(env.location.hash, "#metrics?win=24h", "win param lands in the URL via replaceState");
  assert.equal(env.historyPushes.length, pushesBefore, "no new history entries for filter churn");
  assert.deepEqual(JSON.parse(env.storage.get("piworkbench.metricsFilters")), { window: "24h", repo: "all" }, "metricsFilters localStorage persistence intact");
});

test("boot applies #metrics?win= params; hashchange re-applies (issue #757)", async () => {
  const env = await bootApp({ storedMetricsFilters: { window: "all", repo: "all" }, hash: "#metrics?win=7d" });
  await waitFor(() => findChildrenByClass(env.element("#metrics"), "metrics-filter-window").length === 1, { what: "metrics chrome" });
  const winSel = findChildrenByClass(env.element("#metrics"), "metrics-filter-window")[0];
  assert.equal(winSel.value, "7d", "boot-time win param applied");
  env.location.hash = "#metrics?win=30d";
  env.fireHashChange();
  assert.equal(winSel.value, "30d", "hashchange re-applies the win param");
  assert.equal(vm.runInContext(`JSON.parse(localStorage.getItem("piworkbench.metricsFilters")).window`, env.context), "30d", "re-applied filter persists");
  // Omitted param falls back to localStorage (still window=30d).
  env.location.hash = "#metrics";
  env.fireHashChange();
  assert.equal(winSel.value, "30d", "omitted win falls back to localStorage");
});

test("closing Card Detail restores the view's canonical hash, never '#' or a stale fragment (issue #757)", async () => {
  const env = await bootApp({ storedView: "factory", hash: "#factory?sort=created-asc", boardResponse: urlFilterBoard });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  // Open the card's detail via a #task/ deep link.
  env.location.hash = "#task/owner/repo/issue:42";
  env.fireHashChange();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "card detail open" });
  const back = findButtonByText(env.element("#board"), "← Back to factory");
  assert.ok(back, "detail back button present");
  back.click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 0, { what: "detail closed" });
  assert.equal(env.location.hash, "factory?sort=created-asc", "the view's canonical hash (with current params) is restored — not '#', never a stale '#s/<id>'");
});

test("narrow menu item clicks switch views, mark the active item, and close the menu", async () => {
  const env = await bootApp();
  const bubble = env.element("#view-bubble");
  const menu = env.element("#view-menu");
  assert.equal(menu.hidden, true, "menu closed initially");
  bubble.click();
  assert.equal(menu.hidden, false, "bubble click opens the menu");
  assert.equal(bubble.getAttribute("aria-expanded"), "true");

  env.element("#view-menu-factory").click();
  assert.equal(env.element("#board").hidden, false, "factory panel shown");
  assert.equal(env.element("#view-factory").classList.contains("active"), true, "wide pill row stays in sync");
  assert.equal(env.element("#view-menu-factory").classList.contains("active"), true);
  assert.equal(env.element("#view-menu-factory").getAttribute("aria-current"), "page");
  assert.equal(env.element("#view-bubble-label").textContent, "factory");
  assert.equal(menu.hidden, true, "menu closed on selection");
  assert.equal(bubble.getAttribute("aria-expanded"), "false");

  bubble.click();
  env.element("#view-menu-sessions").click();
  assert.equal(env.element("#scroll").hidden, false, "sessions transcript shown");
  assert.equal(env.element("#session-header").hidden, false, "session header visible in sessions view");
  assert.equal(env.element("#view-bubble-label").textContent, "sessions");

  bubble.click();
  env.element("#view-menu-metrics").click();
  assert.equal(env.element("#metrics").hidden, false, "metrics panel shown");
  assert.equal(env.element("#view-bubble-label").textContent, "metrics");
  assert.equal(menu.hidden, true);

  bubble.click();
  env.element("#view-menu-flow").click();
  assert.equal(env.element("#flow-view").hidden, false, "flow panel shown");
  assert.equal(env.element("#view-bubble-label").textContent, "flow");
  assert.equal(menu.hidden, true);
});

test("outside click and Escape close the open narrow view menu", async () => {
  const env = await bootApp();
  // The harness creates elements on demand without static classes; mirror the
  // production classList so the closest() guards behave like the real DOM.
  const bubble = env.element("#view-bubble");
  bubble.className = "view-btn view-bubble";
  const menu = env.element("#view-menu");
  menu.className = "view-menu";

  // Outside click closes.
  bubble.click();
  assert.equal(menu.hidden, false, "menu open");
  env.document._fire("mousedown", { target: env.document.createElement("div") });
  assert.equal(menu.hidden, true, "outside click closes the menu");
  assert.equal(bubble.getAttribute("aria-expanded"), "false");

  // Mousedown on the bubble itself keeps it open (the toggle handler owns close).
  bubble.click();
  env.document._fire("mousedown", { target: bubble });
  assert.equal(menu.hidden, false, "bubble mousedown does not close the menu");

  // Mousedown inside the menu keeps it open.
  const item = env.element("#view-menu-flow");
  item.className = "view-btn";
  menu.append(item);
  env.document._fire("mousedown", { target: item });
  assert.equal(menu.hidden, false, "menu-internal mousedown does not close the menu");

  // Escape closes the menu instead of aborting the active stream.
  env.fireSessionEvent({ type: "agent_start" });
  env.document._fire("keydown", ESC);
  assert.equal(menu.hidden, true, "Escape closes the view menu");
  assert.equal(bubble.getAttribute("aria-expanded"), "false");
  assert.equal(env.abortCalls().length, 0, "Escape dismissed the menu rather than aborting");
});

// ── top-right utility/account dropdown (issue #879) ──

test("tb-menu opens and closes via its trigger with aria-expanded tracking", async () => {
  const env = await bootApp();
  const btn = env.element("#tb-menu-btn");
  const menu = env.element("#tb-menu");
  assert.equal(menu.hidden, true, "menu closed initially");
  btn.click();
  assert.equal(menu.hidden, false, "trigger click opens the menu");
  assert.equal(btn.getAttribute("aria-expanded"), "true");
  btn.click();
  assert.equal(menu.hidden, true, "trigger click closes the menu");
  assert.equal(btn.getAttribute("aria-expanded"), "false");
});

test("outside mousedown and Escape close the open tb-menu; Escape never aborts a live run", async () => {
  const env = await bootApp();
  // The harness creates elements on demand without static classes; mirror the
  // production classList so the closest() guards behave like the real DOM.
  const btn = env.element("#tb-menu-btn");
  btn.className = "chip tb-menu-btn";
  const menu = env.element("#tb-menu");
  menu.className = "tb-menu";

  // Outside click closes.
  btn.click();
  assert.equal(menu.hidden, false, "menu open");
  env.document._fire("mousedown", { target: env.document.createElement("div") });
  assert.equal(menu.hidden, true, "outside click closes the menu");
  assert.equal(btn.getAttribute("aria-expanded"), "false");

  // Mousedown on the trigger itself keeps it open (the toggle handler owns close).
  btn.click();
  env.document._fire("mousedown", { target: btn });
  assert.equal(menu.hidden, false, "trigger mousedown does not close the menu");

  // Mousedown inside the menu keeps it open.
  const item = env.element("#tb-settings");
  item.className = "view-btn";
  menu.append(item);
  env.document._fire("mousedown", { target: item });
  assert.equal(menu.hidden, false, "menu-internal mousedown does not close the menu");

  // Escape closes the menu instead of aborting the active stream.
  env.fireSessionEvent({ type: "agent_start" });
  env.document._fire("keydown", ESC);
  assert.equal(menu.hidden, true, "Escape closes the tb-menu");
  assert.equal(btn.getAttribute("aria-expanded"), "false");
  assert.equal(env.abortCalls().length, 0, "Escape dismissed the menu rather than aborting");
});

test("#tb-settings switches to the settings view and closes the menu", async () => {
  const env = await bootApp();
  env.element("#tb-menu-btn").click();
  assert.equal(env.element("#tb-menu").hidden, false, "menu open");
  env.element("#tb-settings").click();
  await drainMicrotasks();
  assert.equal(env.element("#tb-menu").hidden, true, "menu closed on selection");
  assert.equal(env.element("#tb-menu-btn").getAttribute("aria-expanded"), "false");
  assert.equal(env.element("#settings-view").hidden, false, "settings view shown");
  assert.equal(env.location.hash, "settings", "#settings hash set");
});

test("pending egress and K8s warning counts surface on the trigger dot and menu items", async () => {
  const zeroEnv = await bootApp({ egressGrants: { enabled: true, grants: [] } });
  await waitFor(() => zeroEnv.element("#tb-egress").hidden === false, { what: "egress chip painted" });
  assert.equal(zeroEnv.element("#tb-menu-dot").hidden, true, "dot stays hidden with zero pending");

  const pendingEnv = await bootApp({ egressGrants: { enabled: true, grants: [pendingEgressGrant] } });
  await waitFor(() => pendingEnv.element("#tb-menu-dot").hidden === false, { what: "pending egress arms the dot" });
  assert.equal(pendingEnv.element("#tb-egress").textContent, "egress (1)", "menu item shows the pending count");
  assert.equal(pendingEnv.element("#tb-egress").classList.contains("has-pending"), true, "pending warning tone on the menu item");

  const warnEnv = await bootApp({ k8sEventsResponse: keEnabled([keWarn()]) });
  await waitFor(() => warnEnv.element("#tb-menu-dot").hidden === false, { what: "K8s warnings arm the dot" });
  assert.equal(warnEnv.element("#tb-events").textContent, "events (1)", "menu item shows the warning count");
  assert.equal(warnEnv.element("#tb-events").classList.contains("has-warnings"), true, "warning tone on the menu item");
});

test("hookUtilityChipPaints resyncs the trigger dot once at install time", async () => {
  const env = await bootApp({ egressGrants: { enabled: true, grants: [] }, k8sEventsResponse: keEnabled([keWarn()]) });
  await waitFor(() => env.element("#tb-menu-dot").hidden === false, { what: "K8s warnings arm the dot" });
  // #880 review: a k8s repaint that commits before boot() installs the wrappers
  // never re-arms the dot on its own (the poll loop only runs while a surface
  // is open). Re-running the install must resync the dot from the chips' state
  // even when no wrapped paint runs.
  env.element("#tb-menu-dot").hidden = true;
  vm.runInContext("hookUtilityChipPaints()", env.context);
  assert.equal(env.element("#tb-menu-dot").hidden, false, "install-time repaint re-arms the dot");
  // And the other direction: with the warning cleared, the install disarms it.
  env.element("#tb-events").classList.remove("has-warnings");
  env.element("#tb-menu-dot").hidden = false;
  vm.runInContext("hookUtilityChipPaints()", env.context);
  assert.equal(env.element("#tb-menu-dot").hidden, true, "install-time repaint disarms the dot");
});

test("hookUtilityChipPaints wraps both paint functions at boot (issue #885)", async () => {
  const env = await bootApp();
  // The hook must actually hook: if either paint function is ever renamed or
  // scoped away, its trigger-dot tracking dies silently. Assert the wrap so
  // that regression fails CI instead.
  assert.equal(vm.runInContext("typeof paintEgressHeader", env.context), "function", "paintEgressHeader is a global function");
  assert.equal(vm.runInContext("typeof k8sEventsPaintChip", env.context), "function", "k8sEventsPaintChip is a global function");
  assert.equal(vm.runInContext("paintEgressHeader.__tbMenuHooked === true", env.context), true, "paintEgressHeader wrapped by the hook");
  assert.equal(vm.runInContext("k8sEventsPaintChip.__tbMenuHooked === true", env.context), true, "k8sEventsPaintChip wrapped by the hook");
  // And a missing paint function is a loud console.warn, not a silent no-op.
  const warns = vm.runInContext(`(() => {
    const warns = [];
    const realWarn = console.warn;
    const saved = globalThis.k8sEventsPaintChip;
    console.warn = (...args) => { warns.push(args.join(" ")); };
    try {
      globalThis.k8sEventsPaintChip = undefined; // simulate a rename/scope-away
      hookUtilityChipPaints();
    } finally {
      console.warn = realWarn;
      globalThis.k8sEventsPaintChip = saved;
    }
    return warns;
  })()`, env.context);
  assert.ok(warns.some((w) => w.includes("k8sEventsPaintChip") && w.includes("not a function")),
    `missing paint function triggers a console.warn, got: ${JSON.stringify(warns)}`);
});

test("tb-menu closes when activating the egress/events/theme items", async () => {
  const env = await bootApp({ egressGrants: { enabled: true, grants: [] }, k8sEventsResponse: keEnabled([]) });
  // #tb-theme toggles the palette AND closes the dropdown in one click.
  env.element("#tb-menu-btn").click();
  assert.equal(env.element("#tb-menu").hidden, false, "menu open");
  env.element("#tb-theme").click();
  assert.equal(env.element("#tb-menu").hidden, true, "#tb-theme closes the menu");
  assert.equal(env.element("#tb-menu-btn").getAttribute("aria-expanded"), "false");
  assert.equal(env.document.documentElement.getAttribute("data-theme"), "light", "theme toggle still applies");
  // #tb-egress opens the panel; the menu must not linger behind the backdrop.
  env.element("#tb-menu-btn").click();
  env.element("#tb-egress").click();
  await drainMicrotasks();
  assert.equal(env.element("#egress-modal").hidden, false, "egress panel opened");
  assert.equal(env.element("#tb-menu").hidden, true, "#tb-egress closes the menu");
  // #tb-events likewise.
  env.element("#tb-menu-btn").click();
  env.element("#tb-events").click();
  assert.equal(env.element("#k8s-events-modal").hidden, false, "events modal opened");
  assert.equal(env.element("#egress-modal").hidden, true, "shared backdrop switched to the events modal");
  assert.equal(env.element("#tb-menu").hidden, true, "#tb-events closes the menu");
});

test("Escape with an extension dialog open leaves it alone and does not abort", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "agent_start" });
  env.element("#dialog").hidden = false;
  env.document._fire("keydown", ESC);
  assert.equal(env.element("#dialog").hidden, false, "dialog untouched");
  assert.equal(env.abortCalls().length, 0);
});

test("Escape while not streaming does not abort", async () => {
  const env = await bootApp();
  env.document._fire("keydown", ESC);
  assert.equal(env.abortCalls().length, 0);
});

test("Escape with modifier keys does not abort or dismiss", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "agent_start" });
  env.element("#modal-backdrop").hidden = false;
  for (const mods of [{ ctrlKey: true }, { metaKey: true }, { altKey: true }]) {
    env.document._fire("keydown", { key: "Escape", preventDefault() {}, ...mods });
  }
  assert.equal(env.abortCalls().length, 0, "no abort with modifier keys");
  assert.equal(env.element("#modal-backdrop").hidden, false, "modal stays open with modifier keys");
});

test("Stop button with an extension dialog open does not abort", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "agent_start" });
  env.element("#dialog").hidden = false;
  env.element("#stop-btn").click();
  assert.equal(env.abortCalls().length, 0);
});

test("/abort slash command with an extension dialog open does not abort", async () => {
  const env = await bootApp();
  env.element("#dialog").hidden = false;
  const input = env.element("#input");
  input.value = "/abort";
  input._fire("keydown", ENTER);
  assert.equal(env.abortCalls().length, 0);
});

test("Stop button click still aborts when the dialog is closed again", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "agent_start" });
  env.element("#dialog").hidden = false;
  env.element("#stop-btn").click();
  assert.equal(env.abortCalls().length, 0, "blocked while the dialog is open");
  env.element("#dialog").hidden = true;
  env.element("#stop-btn").click();
  assert.equal(env.abortCalls().length, 1, "aborts once the dialog is closed");
});

test("/abort slash command sends cmd(\"abort\") and clears the input", async () => {
  const env = await bootApp();
  const input = env.element("#input");
  input.value = "/abort";
  input._fire("keydown", ENTER);
  assert.equal(env.abortCalls().length, 1);
  assert.equal(input.value, "", "input cleared after /abort");
});

test("/abort with extra args still sends cmd(\"abort\")", async () => {
  const env = await bootApp();
  const input = env.element("#input");
  input.value = "/abort extra args";
  input._fire("keydown", ENTER);
  assert.equal(env.abortCalls().length, 1);
});

// ── ARC live read-only sessions (issue #26) ──

const automatedMeta = {
  ...baseMeta,
  running: false,
  status: "active",
  session_kind: "review",
  session_name: "live-review",
};

const userMsg = (text) => ({ role: "user", content: [{ type: "text", text }] });

test("automated live session never connects the interactive proxy", async () => {
  const env = await bootApp({ metaOverride: automatedMeta });
  // Only the hub events EventSource may be created; the interactive
  // session EventSource /s/<id>/api/events must never start for ARC runs.
  assert.equal(env.eventSources.length, 1, "only the hub event stream should be open");
  assert.equal(env.eventSources[0].url, "/api/hub/events");
  assert.equal(env.element("#editor").hidden, true, "composer stays hidden for ARC sessions");
});

test("live automated session shows live read-only banner and offers Fork", async () => {
  const env = await bootApp({ metaOverride: automatedMeta });
  assert.equal(env.element("#archive-banner").hidden, false);
  assert.equal(
    env.element("#archive-msg").textContent,
    "Live CI session (read-only — updates automatically)."
  );
  const acts = env.element("#archive-actions").children.map((c) => c.textContent);
  assert.ok(acts.includes("Fork Session"), `expected Fork button, got ${JSON.stringify(acts)}`);
  assert.ok(!acts.includes("Rejoin Session"), "no Rejoin button for automated sessions");
});

// ── Cancel run for active automated CI sessions (issue #294) ──

const cancelRunMeta = {
  ...automatedMeta,
  session_kind: "write-branch",
  run_id: "4242",
};

function tbButton(env, text) {
  return findButtonByText(env.element("#tb-actions"), text);
}

test("topbar renders Cancel run only when all automated-run gates hold", async () => {
  const env = await bootApp({ meResponse: wipMe, metaOverride: cancelRunMeta });
  const btn = tbButton(env, "Cancel run");
  assert.ok(btn, "Cancel run present for an active automated session with write access");
  assert.ok((btn.className || "").split(/\s+/).includes("danger"), "styled as a danger button");

  // Declining the confirm must not POST.
  const declined = await bootApp({ meResponse: wipMe, metaOverride: cancelRunMeta, confirmAnswer: false });
  tbButton(declined, "Cancel run").click();
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(declined.cancelCalls().length, 0, "declined confirm posts nothing");
});

test("topbar omits Cancel run when any gate fails", async () => {
  const cases = [
    { what: "interactive kind", me: wipMe, meta: { ...cancelRunMeta, session_kind: "interactive" } },
    { what: "planner kind", me: wipMe, meta: { ...cancelRunMeta, session_kind: "planner" } },
    { what: "closed session", me: wipMe, meta: { ...cancelRunMeta, status: "closed" } },
    { what: "read-only auth", me: noWriteMe, meta: cancelRunMeta },
    { what: "missing run_id", me: wipMe, meta: { ...cancelRunMeta, run_id: undefined } },
    { what: "non-numeric run_id", me: wipMe, meta: { ...cancelRunMeta, run_id: "run-abc" } },
    { what: "missing repo", me: wipMe, meta: { ...cancelRunMeta, repo: "" } },
  ];
  for (const c of cases) {
    const env = await bootApp({ meResponse: c.me, metaOverride: c.meta });
    assert.equal(tbButton(env, "Cancel run"), null, `no Cancel run for ${c.what}`);
  }
});

test("Cancel run 202 disables the button as Cancelling… and an SSE close swaps it for Fork", async () => {
  const env = await bootApp({ meResponse: wipMe, metaOverride: cancelRunMeta });
  tbButton(env, "Cancel run").click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST" });
  assert.equal(env.cancelCalls()[0].method, "POST");
  assert.equal(env.cancelCalls()[0].url, "/api/sessions/sess_1/cancel");
  await waitFor(() => {
    const b = tbButton(env, "Cancelling…");
    return !!b && b.disabled === true;
  }, { what: "button to flip to a disabled Cancelling… label" });
  assert.equal(tbButton(env, "Cancel run"), null, "pre-cancel label gone");
  // The notice is a transient toast (outside the transcript), so repaints
  // of the session view cannot wipe it before the user sees it.
  assert.ok(textTree(env.element("#toast-stack")).includes("Cancel requested for run #4242"), "info toast shown");

  // The hub reporting the session closed repaints the topbar: Fork replaces
  // the Cancelling… button, and the refreshAutomatedTranscript re-render
  // leaves the toast intact.
  env.fireSessionEvent({ type: "session_updated", session: { ...cancelRunMeta, status: "closed", running: false, updated_at: "2025-01-01T00:00:10Z", ended_at: "2025-01-01T00:00:10Z", end_reason: "completed" } });
  await waitFor(() => !!tbButton(env, "Fork"), { what: "Fork button after close" });
  assert.equal(tbButton(env, "Cancelling…"), null, "Cancelling… button replaced by the closed repaint");
  assert.ok(textTree(env.element("#toast-stack")).includes("Cancel requested for run #4242"), "toast survives the closed-session transcript refresh");
});

test("Cancel run 200 finalized_stale refreshes to the closed state and toasts the notice outside the transcript", async () => {
  const env = await bootApp({ meResponse: wipMe, metaOverride: cancelRunMeta, cancelStatus: 200 });
  tbButton(env, "Cancel run").click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST" });
  // Same refresh pattern as closeSessionById: the session list reloads and
  // the session is re-selected, painting the closed topbar (Fork). The
  // notice is a toast, so the selectSession clearTranscript() cannot wipe it.
  await waitFor(() => !!tbButton(env, "Fork"), { what: "topbar repaint as closed" });
  assert.ok(
    env.calls.some((c) => c.url === "/api/sessions" && (!c.method || c.method === "GET")),
    "session list reloaded via loadSessions()");
  assert.equal(tbButton(env, "Cancel run"), null, "no Cancel run once closed");
  assert.ok(
    textTree(env.element("#toast-stack")).includes("Run already ended on GitHub"),
    "stale-run toast shown and surviving the transcript clear");
});

test("Cancel run 200 finalized_stale releases the lock and toasts when the post-cancel refresh fails", async () => {
  // Review #295: the 200 (finalized_stale) refreshes must be guarded — if a
  // transient loadSessions()/selectSession() fetch rejects after the hub
  // already finalized the run, the exception must not escape
  // cancelAutomatedSession: the optimistic "Cancelling…" lock has to be
  // released (not stranded until CANCEL_LOCK_TIMEOUT_MS) and an error toast
  // shown instead.
  const env = await bootApp({ meResponse: wipMe, metaOverride: cancelRunMeta, cancelStatus: 200, cancelRefreshFail: true });
  tbButton(env, "Cancel run").click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST" });
  await waitFor(() => textTree(env.element("#toast-stack")).includes("refresh failed"), { what: "refresh-failure toast" });
  assert.equal(tbButton(env, "Cancelling…"), null, "button not stranded on Cancelling… after the guarded refresh failure");
  assert.ok(tbButton(env, "Fork"), "topbar repaints the closed session instead of a stuck Cancelling… lock");
});

test("Cancel run error toasts the hub message outside the transcript and leaves the button retryable", async () => {
  const env = await bootApp({
    meResponse: wipMe,
    metaOverride: cancelRunMeta,
    cancelStatus: 403,
    cancelErrorMsg: "github app lacks actions:write scope",
  });
  const btn = tbButton(env, "Cancel run");
  btn.click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST" });
  // The error is a toast (outside the transcript) so it is visible in the
  // factory/board view and survives transcript repaints (issue #294 review).
  await waitFor(() => textTree(env.element("#toast-stack")).includes("github app lacks actions:write scope"), { what: "error toast" });
  assert.ok(
    textTree(env.element("#toast-stack")).includes("cancel failed: github app lacks actions:write scope"),
    "error toast carries the hub error message");
  assert.ok(
    !textTree(env.element("#transcript")).includes("cancel failed"),
    "error is not appended to the transcript");
  const again = tbButton(env, "Cancel run");
  assert.ok(again, "Cancel run button still present after an error");
  assert.equal(again.disabled, false, "button stays enabled for a retry");
});

test("topbar Cancel run locks optimistically in flight so a double-click posts once", async () => {
  // Review #295: the topbar button must lock synchronously on click (the
  // same pattern the board card timeline uses) — between confirm() and the
  // 202 arriving the button is already disabled "Cancelling…", so a
  // double-click cannot fire a duplicate POST /cancel.
  const env = await bootApp({ meResponse: wipMe, metaOverride: cancelRunMeta });
  const btn = tbButton(env, "Cancel run");
  btn.click();
  assert.equal(btn.disabled, true, "button disabled synchronously on click, before the 202");
  assert.equal(btn.textContent, "Cancelling…", "label flips synchronously on click");
  btn.click(); // double-click while the first request is in flight
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST" });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(env.cancelCalls().length, 1, "double-click posts /cancel exactly once");
});

test("topbar Cancel run reverts the optimistic lock to a retryable button on error", async () => {
  // The rejected path must release the optimistic cancellingSessions lock so
  // the same button returns to an enabled "Cancel run" (no repaint needed).
  const env = await bootApp({
    meResponse: wipMe,
    metaOverride: cancelRunMeta,
    cancelStatus: 403,
    cancelErrorMsg: "nope",
  });
  const btn = tbButton(env, "Cancel run");
  btn.click();
  assert.equal(btn.disabled, true, "button locked optimistically on click");
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST" });
  await waitFor(() => textTree(env.element("#toast-stack")).includes("cancel failed: nope"), { what: "error toast" });
  assert.equal(btn.disabled, false, "same button element re-enabled after rejection");
  assert.equal(btn.textContent, "Cancel run", "label reverted to the retryable one");
  btn.click(); // retry must go through again
  await waitFor(() => env.cancelCalls().length === 2, { what: "retry cancel POST" });
});

test("Cancelling… lock times out when the closed repaint never arrives and returns the button to retryable", async () => {
  // Dropped SSE / hub restart / stuck archiver: the 202 lock must not disable
  // the button forever; after the (test-shrunk) timeout it repaints as a
  // retryable "Cancel run" and the timeout itself never re-POSTs.
  const env = await bootApp({ meResponse: wipMe, metaOverride: cancelRunMeta, cancelLockMs: 20 });
  tbButton(env, "Cancel run").click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST" });
  await waitFor(() => {
    const b = tbButton(env, "Cancelling…");
    return !!b && b.disabled === true;
  }, { what: "button to flip to a disabled Cancelling… label" });
  await waitFor(() => {
    const b = tbButton(env, "Cancel run");
    return !!b && b.disabled === false;
  }, { what: "lock timeout to release the button" });
  assert.equal(env.cancelCalls().length, 1, "lock timeout does not re-POST /cancel");
});

// Board card timeline (renderCardTimeline → renderCardSessionRun) mirrors the
// same gates and delegates to app.js's shared cancelAutomatedSession.
const ciSession = (patch = {}) => ({
  session_id: "sess_ci", session_name: "ci-run", session_kind: "write-branch",
  status: "active", running: false, repo: "alpha/repo", run_id: "8675309",
  started_at: "2025-01-05T01:00:00Z", updated_at: "2025-01-05T01:30:00Z", ended_at: "",
  turns: 2, tool_calls: 4,
  ...patch,
});

const cancelRunCard = (session) => ({
  generated_at: "2025-01-05T00:00:00Z",
  github_configured: true,
  cards: [{
    repo: "alpha/repo",
    issue_number: 99,
    issue: { number: 99, state: "open", closed_at: "", labels: [], html_url: "https://github.com/alpha/repo/issues/99" },
    pr_number: 0,
    pr: null,
    checks: [],
    main_build: null,
    policy: null,
    sessions: [session],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  }],
});

async function bootCancelRunCardDetail(opts = {}) {
  const boardResponse = opts.boardResponse !== undefined ? opts.boardResponse : cancelRunCard(ciSession());
  const env = await bootApp({ storedView: "factory", boardResponse, ...opts });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "card detail to render" });
  return env;
}

test("card timeline shows Cancel run under the same gates and dispatches the shared cancel POST", async () => {
  const env = await bootCancelRunCardDetail({ meResponse: wipMe });
  const detail = findChildrenByClass(env.element("#board"), "card-detail")[0];
  assert.ok(findButtonByText(detail, "Cancel run"), "Cancel run rendered for the active automated run");
  assert.ok(findButtonByText(detail, "Open transcript →"), "Open transcript button unaffected");
  findButtonByText(detail, "Cancel run").click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST from the card timeline" });
  assert.equal(env.cancelCalls()[0].method, "POST");
  assert.equal(env.cancelCalls()[0].url, "/api/sessions/sess_ci/cancel");
});

test("card timeline Cancel run locks into Cancelling… after a 202 and does not re-POST", async () => {
  const env = await bootCancelRunCardDetail({ meResponse: wipMe });
  const detail = findChildrenByClass(env.element("#board"), "card-detail")[0];
  const btn = findButtonByText(detail, "Cancel run");
  btn.click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST from the card timeline" });
  // After the accepted (202) response the button is locked as a disabled
  // "Cancelling…"; a second click must not POST /cancel again.
  await waitFor(() => findButtonByText(detail, "Cancelling…") != null, { what: "Cancelling… label on the card button" });
  const cancelling = findButtonByText(detail, "Cancelling…");
  assert.equal(cancelling.disabled, true, "card button disabled after 202");
  cancelling.click();
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(env.cancelCalls().length, 1, "second click on a Cancelling… button posts nothing");
});

test("board card Cancel run locks the id synchronously so an in-flight board repaint cannot duplicate the POST", async () => {
  // Review #295: the card button used to lock only its local element until
  // the 202 arrived; a repaint in that in-flight window (e.g. a debounced
  // board_updated refresh re-rendering the open card) rebuilt the card with
  // a fresh enabled "Cancel run". The handler now adds the id to
  // cancellingSessions synchronously on click, so the rebuilt button must
  // also render as a disabled "Cancelling…" and a second click cannot
  // re-POST /cancel.
  const env = await bootCancelRunCardDetail({ meResponse: wipMe });
  env.holdCancel(); // keep the first cancel POST in flight
  let detail = findChildrenByClass(env.element("#board"), "card-detail")[0];
  const btn = findButtonByText(detail, "Cancel run");
  btn.click();
  assert.equal(btn.disabled, true, "card button disabled synchronously on click, before the 202");
  assert.equal(btn.textContent, "Cancelling…", "card label flips synchronously on click");
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST in flight" });
  // Debounced board_updated refresh re-renders the open card detail while
  // the first POST is still pending.
  env.fireHubEvent({ type: "board_updated" });
  await waitFor(() => {
    detail = findChildrenByClass(env.element("#board"), "card-detail")[0];
    return !!findButtonByText(detail, "Cancelling…");
  }, { what: "repainted card button to render the locked state" });
  const repainted = findButtonByText(detail, "Cancelling…");
  assert.equal(repainted.disabled, true, "repainted card button is locked while the POST is in flight");
  repainted.click();
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(env.cancelCalls().length, 1, "repainted button cannot duplicate the in-flight POST");
  env.releaseCancel();
  await waitFor(() => textTree(env.element("#toast-stack")).includes("Cancel requested"), { what: "202 toast after release" });
  assert.equal(env.cancelCalls().length, 1, "exactly one POST /cancel for the whole interaction");
});

test("card timeline Cancelling… lock times out and restores the retryable button", async () => {
  // Same lock-release path as the topbar: after the (test-shrunk) timeout the
  // board repaints and the card button returns to "Cancel run", retryable.
  const env = await bootCancelRunCardDetail({ meResponse: wipMe, cancelLockMs: 20 });
  const detail = findChildrenByClass(env.element("#board"), "card-detail")[0];
  findButtonByText(detail, "Cancel run").click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST from the card timeline" });
  await waitFor(() => findButtonByText(detail, "Cancelling…") != null, { what: "Cancelling… label on the card button" });
  await waitFor(() => {
    // The repaint rebuilds the detail, so re-fetch it each poll.
    const d = findChildrenByClass(env.element("#board"), "card-detail")[0];
    const b = d && findButtonByText(d, "Cancel run");
    return !!b && b.disabled === false;
  }, { what: "lock timeout to restore the card button" });
  assert.equal(env.cancelCalls().length, 1, "lock timeout does not re-POST /cancel");
});

test("card timeline Cancel run returns to the retryable label after a rejected request", async () => {
  const env = await bootCancelRunCardDetail({
    meResponse: wipMe,
    boardResponse: cancelRunCard(ciSession()),
    cancelStatus: 403,
    cancelErrorMsg: "github app lacks actions:write scope",
  });
  const detail = findChildrenByClass(env.element("#board"), "card-detail")[0];
  const btn = findButtonByText(detail, "Cancel run");
  btn.click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST from the card timeline" });
  await waitFor(() => findButtonByText(detail, "Cancel run") != null, { what: "button restored after the error" });
  const again = findButtonByText(detail, "Cancel run");
  assert.equal(again.disabled, false, "card button stays retryable after an error");
});

test("card timeline Cancel run 200 finalized_stale repaints the board instead of leaving Cancelling… on the card", async () => {
  // Review #295: loadSessions() only repaints the sidebar and selectSession()
  // leaves the factory view, so cancelAutomatedSession's 200 path must also
  // re-render the board — otherwise the clicked card keeps its optimistically
  // disabled "Cancelling…" button after the run is already closed hub-side.
  // Use the env's boot session id so the post-cancel selectSession(id) refetch
  // of /api/sessions/{id} resolves to the (now closed) mocked meta.
  const closedBoard = cancelRunCard(ciSession({ session_id: "sess_1", status: "closed", running: false, ended_at: "2025-01-05T02:00:00Z" }));
  const env = await bootCancelRunCardDetail({
    meResponse: wipMe,
    cancelStatus: 200,
    boardResponse: cancelRunCard(ciSession({ session_id: "sess_1" })),
    closedBoardResponse: closedBoard,
  });
  const detail = findChildrenByClass(env.element("#board"), "card-detail")[0];
  const before = env.boardCalls();
  findButtonByText(detail, "Cancel run").click();
  await waitFor(() => env.cancelCalls().length === 1, { what: "cancel POST from the card timeline" });
  await waitFor(() => env.boardCalls() > before, { what: "board repaint after the finalized_stale refresh" });
  assert.equal(
    findButtonByText(env.element("#board"), "Cancelling…"), null,
    "repainted board carries no stale Cancelling… button");
  assert.equal(
    findButtonByText(env.element("#board"), "Cancel run"), null,
    "repainted board shows the closed run (no cancel button)");
  assert.ok(
    textTree(env.element("#toast-stack")).includes("Run already ended on GitHub"),
    "stale-run toast still shown after the repaint");
});

test("card timeline omits Cancel run when any gate fails", async () => {
  const cases = [
    { what: "closed session", me: wipMe, session: ciSession({ status: "closed" }) },
    { what: "interactive kind", me: wipMe, session: ciSession({ session_kind: "interactive" }) },
    { what: "planner kind", me: wipMe, session: ciSession({ session_kind: "planner" }) },
    { what: "missing run_id", me: wipMe, session: ciSession({ run_id: "" }) },
    { what: "non-numeric run_id", me: wipMe, session: ciSession({ run_id: "run-x" }) },
    { what: "missing repo", me: wipMe, session: ciSession({ repo: "" }) },
    { what: "read-only auth", me: noWriteMe, session: ciSession() },
  ];
  for (const c of cases) {
    const env = await bootCancelRunCardDetail({ meResponse: c.me, boardResponse: cancelRunCard(c.session) });
    const detail = findChildrenByClass(env.element("#board"), "card-detail")[0];
    assert.equal(findButtonByText(detail, "Cancel run"), null, `no Cancel run for ${c.what}`);
    assert.ok(findButtonByText(detail, "Open transcript →"), `timeline still rendered for ${c.what}`);
  }
});

test("session_updated refreshes the transcript and swaps the banner on active→closed", async () => {
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [
      { messages: [userMsg("turn one")] },
      { messages: [userMsg("turn one"), { role: "assistant", content: [{ type: "text", text: "turn two" }] }] },
    ],
  });
  const transcriptCalls = () => env.calls.filter((c) => c.url.endsWith("/transcript")).length;
  const before = transcriptCalls();

  // In-progress update: transcript is re-fetched and re-rendered.
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 50));
  assert.ok(transcriptCalls() > before, "transcript re-fetched on session_updated");
  assert.equal(
    env.element("#archive-msg").textContent,
    "Live CI session (read-only — updates automatically).",
    "banner unchanged while the session stays active"
  );

  // Finalization: banner flips to the archived state.
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, status: "closed", updated_at: "2025-01-01T00:00:10Z", ended_at: "2025-01-01T00:00:10Z", end_reason: "completed" } });
  assert.equal(
    env.element("#archive-msg").textContent,
    "Read-only archived session (0 running daemons). Fork to continue in a new session."
  );
  const acts = env.element("#archive-actions").children.map((c) => c.textContent);
  assert.ok(acts.includes("Fork Session"), `expected Fork button, got ${JSON.stringify(acts)}`);
});

// ── Issue #770: preserve expand state across automated transcript refreshes ──

const ciToolMsg = {
  role: "assistant",
  timestamp: 1735689600000,
  content: [
    { type: "thinking", thinking: "pondering the plan" },
    { type: "toolCall", id: "call_1", name: "bash", arguments: { command: "echo hi" } },
  ],
};
const ciToolResult = { role: "toolResult", toolCallId: "call_1", content: [{ type: "text", text: "hi" }] };
// Dedupe by element identity: FakeElement.append() uses real-DOM move
// semantics (re-appending splices the node out of its old parent), so this
// detects duplicated *rendered cells* rather than relying on push-only
// semantics.
const uniqueCells = (env, cls) => [...new Set(findChildrenByClass(env.element("#transcript"), cls))];
const toolCell = (env) => uniqueCells(env, "tool")[0];
const thinkingCell = (env) => uniqueCells(env, "thinking")[0];

test("automated session_updated refresh preserves expanded thinking and tool cells", async () => {
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [{ messages: [userMsg("turn one"), ciToolMsg, ciToolResult] }],
  });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(uniqueCells(env, "tool").length, 1, "boot rendered the tool cell");
  assert.equal(uniqueCells(env, "thinking").length, 1, "boot rendered the thinking cell");
  // Expand both cells (clicking the head toggles .open).
  toolCell(env).children[0].click();
  thinkingCell(env).children[0].click();
  assert.equal(toolCell(env).classList.contains("open"), true);
  assert.equal(thinkingCell(env).classList.contains("open"), true);

  const before = env.calls.filter((c) => c.url.endsWith("/transcript")).length;
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 50));
  assert.ok(env.calls.filter((c) => c.url.endsWith("/transcript")).length > before, "transcript re-fetched on session_updated");
  assert.equal(uniqueCells(env, "tool").length, 1, "rebuild rendered one tool cell");
  assert.equal(uniqueCells(env, "thinking").length, 1, "rebuild rendered one thinking cell");
  assert.equal(toolCell(env).classList.contains("open"), true, "tool cell stays expanded after the rebuild");
  assert.equal(thinkingCell(env).classList.contains("open"), true, "thinking cell stays expanded after the rebuild");

  // A closed cell must not reopen on the next rebuild (openCellKeys tracks closes too).
  toolCell(env).children[0].click();
  assert.equal(toolCell(env).classList.contains("open"), false);
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:06Z" } });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(toolCell(env).classList.contains("open"), false, "closed cell stays closed across rebuilds");
});

test("switching sessions clears openCellKeys so bare tool-call ids never leak across sessions", async () => {
  const secondMeta = { session_id: "sess_2", session_name: "second-review", running: false, status: "active", session_kind: "review" };
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [{ messages: [userMsg("turn one"), ciToolMsg, ciToolResult] }],
    secondMeta,
    // sess_2 carries its own tool call with the SAME bare id "call_1"
    // (fake-pi.mjs-style sequential ids collide across sessions).
    transcriptBodiesById: {
      sess_2: [{ messages: [userMsg("turn two"), ciToolMsg, ciToolResult] }],
    },
  });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(uniqueCells(env, "tool").length, 1, "boot rendered sess_1's tool cell");
  toolCell(env).children[0].click();
  assert.equal(toolCell(env).classList.contains("open"), true, "sess_1's 'call_1' expanded");

  // Switch to sess_2: its 'call_1' must NOT auto-expand from sess_1's state.
  vm.runInContext("selectSession('sess_2', true)", env.context);
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_2", "switched to sess_2");
  assert.equal(uniqueCells(env, "tool").length, 1, "sess_2 rendered its tool cell");
  assert.equal(toolCell(env).classList.contains("open"), false, "sess_2's 'call_1' must not auto-expand from sess_1's open state");

  // Switching back must not resurrect the stale open state either.
  vm.runInContext("selectSession('sess_1', true)", env.context);
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(toolCell(env).classList.contains("open"), false, "switching back does not resurrect the stale open state");

  // Same-session automated refreshes still preserve open state (rebuild
  // preservation is untouched by the switch-clear).
  toolCell(env).children[0].click();
  assert.equal(toolCell(env).classList.contains("open"), true, "re-expanded within sess_1");
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(toolCell(env).classList.contains("open"), true, "same-session refresh still preserves open state");
});

test("automated refresh preserves the tool-body scroll offset across the rebuild", async () => {
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [{ messages: [userMsg("turn one"), ciToolMsg, ciToolResult] }],
  });
  await new Promise((r) => setTimeout(r, 50));
  const body = findChildrenByClass(toolCell(env), "tool-body")[0];
  const pre = body.children.find((c) => c.tagName === "PRE");
  assert.ok(pre, "tool output pre rendered");
  pre.scrollTop = 42; // simulate a reader scrolled through the output

  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 50));

  // The rebuild recreates the tool DOM (clearTranscript drops T.tools), so
  // the restored scrollTop lives on a NEW pre element.
  const rebuilt = findChildrenByClass(toolCell(env), "tool-body")[0];
  const rebuiltPre = rebuilt.children.find((c) => c.tagName === "PRE");
  assert.ok(rebuiltPre, "rebuilt tool output pre rendered");
  assert.equal(rebuiltPre.scrollTop, 42, "tool-body scrollTop preserved across the rebuild");
});

// ── Issue #771: keep the latest in-flight tool cell inspectable ──

// An archived transcript whose LAST assistant message carries a toolCall but
// no toolResult yet — the flush-lag state a live CI watcher sees.
const ciPendingToolMsg = {
  role: "assistant",
  timestamp: 1735689600000,
  content: [{ type: "toolCall", id: "call_9", name: "bash", arguments: { command: "make build" } }],
};

test("in-flight tool cell keeps live partial output, stays expandable and copyable across the archive replay", async () => {
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [{ messages: [userMsg("turn one"), ciPendingToolMsg] }],
  });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(uniqueCells(env, "tool").length, 1, "boot rendered the in-flight tool cell");

  // Live SSE delivers a start plus partial output (the session EventSource
  // path for an active automated session).
  vm.runInContext(`
    handleEvent({ type: "tool_execution_start", toolCallId: "call_9", toolName: "bash", args: { command: "make build" } });
    handleEvent({ type: "tool_execution_update", toolCallId: "call_9", partialResult: "compiling...\\nlinking...\\n" });
  `, env.context);
  await new Promise((r) => setTimeout(r, 20));

  // Flush refresh: the archived transcript now has the toolCall but still no
  // toolResult, so the archive replay alone would rebuild an empty cell.
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 50));

  assert.ok(env.calls.filter((c) => c.url.endsWith("/transcript")).length > 0, "refresh re-fetched the transcript");
  const tool = toolCell(env);
  assert.ok(tool, "tool cell re-rendered after the replay");
  const t = vm.runInContext('T.tools.get("call_9")', env.context);
  assert.ok(t, "tool view retained by call id");
  assert.equal(t.status, "running", "cell still marked running (no toolResult in the archive yet)");
  assert.ok(t.output.includes("compiling..."), "partial output survived the archive rebuild");

  const head = findChildrenByClass(tool, "tool-head")[0];
  const copy = findChildrenByClass(head, "mini-btn")[0];
  assert.ok(copy, "tool head carries a copy button");
  assert.equal(copy.hidden, false, "copy button visible for live partial output");
  copy.click();
  await waitFor(() => copy.title === "copied", { what: "tool copy confirms" });
  assert.ok(env.clipboardWrites.some((w) => w.includes("linking...")), "copy payload carries the partial output");

  // Expanding the head reveals the partial output (never a no-op).
  head.click();
  assert.equal(tool.classList.contains("open"), true, "head toggles the cell open");
  const body = findChildrenByClass(tool, "tool-body")[0];
  const pre = body.children.find((c) => c.tagName === "PRE");
  assert.ok(pre, "expanded body renders the output pre");
  assert.ok(pre.textContent.includes("compiling...\nlinking..."), "expanded body shows the partial output");
  const tail = findChildrenByClass(tool, "tool-tail")[0];
  assert.ok(tail.textContent.includes("linking..."), "collapsed tail shows the latest partial line");
});

test("tool cell with no known output shows an explicit running placeholder on expand, copy stays hidden", async () => {
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [{ messages: [userMsg("turn one"), ciPendingToolMsg] }],
  });
  await new Promise((r) => setTimeout(r, 50));
  const tool = toolCell(env);
  const head = findChildrenByClass(tool, "tool-head")[0];
  const copy = findChildrenByClass(head, "mini-btn")[0];
  assert.equal(copy.hidden, true, "copy stays hidden when the tool truly has no output");
  head.click();
  assert.equal(tool.classList.contains("open"), true, "head toggle is not a no-op");
  const body = findChildrenByClass(tool, "tool-body")[0];
  assert.ok(textTree(body).includes("running…"), "expanded pending cell shows the running placeholder body");
});

test("automated refresh skips the rebuild when the archive snapshot is staler (shorter)", async () => {
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [
      { messages: [userMsg("turn one"), { role: "assistant", content: [{ type: "text", text: "turn two" }] }] },
      // Stale flush: the archived JSONL lags and holds fewer messages.
      { messages: [userMsg("turn one")] },
      // A fresher, longer snapshot on the next refresh.
      { messages: [userMsg("turn one"), { role: "assistant", content: [{ type: "text", text: "turn two" }] }, userMsg("turn three")] },
    ],
  });
  await new Promise((r) => setTimeout(r, 50));
  assert.ok(textTree(env.element("#transcript")).includes("turn two"), "boot rendered");

  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 50));
  const tree = textTree(env.element("#transcript"));
  assert.ok(tree.includes("turn two"), `staler shorter snapshot must not regress the view, got: ${tree}`);

  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:06Z" } });
  await new Promise((r) => setTimeout(r, 50));
  const tree2 = textTree(env.element("#transcript"));
  assert.ok(tree2.includes("turn three"), `fresher longer snapshot must render, got: ${tree2}`);
});

test("automated transcript refresh defers while a text selection is active", async () => {
  const env = await bootApp({ metaOverride: automatedMeta, transcriptResponses: [{ messages: [userMsg("turn one")] }] });
  await new Promise((r) => setTimeout(r, 50));
  const calls = () => env.calls.filter((c) => c.url.endsWith("/transcript")).length;
  const before = calls();
  // The fake DOM has no selection API; install one whose anchor sits inside
  // #transcript so hasTranscriptSelection() sees an active selection.
  vm.runInContext(`document.getSelection = () => ({ rangeCount: 1, isCollapsed: false, anchorNode: document.querySelector("#transcript").children[0] });`, env.context);
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(calls(), before, "no transcript fetch while a selection is active");
  // Clearing the selection lets the next session_updated refresh proceed.
  vm.runInContext(`document.getSelection = () => ({ rangeCount: 1, isCollapsed: true, anchorNode: null });`, env.context);
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:06Z" } });
  await new Promise((r) => setTimeout(r, 50));
  assert.ok(calls() > before, "refresh resumes once the selection is cleared");
});

test("automated transcript refresh re-checks the selection after the fetch resolves (TOCTOU)", async () => {
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [
      { messages: [userMsg("turn one")] },
      // Fresher, longer snapshot the refresh would render if it completed.
      { messages: [userMsg("turn one"), { role: "assistant", content: [{ type: "text", text: "turn two" }] }] },
    ],
  });
  await new Promise((r) => setTimeout(r, 50));
  assert.ok(textTree(env.element("#transcript")).includes("turn one"), "boot rendered");

  // Hold the refresh's transcript fetch in flight.
  env.holdTranscripts();
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 20));

  // The user starts a selection WHILE the archive fetch is in flight; the
  // post-fetch re-check must skip the rebuild so the selection survives.
  vm.runInContext(`document.getSelection = () => ({ rangeCount: 1, isCollapsed: false, anchorNode: document.querySelector("#transcript").children[0] });`, env.context);
  env.releaseTranscripts();
  await new Promise((r) => setTimeout(r, 50));

  const tree = textTree(env.element("#transcript"));
  assert.ok(!tree.includes("turn two"), `in-flight selection must skip the rebuild, got: ${tree}`);
  assert.ok(tree.includes("turn one"), "existing render untouched");
  assert.equal(vm.runInContext("renderedTranscriptCounts.get('sess_1')", env.context), 1,
    "renderTranscriptMessages must not run (render count still the boot snapshot)");
});

test("session_updated paints the metrics chip for an automated session carrying resource_summary", async () => {
  const env = await bootApp({ metaOverride: automatedMeta });
  // Issue #228: the uptime chip is visible from boot even without a
  // resource_summary; only the summary parts wait for the SSE update.
  assert.equal(env.element("#f-metrics").hidden, false, "uptime chip shows at boot without resource_summary");
  assert.match(env.element("#f-metrics").textContent, /^⏱ /, "uptime-only chip before resource_summary arrives");
  assert.ok(!/peak /.test(env.element("#f-metrics").textContent), "no summary parts before resource_summary");
  env.fireSessionEvent({
    type: "session_updated",
    session: {
      ...automatedMeta,
      updated_at: "2025-01-01T00:00:05Z",
      resource_summary: { cpu_sec: 42.1, throttled_sec: 2.3, peak_mem_bytes: Math.round(1.4 * 1024 * 1024 * 1024), peak_disk_bytes: Math.round(1.8 * 1024 * 1024 * 1024), peak_pids: 18, peak_threads: 30 },
    },
  });
  await new Promise((r) => setTimeout(r, 50));
  const chip = env.element("#f-metrics");
  assert.equal(chip.hidden, false, "chip is visible after resource_summary session_updated");
  assert.match(chip.textContent, /peak 1\.4Gi/);
  assert.match(chip.textContent, /42\.1s CPU/);
  assert.match(chip.textContent, /18p$/);
  assert.equal(env.metricsCalls().length, 0, "no live poller fetch for automated sessions");
});

test("session_updated with closed status keeps the metrics chip visible/updated", async () => {
  const env = await bootApp({ metaOverride: automatedMeta });
  env.fireSessionEvent({
    type: "session_updated",
    session: { ...automatedMeta, resource_summary: { cpu_sec: 12.5, peak_mem_bytes: Math.round(1.0 * 1024 * 1024 * 1024), peak_pids: 9 } },
  });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(env.element("#f-metrics").hidden, false, "chip visible for the open automated session");

  env.fireSessionEvent({
    type: "session_updated",
    session: { ...automatedMeta, status: "closed", updated_at: "2025-01-01T00:00:10Z", ended_at: "2025-01-01T00:00:10Z", end_reason: "completed", resource_summary: { cpu_sec: 42.1, throttled_sec: 2.3, peak_mem_bytes: Math.round(1.4 * 1024 * 1024 * 1024), peak_disk_bytes: Math.round(1.8 * 1024 * 1024 * 1024), peak_pids: 18, peak_threads: 30 } },
  });
  await new Promise((r) => setTimeout(r, 50));
  const chip = env.element("#f-metrics");
  assert.equal(chip.hidden, false, "chip stays visible after active→closed transition");
  assert.match(chip.textContent, /peak 1\.4Gi/);
  assert.match(chip.textContent, /42\.1s CPU/);
  assert.match(chip.textContent, /18p$/);
});

// ── live CI session uptime (issue #228) ──

const isoAgo = (ms) => new Date(Date.now() - ms).toISOString();
const metricsRows = (env) => findChildrenByClass(env.element("#metrics-popover"), "metrics-row");
const runningTimeRow = (env) => metricsRows(env).find((r) => r.children[0] && r.children[0].textContent === "Running time");

test("live automated session shows a running time that ticks forward without resource_summary", async () => {
  const env = await bootApp({ metaOverride: { ...automatedMeta, started_at: isoAgo(5 * 60 * 1000) } });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "uptime chip" });
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /^⏱ 5m0\d+s/, "uptime shown without a resource_summary");
  assert.ok(!/peak /.test(chip.textContent), "uptime-only chip has no summary parts");
  assert.equal(env.metricsCalls().length, 0, "no live poller fetch for automated sessions");
  const before = chip.textContent;
  await new Promise((r) => setTimeout(r, 1300));
  assert.notEqual(chip.textContent, before, "uptime ticks forward locally with no network updates");
});

test("closed automated session shows the static run time ended_at − started_at", async () => {
  const env = await bootApp({
    metaOverride: { ...automatedMeta, running: false, status: "closed", started_at: "2025-01-01T00:00:00Z", ended_at: "2025-01-01T00:12:34Z" },
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "uptime chip" });
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /⏱ 12m34s/, "static total run time on the chip");
  const before = chip.textContent;
  await new Promise((r) => setTimeout(r, 1200));
  assert.equal(chip.textContent, before, "closed run time does not tick");
});

test("active→closed SSE transition swaps the ticking uptime for the static total", async () => {
  const env = await bootApp({ metaOverride: { ...automatedMeta, started_at: isoAgo(60 * 1000) } });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "uptime chip" });
  const before = env.element("#f-metrics").textContent;
  await new Promise((r) => setTimeout(r, 1300));
  assert.notEqual(env.element("#f-metrics").textContent, before, "live uptime ticks while active");
  env.fireSessionEvent({
    type: "session_updated",
    session: { ...automatedMeta, started_at: isoAgo(125 * 1000), ended_at: new Date().toISOString(), status: "closed", end_reason: "completed" },
  });
  await new Promise((r) => setTimeout(r, 50));
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /⏱ 2m0\ds/, "static total after close");
  const staticText = chip.textContent;
  await new Promise((r) => setTimeout(r, 1200));
  assert.equal(chip.textContent, staticText, "no ticking after the session leaves active");
});

test("deadline_at pairs the uptime with the budget and warn styling near the deadline", async () => {
  const start = Date.now() - 26 * 60 * 1000; // 26m of a 30m budget → 87% used
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      started_at: new Date(start).toISOString(),
      deadline_at: new Date(start + 30 * 60 * 1000).toISOString(),
    },
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "uptime chip" });
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /⏱ 26m0\d+s of 30m00s/, "paired uptime / deadline budget");
  assert.ok(chip.classList.contains("warn"), "warn highlight at ≥80% of the budget");
});

test("a past deadline_at is flagged as fail on the chip", async () => {
  const start = Date.now() - 31 * 60 * 1000; // 31m against a 30m deadline
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      started_at: new Date(start).toISOString(),
      deadline_at: new Date(start + 30 * 60 * 1000).toISOString(),
    },
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "uptime chip" });
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /of 30m00s/, "paired budget after the deadline passed");
  assert.ok(chip.classList.contains("fail"), "fail highlight past the deadline");
});

test("automated session metadata without deadline_at shows no deadline pair", async () => {
  const env = await bootApp({ metaOverride: { ...automatedMeta, started_at: isoAgo(65 * 1000) } });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "uptime chip" });
  assert.match(env.element("#f-metrics").textContent, /^⏱ 1m0\d+s$/);
});

test("metrics popover shows a Running time row with the deadline pair for automated sessions", async () => {
  const start = Date.now() - 60 * 1000;
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      started_at: new Date(start).toISOString(),
      deadline_at: new Date(start + 10 * 60 * 1000).toISOString(),
    },
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "uptime chip" });
  env.element("#f-metrics").click();
  await waitFor(() => env.element("#metrics-popover").hidden === false, { what: "metrics popover" });
  const row = runningTimeRow(env);
  assert.ok(row, "Running time row rendered");
  assert.match(row.children[1].textContent, /^1m0\d+s of 10m00s$/, "paired live uptime / budget");
});

test("metrics popover without deadline_at shows a Running time row without a pair", async () => {
  const env = await bootApp({ metaOverride: { ...automatedMeta, started_at: isoAgo(125 * 1000) } });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "uptime chip" });
  env.element("#f-metrics").click();
  await waitFor(() => env.element("#metrics-popover").hidden === false, { what: "metrics popover" });
  const row = runningTimeRow(env);
  assert.ok(row, "Running time row rendered");
  assert.match(row.children[1].textContent, /^2m0\d+s$/, "no deadline pair without deadline_at");
});

test("interactive session chip is unchanged by the uptime feature", async () => {
  const env = await bootApp({
    metaOverride: {
      running: false,
      status: "closed",
      started_at: "2025-01-01T00:00:00Z",
      ended_at: "2025-01-01T00:05:00Z",
      resource_summary: { cpu_sec: 5, peak_mem_bytes: Math.round(1 * 1024 * 1024 * 1024) },
    },
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "summary chip" });
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /5\.0s CPU/);
  assert.ok(!chip.textContent.includes("⏱"), "interactive chip shows no uptime segment");
});

test("automated session chip click opens the archived popover with samples", async () => {
  const env = await bootApp({
    metaOverride: { ...automatedMeta, resource_summary: { cpu_sec: 42.1, throttled_sec: 2.3, peak_mem_bytes: Math.round(1.4 * 1024 * 1024 * 1024), peak_disk_bytes: Math.round(1.8 * 1024 * 1024 * 1024), peak_pids: 18, peak_threads: 30 } },
    archivedMetricsSamples: [
      { v: 1, ts: "2025-01-01T00:00:00Z", cpu_usec: 1000000, throttled_usec: 200000, mem_bytes: Math.round(1.1 * 1024 * 1024 * 1024), mem_limit: Math.round(4.0 * 1024 * 1024 * 1024), mem_peak: Math.round(1.4 * 1024 * 1024 * 1024), disk_used: Math.round(1.7 * 1024 * 1024 * 1024), disk_limit: Math.round(8.0 * 1024 * 1024 * 1024), pids: 15, threads: 26, top_procs: [{ name: "agent", cpu_usec: 800000, mem_bytes: Math.round(0.9 * 1024 * 1024 * 1024) }] },
    ],
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "summary chip" });
  assert.equal(env.archivedMetricsCalls().length, 0, "popover is fetched lazily on click");
  env.element("#f-metrics").click();
  await waitFor(() => env.element("#metrics-popover").hidden === false, { what: "metrics popover" });
  assert.equal(env.archivedMetricsCalls().length, 1, "click fetched the archived metrics");
});

test("automated sessions with status active after SSE events do not become live", async () => {
  const env = await bootApp({ metaOverride: automatedMeta });
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, running: true, status: "active" } });
  await new Promise((r) => setTimeout(r, 50));
  // ARC sessions are never drivable interactively, even if the hub claims running.
  assert.equal(env.eventSources.length, 1, "no interactive session EventSource for ARC runs");
  assert.equal(env.element("#editor").hidden, true, "composer stays hidden");
});

test("unknown and case-variant kinds classify as automated (mirrors hub Kind.IsAutomated)", async () => {
  for (const kind of ["Review", "swarm", "future-kind"]) {
    const env = await bootApp({ metaOverride: { ...automatedMeta, session_kind: kind } });
    assert.equal(env.eventSources.length, 1, `kind ${kind}: only the hub events EventSource should be open`);
    assert.equal(env.eventSources[0].url, "/api/hub/events");
    assert.equal(env.element("#editor").hidden, true, `kind ${kind}: composer must stay hidden`);
    assert.equal(env.element("#archive-banner").hidden, false, `kind ${kind}: archive banner must be shown`);
    assert.equal(
      env.element("#archive-msg").textContent,
      "Live CI session (read-only — updates automatically).",
      `kind ${kind}: live read-only banner`
    );
    const acts = env.element("#archive-actions").children.map((c) => c.textContent);
    assert.ok(acts.includes("Fork Session"), `kind ${kind}: expected Fork button, got ${JSON.stringify(acts)}`);
    assert.ok(!acts.includes("Rejoin Session"), `kind ${kind}: no Rejoin button`);
  }
});

test("empty, interactive, analyst and planner kinds stay interactive (mirrors hub Kind.IsAutomated)", async () => {
  for (const kind of ["", "interactive", "analyst", "planner"]) {
    const env = await bootApp({ metaOverride: { ...automatedMeta, running: false, status: "paused", session_kind: kind } });
    assert.equal(env.element("#archive-banner").hidden, false, `kind ${kind}: archive banner shown for stopped session`);
    const acts = env.element("#archive-actions").children.map((c) => c.textContent);
    assert.ok(acts.includes("Rejoin Session"), `kind ${kind}: expected Rejoin button, got ${JSON.stringify(acts)}`);
    assert.ok(!acts.includes("Fork Session"), `kind ${kind}: no Fork button for interactive sessions`);
  }
});

test("refreshAutomatedTranscript ignores responses after the user switches sessions", async () => {
  const staleBody = { messages: [userMsg("stale turn")] };
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [{ messages: [userMsg("boot turn")] }, staleBody],
    secondMeta: { session_id: "sess_2", session_name: "second", running: false, status: "active", session_kind: "review" },
  });
  // Let the boot-time transcript load settle.
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_1");

  const textOfTree = (e) => {
    let t = e._text || "";
    for (const c of e.children) t += " " + (c instanceof FakeElement ? textOfTree(c) : (c.text || ""));
    return t;
  };
  const sess1TranscriptCalls = () => env.calls.filter((c) => c.url.includes("sess_1/transcript")).length;
  const before = sess1TranscriptCalls();

  // Hold the refresh's transcript fetch, then switch sessions mid-flight.
  env.holdTranscripts();
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  assert.ok(sess1TranscriptCalls() > before, "refresh issued a transcript fetch");
  vm.runInContext("selectSession('sess_2', true)", env.context);
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_2", "switched to the second session");

  env.releaseTranscripts();
  await new Promise((r) => setTimeout(r, 50));

  const rootText = textOfTree(env.element("#transcript"));
  assert.ok(!rootText.includes("stale turn"), `stale response must not render into the current session, got: ${rootText}`);
  assert.ok(rootText.includes("No messages recorded"), `current session transcript should be intact, got: ${rootText}`);
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_2", "still viewing the second session");
});

test("loadArchivedTranscript ignores responses after the user switches sessions", async () => {
  const staleBody = { messages: [userMsg("stale turn")] };
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [staleBody],
    secondMeta: { session_id: "sess_2", session_name: "second", running: false, status: "active", session_kind: "review" },
    holdTranscripts: true,
  });
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_1");
  const textOfTree = (e) => {
    let t = e._text || "";
    for (const c of e.children) t += " " + (c instanceof FakeElement ? textOfTree(c) : (c.text || ""));
    return t;
  };

  // Switch sessions while the boot-time transcript fetch is in flight.
  vm.runInContext("selectSession('sess_2', true)", env.context);
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_2", "switched to the second session");
  assert.ok(textOfTree(env.element("#transcript")).includes("No messages recorded"), "second session transcript should render");

  env.releaseTranscripts();
  await new Promise((r) => setTimeout(r, 50));

  const rootText = textOfTree(env.element("#transcript"));
  assert.ok(!rootText.includes("stale turn"), `stale response must not render into the current session, got: ${rootText}`);
  assert.ok(rootText.includes("No messages recorded"), `current session transcript should be intact, got: ${rootText}`);
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_2", "still viewing the second session");
});

test("concurrent transcript fetches for the same session render only the latest", async () => {
  const env = await bootApp({
    metaOverride: automatedMeta,
    transcriptResponses: [
      { messages: [userMsg("boot snapshot")] },
      { messages: [userMsg("older snapshot")] },
      { messages: [userMsg("newer snapshot")] },
    ],
  });
  const textOfTree = (e) => {
    let t = e._text || "";
    for (const c of e.children) t += " " + (c instanceof FakeElement ? textOfTree(c) : (c.text || ""));
    return t;
  };
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_1");

  // Arm per-fetch gates after boot, then fire two session_updated events
  // back-to-back; each one kicks off a refreshAutomatedTranscript fetch.
  env.holdTranscriptFetches();
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:05Z" } });
  env.fireSessionEvent({ type: "session_updated", session: { ...automatedMeta, updated_at: "2025-01-01T00:00:06Z" } });
  for (let i = 0; i < 100 && env.pendingTranscriptFetches() < 2; i++) {
    await new Promise((r) => setTimeout(r, 5));
  }
  assert.equal(env.pendingTranscriptFetches(), 2, "both transcript fetches should be in flight");

  // Resolve the NEWER fetch first; it must render.
  env.releaseTranscriptFetch(1);
  await new Promise((r) => setTimeout(r, 50));
  let rootText = textOfTree(env.element("#transcript"));
  assert.ok(rootText.includes("newer snapshot"), `expected newer snapshot rendered, got: ${rootText}`);

  // Resolve the OLDER fetch last; it must be dropped and must not regress the render.
  env.releaseTranscriptFetch(0);
  await new Promise((r) => setTimeout(r, 50));
  rootText = textOfTree(env.element("#transcript"));
  assert.ok(rootText.includes("newer snapshot"), `newer render must survive the stale fetch, got: ${rootText}`);
  assert.ok(!rootText.includes("older snapshot"), `stale response must not render, got: ${rootText}`);
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_1", "still viewing the same session");
});

// ── repo autocomplete (issue #38) ──

async function waitFor(fn, { timeoutMs = 1000, intervalMs = 10, what = "condition" } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    let ok = false;
    try { ok = await fn(); } catch { ok = false; }
    if (ok) return;
    if (Date.now() >= deadline) throw new Error(`waitFor timed out: ${what}`);
    await new Promise((r) => setTimeout(r, intervalMs));
  }
}

test("boot populates the repo-list datalist from /api/repos", async () => {
  const env = await bootApp({ repoList: ["owner/a", "owner/b"] });
  const dl = env.element("#repo-list");
  await waitFor(() => dl.children.length === 2, { what: "repo-list datalist to populate" });
  const values = dl.children.map((c) => (c instanceof FakeElement ? c.value : (c.text || "")));
  assert.deepEqual(values, ["owner/a", "owner/b"]);
});

test("boot does not wait for a slow /api/repos fetch", async () => {
  // Regression: boot must complete even while the cold-cache /api/repos
  // fetch is still in flight; the datalist fills in afterwards.
  const env = await bootApp({ holdRepos: true, repoList: ["owner/a", "owner/b"] });
  const dl = env.element("#repo-list");
  assert.equal(dl.children.length, 0, "datalist must not block boot");
  env.releaseRepos();
  await waitFor(() => dl.children.length === 2, { what: "repo-list datalist to populate after release" });
  const values = dl.children.map((c) => (c instanceof FakeElement ? c.value : (c.text || "")));
  assert.deepEqual(values, ["owner/a", "owner/b"]);
});

test("boot tolerates /api/repos failure and keeps the repo field usable", async () => {
  const env = await bootApp({ repoListStatus: 503 });
  assert.ok(env.calls.some((c) => c.url === "/api/repos"), "expected a /api/repos fetch");
  const dl = env.element("#repo-list");
  assert.equal(dl.children.length, 0, "datalist must stay empty when /api/repos fails");
  const input = env.element("#nm-repo");
  input.value = "other-owner/other-repo";
  assert.equal(input.value, "other-owner/other-repo", "repo field remains typeable in free-text mode");
});

// ── auth identity header (issue #41) ──

test("boot shows the signed-in user and sign-out link", async () => {
  const env = await bootApp({ meResponse: { user: "alice", email: "alice@example.com", logoutUrl: "/oauth2/sign_out" } });
  await waitFor(() => env.element("#auth-user").hidden === false, { what: "auth identity item to appear" });
  assert.equal(env.element("#tb-menu-label").textContent, "alice", "trigger label mirrors the signed-in user");
  assert.equal(env.element("#auth-user").textContent, "alice");
  const link = env.element("#auth-logout");
  assert.equal(link.hidden, false, "sign-out link visible when logoutUrl is set");
  assert.equal(link.href, "/oauth2/sign_out");
});

test("boot hides the auth block when no user is returned", async () => {
  const env = await bootApp({ meResponse: { authMode: "none" } });
  await waitFor(() => env.calls.some((c) => c.url === "/api/me"), { what: "auth fetch" });
  assert.equal(env.element("#auth-user").hidden, true, "identity item stays hidden in auth-none mode");
  assert.equal(env.element("#tb-menu-label").textContent, "menu", "trigger falls back to the neutral label");
  assert.equal(env.element("#auth-logout").hidden, true, "no sign-out link in auth-none mode");
});

test("boot hides the sign-out link when no logoutUrl is configured", async () => {
  const env = await bootApp({ meResponse: { user: "alice", email: "", logoutUrl: "" } });
  await waitFor(() => env.element("#auth-user").textContent === "alice", { what: "auth user to appear" });
  assert.equal(env.element("#auth-logout").hidden, true, "no sign-out link without a logoutUrl");
});

// ── factory board (issue #55) ──

function textTree(e) {
  let t = e._text || "";
  for (const c of e.children || []) t += " " + (c instanceof FakeElement ? textTree(c) : (c.text || ""));
  return t;
}

function findChildrenByClass(node, cls) {
  const out = [];
  for (const c of node.children || []) {
    if (c instanceof FakeElement) {
      if ((c.className || "").split(/\s+/).includes(cls)) out.push(c);
      out.push(...findChildrenByClass(c, cls));
    }
  }
  return out;
}

const boardLiveCard = {
  repo: "owner/repo",
  issue_number: 7,
  issue: { number: 7, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/7" },
  pr_number: 11,
  pr: { number: 11, title: "fix the thing", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-7", body: "", changed_files: 5, additions: 210, deletions: 44, html_url: "https://github.com/owner/repo/pull/11", review_state: "approved" },
  checks: [{ name: "ci", status: "completed", conclusion: "success" }],
  main_build: null,
  policy: { present: true, max_changed_files: 10, max_changed_lines: 500, within_files: true, within_lines: true, blocked_path_hits: [] },
  sessions: [
    { session_id: "sess_2", session_name: "worker-1", session_kind: "interactive", status: "active", updated_at: "2025-01-02T00:00:00Z" },
  ],
  stats: { tokens: { input: 1200, output: 300 }, tool_calls: 42, review_sessions: 1, fix_sessions: 0, wakeups: 2 },
};

const boardMergedCard = {
  repo: "owner/repo",
  issue_number: 9,
  issue: { number: 9, state: "closed", closed_at: "2025-01-02T00:00:00Z", labels: [], html_url: "https://github.com/owner/repo/issues/9" },
  pr_number: 14,
  pr: { number: 14, title: "ship it", state: "closed", merged: true, merged_at: "2025-01-02T00:00:00Z", merge_commit_sha: "abc123", base: "main", head: "bot/issue-9", body: "", changed_files: 8, additions: 200, deletions: 30, html_url: "https://github.com/owner/repo/pull/14" },
  checks: [{ name: "ci", status: "completed", conclusion: "success" }],
  main_build: { status: "completed", conclusion: "success", html_url: "https://github.com/owner/repo/actions/runs/1" },
  policy: { present: true, max_changed_files: 10, max_changed_lines: 500, within_files: true, within_lines: true, blocked_path_hits: [] },
  sessions: [
    { session_id: "sess_2", session_name: "review-1", session_kind: "review", status: "closed", updated_at: "2025-01-02T00:00:00Z" },
  ],
  stats: { tokens: { input: 100, output: 50 }, tool_calls: 7, review_sessions: 3, fix_sessions: 1, wakeups: 0 },
};

const boardExceededCard = {
  repo: "owner/repo",
  issue_number: 12,
  issue: { number: 12, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/12" },
  pr_number: 16,
  pr: { number: 16, title: "big change", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-12", body: "", changed_files: 12, additions: 900, deletions: 500, html_url: "https://github.com/owner/repo/pull/16", review_state: "changes_requested" },
  checks: [{ name: "ci", status: "completed", conclusion: "failure" }],
  main_build: null,
  policy: { present: true, max_changed_files: 10, max_changed_lines: 500, within_files: false, within_lines: false, blocked_path_hits: ["charts/values.yaml"] },
  sessions: [
    { session_id: "sess_2", session_name: "worker-2", session_kind: "interactive", status: "active", updated_at: "2025-01-03T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 3, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardRichResponse = () => ({
  generated_at: "2025-01-03T00:00:00Z",
  github_configured: true,
  cards: [boardLiveCard, boardMergedCard, boardExceededCard],
});

test("view switcher toggles the factory/sessions views and persists the selection", async () => {
  const env = await bootApp();
  assert.equal(env.element("#view-sessions").classList.contains("active"), true, "sessions is the default view");
  assert.equal(env.element("#board").hidden, true);
  assert.equal(env.storageView(), null);

  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  assert.equal(env.element("#view-factory").classList.contains("active"), true);
  assert.equal(env.element("#board").hidden, false);
  assert.equal(env.element("#scroll").hidden, true);
  assert.equal(env.element("#bottom").hidden, true);
  assert.equal(env.element("#tb-title").textContent, "");
  assert.equal(env.storageView(), "factory");

  env.element("#view-sessions").click();
  assert.equal(env.element("#view-sessions").classList.contains("active"), true);
  assert.equal(env.element("#board").hidden, true);
  assert.equal(env.element("#scroll").hidden, false);
  assert.equal(env.element("#bottom").hidden, false);
  assert.equal(env.element("#tb-title").textContent, baseMeta.session_name, "sessions view restores the session topbar");
  assert.equal(env.storageView(), "sessions");
});

test("sidebar is only rendered in the sessions view", async () => {
  const env = await bootApp();
  assert.equal(env.element("#sidebar").hidden, false, "sidebar visible by default in sessions view");
  assert.equal(env.element("#btn-toggle-sidebar").hidden, false, "sidebar toggle visible in sessions view");

  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  assert.equal(env.element("#sidebar").hidden, true, "factory view hides the session sidebar");
  assert.equal(env.element("#btn-toggle-sidebar").hidden, true, "toggle hidden outside sessions view");

  env.element("#view-metrics").click();
  assert.equal(env.element("#sidebar").hidden, true, "metrics view hides the session sidebar");
  assert.equal(env.element("#btn-toggle-sidebar").hidden, true);

  env.element("#view-sessions").click();
  assert.equal(env.element("#sidebar").hidden, false, "sessions view shows the sidebar again");
  assert.equal(env.element("#btn-toggle-sidebar").hidden, false);
});

test("session header row lives in #app and is only visible in the sessions view", async () => {
  const env = await bootApp();
  assert.equal(env.element("#session-header").hidden, false, "session header visible by default in sessions view");

  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  assert.equal(env.element("#session-header").hidden, true, "factory view hides the session header");
  assert.equal(env.element("#tb-actions").children.length, 0, "factory view leaves the action buttons cleared");

  env.element("#view-metrics").click();
  assert.equal(env.element("#session-header").hidden, true, "metrics view hides the session header");

  env.element("#view-sessions").click();
  assert.equal(env.element("#session-header").hidden, false, "sessions view shows the session header again");
  assert.equal(env.element("#tb-title").textContent, baseMeta.session_name, "switching back repaints the header for the restored session");
});

test("new-session button lives in the sidebar and is only shown via it", async () => {
  const env = await bootApp();
  assert.equal(env.element("#btn-new").hidden, false, "visible in the sessions view");

  // The button is no longer toggled directly by applyView: it sits inside
  // #sidebar, so its visibility follows the sidebar's own hidden state.
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  assert.equal(env.element("#btn-new").hidden, false, "applyView no longer hides the button directly");
  assert.equal(env.element("#sidebar").hidden, true, "factory view hides the sidebar that contains the button");

  env.element("#view-metrics").click();
  assert.equal(env.element("#sidebar").hidden, true, "metrics view hides the sidebar that contains the button");

  env.element("#view-sessions").click();
  assert.equal(env.element("#sidebar").hidden, false, "sessions view shows the sidebar (and the button) again");
});

test("sidebar toggle collapses/expands the sidebar and persists the state", async () => {
  const env = await bootApp();
  assert.equal(env.element("#sidebar").hidden, false, "expanded is the default for a fresh profile");

  // Collapse: sidebar hidden, state persisted.
  env.element("#btn-toggle-sidebar").click();
  assert.equal(env.element("#sidebar").hidden, true, "toggle collapses the sidebar");
  assert.equal(JSON.parse(env.storage.get("piworkbench.sidebarCollapsed")), true);

  // The collapsed state survives a view switch away from and back to sessions.
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  env.element("#view-sessions").click();
  assert.equal(env.element("#sidebar").hidden, true, "collapsed state survives the view switch");
  assert.equal(env.element("#btn-toggle-sidebar").hidden, false, "toggle stays visible in sessions view");

  // Expand again.
  env.element("#btn-toggle-sidebar").click();
  assert.equal(env.element("#sidebar").hidden, false, "toggle expands the sidebar");
  assert.equal(JSON.parse(env.storage.get("piworkbench.sidebarCollapsed")), false);
});

test("collapsed sidebar state survives a reload", async () => {
  const collapsed = await bootApp({ storedSidebarCollapsed: true });
  assert.equal(collapsed.element("#sidebar").hidden, true, "boot honors the persisted collapsed state");
  assert.equal(collapsed.element("#btn-toggle-sidebar").hidden, false);
  collapsed.element("#btn-toggle-sidebar").click();
  assert.equal(collapsed.element("#sidebar").hidden, false, "toggle expands after boot with persisted collapse");

  const expanded = await bootApp({ storedSidebarCollapsed: false });
  assert.equal(expanded.element("#sidebar").hidden, false, "persisted expansion keeps the sidebar visible");
});

test("factory board renders cards, policy problems, and merged/main-build states", async () => {
  const env = await bootApp({ boardResponse: boardRichResponse() });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 3, { what: "board cards" });

  const text = textTree(env.element("#board"));
  assert.ok(text.includes("factory — 3 tasks"), `expected task count in the header, got: ${text}`);
  assert.ok(text.includes("owner/repo"));
  // PR open card:
  assert.ok(text.includes("issue #7"));
  assert.ok(text.includes("PR #11"));
  assert.ok(text.includes("PR open"));
  assert.ok(text.includes("approved ✓"));
  assert.ok(text.includes("checks pass"));
  assert.ok(text.includes("auto-merge ✓"));
  assert.ok(text.includes("5 files"));
  assert.ok(text.includes("+210"));
  // Merged card with main build:
  assert.ok(text.includes("PR merged"));
  assert.ok(text.includes("main build ✓"));
  assert.ok(text.includes("issue #9 closed"));
  // Policy-exceeded card: compact blocked chip, detail text lives in the modal
  assert.ok(text.includes("⚠ no auto-merge ·3"));
  assert.ok(!text.includes("exceeds maxChangedFiles"), "long blocked text must not render on the board");
  assert.ok(!text.includes("blockedPaths:"), "blocked path list must not render on the board");
  assert.ok(text.includes("checks fail"));
  // Review-state chip is orthogonal to the auto-merge chips: this card has
  // both the ⚠ no auto-merge chip and a "changes requested" review chip.
  assert.ok(text.includes("changes requested"));
  assert.ok(text.includes("review ×1"));
  assert.ok(text.includes("review ×3"));
  assert.ok(text.includes("fix ×1"));
  assert.ok(text.includes("[review]"));
  // Links carry hrefs:
  const linkTexts = findChildrenByClass(env.element("#board"), "board-link").map((a) => a.href);
  assert.ok(linkTexts.includes("https://github.com/owner/repo/issues/7"));
  assert.ok(linkTexts.includes("https://github.com/owner/repo/pull/11"));
});

test("factory board cards roll up session resource summaries", async () => {
  const withResources = {
    ...boardLiveCard,
    issue_number: 21,
    issue: { ...boardLiveCard.issue, number: 21 },
    sessions: [
      { session_id: "sess_r1", session_name: "worker-r1", session_kind: "interactive", status: "active", updated_at: "2025-01-02T00:00:00Z", resource_summary: { cpu_sec: 600, throttled_sec: 175, peak_mem_bytes: Math.round(2.7 * (1 << 30)) } },
      { session_id: "sess_r2", session_name: "worker-r2", session_kind: "review", status: "closed", updated_at: "2025-01-02T00:00:00Z" },
      { session_id: "sess_r3", session_name: "worker-r3", session_kind: "interactive", status: "closed", updated_at: "2025-01-02T00:00:00Z", resource_summary: {} },
      // Archived session with a big summary: must not inflate the default-view rollup.
      { session_id: "sess_r4", session_name: "worker-r4", session_kind: "interactive", status: "closed", archived: true, updated_at: "2025-01-02T00:00:00Z", resource_summary: { cpu_sec: 3600, throttled_sec: 900, peak_mem_bytes: Math.round(9 * (1 << 30)) } },
    ],
  };
  const noResources = {
    ...boardExceededCard,
    issue_number: 22,
    issue: { ...boardExceededCard.issue, number: 22 },
  };
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [withResources, noResources] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 2, { what: "board cards" });

  const cards = findChildrenByClass(env.element("#board"), "board-card");
  const resCard = cards.find((c) => textTree(c).includes("issue #21"));
  assert.ok(resCard, "resource card rendered");
  const statsText = textTree(findChildrenByClass(resCard, "board-stats")[0]);
  assert.ok(statsText.includes("CPU 10.0m"), `expected CPU rollup, got: ${statsText}`);
  assert.ok(statsText.includes("29% throttled"), `expected throttled %, got: ${statsText}`);
  assert.ok(statsText.includes("peak 2.7Gi"), `expected peak mem rollup, got: ${statsText}`);
  assert.ok(!statsText.includes("60.0m"), `archived session must not inflate the CPU rollup, got: ${statsText}`);
  assert.ok(!statsText.includes("9.0Gi"), `archived session must not inflate the peak-mem rollup, got: ${statsText}`);

  const noneCard = cards.find((c) => textTree(c).includes("issue #22"));
  assert.ok(noneCard, "no-resource card rendered");
  const noneStats = textTree(findChildrenByClass(noneCard, "board-stats")[0]);
  assert.ok(!noneStats.includes("CPU"), `no resource segment expected, got: ${noneStats}`);
  assert.ok(!noneStats.includes("throttled"), `no resource segment expected, got: ${noneStats}`);
  assert.ok(!noneStats.includes("peak"), `no resource segment expected, got: ${noneStats}`);
});

test("factory board cards derive a cost chip from settings rates (issue #872)", async () => {
  const costCard = {
    ...boardLiveCard,
    issue_number: 23,
    issue: { ...boardLiveCard.issue, number: 23 },
    sessions: [
      {
        session_id: "sess_c1", session_name: "worker-c1", session_kind: "interactive", status: "active", updated_at: "2025-01-02T00:00:00Z",
        tokens: { input: 1000000, output: 500000, cacheRead: 0, cacheWrite: 0, total: 1500000 },
        model_config: { modelId: "claude-x" },
      },
    ],
  };
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [costCard] },
    costRatesResponse: {
      success: true,
      cost_rates: {
        models: { "claude-x": { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 } },
        compute: { cpuPerHour: 0, gbPerHour: 0 },
      },
    },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const cardEl = findChildrenByClass(env.element("#board"), "board-card")[0];
  const statsText = textTree(findChildrenByClass(cardEl, "board-stats")[0]);
  // 1M × $3/1M + 500k × $15/1M = $3 + $7.5 = $10.50; compute rates are 0.
  assert.ok(statsText.includes("cost ~$10.5"), `cost chip on the card, got: ${statsText}`);
  assert.ok(statsText.includes("$10.5 LLM"), `LLM split on the chip, got: ${statsText}`);
});

test("costRatesReady retries after a failed fetch and ignores superseded responses (issue #878 review)", async () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const c = env.context;

  // (1) A transient failure must not stick: the settled-null promise is
  // dropped so later callers (SSE-triggered reloads, view switches) retry.
  let calls = 0;
  c.fetch = async () => { calls += 1; throw new Error("network blip"); };
  assert.equal(await vm.runInContext("costRatesReady()", c), null, "failed fetch resolves null (fail closed)");
  assert.equal(calls, 1);
  assert.equal(vm.runInContext("costRatesPromise", c), null, "failure drops the cached promise");
  const rates = { models: { default: { input: 3, output: 15 } }, compute: { cpuPerHour: 0.05, gbPerHour: 0.005 } };
  c.fetch = async () => { calls += 1; return { ok: true, json: async () => ({ success: true, cost_rates: rates }) }; };
  const got = await vm.runInContext("costRatesReady()", c);
  assert.equal(calls, 2, "the next call retries the fetch after the transient failure");
  assert.equal(got, rates, "the retry resolves the fresh rate table");
  await vm.runInContext("costRatesReady()", c);
  assert.equal(calls, 2, "a settled success stays cached (no refetch on every reload)");

  // (1b) A non-OK HTTP status (e.g. hub 500, proxy 502/503) must retry the
  // same way a thrown network error does — it must not settle the cached
  // promise to null for the page lifetime.
  vm.runInContext("costRatesPromise = null; costRatesCache = null;", c);
  let statusCalls = 0;
  c.fetch = async () => {
    statusCalls += 1;
    if (statusCalls === 1) return { ok: false, status: 503, json: async () => ({ success: false }) };
    return { ok: true, json: async () => ({ success: true, cost_rates: rates }) };
  };
  assert.equal(await vm.runInContext("costRatesReady()", c), null, "non-OK status resolves null (fail closed)");
  assert.equal(vm.runInContext("costRatesPromise", c), null, "non-OK status drops the cached promise");
  assert.equal(await vm.runInContext("costRatesReady()", c), rates, "the next call retries after the non-OK status");
  assert.equal(statusCalls, 2, "exactly one retry was issued");

  // (2) A forced re-fetch (settings save) resolves before a still-in-flight
  // boot fetch; the late boot response must not clobber the fresh cache.
  vm.runInContext("costRatesPromise = null; costRatesCache = null;", c);
  const resolvers = [];
  c.fetch = () => new Promise((resolve) => resolvers.push(resolve));
  const bootP = vm.runInContext("costRatesReady()", c);
  const forcedP = vm.runInContext("costRatesReady(true)", c);
  assert.equal(resolvers.length, 2, "the forced re-fetch issues its own request");
  const fresh = { models: { default: { input: 9 } }, compute: { cpuPerHour: 1, gbPerHour: 1 } };
  resolvers[1]({ ok: true, json: async () => ({ success: true, cost_rates: fresh }) });
  assert.equal(await forcedP, fresh, "the forced re-fetch resolves with fresh rates");
  resolvers[0]({ ok: true, json: async () => ({ success: true, cost_rates: rates }) });
  assert.equal(await bootP, fresh, "the superseded boot fetch yields the fresh cache, not the stale table");
  assert.equal(vm.runInContext("costRatesCache", c), fresh, "the late boot response did not overwrite the fresh cache");
});

test("estimateSessionCost returns null for telemetry-less sessions (issue #878 review)", async () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const c = env.context;
  c.COST_TEST_RATES = { models: { default: { input: 3, output: 15 } }, compute: { cpuPerHour: 0.05, gbPerHour: 0.005 } };
  // A costable session needs tokens, a resource summary, a pod_requests
  // stamp, or a real reservation lifetime; the 1h closed fixture prices
  // compute on its reservation below.
  c.COST_CLOSED_SESSION = { started_at: "2025-01-01T00:00:00Z", ended_at: "2025-01-01T01:00:00Z" };
  const r = JSON.parse(vm.runInContext(`JSON.stringify({
    nullTelemetry: estimateSessionCost(null, COST_TEST_RATES),
    emptyMaps: estimateSessionCost({}, COST_TEST_RATES),
    tokensOnly: estimateSessionCost({ tokens: { input: 1000000, output: 500000 } }, COST_TEST_RATES),
    rsOnly: estimateSessionCost(Object.assign({ resource_summary: { cpu_sec: 3600 } }, COST_CLOSED_SESSION), COST_TEST_RATES),
    noRates: estimateSessionCost({ tokens: { input: 1 } }, null),
  })`, c));
  assert.equal(r.nullTelemetry, null, "no tokens + no resource_summary + no pod_requests → null");
  assert.equal(r.emptyMaps, null, "empty maps carry no telemetry → null");
  assert.ok(r.tokensOnly && r.tokensOnly.total > 0, "tokens-only sessions still cost");
  assert.ok(r.rsOnly && r.rsOnly.compute > 0, "resource-summary-only sessions still cost (reservation × lifetime)");
  assert.equal(r.noRates, null, "fail closed when rates are unavailable");
});

test("estimateSessionCost prices Compute $ as pod reservation × lifetime (issue #914)", async () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const c = env.context;
  const rates = {
    models: { default: { input: 3, output: 15 } },
    compute: {
      cpuPerHour: 0.05, gbPerHour: 0.005, ephemeralGbPerHour: 0.01,
      defaultPodRequests: {
        "write-branch": { cpu_millis: 4000, mem_bytes: 8589934592, ephemeral_bytes: 8589934592 },
        default: { cpu_millis: 1000, mem_bytes: 2147483648, ephemeral_bytes: 4294967296 },
      },
    },
  };
  c.COST_TEST_RATES = rates;
  const stamped = { cpu_millis: 2000, mem_bytes: 4294967296, ephemeral_bytes: 8589934592 };
  const nowMs = Date.parse("2025-01-01T02:00:00Z");
  const r = JSON.parse(vm.runInContext(`JSON.stringify({
    // Exact stamp × settled active_sec (1h): 2×$0.05 + 4×$0.005 + 8×$0.01 = $0.20.
    stampedActive: estimateSessionCost({ pod_requests: ${JSON.stringify(stamped)}, active_sec: 3600, status: "closed" }, COST_TEST_RATES),
    // Legacy closed session without active_sec: ended_at − started_at span.
    legacyClosed: estimateSessionCost({ pod_requests: ${JSON.stringify(stamped)}, started_at: "2025-01-01T00:00:00Z", ended_at: "2025-01-01T01:00:00Z", status: "closed" }, COST_TEST_RATES),
    // Running session: open interval from resumed_at counts on top of active_sec.
    running: estimateSessionCost({ pod_requests: ${JSON.stringify(stamped)}, active_sec: 1800, running: true, resumed_at: "2025-01-01T01:30:00Z" }, COST_TEST_RATES, ${nowMs}),
    // Fallbacks: kind row → reserved "default" row → size preset.
    kindRow: estimateSessionCost({ session_kind: "write-branch", active_sec: 3600 }, COST_TEST_RATES),
    defaultRow: estimateSessionCost({ session_kind: "review", active_sec: 3600 }, COST_TEST_RATES),
    sizePreset: estimateSessionCost({ session_kind: "write-branch", size: "medium", active_sec: 3600 }, { models: {}, compute: { cpuPerHour: 0.05, gbPerHour: 0.005 } }),
    // Utilization detail: usage vs the reservation the $ is priced on.
    util: estimateSessionCost({ pod_requests: ${JSON.stringify(stamped)}, active_sec: 3600, resource_summary: { cpu_sec: 900, peak_mem_bytes: 1073741824 } }, COST_TEST_RATES),
    utilTitle: costUtilTitle(estimateSessionCost({ pod_requests: ${JSON.stringify(stamped)}, active_sec: 3600, resource_summary: { cpu_sec: 900, peak_mem_bytes: 1073741824 } }, COST_TEST_RATES)),
    noUtil: estimateSessionCost({ tokens: { input: 1 } }, COST_TEST_RATES),
  })`, c));
  const near = (a, b) => Math.abs(a - b) < 1e-9;
  assert.ok(near(r.stampedActive.compute, 0.2), `stamp × active_sec prices $0.20, got ${r.stampedActive.compute}`);
  assert.ok(near(r.legacyClosed.compute, 0.2), "legacy closed falls back to ended_at − started_at, got " + r.legacyClosed.compute);
  assert.ok(near(r.running.compute, 0.2), "running adds the open interval (30m + 30m), got " + r.running.compute);
  assert.ok(near(r.kindRow.compute, 4 * 0.05 + 8 * 0.005 + 8 * 0.01), "write-branch kind row prices, got " + r.kindRow.compute);
  assert.ok(near(r.defaultRow.compute, 1 * 0.05 + 2 * 0.005 + 4 * 0.01), "reserved default row prices, got " + r.defaultRow.compute);
  // No defaultPodRequests map at all → size preset (medium: 2 cores / 4GiB /
  // 8GiB): 2×0.05 + 4×0.005 + 8×0 = $0.12.
  assert.ok(near(r.sizePreset.compute, 0.12), "size-preset fallback prices medium, got " + r.sizePreset.compute);
  assert.ok(r.util && near(r.util.util.cpuUsedSec, 900) && near(r.util.util.cpuReservedSec, 7200), "utilization detail carries usage vs reservation");
  assert.ok(String(r.utilTitle).includes("CPU util 13%"), `utilization tooltip renders, got: ${r.utilTitle}`);
  assert.equal(r.noUtil.util, null, "no lifetime/telemetry → no utilization detail");
});

test("size-preset fallback maps bare java17/java21 toolchains to medium (issue #922 review)", async () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const c = env.context;
  const bareRates = { models: {}, compute: { cpuPerHour: 0.05, gbPerHour: 0.005 } };
  const r = JSON.parse(vm.runInContext(`JSON.stringify([
    sizePresetPodRequests({ toolchain: "java17", session_kind: "write-branch" }),
    sizePresetPodRequests({ toolchain: "java21", session_kind: "write-branch" }),
    sizePresetPodRequests({ toolchain: "python", session_kind: "write-branch" }),
    sizePresetPodRequests({ toolchain: "", session_kind: "write-branch" }),
  ])`, c));
  assert.equal(r[0].cpu_millis, 2000, "bare java17 (NormalizeToolchain → medium) prices 2 cores, got " + r[0].cpu_millis);
  assert.equal(r[1].cpu_millis, 2000, "bare java21 (NormalizeToolchain → medium) prices 2 cores, got " + r[1].cpu_millis);
  assert.equal(r[2].cpu_millis, 1000, "python falls back to small, got " + r[2].cpu_millis);
  assert.equal(r[3].cpu_millis, 1000, "no toolchain falls back to small, got " + r[3].cpu_millis);
});

test("factory board omits the cost chip for telemetry-less cards (issue #878 review)", async () => {
  const bareCard = {
    ...boardLiveCard,
    issue_number: 24,
    issue: { ...boardLiveCard.issue, number: 24 },
    sessions: [
      { session_id: "sess_bare", session_name: "bare", session_kind: "interactive", status: "active", updated_at: "2025-01-02T00:00:00Z" },
    ],
  };
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [bareCard] },
    costRatesResponse: {
      success: true,
      cost_rates: {
        models: { default: { input: 3, output: 15, cacheRead: 0, cacheWrite: 0 } },
        compute: { cpuPerHour: 0.05, gbPerHour: 0.005 },
      },
    },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const cardEl = findChildrenByClass(env.element("#board"), "board-card")[0];
  const statsText = textTree(findChildrenByClass(cardEl, "board-stats")[0]);
  assert.ok(!statsText.includes("cost ~"), `no all-zero cost chip for a telemetry-less card, got: ${statsText}`);
});

// ── task status chips (issue #734) ──

// One open-issue card with a planner session + a linked session; the tests
// arm plannerTasks / plannerTasks:"404" to drive the chip surfaces.
function taskChipBoard(sessions) {
  return {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [{
      repo: "owner/repo",
      issue_number: 7,
      issue: { number: 7, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/7" },
      pr_number: 11,
      pr: { number: 11, title: "fix the thing", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-7", body: "", changed_files: 1, additions: 2, deletions: 1, html_url: "https://github.com/owner/repo/pull/11", review_state: "" },
      checks: [],
      main_build: null,
      policy: null,
      sessions,
      stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
    }],
  };
}

const taskChipPlannerSession = { session_id: "sess_p", session_name: "planner-1", session_kind: "planner", status: "active", updated_at: "2025-01-02T00:00:00Z" };
const taskChipLinkedSession = { session_id: "sess_2", session_name: "worker-1", session_kind: "interactive", status: "active", task_id: "t1", updated_at: "2025-01-02T00:00:00Z" };

test("factory board renders a task status chip for a session with task_id + fetched task", async () => {
  const tasks = [{ id: "t1", title: "Wire the chip", status: "in_review", external_ref: { provider: "github", number: 7, pr_number: 11, url: "https://github.com/owner/repo/issues/7" } }];
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipPlannerSession, taskChipLinkedSession]),
    plannerTasks: tasks,
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "taskchip").length >= 1, { what: "task chip" });
  // The tasks read targets the planner session that owns the task row.
  assert.ok(env.calls.some((c) => c.url === "/api/sessions/sess_p/tasks" && c.method === "GET"), "planner tasks fetched");
  // Issue #747: the chip lives in the card header's .board-chips row, not on
  // any session pill.
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const chipRow = findChildrenByClass(card, "board-chips")[0];
  const rowChips = findChildrenByClass(chipRow, "taskchip");
  assert.equal(rowChips.length, 1, "exactly one chip in the card header row");
  const chip = rowChips[0];
  assert.equal(chip.textContent, "in review", "chip shows the humanized lifecycle status");
  assert.ok(chip.classList.contains("taskchip-in_review"), "status tone class");
  const aria = chip.getAttribute("aria-label") || "";
  assert.ok(aria.includes("issue #7") && aria.includes("PR #11"), `aria label carries the external refs, got: ${aria}`);
  for (const bs of findChildrenByClass(env.element("#board"), "bsess")) {
    assert.equal(findChildrenByClass(bs, "taskchip").length, 0, "session pills carry no task chip");
  }
  assert.ok(textTree(env.element("#board")).includes("worker-1"), "session pill still renders");
});

test("factory board renders taskless sessions unchanged (no tasks fetch, no chip)", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([{ session_id: "sess_2", session_name: "worker-1", session_kind: "interactive", status: "active", updated_at: "2025-01-02T00:00:00Z" }]),
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  await new Promise((r) => setTimeout(r, 20));
  assert.ok(!env.calls.some((c) => /\/tasks$/.test(c.url.split("?")[0])), "no TaskStore fetch for a taskless board");
  assert.equal(findChildrenByClass(env.element("#board"), "taskchip").length, 0, "no chip without task data");
  assert.ok(textTree(env.element("#board")).includes("worker-1"), "session renders as before");
});

test("tasks endpoint 404 renders no task chip and no error (viewer gate)", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipPlannerSession, taskChipLinkedSession]),
    plannerTasks: "404",
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions/sess_p/tasks"), { what: "tasks fetch" });
  // Let the refused fetch settle, then assert the chip never appeared and
  // the board itself did not flip into its error state.
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(findChildrenByClass(env.element("#board"), "taskchip").length, 0, "no chip when the API refuses the read");
  assert.equal(findChildrenByClass(env.element("#board"), "board-error").length, 0, "no board error painted");
  assert.ok(textTree(env.element("#board")).includes("owner/repo"), "board still renders");
  // The 404 refusal is permanent: past the TTL and on later board repaints
  // the read is never retried (the viewer gate has no data to grant).
  env.advanceClock(5000);
  vm.runInContext("loadBoard()", env.context);
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(
    env.calls.filter((c) => c.url === "/api/sessions/sess_p/tasks" && c.method === "GET").length,
    1,
    "the refused read is cached permanently, never re-fetched past the TTL",
  );
  assert.equal(findChildrenByClass(env.element("#board"), "taskchip").length, 0, "still no chip after the revalidation repaint");
});

test("card detail lists planner tasks with status, external_ref, and dimmed abandoned rows", async () => {
  const tasks = [
    { id: "t1", title: "First task", status: "done", external_ref: { provider: "github", number: 7, pr_number: 11 } },
    { id: "t2", title: "Dropped task", status: "abandoned" },
    { id: "t3", title: "Draft task", status: "draft" },
  ];
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipPlannerSession]),
    plannerTasks: tasks,
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  findChildrenByClass(env.element("#board"), "board-card")[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail-tasks").length === 1, { what: "planner tasks list" });
  const box = findChildrenByClass(env.element("#board"), "card-detail-tasks")[0];
  const text = textTree(box);
  assert.ok(text.includes("planner tasks"), "section heading");
  assert.ok(text.includes("First task") && text.includes("Dropped task") && text.includes("Draft task"), `titles listed, got: ${text}`);
  assert.ok(text.includes("issue #7") && text.includes("PR #11"), `external_ref shown, got: ${text}`);
  assert.ok(text.includes("done") && text.includes("abandoned") && text.includes("draft"), `statuses shown, got: ${text}`);
  const abandoned = findChildrenByClass(box, "abandoned");
  assert.equal(abandoned.length, 1, "exactly one dimmed row");
  assert.ok(textTree(abandoned[0]).includes("Dropped task"), "the abandoned row is the dropped task");
});

// Issue #796 (Phase 2.2): the Factory card detail renders the JobStore
// execution history for the card's task via GET /api/tasks/{id}/jobs —
// sessions stay the telemetry source; the ledger only adds run history.
test("card detail renders JobStore execution history for the card's task", async () => {
  const jobs = [
    { id: "j1", repo: "owner/repo", task_id: "t1", kind: "solve", status: "succeeded", conclusion: "success", summary: "shipped", created_at: "2025-01-02T01:00:00Z", updated_at: "2025-01-02T02:00:00Z",
      external_ref: { provider: "github_actions", run_id: "10", attempt: 1, workflow: ".github/workflows/agent-solve.yml", url: "https://github.com/owner/repo/actions/runs/10" } },
    { id: "j2", repo: "owner/repo", task_id: "t1", kind: "review", status: "failed", conclusion: "failure", summary: "verdict: REQUEST_CHANGES", created_at: "2025-01-02T03:00:00Z", updated_at: "2025-01-02T04:00:00Z",
      external_ref: { provider: "github_actions", run_id: "11", attempt: 2, workflow: ".github/workflows/agent-review.yml" } },
    { id: "j3", repo: "owner/repo", task_id: "t1", kind: "fix", status: "failed", conclusion: "failure", error: "exit status 1: go test failed", created_at: "2025-01-02T05:00:00Z", updated_at: "2025-01-02T06:00:00Z",
      external_ref: { provider: "github_actions", run_id: "12", attempt: 1 } },
  ];
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipLinkedSession]),
    resolveTasks: [{ id: "t1", repo: "owner/repo", status: "in_review", title: "Wire the chip", external_ref: { provider: "github", number: 7, pr_number: 11 } }],
    taskJobs: jobs,
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  findChildrenByClass(env.element("#board"), "board-card")[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail-jobs").length === 1, { what: "job history section" });
  // The per-task read settles and repaints the section in place.
  await waitFor(() => {
    const b = findChildrenByClass(env.element("#board"), "card-detail-jobs")[0];
    return b && textTree(b).includes("succeeded");
  }, { what: "ledger rows painted" });
  const box = findChildrenByClass(env.element("#board"), "card-detail-jobs")[0];
  const text = textTree(box);
  assert.ok(text.includes("execution history"), "section heading");
  assert.ok(text.includes("succeeded") && text.includes("failed"), `statuses listed, got: ${text}`);
  assert.ok(text.includes("solve") && text.includes("review"), `kinds listed, got: ${text}`);
  assert.ok(text.includes("agent-solve.yml") && text.includes("agent-review.yml"), `workflow basenames shown, got: ${text}`);
  assert.ok(text.includes("verdict: REQUEST_CHANGES"), `summary shown, got: ${text}`);
  assert.ok(text.includes("exit status 1: go test failed"), `failure reason falls back when summary is empty, got: ${text}`);
  assert.equal(findChildrenByClass(box, "card-detail-jobs-row").length, 3, "one row per ledger entry");
  const jobCall = env.calls.find((c) => c.url.split("?")[0] === "/api/tasks/t1/jobs" && c.method === "GET");
  assert.ok(jobCall, "the per-task jobs read fired for the card's task id");
});

// Issue #804 review: the repo-wide window hydration (GET /api/jobs?repo=) is
// a capped newest-first subset — it must never clobber the complete per-task
// history a per-task read already cached. Here the per-task rows settle first
// (3 rows), then a late repo window covering only 1 of them lands: the detail
// keeps the full history instead of undercounting the task's runs.
test("repo jobs window does not clobber a fuller cached per-task history", async () => {
  const perTask = [
    { id: "j1", repo: "owner/repo", task_id: "t1", kind: "solve", status: "succeeded", created_at: "2025-01-02T01:00:00Z", updated_at: "2025-01-02T02:00:00Z" },
    { id: "j2", repo: "owner/repo", task_id: "t1", kind: "review", status: "failed", created_at: "2025-01-02T03:00:00Z", updated_at: "2025-01-02T04:00:00Z" },
    { id: "j3", repo: "owner/repo", task_id: "t1", kind: "review", status: "succeeded", created_at: "2025-01-02T05:00:00Z", updated_at: "2025-01-02T06:00:00Z" },
  ];
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipLinkedSession]),
    resolveTasks: [{ id: "t1", repo: "owner/repo", status: "in_review", title: "Wire the chip" }],
    taskJobs: perTask,
    repoJobs: [perTask[0]], // subset window: only the newest row
    holdRepoJobs: true,     // the repo window stays in flight until released
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  findChildrenByClass(env.element("#board"), "board-card")[0].click();
  await waitFor(() => {
    const b = findChildrenByClass(env.element("#board"), "card-detail-jobs")[0];
    return b && findChildrenByClass(b, "card-detail-jobs-row").length === 3;
  }, { what: "per-task rows painted" });
  // The per-task read has settled; now the held repo window lands. Its
  // settle repaints the open detail from the shared cache (hydrateJobs →
  // renderActiveBoardView), so give the fetch/microtask/repaint chain a
  // deterministic window to complete before asserting — a bulk overwrite of
  // jobsByTask by the subset window would surface on this repaint.
  env.releaseRepoJobs();
  await waitFor(() => env.calls.some((c) => c.url.split("?")[0] === "/api/jobs"), { what: "repo jobs read fired" });
  await new Promise((r) => setTimeout(r, 100));
  const box = findChildrenByClass(env.element("#board"), "card-detail-jobs")[0];
  assert.ok(box, "the job history section is still rendered");
  assert.equal(findChildrenByClass(box, "card-detail-jobs-row").length, 3, "complete per-task history survives the repo-window hydration");
});

// Issue #804 review (follow-up): the repo-window fill can land BEFORE the
// card detail is ever opened — the window seeds jobsByTask as a capped
// subset while jobsFetchedAt stays unset. The detail must still fire the
// exact per-task read (and repaint with it) instead of rendering the subset
// as the complete history.
test("card detail re-reads the exact per-task history when the repo window filled the cache first", async () => {
  const perTask = [
    { id: "j1", repo: "owner/repo", task_id: "t1", kind: "solve", status: "succeeded", created_at: "2025-01-02T01:00:00Z", updated_at: "2025-01-02T02:00:00Z" },
    { id: "j2", repo: "owner/repo", task_id: "t1", kind: "review", status: "failed", created_at: "2025-01-02T03:00:00Z", updated_at: "2025-01-02T04:00:00Z" },
    { id: "j3", repo: "owner/repo", task_id: "t1", kind: "review", status: "succeeded", created_at: "2025-01-02T05:00:00Z", updated_at: "2025-01-02T06:00:00Z" },
  ];
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipLinkedSession]),
    resolveTasks: [{ id: "t1", repo: "owner/repo", status: "in_review", title: "Wire the chip" }],
    taskJobs: perTask,
    repoJobs: [perTask[2]], // newest-only window subset
    holdRepoJobs: true,
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  // Let the held repo window land before the detail is opened, so the
  // window fill is what seeds jobsByTask for the task.
  env.releaseRepoJobs();
  await waitFor(() => env.calls.some((c) => c.url.split("?")[0] === "/api/jobs"), { what: "repo jobs read fired" });
  await new Promise((r) => setTimeout(r, 100));
  assert.ok(
    !env.calls.some((c) => c.url.split("?")[0] === "/api/tasks/t1/jobs"),
    "no exact per-task read before the detail is opened",
  );
  findChildrenByClass(env.element("#board"), "board-card")[0].click();
  await waitFor(() => {
    const b = findChildrenByClass(env.element("#board"), "card-detail-jobs")[0];
    return b && findChildrenByClass(b, "card-detail-jobs-row").length === 3;
  }, { what: "exact per-task history replaces the window subset" });
  assert.ok(
    env.calls.some((c) => c.url.split("?")[0] === "/api/tasks/t1/jobs"),
    "the exact per-task read fired despite the window fill",
  );
});

// Issue #804 review: both cache feeds render through one path — the repo
// window is created_at DESC while the per-task read is ASC. The row list
// renders oldest→newest regardless of which fill won. Here the per-task read
// is refused (404), so the DESC window fill is all the detail has to render.
test("card detail renders jobs oldest-first regardless of the cache fill order", async () => {
  const rowsDesc = [
    { id: "j3", repo: "owner/repo", task_id: "t1", kind: "review", status: "succeeded", created_at: "2025-01-02T05:00:00Z", updated_at: "2025-01-02T05:30:00Z" },
    { id: "j2", repo: "owner/repo", task_id: "t1", kind: "review", status: "failed", created_at: "2025-01-02T03:00:00Z", updated_at: "2025-01-02T03:30:00Z" },
    { id: "j1", repo: "owner/repo", task_id: "t1", kind: "solve", status: "succeeded", created_at: "2025-01-02T01:00:00Z", updated_at: "2025-01-02T01:30:00Z" },
  ];
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipLinkedSession]),
    resolveTasks: [{ id: "t1", repo: "owner/repo", status: "in_review", title: "Wire the chip" }],
    taskJobs: "404", // per-task read refused: the window fill stands alone
    repoJobs: rowsDesc,
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  findChildrenByClass(env.element("#board"), "board-card")[0].click();
  await waitFor(() => {
    const b = findChildrenByClass(env.element("#board"), "card-detail-jobs")[0];
    return b && findChildrenByClass(b, "card-detail-jobs-row").length === 3;
  }, { what: "window rows painted" });
  const box = findChildrenByClass(env.element("#board"), "card-detail-jobs")[0];
  const times = findChildrenByClass(box, "jobtime").map((n) => n.textContent);
  assert.deepEqual(
    times,
    ["2025-01-02T01:30:00Z", "2025-01-02T03:30:00Z", "2025-01-02T05:30:00Z"],
    "rows render oldest→newest even from a DESC-ordered repo-window fill",
  );
});

// Issue #796: an empty ledger renders an explicit "no recorded runs" line —
// the surface answers honestly instead of hiding (the detail is opt-in).
test("card detail shows the empty ledger state for a task without jobs", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipLinkedSession]),
    resolveTasks: [{ id: "t1", repo: "owner/repo", status: "solving", title: "Wire the chip" }],
    taskJobs: [],
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  findChildrenByClass(env.element("#board"), "board-card")[0].click();
  await waitFor(() => {
    const b = findChildrenByClass(env.element("#board"), "card-detail-jobs")[0];
    return b && textTree(b).includes("no recorded runs");
  }, { what: "empty ledger state" });
  const box = findChildrenByClass(env.element("#board"), "card-detail-jobs")[0];
  assert.ok(textTree(box).includes("no recorded runs"), `empty state shown, got: ${textTree(box)}`);
});

// Issue #796: the Flow run-count badge prefers the JobStore ledger — when
// rows cover the card's task the badge counts executions, not sessions.
test("flow run badge counts JobStore executions when the ledger covers the task", async () => {
  const jobs = [
    { id: "j1", repo: "owner/repo", task_id: "t1", kind: "solve", status: "succeeded", created_at: "2025-01-02T01:00:00Z", updated_at: "2025-01-02T02:00:00Z" },
    { id: "j2", repo: "owner/repo", task_id: "t1", kind: "review", status: "failed", created_at: "2025-01-02T03:00:00Z", updated_at: "2025-01-02T04:00:00Z" },
  ];
  const env = await bootApp({
    storedView: "flow",
    boardResponse: taskChipBoard([taskChipLinkedSession]),
    resolveTasks: [{ id: "t1", repo: "owner/repo", status: "in_review", title: "Wire the chip", external_ref: { provider: "github", number: 7, pr_number: 11 } }],
    repoJobs: jobs,
  });
  await waitFor(
    () => flowNodeEls(env).some((n) => n.getAttribute("data-node-id") === "issue:7" && textTree(n).includes("2 runs")),
    { what: "JobStore-backed run badge" },
  );
  const repoCall = env.calls.find((c) => c.url.split("?")[0] === "/api/jobs" && c.method === "GET");
  assert.ok(repoCall, "the repo-scoped jobs read fired");
  assert.ok(repoCall.url.includes("repo=owner%2Frepo") || repoCall.url.includes("repo=owner/repo"), "repo-qualified read");
});

// Issue #796: an empty (or unconfigured) ledger keeps the legacy
// session-derived badge — JobStore counts are additive, never a regression
// of the fallback surface.
test("flow run badge falls back to session-derived counts without ledger rows", async () => {
  const env = await bootApp({
    storedView: "flow",
    boardResponse: taskChipBoard([taskChipLinkedSession]),
    resolveTasks: [{ id: "t1", repo: "owner/repo", status: "solving", title: "Wire the chip" }],
    repoJobs: [],
  });
  await waitFor(() => flowNodeEls(env).some((n) => n.getAttribute("data-node-id") === "issue:7"), { what: "issue node" });
  await waitFor(() => env.calls.some((c) => c.url.split("?")[0] === "/api/jobs"), { what: "jobs read" });
  await new Promise((r) => setTimeout(r, 30)); // let the settle repaint land
  const issueNode = flowNodeEls(env).find((n) => n.getAttribute("data-node-id") === "issue:7");
  const badges = findChildrenByClass(issueNode, "flow-node-badge");
  assert.ok(badges.every((b) => !/\d+ runs/.test(b.textContent)), `no ledger-backed run count, got: ${badges.map((b) => b.textContent).join(",")}`);
});

test("flow view renders a task chip on the issue node only, never on PR nodes (issues #734/#751)", async () => {
  const tasks = [{ id: "t1", title: "Wire the chip", status: "solving", external_ref: { provider: "github", number: 7, pr_number: 11 } }];
  const env = await bootApp({
    storedView: "flow",
    boardResponse: taskChipBoard([taskChipPlannerSession, taskChipLinkedSession]),
    plannerTasks: tasks,
  });
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "taskchip").length >= 1, { what: "flow task chip" });
  const chip = findChildrenByClass(env.element("#flow-view"), "taskchip")[0];
  assert.equal(chip.textContent, "solving");
  assert.ok((chip.getAttribute("aria-label") || "").includes("issue #7"), "external ref on the aria label");
  // Issue #751: the chip rides the Unreleased-band Issue node; the PR node
  // (its own dot + N runs badge) never carries a task chip.
  const issueNode = flowNodeEls(env).find((n) => n.getAttribute("data-node-id") === "issue:7");
  const prNode = flowNodeEls(env).find((n) => n.getAttribute("data-node-id") === "pr:11");
  assert.ok(issueNode, "issue node rendered");
  assert.ok(prNode, "PR node rendered");
  assert.equal(findChildrenByClass(issueNode, "taskchip").length, 1, "chip on the issue node");
  assert.equal(findChildrenByClass(prNode, "taskchip").length, 0, "PR node never carries a task chip");
});

// Issue #751 regression: a queued/submitted issue card that shares a planner
// session with an in_review sibling must NOT inherit the sibling's status —
// the planner fallback in taskChipForCard is reserved for unsubmitted,
// planner-only cards (no issue number, no PR number).
test("an issue card sharing a planner with an in_review sibling inherits no chip (issue #751)", async () => {
  const tasks = [{ id: "t1", title: "Sibling task", status: "in_review", external_ref: { provider: "github", number: 7 } }];
  const board = {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [
      taskChipBoard([taskChipPlannerSession, taskChipLinkedSession]).cards[0],
      {
        repo: "owner/repo",
        issue_number: 8,
        issue: { number: 8, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/8" },
        checks: [],
        main_build: null,
        policy: null,
        sessions: [{ ...taskChipPlannerSession, issue_numbers: [7, 8] }], // same planner session that owns the sibling's task
        stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
      },
    ],
  };
  const env = await bootApp({ storedView: "flow", boardResponse: board, plannerTasks: tasks });
  await waitFor(() => flowNodeEls(env).some((n) => n.getAttribute("data-node-id") === "issue:8"), { what: "sibling issue node" });
  // Let the chip hydration + repaint settle: the owning card chips its own
  // task, the queued sibling card must chip nothing.
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "taskchip").length >= 1, { what: "task chip" });
  await new Promise((r) => setTimeout(r, 30));
  const issue7 = flowNodeEls(env).find((n) => n.getAttribute("data-node-id") === "issue:7");
  const issue8 = flowNodeEls(env).find((n) => n.getAttribute("data-node-id") === "issue:8");
  assert.ok(issue7 && issue8, "both issue nodes rendered");
  assert.equal(findChildrenByClass(issue7, "taskchip").length, 1, "the owning card chips its own task");
  assert.equal(findChildrenByClass(issue8, "taskchip").length, 0, "the queued sibling inherits no sibling status");
});

// Issue #751: a released (merged-band) `done` row drops the task pill so
// `Issue #NNN` is not truncated next to the N runs badge + done chip; the
// Unreleased band's non-done rows keep theirs (covered above).
test("flow view drops the task chip on released done rows (issue #751)", async () => {
  const tasks = [{ id: "t9", title: "Shipped task", status: "done", external_ref: { provider: "github", number: 7, pr_number: 11 } }];
  const board = taskChipBoard([
    taskChipPlannerSession,
    { session_id: "sess_9", session_name: "worker-9", session_kind: "interactive", status: "closed", task_id: "t9", updated_at: "2025-01-02T00:00:00Z" },
  ]);
  const card = board.cards[0];
  card.pr.merged = true;
  card.pr.state = "closed";
  card.pr.merged_at = "2025-01-04T00:00:00Z";
  card.release = { tag: "v1.0.0" };
  const env = await bootApp({ storedView: "flow", boardResponse: board, plannerTasks: tasks });
  await waitFor(() => flowNodeEls(env).some((n) => n.getAttribute("data-node-id") === "issue:7"), { what: "released issue node" });
  // The tasks read lands and the repaint fires — the released done row must
  // end up with no chip anywhere (issue node gated, PR node never chipped).
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions/sess_p/tasks"), { what: "tasks fetch" });
  await new Promise((r) => setTimeout(r, 30));
  const issueNode = flowNodeEls(env).find((n) => n.getAttribute("data-node-id") === "issue:7");
  assert.ok(issueNode, "released issue node rendered");
  assert.ok(textTree(issueNode).includes("Issue #7"), "the label is not truncated by a pill");
  assert.equal(findChildrenByClass(issueNode, "taskchip").length, 0, "released done row drops the pill");
  assert.equal(findChildrenByClass(env.element("#flow-view"), "taskchip").length, 0, "no chip anywhere on the released row");
});

// Issue #751: the planner pill renders only while the planner still has an
// unsubmitted draft — once every draft is submitted/shipped it goes away.
test("flow view keeps the planner chip only while a draft is unsubmitted (issue #751)", async () => {
  const draftTasks = [{ id: "t1", title: "Alpha task", body: "First problem.", status: "draft" }];
  const submittedTasks = [{ id: "t1", title: "Alpha task", status: "submitted", external_ref: { provider: "github", number: 50, url: "https://github.com/owner/repo/issues/50" } }];
  const env = await bootApp({
    storedView: "flow",
    boardResponse: taskChipBoard([taskChipPlannerSession]),
    plannerTasks: draftTasks,
  });
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "taskchip").length >= 1, { what: "draft chip" });
  const plannerNode = flowNodeEls(env).find((n) => n.getAttribute("data-node-id") === "planner:sess_p");
  assert.ok(plannerNode, "planner node rendered");
  assert.equal(findChildrenByClass(plannerNode, "taskchip")[0].textContent, "draft", "the draft chip sits on the planner node");
  // Once the draft is submitted, the pill goes away — nothing else on the
  // row needs it (no solve session, no issue linkage on this card).
  const env2 = await bootApp({
    storedView: "flow",
    boardResponse: taskChipBoard([{ ...taskChipPlannerSession, issue_number: 50 }]),
    plannerTasks: submittedTasks,
  });
  await waitFor(() => env2.calls.some((c) => c.url === "/api/sessions/sess_p/tasks"), { what: "tasks fetch" });
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(findChildrenByClass(env2.element("#flow-view"), "taskchip").length, 0, "no pill once every draft is submitted");
});

// Issue #751 review: mixed planner state — one submitted, linked task plus
// an unsubmitted draft sibling — must still paint the draft pill. The chip
// decision scans the planner's rows for a draft directly, so the
// linked-task-first ordering of plannerTaskChipFor cannot hide it.
test("flow view keeps the draft pill when a planner has a submitted sibling plus an unsubmitted draft (issue #751)", async () => {
  const mixedTasks = [
    { id: "t1", title: "Alpha task", status: "submitted", external_ref: { provider: "github", number: 50, url: "https://github.com/owner/repo/issues/50" } },
    { id: "t2", title: "Beta task", body: "Second problem.", status: "draft" },
  ];
  const env = await bootApp({
    storedView: "flow",
    boardResponse: taskChipBoard([{ ...taskChipPlannerSession, issue_number: 50 }]),
    plannerTasks: mixedTasks,
  });
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions/sess_p/tasks"), { what: "tasks fetch" });
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "taskchip").length >= 1, { what: "draft chip" });
  const plannerNode = flowNodeEls(env).find((n) => n.getAttribute("data-node-id") === "planner:sess_p");
  assert.ok(plannerNode, "planner node rendered");
  const chips = findChildrenByClass(plannerNode, "taskchip");
  assert.equal(chips.length, 1, "exactly one pill on the planner node");
  assert.equal(chips[0].textContent, "draft", "the unsubmitted draft sibling keeps the pill");
});

// Issue #734 review: the task-row cache must not be page-lifetime. Resolved
// rows revalidate after the TTL on the board refresh path, so a lifecycle
// transition (draft → solving) reaches the chips without a page reload.
test("task chip cache revalidates after its TTL, so status advances without a page reload", async () => {
  const ref = { provider: "github", number: 7, pr_number: 11 };
  const draftTask = [{ id: "t1", title: "Wire the chip", status: "draft", external_ref: ref }];
  const solvingTask = [{ id: "t1", title: "Wire the chip", status: "solving", external_ref: ref }];
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipPlannerSession, taskChipLinkedSession]),
    plannerTasks: (calls) => (calls <= 1 ? draftTask : solvingTask),
  });
  const chipText = () => {
    const chips = findChildrenByClass(env.element("#board"), "taskchip");
    return chips.length ? chips[0].textContent : "";
  };
  await waitFor(() => chipText() === "draft", { what: "draft chip" });
  const gets = () => env.calls.filter((c) => c.url === "/api/sessions/sess_p/tasks" && c.method === "GET").length;
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(gets(), 1, "no revalidation inside the TTL window");
  // Age the cache past the TTL (clock knob), then repaint via the board
  // refresh path — the chip must re-fetch and show the new status.
  env.advanceClock(5000);
  vm.runInContext("loadBoard()", env.context);
  await waitFor(() => chipText() === "solving", { what: "revalidated chip", timeoutMs: 3000 });
  assert.ok(gets() >= 2, "the stale cache triggered a refetch");
});

// Issue #734 review: a transient (network/5xx) failure must not be cached
// like a permanent 404 refusal — after the retry backoff elapses, the next
// board repaint retries the read and the chip recovers.
test("transient task-fetch failures back off and retry instead of caching forever", async () => {
  const tasks = [{ id: "t1", title: "Wire the chip", status: "in_review", external_ref: { provider: "github", number: 7 } }];
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipPlannerSession, taskChipLinkedSession]),
    plannerTasks: tasks,
    plannerTasksTransientFails: 1,
  });
  const gets = () => env.calls.filter((c) => c.url === "/api/sessions/sess_p/tasks" && c.method === "GET").length;
  await waitFor(() => gets() >= 1, { what: "first (failed) tasks fetch" });
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(gets(), 1, "no retry inside the backoff window");
  assert.equal(findChildrenByClass(env.element("#board"), "taskchip").length, 0, "chip stays hidden while the failure is fresh");
  // Age past the retry backoff; the next board repaint retries the read.
  env.advanceClock(5000);
  vm.runInContext("loadBoard()", env.context);
  await waitFor(() => findChildrenByClass(env.element("#board"), "taskchip").length >= 1, { what: "chip after the retried read", timeoutMs: 3000 });
  assert.ok(gets() >= 2, "the backoff elapsed and the retry fired");
  assert.equal(findChildrenByClass(env.element("#board"), "taskchip")[0].textContent, "in review");
});

// Issue #734 review: the in-app submit path (POST /tasks/submit) mutates the
// task row hub-side, so the UI must invalidate the planner's cached rows and
// refetch — the chip leaves 'draft' without a full page reload.
test("task submit invalidates the planner task cache so the chip leaves 'draft' without a reload", async () => {
  const draftTask = [{ id: "t1", title: "Alpha task", body: "First problem.", status: "draft", external_ref: null }];
  const submittedTask = [{ id: "t1", title: "Alpha task", body: "First problem.", status: "submitted", external_ref: { provider: "github", number: 50, url: "https://github.com/owner/repo/issues/50" } }];
  const planner = { ...taskChipPlannerSession, issue_number: 50 };
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([planner, taskChipLinkedSession]),
    plannerTasks: (calls) => (calls <= 1 ? draftTask : submittedTask),
  });
  const chipText = () => {
    const chips = findChildrenByClass(env.element("#board"), "taskchip");
    return chips.length ? chips[0].textContent : "";
  };
  await waitFor(() => chipText() === "draft", { what: "draft chip" });
  // Keep the inline edit a no-op (form matches the stored row) so the test
  // exercises the submit + cache-invalidation path, not the edit route.
  env.element("#im-title").value = "Alpha task";
  env.element("#im-body").value = "First problem.";
  await vm.runInContext(
    `submitTaskBatch({ sessionId: "sess_p", drafts: [{ taskId: "t1", title: "Alpha task", body: "First problem." }], rows: [], submitted: new Map(), activeIndex: 0 }, 0, {})`,
    env.context,
  );
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions/sess_p/tasks/submit" && c.method === "POST"), { what: "task submit POST" });
  assert.equal(
    env.calls.filter((c) => c.url === "/api/sessions/sess_p/tasks" && c.method === "GET").length >= 2,
    true,
    "the submit invalidated the cache and the planner rows were refetched",
  );
  await waitFor(() => chipText() === "submitted", { what: "chip left draft", timeoutMs: 3000 });
});

// Issue #734 review: issue_refs are repo-qualified (#399). A session whose
// only association with #7 is a cross-repo ref must not chip a task whose
// external_ref.number is 7, and a task row from another repo must not match
// by number either. Issue #747 moved the card chip to card-level resolution
// (the card's own issue/PR numbers), so the card here is anchored on issue
// #77 — the cross-repo #7 association must not chip the task through the
// card either.
test("planner task chip ignores cross-repo issue refs and mismatched task repos", async () => {
  const mkTask = (repo) => [{ id: "t1", title: "Other repo task", status: "solving", ...(repo ? { repo } : {}), external_ref: { provider: "github", number: 7 } }];
  const chipCount = (env) => findChildrenByClass(env.element("#board"), "taskchip").length;
  // Card anchored on issue #77 (not the ref's #7), so only a genuine
  // same-repo #77 association may chip the task.
  const boardFor = (sessions) => {
    const b = taskChipBoard(sessions);
    b.cards[0].issue_number = 77;
    b.cards[0].issue.number = 77;
    b.cards[0].issue.html_url = "https://github.com/owner/repo/issues/77";
    b.cards[0].pr_number = 0;
    b.cards[0].pr = null;
    return b;
  };

  // Cross-repo-only ref ({repo: other/repo, number: 7}) must not chip the task.
  const crossEnv = await bootApp({
    storedView: "factory",
    boardResponse: boardFor([{ ...taskChipPlannerSession, repo: "owner/repo", issue_refs: [{ repo: "other/repo", number: 7 }] }]),
    plannerTasks: mkTask("owner/repo"),
  });
  await waitFor(() => findChildrenByClass(crossEnv.element("#board"), "board-card").length === 1, { what: "board card" });
  await waitFor(() => crossEnv.calls.some((c) => c.url === "/api/sessions/sess_p/tasks"), { what: "tasks fetch" });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(chipCount(crossEnv), 0, "a cross-repo ref must not match a same-number task");

  // Same-repo ref chips the task (the fix must not over-block).
  const sameEnv = await bootApp({
    storedView: "factory",
    boardResponse: boardFor([{ ...taskChipPlannerSession, repo: "owner/repo", issue_refs: [{ repo: "owner/repo", number: 7 }] }]),
    plannerTasks: mkTask("owner/repo"),
  });
  await waitFor(() => findChildrenByClass(sameEnv.element("#board"), "taskchip").length === 1, { what: "same-repo chip", timeoutMs: 3000 });

  // A task row whose repo differs from the session's repo must not match by number.
  const mismatchEnv = await bootApp({
    storedView: "factory",
    boardResponse: boardFor([{ ...taskChipPlannerSession, repo: "owner/repo", issue_refs: [{ repo: "owner/repo", number: 77 }] }]),
    plannerTasks: mkTask("other/repo"),
  });
  await waitFor(() => findChildrenByClass(mismatchEnv.element("#board"), "board-card").length === 1, { what: "mismatch board card" });
  await waitFor(() => mismatchEnv.calls.some((c) => c.url === "/api/sessions/sess_p/tasks"), { what: "mismatch tasks fetch" });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(chipCount(mismatchEnv), 0, "a task row from another repo must not match by bare number");
});

// Issue #747: a card with many sessions renders exactly one task chip — in
// the header chip row — and none of them repeats on the session pills.
test("a card with 4+ sessions renders exactly one task chip, none on the session pills", async () => {
  const tasks = [{ id: "t1", title: "Wire the chip", status: "in_review", external_ref: { provider: "github", number: 7, pr_number: 11 } }];
  const workers = [2, 3, 4, 5].map((n) => ({
    session_id: `sess_w${n}`, session_name: `worker-${n}`, session_kind: "interactive",
    status: n % 2 ? "active" : "closed", task_id: "t1", updated_at: "2025-01-02T00:00:00Z",
  }));
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([taskChipPlannerSession, ...workers]),
    plannerTasks: tasks,
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "taskchip").length >= 1, { what: "task chip" });
  // Let any late repaint settle, then the count must stay at exactly one.
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(findChildrenByClass(env.element("#board"), "taskchip").length, 1, "exactly one chip per card");
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.equal(findChildrenByClass(findChildrenByClass(card, "board-chips")[0], "taskchip").length, 1, "the chip is in the header chip row");
  assert.ok(findChildrenByClass(env.element("#board"), "bsess").length >= 2, "multiple session pills rendered");
  for (const bs of findChildrenByClass(env.element("#board"), "bsess")) {
    assert.equal(findChildrenByClass(bs, "taskchip").length, 0, "session pills carry no task chip");
  }
});

// Issue #747: backfilled Task rows (planner_session_id: "", issue #742) never
// appear in the per-planner lists — a card whose sessions carry only task_id
// stamps must still render its header pill via GET /api/tasks/resolve.
test("backfilled task (no planner origin) renders the header chip via the resolve fetch", async () => {
  const sessions = [
    { session_id: "sess_b1", session_name: "worker-b1", session_kind: "interactive", status: "active", task_id: "t-backfill", updated_at: "2025-01-02T00:00:00Z" },
    { session_id: "sess_b2", session_name: "worker-b2", session_kind: "interactive", status: "closed", updated_at: "2025-01-02T00:00:00Z" },
  ];
  const backfilled = [{ id: "t-backfill", repo: "owner/repo", status: "done", title: "Backfilled task", external_ref: { provider: "backfill", number: 7, pr_number: 11 }, planner_session_id: "" }];
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard(sessions),
    resolveTasks: backfilled,
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "taskchip").length === 1, { what: "backfilled chip" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const chip = findChildrenByClass(findChildrenByClass(card, "board-chips")[0], "taskchip")[0];
  assert.equal(chip.textContent, "done", "backfilled row renders its status");
  assert.ok(chip.classList.contains("taskchip-done"), "status tone class");
  const resolveCall = env.calls.find((c) => c.url.startsWith("/api/tasks/resolve"));
  assert.ok(resolveCall, "the resolve fetch fired");
  assert.ok(resolveCall.url.includes("repo=owner%2Frepo") || resolveCall.url.includes("repo=owner/repo"), "resolve is repo-qualified");
  assert.ok(resolveCall.url.includes("task_ids=t-backfill"), "session task_id stamps collected");
  assert.ok(resolveCall.url.includes("numbers=") && /numbers=[^&]*(7|11)/.test(resolveCall.url), "card issue/PR numbers collected");
  assert.ok(!env.calls.some((c) => /^\/api\/sessions\/[^/]+\/tasks$/.test(c.url.split("?")[0])), "no per-planner tasks fetch (no planner session on the card)");
});

// Issue #747 review: repo-less cards (the board keeps them as "(no repo)")
// must not fire /api/tasks/resolve — the route rejects an empty repo with
// 400 (transient, never cached), so a doomed request would re-fire on every
// repaint. Repo-less cards are unresolvable by design; skip the fetch.
test("repo-less cards never fire the tasks/resolve fetch", async () => {
  const b = taskChipBoard([taskChipLinkedSession]);
  b.cards[0].repo = "";
  const env = await bootApp({
    storedView: "factory",
    boardResponse: b,
    resolveTasks: [{ id: "t1", repo: "owner/repo", status: "done", title: "t" }],
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "repo-less board card" });
  await new Promise((r) => setTimeout(r, 30));
  assert.ok(
    !env.calls.some((c) => c.url.split("?")[0] === "/api/tasks/resolve"),
    `no resolve fetch for a repo-less card, got: ${env.calls.filter((c) => c.url.split("?")[0] === "/api/tasks/resolve").map((c) => c.url).join(", ")}`
  );
});

// Issue #747: the Flow view resolves the same taskRowById rows, so
// backfilled (planner-less) tasks also surface on the issue/PR nodes.
test("flow view surfaces backfilled tasks via the resolve fetch", async () => {
  const sessions = [
    { session_id: "sess_b1", session_name: "worker-b1", session_kind: "interactive", status: "active", task_id: "t-backfill", updated_at: "2025-01-02T00:00:00Z" },
  ];
  const backfilled = [{ id: "t-backfill", repo: "owner/repo", status: "done", title: "Backfilled task", external_ref: { provider: "backfill", number: 7, pr_number: 11 }, planner_session_id: "" }];
  const env = await bootApp({
    storedView: "flow",
    boardResponse: taskChipBoard(sessions),
    resolveTasks: backfilled,
  });
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "taskchip").length >= 1, { what: "flow backfilled chip" });
  const chip = findChildrenByClass(env.element("#flow-view"), "taskchip")[0];
  assert.equal(chip.textContent, "done", "resolve-sourced row chips the flow node");
  assert.ok((chip.getAttribute("aria-label") || "").includes("issue #7"), "external ref on the aria label");
});

// Issue #734 review: invalidating the task-summary cache while a fetch is in
// flight must not let the pre-invalidation batch clobber the invalidation —
// hydrateTaskChips re-drops and refetches once the batch settles.
test("task-summary invalidation during an in-flight fetch refetches after the batch settles", async () => {
  const draftTask = [{ id: "t1", title: "Alpha task", body: "First problem.", status: "draft", external_ref: null }];
  const submittedTask = [{ id: "t1", title: "Alpha task", body: "First problem.", status: "submitted", external_ref: { provider: "github", number: 50, url: "https://github.com/owner/repo/issues/50" } }];
  const planner = { ...taskChipPlannerSession, issue_number: 50 };
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([planner]),
    plannerTasks: (calls) => (calls <= 2 ? draftTask : submittedTask),
  });
  const chipText = () => {
    const chips = findChildrenByClass(env.element("#board"), "taskchip");
    return chips.length ? chips[0].textContent : "";
  };
  await waitFor(() => chipText() === "draft", { what: "draft chip" }); // call 1 resolves
  // Age past the TTL so a repaint revalidates: it starts fetch call 2 (the
  // pre-submit batch), held in flight by the gate...
  env.advanceClock(5000);
  env.holdPlannerTasks();
  vm.runInContext("loadBoard()", env.context);
  await new Promise((r) => setTimeout(r, 20));
  // ...and the invalidation (the in-app submit path) lands while it is in flight.
  vm.runInContext("invalidateTaskSummaries('sess_p')", env.context);
  env.releasePlannerTasks(); // call 2 resolves with the stale pre-submit rows
  // The dirty planner is re-dropped and refetched (call 3): the chip flips to
  // 'submitted' with NO clock advance — without the dirty-refetch fix the
  // stale draft row would sit in cache for a full TTL window.
  await waitFor(() => chipText() === "submitted", { what: "refetch after the invalidation", timeoutMs: 3000 });
  assert.ok(
    env.calls.filter((c) => c.url === "/api/sessions/sess_p/tasks" && c.method === "GET").length >= 3,
    "the settled batch was followed by a refetch of the dropped rows",
  );
});

// Issue #734 review: a card with multiple planner sessions (re-plans) lists
// every planner's task rows in the card detail, not just the first planner's.
test("card detail merges planner task rows across multiple planner sessions", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: taskChipBoard([
      { ...taskChipPlannerSession, session_id: "sess_p1", session_name: "planner-1" },
      { ...taskChipPlannerSession, session_id: "sess_p2", session_name: "planner-2" },
    ]),
    plannerTasks: (calls, url) => (String(url).includes("sess_p2")
      ? [{ id: "t2", title: "Replan task", status: "draft" }]
      : [{ id: "t1", title: "First plan task", status: "done", external_ref: { provider: "github", number: 7, pr_number: 11 } }]),
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  findChildrenByClass(env.element("#board"), "board-card")[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail-tasks").length === 1, { what: "planner tasks list" });
  const text = textTree(findChildrenByClass(env.element("#board"), "card-detail-tasks")[0]);
  assert.ok(text.includes("First plan task"), `first planner's row listed, got: ${text}`);
  assert.ok(text.includes("Replan task"), `second planner's row listed, got: ${text}`);
});

test("blocked auto-merge chip opens the policy-modal details and closes via button or Escape", async () => {
  const env = await bootApp({ boardResponse: boardRichResponse() });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 3, { what: "board cards" });

  const board = env.element("#board");
  const exceeded = findChildrenByClass(board, "board-card").find((c) => textTree(c).includes("⚠ no auto-merge"));
  assert.ok(exceeded, "found the policy-exceeded card");
  const chip = findChildrenByClass(exceeded, "bchip").find((c) => (c.className || "").includes("warn"));
  assert.ok(chip, "found the blocked chip on the card");

  chip.click();
  assert.equal(env.element("#modal-backdrop").hidden, false, "backdrop unhidden");
  assert.equal(env.element("#policy-modal").hidden, false, "policy modal shown");
  const titleText = env.element("#policy-modal-title").textContent;
  assert.ok(titleText.includes("PR #16"), "title identifies the PR");
  assert.ok(titleText.includes("owner/repo"), "title identifies the repo");
  const modalText = textTree(env.element("#policy-modal-body"));
  assert.ok(modalText.includes("Exceeds maxChangedFiles: 12 files > limit 10"), `files row with limit, got: ${modalText}`);
  assert.ok(modalText.includes("Exceeds maxChangedLines: 1400 lines (+900/−500) > limit 500"), `lines row with limit, got: ${modalText}`);
  assert.ok(modalText.includes("Blocked paths touched:"), "blocked-paths heading");
  assert.ok(modalText.includes("charts/values.yaml"), "blocked path listed");

  env.element("#policy-modal-close").click();
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop hidden after Close button");

  chip.click();
  assert.equal(env.element("#modal-backdrop").hidden, false, "backdrop re-opened");
  env.document._fire("keydown", ESC);
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop hidden after Escape");
});

test("truncated blocked-path list surfaces the incomplete-check policy chip and modal row", async () => {
  // The /pulls/{n}/files 100-record cap can hide blocked files beyond page
  // one; with blocked_paths_truncated the chip must not read as clean.
  const truncatedCard = {
    ...boardLiveCard,
    pr: { ...boardLiveCard.pr, changed_files: 250 },
    policy: { present: true, max_changed_files: 10, max_changed_lines: 500, within_files: true, within_lines: true, blocked_path_hits: [], blocked_paths_truncated: true },
  };
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [truncatedCard] },
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const t = textTree(card);
  assert.ok(t.includes("⚠ no auto-merge"), "warn chip despite an empty hit list");

  const chip = findChildrenByClass(card, "bchip").find((c) => (c.className || "").includes("warn"));
  assert.ok(chip, "found the blocked chip on the card");
  chip.click();
  assert.equal(env.element("#policy-modal").hidden, false, "policy modal shown");
  const modalText = textTree(env.element("#policy-modal-body"));
  assert.ok(modalText.includes("Blocked-path check incomplete"), "modal names the truncated file list");
  assert.ok(!modalText.includes("Blocked paths touched:"), "no hit list rendered for the truncated card");
});

test("maintainer-approved fast path renders the auto-merge chip clean over policy problems", async () => {
  // issue #898: the hub stamps maintainer_approved when the gar
  // automergeOnMaintainerApproval fast path is active, bypassing the
  // caps/blocked-path gates — the Factory chip must agree with the Slack
  // verdict instead of rendering "⚠ no auto-merge".
  const approvedCard = {
    ...boardLiveCard,
    pr: { ...boardLiveCard.pr, changed_files: 250 },
    policy: { present: true, max_changed_files: 10, max_changed_lines: 500, within_files: false, within_lines: false, blocked_path_hits: ["charts/values.yaml"], maintainer_approved: true },
  };
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [approvedCard] },
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const t = textTree(card);
  assert.ok(t.includes("auto-merge ✓ (maintainer approved)"), "clean maintainer-approved chip");
  assert.ok(!t.includes("⚠ no auto-merge"), "no warn chip despite over-cap + blocked-path violations");
  const warn = findChildrenByClass(card, "bchip").find((c) => (c.className || "").includes("warn"));
  assert.ok(!warn, "no warn policy chip element rendered");
  // Issue #899: the fast-path chip explains itself on hover so it is
  // distinguishable from a plain within-caps "auto-merge ✓" chip.
  const passChip = findChildrenByClass(card, "bchip").find((c) => (c.className || "").includes("pass") && c.textContent.includes("auto-merge"));
  assert.ok(passChip, "found the maintainer-approved pass chip");
  assert.ok((passChip.title || "").includes("Maintainer approval"), `fast-path tooltip on the pass chip, got: ${passChip.title}`);
  assert.ok((passChip.title || "").includes("fast path"), "tooltip names the fast path");
  // Issue #902 review: policyProblems() is [] for approved cards, so the
  // warn-chip path never opens the modal for them — the fast-path pass chip
  // is the only way in, and the modal's pass row must be reachable through
  // it (and rendered for approved cards instead of dead code).
  assert.equal(passChip.tagName, "BUTTON", "fast-path chip is a clickable button");
  passChip.click();
  assert.equal(env.element("#modal-backdrop").hidden, false, "backdrop unhidden on fast-path chip click");
  assert.equal(env.element("#policy-modal").hidden, false, "policy modal shown for the fast path");
  const titleText = env.element("#policy-modal-title").textContent;
  assert.ok(titleText.includes("PR #11"), `title identifies the PR, got: ${titleText}`);
  assert.ok(!titleText.includes("no auto-merge"), `title does not call the fast path blocked, got: ${titleText}`);
  const modalText = textTree(env.element("#policy-modal-body"));
  assert.ok(modalText.includes("Maintainer approval on current head — fast path"), `fast-path pass row rendered, got: ${modalText}`);
  assert.ok(!modalText.includes("charts/values.yaml"), "no blocked-path detail row for the approved card");
});

test("Card Detail renders the maintainer-approved fast path pass row inline (issue #899)", async () => {
  // The card-detail policy block is gated on policyProblems() too, so the
  // fast path needs its own branch there or the pass row is unreachable in
  // the detail view as well.
  const approvedCard = {
    ...cardDetailBoard().cards[0],
    policy: { present: true, max_changed_files: 2, max_changed_lines: 500, within_files: false, within_lines: true, blocked_path_hits: [".github/workflows/ci.yml"], maintainer_approved: true },
  };
  const env = await bootApp({ storedView: "factory", boardResponse: { cards: [approvedCard] } });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "card detail to render" });
  const pol = findChildrenByClass(env.element("#board"), "card-detail-policy")[0];
  assert.ok(pol, "policy block rendered for the fast path");
  const t = textTree(pol);
  assert.ok(t.includes("auto-merge ✓ (maintainer approved)"), "pass chip in the detail header");
  assert.ok(!t.includes("⚠ no auto-merge"), "no warn chip for the approved card");
  assert.ok(t.includes("Maintainer approval on current head — fast path"), `fast-path pass row, got: ${t}`);
  assert.ok(!t.includes(".github/workflows/ci.yml"), "blocked-path row not rendered for the approved card");
});

test("policy modal shows counted lines vs limit with raw sum as secondary context", async () => {
  // Issue #899: when the hub stamps counted_lines (test/comment exclusions
  // applied), the modal must show counted vs limit — the raw additions +
  // deletions sum is misleading exactly when the exclusions matter.
  const countedCard = {
    ...boardExceededCard,
    pr: { ...boardExceededCard.pr, changed_files: 12 },
    policy: { present: true, max_changed_files: 10, max_changed_lines: 500, within_files: false, within_lines: false, blocked_path_hits: [], counted_lines: 640 },
  };
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [countedCard] },
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const chip = findChildrenByClass(card, "bchip").find((c) => (c.className || "").includes("warn"));
  assert.ok(chip, "found the blocked chip on the card");
  chip.click();
  assert.equal(env.element("#policy-modal").hidden, false, "policy modal shown");
  const modalText = textTree(env.element("#policy-modal-body"));
  assert.ok(modalText.includes("Exceeds maxChangedLines: 640 counted lines > limit 500"), `counted-lines row with limit, got: ${modalText}`);
  assert.ok(modalText.includes("raw +900/−500"), "raw sum kept as secondary context");
  assert.ok(!modalText.includes("1400 lines"), "raw sum is not presented as the comparison total");
  // The legacy no-maintainer_approved policy renders no fast-path row.
  assert.ok(!modalText.includes("Maintainer approval"), "no fast-path row without maintainer_approved");
});

test("legacy policy without counted_lines keeps the raw-sum modal row", async () => {
  // Issue #899 guard: legacy card.policy objects (or hub builds without the
  // exclusion keys) omit counted_lines — the modal must render exactly the
  // pre-#899 raw additions + deletions sum.
  const legacyCard = {
    ...boardExceededCard,
    policy: { present: true, max_changed_files: 10, max_changed_lines: 500, within_files: false, within_lines: false, blocked_path_hits: [] },
  };
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [legacyCard] },
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const chip = findChildrenByClass(card, "bchip").find((c) => (c.className || "").includes("warn"));
  assert.ok(chip, "found the blocked chip on the card");
  chip.click();
  assert.equal(env.element("#policy-modal").hidden, false, "policy modal shown");
  const modalText = textTree(env.element("#policy-modal-body"));
  assert.ok(modalText.includes("Exceeds maxChangedLines: 1400 lines (+900/−500) > limit 500"), `legacy raw-sum row unchanged, got: ${modalText}`);
  assert.ok(!modalText.includes("counted lines"), "no counted-lines wording for legacy policies");
});

test("block-label policy hit flips the auto-merge chip and renders a modal row (issue #904)", async () => {
  // Issue #904: the hub stamps blocked_labels from the same
  // policyBlockLabelHit predicate the Slack automergeVerdict uses, so a
  // within-caps PR carrying a block label must show "⚠ no auto-merge"
  // instead of "auto-merge ✓".
  const blockLabelCard = {
    ...boardLiveCard,
    policy: { present: true, max_changed_files: 10, max_changed_lines: 500, within_files: true, within_lines: true, blocked_path_hits: [], blocked_labels: ["needs-human"] },
  };
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [blockLabelCard] },
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const t = textTree(card);
  assert.ok(t.includes("⚠ no auto-merge"), "block-labeled PR shows the warn chip despite being within caps");
  assert.ok(!t.includes("auto-merge ✓"), "no pass chip for the block-labeled card");
  const chip = findChildrenByClass(card, "bchip").find((c) => (c.className || "").includes("warn"));
  assert.ok(chip, "found the blocked chip on the card");
  chip.click();
  assert.equal(env.element("#policy-modal").hidden, false, "policy modal shown");
  const modalText = textTree(env.element("#policy-modal-body"));
  assert.ok(modalText.includes("Block labels present"), `block-label row rendered, got: ${modalText}`);
  assert.ok(modalText.includes("needs-human"), "modal lists the block label name");
});

test("legacy policy without blocked_labels renders exactly as before (issue #904)", async () => {
  // Issue #904 guard: card.policy payloads predating the blocked_labels
  // key keep their rendering — within-caps cards stay "auto-merge ✓" and
  // the modal shows no block-label row.
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardExceededCard] },
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const chip = findChildrenByClass(card, "bchip").find((c) => (c.className || "").includes("warn"));
  assert.ok(chip, "found the blocked chip on the card");
  chip.click();
  assert.equal(env.element("#policy-modal").hidden, false, "policy modal shown");
  const modalText = textTree(env.element("#policy-modal-body"));
  assert.ok(modalText.includes("Blocked paths touched:"), "blocked-path row unchanged");
  assert.ok(!modalText.includes("Block labels present"), "no block-label row for legacy policies");
});

test("Escape-dismissing the policy modal leaves it hidden for later modal opens", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: { user: "alice", email: "alice@example.com", logoutUrl: "", canWriteGitHub: true }, boardResponse: boardRichResponse() });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 3, { what: "board cards" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-new-issue").length === 1, { what: "+ New Issue button" });

  const board = env.element("#board");
  const exceeded = findChildrenByClass(board, "board-card").find((c) => textTree(c).includes("⚠ no auto-merge"));
  assert.ok(exceeded, "found the policy-exceeded card");
  const chip = findChildrenByClass(exceeded, "bchip").find((c) => (c.className || "").includes("warn"));
  assert.ok(chip, "found the blocked chip on the card");

  chip.click();
  assert.equal(env.element("#policy-modal").hidden, false, "policy modal shown");
  env.document._fire("keydown", ESC);
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop hidden after Escape");
  assert.equal(env.element("#policy-modal").hidden, true, "policy modal hidden after Escape");

  // A later issue-modal open must not inherit the stale policy modal.
  findChildrenByClass(board, "board-new-issue")[0].click();
  assert.equal(env.element("#issue-modal").hidden, false, "issue modal shown");
  assert.equal(env.element("#policy-modal").hidden, true, "policy modal hidden alongside the issue modal");

  // Same for the + new-session control.
  env.document._fire("keydown", ESC);
  env.element("#btn-new").click();
  assert.equal(env.element("#new-modal").hidden, false, "new modal shown");
  assert.equal(env.element("#policy-modal").hidden, true, "policy modal hidden alongside the new modal");
});

test("release chip renders and opens the release modal listing matching cards", async () => {
  const release = { tag: "v1.2.3", name: "v1.2.3", html_url: "https://github.com/owner/repo/tree/v1.2.3" };
  const mergedReleased = { ...boardMergedCard, release };
  const liveReleased = { ...boardLiveCard, release };
  const env = await bootApp({ boardResponse: {
    generated_at: "2025-01-04T00:00:00Z",
    github_configured: true,
    cards: [mergedReleased, liveReleased, boardExceededCard],
  } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 3, { what: "board cards" });

  const board = env.element("#board");
  const chips = findChildrenByClass(board, "bchip").filter((c) => (c.className || "").includes("release"));
  assert.equal(chips.length, 2, "one release chip per card carrying a release");
  assert.ok(chips.some((c) => c.textContent === "v1.2.3"));

  chips[0].click();
  assert.equal(env.element("#modal-backdrop").hidden, false, "backdrop unhidden");
  assert.equal(env.element("#release-modal").hidden, false, "release modal shown");
  const titleText = env.element("#release-modal-title").textContent;
  assert.ok(titleText.includes("v1.2.3"), "title identifies the tag");
  assert.ok(titleText.includes("owner/repo"), "title identifies the repo");
  const modalText = textTree(env.element("#release-modal-body"));
  assert.ok(modalText.includes("ship it"), "merged card with the tag listed");
  assert.ok(modalText.includes("fix the thing"), "live card with the tag listed");
  assert.ok(modalText.includes("PR #14") && modalText.includes("merged"), `merged card merge state, got: ${modalText}`);
  assert.ok(modalText.includes("PR #11") && modalText.includes("unmerged"), `live card merge state, got: ${modalText}`);
  assert.ok(!modalText.includes("big change"), "card without a release excluded");

  env.element("#release-modal-close").click();
  assert.equal(env.element("#release-modal").hidden, true, "modal hidden after Close button");
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop hidden after Close button");

  // Reopen via the chip and Escape-dismiss:
  findChildrenByClass(board, "bchip").filter((c) => (c.className || "").includes("release"))[0].click();
  assert.equal(env.element("#release-modal").hidden, false, "re-opened via chip");
  env.document._fire("keydown", ESC);
  assert.equal(env.element("#release-modal").hidden, true, "release modal hidden after Escape");
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop hidden after Escape");
});

test("release chip button is hidden when a card has no release", async () => {
  const env = await bootApp({ boardResponse: boardRichResponse() });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 3, { what: "board cards" });
  const board = env.element("#board");
  const chips = findChildrenByClass(board, "bchip").filter((c) => (c.className || "").includes("release"));
  assert.equal(chips.length, 0, "no release chip without release data");
});

test("factory board degrades GitHub fields when github_configured is false", async () => {
  const env = await bootApp({ boardResponse: {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: false,
    cards: [{ repo: "owner/repo", issue_number: 7, sessions: [{ session_id: "sess_2", session_name: "worker-x", session_kind: "interactive", status: "active", updated_at: "2025-01-03T00:00:00Z" }], stats: { tokens: { input: 120 }, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 } }],
  } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "degraded card" });
  const text = textTree(env.element("#board"));
  assert.ok(text.includes("GitHub not configured"), `expected degradation hint, got: ${text}`);
  assert.ok(text.includes("no PR yet"));
  assert.ok(text.includes("issue #7"));
  assert.ok(!text.includes("checks pass"), "no GitHub checks without a configured GitHub");
});

// ── rate-limit stale-data banner (issue #722) ──

// rateLimitBoardResponse builds a /api/board payload whose optional
// rate_limited_until field drives the Factory/Flow stale-data banner.
function rateLimitBoardResponse(untilIso) {
  return {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [],
    ...(untilIso ? { rate_limited_until: untilIso } : {}),
  };
}

function rateLimitBannerIn(root) {
  return findChildrenByClass(root, "board-ratelimit-banner")[0] || null;
}

test("factory shows the rate-limit stale-data banner while rate_limited_until is in the future", async () => {
  const until = new Date(Date.now() + 60 * 60 * 1000).toISOString();
  const env = await bootApp({ boardResponse: rateLimitBoardResponse(until) });
  env.element("#view-factory").click();
  await waitFor(() => {
    const b = rateLimitBannerIn(env.element("#board"));
    return b && b.hidden === false;
  }, { what: "factory banner visible" });
  const banner = rateLimitBannerIn(env.element("#board"));
  const text = textTree(banner);
  assert.ok(text.includes("GitHub API rate-limited until"), text);
  assert.ok(text.includes("showing cached board state"), text);
  assert.ok(text.includes(new Date(Date.parse(until)).toLocaleString()), `deadline rendered in local time: ${text}`);
  assert.ok(findChildrenByClass(banner, "board-ratelimit-dismiss").length === 1, "banner carries a dismiss button");
});

test("factory keeps the rate-limit banner hidden when the payload omits rate_limited_until", async () => {
  const env = await bootApp({ boardResponse: rateLimitBoardResponse(null) });
  env.element("#view-factory").click();
  await waitFor(() => rateLimitBannerIn(env.element("#board")) !== null, { what: "banner mounted" });
  const banner = rateLimitBannerIn(env.element("#board"));
  assert.ok(banner, "banner element is mounted (hidden) even without the field");
  assert.equal(banner.hidden, true, "banner hidden when no rate limit is active");
});

test("the factory rate-limit banner hides when a later payload clears the deadline", async () => {
  const until = new Date(Date.now() + 60 * 60 * 1000).toISOString();
  const env = await bootApp({ boardResponse: rateLimitBoardResponse(until) });
  env.element("#view-factory").click();
  await waitFor(() => {
    const b = rateLimitBannerIn(env.element("#board"));
    return b && b.hidden === false;
  }, { what: "banner visible" });
  // The hub's window reset: a later payload omits rate_limited_until.
  env.setBoardResponse(rateLimitBoardResponse(null));
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: "2025-01-03T00:00:05Z" } });
  await waitFor(() => {
    const b = rateLimitBannerIn(env.element("#board"));
    return b && b.hidden === true;
  }, { what: "banner cleared by later payload" });
});

test("the factory rate-limit banner keeps its dismiss button across repaints with the same deadline", async () => {
  const until = new Date(Date.now() + 60 * 60 * 1000).toISOString();
  const env = await bootApp({ boardResponse: rateLimitBoardResponse(until) });
  env.element("#view-factory").click();
  await waitFor(() => {
    const b = rateLimitBannerIn(env.element("#board"));
    return b && b.hidden === false;
  }, { what: "banner visible" });
  const banner = rateLimitBannerIn(env.element("#board"));
  const dismissBtn = findChildrenByClass(banner, "board-ratelimit-dismiss")[0];
  assert.ok(dismissBtn, "banner carries a dismiss button");
  // An SSE-driven repaint (same still-active deadline) must not rebuild the
  // banner DOM: re-creating the button mid-click would swallow the dismiss.
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: "2025-01-03T00:00:05Z" } });
  await waitFor(() => env.boardCalls() >= 2, { what: "debounced refetch" });
  const banner2 = rateLimitBannerIn(env.element("#board"));
  const dismissBtn2 = findChildrenByClass(banner2, "board-ratelimit-dismiss")[0];
  assert.equal(banner2, banner, "banner element is not replaced on repaint");
  assert.equal(dismissBtn2, dismissBtn, "dismiss button node is stable across repaints (in-flight click survives)");
  assert.equal(banner2.hidden, false, "banner stays visible under the same deadline");
});

test("the factory rate-limit banner dismisses for the session and stays dismissed across refetches", async () => {
  const until = new Date(Date.now() + 60 * 60 * 1000).toISOString();
  const env = await bootApp({ boardResponse: rateLimitBoardResponse(until) });
  env.element("#view-factory").click();
  await waitFor(() => {
    const b = rateLimitBannerIn(env.element("#board"));
    return b && b.hidden === false;
  }, { what: "banner visible" });
  const banner = rateLimitBannerIn(env.element("#board"));
  findChildrenByClass(banner, "board-ratelimit-dismiss")[0].click();
  assert.equal(banner.hidden, true, "dismiss button hides the banner");
  // A later refetch under the SAME still-active deadline must not resurrect it.
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: "2025-01-03T00:00:05Z" } });
  await waitFor(() => env.boardCalls() >= 2, { what: "debounced refetch" });
  assert.equal(rateLimitBannerIn(env.element("#board")).hidden, true, "dismissal persists for the session");
  assert.equal(env.sessionStorage.get("piworkbench.rateLimitBannerDismissed"), String(Date.parse(until)), "dismissal keyed by deadline");
});

test("the factory rate-limit banner auto-clears when the deadline passes without a refetch", async () => {
  const until = new Date(Date.now() + 120).toISOString();
  const env = await bootApp({ boardResponse: rateLimitBoardResponse(until) });
  env.element("#view-factory").click();
  await waitFor(() => {
    const b = rateLimitBannerIn(env.element("#board"));
    return b && b.hidden === false;
  }, { what: "banner visible" });
  await new Promise((r) => setTimeout(r, 400));
  assert.equal(rateLimitBannerIn(env.element("#board")).hidden, true, "banner hidden after the window lapsed");
});

test("flow shows the rate-limit stale-data banner while rate_limited_until is in the future", async () => {
  const until = new Date(Date.now() + 60 * 60 * 1000).toISOString();
  const env = await bootApp({ storedView: "flow", boardResponse: rateLimitBoardResponse(until) });
  await waitFor(() => {
    const b = rateLimitBannerIn(env.element("#flow-view"));
    return b && b.hidden === false;
  }, { what: "flow banner visible" });
  const text = textTree(env.element("#flow-view"));
  assert.ok(text.includes("GitHub API rate-limited until"), text);
  assert.ok(text.includes("showing cached board state"), text);
});

test("flow keeps the rate-limit banner hidden when the payload omits rate_limited_until", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: rateLimitBoardResponse(null) });
  await waitFor(() => rateLimitBannerIn(env.element("#flow-view")) !== null, { what: "flow banner mounted" });
  const banner = rateLimitBannerIn(env.element("#flow-view"));
  assert.ok(banner, "banner element is mounted (hidden) even without the field");
  assert.equal(banner.hidden, true, "banner hidden when no rate limit is active");
});

test("session_updated refetches the board (debounced) only while the factory view is open", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });
  const before = env.boardCalls();

  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: "2025-01-03T00:00:05Z" } });
  assert.equal(env.boardCalls(), before, "refetch must be debounced (not immediate)");
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 500, what: "debounced refetch" });
});

test("window.REFRESH_DEBOUNCE_MS override is honored by the board debounce", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] }, refreshDebounceMs: 300 });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });
  const before = env.boardCalls();
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: "2025-01-03T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(env.boardCalls(), before, "custom 300ms debounce has not elapsed yet");
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 500, what: "custom-debounced refetch" });
});

test("session_updated does NOT refetch the board while the sessions view is active", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  assert.equal(env.storageView(), null, "sessions view is the default");
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: "2025-01-03T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 100)); // well past the test debounce window
  assert.equal(env.boardCalls(), 0, "no /api/board fetch while sessions view is active");
});

test("board_updated hub events refetch the board after a short debounce", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });
  const before = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  assert.equal(env.boardCalls(), before, "refetch must be debounced (not immediate)");
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board_updated refetch" });
});

test("a board_updated burst is coalesced into a single board refetch", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });
  const before = env.boardCalls();
  // A webhook-shaped burst: five notifications within the same tick.
  for (let i = 0; i < 5; i++) {
    env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  }
  assert.equal(env.boardCalls(), before, "no refetch while the debounce window is open");
  await waitFor(() => env.boardCalls() === before + 1, { timeoutMs: 3000, what: "coalesced board_updated refetch" });
  await new Promise((r) => setTimeout(r, 150));
  assert.equal(env.boardCalls(), before + 1, "the burst must produce exactly one refetch");
});

test("deployment_updated hub events refetch the board after a short debounce (issue #498)", async () => {
  // The hub publishes deployment_updated on every accepted
  // POST /internal/deployments (pkg/hub/deployments.go); the flow view's
  // deployed stage, LIVE pill, and drawer all read the board payload, so an
  // idle view must refetch on the event or the data stays frozen until an
  // unrelated board/session event fires.
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });
  const before = env.boardCalls();
  env.fireHubEvent({ type: "deployment_updated", deployment: { tag: "v9", environment: "prod", updated_at: "2025-01-03T00:00:10Z" } });
  assert.equal(env.boardCalls(), before, "refetch must be debounced (not immediate)");
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced deployment_updated refetch" });
});

test("a failed /api/board fetch fails open and leaves the sessions view usable", async () => {
  const env = await bootApp({ boardStatus: 500 });
  env.element("#view-factory").click();
  await waitFor(() => textTree(env.element("#board")).includes("Board unavailable"), { what: "error hint" });
  assert.equal(env.element("#board").hidden, false, "board stays visible with the error hint");

  env.element("#view-sessions").click();
  assert.equal(env.element("#tb-title").textContent, baseMeta.session_name, "sessions view still works after a board failure");
  assert.equal(env.element("#board").hidden, true);
});

test("clicking a board session chip switches to the sessions view and selects it", async () => {
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardMergedCard] },
    secondMeta: { session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "review" },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "bsess").length === 1, { what: "session chip" });
  const chip = findChildrenByClass(env.element("#board"), "bsess")[0];
  chip.click();
  await waitFor(() => env.element("#tb-title").textContent === "second-sess", { what: "session selected" });
  assert.equal(env.storageView(), "sessions");
  assert.equal(env.element("#board").hidden, true);
});

test("session_updated in factory view does not repaint the topbar or banner", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  assert.equal(env.element("#tb-title").textContent, "");
  assert.equal(env.element("#tb-badge").hidden, true);
  assert.equal(env.element("#tb-actions").children.length, 0);
  assert.equal(env.element("#archive-banner").hidden, true);

  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, session_name: "renamed-session", updated_at: "2025-01-03T00:00:05Z" } });
  await waitFor(() => env.boardCalls() >= 2, { timeoutMs: 500, what: "debounced board refetch" });
  assert.equal(env.element("#tb-title").textContent, "", "factory view keeps the topbar title empty across session_updated");
  assert.equal(env.element("#tb-badge").hidden, true, "badge stays hidden in factory view");
  assert.equal(env.element("#tb-actions").children.length, 0, "no live action buttons in factory view");
  assert.equal(env.element("#archive-banner").hidden, true, "archive banner untouched in factory view");
});

test("session_updated in factory view still keeps the sessions-view state refreshed", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, session_name: "renamed-session", updated_at: "2025-01-03T00:00:05Z" } });
  await new Promise((r) => setTimeout(r, 100));

  env.element("#view-sessions").click();
  assert.equal(env.element("#tb-title").textContent, "renamed-session", "sessions view paints the latest session meta on switch back");
  assert.equal(env.element("#board").hidden, true);
});

test("session_paused in factory view does not repaint the topbar or banner or connect an EventSource", async () => {
  const env = await bootApp();
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  assert.equal(env.element("#tb-title").textContent, "");

  const sessionESesBefore = env.eventSources.filter((e) => e.url.endsWith("/api/events")).length;
  env.fireSessionEvent({ type: "session_paused" });
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(env.element("#tb-title").textContent, "", "factory view keeps the topbar title empty across session_paused");
  assert.equal(env.element("#archive-banner").hidden, true, "archive banner untouched in factory view");
  assert.equal(env.eventSources.filter((e) => e.url.endsWith("/api/events")).length, sessionESesBefore, "no session EventSource connected in factory view");
});

test("session_closed in factory view does not repaint the topbar or banner", async () => {
  const env = await bootApp();
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });

  env.fireSessionEvent({ type: "session_closed" });
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(env.element("#tb-title").textContent, "", "factory view keeps the topbar title empty across session_closed");
  assert.equal(env.element("#archive-banner").hidden, true, "archive banner untouched in factory view");
});

test("session_paused in the sessions view still repaints via selectSession", async () => {
  const env = await bootApp();
  assert.equal(env.element("#tb-title").textContent, "test-session");

  const sessionESesBefore = env.eventSources.filter((e) => e.url.endsWith("/api/events")).length;
  env.fireSessionEvent({ type: "session_paused" });
  await waitFor(() => env.eventSources.filter((e) => e.url.endsWith("/api/events")).length > sessionESesBefore, { what: "re-select session" });
  assert.equal(env.element("#tb-title").textContent, "test-session");
});

test("switch to the factory view hides a pre-existing archive banner", async () => {
  const env = await bootApp({ metaOverride: { running: false, status: "closed" } });
  await waitFor(() => env.element("#archive-banner").hidden === false, { what: "archive banner" });
  assert.equal(env.element("#tb-title").textContent, "test-session");

  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  assert.equal(env.element("#archive-banner").hidden, true, "archive banner hidden in factory view");
  assert.equal(env.element("#tb-title").textContent, "");
});

test("switch to the factory view hides the reconnecting pill and keeps it hidden on stream errors", async () => {
  const env = await bootApp();
  const es = env.eventSources.find((e) => e.url.endsWith("/api/events"));
  assert.ok(es, "session EventSource");
  es.onerror();
  assert.equal(env.element("#conn").hidden, false, "reconnecting pill shown in sessions view");

  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  assert.equal(env.element("#conn").hidden, true, "reconnecting pill hidden in factory view");

  es.onerror();
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(env.element("#conn").hidden, true, "reconnecting pill stays hidden in factory view");
});

test("switch to the factory view hides a pre-existing busy banner and restores it on the way back", async () => {
  const env = await bootApp();
  env.context.startBusy("Pausing session and saving workspace…");
  try {
    assert.equal(env.element("#busy-banner").hidden, false, "busy banner visible in sessions view");

    env.element("#view-factory").click();
    await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
    assert.equal(env.element("#busy-banner").hidden, true, "busy banner hidden in factory view");

    env.element("#view-sessions").click();
    assert.equal(env.element("#busy-banner").hidden, false, "busy banner restored in sessions view");
  } finally {
    env.context.stopBusy();
  }
});

test("switch to the factory view keeps the busy banner hidden when no busy is in flight", async () => {
  const env = await bootApp();
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  assert.equal(env.element("#busy-banner").hidden, true);

  env.element("#view-sessions").click();
  assert.equal(env.element("#busy-banner").hidden, true, "busy banner stays hidden without a busy in flight");
});

test("Escape while the factory view is open does not abort the active run", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  env.fireSessionEvent({ type: "agent_start" });
  env.document._fire("keydown", ESC);
  assert.equal(env.abortCalls().length, 0, "no abort in factory view");
});

test("Escape while the factory view is open still dismisses the modal", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  env.element("#modal-backdrop").hidden = false;
  env.document._fire("keydown", ESC);
  assert.equal(env.element("#modal-backdrop").hidden, true, "modal dismissed in factory view");
  assert.equal(env.abortCalls().length, 0);
});

test("Escape aborts again after switching back to the sessions view", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  env.fireSessionEvent({ type: "agent_start" });
  env.element("#view-sessions").click();
  env.document._fire("keydown", ESC);
  assert.equal(env.abortCalls().length, 1, "sessions view aborts normally");
});

test("factory-stored boot with a #s/ deep link lands on the sessions view with that session selected (issue #514)", async () => {
  const env = await bootApp({
    storedView: "factory",
    hash: "#s/" + baseMeta.session_id,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] },
  });
  // An explicit #s/ URL outranks the stored factory preference at boot, and
  // the override is persisted so isBoardFamilyView() agrees with the UI.
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "hash session restored" });
  assert.equal(env.element("#view-sessions").classList.contains("active"), true);
  assert.equal(env.element("#view-factory").classList.contains("active"), false);
  assert.equal(env.element("#board").hidden, true);
  assert.equal(env.element("#scroll").hidden, false);
  assert.equal(env.storageView(), "sessions", "deep-link override persists through the same path setView() uses");
});

test("factory-view boot falls back to the first session on switch back", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] },
  });
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });
  assert.equal(env.element("#tb-title").textContent, "");

  env.element("#view-sessions").click();
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "session restored" });
  assert.equal(env.element("#board").hidden, true);
});

test("factory-stored boot with an unknown #s/ hash falls back to the first session (issue #514)", async () => {
  // The view override still happens; the unknown hash then falls back to the
  // first session exactly like the default boot does.
  const env = await bootApp({
    storedView: "factory",
    hash: "#s/does-not-exist",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] },
  });
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "session restored" });
  assert.equal(env.element("#view-sessions").classList.contains("active"), true);
});

test("factory-stored boot with a #task/ deep link opens the board Card Detail (issue #514)", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: cardDetailBoard(), hash: CARD_DETAIL_HASH });
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "detail restored on boot" });
  assert.equal(env.element("#view-factory").classList.contains("active"), true, "#task/ hash is honored by the stored factory view");
  assert.equal(env.element("#board").hidden, false, "board pane is mounted behind the open detail");
  assert.equal(env.storageView(), "factory", "no view change needed — the stored view already honors #task/");
  assert.ok(textTree(env.element("#board")).includes("planner-run"), "timeline rendered from the deep link");
});

test("flow-stored boot with a #task/ deep link stays in the flow view and opens the detail (issue #514)", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture(), hash: "#task/beta/repo/issue:8" });
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "card-detail").length === 1, { what: "flow detail restored on boot" });
  assert.equal(env.element("#view-flow").classList.contains("active"), true, "flow is board-family: the stored view stays");
  assert.equal(env.storageView(), "flow", "no spurious view rewrite for a hash flow already honors");
});

test("metrics-stored boot with a #task/ deep link falls back to the factory view (issue #514)", async () => {
  const env = await bootApp({ storedView: "metrics", boardResponse: cardDetailBoard(), hash: CARD_DETAIL_HASH });
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "factory detail restored on boot" });
  assert.equal(env.element("#view-factory").classList.contains("active"), true, "#task/ resolves metrics → factory at boot");
  assert.equal(env.element("#view-metrics").classList.contains("active"), false);
  assert.equal(env.storageView(), "factory", "the deep-link override is persisted");
});

test("sessions-stored boot with a #s/ deep link does not rewrite the view key (issue #514)", async () => {
  const env = await bootApp({ hash: "#s/" + baseMeta.session_id });
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "hash session restored" });
  assert.equal(env.element("#view-sessions").classList.contains("active"), true);
  assert.equal(env.storageView(), null, "a no-op override must not store the default view");
});

test("factory-stored boot with a #task/ hash for an absent card falls back to the board list (issue #514)", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: cardDetailBoard(), hash: "#task/alpha/repo/pr:42" });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card rendered" });
  assert.equal(env.element("#view-factory").classList.contains("active"), true);
  assert.equal(findChildrenByClass(env.element("#board"), "card-detail").length, 0, "no blank detail pane for an unresolvable #task hash");
});


test("factory-view chip click: explicit selection wins over the in-flight hash restore", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardMergedCard] },
    secondMeta: { session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "review" },
  });
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });
  assert.equal(env.element("#tb-title").textContent, "");

  // Hold both per-session fetches so the hash-restore (sess_1) resolves LAST,
  // mimicking the race the review flagged. Issue #514: a #s/ hash present at
  // boot would override the factory view, so stage the deep link after boot —
  // the chip click's switch to the sessions view is what starts the restore.
  env.holdSessionFetch(baseMeta.session_id);
  env.holdSessionFetch("sess_2");
  env.location.hash = "#s/" + baseMeta.session_id;

  const chip = findChildrenByClass(env.element("#board"), "bsess")[0];
  chip.click();

  // Explicit selection (sess_2) resolves first.
  env.releaseSessionFetch("sess_2");
  await waitFor(() => env.element("#tb-title").textContent === "second-sess", { what: "explicit session selected" });
  assert.equal(env.location.hash, "s/sess_2");

  // The hash-restore (sess_1) resolves later and must not overwrite the choice.
  env.releaseSessionFetch(baseMeta.session_id);
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(env.element("#tb-title").textContent, "second-sess", "restore must not overwrite the explicit selection");
  assert.equal(env.location.hash, "s/sess_2");
});

test("factory-view sidebar click: explicit selection wins over the in-flight hash restore", async () => {
  const second = { ...baseMeta, session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "review" };
  const env = await bootApp({
    storedView: "factory",
    sessionsList: [baseMeta, second],
    secondMeta: { session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "review" },
  });
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });

  env.holdSessionFetch(baseMeta.session_id);
  env.holdSessionFetch("sess_2");
  // Issue #514: a #s/ hash at boot would override the factory view, so stage
  // the deep link after boot and start the restore via the view switch.
  env.location.hash = "#s/" + baseMeta.session_id;
  env.element("#view-sessions").click();

  const items = findChildrenByClass(env.element("#session-list"), "sb-item");
  const btn = items.find((b) => textTree(b).includes("second-sess"));
  assert.ok(btn, "sidebar should list the second session");
  btn.click();

  env.releaseSessionFetch("sess_2");
  await waitFor(() => env.element("#tb-title").textContent === "second-sess", { what: "explicit session selected" });
  assert.equal(env.location.hash, "s/sess_2");

  env.releaseSessionFetch(baseMeta.session_id);
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(env.element("#tb-title").textContent, "second-sess", "restore must not overwrite the explicit selection");
  assert.equal(env.location.hash, "s/sess_2");
});

test("factory-view: two rapid explicit selections — stale older selection resolves last and must not overwrite", async () => {
  const second = { ...baseMeta, session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "review" };
  const env = await bootApp({
    storedView: "factory",
    // No #s/ hash: issue #514 makes a boot-time deep link override the
    // stored factory view; this race is purely between the two selections.
    sessionsList: [baseMeta, second],
    secondMeta: { session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "review" },
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] },
  });
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });

  env.holdSessionFetch(baseMeta.session_id);
  env.holdSessionFetch("sess_2");

  const items = findChildrenByClass(env.element("#session-list"), "sb-item");
  const first = items.find((b) => textTree(b).includes("test-session"));
  const secondBtn = items.find((b) => textTree(b).includes("second-sess"));
  assert.ok(first && secondBtn, "sidebar should list both sessions");
  // Rapid explicit selections: sess_1 first, sess_2 second.
  first.click();
  secondBtn.click();

  // Newer selection (sess_2) resolves first.
  env.releaseSessionFetch("sess_2");
  await waitFor(() => env.element("#tb-title").textContent === "second-sess", { what: "explicit session selected" });
  assert.equal(env.location.hash, "s/sess_2");

  // The stale older selection (sess_1) resolves last and must not paint the
  // topbar, connect an EventSource, or touch the hash.
  const sessionESesBefore = env.eventSources.filter((e) => e.url.endsWith("/api/events")).length;
  env.releaseSessionFetch(baseMeta.session_id);
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(env.element("#tb-title").textContent, "second-sess", "stale selection must not overwrite the newer topbar");
  assert.equal(env.location.hash, "s/sess_2");
  assert.equal(env.eventSources.filter((e) => e.url.endsWith("/api/events")).length, sessionESesBefore, "stale selection must not connect an EventSource");
});

// ── issue #351: archived sessions are hidden from the sidebar by default ──

test("sessions sidebar hides archived sessions by default; show-archived reveals + marks them; clear resets", async () => {
  const archivedSess = { ...baseMeta, session_id: "sess_arch", session_name: "retired-sess", running: false, status: "closed", archived: true };
  const env = await bootApp({ sessionsList: [baseMeta, archivedSess] });
  const items = () => findChildrenByClass(env.element("#session-list"), "sb-item");
  const hasArchived = () => items().some((b) => textTree(b).includes("retired-sess"));
  await waitFor(() => items().length > 0, { what: "sidebar list painted" });
  assert.ok(items().some((b) => textTree(b).includes("test-session")), "non-archived session listed");
  assert.ok(!hasArchived(), "archived session hidden by default");

  const cb = env.element("#sb-show-archived");
  cb.checked = true;
  cb._fire("change", {});
  const shown = items().find((b) => textTree(b).includes("retired-sess"));
  assert.ok(shown, "archived session appears when show-archived is checked");
  assert.ok(shown.className.split(" ").includes("archived"), "shown item carries the archived class (mirrors .bsess.archived)");
  assert.ok(textTree(shown).includes("archived"), "sub-row marks the session as archived");

  cb.checked = false;
  cb._fire("change", {});
  assert.ok(!hasArchived(), "unchecking show-archived hides the archived session again");

  // Re-check, then #sb-clear resets everything, including the checkbox.
  cb.checked = true;
  cb._fire("change", {});
  assert.ok(hasArchived(), "archived session visible after re-checking");
  env.element("#sb-clear").click();
  assert.equal(cb.checked, false, "clear filters resets the show-archived checkbox");
  assert.ok(!hasArchived(), "archived session hidden again after clear filters");
});

// ── issue #378: sidebar sorts by started_at desc so live flushes don't reshuffle ──

test("sidebar orders by started_at desc, not updated_at, and stays put across session_updated flushes", async () => {
  // sess_1 (boot meta): OLDER started_at but NEWER updated_at than sess_2.
  const metaA = { ...baseMeta, session_id: "sess_a", status: "active", started_at: "2025-01-01T00:00:00Z", updated_at: "2025-01-05T00:00:00Z" };
  // sess_2: NEWER started_at but OLDER updated_at than sess_a.
  const metaB = { ...baseMeta, session_id: "sess_b", session_name: "fresher-start", running: false, status: "active", session_kind: "review", started_at: "2025-01-03T00:00:00Z", updated_at: "2025-01-04T00:00:00Z" };
  const env = await bootApp({
    metaOverride: { session_id: "sess_a", started_at: "2025-01-01T00:00:00Z", updated_at: "2025-01-05T00:00:00Z" },
    secondMeta: metaB,
    sessionsList: [metaA, metaB],
  });
  const items = () => findChildrenByClass(env.element("#session-list"), "sb-item");
  const order = () => items().map((b) => (textTree(b).includes("fresher-start") ? "B" : textTree(b).includes(baseMeta.session_name) ? "A" : "?"));
  await waitFor(() => items().length === 2, { what: "sidebar list painted" });

  // started_at desc wins: B (newer start) sorts above A despite A's newer updated_at.
  assert.deepEqual(order(), ["B", "A"], "started_at desc governs order, not updated_at");

  // A daemon flush bumps A's updated_at again — order must not change.
  env.fireHubEvent({ type: "session_updated", session: { ...metaA, updated_at: "2025-01-09T00:00:00Z" } });
  await new Promise((r) => setTimeout(r, 50));
  assert.deepEqual(order(), ["B", "A"], "session_updated flush does not reshuffle the sidebar");
});

test("switching to the sessions view with no pending explicit selection still restores the hash session", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] },
  });
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });
  // Issue #514: a #s/ hash at boot would override the factory view outright,
  // so stage the hash after boot to exercise the switch-back restore path.
  env.location.hash = "#s/" + baseMeta.session_id;
  env.element("#view-sessions").click();
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "hash restore" });
  assert.equal(env.location.hash, "s/" + baseMeta.session_id);
});

// ── issue #60: check conclusions, pr fallback, archive-banner restore ──

const boardChecksCard = (checks) => ({
  repo: "owner/repo",
  issue_number: 7,
  issue: null,
  pr_number: 11,
  pr: { number: 11, title: "check polish", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-7", body: "", changed_files: 2, additions: 10, deletions: 2, html_url: "https://github.com/owner/repo/pull/11" },
  checks,
  main_build: null,
  policy: null,
  sessions: [],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
});

test("completed checks with success/skipped/neutral render checks pass; failure renders checks fail", async () => {
  const env = await bootApp({ boardResponse: {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [
      boardChecksCard([{ name: "ci", status: "completed", conclusion: "success" }]),
      boardChecksCard([{ name: "ci", status: "completed", conclusion: "skipped" }]),
      boardChecksCard([{ name: "ci", status: "completed", conclusion: "neutral" }]),
      boardChecksCard([{ name: "ci", status: "completed", conclusion: "failure" }]),
    ],
  } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 4, { what: "board cards" });
  const chips = findChildrenByClass(env.element("#board"), "bchip").map((c) => c.textContent);
  assert.equal(chips.filter((t) => t === "checks pass").length, 3, `expected 3 checks pass chips, got: ${JSON.stringify(chips)}`);
  assert.equal(chips.filter((t) => t === "checks fail").length, 1, `expected 1 checks fail chip, got: ${JSON.stringify(chips)}`);
});

test("action_required check renders pending/warn (not fail)", async () => {
  const env = await bootApp({ boardResponse: {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [boardChecksCard([{ name: "ci", status: "completed", conclusion: "action_required" }])],
  } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board cards" });
  const chips = findChildrenByClass(env.element("#board"), "bchip");
  const pending = chips.filter((c) => c.textContent === "checks pending");
  assert.equal(pending.length, 1, `expected 1 checks pending chip, got: ${JSON.stringify(chips.map((c) => c.textContent))}`);
  assert.ok(pending[0].className.split(/\s+/).includes("warn"), `checks pending chip must be warn class, got: ${pending[0].className}`);
  assert.ok(!chips.some((c) => c.textContent === "checks fail"), "action_required must not render checks fail");
});

test("cancelled check renders a distinct non-red chip", async () => {
  const env = await bootApp({ boardResponse: {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [boardChecksCard([{ name: "ci", status: "completed", conclusion: "cancelled" }])],
  } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board cards" });
  const chips = findChildrenByClass(env.element("#board"), "bchip");
  const cancelled = chips.filter((c) => c.textContent === "checks cancelled");
  assert.equal(cancelled.length, 1, `expected 1 checks cancelled chip, got: ${JSON.stringify(chips.map((c) => c.textContent))}`);
  assert.ok(!cancelled[0].className.includes("fail"), `cancel chip must not be fail class, got: ${cancelled[0].className}`);
  assert.ok(!chips.some((c) => c.textContent === "checks fail"), "cancelled must not render checks fail");
});

test("cancelled main_build renders a distinct non-red chip", async () => {
  const card = boardChecksCard([{ name: "ci", status: "completed", conclusion: "success" }]);
  card.main_build = { status: "completed", conclusion: "cancelled", html_url: "https://example/run/1" };
  const env = await bootApp({ boardResponse: {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [card],
  } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board cards" });
  const chips = findChildrenByClass(env.element("#board"), "bchip");
  const cancelled = chips.filter((c) => c.textContent === "main build cancelled");
  assert.equal(cancelled.length, 1, `expected 1 main build cancelled chip, got: ${JSON.stringify(chips.map((c) => c.textContent))}`);
  assert.ok(!chips.some((c) => c.textContent === "main build ✗"), "cancelled main build must not render ✗");
});

test("merged card: checks chip shows head-CI labels, main build chip shows merge-commit CI (distinct, never conflated)", async () => {
  const env = await bootApp({ boardResponse: {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [{
      ...boardChecksCard([{ name: "ci", status: "completed", conclusion: "success" }]),
      issue_number: 9,
      pr_number: 14,
      pr: { number: 14, title: "ship it", state: "closed", merged: true, merged_at: "2025-01-02T00:00:00Z", merge_commit_sha: "abc123", base: "main", head: "bot/issue-9", body: "", changed_files: 8, additions: 200, deletions: 30, html_url: "https://github.com/owner/repo/pull/14" },
      checks: [{ name: "ci", status: "completed", conclusion: "success" }],
      main_build: { status: "completed", conclusion: "failure", html_url: "https://example/run/1" },
    }],
  } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const chips = findChildrenByClass(env.element("#board"), "bchip").map((c) => c.textContent);
  // The checks chip always shows the PR head-commit CI (it now shows success
  // even though the merge-commit main build failed).
  assert.ok(chips.includes("checks pass"), `expected checks pass chip, got: ${JSON.stringify(chips)}`);
  assert.ok(!chips.includes("checks fail"), `head CI green must not be conflated with merge-commit red, got: ${JSON.stringify(chips)}`);
  assert.ok(chips.includes("main build ✗"), `expected main build failure chip, got: ${JSON.stringify(chips)}`);
});

test("card with pr: null and pr_number renders PR #<n> instead of no PR yet / authoring", async () => {
  const env = await bootApp({ boardResponse: {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [{
      repo: "owner/repo",
      issue_number: 7,
      issue: null,
      pr_number: 52,
      pr: null,
      checks: [],
      main_build: null,
      policy: null,
      sessions: [],
      stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
    }],
  } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const text = textTree(card);
  assert.ok(text.includes("PR #52"), `expected fallback PR chip in the card, got: ${text}`);
  assert.ok(!text.includes("no PR yet"), `expected no "no PR yet" for pr_number fallback, got: ${text}`);
  assert.ok(!text.includes("authoring"), `expected no "authoring" chip for pr_number fallback, got: ${text}`);
  const chips = findChildrenByClass(card, "bchip").map((c) => c.textContent);
  assert.ok(chips.includes("PR #52"), `expected PR #52 chip, got: ${JSON.stringify(chips)}`);
});

test("switching to factory and back restores the archive banner for paused/archived/needs-attention sessions", async () => {
  for (const metaOverride of [
    { running: false, status: "paused", session_name: "paused-sess" },
    { running: false, status: "closed", session_name: "closed-sess" },
    { running: true, status: "needs-attention", session_name: "attention-sess" },
  ]) {
    const env = await bootApp({ metaOverride, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
    assert.equal(env.element("#archive-banner").hidden, false, `${metaOverride.status}: banner shown at boot`);

    env.element("#view-factory").click();
    await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
    assert.equal(env.element("#archive-banner").hidden, true, `${metaOverride.status}: banner hidden in factory view`);

    env.element("#view-sessions").click();
    assert.equal(env.element("#archive-banner").hidden, false, `${metaOverride.status}: banner restored when switching back`);
    assert.equal(env.element("#tb-title").textContent, metaOverride.session_name);
  }
});

test("switching back from the factory view keeps the archive banner hidden for a live active session", async () => {
  const env = await bootApp({ boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  assert.equal(env.element("#archive-banner").hidden, true, "live active session: banner hidden at boot");
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  env.element("#view-sessions").click();
  assert.equal(env.element("#archive-banner").hidden, true, "banner stays hidden for live active session");
});

// ── factory board ergonomics (issue #64) ──

const boardStandaloneClosedCard = {
  repo: "owner/repo",
  issue_number: 0,
  pr_number: 0,
  sessions: [
    { session_id: "sess_rd1", session_name: "draft-1", session_kind: "release-draft", status: "closed", updated_at: "2025-01-02T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardPipelineCard = {
  repo: "owner/repo",
  issue_number: 21,
  issue: { number: 21, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/21" },
  pr_number: 22,
  pr: { number: 22, title: "work", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-21", body: "", changed_files: 1, additions: 10, deletions: 1, html_url: "https://github.com/owner/repo/pull/22" },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_p1", session_name: "worker-p", session_kind: "interactive", status: "active", updated_at: "2025-01-02T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

// ── factory board write controls (issue #62) ──

function walkElements(node) {
  const out = [];
  for (const c of node.children || []) {
    if (c instanceof FakeElement) { out.push(c); out.push(...walkElements(c)); }
  }
  return out;
}

function findElement(node, pred) {
  return walkElements(node).find(pred) || null;
}

function findButtonByText(node, text) {
  return walkElements(node).find((e) => e.tagName === "BUTTON" && e.textContent === text) || null;
}

const boardIssueOnlyCard = {
  repo: "owner/repo",
  issue_number: 21,
  issue: { number: 21, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/21" },
  pr_number: 0,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [],
  stats: { tokens: {}, tool_calls: 3, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardPrOpenCard = {
  repo: "owner/repo",
  issue_number: 22,
  issue: { number: 22, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/22" },
  pr_number: 31,
  pr: { number: 31, title: "fix it", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-22", body: "", changed_files: 3, additions: 120, deletions: 10, html_url: "https://github.com/owner/repo/pull/31" },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [],
  stats: { tokens: {}, tool_calls: 3, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardWipCard = {
  repo: "owner/repo",
  issue_number: 23,
  issue: { number: 23, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/23" },
  pr_number: 32,
  pr: { number: 32, title: "wip fix", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-23", body: "", changed_files: 2, additions: 50, deletions: 5, html_url: "https://github.com/owner/repo/pull/32" },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_wip", session_name: "worker-wip", session_kind: "write-branch", status: "closed", run_id: "12345", has_wip_patch: true, updated_at: "2025-01-03T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardWipIssueOnlyCard = {
  repo: "owner/repo",
  issue_number: 24,
  issue: { number: 24, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/24" },
  pr_number: 0,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_wip2", session_name: "worker-wip-2", session_kind: "write-branch", status: "closed", run_id: "777", has_wip_patch: true, updated_at: "2025-01-03T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

// Hub sorts sessions within a card updated-at descending, so the newest
// write-branch WIP session comes first. Resume WIP must dispatch the newest.
const boardMultiWipCard = {
  repo: "owner/repo",
  issue_number: 25,
  issue: { number: 25, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/25" },
  pr_number: 33,
  pr: { number: 33, title: "wip fix", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-25", body: "", changed_files: 2, additions: 50, deletions: 5, html_url: "https://github.com/owner/repo/pull/33" },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_wip_new", session_name: "worker-wip-new", session_kind: "write-branch", status: "closed", run_id: "run-new", has_wip_patch: true, updated_at: "2025-01-04T00:00:00Z" },
    { session_id: "sess_wip_old", session_name: "worker-wip-old", session_kind: "write-branch", status: "closed", run_id: "run-old", has_wip_patch: true, updated_at: "2025-01-03T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const wipMe = { user: "alice", email: "alice@example.com", logoutUrl: "", canWriteGitHub: true };
const noWriteMe = { user: "alice", email: "alice@example.com", logoutUrl: "", canWriteGitHub: false };

const writeCardsResponse = () => ({
  generated_at: "2025-01-03T00:00:00Z",
  github_configured: true,
  cards: [boardIssueOnlyCard, boardPrOpenCard, boardWipCard],
});

test("canWriteGitHub:false renders zero write controls (header and cards)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: noWriteMe, boardResponse: writeCardsResponse() });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 3, { what: "board cards" });

  assert.equal(findChildrenByClass(env.element("#board"), "board-new-issue").length, 0, "+ New Issue hidden when read-only");
  assert.equal(findChildrenByClass(env.element("#board"), "bact").length, 0, "no action buttons when read-only");
  assert.equal(findChildrenByClass(env.element("#board"), "board-guidance").length, 0, "no guidance forms when read-only");
  assert.equal(findChildrenByClass(env.element("#board"), "board-action-feedback").length, 0, "no feedback when read-only");
});

test("canWriteGitHub:true renders Solve/Fix/Resume WIP and dispatches the expected payloads", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: writeCardsResponse() });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 3, { what: "board cards" });
  await waitFor(() => env.element("#board").children.some((c) => c instanceof FakeElement && (c.className || "") === "board-head" && findChildrenByClass(c, "board-new-issue").length === 1), { what: "+ New Issue button" });

  const cards = findChildrenByClass(env.element("#board"), "board-card");
  const [issueCard, prCard, wipCard] = cards;
  assert.ok(findButtonByText(issueCard, "Solve"), "Solve on open issue card");
  assert.equal(findButtonByText(issueCard, "Fix"), null, "no Fix without a PR");
  assert.equal(findButtonByText(issueCard, "Resume WIP"), null, "no Resume WIP without a write-branch patch");
  assert.ok(findButtonByText(prCard, "Fix"), "Fix on open PR card");
  assert.equal(findButtonByText(prCard, "Solve"), null, "no Solve once a PR exists");
  assert.ok(findButtonByText(wipCard, "Resume WIP"), "Resume WIP on card with write-branch WIP patch");

  // Solve with guidance → POST /api/board/solve
  findButtonByText(issueCard, "Solve").click();
  const guidance = findElement(issueCard, (e) => (e.className || "").includes("board-guidance"));
  assert.ok(guidance, "guidance form appears");
  assert.equal(guidance.hidden, false);
  const ta = walkElements(guidance).find((e) => e.tagName === "TEXTAREA");
  ta.value = "focus on the retry logic";
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "Solve POST" });
  const solveCall = env.boardActionCalls().find((c) => c.url === "/api/board/solve");
  assert.equal(solveCall.method, "POST");
  assert.deepEqual(solveCall.body, { repo: "owner/repo", issue_number: 21, extra_instructions: "focus on the retry logic" });

  // Fix without guidance → POST /api/board/fix
  findButtonByText(prCard, "Fix").click();
  const fixGuidance = findElement(prCard, (e) => (e.className || "").includes("board-guidance"));
  findButtonByText(fixGuidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/fix" && c.body.pr_number === 31), { what: "Fix POST" });
  const fixCall = env.boardActionCalls().find((c) => c.url === "/api/board/fix" && c.body.pr_number === 31);
  assert.equal(fixCall.method, "POST");
  assert.equal(fixCall.body.extra_instructions, "");

  // Resume WIP → POST /api/board/fix with resume_run_id (PR exists)
  findButtonByText(wipCard, "Resume WIP").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/fix" && c.body.resume_run_id === "12345"), { what: "Resume WIP POST" });
  const wipCall = env.boardActionCalls().find((c) => c.url === "/api/board/fix" && c.body.resume_run_id === "12345");
  assert.deepEqual(wipCall.body, { repo: "owner/repo", pr_number: 32, resume_run_id: "12345" });
});

test("Resume WIP posts to /api/board/solve when the card has an issue but no PR", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardWipIssueOnlyCard] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.ok(findButtonByText(card, "Resume WIP"), "Resume WIP shown");
  findButtonByText(card, "Resume WIP").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve" && c.body.resume_run_id === "777"), { what: "Resume WIP POST" });
  const wipCall = env.boardActionCalls().find((c) => c.url === "/api/board/solve" && c.body.resume_run_id === "777");
  assert.deepEqual(wipCall.body, { repo: "owner/repo", issue_number: 24, resume_run_id: "777" });
});

test("Resume WIP resumes the newest write-branch WIP session (first by updated-desc)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-04T00:00:00Z", github_configured: true, cards: [boardMultiWipCard] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.ok(findButtonByText(card, "Resume WIP"), "Resume WIP shown");
  findButtonByText(card, "Resume WIP").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/fix" && c.body.resume_run_id === "run-new"), { what: "Resume WIP POST" });
  const wipCall = env.boardActionCalls().find((c) => c.url === "/api/board/fix" && c.body.resume_run_id === "run-new");
  assert.deepEqual(wipCall.body, { repo: "owner/repo", pr_number: 33, resume_run_id: "run-new" });
  assert.equal(env.boardActionCalls().some((c) => c.body && c.body.resume_run_id === "run-old"), false, "must not resume the stale WIP run");
});

// Dependency visibility (issue #212): a card with blocked_by renders
// "blocked by #N" chips plus a queued-solve chip, and its Solve button is
// dimmed/disabled with a tooltip — clicks never post /api/board/solve.
const boardBlockedIssueCard = {
  ...boardIssueOnlyCard,
  blocked_by: [12, 34],
  issue: { ...boardIssueOnlyCard.issue, labels: ["queued-solve"] },
};

test("blocked card shows blocked-by/queued-solve chips and a disabled Solve that never posts", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardBlockedIssueCard] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];

  const chipTexts = findChildrenByClass(card, "bchip").map((c) => c.textContent);
  assert.ok(chipTexts.includes("blocked by #12"), `blocked by #12 chip present, got ${JSON.stringify(chipTexts)}`);
  assert.ok(chipTexts.includes("blocked by #34"), `blocked by #34 chip present, got ${JSON.stringify(chipTexts)}`);
  assert.ok(chipTexts.includes("queued-solve"), `queued-solve chip present, got ${JSON.stringify(chipTexts)}`);

  const solve = findButtonByText(card, "Solve");
  assert.ok(solve, "Solve button still renders (dimmed, not hidden)");
  assert.equal(solve.disabled, true, "Solve is disabled while blocked");
  const title = solve.title || "";
  assert.ok(title.includes("#12") && title.includes("#34"), `tooltip lists open deps, got ${JSON.stringify(title)}`);
  assert.ok(title.includes("queued-solve"), `tooltip notes queued-solve, got ${JSON.stringify(title)}`);

  solve.click();
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(env.boardActionCalls().filter((c) => c.url === "/api/board/solve").length, 0, "no /api/board/solve post while blocked");
});

// A resumed fork consumes the source's WIP patch (issue #227): once the fork
// exists on the card, the source's stale has_wip_patch flag must not keep
// offering "Resume WIP" — regardless of whether the (legacy) fork itself
// carries the flag with the inherited base SHA or not.
const boardConsumedWipCard = (forkHasWipPatch) => ({
  repo: "owner/repo",
  issue_number: 26,
  issue: { number: 26, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/26" },
  pr_number: 34,
  pr: { number: 34, title: "wip fix", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-26", body: "", changed_files: 2, additions: 50, deletions: 5, html_url: "https://github.com/owner/repo/pull/34" },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_resumed", session_name: "worker-wip-resumed", session_kind: "write-branch", status: "closed", run_id: "run-resumed", forked_from: "sess_wip_src", has_wip_patch: forkHasWipPatch, wip_patch_base_sha: "sha-src", updated_at: "2025-01-05T00:00:00Z" },
    { session_id: "sess_wip_src", session_name: "worker-wip-src", session_kind: "write-branch", status: "closed", run_id: "run-src", has_wip_patch: true, wip_patch_base_sha: "sha-src", updated_at: "2025-01-03T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
});

test("Resume WIP hides once the WIP patch is consumed by a fork (fork flag true and false)", async () => {
  for (const forkHasWipPatch of [true, false]) {
    const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-05T00:00:00Z", github_configured: true, cards: [boardConsumedWipCard(forkHasWipPatch)] } });
    await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "card" });
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    assert.equal(findButtonByText(card, "Resume WIP"), null, `no Resume WIP when the patch is consumed by a fork (fork has_wip_patch=${forkHasWipPatch})`);
  }
});

// A resumed run that fails resumably again captures its own fresh patch (new
// base SHA): it must keep offering "Resume WIP" and dispatch that session's
// fresh run_id, not the consumed source run.
const boardRefailedWipCard = {
  repo: "owner/repo",
  issue_number: 27,
  issue: { number: 27, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/27" },
  pr_number: 35,
  pr: { number: 35, title: "wip fix", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-27", body: "", changed_files: 2, additions: 50, deletions: 5, html_url: "https://github.com/owner/repo/pull/35" },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_refail", session_name: "worker-wip-refail", session_kind: "write-branch", status: "closed", run_id: "run-refail", forked_from: "sess_wip_src", has_wip_patch: true, wip_patch_base_sha: "sha-new", updated_at: "2025-01-05T00:00:00Z" },
    { session_id: "sess_wip_src", session_name: "worker-wip-src", session_kind: "write-branch", status: "closed", run_id: "run-src", has_wip_patch: true, wip_patch_base_sha: "sha-src", updated_at: "2025-01-03T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

test("Resume WIP reappears for a re-failed resumed session with its own fresh patch", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-05T00:00:00Z", github_configured: true, cards: [boardRefailedWipCard] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "card" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.ok(findButtonByText(card, "Resume WIP"), "Resume WIP shown for the fresh patch");
  findButtonByText(card, "Resume WIP").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/fix" && c.body.resume_run_id === "run-refail"), { what: "Resume WIP POST" });
  const wipCall = env.boardActionCalls().find((c) => c.url === "/api/board/fix" && c.body.resume_run_id === "run-refail");
  assert.deepEqual(wipCall.body, { repo: "owner/repo", pr_number: 35, resume_run_id: "run-refail" });
  assert.equal(env.boardActionCalls().some((c) => c.body && c.body.resume_run_id === "run-src"), false, "must not resume the consumed source run");
});

test("Solve guidance is optional: empty instructions dispatch with an empty string", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardIssueOnlyCard] } });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  findButtonByText(card, "Solve").click();
  const guidance = findElement(card, (e) => (e.className || "").includes("board-guidance"));
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "Solve POST" });
  const call = env.boardActionCalls().find((c) => c.url === "/api/board/solve");
  assert.equal(call.body.extra_instructions, "");
});

// Open guidance panels survive SSE-driven board repaints (issue #377): the
// card region is rebuilt on every hub event, but the panel stays open with
// its typed instructions until Cancel or a successful dispatch/link.
const issueBoardResponse = () => ({ generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardIssueOnlyCard] });

function openSolveGuidance(env) {
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.ok(card, "board card present");
  findButtonByText(card, "Solve").click();
  const guidance = findElement(card, (e) => (e.className || "").includes("board-guidance"));
  assert.ok(guidance, "guidance form appears");
  assert.equal(guidance.hidden, false);
  const ta = walkElements(guidance).find((e) => e.tagName === "TEXTAREA");
  assert.ok(ta, "guidance textarea present");
  return { card, guidance, ta };
}

function currentGuidanceState(env) {
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const guidance = card ? findElement(card, (e) => (e.className || "").includes("board-guidance")) : null;
  const ta = guidance ? walkElements(guidance).find((e) => e.tagName === "TEXTAREA") : null;
  return { guidance, ta };
}

test("open Solve guidance survives a board_updated hub repaint with its typed text (issue #377)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  const { ta } = openSolveGuidance(env);
  ta.value = "keep retrying with backoff";
  ta._fire("input");

  const before = env.boardCalls();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch" });
  // The repaint rebuilds every card: wait for a fresh card element, then the
  // guidance panel must be visible again with the typed text intact.
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    if (!card || card === staleCard) return false;
    const { guidance, ta: freshTa } = currentGuidanceState(env);
    return guidance && guidance.hidden === false && freshTa && freshTa.value === "keep retrying with backoff";
  }, { timeoutMs: 3000, what: "guidance restored with text after board_updated repaint" });
});

test("open Fix guidance survives a session_updated hub repaint with its typed text (issue #377)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  const { ta } = openSolveGuidance(env);
  ta.value = "scope to the handler only";
  ta._fire("input");

  const before = env.boardCalls();
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: "2025-01-03T00:00:05Z" } });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch on session_updated" });
  await waitFor(() => {
    const { guidance, ta: freshTa } = currentGuidanceState(env);
    return guidance && guidance.hidden === false && freshTa && freshTa.value === "scope to the handler only";
  }, { timeoutMs: 3000, what: "guidance restored with text after session_updated repaint" });
});

test("Cancel clears the persisted guidance state so repaints leave the panel closed (issue #377)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "instructions to discard";
  ta._fire("input");
  findButtonByText(guidance, "Cancel").click();
  assert.equal(guidance.hidden, true, "Cancel closes the panel");

  const before = env.boardCalls();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch" });
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    return card && card !== staleCard;
  }, { timeoutMs: 3000, what: "board repaint after cancel" });
  const { guidance: g2, ta: ta2 } = currentGuidanceState(env);
  assert.ok(g2, "guidance element exists on the fresh card");
  assert.equal(g2.hidden, true, "guidance stays closed after Cancel across repaints");
  assert.ok(!ta2 || ta2.value === "", "no instructions leak back in after Cancel");
});

test("a successful Dispatch clears the guidance state so the panel stays closed after refresh (issue #377)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "dispatch me";
  ta._fire("input");
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "Solve POST" });

  // Dispatch success triggers its own loadBoard(); wait for that refresh and
  // assert the fresh card renders with the guidance panel closed.
  const before = env.boardCalls();
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "post-dispatch board refresh" });
  await waitFor(() => {
    const { guidance: g, ta: ta2 } = currentGuidanceState(env);
    return g && g.hidden === true && (!ta2 || ta2.value === "");
  }, { timeoutMs: 3000, what: "guidance stays closed after a successful dispatch" });
});

test("a failed dispatch keeps the guidance state so repaints restore the typed instructions (issue #377)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardActionFail: 403, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "do not lose these";
  ta._fire("input");
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "failing Solve POST" });

  // The dispatch failed: the next repaint must re-open the panel with the
  // typed instructions intact instead of dropping them.
  const before = env.boardCalls();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch" });
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    if (!card || card === staleCard) return false;
    const { guidance: g, ta: freshTa } = currentGuidanceState(env);
    return g && g.hidden === false && freshTa && freshTa.value === "do not lose these";
  }, { timeoutMs: 3000, what: "guidance restored with text after failed dispatch" });
});

test("a failed dispatch re-opens the guidance panel with its text even without any SSE repaint (issue #377 review)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardActionFail: 403, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "restore me on failure";
  ta._fire("input");
  const boardCallsBefore = env.boardCalls();
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "failing Solve POST" });

  // No SSE event is fired: the catch path itself must re-open the panel on
  // the same card so the typed instructions never appear lost in an idle UI.
  await waitFor(() => {
    return guidance.hidden === false && ta.value === "restore me on failure";
  }, { timeoutMs: 3000, what: "panel re-opened with text right after the failure" });
  const fb = findElement(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, (e) => (e.className || "").includes("board-action-feedback"));
  assert.ok(fb && !fb.hidden, "failure feedback is shown alongside the restored panel");
  assert.equal(env.boardCalls(), boardCallsBefore, "no extra board reload was needed to restore the panel");
});

test("an SSE repaint during an in-flight dispatch does not re-open the guidance panel for a duplicate submit (issue #377 review)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  env.holdIssues(); // keep POST /api/board/solve in flight past the repaint
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "only dispatch once";
  ta._fire("input");
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "in-flight Solve POST" });

  // Repaint while the dispatch is in flight: the persisted entry is pending,
  // so the re-apply block must NOT re-open a fresh, re-enabled panel.
  const before = env.boardCalls();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch" });
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    return card && card !== staleCard;
  }, { timeoutMs: 3000, what: "board repaint mid-dispatch" });
  const { guidance: g2 } = currentGuidanceState(env);
  assert.ok(g2, "guidance element exists on the fresh card");
  assert.equal(g2.hidden, true, "panel stays closed while its dispatch is in flight");
  const midCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  const midSolve = midCard && findButtonByText(midCard, "Solve");
  assert.ok(midSolve, "Solve button renders on the repainted card");
  assert.equal(midSolve.disabled, true, "repainted card's Solve button is disabled while its dispatch is pending (no duplicate-submit entry point)");
  assert.equal(env.boardActionCalls().filter((c) => c.url === "/api/board/solve").length, 1, "no duplicate solve POST while pending");

  // Releasing the gate lets the dispatch succeed; the entry is cleared and
  // the panel stays closed on the resulting refresh, with Solve re-enabled.
  env.releaseIssues();
  await waitFor(() => {
    const { guidance: g3 } = currentGuidanceState(env);
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    const b = card && findButtonByText(card, "Solve");
    return g3 && g3.hidden === true && b && b.disabled === false;
  }, { timeoutMs: 3000, what: "panel stays closed and Solve re-enabled after the pending dispatch resolves" });
  assert.equal(env.boardActionCalls().filter((c) => c.url === "/api/board/solve").length, 1, "still exactly one solve POST overall");
});

test("a dispatch failure after an SSE repaint detached the card restores the panel and error on the fresh card (issue #380 review)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardActionFail: 403, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  env.holdIssues(); // keep POST /api/board/solve in flight across the repaint
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "survive the repaint";
  ta._fire("input");
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "in-flight Solve POST" });

  // Repaint while the POST is pending: the stale card (and its guidance /
  // feedback elements) is detached; the pending entry keeps the panel closed.
  const before = env.boardCalls();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch" });
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    return card && card !== staleCard;
  }, { timeoutMs: 3000, what: "board repaint mid-dispatch" });

  // Release the POST with a 403: the catch must notice the captured guidance
  // is detached and repaint instead of mutating the off-DOM subtree, so the
  // re-apply path re-opens the panel with the error on the live card.
  env.releaseIssues();
  await waitFor(() => {
    const { guidance: g3, ta: ta3 } = currentGuidanceState(env);
    return g3 && g3.hidden === false && ta3 && ta3.value === "survive the repaint";
  }, { timeoutMs: 3000, what: "panel restored on the live card after the failure" });
  const fb = findElement(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, (e) => (e.className || "").includes("board-action-feedback"));
  assert.ok(fb && !fb.hidden, "failure feedback is shown on the fresh card");
  assert.ok(fb.textContent.includes("forbidden"), "the failed POST's error message is visible");
});

test("a Link Issue # failure after an SSE repaint detached the card restores the panel and error on the fresh card (issue #380 review)", async () => {
  const env = await bootApp({
    meResponse: writeMe,
    settingsActionFailMsg: "forbidden: github actions require proxy-headers auth",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [plannerCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Link Issue #"), { what: "card Link Issue #" });
  env.holdSettings(); // keep the settings POST in flight across the repaint
  findButtonByText(env.element("#board"), "Link Issue #").click();
  const issueInput = walkElements(env.element("#board")).find((e) => e.tagName === "INPUT" && (e.className || "").includes("board-link-issue-input"));
  assert.ok(issueInput, "issue number input shown");
  issueInput.value = "74";
  issueInput._fire("input"); // persist the typed number into the open entry
  const linkButton = walkElements(env.element("#board")).find((e) => e.tagName === "BUTTON" && e.textContent === "Link");
  assert.ok(linkButton, "Link button shown");
  linkButton.click();
  await waitFor(() => env.settingsCalls().length > 0, { what: "in-flight settings POST" });

  // Repaint while the POST is pending: the stale card is detached; the
  // pending entry keeps the panel closed on the fresh card.
  const before = env.boardCalls();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch" });
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    return card && card !== staleCard;
  }, { timeoutMs: 3000, what: "board repaint mid-link" });
  const midLinkBtn = findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Link Issue #");
  assert.ok(midLinkBtn, "Link Issue # button renders on the repainted card");
  assert.equal(midLinkBtn.disabled, true, "repainted card's Link Issue # button is disabled while its POST is pending (no duplicate-submit entry point)");

  // Release the POST with a failure: the link panel must re-appear on the
  // live card with the typed issue number and the error visible.
  env.releaseSettings();
  await waitFor(() => {
    const input = walkElements(env.element("#board")).find((e) => e.tagName === "INPUT" && (e.className || "").includes("board-link-issue-input"));
    return input && input.value === "74";
  }, { timeoutMs: 3000, what: "link panel restored on the live card after the failure" });
  const fb = findElement(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, (e) => (e.className || "").includes("board-action-feedback"));
  assert.ok(fb && !fb.hidden, "failure feedback is shown on the fresh card");
  assert.ok(fb.textContent.includes("forbidden"), "the failed POST's error message is visible");
});

test("a successful dispatch after an SSE repaint detached the card paints the confirmation on the fresh card (issue #380 review)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  env.holdIssues(); // keep POST /api/board/solve in flight across the repaint
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "confirm across the repaint";
  ta._fire("input");
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "in-flight Solve POST" });

  // Repaint while the POST is pending: the stale card (and its feedback
  // element) is detached; the pending entry keeps the panel closed.
  const before = env.boardCalls();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch" });
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    return card && card !== staleCard;
  }, { timeoutMs: 3000, what: "board repaint mid-dispatch" });

  // Release the POST with success: the ✓ confirmation must land on the
  // fresh card's feedback (persisted ok marker) instead of being painted
  // onto the detached element where the user never sees it.
  env.releaseIssues();
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    const fbe = card && findElement(card, (e) => (e.className || "").includes("board-action-feedback"));
    return fbe && fbe.hidden === false && fbe.textContent.includes("/solve dispatched");
  }, { timeoutMs: 3000, what: "success confirmation on the fresh card" });
  const { guidance: g3 } = currentGuidanceState(env);
  assert.ok(g3 && g3.hidden === true, "guidance panel stays closed after the successful dispatch");
  assert.equal(env.boardActionCalls().filter((c) => c.url === "/api/board/solve").length, 1, "still exactly one solve POST");
});

test("a successful Link Issue # after an SSE repaint detached the card paints the confirmation on the fresh card (issue #380 review)", async () => {
  const env = await bootApp({
    meResponse: writeMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [plannerCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Link Issue #"), { what: "card Link Issue #" });
  env.holdSettings(); // keep the settings POST in flight across the repaint
  findButtonByText(env.element("#board"), "Link Issue #").click();
  const issueInput = walkElements(env.element("#board")).find((e) => e.tagName === "INPUT" && (e.className || "").includes("board-link-issue-input"));
  assert.ok(issueInput, "issue number input shown");
  issueInput.value = "74";
  issueInput._fire("input");
  const linkButton = walkElements(env.element("#board")).find((e) => e.tagName === "BUTTON" && e.textContent === "Link");
  assert.ok(linkButton, "Link button shown");
  linkButton.click();
  await waitFor(() => env.settingsCalls().length > 0, { what: "in-flight settings POST" });

  // Repaint while the POST is pending: the stale card is detached.
  const before = env.boardCalls();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch" });
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    return card && card !== staleCard;
  }, { timeoutMs: 3000, what: "board repaint mid-link" });

  // Release the POST with success: the ✓ confirmation must appear on the
  // fresh card's feedback and the link panel must stay closed.
  env.releaseSettings();
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    const fbe = card && findElement(card, (e) => (e.className || "").includes("board-action-feedback"));
    return fbe && fbe.hidden === false && fbe.textContent.includes("linked issue #74");
  }, { timeoutMs: 3000, what: "success confirmation on the fresh card" });
  const guidance = findElement(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, (e) => (e.className || "").includes("board-guidance"));
  assert.ok(guidance && guidance.hidden === true, "link panel stays closed after the successful link");
  assert.equal(env.settingsCalls().length, 1, "still exactly one settings POST");
});

test("a dispatch failure landing just before an in-flight repaint still surfaces the error after the repaint (issue #380 review)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardActionFail: 403, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  env.holdIssues(); // keep POST /api/board/solve in flight
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "surface the late error";
  ta._fire("input");
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "in-flight Solve POST" });

  // Queue a repaint whose render is held: the board GET is in flight but no
  // re-render has happened yet, so the guidance elements below are still
  // connected when the dispatch rejects (ordering-B of the detached-reopen
  // race: the repaint lands AFTER the catch).
  env.holdBoard();
  const before = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "held board refetch started" });

  // Reject the dispatch while guidance is still connected: the catch re-opens
  // the panel on the old card and paints the error there, but the imminent
  // re-render will detach it — so the failure must also persist on the entry.
  env.releaseIssues();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  await waitFor(() => {
    const fb = findElement(staleCard, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && /forbidden/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "error painted on the still-connected old card" });

  // Let the held repaint render: the re-apply path must carry the error
  // across onto the fresh card instead of silently dropping it.
  env.releaseBoard();
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    if (!card || card === staleCard) return false;
    const { guidance: g, ta: freshTa } = currentGuidanceState(env);
    const fb = findElement(card, (e) => (e.className || "").includes("board-action-feedback"));
    return g && g.hidden === false && freshTa && freshTa.value === "surface the late error"
      && fb && !fb.hidden && /forbidden/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "panel and error restored on the fresh card" });
});

test("a Link Issue # failure landing just before an in-flight repaint still surfaces the error after the repaint (issue #380 review)", async () => {
  const env = await bootApp({
    meResponse: writeMe,
    settingsActionFailMsg: "forbidden: link via proxy-headers auth",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [plannerCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Link Issue #"), { what: "card Link Issue #" });
  env.holdSettings(); // keep the settings POST in flight
  findButtonByText(env.element("#board"), "Link Issue #").click();
  const issueInput = walkElements(env.element("#board")).find((e) => e.tagName === "INPUT" && (e.className || "").includes("board-link-issue-input"));
  assert.ok(issueInput, "issue number input shown");
  issueInput.value = "74";
  issueInput._fire("input"); // persist the typed number into the open entry
  const linkButton = walkElements(env.element("#board")).find((e) => e.tagName === "BUTTON" && e.textContent === "Link");
  assert.ok(linkButton, "Link button shown");
  linkButton.click();
  await waitFor(() => env.settingsCalls().length > 0, { what: "in-flight settings POST" });

  // Queue a repaint whose render is held: the board GET is in flight but the
  // card is still connected when the POST rejects.
  env.holdBoard();
  const before = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "held board refetch started" });

  // Fail the link while guidance is still connected: the error paints on the
  // old panel, and must persist on the entry for the imminent re-render.
  env.releaseSettings();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  await waitFor(() => {
    const fb = findElement(staleCard, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && /forbidden/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "error painted on the still-connected old card" });

  // Let the held repaint render: the re-apply path re-opens the link panel on
  // the fresh card with the typed number and the carried error.
  env.releaseBoard();
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    if (!card || card === staleCard) return false;
    const input = walkElements(card).find((e) => e.tagName === "INPUT" && (e.className || "").includes("board-link-issue-input"));
    const fb = findElement(card, (e) => (e.className || "").includes("board-action-feedback"));
    return input && input.value === "74" && fb && !fb.hidden && /forbidden/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "link panel and error restored on the fresh card" });
});

test("a successful dispatch landing just before an in-flight repaint still surfaces the confirmation after the repaint (issue #380 review)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: issueBoardResponse() });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  env.holdIssues(); // keep POST /api/board/solve in flight
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "confirm across the late repaint";
  ta._fire("input");
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve"), { what: "in-flight Solve POST" });

  // Queue a repaint whose render is held: the board GET is in flight but no
  // re-render has happened yet, so the card is still connected when the
  // dispatch resolves (ordering-B: the repaint lands AFTER the success).
  env.holdBoard();
  const before = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "held board refetch started" });

  // Resolve the dispatch while the card is still connected: the ✓ paints on
  // the old card, but the ok marker must persist on the entry instead of the
  // entry being deleted, or the imminent re-render wipes the confirmation.
  env.releaseIssues();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  await waitFor(() => {
    const fb = findElement(staleCard, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && /\/solve dispatched/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "confirmation painted on the still-connected old card" });

  // Let the held repaint render: the re-apply path must repaint the ✓ on the
  // fresh card instead of the confirmation vanishing with the old card.
  env.releaseBoard();
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    if (!card || card === staleCard) return false;
    const fb = findElement(card, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && /\/solve dispatched/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "confirmation repainted on the fresh card" });
  const { guidance: g3 } = currentGuidanceState(env);
  assert.ok(g3 && g3.hidden === true, "guidance panel stays closed after the successful dispatch");
  assert.equal(env.boardActionCalls().filter((c) => c.url === "/api/board/solve").length, 1, "still exactly one solve POST");
});

test("a successful Link Issue # landing just before an in-flight repaint surfaces the confirmation even when the refreshed card has no action area (issue #380 review)", async () => {
  // Deep-copy the planner fixture so the mid-test payload mutation below does
  // not leak into other tests sharing the plannerCard const.
  const boardResponse = { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [JSON.parse(JSON.stringify(plannerCard))] };
  const env = await bootApp({ meResponse: writeMe, boardResponse });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Link Issue #"), { what: "card Link Issue #" });
  env.holdSettings(); // keep the settings POST in flight
  findButtonByText(env.element("#board"), "Link Issue #").click();
  const issueInput = walkElements(env.element("#board")).find((e) => e.tagName === "INPUT" && (e.className || "").includes("board-link-issue-input"));
  assert.ok(issueInput, "issue number input shown");
  issueInput.value = "74";
  issueInput._fire("input"); // persist the typed number into the open entry
  const linkButton = walkElements(env.element("#board")).find((e) => e.tagName === "BUTTON" && e.textContent === "Link");
  assert.ok(linkButton, "Link button shown");
  linkButton.click();
  await waitFor(() => env.settingsCalls().length > 0, { what: "in-flight settings POST" });

  // Queue a repaint whose render is held: the board GET is in flight but no
  // re-render has happened yet, so the card is still connected when the POST
  // resolves (ordering-B: the repaint lands AFTER the success).
  env.holdBoard();
  const before = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "held board refetch started" });

  // Simulate the hub's post-link state in the held payload: the planner
  // session is closed and carries the issue, so the refreshed card renders
  // with no action area at all — the persisted ✓ must still surface there
  // instead of being silently swallowed by the no-action early return.
  const sess = boardResponse.cards[0].sessions[0];
  sess.status = "closed";
  sess.issue_number = 74;
  boardResponse.cards[0].issue_number = 74;

  // Resolve the link while the card is still connected: the ✓ paints on the
  // old card, and the ok marker must persist on the entry.
  env.releaseSettings();
  const staleCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  await waitFor(() => {
    const fb = findElement(staleCard, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && /linked issue #74/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "confirmation painted on the still-connected old card" });

  // Let the held repaint render: the fresh (action-less) card must still show
  // the ✓ confirmation.
  env.releaseBoard();
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    if (!card || card === staleCard) return false;
    const fb = findElement(card, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && /linked issue #74/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "confirmation on the refreshed card without an action area" });
  assert.equal(env.settingsCalls().length, 1, "still exactly one settings POST");
});

test("a re-keyed ✓ marker never clobbers the host card's own open guidance entry (issue #380 review)", async () => {
  // Two visible cards: an issue:74 card (host) and a standalone planner card.
  // Open the Solve panel on the host card with typed text, then link the
  // planner session to issue 74 so the standalone card re-keys onto the host.
  // The re-homed ✓ must not overwrite the host's open entry: doing so would
  // discard the typed instructions (or a pending dispatch marker).
  const boardResponse = {
    generated_at: "2025-01-03T00:00:00Z",
    github_configured: true,
    cards: [
      {
        repo: "owner/repo",
        issue_number: 74,
        issue: { number: 74, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/74" },
        pr_number: 0,
        pr: null,
        checks: [],
        main_build: null,
        policy: null,
        sessions: [],
        stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
      },
      JSON.parse(JSON.stringify(plannerCard)),
    ],
  };
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 2, { what: "issue + planner cards" });

  // Open the Solve panel on the host (issue:74) card and type instructions.
  const hostCard = findChildrenByClass(env.element("#board"), "board-card")
    .find((c) => !!findButtonByText(c, "Solve"));
  assert.ok(hostCard, "issue card present");
  findButtonByText(hostCard, "Solve").click();
  const hostTa = walkElements(findElement(hostCard, (e) => (e.className || "").includes("board-guidance")))
    .find((e) => e.tagName === "TEXTAREA");
  assert.ok(hostTa, "host guidance textarea present");
  hostTa.value = "keep the host entry";
  hostTa._fire("input");

  // Link the standalone planner session to issue 74: the POST succeeds and
  // the ✓ marker persists on the standalone entry with the planner session id.
  const plannerCardEl = findChildrenByClass(env.element("#board"), "board-card")
    .find((c) => !!findButtonByText(c, "Link Issue #"));
  assert.ok(plannerCardEl, "planner card present");
  findButtonByText(plannerCardEl, "Link Issue #").click();
  const issueInput = walkElements(plannerCardEl).find((e) => e.tagName === "INPUT" && (e.className || "").includes("board-link-issue-input"));
  assert.ok(issueInput, "issue number input shown");
  issueInput.value = "74";
  issueInput._fire("input");
  const linkButton = walkElements(plannerCardEl).find((e) => e.tagName === "BUTTON" && e.textContent === "Link");
  assert.ok(linkButton, "Link button shown");
  linkButton.click();
  await waitFor(() => env.settingsCalls().length > 0, { what: "in-flight settings POST" });
  await waitFor(() => {
    const fb = findElement(plannerCardEl, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && /linked issue #74/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "link resolved with the ✓ confirmation" });

  // Simulate the hub's post-link payload: the planner session lands on the
  // issue:74 card (closed, carrying the issue number) and the standalone
  // card leaves the payload — so the standalone key vanishes on the repaint
  // and the re-home path kicks in.
  boardResponse.cards[0].sessions = [
    { session_id: "sess_1", session_name: "plan-issue", session_kind: "planner", status: "closed", issue_number: 74, updated_at: "2025-01-02T00:00:00Z" },
  ];
  boardResponse.cards = [boardResponse.cards[0]];

  const before = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { timeoutMs: 3000, what: "debounced board refetch" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { timeoutMs: 3000, what: "standalone card gone after the re-key" });

  // The host card's open Solve panel must survive the re-key repaint with
  // its typed text intact: the re-homed ✓ adds nothing the host needs, so
  // the host's own entry must win over the clobber.
  await waitFor(() => {
    const { guidance, ta: freshTa } = currentGuidanceState(env);
    return guidance && guidance.hidden === false && freshTa && freshTa.value === "keep the host entry";
  }, { timeoutMs: 3000, what: "host panel and typed text survive the re-key repaint" });
  assert.equal(env.settingsCalls().length, 1, "still exactly one settings POST");
});

test("newer card feedback retires the persisted ✓ marker so a stale confirmation never wins the last repaint (issue #380 review)", async () => {
  // Issue #380 review sequence: dispatch /solve succeeds (✓ marker persisted),
  // then the user clicks Resume WIP on the same card and its "✓ resume
  // dispatched" is painted — a later session_updated/board_updated repaint
  // must not replace it with the stale /solve confirmation re-painted by the
  // re-apply block.
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [JSON.parse(JSON.stringify(boardWipIssueOnlyCard))] } });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });

  // Dispatch /solve successfully: the ✓ marker persists and is painted.
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "stale-marker scenario";
  ta._fire("input");
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/solve" && !c.body.resume_run_id), { what: "Solve POST" });
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    const fb = card && findElement(card, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && /\/solve dispatched/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "✓ marker painted after the dispatch" });

  // Resume WIP is still offered on the same card and paints newer feedback
  // ("✓ resume dispatched") on success — painting it must retire the
  // persisted ✓ marker so the stale /solve confirmation cannot win the
  // repaint that follows.
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  const resume = findButtonByText(card, "Resume WIP");
  assert.ok(resume, "Resume WIP is offered on the same card");
  assert.equal(resume.disabled, false, "Resume WIP is enabled while the marker is up");
  const boardCallsBeforeResume = env.boardCalls();
  resume.click();
  await waitFor(() => env.boardActionCalls().some((c) => c.body && c.body.resume_run_id === "777"), { what: "Resume WIP POST" });
  // The resume success triggers its own loadBoard() refresh; let it (and any
  // in-flight earlier refresh) settle, then the fresh card must not carry the
  // stale /solve ✓ (pre-fix the re-apply block re-painted it indefinitely).
  await waitFor(() => env.boardCalls() > boardCallsBeforeResume, { timeoutMs: 3000, what: "post-resume board refresh" });
  await new Promise((r) => setTimeout(r, 50));
  const fresh = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.ok(fresh, "fresh card rendered after the post-resume refresh");
  assert.ok(!textTree(fresh).includes("/solve dispatched"), `stale /solve ✓ must not be repainted over newer feedback, got: ${textTree(fresh)}`);
  // The marker retirement must not clobber the card's own guidance entry:
  // Solve stays available for a fresh dispatch, AND retiring the marker must
  // remove the whole entry rather than leaving a zombie that re-opens the panel
  // with stale typed text on the next repaint (PR #380 review).
  assert.ok(findButtonByText(fresh, "Solve"), "Solve button still renders on the fresh card");
  const guidanceAfterRetire = findElement(fresh, (e) => (e.className || "").includes("board-guidance"));
  assert.equal(guidanceAfterRetire.hidden, true, "retiring ✓ marker must not re-open guidance panel");
  assert.ok(!textTree(guidanceAfterRetire).includes("stale-marker scenario"), "stale typed text must not reappear after marker retirement");
});

test("fail then retry succeed clears carried err so re-opening guidance does not replay stale error (PR #380 review)", async () => {
  let shouldFail = true;
  const env = await bootApp({
    storedView: "factory",
    meResponse: wipMe,
    boardActionFail: 403,
    boardActionFailMsg: "forbidden: temporary error",
    boardActionFailWhen: () => shouldFail,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [JSON.parse(JSON.stringify(boardIssueOnlyCard))] },
  });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });

  // 1. First Dispatch fails -> error persisted/shown on re-opened panel.
  const { guidance, ta } = openSolveGuidance(env);
  ta.value = "retry me";
  ta._fire("input");
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    const fb = card && findElement(card, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && fb.textContent.includes("forbidden: temporary error");
  }, { what: "initial failure surfaced" });

  // 2. Retry succeeds -> persistGuidanceSuccessAfterRepaint must clear stale err.
  shouldFail = false;
  const gRetry = findElement(findChildrenByClass(env.element("#board"), "board-card")[0], (e) => (e.className || "").includes("board-guidance"));
  findButtonByText(gRetry, "Dispatch").click();
  await waitFor(() => {
    const card = findChildrenByClass(env.element("#board"), "board-card")[0];
    const fb = card && findElement(card, (e) => (e.className || "").includes("board-action-feedback"));
    return fb && !fb.hidden && /\/solve dispatched/.test(fb.textContent);
  }, { timeoutMs: 3000, what: "retry success confirmation painted" });

  // 3. Re-opening Solve must NOT replay the old "forbidden: temporary error".
  const { card: cardAfter } = openSolveGuidance(env);
  const fbAfter = findElement(cardAfter, (e) => (e.className || "").includes("board-action-feedback"));
  assert.ok(!fbAfter || fbAfter.hidden || !fbAfter.textContent.includes("forbidden: temporary error"),
    `re-opened guidance must not replay old failure, got: ${fbAfter && fbAfter.textContent}`);
});

test("upstream 403 renders inline feedback on the card and keeps board + sessions view usable", async () => {
  const env = await bootApp({ meResponse: wipMe, boardActionFail: 403, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardIssueOnlyCard] } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  await waitFor(() => findButtonByText(findChildrenByClass(env.element("#board"), "board-card")[0] || {}, "Solve"), { what: "Solve button" });
  const card = findChildrenByClass(env.element("#board"), "board-card")[0];
  findButtonByText(card, "Solve").click();
  const guidance = findElement(card, (e) => (e.className || "").includes("board-guidance"));
  findButtonByText(guidance, "Dispatch").click();
  await waitFor(() => {
    const fb = findChildrenByClass(card, "board-action-feedback")[0];
    return fb && !fb.hidden && /forbidden/.test(fb.textContent);
  }, { what: "inline error feedback" });
  const fb = findChildrenByClass(card, "board-action-feedback")[0];
  assert.equal(fb.className.includes("err"), true, "feedback marked err");
  assert.ok(fb.textContent.includes("forbidden"), `expected upstream message, got: ${fb.textContent}`);
  // Board still renders cards and the sessions view still works.
  assert.ok(findChildrenByClass(env.element("#board"), "board-card").length === 1);
  env.element("#view-sessions").click();
  assert.equal(env.element("#tb-title").textContent, baseMeta.session_name, "sessions view still works after a board action failure");
  assert.equal(env.element("#board").hidden, true);
});

test("+ New Issue opens the modal, posts /api/board/issues, and refreshes the board on success", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-new-issue").length === 1, { what: "+ New Issue button" });
  const before = env.boardCalls();
  findChildrenByClass(env.element("#board"), "board-new-issue")[0].click();
  assert.equal(env.element("#issue-modal").hidden, false, "issue modal visible");
  assert.equal(env.element("#modal-backdrop").hidden, false, "backdrop visible");

  env.element("#im-repo").value = "owner/repo";
  env.element("#im-title").value = "fix the flaky test";
  env.element("#im-body").value = "keep retrying on CI flakes";
  env.element("#im-solve").checked = true;
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });

  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/issues"), { what: "issues POST" });
  const call = env.boardActionCalls().find((c) => c.url === "/api/board/issues");
  assert.deepEqual(call.body, { repo: "owner/repo", title: "fix the flaky test", body: "keep retrying on CI flakes", solve: true, queue_solve: false });
  await waitFor(() => env.boardCalls() > before, { what: "board refresh after create" });
  assert.equal(env.element("#issue-modal").hidden, true, "modal closed after success");
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop closed after success");
});

// Regression (issue #317): modal openers are mutually exclusive. The backdrop
// is a flex row, so two unhidden panels render side-by-side; a late-resolving
// draft/tag fetch must never paint a modal superseded by a newer click.
test("submit-issue and cut-release openers are mutually exclusive under a race (issue #317)", async () => {
  const PANELS = ["fork-modal", "new-modal", "issue-modal", "cut-release-modal", "policy-modal", "release-modal"];

  // Hold every async dependency of the two racing openers: the flush POST and
  // transcript GET (openSubmitIssueModal -> loadIssueDrafts) and the
  // /api/board GET (openCutReleaseModal -> resolveLatestTag).
  const arm = (e) => { e.holdTranscriptFetches(); e.holdFlush(); e.holdBoard(); };
  const visiblePanels = (e) => PANELS.filter((id) => e.element(`#${id}`).hidden === false);

  // Scenario 1: tap "Submit as Issue", then quickly "Cut release". Resolve the
  // cut-release side first, then the submit-issue side.
  const env = await bootApp();
  arm(env);
  const submitP = vm.runInContext("openSubmitIssueModal('sess_1', 'owner/repo')", env.context);
  const cutP = vm.runInContext("openCutReleaseModal('sess_1', 'owner/repo')", env.context);
  env.releaseBoard();
  await cutP;
  assert.deepEqual(visiblePanels(env), ["cut-release-modal"], "cut-release modal is the only visible panel");
  env.releaseFlush();
  await new Promise((r) => setTimeout(r, 5)); // let the transcript fetch issue
  env.releaseTranscriptFetch(0);
  await submitP;
  assert.deepEqual(visiblePanels(env), ["cut-release-modal"], "superseded issue modal never opens");

  // Mirror ordering: tap "Cut release" first, then "Submit as Issue". Resolve
  // the submit-issue side first, then the cut-release side.
  const env2 = await bootApp();
  arm(env2);
  const cutP2 = vm.runInContext("openCutReleaseModal('sess_1', 'owner/repo')", env2.context);
  const submitP2 = vm.runInContext("openSubmitIssueModal('sess_1', 'owner/repo')", env2.context);
  env2.releaseFlush();
  await new Promise((r) => setTimeout(r, 5));
  env2.releaseTranscriptFetch(0);
  await submitP2;
  assert.deepEqual(visiblePanels(env2), ["issue-modal"], "submit-issue modal is the only visible panel");
  env2.releaseBoard();
  await cutP2;
  assert.deepEqual(visiblePanels(env2), ["issue-modal"], "superseded cut-release modal never opens");
});

// Regression (issue #317): every dismissal path bumps modalOpenSeq, so an
// async opener whose fetch is still in flight when the user dismisses a modal
// aborts instead of repainting the backdrop they just closed.
test("every modal dismissal path bumps modalOpenSeq (issue #317)", async () => {
  const env = await bootApp();
  const seq = () => vm.runInContext("modalOpenSeq", env.context);
  // #cr-cancel additionally resets cutReleaseTagCreated; every other case is
  // a plain dismiss.
  const paths = [
    ["#fm-cancel"],
    ["#nm-cancel"],
    ["#cr-cancel"],
    ["#im-cancel"],
    ["#policy-modal-close"],
    ["#release-modal-close"],
  ];
  for (const [sel] of paths) {
    const before = seq();
    env.element(sel).click();
    assert.equal(env.element("#modal-backdrop").hidden, true, `${sel} hides the backdrop`);
    assert.equal(seq(), before + 1, `${sel} bumps modalOpenSeq`);
  }
  // Escape: needs a visible backdrop to take the modal-dismiss branch.
  env.element("#modal-backdrop").hidden = false;
  const beforeEsc = seq();
  env.document._fire("keydown", ESC);
  assert.equal(env.element("#modal-backdrop").hidden, true, "Escape hides the backdrop");
  assert.equal(seq(), beforeEsc + 1, "Escape bumps modalOpenSeq");
});

test("a modal dismissed mid-flight is not repainted by a late fetch (issue #317)", async () => {
  const env = await bootApp();
  env.holdBoard();
  // Kick off openCutReleaseModal, then dismiss it via #cr-cancel while
  // resolveLatestTag is still in flight.
  const cutP = vm.runInContext("openCutReleaseModal('sess_1', 'owner/repo')", env.context);
  env.element("#cr-cancel").click();
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop hidden after cancel");
  assert.equal(env.element("#cut-release-modal").hidden, true, "cut-release modal hidden after cancel");
  env.releaseBoard();
  await cutP;
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop not repainted by the late fetch");
  assert.equal(env.element("#cut-release-modal").hidden, true, "cut-release modal not repainted by the late fetch");
});

test("+ New Issue surfaces an inline error on upstream failure without closing the modal", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardActionFail: 403, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-new-issue").length === 1, { what: "+ New Issue button" });
  findChildrenByClass(env.element("#board"), "board-new-issue")[0].click();
  env.element("#im-repo").value = "owner/repo";
  env.element("#im-title").value = "fix the flaky test";
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => {
    const box = env.element("#im-error");
    return box && !box.hidden && box.textContent.includes("forbidden");
  }, { what: "inline error in modal" });
  assert.equal(env.element("#issue-modal").hidden, false, "modal stays open on failure");
});

test("#im-solve and #im-queue-solve are mutually exclusive and queue_solve rides the payload", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-new-issue").length === 1, { what: "+ New Issue button" });
  findChildrenByClass(env.element("#board"), "board-new-issue")[0].click();
  assert.equal(env.element("#issue-modal").hidden, false, "issue modal visible");

  // Checking #im-solve unchecks #im-queue-solve and vice versa.
  env.element("#im-solve").checked = true;
  env.element("#im-solve")._fire("change", {});
  assert.equal(env.element("#im-queue-solve").checked, false, "queue-solve unchecked when solve checked");
  env.element("#im-queue-solve").checked = true;
  env.element("#im-queue-solve")._fire("change", {});
  assert.equal(env.element("#im-solve").checked, false, "solve unchecked when queue-solve checked");

  env.element("#im-repo").value = "owner/repo";
  env.element("#im-title").value = "queued thing";
  env.element("#im-body").value = "Depends on #7";
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });

  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/issues"), { what: "issues POST" });
  const call = env.boardActionCalls().find((c) => c.url === "/api/board/issues");
  assert.deepEqual(call.body, { repo: "owner/repo", title: "queued thing", body: "Depends on #7", solve: false, queue_solve: true });
  await waitFor(() => env.element("#issue-modal").hidden === true, { what: "modal closed after success" });

  // A later open resets both checkboxes.
  env.element("#im-solve").checked = true;
  findChildrenByClass(env.element("#board"), "board-new-issue")[0].click();
  assert.equal(env.element("#im-solve").checked, false, "solve reset on reopen");
  assert.equal(env.element("#im-queue-solve").checked, false, "queue-solve reset on reopen");
});

test("+ New Issue surfaces queued_solve_warning inline and keeps the modal open with submit re-enabled", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardIssueWarning: "github api error (422)", boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-new-issue").length === 1, { what: "+ New Issue button" });
  findChildrenByClass(env.element("#board"), "board-new-issue")[0].click();
  env.element("#im-repo").value = "owner/repo";
  env.element("#im-title").value = "queued thing";
  env.element("#im-queue-solve").checked = true;
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => {
    const box = env.element("#im-error");
    return box && !box.hidden && box.textContent.includes("NOT queued");
  }, { what: "queued-solve warning in modal" });
  const box = env.element("#im-error");
  assert.ok(box.textContent.includes("422"), "warning includes the upstream detail");
  assert.ok(box.textContent.includes("#42"), "warning references the created issue number");
  assert.equal(env.element("#issue-modal").hidden, false, "modal stays open so the warning is seen");
  // The duplicate guard (session-bound) replaces the old submit-disabled
  // lock, so submit stays available; a same-title resubmit is what must not
  // silently create a duplicate.
  assert.equal(env.element("#im-submit").disabled, false, "submit no longer locked by the queued-solve warning");
  // Cancel still closes, and reopening resets the submit button.
  env.element("#im-cancel").click();
  assert.equal(env.element("#issue-modal").hidden, true, "cancel closes the modal");
  findChildrenByClass(env.element("#board"), "board-new-issue")[0].click();
  assert.equal(env.element("#im-submit").disabled, false, "submit re-enabled on reopen");
});

test("issue modal cancel hides the modal without dispatching", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-new-issue").length === 1, { what: "+ New Issue button" });
  findChildrenByClass(env.element("#board"), "board-new-issue")[0].click();
  env.element("#im-cancel").click();
  assert.equal(env.element("#issue-modal").hidden, true);
  assert.equal(env.element("#modal-backdrop").hidden, true);
  assert.equal(env.boardActionCalls().length, 0, "cancel dispatches nothing");
});

test("factory defaults to pipeline cards and reveals standalone cards via the toggle", async () => {
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardStandaloneClosedCard, boardPipelineCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "pipeline card only" });

  let text = textTree(env.element("#board"));
  assert.ok(text.includes("worker-p"), "pipeline card visible");
  assert.ok(!text.includes("draft-1"), "standalone card hidden by default");

  const toggle = findChildrenByClass(env.element("#board"), "board-toggle");
  assert.equal(toggle.length, 1, "Show standalone toggle present");
  assert.equal(toggle[0].textContent, "Show standalone");
  toggle[0].click();

  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 2, { what: "standalone card revealed" });
  text = textTree(env.element("#board"));
  assert.ok(text.includes("draft-1"), "standalone card visible after toggle");
  assert.ok(!text.includes("authoring"), "closed standalone card never shows the authoring chip");
  assert.ok(!text.includes("no PR yet"), "standalone card never shows the misleading 'no PR yet'");
});

test("factory header toggle hides standalone cards again once revealed", async () => {
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardStandaloneClosedCard, boardPipelineCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "pipeline card only" });
  findChildrenByClass(env.element("#board"), "board-toggle")[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 2, { what: "standalone card revealed" });
  findChildrenByClass(env.element("#board"), "board-toggle")[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "standalone card hidden again" });
});

test("factory header shows visible count when standalone is hidden and X of Y when revealed", async () => {
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardStandaloneClosedCard, boardPipelineCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "pipeline card only" });

  let text = textTree(env.element("#board"));
  assert.ok(text.includes("factory — 1 task"), `default header shows the visible count, got: ${text}`);
  assert.ok(!text.includes("of 2"), `hidden standalone count must not leak into the default header, got: ${text}`);

  findChildrenByClass(env.element("#board"), "board-toggle")[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 2, { what: "standalone card revealed" });
  text = textTree(env.element("#board"));
  assert.ok(text.includes("factory — 1 of 2 tasks"), `revealed header shows filtered of total, got: ${text}`);

  findChildrenByClass(env.element("#board"), "board-toggle")[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "standalone card hidden again" });
  text = textTree(env.element("#board"));
  assert.ok(text.includes("factory — 1 task"), `header returns to the visible count, got: ${text}`);
  assert.ok(!text.includes("of 2"), `hidden standalone count must not leak into the default header, got: ${text}`);
});

test("factory header shows X of Y counts with pluralized totals across mixed card sets", async () => {
  const secondPipelineCard = {
    ...boardPipelineCard,
    issue_number: 31,
    pr_number: 32,
    issue: { ...boardPipelineCard.issue, number: 31, html_url: "https://github.com/owner/repo/issues/31" },
    pr: { ...boardPipelineCard.pr, number: 32, title: "work 2", html_url: "https://github.com/owner/repo/pull/32" },
    sessions: [{ session_id: "sess_p2", session_name: "worker-p2", session_kind: "interactive", status: "active", updated_at: "2025-01-02T00:00:00Z" }],
  };
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardPipelineCard, secondPipelineCard, boardStandaloneClosedCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 2, { what: "pipeline cards only" });

  let text = textTree(env.element("#board"));
  assert.ok(text.includes("factory — 2 tasks"), `default header shows the visible count, got: ${text}`);

  findChildrenByClass(env.element("#board"), "board-toggle")[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 3, { what: "standalone card revealed" });
  text = textTree(env.element("#board"));
  assert.ok(text.includes("factory — 2 of 3 tasks"), `revealed header shows filtered of total, got: ${text}`);
});

test("closed pipeline card shows no authoring chip", async () => {
  const closed = {
    repo: "owner/repo",
    issue_number: 31,
    pr_number: 0,
    sessions: [{ session_id: "sess_c1", session_name: "worker", session_kind: "interactive", status: "closed", updated_at: "2025-01-02T00:00:00Z" }],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 1, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [closed] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "card" });
  const text = textTree(env.element("#board"));
  assert.ok(!text.includes("authoring"), "closed pipeline card never shows the authoring chip");
});

test("cards with more than 4 closed sessions render 4 chips and a +N more pill", async () => {
  const sessions = Array.from({ length: 6 }, (_, i) => ({
    session_id: `sess_${i}`,
    session_name: `closed-${i}`,
    session_kind: "interactive",
    status: "closed",
    updated_at: `2025-01-0${i + 1}T00:00:00Z`,
  }));
  const card = {
    repo: "owner/repo",
    issue_number: 41,
    pr_number: 42,
    pr: { number: 42, title: "multi-round", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-41", body: "", changed_files: 1, additions: 1, deletions: 0, html_url: "" },
    sessions,
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "bsess").length >= 5, { what: "collapsed session row" });

  const pills = findChildrenByClass(env.element("#board"), "more");
  assert.equal(pills.length, 1, "one +N more pill");
  assert.equal(pills[0].textContent, "+2 more", "6 closed sessions, 4 shown → 2 hidden");
  const chips = findChildrenByClass(env.element("#board"), "bsess");
  assert.equal(chips.length, 5, "4 session chips + 1 pill");
  const text = textTree(env.element("#board"));
  assert.ok(text.includes("closed-5") && text.includes("closed-2"), "newest closed sessions shown");
  assert.ok(!text.includes("closed-0") && !text.includes("closed-1"), "oldest closed sessions hidden");

  pills[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "bsess").length === 7, { what: "all sessions expanded" });
  const textAfter = textTree(env.element("#board"));
  for (let i = 0; i < 6; i++) assert.ok(textAfter.includes(`closed-${i}`), `session closed-${i} visible after expand`);
  const pillsAfter = findChildrenByClass(env.element("#board"), "more");
  assert.equal(pillsAfter[0].textContent, "show less", "expanded pill collapses back");
  pillsAfter[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "bsess").length === 5, { what: "collapsed again" });
});

test("board cards carry a ≡ stats toggle chip that toggles the stats-open class (issue #243)", async () => {
  const card = {
    repo: "owner/repo",
    issue_number: 51,
    pr_number: null,
    pr: null,
    issue: { number: 51, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/51" },
    checks: [],
    main_build: null,
    policy: null,
    sessions: [],
    stats: { tokens: {}, tool_calls: 2, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });

  const board = env.element("#board");
  const cardEl = findChildrenByClass(board, "board-card")[0];
  // Toggle chip lives in the card head; stats line still renders (visible on desktop).
  const toggles = findChildrenByClass(cardEl, "board-stats-toggle");
  assert.equal(toggles.length, 1, "one stats toggle chip per card");
  assert.equal(toggles[0].textContent, "≡ stats", "toggle chip label");
  assert.ok(findChildrenByClass(cardEl, "board-card-head")[0].children.includes(toggles[0]), "toggle chip is in the card head");
  assert.equal(findChildrenByClass(cardEl, "board-stats").length, 1, "stats line renders alongside the toggle");
  assert.equal(cardEl.classList.contains("stats-open"), false, "no stats-open class initially");

  toggles[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card")[0].classList.contains("stats-open"), { what: "stats expanded" });
  const expandedCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.equal(findChildrenByClass(expandedCard, "board-stats").length, 1, "stats line still present when expanded");
  assert.equal(findChildrenByClass(expandedCard, "board-stats-toggle").length, 1, "toggle chip survives re-render");

  // A full board re-render preserves the expanded state (module-level Set).
  env.element("#view-sessions").click();
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board re-render" });
  const rerenderedCard = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.equal(rerenderedCard.classList.contains("stats-open"), true, "stats-open survives re-render");

  findButtonByText(rerenderedCard, "≡ stats").click();
  await waitFor(() => !findChildrenByClass(env.element("#board"), "board-card")[0].classList.contains("stats-open"), { what: "stats collapsed" });
});

test("cards with only paused sessions are not .live; active/needs-attention cards are", async () => {
  const cardActive = { ...boardPipelineCard, sessions: [{ ...boardPipelineCard.sessions[0], status: "active", session_name: "active-one" }] };
  const cardAttention = { ...boardPipelineCard, issue_number: 23, pr_number: 24, sessions: [{ ...boardPipelineCard.sessions[0], status: "needs-attention", session_name: "attention-one" }] };
  const cardPaused = { ...boardPipelineCard, issue_number: 25, pr_number: 26, sessions: [{ session_id: "sess_x1", session_name: "paused-one", session_kind: "interactive", status: "paused", updated_at: "2025-01-02T00:00:00Z" }] };
  const env = await bootApp({
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [cardActive, cardAttention, cardPaused] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 3, { what: "cards" });

  const liveCards = findChildrenByClass(env.element("#board"), "live");
  assert.equal(liveCards.length, 2, "active and needs-attention cards are .live");
  const liveText = liveCards.map((c) => textTree(c)).join(" ");
  assert.ok(liveText.includes("active-one") && liveText.includes("attention-one"), "live cards are the active/needs-attention ones");
  const pausedCard = findChildrenByClass(env.element("#board"), "board-card").find((c) => textTree(c).includes("paused-one"));
  assert.ok(pausedCard, "paused card present");
  assert.equal(pausedCard.classList.contains("live"), false, "paused-only card is not .live");
});

// ── feat: Plan Task + factory issue submission (issue #69) ──

const plannerCard = {
  repo: "owner/repo",
  issue_number: 0,
  pr_number: 0,
  issue: null,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_1", session_name: "plan-issue", session_kind: "planner", status: "active", updated_at: "2025-01-02T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

// ── Board pill display names (issue #693) ──

test("planner pill strips the 'Slack /plan: ' prefix while the tooltip keeps the full name", async () => {
  const card = {
    ...plannerCard,
    sessions: [
      { session_id: "sess_plan", session_name: "Slack /plan: ship the widget fast", session_kind: "planner", status: "active", updated_at: "2025-01-02T00:00:00Z" },
    ],
  };
  const env = await bootApp({ storedView: "factory", boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "bsess").length === 1, { what: "session pill" });
  const pill = findChildrenByClass(env.element("#board"), "bsess")[0];
  const name = findChildrenByClass(pill, "bsess-name")[0].textContent;
  assert.equal(name, "ship the widget fast", "pill shows the prompt without the Slack /plan prefix");
  assert.ok(String(pill.title).includes("Slack /plan: ship the widget fast"), "tooltip keeps the full stored session_name");
});

test("automated pills drop the card's own repo anchor; interactive sessions keep their names", async () => {
  const card = {
    ...boardMergedCard,
    sessions: [
      { session_id: "sess_fix", session_name: "owner/repo#688 fix the flake", session_kind: "fix", status: "closed", updated_at: "2025-01-02T00:00:00Z" },
      { session_id: "sess_int", session_name: "owner/repo#688 keep me", session_kind: "interactive", status: "closed", updated_at: "2025-01-02T00:00:00Z" },
    ],
  };
  const env = await bootApp({ storedView: "factory", boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "bsess").length === 2, { what: "session pills" });
  const pills = findChildrenByClass(env.element("#board"), "bsess");
  const fixPill = pills.find((p) => findChildrenByClass(p, "bsess-name")[0].textContent === "#688 fix the flake");
  const intPill = pills.find((p) => findChildrenByClass(p, "bsess-name")[0].textContent === "owner/repo#688 keep me");
  assert.ok(fixPill, "automated pill dropped the card's repo anchor");
  assert.ok(intPill, "interactive pill kept its full name");
  assert.ok(String(fixPill.title).includes("owner/repo#688 fix the flake"), "automated pill tooltip keeps the full stored session_name");
});

const writeMe = { authMode: "proxy-headers", user: "alice", canWriteGitHub: true };

test("+ Plan Task opens the new-session dialog pre-selected to the planner kind", async () => {
  const env = await bootApp({ meResponse: writeMe });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "+ Plan Task"), { what: "+ Plan Task button" });
  findButtonByText(env.element("#board"), "+ Plan Task").click();
  assert.equal(env.element("#new-modal").hidden, false, "new-session dialog opened");
  assert.equal(env.element("#nm-kind").value, "planner", "kind pre-selected to planner");
});

// ── Pre-release Audit (issue #132) ──

const boardAuditResponse = () => ({
  generated_at: "2025-01-03T00:00:00Z",
  github_configured: true,
  latest_tags: { "owner/repo": "v1.2.3" },
  cards: [boardMergedCard],
});

test("Pre-release Audit button renders with canWriteGitHub and is hidden without it", async () => {
  const writeEnv = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(writeEnv.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  assert.ok(findButtonByText(writeEnv.element("#board"), "Pre-release Audit"), "button present with canWriteGitHub");

  const readOnlyEnv = await bootApp({ storedView: "factory", meResponse: noWriteMe, boardResponse: boardAuditResponse() });
  await waitFor(() => findChildrenByClass(readOnlyEnv.element("#board"), "board-card").length === 1, { what: "board cards" });
  assert.equal(findButtonByText(readOnlyEnv.element("#board"), "Pre-release Audit"), null, "button hidden with canWriteGitHub:false");
});

test("Pre-release Audit opens the dialog pre-filled (name, repo, planner kind)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(env.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  findButtonByText(env.element("#board"), "Pre-release Audit").click();
  assert.equal(env.element("#new-modal").hidden, false, "new-session dialog opened");
  assert.equal(env.element("#modal-backdrop").hidden, false, "backdrop visible");
  assert.equal(env.element("#nm-kind").value, "planner", "kind pre-selected to planner");
  assert.equal(env.element("#nm-name").value, "Pre-release audit (v1.2.3..HEAD)", "name pre-filled with the tag scope");
  assert.equal(env.element("#nm-repo").value, "owner/repo", "repo pre-filled from the merged-unreleased card");
});

test("Pre-release Audit falls back to HEAD scope when the repo has no tag", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardMergedCard] } });
  await waitFor(() => findButtonByText(env.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  findButtonByText(env.element("#board"), "Pre-release Audit").click();
  assert.equal(env.element("#nm-name").value, "Pre-release audit (HEAD)", "name pre-filled with HEAD scope");
  assert.equal(env.element("#nm-repo").value, "owner/repo", "repo pre-filled from the merged-unreleased card");
});

test("Pre-release Audit stages the audit prompt into the composer after a successful create (not auto-sent)", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(env.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  findButtonByText(env.element("#board"), "Pre-release Audit").click();
  env.element("#nm-name").value = "Pre-release audit (v1.2.3..HEAD)";
  env.element("#new-modal")._fire("submit", { preventDefault() {} });

  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions" && c.method === "POST"), { what: "POST /api/sessions" });
  await waitFor(() => (env.element("#input").value || "").includes("pre-release audit"), { what: "staged audit prompt" });
  const staged = env.element("#input").value;
  assert.ok(staged.includes("owner/repo"), "staged prompt names the repo");
  assert.ok(staged.includes("v1.2.3..HEAD"), "staged prompt scopes the diff to the last tag");
  assert.ok(staged.includes("git log --oneline v1.2.3..HEAD"), "staged prompt contains the log command");
  assert.ok(staged.includes("git merge-base --is-ancestor v1.2.3 HEAD"), "staged prompt contains the ancestry check");
  assert.ok(staged.includes("detached reference"), "staged prompt requires a detached-reference note in the verdict");
  assert.ok(staged.includes("Do not run builds, linters, or test suites"), "staged prompt tells the auditor to skip builds/tests");
  assert.ok(staged.includes("assume CI has already validated the merged changes"), "staged prompt assumes CI validated the merged changes");
  assert.ok(staged.includes("concrete reason to doubt"), "staged prompt covers concrete-doubt HOLD guidance");
  assert.ok(staged.includes("end with `HOLD` and emit a blocking follow-up"), "staged prompt requires HOLD + blocking follow-up on concrete doubt");
  const posts = env.calls.filter((c) => c.method === "POST");
  assert.equal(posts.length, 1, "nothing else was posted — the prompt is staged, not sent");
  const create = posts[0];
  assert.equal(create.url, "/api/sessions");
  assert.deepEqual(create.body, { kind: "planner", name: "Pre-release audit (v1.2.3..HEAD)", repo: "owner/repo", toolchain: "agent", size: "", provider: "", model: "" });
});

test("Pre-release Audit stages the untagged fallback prompt unchanged when the repo has no tag", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardMergedCard] } });
  await waitFor(() => findButtonByText(env.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  findButtonByText(env.element("#board"), "Pre-release Audit").click();
  env.element("#nm-name").value = "Pre-release audit (HEAD)";
  env.element("#new-modal")._fire("submit", { preventDefault() {} });

  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions" && c.method === "POST"), { what: "POST /api/sessions" });
  await waitFor(() => (env.element("#input").value || "").includes("pre-release audit"), { what: "staged audit prompt" });
  const staged = env.element("#input").value;
  assert.ok(staged.includes("Everything merged since the first tag ever is unreleased"), "untagged scope line unchanged");
  assert.ok(staged.includes("git log --oneline"), "untagged log command");
  assert.ok(staged.includes("git diff --stat"), "untagged diff command");
  assert.ok(!staged.includes("merge-base"), "untagged fallback makes no ancestry assumptions");
  assert.ok(!staged.includes("detached reference"), "untagged fallback adds no detached-tag guidance");
});

test("Pre-release Audit does not stage the prompt when the kind is switched away from planner", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(env.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  findButtonByText(env.element("#board"), "Pre-release Audit").click();
  env.element("#nm-kind").value = "interactive";
  env.element("#nm-kind")._fire("change");
  env.element("#new-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions" && c.method === "POST"), { what: "POST /api/sessions" });
  // Give the submit handler a beat to (not) stage the prompt.
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(env.element("#input").value, "", "interactive kind must not inherit the audit prompt");
});

// ── Cut-release confirm modal on Pre-release Audit READY verdict (issue #288) ──

const auditMeta = { session_kind: "planner", session_name: "Pre-release audit (v1.2.3..HEAD)", repo: "owner/repo" };

async function bootAuditSession(opts = {}) {
  const env = await bootApp({ meResponse: writeMe, metaOverride: auditMeta, boardResponse: boardAuditResponse(), ...opts });
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Submit as Issue"), { what: "topbar planner controls" });
  return env;
}

function fireAuditRunEnd(env, text) {
  env.fireSessionEvent({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text }] } });
  env.fireSessionEvent({ type: "agent_end" });
}

test("suggestNextTag bumps the patch component and preserves the prefix style", async () => {
  const env = await bootApp({});
  const suggest = env.context.suggestNextTag;
  assert.equal(suggest("v1.2.3"), "v1.2.4");
  assert.equal(suggest("v1.2.3-rc.1"), "v1.2.4", "pre-release suffix dropped");
  assert.equal(suggest("1.2.3"), "1.2.4", "no-v prefix stays unprefixed");
  assert.equal(suggest("v0.0.9"), "v0.0.10");
  assert.equal(suggest("v1.10.0"), "v1.10.1");
  assert.equal(suggest("release-day"), "", "non-semver tag yields no suggestion");
  assert.equal(suggest(""), "");
});

test("Cut release appears only for a READY verdict in a planner audit session with write access", async () => {
  const env = await bootAuditSession();
  assert.equal(findButtonByText(env.element("#tb-actions"), "Cut release"), null, "no Cut release before the verdict");
  fireAuditRunEnd(env, "Audit complete, all checks pass.\n\n`READY`");
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release button" });

  // HOLD verdict: no affordance.
  const holdEnv = await bootAuditSession();
  fireAuditRunEnd(holdEnv, "Blocking follow-up found.\n\nHOLD");
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(findButtonByText(holdEnv.element("#tb-actions"), "Cut release"), null, "no Cut release for HOLD");

  // Non-planner session carrying the audit name: no affordance.
  const nonPlannerEnv = await bootApp({ meResponse: writeMe, metaOverride: { ...auditMeta, session_kind: "interactive" }, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(nonPlannerEnv.element("#tb-actions"), "Link Issue"), { what: "topbar interactive controls" });
  fireAuditRunEnd(nonPlannerEnv, "done\nREADY");
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(findButtonByText(nonPlannerEnv.element("#tb-actions"), "Cut release"), null, "no Cut release outside planner sessions");

  // No write access: no affordance.
  const noWriteEnv = await bootApp({ meResponse: noWriteMe, metaOverride: auditMeta, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(noWriteEnv.element("#tb-actions"), "Link Issue"), { what: "planner topbar controls" });
  await new Promise((r) => setTimeout(r, 20));
  fireAuditRunEnd(noWriteEnv, "done\nREADY");
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(findButtonByText(noWriteEnv.element("#tb-actions"), "Cut release"), null, "no Cut release without write access");
});

test("auditVerdictFromText tolerates markdown formatting, a Verdict label, and trailing notes", async () => {
  const env = await bootApp({});
  const parse = env.context.auditVerdictFromText;
  const acceptedReady = [
    "READY",
    "`READY`",
    "**READY**",
    "__READY__",
    "*READY*",
    "_READY_",
    "READY.",
    "READY,",
    "READY!",
    "READY?",
    "READY:",
    "# READY",
    "## READY",
    "Verdict: READY",
    "verdict READY",
    "Final verdict: READY",
    "**Verdict: READY**",
    "READY - all clear",
    "READY (pending final review)",
  ];
  const acceptedHold = [
    "HOLD",
    "`HOLD`",
    "**HOLD**",
    "_HOLD_",
    "HOLD.",
    "# HOLD",
    "Verdict: HOLD",
    "HOLD - needs follow-up",
    "HOLD:",
  ];
  for (const text of acceptedReady) {
    assert.equal(parse(text), "READY", `expected READY for ${JSON.stringify(text)}`);
  }
  for (const text of acceptedHold) {
    assert.equal(parse(text), "HOLD", `expected HOLD for ${JSON.stringify(text)}`);
  }
  const rejected = [
    "READINESS is good",
    "HOLDA",
    "All READY to go",
    "The release is READY",
    "Verdict",
    "Looks good",
    "ready",
    "",
  ];
  for (const text of rejected) {
    assert.equal(parse(text), null, `expected null for ${JSON.stringify(text)}`);
  }
  assert.equal(parse("Audit complete.\n\n**Verdict: READY** - all clear"), "READY", "multi-line message parses the last line");
});

test("Cut release tolerates formatted READY verdict lines and ignores READY lookalikes", async () => {
  const readyTexts = ["all clear\n**READY**", "all clear\nVerdict: READY", "all clear\nREADY - all clear", "all clear\nREADY."];
  for (const text of readyTexts) {
    const env = await bootAuditSession();
    fireAuditRunEnd(env, text);
    await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: `Cut release button for ${JSON.stringify(text)}` });
  }
  const absentTexts = ["blocking\nHOLD - needs follow-up", "blocking\nREADINESS is good", "blocking\nAll READY to go"];
  for (const text of absentTexts) {
    const env = await bootAuditSession();
    fireAuditRunEnd(env, text);
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(findButtonByText(env.element("#tb-actions"), "Cut release"), null, `no Cut release for ${JSON.stringify(text)}`);
  }
});

test("Cut release detects the audit session from the first user message when the name does not match", async () => {
  const env = await bootApp({ meResponse: writeMe, metaOverride: { session_kind: "planner", session_name: "release-check" }, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Submit as Issue"), { what: "topbar planner controls" });
  env.fireSessionEvent({ type: "message_end", message: { role: "user", content: "You are running a pre-release audit of owner/repo. This is read-only: inspect, do not modify files." } });
  fireAuditRunEnd(env, "all clear\nREADY");
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release button" });
});

// ── Resync re-derives the audit verdict from replayed history (issue #314) ──

const replayedReadyMessages = [
  { role: "user", content: "You are running a pre-release audit of owner/repo. This is read-only: inspect, do not modify files." },
  { role: "assistant", content: [{ type: "text", text: "Audit complete, all checks pass.\n\n`READY`" }] },
];
const replayedHoldMessages = [
  { role: "user", content: "You are running a pre-release audit of owner/repo. This is read-only: inspect, do not modify files." },
  { role: "assistant", content: [{ type: "text", text: "Blocking follow-up found.\n\nHOLD" }] },
];

async function bootAuditSessionWithReplay(messages) {
  const env = await bootAuditSession({ transcriptResponses: [{ messages }] });
  // Simulate the EventSource opening (initial connect or reconnect) so the
  // app resyncs and replays history through resyncActive().
  const es = env.eventSources[env.eventSources.length - 1];
  es.onopen();
  return env;
}

test("resync re-derives a READY verdict from replayed history and shows Cut release without a live agent_end", async () => {
  const env = await bootAuditSessionWithReplay(replayedReadyMessages);
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release after resync" });
  // The verdict came from the resync get_messages replay (fireSessionEvent
  // produces no network calls, so an env.calls scan for agent_end bodies
  // would be vacuous): assert the replay actually happened instead.
  assert.ok(
    env.calls.some((c) => c.url.endsWith("/api/cmd") && c.body && c.body.type === "get_messages"),
    "verdict re-derived from the resync get_messages replay",
  );
});

test("resync replay ending in HOLD shows no Cut release button", async () => {
  const env = await bootAuditSessionWithReplay(replayedHoldMessages);
  // Let any (incorrect) verdict repaint settle before asserting absence.
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(findButtonByText(env.element("#tb-actions"), "Cut release"), null, "no Cut release for a replayed HOLD verdict");
  // The transcript was still replayed.
  assert.ok(textTree(env.element("#transcript")).includes("Blocking follow-up found"), "replayed transcript rendered");
});

test("a live agent_start still clears a previously replayed READY verdict (new run supersedes)", async () => {
  const env = await bootAuditSessionWithReplay(replayedReadyMessages);
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release after resync" });
  env.fireSessionEvent({ type: "agent_start" });
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(findButtonByText(env.element("#tb-actions"), "Cut release"), null, "new run clears the replayed verdict");
});

test("reopening a closed READY audit session shows Cut release from the archived transcript", async () => {
  // Closed/paused sessions never connect an EventSource (resyncActive never
  // runs); the verdict must be re-derived from the /transcript archive load.
  const env = await bootAuditSession({
    metaOverride: { ...auditMeta, running: false, status: "closed", started_at: "2025-01-01T00:00:00Z", ended_at: "2025-01-01T00:12:34Z" },
    transcriptResponses: [{ messages: replayedReadyMessages }],
  });
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release after reopening a closed audit session" });
  assert.ok(!env.eventSources.some((es) => es.url !== "/api/hub/events"), "closed session connects no session EventSource (only hub events)");
  assert.ok(textTree(env.element("#transcript")).includes("Audit complete, all checks pass"), "archived transcript rendered");

  // A closed HOLD session shows no affordance.
  const holdEnv = await bootAuditSession({
    metaOverride: { ...auditMeta, running: false, status: "closed", started_at: "2025-01-01T00:00:00Z", ended_at: "2025-01-01T00:12:34Z" },
    transcriptResponses: [{ messages: replayedHoldMessages }],
  });
  await waitFor(() => textTree(holdEnv.element("#transcript")).includes("Blocking follow-up found"), { what: "archived HOLD transcript rendered" });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(findButtonByText(holdEnv.element("#tb-actions"), "Cut release"), null, "no Cut release for a closed HOLD verdict");
});

test("Cut release modal prefills the next patch tag and POSTs /api/board/tags by default", async () => {
  const env = await bootAuditSession();
  fireAuditRunEnd(env, "all clear\n`READY`");
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release button" });
  findButtonByText(env.element("#tb-actions"), "Cut release").click();
  await waitFor(() => env.element("#cut-release-modal").hidden === false && env.element("#cr-tag").value === "v1.2.4", { what: "modal open with prefilled tag" });
  assert.equal(env.element("#cr-repo-display").textContent, "owner/repo", "read-only repo display from session meta");
  assert.equal(env.element("#cr-repo-display").hidden, false);
  assert.equal(env.element("#cr-repo-input-wrap").hidden, true, "editable repo input hidden when the meta repo exists");
  assert.equal(env.element("#cr-commitish").value, "", "advanced target_commitish empty by default");
  assert.equal(env.element("#cr-commitish-wrap").hidden, false, "target commit-ish shown in tag mode");
  assert.equal(env.element("#cr-also-release-wrap").hidden, false, "also-create-release toggle shown in tag mode");
  assert.equal(!!env.element("#cr-also-release").checked, false, "also-create-release unchecked by default");
  assert.equal(env.element("#cr-workflow").hidden, true, "no dispatch line when the repo has no release workflow");
  assert.equal(env.element("#cr-ref-wrap").hidden, true, "ref input hidden in tag mode");
  assert.equal(env.element("#cr-dry-run-wrap").hidden, true, "dry_run checkbox hidden in tag mode");
  env.element("#cr-commitish").value = "abc1234";
  env.element("#cut-release-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/tags"), { what: "tags POST" });
  const call = env.boardActionCalls().find((c) => c.url === "/api/board/tags");
  assert.deepEqual(call.body, { repo: "owner/repo", tag_name: "v1.2.4", target_commitish: "abc1234" });
  assert.ok(!env.boardActionCalls().some((c) => c.url === "/api/board/releases"), "no releases POST by default (tag-only)");
  await waitFor(() => env.element("#cut-release-modal").hidden === true, { what: "modal closed after success" });
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop closed after success");
});

// Regression (issue #487): the cut-release repo resolution and the next-patch
// tag prefill share the same meta repo. With the repo present and latest_tags
// known, the read-only repo display must stay visible and #cr-tag must be
// prefilled with the bumped patch tag — not left on the manual-entry hint.
test("Cut release repo display and tag prefill resolve from the session meta + latest_tags (issue #487)", async () => {
  const env = await bootAuditSession();
  await vm.runInContext("openCutReleaseModal('sess_1', '')", env.context);
  assert.equal(env.element("#cr-repo-display").textContent, "owner/repo", "read-only repo display from session meta");
  assert.equal(env.element("#cr-repo-display").hidden, false, "repo display visible");
  assert.equal(env.element("#cr-repo-input-wrap").hidden, true, "editable repo fallback stays hidden");
  assert.equal(env.element("#cr-tag").value, "v1.2.4", "tag prefilled with the next patch version");
  assert.equal(env.element("#cr-tag-hint").hidden, true, "no manual-entry hint when the bump resolves");
});

// Same regression (#487), other direction: when the cut-release modal is
// opened for a session that is NOT the currently selected one, the current
// meta's repo must not leak into the prefill — a wiped meta must fail closed
// to the manual-entry input instead of tagging the wrong repository.
test("Cut release does not leak the current meta's repo for a non-current session (#487)", async () => {
  const env = await bootAuditSession();
  // H.currentId stays 'sess_1' (the viewed session); open the modal for a
  // stranger session with an empty repo and no card fallback.
  vm.runInContext("H.sessions.set('sess_other', { session_id: 'sess_other', repo: '', updated_at: '' })", env.context);
  await vm.runInContext("openCutReleaseModal('sess_other', '')", env.context);
  await waitFor(() => env.element("#cut-release-modal").hidden === false, { what: "cut-release modal open" });
  assert.equal(env.element("#cr-repo-display").textContent, "", "repo display left empty rather than another session's repo");
  assert.equal(env.element("#cr-repo-display").hidden, true, "repo display hidden when no repo resolved");
  assert.equal(env.element("#cr-repo-input-wrap").hidden, false, "manual repo entry offered instead of a wrong prefill");
});

test("Cut release tag mode also POSTs /api/board/releases when the Advanced toggle is checked", async () => {
  const env = await bootAuditSession();
  fireAuditRunEnd(env, "all clear\n`READY`");
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release button" });
  findButtonByText(env.element("#tb-actions"), "Cut release").click();
  await waitFor(() => env.element("#cr-tag").value === "v1.2.4", { what: "modal prefill" });
  env.element("#cr-also-release").checked = true;
  env.element("#cut-release-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/tags"), { what: "tags POST" });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/releases"), { what: "releases POST" });
  const calls = env.boardActionCalls().filter((c) => c.url === "/api/board/tags" || c.url === "/api/board/releases");
  assert.equal(calls[0].url, "/api/board/tags", "tag created first");
  assert.equal(calls[1].url, "/api/board/releases", "release created second");
  assert.deepEqual(calls[0].body, { repo: "owner/repo", tag_name: "v1.2.4", target_commitish: "" });
  assert.deepEqual(calls[1].body, { repo: "owner/repo", tag_name: "v1.2.4", session_id: "sess_1" }, "release attaches to the existing tag (no target_commitish) and carries the audit session id (issue #685)");
  await waitFor(() => env.element("#cut-release-modal").hidden === true, { what: "modal closed after success" });
});

test("Cut release submit surfaces the API error inline and keeps the modal open", async () => {
  const env = await bootAuditSession({ boardActionFail: 403 });
  fireAuditRunEnd(env, "all clear\nREADY");
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release button" });
  findButtonByText(env.element("#tb-actions"), "Cut release").click();
  await waitFor(() => env.element("#cr-tag").value === "v1.2.4", { what: "modal prefill" });
  env.element("#cut-release-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#cr-error").hidden === false, { what: "inline error" });
  assert.ok(env.element("#cr-error").textContent.includes("proxy-headers"), "error text carried from the response");
  assert.equal(env.element("#cut-release-modal").hidden, false, "modal stays open on failure");
});

test("Cut release partial failure surfaces the tag and retries only the release step", async () => {
  let failReleases = true;
  const env = await bootAuditSession({
    boardActionFail: 422,
    boardActionFailMsg: "Validation Failed: Reference already exists",
    boardActionFailWhen: (u) => u === "/api/board/releases" && failReleases,
  });
  fireAuditRunEnd(env, "all clear\nREADY");
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release button" });
  findButtonByText(env.element("#tb-actions"), "Cut release").click();
  await waitFor(() => env.element("#cr-tag").value === "v1.2.4", { what: "modal prefill" });
  env.element("#cr-also-release").checked = true;
  env.element("#cut-release-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#cr-error").hidden === false, { what: "inline error" });
  assert.ok(env.element("#cr-error").textContent.includes("tag v1.2.4 was created"), "error surfaces the already-created tag");
  assert.ok(env.element("#cr-error").textContent.includes("Reference already exists"), "release error text carried from the response");
  assert.equal(env.element("#cut-release-modal").hidden, false, "modal stays open after the release failure");

  // Retry: the tag POST must be skipped (it already succeeded) and only the
  // release step re-attempted.
  failReleases = false;
  env.element("#cut-release-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().filter((c) => c.url === "/api/board/releases").length === 2, { what: "release retried" });
  assert.equal(env.boardActionCalls().filter((c) => c.url === "/api/board/tags").length, 1, "tag POST not re-issued on retry");
  await waitFor(() => env.element("#cut-release-modal").hidden === true, { what: "modal closed after retry success" });
});

async function bootCutReleaseDispatch(opts = {}) {
  const env = await bootAuditSession({ workflowDispatchTarget: { found: true, workflow: "release.yml", path: ".github/workflows/release.yml", name: "Release" }, ...opts });
  fireAuditRunEnd(env, "all clear\n`READY`");
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Cut release"), { what: "Cut release button" });
  findButtonByText(env.element("#tb-actions"), "Cut release").click();
  await waitFor(() => env.element("#cr-workflow").hidden === false, { what: "modal open in dispatch mode" });
  return env;
}

test("Cut release modal defaults to dispatch mode when the repo has a release workflow", async () => {
  const env = await bootCutReleaseDispatch();
  assert.ok(env.element("#cr-workflow").textContent.includes("release.yml"), "dim line names the release workflow");
  assert.equal(env.element("#cr-tag").value, "v1.2.4", "version input pre-filled with the next patch tag");
  assert.equal(env.element("#cr-ref").value, "main", "ref defaults to main");
  assert.equal(!!env.element("#cr-dry-run").checked, false, "dry_run unchecked by default");
  assert.equal(env.element("#cr-commitish-wrap").hidden, true, "target commit-ish is tag-mode-only");
  assert.equal(env.element("#cr-force-tag-wrap").hidden, false, "tag escape hatch offered in dispatch mode");
  env.element("#cut-release-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/workflow-dispatches"), { what: "dispatch POST" });
  const call = env.boardActionCalls().find((c) => c.url === "/api/board/workflow-dispatches");
  assert.deepEqual(call.body, { repo: "owner/repo", workflow: "release.yml", ref: "main", inputs: { version: "v1.2.4", dry_run: "false" } });
  assert.ok(!env.boardActionCalls().some((c) => c.url === "/api/board/releases"), "no tag release POST in dispatch mode");
  await waitFor(() => env.element("#cut-release-modal").hidden === true, { what: "modal closed after success" });
});

test("Cut release dispatch mode sends dry_run \"true\" when checked and honors an edited ref", async () => {
  const env = await bootCutReleaseDispatch();
  env.element("#cr-dry-run").checked = true;
  env.element("#cr-ref").value = "release-2025";
  env.element("#cut-release-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/workflow-dispatches"), { what: "dispatch POST" });
  const call = env.boardActionCalls().find((c) => c.url === "/api/board/workflow-dispatches");
  assert.equal(call.body.ref, "release-2025", "edited ref carried through");
  assert.deepEqual(call.body.inputs, { version: "v1.2.4", dry_run: "true" }, "dry_run is the string \"true\"");
  await waitFor(() => env.element("#cut-release-modal").hidden === true, { what: "modal closed after success" });
});

test("Cut release dispatch mode hides the also-create-release toggle", async () => {
  const env = await bootCutReleaseDispatch();
  assert.equal(env.element("#cr-also-release-wrap").hidden, true, "also-create-release toggle hidden in dispatch mode");
  env.element("#cr-force-tag").checked = true;
  env.element("#cr-force-tag")._fire("change", {});
  assert.equal(env.element("#cr-also-release-wrap").hidden, false, "also-create-release toggle back in tag mode");
});

test("Cut release escape hatch forces the tag path in a repo with a release workflow", async () => {
  const env = await bootCutReleaseDispatch();
  env.element("#cr-force-tag").checked = true;
  env.element("#cr-force-tag")._fire("change", {});
  assert.equal(env.element("#cr-ref-wrap").hidden, true, "ref input hidden after forcing tag mode");
  assert.equal(env.element("#cr-dry-run-wrap").hidden, true, "dry_run checkbox hidden after forcing tag mode");
  assert.equal(env.element("#cr-commitish-wrap").hidden, false, "target commit-ish back in tag mode");
  env.element("#cr-commitish").value = "abc1234";
  env.element("#cut-release-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/tags"), { what: "tags POST" });
  const call = env.boardActionCalls().find((c) => c.url === "/api/board/tags");
  assert.deepEqual(call.body, { repo: "owner/repo", tag_name: "v1.2.4", target_commitish: "abc1234" });
  assert.ok(!env.boardActionCalls().some((c) => c.url === "/api/board/releases"), "no releases POST by default (tag-only)");
  assert.ok(!env.boardActionCalls().some((c) => c.url === "/api/board/workflow-dispatches"), "no dispatch POST after forcing tag mode");
});

test("Cut release dispatch failure surfaces the API error inline and keeps the modal open", async () => {
  const env = await bootCutReleaseDispatch({ boardActionFail: 403 });
  env.element("#cut-release-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#cr-error").hidden === false, { what: "inline error" });
  assert.ok(env.element("#cr-error").textContent.includes("proxy-headers"), "error text carried from the response");
  assert.equal(env.element("#cut-release-modal").hidden, false, "modal stays open on failure");
});

// Issue #310: the Cut release modal must render as a solid panel like the
// other modals, not as bare content on the backdrop. Layout is only
// verifiable from app.css directly (the fake-DOM harness is ID-based).
test("app.css: #cut-release-modal has the standard modal panel styling (issue #310)", () => {
  const css = readUI("app.css");
  assert.match(css, /#cut-release-modal \{[^}]*background: var\(--bgElevated\); border: 1px solid var\(--borderAccent\);[^}]*padding: 16px; width: 420px; max-width: 92vw; display: flex; flex-direction: column; gap: 10px;[^}]*\}/);
  assert.match(css, /#cut-release-modal\[hidden\] \{ display: none; \}/);
  assert.match(css, /#cut-release-modal label \{ display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: var\(--muted\); \}/);
  assert.match(css, /#cut-release-modal label\[hidden\] \{ display: none; \}/);
  assert.match(css, /#cut-release-modal input \{[^}]*background: var\(--bg\); border: 1px solid var\(--border\); padding: 5px 8px; color: var\(--fg\);[^}]*\}/);
  assert.match(css, /#cut-release-modal #cr-dry-run-wrap, #cut-release-modal #cr-force-tag-wrap, #cut-release-modal #cr-also-release-wrap \{ flex-direction: row; align-items: center; gap: 6px; color: var\(--fg\); \}/);
  assert.match(css, /#cut-release-modal #cr-dry-run-wrap input, #cut-release-modal #cr-force-tag-wrap input, #cut-release-modal #cr-also-release-wrap input \{ width: auto; \}/);
  assert.match(css, /#cut-release-modal #cr-advanced summary \{[^}]*font-size: 12px; color: var\(--muted\);[^}]*\}/);
});

// Issue #318: the "Also create GitHub Release" checkbox must render inline
// with its label (row layout like the other modal checkboxes), not stacked
// above it by the generic column-flex label rule.
test("app.css: #cr-also-release-wrap uses row layout with inline checkbox (issue #318)", () => {
  const css = readUI("app.css");
  assert.match(css, /#cut-release-modal #cr-dry-run-wrap, #cut-release-modal #cr-force-tag-wrap, #cut-release-modal #cr-also-release-wrap \{ flex-direction: row; align-items: center; gap: 6px; color: var\(--fg\); \}/);
  assert.match(css, /#cut-release-modal #cr-dry-run-wrap input, #cut-release-modal #cr-force-tag-wrap input, #cut-release-modal #cr-also-release-wrap input \{ width: auto; \}/);
});

// Issue #373: the egress-requests modal renders inside #modal-backdrop like
// the other panels; it must carry the standard opaque panel styling (like
// #release-modal), not transparent content on the backdrop. Layout is only
// verifiable from app.css directly (the fake-DOM harness is ID-based).
test("app.css: #egress-modal has the standard modal panel styling (issue #373)", () => {
  const css = readUI("app.css");
  assert.match(css, /#egress-modal \{[^}]*background: var\(--bgElevated\); border: 1px solid var\(--borderAccent\);[^}]*padding: 16px; width: 460px; max-width: 92vw; display: flex; flex-direction: column; gap: 10px;[^}]*\}/);
  assert.match(css, /#egress-modal\[hidden\] \{ display: none; \}/);
});

// Issue #761: Card Detail Overview must not font-boost on mobile browsers and
// must contain long content horizontally on narrow viewports (flex/grid
// children need min-width: 0 so .card-task-title can ellipsize, and run/
// detail text classes need overflow-wrap: anywhere for unbroken tokens).
test("app.css: Card Detail disables font boosting and contains narrow-viewport overflow (issue #761)", () => {
  const css = readUI("app.css");
  // 1. Font boosting disabled at the root.
  assert.match(css, /html, body \{ height: 100%; margin: 0; -webkit-text-size-adjust: 100%; text-size-adjust: 100%; \}/);
  // 2. Overflow containment: min-width: 0 through the flex/grid chain.
  for (const re of [
    /\.card-detail \{[^}]*min-width: 0;/,
    /\.card-detail-body \{[^}]*min-width: 0;/,
    /\.card-detail-tasks \{[^}]*min-width: 0;/,
    /\.card-task-row \{[^}]*min-width: 0;/,
    /\.card-run \{[^}]*min-width: 0;/,
    /\.card-detail-col \{[^}]*min-width: 0;/,
  ]) {
    assert.ok(re.test(css), `missing min-width: 0 for ${re}`);
  }
  // 3. Task title shrinks/ellipsizes; chip + ref stay intact.
  assert.match(css, /\.card-task-title \{[^}]*min-width: 0; flex: 1 1 auto;/);
  assert.match(css, /\.card-task-ref \{[^}]*flex-shrink: 0;/);
  assert.match(css, /\.card-task-row \.taskchip \{ flex-shrink: 0; \}/);
  // 4. Word wrapping on run/detail text classes.
  for (const re of [
    /\.card-run-head \{[^}]*overflow-wrap: anywhere;/,
    /\.card-run-meta, \.card-run-stats \{[^}]*overflow-wrap: anywhere;/,
    /\.card-run-out \{[^}]*overflow-wrap: anywhere;/,
    /\.card-run-fail \{[^}]*overflow-wrap: anywhere;/,
    /\.card-run-warn \{[^}]*overflow-wrap: anywhere;/,
    /\.card-detail-title \{[^}]*overflow-wrap: anywhere;/,
  ]) {
    assert.ok(re.test(css), `missing overflow-wrap: anywhere for ${re}`);
  }
  // 5. Telemetry column rows wrap instead of widening the grid track.
  assert.match(css, /\.metrics-line \{[^}]*overflow-wrap: anywhere;/);
  assert.match(css, /\.metrics-table th, \.metrics-table td \{[^}]*overflow-wrap: anywhere;/);
});

// Issue #765: Factory board card chip rows must render .bchip stage chips and
// .taskchip status pills at matching typography/box geometry, and the
// button-based chips must not lose .bchip's font-size to the `font: inherit`
// shorthand. Layout is only verifiable from app.css directly (the fake-DOM
// harness is ID-based).
test("app.css: .board-chips normalizes chip typography and vertical alignment (issue #765)", () => {
  const css = readUI("app.css");
  // 1. Chip row centers children instead of stretching to mismatching heights.
  assert.match(css, /\.board-chips \{[^}]*align-items: center;/);
  // 2. .bchip carries the normalized chip geometry.
  assert.match(css, /\.bchip \{[^}]*display: inline-flex;[^}]*align-items: center;[^}]*padding: 1px 7px;[^}]*font-size: 11px;[^}]*line-height: 1\.4;/);
  // 3. .board-chips .taskchip matches .bchip inside card headers...
  assert.match(css, /\.board-chips \.taskchip \{[^}]*display: inline-flex;[^}]*align-items: center;[^}]*padding: 1px 7px;[^}]*font-size: 11px;[^}]*line-height: 1\.4;/);
  // 4. ...while the base .taskchip stays compact for Flow nodes / .card-task-row.
  const baseTaskchip = /^\.taskchip \{([^}]*)\}/m.exec(css);
  assert.ok(baseTaskchip, "base .taskchip rule exists");
  assert.match(baseTaskchip[1], /padding: 0 5px;[^}]*font-size: 10px;|font-size: 10px;[^}]*padding: 0 5px;|padding: 0 5px/);
  assert.doesNotMatch(baseTaskchip[1], /font-size: 11px/);
  // 5. Button-based chips use font-family/font-weight inheritance instead of
  // the `font` shorthand, which would clobber .bchip's font-size: 11px.
  for (const sel of ["button\.release-chip", "button\.policy-chip", "button\.board-stats-toggle"]) {
    const re = new RegExp(sel + " \\{[^}]*font-family: inherit;[^}]*font-weight: inherit;[^}]*cursor: pointer;[^}]*background: transparent;|" + sel + " \\{[^}]*cursor: pointer;[^}]*background: transparent;[^}]*font-family: inherit;[^}]*font-weight: inherit;");
    assert.ok(re.test(css), `${sel} keeps cursor/background and inherits font without the shorthand`);
    assert.doesNotMatch(css, new RegExp(sel + " \\{[^}]*font: inherit;"), `${sel} no longer uses font: inherit`);
  }
});

test("Pre-release Audit pins the Repo field and hints the pin", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(env.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  findButtonByText(env.element("#board"), "Pre-release Audit").click();
  const repoEl = env.element("#nm-repo");
  assert.equal(repoEl.disabled, true, "repo field disabled for the audit");
  assert.equal(repoEl.value, "owner/repo", "repo pre-filled from the merged-unreleased card");
  assert.equal(repoEl.title, "Pinned to owner/repo for this audit", "repo field title hints the pin");
  assert.equal(repoEl.placeholder, "Pinned to owner/repo for this audit", "repo field placeholder hints the pin");
});

test("New button leaves the Repo field editable with the default hint", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(env.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  env.element("#btn-new").click();
  const repoEl = env.element("#nm-repo");
  assert.equal(repoEl.disabled, false, "repo field stays enabled for the regular New flow");
  assert.equal(repoEl.placeholder, "owner/repo (optional)", "default hint restored");
});

test("New button after an audit modal re-enables the Repo field", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: boardAuditResponse() });
  await waitFor(() => findButtonByText(env.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  findButtonByText(env.element("#board"), "Pre-release Audit").click();
  assert.equal(env.element("#nm-repo").disabled, true, "repo field disabled for the audit");
  env.document._fire("keydown", ESC);
  env.element("#btn-new").click();
  const repoEl = env.element("#nm-repo");
  assert.equal(repoEl.disabled, false, "repo field re-enabled by the regular path");
  assert.equal(repoEl.placeholder, "owner/repo (optional)", "default hint restored");
});

const thinkingModelsResponse = {
  defaultModel: "model-alpha",
  models: [
    { provider: "gateway", id: "model-alpha", name: "Alpha 27B", reasoning: true },
    { provider: "gateway", id: "model-beta", name: "Beta Mini", reasoning: false },
  ],
};

test("new-session thinking selector offers all levels for a reasoning model", async () => {
  const env = await bootApp({ modelsResponse: thinkingModelsResponse });
  await waitFor(() => env.element("#nm-model").children.length === 2, { what: "model options" });
  env.element("#nm-model").value = "gateway|model-alpha";
  env.element("#nm-model")._fire("change");
  const thinking = env.element("#nm-thinking");
  assert.deepEqual(
    thinking.children.map((o) => o.value),
    ["", "off", "minimal", "low", "medium", "high", "xhigh", "max"],
    "reasoning model offers default + all seven levels",
  );
});

test("new-session thinking selector limits a non-reasoning model to default/off", async () => {
  const env = await bootApp({ modelsResponse: thinkingModelsResponse });
  await waitFor(() => env.element("#nm-model").children.length === 2, { what: "model options" });
  env.element("#nm-model").value = "gateway|model-beta";
  env.element("#nm-model")._fire("change");
  const thinking = env.element("#nm-thinking");
  assert.deepEqual(thinking.children.map((o) => o.value), ["", "off"], "non-reasoning model offers only default/off");
  // Switching back to a reasoning model resets an unavailable selection to default.
  env.element("#nm-thinking").value = "off";
  env.element("#nm-model").value = "gateway|model-alpha";
  env.element("#nm-model")._fire("change");
  assert.equal(thinking.children.map((o) => o.value).includes("high"), true, "all levels return for the reasoning model");
  assert.equal(thinking.value, "off", "previously selected level is preserved when still available");
});

test("new-session create payload carries thinking_level only when selected", async () => {
  const env = await bootApp({ modelsResponse: thinkingModelsResponse });
  await waitFor(() => env.element("#nm-model").children.length === 2, { what: "model options" });
  env.element("#nm-model").value = "gateway|model-alpha";
  env.element("#nm-model")._fire("change");
  env.element("#nm-thinking").value = "high";
  env.element("#new-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions" && c.method === "POST"), { what: "POST /api/sessions" });
  const create = env.calls.find((c) => c.url === "/api/sessions" && c.method === "POST");
  assert.equal(create.body.thinking_level, "high", "selected level is sent");

  // Blank (default) omits the field entirely: pi inherits its own default.
  const env2 = await bootApp({ modelsResponse: thinkingModelsResponse });
  await waitFor(() => env2.element("#nm-model").children.length === 2, { what: "model options" });
  env2.element("#new-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env2.calls.some((c) => c.url === "/api/sessions" && c.method === "POST"), { what: "POST /api/sessions" });
  const create2 = env2.calls.find((c) => c.url === "/api/sessions" && c.method === "POST");
  assert.equal("thinking_level" in create2.body, false, "default omits thinking_level");
});

test("Submit as Issue appears only when canWriteGitHub and the active session is a planner", async () => {
  const plannerEnv = await bootApp({
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
    meResponse: writeMe,
  });
  await waitFor(() => findButtonByText(plannerEnv.element("#tb-actions"), "Submit as Issue"), { what: "topbar Submit as Issue" });

  // Interactive session: no Submit button.
  const interactiveEnv = await bootApp({ meResponse: writeMe });
  await waitFor(() => findButtonByText(interactiveEnv.element("#tb-actions"), "Link PR"), { what: "topbar interactive controls" });
  assert.equal(findButtonByText(interactiveEnv.element("#tb-actions"), "Submit as Issue"), null, "no Submit as Issue on interactive session");

  // Planner session without write access: no Submit button.
  const noWriteEnv = await bootApp({ metaOverride: { session_kind: "planner", repo: "owner/repo" } });
  // /api/me resolves to { authMode: "none" } — give the promise chain a tick.
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(findButtonByText(noWriteEnv.element("#tb-actions"), "Submit as Issue"), null, "no Submit as Issue without write access");

  // Planner session that already has an issue: Submit as Issue stays visible
  // (remaining drafts must stay submittable).
  const issuedEnv = await bootApp({
    metaOverride: { session_kind: "planner", repo: "owner/repo", issue_number: 42 },
    meResponse: writeMe,
  });
  // Wait for auth resolution — the topbar repaints once happens.
  await waitFor(() => issuedEnv.element("#auth-user").hidden === false, { what: "auth identity resolved" });
  assert.ok(findButtonByText(issuedEnv.element("#tb-actions"), "Submit as Issue"), "Submit as Issue stays visible once an issue is attached");
});

test("Submit as Issue extracts Title + ## Problem body and submits session_id", async () => {
  const plannerText = [
    "Title: Smoke suite stabilizer",
    "",
    "## Problem",
    "Flaky CI test fails intermittently.",
    "",
    "## Requested Changes",
    "- stabilize the test",
    "",
    "## Verification",
    "CI green",
  ].join("\n");
  const transcript = { messages: [{ role: "user", content: "draft it" }, { role: "assistant", content: [{ type: "text", text: plannerText }] }] };
  const env = await bootApp({
    meResponse: writeMe,
    transcriptResponses: [transcript],
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [plannerCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Submit as Issue"), { what: "card Submit as Issue" });
  findButtonByText(env.element("#board"), "Submit as Issue").click();
  await waitFor(() => env.element("#issue-modal").hidden === false && env.element("#im-title").value === "Smoke suite stabilizer", { what: "issue modal filled" });
  assert.equal(env.element("#im-repo").value, "owner/repo");
  assert.equal(env.element("#im-title").value, "Smoke suite stabilizer");
  const body = env.element("#im-body").value;
  assert.ok(body.startsWith("## Problem"), "body starts at ## Problem");
  assert.ok(body.includes("Flaky CI test fails intermittently"), "body carries the problem text");
  assert.equal(env.element("#im-session-id").value, "sess_1");

  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/issues"), { what: "issues POST" });
  const call = env.boardActionCalls().find((c) => c.url === "/api/board/issues");
  assert.equal(call.body.session_id, "sess_1", "session_id attached to the submission");
  assert.equal(call.body.repo, "owner/repo");
  assert.equal(call.body.title, "Smoke suite stabilizer");
});

// Regression (issue #487): the session-list meta can lose `repo` (e.g. a
// daemon flush that beat the sandbox clone), while the currently selected
// session's meta still carries it — the Submit as Issue modal must fall back
// to it instead of opening with a blank #im-repo.
test("Submit as Issue falls back to the current meta's repo when the session meta lost it (issue #487)", async () => {
  const transcript = { messages: [{ role: "assistant", content: [{ type: "text", text: "Title: Degraded meta\n\n## Problem\nThe repo field got wiped." }] }] };
  const env = await bootApp({
    meResponse: writeMe,
    transcriptResponses: [transcript],
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
  });
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Submit as Issue"), { what: "topbar planner controls" });
  // Simulate the degraded hub state: the H.sessions entry carries an empty
  // repo (wiped flush) while H.currentMeta still carries the repo.
  vm.runInContext("H.sessions.set('sess_1', Object.assign({}, H.sessions.get('sess_1'), { repo: '' }))", env.context);
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  assert.equal(env.element("#im-repo").value, "owner/repo", "repo prefilled from the current-meta fallback");
});

// Same regression (#487), other direction: board cards open the modal for a
// planner session that may NOT be the currently selected one. When that
// session's meta and the card repo are both empty, the modal must fail closed
// to an empty repo instead of prefilling the viewed session's repo (which
// would file the issue in the wrong repo).
test("Submit as Issue does not leak the current meta's repo for a non-current session (#487)", async () => {
  const transcript = { messages: [{ role: "assistant", content: [{ type: "text", text: "Title: Other session\n\n## Problem\nDifferent planner session." }] }] };
  const env = await bootApp({
    meResponse: writeMe,
    transcriptResponses: [transcript],
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
  });
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Submit as Issue"), { what: "topbar planner controls" });
  // H.currentId stays 'sess_1' (the viewed session); open the modal for a
  // stranger session with an empty repo and no card fallback.
  vm.runInContext("H.sessions.set('sess_other', { session_id: 'sess_other', repo: '', updated_at: '' })", env.context);
  await vm.runInContext("openSubmitIssueModal('sess_other', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  assert.equal(env.element("#im-repo").value, "", "repo left empty rather than another session's repo");
});

test("Submit as Issue falls back to full message when the draft is unstructured", async () => {
  const unstructured = "Just a plain paragraph with no structure at all.";
  const env = await bootApp({
    meResponse: writeMe,
    transcriptResponses: [{ messages: [{ role: "assistant", content: unstructured }] }],
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
  });
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Submit as Issue"), { what: "topbar Submit as Issue" });
  findButtonByText(env.element("#tb-actions"), "Submit as Issue").click();
  await waitFor(() => env.element("#issue-modal").hidden === false && env.element("#im-body").value === unstructured, { what: "issue modal filled" });
  assert.equal(env.element("#im-title").value, "", "empty title for unstructured drafts");
  assert.equal(env.element("#im-body").value, unstructured, "full message kept as body");
});

test("Submit as Issue title falls back to a leading # Heading", async () => {
  const headingDraft = ["# Fix the flaky login test", "Body paragraph explaining the fix."].join("\n");
  const env = await bootApp({
    meResponse: writeMe,
    transcriptResponses: [{ messages: [{ role: "assistant", content: headingDraft }] }],
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
  });
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Submit as Issue"), { what: "topbar Submit as Issue" });
  findButtonByText(env.element("#tb-actions"), "Submit as Issue").click();
  await waitFor(() => env.element("#issue-modal").hidden === false && env.element("#im-title").value === "Fix the flaky login test", { what: "issue modal filled" });
  assert.equal(env.element("#im-title").value, "Fix the flaky login test");
  assert.ok(env.element("#im-body").value.includes("Body paragraph explaining the fix."));
});

test("Solve/Fix disabled while a write-branch run is in flight", async () => {
  const solvingCard = {
    ...boardIssueOnlyCard,
    issue_number: 21,
    pr_number: 0,
    pr: null,
    sessions: [
      { session_id: "sess_wb1", session_name: "worker-active", session_kind: "write-branch", status: "active", updated_at: "2025-01-02T00:00:00Z" },
    ],
  };
  const cleanCard = {
    ...boardIssueOnlyCard,
    issue_number: 33,
    sessions: [
      { session_id: "sess_wb2", session_name: "worker-done", session_kind: "write-branch", status: "closed", updated_at: "2025-01-02T00:00:00Z" },
    ],
  };
  const env = await bootApp({
    meResponse: writeMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [solvingCard, cleanCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Solving…"), { what: "Solving button" });
  const solveBtn = findButtonByText(env.element("#board"), "Solving…");
  assert.equal(solveBtn.disabled, true, "Solving is disabled with an active write-branch run");
  const solveButtons = walkElements(env.element("#board")).filter((e) => e.tagName === "BUTTON" && (e.textContent === "Solving…" || e.textContent === "Solve"));
  const cleanSolve = solveButtons.find((b) => b.textContent === "Solve");
  assert.ok(cleanSolve, "clean card still shows Solve");
  assert.equal(cleanSolve.disabled, false, "Solve is enabled without an in-flight run");
  assert.equal(findButtonByText(env.element("#board"), "Fix"), null, "no Fix when PR absent");
});

test("Link Issue # on an unlinked planner card posts { issue_number } and refreshes the board", async () => {
  const env = await bootApp({
    meResponse: writeMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [plannerCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Link Issue #"), { what: "card Link Issue #" });

  const boardCallsBefore = env.boardCalls();
  findButtonByText(env.element("#board"), "Link Issue #").click();
  const issueInput = walkElements(env.element("#board")).find((e) => e.tagName === "INPUT" && (e.className || "").includes("board-link-issue-input"));
  assert.ok(issueInput, "issue number input shown");
  issueInput.value = "74";

  const linkButton = walkElements(env.element("#board")).find((e) => e.tagName === "BUTTON" && e.textContent === "Link");
  assert.ok(linkButton, "Link button shown");
  linkButton.click();

  await waitFor(() => env.settingsCalls().length > 0, { what: "settings POST" });
  const call = env.settingsCalls()[0];
  assert.deepEqual(call.body, { issue_number: 74 }, "posts issue_number to the session settings endpoint");
  await waitFor(() => env.boardCalls() > boardCallsBefore, { what: "board refresh after link" });
});

test("topbar Issue # input posts { issue_number } for interactive/planner sessions", async () => {
  for (const kind of ["interactive", "planner"]) {
    const env = await bootApp({ meResponse: writeMe, metaOverride: { session_kind: kind, repo: "owner/repo" } });
    await waitFor(() => findButtonByText(env.element("#tb-actions"), "Link Issue"), { what: "topbar Link Issue" });
    const input = walkElements(env.element("#tb-actions")).find((e) => e.tagName === "INPUT" && (e.className || "").includes("tb-issue-num-input"));
    assert.ok(input, "topbar issue input shown");
    input.value = "74";
    findButtonByText(env.element("#tb-actions"), "Link Issue").click();
    await waitFor(() => env.settingsCalls().length > 0, { what: "settings POST" });
    assert.deepEqual(env.settingsCalls()[0].body, { issue_number: 74 });
  }
});

test("topbar has no Issue # input for automated sessions", async () => {
  const env = await bootApp({ meResponse: writeMe, metaOverride: { session_kind: "review", repo: "owner/repo" } });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(findButtonByText(env.element("#tb-actions"), "Link Issue"), null, "no Link Issue on CI session");
  assert.equal(
    walkElements(env.element("#tb-actions")).some((e) => e.tagName === "INPUT" && (e.className || "").includes("tb-issue-num-input")),
    false,
    "no issue input on CI session"
  );
});

test("Link Issue # is also offered on a closed planner card without an issue", async () => {
  const closedCard = {
    ...plannerCard,
    sessions: [{ ...plannerCard.sessions[0], status: "closed" }],
  };
  const env = await bootApp({
    meResponse: writeMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [closedCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Link Issue #"), { what: "closed card Link Issue #" });
});

test("planner card with an attached issue keeps Submit as Issue (remaining drafts stay submittable)", async () => {
  const linkedCard = {
    ...plannerCard,
    issue_number: 42,
    issue: { number: 42, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/42" },
    sessions: [{ ...plannerCard.sessions[0], issue_number: 42 }],
  };
  const env = await bootApp({
    meResponse: writeMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [linkedCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Submit as Issue"), { what: "card Submit as Issue" });
  assert.ok(findButtonByText(env.element("#board"), "Submit as Issue"), "Submit as Issue kept on a linked planner card");
});

// ── multi-draft planner sessions (issue #125) ──

const markedDraftMessage = [
  "Title: Second draft",
  "",
  "<!-- BEGIN issue-draft -->",
  "Title: First draft",
  "## Problem",
  "First problem.",
  "## Verification",
  "CI green",
  "<!-- END issue-draft -->",
  "",
  "<!-- BEGIN issue-draft -->",
  "Title: Second draft",
  "## Problem",
  "Second problem.",
  "## Verification",
  "CI green",
  "<!-- END issue-draft -->",
].join("\n");

test("extractIssueDrafts parses 2+ marked blocks from one assistant message", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const msgs = [{ role: "assistant", content: markedDraftMessage }];
  const drafts = env.context.extractIssueDrafts(msgs);
  assert.equal(drafts.length, 2, "two marked blocks parsed");
  assert.equal(drafts[0].title, "First draft");
  assert.ok(drafts[0].body.startsWith("## Problem"));
  assert.ok(drafts[0].body.includes("First problem."));
  assert.equal(drafts[1].title, "Second draft");
  assert.ok(drafts[1].body.includes("Second problem."));
});

test("extractIssueDrafts prefers the latest message containing marked blocks", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const old = "Title: Earlier single draft\n\n## Problem\nold";
  const msgs = [
    { role: "assistant", content: old },
    { role: "user", content: "split it" },
    { role: "assistant", content: markedDraftMessage },
    { role: "user", content: "another user line" },
  ];
  const drafts = env.context.extractIssueDrafts(msgs);
  assert.equal(drafts.length, 2, "latest message with blocks wins");
  assert.equal(drafts[0].title, "First draft");
});

test("extractIssueDrafts ignores marked blocks inside fenced code blocks", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const text = [
    "```",
    "<!-- BEGIN issue-draft -->",
    "Title: Fake draft",
    "<!-- END issue-draft -->",
    "```",
    "",
    "<!-- BEGIN issue-draft -->",
    "Title: Real draft",
    "## Problem",
    "Real problem.",
    "<!-- END issue-draft -->",
  ].join("\n");
  const drafts = env.context.extractIssueDrafts([{ role: "assistant", content: text }]);
  assert.equal(drafts.length, 1, "only the unfenced block parses");
  assert.equal(drafts[0].title, "Real draft");
});

test("extractIssueDrafts falls back to single-draft extractIssueDraft when no marked blocks", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const single = "Title: Just one\n\n## Problem\nA single draft.";
  const drafts = env.context.extractIssueDrafts([{ role: "assistant", content: single }]);
  assert.equal(drafts.length, 1);
  assert.deepEqual(drafts[0], env.context.extractIssueDraft(single), "identical to the single-draft fallback");
  assert.equal(drafts[0].title, "Just one");
});

test("extractIssueDraft keeps draft metadata (Depends on:) between Title: and ## Problem", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const draft = env.context.extractIssueDraft(
    "Title: Second draft\nDepends on: First draft\n\n## Problem\nSecond problem.",
  );
  assert.equal(draft.title, "Second draft");
  assert.ok(
    draft.body.startsWith("Depends on: First draft"),
    "dependency line between Title: and ## Problem survives extraction",
  );
  assert.ok(draft.body.includes("## Problem"), "problem section still included");
  assert.ok(draft.body.includes("Second problem."));
  assert.ok(!/^Title:/m.test(draft.body), "Title: line itself is not kept in the body");
});

test("extractIssueDraft keeps draft metadata (Depends on:) between # Heading and ## Problem", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const draft = env.context.extractIssueDraft(
    "# Second draft\nDepends on: First draft\n\n## Problem\nSecond problem.",
  );
  assert.equal(draft.title, "Second draft");
  assert.ok(
    draft.body.startsWith("Depends on: First draft"),
    "dependency line between heading and ## Problem survives extraction",
  );
  assert.ok(draft.body.includes("## Problem"), "problem section still included");
  assert.ok(draft.body.includes("Second problem."));
  assert.ok(!/^# /.test(draft.body), "heading line itself is not kept in the body");
});

test("extractIssueDraft without a Title: line keeps the ## Problem-slice behavior", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const draft = env.context.extractIssueDraft("## Problem\nJust the problem.");
  assert.equal(draft.title, "");
  assert.equal(draft.body, "## Problem\nJust the problem.");
});

// ── intra-batch draft dependencies (issue #214) ──

test("resolveDraftDependencies rewrites a single Depends on: <title> line to Depends on #N", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const map = new Map([["first draft", 7]]);
  const out = env.context.resolveDraftDependencies("## Problem\nDepends on: First draft\nWork after it.", map);
  assert.equal(out, "## Problem\nDepends on #7\nWork after it.");
});

test("resolveDraftDependencies rewrites multiple dependency lines", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const map = new Map([["alpha tool", 11], ["beta tool", 12]]);
  const out = env.context.resolveDraftDependencies(
    "Depends on: Alpha tool\nBlocked by: beta tool\nOther line",
    map,
  );
  assert.equal(out, "Depends on #11\nBlocked by #12\nOther line");
});

test("resolveDraftDependencies matches titles case-insensitively and leaves non-matching titles untouched", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const map = new Map([["first draft", 7]]);
  const out = env.context.resolveDraftDependencies(
    "Depends on: FIRST DRAFT\nDepends on: Draft not submitted yet",
    map,
  );
  assert.equal(out, "Depends on #7\nDepends on: Draft not submitted yet", "unmatched title kept for manual edit");
});

test("resolveDraftDependencies leaves existing #N references and fenced code blocks untouched", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const map = new Map([["first draft", 7]]);
  const out = env.context.resolveDraftDependencies(
    "Depends on #3, #4\n\n```\nDepends on: First draft\n```",
    map,
  );
  assert.equal(out, "Depends on #3, #4\n\n```\nDepends on: First draft\n```");
});

test("resolveDraftDependencies is idempotent on double apply", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const map = new Map([["first draft", 7]]);
  const once = env.context.resolveDraftDependencies("Depends on: First draft", map);
  const twice = env.context.resolveDraftDependencies(once, map);
  assert.equal(once, "Depends on #7");
  assert.equal(twice, once, "second apply is a no-op");
});

test("submitting a planner batch resolves Depends on: <title> to the created issue number", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const drafts = [
    { title: "First draft", body: "## Problem\nFirst problem." },
    { title: "Second draft", body: "Depends on: First draft\n## Problem\nSecond problem." },
  ];
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().length === 1, { what: "first issue POST" });
  // Batch mode (N>1 drafts + session_id): the modal stays open, row 0 gets
  // the submitted chip, and the selection auto-advances to row 1 — no manual
  // reopen and no manual row click.
  await waitFor(() => env.element("#im-title").value === "Second draft", { what: "auto-advance to the second draft" });
  assert.equal(env.element("#issue-modal").hidden, false, "modal stays open through the batch");
  const picker = env.element("#im-drafts");
  const rows = findChildrenByClass(picker, "im-draft-row");
  assert.ok(rows[0].classList.contains("submitted"), "row 0 marked submitted");
  assert.ok(textTree(rows[0]).includes("✓ #42"), "row 0 chip references the created issue number");
  assert.ok(rows[1].classList.contains("active"), "row 1 advanced to active");
  assert.ok(
    env.element("#im-body").value.includes("Depends on: First draft"),
    "second draft body (dep line above ## Problem) pre-filled",
  );

  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().length === 2, { what: "second issue POST" });
  await waitFor(() => env.element("#issue-modal").hidden === true, { what: "modal closed after the last draft" });

  const posts = env.boardActionCalls().filter((c) => c.url === "/api/board/issues");
  assert.ok(!posts[0].body.body.includes("Depends on #"), "first draft posted unchanged");
  assert.ok(posts[1].body.body.includes("Depends on #42"), "second draft dependency rewritten to the created issue number");
  assert.ok(!posts[1].body.body.includes("Depends on: First draft"), "title form no longer present");
  assert.equal(posts[1].body.session_id, "sess_1", "session_id kept on both submissions");
});

test("planner batch picker shows per-draft submitted chips with /solve and queued suffix and seeds on reopen", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const drafts = [
    { title: "Alpha draft", body: "Alpha problem." },
    { title: "Beta draft", body: "Beta problem." },
    { title: "Gamma draft", body: "Gamma problem." },
  ];
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  const picker = env.element("#im-drafts");
  assert.equal(picker.hidden, false, "picker visible for the 3-draft batch");
  assert.ok(textTree(picker).includes("0 of 3 submitted"), "progress hint starts at 0 of 3");

  env.element("#im-solve").checked = true;
  env.element("#im-solve")._fire("change", {});
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => findChildrenByClass(picker, "im-draft-row")[0].classList.contains("submitted"), { what: "first row submitted" });
  const rows = findChildrenByClass(picker, "im-draft-row");
  assert.ok(textTree(rows[0]).includes("✓ #42 · /solve"), "chip shows /solve suffix for a solve submission");
  assert.ok(rows[1].classList.contains("active"), "selection advanced to the second draft");
  assert.equal(env.element("#im-solve").checked, true, "solve checkbox keeps its value across advances");

  env.element("#im-queue-solve").checked = true;
  env.element("#im-queue-solve")._fire("change", {});
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => findChildrenByClass(picker, "im-draft-row")[1].classList.contains("submitted"), { what: "second row submitted" });
  assert.ok(textTree(findChildrenByClass(picker, "im-draft-row")[1]).includes("✓ #42 · queued"), "chip shows queued suffix for a queued submission");
  assert.ok(textTree(picker).includes("2 of 3 submitted"), "progress hint after two submissions");

  // Re-opening seeds the chips from resolvedDraftIssues and selects the
  // first unsubmitted draft.
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  const rows2 = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.ok(rows2[0].classList.contains("submitted"), "row 0 still submitted after reopen");
  assert.ok(rows2[1].classList.contains("submitted"), "row 1 still submitted after reopen");
  assert.ok(!rows2[2].classList.contains("submitted"), "row 2 still pending after reopen");
  assert.ok(rows2[2].classList.contains("active"), "first unsubmitted draft selected on reopen");
  assert.equal(env.element("#im-title").value, "Gamma draft", "unsubmitted draft pre-filled on reopen");
  assert.equal(env.element("#im-solve").checked, false, "checkboxes reset on reopen");
});

// Issue #699: task-backed submit surface. When the hub's TaskStore has rows
// for the session, the Submit modal renders one row per task, seeds submitted
// chips from task status + external_ref, saves the inline title/body edit via
// POST /api/sessions/{id}/tasks/{task_id}, and submits via
// POST /api/sessions/{id}/tasks/submit — never the /api/board/issues route.
test("task-backed drafts: modal prefers TaskStore rows and submits via the task route (issue #699)", async () => {
  const tasks = [
    { id: "t1", title: "Already filed", body: "First problem.", status: "submitted", external_ref: { provider: "github", number: 7, url: "https://github.com/owner/repo/issues/7" } },
    { id: "t2", title: "Second task", body: "Depends on: Already filed\n## Problem\nSecond problem.", status: "draft", external_ref: null },
  ];
  const env = await bootApp({ meResponse: writeMe, plannerTasks: tasks, metaOverride: { session_kind: "planner", repo: "owner/repo" } });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  assert.ok(
    env.calls.some((c) => c.url === "/api/sessions/sess_1/tasks" && c.method === "GET"),
    "modal loads TaskStore tasks first",
  );
  const picker = env.element("#im-drafts");
  const rows = findChildrenByClass(picker, "im-draft-row");
  assert.equal(rows.length, 2, "one picker row per task");
  assert.ok(rows[0].classList.contains("submitted"), "submitted task seeded from external_ref");
  assert.ok(textTree(rows[0]).includes("✓ #7"), "chip references the external_ref issue number");
  assert.ok(textTree(picker).includes("1 of 2 submitted"), "progress hint reflects task status");
  assert.ok(rows[1].classList.contains("active"), "first unsubmitted task selected");
  assert.equal(env.element("#im-title").value, "Second task", "unsubmitted task pre-filled");
  // No transcript fetch: tasks short-circuit the draft-marker parsing.
  assert.ok(!env.calls.some((c) => c.url.endsWith("/transcript")), "no transcript fetch when tasks exist");

  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions/sess_1/tasks/submit" && c.method === "POST"), { what: "task submit POST" });
  const submitCall = env.calls.find((c) => c.url === "/api/sessions/sess_1/tasks/submit");
  assert.deepEqual(submitCall.body.task_ids, ["t2"], "submit targets the active task id");
  assert.equal(submitCall.body.mode, "", "create-only mode for an un-checked submission");
  assert.ok(
    !env.calls.some((c) => c.url === "/api/board/issues"),
    "task-backed submissions never use the transcript /api/board/issues route",
  );
  await waitFor(() => env.element("#issue-modal").hidden === true, { what: "modal closed after the last task" });
});

test("task-backed drafts: inline title edit is saved via the task update route before submit (issue #699)", async () => {
  const tasks = [
    { id: "t1", title: "Second task", body: "## Problem\nSecond problem.", status: "draft", external_ref: null },
    { id: "t2", title: "Third task", body: "Third problem.", status: "draft", external_ref: null },
  ];
  const env = await bootApp({ meResponse: writeMe, plannerTasks: tasks, metaOverride: { session_kind: "planner", repo: "owner/repo" } });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  // Inline edit: retitle the active draft, then submit.
  env.element("#im-title").value = "Renamed task";
  env.element("#im-solve").checked = true;
  env.element("#im-solve")._fire("change", {});
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions/sess_1/tasks/submit" && c.method === "POST"), { what: "task submit POST" });
  const editCall = env.calls.find((c) => c.url === "/api/sessions/sess_1/tasks/t1" && c.method === "POST");
  assert.ok(editCall, "edited task saved via POST /tasks/{task_id}");
  assert.equal(editCall.body.title, "Renamed task", "edited title sent to the update route");
  const submitCall = env.calls.find((c) => c.url === "/api/sessions/sess_1/tasks/submit");
  assert.ok(env.calls.indexOf(editCall) < env.calls.indexOf(submitCall), "edit saved before submit");
  assert.equal(submitCall.body.mode, "solve", "solve checkbox maps to the hub solve mode");
  assert.deepEqual(submitCall.body.task_ids, ["t1"]);
});

// Regression (issue #713 review): submitTaskBatch snapshots the row index,
// but markBatchSubmitted wrote batch.submitted at the LIVE activeIndex. If
// the user clicks another picker row while the edit/submit POSTs are in
// flight, the chip must key to the row actually submitted and the modal must
// not auto-advance off the row the user just selected (mirrors the
// transcript path's staleness guard).
test("task-backed batch: clicking another picker row mid-POST keys the chip to the submitted row and skips the auto-advance", async () => {
  const tasks = [
    { id: "t1", title: "Alpha task", body: "First problem.", status: "draft", external_ref: null },
    { id: "t2", title: "Beta task", body: "Second problem.", status: "draft", external_ref: null },
  ];
  const env = await bootApp({ meResponse: writeMe, plannerTasks: tasks, metaOverride: { session_kind: "planner", repo: "owner/repo" } });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  env.holdTaskSubmit();
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions/sess_1/tasks/submit" && c.method === "POST"), { what: "task submit POST in flight" });

  // Click another row while the POST is pending: selectDraftRow moves the
  // active index and re-fills the shared form fields.
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  rows[1].click();
  env.releaseTaskSubmit();
  await new Promise((r) => setTimeout(r, 30));

  assert.equal(env.element("#issue-modal").hidden, false, "modal stays open");
  const rowsAfter = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.ok(rowsAfter[0].classList.contains("submitted"), "the chip lands on the row actually submitted, not the moved-to row");
  assert.ok(textTree(rowsAfter[0]).includes("✓ #41"), "chip references the submitted task's issue number");
  assert.ok(!rowsAfter[1].classList.contains("submitted"), "the row the user moved to is not marked submitted");
  assert.ok(rowsAfter[1].classList.contains("active"), "the user's mid-flight row selection is preserved (no auto-advance)");
  assert.equal(env.element("#im-title").value, "Beta task", "form fields not overwritten by the stale success path");
});

// Dependency-gate surfacing (issue #732, #737 review): a refused solve
// re-dispatch chips the row as blocked and the modal shows the blockers inline.
test("task-backed batch: blocked solve re-dispatch chips the row and surfaces the blockers inline", async () => {
  const tasks = [
    { id: "t1", title: "Target task", body: "## Problem\nFirst.", status: "submitted", external_ref: { provider: "github", number: 7, url: "https://github.com/owner/repo/issues/7" } },
  ];
  const env = await bootApp({ meResponse: writeMe, plannerTasks: tasks, metaOverride: { session_kind: "planner", repo: "owner/repo" }, taskSubmitBlockedBy: 'task-dep ("Dep", submitted)' });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  env.element("#im-solve").checked = true;
  env.element("#im-solve")._fire("change", {});
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#im-error").hidden === false, { what: "blocker error shown" });
  assert.ok(env.element("#im-error").textContent.includes("task-dep"), "blockers listed inline");
  assert.equal(env.element("#issue-modal").hidden, false, "modal stays open so the blocker is seen");
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.ok(textTree(rows[0]).includes("/solve blocked"), "blocked chip on the submitted row");
});

// #737 review: a blocked re-dispatch of a previously queued task carries
// queued=true; the chip must still report blocked, never "queued".
test("task-backed batch: blocked chip wins over a carried queued flag", async () => {
  const tasks = [
    { id: "t1", title: "Target task", body: "## Problem\nFirst.", status: "submitted", external_ref: { provider: "github", number: 7, url: "https://github.com/owner/repo/issues/7" } },
  ];
  const env = await bootApp({ meResponse: writeMe, plannerTasks: tasks, metaOverride: { session_kind: "planner", repo: "owner/repo" }, taskSubmitBlockedBy: 'task-dep ("Dep", submitted)', taskSubmitBlockedAlsoQueued: true });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  env.element("#im-solve").checked = true;
  env.element("#im-solve")._fire("change", {});
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#im-error").hidden === false, { what: "blocker error shown" });
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  const chip = textTree(rows[0]);
  assert.ok(chip.includes("/solve blocked"), `blocked chip despite queued=true, got ${JSON.stringify(chip)}`);
  assert.ok(!chip.includes("queued"), `chip must not report queued, got ${JSON.stringify(chip)}`);
});

// #737 triage cleanup: a create-branch block (freshly created issue, reused
// unset) must not be described as a refused re-dispatch of an existing issue.
test("task-backed batch: create-branch block copy says created/queued, not re-dispatch refused", async () => {
  const tasks = [
    { id: "t1", title: "Target task", body: "## Problem\nFirst.", status: "draft", external_ref: null, depends_on_task_ids: [] },
  ];
  const env = await bootApp({ meResponse: writeMe, plannerTasks: tasks, metaOverride: { session_kind: "planner", repo: "owner/repo" }, taskSubmitBlockedBy: 'task-dep ("Dep", submitted)', taskSubmitBlockedNew: true });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  env.element("#im-solve").checked = true;
  env.element("#im-solve")._fire("change", {});
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#im-error").hidden === false, { what: "blocker error shown" });
  const err = env.element("#im-error").textContent;
  assert.ok(err.includes("task-dep"), "blockers listed inline");
  assert.ok(err.includes("was created"), `create-branch copy, got ${JSON.stringify(err)}`);
  assert.ok(!err.includes("re-dispatch"), `must not say re-dispatch, got ${JSON.stringify(err)}`);
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.ok(textTree(rows[0]).includes("/solve blocked"), "blocked chip on the submitted row");
});

// #737 review: a create-branch gate with a failed queued-solve label (hub
// sends blocked_by with queued=false) must report the issue was created but
// NOT queued — never falsely claim it is queued for solve.
test("task-backed batch: create-branch block with a failed queued-solve label reports NOT queued", async () => {
  const tasks = [
    { id: "t1", title: "Target task", body: "## Problem\nFirst.", status: "draft", external_ref: null, depends_on_task_ids: [] },
  ];
  const env = await bootApp({ meResponse: writeMe, plannerTasks: tasks, metaOverride: { session_kind: "planner", repo: "owner/repo" }, taskSubmitBlockedBy: 'task-dep ("Dep", submitted)', taskSubmitBlockedLabelFailed: true });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  env.element("#im-solve").checked = true;
  env.element("#im-solve")._fire("change", {});
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#im-error").hidden === false, { what: "blocker error shown" });
  const err = env.element("#im-error").textContent;
  assert.ok(err.includes("was created"), `create-branch copy, got ${JSON.stringify(err)}`);
  assert.ok(!err.includes("queued for solve and runs once they close"), `must not claim the issue is queued, got ${JSON.stringify(err)}`);
  assert.ok(err.includes("NOT queued"), `must report the failed queued-solve label, got ${JSON.stringify(err)}`);
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.ok(textTree(rows[0]).includes("/solve blocked"), "blocked chip on the submitted row");
  assert.ok(!textTree(rows[0]).includes("queued"), `chip must not claim queued, got ${JSON.stringify(textTree(rows[0]))}`);
  // Row tooltip: not queued when sub.queued is false.
  const status = findChildrenByClass(rows[0], "im-draft-status")[0];
  assert.ok(status && status.title.includes("NOT queued"), `tooltip reports NOT queued, got ${JSON.stringify(status && status.title)}`);
  assert.ok(!/queued for solve/.test(status.title), `tooltip must not claim queued, got ${JSON.stringify(status.title)}`);
});

test("task-backed batch: native depends_on_task_ids render in .im-draft-deps and resolve to #N on upstream submit", async () => {
  const tasks = [
    { id: "t1", title: "Base task", body: "## Problem\nFirst.", status: "draft", external_ref: null, depends_on_task_ids: [] },
    { id: "t2", title: "Child task", body: "## Problem\nSecond.", status: "draft", external_ref: null, depends_on_task_ids: ["t1"] },
  ];
  const env = await bootApp({ meResponse: writeMe, plannerTasks: tasks, metaOverride: { session_kind: "planner", repo: "owner/repo" } });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });

  let rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  let childDeps = findChildrenByClass(rows[1], "im-draft-deps");
  assert.equal(childDeps.length, 1, "child row renders .im-draft-deps from depends_on_task_ids");
  assert.equal(childDeps[0].textContent, "↳ Base task", "unresolved dependency shows upstream task title");

  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#im-title").value === "Child task", { what: "auto-advance after upstream submit" });
  rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  childDeps = findChildrenByClass(rows[1], "im-draft-deps");
  assert.equal(childDeps[0].textContent, "↳ #41", "submitted upstream dependency resolves to #N");
});

test("task-backed drafts: zero tasks fall back to transcript draft parsing (issue #699)", async () => {
  const transcript = { messages: [{ role: "assistant", content: [{ type: "text", text: "Title: Transcript draft\n\n## Problem\nOnly in the transcript." }] }] };
  const env = await bootApp({
    meResponse: writeMe,
    plannerTasks: [],
    transcriptResponses: [transcript],
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
  });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  await waitFor(() => env.element("#im-title").value === "Transcript draft", { what: "transcript draft pre-filled" });
  assert.equal(env.element("#im-drafts").hidden, true, "no task picker for zero tasks");
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/issues"), { what: "issues POST" });
  assert.ok(!env.calls.some((c) => c.url.endsWith("/tasks/submit")), "transcript path never hits the task submit route");
});

test("task-backed drafts: tasks route unavailable falls back to transcript parsing (issue #699)", async () => {
  const transcript = { messages: [{ role: "assistant", content: [{ type: "text", text: "Title: Legacy draft\n\n## Problem\nOlder hub without the tasks route." }] }] };
  const env = await bootApp({
    meResponse: writeMe,
    plannerTasks: "404",
    transcriptResponses: [transcript],
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
  });
  await vm.runInContext("openSubmitIssueModal('sess_1', '')", env.context);
  await waitFor(() => env.element("#issue-modal").hidden === false, { what: "issue modal open" });
  await waitFor(() => env.element("#im-title").value === "Legacy draft", { what: "transcript draft pre-filled" });
});

test("planner batch picker: up-clicking a submitted row pre-fills for review and the duplicate guard blocks resubmit", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const drafts = [
    { title: "First draft", body: "## Problem\nFirst problem." },
    { title: "Second draft", body: "## Problem\nSecond problem." },
  ];
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#im-title").value === "Second draft", { what: "auto-advance to second draft" });
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  const postsBefore = env.boardActionCalls().filter((c) => c.url === "/api/board/issues").length;

  // Up-click the submitted row: pre-fills the form but keeps the chip.
  rows[0].click();
  assert.equal(env.element("#im-title").value, "First draft", "submitted row pre-fills the form for review");
  assert.ok(rows[0].classList.contains("submitted"), "row keeps its submitted chip");
  assert.ok(rows[0].classList.contains("active"), "row becomes the active row for review");

  // Submitting the unchanged recorded title is blocked inline, no POST.
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => {
    const box = env.element("#im-error");
    return box && !box.hidden && box.textContent.includes("already submitted as #42");
  }, { what: "duplicate guard error" });
  const postsAfter = env.boardActionCalls().filter((c) => c.url === "/api/board/issues").length;
  assert.equal(postsAfter, postsBefore, "no POST dispatched for the duplicate title");
  assert.equal(env.element("#issue-modal").hidden, false, "modal stays open on the duplicate guard");
});

test("planner batch picker shows dependency subtitles resolved from draft titles to issue numbers", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const drafts = [
    { title: "Base draft", body: "## Problem\nBase problem." },
    { title: "Followup draft", body: "## Problem\nDepends on: Base draft\nFollowup problem." },
  ];
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.ok(textTree(rows[1]).includes("↳ Base draft"), "subtitle shows the target draft title before it is submitted");
  assert.ok(!textTree(rows[0]).includes("↳"), "dependency-free draft shows no subtitle");
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => textTree(rows[1]).includes("↳ #42"), { what: "dependency subtitle resolved to #42" });
  assert.ok(env.element("#im-title").value === "Followup draft", "advanced to the dependent draft");
});

test("planner batch modal closes and refreshes the board only after the last unsubmitted draft", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [] } });
  await waitFor(() => env.boardCalls() >= 1, { what: "initial board fetch" });
  const drafts = [
    { title: "One draft", body: "One problem." },
    { title: "Two draft", body: "Two problem." },
  ];
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  const before = env.boardCalls();
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#im-title").value === "Two draft", { what: "auto-advance to second draft" });
  assert.equal(env.boardCalls(), before, "no board refresh while drafts remain");
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().filter((c) => c.url === "/api/board/issues").length === 2, { what: "second issue POST" });
  await waitFor(() => env.element("#issue-modal").hidden === true, { what: "modal closed after the last draft" });
  await waitFor(() => env.boardCalls() > before, { what: "board refresh after the batch completed" });
  assert.equal(env.element("#modal-backdrop").hidden, true, "backdrop closed with the batch");
});

test("single-draft planner modal keeps close-on-success with the picker hidden", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const drafts = [{ title: "Solo draft", body: "Solo problem." }];
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  assert.equal(env.element("#im-drafts").hidden, true, "picker hidden for a single draft");
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/issues"), { what: "issues POST" });
  await waitFor(() => env.element("#issue-modal").hidden === true, { what: "modal closes on success like today" });
});

test("queued-solve warning in a batch marks the row submitted and leaves submit enabled for the remaining drafts", async () => {
  const env = await bootApp({ meResponse: writeMe, boardIssueWarning: "github api error (422)" });
  const drafts = [
    { title: "Alpha draft", body: "Alpha problem." },
    { title: "Beta draft", body: "Beta problem." },
  ];
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  env.element("#im-queue-solve").checked = true;
  env.element("#im-queue-solve")._fire("change", {});
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => {
    const box = env.element("#im-error");
    return box && !box.hidden && box.textContent.includes("NOT queued");
  }, { what: "queued-solve warning in modal" });
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.equal(env.element("#im-submit").disabled, false, "submit no longer locked by the queued-solve warning");
  assert.ok(rows[0].classList.contains("submitted"), "row marked submitted despite the label failure");
  assert.ok(textTree(rows[0]).includes("✓ #42 · queued"), "row chip shows the queued submission");
  assert.ok(rows[1].classList.contains("active"), "advanced to the remaining draft");
  // The remaining draft is not the recorded title, so it submits.
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().filter((c) => c.url === "/api/board/issues").length === 2, { what: "second issue POST through the warning" });
});

// Regression (PR #270 review): the batch captured at submit time can go stale
// while the POST is in flight. A cancelled-and-reopened modal must not be
// touched by the stale success path.
test("planner batch: cancelling and reopening the modal mid-POST shields the reopened modal from the stale success path", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const drafts = [
    { title: "Alpha draft", body: "Alpha problem." },
    { title: "Beta draft", body: "Beta problem." },
  ];
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  env.holdIssues();
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().filter((c) => c.url === "/api/board/issues").length === 1, { what: "issue POST in flight" });

  // Cancel and reopen while the POST is still pending: issueModalBatch is
  // reassigned to a fresh batch object.
  env.context.closeIssueModal(true);
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[1].title, body: drafts[1].body, sessionId: "sess_1", drafts });
  env.releaseIssues();
  await new Promise((r) => setTimeout(r, 30));

  assert.equal(env.element("#issue-modal").hidden, false, "reopened modal stays open");
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.ok(!rows[0].classList.contains("submitted"), "no stale chip lands on the reopened batch");
  assert.ok(!rows[1].classList.contains("submitted"), "no stale chip lands on the reopened batch");
  assert.equal(env.element("#im-title").value, "Alpha draft", "reopened form fields untouched by the stale success path (reopen pre-fills the first unsubmitted draft)");
  const errBox = env.element("#im-error");
  assert.ok(!errBox || errBox.hidden, "no stale error surfaced on the reopened modal");

  // The session-level record still survives: a fresh open seeds the chip.
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  const rows2 = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.ok(textTree(rows2[0]).includes("✓ #42"), "the created issue is recorded for the next open");
});

test("planner batch: clicking another picker row mid-POST keeps the stale success path from mutating the picker", async () => {
  const env = await bootApp({ meResponse: writeMe });
  const drafts = [
    { title: "Alpha draft", body: "Alpha problem." },
    { title: "Beta draft", body: "Beta problem." },
  ];
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  env.holdIssues();
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().filter((c) => c.url === "/api/board/issues").length === 1, { what: "issue POST in flight" });

  // Click another row while the POST is pending: selectDraftRow moves the
  // active index and re-fills the shared form fields.
  const rows = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  rows[1].click();
  env.releaseIssues();
  await new Promise((r) => setTimeout(r, 30));

  assert.equal(env.element("#issue-modal").hidden, false, "modal stays open");
  assert.ok(!rows[0].classList.contains("submitted"), "the chip does not land on a row the user moved to");
  assert.ok(!rows[1].classList.contains("submitted"), "no auto-advance over the row the user selected");
  assert.ok(rows[1].classList.contains("active"), "the user's mid-flight row selection is preserved");
  assert.equal(env.element("#im-title").value, "Beta draft", "form fields not overwritten by the stale success path");

  // The submission itself was recorded, so a fresh open seeds the chip and
  // the duplicate guard would block a same-title resubmit.
  env.context.showIssueModal({ repo: "owner/repo", title: drafts[0].title, body: drafts[0].body, sessionId: "sess_1", drafts });
  const rows2 = findChildrenByClass(env.element("#im-drafts"), "im-draft-row");
  assert.ok(textTree(rows2[0]).includes("✓ #42"), "the created issue is recorded for the next open");
});

test("board planner button stays static Submit as Issue; only the topbar refreshes to Issue drafts (N)", async () => {
  const env = await bootApp({
    meResponse: writeMe,
    transcriptResponses: [{ messages: [{ role: "assistant", content: markedDraftMessage }] }],
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [plannerCard] },
  });
  // The topbar is the only element that refreshes to "Issue drafts (N)".
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Issue drafts (2)"), { what: "topbar issue drafts (2) label" });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Submit as Issue"), { what: "card Submit as Issue" });
  assert.equal(findButtonByText(env.element("#board"), "Issue drafts (2)"), null, "board button stays static");
  findButtonByText(env.element("#board"), "Submit as Issue").click();
  await waitFor(() => env.element("#issue-modal").hidden === false && env.element("#im-title").value === "First draft", { what: "issue modal filled with first draft" });
  assert.equal(env.element("#im-session-id").value, "sess_1");
  const picker = env.element("#im-drafts");
  assert.equal(picker.hidden, false, "picker visible with 2 drafts");
  const rows = findChildrenByClass(picker, "im-draft-row");
  assert.equal(rows.length, 2, "one row per draft");
  assert.ok(textTree(rows[0]).includes("First draft"), "row 0 shows the draft title");
  assert.ok(textTree(rows[1]).includes("Second draft"), "row 1 shows the draft title");
  rows[1].click();
  assert.equal(env.element("#im-title").value, "Second draft", "second draft pre-fills the title");
  assert.ok(env.element("#im-body").value.includes("Second problem."), "second draft pre-fills the body");
});

test("live planner session does not call /api/flush during topbar probes or session_updated repaints, and flushes only on explicit click", async () => {
  const livePlannerMeta = {
    session_id: "sess_1",
    session_name: "plan-live",
    session_kind: "planner",
    status: "active",
    running: true,
    repo: "owner/repo",
    updated_at: "2025-01-03T00:00:00Z",
  };
  const env = await bootApp({
    meResponse: writeMe,
    transcriptResponses: [
      { messages: [{ role: "assistant", content: markedDraftMessage }] },
      { messages: [{ role: "assistant", content: markedDraftMessage }] },
    ],
    metaOverride: livePlannerMeta,
  });
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Issue drafts (2)"), { what: "topbar issue drafts (2) label" });

  // Let the issue #815 drafts-panel boot probe settle before measuring: the
  // panel runs its own passive transcript probe for zero-task sessions.
  await new Promise((r) => setTimeout(r, 80));
  const flushCalls = () => env.calls.filter((c) => c.url === "/s/sess_1/api/flush" && c.method === "POST");
  const transcriptCalls = () => env.calls.filter((c) => c.url === "/api/sessions/sess_1/transcript");
  const transcriptsAtRest = transcriptCalls().length;
  assert.ok(transcriptsAtRest >= 1, "boot probes the draft sources at least once");

  // Simulate repeated session_updated SSE events with the same updated_at:
  // neither /api/flush nor extra /transcript probes should fire.
  env.fireHubEvent({ type: "session_updated", session: { ...livePlannerMeta } });
  env.fireHubEvent({ type: "session_updated", session: { ...livePlannerMeta } });
  await new Promise((r) => setTimeout(r, 80));

  assert.equal(flushCalls().length, 0, "passive topbar probes and session_updated repaints must never call /api/flush");
  assert.equal(transcriptCalls().length, transcriptsAtRest, "same updated_at reuses cached draft count without re-fetching transcript");

  // Explicit click on the topbar button flushes once before reading the transcript.
  findButtonByText(env.element("#tb-actions"), "Issue drafts (2)").click();
  await waitFor(() => env.element("#issue-modal").hidden === false && env.element("#im-title").value === "First draft", { what: "issue modal opened from topbar" });
  assert.equal(flushCalls().length, 1, "explicit click flushes the live session once");
  assert.equal(transcriptCalls().length, transcriptsAtRest + 1, "explicit click fetches fresh transcript after flush");
});

// ── read-only issue-drafts panel (issue #815) ──

test("sessions hash carries the issue-draft deep-link param (issue #815)", () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const r = JSON.parse(vm.runInContext(`JSON.stringify({
    params: VIEW_HASH_PARAMS[VIEWS.SESSIONS],
    fmt: formatViewHash(VIEWS.SESSIONS, { draft: "t1" }),
    fmtDefault: formatViewHash(VIEWS.SESSIONS, {}),
    parsed: parseViewHash("#s/sess_1?draft=t1").params,
    parsedPlain: parseViewHash("#s/sess_1").params,
  })`, env.context));
  assert.deepEqual(r.params, ["draft"], "sessions' only hash param is the drafts deep link");
  assert.equal(r.fmt, "sessions?draft=t1", "canonical sessions hash with a staged draft");
  assert.equal(r.fmtDefault, "sessions", "the empty draft default is omitted");
  assert.equal(r.parsed.draft, "t1", "#s/<id>?draft=<task_id> parses the draft param");
  assert.deepEqual(r.parsedPlain, {}, "#s/<id> carries no params");
});

test("sessions view renders the read-only issue-drafts panel from TaskStore rows (issue #815)", async () => {
  const tasks = [
    { id: "t1", title: "Wire the chip", body: "## Problem\nFirst problem.", status: "draft",
      external_depends_on: ["Ship the store"], depends_on_task_ids: [] },
    { id: "t2", title: "Filed issue", body: "Second body.", status: "submitted",
      external_ref: { provider: "github", number: 7, url: "https://github.com/owner/repo/issues/7" },
      external_depends_on: ["Wire the chip"], depends_on_task_ids: ["t1"] },
    { id: "t3", title: "Dropped", body: "Third body.", status: "abandoned", external_ref: null },
  ];
  // Issue #835: the panel paints on the Drafts tab — boot via the ?draft=
  // deep link so the tab is active from the start.
  const env = await bootApp({ hash: "#s/sess_1?draft=t1", plannerTasks: tasks, metaOverride: { session_kind: "planner", repo: "owner/repo" } });
  const panel = env.element("#drafts-panel");
  const list = env.element("#drafts-list");
  await waitFor(() => findChildrenByClass(list, "draft-row").length === 3, { what: "three draft rows" });
  assert.equal(panel.hidden, false, "panel visible on the Drafts tab for a planner session with drafts");
  assert.equal(env.element("#session-tabs").hidden, false, "the tab bar shows for a session with drafts");
  assert.equal(env.element("#tab-drafts").textContent, "Drafts (3)", "the tab counts the drafts");
  const text = textTree(list);
  assert.ok(text.includes("Wire the chip") && text.includes("First problem."), "title + full body rendered");
  assert.ok(text.includes("draft") && text.includes("submitted") && text.includes("abandoned"), "taskchip status labels");
  assert.ok(text.includes("Depends on: Ship the store"), "external depends line rendered verbatim");
  assert.ok(text.includes("Depends on: Wire the chip"), "native dependency id resolved to the panel title");
  const abandoned = findChildrenByClass(list, "draft-row").filter((r) => (r.className || "").split(/\s+/).includes("abandoned"));
  assert.equal(abandoned.length, 1, "exactly one dimmed row");
  assert.ok(textTree(abandoned[0]).includes("Dropped"), "the abandoned draft is the dimmed row");
  const refs = findChildrenByClass(list, "draft-ref");
  assert.equal(refs.length, 1, "only the submitted draft links out");
  assert.equal(refs[0].href, "https://github.com/owner/repo/issues/7", "submitted row links to the created issue");
  assert.ok(textTree(list).includes("issue #7"), "link label carries the issue number");
  // Read-only: the panel adds no edit/submit affordance.
  assert.equal(findButtonByText(list, "Submit"), null, "no submit affordance in the panel");
  // No transcript probe: task rows are the source of truth here.
  assert.equal(env.calls.filter((c) => c.url.endsWith("/transcript")).length, 0, "task-backed panel never probes the transcript");
});

test("sessions view drafts panel hides for zero-draft sessions (issue #815)", async () => {
  const env = await bootApp({ plannerTasks: "404" });
  await waitFor(() => vm.runInContext("H.draftsReady === true", env.context), { what: "draft load to settle" });
  assert.equal(env.element("#drafts-panel").hidden, true, "panel hidden with no drafts");
  // Issue #835: the tab switcher stays hidden too — zero-draft and
  // non-planner sessions never see a tab bar.
  assert.equal(env.element("#session-tabs").hidden, true, "tab bar hidden with no drafts");
  assert.equal(env.element("#transcript").hidden, false, "the transcript is never hidden by default");
  const plain = await bootApp();
  assert.equal(plain.element("#session-tabs").hidden, true, "tab bar hidden for a non-planner session");
  assert.equal(plain.element("#transcript").hidden, false, "a non-planner session keeps the plain transcript view");
});

test("#s/<id>?draft=<task_id> deep link selects the draft; an in-app click mirrors the URL (issue #815)", async () => {
  const tasks = [
    { id: "t1", title: "First", body: "b1", status: "draft" },
    { id: "t2", title: "Second", body: "b2", status: "draft" },
  ];
  const env = await bootApp({ hash: "#s/sess_1?draft=t2", plannerTasks: tasks, metaOverride: { session_kind: "planner" } });
  const panel = env.element("#drafts-list");
  await waitFor(() => findChildrenByClass(panel, "selected").length === 1, { what: "a selected draft row" });
  assert.equal(vm.runInContext("H.draftId", env.context), "t2", "the deep-linked draft is selected");
  assert.ok(textTree(findChildrenByClass(panel, "selected")[0]).includes("Second"), "the selected row is the linked draft");
  assert.equal(vm.runInContext("H.pendingDraftId", env.context), "", "the staged deep link is consumed once resolved");
  // In-app selection mirrors the selection into the URL without pushing a
  // history entry (replaceState only).
  const pushesBefore = env.historyPushes.length;
  findChildrenByClass(panel, "draft-row")[0].click();
  assert.equal(vm.runInContext("H.draftId", env.context), "t1", "clicking a row selects it");
  assert.ok(env.historyReplaces.some((h) => h === "#s/sess_1?draft=t1"), `the URL mirrors the selection: ${JSON.stringify(env.historyReplaces)}`);
  assert.equal(env.historyPushes.length, pushesBefore, "selection churn adds no history entries");
});

test("a stale draft id degrades to the first draft with no error toast (issue #815)", async () => {
  const tasks = [{ id: "t1", title: "Only", body: "b", status: "draft" }];
  const env = await bootApp({ hash: "#s/sess_1?draft=gone", plannerTasks: tasks, metaOverride: { session_kind: "planner" } });
  await waitFor(() => findChildrenByClass(env.element("#drafts-list"), "selected").length === 1, { what: "a selected draft row" });
  assert.equal(vm.runInContext("H.draftId", env.context), "t1", "an unknown draft id falls back to the first draft");
  assert.ok(!env.calls.some((c) => c.url.includes("error")), "no error surface for a stale deep link");
});

test("hash-driven draft deep links on an already-selected session select the draft (issue #815)", async () => {
  const tasks = [
    { id: "t1", title: "First", body: "b1", status: "draft" },
    { id: "t2", title: "Second", body: "b2", status: "draft" },
  ];
  const env = await bootApp({ plannerTasks: tasks, metaOverride: { session_kind: "planner" } });
  await waitFor(() => vm.runInContext("H.draftsReady === true", env.context), { what: "drafts to load" });
  assert.equal(vm.runInContext("H.draftId", env.context), "", "no selection without a deep link");
  env.location.hash = "#s/sess_1?draft=t2";
  env.fireHashChange();
  await waitFor(() => vm.runInContext("H.draftId === 't2'", env.context), { what: "hash-driven selection" });
  assert.equal(env.element("#tb-title").textContent, env.meta.session_name, "same-session selection keeps the session");
});

test("genuine session switch repaints the drafts panel before the new session's drafts load (issue #815 review)", async () => {
  const tasks = [
    { id: "t1", title: "First", body: "b1", status: "draft" },
    { id: "t2", title: "Second", body: "b2", status: "draft" },
  ];
  const second = { session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "planner" };
  const env = await bootApp({ plannerTasks: tasks, metaOverride: { session_kind: "planner" }, secondMeta: second, sessionsList: [{ ...baseMeta }, { ...second }] });
  const list = env.element("#drafts-list");
  await waitFor(() => findChildrenByClass(list, "draft-row").length === 2, { what: "two draft rows" });
  // Switch while the new session's drafts fetch is still in flight: the panel
  // must not keep the previous session's (dead-but-clickable) rows visible.
  env.holdPlannerTasks();
  vm.runInContext("selectSession('sess_2', true)", env.context);
  assert.equal(findChildrenByClass(list, "draft-row").length, 0, "stale rows are cleared synchronously with the state");
  assert.equal(env.element("#drafts-panel").hidden, true, "panel hidden until the new session's drafts load");
  env.releasePlannerTasks();
  await waitFor(() => findChildrenByClass(list, "draft-row").length === 2, { what: "new session's rows repaint" });
});

test("a staged draft deep link is dropped when a different session is selected before its load resolves (issue #815 review)", async () => {
  const second = { session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "planner" };
  const env = await bootApp({
    secondMeta: second,
    sessionsList: [{ ...baseMeta }, { ...second }],
    plannerTasks: (gets, url) => (url.includes("sess_2")
      ? [{ id: "t2", title: "Deep", body: "b2", status: "draft" }]
      : [{ id: "t9", title: "S1 draft", body: "b1", status: "draft" }]),
  });
  await waitFor(() => vm.runInContext("H.draftsReady === true", env.context), { what: "sess_1 drafts load" });
  // Deep link to sess_2?draft=t2: the id is staged while the session's tasks
  // fetch is still in flight (held by the gate below).
  env.holdPlannerTasks();
  env.location.hash = "#s/sess_2?draft=t2";
  env.fireHashChange();
  assert.equal(vm.runInContext("H.pendingDraftId", env.context), "t2", "the deep link stages the draft id");
  // Before sess_2's load resolves the user clicks over to sess_1: the staged
  // id belongs to sess_2 and must not leak into sess_1's hash or selection.
  vm.runInContext("selectSession('sess_1', true)", env.context);
  assert.equal(env.location.hash, "s/sess_1", "the new session's hash carries no leaked draft param");
  assert.equal(vm.runInContext("H.pendingDraftId", env.context), "", "the staged id is dropped with the superseded target");
  env.releasePlannerTasks();
  await waitFor(() => vm.runInContext("H.draftsReady === true", env.context) && vm.runInContext("H.currentId", env.context) === "sess_1", { what: "sess_1 drafts reload" });
  assert.equal(vm.runInContext("H.draftId", env.context), "", "no draft is silently selected on the new session");
  assert.equal(env.location.hash, "s/sess_1", "the hash still carries no draft param");
});

// Issue #815 review: submitting a draft from the sessions view (the topbar
// "Issue drafts" modal runs board.js's submitTaskBatch, whose success path
// invalidates the task-summary cache) must repaint the read-only panel —
// otherwise the panel keeps the pre-submit status chip and no issue link
// until the session is re-selected.
test("invalidating the task-summary cache repaints the drafts panel (issue #815 review)", async () => {
  const draftTask = [{ id: "t1", title: "Wire the chip", body: "b1", status: "draft", external_ref: null }];
  const submittedTask = [{ id: "t1", title: "Wire the chip", body: "b1", status: "submitted",
    external_ref: { provider: "github", number: 42, url: "https://github.com/owner/repo/issues/42" } }];
  let submitted = false;
  const env = await bootApp({
    plannerTasks: () => (submitted ? submittedTask : draftTask),
    metaOverride: { session_kind: "planner" },
  });
  const list = env.element("#drafts-list");
  await waitFor(() => findChildrenByClass(list, "draft-row").length === 1, { what: "the draft row" });
  assert.equal(findChildrenByClass(list, "draft-ref").length, 0, "no issue link before the submit");
  const chipBefore = findChildrenByClass(list, "taskchip")[0];
  assert.equal(chipBefore.textContent, "draft", "pre-submit status chip");
  // The submit success path (board.js submitTaskBatch) invalidates the
  // planner's cached rows; the panel must re-read the just-invalidated
  // cache instead of sitting on the pre-submit snapshot.
  submitted = true;
  vm.runInContext("invalidateTaskSummaries('sess_1')", env.context);
  await waitFor(() => findChildrenByClass(list, "draft-ref").length === 1, { what: "post-submit issue link", timeoutMs: 3000 });
  const chip = findChildrenByClass(list, "taskchip")[0];
  assert.equal(chip.textContent, "submitted", "the status chip flips to submitted without a re-select");
  assert.equal(findChildrenByClass(list, "draft-ref")[0].href, "https://github.com/owner/repo/issues/42", "the submitted row links the created issue");
});

// Issue #815 review: a live planner session that creates/updates/abandons a
// draft mid-run through its own MCP tools surfaces the change only via the
// session flush's session_updated event. The read-only panel must repaint on
// the bumped updated_at — and stay deduped for repeat same-timestamp events.
test("planner draft edits mid-run repaint the panel via session_updated (issue #815 review)", async () => {
  let rows = [{ id: "t1", title: "First", body: "b1", status: "draft" }];
  // A live planner session (running + active, like the boot meta): firing
  // updates must not read as a session-death/re-select path.
  const plannerMeta = { session_id: "sess_1", session_name: "test-session", session_kind: "planner", repo: "owner/repo", running: true, status: "active" };
  const env = await bootApp({ plannerTasks: () => rows, metaOverride: { ...plannerMeta, updated_at: "ts-1" } });
  const list = env.element("#drafts-list");
  await waitFor(() => findChildrenByClass(list, "draft-row").length === 1, { what: "the pre-edit draft row" });
  // The planner creates a second draft; the hub emits session_updated with a
  // bumped updated_at — the panel must re-read and repaint without a re-select.
  rows = rows.concat([{ id: "t2", title: "Second", body: "b2", status: "draft" }]);
  env.fireHubEvent({ type: "session_updated", session: { ...plannerMeta, updated_at: "ts-2" } });
  await waitFor(() => findChildrenByClass(list, "draft-row").length === 2, { what: "panel repaint after the planner's create_draft flush" });
  // Repeat flush events with the same updated_at must not refetch the panel
  // (the updated_at key dedupes, mirroring the topbar draft-count probe).
  const tasksGets = () => env.calls.filter((c) => /^\/api\/sessions\/sess_1\/tasks$/.test(c.url.split("?")[0])).length;
  const before = tasksGets();
  env.fireHubEvent({ type: "session_updated", session: { ...plannerMeta, updated_at: "ts-2" } });
  env.fireHubEvent({ type: "session_updated", session: { ...plannerMeta, updated_at: "ts-2" } });
  await new Promise((r) => setTimeout(r, 60));
  assert.equal(tasksGets(), before, "same updated_at events reuse the panel load");
});

// Issue #815 review: a submit landing while a tasks fetch is in flight used
// to leave the panel with the in-flight (possibly pre-submit) rows painted
// and no repaint trigger — the in-flight branch of invalidateTaskSummaries
// early-returned, and the sessions view never triggers board renders (the
// only place the dirty branch self-heals). The in-flight fetch settling must
// now drop its stale rows and repaint the panel from a post-write read.
test("a submit during an in-flight tasks fetch still repaints the drafts panel (issue #815 review)", async () => {
  // Gets 1-2 serve the pre-submit rows (boot + the held fetch), gets >=3 the
  // post-submit rows: the in-flight batch resolves with the stale snapshot
  // even though the submit already landed server-side.
  const draftTask = [{ id: "t1", title: "Wire the chip", body: "b1", status: "draft", external_ref: null }];
  const submittedTask = [{ id: "t1", title: "Wire the chip", body: "b1", status: "submitted",
    external_ref: { provider: "github", number: 42, url: "https://github.com/owner/repo/issues/42" } }];
  const env = await bootApp({
    plannerTasks: (gets) => (gets <= 2 ? draftTask : submittedTask),
    metaOverride: { session_kind: "planner" },
  });
  const list = env.element("#drafts-list");
  await waitFor(() => findChildrenByClass(list, "draft-row").length === 1, { what: "the draft row" });
  // Start a tasks fetch and hold it (the panel's own load path), then land
  // the submit invalidation while it is in flight.
  env.holdPlannerTasks();
  vm.runInContext("void refreshDraftsPanel()", env.context);
  vm.runInContext("invalidateTaskSummaries('sess_1')", env.context);
  env.releasePlannerTasks();
  // The stale in-flight batch must not settle as the final paint: the
  // invalidation drops its rows and repaints from a fresh post-write read.
  await waitFor(() => findChildrenByClass(list, "draft-ref").length === 1, { what: "post-submit issue link after the in-flight batch settles", timeoutMs: 3000 });
  const chip = findChildrenByClass(list, "taskchip")[0];
  assert.equal(chip.textContent, "submitted", "the panel settles on post-submit rows, not the stale in-flight batch");
  assert.equal(findChildrenByClass(list, "draft-ref")[0].href, "https://github.com/owner/repo/issues/42", "the submitted row links the created issue");
});

// Issue #815 review (escalated): background repaints of the drafts panel — an
// SSE session_updated repaint and a submit-invalidation refresh — ran
// applyDraftSelection() with no staged deep link, which resolved '' and
// silently cleared the in-app selection (and jumped the scroll). Background
// repaints must preserve the selection while its row still exists and never
// scroll; only an explicit hash landing without ?draft= deselects.
test("a draft selection survives SSE and submit-invalidation repaints without scrolling (issue #815 review)", async () => {
  const tasks = [
    { id: "t1", title: "First", body: "b1", status: "draft" },
    { id: "t2", title: "Second", body: "b2", status: "draft" },
  ];
  // A live planner session (running + active, like the boot meta): firing
  // updates must not read as a session-death/re-select path.
  const plannerMeta = { session_id: "sess_1", session_name: "test-session", session_kind: "planner", repo: "owner/repo", running: true, status: "active" };
  const env = await bootApp({ plannerTasks: tasks, metaOverride: { ...plannerMeta, updated_at: "ts-1" } });
  const list = env.element("#drafts-list");
  await waitFor(() => findChildrenByClass(list, "draft-row").length === 2, { what: "the draft rows" });
  // Instrument renderDraftsPanel to record the scrollToSelected argument of
  // each repaint (classic-script function declarations are mutable global
  // bindings, so the panel's callers observe the wrapper).
  vm.runInContext(`
    globalThis.__draftRenders = [];
    const __origRenderDraftsPanel = renderDraftsPanel;
    renderDraftsPanel = function (scrollToSelected) {
      __draftRenders.push(scrollToSelected === true);
      return __origRenderDraftsPanel.apply(null, arguments);
    };
  `, env.context);
  // In-app selection: click the second row (the click path scrolls).
  findChildrenByClass(list, "draft-row")[1].click();
  assert.equal(vm.runInContext("H.draftId", env.context), "t2", "the clicked row is selected");
  const rendersAfterClick = vm.runInContext("__draftRenders.length", env.context);
  // A session_updated SSE repaint (bumped updated_at) re-reads the panel:
  // the selection must survive and the repaint must not scroll.
  env.fireHubEvent({ type: "session_updated", session: { ...plannerMeta, updated_at: "ts-2" } });
  await waitFor(() => vm.runInContext(`__draftRenders.length > ${rendersAfterClick}`, env.context), { what: "the SSE repaint", timeoutMs: 3000 });
  assert.equal(vm.runInContext("H.draftId", env.context), "t2", "the selection survives the SSE repaint");
  assert.equal(findChildrenByClass(list, "selected").length, 1, "the selected row keeps its accent after the SSE repaint");
  // A submit-invalidation repaint: same guarantees (the topbar modal's
  // submit path invalidates this planner's cache from this very view).
  vm.runInContext("invalidateTaskSummaries('sess_1')", env.context);
  await waitFor(() => vm.runInContext(`__draftRenders.length > ${rendersAfterClick + 1}`, env.context), { what: "the invalidation repaint", timeoutMs: 3000 });
  assert.equal(vm.runInContext("H.draftId", env.context), "t2", "the selection survives the invalidation repaint");
  const scrolls = vm.runInContext(`JSON.stringify(__draftRenders.slice(${rendersAfterClick}))`, env.context);
  assert.equal(scrolls, JSON.stringify([false, false]), `background repaints never scroll: ${scrolls}`);
  // The invalidateTaskSummaries guard: submitting another planner's drafts
  // (factory view) must not trigger a redundant panel fetch/repaint.
  const rendersBeforeOther = vm.runInContext("__draftRenders.length", env.context);
  vm.runInContext("invalidateTaskSummaries('sess_other')", env.context);
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(vm.runInContext("__draftRenders.length", env.context), rendersBeforeOther, "another session's invalidation never repaints the panel");
});

test("clearing the ?draft= hash param via hashchange deselects (issue #815 review)", async () => {
  const tasks = [
    { id: "t1", title: "First", body: "b1", status: "draft" },
    { id: "t2", title: "Second", body: "b2", status: "draft" },
  ];
  const env = await bootApp({ hash: "#s/sess_1?draft=t2", plannerTasks: tasks, metaOverride: { session_kind: "planner" } });
  const list = env.element("#drafts-list");
  await waitFor(() => findChildrenByClass(list, "selected").length === 1, { what: "the deep-linked selection" });
  assert.equal(vm.runInContext("H.draftId", env.context), "t2", "the deep-linked draft is selected");
  // Back navigation from "#s/<id>?draft=t2" to "#s/<id>": the bare hash on
  // the already-selected session explicitly deselects (no scroll).
  env.location.hash = "#s/sess_1";
  env.fireHashChange();
  assert.equal(vm.runInContext("H.draftId", env.context), "", "the bare hash deselects the draft");
  assert.equal(findChildrenByClass(list, "selected").length, 0, "no row keeps the accent after the deselect");
  assert.equal(findChildrenByClass(list, "draft-row").length, 2, "the rows themselves are untouched");
  // A later background repaint keeps the deselected state (it must not
  // resurrect a selection the hash explicitly cleared).
  env.fireHubEvent({ type: "session_updated", session: { session_id: "sess_1", session_name: "test-session", session_kind: "planner", running: true, status: "active", updated_at: "ts-2" } });
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(vm.runInContext("H.draftId", env.context), "", "the deselect survives background repaints");
  // Issue #835: the bare-hash landing also restores the Transcript tab.
  assert.equal(vm.runInContext("H.tab", env.context), "transcript", "the deselect restores the Transcript tab");
  assert.equal(env.element("#transcript").hidden, false, "the transcript is visible again after the deselect");
});

// Issue #835: the drafts panel is a Transcript | Drafts (N) tab switcher
// instead of a stack above the transcript — the deep link boots onto the
// Drafts tab, live flushes never yank the user out of it, and the tab toggle
// clears ?draft= via replaceState.
test("a ?draft= deep link boots onto the Drafts tab; live flushes cannot yank out (issue #835)", async () => {
  const tasks = [
    { id: "t1", title: "First", body: "b1", status: "draft" },
    { id: "t2", title: "Second", body: "b2", status: "draft" },
  ];
  const env = await bootApp({ hash: "#s/sess_1?draft=t2", plannerTasks: tasks, metaOverride: { session_kind: "planner" } });
  await waitFor(() => env.element("#session-tabs").hidden === false, { what: "the tab bar" });
  assert.equal(env.element("#tab-drafts").textContent, "Drafts (2)", "the tab counts the session's drafts");
  assert.ok(env.element("#tab-drafts").classList.contains("active"), "the Drafts tab is active");
  assert.equal(env.element("#transcript").hidden, true, "the transcript is hidden on the Drafts tab");
  assert.equal(env.element("#drafts-panel").hidden, false, "the drafts panel is in full view");
  const sel = findChildrenByClass(env.element("#drafts-list"), "selected");
  assert.equal(sel.length, 1, "the deep-linked row is selected");
  assert.equal(sel[0].getAttribute("data-draft-id"), "t2", "the selected row is the linked draft");
  // A live flush + auto-scroll path must not switch tabs or scroll: with
  // stick=false the ungated afterContent() would surface the #jump pill and
  // scroll the (hidden) transcript to the bottom.
  vm.runInContext("stick = false", env.context);
  vm.runInContext("afterContent()", env.context);
  vm.runInContext("setStreaming(true)", env.context);
  assert.equal(vm.runInContext("H.tab", env.context), "drafts", "the flush does not switch tabs");
  assert.equal(env.element("#jump").hidden, true, "auto-scroll/#jump is gated on the active tab");
  assert.equal(env.element("#transcript").hidden, true, "the transcript stays hidden");
  assert.equal(env.element("#drafts-panel").hidden, false, "the drafts panel stays visible");
  assert.equal(env.element("#working").hidden, true, "the working row stays hidden on the Drafts tab");
  // A session_updated SSE repaint (planner draft edit) keeps the tab, panel,
  // and selection.
  env.fireHubEvent({ type: "session_updated", session: { session_id: "sess_1", session_name: "test-session", session_kind: "planner", running: true, status: "active", updated_at: "ts-2" } });
  await new Promise((r) => setTimeout(r, 60));
  assert.equal(vm.runInContext("H.tab", env.context), "drafts", "SSE repaints never leave the Drafts tab");
  assert.equal(env.element("#drafts-panel").hidden, false, "the panel stays visible after the SSE repaint");
  assert.equal(vm.runInContext("H.draftId", env.context), "t2", "the selection survives the flush");
});

test("Transcript | Drafts tab switcher swaps surfaces and clears ?draft= (issue #835)", async () => {
  const tasks = [
    { id: "t1", title: "First", body: "b1", status: "draft" },
    { id: "t2", title: "Second", body: "b2", status: "draft" },
  ];
  const env = await bootApp({ hash: "#s/sess_1?draft=t1", plannerTasks: tasks, metaOverride: { session_kind: "planner" } });
  await waitFor(() => env.element("#session-tabs").hidden === false, { what: "the tab bar" });
  assert.equal(env.element("#transcript").hidden, true, "the deep link boots onto the Drafts tab");
  // Switch to Transcript: the transcript view returns and the URL drops
  // ?draft= via replaceState (no history entries).
  const pushesBefore = env.historyPushes.length;
  env.element("#tab-transcript").click();
  assert.equal(vm.runInContext("H.tab", env.context), "transcript", "the Transcript tab activates");
  assert.ok(env.element("#tab-transcript").classList.contains("active"), "the Transcript tab is active");
  assert.equal(env.element("#transcript").hidden, false, "the transcript is restored");
  assert.equal(env.element("#working").hidden, true, "the working row follows the streaming state");
  assert.equal(env.element("#drafts-panel").hidden, true, "the drafts panel hides on the Transcript tab");
  assert.ok(env.historyReplaces.some((h) => h === "#s/sess_1"), `clicking Transcript clears ?draft=: ${JSON.stringify(env.historyReplaces)}`);
  assert.equal(env.historyPushes.length, pushesBefore, "clearing ?draft= adds no history entries");
  assert.equal(env.location.hash, "#s/sess_1", "the hash mirror drops the draft param");
  // Switch back to Drafts: full view again with the same rows.
  env.element("#tab-drafts").click();
  assert.equal(vm.runInContext("H.tab", env.context), "drafts", "the Drafts tab re-activates");
  assert.equal(env.element("#transcript").hidden, true, "the transcript hides again");
  assert.equal(env.element("#drafts-panel").hidden, false, "the panel is in full view again");
  assert.equal(findChildrenByClass(env.element("#drafts-list"), "draft-row").length, 2, "the rows survive the toggle");
});

// Issue #841 review follow-up: content streamed into the hidden transcript
// while the Drafts tab was active must re-evaluate auto-scroll on the flip
// back to Transcript — a stick user lands at the bottom, a non-stick user
// sees the #jump pill.
test("flipping back from Drafts re-evaluates transcript auto-scroll (issue #841)", async () => {
  const tasks = [
    { id: "t1", title: "First", body: "b1", status: "draft" },
    { id: "t2", title: "Second", body: "b2", status: "draft" },
  ];
  const env = await bootApp({ hash: "#s/sess_1?draft=t1", plannerTasks: tasks, metaOverride: { session_kind: "planner" } });
  await waitFor(() => env.element("#session-tabs").hidden === false, { what: "the tab bar" });
  assert.equal(env.element("#transcript").hidden, true, "the deep link boots onto the Drafts tab");
  const scroller = env.element("#scroll");
  // Non-stick: simulate output that streamed into the hidden transcript.
  vm.runInContext("stick = false", env.context);
  scroller.scrollHeight = 2000;
  scroller.scrollTop = 0;
  vm.runInContext("afterContent()", env.context);
  assert.equal(env.element("#jump").hidden, true, "afterContent stays gated while the transcript is hidden");
  assert.equal(scroller.scrollTop, 0, "the hidden transcript is not scrolled while on Drafts");
  env.element("#tab-transcript").click();
  assert.equal(env.element("#transcript").hidden, false, "the flip restores the transcript");
  assert.equal(env.element("#jump").hidden, false, "the non-stick flip surfaces the #jump pill");
  // Stick: flip back to Drafts, stream more output, flip back — the stick
  // user lands at the bottom with no pill.
  vm.runInContext("stick = true", env.context);
  env.element("#tab-drafts").click();
  scroller.scrollTop = 0; // stale position from the streamed output
  scroller.scrollHeight = 3000;
  vm.runInContext("afterContent()", env.context);
  assert.equal(env.element("#jump").hidden, true, "no pill while the transcript is hidden");
  env.element("#tab-transcript").click();
  assert.equal(scroller.scrollTop, 3000, "the stick flip snaps back to the bottom");
  assert.equal(env.element("#jump").hidden, true, "the stick flip leaves no pill");
});

test("session switch resets to the Transcript tab unless the new hash carries ?draft= (issue #835)", async () => {
  const second = { session_id: "sess_2", session_name: "second-sess", running: false, status: "active", session_kind: "planner" };
  const tasksFor = (gets, url) => (url.includes("sess_2")
    ? [{ id: "u1", title: "S2 draft", body: "b2", status: "draft" }]
    : [{ id: "t1", title: "S1 draft", body: "b1", status: "draft" }]);
  const env = await bootApp({
    hash: "#s/sess_1?draft=t1",
    plannerTasks: tasksFor,
    metaOverride: { session_kind: "planner" },
    secondMeta: second,
    sessionsList: [{ ...baseMeta }, { ...second }],
  });
  await waitFor(() => vm.runInContext("H.tab", env.context) === "drafts" && env.element("#session-tabs").hidden === false, { what: "the deep-linked Drafts tab" });
  // A plain session switch resets to the Transcript tab…
  vm.runInContext("selectSession('sess_2', true)", env.context);
  assert.equal(vm.runInContext("H.tab", env.context), "transcript", "a session switch resets to the Transcript tab");
  assert.equal(env.element("#transcript").hidden, false, "the transcript is restored on switch");
  assert.equal(env.element("#drafts-panel").hidden, true, "the panel hides while the new session's drafts load");
  await waitFor(() => findChildrenByClass(env.element("#drafts-list"), "draft-row").length === 1, { what: "the new session's rows" });
  assert.equal(vm.runInContext("H.tab", env.context), "transcript", "loading the new session's drafts does not switch tabs");
  // …but a ?draft= deep link to another session activates the Drafts tab.
  env.location.hash = "#s/sess_1?draft=t1";
  env.fireHashChange();
  await waitFor(() => vm.runInContext("H.tab", env.context) === "drafts", { what: "the deep link re-activates the Drafts tab" });
  assert.equal(env.element("#drafts-panel").hidden, false, "the panel is in full view on the deep-linked session");
  assert.equal(env.element("#tab-drafts").textContent, "Drafts (1)", "the tab counts the new session's drafts");
});

// Issue #835 review: a drafts refresh that resolves to zero rows while the
// Drafts tab is active (e.g. a transient TaskStore 404 plus an empty/rewritten
// transcript fallback) downgrades the tab — and must flip the hidden surfaces
// back so the view never strands on a blank pane.
test("a drafts repaint resolving to zero rows restores the Transcript surfaces (issue #835 review)", async () => {
  const markerBody = { messages: [{ role: "assistant", content: markedDraftMessage }] };
  const env = await bootApp({
    hash: "#s/sess_1",
    metaOverride: { session_kind: "planner" },
    plannerTasks: "404",
    transcriptResponses: [markerBody, { messages: [] }],
  });
  await waitFor(() => env.element("#session-tabs").hidden === false, { what: "the tab bar" });
  assert.equal(env.element("#tab-drafts").textContent, "Drafts (2)", "the marker-fallback drafts load");
  env.element("#tab-drafts").click();
  assert.equal(vm.runInContext("H.tab", env.context), "drafts", "the Drafts tab is active");
  assert.equal(env.element("#transcript").hidden, true, "the transcript is hidden on the Drafts tab");
  // SSE session_updated with a bumped updated_at repaints the panel; the
  // refresh now resolves [] and the zero-drafts downgrade must run the full
  // setSessionTab surface flip, not just rewrite H.tab.
  env.fireHubEvent({ type: "session_updated", session: { session_id: "sess_1", session_name: "test-session", session_kind: "planner", running: true, status: "active", updated_at: "ts-2" } });
  await waitFor(() => env.element("#session-tabs").hidden === true, { what: "the tab bar to hide" });
  await waitFor(() => vm.runInContext("H.draftsReady", env.context) === true && (vm.runInContext("H.drafts", env.context) || []).length === 0, { what: "the empty drafts repaint" });
  assert.equal(vm.runInContext("H.tab", env.context), "transcript", "the Drafts tab downgrades to Transcript");
  assert.equal(env.element("#transcript").hidden, false, "the transcript is restored, not stranded hidden");
  assert.equal(env.element("#working").hidden, true, "the working row follows the streaming state");
  assert.equal(env.element("#jump").hidden, true, "the jump pill stays hidden");
  assert.equal(env.element("#drafts-panel").hidden, true, "the drafts panel hides with zero drafts");
});

test("board render with multiple planner cards issues zero flush/transcript probes for card sessions", async () => {
  const cardA = {
    ...plannerCard,
    repo: "owner/repo",
    sessions: [{ ...plannerCard.sessions[0], session_id: "sess_a", session_name: "plan-a" }],
  };
  const cardB = {
    ...plannerCard,
    repo: "owner/repo",
    sessions: [{ ...plannerCard.sessions[0], session_id: "sess_b", session_name: "plan-b" }],
  };
  const env = await bootApp({
    meResponse: writeMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [cardA, cardB] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Submit as Issue"), { what: "card Submit as Issue" });
  // Give any async probes a chance to fire before asserting the absence.
  await new Promise((r) => setTimeout(r, 150));
  const probes = env.calls.filter((c) =>
    (/\/api\/flush$/.test(c.url) || /\/transcript$/.test(c.url)) && (c.url.includes("sess_a") || c.url.includes("sess_b"))
  );
  assert.deepEqual(probes, [], "board render must not flush or fetch transcripts for card session probes");
});

test("closed planner card linked to an issue omits Submit as Issue", async () => {
  const closedLinkedCard = {
    ...plannerCard,
    issue_number: 42,
    issue: { number: 42, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/42" },
    sessions: [{ ...plannerCard.sessions[0], status: "closed", issue_number: 42 }],
  };
  const env = await bootApp({
    meResponse: writeMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [closedLinkedCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Solve"), { what: "card Solve button" });
  assert.equal(findButtonByText(env.element("#board"), "Submit as Issue"), null, "closed linked planner card shows no Submit as Issue");
});

test("closed planner card with no issue keeps Submit as Issue", async () => {
  const closedUnlinkedCard = {
    ...plannerCard,
    issue_number: 0,
    issue: null,
    sessions: [{ ...plannerCard.sessions[0], status: "closed" }],
  };
  const env = await bootApp({
    meResponse: writeMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [closedUnlinkedCard] },
  });
  env.element("#view-factory").click();
  await waitFor(() => findButtonByText(env.element("#board"), "Submit as Issue"), { what: "card Submit as Issue" });
  assert.ok(findButtonByText(env.element("#board"), "Submit as Issue"), "closed unlinked planner card keeps Submit as Issue");
});

test("issue modal hides the picker for single-draft sessions", async () => {
  const single = "Title: Just one\n\n## Problem\nA single draft.";
  const env = await bootApp({
    meResponse: writeMe,
    transcriptResponses: [{ messages: [{ role: "assistant", content: single }] }],
    metaOverride: { session_kind: "planner", repo: "owner/repo" },
  });
  await waitFor(() => findButtonByText(env.element("#tb-actions"), "Submit as Issue"), { what: "topbar Submit as Issue" });
  findButtonByText(env.element("#tb-actions"), "Submit as Issue").click();
  await waitFor(() => env.element("#issue-modal").hidden === false && env.element("#im-title").value === "Just one", { what: "modal filled" });
  assert.equal(env.element("#im-drafts").hidden, true, "picker hidden for a single draft");
});

// ── factory board filters + backlog rendering (issue #81) ──

const boardFilterBacklogCard = {
  repo: "zeta/repo",
  issue_number: 1,
  issue: { number: 1, title: "Verify backlog card", state: "open", closed_at: "", labels: ["needs-human", "bug"], html_url: "https://github.com/zeta/repo/issues/1" },
  pr_number: 0,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [],
  stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardFilterActiveCard = {
  repo: "beta/repo",
  issue_number: 2,
  issue: { number: 2, title: "Green PR task", state: "open", closed_at: "", labels: [], html_url: "https://github.com/beta/repo/issues/2" },
  pr_number: 3,
  pr: { number: 3, title: "green PR", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-2", body: "", changed_files: 2, additions: 10, deletions: 4, html_url: "https://github.com/beta/repo/pull/3" },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_filter_1", session_name: "worker-1", session_kind: "interactive", status: "active", updated_at: "2025-01-03T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardFilterClosedCard = {
  repo: "beta/repo",
  issue_number: 3,
  issue: { number: 3, title: "Merged release task", state: "closed", closed_at: "2025-01-02T00:00:00Z", labels: [], html_url: "https://github.com/beta/repo/issues/3" },
  pr_number: 4,
  pr: { number: 4, title: "finish release", state: "closed", merged: true, merged_at: "2025-01-02T00:00:00Z", merge_commit_sha: "abc123", base: "main", head: "bot/issue-3", body: "", changed_files: 5, additions: 100, deletions: 20, html_url: "https://github.com/beta/repo/pull/4" },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_filter_2", session_name: "review-1", session_kind: "review", status: "closed", updated_at: "2025-01-02T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 2, review_sessions: 1, fix_sessions: 0, wakeups: 0 },
};

const boardFilterCardsResponse = () => ({
  generated_at: "2025-01-03T00:00:00Z",
  github_configured: true,
  cards: [boardFilterBacklogCard, boardFilterActiveCard, boardFilterClosedCard],
});

function filterBarSelects(env) {
  return {
    state: findChildrenByClass(env.element("#board"), "board-filter-state")[0] || null,
    repo: findChildrenByClass(env.element("#board"), "board-filter-repo")[0] || null,
    sort: findChildrenByClass(env.element("#board"), "board-filter-sort")[0] || null,
    search: findChildrenByClass(env.element("#board"), "board-filter-search")[0] || null,
    clear: findChildrenByClass(env.element("#board"), "board-filter-clear")[0] || null,
  };
}

function boardCardEls(env) {
  return findChildrenByClass(env.element("#board"), "board-card");
}

function boardTitle(env) {
  const t = findChildrenByClass(env.element("#board"), "board-title")[0];
  return t ? t.textContent : "";
}

function storageBoardFilters(env) {
  const raw = env.storage.get("piworkbench.boardFilters");
  return raw == null ? null : JSON.parse(raw);
}

test("board filter bar renders state and sorted repo options with the base count", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardFilterCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 3, { what: "board cards" });

  const { state, repo, search, clear } = filterBarSelects(env);
  assert.ok(state, "state select rendered");
  assert.deepEqual(state.children.map((o) => o.value), ["all", "active", "backlog", "in-review", "needs-human", "closed", "archived"]);
  assert.ok(repo, "repo select rendered");
  assert.deepEqual(repo.children.map((o) => o.value), ["all", "beta/repo", "zeta/repo"]);
  assert.ok(search, "search input rendered");
  assert.ok(clear, "Clear button rendered");
  assert.equal(clear.hidden, true, "Clear hidden while unfiltered");
  assert.equal(boardTitle(env), "factory — 3 tasks");
});

test("state filter narrows cards and persists to localStorage", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardFilterCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 3, { what: "board cards" });
  const { state, clear } = filterBarSelects(env);

  const cases = [
    ["active", 2],
    ["backlog", 1],
    ["in-review", 1],
    ["needs-human", 1],
    ["closed", 1],
    ["all", 3],
  ];
  for (const [value, expected] of cases) {
    state.value = value;
    state._fire("change");
    await waitFor(() => boardCardEls(env).length === expected, { what: `state=${value} count` });
    const expectedTitle = value === "all" ? "factory — 3 tasks" : `factory — ${expected} of 3 tasks`;
    assert.equal(boardTitle(env), expectedTitle, `count for state ${value}`);
  }

  state.value = "backlog";
  state._fire("change");
  await waitFor(() => boardCardEls(env).length === 1, { what: "backlog count" });
  assert.equal(storageBoardFilters(env).state, "backlog");
  assert.equal(clear.hidden, false, "Clear visible while filtered");
  const repos = boardCardEls(env).map((c) => c.children[0].children.find((n) => (n.className || "") === "board-repo").textContent);
  assert.deepEqual(repos, ["zeta/repo"], "Backlog keeps only the zero-session open-issue card");
});

test("repo filter narrows cards and persists to localStorage", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardFilterCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 3, { what: "board cards" });
  const { repo, clear } = filterBarSelects(env);

  repo.value = "beta/repo";
  repo._fire("change");
  await waitFor(() => boardCardEls(env).length === 2, { what: "beta/repo cards" });
  assert.equal(boardTitle(env), "factory — 2 of 3 tasks");
  assert.equal(storageBoardFilters(env).repo, "beta/repo");
  assert.equal(clear.hidden, false);

  repo.value = "zeta/repo";
  repo._fire("change");
  await waitFor(() => boardCardEls(env).length === 1, { what: "zeta/repo cards" });
  assert.deepEqual(boardCardEls(env).map((c) => c.children[0].children[0].textContent), ["zeta/repo"]);

  repo.value = "all";
  repo._fire("change");
  await waitFor(() => boardCardEls(env).length === 3, { what: "all repo cards" });
});

test("search input filters across repo, numbers, titles and labels and persists", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardFilterCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 3, { what: "board cards" });
  const { search } = filterBarSelects(env);

  const searchAndWait = async (q, expected) => {
    search.value = q;
    search._fire("input");
    await waitFor(() => boardCardEls(env).length === expected, { what: `search "${q}" count` });
  };

  await searchAndWait("green", 1);        // PR title of the active card
  await searchAndWait("#4", 1);            // merged card's PR number
  await searchAndWait("beta/repo", 2);     // repo
  await searchAndWait("needs-human", 1);   // issue label
  await searchAndWait("Verify backlog card", 1); // issue title

  search.value = "no-such-thing";
  search._fire("input");
  await waitFor(() => boardCardEls(env).length === 0, { what: "empty count" });
  assert.ok(textTree(env.element("#board")).includes("No tasks match the active filters."), "empty-state hint shown");

  search.value = "";
  search._fire("input");
  await waitFor(() => boardCardEls(env).length === 3, { what: "all cards restored" });

  search.value = "green";
  search._fire("input");
  await waitFor(() => storageBoardFilters(env) && storageBoardFilters(env).search === "green", { what: "search persisted" });
  assert.equal(storageBoardFilters(env).state, "all");
  assert.equal(storageBoardFilters(env).repo, "all");
});

test("Clear resets all filters and restores the unfiltered count", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardFilterCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 3, { what: "board cards" });
  const { state, repo, search, clear } = filterBarSelects(env);

  state.value = "closed";
  state._fire("change");
  repo.value = "beta/repo";
  repo._fire("change");
  search.value = "finish";
  search._fire("input");
  await waitFor(() => boardCardEls(env).length === 1, { what: "filtered to closed merged PR" });
  assert.equal(boardTitle(env), "factory — 1 of 3 tasks");
  assert.equal(clear.hidden, false);

  clear.click();
  await waitFor(() => boardCardEls(env).length === 3, { what: "all cards restored" });
  assert.equal(boardTitle(env), "factory — 3 tasks");
  assert.equal(clear.hidden, true, "Clear hidden after reset");
  assert.equal(filterBarSelects(env).state.value, "all");
  assert.equal(filterBarSelects(env).repo.value, "all");
  assert.equal(filterBarSelects(env).search.value, "");
  assert.deepEqual(storageBoardFilters(env), { state: "all", repo: "all", search: "", sort: "default" });
});

test("persisted filters are restored on a fresh board render", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: boardFilterCardsResponse(),
    boardFilters: { state: "backlog", repo: "all", search: "" },
  });
  await waitFor(() => boardCardEls(env).length === 1, { what: "restored backlog card" });
  const state = filterBarSelects(env).state;
  assert.equal(state.value, "backlog", "persisted state filter restored");
  assert.equal(boardTitle(env), "factory — 1 of 3 tasks");

  // A board re-render (e.g. a board_updated hub event) keeps the filters.
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-filter-state").length === 1, { what: "re-rendered state select" });
  assert.equal(findChildrenByClass(env.element("#board"), "board-filter-state")[0].value, "backlog", "persisted state survives re-render");
  assert.equal(boardCardEls(env).length, 1);
});

// ── server-side board pagination / filtering (issue #711) ──

const pageCard = (repo, n) => ({
  repo,
  issue_number: n,
  issue: { number: n, title: `Task ${n}`, state: "open", closed_at: "", labels: [], html_url: `https://github.com/${repo}/issues/${n}` },
  pr_number: 0,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [],
  stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
});

const boardUrlCalls = (env) => env.calls.filter((c) => c.url.split("?")[0] === "/api/board");
const boardQuery = (url) => new URL(url, "http://local").searchParams;
const loadMoreButtons = (env) => findChildrenByClass(env.element("#board"), "board-load-more");

test("factory board with the active state filter requests state=open&limit=50&offset=0", async () => {
  const env = await bootApp({ storedView: "factory", boardFilters: { state: "active", repo: "all", search: "" }, boardResponse: boardFilterCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 2, { what: "active cards" });
  const call = boardUrlCalls(env).find((c) => c.url.includes("?"));
  assert.ok(call, "board fetch carried query params");
  const q = boardQuery(call.url);
  assert.equal(q.get("state"), "open", "active maps to state=open");
  assert.equal(q.get("limit"), "50");
  assert.equal(q.get("offset"), "0");
  assert.equal(q.get("repo"), null, "no repo param when the repo filter is 'all'");
});

test("factory board repo filter is sent as an encoded repo= query param", async () => {
  const env = await bootApp({ storedView: "factory", boardFilters: { state: "all", repo: "owner/x", search: "" }, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [pageCard("owner/x", 1), boardFilterClosedCard] } });
  await waitFor(() => boardCardEls(env).length === 1, { what: "repo-filtered cards" });
  const call = boardUrlCalls(env).find((c) => c.url.includes("?"));
  assert.ok(call, "board fetch carried query params");
  assert.ok(call.url.includes("repo=owner%2Fx"), `expected encoded repo param, got ${call.url}`);
  assert.equal(boardQuery(call.url).get("limit"), "50");
  assert.equal(boardQuery(call.url).get("offset"), "0");
});

test("flow view requests its selected repo and no state/limit params", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [pageCard("owner/x", 1)] } });
  vm.runInContext('flowState.repo = "owner/x";', env.context);
  await vm.runInContext("loadBoard()", env.context);
  const calls = boardUrlCalls(env);
  const call = calls[calls.length - 1];
  const q = boardQuery(call.url);
  assert.equal(q.get("repo"), "owner/x");
  assert.equal(q.get("state"), null, "flow passes no state param");
  assert.equal(q.get("limit"), null, "flow passes no limit param");
  assert.equal(q.get("offset"), null, "flow passes no offset param");
});

test("Load more appends the next server page and a filter change resets to page 1", async () => {
  const page1 = Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1));
  const page2 = Array.from({ length: 10 }, (_, i) => pageCard("alpha/repo", i + 51));
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("offset") === "0") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page1, total_cards: 60, has_more: true };
      if (q.get("offset") === "50") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page2, total_cards: 60, has_more: false };
      return null;
    },
  });
  await waitFor(() => boardCardEls(env).length === 50 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });

  loadMoreButtons(env)[0].click();
  await waitFor(() => boardCardEls(env).length === 60, { what: "appended cards" });
  let calls = boardUrlCalls(env);
  assert.equal(boardQuery(calls[calls.length - 1].url).get("offset"), "50", "Load more fetched offset=50");
  const keys = vm.runInContext("lastBoardData.cards.map((c) => cardKey(c))", env.context);
  assert.equal(new Set(keys).size, 60, "no duplicated cards after appending");
  assert.equal(loadMoreButtons(env).length, 0, "Load more hidden once the last page is loaded");

  // A state change resets pagination: page 1 (offset=0) is re-fetched and
  // replaces the accumulated two-page list.
  const callsBefore = boardUrlCalls(env).length;
  const { state } = filterBarSelects(env);
  state.value = "active";
  state._fire("change");
  await waitFor(() => boardCardEls(env).length === 50, { what: "page 1 after reset" });
  calls = boardUrlCalls(env);
  const last = calls[calls.length - 1];
  assert.equal(boardQuery(last.url).get("offset"), "0", "filter change reset to offset=0");
  assert.equal(boardQuery(last.url).get("state"), "open", "reset fetch carried the new state filter");
  assert.ok(calls.slice(callsBefore).every((c) => boardQuery(c.url).get("offset") !== "50"), "no page 2 re-fetch after the reset");
  assert.equal(loadMoreButtons(env).length, 1, "Load more reappears for the fresh single page");
});

test("header count uses total_cards while a server-side filter is active", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardFilters: { state: "active", repo: "all", search: "" },
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1)), total_cards: 120, has_more: true },
  });
  await waitFor(() => boardCardEls(env).length === 50, { what: "page cards" });
  assert.equal(boardTitle(env), "factory — 50 of 120 tasks", "total_cards drives the count, not the page length");
});

test("failed Load more fetch keeps the existing list mounted", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("offset") === "0") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("alpha/repo", 1), pageCard("alpha/repo", 2)], total_cards: 4, has_more: true };
      return { __fail: 500 };
    },
  });
  await waitFor(() => boardCardEls(env).length === 2 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });
  loadMoreButtons(env)[0].click();
  await new Promise((r) => setTimeout(r, 60)); // let the failed fetch settle
  assert.equal(boardCardEls(env).length, 2, "existing cards stay mounted after a failed page fetch");
  assert.equal(loadMoreButtons(env).length, 1, "Load more stays available for a retry");
  assert.ok(!textTree(env.element("#board")).includes("Board unavailable"), "no board error state on a failed page");
});

test("a filter change while a Load-more fetch is in flight discards the stale page", async () => {
  const page1 = Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1));
  const stalePage2 = Array.from({ length: 10 }, (_, i) => pageCard("stale/repo", i + 51));
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("offset") === "0") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page1, total_cards: 60, has_more: true };
      if (q.get("offset") === "50") return { __hold: true, generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: stalePage2, total_cards: 60, has_more: false };
      return null;
    },
  });
  await waitFor(() => boardCardEls(env).length === 50 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });

  // Click Load more (its offset=50 fetch is held), then change the state
  // filter: the reset + newer loadBoard must invalidate the in-flight page so
  // it cannot concatenate the old filter's page into the new accumulated list.
  loadMoreButtons(env)[0].click();
  await new Promise((r) => setTimeout(r, 20)); // let the offset=50 fetch arm the hold gate
  const { state } = filterBarSelects(env);
  state.value = "active";
  state._fire("change");
  await waitFor(() => boardCardEls(env).length === 50, { what: "page 1 under the new filter" });
  env.releaseBoardPage();
  await new Promise((r) => setTimeout(r, 60)); // let the stale page resolve and bail

  assert.ok(vm.runInContext("lastBoardData.cards.every((c) => c.repo === 'alpha/repo')", env.context),
    "no stale-filter cards in the accumulated list");
  assert.ok(vm.runInContext("boardPageState.nextOffset === 50 && boardPageState.pagesLoaded === 1", env.context),
    "pagination state stays page-aligned under the new filter");
  assert.equal(loadMoreButtons(env).length, 1, "Load more reflects the fresh page's has_more");
});

test("a Load-more fetch resolving after a view switch to Flow bails instead of appending into the flow view", async () => {
  // Issue #711 review (round 2): view switches never replace boardPageState,
  // so a Load-more page that resolves after the user leaves Factory passes
  // the state-identity guard. loadMoreBoardCards's entry view snapshot must
  // catch it — otherwise the factory page appends onto the flow payload in
  // lastBoardData, and flow window/sort repaints paint the factory cards
  // into the DAG while also de-aligning the accumulated page math.
  const page1 = Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1));
  const stalePage2 = Array.from({ length: 10 }, (_, i) => pageCard("stale/repo", i + 51));
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("offset") === "0") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page1, total_cards: 60, has_more: true };
      if (q.get("offset") === "50") return { __hold: true, generated_at: "2025-01-02T00:00:00Z", github_configured: true, cards: stalePage2, total_cards: 60, has_more: false };
      // Flow-branch full fetch (no limit/offset params): flow's own repo set.
      return { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [pageCard("flow/repo", 5)], total_cards: 1, has_more: false };
    },
  });
  await waitFor(() => boardCardEls(env).length === 50 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });

  // Click Load more (its offset=50 fetch is held), then switch to Flow
  // while it is in flight.
  loadMoreButtons(env)[0].click();
  await new Promise((r) => setTimeout(r, 20)); // let the offset=50 fetch arm the hold gate
  env.element("#view-menu-flow").click();
  await waitFor(() => vm.runInContext("lastBoardData.cards[0] && lastBoardData.cards[0].repo", env.context) === "flow/repo", { what: "flow view render" });

  env.releaseBoardPage();
  await new Promise((r) => setTimeout(r, 60)); // let the stale Load-more page resolve and bail

  assert.equal(vm.runInContext("lastBoardData.cards.length", env.context), 1, "flow payload not contaminated by the stale factory page");
  assert.equal(vm.runInContext("lastBoardData.cards[0].repo", env.context), "flow/repo", "flow view keeps its own payload");
  assert.equal(vm.runInContext("currentView() === VIEWS.FLOW", env.context), true, "still on the flow view");
  assert.ok(vm.runInContext("boardPageState.nextOffset === 50 && boardPageState.pagesLoaded === 1", env.context),
    "pagination state not mutated on behalf of the flow view");
});

test("a Factory→Flow→Factory round trip with a held Load-more fetch keeps the factory reload authoritative", async () => {
  // Issue #711 review (round 3): view switches never replace boardPageState
  // and the flow fetch never touches it, so a Load-more page held across a
  // Factory→Flow→Factory round trip satisfies both the state-identity and
  // view snapshots (same state object, same view) and appends onto the flow
  // payload — replacing boardPageState before the factory reload applies,
  // which then bails on its own staleness check and leaves a mixed
  // flow+factory board mounted. The shared snapshot must include the fetch
  // token, which view transitions bump via invalidateBoardFetches().
  const page1 = Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1));
  const stalePage2 = Array.from({ length: 10 }, (_, i) => pageCard("stale/repo", i + 51));
  let factoryLoads = 0;
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("offset") === "0") {
        factoryLoads++;
        const payload = { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page1, total_cards: 60, has_more: true };
        // The reload after returning to Factory is held too, so the stale
        // Load-more page resolves while the reload is still in flight — the
        // exact interleaving the reviewer reported.
        return factoryLoads > 1 ? { __hold: true, ...payload } : payload;
      }
      if (q.get("offset") === "50") return { __hold: true, generated_at: "2025-01-02T00:00:00Z", github_configured: true, cards: stalePage2, total_cards: 60, has_more: false };
      // Flow-branch full fetch (no limit/offset params): flow's own repo set.
      return { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [pageCard("flow/repo", 5)], total_cards: 1, has_more: false };
    },
  });
  await waitFor(() => boardCardEls(env).length === 50 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });

  // Hold the Load-more page, visit Flow, then back to Factory (whose reload
  // fetch arms the same hold gate); one release lets both held fetches
  // settle, with the stale Load-more page resolving first.
  loadMoreButtons(env)[0].click();
  await new Promise((r) => setTimeout(r, 20)); // arm the offset=50 hold gate
  env.element("#view-menu-flow").click();
  await waitFor(() => vm.runInContext("lastBoardData.cards[0] && lastBoardData.cards[0].repo", env.context) === "flow/repo", { what: "flow view render" });
  env.element("#view-menu-factory").click();
  await new Promise((r) => setTimeout(r, 20)); // let the held factory reload arm the gate
  env.releaseBoardPage();
  await new Promise((r) => setTimeout(r, 80)); // let both held fetches settle

  assert.equal(vm.runInContext("currentView()", env.context), "factory", "round trip lands back on factory");
  assert.ok(vm.runInContext("lastBoardData.cards.every((c) => c.repo === 'alpha/repo')", env.context),
    "no stale/flow cards survive the round trip");
  assert.equal(boardCardEls(env).length, 50, "the factory reload applied, not a mixed board");
  assert.ok(vm.runInContext("boardPageState.nextOffset === 50 && boardPageState.pagesLoaded === 1", env.context),
    "pagination state matches the fresh factory reload");
  assert.equal(loadMoreButtons(env).length, 1, "Load more reflects the reloaded page's has_more");
});

test("a failed multi-page refetch keeps the mounted board instead of the error state", async () => {
  const page1 = Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1));
  const page2 = Array.from({ length: 10 }, (_, i) => pageCard("alpha/repo", i + 51));
  let failPage2 = false;
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("offset") === "0") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page1, total_cards: 60, has_more: true };
      if (q.get("offset") === "50") return failPage2 ? { __fail: 500 } : { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page2, total_cards: 60, has_more: false };
      return null;
    },
  });
  await waitFor(() => boardCardEls(env).length === 50 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });
  loadMoreButtons(env)[0].click();
  await waitFor(() => boardCardEls(env).length === 60, { what: "appended page" });

  // The next SSE-driven refetch now re-fetches both pages; page 2 fails.
  // The accumulated board must stay mounted (fail-open), not collapse into
  // "Board unavailable".
  failPage2 = true;
  const calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "SSE-triggered multi-page refetch" });
  await new Promise((r) => setTimeout(r, 80)); // let the failing refetch settle
  assert.equal(boardCardEls(env).length, 60, "accumulated pages stay mounted after a refetch page fails");
  assert.ok(!textTree(env.element("#board")).includes("Board unavailable"), "no error state on a failed refetch page");
});

test("a mounted Flow view stays mounted when a board_updated refetch fails (loadBoard catch fail-open)", async () => {
  // Issue #716 review: loadBoard's catch block must fail-open for Flow too,
  // but gated on the Flow view actually being mounted (flowCanvasEl +
  // lastBoardData) — a transient SSE refetch failure must not wipe the
  // mounted DAG into the error state, and the shared lastBoardData must not
  // swallow a failed initial Flow load either (see the next test).
  let failFlow = false;
  const env = await bootApp({
    storedView: "flow",
    boardPageResolver: (url) => {
      // Flow fetches /api/board with no limit/offset params (repo=all).
      if (!url.includes("offset=")) return failFlow ? { __fail: 500 } : flowBoardFixture();
      return null;
    },
  });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });

  // The next SSE-driven refetch fails; the mounted flow must stay mounted.
  failFlow = true;
  const calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "SSE-triggered flow refetch" });
  await new Promise((r) => setTimeout(r, 80)); // let the failing refetch settle

  assert.equal(flowNodeEls(env).length >= 1, true, "flow DAG stays mounted after a failed refetch");
  assert.equal(findChildrenByClass(env.element("#flow-view"), "board-error").length, 0, "no error state on a failed flow refetch");
  assert.ok(!textTree(env.element("#flow-view")).includes("Board unavailable"), "no Board unavailable on a failed refetch");
});

test("switching Factory→Flow with a failing initial Flow fetch still renders the Flow error, not a blank pane", async () => {
  // Issue #716 review: Factory and Flow share lastBoardData, so a raw
  // `if (lastBoardData) return;` fail-open would silently swallow the
  // failed initial Flow load after a Factory visit (Flow has never mounted,
  // flowCanvasEl is null) and leave #flow-view permanently blank. The gate
  // must check the target view's mounted DOM, not the shared payload.
  const page1 = Array.from({ length: 3 }, (_, i) => pageCard("alpha/repo", i + 1));
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      if (url.includes("offset=")) return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page1, total_cards: 3, has_more: false };
      return { __fail: 500 }; // Flow's full-history fetch fails.
    },
  });
  await waitFor(() => boardCardEls(env).length === 3, { what: "factory cards (populates shared lastBoardData)" });

  env.element("#view-menu-flow").click();
  await new Promise((r) => setTimeout(r, 80)); // let the failing Flow load settle

  assert.equal(vm.runInContext("currentView()", env.context), "flow", "switched to the flow view");
  assert.ok(vm.runInContext("lastBoardData && lastBoardData.cards.length > 0", env.context),
    "shared lastBoardData is truthy from the factory visit (the trap the raw check would fall into)");
  assert.equal(findChildrenByClass(env.element("#flow-view"), "board-error").length, 1,
    "the failed initial Flow load renders the error state instead of a blank pane");
  assert.ok(textTree(env.element("#flow-view")).includes("Board unavailable"), "error text is present");
  assert.ok(findChildrenByClass(env.element("#flow-view"), "board-filter-repo").length === 1,
    "flow chrome mounts on the error path too");
});

test("flow repo switch failure reverts select/flowState with an error toast and keeps the mounted DAG", async () => {
  // Issue #716 review: a user-initiated repo switch whose fetch fails open
  // must not leave the select/localStorage on the new repo while the canvas
  // still shows the old repo's DAG — revert the select + flowState and toast.
  const env = await bootApp({
    storedView: "flow",
    boardPageResolver: (url) => {
      // Flow fetches /api/board with repo= only when a repo is selected.
      if (boardQuery(url).get("repo") === "beta/repo") return { __fail: 500 };
      return flowBoardFixture();
    },
  });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  const sel = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];

  sel.value = "beta/repo";
  sel.onchange();
  await waitFor(() => findChildrenByClass(env.element("#toast-stack"), "toast").length >= 1, { what: "error toast" });

  assert.equal(vm.runInContext("flowState.repo", env.context), "all", "flowState reverts to the mounted repo");
  assert.equal(sel.value, "all", "repo select reverts to the mounted repo");
  assert.equal(JSON.parse(env.storage.get("piworkbench.flowState")).repo, "all", "reverted selection persists");
  assert.ok(textTree(env.element("#toast-stack")).includes("beta/repo"), "toast names the failed repo");
  assert.ok(flowNodeEls(env).length >= 1, "the mounted DAG stays mounted");
  assert.ok(!textTree(env.element("#flow-view")).includes("Board unavailable"), "no error state wipes the DAG");
});

test("a superseded flow repo switch neither reverts nor toasts", async () => {
  // A→B→C in one tick: B's fetch fails only after C superseded it, so the
  // stale guard in loadBoard must drop B silently; only C's (current) switch
  // toasts — and reverts back to its own previous repo (B).
  const env = await bootApp({
    storedView: "flow",
    boardPageResolver: (url) => {
      const repo = boardQuery(url).get("repo");
      if (repo === "beta/repo" || repo === "alpha/repo") return { __fail: 500 };
      return flowBoardFixture();
    },
  });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  const sel = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];

  sel.value = "beta/repo";
  sel.onchange();
  sel.value = "alpha/repo";
  sel.onchange();
  await new Promise((r) => setTimeout(r, 80)); // let both failing fetches settle

  assert.equal(vm.runInContext("flowState.repo", env.context), "beta/repo",
    "only the current switch reverts — back to its own previous repo (B), not A");
  assert.equal(sel.value, "beta/repo");
  const toasts = findChildrenByClass(env.element("#toast-stack"), "toast");
  assert.equal(toasts.length, 1, "exactly one revert toast (from the current switch, not the superseded one)");
  assert.ok(textTree(env.element("#toast-stack")).includes("alpha/repo"), "the toast belongs to the current switch");
});

test("factory repo/state filter switch failure reverts selects, persisted filters and toasts", async () => {
  // Factory parity for the Flow repo-switch revert: a failed server-filter
  // switch must roll boardFilters/selects back to the mounted payload and
  // surface an error toast instead of diverging silently.
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("repo") === "beta/repo" || q.get("state") === "open") return { __fail: 500 };
      return boardFilterCardsResponse();
    },
  });
  await waitFor(() => boardCardEls(env).length === 3, { what: "board cards" });
  const { state, repo } = filterBarSelects(env);

  // Repo switch fails open → revert.
  repo.value = "beta/repo";
  repo._fire("change");
  await waitFor(() => findChildrenByClass(env.element("#toast-stack"), "toast").length >= 1, { what: "repo-switch error toast" });
  assert.equal(repo.value, "all", "repo select reverts after a failed switch");
  assert.equal(storageBoardFilters(env).repo, "all", "reverted repo persists");
  assert.equal(boardCardEls(env).length, 3, "the mounted cards stay mounted");
  assert.ok(!textTree(env.element("#board")).includes("Board unavailable"), "no error state wipes the board");

  // State switch fails open → revert too.
  state.value = "active";
  state._fire("change");
  await waitFor(() => findChildrenByClass(env.element("#toast-stack"), "toast").length >= 2, { what: "state-switch error toast" });
  assert.equal(state.value, "all", "state select reverts after a failed switch");
  assert.equal(storageBoardFilters(env).state, "all", "reverted state persists");
  assert.equal(boardCardEls(env).length, 3, "the mounted cards stay mounted after the state revert");
  assert.ok(textTree(env.element("#toast-stack")).includes("reverted"), "revert toasts are surfaced");
});

test("a failed factory filter switch keeps the accumulated pagination state (Load more + SSE refetch stay aligned)", async () => {
  // Issue #716 review: the fail-open revert must restore the PRE-switch
  // pagination state, not reset to page 1 — lastBoardData still holds all
  // accumulated pages. A reset would hide Load more (hasMore=false) and
  // make the next SSE refetch fetch only pagesLoaded=1, shrinking the
  // mounted board from two pages back to one.
  const page1 = Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1));
  const page2 = Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 51));
  const page3 = Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 101));
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("repo") === "beta/repo") return { __fail: 500 };
      if (q.get("offset") === "0") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page1, total_cards: 150, has_more: true };
      if (q.get("offset") === "50") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page2, total_cards: 150, has_more: true };
      if (q.get("offset") === "100") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page3, total_cards: 150, has_more: false };
      return null;
    },
  });
  await waitFor(() => boardCardEls(env).length === 50 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });
  loadMoreButtons(env)[0].click();
  await waitFor(() => boardCardEls(env).length === 100, { what: "second page appended" });
  const { repo } = filterBarSelects(env);

  // Repo switch fails open → revert with a toast; the mounted 100-card
  // board stays, and the restored pagination keeps Load more rendered.
  repo.value = "beta/repo";
  repo._fire("change");
  await waitFor(() => findChildrenByClass(env.element("#toast-stack"), "toast").length >= 1, { what: "repo-switch error toast" });
  assert.equal(repo.value, "all", "repo select reverts after the failed switch");
  assert.equal(storageBoardFilters(env).repo, "all", "reverted repo persists");
  assert.equal(boardCardEls(env).length, 100, "both accumulated pages stay mounted");
  assert.equal(loadMoreButtons(env).length, 1, "Load more remains rendered (hasMore restored)");

  // The SSE-driven refetch must re-fetch BOTH accumulated pages
  // (offset=0 and offset=50), not shrink the board back to page 1.
  const page2Fetches = () => boardUrlCalls(env).filter((c) => boardQuery(c.url).get("offset") === "50").length;
  const before = page2Fetches();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => page2Fetches() > before, { what: "SSE refetch of page 2" });
  await new Promise((r) => setTimeout(r, 80)); // let the refetch settle
  assert.equal(boardCardEls(env).length, 100, "refetch keeps both pages — no shrink to 50");
  assert.equal(loadMoreButtons(env).length, 1, "Load more still rendered after the refetch");

  // Load more still works from the restored pagination: offset=100.
  const page3Fetches = () => boardUrlCalls(env).filter((c) => boardQuery(c.url).get("offset") === "100").length;
  const beforePage3 = page3Fetches();
  loadMoreButtons(env)[0].click();
  await waitFor(() => page3Fetches() > beforePage3, { what: "Load more offset=100 request" });
  await waitFor(() => boardCardEls(env).length === 150, { what: "third page appended" });
  assert.equal(loadMoreButtons(env).length, 0, "hasMore false after the final page");
});

test("client-only search with 0 matches on a partial page shows the partial-page hint + qualified header", async () => {
  // Issue #716 review: client-only filters (search/buckets) only scan loaded
  // pages, so with has_more a definitive "No tasks match..." + "0 of 50"
  // would be dishonest. Annotate the copy and qualify the header — without
  // auto-fetching pages.
  const page1 = Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1));
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("offset") === "0") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: page1, total_cards: 60, has_more: true };
      return null;
    },
  });
  await waitFor(() => boardCardEls(env).length === 50 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });
  const { search } = filterBarSelects(env);
  const callsBefore = env.boardCalls();

  search.value = "no-such-thing";
  search._fire("input");
  await waitFor(() => boardCardEls(env).length === 0, { what: "no matches on the loaded page" });

  const text = textTree(env.element("#board"));
  assert.ok(text.includes("No tasks match the active filters."), "keeps the base empty-state copy");
  assert.ok(text.includes("Only loaded pages were checked — click Load more for remaining cards."),
    "partial-page hint appended when has_more");
  assert.equal(loadMoreButtons(env).length, 1, "Load more stays available for the remaining pages");
  assert.equal(boardTitle(env), "factory — 0 of 50 loaded (60 total)", "header qualifies the loaded-page denominator");
  assert.equal(env.boardCalls(), callsBefore, "no auto-fetching of pages for client-only filters");
});

test("Load more re-renders the chrome: appended repos join the select, standalone toggle appears", async () => {
  const standaloneCard = { repo: "beta/repo", issue_number: 0, issue: null, pr_number: 0, pr: null, checks: [], main_build: null, policy: null, sessions: [{ session_id: "solo1", session_name: "solo", session_kind: "interactive", status: "active", started_at: "2025-01-01T00:00:00Z", updated_at: "", ended_at: "" }], stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 } };
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("offset") === "0") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("alpha/repo", 1), pageCard("alpha/repo", 2)], total_cards: 4, has_more: true };
      if (q.get("offset") === "2") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("beta/repo", 3), standaloneCard], total_cards: 4, has_more: false };
      return null;
    },
  });
  await waitFor(() => boardCardEls(env).length === 2 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });
  const toggle = () => findChildrenByClass(env.element("#board"), "board-toggle")[0];
  assert.equal(toggle().hidden, true, "standalone toggle hidden with no standalone cards");

  loadMoreButtons(env)[0].click();
  await waitFor(() => boardCardEls(env).length === 3, { what: "appended page cards" });
  const repoOpts = filterBarSelects(env).repo.children.map((o) => o.value);
  assert.ok(repoOpts.includes("beta/repo"), `appended-page repo joins the select (got ${repoOpts.join(",")})`);
  assert.equal(toggle().hidden, false, "standalone toggle appears for first standalone cards in the appended page");
});

test("repo select keeps the union of repos while a server-side repo filter is active", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("alpha/repo", 1), pageCard("beta/repo", 2)] },
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("repo") === "beta/repo") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("beta/repo", 2)] };
      return null;
    },
  });
  await waitFor(() => boardCardEls(env).length === 2, { what: "both repos" });
  const { repo } = filterBarSelects(env);

  // Switch to repo=beta/repo (server-side): the payload now only carries
  // beta, but the select must still offer alpha/repo for direct switching.
  repo.value = "beta/repo";
  repo._fire("change");
  await waitFor(() => boardCardEls(env).length === 1, { what: "beta-only payload" });
  const repoOpts = filterBarSelects(env).repo.children.map((o) => o.value);
  assert.ok(repoOpts.includes("alpha/repo"), `alpha/repo kept in the select (got ${repoOpts.join(",")})`);
  assert.ok(repoOpts.includes("beta/repo"), "selected repo present");
});

test("flow repo select keeps the union of repos while a server-side repo filter is active", async () => {
  const env = await bootApp({
    storedView: "flow",
    boardResponse: { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("alpha/repo", 1), pageCard("beta/repo", 2)] },
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("repo") === "beta/repo") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("beta/repo", 2)] };
      return null;
    },
  });
  await waitFor(() => env.boardCalls() >= 1, { what: "initial flow fetch" });
  await new Promise((r) => setTimeout(r, 60)); // let the initial render mount the chrome

  vm.runInContext('flowState.repo = "beta/repo"; void loadBoard();', env.context);
  await waitFor(() => {
    const calls = boardUrlCalls(env);
    return calls.length >= 2 && boardQuery(calls[calls.length - 1].url).get("repo") === "beta/repo";
  }, { what: "repo=beta/repo refetch" });
  await new Promise((r) => setTimeout(r, 60)); // let the beta-only render settle

  const repoOpts = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0].children.map((o) => o.value);
  assert.ok(repoOpts.includes("alpha/repo"), `alpha/repo kept in the flow select (got ${repoOpts.join(",")})`);
  assert.ok(repoOpts.includes("beta/repo"), "selected repo present");
});

test("the default unfiltered view reports total_cards when the first page is truncated", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1)), total_cards: 120, has_more: true },
  });
  await waitFor(() => boardCardEls(env).length === 50, { what: "page cards" });
  assert.equal(boardTitle(env), "factory — 50 of 120 tasks", "paginated default view acknowledges the server total");
});

test("appended pages are deduplicated by cardKey when the order mutates between fetches", async () => {
  // Page 2 overlaps page 1 (issues 41..50 again): the sort order mutated
  // between the sequential fetches, so the merge must keep first occurrences.
  const env = await bootApp({
    storedView: "factory",
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("offset") === "0") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: Array.from({ length: 50 }, (_, i) => pageCard("alpha/repo", i + 1)), total_cards: 60, has_more: true };
      if (q.get("offset") === "50") return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: Array.from({ length: 20 }, (_, i) => pageCard("alpha/repo", i + 41)), total_cards: 60, has_more: false };
      return null;
    },
  });
  await waitFor(() => boardCardEls(env).length === 50 && loadMoreButtons(env).length === 1, { what: "first page + Load more" });
  loadMoreButtons(env)[0].click();
  await waitFor(() => boardCardEls(env).length === 60, { what: "deduplicated append" });
  const keys = vm.runInContext("lastBoardData.cards.map((c) => cardKey(c))", env.context);
  assert.equal(keys.length, 60, "overlapping cards deduplicated (no duplicates)");
  assert.equal(new Set(keys).size, 60, "every cardKey unique after the merge");
  assert.equal(loadMoreButtons(env).length, 0, "Load more hidden once has_more is false");
});

test("an SSE refetch released after a filter reset bails instead of overwriting the filtered view", async () => {
  // Issue #711 review repro (1): the held page-1 refetch started BEFORE a
  // repo filter change. resetBoardPagination restores pagesLoaded=1, so a
  // numeric pagesLoaded check cannot see the reset — the entry identity
  // snapshot can. Releasing the pre-reset page must not paint its
  // unfiltered content over the filtered view.
  let holdArmed = false;
  let holdConsumed = false;
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("alpha/repo", 1), pageCard("beta/repo", 2)] },
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("repo") === "beta/repo") return { generated_at: "2025-01-02T00:00:00Z", github_configured: true, cards: [pageCard("beta/repo", 2)], total_cards: 1, has_more: false };
      if (holdArmed && !holdConsumed) {
        holdConsumed = true;
        return { __hold: true, generated_at: "2025-01-02T00:00:00Z", github_configured: true, cards: [pageCard("stale/repo", 9)], total_cards: 1, has_more: false };
      }
      return null;
    },
  });
  await waitFor(() => boardCardEls(env).length === 2, { what: "boot page" });

  holdArmed = true;
  const before = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { what: "debounced SSE refetch" });
  await new Promise((r) => setTimeout(r, 20)); // let the refetch arm the hold gate

  const { repo } = filterBarSelects(env);
  repo.value = "beta/repo";
  repo._fire("change");
  await waitFor(() => vm.runInContext("lastBoardData.cards[0] && lastBoardData.cards[0].repo", env.context) === "beta/repo", { what: "filtered render" });

  env.releaseBoardPage();
  await new Promise((r) => setTimeout(r, 60)); // let the stale pre-reset page resolve and bail

  assert.equal(vm.runInContext("lastBoardData.cards.length", env.context), 1, "filtered payload not overwritten by the stale refetch");
  assert.equal(vm.runInContext("lastBoardData.cards[0].repo", env.context), "beta/repo", "board stays on the filtered repo");
  assert.equal(boardCardEls(env).length, 1, "no stale cards mounted");
  assert.equal(filterBarSelects(env).repo.value, "beta/repo", "repo select still reflects the filter");
});

test("a factory refetch resolving after a view switch to Flow bails instead of rendering into flow", async () => {
  // Issue #711 review repro (2): a factory-branch page (limit=50) started
  // in the factory view; the user switches to Flow while it is in flight.
  // The entry view snapshot must make it bail instead of painting the
  // factory page over the flow view.
  let holdArmed = false;
  let holdConsumed = false;
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("boot/repo", 1)] },
    boardPageResolver: (url) => {
      const q = boardQuery(url);
      if (q.get("limit")) {
        // Factory-branch page fetches carry limit/offset.
        if (holdArmed && !holdConsumed) {
          holdConsumed = true;
          return { __hold: true, generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [pageCard("factory/repo", 7)], total_cards: 1, has_more: false };
        }
        return null;
      }
      // Flow-branch full fetch (no limit): flow's own repo set.
      return { generated_at: "2025-01-02T00:00:00Z", github_configured: true, cards: [pageCard("flow/repo", 5)], total_cards: 1, has_more: false };
    },
  });
  await waitFor(() => boardCardEls(env).length === 1, { what: "factory boot page" });

  holdArmed = true;
  const before = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > before, { what: "debounced SSE refetch" });
  await new Promise((r) => setTimeout(r, 20)); // let the refetch arm the hold gate

  env.element("#view-menu-flow").click();
  await waitFor(() => vm.runInContext("lastBoardData.cards[0] && lastBoardData.cards[0].repo", env.context) === "flow/repo", { what: "flow view render" });

  env.releaseBoardPage();
  await new Promise((r) => setTimeout(r, 60)); // let the factory-branch page resolve and bail

  assert.equal(vm.runInContext("lastBoardData.cards[0].repo", env.context), "flow/repo", "flow payload not overwritten by the stale factory page");
  assert.equal(vm.runInContext("currentView() === VIEWS.FLOW", env.context), true, "still on the flow view");
  assert.equal(env.element("#flow-view").hidden, false, "flow panel stays mounted");
});

test("a superseded flow repo fetch bails even when the repo filter returns to its original value (A→B→A)", async () => {
  // Issue #711 review: the flow branch never touches boardPageState, so a
  // held repo=B fetch resolving after a switch back to repo=A (which
  // fetched and rendered without it) would apply out of order. The
  // monotonic fetch token detects the supersession.
  let holdConsumed = false;
  const env = await bootApp({
    storedView: "flow",
    boardPageResolver: (url) => {
      const repo = boardQuery(url).get("repo");
      if (repo === "beta/repo" && !holdConsumed) {
        holdConsumed = true;
        return { __hold: true, generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [pageCard("beta/repo", 2)], total_cards: 1, has_more: false };
      }
      if (repo === "alpha/repo") return { generated_at: "2025-01-04T00:00:00Z", github_configured: true, cards: [pageCard("alpha/repo", 1)], total_cards: 1, has_more: false };
      return { generated_at: "2025-01-01T00:00:00Z", github_configured: true, cards: [pageCard("alpha/repo", 1), pageCard("beta/repo", 2)], total_cards: 2, has_more: false };
    },
  });
  await waitFor(() => vm.runInContext("lastBoardData.cards.length", env.context) === 2, { what: "both repos on boot" });

  // A→B→A: hold the repo=B fetch, then switch back to repo=A, which
  // fetches and renders its alpha-only page while the B fetch is still
  // held in flight.
  vm.runInContext('flowState.repo = "beta/repo"; void loadBoard();', env.context);
  await new Promise((r) => setTimeout(r, 20)); // let the B fetch arm the hold gate
  vm.runInContext('flowState.repo = "alpha/repo"; void loadBoard();', env.context);
  await waitFor(() => vm.runInContext("lastBoardData.cards.length", env.context) === 1, { what: "alpha-only render" });

  env.releaseBoardPage();
  await new Promise((r) => setTimeout(r, 60)); // let the superseded B fetch resolve and bail

  assert.equal(vm.runInContext("lastBoardData.cards.length", env.context), 1, "superseded flow fetch did not apply");
  assert.equal(vm.runInContext("lastBoardData.cards[0].repo", env.context), "alpha/repo", "flow stays on the newest repo filter");
});

// ── top-level board repos list (issue #750) ──
// The hub reports the authoritative full repo list as data.repos (computed
// before the repo=/state=/pagination narrowing). The Factory and Flow repo
// dropdowns render from it directly, so a filtered/paginated page cannot
// collapse the option list; the card-derived + union fallback only serves
// older hubs without the key.

test("cold load with a saved single-repo filter renders every hub-reported repo option", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardFilters: { state: "all", repo: "alpha/repo", search: "" },
    boardResponse: {
      generated_at: "2025-01-03T00:00:00Z", github_configured: true,
      cards: [pageCard("alpha/repo", 1)],
      repos: ["alpha/repo", "beta/repo", "gamma/repo"],
      total_cards: 1, has_more: false,
    },
  });
  await waitFor(() => boardCardEls(env).length === 1, { what: "single repo-filtered card" });
  const repo = filterBarSelects(env).repo;
  assert.deepEqual(repo.children.map((o) => o.value), ["all", "alpha/repo", "beta/repo", "gamma/repo"],
    "cold single-repo load lists every data.repos option, not just the payload's repo");
  assert.equal(repo.value, "alpha/repo", "saved repo filter stays selected");
  assert.ok(!repo.children.some((o) => o.disabled), "no '(missing)' option while data.repos carries the repo");
});

test("switching to Open & Active keeps all hub-reported repos with the saved filter selected", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardFilters: { state: "all", repo: "alpha/repo", search: "" },
    boardPageResolver: () => ({
      generated_at: "2025-01-03T00:00:00Z", github_configured: true,
      cards: [pageCard("alpha/repo", 1)],
      repos: ["alpha/repo", "beta/repo"],
      total_cards: 1, has_more: false,
    }),
  });
  await waitFor(() => boardCardEls(env).length === 1, { what: "initial filtered page" });
  const { state } = filterBarSelects(env);
  assert.deepEqual(filterBarSelects(env).repo.children.map((o) => o.value), ["all", "alpha/repo", "beta/repo"]);

  // The state switch refetches server-side with state=open; the response is
  // still a one-repo page, but data.repos keeps the option list complete.
  state.value = "active";
  state._fire("change");
  await waitFor(() => {
    const calls = boardUrlCalls(env);
    const last = calls[calls.length - 1];
    return last && boardQuery(last.url).get("state") === "open" && boardQuery(last.url).get("repo") === "alpha/repo";
  }, { what: "state=open refetch with the saved repo filter" });
  await new Promise((r) => setTimeout(r, 80)); // let the repaint settle
  const repo = filterBarSelects(env).repo;
  assert.deepEqual(repo.children.map((o) => o.value), ["all", "alpha/repo", "beta/repo"],
    "option list stays complete across the state switch");
  assert.equal(repo.value, "alpha/repo", "saved repo still selected after the state switch");
  assert.equal(storageBoardFilters(env).repo, "alpha/repo", "repo filter not reset by the state switch");
});

test("flow repo-filtered payload keeps the full hub-reported repo options", async () => {
  const env = await bootApp({
    storedView: "flow",
    boardPageResolver: (url) => {
      const repo = boardQuery(url).get("repo");
      if (repo) return { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [pageCard(repo, 1)], repos: ["alpha/repo", "beta/repo"], total_cards: 1, has_more: false };
      return { generated_at: "2025-01-02T00:00:00Z", github_configured: true, cards: [pageCard("alpha/repo", 1), pageCard("beta/repo", 2)], repos: ["alpha/repo", "beta/repo"], total_cards: 2, has_more: false };
    },
  });
  await waitFor(() => vm.runInContext("lastBoardData.cards.length", env.context) === 2, { what: "full flow payload on boot" });
  const flowRepoSel = () => findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];

  // Select alpha/repo: the refetch is server-side repo-filtered (one card
  // back), but data.repos keeps the full option list and must not trip the
  // repo-drop guard.
  vm.runInContext('flowState.repo = "alpha/repo"; void loadBoard();', env.context);
  await waitFor(() => {
    const calls = boardUrlCalls(env);
    const last = calls[calls.length - 1];
    return last && boardQuery(last.url).get("repo") === "alpha/repo" && vm.runInContext("lastBoardData.cards.length", env.context) === 1;
  }, { what: "repo-filtered flow page" });
  await new Promise((r) => setTimeout(r, 80)); // let the repaint settle
  assert.deepEqual(flowRepoSel().children.map((o) => o.value), ["all", "alpha/repo", "beta/repo"],
    "repo= filtered payload keeps the full data.repos option list");
  assert.equal(flowRepoSel().value, "alpha/repo", "selection retained on the repo-filtered page");
  assert.equal(vm.runInContext("flowState.repo", env.context), "alpha/repo", "repo-drop guard not tripped by a repo-filtered page");
});

// ── in-place board repaints (issue #271) ──

test("board_updated repaints keep the same filter-bar DOM instances and scroll position", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardFilterCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 3, { what: "board cards" });
  const before = filterBarSelects(env);
  env.element("#board").scrollTop = 123;

  const calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "debounced board_updated refetch" });
  await new Promise((r) => setTimeout(r, 80)); // let the repaint settle

  const after = filterBarSelects(env);
  assert.equal(after.state, before.state, "state select is the same element instance");
  assert.equal(after.repo, before.repo, "repo select is the same element instance");
  assert.equal(after.sort, before.sort, "sort select is the same element instance");
  assert.equal(after.search, before.search, "search input is the same element instance");
  assert.equal(after.clear, before.clear, "Clear button is the same element instance");
  assert.equal(env.element("#board").scrollTop, 123, "#board scroll position preserved across the repaint");
  assert.equal(boardCardEls(env).length, 3, "cards repopulated");
});

test("an empty board payload never resets the repo filter; a non-empty payload without it does", async () => {
  const alphaCard = {
    repo: "alpha/repo",
    issue_number: 7,
    issue: { number: 7, title: "Alpha task", state: "open", closed_at: "", labels: [], html_url: "https://github.com/alpha/repo/issues/7" },
    pr_number: 0,
    pr: null,
    checks: [],
    main_build: null,
    policy: null,
    sessions: [],
    stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const resp = { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [alphaCard, boardFilterActiveCard] };
  const env = await bootApp({
    storedView: "factory",
    boardResponse: resp,
    boardFilters: { state: "all", repo: "alpha/repo", search: "" },
  });
  await waitFor(() => boardCardEls(env).length === 1, { what: "alpha card only" });
  assert.equal(filterBarSelects(env).repo.value, "alpha/repo", "persisted repo filter restored");

  // Cold start / cache rebuild: an empty card set must not drop or persist a
  // repo-filter reset.
  resp.cards = [];
  let calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "empty-payload refetch" });
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(filterBarSelects(env).repo.value, "alpha/repo", "repo filter kept on an empty payload");
  assert.equal(storageBoardFilters(env).repo, "alpha/repo", "repo reset not persisted on an empty payload");
  assert.ok(textTree(env.element("#board")).includes("No tasks match the active filters."), "filtered empty state shown");

  // A non-empty payload without the selected repo: the filter falls back to "all".
  resp.cards = [boardFilterActiveCard, boardFilterClosedCard];
  calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:20Z" });
  await waitFor(() => filterBarSelects(env).repo.value === "all", { what: "repo reset on non-empty payload" });
  assert.equal(storageBoardFilters(env).repo, "all", "repo reset persisted");
  await waitFor(() => boardCardEls(env).length === 2, { what: "all cards shown after reset" });
});

test("a failing /api/board keeps the head and filter bar mounted", async () => {
  const env = await bootApp({ storedView: "factory", boardStatus: 503 });
  await waitFor(() => textTree(env.element("#board")).includes("Board unavailable"), { what: "error hint" });
  const { state, repo, sort, search, clear } = filterBarSelects(env);
  assert.ok(state, "state select mounted with the error");
  assert.ok(repo, "repo select mounted with the error");
  assert.ok(sort, "sort select mounted with the error");
  assert.ok(search, "search input mounted with the error");
  assert.ok(clear, "Clear button mounted with the error");
  assert.equal(findChildrenByClass(env.element("#board"), "board-title").length, 1, "head title mounted");
});

// ── factory board sort (issue #123) ──

const boardSortCardA = {
  repo: "alpha/repo",
  issue_number: 10,
  issue: { number: 10, title: "Card A", state: "open", closed_at: "", updated_at: "2025-01-09T00:00:00Z", labels: [], html_url: "https://github.com/alpha/repo/issues/10" },
  pr_number: 0,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_sort_a", session_name: "worker-a", session_kind: "interactive", status: "active", started_at: "2025-01-05T00:00:00Z", updated_at: "2025-01-09T00:00:00Z", ended_at: "" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardSortCardB = {
  repo: "beta/repo",
  issue_number: 20,
  issue: { number: 20, title: "Card B", state: "open", closed_at: "", updated_at: "2025-01-05T00:00:00Z", labels: [], html_url: "https://github.com/beta/repo/issues/20" },
  pr_number: 30,
  pr: { number: 30, title: "PR B", state: "closed", merged: true, merged_at: "2025-01-07T00:00:00Z", merge_commit_sha: "abc", base: "main", head: "bot/issue-20", body: "", changed_files: 1, additions: 5, deletions: 2, html_url: "https://github.com/beta/repo/pull/30" },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_sort_b", session_name: "worker-b", session_kind: "interactive", status: "closed", started_at: "2025-01-01T00:00:00Z", updated_at: "2025-01-05T00:00:00Z", ended_at: "2025-01-06T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardSortCardC = {
  repo: "alpha/repo",
  issue_number: 30,
  issue: { number: 30, title: "Card C", state: "closed", closed_at: "2025-01-06T00:00:00Z", updated_at: "2025-01-06T00:00:00Z", labels: [], html_url: "https://github.com/alpha/repo/issues/30" },
  pr_number: 0,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_sort_c", session_name: "worker-c", session_kind: "interactive", status: "closed", started_at: "2025-01-02T00:00:00Z", updated_at: "2025-01-03T00:00:00Z", ended_at: "2025-01-08T00:00:00Z" },
    // Archived sessions must be excluded from timestamp computations.
    { session_id: "sess_sort_c_archived", session_name: "worker-c-old", session_kind: "interactive", status: "closed", archived: true, started_at: "2024-12-31T00:00:00Z", updated_at: "2024-12-31T00:00:00Z", ended_at: "2024-12-31T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardSortCardD = {
  repo: "beta/repo",
  issue_number: 0,
  issue: null,
  pr_number: 0,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_sort_d", session_name: "planner-d", session_kind: "planner", status: "closed", started_at: "2025-01-06T00:00:00Z", updated_at: "2025-01-07T00:00:00Z", ended_at: "2025-01-11T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardSortCardsResponse = () => ({
  generated_at: "2025-01-03T00:00:00Z",
  github_configured: true,
  cards: [boardSortCardA, boardSortCardB, boardSortCardC, boardSortCardD],
});

function cardIssueLabel(cardEl) {
  const link = findChildrenByClass(cardEl, "board-link").find((l) => /^issue #/.test(l.textContent));
  return link ? link.textContent.replace("issue #", "") : "(no-issue)";
}

function sortedCardIssueLabels(env) {
  return boardCardEls(env).map(cardIssueLabel);
}

function setSort(env, value) {
  const { sort } = filterBarSelects(env);
  sort.value = value;
  sort._fire("change");
}

test("board sort select renders the full option list with default selected", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  const { sort } = filterBarSelects(env);
  assert.ok(sort, "sort select rendered");
  assert.deepEqual(sort.children.map((o) => o.value), ["default", "created-asc", "created-desc", "updated-asc", "updated-desc", "completed-asc", "completed-desc", "issue-asc", "issue-desc", "pr-asc", "pr-desc"]);
  assert.equal(sort.value, "default");
  assert.deepEqual(sortedCardIssueLabels(env), ["10", "20", "30", "(no-issue)"], "server order preserved by default");
});

test("created sort orders by min non-archived session started_at", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  setSort(env, "created-asc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "20,30,10,(no-issue)", { what: "created-asc order" });
  setSort(env, "created-desc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "(no-issue),10,30,20", { what: "created-desc order" });
});

test("updated sort orders by max non-archived session updated_at (fallback started_at)", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  setSort(env, "updated-asc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "30,20,(no-issue),10", { what: "updated-asc order" });
  setSort(env, "updated-desc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "10,(no-issue),20,30", { what: "updated-desc order" });
});

test("completed sort prefers pr.merged_at, then issue.closed_at, then max session ended_at; no signal sorts last", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  setSort(env, "completed-asc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "30,20,(no-issue),10", { what: "completed-asc order" });
  setSort(env, "completed-desc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "(no-issue),20,30,10", { what: "completed-desc order" });
});

test("issue sort orders by issue number with no-issue cards last", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  setSort(env, "issue-asc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "10,20,30,(no-issue)", { what: "issue-asc order" });
  setSort(env, "issue-desc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "30,20,10,(no-issue)", { what: "issue-desc order" });
});

test("pr sort orders by pr number with no-PR cards last, ties broken by repo then server order", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  setSort(env, "pr-asc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "20,10,30,(no-issue)", { what: "pr-asc order" });
  setSort(env, "pr-desc");
  await waitFor(() => sortedCardIssueLabels(env).join(",") === "20,10,30,(no-issue)", { what: "pr-desc order" });
});

test("sort selection persists to piworkbench.boardFilters and restores on re-render", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  setSort(env, "updated-desc");
  assert.equal(storageBoardFilters(env).sort, "updated-desc");

  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => filterBarSelects(env).sort && filterBarSelects(env).sort.value === "updated-desc", { what: "restored updated-desc select" });
  assert.deepEqual(sortedCardIssueLabels(env), ["10", "(no-issue)", "20", "30"], "persisted sort keeps the order");
});

test("persisted sort renders on a fresh board and invalid stored sorts fall back to default", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse(), boardFilters: { state: "all", repo: "all", search: "", sort: "completed-asc" } });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });
  assert.equal(filterBarSelects(env).sort.value, "completed-asc");
  assert.deepEqual(sortedCardIssueLabels(env), ["30", "20", "(no-issue)", "10"]);

  const envBad = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse(), boardFilters: { state: "all", repo: "all", search: "", sort: "bogus-value" } });
  await waitFor(() => boardCardEls(envBad).length === 4, { what: "board cards" });
  assert.equal(filterBarSelects(envBad).sort.value, "default", "invalid stored sort falls back to default");
  assert.deepEqual(sortedCardIssueLabels(envBad), ["10", "20", "30", "(no-issue)"], "invalid sort keeps server order");
});

test("sort composes with state/repo/search filters", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  setSort(env, "issue-desc");
  const { repo } = filterBarSelects(env);
  repo.value = "alpha/repo";
  repo._fire("change");
  await waitFor(() => boardCardEls(env).length === 2, { what: "alpha subset" });
  assert.deepEqual(sortedCardIssueLabels(env), ["30", "10"], "subset stays sorted by issue-desc");

  const { search } = filterBarSelects(env);
  search.value = "Card C";
  search._fire("input");
  await waitFor(() => boardCardEls(env).length === 1, { what: "search narrowed" });
  assert.deepEqual(sortedCardIssueLabels(env), ["30"]);

  search.value = "";
  search._fire("input");
  repo.value = "all";
  repo._fire("change");
  await waitFor(() => boardCardEls(env).length === 4, { what: "all cards restored" });
  assert.deepEqual(sortedCardIssueLabels(env), ["30", "20", "10", "(no-issue)"]);
});

test("active sort alone shows the Clear button and the active-filter header/empty message", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  assert.equal(filterBarSelects(env).clear.hidden, true, "Clear hidden while fully unfiltered");

  setSort(env, "issue-desc");
  await waitFor(() => boardTitle(env) === "factory — 4 of 4 tasks", { what: "active-filter header with sort" });
  assert.equal(filterBarSelects(env).clear.hidden, false, "Clear visible with sort active");
  assert.deepEqual(sortedCardIssueLabels(env), ["30", "20", "10", "(no-issue)"], "server order not preserved while sorted");

  // A search that matches nothing together with a sort reports the active-filter empty state.
  const { search } = filterBarSelects(env);
  search.value = "no-such-thing";
  search._fire("input");
  await waitFor(() => boardCardEls(env).length === 0, { what: "empty count" });
  assert.ok(textTree(env.element("#board")).includes("No tasks match the active filters."), "empty-state hint with sort active");

  // Clear one-click resets the sort and restores the unfiltered header.
  filterBarSelects(env).clear.click();
  await waitFor(() => boardCardEls(env).length === 4, { what: "all cards restored" });
  assert.equal(boardTitle(env), "factory — 4 tasks");
  assert.equal(filterBarSelects(env).clear.hidden, true, "Clear hidden after reset");
  assert.equal(filterBarSelects(env).sort.value, "default");
});

test("Clear resets the sort select and storage", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: boardSortCardsResponse() });
  await waitFor(() => boardCardEls(env).length === 4, { what: "board cards" });

  setSort(env, "completed-desc");
  assert.equal(storageBoardFilters(env).sort, "completed-desc");
  assert.equal(filterBarSelects(env).clear.hidden, false, "Clear visible with sort active");

  filterBarSelects(env).clear.click();
  await waitFor(() => boardCardEls(env).length === 4, { what: "all cards restored" });
  assert.equal(filterBarSelects(env).sort.value, "default");
  assert.equal(storageBoardFilters(env).sort, "default");
  assert.deepEqual(storageBoardFilters(env), { state: "all", repo: "all", search: "", sort: "default" });
  assert.deepEqual(sortedCardIssueLabels(env), ["10", "20", "30", "(no-issue)"], "server order restored");
});

test("zero-session backlog card renders issue title, labels and Solve button without an empty sessions row", async () => {
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardFilterBacklogCard] } });
  await waitFor(() => boardCardEls(env).length === 1, { what: "backlog card" });
  const card = boardCardEls(env)[0];

  assert.equal(findChildrenByClass(card, "board-issue-title").length, 1, "issue title rendered");
  assert.equal(findChildrenByClass(card, "board-issue-title")[0].textContent, "Verify backlog card");
  const chips = findChildrenByClass(card, "blab");
  assert.equal(chips.length, 2, "label chips rendered");
  assert.deepEqual(chips.map((c) => c.textContent), ["needs-human", "bug"]);
  const warn = chips.filter((c) => c.className.split(/\s+/).includes("warn"));
  assert.deepEqual(warn.map((w) => w.textContent), ["needs-human"], "needs-human chip highlighted as warn");
  assert.equal(findButtonByText(card, "Solve") !== null, true, "Solve button rendered for zero-session open-issue card");
  assert.equal(findChildrenByClass(card, "board-sessions").length, 0, "no empty .board-sessions row");
  assert.ok(textTree(card).includes("no PR yet"), "no-PR marker rendered");
});


// ── issue #93: unpolled closed cards + PR-level labels ──

const boardClosedNoPrCard = {
  repo: "beta/repo",
  issue_number: 0,
  issue: null,
  pr_number: 40,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_closed_pr", session_name: "old-pr-task", session_kind: "interactive", status: "closed", updated_at: "2025-01-01T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardClosedNoIssueCard = {
  repo: "beta/repo",
  issue_number: 30,
  issue: null,
  pr_number: 0,
  pr: null,
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_closed_issue", session_name: "old-issue-task", session_kind: "interactive", status: "closed", updated_at: "2025-01-01T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

test("closed card with pr:null / issue:null matches Merged / Closed and renders no Solve/Fix", async () => {
  const env = await bootApp({
    storedView: "factory",
    meResponse: wipMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardClosedNoPrCard, boardClosedNoIssueCard] },
  });
  await waitFor(() => boardCardEls(env).length === 2, { what: "closed cards" });

  const { state } = filterBarSelects(env);
  const setState = async (v, expected) => {
    state.value = v;
    state._fire("change");
    await waitFor(() => boardCardEls(env).length === expected, { what: `state=${v} count` });
  };

  await setState("closed", 2);
  await setState("active", 0);
  await setState("backlog", 0);
  await setState("in-review", 0);
  await setState("all", 2);

  const [prCard, issueCard] = boardCardEls(env);
  assert.equal(findButtonByText(prCard, "Solve"), null, "no Solve on closed PR-only card");
  assert.equal(findButtonByText(prCard, "Fix"), null, "no Fix on closed PR-only card");
  assert.equal(findButtonByText(issueCard, "Solve"), null, "no Solve on closed issue-only card");
  assert.equal(findButtonByText(issueCard, "Fix"), null, "no Fix on closed issue-only card");
});

test("zero-session backlog card still matches Open & Active and Backlog with an open issue", async () => {
  const env = await bootApp({
    storedView: "factory",
    meResponse: wipMe,
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardFilterBacklogCard] },
  });
  await waitFor(() => boardCardEls(env).length === 1, { what: "backlog card" });

  const { state } = filterBarSelects(env);
  const setState = async (v, expected) => {
    state.value = v;
    state._fire("change");
    await waitFor(() => boardCardEls(env).length === expected, { what: `state=${v} count` });
  };

  await setState("active", 1);
  await setState("backlog", 1);
  await setState("closed", 0);

  await setState("all", 1);
  const card = boardCardEls(env)[0];
  assert.ok(findButtonByText(card, "Solve"), "Solve rendered for zero-session open-issue card");
});

const boardPrLabelCard = {
  repo: "zeta/repo",
  issue_number: 41,
  issue: null,
  pr_number: 42,
  pr: {
    number: 42, title: "labeled PR", state: "open", merged: false, merged_at: "", merge_commit_sha: "",
    base: "main", head: "bot/labeled", body: "", changed_files: 1, additions: 2, deletions: 1,
    html_url: "https://github.com/zeta/repo/pull/42", labels: ["needs-human"],
  },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [
    { session_id: "sess_label_1", session_name: "worker-1", session_kind: "interactive", status: "active", updated_at: "2025-01-03T00:00:00Z" },
  ],
  stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

const boardMergedLabelCard = {
  repo: "beta/repo",
  issue_number: 44,
  issue: { number: 44, title: "merged label card", state: "open", closed_at: "", labels: ["needs-human", "bug"], html_url: "https://github.com/beta/repo/issues/44" },
  pr_number: 45,
  pr: {
    number: 45, title: "merged label PR", state: "open", merged: false, merged_at: "", merge_commit_sha: "",
    base: "main", head: "bot/merged", body: "", changed_files: 1, additions: 2, deletions: 1,
    html_url: "https://github.com/beta/repo/pull/45", labels: ["needs-human", "urgent"],
  },
  checks: [],
  main_build: null,
  policy: null,
  sessions: [],
  stats: { tokens: {}, tool_calls: 0, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
};

test("card with PR-only labels matches Needs Human and highlights the warn chip", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardPrLabelCard, boardMergedLabelCard] },
  });
  await waitFor(() => boardCardEls(env).length === 2, { what: "cards" });

  const { state, search } = filterBarSelects(env);
  state.value = "needs-human";
  state._fire("change");
  await waitFor(() => boardCardEls(env).length === 2, { what: "needs-human filter" });

  const [prLabelCard, mergedLabelCard] = boardCardEls(env);
  const prChips = findChildrenByClass(prLabelCard, "blab");
  assert.deepEqual(prChips.map((c) => c.textContent), ["needs-human"], "PR-label chips rendered");
  const prWarn = prChips.filter((c) => c.className.split(/\s+/).includes("warn"));
  assert.deepEqual(prWarn.map((w) => w.textContent), ["needs-human"], "needs-human chip highlighted as warn");

  const mergedChips = findChildrenByClass(mergedLabelCard, "blab");
  assert.deepEqual(mergedChips.map((c) => c.textContent), ["needs-human", "bug", "urgent"], "issue and PR labels merged and deduplicated");
  const mergedWarn = mergedChips.filter((c) => c.className.split(/\s+/).includes("warn"));
  assert.deepEqual(mergedWarn.map((w) => w.textContent), ["needs-human"], "deduped needs-human chip highlighted once as warn");

  state.value = "all";
  state._fire("change");
  await waitFor(() => boardCardEls(env).length === 2, { what: "all cards restored" });

  search.value = "urgent";
  search._fire("input");
  await waitFor(() => boardCardEls(env).length === 1, { what: "search by PR label" });
  assert.equal(boardCardEls(env)[0].children[0].children[0].textContent, "beta/repo", "PR-label search match");
});

// ── factory Card Detail sub-view (issue #280) ──

const CARD_DETAIL_HASH = "#task/alpha/repo/pr:77";

// One card with five sessions deliberately out of chronological order (the
// server sorts by updated_at desc; the timeline must re-sort by started_at).
// sess_1 reuses the harness's served session id so the "Open transcript" test
// can complete a real selectSession() round trip.
function cardDetailBoard() {
  return {
    cards: [
      {
        repo: "alpha/repo",
        issue_number: 42,
        issue: { number: 42, title: "Card detail task", state: "open", closed_at: "", labels: [], html_url: "https://github.com/alpha/repo/issues/42" },
        pr_number: 77,
        pr: { number: 77, title: "card detail PR", state: "open", merged: false, merged_at: "", merge_commit_sha: "", base: "main", head: "bot/issue-42", body: "", changed_files: 3, additions: 120, deletions: 25, html_url: "https://github.com/alpha/repo/pull/77", review_state: "approved" },
        checks: [],
        main_build: null,
        policy: { present: true, max_changed_files: 2, max_changed_lines: 500, within_files: false, within_lines: true, blocked_path_hits: [".github/workflows/ci.yml"] },
        release: { tag: "v1.2.3" },
        blocked_by: [9],
        stats: { tokens: {}, tool_calls: 12, review_sessions: 2, fix_sessions: 1, wakeups: 0 },
        sessions: [
          {
            session_id: "sess_fix", session_name: "fix-run", session_kind: "write-branch",
            status: "active", running: true,
            started_at: "2025-01-05T02:00:00Z", updated_at: "2025-01-05T02:30:00Z", ended_at: "",
            model_config: { provider: "anthropic", modelId: "claude-fix" },
            tokens: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
            turns: 2, tool_calls: 4,
            has_wip_patch: true, wip_patch_base_sha: "abcdef1234567890", run_id: "run_fix",
            resource_summary: { cpu_sec: 90, throttled_sec: 0, peak_mem_bytes: 2097152, peak_disk_bytes: 1048576, peak_pids: 8, peak_threads: 10 },
          },
          {
            session_id: "sess_fail", session_name: "failed-run", session_kind: "review",
            status: "closed", running: false,
            started_at: "2025-01-05T00:30:00Z", updated_at: "2025-01-05T01:40:00Z", ended_at: "2025-01-05T00:35:00Z",
            model_config: { provider: "openai", modelId: "gpt-x" },
            tokens: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
            turns: 1, tool_calls: 0,
            end_reason: "error", error: "boom", exit_code: 1,
            resource_summary: { cpu_sec: 0, throttled_sec: 0, peak_mem_bytes: 0, peak_disk_bytes: 0, peak_pids: 0, peak_threads: 0 },
          },
          {
            session_id: "sess_old", session_name: "old-planner-run", session_kind: "analyst",
            status: "closed", running: false, archived: true,
            started_at: "2025-01-04T23:00:00Z", updated_at: "2025-01-05T00:40:00Z", ended_at: "2025-01-04T23:10:00Z",
            model_config: { provider: "anthropic", modelId: "claude-plan" },
            tokens: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
            turns: 3, tool_calls: 0,
          },
          {
            session_id: "sess_review", session_name: "review-run", session_kind: "review",
            status: "closed", running: false,
            started_at: "2025-01-05T00:20:00Z", updated_at: "2025-01-05T01:30:00Z", ended_at: "2025-01-05T00:25:00Z",
            model_config: { provider: "anthropic", modelId: "claude-review" },
            tokens: { input: 200, output: 30, cacheRead: 400, cacheWrite: 0 },
            turns: 5, tool_calls: 5, verdict: "APPROVE", findings: 0, exit_code: 0,
            resource_summary: { cpu_sec: 120, throttled_sec: 30, peak_mem_bytes: 3145728, peak_disk_bytes: 0, peak_pids: 20, peak_threads: 30 },
          },
          {
            session_id: "sess_1", session_name: "planner-run", session_kind: "planner",
            status: "closed", running: false,
            started_at: "2025-01-05T00:00:00Z", updated_at: "2025-01-05T01:00:00Z", ended_at: "2025-01-05T00:10:00Z",
            model_config: { provider: "anthropic", modelId: "claude-plan" },
            tokens: { input: 100, output: 10, cacheRead: 300, cacheWrite: 5 },
            turns: 4, tool_calls: 3,
            resource_summary: { cpu_sec: 60, throttled_sec: 6, peak_mem_bytes: 1048576, peak_disk_bytes: 2097152, peak_pids: 12, peak_threads: 20 },
          },
        ],
      },
    ],
  };
}

async function bootCardDetail(opts = {}) {
  const env = await bootApp({ storedView: "factory", boardResponse: cardDetailBoard(), ...opts });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "card detail to render" });
  return env;
}

test("card click opens Card Detail, sets the #task hash, and stays in the factory view (issue #280)", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: cardDetailBoard() });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  assert.equal(env.location.hash, CARD_DETAIL_HASH, "#task/<repo>/<anchor> hash set on open");
  assert.equal(env.element("#view-factory").classList.contains("active"), true, "detail is a factory sub-view");
  assert.equal(env.storageView(), "factory", "no new VIEWS entry is stored");
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "detail to render" });
  assert.equal(boardCardEls(env).length, 0, "board list unmounts while the detail is open");
  // A hashchange to the same hash is a no-op; a stale #task hash falls back.
  env.fireHashChange();
  assert.equal(findChildrenByClass(env.element("#board"), "card-detail").length, 1, "same-hash hashchange keeps the detail");
  env.location.hash = "#task/alpha/repo/issue:999";
  env.fireHashChange();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 0, { what: "stale hash fallback" });
  assert.equal(boardCardEls(env).length, 1, "board list returns for an unmatched #task hash");
});

test("boot restores Card Detail from a #task hash while the factory view is stored (issue #280)", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: cardDetailBoard(), hash: CARD_DETAIL_HASH });
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "detail restored on boot" });
  assert.ok(textTree(env.element("#board")).includes("planner-run"), "timeline rendered from the deep link");
  assert.equal(boardCardEls(env).length, 0, "board list stays unmounted while the deep-linked detail is open");
});

test("an issue-anchored #task hash resolves a PR-keyed card via its issue_number (#516)", async () => {
  // Slack anchors at the SESSION level: a session with only issue 42 emits
  // #task/<repo>/issue:42 even though the card is keyed pr:77 (PR-first).
  // findBoardCardByHash must tolerate the mismatch instead of silently
  // falling back to the board list.
  const env = await bootApp({ storedView: "factory", boardResponse: cardDetailBoard(), hash: "#task/alpha/repo/issue:42" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "PR-keyed card to open from an issue-anchored hash" });
  assert.ok(textTree(env.element("#board")).includes("planner-run"), "timeline rendered from the deep link");
  // A hashchange to the issue anchor keeps the same card open (no fallback flicker).
  env.location.hash = "#task/alpha/repo/issue:42";
  env.fireHashChange();
  assert.equal(findChildrenByClass(env.element("#board"), "card-detail").length, 1, "issue-anchored detail survives hashchange");
});

test("hashchange to a #task link on the sessions view toasts instead of silently no-oping", async () => {
  const env = await bootApp();
  env.location.hash = CARD_DETAIL_HASH;
  env.fireHashChange();
  const stack = env.element("#toast-stack");
  assert.ok(stack, "toast stack exists");
  assert.ok(textTree(stack).includes("Task deep link ignored"), "ignored-task-link toast shown on hashchange");
  assert.ok(!env.element("#view-factory").classList.contains("active"), "view unchanged: the hash is surfaced, not acted on");
});

test("switching to the factory view after the #task-link toast opens the deep-linked card (issue #515)", async () => {
  // The toast's suggested remedy must actually work: a #task/ hash that landed
  // on the sessions view stays in the URL, and setView → loadBoard applies it
  // once the board payload renders.
  const env = await bootApp({ boardResponse: cardDetailBoard() });
  env.location.hash = CARD_DETAIL_HASH;
  env.fireHashChange();
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "deep-linked card to open after view switch" });
  assert.ok(textTree(env.element("#board")).includes("planner-run"), "timeline rendered from the deep link");
  assert.equal(env.storageView(), "factory", "view switch persisted through setView");
});

test("clicks on inner card controls never open Card Detail (issue #280)", async () => {
  const env = await bootApp({ storedView: "factory", boardResponse: cardDetailBoard() });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  const card = boardCardEls(env)[0];
  const controls = [
    findChildrenByClass(card, "board-stats-toggle")[0],
    findChildrenByClass(card, "bsess")[0],
    findChildrenByClass(card, "policy-chip")[0],
    findChildrenByClass(card, "release-chip")[0],
  ];
  for (const ctrl of controls) {
    assert.ok(ctrl, "expected an inner control to exercise");
    card.onclick({ target: ctrl });
  }
  assert.equal(env.location.hash, "", "no #task hash set by inner-control clicks");
  assert.equal(findChildrenByClass(env.element("#board"), "card-detail").length, 0, "detail never opened");
  assert.equal(boardCardEls(env).length, 1, "board list intact");
});

test("Card Detail timeline orders sessions chronologically despite out-of-order server data (issue #280)", async () => {
  const env = await bootCardDetail();
  const runs = findChildrenByClass(env.element("#board"), "card-run");
  assert.equal(runs.length, 5, "timeline includes archived sessions");
  assert.deepEqual(runs.map((r) => r.children[0].textContent), [
    "2025-01-04 23:00 · 10m00s",
    "2025-01-05 00:00 · 10m00s",
    "2025-01-05 00:20 · 5m00s",
    "2025-01-05 00:30 · 5m00s",
    "2025-01-05 02:00 · active",
  ]);
  assert.ok(runs[0].classList.contains("archived"), "archived run marked");
  assert.ok(textTree(runs[0]).includes("[analyst]"), "session_kind badge shown");
  // Failed run: red terminal outcome with end_reason + error.
  const failed = runs.find((r) => r.classList.contains("failed"));
  assert.ok(failed, "failed run highlighted");
  const failedText = textTree(failed);
  assert.ok(failedText.includes("end_reason: error") && failedText.includes("boom") && failedText.includes("error · boom (exit 1)"), "terminal outcome rendered");
  // WIP patch link on the active write-branch run.
  const wip = runs.flatMap((r) => r.children).find((c) => c instanceof FakeElement && (c.className || "") === "badge wip-badge");
  assert.ok(wip, "WIP patch link present");
  assert.equal(wip.href, "/api/sessions/sess_fix/patch");
  assert.equal(wip.download, "wip.patch");
  assert.ok(wip.title.includes("abcdef123456"), "title carries the wip_patch_base_sha");
});

test("Card Detail telemetry: rollup rows, by-model tokens, compute rollup, diff and deps (issue #280)", async () => {
  const env = await bootCardDetail();
  const board = env.element("#board");
  const t = textTree(board);
  const rows = findChildrenByClass(board, "metrics-row");
  const rowValue = (label) => {
    const row = rows.find((r) => r.children[0].textContent === label);
    assert.ok(row, `expected a "${label}" row`);
    return row.children[1].textContent;
  };
  // Wall time: earliest non-archived started_at → latest ended_at (00:00 → 00:35).
  assert.equal(rowValue("Wall time"), "35m00s");
  // Σ active session time over finished non-archived sessions (10+5+5m).
  assert.equal(rowValue("Active session time"), "20m00s");
  // Turns summed client-side (archived excluded: 4+5+1+2).
  assert.equal(rowValue("Turns"), "12");
  assert.equal(rowValue("Tool calls"), "12");
  assert.equal(rowValue("Review sessions"), "2");
  assert.equal(rowValue("Fix sessions"), "1");
  // By-model token table (sorted by total desc): claude-review first.
  const tables = findChildrenByClass(board, "metrics-table");
  assert.equal(tables.length, 1, "one by-model token table");
  const rowTexts = (container) => container.children.map((tr) => tr.children.map((c) => c.textContent));
  assert.deepEqual(rowTexts(tables[0].children[0])[0], ["model", "n", "input", "output", "cacheRead", "total", "cache hit"]);
  const dataRows = rowTexts(tables[0].children[1]);
  assert.deepEqual(dataRows[0], ["anthropic/claude-review", "1", "200", "30", "400", "630", "67%"]);
  assert.deepEqual(dataRows[1], ["anthropic/claude-plan", "1", "100", "10", "300", "415", "75%"]);
  // Compute rollup: Σ cpu 270s → 4m30s, throttled 36/270 → 13%, peak maxima.
  assert.ok(t.includes("4m30s") && t.includes("13%"), "Σ cpu_sec + throttle % of CPU");
  assert.ok(t.includes("3.0Mi"), "max peak RAM across sessions");
  assert.ok(t.includes("2.0Mi"), "max peak disk across sessions");
  // Diff + dependencies.
  assert.ok(t.includes("+120 / −25 across 3 files"), "PR diff summary");
  const dep = findChildrenByClass(board, "board-link").find((a) => a.textContent === "#9");
  assert.ok(dep, "Depends-on link for blocked_by #9");
  assert.equal(dep.href, "https://github.com/alpha/repo/issues/9", "fallback issue URL (blocked_by has no html_url)");
});

test("Card Detail renders the policy breakdown inline without the modal (issue #280)", async () => {
  const env = await bootCardDetail();
  const board = env.element("#board");
  const t = textTree(board);
  assert.ok(t.includes("Exceeds maxChangedFiles: 3 files > limit 2"), "inline maxChangedFiles breakdown");
  assert.ok(t.includes("Blocked paths touched:") && t.includes(".github/workflows/ci.yml"), "inline blocked-path list");
  assert.ok(t.includes("⚠ no auto-merge"), "display-only no-auto-merge chip in the header");
  assert.equal(findChildrenByClass(board, "policy-chip").length, 0, "no clickable policy chip in the detail header");
  assert.equal(env.element("#policy-modal").hidden, true, "policy modal untouched");
  // Header carries the stage chips + release chip + issue/PR links.
  assert.ok(t.includes("blocked by #9"), "dependency chip in the header");
  assert.ok(t.includes("v1.2.3"), "release chip in the header");
  const links = findChildrenByClass(board, "board-link");
  const issueLink = links.find((a) => a.textContent === "issue #42");
  const prLink = links.find((a) => a.textContent === "PR #77");
  assert.ok(issueLink && prLink, "issue + PR links in the header");
  assert.equal(issueLink.href, "https://github.com/alpha/repo/issues/42");
  assert.equal(prLink.href, "https://github.com/alpha/repo/pull/77");
});

test("Card Detail 'Open transcript →' switches to the sessions view (issue #280)", async () => {
  const env = await bootCardDetail();
  const runs = findChildrenByClass(env.element("#board"), "card-run");
  const plannerRun = runs.find((r) => textTree(r).includes("[planner]"));
  assert.ok(plannerRun, "planner run rendered");
  const open = findButtonByText(plannerRun, "Open transcript →");
  assert.ok(open, "Open transcript button present");
  open.click();
  assert.equal(env.storageView(), "sessions", "sessions view now active");
  assert.equal(env.location.hash, "s/sess_1", "selectSession hash");
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "sessions topbar to paint" });
});

test("Card Detail Back button and Escape restore the list, filters and scroll (issue #280)", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: cardDetailBoard(),
    boardFilters: { state: "all", repo: "alpha/repo", search: "detail", sort: "default" },
  });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  env.element("#board").scrollTop = 456;
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "detail reopened" });
  // Back button.
  const back = findButtonByText(env.element("#board"), "← Back to factory");
  assert.ok(back, "back button present");
  back.click();
  assert.equal(env.location.hash, "factory?repo=alpha%2Frepo&q=detail", "back restores the view's canonical hash with its filter params (issue #757), not a cleared fragment");
  assert.equal(findChildrenByClass(env.element("#board"), "card-detail").length, 0, "list restored");
  assert.equal(boardCardEls(env).length, 1, "board card back");
  assert.equal(env.element("#board").scrollTop, 456, "#board scrollTop restored");
  const filters = JSON.parse(env.storage.get("piworkbench.boardFilters"));
  assert.equal(filters.repo, "alpha/repo", "boardFilters.repo preserved");
  assert.equal(filters.search, "detail", "boardFilters.search preserved");
  // Escape closes the detail too, restoring the captured scroll.
  env.element("#board").scrollTop = 456;
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "detail reopened" });
  env.element("#board").scrollTop = 789; // scroll drifted while the detail was open
  env.document._fire("keydown", ESC);
  assert.equal(env.location.hash, "factory?repo=alpha%2Frepo&q=detail", "Escape restores the view's canonical hash (issue #757)");
  assert.equal(boardCardEls(env).length, 1, "Escape restores the board list");
  assert.equal(env.element("#board").scrollTop, 456, "Escape restores the captured scroll");
});

test("Card Detail survives SSE board refreshes and falls back when the card vanishes (issue #280)", async () => {
  const board = cardDetailBoard();
  const env = await bootApp({ storedView: "factory", boardResponse: board });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "detail to render" });
  const runsBefore = findChildrenByClass(env.element("#board"), "card-run").length;
  // The server adds a session to the same card; a board_updated SSE repaints
  // the detail in place without dropping the open card.
  board.cards[0].sessions.unshift({
    session_id: "sess_late", session_name: "late-run", session_kind: "interactive",
    status: "active", running: true,
    started_at: "2025-01-05T03:00:00Z", updated_at: "2025-01-05T03:00:00Z",
  });
  env.fireHubEvent({ type: "board_updated", at: "2025-01-05T03:00:01Z" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-run").length === runsBefore + 1, { what: "detail re-rendered in place" });
  assert.ok(textTree(env.element("#board")).includes("late-run"), "new session appears in the timeline");
  assert.equal(env.location.hash, CARD_DETAIL_HASH, "open card survives the refresh");
  // Issue #357 transient-empty guard: the hub board cache can transiently
  // return an EMPTY card set — that must not close the open detail. The
  // detail stays open (hash kept) and repaints from the remembered card.
  board.cards = [];
  const calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-05T03:00:02Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "empty-payload refetch" });
  await new Promise((r) => setTimeout(r, 30)); // let the repaint land
  assert.equal(findChildrenByClass(env.element("#board"), "card-detail").length, 1, "detail stays open on a transient empty payload");
  assert.equal(env.location.hash, CARD_DETAIL_HASH, "#task hash kept through the transient empty payload");
  assert.ok(textTree(env.element("#board")).includes("late-run"), "timeline still rendered from the remembered card");
  // A NON-EMPTY payload that still lacks the open card is the real vanish:
  // fall back to the board list and clear the stale hash (as before #357).
  board.cards = cardDetailBoard().cards;
  board.cards[0].pr_number = 888;
  board.cards[0].pr.number = 888; // anchor pr:77 → pr:888: the card is gone
  env.fireHubEvent({ type: "board_updated", at: "2025-01-05T03:00:03Z" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 0, { what: "fallback to the list" });
  assert.equal(env.location.hash, "", "stale #task hash cleared on fallback");
  assert.equal(boardCardEls(env).length, 1, "board list returns for a vanished card");
});

// ── Card Detail Review / Diff tabs (issues #286, #419) ──

// Evaluates an expression in the app's vm realm and returns the JSON-safe
// result (cross-realm objects fail strict deepEqual otherwise).
function boardEvalJSON(env, expr) {
  return JSON.parse(vm.runInContext(`JSON.stringify(${expr})`, env.context));
}

// A /api/board/pr-diff payload exercising modified (mixed multi-hunk),
// add-only, and renamed-with-null-patch files.
const prDiffFixture = {
  configured: true,
  files: [
    {
      filename: "ui/static/board.js", status: "modified", additions: 12, deletions: 3,
      patch: [
        "@@ -10,5 +10,7 @@",
        " context one",
        "-removed line",
        "+added line A",
        "+added line B",
        " context two",
        "@@ -40,2 +42,0 @@",
        "-dropped one",
        "-dropped two",
      ].join("\n"),
      raw_url: "https://raw.example/board.js",
    },
    {
      filename: "docs/new.md", status: "added", additions: 4, deletions: 0,
      patch: "@@ -0,0 +1,4 @@\n+title\n+body\n+more\n+end",
      raw_url: "https://raw.example/new.md",
    },
    {
      filename: "docs/renamed.md", previous_filename: "docs/old-name.md", status: "renamed", additions: 0, deletions: 0,
      patch: null,
      raw_url: "https://raw.example/renamed.md",
    },
  ],
};

// cardDetailBoard() with an optional pr/card patch applied.
function diffReviewBoard(prPatch = {}, cardPatch = {}) {
  const board = cardDetailBoard();
  Object.assign(board.cards[0], cardPatch);
  if (board.cards[0].pr) Object.assign(board.cards[0].pr, prPatch);
  return board;
}

// Boots the factory view, opens the card detail, switches to the requested
// Card Detail tab (opts.tab; default "Diff"), and waits for the pane to mount.
async function bootDiffTab(prPatch = {}, opts = {}) {
  const { tab = "Diff", ...rest } = opts;
  const env = await bootApp({ storedView: "factory", boardResponse: diffReviewBoard(prPatch), ...rest });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "card detail to render" });
  const tabBtn = findButtonByText(env.element("#board"), tab);
  assert.ok(tabBtn, `${tab} tab present`);
  tabBtn.click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-diff-tab").length === 1, { what: `${tab} pane to render` });
  return env;
}

test("unified→split parser: mixed-hunk pairing, add-only, delete-only (issue #286)", async () => {
  const env = await bootApp({});
  // Embed the patch text as a JSON string literal so real newlines never
  // break the vm source.
  const split = (patch) => boardEvalJSON(env, `splitUnifiedPatch(${JSON.stringify(patch)})`);
  // Mixed hunk: context + del/add run + trailing context.
  const mixed = split("@@ -1,4 +1,4 @@\n ctx\n-old\n+new\n-more\n+newer\n ctx2");
  assert.deepEqual(mixed, [
    { kind: "ctx", old: 1, new: 1, textOld: "ctx", textNew: "ctx" },
    { kind: "pair", old: 2, textOld: "old", new: 2, textNew: "new" },
    { kind: "pair", old: 3, textOld: "more", new: 3, textNew: "newer" },
    { kind: "ctx", old: 4, new: 4, textOld: "ctx2", textNew: "ctx2" },
  ]);
  // Add-only hunk (-0,0 header) pairs against nothing → new-side-only rows.
  assert.deepEqual(split("@@ -0,0 +1,2 @@\n+a\n+b"), [
    { kind: "add", new: 1, text: "a" },
    { kind: "add", new: 2, text: "b" },
  ]);
  // Delete-only hunk (+0,0 header) → old-side-only rows.
  assert.deepEqual(split("@@ -5,2 +6,0 @@\n-x\n-y"), [
    { kind: "del", old: 5, text: "x" },
    { kind: "del", old: 6, text: "y" },
  ]);
  // Uneven runs: leftover del after the single add pairs positionally first.
  assert.deepEqual(split("@@ -1,3 +1,2 @@\n-a\n+b\n-c"), [
    { kind: "pair", old: 1, textOld: "a", new: 1, textNew: "b" },
    { kind: "del", old: 2, text: "c" },
  ]);
  // Empty / null patches yield no rows.
  assert.deepEqual(split(""), []);
  assert.deepEqual(split(null), []);
});

test("unified parser + split numbering carry correctly across hunks (issue #286)", async () => {
  const env = await bootApp({});
  const parse = (patch) => boardEvalJSON(env, `parseUnifiedPatch(${JSON.stringify(patch)})`);
  const split = (patch) => boardEvalJSON(env, `splitUnifiedPatch(${JSON.stringify(patch)})`);
  // File headers and \ No-newline markers are ignored; counters reset per hunk.
  const rows = parse([
    "diff --git a/x b/x",
    "index 111..222 100644",
    "--- a/x",
    "+++ b/x",
    "@@ -1,3 +1,4 @@",
    " a",
    "-b",
    "+c",
    " d",
    "\\ No newline at end of file",
    "@@ -40 +42 @@",
    "-e",
  ].join("\n"));
  assert.deepEqual(rows, [
    { type: "ctx", old: 1, new: 1, text: "a" },
    { type: "del", old: 2, new: 0, text: "b" },
    { type: "add", old: 0, new: 2, text: "c" },
    { type: "ctx", old: 3, new: 3, text: "d" },
    { type: "del", old: 40, new: 0, text: "e" },
  ]);
  // Omitted hunk counts default to 1.
  assert.deepEqual(parse("@@ -7 +7 @@\n-x\n+y"), [
    { type: "del", old: 7, new: 0, text: "x" },
    { type: "add", old: 0, new: 7, text: "y" },
  ]);
  // Split view: pairs never span hunks; numbering resets from each header.
  assert.deepEqual(split("@@ -10,1 +10,2 @@\n x\n+y\n@@ -30,1 +30,0 @@\n-z"), [
    { kind: "ctx", old: 10, new: 10, textOld: "x", textNew: "x" },
    { kind: "add", new: 11, text: "y" },
    { kind: "del", old: 30, text: "z" },
  ]);
  assert.deepEqual(parse(""), []);
});

test("Diff tab lists files collapsed with status chip, counts, rename + no-patch notice (issue #286)", async () => {
  const env = await bootDiffTab({}, { prDiffBody: prDiffFixture });
  const board = env.element("#board");
  await waitFor(() => findChildrenByClass(board, "card-diff-file").length === 3, { what: "file rows" });
  // Diff pane owns the file list only — never the review entries (#419).
  assert.equal(findChildrenByClass(board, "card-review").length, 0, "no review entries in the Diff pane");
  assert.ok(!textTree(board).includes("No reviews yet."), "no reviews section in the Diff pane");
  assert.equal(env.prDiffCalls().length, 1, "pr-diff fetched once on first tab open");
  const files = findChildrenByClass(board, "card-diff-file");
  for (const f of files) assert.equal(f.children[1].hidden, true, "file body collapsed by default");
  // Modified file: chip + counts.
  const heads = files.map((f) => f.children[0]);
  assert.ok(textTree(heads[0]).includes("ui/static/board.js"), "filename in header");
  const chip0 = findChildrenByClass(heads[0], "bchip")[0];
  assert.equal(chip0.textContent, "modified");
  assert.ok(chip0.classList.contains("active"), "modified chip class");
  assert.ok(textTree(heads[0]).includes("+12 −3"), "+A −D counts");
  // Renamed file: previous → filename, warn chip, null patch → notice + raw link.
  assert.ok(textTree(heads[2]).includes("docs/old-name.md → docs/renamed.md"), "rename shown in header");
  const chip2 = findChildrenByClass(heads[2], "bchip")[0];
  assert.equal(chip2.textContent, "renamed");
  assert.ok(chip2.classList.contains("warn"), "renamed chip class");
  // Expand the renamed file → no-inline-diff notice with a raw_url link.
  heads[2].click();
  assert.equal(files[2].children[1].hidden, false, "expanded on header click");
  assert.ok(textTree(files[2]).includes("no inline diff"), "no-inline-diff notice");
  const raw = findChildrenByClass(files[2], "board-link")[0];
  assert.equal(raw.href, "https://raw.example/renamed.md");
  assert.equal(raw.target, "_blank");
  // Expand the modified file → unified <pre> with per-line coloring.
  heads[0].click();
  const pre = findChildrenByClass(files[0], "card-diff-pre")[0];
  assert.ok(pre, "unified pre rendered");
  const lines = findChildrenByClass(pre, "diff-line");
  assert.deepEqual(lines.map((l) => l.className), [
    "diff-line ctx", "diff-line del", "diff-line add", "diff-line add", "diff-line ctx", "diff-line del", "diff-line del",
  ]);
  assert.equal(lines[1].textContent, "-removed line\n", "del line keeps its - marker");
  assert.ok(!textTree(pre).includes("@@"), "hunk headers excluded from the colored lines");
  // Split toggle re-renders the bodies as a 4-column table; expanded rows
  // stay open across the re-render (issue #302).
  const toggle = findButtonByText(board, "Split view");
  assert.ok(toggle, "split toggle present");
  toggle.click();
  assert.ok(findButtonByText(board, "Unified view"), "toggle label flips to Unified view");
  const files2 = findChildrenByClass(board, "card-diff-file");
  assert.equal(files2[0].children[1].hidden, false, "expanded row stays open across the toggle re-render");
  assert.equal(files2[2].children[1].hidden, false, "the other expanded row stays open too");
  const table = findChildrenByClass(files2[0], "card-diff-split")[0];
  assert.ok(table, "split table rendered");
  const rows = table.children[0].children.map((tr) => tr.children.map((td) => [td.textContent, td.className]));
  assert.equal(rows.length, 6, "ctx, 2 pairs, ctx, 2 dels (hunk 2)");
  assert.deepEqual(rows[1], [["11", "ln"], ["removed line", "del"], ["11", "ln"], ["added line A", "add"]]);
  assert.deepEqual(rows[4], [["40", "ln"], ["dropped one", "del"], ["", "ln"], ["", ""]]);
  // The add-only file renders new-side rows with blank old cells.
  files2[1].children[0].click();
  const addRows = findChildrenByClass(files2[1], "card-diff-split")[0].children[0].children
    .map((tr) => tr.children.map((td) => [td.textContent, td.className]));
  assert.deepEqual(addRows, [
    [["", "ln"], ["", ""], ["1", "ln"], ["title", "add"]],
    [["", "ln"], ["", ""], ["2", "ln"], ["body", "add"]],
    [["", "ln"], ["", ""], ["3", "ln"], ["more", "add"]],
    [["", "ln"], ["", ""], ["4", "ln"], ["end", "add"]],
  ]);
});

test("PR action buttons gated by canWriteGitHub + open/unmerged/nondraft (issue #286)", async () => {
  // Write access + open, unmerged, non-draft PR → all three actions render.
  const env = await bootDiffTab({}, { meResponse: writeMe, tab: "Review" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-pr-actions").length === 1, { what: "pr actions" });
  const board = env.element("#board");
  assert.ok(findButtonByText(board, "Approve"), "Approve renders");
  assert.ok(findButtonByText(board, "Enable auto-merge"), "Enable auto-merge renders");
  assert.ok(findButtonByText(board, "Squash & Merge"), "Squash & Merge renders");
  assert.ok(findButtonByText(board, "Approve").title.includes("automerge workflow"), "approve hint mentions automerge workflow");
  // Review pane owns actions + reviews only — never the diff file list (#419).
  assert.equal(findChildrenByClass(board, "card-diff-file").length, 0, "no diff file list in the Review pane");
  assert.equal(env.prDiffCalls().length, 0, "no pr-diff fetch from the Review pane");
  // Read-only board → zero PR action buttons.
  const ro = await bootDiffTab({}, { tab: "Review" });
  const roBoard = ro.element("#board");
  assert.equal(findButtonByText(roBoard, "Approve"), null, "no Approve without canWriteGitHub");
  assert.equal(findButtonByText(roBoard, "Squash & Merge"), null, "no merge without canWriteGitHub");
  // Merged PR.
  const mg = await bootDiffTab({ merged: true, state: "closed" }, { meResponse: writeMe, tab: "Review" });
  assert.equal(findButtonByText(mg.element("#board"), "Approve"), null, "no Approve on a merged PR");
  // Draft PR.
  const dr = await bootDiffTab({ draft: true }, { meResponse: writeMe, tab: "Review" });
  assert.equal(findButtonByText(dr.element("#board"), "Approve"), null, "no Approve on a draft PR");
});

test("auto-merge button label flips with the automerge label and posts enabled (issue #286)", async () => {
  const off = await bootDiffTab({ labels: [] }, { meResponse: writeMe, tab: "Review" });
  const offBtn = findButtonByText(off.element("#board"), "Enable auto-merge");
  assert.ok(offBtn, "Enable auto-merge without the label");
  assert.equal(findButtonByText(off.element("#board"), "Disable auto-merge"), null);
  offBtn.click();
  await waitFor(() => off.prActionCalls().some((c) => c.url === "/api/board/pr/automerge"), { what: "automerge POST" });
  const call = off.prActionCalls().find((c) => c.url === "/api/board/pr/automerge");
  assert.deepEqual(call.body, { repo: "alpha/repo", pr_number: 77, enabled: true });
  // With the automerge label the label flips to Disable and posts enabled:false.
  const on = await bootDiffTab({ labels: ["automerge"] }, { meResponse: writeMe, tab: "Review" });
  const onBtn = findButtonByText(on.element("#board"), "Disable auto-merge");
  assert.ok(onBtn, "Disable auto-merge with the label");
  onBtn.click();
  await waitFor(() => on.prActionCalls().some((c) => c.url === "/api/board/pr/automerge"), { what: "automerge POST" });
  assert.equal(on.prActionCalls().find((c) => c.url === "/api/board/pr/automerge").body.enabled, false);
});

test("Approve posts /api/board/pr/review; Squash & Merge confirms and surfaces the 405 (issue #286)", async () => {
  const env = await bootDiffTab({}, { meResponse: writeMe, tab: "Review" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-pr-actions").length === 1, { what: "pr actions" });
  findButtonByText(env.element("#board"), "Approve").click();
  await waitFor(() => env.prActionCalls().some((c) => c.url === "/api/board/pr/review"), { what: "review POST" });
  assert.deepEqual(env.prActionCalls().find((c) => c.url === "/api/board/pr/review").body, { repo: "alpha/repo", pr_number: 77 });
  // Confirm() declined → no merge POST.
  const cancel = await bootDiffTab({}, { meResponse: writeMe, tab: "Review", confirmAnswer: false });
  findButtonByText(cancel.element("#board"), "Squash & Merge").click();
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(cancel.prActionCalls().length, 0, "no merge POST when confirm() is declined");
  // Upstream 405 (merge conflict) surfaces in the feedback line.
  const fail = await bootDiffTab({}, { meResponse: writeMe, tab: "Review", prActionFail: 405 });
  findButtonByText(fail.element("#board"), "Squash & Merge").click();
  await waitFor(() => fail.prActionCalls().length === 1, { what: "merge POST" });
  assert.deepEqual(fail.prActionCalls()[0].body, { repo: "alpha/repo", pr_number: 77, merge_method: "squash" });
  // The detail header also mounts a (hidden) board-action feedback element
  // for Solve/Fix; pick the visible diff-tab feedback line instead.
  await waitFor(() => {
    const f = findChildrenByClass(fail.element("#board"), "board-action-feedback").find((x) => !x.hidden);
    return !!f && f.textContent.includes("PR has merge conflicts");
  }, { what: "405 feedback line" });
  const feedback = findChildrenByClass(fail.element("#board"), "board-action-feedback").find((x) => !x.hidden);
  assert.ok(feedback.classList.contains("err"), "feedback styled as an error");
  assert.ok(feedback.textContent.includes("PR has merge conflicts"), "upstream 405 message surfaced");
});

test("PR action success re-enables buttons when the post-action board refresh fails (issue #286 review)", async () => {
  // renderBoardError keeps the card detail open on a transient /api/board
  // failure; the Approve / auto-merge / Squash & Merge buttons must not stay
  // stuck disabled — setBusy(false) runs on the success path regardless.
  const env = await bootDiffTab({}, { meResponse: writeMe, tab: "Review" });
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-pr-actions").length === 1, { what: "pr actions" });
  env.setBoardStatus(500);
  findButtonByText(env.element("#board"), "Approve").click();
  await waitFor(() => env.prActionCalls().some((c) => c.url === "/api/board/pr/review"), { what: "review POST" });
  // The post-action refresh fires against the failing /api/board (boot +
  // view-switch already produced two /api/board calls) and renderBoardError
  // keeps the detail mounted (no-op).
  await waitFor(() => env.boardCalls() >= 3, { what: "post-action board refresh attempt" });
  assert.equal(findChildrenByClass(env.element("#board"), "card-detail").length, 1, "detail stays open on refresh failure");
  const approve = findButtonByText(env.element("#board"), "Approve");
  const autoMerge = findButtonByText(env.element("#board"), "Enable auto-merge");
  const merge = findButtonByText(env.element("#board"), "Squash & Merge");
  assert.ok(approve && !approve.disabled, "Approve re-enabled after success");
  assert.ok(autoMerge && !autoMerge.disabled, "auto-merge re-enabled after success");
  assert.ok(merge && !merge.disabled, "Squash & Merge re-enabled after success");
  const feedback = findChildrenByClass(env.element("#board"), "board-action-feedback").find((x) => !x.hidden);
  assert.ok(feedback && feedback.textContent.includes("review submitted"), "success feedback shown");
});

test("pr-diff 503 renders the GitHub-not-configured state with a PR link (issue #286)", async () => {
  const env = await bootDiffTab({}, { prDiffStatus: 503 });
  await waitFor(() => textTree(env.element("#board")).includes("GitHub not configured"), { what: "not-configured state" });
  const link = findChildrenByClass(env.element("#board"), "board-link").find((a) => a.textContent === "PR #77 on github.com");
  assert.ok(link, "github.com PR link present");
  assert.equal(link.href, "https://github.com/alpha/repo/pull/77");
  assert.equal(link.target, "_blank");
  assert.equal(env.prDiffCalls().length, 1, "one pr-diff attempt");
});

test("Review tab renders bot + human reviews newest first, empty state otherwise (issue #286)", async () => {
  const board = diffReviewBoard({
    reviews: [
      { user: { login: "ci-bot[bot]" }, state: "changes_requested", body: "please fix the diff", submitted_at: "2025-01-05T01:00:00Z", html_url: "https://github.com/alpha/repo/pull/77#pullrequestreview-1" },
      { user: { login: "alice" }, state: "approved", body: "lgtm", submitted_at: "2025-01-05T02:00:00Z", html_url: "https://github.com/alpha/repo/pull/77#pullrequestreview-2" },
    ],
  });
  const env = await bootApp({ storedView: "factory", boardResponse: board, prDiffBody: prDiffFixture });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "detail" });
  findButtonByText(env.element("#board"), "Review").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-review").length === 2, { what: "reviews" });
  const boardEl = env.element("#board");
  const entries = findChildrenByClass(boardEl, "card-review");
  // Newest first: alice (02:00) then ci-bot[bot] (01:00).
  assert.ok(entries[0].children[0].children[0].classList.contains("card-review-user"), "plain user, not bot");
  assert.ok(!entries[0].children[0].children[0].classList.contains("bot"), "human login not bot-emphasized");
  assert.ok(entries[1].children[0].children[0].classList.contains("bot"), "[bot] login emphasized");
  assert.ok(textTree(entries[0]).includes("alice") && textTree(entries[0]).includes("lgtm"), "newest review + body");
  const chips = entries.map((e) => findChildrenByClass(e, "bchip")[0]);
  assert.equal(chips[0].textContent, "approved");
  assert.ok(chips[0].classList.contains("pass"));
  assert.equal(chips[1].textContent, "changes requested");
  assert.ok(chips[1].classList.contains("fail"));
  // Review pane owns review entries only — never the diff file list (#419).
  assert.equal(findChildrenByClass(boardEl, "card-diff-file").length, 0, "no diff file list in the Review pane");
  // No reviews on the fixture card → empty state.
  const empty = await bootDiffTab({}, { prDiffBody: prDiffFixture, tab: "Review" });
  assert.ok(textTree(empty.element("#board")).includes("No reviews yet."), "reviews empty state");
});

test("Review + Diff empty state without a PR links the issue; diff cache survives SSE re-renders (issue #419)", async () => {
  // No PR on the card → both panes show the same empty state with the issue
  // link; no pr-diff fetch on either tab.
  const board = cardDetailBoard();
  board.cards[0].pr = null;
  board.cards[0].pr_number = 0;
  const noPr = await bootApp({ storedView: "factory", boardResponse: board });
  await waitFor(() => boardCardEls(noPr).length === 1, { what: "board card to render" });
  boardCardEls(noPr)[0].click();
  await waitFor(() => findChildrenByClass(noPr.element("#board"), "card-detail").length === 1, { what: "detail" });
  const noPrBoard = noPr.element("#board");
  assert.equal(findChildrenByClass(noPrBoard, "card-detail-tab").length, 3, "tab bar has Overview/Review/Diff");
  findButtonByText(noPrBoard, "Review").click();
  await waitFor(() => findChildrenByClass(noPrBoard, "card-diff-tab").length === 1, { what: "review pane" });
  assert.ok(textTree(noPrBoard).includes("No PR on this card yet."), "Review empty state");
  const reviewIssueLink = findChildrenByClass(noPrBoard, "board-link").find((a) => a.textContent === "issue #42");
  assert.ok(reviewIssueLink, "issue link in the Review empty state");
  findButtonByText(noPrBoard, "Diff").click();
  await waitFor(() => findChildrenByClass(noPrBoard, "card-diff-tab").length === 1, { what: "diff pane" });
  assert.ok(textTree(noPrBoard).includes("No PR on this card yet."), "Diff empty state");
  const issueLink = findChildrenByClass(noPrBoard, "board-link").find((a) => a.textContent === "issue #42");
  assert.ok(issueLink, "issue link in the Diff empty state");
  assert.equal(issueLink.href, "https://github.com/alpha/repo/issues/42");
  assert.equal(noPr.prDiffCalls().length, 0, "no pr-diff fetch without a PR");
  assert.equal(noPrBoard && findButtonByText(noPrBoard, "Approve"), null, "no action buttons without a PR");
  // Cache behavior: SSE-driven in-place re-renders reuse the cached promise;
  // only the Refresh button busts it.
  const b2 = cardDetailBoard();
  const env = await bootApp({ storedView: "factory", boardResponse: b2, prDiffBody: prDiffFixture });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-detail").length === 1, { what: "detail" });
  findButtonByText(env.element("#board"), "Diff").click();
  await waitFor(() => env.prDiffCalls().length === 1, { what: "pr-diff fetch" });
  b2.cards[0].sessions.unshift({
    session_id: "sess_late", session_name: "late-run", session_kind: "interactive",
    status: "active", running: true,
    started_at: "2025-01-05T03:00:00Z", updated_at: "2025-01-05T03:00:00Z",
  });
  const boardsBefore = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-05T03:00:01Z" });
  await waitFor(() => env.boardCalls() > boardsBefore, { what: "board refetch" });
  await new Promise((r) => setTimeout(r, 30)); // let the in-place re-render land
  assert.equal(findChildrenByClass(env.element("#board"), "card-diff-tab").length === 1, true, "still on the Diff tab after the re-render");
  assert.equal(env.prDiffCalls().length, 1, "no pr-diff refetch on the SSE-driven re-render");
  findButtonByText(env.element("#board"), "Refresh").click();
  await waitFor(() => env.prDiffCalls().length === 2, { what: "refresh busts the cache" });
});

test("Diff file expansion survives SSE re-renders and resets on fresh open (issue #302)", async () => {
  const env = await bootDiffTab({}, { prDiffBody: prDiffFixture });
  const board = env.element("#board");
  await waitFor(() => findChildrenByClass(board, "card-diff-file").length === 3, { what: "file rows" });
  // Expand a row, then let a board_updated SSE re-render the detail in place:
  // the cached diff refills the file list from scratch, but the expansion set
  // is module state, so the row must stay open.
  findChildrenByClass(board, "card-diff-file")[0].children[0].click();
  assert.equal(findChildrenByClass(board, "card-diff-file")[0].children[1].hidden, false, "row expanded");
  const boardsBefore = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-05T03:00:01Z" });
  await waitFor(() => env.boardCalls() > boardsBefore, { what: "board refetch" });
  await new Promise((r) => setTimeout(r, 30)); // let the in-place re-render land
  const rows = findChildrenByClass(board, "card-diff-file");
  assert.equal(rows.length, 3, "file rows re-rendered in place");
  assert.equal(rows[0].children[1].hidden, false, "expanded row stays open through the SSE re-render");
  assert.equal(env.prDiffCalls().length, 1, "no pr-diff refetch on the SSE-driven re-render");
  // Closing and reopening the card (fresh open) resets expansion to collapsed.
  env.location.hash = "";
  env.fireHashChange();
  await waitFor(() => findChildrenByClass(board, "card-detail").length === 0, { what: "detail closed" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(board, "card-detail").length === 1, { what: "detail reopened" });
  findButtonByText(board, "Diff").click();
  await waitFor(() => findChildrenByClass(board, "card-diff-file").length === 3, { what: "file rows after reopen" });
  for (const f of findChildrenByClass(board, "card-diff-file")) {
    assert.equal(f.children[1].hidden, true, "bodies collapsed again on fresh open");
  }
  assert.equal(env.prDiffCalls().length, 1, "cached diff reused on reopen");
});

// ── Card Detail in-place repaint fidelity (issue #357) ──
// Fourth of the "SSE repaint jumps a board-family view" fixes: hub-event
// repaints of the open Card Detail must keep keyboard focus, the settled
// pr-diff content (synchronous render — no loading frame, no refetch), and
// survive transient empty payloads (empty-payload guard tested with the
// #280 fallback test above and the flow-view mirror below).

test("card detail repaint restores focus to the rebuilt control (issue #357)", async () => {
  const env = await bootDiffTab({}, { prDiffBody: prDiffFixture });
  const board = env.element("#board");
  await waitFor(() => findChildrenByClass(board, "card-diff-file").length === 3, { what: "file rows" });
  // Focus a diff-file expander, then let a board_updated SSE repaint the
  // pane: the rebuilt control with the same data-cd-focus identity must be
  // activeElement again — focus never strands on <body>.
  const header = findChildrenByClass(board, "card-diff-file")[0].children[0];
  header.focus();
  assert.equal(env.document.activeElement, header, "focus lands on the expander");
  const calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-05T03:00:01Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "board refetch" });
  await new Promise((r) => setTimeout(r, 30)); // let the in-place repaint land
  const header2 = findChildrenByClass(board, "card-diff-file")[0].children[0];
  assert.notEqual(header2, header, "the pane was rebuilt in place");
  assert.equal(header2.getAttribute("data-cd-focus"), "diff-file:77:ui/static/board.js", "stable focus identity on the rebuilt expander");
  assert.equal(env.document.activeElement, header2, "focus restored to the rebuilt control, not <body>");
  // Tab buttons carry stable identities too: focus one, repaint, expect it
  // back on the same tab.
  const diffTab = findButtonByText(board, "Diff");
  diffTab.focus();
  assert.equal(env.document.activeElement, diffTab);
  const calls2 = env.boardCalls();
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: "2025-01-05T03:00:05Z" } });
  await waitFor(() => env.boardCalls() > calls2, { what: "session_updated refetch" });
  await new Promise((r) => setTimeout(r, 30));
  const diffTab2 = findChildrenByClass(board, "card-detail-tab").find((t) => t.getAttribute("data-cd-focus") === "tab:diff");
  assert.ok(diffTab2 && diffTab2 !== diffTab, "tab bar rebuilt in place");
  assert.equal(env.document.activeElement, diffTab2, "focus restored on the rebuilt tab");
  // Unrelated focus (e.g. the back button) round-trips as well.
  const back = findButtonByText(board, "← Back to factory");
  back.focus();
  const calls3 = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-05T03:00:06Z" });
  await waitFor(() => env.boardCalls() > calls3, { what: "board refetch 2" });
  await new Promise((r) => setTimeout(r, 30));
  const back2 = findButtonByText(board, "← Back to factory");
  assert.ok(back2 && back2 !== back, "back button rebuilt");
  assert.equal(env.document.activeElement, back2, "focus restored on the rebuilt back button");
});

test("settled pr-diff renders synchronously on SSE repaints (issue #357)", async () => {
  const env = await bootDiffTab({}, { prDiffBody: prDiffFixture });
  const board = env.element("#board");
  await waitFor(() => findChildrenByClass(board, "card-diff-file").length === 3, { what: "file rows" });
  assert.equal(env.prDiffCalls().length, 1, "one fetch on the fresh open");
  // board_updated repaint: the settled diff must render SYNCHRONOUSLY — no
  // "Loading diff…" frame, no zero-row gap, no extra pr-diff call — so the
  // pane height is already stable when the branch restores scrollTop.
  const calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-05T03:00:01Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "board refetch" });
  assert.equal(findChildrenByClass(board, "card-diff-loading").length, 0, "no loading state on the repaint");
  assert.equal(findChildrenByClass(board, "card-diff-file").length, 3, "file rows present immediately");
  assert.equal(env.prDiffCalls().length, 1, "no pr-diff refetch on the SSE-driven re-render");
  // The settled state persists across further repaints; Refresh still busts.
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(findChildrenByClass(board, "card-diff-file").length, 3, "rows still present after settling");
  assert.equal(findChildrenByClass(board, "card-diff-loading").length, 0, "still no loading state");
  assert.equal(env.prDiffCalls().length, 1, "still a single pr-diff call");
  findButtonByText(board, "Refresh").click();
  await waitFor(() => env.prDiffCalls().length === 2, { what: "refresh busts the cache" });
  await waitFor(() => findChildrenByClass(board, "card-diff-file").length === 3, { what: "rows after bust + refetch" });
  assert.equal(findChildrenByClass(board, "card-diff-loading").length, 0, "loading resolves");
});

test("flow detail keeps open on a transient empty payload and falls back on a non-empty miss (issue #357)", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture() });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  await waitFor(() => env.boardCalls() >= 2, { what: "auth-resolution repaint settled" });
  // Open the beta issue:8 card detail from its flow node into #flow-view.
  const node = flowNodeEls(env).find((n) => n.getAttribute("data-node-id") === "issue:8");
  assert.ok(node, "beta issue:8 flow node rendered");
  node.click();
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "card-detail").length === 1, { what: "card detail in flow pane" });
  const detailHash = env.location.hash;
  assert.match(detailHash, /^#task\/beta\/repo\/issue:8$/, "node click sets the beta #task hash");
  // Transient EMPTY payload (hub board cache rebuild): the flow detail keeps
  // its place — hash kept, timeline still rendered — instead of flashing the
  // canvas into view.
  env.setBoardResponse({ generated_at: "2025-01-04T00:00:00Z", github_configured: true, cards: [] });
  const calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-04T00:00:10Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "empty-payload refetch" });
  await new Promise((r) => setTimeout(r, 80)); // let the repaint settle
  assert.equal(findChildrenByClass(env.element("#flow-view"), "card-detail").length, 1, "detail stays open on a transient empty payload");
  assert.equal(env.location.hash, detailHash, "#task hash kept through the transient empty payload");
  assert.ok(!flowCanvas(env).length, "canvas stays unmounted while the detail is open");
  // A NON-EMPTY payload that still lacks issue:8: fall back to the canvas.
  const fx = flowBoardFixture();
  fx.cards = fx.cards.filter((c) => !(c.repo === "beta/repo" && c.issue_number === 8));
  env.setBoardResponse(fx);
  const calls2 = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-04T00:00:15Z" });
  await waitFor(() => flowCanvas(env).length === 1 && findChildrenByClass(env.element("#flow-view"), "card-detail").length === 0, { what: "canvas restored" });
  assert.equal(env.location.hash, "", "stale #task hash cleared on the flow fallback");
  assert.ok(flowNodeEls(env).length >= 1, "flow nodes back after the fallback");
});

// ────────────────────────────────────────── resource metrics (issue #89)
const GiB = 1 << 30;
const MiB = 1 << 20;

const liveMetricsRecords = [
  { v: 1, ts: "2025-01-01T00:00:00Z", cpu_usec: 1000000, throttled_usec: 300000, mem_bytes: Math.round(2.9 * GiB), mem_limit: Math.round(4.0 * GiB), mem_peak: Math.round(2.9 * GiB), disk_used: Math.round(1.6 * GiB), disk_limit: Math.round(8.0 * GiB), pids: 10, threads: 24, top_procs: [{ name: "node", cpu_usec: 900000, mem_bytes: Math.round(1.2 * GiB) }] },
  { v: 1, ts: "2025-01-01T00:00:05Z", cpu_usec: 3000000, throttled_usec: 800000, mem_bytes: Math.round(3.2 * GiB), mem_limit: Math.round(4.0 * GiB), mem_peak: Math.round(3.2 * GiB), disk_used: Math.round(1.8 * GiB), disk_limit: Math.round(8.0 * GiB), pids: 12, threads: 34, top_procs: [{ name: "node", cpu_usec: 2200000, mem_bytes: Math.round(1.9 * GiB) }] },
];

test("live session polls /s/{id}/api/metrics and renders a formatted chip with CPU delta and warn highlight", async () => {
  const env = await bootApp({ metricsRecords: liveMetricsRecords });
  await waitFor(() => env.metricsCalls().length >= 1 && env.element("#f-metrics").hidden === false, { what: "live metrics chip" });
  const chip = env.element("#f-metrics");
  assert.equal(chip.hidden, false);
  assert.match(chip.textContent, /CPU 40%/, `chip shows CPU delta (40%): ${chip.textContent}`);
  assert.match(chip.textContent, /MEM 3\.2Gi\/4\.0Gi/);
  assert.match(chip.textContent, /DISK 1\.8Gi\/8\.0Gi/);
  assert.match(chip.textContent, /12p$/);
  assert.equal(chip.classList.contains("warn"), true, "mem/limit 0.8 triggers .warn");
  assert.equal(chip.classList.contains("fail"), false);
});

test("live metrics chip reaches the .fail highlight at >=90% of the limit", async () => {
  const recs = liveMetricsRecords.map((r) => ({ ...r, mem_bytes: Math.round(3.7 * GiB) }));
  const env = await bootApp({ metricsRecords: recs });
  await waitFor(() => env.metricsCalls().length >= 1 && env.element("#f-metrics").hidden === false, { what: "live metrics chip" });
  const chip = env.element("#f-metrics");
  assert.equal(chip.classList.contains("fail"), true, "mem/limit 0.925 triggers .fail");
  assert.equal(chip.classList.contains("warn"), false);
});

test("live metrics polling stops when switching to the factory view", async () => {
  const env = await bootApp({ metricsRecords: liveMetricsRecords });
  await waitFor(() => env.metricsCalls().length >= 1 && env.element("#f-metrics").hidden === false, { what: "live metrics chip" });
  const callsAtSwitch = env.metricsCalls().length;
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(env.element("#f-metrics").hidden, true, "chip hidden in the factory view");
  assert.equal(env.metricsCalls().length, callsAtSwitch, "no poll requests after leaving the sessions view");
  assert.equal(env.element("#metrics-popover").hidden, true);
});

test("404 on /s/{id}/api/metrics fails open — chip stays hidden and polling stops", async () => {
  const env = await bootApp({ metricsStatus: 404 });
  await waitFor(() => env.metricsCalls().length >= 1, { what: "first metrics poll" });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(env.element("#f-metrics").hidden, true);
  assert.equal(env.metricsCalls().length, 1, "polling stops after a 404");
});

test("archived session renders the resource_summary chip and lazily fetches the popover", async () => {
  const env = await bootApp({
    metaOverride: {
      running: false,
      status: "closed",
      resource_summary: { cpu_sec: 42.1, throttled_sec: 2.3, peak_mem_bytes: Math.round(1.4 * GiB), peak_disk_bytes: Math.round(1.8 * GiB), peak_pids: 18, peak_threads: 30 },
    },
    archivedMetricsSamples: [
      { v: 1, ts: "2025-01-01T00:00:00Z", cpu_usec: 1000000, throttled_usec: 200000, mem_bytes: Math.round(1.1 * GiB), mem_limit: Math.round(4.0 * GiB), mem_peak: Math.round(1.4 * GiB), disk_used: Math.round(1.7 * GiB), disk_limit: Math.round(8.0 * GiB), pids: 15, threads: 26, top_procs: [{ name: "agent", cpu_usec: 800000, mem_bytes: Math.round(0.9 * GiB) }] },
      { v: 1, ts: "2025-01-01T00:00:05Z", cpu_usec: 3000000, throttled_usec: 500000, mem_bytes: Math.round(1.4 * GiB), mem_limit: Math.round(4.0 * GiB), mem_peak: Math.round(1.4 * GiB), disk_used: Math.round(1.8 * GiB), disk_limit: Math.round(8.0 * GiB), pids: 18, threads: 30, top_procs: [{ name: "agent", cpu_usec: 2000000, mem_bytes: Math.round(1.3 * GiB) }] },
    ],
  });
  // boot does not issue archived metrics fetches — only the chip click does.
  assert.equal(env.archivedMetricsCalls().length, 0);
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "archived summary chip" });
  const chip = env.element("#f-metrics");
  assert.equal(chip.classList.contains("warn"), false);
  assert.equal(chip.classList.contains("fail"), false);
  assert.match(chip.textContent, /peak 1\.4Gi/);
  assert.match(chip.textContent, /42\.1s CPU/);
  assert.match(chip.textContent, /18p$/);

  chip.click();
  await waitFor(() => env.element("#metrics-popover").hidden === false, { what: "metrics popover" });
  assert.equal(env.archivedMetricsCalls().length, 1, "lazily fetched archived metrics on chip click");

  env.document._fire("keydown", { key: "Escape", preventDefault() {} });
  assert.equal(env.element("#metrics-popover").hidden, true, "Escape dismisses the popover");
  assert.equal(env.abortCalls().length, 0, "Escape does not abort");
});

test("archived popover fetch failing (404) fails open and leaves the popover hidden", async () => {
  const env = await bootApp({
    metaOverride: {
      running: false,
      status: "closed",
      resource_summary: { cpu_sec: 42.1, throttled_sec: 2.3, peak_mem_bytes: Math.round(1.4 * GiB), peak_disk_bytes: Math.round(1.8 * GiB), peak_pids: 18, peak_threads: 30 },
    },
    archivedMetricsStatus: 404,
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "archived summary chip" });
  env.element("#f-metrics").click();
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(env.element("#metrics-popover").hidden, true);
});

// Sparkline fixtures for the archived-popover time-series (issue #140).
// Four samples at 5s cadence; sample #3 resets the cpu_usec/throttled_usec
// counters to exercise the foldMetricsSamples reset handling.
const sparkSamples = [
  { v: 1, ts: "2025-01-01T00:00:00Z", cpu_usec: 5000000, throttled_usec: 100000, mem_bytes: Math.round(1.0 * GiB), mem_limit: Math.round(4.0 * GiB), mem_peak: Math.round(1.4 * GiB), disk_used: 0, disk_limit: 0, pids: 10, threads: 15, top_procs: [] },
  { v: 1, ts: "2025-01-01T00:00:05Z", cpu_usec: 35000000, throttled_usec: 3000000, mem_bytes: Math.round(1.2 * GiB), mem_limit: Math.round(4.0 * GiB), mem_peak: Math.round(1.4 * GiB), disk_used: 0, disk_limit: 0, pids: 12, threads: 18, top_procs: [] },
  { v: 1, ts: "2025-01-01T00:00:10Z", cpu_usec: 2000000, throttled_usec: 50000, mem_bytes: Math.round(1.3 * GiB), mem_limit: Math.round(4.0 * GiB), mem_peak: Math.round(1.4 * GiB), disk_used: 0, disk_limit: 0, pids: 14, threads: 20, top_procs: [] },
  { v: 1, ts: "2025-01-01T00:00:15Z", cpu_usec: 27000000, throttled_usec: 2600000, mem_bytes: Math.round(1.4 * GiB), mem_limit: Math.round(4.0 * GiB), mem_peak: Math.round(1.4 * GiB), disk_used: 0, disk_limit: 0, pids: 18, threads: 30, top_procs: [] },
];

const sparkMeta = {
  running: false,
  status: "closed",
  resource_summary: { cpu_sec: 42.1, throttled_sec: 2.3, peak_mem_bytes: Math.round(1.4 * GiB), peak_disk_bytes: Math.round(1.8 * GiB), peak_pids: 18, peak_threads: 30 },
};

test("archived popover renders CPU/memory/throttling sparklines for a multi-sample series", async () => {
  const env = await bootApp({ metaOverride: sparkMeta, archivedMetricsSamples: sparkSamples });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "archived summary chip" });
  env.element("#f-metrics").click();
  await waitFor(() => env.element("#metrics-popover").hidden === false, { what: "metrics popover" });

  const sparks = findChildrenByClass(env.element("#metrics-popover"), "metrics-spark");
  assert.equal(sparks.length, 3, "one sparkline each for CPU %, Memory and Throttling %");
  // 4 samples -> 3 per-interval points per sparkline; a counter reset must
  // not drop the interval (it folds as the current value).
  for (const [i, sp] of sparks.entries()) {
    assert.equal(sp.tagName, "SVG", `sparkline ${i} is an <svg>`);
    const poly = sp.children.find((c) => c instanceof FakeElement && c.tagName === "POLYLINE");
    assert.ok(poly, `sparkline ${i} contains a <polyline>`);
    const pts = String(poly.getAttribute("points") || "").trim().split(/\s+/).filter(Boolean);
    assert.equal(pts.length, 3, `sparkline ${i} plots one point per interval`);
  }
  const rows = findChildrenByClass(env.element("#metrics-popover"), "metrics-spark-row");
  assert.deepEqual(rows.map((r) => r.children[0].textContent), ["CPU %", "Memory", "Throttling %"]);
});

test("archived popover renders no sparklines for a single-sample series", async () => {
  const env = await bootApp({ metaOverride: sparkMeta, archivedMetricsSamples: [sparkSamples[0]] });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "archived summary chip" });
  env.element("#f-metrics").click();
  await waitFor(() => findChildrenByClass(env.element("#metrics-popover"), "metrics-row").length > 0, { what: "popover summary rows" });
  assert.equal(env.element("#metrics-popover").hidden, false, "summary-only rows still render");
  assert.equal(findChildrenByClass(env.element("#metrics-popover"), "metrics-spark").length, 0, "one sample -> no sparklines");
});

test("archived popover renders no sparklines when only a summary is available", async () => {
  const env = await bootApp({ metaOverride: sparkMeta, archivedMetricsSamples: [] });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "archived summary chip" });
  env.element("#f-metrics").click();
  await waitFor(() => findChildrenByClass(env.element("#metrics-popover"), "metrics-row").length > 0, { what: "popover summary rows" });
  assert.equal(env.element("#metrics-popover").hidden, false, "summary rows still render without samples");
  assert.equal(findChildrenByClass(env.element("#metrics-popover"), "metrics-spark").length, 0, "zero samples -> no sparklines");
});

test("pollMetrics ignores a stale response after switching sessions mid-flight", async () => {
  const env = await bootApp({
    metricsRecords: liveMetricsRecords,
    holdMetrics: true,
    secondMeta: { session_id: "sess_2", session_name: "second", running: false, status: "active", session_kind: "review" },
  });
  await waitFor(() => env.metricsCalls().length >= 1, { what: "live metrics fetch in flight" });
  assert.equal(vm.runInContext("H.currentId", env.context), "sess_1");

  // Switch to the archived second session while the live metrics fetch is in flight.
  vm.runInContext("selectSession('sess_2', true)", env.context);
  await waitFor(() => vm.runInContext("H.currentId", env.context) === "sess_2", { what: "second session selected" });

  env.releaseMetrics();
  await new Promise((r) => setTimeout(r, 50));

  assert.equal(vm.runInContext("H.currentId", env.context), "sess_2", "still on the second session");
  // The second session is an archived automated CI run: it may show its own
  // uptime chip (issue #228), but never session A's live metrics.
  const chipText = env.element("#f-metrics").textContent;
  assert.ok(!chipText.includes("MEM"), "chip must not paint session A's live metrics under session B");
  assert.ok(!chipText.includes("CPU "), "chip must not paint session A's live CPU under session B");
  assert.equal(vm.runInContext("lastLiveRecords", env.context), null, "stale response must not overwrite lastLiveRecords");
});

test("openArchivedMetricsPopover ignores a stale response after switching sessions mid-flight", async () => {
  const env = await bootApp({
    metaOverride: {
      running: false,
      status: "closed",
      resource_summary: { cpu_sec: 42.1, throttled_sec: 2.3, peak_mem_bytes: Math.round(1.4 * GiB), peak_disk_bytes: Math.round(1.8 * GiB), peak_pids: 18, peak_threads: 30 },
    },
    archivedMetricsSamples: [
      { v: 1, ts: "2025-01-01T00:00:00Z", cpu_usec: 1000000, throttled_usec: 200000, mem_bytes: Math.round(1.1 * GiB), mem_limit: Math.round(4.0 * GiB), mem_peak: Math.round(1.4 * GiB), disk_used: Math.round(1.7 * GiB), disk_limit: Math.round(8.0 * GiB), pids: 15, threads: 26, top_procs: [{ name: "agent", cpu_usec: 800000, mem_bytes: Math.round(0.9 * GiB) }] },
    ],
    holdArchivedMetrics: true,
    secondMeta: { session_id: "sess_2", session_name: "second", running: false, status: "active", session_kind: "review" },
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "archived summary chip" });

  env.element("#f-metrics").click();
  await waitFor(() => env.archivedMetricsCalls().length >= 1, { what: "archived metrics fetch in flight" });

  // Switch to the second session while the archived metrics fetch is in flight.
  vm.runInContext("selectSession('sess_2', true)", env.context);
  await waitFor(() => vm.runInContext("H.currentId", env.context) === "sess_2", { what: "second session selected" });

  env.releaseArchivedMetrics();
  await new Promise((r) => setTimeout(r, 50));

  assert.equal(vm.runInContext("H.currentId", env.context), "sess_2", "still on the second session");
  assert.equal(env.element("#metrics-popover").hidden, true, "stale response must not render the popover");
  assert.equal(env.element("#metrics-popover").textContent, "", "popover must not show session A's samples");
});

test("loadLatestAssistantText flushes the session before reading the transcript", async () => {
  const env = await bootApp();
  env.calls.length = 0;
  await env.context.loadLatestAssistantText(env.meta.session_id);
  const flushIdx = env.calls.findIndex((c) => c.url === `/s/${env.meta.session_id}/api/flush` && c.method === "POST");
  const transcriptIdx = env.calls.findIndex((c) => c.url === `/api/sessions/${env.meta.session_id}/transcript` && c.method === "GET");
  assert.ok(flushIdx !== -1, "expected a POST /s/{id}/api/flush before reading the transcript");
  assert.ok(transcriptIdx === flushIdx + 1, `transcript fetch must follow the flush (calls=${JSON.stringify(env.calls)})`);
});

test("loadLatestAssistantText falls through to the transcript fetch when flush fails", async () => {
  const env = await bootApp();
  const originalFetch = env.context.fetch;
  let flushCalls = 0;
  env.context.fetch = async (url, opts = {}) => {
    if (url === `/s/${env.meta.session_id}/api/flush`) {
      flushCalls++;
      return { ok: false, status: 503, statusText: "Service Unavailable", json: async () => ({ error: "session store not configured" }) };
    }
    return originalFetch(url, opts);
  };
  const text = await env.context.loadLatestAssistantText(env.meta.session_id);
  assert.equal(flushCalls, 1, "expected exactly one flush attempt");
  const transcript = env.calls.find((c) => c.url === `/api/sessions/${env.meta.session_id}/transcript`);
  assert.ok(transcript, "transcript fetch must still happen after a failed flush");
  assert.equal(text, "", "transcript body is empty in the test env, so the text is empty");
});

// ── board archive (issue #114) ──

test("closed card renders an Archive button that posts to the archive endpoint", async () => {
  const card = {
    repo: "owner/repo",
    issue_number: 21,
    issue: { number: 21, state: "closed", closed_at: "2025-01-02T00:00:00Z", labels: [], html_url: "https://github.com/owner/repo/issues/21" },
    pr_number: 0, pr: null, checks: [], main_build: null, policy: null,
    sessions: [{ session_id: "sess_arch1", session_name: "arch-1", session_kind: "interactive", status: "closed", updated_at: "2025-01-02T00:00:00Z" }],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({ meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const archiveBtn = findButtonByText(env.element("#board"), "Archive");
  assert.ok(archiveBtn, "expected an Archive button on the closed card");
  archiveBtn.click();
  await waitFor(() => env.archiveCalls().length >= 1, { what: "archive POST" });
  assert.equal(env.archiveCalls()[0].url, "/api/sessions/sess_arch1/archive");
  assert.equal(env.archiveCalls()[0].method, "POST");
});

test("archived sessions are hidden by default and visible under the archived filter", async () => {
  const card = {
    repo: "owner/repo",
    issue_number: 22,
    issue: { number: 22, state: "closed", closed_at: "2025-01-02T00:00:00Z", labels: [], html_url: "https://github.com/owner/repo/issues/22" },
    pr_number: 0, pr: null, checks: [], main_build: null, policy: null,
    sessions: [
      { session_id: "sess_live1", session_name: "live-1", session_kind: "interactive", status: "active", updated_at: "2025-01-03T00:00:00Z" },
      { session_id: "sess_arch2", session_name: "old-1", session_kind: "interactive", status: "closed", archived: true, archived_at: "2025-01-02T00:00:00Z", updated_at: "2025-01-02T00:00:00Z" },
    ],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({ meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });

  const defaultText = textTree(env.element("#board"));
  assert.ok(defaultText.includes("live-1"), "non-archived session stays visible");
  assert.ok(!defaultText.includes("old-1"), "archived session must be hidden by default");

  const stateSel = findChildrenByClass(env.element("#board"), "board-filter-state")[0];
  stateSel.value = "archived";
  stateSel._fire("change");
  await waitFor(() => textTree(env.element("#board")).includes("old-1"), { what: "archived session under the archived filter" });

  const archivedText = textTree(env.element("#board"));
  assert.ok(!archivedText.includes("live-1"), "non-archived session hidden in the archived view");
});

test("all-archived cards are hidden by default and unarchive restores the card", async () => {
  const card = {
    repo: "owner/repo",
    issue_number: 23,
    issue: { number: 23, state: "closed", closed_at: "2025-01-02T00:00:00Z", labels: [], html_url: "https://github.com/owner/repo/issues/23" },
    pr_number: 0, pr: null, checks: [], main_build: null, policy: null,
    sessions: [{ session_id: "sess_arch3", session_name: "gone-1", session_kind: "interactive", status: "closed", archived: true, archived_at: "2025-01-02T00:00:00Z", updated_at: "2025-01-02T00:00:00Z" }],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({ meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-filter-state").length === 1, { what: "filter bar" });
  assert.equal(findChildrenByClass(env.element("#board"), "board-card").length, 0, "all-archived card hidden by default");

  const stateSel = findChildrenByClass(env.element("#board"), "board-filter-state")[0];
  stateSel.value = "archived";
  stateSel._fire("change");
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "archived card under filter" });

  const unarchiveBtn = findButtonByText(env.element("#board"), "Unarchive");
  assert.ok(unarchiveBtn, "expected an Unarchive button in the archived view");
  unarchiveBtn.click();
  await waitFor(() => env.archiveCalls().length >= 1, { what: "unarchive POST" });
  assert.equal(env.archiveCalls()[0].url, "/api/sessions/sess_arch3/unarchive");
  assert.equal(env.archiveCalls()[0].method, "POST");
});



test("archived write-branch WIP session does not trigger Resume WIP in the default view", async () => {
  const card = {
    ...boardWipCard,
    sessions: [
      { session_id: "sess_live_live", session_name: "live-1", session_kind: "interactive", status: "active", updated_at: "2025-01-03T01:00:00Z" },
      { session_id: "sess_wip_arch", session_name: "worker-wip-arch", session_kind: "write-branch", status: "closed", run_id: "999", has_wip_patch: true, archived: true, archived_at: "2025-01-02T00:00:00Z", updated_at: "2025-01-03T00:00:00Z" },
    ],
  };
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const cardEl = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.equal(findButtonByText(cardEl, "Resume WIP"), null, "archived write-branch WIP must not trigger Resume WIP");
});

test("archived in-flight write-branch session does not disable Solve as Solving…", async () => {
  const card = {
    repo: "owner/repo",
    issue_number: 26,
    issue: { number: 26, state: "open", closed_at: "", labels: [], html_url: "https://github.com/owner/repo/issues/26" },
    pr_number: 0,
    pr: null,
    checks: [],
    main_build: null,
    policy: null,
    sessions: [
      { session_id: "sess_live_inflight", session_name: "live-2", session_kind: "interactive", status: "closed", updated_at: "2025-01-03T01:00:00Z" },
      { session_id: "sess_wb_arch", session_name: "wb-arch", session_kind: "write-branch", status: "needs-attention", archived: true, archived_at: "2025-01-02T00:00:00Z", updated_at: "2025-01-03T00:00:00Z" },
    ],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const cardEl = findChildrenByClass(env.element("#board"), "board-card")[0];
  const solve = findButtonByText(cardEl, "Solve");
  assert.ok(solve, "Solve button present (issue open)");
  assert.equal(solve.disabled, false, "Solve must stay enabled with only an archived in-flight write-branch session");
  assert.equal(findButtonByText(cardEl, "Solving…"), null, "no Solving… button for an archived in-flight session");
});

test("archived planner session does not offer Submit as Issue or Link Issue", async () => {
  const card = {
    repo: "owner/repo",
    issue_number: 0,
    issue: null,
    pr_number: 0,
    pr: null,
    checks: [],
    main_build: null,
    policy: null,
    sessions: [
      { session_id: "sess_live_planner", session_name: "live-3", session_kind: "interactive", status: "closed", updated_at: "2025-01-03T01:00:00Z" },
      { session_id: "sess_planner_arch", session_name: "planner-arch", session_kind: "planner", status: "closed", issue_number: 0, archived: true, archived_at: "2025-01-02T00:00:00Z", updated_at: "2025-01-03T00:00:00Z" },
    ],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });
  const cardEl = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.equal(findButtonByText(cardEl, "Submit as Issue"), null, "archived planner session must not trigger Submit as Issue");
  assert.equal(findButtonByText(cardEl, "Link Issue #"), null, "archived planner session must not trigger Link Issue");
});

test("archived active session does not mark the card live", async () => {
  const card = {
    repo: "owner/repo",
    issue_number: 27,
    issue: { number: 27, state: "closed", closed_at: "2025-01-02T00:00:00Z", labels: [], html_url: "https://github.com/owner/repo/issues/27" },
    pr_number: 0,
    pr: null,
    checks: [],
    main_build: null,
    policy: null,
    sessions: [{ session_id: "sess_arch_active", session_name: "arch-active-1", session_kind: "interactive", status: "active", archived: true, archived_at: "2025-01-02T00:00:00Z", updated_at: "2025-01-02T00:00:00Z" }],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({ meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  env.element("#view-factory").click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-filter-state").length === 1, { what: "filter bar" });
  assert.equal(findChildrenByClass(env.element("#board"), "board-card").length, 0, "all-archived card hidden by default");

  const stateSel = findChildrenByClass(env.element("#board"), "board-filter-state")[0];
  stateSel.value = "archived";
  stateSel._fire("change");
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "archived card under filter" });
  const cardEl = findChildrenByClass(env.element("#board"), "board-card")[0];
  assert.equal((cardEl.className || "").includes(" live"), false, "archived active session must not mark the card live");
});

test("archived needs-attention session does not match the Needs Human filter", async () => {
  const card = {
    repo: "zeta/repo",
    issue_number: 30,
    issue: { number: 30, title: "Filter check", state: "open", closed_at: "", labels: [], html_url: "https://github.com/zeta/repo/issues/30" },
    pr_number: 0,
    pr: null,
    checks: [],
    main_build: null,
    policy: null,
    sessions: [
      { session_id: "sess_live_closed", session_name: "live-closed-1", session_kind: "interactive", status: "closed", updated_at: "2025-01-03T01:00:00Z" },
      { session_id: "sess_arch_needs", session_name: "arch-needs-1", session_kind: "interactive", status: "needs-attention", archived: true, archived_at: "2025-01-02T00:00:00Z", updated_at: "2025-01-02T00:00:00Z" },
    ],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });

  const stateSel = findChildrenByClass(env.element("#board"), "board-filter-state")[0];
  stateSel.value = "needs-human";
  stateSel._fire("change");
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 0, { what: "needs-human filter with only an archived needs-attention session" });
});

test("archived active session does not keep a closed card out of Merged / Closed", async () => {
  const card = {
    repo: "zeta/repo",
    issue_number: 0,
    issue: null,
    pr_number: 42,
    pr: null,
    checks: [],
    main_build: null,
    policy: null,
    sessions: [
      { session_id: "sess_live_closed2", session_name: "live-closed-2", session_kind: "interactive", status: "closed", updated_at: "2025-01-03T01:00:00Z" },
      { session_id: "sess_arch_active2", session_name: "arch-active-2", session_kind: "interactive", status: "active", archived: true, archived_at: "2025-01-02T00:00:00Z", updated_at: "2025-01-02T00:00:00Z" },
    ],
    stats: { tokens: {}, tool_calls: 1, review_sessions: 0, fix_sessions: 0, wakeups: 0 },
  };
  const env = await bootApp({ storedView: "factory", meResponse: wipMe, boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [card] } });
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "board card" });

  const stateSel = findChildrenByClass(env.element("#board"), "board-filter-state")[0];
  stateSel.value = "closed";
  stateSel._fire("change");
  await waitFor(() => findChildrenByClass(env.element("#board"), "board-card").length === 1, { what: "closed filter with only an archived active session" });
});

test("fork modal shows rescued WIP patch note only when the source has one", async () => {
  const env = await bootApp();
  vm.runInContext("openForkModal({ session_id: 'sess_1', session_name: 's', size: 'small', has_wip_patch: true, model_config: {} })", env.context);
  assert.equal(env.element("#fm-wip-note").hidden, false, "note visible when has_wip_patch");
  vm.runInContext("openForkModal({ session_id: 'sess_1', session_name: 's', size: 'small', model_config: {} })", env.context);
  assert.equal(env.element("#fm-wip-note").hidden, true, "note hidden without has_wip_patch");
});

// ────────────────────────────────────────── thinking-level chip + Shift+Tab (#143)

const FAKE_PI_LEVELS = ["off", "minimal", "low", "medium", "high"];
const REASONING_STATE = {
  isStreaming: false,
  model: { id: "model-alpha", provider: "fake", name: "model-alpha" },
  thinkingLevel: "medium",
};

function bootThinkingEnv(opts = {}) {
  return bootApp({ cmdState: REASONING_STATE, thinkingLevels: FAKE_PI_LEVELS, ...opts });
}

const cycleCalls = (env) => env.calls.filter((c) => c.body && c.body.type === "cycle_thinking_level");

test("clicking the thinking chip opens the level menu; picking a level sends set_thinking_level", async () => {
  const env = await bootThinkingEnv();
  // The test harness never fires EventSource onopen, so kick the stats
  // refresh (get_state + paintFooter) with a session event.
  env.fireSessionEvent({ type: "agent_settled" });
  await waitFor(() => env.element("#f-thinking").textContent !== "", { what: "thinking chip painted" });
  assert.equal(env.element("#f-thinking").textContent, "◇ medium");

  env.element("#f-thinking").click();
  const menu = env.element("#menu");
  await waitFor(() => menu.hidden === false && menu.children.length === FAKE_PI_LEVELS.length, { what: "thinking level menu" });

  const optFor = (label) => menu.children.find((o) => o.children[0] && o.children[0].textContent === label);
  assert.ok(optFor("medium").classList.contains("cur"), "current level marked");
  const high = optFor("high");
  assert.ok(high, "high option present");

  high.onclick();
  assert.equal(menu.hidden, true, "menu closes on pick");
  await waitFor(() => env.calls.some((c) => c.body && c.body.type === "set_thinking_level"), { what: "set_thinking_level call" });
  const picks = env.calls.filter((c) => c.body && c.body.type === "set_thinking_level");
  assert.equal(picks.length, 1);
  assert.ok(picks[0].url.endsWith("/api/cmd"));
  assert.equal(picks[0].body.level, "high");
});

test("blank thinking chip (non-reasoning model) does not open the level menu", async () => {
  const env = await bootThinkingEnv({
    cmdState: {
      isStreaming: false,
      model: { id: "model-beta", provider: "fake", name: "model-beta", reasoning: false },
      thinkingLevel: "off",
    },
  });
  env.fireSessionEvent({ type: "agent_settled" });
  await waitFor(() => env.calls.some((c) => c.body && c.body.type === "get_state"), { what: "state fetch" });
  await new Promise((r) => setTimeout(r, 250));
  assert.equal(env.element("#f-thinking").textContent, "", "chip blanked for non-reasoning model");
  env.element("#f-thinking").click();
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(env.element("#menu").hidden, true, "menu stays closed");
});

test("Shift+Tab outside form controls cycles the thinking level", async () => {
  const env = await bootThinkingEnv();
  let prevented = false;
  env.document._fire("keydown", { key: "Tab", shiftKey: true, target: env.document.body, preventDefault() { prevented = true; } });
  assert.equal(prevented, true, "preventDefault called");
  await waitFor(() => cycleCalls(env).length >= 1, { what: "cycle_thinking_level call" });
  assert.ok(cycleCalls(env)[0].url.endsWith("/api/cmd"));
});

test("Shift+Tab while the composer is focused does not cycle or preventDefault", async () => {
  const env = await bootThinkingEnv();
  const input = env.element("#input");
  input.tagName = "TEXTAREA";
  let prevented = false;
  env.document._fire("keydown", { key: "Tab", shiftKey: true, target: input, preventDefault() { prevented = true; } });
  assert.equal(prevented, false, "preventDefault not called in the composer");
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(cycleCalls(env).length, 0, "no cycle_thinking_level while typing");
});

test("Shift+Tab while a footer chip (button) is focused does not cycle or preventDefault", async () => {
  const env = await bootThinkingEnv();
  const chip = env.element("#f-model");
  chip.tagName = "BUTTON";
  let prevented = false;
  env.document._fire("keydown", { key: "Tab", shiftKey: true, target: chip, preventDefault() { prevented = true; } });
  assert.equal(prevented, false, "preventDefault not called on a button chip");
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(cycleCalls(env).length, 0, "no cycle_thinking_level from a focused chip");
});

test("Shift+Tab on a focusable element (tabIndex) does not cycle or preventDefault", async () => {
  const env = await bootThinkingEnv();
  const focusable = env.element("#some-widget");
  focusable.tabIndex = 0;
  let prevented = false;
  env.document._fire("keydown", { key: "Tab", shiftKey: true, target: focusable, preventDefault() { prevented = true; } });
  assert.equal(prevented, false, "preventDefault not called on a focusable element");
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(cycleCalls(env).length, 0, "no cycle_thinking_level from a focusable element");
});

test("Shift+Tab in the factory view does not cycle the thinking level", async () => {
  const env = await bootApp({ storedView: "factory" });
  let prevented = false;
  env.document._fire("keydown", { key: "Tab", shiftKey: true, target: env.document.body, preventDefault() { prevented = true; } });
  assert.equal(prevented, false, "preventDefault not called in the factory view");
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(cycleCalls(env).length, 0, "no cycle_thinking_level in the factory view");
});

// ── metrics view (issue #142) ──

function metricsFixtureSessions() {
  const now = Date.now();
  const iso = (msAgo) => new Date(now - msAgo).toISOString();
  return [
    {
      session_id: "m1", session_name: "rev-a", session_kind: "review", repo: "owner/repo", status: "closed",
      updated_at: iso(3600e3),
      tokens: { input: 100, output: 50, cacheRead: 300, cacheWrite: 20 },
      model_config: { provider: "anthropic", modelId: "claude-x" },
      resource_summary: { cpu_sec: 10, throttled_sec: 5, peak_mem_bytes: 1000000000 },
      end_reason: "timeout",
    },
    {
      session_id: "m2", session_name: "rev-b", session_kind: "review", repo: "other/repo", status: "closed",
      updated_at: iso(3600e3),
      tokens: { input: 400, output: 100 },
      model_config: { provider: "openai", modelId: "gpt-y" },
      resource_summary: { cpu_sec: 30, throttled_sec: 3, peak_mem_bytes: 2000000000 },
      end_reason: "completed",
      has_wip_patch: true,
    },
    {
      session_id: "m3", session_name: "plan-a", session_kind: "planner", repo: "owner/repo", status: "closed",
      updated_at: iso(3600e3),
      tokens: { input: 50 },
      end_reason: "",
    },
    {
      session_id: "m4", session_name: "old-run", session_kind: "interactive", repo: "old/repo", status: "closed",
      updated_at: iso(40 * 86400e3),
      resource_summary: { cpu_sec: 500, throttled_sec: 0, peak_mem_bytes: 8000000000 },
      end_reason: "completed",
    },
  ];
}

const metricsFunnelBoard = {
  generated_at: "2025-01-04T00:00:00Z",
  github_configured: true,
  cards: [
    { repo: "owner/repo", pr_number: 11, pr: { number: 11, state: "merged", merged: true }, stats: { review_sessions: 2, fix_sessions: 0 } },
    { repo: "owner/repo", pr_number: 12, pr: { number: 12, state: "merged", merged: true }, stats: { review_sessions: 4, fix_sessions: 2 } },
    { repo: "owner/repo", pr_number: 13, pr: { number: 13, state: "open", merged: false }, stats: { review_sessions: 1, fix_sessions: 0 } },
    { repo: "owner/repo", issue_number: 5, stats: { review_sessions: 0, fix_sessions: 0 } },
  ],
};

test("metrics view renders tokens/cache, compute, and funnel panels with correct aggregates", async () => {
  const env = await bootApp({
    storedView: "metrics",
    sessionsList: metricsFixtureSessions(),
    boardResponse: metricsFunnelBoard,
  });
  assert.equal(env.element("#tb-title").textContent, "");
  assert.equal(env.element("#metrics").hidden, false);
  assert.equal(env.element("#board").hidden, true);
  assert.equal(env.element("#scroll").hidden, true);
  assert.equal(env.element("#bottom").hidden, true);
  await waitFor(() => findChildrenByClass(env.element("#metrics"), "metrics-panel").length === 4, { what: "three metrics panels" });

  const text = textTree(env.element("#metrics"));
  assert.ok(text.includes("metrics — 4 of 4 sessions"), `header count, got: ${text}`);

  // Tokens & cache: totals 550 in / 150 out / 300 cacheRead / 20 cacheWrite
  // → 1.0k total; cache hit 300 / (550 + 300) = 35%.
  assert.ok(text.includes("1.0k tokens"), `total tokens, got: ${text}`);
  assert.ok(text.includes("cache hit 35%"), `cache-hit ratio, got: ${text}`);
  assert.ok(text.includes("anthropic/claude-x"), "model grouping by provider/modelId");
  assert.ok(text.includes("openai/gpt-y"));
  assert.ok(text.includes("970"), "review-kind token subtotal");
  assert.ok(text.includes("520"), "owner/repo token subtotal");

  // Compute & right-sizing: review kind mem median 1.4GiB / p95 1.8GiB,
  // cpu median 20s / p95 29s, throttle median 30% / p95 48%. m3 (planner)
  // has no resource summary and is skipped.
  assert.ok(text.includes("1.4GiB"), `mem median, got: ${text}`);
  assert.ok(text.includes("1.8GiB"), `mem p95, got: ${text}`);
  assert.ok(text.includes("20s") && text.includes("29s"), `cpu med/p95, got: ${text}`);
  assert.ok(text.includes("30%") && text.includes("48%"), `throttle med/p95, got: ${text}`);
  assert.ok(text.includes("7.5GiB") && text.includes("500s"), "interactive kind profile from m4");

  // Factory funnel: 2 merged of 3 PR cards; medians 2/0; first-pass 1/2;
  // one WIP rescue; end reasons grouped raw.
  assert.ok(text.includes("2 merged PRs of 3 cards"), `merged count, got: ${text}`);
  assert.ok(text.includes("median review/fix sessions per PR card: 2 / 0"), `medians, got: ${text}`);
  assert.ok(text.includes("first-pass approval: 50%"), `first-pass rate, got: ${text}`);
  assert.ok(text.includes("WIP-patch rescues: 1"), `wip rescues, got: ${text}`);
  assert.ok(text.includes("timeout") && text.includes("completed") && text.includes("(none)"), `end reasons, got: ${text}`);
});

test("metrics view renders the empty state with zero sessions", async () => {
  const env = await bootApp({ storedView: "metrics", sessionsList: [], boardResponse: metricsFunnelBoard });
  await waitFor(() => textTree(env.element("#metrics")).includes("No sessions yet."), { what: "empty state" });
  assert.equal(findChildrenByClass(env.element("#metrics"), "metrics-panel").length, 0, "no panels with zero sessions");
  assert.ok(textTree(env.element("#metrics")).includes("metrics — 0 of 0 sessions"));
});

test("metrics Estimated cost panel derives LLM $/Compute $ from settings rates (issue #872)", async () => {
  const env = await bootApp({
    storedView: "metrics",
    sessionsList: metricsFixtureSessions(),
    boardResponse: metricsFunnelBoard,
    costRatesResponse: {
      success: true,
      cost_rates: {
        models: { default: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 } },
        compute: { cpuPerHour: 0.05, gbPerHour: 0.005 },
      },
    },
  });
  await waitFor(
    () => textTree(env.element("#metrics")).includes("Estimated cost"),
    { what: "estimated cost panel" },
  );
  const text = textTree(env.element("#metrics"));
  assert.ok(text.includes("LLM $"), `LLM rollup line, got: ${text}`);
  assert.ok(text.includes("Compute $"), `compute rollup line, got: ${text}`);
  assert.ok(text.includes("#settings rates"), "panel attributes the rates to #settings");
});

test("metrics Estimated cost panel sorts card rows by numeric total, not formatted text (issue #878 review)", async () => {
  // $9.50 vs $12.30: lexicographic sort of the formatted strings would put
  // "$9.50" above "$12.3" (digit-boundary inversion); the numeric sort must
  // rank the $12.30 card first.
  const costCard = (num, tokens) => ({
    ...boardLiveCard,
    issue_number: num,
    issue: { ...boardLiveCard.issue, number: num },
    sessions: [
      { session_id: `sess_${num}`, session_name: `w${num}`, session_kind: "interactive", status: "active", updated_at: "2025-01-02T00:00:00Z", tokens },
    ],
  });
  const env = await bootApp({
    storedView: "metrics",
    sessionsList: metricsFixtureSessions(),
    boardResponse: {
      generated_at: "2025-01-04T00:00:00Z",
      github_configured: true,
      cards: [
        costCard(101, { input: 1000000, output: 433334 }), // 1M×$3/1M + 433334×$15/1M ≈ $9.50
        costCard(202, { input: 4100000, output: 0 }),      // 4.1M×$3/1M = $12.30
      ],
    },
    costRatesResponse: {
      success: true,
      cost_rates: {
        models: { default: { input: 3, output: 15, cacheRead: 0, cacheWrite: 0 } },
        compute: { cpuPerHour: 0, gbPerHour: 0 },
      },
    },
  });
  await waitFor(() => textTree(env.element("#metrics")).includes("Estimated cost"), { what: "estimated cost panel" });
  const text = textTree(env.element("#metrics"));
  const iBig = text.indexOf("owner/repo#202");
  const iSmall = text.indexOf("owner/repo#101");
  assert.ok(iBig >= 0 && iSmall >= 0, `both cost rows render, got: ${text}`);
  assert.ok(iBig < iSmall, `highest-cost row first ($12.30 before $9.50), got: ${text}`);
});

test("metrics Estimated cost panel hides the $0.00 aggregate for telemetry-less sessions (issue #891)", async () => {
  // Consistency with #881: a Metrics render whose sessions all lack
  // tokens/resource_summary must not show an all-zero "total $0.00"
  // aggregate line — only a dim placeholder.
  const rates = {
    success: true,
    cost_rates: {
      models: { default: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 } },
      compute: { cpuPerHour: 0.05, gbPerHour: 0.005 },
    },
  };
  const plain = (id) => ({
    session_id: id, session_name: `s-${id}`, session_kind: "review", repo: "owner/repo", status: "closed",
    updated_at: new Date().toISOString(),
    tokens: {},
    end_reason: "completed",
  });
  const bootCostView = (sessionsList) => bootApp({
    storedView: "metrics",
    sessionsList,
    boardResponse: metricsFunnelBoard,
    costRatesResponse: rates,
  });

  const flat = await bootCostView([plain("m1"), plain("m2")]);
  await waitFor(() => textTree(flat.element("#metrics")).includes("Estimated cost"), { what: "estimated cost panel" });
  const flatText = textTree(flat.element("#metrics"));
  assert.ok(!flatText.includes("total $0.00"), `no all-zero aggregate line, got: ${flatText}`);
  assert.ok(!/LLM \$0\.00 · Compute \$0\.00/.test(flatText), `no zero LLM/Compute rollup, got: ${flatText}`);
  // Wording is scoped to the filtered view (issue #891 review): the
  // per-card rollups come from the unfiltered /api/board payload, so an
  // unqualified claim could contradict visible costable card rows.
  assert.ok(flatText.includes("No costable session telemetry in the selected view."), `dim placeholder line scoped to the selected view, got: ${flatText}`);

  // With telemetry present, the aggregate line still renders.
  const withTelemetry = await bootCostView([
    plain("m1"),
    {
      ...plain("m2"),
      tokens: { input: 1000000, output: 0 },
      model_config: { provider: "anthropic", modelId: "claude-x" },
    },
  ]);
  await waitFor(() => textTree(withTelemetry.element("#metrics")).includes("Estimated cost"), { what: "estimated cost panel (with telemetry)" });
  const teleText = textTree(withTelemetry.element("#metrics"));
  assert.ok(teleText.includes("total $"), `aggregate total line with telemetry, got: ${teleText}`);
  assert.ok(teleText.includes("#settings rates"), "panel attributes the rates to #settings");
});

test("metrics view window + repo filters re-aggregate in place and persist", async () => {
  const env = await bootApp({
    storedView: "metrics",
    sessionsList: metricsFixtureSessions(),
    boardResponse: metricsFunnelBoard,
  });
  await waitFor(() => findChildrenByClass(env.element("#metrics"), "metrics-panel").length === 4, { what: "initial panels" });

  // Repo dropdown is built from the distinct session repos.
  const repoSel = findChildrenByClass(env.element("#metrics"), "metrics-filter-repo")[0];
  assert.ok(repoSel, "repo filter select exists");
  const repoOptions = repoSel.children.filter((c) => c instanceof FakeElement).map((o) => o.value);
  assert.deepEqual(repoOptions, ["all", "old/repo", "other/repo", "owner/repo"], "distinct sorted repo options");

  // Window 24h drops the 40-day-old session.
  const winSel = findChildrenByClass(env.element("#metrics"), "metrics-filter-window")[0];
  winSel.value = "24h";
  winSel._fire("change", { target: winSel });
  await waitFor(() => textTree(env.element("#metrics")).includes("metrics — 3 of 4 sessions"), { what: "window re-render" });

  // Repo owner/repo narrows to m1 + m3: 520 tokens, cache hit 67%, and no
  // compute summaries (both kinds lack roll-ups in this cut).
  repoSel.value = "owner/repo";
  repoSel._fire("change", { target: repoSel });
  await waitFor(() => textTree(env.element("#metrics")).includes("metrics — 2 of 4 sessions"), { what: "repo re-render" });

  const text = textTree(env.element("#metrics"));
  assert.ok(text.includes("520 tokens"), `filtered total, got: ${text}`);
  assert.ok(text.includes("cache hit 67%"), `filtered cache hit, got: ${text}`);
  const panelsText = findChildrenByClass(env.element("#metrics"), "metrics-panel").map(textTree).join(" ");
  assert.ok(!panelsText.includes("other/repo") && !panelsText.includes("old/repo"), "other repos excluded from the panels");
  assert.ok(panelsText.includes("anthropic/claude-x"), "m1 model still listed");
  assert.ok(panelsText.includes("953.7MiB") && panelsText.includes("10s"), "m1 review profile still listed");
  assert.ok(!panelsText.includes("7.5GiB"), "m4 profile excluded by the filters");
  assert.ok(panelsText.includes("WIP-patch rescues: 0"), "wip session filtered out");

  // Filters persist to localStorage and drive the in-context filter state.
  const stored = JSON.parse(env.storage.get("piworkbench.metricsFilters"));
  assert.deepEqual(stored, { window: "24h", repo: "owner/repo" });
  assert.equal(vm.runInContext("metricsFilters.window", env.context), "24h");
  assert.equal(vm.runInContext("metricsFilters.repo", env.context), "owner/repo");
});

test("view switcher reaches metrics from the factory view and back", async () => {
  const env = await bootApp({ boardResponse: metricsFunnelBoard });
  env.element("#view-factory").click();
  await waitFor(() => env.boardCalls() >= 1, { what: "board fetch" });
  env.element("#view-metrics").click();
  assert.equal(env.element("#metrics").hidden, false);
  assert.equal(env.element("#board").hidden, true);
  assert.equal(env.element("#view-metrics").classList.contains("active"), true);
  assert.equal(env.element("#view-factory").classList.contains("active"), false);
  assert.equal(env.element("#tb-title").textContent, "");
  assert.equal(env.storageView(), "metrics");
  await waitFor(() => textTree(env.element("#metrics")).includes("2 merged PRs"), { what: "metrics fetch + render" });
  env.element("#view-sessions").click();
  assert.equal(env.element("#metrics").hidden, true);
  assert.equal(env.element("#scroll").hidden, false);
  assert.equal(env.element("#tb-title").textContent, baseMeta.session_name);
});

const countSessionsGets = (env) => env.calls.filter((c) => c.url === "/api/sessions" && c.method === "GET").length;

test("hub events refresh the metrics view (debounced) while it is open", async () => {
  const env = await bootApp({ storedView: "metrics", sessionsList: metricsFixtureSessions(), boardResponse: metricsFunnelBoard });
  await waitFor(() => findChildrenByClass(env.element("#metrics"), "metrics-panel").length === 4, { what: "initial metrics render" });
  const before = countSessionsGets(env);
  assert.ok(before >= 2, "boot fetches /api/sessions twice (loadSessions + loadMetrics)");

  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: new Date().toISOString() } });
  env.fireHubEvent({ type: "board_updated", at: new Date().toISOString() });
  assert.equal(countSessionsGets(env), before, "metrics refetch must be debounced (not immediate)");
  await waitFor(() => countSessionsGets(env) > before, { timeoutMs: 500, what: "debounced metrics refetch" });
  assert.equal(findChildrenByClass(env.element("#metrics"), "metrics-panel").length, 4, "panels still rendered after the refresh");
});

// Issue #338: the metrics view adopts the board's in-place repaint pattern
// (#271) — hub-event refreshes must keep the filter-bar select DOM instances
// and #metrics' scroll position instead of rebuilding #metrics wholesale.
test("metrics hub-event repaints keep the same filter-bar DOM instances and scroll position", async () => {
  const env = await bootApp({ storedView: "metrics", sessionsList: metricsFixtureSessions(), boardResponse: metricsFunnelBoard });
  await waitFor(() => findChildrenByClass(env.element("#metrics"), "metrics-panel").length === 4, { what: "initial metrics render" });
  const winBefore = findChildrenByClass(env.element("#metrics"), "metrics-filter-window")[0];
  const repoBefore = findChildrenByClass(env.element("#metrics"), "metrics-filter-repo")[0];
  assert.ok(winBefore && repoBefore, "filter selects exist");
  env.element("#metrics").scrollTop = 123;

  const before = countSessionsGets(env);
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: new Date().toISOString() } });
  env.fireHubEvent({ type: "board_updated", at: new Date().toISOString() });
  assert.equal(countSessionsGets(env), before, "metrics refetch must be debounced (not immediate)");
  await waitFor(() => countSessionsGets(env) > before, { timeoutMs: 500, what: "debounced metrics refetch" });
  await new Promise((r) => setTimeout(r, 80)); // let the repaint settle

  assert.equal(findChildrenByClass(env.element("#metrics"), "metrics-filter-window")[0], winBefore, "window select is the same element instance");
  assert.equal(findChildrenByClass(env.element("#metrics"), "metrics-filter-repo")[0], repoBefore, "repo select is the same element instance");
  assert.equal(env.element("#metrics").scrollTop, 123, "#metrics scroll position preserved across the repaint");
  assert.equal(findChildrenByClass(env.element("#metrics"), "metrics-panel").length, 4, "four panels still rendered after the repaint");
});

// Issue #338 review: the metrics repo-drop guard must mirror the board's
// updateBoardChrome pattern (#271) — only a NON-EMPTY payload without the
// selected repo resets (and persists) the filter; a transient empty
// /api/sessions list keeps it, with a disabled "(missing)" option.
test("an empty metrics payload never resets the repo filter; a non-empty payload without it does", async () => {
  const sessions = metricsFixtureSessions();
  const env = await bootApp({
    storedView: "metrics",
    sessionsList: sessions,
    boardResponse: metricsFunnelBoard,
    storedMetricsFilters: { window: "all", repo: "owner/repo" },
  });
  await waitFor(() => findChildrenByClass(env.element("#metrics"), "metrics-panel").length === 4, { what: "initial metrics render" });
  const repoSel = findChildrenByClass(env.element("#metrics"), "metrics-filter-repo")[0];
  assert.equal(repoSel.value, "owner/repo", "persisted repo filter restored");

  // Cold start / hub rebuild: an empty session list must not drop or persist
  // a repo-filter reset.
  sessions.length = 0;
  let calls = countSessionsGets(env);
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: new Date().toISOString() } });
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => countSessionsGets(env) > calls, { timeoutMs: 500, what: "empty-payload refetch" });
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(repoSel.value, "owner/repo", "repo filter kept on an empty payload");
  assert.equal(vm.runInContext("metricsFilters.repo", env.context), "owner/repo", "in-context filter kept on an empty payload");
  assert.equal(JSON.parse(env.storage.get("piworkbench.metricsFilters")).repo, "owner/repo", "repo reset not persisted on an empty payload");
  const missingOpt = repoSel.children.filter((c) => c instanceof FakeElement).find((o) => o.value === "owner/repo");
  assert.ok(missingOpt, "a '(missing)' option keeps the select value consistent");
  assert.equal(missingOpt.disabled, true, "the '(missing)' option is disabled");
  assert.ok(textTree(env.element("#metrics")).includes("No sessions yet."), "filtered empty state shown");

  // A non-empty payload without the selected repo: the filter falls back to "all".
  sessions.push({ ...baseMeta, session_id: "z1", repo: "zeta/repo", updated_at: "2025-01-03T00:00:20Z" });
  calls = countSessionsGets(env);
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:30Z" });
  await waitFor(() => repoSel.value === "all", { timeoutMs: 500, what: "repo reset on non-empty payload" });
  assert.equal(JSON.parse(env.storage.get("piworkbench.metricsFilters")).repo, "all", "repo reset persisted");
  assert.ok(!textTree(env.element("#metrics")).includes("(missing)"), "no stale '(missing)' option after the reset");
});

test("hub events do NOT refetch metrics while the sessions view is active", async () => {
  const env = await bootApp({ boardResponse: metricsFunnelBoard });
  await new Promise((r) => setTimeout(r, 100)); // let boot settle
  const before = countSessionsGets(env);

  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: new Date().toISOString() } });
  env.fireHubEvent({ type: "board_updated", at: new Date().toISOString() });
  await new Promise((r) => setTimeout(r, 100)); // well past the test debounce window
  assert.equal(countSessionsGets(env), before, "no metrics refetch outside the metrics view");
});

// Repro from the review: select a session, switch to metrics, then let a
// session_updated for that session arrive (status transition/close).
async function bootMetricsWithSelectedSession(envOpts = {}) {
  const env = await bootApp({ sessionsList: [baseMeta, ...metricsFixtureSessions()], boardResponse: metricsFunnelBoard, ...envOpts });
  await waitFor(() => env.element("#tb-title").textContent === baseMeta.session_name, { what: "boot selects the session" });
  env.element("#view-metrics").click();
  await waitFor(() => textTree(env.element("#metrics")).includes("2 merged PRs"), { what: "metrics render" });
  return env;
}

test("session_updated in metrics view does not repaint the topbar, banner, or transcript", async () => {
  const env = await bootMetricsWithSelectedSession();
  assert.equal(env.element("#tb-title").textContent, "");
  assert.equal(env.element("#tb-badge").hidden, true);
  assert.equal(env.element("#tb-actions").children.length, 0);
  assert.equal(env.element("#archive-banner").hidden, true);
  const transcriptBefore = env.calls.filter((c) => c.url.endsWith("/transcript")).length;
  const sessionESesBefore = env.eventSources.filter((e) => e.url.endsWith("/api/events")).length;
  const getsBefore = countSessionsGets(env);

  // A live→closed transition for the selected session: the sessions view would
  // repaint the topbar, show the archive banner, re-fetch the transcript, and
  // re-select the session (EventSource churn). None of that may happen here.
  env.fireHubEvent({
    type: "session_updated",
    session: { ...baseMeta, session_name: "renamed-session", running: false, status: "closed", updated_at: new Date().toISOString(), ended_at: new Date().toISOString(), end_reason: "completed" },
  });
  await waitFor(() => countSessionsGets(env) > getsBefore, { timeoutMs: 500, what: "debounced metrics refetch" });

  assert.equal(env.element("#tb-title").textContent, "", "metrics view keeps the topbar title empty across session_updated");
  assert.equal(env.element("#tb-badge").hidden, true, "badge stays hidden in the metrics view");
  assert.equal(env.element("#tb-actions").children.length, 0, "no live action buttons in the metrics view");
  assert.equal(env.element("#archive-banner").hidden, true, "archive banner untouched in the metrics view");
  assert.equal(env.calls.filter((c) => c.url.endsWith("/transcript")).length, transcriptBefore, "no transcript re-fetch in the metrics view");
  assert.equal(env.eventSources.filter((e) => e.url.endsWith("/api/events")).length, sessionESesBefore, "no session EventSource churn in the metrics view");
});

test("session_updated in metrics view keeps the sessions-view state fresh on switch back", async () => {
  const env = await bootMetricsWithSelectedSession();
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, session_name: "renamed-session", updated_at: new Date().toISOString() } });
  await new Promise((r) => setTimeout(r, 100));

  env.element("#view-sessions").click();
  assert.equal(env.element("#tb-title").textContent, "renamed-session", "sessions view paints the latest session meta on switch back");
  assert.equal(env.element("#metrics").hidden, true);
});

// Issue #242: the top bar must span the full window width in every view, with
// the sidebar confined to the content row below it. These structural tests
// check index.html + app.css directly (the fake-DOM harness is ID-based and
// layout-agnostic, so layout is only verifiable from the sources).
test("index.html hoists #topbar out of #app: first child of #shell, sidebar+#app inside #content", () => {
  const html = readUI("index.html");
  const shellIdx = html.indexOf('<div id="shell">');
  const headerIdx = html.indexOf('<header id="topbar">');
  const headerEnd = html.indexOf("</header>");
  const contentIdx = html.indexOf('<div id="content">');
  const sidebarIdx = html.indexOf('<aside id="sidebar"');
  const appIdx = html.indexOf('<div id="app">');

  assert.ok(shellIdx >= 0, "#shell exists");
  assert.ok(headerIdx > shellIdx, "#topbar lives inside #shell");
  assert.equal(html.slice(shellIdx + '<div id="shell">'.length, headerIdx).trim(), "", "#topbar is the first child of #shell");
  assert.ok(headerEnd < contentIdx, "#topbar closes before #content opens");
  assert.ok(contentIdx > shellIdx, "#content exists");
  assert.ok(sidebarIdx > contentIdx, "#sidebar lives inside #content");
  assert.ok(appIdx > sidebarIdx, "#app follows #sidebar inside #content");
  assert.ok(headerEnd < appIdx, "#topbar sits outside #app");
});

test("app.css: #shell is a column with a flex #content row; #app fills it", () => {
  const css = readUI("app.css");
  assert.match(css, /#shell \{ display: flex; flex-direction: column; height: 100%; width: 100%; overflow: hidden; \}/);
  assert.match(css, /#content \{ display: flex; flex: 1; min-height: 0; \}/);
  assert.match(css, /#app \{ flex: 1; min-width: 0; display: flex; flex-direction: column; \}/);
});

// Issue #253: the topbar is the constant bar (view tabs + auth); the
// session-specific chrome lives in #session-header inside #app.
test("index.html splits the topbar: constant bar keeps view tabs + auth; #session-header inside #app holds session chrome", () => {
  const html = readUI("index.html");
  const headerStart = html.indexOf('<header id="topbar">');
  const headerEnd = html.indexOf("</header>");
  const topbar = html.slice(headerStart, headerEnd);
  assert.ok(topbar.includes('id="view-factory"') && topbar.includes('id="view-sessions"') && topbar.includes('id="view-metrics"'), "topbar keeps the view tabs");
  assert.ok(topbar.includes('id="tb-menu-btn"') && topbar.includes('id="auth-logout"'), "topbar keeps the account dropdown (issue #879)");
  assert.ok(!topbar.includes('id="view-settings"') && !topbar.includes('id="view-menu-settings"'), "settings leaves the view switcher for the #tb-menu item");
  assert.ok(!topbar.includes('id="tb-title"') && !topbar.includes('id="tb-badge"') && !topbar.includes('id="tb-meta"'), "session name/badge/meta leave the topbar");
  assert.ok(!topbar.includes('id="tb-actions"'), "session action buttons leave the topbar");
  assert.ok(!topbar.includes('id="btn-toggle-sidebar"'), "sidebar toggle leaves the topbar");

  const appIdx = html.indexOf('<div id="app">');
  const sessionHeaderIdx = html.indexOf('<div id="session-header">');
  assert.ok(sessionHeaderIdx > appIdx, "#session-header lives inside #app");
  assert.equal(html.slice(appIdx + '<div id="app">'.length, sessionHeaderIdx).trim(), "", "#session-header is the first child of #app");
  const sessionHeaderEnd = html.indexOf("<div id=\"busy-banner\"", sessionHeaderIdx);
  const sessionHeader = html.slice(sessionHeaderIdx, sessionHeaderEnd);
  for (const id of ["btn-toggle-sidebar", "tb-title", "tb-badge", "tb-meta", "tb-actions"]) {
    assert.ok(sessionHeader.includes(`id="${id}"`), `#session-header contains #${id}`);
  }
});

test("app.css: #session-header is a flex sub-bar that wraps on narrow screens", () => {
  const css = readUI("app.css");
  assert.match(css, /#session-header \{[^}]*display: flex; align-items: center;[^}]*\}/);
  const media = css.slice(css.indexOf("@media (max-width: 640px)"));
  assert.match(media, /#session-header \{ flex-wrap: wrap; \}/);
});

// Issue #313: the session action buttons (up to six controls: Submit as Issue,
// Cut release, the Issue # input, Link Issue, Pause, Close) must wrap on
// narrow viewports instead of overflowing past the right edge. Layout is only
// verifiable from app.css directly (the fake-DOM harness is ID-based).
test("app.css: .tb-actions wraps and stays within the header width (issue #313)", () => {
  const css = readUI("app.css");
  assert.match(css, /\.tb-actions \{ display: flex; gap: 8px; flex: none; flex-wrap: wrap; justify-content: flex-end; max-width: 100%; \}/);
  // The title/meta must ellipsize rather than compete with wrapped actions.
  assert.match(css, /#session-header \.tb-title \{ min-width: 0; \}/);
  assert.match(css, /\.tb-title \{[^}]*overflow: hidden; text-overflow: ellipsis;[^}]*\}/);
});

// ── terminal error/exit_code display (issue #267) ──

test("terminalOutcome renders the archive-reported terminal outcome", async () => {
  const env = await bootApp();
  const to = env.context.terminalOutcome;
  // Error reason only.
  assert.equal(to({ error: "timeout" }).full, "error · timeout");
  assert.equal(to({ error: "timeout" }).short, "error · timeout");
  // Non-zero exit code without a reason.
  assert.equal(to({ exit_code: 1 }).full, "exit 1");
  assert.equal(to({ exit_code: 1 }).short, "exit 1");
  // Both fields.
  assert.equal(to({ error: "exceeded maxTurns (100)", exit_code: 1 }).full, "error · exceeded maxTurns (100) (exit 1)");
  // Absent or zero values render nothing (older archives round-trip unchanged).
  assert.equal(to({}), null);
  assert.equal(to({ error: "", exit_code: 0 }), null);
  assert.equal(to(null), null);
  // A long reason truncates `short` to 48 chars + ellipsis; `full` stays intact.
  const long = to({ error: "x".repeat(60), exit_code: 1 });
  assert.equal(long.full, `error · ${"x".repeat(60)} (exit 1)`);
  assert.equal(long.short, `error · ${"x".repeat(40)}…`);
  assert.ok(long.short.length === 49 && long.short.endsWith("…"), "chip-safe truncation");
});

const failedBoardSession = { session_id: "sess_2", session_name: "review-1", session_kind: "review", status: "closed", error: "exceeded maxTurns (100)", exit_code: 1, updated_at: "2025-01-02T00:00:00Z" };
const boardFailedCard = { ...boardMergedCard, sessions: [failedBoardSession] };

test("a failed board session chip drops the failed styling and renders a red error badge", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [boardFailedCard] },
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "bsess").length === 1, { what: "session chip" });
  const chip = findChildrenByClass(env.element("#board"), "bsess")[0];
  const out = env.context.terminalOutcome(failedBoardSession);
  assert.equal(out.full, "error · exceeded maxTurns (100) (exit 1)");
  assert.ok(!chip.classList.contains("failed"), "chip keeps the normal border");
  assert.equal(findChildrenByClass(chip, "out").length, 0, "no outcome span");
  assert.ok(!chip.textContent.includes("✗"), "no visible error text on the chip");
  const badge = findChildrenByClass(chip, "badge")[0];
  assert.ok(badge, "badge rendered");
  assert.equal(badge.textContent, "error", "badge reads error");
  assert.ok(badge.classList.contains("fail"), "badge carries the fail class");
  assert.ok(chip.title.includes(out.full), "chip title carries the full outcome");
});

// ── board session badges: completed-with-findings reviews are warn, not error (issue #501) ──

test("terminalVerdict classifies completed-with-findings review/suggest sessions", async () => {
  const env = await bootApp();
  const tv = env.context.terminalVerdict;
  // review/suggest + terminal outcome + changes-requested verdict (any case/separator).
  assert.equal(tv({ session_kind: "review", verdict: "changes_requested", exit_code: 1 }), "changes_requested");
  assert.equal(tv({ session_kind: "review", verdict: "changes-requested", error: "review posted" }), "changes_requested");
  assert.equal(tv({ session_kind: "suggest", verdict: "CHANGES_REQUESTED", exit_code: 1 }), "changes_requested");
  // Real archived spelling: sessions in this repo archive GitHub review-event
  // verdicts ("REQUEST_CHANGES"), which must also classify as changes-requested.
  assert.equal(tv({ session_kind: "suggest", verdict: "REQUEST_CHANGES", exit_code: 1, error: "review posted", findings: 1 }), "changes_requested");
  // Other kinds are never reclassified (planner reuses `verdict` for READY/HOLD audits).
  assert.equal(tv({ session_kind: "planner", verdict: "changes_requested", exit_code: 1 }), null);
  assert.equal(tv({ session_kind: "interactive", verdict: "changes_requested", exit_code: 1 }), null);
  // Absent or unrecognized verdict, or no terminal outcome, stays an error.
  assert.equal(tv({ session_kind: "review", exit_code: 1 }), null);
  assert.equal(tv({ session_kind: "review", verdict: "approved", exit_code: 1 }), null);
  assert.equal(tv({ session_kind: "review", verdict: "changes_requested" }), null, "no terminal outcome");
  assert.equal(tv(null), null);
  // Issue #953: a clean comment-only review (GitHub review-event "COMMENT"
  // spelling, or the derived "commented" — any case/separator) classifies as
  // "commented", a normal review outcome.
  assert.equal(tv({ session_kind: "review", verdict: "COMMENT", exit_code: 1, error: "review posted" }), "commented");
  assert.equal(tv({ session_kind: "suggest", verdict: "commented", exit_code: 1 }), "commented");
  assert.equal(tv({ session_kind: "review", verdict: " comment ", error: "review posted" }), "commented");
  // Other kinds are never reclassified, even for a COMMENT verdict.
  assert.equal(tv({ session_kind: "planner", verdict: "COMMENT", exit_code: 1 }), null);
  assert.equal(tv({ session_kind: "interactive", verdict: "commented", exit_code: 1 }), null);
  assert.equal(tv({ session_kind: "review", verdict: "COMMENT" }), null, "no terminal outcome");
});

const changesBoardSession = { session_id: "sess_3", session_name: "review-2", session_kind: "review", status: "closed", verdict: "changes_requested", findings: 2, error: "review posted: changes requested", exit_code: 1, updated_at: "2025-01-02T00:00:00Z" };

test("a completed-with-findings review board pill shows a warn changes badge (issue #501)", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [{ ...boardMergedCard, sessions: [changesBoardSession] }] },
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "bsess").length === 1, { what: "session chip" });
  const chip = findChildrenByClass(env.element("#board"), "bsess")[0];
  const badge = findChildrenByClass(chip, "badge")[0];
  assert.ok(badge, "badge rendered");
  assert.equal(badge.textContent, "changes", "badge reads changes");
  assert.ok(badge.classList.contains("warn"), "badge carries the warn class");
  assert.ok(!badge.classList.contains("fail"), "badge is not fail");
  const out = env.context.terminalOutcome(changesBoardSession);
  assert.ok(chip.title.includes(out.full), "chip title keeps the full outcome text");
});

test("a completed-with-findings review shows warn badges in the topbar and sidebar (issue #501)", async () => {
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      status: "closed",
      verdict: "changes_requested",
      findings: 3,
      error: "review posted: changes requested",
      exit_code: 1,
      started_at: "2025-01-01T00:00:00Z",
      ended_at: "2025-01-01T00:05:00Z",
    },
  });
  const tbBadge = env.element("#tb-badge");
  assert.equal(tbBadge.textContent, "changes", "topbar badge reads changes");
  assert.ok(tbBadge.classList.contains("warn"), "topbar badge carries the warn class");
  assert.ok(!tbBadge.classList.contains("fail"), "topbar badge is not fail");
  const sbItem = findChildrenByClass(env.element("#session-list"), "sb-item")[0];
  assert.ok(sbItem, "sidebar item rendered");
  const sbBadge = findChildrenByClass(sbItem, "badge")[0];
  assert.equal(sbBadge.textContent, "changes", "sidebar badge reads changes");
  assert.ok(sbBadge.classList.contains("warn"), "sidebar badge carries the warn class");
});

test("a non-review session with a changes_requested verdict keeps the red error badge (issue #501)", async () => {
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      session_kind: "planner",
      status: "closed",
      verdict: "changes_requested",
      error: "boom",
      exit_code: 1,
    },
  });
  const tbBadge = env.element("#tb-badge");
  assert.equal(tbBadge.textContent, "error", "planner badge still reads error");
  assert.ok(tbBadge.classList.contains("fail"), "planner badge keeps the fail class");
  const sbItem = findChildrenByClass(env.element("#session-list"), "sb-item")[0];
  const sbBadge = findChildrenByClass(sbItem, "badge")[0];
  assert.equal(sbBadge.textContent, "error", "sidebar badge still reads error");
  assert.ok(sbBadge.classList.contains("fail"), "sidebar badge keeps the fail class");
});

test("a review session with no verdict keeps the red error badge (issue #501)", async () => {
  const env = await bootApp({
    metaOverride: { ...automatedMeta, status: "closed", error: "exceeded maxTurns (100)", exit_code: 1 },
  });
  const tbBadge = env.element("#tb-badge");
  assert.equal(tbBadge.textContent, "error", "verdict-less review keeps the error badge");
  assert.ok(tbBadge.classList.contains("fail"), "badge keeps the fail class");
  const sbItem = findChildrenByClass(env.element("#session-list"), "sb-item")[0];
  const sbBadge = findChildrenByClass(sbItem, "badge")[0];
  assert.equal(sbBadge.textContent, "error", "sidebar keeps the error badge");
  assert.ok(sbBadge.classList.contains("fail"), "sidebar badge keeps the fail class");
});

test("the topbar badge tooltip does not go stale when switching to a healthy session", async () => {
  const env = await bootApp({
    metaOverride: { ...automatedMeta, status: "closed", error: "timeout", exit_code: 1 },
  });
  const tbBadge = env.element("#tb-badge");
  assert.ok(tbBadge.title.length > 0, "failed session shows the outcome tooltip");
  // #tb-badge is a singleton element reused across paintTopbar calls; the
  // non-terminal path must clear the tooltip instead of leaving the stale
  // failure text on a healthy session.
  vm.runInContext(
    'paintTopbar({ session_id: "sess_healthy", session_name: "healthy", repo: "o/r", status: "running" })',
    env.context
  );
  assert.equal(tbBadge.textContent, "running", "badge reflects the healthy session");
  assert.equal(tbBadge.title, "", "stale failure tooltip is cleared");
});

test("a completed-with-findings review run in the timeline is warn-styled, not failed (issue #501)", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [{ ...boardMergedCard, sessions: [changesBoardSession] }] },
  });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-run").length === 1, { what: "run block" });
  const run = findChildrenByClass(env.element("#board"), "card-run")[0];
  assert.ok(!run.classList.contains("failed"), "run keeps neutral styling");
  assert.ok(!textTree(run).includes("\u2717"), "no red fail marker");
  const warn = findChildrenByClass(run, "card-run-warn")[0];
  assert.ok(warn, "warn marker rendered");
  assert.ok(textTree(warn).includes("error · review posted: changes requested (exit 1)"), "warn marker carries the full outcome");
  assert.ok(textTree(run).includes("changes_requested"), "outcome line shows the verdict");
  assert.ok(textTree(run).includes("2 findings"), "outcome line shows the findings count");
});

test("app.css: .badge.warn and .card-run-warn use the warning color (issue #501)", () => {
  const css = readUI("app.css");
  assert.match(css, /\.badge\.warn \{ color: var\(--warning\); border-color: var\(--warning\); \}/);
  assert.match(css, /\.card-run-warn \{ color: var\(--warning\); overflow-wrap: anywhere; \}/);
});

test("a completed-with-findings review topbar meta line is warn-styled, not red (issue #501)", async () => {
  const env = await bootApp({
    metaOverride: { ...automatedMeta, status: "closed", verdict: "REQUEST_CHANGES", error: "review posted: changes requested", exit_code: 1 },
  });
  const tbMeta = env.element("#tb-meta");
  assert.ok(!tbMeta.classList.contains("err"), "#tb-meta does not carry the err class");
  assert.ok(tbMeta.classList.contains("warn"), "#tb-meta carries the warn class");
  const tbBadge = env.element("#tb-badge");
  assert.ok(tbBadge.classList.contains("warn"), "#tb-badge carries the warn class");
  assert.equal(tbBadge.textContent, "changes", "#tb-badge reads changes");
});

test("app.css: .dim.warn overrides .dim.err styling with the warning color (issue #501)", () => {
  const css = readUI("app.css");
  assert.match(css, /\.dim\.warn \{ color: var\(--warning\); \}/);
});

test("a failed closed session topbar shows the outcome in #tb-meta with fail styling (issue #267)", async () => {
  const env = await bootApp({
    metaOverride: { ...automatedMeta, status: "closed", error: "timeout", exit_code: 1, started_at: "2025-01-01T00:00:00Z", ended_at: "2025-01-01T00:05:00Z" },
  });
  const full = "error · timeout (exit 1)";
  const tbMeta = env.element("#tb-meta");
  assert.ok(tbMeta.textContent.includes(full), "#tb-meta shows the outcome");
  assert.equal(tbMeta.title, full, "tooltip carries the full outcome");
  assert.ok(tbMeta.classList.contains("err"), "#tb-meta carries the err class");
  const tbBadge = env.element("#tb-badge");
  assert.ok(tbBadge.classList.contains("fail"), "#tb-badge carries the fail class");
  assert.equal(tbBadge.textContent, "error", "#tb-badge reads error");
  assert.equal(
    env.element("#archive-msg").textContent,
    `Archived session failed: ${full} · ended 2025-01-01 00:05. Fork to continue in a new session.`,
    "banner leads with the failure outcome, ended_at, and no reason when absent"
  );
  const sbItem = findChildrenByClass(env.element("#session-list"), "sb-item")[0];
  assert.ok(sbItem, "sidebar item rendered");
  assert.ok(!sbItem.classList.contains("failed"), "sidebar row keeps the normal border");
  assert.ok(env.element("#archive-banner").classList.contains("failed"), "banner carries the failed class");
  const sbBadge = findChildrenByClass(sbItem, "badge")[0];
  assert.ok(sbBadge.classList.contains("fail"), "sidebar badge carries fail");
  assert.equal(sbBadge.textContent, "error", "sidebar badge reads error");
  assert.ok(textTree(sbItem).includes(full), "sidebar sub row shows the outcome");
});

// ── session page: full terminal outcome + red paint for failures (issue #273) ──

test("a closed failed session banner shows end_reason and ended_at and carries the failed class (issue #273)", async () => {
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      status: "closed",
      error: "timeout",
      exit_code: 1,
      end_reason: "max_turns",
      started_at: "2025-01-01T00:00:00Z",
      ended_at: "2025-01-01T00:05:00Z",
    },
  });
  const banner = env.element("#archive-banner");
  assert.equal(banner.hidden, false, "banner visible for the closed session");
  assert.ok(banner.classList.contains("failed"), "banner carries the failed class");
  const msg = env.element("#archive-msg").textContent;
  assert.match(msg, /^Archived session failed: error · timeout \(exit 1\)/, "banner leads with the outcome");
  assert.match(msg, / · ended 2025-01-01 00:05 · reason: max_turns/, "banner shows ended_at and end_reason");
  assert.ok(msg.endsWith(". Fork to continue in a new session."), "banner keeps the fork prompt");
  assert.match(
    msg,
    /^Archived session failed: error · timeout \(exit 1\) · ended 2025-01-01 00:05 · reason: max_turns\. Fork to continue in a new session\.$/,
    "full expected message"
  );
});

test("the sidebar row of a closed failed session shows a red error badge without the failed class (issue #307)", async () => {
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      status: "closed",
      error: "exceeded maxTurns (100)",
      exit_code: 1,
      end_reason: "max_turns",
    },
  });
  const sbItem = findChildrenByClass(env.element("#session-list"), "sb-item")[0];
  assert.ok(sbItem, "sidebar item rendered");
  assert.ok(!sbItem.classList.contains("failed"), "sidebar row keeps the normal border");
  const badge = findChildrenByClass(sbItem, "badge")[0];
  assert.ok(badge, "sidebar badge rendered");
  assert.equal(badge.textContent, "error", "badge reads error");
  assert.ok(badge.classList.contains("fail"), "badge carries the fail class");
});

test("a closed session with no error and exit_code 0 is not painted red (issue #273)", async () => {
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      status: "closed",
      error: "",
      exit_code: 0,
      end_reason: "closed",
      started_at: "2025-01-01T00:00:00Z",
      ended_at: "2025-01-01T00:05:00Z",
    },
  });
  const banner = env.element("#archive-banner");
  assert.equal(banner.hidden, false, "banner still visible for a cleanly closed session");
  assert.ok(!banner.classList.contains("failed"), "banner keeps neutral styling");
  assert.equal(
    env.element("#archive-msg").textContent,
    "Read-only archived session (0 running daemons). Fork to continue in a new session.",
    "no failure outcome in the message"
  );
  const sbItem = findChildrenByClass(env.element("#session-list"), "sb-item")[0];
  assert.ok(sbItem, "sidebar item rendered");
  assert.ok(!sbItem.classList.contains("failed"), "sidebar row not painted");
});

test("a non-closed session with a terminal outcome is never painted (issue #273)", async () => {
  const env = await bootApp({
    metaOverride: { ...automatedMeta, status: "paused", error: "stale error from a previous run", exit_code: 2 },
  });
  const banner = env.element("#archive-banner");
  assert.equal(banner.hidden, false, "banner visible for the paused session");
  assert.ok(!banner.classList.contains("failed"), "banner keeps neutral styling");
  const sbItem = findChildrenByClass(env.element("#session-list"), "sb-item")[0];
  assert.ok(sbItem, "sidebar item rendered");
  assert.ok(!sbItem.classList.contains("failed"), "sidebar row not painted for a non-closed session");
});

test("a failed automated session chip is visible with fail class even without resource_summary (issue #267)", async () => {
  const env = await bootApp({
    metaOverride: { ...automatedMeta, running: false, status: "closed", error: "timeout", exit_code: 1, started_at: "2025-01-01T00:00:00Z", ended_at: "2025-01-01T00:05:00Z" },
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "outcome chip" });
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /✗ error · timeout \(exit 1\)$/, "chip carries the outcome segment");
  assert.ok(chip.classList.contains("fail"), "chip forced to the fail level");
  env.element("#f-metrics").click();
  await waitFor(() => env.element("#metrics-popover").hidden === false, { what: "metrics popover" });
  const termRow = metricsRows(env).find((r) => r.children[0] && r.children[0].textContent === "Terminal");
  assert.ok(termRow, "Terminal row rendered");
  assert.equal(termRow.children[1].textContent, "error · timeout (exit 1)", "Terminal row carries the full outcome");
  assert.ok(termRow.children[1].classList.contains("fail"), "Terminal row value is fail-styled");
});

test("a failed session with no timestamps or resource_summary still gets a visible outcome chip", async () => {
  const env = await bootApp({ metaOverride: { ...automatedMeta, running: false, status: "closed", error: "boom" } });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "outcome-only chip" });
  assert.equal(env.element("#f-metrics").textContent, "✗ error · boom");
  assert.ok(env.element("#f-metrics").classList.contains("fail"));
});

test("a failed session without a metrics object still opens the popover with the Terminal row", async () => {
  const env = await bootApp({
    metaOverride: { running: false, status: "closed", error: "timeout", exit_code: 1 },
    archivedMetricsStatus: 404,
  });
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "outcome chip" });
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /✗ error · timeout \(exit 1\)$/);
  assert.ok(chip.classList.contains("fail"));
  env.element("#f-metrics").click();
  await waitFor(() => env.element("#metrics-popover").hidden === false, { what: "metrics popover" });
  const termRow = metricsRows(env).find((r) => r.children[0] && r.children[0].textContent === "Terminal");
  assert.ok(termRow, "Terminal row rendered despite the 404 metrics fetch");
  assert.equal(termRow.children[1].textContent, "error · timeout (exit 1)");
});

// ── sibling surfaces: banner / metrics chip / popover agree on warn for completed-with-findings reviews (issue #501) ──

test("a completed-with-findings review renders warn on the archive banner, chip, and popover (issue #501)", async () => {
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      running: false,
      status: "closed",
      session_kind: "suggest",
      verdict: "REQUEST_CHANGES",
      findings: 1,
      error: "review posted: changes requested",
      exit_code: 1,
      started_at: "2025-01-01T00:00:00Z",
      ended_at: "2025-01-01T00:05:00Z",
    },
  });
  // Archive banner: neutral styling, review-outcome wording — not "failed".
  const banner = env.element("#archive-banner");
  assert.ok(!banner.classList.contains("failed"), "banner keeps neutral styling for a changes-requested review");
  assert.match(
    env.element("#archive-msg").textContent,
    /^Archived review requested changes: error · review posted: changes requested \(exit 1\) · ended 2025-01-01 00:05\. Fork to continue in a new session\.$/,
    "banner words the outcome as a review, not a session failure"
  );
  // Metrics chip: warn "⚠" outcome segment, never the red "✗" fail level.
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "outcome chip" });
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /⚠ error · review posted: changes requested \(exit 1/, "chip carries the warn outcome segment");
  assert.ok(chip.classList.contains("warn"), "chip forced to the warn level");
  assert.ok(!chip.classList.contains("fail"), "chip is not fail-styled");
  env.element("#f-metrics").click();
  await waitFor(() => env.element("#metrics-popover").hidden === false, { what: "metrics popover" });
  const termRow = metricsRows(env).find((r) => r.children[0] && r.children[0].textContent === "Terminal");
  assert.ok(termRow, "Terminal row rendered");
  assert.ok(termRow.children[1].classList.contains("warn"), "Terminal row value is warn-styled");
});

// ── clean COMMENT review verdicts read as "commented", never a red error (issue #953) ──

const commentBoardSession = { session_id: "sess_4", session_name: "review-3", session_kind: "review", status: "closed", verdict: "COMMENT", error: "review posted", exit_code: 1, updated_at: "2025-01-02T00:00:00Z" };

test("reviewVerdictLabel distinguishes changes from commented verdicts (issue #953)", async () => {
  const env = await bootApp();
  const label = env.context.reviewVerdictLabel;
  assert.equal(label("commented"), "commented", "comment verdict reads commented");
  assert.equal(label("changes_requested"), "changes", "changes-requested verdict reads changes");
});

test("a comment-only review board pill shows a warn commented badge (issue #953)", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [{ ...boardMergedCard, sessions: [commentBoardSession] }] },
  });
  await waitFor(() => findChildrenByClass(env.element("#board"), "bsess").length === 1, { what: "session chip" });
  const chip = findChildrenByClass(env.element("#board"), "bsess")[0];
  const badge = findChildrenByClass(chip, "badge")[0];
  assert.ok(badge, "badge rendered");
  assert.equal(badge.textContent, "commented", "badge reads commented");
  assert.ok(badge.classList.contains("warn"), "badge carries the warn class");
  assert.ok(!badge.classList.contains("fail"), "badge is not fail");
});

test("a comment-only review shows warn commented badges in the topbar and sidebar (issue #953)", async () => {
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      status: "closed",
      verdict: "COMMENT",
      error: "review posted",
      exit_code: 1,
      started_at: "2025-01-01T00:00:00Z",
      ended_at: "2025-01-01T00:05:00Z",
    },
  });
  const tbBadge = env.element("#tb-badge");
  assert.equal(tbBadge.textContent, "commented", "topbar badge reads commented");
  assert.ok(tbBadge.classList.contains("warn"), "topbar badge carries the warn class");
  assert.ok(!tbBadge.classList.contains("fail"), "topbar badge is not fail");
  const tbMeta = env.element("#tb-meta");
  assert.ok(!tbMeta.classList.contains("err"), "#tb-meta does not carry the err class");
  assert.ok(tbMeta.classList.contains("warn"), "#tb-meta carries the warn class");
  const sbItem = findChildrenByClass(env.element("#session-list"), "sb-item")[0];
  assert.ok(sbItem, "sidebar item rendered");
  const sbBadge = findChildrenByClass(sbItem, "badge")[0];
  assert.equal(sbBadge.textContent, "commented", "sidebar badge reads commented");
  assert.ok(sbBadge.classList.contains("warn"), "sidebar badge carries the warn class");
});

test("a comment-only review banner, chip, and popover stay warn with comment wording (issue #953)", async () => {
  const env = await bootApp({
    metaOverride: {
      ...automatedMeta,
      running: false,
      status: "closed",
      verdict: "COMMENT",
      error: "review posted",
      exit_code: 1,
      started_at: "2025-01-01T00:00:00Z",
      ended_at: "2025-01-01T00:05:00Z",
    },
  });
  const banner = env.element("#archive-banner");
  assert.ok(!banner.classList.contains("failed"), "banner keeps neutral styling for a comment-only review");
  assert.match(
    env.element("#archive-msg").textContent,
    /^Archived review completed with comments: error · review posted \(exit 1\) · ended 2025-01-01 00:05\. Fork to continue in a new session\.$/,
    "banner words the outcome as a comment review, not a session failure"
  );
  await waitFor(() => env.element("#f-metrics").hidden === false, { what: "outcome chip" });
  const chip = env.element("#f-metrics");
  assert.match(chip.textContent, /⚠ error · review posted \(exit 1/, "chip carries the warn outcome segment");
  assert.ok(chip.classList.contains("warn"), "chip forced to the warn level");
  assert.ok(!chip.classList.contains("fail"), "chip is not fail-styled");
  env.element("#f-metrics").click();
  await waitFor(() => env.element("#metrics-popover").hidden === false, { what: "metrics popover" });
  const termRow = metricsRows(env).find((r) => r.children[0] && r.children[0].textContent === "Terminal");
  assert.ok(termRow, "Terminal row rendered");
  assert.ok(termRow.children[1].classList.contains("warn"), "Terminal row value is warn-styled");
});

test("a comment-only review run in the timeline is warn-styled, not failed (issue #953)", async () => {
  const env = await bootApp({
    storedView: "factory",
    boardResponse: { generated_at: "2025-01-03T00:00:00Z", github_configured: true, cards: [{ ...boardMergedCard, sessions: [commentBoardSession] }] },
  });
  await waitFor(() => boardCardEls(env).length === 1, { what: "board card to render" });
  boardCardEls(env)[0].click();
  await waitFor(() => findChildrenByClass(env.element("#board"), "card-run").length === 1, { what: "run block" });
  const run = findChildrenByClass(env.element("#board"), "card-run")[0];
  assert.ok(!run.classList.contains("failed"), "run keeps neutral styling");
  assert.ok(!textTree(run).includes("\u2717"), "no red fail marker");
  const warn = findChildrenByClass(run, "card-run-warn")[0];
  assert.ok(warn, "warn marker rendered");
  assert.ok(textTree(warn).includes("error · review posted (exit 1)"), "warn marker carries the full outcome");
  assert.ok(textTree(run).includes("COMMENT"), "outcome line shows the verdict");
});

test("a review session with no verdict still keeps the red error surfaces (issue #953)", async () => {
  const env = await bootApp({
    metaOverride: { ...automatedMeta, status: "closed", error: "exceeded maxTurns (100)", exit_code: 1 },
  });
  const tbBadge = env.element("#tb-badge");
  assert.equal(tbBadge.textContent, "error", "verdict-less review keeps the error badge");
  assert.ok(tbBadge.classList.contains("fail"), "badge keeps the fail class");
  assert.ok(env.element("#archive-banner").classList.contains("failed"), "banner carries the failed class");
  const sbItem = findChildrenByClass(env.element("#session-list"), "sb-item")[0];
  const sbBadge = findChildrenByClass(sbItem, "badge")[0];
  assert.equal(sbBadge.textContent, "error", "sidebar keeps the error badge");
  assert.ok(sbBadge.classList.contains("fail"), "sidebar badge keeps the fail class");
});

// ──────────────────────────────────────────────── flow view (issue #321)

// flowModelEnv runs app.js + board.js + flow.js WITHOUT metrics.js (no boot
// runs), so buildFlowDAG is reachable as a pure global.
async function flowModelEnv() {
  const env = makeEnv({});
  for (const f of ["app.js", "board.js", "flow.js"]) { vm.runInContext(readUI(f), env.context, { filename: f }); await drainMicrotasks(); }
  return env;
}

const flowCard = ({ repo = "alpha/repo", issue = 0, title = "", pr = null, release = null, blocked = [], sessions = [] }) => ({
  repo, issue_number: issue, pr_number: pr ? pr.number : 0, pr, release, checks: [], main_build: null, policy: null,
  issue: issue ? { number: issue, title: title || `issue ${issue}`, state: "open", closed_at: "", updated_at: "2025-01-01T00:00:00Z", labels: [], html_url: "" } : null,
  blocked_by: blocked, sessions, stats: {},
});

const flowMerged = (n, mergedAt, tag) => flowCard({
  issue: n,
  pr: { number: n + 100, title: `merged ${n}`, state: "merged", merged: true, merged_at: mergedAt },
  release: tag ? { tag, name: tag, published_at: "", html_url: "" } : null,
});

const flowDAG = (env, board, repo, opts) => env.context.buildFlowDAG(board, repo, opts);
const flowNodesOf = (dag, kind) => dag.nodes.filter((n) => n.kind === kind);
const flowEdgesOf = (dag, kind) => dag.edges.filter((e) => e.kind === kind);

test("buildFlowDAG keeps archived cards in the release history and honors the releaseWindow", async () => {
  const env = await flowModelEnv();
  const tags = ["v1.5.0", "v1.4.0", "v1.3.0", "v1.2.0", "v1.1.0", "v1.0.0"].map((t) => ({ tag: t, name: t, published_at: "", html_url: "" }));
  const cards = [];
  for (let i = 0; i < 6; i++) {
    const c = flowMerged(10 + i, `2025-01-0${i + 1}T00:00:00Z`, tags[5 - i].tag);
    if (i < 2) c.sessions = [{ session_id: `s_arch_${i}`, session_kind: "write-branch", status: "closed", archived: true }];
    cards.push(c);
  }
  const board = { cards, tags: { "alpha/repo": tags } };
  const d = flowDAG(env, board, "alpha/repo");
  assert.equal(flowNodesOf(d, "release").length, 5, "default window keeps the newest 5 releases");
  assert.ok(!d.nodes.some((n) => n.id === "release:v1.0.0"), "oldest release dropped by the default window");
  const dAll = flowDAG(env, board, "alpha/repo", { releaseWindow: Infinity });
  assert.equal(flowNodesOf(dAll, "release").length, 6, "All window renders the full history");
  assert.ok(flowNodesOf(dAll, "pr").length >= 6, "archived-session cards still produce PR nodes (not dropped)");
  assert.ok(flowNodesOf(dAll, "issue").length >= 6, "archived-session cards still produce issue nodes (not dropped)");
});

test("buildFlowDAG emits no audit/planner/release_draft nodes for archived sessions (issue #351)", async () => {
  const env = await flowModelEnv();
  const tags = [{ tag: "v1.0.0", name: "v1.0.0", published_at: "2025-01-01T00:00:00Z", html_url: "" }];
  const sessionSet = (archived) => [
    { session_id: "s_p", session_kind: "planner", session_name: "plan archived", status: "closed", archived, issue_numbers: [51] },
    { session_id: "s_a", session_kind: "planner", session_name: "Pre-release audit (v1.0.0..HEAD)", status: "closed", archived, started_at: "2025-01-02T00:00:00Z" },
    { session_id: "s_d", session_kind: "release-draft", tag: "v1.0.0", status: "closed", archived, started_at: "2025-01-03T00:00:00Z" },
  ];
  const board = (archived) => ({
    tags: { "alpha/repo": tags },
    cards: [Object.assign(flowMerged(51, "2025-01-02T00:00:00Z", "v1.0.0"), { sessions: sessionSet(archived) })],
  });
  const d = flowDAG(env, board(true), "alpha/repo");
  assert.equal(flowNodesOf(d, "planner").length, 0, "archived planner renders no planner node");
  assert.equal(flowNodesOf(d, "audit").length, 0, "archived Pre-release audit renders no audit node");
  assert.equal(flowNodesOf(d, "release_draft").length, 0, "archived release-draft session renders no release_draft node");
  assert.equal(flowNodesOf(d, "release").length, 1, "release nodes are unaffected by archived sessions");
  assert.ok(flowNodesOf(d, "issue").length >= 1 && flowNodesOf(d, "pr").length >= 1, "issue + PR nodes still render");
  const sessionEdgeKinds = ["planner_to_issue", "pr_to_audit", "audit_to_release", "release_to_notes"];
  for (const e of d.edges) assert.ok(!sessionEdgeKinds.includes(e.kind), `no ${e.kind} edge without the session node`);
  // Control: the same sessions with archived:false still earn their nodes.
  const d2 = flowDAG(env, board(false), "alpha/repo");
  assert.equal(flowNodesOf(d2, "planner").length, 1);
  assert.equal(flowNodesOf(d2, "audit").length, 1);
  assert.equal(flowNodesOf(d2, "release_draft").length, 1);
  // An archived planner that failed to launch (still "active", no linked
  // issue) must not earn the Unreleased unsubmitted-draft node either.
  const failed = { session_id: "s_failed", session_kind: "planner", session_name: "Pre-release audit (v1.0.0..HEAD)", status: "active", archived: true };
  const d3 = flowDAG(env, { cards: [flowCard({ sessions: [failed] })] }, "alpha/repo");
  assert.equal(d3.nodes.length, 0, "archived unlaunched planner earns no node at all");
});

test("buildFlowDAG emits no ghost nodes for closed standalone planner sessions", async () => {
  const env = await flowModelEnv();
  const ghost = { session_id: "g1", session_kind: "planner", session_name: "plan something", status: "closed", archived: false, issue_numbers: [] };
  const d = flowDAG(env, { cards: [flowCard({ issue: 0, sessions: [ghost] }), flowCard({ issue: 0, sessions: [ghost] })] }, "alpha/repo");
  assert.equal(flowNodesOf(d, "planner").length, 0, "closed unlinked planner sessions render nothing");
  assert.equal(d.nodes.length, 0, "no blank nodes at all from unlinked sessions");
  // A live (active) planner session without linked issues is an unsubmitted
  // draft: it earns exactly one Unreleased planner node with a readable title.
  const live = { session_id: "g2", session_kind: "planner", session_name: "drafting epic", status: "active", archived: false };
  const d2 = flowDAG(env, { cards: [flowCard({ issue: 0, sessions: [live] })] }, "alpha/repo");
  const planners = flowNodesOf(d2, "planner");
  assert.equal(planners.length, 1, "active unsubmitted planner draft renders");
  assert.equal(planners[0].epoch, -1, "the draft sits in the Unreleased region");
  assert.equal(planners[0].label, "planner", "line 1 is the kind label, not the session name");
  assert.equal(planners[0].title, "drafting epic", "line 2 keeps the session name");
  // Every node in every DAG carries a readable label + title, and no node
  // repeats the same text on both lines (issue #340).
  for (const n of [...d.nodes, ...d2.nodes]) {
    assert.ok(n.label && n.title, `node ${n.id} has label + title`);
    assert.ok(!(n.label && n.title && n.label === n.title), `node ${n.id} does not repeat its label on line 2`);
  }
});

test("buildFlowDAG scopes planner issue links by issue_refs repo (issue #399)", async () => {
  const env = await flowModelEnv();
  // A planner on alpha/repo drafted issues in both repos: 11 in alpha/repo
  // and 305 in beta/repo. alpha/repo happens to have its OWN unrelated
  // issue #305 in the graph — a cross-repo ref must never link it.
  const planner = {
    session_id: "s_xr", session_kind: "planner", session_name: "plan epic", status: "closed", archived: false,
    repo: "alpha/repo", issue_refs: [{ repo: "alpha/repo", number: 11 }, { repo: "beta/repo", number: 305 }],
  };
  const board = {
    cards: [
      flowCard({ issue: 11, sessions: [planner] }),
      flowCard({ issue: 305, title: "alpha's own 305", sessions: [] }),
    ],
  };
  const d = flowDAG(env, board, "alpha/repo");
  const edges = flowEdgesOf(d, "planner_to_issue").map((e) => e.to).sort();
  assert.deepEqual([...edges], ["issue:11"], "planner links only to the issue whose ref repo matches the rendered repo");
  assert.ok(!d.nodes.some((n) => n.id === "issue:305" && n.title.includes("plan epic")), "cross-repo ref does not drag nodes across repos");
  // Same check case-insensitively: a differently-cased ref repo still matches.
  const dMixed = flowDAG(env, { cards: [flowCard({ issue: 11, sessions: [{ ...planner, issue_refs: [{ repo: "ALPHA/Repo", number: 11 }, { repo: "beta/repo", number: 305 }] }] })] }, "alpha/repo");
  assert.deepEqual([...flowEdgesOf(dMixed, "planner_to_issue").map((e) => e.to)], ["issue:11"], "ref repo match is case-insensitive");
  // Legacy fallback: a pre-issue_refs session still links via issue_numbers
  // when its own repo matches the rendered repo…
  const legacy = { session_id: "s_leg", session_kind: "planner", session_name: "plan legacy", status: "closed", archived: false, repo: "alpha/repo", issue_numbers: [11, 305] };
  const dLeg = flowDAG(env, { cards: [flowCard({ issue: 11, sessions: [legacy] }), flowCard({ issue: 305, sessions: [] })] }, "alpha/repo");
  assert.deepEqual([...flowEdgesOf(dLeg, "planner_to_issue").map((e) => e.to)].sort(), ["issue:11", "issue:305"], "legacy issue_numbers still link when s.repo matches");
  // …but not when the legacy session's repo is a different repo.
  const foreign = { ...legacy, repo: "beta/repo", issue_numbers: [305] };
  const dFor = flowDAG(env, { cards: [flowCard({ issue: 305, sessions: [foreign] })] }, "alpha/repo");
  assert.equal(flowEdgesOf(dFor, "planner_to_issue").length, 0, "legacy issue_numbers do not link when s.repo mismatches the rendered repo");
  // Union, not exclusivity: once any issue_ref exists (e.g. appended by a
  // later settings "Link Issue"), pre-existing legacy issue_numbers must still
  // link when s.repo matches the rendered repo — matching the Go board's
  // buildCards, which unions refs and IssueNumbers deduped by (repo, number).
  const mixed = {
    session_id: "s_mix", session_kind: "planner", session_name: "plan mixed", status: "closed", archived: false,
    repo: "alpha/repo", issue_refs: [{ repo: "alpha/repo", number: 12 }], issue_numbers: [11], issue_number: 0,
  };
  const dMix = flowDAG(env, { cards: [flowCard({ issue: 11, sessions: [mixed] }), flowCard({ issue: 12, sessions: [mixed] })] }, "alpha/repo");
  assert.deepEqual([...flowEdgesOf(dMix, "planner_to_issue").map((e) => e.to)].sort(), ["issue:11", "issue:12"], "legacy issue_numbers union with issue_refs when s.repo matches");
  // A legacy number is still repo-scoped even with refs present: a session
  // whose s.repo is foreign must not gain home-repo edges from its legacy list.
  const mixedForeign = { ...mixed, repo: "beta/repo", issue_numbers: [11] };
  const dMixF = flowDAG(env, { cards: [flowCard({ issue: 11, sessions: [mixedForeign] }), flowCard({ issue: 12, sessions: [mixedForeign] })] }, "alpha/repo");
  assert.deepEqual([...flowEdgesOf(dMixF, "planner_to_issue").map((e) => e.to)], ["issue:12"], "legacy list stays repo-scoped when refs exist");
  // Match buildCards' refs-confirmation gate for bare s.issue_number (PR #400 review):
  // when issue_refs exists and none confirms (repo, issue_number), bare issue_number
  // must not draw a planner_to_issue edge; when issue_refs is absent/empty it still links.
  const unconfirmedBare = { session_id: "s_bare_unconf", session_kind: "planner", session_name: "plan bare", status: "closed", archived: false, repo: "alpha/repo", issue_number: 51, issue_refs: [{ repo: "beta/repo", number: 305 }] };
  const dBareUnconf = flowDAG(env, { cards: [flowCard({ issue: 51, sessions: [unconfirmedBare] })] }, "alpha/repo");
  assert.equal(flowEdgesOf(dBareUnconf, "planner_to_issue").length, 0, "unconfirmed bare issue_number does not draw planner_to_issue when refs exist");
  const legacyBare = { session_id: "s_bare_leg", session_kind: "planner", session_name: "plan bare leg", status: "closed", archived: false, repo: "alpha/repo", issue_number: 51 };
  const dBareLeg = flowDAG(env, { cards: [flowCard({ issue: 51, sessions: [legacyBare] })] }, "alpha/repo");
  assert.deepEqual([...flowEdgesOf(dBareLeg, "planner_to_issue").map((e) => e.to)], ["issue:51"], "bare issue_number still links when issue_refs is absent");
});

test("buildFlowDAG links planner → issue → pr nodes with correctly typed edges", async () => {
  const env = await flowModelEnv();
  const planner = { session_id: "s_p", session_kind: "planner", session_name: "plan two", status: "closed", archived: false, issue_numbers: [11, 12] };
  const c11 = flowMerged(11, "2025-01-02T00:00:00Z", "v1.0.0");
  c11.sessions = [planner];
  const d = flowDAG(env, {
    tags: { "alpha/repo": [{ tag: "v1.0.0", name: "v1.0.0", published_at: "", html_url: "" }] },
    cards: [c11, flowCard({ issue: 12, sessions: [planner] })],
  }, "alpha/repo");
  assert.equal(flowNodesOf(d, "planner").length, 1, "one node for the planner session");
  assert.equal(flowNodesOf(d, "planner")[0].label, "planner", "kind label on line 1 (issue #340)");
  assert.equal(flowNodesOf(d, "planner")[0].title, "plan two", "session name stays on line 2");
  assert.equal(flowNodesOf(d, "issue").length, 2, "one node per real issue");
  // Spread into a host-realm array: node arrays come from the vm realm.
  assert.deepEqual(
    [...flowNodesOf(d, "issue")].map((n) => n.label).sort(),
    ["Issue #11", "Issue #12"],
    "kind-prefixed issue labels on line 1 (issue #345)",
  );
  assert.equal(flowNodesOf(d, "pr").length, 1, "one node per real PR");
  assert.equal(flowNodesOf(d, "release").length, 1);
  assert.equal(flowEdgesOf(d, "planner_to_issue").length, 2, "planner links to every spawned issue");
  assert.equal(flowEdgesOf(d, "issue_to_pr").length, 1);
  assert.equal(flowEdgesOf(d, "pr_to_release").length, 1, "merged PR without an audit links straight to the release");
  assert.equal(flowEdgesOf(d, "release_spine").length, 0, "a single release has no spine");
  for (const e of d.edges) {
    assert.ok(d.nodes.some((n) => n.id === e.from) && d.nodes.some((n) => n.id === e.to), `edge ${e.id} endpoints exist`);
  }
});

test("buildFlowDAG places a mixed merged+Unreleased planner in its issue's epoch, not Unreleased", async () => {
  const env = await flowModelEnv();
  const planner = { session_id: "s_mixed", session_kind: "planner", session_name: "plan mixed", status: "closed", archived: false, issue_numbers: [31, 32] };
  const mergedCard = flowMerged(31, "2025-01-02T00:00:00Z", "v1.0.0");
  mergedCard.sessions = [planner];
  const openCard = flowCard({ issue: 32, sessions: [planner] }); // open issue → Unreleased
  const d = flowDAG(env, {
    tags: { "alpha/repo": [{ tag: "v1.0.0", name: "v1.0.0", published_at: "", html_url: "" }] },
    cards: [mergedCard, openCard],
  }, "alpha/repo");
  const planners = flowNodesOf(d, "planner");
  assert.equal(planners.length, 1, "one planner node");
  const issue31 = d.nodes.find((n) => n.id === "issue:31");
  const issue32 = d.nodes.find((n) => n.id === "issue:32");
  assert.equal(issue32.epoch, -1, "the open issue stays in the Unreleased region");
  assert.notEqual(issue31.epoch, -1, "the merged issue sits in a shown epoch");
  // The -1 (Unreleased) issue must not win the min: the planner follows the
  // earliest real epoch its issues live in.
  assert.equal(planners[0].epoch, issue31.epoch, "planner follows the merged issue's epoch, not Unreleased");
  assert.equal(planners[0].stage, "planner", "planner stage, not drafts");
  // An all-Unreleased planner still falls back to the Unreleased region.
  const openPlanner = { session_id: "s_open", session_kind: "planner", session_name: "plan open", status: "closed", archived: false, issue_numbers: [41] };
  const d2 = flowDAG(env, { cards: [flowCard({ issue: 41, sessions: [openPlanner] })] }, "alpha/repo");
  const p2 = flowNodesOf(d2, "planner")[0];
  assert.equal(p2.epoch, -1, "all-Unreleased planner stays in the Unreleased region");
  assert.equal(p2.stage, "drafts");
});

test("buildFlowDAG matches a Pre-release Audit to its release with pr_to_audit + audit_to_release edges", async () => {
  const env = await flowModelEnv();
  const tags = [
    { tag: "v1.1.0", name: "v1.1.0", published_at: "2025-01-03T00:00:00Z", html_url: "" },
    { tag: "v1.0.0", name: "v1.0.0", published_at: "2025-01-01T00:00:00Z", html_url: "" },
  ];
  const audit = { session_id: "s_audit", session_kind: "planner", session_name: "Pre-release audit (v1.0.0..HEAD)", status: "closed", archived: false, started_at: "2025-01-02T00:00:00Z" };
  const board = {
    tags: { "alpha/repo": tags },
    cards: [
      Object.assign(flowMerged(21, "2025-01-02T00:00:00Z", "v1.1.0"), { sessions: [audit] }),
      flowMerged(22, "2025-01-05T00:00:00Z", "v1.1.0"),
    ],
  };
  const d = flowDAG(env, board, "alpha/repo");
  const audits = flowNodesOf(d, "audit");
  assert.equal(audits.length, 1, "one audit node for the audit session");
  assert.equal(audits[0].label, "audit", "kind label on line 1 (issue #340)");
  assert.equal(audits[0].title, "Pre-release audit (v1.0.0..HEAD)", "audit session name stays on line 2");
  assert.equal(audits[0].epoch, 1, "audit of (v1.0.0..HEAD) lands in the v1.1.0 epoch");
  assert.equal(flowEdgesOf(d, "pr_to_audit").length, 2, "both merged PRs of v1.1.0 fan into the audit");
  assert.equal(flowEdgesOf(d, "audit_to_release").length, 1);
  assert.equal(flowEdgesOf(d, "pr_to_release").length, 0, "no direct PR→release edges when an audit exists");
  const release = flowNodesOf(d, "release").find((n) => n.id === "release:v1.1.0");
  const spine = flowEdgesOf(d, "release_spine");
  assert.equal(spine.length, 1, "consecutive releases get a spine connector");
  assert.equal(spine[0].to, release.id);
});

test("buildFlowDAG places Unreleased audit nodes in a rank with finite geometry", async () => {
  const env = await flowModelEnv();
  // A rangeless audit (no ..HEAD range, no prev tag to match) legitimately
  // lands in the Unreleased region and must still be placed: finite box, an
  // Unreleased epoch spanning it, valid edge coords.
  const audit = { session_id: "s_audit_unrel", session_kind: "planner", session_name: "Pre-release audit (HEAD)", status: "closed", archived: false, started_at: "2025-01-02T00:00:00Z" };
  const board = {
    tags: { "alpha/repo": [{ tag: "v1.0.0", name: "v1.0.0", published_at: "", html_url: "" }] },
    cards: [
      Object.assign(flowMerged(41, "2025-01-01T00:00:00Z", "v1.0.0"), { sessions: [audit] }),
      flowCard({ issue: 42, title: "open after audit", sessions: [] }),
    ],
  };
  const d = flowDAG(env, board, "alpha/repo");
  const audits = flowNodesOf(d, "audit");
  assert.equal(audits.length, 1);
  assert.equal(audits[0].epoch, -1, "rangeless audit is Unreleased");
  assert.ok(Number.isFinite(audits[0].x) && Number.isFinite(audits[0].y) && audits[0].w > 0 && audits[0].h > 0, "audit node gets finite geometry");
  assert.ok(Number.isInteger(audits[0].rank), "audit node is placed into a rank");
  const unrel = d.epochs.find((e) => e.unreleased);
  assert.ok(unrel && unrel.label === "Unreleased", "Unreleased region exists");
  assert.ok(unrel.y != null && unrel.h > 0, "Unreleased epoch band spans the region vertically (y/h)");
  assert.ok(audits[0].y >= unrel.y - 1 && audits[0].y + audits[0].h <= unrel.y + unrel.h + 1, "audit node sits inside the Unreleased band");
  for (const e of d.edges) {
    assert.ok([e.x1, e.y1, e.x2, e.y2].every(Number.isFinite), `edge ${e.id} has finite coordinates`);
  }
});

test("buildFlowDAG drops historical audits aged off the tag list instead of sinking them into Unreleased", async () => {
  const env = await flowModelEnv();
  const tags = [
    { tag: "v1.1.0", name: "v1.1.0", published_at: "2025-01-03T00:00:00Z", html_url: "" },
    { tag: "v1.0.0", name: "v1.0.0", published_at: "2025-01-01T00:00:00Z", html_url: "" },
  ];
  // 1) prevTag absent from a non-empty hub tag list (base tag aged off the
  // hub tag list): dropped, not placed in Unreleased. started_at is newer
  // than the oldest shown publish date, so only the aged-off-base-tag rule
  // can drop it; the merged PRs fan straight into pr_to_release edges.
  const agedOff = { session_id: "s_aged", session_kind: "planner", session_name: "Pre-release audit (v0.9.0..HEAD)", status: "closed", archived: false, started_at: "2025-01-02T00:00:00Z" };
  const d1 = flowDAG(env, {
    tags: { "alpha/repo": tags },
    cards: [
      Object.assign(flowMerged(21, "2025-01-02T00:00:00Z", "v1.1.0"), { sessions: [agedOff] }),
      flowMerged(22, "2025-01-02T00:00:00Z", "v1.1.0"),
    ],
  }, "alpha/repo");
  assert.equal(flowNodesOf(d1, "audit").length, 0, "audit against an aged-off base tag is dropped");
  assert.equal(flowEdgesOf(d1, "pr_to_audit").length, 0, "no pr_to_audit edges for a dropped audit");
  assert.equal(flowEdgesOf(d1, "pr_to_release").length, 2, "merged PRs fan straight into their release");

  // 2) Rangeless audit whose timestamp predates the oldest shown release's
  // published_at: dropped as historical, not sunk into Unreleased.
  const stale = { session_id: "s_stale", session_kind: "planner", session_name: "Pre-release audit (HEAD)", status: "closed", archived: false, started_at: "2024-12-01T00:00:00Z" };
  const d2 = flowDAG(env, {
    tags: { "alpha/repo": tags },
    cards: [Object.assign(flowMerged(23, "2025-01-02T00:00:00Z", "v1.1.0"), { sessions: [stale] })],
  }, "alpha/repo");
  assert.equal(flowNodesOf(d2, "audit").length, 0, "audit older than the oldest shown release is dropped");
  assert.equal(flowEdgesOf(d2, "pr_to_release").length, 1, "its PR fans straight into the release");

  // Controls: with no hub tag list and no release-tagged cards, the drop
  // stays inert — the audit is kept in the Unreleased epoch.
  const freeAudit = { session_id: "s_free", session_kind: "planner", session_name: "Pre-release audit (v0.9.0..HEAD)", status: "closed", archived: false, started_at: "2024-12-01T00:00:00Z" };
  const d3 = flowDAG(env, {
    cards: [Object.assign(flowMerged(24, "2025-01-02T00:00:00Z", null), { sessions: [freeAudit] })],
  }, "alpha/repo");
  const audits3 = flowNodesOf(d3, "audit");
  assert.equal(audits3.length, 1, "no tag list anywhere: the drop stays inert");
  assert.equal(audits3[0].epoch, -1, "kept audit lands in the Unreleased epoch");

  // Control: prevTag IS listed — the audit still places in its release epoch.
  const listed = { session_id: "s_listed", session_kind: "planner", session_name: "Pre-release audit (v1.0.0..HEAD)", status: "closed", archived: false, started_at: "2025-01-02T00:00:00Z" };
  const d4 = flowDAG(env, {
    tags: { "alpha/repo": tags },
    cards: [Object.assign(flowMerged(25, "2025-01-02T00:00:00Z", "v1.1.0"), { sessions: [listed] })],
  }, "alpha/repo");
  const audits4 = flowNodesOf(d4, "audit");
  assert.equal(audits4.length, 1, "listed prevTag audit is kept");
  assert.equal(audits4[0].epoch, 1, "listed prevTag audit places in its release epoch");
});

test("buildFlowDAG gates the aged-off drop on the hub tag list and compares against the oldest published date", async () => {
  const env = await flowModelEnv();
  // 1) The card-inferred fallback tag list (no hub tags exposed) is a partial
  // heuristic: a prevTag absent from it merely means no merged card carries
  // that tag (e.g. an empty base release with zero merged PRs), not that it
  // aged off anything. The audit must NOT be dropped — it falls through to
  // the timestamp/Unreleased path.
  const inferred = { session_id: "s_inferred", session_kind: "planner", session_name: "Pre-release audit (v1.1.0..HEAD)", status: "closed", archived: false, started_at: "2025-01-02T00:00:00Z" };
  const d1 = flowDAG(env, {
    cards: [Object.assign(flowMerged(26, "2025-01-02T00:00:00Z", "v1.2.0"), { sessions: [inferred] })],
  }, "alpha/repo");
  const audits1 = flowNodesOf(d1, "audit");
  assert.equal(audits1.length, 1, "card-inferred tag list does not authorize an aged-off drop");
  assert.equal(audits1[0].epoch, -1, "inferred-list audit falls through to Unreleased");

  // 2) Non-semver tags keep GitHub's newest-first order, so epochList[0] may
  // be the NEWEST shown release. The stale-timestamp cutoff must compare
  // against the MIN publishedAt across shown releases: an audit newer than
  // the oldest shown release is kept and bracket-placed, not dropped.
  const looseTags = [
    { tag: "rel-2025-06-01", name: "rel-2025-06-01", published_at: "2025-06-01T00:00:00Z", html_url: "" },
    { tag: "rel-2025-01-01", name: "rel-2025-01-01", published_at: "2025-01-01T00:00:00Z", html_url: "" },
  ];
  const between = { session_id: "s_between", session_kind: "planner", session_name: "Pre-release audit (HEAD)", status: "closed", archived: false, started_at: "2025-03-01T00:00:00Z" };
  const d2 = flowDAG(env, {
    tags: { "alpha/repo": looseTags },
    cards: [Object.assign(flowMerged(27, "2025-03-02T00:00:00Z", "rel-2025-06-01"), { sessions: [between] })],
  }, "alpha/repo");
  const audits2 = flowNodesOf(d2, "audit");
  assert.equal(audits2.length, 1, "audit newer than the oldest shown release is kept with loose tags");
  assert.equal(audits2[0].epoch, 0, "bracket fallback places it between the two shown releases");

  // Control: an audit older than the MIN publishedAt is still dropped.
  const veryOld = { session_id: "s_veryold", session_kind: "planner", session_name: "Pre-release audit (HEAD)", status: "closed", archived: false, started_at: "2024-12-01T00:00:00Z" };
  const d3 = flowDAG(env, {
    tags: { "alpha/repo": looseTags },
    cards: [Object.assign(flowMerged(28, "2025-03-02T00:00:00Z", "rel-2025-06-01"), { sessions: [veryOld] })],
  }, "alpha/repo");
  assert.equal(flowNodesOf(d3, "audit").length, 0, "audit older than the oldest shown release is dropped");
});

test("buildFlowDAG produces depends_on edges with topological Unreleased ranks and survives blocked_by cycles", async () => {
  const env = await flowModelEnv();
  const d = flowDAG(env, { cards: [flowCard({ issue: 10 }), flowCard({ issue: 11, blocked: [10] }), flowCard({ issue: 12, blocked: [11] })] }, "alpha/repo");
  assert.equal(flowEdgesOf(d, "depends_on").length, 2, "one edge per declared dep");
  // Issue #339: rank is now the intra-band stage-column index, so all open
  // issues share the single issues column; the topological (depends_on depth)
  // order shows up as the vertical stack within that column.
  const node = (n) => d.nodes.find((x) => x.id === `issue:${n}`);
  assert.equal(node(10).rank, node(11).rank, "open issues share one issues-column rank");
  assert.equal(node(11).rank, node(12).rank);
  assert.ok(node(11).y > node(10).y && node(12).y > node(11).y, "downstream open issues stack below their dependencies");
  assert.ok(d.epochs.some((e) => e.label === "Unreleased" && e.unreleased), "open wave renders an Unreleased region");
  // A blocked_by cycle must not hang or crash: finite geometry, both edges kept.
  const g = flowDAG(env, { cards: [flowCard({ issue: 20, blocked: [21] }), flowCard({ issue: 21, blocked: [20] })] }, "alpha/repo");
  assert.equal(flowEdgesOf(g, "depends_on").length, 2);
  assert.ok(g.nodes.every((n) => Number.isFinite(n.x) && Number.isFinite(n.y)), "cycle geometry stays finite");
});

test("buildFlowDAG attaches a release_draft node after its release with a release_to_notes edge", async () => {
  const env = await flowModelEnv();
  const draft = { session_id: "s_draft", session_kind: "release-draft", session_name: "alpha/repo", status: "closed", archived: false, tag: "v1.0.0", started_at: "2025-01-02T00:00:00Z" }; // CI names draft sessions after the repo
  const board = {
    tags: { "alpha/repo": [{ tag: "v1.0.0", name: "v1.0.0", published_at: "", html_url: "" }] },
    cards: [Object.assign(flowMerged(31, "2025-01-01T00:00:00Z", "v1.0.0"), { sessions: [draft] })],
  };
  const d = flowDAG(env, board, "alpha/repo");
  const drafts = flowNodesOf(d, "release_draft");
  assert.equal(drafts.length, 1);
  assert.equal(drafts[0].label, "release notes", "kind label on line 1 (issue #340)");
  assert.equal(drafts[0].title, "v1.0.0", "line 2 is the tag, not the repo-name session_name");
  const notes = flowEdgesOf(d, "release_to_notes");
  assert.equal(notes.length, 1);
  assert.equal(notes[0].from, "release:v1.0.0");
  assert.equal(notes[0].to, drafts[0].id);
  assert.ok(drafts[0].x > d.nodes.find((n) => n.id === "release:v1.0.0").x, "the draft sits right of its release");
});

test("buildFlowDAG geometry: finite non-overlapping nodes and a tightly bounded canvas", async () => {
  const env = await flowModelEnv();
  const tags = ["v1.0.0", "v1.0.1"].map((t) => ({ tag: t, name: t, published_at: "", html_url: "" }));
  const cards = [
    flowMerged(1, "2025-01-01T00:00:00Z", "v1.0.0"),
    flowMerged(2, "2025-01-05T00:00:00Z", "v1.0.1"),
    flowCard({ issue: 3, title: "open three" }),
    flowCard({ issue: 4, title: "open four", blocked: [3] }),
  ];
  const d = flowDAG(env, { cards, tags: { "alpha/repo": tags } }, "alpha/repo");
  assert.ok(d.nodes.length >= 6, "issues, PRs and releases all placed");
  for (const n of d.nodes) {
    assert.ok(Number.isFinite(n.x) && Number.isFinite(n.y) && n.w > 0 && n.h > 0, `finite box for ${n.id}`);
    assert.ok(Number.isInteger(n.rank) && Number.isInteger(n.lane), `rank/lane for ${n.id}`);
  }
  for (let i = 0; i < d.nodes.length; i++) {
    for (let j = i + 1; j < d.nodes.length; j++) {
      const a = d.nodes[i], b = d.nodes[j];
      const overlaps = a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;
      assert.ok(!overlaps, `${a.id} and ${b.id} do not overlap`);
    }
  }
  const right = Math.max(...d.nodes.map((n) => n.x + n.w));
  const bottom = Math.max(...d.nodes.map((n) => n.y + n.h));
  assert.ok(d.width >= right && d.width - right <= 8, "canvas width tightly bounds the nodes");
  assert.ok(d.height >= bottom && d.height - bottom <= 8, "canvas height tightly bounds the nodes");
  for (const e of d.edges) {
    assert.ok([e.x1, e.y1, e.x2, e.y2].every(Number.isFinite), `finite endpoints for ${e.id}`);
  }
});

test("buildFlowDAG stacks releases as vertical bands (asc/desc) with horizontal stage columns", async () => {
  const env = await flowModelEnv();
  const tags = ["v2.0.0", "v1.1.0", "v1.0.0"].map((t) => ({ tag: t, name: t, published_at: "", html_url: "" }));
  const cards = [
    flowMerged(1, "2025-01-01T00:00:00Z", "v1.0.0"),
    flowMerged(2, "2025-01-03T00:00:00Z", "v1.1.0"),
    flowMerged(3, "2025-01-05T00:00:00Z", "v2.0.0"),
  ];
  const board = { cards, tags: { "alpha/repo": tags } };
  const node = (d, id) => { const n = d.nodes.find((x) => x.id === id); assert.ok(n, `${id} exists`); return n; };
  const asc = flowDAG(env, board, "alpha/repo");
  assert.ok(node(asc, "release:v1.0.0").y < node(asc, "release:v1.1.0").y && node(asc, "release:v1.1.0").y < node(asc, "release:v2.0.0").y,
    "asc: release bands stack oldest top → newest bottom");
  // Within a band the causal flow stays horizontal: issues column left of
  // the PR column left of the audit/release columns.
  assert.ok(node(asc, "issue:2").x < node(asc, "pr:102").x && node(asc, "pr:102").x < node(asc, "release:v1.1.0").x,
    "issues → PRs → release read left→right within a band");
  const desc = flowDAG(env, board, "alpha/repo", { sort: "desc" });
  assert.ok(node(desc, "release:v2.0.0").y < node(desc, "release:v1.1.0").y && node(desc, "release:v1.1.0").y < node(desc, "release:v1.0.0").y,
    "desc: newest release band on top, oldest at the bottom");
});

test("buildFlowDAG two-pass barycenter: backward sweep re-aligns issues against the PR column", async () => {
  const env = await flowModelEnv();
  const tags = [{ tag: "v1.0.0", name: "v1.0.0", published_at: "", html_url: "" }];
  const merged = (n) => ({ number: n, title: `pr ${n}`, state: "merged", merged: true, merged_at: "2025-01-01T00:00:00Z" });
  const card = (issue, pr) => flowCard({ issue, pr: merged(pr), release: { tag: "v1.0.0", name: "v1.0.0", published_at: "", html_url: "" } });
  // Issue #2 owns the two low-numbered PRs (101/102) while issues #1 and #3
  // both link pr:103. The backward barycenter sweep must then reorder the
  // issues column to [#2, #1, #3] so rows align with the PRs. A regression
  // that indexes the reversed stage order with forward indexes compares
  // issues against nothing (sweep no-ops) and the issues column stays in
  // #1/#2/#3 order.
  const board = {
    tags: { "alpha/repo": tags },
    cards: [card(2, 101), card(2, 102), card(1, 103), card(3, 103)],
  };
  const d = flowDAG(env, board, "alpha/repo");
  const y = (id) => { const n = d.nodes.find((x) => x.id === id); assert.ok(n, `${id} exists`); return n.y; };
  assert.ok(y("issue:2") < y("issue:1") && y("issue:1") < y("issue:3"),
    "backward pass reorders issues [#2, #1, #3] against the PR rows");
  assert.ok(y("pr:101") < y("pr:102") && y("pr:102") < y("pr:103"),
    "PR rows keep natural number order here");
});

test("buildFlowDAG keeps the Unreleased band adjacent to the newest release band under both sorts", async () => {
  const env = await flowModelEnv();
  const tags = ["v2.0.0", "v1.0.0"].map((t) => ({ tag: t, name: t, published_at: "", html_url: "" }));
  const board = {
    tags: { "alpha/repo": tags },
    cards: [flowMerged(1, "2025-01-01T00:00:00Z", "v1.0.0"), flowMerged(2, "2025-01-05T00:00:00Z", "v2.0.0"), flowCard({ issue: 3, title: "in flight" })],
  };
  const bandOf = (d, label) => d.epochs.find((e) => e.label === label);
  const asc = flowDAG(env, board, "alpha/repo");
  const ascUnrel = bandOf(asc, "Unreleased");
  const ascNewest = bandOf(asc, "v2.0.0");
  assert.ok(ascUnrel && ascNewest, "both bands present");
  assert.ok(ascUnrel.y >= ascNewest.y + ascNewest.h && ascUnrel.y - (ascNewest.y + ascNewest.h) <= 64,
    "asc: Unreleased band sits directly below the newest release band");
  assert.ok(Math.min(...asc.nodes.filter((n) => n.epoch === -1).map((n) => n.y)) > Math.max(...flowNodesOf(asc, "release").map((n) => n.y)),
    "asc: Unreleased band is the very bottom of the stack");
  const desc = flowDAG(env, board, "alpha/repo", { sort: "desc" });
  const descUnrel = bandOf(desc, "Unreleased");
  const descNewest = bandOf(desc, "v2.0.0");
  assert.ok(descNewest.y >= descUnrel.y + descUnrel.h && descNewest.y - (descUnrel.y + descUnrel.h) <= 64,
    "desc: newest release band sits directly below the Unreleased band");
  assert.ok(Math.max(...desc.nodes.filter((n) => n.epoch === -1).map((n) => n.y)) < Math.min(...flowNodesOf(desc, "release").map((n) => n.y)),
    "desc: Unreleased band is the very top of the stack");
});

test("release_spine (and cross-epoch planner_to_issue) edges cross bands as vertical béziers, flipping under desc", async () => {
  const env = await flowModelEnv();
  const tags = ["v2.0.0", "v1.1.0", "v1.0.0"].map((t) => ({ tag: t, name: t, published_at: "", html_url: "" }));
  const c1 = flowMerged(1, "2025-01-01T00:00:00Z", "v1.0.0");
  const spanning = { session_id: "s_span", session_kind: "planner", session_name: "spanning plan", status: "closed", archived: false, issue_numbers: [1, 3] };
  c1.sessions = [spanning]; // planner spans the v1.0.0 and v2.0.0 epochs
  const board = { cards: [c1, flowMerged(2, "2025-01-03T00:00:00Z", "v1.1.0"), flowMerged(3, "2025-01-05T00:00:00Z", "v2.0.0")], tags: { "alpha/repo": tags } };
  const node = (d, id) => d.nodes.find((n) => n.id === id);
  for (const sort of ["asc", "desc"]) {
    const d = flowDAG(env, board, "alpha/repo", { sort });
    const spine = flowEdgesOf(d, "release_spine");
    assert.equal(spine.length, 2, `one spine edge per consecutive release pair (${sort})`);
    for (const e of spine) {
      assert.equal(e.vertical, true, `cross-band spine edge is flagged vertical (${sort})`);
      assert.ok([e.x1, e.y1, e.x2, e.y2].every(Number.isFinite), `finite endpoints for ${e.id}`);
      const a = node(d, e.from), b = node(d, e.to);
      if (sort === "asc") {
        assert.ok(a.y < b.y, `asc: ${e.from} (older) above ${e.to} (newer)`);
        assert.equal(e.y1, a.y + a.h, "source bottom edge");
        assert.equal(e.y2, b.y, "target top edge");
      } else {
        assert.ok(b.y < a.y, `desc: ${e.to} (newer) above ${e.from} — direction flips`);
        assert.equal(e.y1, a.y, "source top edge");
        assert.equal(e.y2, b.y + b.h, "target bottom edge");
      }
    }
    // Same-band edges stay horizontal (no vertical flag, right→left centers).
    for (const e of flowEdgesOf(d, "issue_to_pr")) {
      assert.ok(!e.vertical, `issue_to_pr stays horizontal (${sort})`);
    }
    // A planner whose earliest epoch precedes a linked issue's later epoch
    // draws a vertical cross-band edge too.
    const plan3 = d.edges.find((e) => e.kind === "planner_to_issue" && e.to === "issue:3");
    assert.ok(plan3 && plan3.vertical, `planner→issue:3 crosses bands vertically (${sort})`);
    const plan1 = d.edges.find((e) => e.kind === "planner_to_issue" && e.to === "issue:1");
    assert.ok(plan1 && !plan1.vertical, `planner→issue:1 shares the planner's band (${sort})`);
  }
});

test("buildFlowDAG sorts shown tags by semver asc/desc and keeps non-parseable tags in hub order", async () => {
  const env = await flowModelEnv();
  // Hub (newest-first) order with loose tags interleaved; the window keeps all.
  const tags = ["v2.0.0", "nightly", "v1.0.0", "v1.0.0-rc.1", "snapshot"].map((t) => ({ tag: t, name: t, published_at: "", html_url: "" }));
  const cards = tags.map((t, i) => flowMerged(50 + i, `2025-01-0${i + 1}T00:00:00Z`, t.tag));
  const board = { cards, tags: { "alpha/repo": tags } };
  const orderOf = (d) => [...flowNodesOf(d, "release")].sort((a, b) => a.y - b.y).map((n) => n.id.replace("release:", ""));
  assert.deepEqual(orderOf(flowDAG(env, board, "alpha/repo")),
    ["v1.0.0-rc.1", "v1.0.0", "v2.0.0", "nightly", "snapshot"],
    "semver asc bands; non-parseable tags keep hub relative order at the end");
  assert.deepEqual(orderOf(flowDAG(env, board, "alpha/repo", { sort: "desc" })),
    ["snapshot", "nightly", "v2.0.0", "v1.0.0", "v1.0.0-rc.1"],
    "desc reverses the band stack");
});

test("flowCompareSemverTag mirrors pkg/hub/board_releases.go semver ordering", async () => {
  const env = await flowModelEnv();
  const cmp = env.context.flowCompareSemverTag;
  assert.ok(cmp("v1.0.0-rc.1", "v1.0.0") < 0, "a pre-release sorts lower than its release");
  assert.ok(cmp("v1.0.0", "v1.0.1") < 0 && cmp("v1.9.9", "v1.10.0") < 0 && cmp("v1.10.0", "v2.0.0") < 0,
    "major/minor/patch compare numerically, not lexicographically");
  assert.equal(cmp("v1.2.3", "v1.2.3"), 0, "equal tags compare equal");
  assert.ok(cmp("v1.0.0-rc.2", "v1.0.0-rc.11") < 0, "numeric identifiers compare as integers, not strings");
  assert.ok(cmp("v1.0.0-1", "v1.0.0-alpha") < 0, "numeric identifiers sort lower than alphanumeric");
  assert.ok(cmp("v1.0.0-rc.1", "v1.0.0-rc.1.1") < 0, "a shorter prefix identifier list is older");
  assert.equal(cmp("snapshot-1", "v1.0.0"), 0, "non-semver tags are not comparable (hub order kept)");
  assert.equal(env.context.flowParseSemver("v0.1"), null, "floating aliases do not parse");
  assert.equal(env.context.flowParseSemver("snapshot-1"), null, "non-version tags do not parse");
  const parsed = env.context.flowParseSemver("v1.2.3-rc.1");
  assert.equal(parsed.major, 1);
  assert.equal(parsed.minor, 2);
  assert.equal(parsed.patch, 3);
  assert.equal(parsed.pre, "-rc.1");
});

function flowBoardFixture() {
  return {
    github_configured: true,
    latest_tags: { "alpha/repo": "v1.0.0", "beta/repo": "v2.0.0" },
    cards: [
      flowMerged(1, "2025-01-01T00:00:00Z", "v1.0.0"),
      flowMerged(2, "2025-01-05T00:00:00Z", null),
      flowCard({ repo: "alpha/repo", issue: 3, title: "alpha in flight", sessions: [{ session_id: "s_alpha", status: "active", session_kind: "write-branch", archived: false, updated_at: "2025-01-10T00:00:00Z" }] }),
      flowCard({ repo: "beta/repo", issue: 7, title: "beta planned" }),
      flowCard({ repo: "beta/repo", issue: 8, title: "beta blocked by 7", blocked: [7], sessions: [{ session_id: "s_beta", status: "active", session_kind: "interactive", archived: false, updated_at: "2025-02-01T00:00:00Z" }] }),
    ],
  };
}

const flowCanvas = (env) => findChildrenByClass(env.element("#flow-view"), "flow-canvas");

// Deep collector: flow nodes live inside .flow-canvas > .flow-stage.
const flowNodeEls = (env) => {
  const out = [];
  const walk = (n) => {
    if (n.getAttribute && n.classList && n.classList.contains("flow-node")) out.push(n);
    for (const c of n.children || []) if (c && c.tagName) walk(c);
  };
  walk(env.element("#flow-view"));
  return out;
};

test("flow view boots into the layered canvas; 'all' resolves to the most recently active repo", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture() });
  assert.ok(env.element("#view-flow").classList.contains("active"), "flow tab active");
  assert.equal(env.element("#board").hidden, true, "factory board stays hidden");
  // Boot fetch + one auth-resolution refresh: loadAuthInfo repaints every
  // board-family view (isBoardFamilyView), so the flow view repaints once
  // auth resolves — same as the factory board.
  await waitFor(() => env.boardCalls() >= 2, { what: "auth-refresh board repaint" });
  await waitFor(() => flowNodeEls(env).length >= 2, { what: "flow nodes" });
  const sel = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];
  assert.equal(sel.value, "beta/repo", "'all' resolves to the repo with the newest boardUpdatedAt");
  assert.equal(findChildrenByClass(env.element("#flow-view"), "board-filter-window").length, 1, "release-window filter present");
  const text = textTree(env.element("#flow-view"));
  assert.ok(text.includes("beta planned") && !text.includes("alpha in flight"), "beta cards shown, alpha absent");
  assert.ok(text.includes("Unreleased"), "Unreleased epoch header for the in-flight open wave");
  // Tab switch from sessions: fetches /api/board and paints (no #flow hash route).
  const env2 = await bootApp({ boardResponse: flowBoardFixture() });
  assert.equal(env2.boardCalls(), 0, "sessions boot does not fetch /api/board");
  env2.element("#view-flow").click();
  await waitFor(() => env2.boardCalls() >= 1 && flowNodeEls(env2).length >= 1, { what: "flow nodes after tab switch" });
  assert.ok(env2.element("#view-flow").classList.contains("active"));
});

test("flow view draws a grey divider in the gutter between adjacent bands, never for a single band (issue #359)", async () => {
  const stageOf = (env) => findChildrenByClass(env.element("#flow-view"), "flow-stage")[0];
  const dividersOf = (stage) => (stage.children || []).filter((c) => c.classList && c.classList.contains("flow-band-divider"));
  // Single-band view: flowBoardFixture's default repo (beta/repo) has only
  // untagged cards, so it renders one band (Unreleased) and no divider.
  const env = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture() });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  assert.equal(findChildrenByClass(env.element("#flow-view"), "flow-epoch").length, 1, "one band label for beta/repo");
  assert.equal(dividersOf(stageOf(env)).length, 0, "no divider in a single-band view");
  // Two-band view: same fixture plus a beta card merged under v2.0.0, so the
  // repo renders v2.0.0 + Unreleased — exactly one divider, centered in the
  // 48px FLOW_BAND_GAP (i.e. 24px above the lower band's top edge).
  const twoBand = flowBoardFixture();
  twoBand.cards.push({ ...flowMerged(9, "2025-01-20T00:00:00Z", "v2.0.0"), repo: "beta/repo" });
  const env2 = await bootApp({ storedView: "flow", boardResponse: twoBand });
  await waitFor(() => flowNodeEls(env2).length >= 2, { what: "flow nodes" });
  await waitFor(() => dividersOf(stageOf(env2)).length === 1, { what: "band divider" });
  const epochs = findChildrenByClass(env2.element("#flow-view"), "flow-epoch");
  assert.equal(epochs.length, 2, "two band labels (v2.0.0 + Unreleased)");
  const lowerTop = parseFloat(epochs[1].style.top);
  assert.ok(Number.isFinite(lowerTop), "lower band label positioned");
  assert.equal(parseFloat(dividersOf(stageOf(env2))[0].style.top), lowerTop - 24, "divider centered in the 48px gutter");
});

test("flow node click opens Card Detail in #flow-view and back returns to the canvas", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture() });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  const node = flowNodeEls(env).find((n) => n.getAttribute("data-card-key"));
  assert.ok(node, "issue node carries data-card-key");
  node.click();
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "card-detail").length === 1, { what: "card detail in flow pane" });
  assert.match(env.location.hash, /^#task\/beta\/repo\//, "node click sets the #task/ deep link");
  const back = findButtonByText(env.element("#flow-view"), "← Back to flow");
  assert.ok(back, "back button labeled for the flow view");
  back.click();
  await waitFor(() => flowCanvas(env).length === 1 && findChildrenByClass(env.element("#flow-view"), "card-detail").length === 0, { what: "canvas restored" });
  assert.equal(env.location.hash, "flow", "back restores the flow view's canonical hash (issue #757), not a cleared fragment");
});

test("Shift+Tab in the flow view does not cycle the thinking level", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture() });
  let prevented = false;
  env.document._fire("keydown", { key: "Tab", shiftKey: true, target: env.document.body, preventDefault() { prevented = true; } });
  assert.equal(prevented, false, "preventDefault not called in the flow view");
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(cycleCalls(env).length, 0, "no cycle_thinking_level in the flow view");
});

test("issue-modal submit refreshes the board in the flow view", async () => {
  const env = await bootApp({ storedView: "flow", meResponse: wipMe, boardResponse: flowBoardFixture() });
  const before = env.boardCalls();
  env.element("#im-repo").value = "alpha/repo";
  env.element("#im-title").value = "flow view refresh probe";
  env.element("#issue-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.boardActionCalls().some((c) => c.url === "/api/board/issues"), { what: "issues POST" });
  await waitFor(() => env.boardCalls() > before, { what: "board refresh after create from flow view" });
});

// ───────── flow view v2.1 (issue #330): lineage hover, window, auto-scroll

test("computeLineage returns the transitive upstream + downstream closure incl. self", async () => {
  const env = await flowModelEnv();
  const nodes = [{ id: "a" }, { id: "b" }, { id: "c" }, { id: "d" }, { id: "z" }];
  const edges = [
    { id: "e1", from: "a", to: "b" },
    { id: "e2", from: "b", to: "c" },
    { id: "e3", from: "c", to: "d" },
    { id: "e4", from: "x", to: "a" }, // x is an upstream ancestor of a..d
  ];
  const mid = env.context.computeLineage(nodes, edges, "b");
  assert.deepEqual([...mid.nodes].sort(), ["a", "b", "c", "d", "x"], "ancestors + descendants + self, transitive both ways (x feeds a)");
  assert.deepEqual([...mid.edges].sort(), ["e1", "e2", "e3", "e4"], "every edge on the connected lineage");
  const leaf = env.context.computeLineage(nodes, edges, "d");
  assert.deepEqual([...leaf.nodes].sort(), ["a", "b", "c", "d", "x"], "from a leaf the whole upstream chain lights");
  const isolated = env.context.computeLineage(nodes, edges, "z");
  assert.deepEqual([...isolated.nodes], ["z"], "an edgeless node's lineage is just itself");
  assert.equal(isolated.edges.size, 0, "no edges for an edgeless node");
});

test("computeLineage is empty-safe for unknown ids and cycle-safe on blocked_by loops", async () => {
  const env = await flowModelEnv();
  const empty = env.context.computeLineage([], [], "issue:1");
  assert.equal(empty.nodes.size, 0, "no nodes for an empty graph");
  assert.equal(empty.edges.size, 0, "no edges for an empty graph");
  const unknown = env.context.computeLineage([{ id: "issue:1" }], [{ id: "e1", from: "issue:1", to: "issue:2" }], "issue:99");
  assert.equal(unknown.nodes.size, 0, "unknown id yields empty lineage");
  const noId = env.context.computeLineage([{ id: "issue:1" }], [], null);
  assert.equal(noId.nodes.size, 0, "null id yields empty lineage");
  const lonely = env.context.computeLineage([{ id: "issue:5" }], [], "issue:5");
  assert.deepEqual([...lonely.nodes], ["issue:5"], "isolated node's lineage is itself");
  // Cycle: a → b → a must terminate and light the whole loop.
  const cyc = env.context.computeLineage([{ id: "a" }, { id: "b" }], [{ id: "e1", from: "a", to: "b" }, { id: "e2", from: "b", to: "a" }], "a");
  assert.deepEqual([...cyc.nodes].sort(), ["a", "b"], "cycle closure is finite");
  assert.deepEqual([...cyc.edges].sort(), ["e1", "e2"]);
});

test("flowScrollBoxToLatest pins the outer flow view (the real vertical scroller) to the newest end of the stack (clamped at zero)", async () => {
  const env = await flowModelEnv();
  const tall = { scrollHeight: 2000, clientHeight: 500 };
  assert.equal(env.context.flowScrollBoxToLatest(tall, "asc"), 1500, "asc scrolls scrollHeight - clientHeight");
  assert.equal(tall.scrollTop, 1500, "scrollTop applied to the #flow-view box");
  assert.equal(env.context.flowScrollBoxToLatest({ scrollHeight: 2000, clientHeight: 500 }, "desc"), 0, "desc lands on the top (Unreleased) end");
  const fits = { scrollHeight: 100, clientHeight: 500, scrollTop: 42 };
  assert.equal(env.context.flowScrollBoxToLatest(fits, "asc"), 0, "a box whose content fits never scrolls");
  assert.equal(fits.scrollTop, 0);
  const junk = {};
  assert.equal(env.context.flowScrollBoxToLatest(junk, "asc"), 0, "missing metrics are safe");
  assert.equal(junk.scrollTop, 0);
});

test("flow view auto-scrolls to the newest end on first render and window change, not on refresh", async () => {
  // The fake DOM does no layout, so feed fake scroll metrics via the
  // prototype: scrollHeight 5000 / clientHeight 500 → bottom edge = 4500.
  // (No-op setters keep FakeElement's own scrollHeight = 0 assignment legal.)
  Object.defineProperty(FakeElement.prototype, "scrollHeight", { configurable: true, get() { return 5000; }, set() {} });
  Object.defineProperty(FakeElement.prototype, "clientHeight", { configurable: true, get() { return 500; }, set() {} });
  try {
    // Boot on sessions (no board fetch), then switch to flow: the tab switch
    // triggers exactly one loadBoard() → one renderFlow() with no auth
    // repaint racing, so the first-render scroll assertion is deterministic.
    const env = await bootApp({ boardResponse: flowBoardFixture() });
    env.element("#view-flow").click();
    await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes after tab switch" });
    // #flow-view (not the inner .flow-canvas) is the vertical scroller and
    // must be pinned to the newest end.
    const flowBox = env.element("#flow-view");
    assert.equal(flowBox.scrollTop, 4500, "initial render pins #flow-view to the newest (bottom) end");
    // A plain re-render (repo switch) rebuilds the stage but keeps the user's
    // scroll position: simulate the user scrolling away first and require it
    // to stay (issue #337 — the old assertion passed trivially on
    // reset-to-zero because the whole subtree was rebuilt).
    flowBox.scrollTop = 123;
    const canvasBefore = flowCanvas(env)[0];
    const repoSel = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];
    repoSel.value = "alpha/repo";
    repoSel.onchange();
    await waitFor(() => flowNodeEls(env).length >= 1 && flowCanvas(env).length === 1 && flowNodeEls(env).some((n) => n.getAttribute("data-node-kind") === "release"), { what: "repo-switch repaint" });
    assert.equal(flowCanvas(env)[0], canvasBefore, "repo switch keeps the same canvas element instance");
    assert.equal(flowBox.scrollTop, 123, "repo switch does not yank the scroll");
    // Release-window change re-renders AND guides the eye back to the edge.
    const winSel = findChildrenByClass(env.element("#flow-view"), "board-filter-window")[0];
    winSel.value = "All";
    winSel.onchange();
    await waitFor(() => flowNodeEls(env).length >= 1, { what: "window-change repaint" });
    assert.equal(flowBox.scrollTop, 4500, "window change re-scrolls to the newest end");
    // Sort flip to desc re-pins to the top (the newest band under desc).
    flowBox.scrollTop = 4321; // simulate the user scrolled away again
    const sortSel = findChildrenByClass(env.element("#flow-view"), "board-filter-sort")[0];
    sortSel.value = "desc";
    sortSel.onchange();
    await waitFor(() => flowNodeEls(env).length >= 1, { what: "sort-change repaint" });
    assert.equal(flowBox.scrollTop, 0, "desc sort pins #flow-view to the top (newest end)");
  } finally {
    delete FakeElement.prototype.scrollHeight;
    delete FakeElement.prototype.clientHeight;
  }
});

test("flow board_updated/session_updated repaints keep the same chrome instances and canvas scroll (issue #337)", async () => {
  // Mirrors the #271 board test: hub-event repaints must not rebuild #flow-view
  // wholesale — the canvas scroll, #flow-view scroll, and toolbar select DOM
  // instances all survive an unchanged-payload repaint.
  const env = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture() });
  await waitFor(() => flowNodeEls(env).length >= 2, { what: "flow nodes" });
  await waitFor(() => env.boardCalls() >= 2, { what: "auth-resolution repaint settled" });
  const repoSel = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];
  const winSel = findChildrenByClass(env.element("#flow-view"), "board-filter-window")[0];
  const canvas = flowCanvas(env)[0];
  canvas.scrollLeft = 123;
  env.element("#flow-view").scrollTop = 45;

  const calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-03T00:00:10Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "debounced board_updated refetch" });
  await new Promise((r) => setTimeout(r, 80)); // let the repaint settle

  assert.equal(flowCanvas(env)[0], canvas, "canvas element is the same instance across the repaint");
  assert.equal(flowCanvas(env)[0].scrollLeft, 123, "canvas scrollLeft preserved across the repaint");
  assert.equal(env.element("#flow-view").scrollTop, 45, "#flow-view scrollTop preserved across the repaint");
  assert.equal(findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0], repoSel, "repo select is the same element instance");
  assert.equal(findChildrenByClass(env.element("#flow-view"), "board-filter-window")[0], winSel, "window select is the same element instance");
  assert.ok(flowNodeEls(env).length >= 2, "nodes still rendered after the repaint");

  // session_updated (fired for ANY session, any repo) must not yank the
  // canvas either.
  const calls2 = env.boardCalls();
  env.fireHubEvent({ type: "session_updated", session: { ...baseMeta, updated_at: "2025-01-03T00:00:12Z" } });
  await waitFor(() => env.boardCalls() > calls2, { what: "debounced session_updated refetch" });
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(flowCanvas(env)[0], canvas, "canvas survives the session_updated repaint");
  assert.equal(flowCanvas(env)[0].scrollLeft, 123, "scrollLeft still preserved after session_updated");
  assert.equal(env.element("#flow-view").scrollTop, 45, "#flow-view scrollTop still preserved");
  assert.equal(findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0], repoSel, "repo select is still the same instance");
  assert.equal(findChildrenByClass(env.element("#flow-view"), "board-filter-window")[0], winSel, "window select is still the same instance");
});

test("flow repo-drop guard + resolved-repo DAG track flowState.repo on transient payloads (review #343)", async () => {
  // syncFlowChrome must return the RESOLVED repo (the one buildFlowDAG
  // renders for), and the board's #271/#280 repo-drop guard must apply here:
  // a transient /api/board payload that omits the selected repo must not
  // silently render another repo's DAG.
  const env = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture() });
  await waitFor(() => flowNodeEls(env).length >= 2, { what: "flow nodes" });
  await waitFor(() => env.boardCalls() >= 2, { what: "auth-resolution repaint settled" });
  const repoSel = () => findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];
  // Select beta/repo; the DAG must be beta's.
  repoSel().value = "beta/repo";
  repoSel().onchange();
  await waitFor(() => flowNodeEls(env).some((n) => n.getAttribute("data-node-id") === "issue:7"), { what: "beta DAG" });
  assert.equal(JSON.parse(env.storage.get("piworkbench.flowState")).repo, "beta/repo", "selection persists in the store");

  // Transient EMPTY payload (hub board cache rebuild): neither the selection
  // nor the resolved repo may reset; the canvas keeps the empty state for the
  // selected repo and the select keeps a disabled "(missing)" option.
  env.setBoardResponse({ generated_at: "2025-01-04T00:00:00Z", github_configured: true, cards: [] });
  const calls = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-04T00:00:10Z" });
  await waitFor(() => env.boardCalls() > calls, { what: "empty-payload refetch" });
  await new Promise((r) => setTimeout(r, 80)); // let the repaint settle
  assert.equal(JSON.parse(env.storage.get("piworkbench.flowState")).repo, "beta/repo", "transient empty payload does not reset the selection");
  const empties = findChildrenByClass(env.element("#flow-view"), "board-empty");
  assert.ok(empties.some((n) => n.textContent === "No board cards yet."), "empty payload renders the empty state, not another repo's DAG");
  assert.ok(!flowNodeEls(env).length, "no nodes painted while the payload is empty");
  assert.ok(repoSel().children.some((o) => o.value === "beta/repo" && o.disabled && o.textContent === "beta/repo (missing)"), "missing repo kept as a disabled option");
  // Identical empty repaint: the empty state is not repainted (stable instance).
  const emptyEl = empties.find((n) => n.textContent === "No board cards yet.");
  const calls2 = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-04T00:00:15Z" });
  await waitFor(() => env.boardCalls() > calls2, { what: "second empty refetch" });
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(findChildrenByClass(env.element("#flow-view"), "board-empty")[0], emptyEl, "unchanged empty state is not repainted");

  // NON-EMPTY payload that omits beta/repo: the guard drops the selection to
  // "all" (persisted) and the DAG renders the payload's repos — the select
  // and the DAG both track flowState.repo.
  env.setBoardResponse({ generated_at: "2025-01-04T00:00:00Z", github_configured: true, cards: [
    flowCard({ repo: "alpha/repo", issue: 1, title: "alpha widget", sessions: [] }),
    flowCard({ repo: "alpha/repo", issue: 2, title: "alpha two", sessions: [] }),
  ] });
  const calls3 = env.boardCalls();
  env.fireHubEvent({ type: "board_updated", at: "2025-01-04T00:00:20Z" });
  await waitFor(() => env.boardCalls() > calls3, { what: "alpha-only refetch" });
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(JSON.parse(env.storage.get("piworkbench.flowState")).repo, "all", "repo-drop guard resets a selected repo missing from a non-empty payload");
  assert.ok(flowNodeEls(env).some((n) => n.getAttribute("data-node-id") === "issue:1"), "the payload's repo DAG renders (no silent switch to the stale selection)");
  assert.ok(!flowNodeEls(env).some((n) => n.getAttribute("data-node-id") === "issue:7"), "stale beta nodes are gone");
  assert.ok(repoSel().children.some((o) => o.value === repoSel().value && !o.disabled), "select value stays within its enabled options");
});

test("flow error-path mount still populates the repo select options (review #343)", async () => {
  const env = await bootApp({ storedView: "flow", boardStatus: 500 });
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "board-error").length === 1, { what: "flow error state" });
  const repoSel = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];
  assert.ok(repoSel, "chrome mounted on the error path");
  assert.ok(repoSel.children.some((o) => o.value === "all" && o.textContent === "All repos"), "repo select has the All repos option instead of zero <option>s");
});

test("flowDagSignature fingerprints tooltip-only changes so repaints do not leave stale node content", async () => {
  // Review #343: the signature drives the skip-repaint path, so it must cover
  // every user-facing node field — otherwise a payload that only refreshes a
  // session's timestamp (or a long title's tail) leaves the stale tooltip on
  // the canvas. id/kind/geometry/status/label stay the same across all of
  // these, which the old fingerprint missed.
  const env = await flowModelEnv();
  const sig = (board) => {
    const dag = flowDAG(env, JSON.parse(JSON.stringify(board)), "alpha/repo", { releaseWindow: "5" });
    return env.context.flowDagSignature("alpha/repo", "5", dag);
  };
  const session = { session_id: "s1", session_kind: "planner", session_name: "plan the widget", status: "active", archived: false, updated_at: "2025-01-01T00:00:00Z" };
  const board = { cards: [flowCard({ issue: 1, title: "alpha widget with a very long title", sessions: [session] })], tags: {} };
  const base = sig(board);
  // Identical payload → identical signature (the skip path still engages).
  assert.equal(sig(board), base, "unchanged payload keeps the same signature");
  // Session timestamp-only refresh (session_updated with a new updated_at).
  const tsChanged = { cards: [flowCard({ issue: 1, title: "alpha widget with a very long title", sessions: [{ ...session, updated_at: "2025-01-01T00:00:05Z" }] })], tags: {} };
  assert.notEqual(sig(tsChanged), base, "session timestamp refresh changes the signature");
  // Issue title refresh whose first chars are unchanged (the label truncates,
  // so only the full-title field catches it).
  const titleChanged = { cards: [flowCard({ issue: 1, title: "alpha widget with a very long title — NOW BLOCKED", sessions: [session] })], tags: {} };
  assert.notEqual(sig(titleChanged), base, "full-title refresh changes the signature");
  // Issue updated_at change (no session): timestamp field on the issue node.
  const issueTs = { cards: [{ ...flowCard({ issue: 2, title: "plain issue", sessions: [] }), issue: { number: 2, title: "plain issue", state: "open", closed_at: "", updated_at: "2025-01-02T00:00:00Z", labels: [], html_url: "" } }], tags: {} };
  const issueTsOld = { cards: [{ ...flowCard({ issue: 2, title: "plain issue", sessions: [] }), issue: { number: 2, title: "plain issue", state: "open", closed_at: "", updated_at: "2025-01-01T00:00:00Z", labels: [], html_url: "" } }], tags: {} };
  assert.notEqual(sig(issueTs), sig(issueTsOld), "issue updated_at refresh changes the signature");
});

test("flow node hover lights the connected lineage, dims the rest, and clears on leave", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture() });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  // Switch to alpha/repo: v1.0.0 ← PR 101 ← issue 1, plus an untagged merged
  // pair (issue 2/PR 102) and open issue 3, all outside the release's lineage.
  const repoSel = findChildrenByClass(env.element("#flow-view"), "board-filter-repo")[0];
  repoSel.value = "alpha/repo";
  repoSel.onchange();
  await waitFor(() => flowNodeEls(env).some((n) => n.getAttribute("data-node-kind") === "release"), { what: "release node" });
  const nodes = flowNodeEls(env);
  const release = nodes.find((n) => n.getAttribute("data-node-id") === "release:v1.0.0");
  const openIssue = nodes.find((n) => n.getAttribute("data-node-id") === "issue:3");
  assert.ok(release && openIssue, "release + unrelated open issue present");
  release._fire("mouseenter", {});
  assert.ok(release.classList.contains("is-lineage"), "hovered release is lineage");
  assert.ok(!release.classList.contains("is-dimmed"), "hovered node is not dimmed");
  assert.ok(openIssue.classList.contains("is-dimmed"), "unrelated open issue dims");
  for (const id of ["issue:1", "pr:101"]) {
    assert.ok(nodes.find((n) => n.getAttribute("data-node-id") === id).classList.contains("is-lineage"), `${id} stays lit`);
  }
  for (const id of ["issue:2", "pr:102"]) {
    assert.ok(nodes.find((n) => n.getAttribute("data-node-id") === id).classList.contains("is-dimmed"), `${id} (untagged merged pair) dims`);
  }
  assert.ok(nodes.every((n) => n.classList.contains("is-lineage") !== n.classList.contains("is-dimmed")), "every node is lit XOR dimmed");
  // Edge paths follow the same treatment (SVG layer children carry the classes).
  const svg = findChildrenByClass(env.element("#flow-view"), "flow-edges")[0];
  const paths = (svg.children || []).filter((c) => c.classList && c.classList.contains("flow-edge"));
  assert.ok(paths.length >= 3, "connector paths rendered (issue_to_pr ×2 + pr_to_release)");
  assert.ok(paths.some((p) => p.classList.contains("is-lineage")), "lineage edges highlighted");
  assert.ok(paths.some((p) => p.classList.contains("is-dimmed")), "unrelated edges dimmed");
  assert.ok(paths.every((p) => p.classList.contains("is-lineage") !== p.classList.contains("is-dimmed")), "every edge is lit XOR dimmed");
  release._fire("mouseleave", {});
  assert.ok(nodes.every((n) => !n.classList.contains("is-lineage") && !n.classList.contains("is-dimmed")), "mouseleave clears all node classes");
  assert.ok(paths.every((p) => !p.classList.contains("is-lineage") && !p.classList.contains("is-dimmed")), "mouseleave clears all edge classes");
  // Hover must not interfere with click-to-navigate.
  openIssue._fire("mouseenter", {});
  openIssue.click();
  await waitFor(() => findChildrenByClass(env.element("#flow-view"), "card-detail").length === 1, { what: "card detail after hover+click" });
});

test("release-window select re-renders buildFlowDAG with the chosen releaseWindow", async () => {
  const env = await flowModelEnv();
  // 8 releases, each with a merged PR; Last 5 shows 5, All shows 8.
  const tags = Array.from({ length: 8 }, (_, i) => `v1.0.${i}`).map((t) => ({ tag: t, name: t, published_at: `2025-01-01T00:00:0${8 - Number(t.slice(-1))}Z`, html_url: "" }));
  const cards = Array.from({ length: 8 }, (_, i) => flowMerged(100 + i, "", tags[7 - i].tag));
  const board = { cards, tags: { "alpha/repo": tags } };
  assert.equal(flowNodesOf(env.context.buildFlowDAG(board, "alpha/repo", { releaseWindow: 5 }), "release").length, 5, "window 5");
  assert.equal(flowNodesOf(env.context.buildFlowDAG(board, "alpha/repo", { releaseWindow: Infinity }), "release").length, 8, "window All");
  // UI wiring: changing the select updates flowState.win (persisted) and the canvas.
  const env2 = await bootApp({ storedView: "flow", boardResponse: flowBoardFixture() });
  await waitFor(() => flowNodeEls(env2).length >= 1, { what: "flow nodes" });
  const winSel = findChildrenByClass(env2.element("#flow-view"), "board-filter-window")[0];
  assert.equal(winSel.value, "5", "defaults to Last 5");
  winSel.value = "All";
  winSel.onchange();
  await waitFor(() => flowNodeEls(env2).length >= 1, { what: "window-change repaint" });
  assert.equal(JSON.parse(env2.storage.get("piworkbench.flowState")).win, "All", "window choice persists in the store wrapper");
});

test("Sort select flips the release band stack and persists in piworkbench.flowState", async () => {
  const board = {
    cards: [flowMerged(1, "2025-01-01T00:00:00Z", "v1.0.0"), flowMerged(2, "2025-01-05T00:00:00Z", "v1.1.0")],
    tags: { "alpha/repo": [
      { tag: "v1.1.0", name: "v1.1.0", published_at: "", html_url: "" },
      { tag: "v1.0.0", name: "v1.0.0", published_at: "", html_url: "" },
    ] },
  };
  const env = await bootApp({ storedView: "flow", boardResponse: board });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  const sortSel = findChildrenByClass(env.element("#flow-view"), "board-filter-sort")[0];
  assert.ok(sortSel, "Sort select present beside the Repo/Releases selects");
  assert.equal(sortSel.value, "asc", "defaults to Semver (old → new)");
  const topOf = (tag) => {
    const n = flowNodeEls(env).find((e) => e.getAttribute("data-node-id") === `release:${tag}`);
    assert.ok(n, `release ${tag} rendered`);
    return parseFloat(n.style.top);
  };
  assert.ok(topOf("v1.0.0") < topOf("v1.1.0"), "asc: oldest release band on top");
  sortSel.value = "desc";
  sortSel.onchange();
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "sort-change repaint" });
  assert.equal(JSON.parse(env.storage.get("piworkbench.flowState")).sort, "desc", "sort choice persists in the store wrapper");
  assert.ok(topOf("v1.1.0") < topOf("v1.0.0"), "desc flips the stack: newest release band on top");
});

// ---------------------------------------------------------------- theme toggle (#324)

test("stored piworkbench.theme applies data-theme on the document element at boot", async () => {
  const env = await bootApp({ storedTheme: "light" });
  assert.equal(env.document.documentElement.getAttribute("data-theme"), "light");
  // Icon shows the theme a click would switch TO (system/light active -> moon).
  assert.equal(env.element("#tb-theme").textContent, "🌙");
});

test("#tb-theme click flips data-theme and persists to localStorage", async () => {
  const env = await bootApp();
  // No stored choice: attribute stays absent (follow OS), dark is the fallback.
  assert.equal(env.document.documentElement.getAttribute("data-theme"), null);
  assert.equal(env.element("#tb-theme").textContent, "☀");
  env.element("#tb-theme").click();
  assert.equal(env.document.documentElement.getAttribute("data-theme"), "light");
  assert.equal(JSON.parse(env.storage.get("piworkbench.theme")), "light");
  assert.equal(env.element("#tb-theme").textContent, "🌙");
  env.element("#tb-theme").click();
  assert.equal(env.document.documentElement.getAttribute("data-theme"), "dark");
  assert.equal(JSON.parse(env.storage.get("piworkbench.theme")), "dark");
  assert.equal(env.element("#tb-theme").textContent, "☀");
});

test("OS prefers-color-scheme change flips the #tb-theme icon while following the system", async () => {
  const env = await bootApp();
  // No stored choice: icon follows the (stubbed) system scheme.
  assert.equal(env.document.documentElement.getAttribute("data-theme"), null);
  assert.equal(env.element("#tb-theme").textContent, "☀", "system dark -> icon offers light");
  env.setSystemLight(true);
  assert.equal(env.element("#tb-theme").textContent, "🌙", "system light -> icon offers dark");
  env.setSystemLight(false);
  assert.equal(env.element("#tb-theme").textContent, "☀", "back to system dark -> icon offers light");
});

test("stored theme choice is unaffected by OS prefers-color-scheme changes", async () => {
  const env = await bootApp({ storedTheme: "light" });
  assert.equal(env.element("#tb-theme").textContent, "🌙", "pinned light -> icon offers dark");
  env.setSystemLight(false);
  assert.equal(env.document.documentElement.getAttribute("data-theme"), "light", "pin survives OS flip");
  assert.equal(env.element("#tb-theme").textContent, "🌙", "icon stays truthful for the pinned palette");
});


// ── Provisioning banner, deferred SSE attach, staged-prompt persistence (issue #350) ──

// A "starting" session meta with started_at 200ms in the past: fresh enough
// that the provisioning banner's first paint is the normal message (below the
// PROVISION_SLOW_MS threshold used in the tests), old enough that the elapsed
// counter crosses 1s within ~1s of ticking.
const startingOpts = (extra = {}) => ({
  metaOverride: { status: "starting", running: false, started_at: new Date(Date.now() - 200).toISOString() },
  ...extra,
});

test("starting session renders the provisioning banner (slow message after threshold) and never opens a session EventSource", async () => {
  const env = await bootApp(startingOpts({ createStatus: "starting", provisionSlowMs: 700 }));
  // Exercise the modal create path too: the create stub reports status "starting".
  env.element("#btn-new").click();
  env.element("#nm-name").value = "test-session";
  env.element("#new-modal")._fire("submit", { preventDefault() {} });
  await waitFor(() => env.element("#provision-banner").hidden === false, { what: "provision banner" });
  assert.equal(env.element("#provision-msg").textContent, "Provisioning sandbox pod…", "initial provisioning message");
  assert.equal(env.element("#editor").hidden, true, "editor hidden while starting");
  assert.equal(env.element("#archive-banner").hidden, true, "no archive banner while starting");
  assert.equal(env.eventSources.filter((e) => e.url.startsWith("/s/")).length, 0, "no per-session EventSource while starting");
  assert.ok(env.eventSources.some((e) => e.url === "/api/hub/events"), "hub events EventSource open");
  assert.equal(env.calls.some((c) => c.url.startsWith("/s/sess_1/")), false, "no /s/{id}/* fetches while starting");
  await waitFor(() => env.element("#provision-elapsed").textContent !== "0s", { timeoutMs: 3000, what: "elapsed tick" });
  assert.equal(env.element("#provision-msg").textContent, "Taking longer than usual — likely pulling a new image or scaling a node…", "slow-provisioning message after PROVISION_SLOW_MS");
});

test("session_updated starting→active attaches the deferred session EventSource and clears the banner", async () => {
  const env = await bootApp(startingOpts());
  assert.equal(env.element("#provision-banner").hidden, false, "banner up while starting");
  assert.equal(env.eventSources.filter((e) => e.url.startsWith("/s/")).length, 0, "no session EventSource while starting");
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "active", running: true, updated_at: "2025-01-01T00:00:05Z" } });
  await waitFor(() => env.eventSources.some((e) => e.url === "/s/sess_1/api/events"), { what: "deferred session EventSource" });
  assert.equal(env.element("#provision-banner").hidden, true, "banner hidden once active");
  assert.equal(env.element("#editor").hidden, false, "editor shown once active");
  assert.equal(env.calls.some((c) => c.url.startsWith("/s/sess_1/")), false, "no /s/{id}/* fetch was made while starting");
});

test("staged Pre-release Audit prompt survives reload, is not auto-sent, and clears once sent", async () => {
  const env1 = await bootApp({ storedView: "factory", meResponse: writeMe, boardResponse: boardAuditResponse(), createStatus: "starting" });
  await waitFor(() => findButtonByText(env1.element("#board"), "Pre-release Audit"), { what: "Pre-release Audit button" });
  findButtonByText(env1.element("#board"), "Pre-release Audit").click();
  env1.element("#new-modal")._fire("submit", { preventDefault() {} });
  const stagedKey = "piworkbench.staged.sess_1";
  await waitFor(() => env1.sessionStorage.has(stagedKey), { what: "persisted staged prompt" });
  assert.ok(String(env1.sessionStorage.get(stagedKey)).includes("pre-release audit"), "persisted prompt is the audit prompt");

  // "Reload": a second env sharing the same sessionStorage map; the session
  // is active now, so boot restores it and the staged prompt lands in #input.
  const env2 = await bootApp({ sessionStorage: env1.sessionStorage, metaOverride: { status: "active", running: true }, hash: "#s/sess_1" });
  await waitFor(() => env2.element("#input").value.includes("pre-release audit"), { what: "restored staged prompt" });
  assert.equal(env2.calls.some((c) => c.body && c.body.type === "prompt"), false, "restored prompt is not auto-sent");
  env2.element("#input")._fire("keydown", ENTER);
  await waitFor(() => env2.calls.some((c) => c.url.endsWith("/api/cmd") && c.body && c.body.type === "prompt"), { what: "prompt cmd" });
  await waitFor(() => !env2.sessionStorage.has(stagedKey), { what: "staged prompt cleared once sent" });
  assert.equal(env2.sessionStorage.has(stagedKey), false, "staged prompt cleared once sent");
});

test("starting session settling to paused without an error hides the banner and re-selects the session", async () => {
  const env = await bootApp(startingOpts());
  assert.equal(env.element("#provision-banner").hidden, false, "banner up while starting");
  // An external actor (other tab, CLI, hub reconcile) paused the session
  // without the (paused + error) failed shape: the generic path must still
  // drop the banner and re-derive state via re-selection. Fire the event
  // first (the handler reads the still-starting H.currentMeta), then flip
  // the stub's mutable meta so the re-selection refetch reports paused.
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "paused", running: false, updated_at: "2025-01-01T00:00:05Z" } });
  Object.assign(env.meta, { status: "paused", running: false });
  await waitFor(() => env.element("#provision-banner").hidden === true, { what: "provision banner hidden" });
  await waitFor(() => env.element("#archive-banner").hidden === false, { what: "archive banner after re-selection" });
  assert.equal(env.element("#editor").hidden, true, "editor hidden for a paused session");
  assert.equal(env.eventSources.filter((e) => e.url.startsWith("/s/")).length, 0, "no session EventSource for a paused session");
});

test("leaving the sessions view while starting stops the provisioning banner timer", async () => {
  const env = await bootApp(startingOpts());
  await waitFor(() => env.element("#provision-banner").hidden === false, { what: "provision banner" });
  await waitFor(() => env.element("#provision-elapsed").textContent !== "0s", { timeoutMs: 3000, what: "elapsed tick" });
  // Count repaints of the banner message to prove the 500ms interval stops.
  const msg = env.element("#provision-msg");
  let writes = 0;
  Object.defineProperty(msg, "textContent", {
    get() { return msg._text; },
    set(v) { writes++; msg._text = typeof v === "string" ? v : String(v ?? ""); msg.children = []; },
  });
  env.element("#view-menu-factory").click();
  assert.equal(env.element("#provision-banner").hidden, true, "banner hidden in the factory view");
  writes = 0;
  await new Promise((r) => setTimeout(r, 1200));
  assert.equal(writes, 0, "no provisioning repaints while the read-only view is open");
  // Returning to the sessions view restores the banner (and its timer) for a
  // still-starting session.
  env.element("#view-menu-sessions").click();
  await waitFor(() => env.element("#provision-banner").hidden === false, { what: "banner restored in sessions view" });
});

test("spawn failure (starting→paused+error) flips the banner to failed with a Retry that rejoins", async () => {
  const env = await bootApp(startingOpts());
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "paused", running: false, error: "image pull timed out" } });
  assert.equal(env.element("#provision-banner").hidden, false, "banner still visible in failed state");
  assert.ok(env.element("#provision-banner").classList.contains("failed"), "failed styling applied");
  assert.ok(env.element("#provision-msg").textContent.includes("image pull timed out"), "error text shown");
  const retry = findButtonByText(env.element("#provision-actions"), "Retry");
  assert.ok(retry, "Retry button rendered");
  retry.click();
  await waitFor(() => env.calls.some((c) => c.url === "/api/sessions/sess_1/rejoin" && c.method === "POST"), { what: "rejoin POST" });
});

test("returning from the factory view to a live session re-derives the editor and staged prompt", async () => {
  // Issue #350 review regression: applyView's sessions branch must re-derive
  // the live-session state, not just the archive banner. Session starts up
  // (editor hidden), the user switches to the factory view, the session flips
  // to active while the read-only view owns the UI, then the user returns:
  // the composer must be visible again and the staged prompt restored.
  const sharedStorage = new Map([["piworkbench.staged.sess_1", "pre-release audit prompt v9"]]);
  const env = await bootApp(startingOpts({ sessionStorage: sharedStorage }));
  await waitFor(() => env.element("#provision-banner").hidden === false, { what: "provision banner" });
  assert.equal(env.element("#editor").hidden, true, "editor hidden while starting");
  assert.equal(env.eventSources.filter((e) => e.url.startsWith("/s/")).length, 0, "no session EventSource while starting");
  env.element("#view-menu-factory").click();
  assert.equal(env.element("#view-factory").classList.contains("active"), true, "factory view open");
  // The session settles to active while the factory view owns the UI: only
  // the hub event handler's state updates run, no session-side repaint.
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "active", running: true, updated_at: "2025-01-01T00:00:05Z" } });
  await waitFor(() => env.element("#view-bubble-label").textContent === "factory", { what: "still in factory view" });
  env.element("#view-menu-sessions").click();
  await waitFor(() => env.element("#editor").hidden === false, { what: "editor shown for the live session" });
  await waitFor(() => env.element("#input").value.includes("pre-release audit"), { what: "staged prompt restored in the composer" });
  assert.equal(env.element("#provision-banner").hidden, true, "no stale provisioning banner");
  // The deferred session EventSource must be attached on the return path:
  // the flip to active happened in a read-only view, so the session_updated
  // handler never connected it — without the reattach the transcript and
  // working indicator would stay dead until the user re-selects the session.
  await waitFor(() => env.eventSources.some((e) => e.url === "/s/sess_1/api/events"), { what: "deferred session EventSource attached on return" });
});

test("returning from the factory view after an active→starting flip hides the composer", async () => {
  // Issue #350 review regression: a session that flipped live→starting while
  // a read-only view was open must not keep a live composer visible beside
  // the provisioning banner on return — the read-only branch of applyView
  // never hides #editor, so the sessions branch has to do it.
  const env = await bootApp();
  await waitFor(() => env.element("#editor").hidden === false, { what: "editor for the live session" });
  env.element("#view-menu-factory").click();
  // The flip to 'starting' happens in the factory view: hub-event state
  // updates run, but no session-side repaint (and no editor hide) there.
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "starting", running: false, started_at: new Date(Date.now() - 200).toISOString(), updated_at: "2025-01-01T00:00:05Z" } });
  env.element("#view-menu-sessions").click();
  await waitFor(() => env.element("#provision-banner").hidden === false, { what: "provision banner on return" });
  assert.equal(env.element("#editor").hidden, true, "composer hidden while starting");
  assert.equal(env.element("#archive-banner").hidden, true, "no archive banner while starting");
});

test("automated session selected while starting clears the provision banner when it flips to active", async () => {
  // Issue #350 review regression: the automated branch of the session_updated
  // handler must not leave the provision banner (and its 500ms elapsed
  // interval) stuck when an ARC session selected while 'starting' settles
  // into active.
  const env = await bootApp({
    metaOverride: { ...automatedMeta, status: "starting", running: false, started_at: new Date(Date.now() - 200).toISOString() },
    transcriptResponses: [
      { messages: [userMsg("turn one")] },
      { messages: [userMsg("turn one"), { role: "assistant", content: [{ type: "text", text: "turn two" }] }] },
    ],
  });
  assert.equal(env.element("#provision-banner").hidden, false, "banner up while the automated session is starting");
  assert.equal(env.element("#editor").hidden, true, "editor hidden while starting");
  await waitFor(() => env.element("#provision-elapsed").textContent !== "0s", { timeoutMs: 3000, what: "elapsed tick" });
  env.fireHubEvent({ type: "session_updated", session: { ...automatedMeta, status: "active", running: true, updated_at: "2025-01-01T00:00:05Z" } });
  await waitFor(() => env.element("#provision-banner").hidden === true, { what: "provision banner cleared on active" });
  await waitFor(() => env.calls.some((c) => c.url.endsWith("/transcript")), { what: "transcript re-fetched for the active automated run" });
  assert.equal(env.element("#editor").hidden, true, "editor stays hidden for the automated session");
  assert.equal(env.eventSources.filter((e) => e.url.startsWith("/s/")).length, 0, "no interactive session EventSource for the automated session");
  // The banner timer must be torn down with the banner: no more repaints.
  const msg = env.element("#provision-msg");
  let writes = 0;
  Object.defineProperty(msg, "textContent", {
    get() { return msg._text; },
    set(v) { writes++; msg._text = typeof v === "string" ? v : String(v ?? ""); msg.children = []; },
  });
  await new Promise((r) => setTimeout(r, 1200));
  assert.equal(writes, 0, "no provisioning repaints after the banner cleared");
});

test("automated session settling starting→paused+error re-shows the archive banner instead of dropping all failure feedback", async () => {
  // Issue #350 review regression: the automated branch of session_updated
  // hid the provision banner on any settle out of 'starting', but only
  // re-showed the archive banner for active→non-active. A starting→paused
  // (or any non-active) automated session must show the archive banner so
  // the failure state and Fork affordance stay visible.
  const env = await bootApp({
    metaOverride: { ...automatedMeta, status: "starting", running: false, started_at: new Date(Date.now() - 200).toISOString() },
    transcriptResponses: [{ messages: [userMsg("turn one")] }],
  });
  assert.equal(env.element("#provision-banner").hidden, false, "banner up while the automated session is starting");
  env.fireHubEvent({ type: "session_updated", session: { ...automatedMeta, status: "paused", running: false, error: "image pull timed out", updated_at: "2025-01-01T00:00:05Z" } });
  await waitFor(() => env.element("#provision-banner").hidden === true, { what: "provision banner cleared on settle" });
  await waitFor(() => env.element("#archive-banner").hidden === false, { what: "archive banner shown on settle to paused" });
  assert.ok(env.element("#archive-msg").textContent.includes("paused"), "archive banner reports the paused state");
  assert.ok(findButtonByText(env.element("#archive-actions"), "Fork Session"), "Fork affordance visible for the failed automated session");
  assert.equal(env.element("#editor").hidden, true, "editor stays hidden for the automated session");
  assert.equal(env.eventSources.filter((e) => e.url.startsWith("/s/")).length, 0, "no interactive session EventSource for the automated session");
});

test("failed provision banner re-arms when the session transitions paused+error back to starting", async () => {
  // Issue #350 review regression: after the failed banner (with Retry) is
  // armed, prevMeta.status is 'paused', so a later 'starting' session_updated
  // (hub re-provisioning) used to fall into the generic branch and leave the
  // stale 'failed' banner lingering. It must re-arm the provisioning banner
  // and its timer, then settle normally back to active.
  const env = await bootApp(startingOpts());
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "paused", running: false, error: "image pull timed out", updated_at: "2025-01-01T00:00:05Z" } });
  assert.equal(env.element("#provision-banner").hidden, false, "failed banner still up");
  assert.ok(env.element("#provision-banner").classList.contains("failed"), "failed styling applied");
  // The hub re-provisions (e.g. the user clicked Retry): back to 'starting'.
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "starting", running: false, error: "", started_at: new Date(Date.now() - 200).toISOString(), updated_at: "2025-01-01T00:00:10Z" } });
  assert.equal(env.element("#provision-banner").hidden, false, "banner re-armed while re-provisioning");
  assert.equal(env.element("#provision-banner").classList.contains("failed"), false, "failed styling cleared");
  assert.ok(env.element("#provision-msg").textContent.includes("Provisioning sandbox pod"), "fresh provisioning message");
  assert.equal(findButtonByText(env.element("#provision-actions"), "Retry"), null, "no stale Retry button while re-provisioning");
  await waitFor(() => env.element("#provision-elapsed").textContent !== "0s", { timeoutMs: 3000, what: "elapsed timer re-armed" });
  // The re-armed banner must still settle to active like the first attempt.
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "active", running: true, updated_at: "2025-01-01T00:00:15Z" } });
  await waitFor(() => env.element("#provision-banner").hidden === true, { what: "banner cleared once active again" });
  assert.equal(env.element("#editor").hidden, false, "editor shown once active again");
});

// ── issue #362: egress-denial observation badge + transcript highlight ──

test("sessions sidebar shows the egress-denied badge only for hub-flagged sessions", async () => {
  const blocked = { ...baseMeta, session_id: "sess_egress", session_name: "egress-sess", egress_denied: true, egress_denied_host: "raw.githubusercontent.com" };
  const env = await bootApp({ sessionsList: [baseMeta, blocked] });
  const items = () => findChildrenByClass(env.element("#session-list"), "sb-item");
  await waitFor(() => items().length === 2, { what: "sidebar list painted" });

  const flagged = items().find((b) => textTree(b).includes("egress-sess"));
  assert.ok(flagged, "flagged session listed");
  const badge = findChildrenByClass(flagged, "egress-denied");
  assert.equal(badge.length, 1, "exactly one egress-denied badge on the flagged session card");
  assert.equal(badge[0].textContent, "egress denied");
  assert.ok(textTree(flagged).includes("egress denied: raw.githubusercontent.com"), "sub-row names the denied host");

  const clean = items().find((b) => textTree(b).includes("test-session"));
  assert.equal(findChildrenByClass(clean, "egress-denied").length, 0, "clean session carries no badge");
});

test("transcript highlights egress-denied tool output with host/reason and leaves a plain 403 alone", async () => {
  const denialMessages = [
    { role: "assistant", content: [{ type: "toolCall", id: "c1", name: "bash", arguments: { command: "curl -s https://raw.githubusercontent.com/x" } }] },
    { role: "toolResult", toolCallId: "c1", content: [{ type: "text", text: "curl: (22) REASON: EGRESS_HOST_NOT_ALLOWLISTED: raw.githubusercontent.com. Ask a maintainer to allowlist the host." }] },
    { role: "assistant", content: [{ type: "toolCall", id: "c2", name: "bash", arguments: { command: "curl -s https://api.github.com" } }] },
    { role: "toolResult", toolCallId: "c2", content: [{ type: "text", text: "curl: (22) The requested URL returned error: 403" }] },
  ];
  const env = await bootApp({
    // Closed session: the archive transcript load (loadArchivedTranscript)
    // renders the stored messages at boot, no EventSource resync needed.
    metaOverride: { ...baseMeta, running: false, status: "closed", started_at: "2025-01-01T00:00:00Z", ended_at: "2025-01-01T00:12:34Z" },
    transcriptResponses: [{ messages: denialMessages }],
  });
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "egress").length > 0, { what: "egress highlight painted" });

  const denied = findChildrenByClass(env.element("#transcript"), "egress")[0];
  const note = findChildrenByClass(denied, "egress-note")[0];
  assert.ok(note, "denied tool call carries an egress-note");
  assert.ok(note.textContent.includes("egress denied"), "note says egress denied");
  assert.ok(note.textContent.includes("raw.githubusercontent.com"), "note names the denied host");
  assert.ok(note.textContent.includes("EGRESS_HOST_NOT_ALLOWLISTED"), "note names the reason code");
  assert.equal(note.hidden, false);

  // The plain 403 tool result (allowed origin) must NOT be highlighted.
  const tools = findChildrenByClass(env.element("#transcript"), "tool");
  const clean = tools.filter((t) => textTree(t).includes("returned error: 403"));
  assert.ok(clean.length >= 1, "plain 403 tool call rendered");
  for (const t of clean) {
    assert.ok(!t.className.split(" ").includes("egress"), "plain 403 tool call is not marked egress");
    const n = findChildrenByClass(t, "egress-note")[0];
    assert.ok(!n || n.hidden, "plain 403 tool call shows no egress note");
  }
});

// ── issue #401: tool call durations in archived/CI transcripts ──

test("archived transcript tool duration comes from assistant/toolResult timestamps", async () => {
  // pi writes message timestamps as epoch-ms numbers (Date.now()), so the
  // numeric case is the real archived/CI data format; the ISO string keeps
  // legacy/foreign-transcript compatibility.
  const durationMessages = [
    { role: "assistant", timestamp: 1735689601000, content: [{ type: "toolCall", id: "c1", name: "bash", arguments: { command: "go test ./..." } }] },
    { role: "toolResult", toolCallId: "c1", timestamp: 1735689601229, content: [{ type: "text", text: "ok  	pkg/test  0.2s" }] },
    { role: "assistant", timestamp: "2025-01-01T00:00:03.000Z", content: [{ type: "toolCall", id: "c2", name: "bash", arguments: { command: "go vet ./..." } }] },
    { role: "toolResult", toolCallId: "c2", timestamp: "2025-01-01T00:00:03.229Z", content: [{ type: "text", text: "vet ok" }] },
  ];
  const env = await bootApp({
    metaOverride: { ...baseMeta, running: false, status: "closed" },
    transcriptResponses: [{ messages: durationMessages }],
  });
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length === 2, { what: "tool views painted" });
  const tools = findChildrenByClass(env.element("#transcript"), "tool");
  for (const tool of tools) {
    const meta = findChildrenByClass(tool, "tool-meta")[0];
    assert.ok(meta, "tool-meta span rendered");
    assert.ok(meta.textContent.includes("229ms"), `duration from timestamps (got ${JSON.stringify(meta.textContent)})`);
  }
});

test("archived toolResult without a timestamp does not fabricate a duration against the assistant anchor", async () => {
  // The assistant anchor is a valid number, but the toolResult lacks one
  // (legacy message). The archived path must leave the duration hidden
  // instead of ending at Date.now() and rendering a bogus elapsed time.
  const mixed = [
    { role: "assistant", timestamp: Date.now() - 10 * 60 * 60 * 1000, content: [{ type: "toolCall", id: "c1", name: "bash", arguments: { command: "make check" } }] },
    { role: "toolResult", toolCallId: "c1", content: [{ type: "text", text: "all good" }] },
  ];
  const env = await bootApp({
    metaOverride: { ...baseMeta, running: false, status: "closed" },
    transcriptResponses: [{ messages: mixed }],
  });
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length === 1, { what: "tool view painted" });
  const tool = findChildrenByClass(env.element("#transcript"), "tool")[0];
  const meta = findChildrenByClass(tool, "tool-meta")[0];
  assert.ok(meta, "tool-meta span rendered");
  assert.ok(!/\dms|\d+s\b/.test(meta.textContent.replace(/\d+L/, "")), `no fabricated duration (got ${JSON.stringify(meta.textContent)})`);
});

test("archived tool result without timestamps or wall_time marker renders no duration", async () => {
  const noTimestamps = [
    { role: "assistant", content: [{ type: "toolCall", id: "c1", name: "bash", arguments: { command: "make check" } }] },
    { role: "toolResult", toolCallId: "c1", content: [{ type: "text", text: "all good" }] },
    { role: "assistant", timestamp: "not-a-date", content: [{ type: "toolCall", id: "c2", name: "bash", arguments: { command: "go vet ./..." } }] },
    { role: "toolResult", toolCallId: "c2", timestamp: "garbage", content: [{ type: "text", text: "vet ok" }] },
  ];
  const env = await bootApp({
    metaOverride: { ...baseMeta, running: false, status: "closed" },
    transcriptResponses: [{ messages: noTimestamps }],
  });
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length === 2, { what: "both tool views painted" });
  const tools = findChildrenByClass(env.element("#transcript"), "tool");
  assert.equal(tools.length, 2, "two tool views rendered");
  for (const tool of tools) {
    const meta = findChildrenByClass(tool, "tool-meta")[0];
    assert.ok(meta, "tool-meta span rendered");
    assert.ok(!/\dms/.test(meta.textContent), `no duration for missing/invalid timestamps (got ${JSON.stringify(meta.textContent)})`);
    assert.ok(!meta.textContent.includes("NaN"), "no NaN duration");
  }
});

test("archived tool result falls back to wall_time_seconds marker without timestamps", async () => {
  const wallTime = [
    { role: "assistant", content: [{ type: "toolCall", id: "c1", name: "bash", arguments: { command: "go test -race ./..." } }] },
    { role: "toolResult", toolCallId: "c1", content: [{ type: "text", text: "ok  pkg/test\nwall_time_seconds: 3.5" }] },
  ];
  const env = await bootApp({
    metaOverride: { ...baseMeta, running: false, status: "closed" },
    transcriptResponses: [{ messages: wallTime }],
  });
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length > 0, { what: "tool view painted" });
  const tool = findChildrenByClass(env.element("#transcript"), "tool")[0];
  const meta = findChildrenByClass(tool, "tool-meta")[0];
  assert.ok(meta.textContent.includes("3.5s"), `wall_time_seconds fallback duration (got ${JSON.stringify(meta.textContent)})`);
});

test("live SSE tool_execution_start/end still renders a duration", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "tool_execution_start", toolCallId: "live1", toolName: "bash", args: { command: "ls" } });
  await new Promise((r) => setTimeout(r, 20));
  env.fireSessionEvent({ type: "tool_execution_end", toolCallId: "live1", result: "file.txt\n" });
  const tools = findChildrenByClass(env.element("#transcript"), "tool");
  assert.ok(tools.length >= 1, "live tool view rendered");
  const tool = tools[tools.length - 1];
  const meta = findChildrenByClass(tool, "tool-meta")[0];
  assert.ok(meta, "tool-meta span rendered");
  assert.ok(/\d+ms|\d+\.\d+s/.test(meta.textContent), `live duration rendered (got ${JSON.stringify(meta.textContent)})`);
});

test("running tool header ticks elapsed time with ~ prefix; end clears the tick timer", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "tool_execution_start", toolCallId: "tick1", toolName: "bash", args: { command: "sleep 300" } });
  const metaOf = () => {
    const tools = findChildrenByClass(env.element("#transcript"), "tool");
    const meta = findChildrenByClass(tools[tools.length - 1], "tool-meta")[0];
    assert.ok(meta, "tool-meta span rendered");
    return meta;
  };
  // The first paint while running already carries the "~" running prefix.
  await waitFor(() => metaOf().textContent.startsWith("~"), { what: "running elapsed prefix" });
  assert.equal(vm.runInContext("runningTickTimer !== 0", env.context), true, "tick timer armed while a tool runs");
  // A tick repaint advances the elapsed value off the initial "~0ms".
  await waitFor(
    () => metaOf().textContent.startsWith("~") && metaOf().textContent !== "~0ms",
    { timeoutMs: 3000, what: "elapsed tick advances" },
  );
  env.fireSessionEvent({ type: "tool_execution_end", toolCallId: "tick1", result: "ok\n" });
  const meta = metaOf();
  assert.ok(!meta.textContent.startsWith("~"), `no running prefix after end (got ${JSON.stringify(meta.textContent)})`);
  assert.ok(/\d+ms|\d+\.\d+s/.test(meta.textContent), `final duration rendered (got ${JSON.stringify(meta.textContent)})`);
  assert.equal(vm.runInContext("runningTickTimer", env.context), 0, "tick timer cleared once no tool is running");
});

test("running tick refreshes only the meta span, not the tool body DOM", async () => {
  // Regression guard for PR #404 review: the 500ms tick must NOT rebuild the
  // .tool-body pre (that reset scrollTop and destroyed text selection while
  // a long-running tool's output was being read). It only updates meta.
  const env = await bootApp();
  env.fireSessionEvent({ type: "tool_execution_start", toolCallId: "tick2", toolName: "bash", args: { command: "make build" } });
  env.fireSessionEvent({ type: "tool_execution_update", toolCallId: "tick2", partialResult: "compiling...\nlinking...\n" });
  await waitFor(() => {
    const tool = findChildrenByClass(env.element("#transcript"), "tool").pop();
    return tool && findChildrenByClass(tool, "tool-body").some((b) => b.children.length);
  }, { what: "running tool body rendered" });
  const t = vm.runInContext('T.tools.get("tick2")', env.context);
  const body = findChildrenByClass(t.el, "tool-body")[0];
  const pre = body.children[0];
  assert.equal(pre.tagName, "PRE", "tool body pre rendered");
  pre.scrollTop = 42; // simulate a reader scrolled through long output
  await waitFor(
    () => { const m = findChildrenByClass(t.el, "tool-meta")[0]; return m && /~[1-9]/.test(m.textContent); },
    { timeoutMs: 3000, what: "elapsed tick advanced" },
  );
  assert.equal(body.children[0], pre, "tick did not rebuild the body pre element");
  assert.equal(pre.scrollTop, 42, "tick preserved the body pre scrollTop");
  assert.ok(t.paintMeta, "tool exposes a lightweight paintMeta update path");
});

// ── issue #476: transcript copy buttons (tool output, thinking, entry-level) ──

// Archived transcript fixture: a thinking+toolCall assistant message with a
// matching toolResult, followed by a plain text assistant message.
const copyFixtureMessages = [
  { role: "assistant", content: [
    { type: "thinking", thinking: "pondering the failing test" },
    { type: "toolCall", id: "c1", name: "bash", arguments: { command: "go test ./..." } },
  ] },
  { role: "toolResult", toolCallId: "c1", content: [{ type: "text", text: "ok  \tpkg/test  0.2s\nPASS" }] },
  { role: "assistant", content: [{ type: "text", text: "all green now" }] },
];

function bootCopyFixture() {
  return bootApp({
    // Closed session: the archive transcript path renders the stored messages
    // at boot, matching the read-only renderer the issue calls out.
    metaOverride: { ...baseMeta, running: false, status: "closed" },
    transcriptResponses: [{ messages: copyFixtureMessages }],
  });
}

test("archived transcript: per-tool copy button copies the exact tool output", async () => {
  const env = await bootCopyFixture();
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length === 1, { what: "tool view painted" });
  const tool = findChildrenByClass(env.element("#transcript"), "tool")[0];
  const btn = findChildrenByClass(tool, "mini-btn")[0];
  assert.ok(btn, "tool header carries a copy button");
  // Issue #564: icon-only button — no visible text, state via title/aria-label.
  assert.equal(btn.textContent, "", "copy button renders no visible text");
  assert.equal(btn.children[0].tagName, "SVG", "copy button renders the inline SVG icon");
  assert.equal(btn.title, "copy");
  assert.equal(btn.getAttribute("aria-label"), "copy");
  assert.equal(btn.hidden, false, "copy button visible once output exists");
  btn.click();
  await waitFor(() => btn.title === "copied", { what: "tool copy confirms" });
  assert.equal(btn.getAttribute("aria-label"), "copied", "confirm state also on aria-label");
  assert.deepEqual(env.clipboardWrites, ["ok  \tpkg/test  0.2s\nPASS"], "writeText got the exact tool output");
});

test("archived transcript: thinking block copy button copies the thinking text", async () => {
  const env = await bootCopyFixture();
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "thinking").length >= 1, { what: "thinking block painted" });
  // (The fake DOM duplicates a node on re-append; the real DOM moves it. Take [0].)
  const think = findChildrenByClass(env.element("#transcript"), "thinking")[0];
  const head = findChildrenByClass(think, "thinking-head")[0];
  assert.ok(head, "thinking head rendered");
  const btn = findChildrenByClass(head, "mini-btn")[0];
  assert.ok(btn, "thinking head carries a copy button");
  assert.equal(btn.hidden, false, "copy button visible for non-empty thinking");
  // Clicking the copy button must not toggle the block open/closed (the fake
  // DOM does not bubble, so assert via the label text staying untouched).
  btn.click();
  await waitFor(() => btn.title === "copied", { what: "thinking copy confirms" });
  assert.deepEqual(env.clipboardWrites, ["pondering the failing test"], "writeText got the exact thinking text");
  assert.equal(findChildrenByClass(think, "thinking-label")[0].textContent.includes("thought"), true, "head label still rendered");
});

test("entry-level copy button is hidden for text-less assistant messages, shown for text ones", async () => {
  const env = await bootCopyFixture();
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length === 1, { what: "tool view painted" });
  const entries = findChildrenByClass(env.element("#transcript"), "assistant");
  assert.equal(entries.length, 2, "two assistant entries rendered");
  const firstBtn = findChildrenByClass(findChildrenByClass(entries[0], "entry-actions")[0], "mini-btn")[0];
  const secondBtn = findChildrenByClass(findChildrenByClass(entries[1], "entry-actions")[0], "mini-btn")[0];
  assert.ok(firstBtn, "entry copy button rendered for the thinking+toolCall message");
  assert.equal(firstBtn.hidden, true, "entry copy hidden for a text-less (thinking/toolCall) message");
  assert.equal(secondBtn.hidden, false, "entry copy visible for a text message");
  secondBtn.click();
  await waitFor(() => secondBtn.title === "copied", { what: "entry copy confirms" });
  assert.deepEqual(env.clipboardWrites, ["all green now"], "entry copy still copies the message text");
});

test("copy falls back to execCommand when navigator.clipboard is unavailable (non-secure origin)", async () => {
  const env = await bootCopyFixture();
  // Simulate a non-localhost http:// origin: no navigator.clipboard at all.
  env.context.navigator = {};
  const execCalls = [];
  // Capture the fallback textarea while execCommand runs: writeClipboard
  // detaches it afterwards (real-DOM remove(), issue #915), so it is gone
  // from <body> by the time the copy confirms.
  let capturedTa = null;
  env.document.execCommand = (cmd) => {
    execCalls.push(cmd);
    capturedTa = env.document.body.children.find((c) => c instanceof FakeElement && c.tagName === "TEXTAREA");
    return true;
  };
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length === 1, { what: "tool view painted" });
  const tool = findChildrenByClass(env.element("#transcript"), "tool")[0];
  const btn = findChildrenByClass(tool, "mini-btn")[0];
  btn.click();
  await waitFor(() => btn.title === "copied", { what: "fallback copy confirms" });
  assert.deepEqual(execCalls, ["copy"], "execCommand('copy') fallback ran");
  assert.ok(capturedTa, "fallback textarea created on <body>");
  assert.equal(capturedTa.value, "ok  \tpkg/test  0.2s\nPASS", "textarea held the exact output");
  assert.ok(capturedTa._detached || capturedTa.parentNode == null, "textarea detached after the copy (real-DOM remove())");
});

test("copy reports failed only when both the clipboard API and execCommand fail", async () => {
  const env = await bootCopyFixture();
  env.context.navigator = {};
  env.document.execCommand = () => false;
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length === 1, { what: "tool view painted" });
  const tool = findChildrenByClass(env.element("#transcript"), "tool")[0];
  const btn = findChildrenByClass(tool, "mini-btn")[0];
  btn.click();
  await waitFor(() => btn.title === "copy failed", { what: "both paths failed" });
});

// ── issue #772: full tool-call command/args visible + copyable when expanded ──

function bootArgsFixture(command) {
  return bootApp({
    metaOverride: { ...baseMeta, running: false, status: "closed" },
    transcriptResponses: [{ messages: [
      { role: "assistant", content: [{ type: "toolCall", id: "c1", name: "bash", arguments: { command } }] },
      { role: "toolResult", toolCallId: "c1", content: [{ type: "text", text: "ok\n" }] },
    ] }],
  });
}

async function bootArgsCell(command) {
  const env = await bootArgsFixture(command);
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length === 1, { what: "tool view painted" });
  const tool = findChildrenByClass(env.element("#transcript"), "tool")[0];
  const head = findChildrenByClass(tool, "tool-head")[0];
  head.click(); // expand
  await waitFor(() => tool.classList.contains("open"), { what: "tool cell open" });
  const argsBlock = findChildrenByClass(tool, "tool-args")[0];
  assert.ok(argsBlock, "expanded tool cell carries a .tool-args block");
  const argsPre = argsBlock.children.find((c) => c instanceof FakeElement && c.tagName === "PRE");
  assert.ok(argsPre, "args block carries a pre for the full call");
  return { env, tool, argsBlock, argsPre };
}

test("expanded tool cell shows the full multi-line bash command; collapsed summary stays one-line", async () => {
  const command = "go test -race ./...\n# verbose follow-up line\nfor i in 1 2 3; do echo $i; done";
  const { tool, argsPre } = await bootArgsCell(command);
  assert.ok(argsPre.textContent.includes("\nfor i in 1 2 3; do echo $i; done"), "full multi-line command in the args pre");
  assert.ok(argsPre.textContent.includes("# verbose follow-up line"), "second line not truncated to the first line only");
  assert.equal(argsPre.textContent, command, "args pre holds the exact command, line breaks preserved");
  // Collapsed summary remains the one-line argSummary truncation (# first line).
  const sum = findChildrenByClass(tool, "tool-sum")[0];
  assert.equal(sum.textContent, "$ go test -race ./...", "collapsed summary is still the first-line summary");
});

test("expanded tool cell renders long non-bash args in full, not 60-char-truncated", async () => {
  const longValue = "oldText-" + "x".repeat(120);
  const env = await bootApp({
    metaOverride: { ...baseMeta, running: false, status: "closed" },
    transcriptResponses: [{ messages: [
      { role: "assistant", content: [{ type: "toolCall", id: "c1", name: "custom_grep", arguments: { pattern: longValue, path: "pkg/" } }] },
      { role: "toolResult", toolCallId: "c1", content: [{ type: "text", text: "edited" }] },
    ] }],
  });
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length === 1, { what: "tool view painted" });
  const tool = findChildrenByClass(env.element("#transcript"), "tool")[0];
  findChildrenByClass(tool, "tool-head")[0].click();
  await waitFor(() => tool.classList.contains("open"), { what: "tool cell open" });
  const argsPre = findChildrenByClass(tool, "tool-args")[0].children.find((c) => c instanceof FakeElement && c.tagName === "PRE");
  assert.ok(argsPre.textContent.includes(longValue), "expanded args render the full value, past the 60-char summary cap");
  const sum = findChildrenByClass(tool, "tool-sum")[0];
  assert.ok(sum.textContent.includes("…"), "collapsed summary still truncates long values");
});

test("expanded tool cell: args copy button copies the full command and does not collapse the cell", async () => {
  const command = "echo one\necho two";
  const { env, tool, argsBlock } = await bootArgsCell(command);
  const copyBtn = findChildrenByClass(argsBlock, "mini-btn")[0];
  assert.ok(copyBtn, "args block carries its own copy button");
  copyBtn.click();
  await waitFor(() => copyBtn.title === "copied", { what: "args copy confirms" });
  assert.deepEqual(env.clipboardWrites, [command], "args copy wrote the full command, not the output");
  // The copy button must not toggle the cell closed (real DOM: stopPropagation;
  // the fake DOM does not bubble, so the button simply is not inside .tool-head).
  assert.ok(tool.classList.contains("open"), "cell still open after clicking the args copy button");
  // The output copy button remains on the head and still copies the output.
  const outCopy = findChildrenByClass(findChildrenByClass(tool, "tool-head")[0], "mini-btn")[0];
  assert.ok(outCopy, "head copy button still rendered");
  outCopy.click();
  await waitFor(() => outCopy.title === "copied", { what: "output copy confirms" });
  assert.deepEqual(env.clipboardWrites, [command, "ok\n"], "head copy still copies the exact output");
});

test("live tool cell: expanded args show the full command from tool_execution_start", async () => {
  const command = "make check\nGOFLAGS=-race go test ./...";
  const env = await bootApp();
  env.fireSessionEvent({ type: "tool_execution_start", toolCallId: "live772", toolName: "bash", args: { command } });
  await waitFor(() => findChildrenByClass(env.element("#transcript"), "tool").length >= 1, { what: "live tool view rendered" });
  const tools = findChildrenByClass(env.element("#transcript"), "tool");
  const tool = tools[tools.length - 1];
  findChildrenByClass(tool, "tool-head")[0].click();
  await waitFor(() => tool.classList.contains("open"), { what: "tool cell open" });
  const argsPre = findChildrenByClass(tool, "tool-args")[0].children.find((c) => c instanceof FakeElement && c.tagName === "PRE");
  assert.equal(argsPre.textContent, command, "live cell args pre holds the full command");
});

// ── issue #363: EgressGrant escalation panel + session cross-link ──

const pendingEgressGrant = {
  namespace: "agentrun", name: "escalation-1",
  hosts: ["registry.npmjs.org"], requestedBy: "sandbox-ci",
  reason: "npm install needs registry access", state: "pending",
  ttl: "48h", expiresAt: "2026-12-11T10:00:00Z",
  scopeServiceAccount: "sandbox-sess-1", createdAt: "2026-12-09T10:00:00Z",
};

test("egress panel lists pending grants with host/requester/reason/expiry and approve/deny actions", async () => {
  const approvedGrant = {
    namespace: "agentrun", name: "escalation-2", adminOnlyHosts: ["gcr.io"],
    requestedBy: "ci", reason: "pull base image", state: "approved",
    approvedBy: "alice", createdAt: "2026-12-09T11:00:00Z",
  };
  const env = await bootApp({ egressGrants: { enabled: true, grants: [approvedGrant, pendingEgressGrant] } });
  vm.runInContext("openEgressPanel()", env.context);
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant").length === 2, { what: "grant rows painted" });
  assert.equal(env.element("#egress-modal").hidden, false, "panel opened");

  const rows = findChildrenByClass(env.element("#egress-modal-body"), "egress-grant");
  const pending = rows.find((r) => textTree(r).includes("escalation-1"));
  assert.ok(pending, "pending grant row rendered");
  const text = textTree(pending);
  assert.ok(text.includes("registry.npmjs.org"), "row names the requested host");
  assert.ok(text.includes("sandbox-ci"), "row names the requester");
  assert.ok(text.includes("npm install needs registry access"), "row names the reason");
  assert.ok(text.includes("2026-12-11T10:00:00Z"), "row shows the expiry");
  assert.ok(text.includes("sandbox-sess-1"), "row shows the scope narrowing");
  assert.equal(findChildrenByClass(pending, "egress-grant-approve").length, 1, "pending grant has Approve");
  assert.equal(findChildrenByClass(pending, "egress-grant-deny").length, 1, "pending grant has Deny");

  const done = rows.find((r) => textTree(r).includes("escalation-2"));
  assert.equal(findChildrenByClass(done, "egress-grant-approve").length, 0, "terminal grants carry no actions");
  assert.ok(textTree(done).includes("alice"), "approved-by attribution surfaced");
  // Pending rows sort ahead of terminal ones.
  assert.ok(rows.indexOf(pending) < rows.indexOf(done), "pending grant listed first");
});

test("egress panel approve button POSTs the decision for the grant and refreshes the list", async () => {
  const env = await bootApp({ egressGrants: { enabled: true, grants: [pendingEgressGrant] } });
  vm.runInContext("openEgressPanel()", env.context);
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant").length === 1, { what: "grant row painted" });

  findChildrenByClass(env.element("#egress-modal-body"), "egress-grant-approve")[0].click();
  await waitFor(() => env.calls.some((c) => c.method === "POST" && c.url === "/api/egress-grants/agentrun/escalation-1/approve"), { what: "approve POST" });
  // After the decision the panel repaints from a fresh list fetch.
  await waitFor(() => env.calls.filter((c) => c.url === "/api/egress-grants" && c.method === "GET").length >= 2, { what: "post-decision refresh" });
});

test("egress panel deny failure re-enables the button and surfaces the error", async () => {
  const env = await bootApp({
    egressGrants: { enabled: true, grants: [pendingEgressGrant] },
    egressDecisionFail: 403,
  });
  vm.runInContext("openEgressPanel()", env.context);
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant-deny").length === 1, { what: "deny button painted" });

  findChildrenByClass(env.element("#egress-modal-body"), "egress-grant-deny")[0].click();
  await waitFor(() => env.calls.some((c) => c.method === "POST" && c.url === "/api/egress-grants/agentrun/escalation-1/deny"), { what: "deny POST" });
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant-deny")[0].disabled === false, { what: "deny button re-armed" });
});

test("session card cross-links the pending egress grant and opens the panel scoped to it", async () => {
  const flagged = { ...baseMeta, session_id: "sess_egress_grant", session_name: "egress-grant-sess", egress_denied: true, egress_denied_host: "registry.npmjs.org", egress_escalation_ref: "agentrun/escalation-1" };
  const env = await bootApp({
    sessionsList: [baseMeta, flagged],
    egressGrants: { enabled: true, grants: [pendingEgressGrant] },
  });
  const items = () => findChildrenByClass(env.element("#session-list"), "sb-item");
  await waitFor(() => items().length === 2, { what: "sidebar list painted" });

  const card = items().find((b) => textTree(b).includes("egress-grant-sess"));
  assert.ok(card, "flagged session listed");
  const badge = findChildrenByClass(card, "egress-request");
  assert.equal(badge.length, 1, "egress-request cross-link badge on the flagged card");
  assert.ok(textTree(card).includes("pending grant: agentrun/escalation-1"), "sub-row names the pending grant ref");
  const clean = items().find((b) => textTree(b).includes("test-session"));
  assert.equal(findChildrenByClass(clean, "egress-request").length, 0, "clean session carries no cross-link");

  badge[0].click();
  await waitFor(() => env.element("#egress-modal").hidden === false, { what: "panel opened from card" });
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant").length === 1, { what: "scoped grant row painted" });
  assert.ok(textTree(env.element("#egress-modal-body")).includes("escalation-1"), "panel scoped to the cross-linked grant");
});

test("egress panel reports a disabled surface when the hub has no egress stack wired", async () => {
  const env = await bootApp(); // egressGrants: null → enabled=false
  vm.runInContext("openEgressPanel()", env.context);
  await waitFor(() => textTree(env.element("#egress-modal-body")).includes("not enabled"), { what: "disabled notice painted" });
  assert.equal(findChildrenByClass(env.element("#egress-modal-body"), "egress-grant").length, 0, "no grant rows on a disabled surface");
});

test("egress panel surfaces per-namespace errors when part of the fan-out fails", async () => {
  const env = await bootApp({
    egressGrants: {
      enabled: true,
      grants: [pendingEgressGrant],
      namespaceErrors: ["actions-runners: namespaces \"actions-runners\" is forbidden"],
    },
  });
  vm.runInContext("openEgressPanel()", env.context);
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant").length === 1, { what: "healthy-namespace grant row painted" });
  const body = env.element("#egress-modal-body");
  const warns = findChildrenByClass(body, "egress-grant-error");
  assert.equal(warns.length, 1, "one partial-failure notice");
  assert.ok(warns[0].textContent.includes("actions-runners"), "notice names the failing namespace");
  assert.ok(textTree(body).includes("escalation-1"), "healthy namespace's grant still actionable");
  assert.equal(findChildrenByClass(body, "egress-grant-approve").length, 1, "approve action available despite the failing namespace");
});

// ── issue #367: top-level header egress control + reason-based session correlation ──

test("header egress control is hidden when disabled or failing and displays pending count when enabled", async () => {
  const disabledEnv = await bootApp(); // egressGrants: null -> enabled=false
  await waitFor(() => disabledEnv.calls.some((c) => c.url === "/api/egress-grants"), { what: "boot egress check (disabled)" });
  assert.equal(disabledEnv.element("#tb-egress").hidden, true, "#tb-egress stays hidden when egress stack disabled");

  const failEnv = await bootApp({ egressGrants: () => ({ _failStatus: 502 }) });
  await waitFor(() => failEnv.calls.some((c) => c.url === "/api/egress-grants"), { what: "boot egress check (error)" });
  assert.equal(failEnv.element("#tb-egress").hidden, true, "#tb-egress stays hidden when fetch fails");
  assert.equal(findChildrenByClass(failEnv.element("#toasts"), "toast").length, 0, "background egress check failure surfaces no error toast");

  const zeroEnv = await bootApp({ egressGrants: { enabled: true, grants: [{ ...pendingEgressGrant, state: "approved" }] } });
  await waitFor(() => zeroEnv.element("#tb-egress").hidden === false, { what: "header control shown for enabled 0-pending" });
  assert.equal(zeroEnv.element("#tb-egress").textContent, "egress", "zero pending shows plain label");
  assert.equal(zeroEnv.element("#tb-egress").classList.contains("has-pending"), false, "zero pending drops has-pending highlight");

  const pendingEnv = await bootApp({
    egressGrants: {
      enabled: true,
      grants: [
        pendingEgressGrant,
        { ...pendingEgressGrant, name: "escalation-2" },
        { ...pendingEgressGrant, name: "escalation-3", state: "denied" },
      ],
    },
  });
  await waitFor(() => pendingEnv.element("#tb-egress").textContent === "egress (2)", { what: "header control shows pending count" });
  assert.equal(pendingEnv.element("#tb-egress").hidden, false);
  assert.equal(pendingEnv.element("#tb-egress").classList.contains("has-pending"), true, "pending count arms has-pending styling");
});

test("clicking header egress control opens unscoped egress modal even with zero transcript refs", async () => {
  const env = await bootApp({
    metaOverride: { session_id: "sess-no-ref", session_name: "clean-sess" },
    egressGrants: { enabled: true, grants: [pendingEgressGrant] },
  });
  await waitFor(() => env.element("#tb-egress").hidden === false, { what: "#tb-egress visible" });

  env.element("#tb-egress").click();
  await waitFor(() => env.element("#egress-modal").hidden === false, { what: "modal opened from #tb-egress" });
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant").length === 1, { what: "grant listed inside modal" });
  assert.ok(textTree(env.element("#egress-modal-body")).includes("agentrun/escalation-1"), "unscoped panel lists pending grant");
});

test("reason-based pod correlation attaches egress-request badge to session card without egress_escalation_ref and updates on decision", async () => {
  const sid = "01a25227-ea51-7639-92d5-b492381c3704";
  const other = "01a25229-dfa9-703e-b12d-6316ed83bed8";
  const grantState = {
    enabled: true,
    grants: [{
      namespace: "interactive-sessions",
      name: "eg-abc-123",
      hosts: ["api.nuget.org"],
      requestedBy: "envoy-decision-point",
      reason: `pod pi-sess-${sid} requested CONNECT to api.nuget.org:443`,
      state: "pending",
      ttl: "48h",
      createdAt: "2026-12-09T16:00:00Z",
    }],
  };
  const env = await bootApp({
    metaOverride: { session_id: sid, session_name: "needs-egress" },
    sessionsList: [
      { ...baseMeta, session_id: sid, session_name: "needs-egress" },
      { ...baseMeta, session_id: other, session_name: "unrelated-sess" },
    ],
    egressGrants: () => grantState,
  });

  const items = () => findChildrenByClass(env.element("#session-list"), "sb-item");
  const card = () => items().find((b) => textTree(b).includes("needs-egress"));
  await waitFor(() => card() && findChildrenByClass(card(), "egress-request").length === 1, { what: "reason-correlated badge painted" });
  assert.ok(textTree(card()).includes("pending grant: interactive-sessions/eg-abc-123"), "sub-row shows correlated pending grant ref");

  const unrelated = items().find((b) => textTree(b).includes("unrelated-sess"));
  assert.equal(findChildrenByClass(unrelated, "egress-request").length, 0, "unrelated session gets no badge");

  // Clicking the correlated card badge opens #egress-modal scoped to that grant.
  findChildrenByClass(card(), "egress-request")[0].click();
  await waitFor(() => env.element("#egress-modal").hidden === false, { what: "modal opened from correlated badge" });
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant").length === 1, { what: "scoped grant row painted" });
  assert.ok(textTree(env.element("#egress-modal-body")).includes("interactive-sessions/eg-abc-123"), "modal scoped to correlated grant");

  // Approving transitions the grant and clears both the card badge and header pending count.
  grantState.grants = [{ ...grantState.grants[0], state: "approved", approvedBy: "alice" }];
  findChildrenByClass(env.element("#egress-modal-body"), "egress-grant-approve")[0].click();
  await waitFor(() => env.element("#tb-egress").textContent === "egress", { what: "header count clears after approve" });
  await waitFor(() => findChildrenByClass(card(), "egress-request").length === 0, { what: "card badge clears after approve" });
});

test("egress_denied hub SSE event triggers background refresh of header egress badge", async () => {
  const sid = "sess_sse_egress";
  const grantState = { enabled: true, grants: [] };
  const env = await bootApp({
    metaOverride: { session_id: sid, session_name: "sse-sess" },
    egressGrants: () => grantState,
  });
  await waitFor(() => env.element("#tb-egress").textContent === "egress", { what: "initial header state ready" });

  grantState.grants = [{
    namespace: "interactive-sessions",
    name: "eg-sse-1",
    hosts: ["crates.io"],
    requestedBy: "pi-sess-sesssseegress",
    reason: "blocked crates.io",
    state: "pending",
    createdAt: "2026-12-09T16:10:00Z",
  }];
  const hubEs = env.eventSources.find((es) => es.url === "/api/hub/events");
  hubEs.onmessage({ data: JSON.stringify({ type: "egress_denied", session_id: sid }) });

  await waitFor(() => env.element("#tb-egress").textContent === "egress (1)", { what: "header updated on egress_denied SSE" });
  const card = findChildrenByClass(env.element("#session-list"), "sb-item").find((b) => textTree(b).includes("sse-sess"));
  assert.equal(findChildrenByClass(card, "egress-request").length, 1, "requestedBy pod fallback correlates card badge");
});

test("transient egress fetch failure on boot does not latch disabled across subsequent SSE events", async () => {
  let grantResp = { _failStatus: 502 };
  const env = await bootApp({ egressGrants: () => grantResp });
  await waitFor(() => env.calls.some((c) => c.url === "/api/egress-grants"), { what: "initial failed boot egress fetch" });
  assert.equal(env.element("#tb-egress").hidden, true, "#tb-egress hidden after transient error");
  assert.equal(findChildrenByClass(env.element("#toasts"), "toast").length, 0, "no error toast on transient background failure");

  grantResp = { enabled: true, grants: [pendingEgressGrant] };
  const hubEs = env.eventSources.find((es) => es.url === "/api/hub/events");
  hubEs.onmessage({ data: JSON.stringify({ type: "egress_denied", session_id: baseMeta.session_id }) });

  await waitFor(() => env.element("#tb-egress").textContent === "egress (1)", { what: "header recovers after SSE retry" });
  assert.equal(env.element("#tb-egress").hidden, false);
});

test("rapid session_updated SSE bursts coalesce into a single debounced /api/egress-grants fetch", async () => {
  const env = await bootApp({
    egressGrants: { enabled: true, grants: [] },
    refreshDebounceMs: 30,
  });
  await waitFor(() => env.element("#tb-egress").textContent === "egress", { what: "boot egress check complete" });
  const countEgressGets = () => env.calls.filter((c) => c.url === "/api/egress-grants" && c.method === "GET").length;
  const before = countEgressGets();

  const hubEs = env.eventSources.find((es) => es.url === "/api/hub/events");
  for (let i = 0; i < 5; i++) {
    hubEs.onmessage({ data: JSON.stringify({ type: "session_updated", session: { ...baseMeta, turns: i + 1 } }) });
  }

  await waitFor(() => countEgressGets() === before + 1, { what: "coalesced single debounced egress fetch" });
  await new Promise((r) => setTimeout(r, 60));
  assert.equal(countEgressGets(), before + 1, "burst of 5 session_updated events must yield only 1 /api/egress-grants fetch");
});

test("stale in-flight background egress fetch resolving after post-decision panel refresh is discarded", async () => {
  const sid = "sess_stale_race";
  const pending = {
    namespace: "interactive-sessions",
    name: "eg-race-1",
    hosts: ["api.nuget.org"],
    requestedBy: `pi-sess-${sanitizeTestId(sid)}`,
    reason: `pod pi-sess-${sid}`,
    state: "pending",
    createdAt: "2026-12-09T16:20:00Z",
  };
  let callIndex = 0;
  let releaseStaleBg = null;
  const env = await bootApp({
    metaOverride: { session_id: sid, session_name: "race-sess" },
    egressGrants: () => {
      callIndex++;
      if (callIndex === 1) return { enabled: true, grants: [pending] }; // boot
      if (callIndex === 2) return { enabled: true, grants: [pending] }; // openEgressPanel
      if (callIndex === 3) {
        // Delayed background refresh started before approve completes:
        return new Promise((resolve) => {
          releaseStaleBg = () => resolve({ enabled: true, grants: [pending] });
        });
      }
      // callIndex >= 4: post-decision panel refresh:
      return { enabled: true, grants: [{ ...pending, state: "approved", approvedBy: "alice" }] };
    },
  });
  function sanitizeTestId(id) {
    return id.toLowerCase().replace(/[^a-z0-9-]/g, "");
  }

  await waitFor(() => env.element("#tb-egress").textContent === "egress (1)", { what: "boot pending count ready" });
  vm.runInContext("openEgressPanel()", env.context);
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant-approve").length === 1, { what: "panel Approve rendered" });

  // Kick off background refresh (callIndex=3) and block it mid-flight.
  const bgPromise = vm.runInContext("refreshEgressSummary()", env.context);
  await waitFor(() => releaseStaleBg !== null, { what: "stale background fetch in-flight" });

  // Approve and let the panel refresh apply the post-decision state (callIndex=4).
  findChildrenByClass(env.element("#egress-modal-body"), "egress-grant-approve")[0].click();
  await waitFor(() => env.element("#tb-egress").textContent === "egress", { what: "post-decision header count cleared" });

  // Now resolve the earlier stale background fetch and confirm it does not resurrect the pending state.
  releaseStaleBg();
  await bgPromise;
  assert.equal(env.element("#tb-egress").textContent, "egress", "stale background snapshot must not resurrect pending count");
  assert.equal(env.element("#tb-egress").classList.contains("has-pending"), false);
  const card = findChildrenByClass(env.element("#session-list"), "sb-item").find((b) => textTree(b).includes("race-sess"));
  assert.equal(findChildrenByClass(card, "egress-request").length, 0, "stale background snapshot must not resurrect card badge");
});

test("pre-approve background fetch resolving FIRST while post-decision panel refresh is in-flight does not win over newer fetch", async () => {
  const sid = "sess_reverse_race";
  const pending = {
    namespace: "interactive-sessions",
    name: "eg-rev-1",
    hosts: ["api.nuget.org"],
    requestedBy: "pi-sess-sessreverserace",
    reason: `pod pi-sess-${sid}`,
    state: "pending",
    createdAt: "2026-12-09T16:25:00Z",
  };
  let callIndex = 0;
  let releaseBgFirst = null;
  let releasePanelSecond = null;
  const env = await bootApp({
    metaOverride: { session_id: sid, session_name: "rev-race-sess" },
    egressGrants: () => {
      callIndex++;
      if (callIndex <= 2) return { enabled: true, grants: [pending] }; // boot + openEgressPanel
      if (callIndex === 3) {
        return new Promise((resolve) => {
          releaseBgFirst = () => resolve({ enabled: true, grants: [pending] });
        });
      }
      return new Promise((resolve) => {
        releasePanelSecond = () => resolve({ enabled: true, grants: [{ ...pending, state: "approved", approvedBy: "alice" }] });
      });
    },
  });

  await waitFor(() => env.element("#tb-egress").textContent === "egress (1)", { what: "boot pending count ready" });
  vm.runInContext("openEgressPanel()", env.context);
  await waitFor(() => findChildrenByClass(env.element("#egress-modal-body"), "egress-grant-approve").length === 1, { what: "panel Approve rendered" });

  // 1. Start pre-approve background fetch B (captures earlier fetch-start token).
  const bgPromise = vm.runInContext("refreshEgressSummary()", env.context);
  await waitFor(() => releaseBgFirst !== null, { what: "background fetch B in-flight" });

  // 2. Click Approve; wait until post-decision panel fetch P is in-flight (newer fetch-start token).
  findChildrenByClass(env.element("#egress-modal-body"), "egress-grant-approve")[0].click();
  await waitFor(() => releasePanelSecond !== null, { what: "post-decision panel fetch P in-flight" });

  // 3. Stale background fetch B resolves FIRST while P is still in-flight: must be ignored!
  releaseBgFirst();
  await bgPromise;

  // 4. Newer post-decision panel fetch P resolves SECOND and MUST apply its approved state.
  releasePanelSecond();
  await waitFor(() => env.element("#tb-egress").textContent === "egress", { what: "post-decision panel fetch P applies cleanly" });
  assert.equal(env.element("#tb-egress").classList.contains("has-pending"), false);
  const card = findChildrenByClass(env.element("#session-list"), "sb-item").find((b) => textTree(b).includes("rev-race-sess"));
  assert.equal(findChildrenByClass(card, "egress-request").length, 0, "post-decision panel state wins on card badge");
});

// ── issue #427: inline pod events in the provisioning banner + Kubernetes events chip/modal ──

const KE_POD = "pi-sess-sess1"; // pkg/k8s.PodName("sess_1")
const keWarn = (over = {}) => ({
  time: "2026-12-09T10:00:00Z", namespace: "agentrun", objectName: KE_POD,
  objectKind: "Pod", type: "Warning", reason: "FailedScheduling",
  message: "0/3 nodes are available", count: 2, ...over,
});
const keEnabled = (events = [keWarn()]) => ({ enabled: true, namespaces: ["agentrun"], events });

test("k8s events: enabled:false latches the surface closed — chip hidden, banner renders no feed", async () => {
  const env = await bootApp(startingOpts({ provisionSlowMs: 100 }));
  await waitFor(() => env.k8sEventsCalls().length >= 1, { what: "boot events check" });
  assert.equal(env.element("#tb-events").hidden, true, "#tb-events hidden when disabled");
  await waitFor(() => env.element("#provision-banner").hidden === false, { what: "provision banner" });
  await waitFor(() => env.element("#provision-msg").textContent.includes("Taking longer than usual"), { timeoutMs: 3000, what: "slow message" });
  assert.equal(env.element("#provision-msg").textContent, "Taking longer than usual — likely pulling a new image or scaling a node…", "generic slow message unchanged");
  assert.equal(env.element("#provision-events").hidden, true, "inline events feed hidden");
  assert.equal(env.k8sEventsCalls().some((c) => c.url.includes("object=")), false, "no pod-scoped query on a disabled surface");
});

test("k8s events: boot check populates namespaces + Warning count without background timers", async () => {
  const env = await bootApp({ k8sEventsResponse: keEnabled([keWarn(), keWarn({ reason: "BackOff", count: 1 })]) });
  await waitFor(() => env.element("#tb-events").hidden === false, { what: "events chip painted" });
  assert.equal(env.element("#tb-events").textContent, "events (2)", "chip shows the Warning count");
  assert.equal(env.element("#tb-events").classList.contains("has-warnings"), true, "warning highlight applied");
  const opts = env.element("#ke-namespace").children.filter((c) => c instanceof FakeElement);
  assert.deepEqual(opts.map((o) => o.textContent), ["All namespaces", "agentrun"], "namespace dropdown populated");
  const n = env.k8sEventsCalls().length;
  assert.equal(n, 1, "exactly one boot check fetch");
  await new Promise((r) => setTimeout(r, 250));
  assert.equal(env.k8sEventsCalls().length, n, "no background polling after the boot check");
});

test("k8s events: a transient boot-check failure does not latch disabled — the next open retries", async () => {
  let payload = { _failNet: true };
  const env = await bootApp({ k8sEventsResponse: () => payload });
  await waitFor(() => env.k8sEventsCalls().length >= 1, { what: "boot events check (failure)" });
  assert.equal(env.element("#tb-events").hidden, true, "chip hidden while the boot check failed");
  payload = keEnabled();
  env.element("#tb-events").click();
  await waitFor(() => env.element("#tb-events").hidden === false, { what: "chip revealed after a retried check" });
  await waitFor(() => findChildrenByClass(env.element("#k8s-events-body"), "k8s-event").length === 1, { what: "modal rows painted after retry" });
});

test("k8s events: the modal polls only while open and clears its interval on close", async () => {
  const env = await bootApp({ k8sEventsResponse: keEnabled() });
  await waitFor(() => env.element("#tb-events").hidden === false, { what: "events chip painted" });
  env.element("#tb-events").click();
  assert.equal(env.element("#k8s-events-modal").hidden, false, "modal opened");
  assert.equal(vm.runInContext("MODAL_PANEL_IDS.includes('k8s-events-modal')", env.context), true, "panel registered in MODAL_PANEL_IDS");
  await waitFor(() => findChildrenByClass(env.element("#k8s-events-body"), "k8s-event").length === 1, { what: "event row painted" });
  await waitFor(() => env.k8sEventsCalls().length >= 3, { what: "open-only poll tick" });
  env.element("#k8s-events-modal-close").click();
  assert.equal(env.element("#k8s-events-modal").hidden, true, "modal closed");
  const n = env.k8sEventsCalls().length;
  await new Promise((r) => setTimeout(r, 250));
  assert.equal(env.k8sEventsCalls().length, n, "no polling after the modal closed");
});

test("k8s events: namespace and warnings-only filters map to query params", async () => {
  const env = await bootApp({ k8sEventsResponse: keEnabled([keWarn(), keWarn({ type: "Normal", reason: "Pulled", count: 1 })]) });
  await waitFor(() => env.element("#tb-events").hidden === false, { what: "events chip painted" });
  env.element("#tb-events").click();
  await waitFor(() => findChildrenByClass(env.element("#k8s-events-body"), "k8s-event").length === 2, { what: "event rows painted" });
  assert.equal(env.k8sEventsCalls().at(-1).url, "/api/k8s-events?type=Warning", "default query: warnings-only, all namespaces");
  env.element("#ke-namespace").value = "agentrun";
  env.element("#ke-namespace")._fire("change");
  await waitFor(() => env.k8sEventsCalls().at(-1).url === "/api/k8s-events?type=Warning&namespace=agentrun", { what: "namespace-filtered query" });
  env.element("#ke-warn-only").checked = false;
  env.element("#ke-warn-only")._fire("change");
  await waitFor(() => {
    const url = env.k8sEventsCalls().at(-1).url;
    return url.includes("namespace=agentrun") && !url.includes("type=");
  }, { what: "warnings-only toggled off" });
});

test("k8s events: the slow banner renders the pod timeline, names the last reason, and stops on settle", async () => {
  const env = await bootApp(startingOpts({
    provisionSlowMs: 100,
    k8sEventsResponse: (url) => (url.includes("object=")
      ? keEnabled([keWarn(), { ...keWarn({ type: "Normal", reason: "Pulling", message: "Pulling image gcr.io/base", count: 1 }) }])
      : keEnabled()),
  }));
  await waitFor(() => env.element("#provision-banner").hidden === false, { what: "provision banner" });
  await waitFor(() => env.element("#provision-events").hidden === false, { what: "inline events feed shown" });
  const rows = findChildrenByClass(env.element("#provision-events"), "k8s-event");
  assert.equal(rows.length, 1, "exactly one headline row inline (the latest event only)");
  assert.ok(textTree(rows[0]).includes("Pulling"), "headline names the latest event reason");
  assert.ok(!textTree(rows[0]).includes("FailedScheduling"), "earlier Warning event not repeated inline");
  assert.ok(!textTree(rows[0]).includes("Pulling image gcr.io/base"), "no message caption in the headline");
  assert.ok(textTree(rows[0]).includes("view all…"), "trailing hint points at the events modal");
  const podCall = env.k8sEventsCalls().find((c) => c.url.includes("object="));
  assert.ok(podCall && podCall.url.includes(`object=${KE_POD}`), "query carries the PodName-style pod name");
  assert.equal(podCall.url.includes("namespace="), false, "no hardcoded namespace on the banner query");
  await waitFor(() => env.element("#provision-msg").textContent === "Taking longer than usual — Pulling: Pulling image gcr.io/base…", { timeoutMs: 3000, what: "concrete slow reason" });
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "active", running: true, updated_at: "2025-01-01T00:00:05Z" } });
  await waitFor(() => env.element("#provision-banner").hidden === true, { what: "banner cleared on active" });
  assert.equal(env.element("#provision-events").hidden, true, "inline feed hidden with the banner");
  const n = env.k8sEventsCalls().length;
  await new Promise((r) => setTimeout(r, 250));
  assert.equal(env.k8sEventsCalls().length, n, "banner feed poll stopped with the banner");
});

test("k8s events: clicking the banner headline opens the detailed events modal", async () => {
  const env = await bootApp(startingOpts({
    provisionSlowMs: 100,
    k8sEventsResponse: (url) => (url.includes("object=")
      ? keEnabled([keWarn(), { ...keWarn({ type: "Normal", reason: "Pulling", message: "Pulling image gcr.io/base", count: 1 }) }])
      : keEnabled()),
  }));
  await waitFor(() => env.element("#provision-events").hidden === false, { what: "inline events feed shown" });
  assert.equal(env.element("#k8s-events-modal").hidden, true, "modal starts closed");
  const rows = findChildrenByClass(env.element("#provision-events"), "k8s-event");
  assert.equal(rows.length, 1, "single headline row");
  rows[0].click();
  assert.equal(env.element("#k8s-events-modal").hidden, false, "headline click opens the events modal");
  await waitFor(() => findChildrenByClass(env.element("#k8s-events-body"), "k8s-event").length === 1, { what: "modal detail row painted" });
  assert.ok(textTree(env.element("#k8s-events-body")).includes("FailedScheduling"), "modal keeps the full-detail Warning line");
  assert.ok(textTree(env.element("#k8s-events-body")).includes("0/3 nodes are available"), "modal row keeps the message");
});

test("k8s events: the failed-provisioning banner retains the last Warning and stops polling", async () => {
  const env = await bootApp(startingOpts({ k8sEventsResponse: keEnabled() }));
  await waitFor(() => findChildrenByClass(env.element("#provision-events"), "k8s-event").length === 1, { what: "inline Warning event painted" });
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "paused", running: false, error: "image pull timed out", updated_at: "2025-01-01T00:00:05Z" } });
  assert.equal(env.element("#provision-banner").hidden, false, "failed banner still visible");
  assert.ok(env.element("#provision-msg").textContent.includes("image pull timed out"), "failure error text shown");
  const rows = findChildrenByClass(env.element("#provision-events"), "k8s-event");
  assert.equal(rows.length, 1, "last Warning event retained in the failed banner");
  assert.ok(textTree(rows[0]).includes("FailedScheduling"), "retained row names the Warning reason");
  const n = env.k8sEventsCalls().length;
  await new Promise((r) => setTimeout(r, 250));
  assert.equal(env.k8sEventsCalls().length, n, "no pod-event polling after provisioning failed");
});

test("k8s events: background poll ticks refresh quietly without flashing loading or wiping rows on transient errors", async () => {
  let mode = "ok";
  let releasePoll = null;
  let pollCalls = 0;
  const env = await bootApp({
    k8sEventsPollMs: 40,
    k8sEventsResponse: () => {
      pollCalls++;
      if (mode === "hold") {
        return new Promise((resolve) => {
          releasePoll = () => resolve(keEnabled([keWarn(), keWarn({ reason: "BackOff", count: 2 })]));
        });
      }
      if (mode === "fail") return { _failNet: true };
      return keEnabled();
    },
  });
  await waitFor(() => env.element("#tb-events").hidden === false, { what: "events chip painted" });
  env.element("#tb-events").click();
  await waitFor(() => findChildrenByClass(env.element("#k8s-events-body"), "k8s-event").length === 1, { what: "initial event row painted" });
  const body = env.element("#k8s-events-body");
  body.scrollTop = 42;

  // Next background poll tick: hold response in flight and verify rows stay visible.
  mode = "hold";
  const baseCalls = pollCalls;
  await waitFor(() => pollCalls > baseCalls && typeof releasePoll === "function", { what: "background poll tick started" });
  assert.equal(findChildrenByClass(body, "k8s-event").length, 1, "existing row remains visible while background poll is in flight");
  assert.equal(textTree(body).includes("loading"), false, "background poll must not flash loading… placeholder");
  releasePoll();
  await waitFor(() => findChildrenByClass(body, "k8s-event").length === 2, { what: "updated poll rows painted" });
  assert.equal(body.scrollTop, 42, "scrollTop preserved across quiet poll refresh");

  // Transient error on a background poll tick keeps rendered rows intact.
  mode = "fail";
  const beforeFail = pollCalls;
  await waitFor(() => pollCalls >= beforeFail + 2, { what: "transient error poll ticks" });
  assert.equal(findChildrenByClass(body, "k8s-event").length, 2, "rendered rows preserved across transient poll failure");
  assert.equal(findChildrenByClass(body, "k8s-events-error").length, 0, "transient poll error must not clobber rendered rows");

  env.element("#k8s-events-modal-close").click();
  assert.equal(env.element("#k8s-events-modal").hidden, true, "modal closed");
});

// ───────── flow deployed stage, LIVE pill, and deploy drawer (issue #498)

const flowDeploySummary = (over) => ({
  tag: "v2.0.0", environment: "prod", status: "verified", version: "2.0.0",
  run_url: "https://ci.example.com/run/9", helm_revision: 7, updated_at: "2025-01-21T00:00:00Z",
  checks: [{ name: "smoke", ok: true, duration_ms: 812, message: "200 OK" }],
  ...over,
});

// One released tag (v2.0.0) + its merged card, no deployment data.
const flowDeployBoard = (over = {}) => ({
  cards: [flowMerged(21, "2025-01-20T00:00:00Z", "v2.0.0")],
  tags: { "alpha/repo": [{ tag: "v2.0.0", name: "v2.0.0", published_at: "", html_url: "" }] },
  ...over,
});

test("buildFlowDAG renders a deployed stage column with release_to_deployed edges from deployment records (issue #498)", async () => {
  const env = await flowModelEnv();
  const board = flowDeployBoard();
  board.deployments = { "alpha/repo": [flowDeploySummary()] };
  const d = flowDAG(env, board, "alpha/repo");
  const dep = flowNodesOf(d, "deployed");
  assert.equal(dep.length, 1, "one deployed node for the recorded environment");
  const node = dep[0];
  assert.equal(node.id, "deployed:prod:v2.0.0");
  assert.equal(node.stage, "deployed");
  assert.equal(node.rank, 6, "deployed column sits one stage right of release_draft");
  assert.equal(node.label, "prod");
  const rel = flowNodesOf(d, "release")[0];
  assert.ok(node.x >= rel.x + rel.w, "deployed column is to the right of the release column");
  assert.ok(Number.isFinite(node.x) && Number.isFinite(node.y), "finite geometry");
  const edges = flowEdgesOf(d, "release_to_deployed");
  assert.equal(edges.length, 1);
  assert.equal(edges[0].from, "release:v2.0.0");
  assert.equal(edges[0].to, "deployed:prod:v2.0.0");
  assert.equal(node.status, "verified", "record status drives the dot");
  assert.equal(node.badge, "", "records without live state carry no readiness badge");
  assert.equal(node.live, undefined, "record-only summaries do not pill");
});

test("buildFlowDAG links a live-only workload by image tag and surfaces readiness + health (issue #498)", async () => {
  const env = await flowModelEnv();
  const board = flowDeployBoard();
  board.deployments = { "alpha/repo": [{
    environment: "prod", version: "v2.0.0", image_tag: "v2.0.0",
    namespace: "apps", kind: "deployment", name: "alpha-repo",
    ready_replicas: 2, desired_replicas: 3, health: "degraded",
    message: "0/3 unavailable", observed_at: "2025-01-21T00:05:00Z",
  }] };
  const d = flowDAG(env, board, "alpha/repo");
  const dep = flowNodesOf(d, "deployed");
  assert.equal(dep.length, 1, "live-only workload linked via its image tag");
  assert.equal(dep[0].id, "deployed:prod:v2.0.0");
  assert.equal(dep[0].status, "degraded", "live health wins on the dot");
  assert.equal(dep[0].badge, "2/3", "live readiness badge");
  assert.equal(flowEdgesOf(d, "release_to_deployed").length, 1);
  // LIVE pill lands on the release node whose tag is the running version.
  const rel = flowNodesOf(d, "release")[0];
  // Compare via JSON: the live object crosses the vm realm boundary, so its
  // prototype differs from this realm's Object prototype (strict deepEqual).
  assert.equal(JSON.stringify(rel.live), JSON.stringify({ tone: "bad", running: "v2.0.0", environment: "prod", live: true }));
});

test("buildFlowDAG merges the record + live overlay into one deployed node and one LIVE pill (issue #498)", async () => {
  const env = await flowModelEnv();
  const board = flowDeployBoard();
  board.deployments = { "alpha/repo": [flowDeploySummary({
    health: "healthy", ready_replicas: 3, desired_replicas: 3,
    image_tag: "v2.0.0", namespace: "apps", kind: "deployment", name: "alpha-repo",
    observed_at: "2025-01-21T00:05:00Z",
  })] };
  const d = flowDAG(env, board, "alpha/repo");
  const dep = flowNodesOf(d, "deployed");
  assert.equal(dep.length, 1, "record + overlay collapse to a single node");
  assert.equal(dep[0].status, "healthy");
  assert.equal(dep[0].badge, "3/3");
  assert.equal(flowEdgesOf(d, "release_to_deployed").length, 1);
  const rel = flowNodesOf(d, "release")[0];
  assert.equal(rel.live.tone, "ok", "healthy live overlay → green pill");
  assert.equal(rel.live.running, "2.0.0", "the live running_version is the matched running version");
});

test("buildFlowDAG links a live-only v-less image tag to its v-prefixed release (issue #508)", async () => {
  const env = await flowModelEnv();
  const board = flowDeployBoard();
  board.deployments = { "alpha/repo": [{
    environment: "prod", version: "2.0.0", image_tag: "2.0.0",
    namespace: "apps", kind: "deployment", name: "alpha-repo",
    ready_replicas: 1, desired_replicas: 1, health: "healthy",
    observed_at: "2025-01-21T00:05:00Z",
  }] };
  const d = flowDAG(env, board, "alpha/repo");
  const dep = flowNodesOf(d, "deployed");
  assert.equal(dep.length, 1, "the v-less image tag resolves to the v-prefixed release");
  assert.equal(dep[0].id, "deployed:prod:v2.0.0");
  assert.equal(dep[0].epoch, flowNodesOf(d, "release")[0].epoch, "the node lands in the resolved release band");
  const edges = flowEdgesOf(d, "release_to_deployed");
  assert.equal(edges.length, 1);
  assert.equal(edges[0].from, "release:v2.0.0");
  assert.equal(edges[0].to, "deployed:prod:v2.0.0");
  const rel = flowNodesOf(d, "release")[0];
  assert.equal(rel.live.tone, "ok", "LIVE pill lands on the resolved release");
  assert.equal(rel.live.running, "2.0.0", "the pill names the observed running version");
});

test("buildFlowDAG matches a live-only summary by version alone, tolerating the v prefix (issue #508)", async () => {
  const env = await flowModelEnv();
  const board = flowDeployBoard();
  board.deployments = { "alpha/repo": [{
    environment: "prod", version: "v2.0.0", health: "progressing",
    ready_replicas: 1, desired_replicas: 2, observed_at: "2025-01-21T00:05:00Z",
  }] };
  const d = flowDAG(env, board, "alpha/repo");
  const dep = flowNodesOf(d, "deployed");
  assert.equal(dep.length, 1, "the running version alone links the node");
  assert.equal(dep[0].id, "deployed:prod:v2.0.0");
  assert.equal(dep[0].status, "progressing");
  assert.equal(flowEdgesOf(d, "release_to_deployed").length, 1);
});

test("buildFlowDAG drops a v-prefix-only mismatch from the deployed node title (issue #508)", async () => {
  const env = await flowModelEnv();
  const board = flowDeployBoard();
  board.deployments = { "alpha/repo": [{
    tag: "v0.0.74", version: "0.0.74", environment: "prod", status: "verified",
    health: "healthy", ready_replicas: 1, desired_replicas: 1,
    image_tag: "0.0.74", observed_at: "2025-01-21T00:05:00Z",
  }] };
  // No v0.0.74 release in this board: nothing to link, but the title helper
  // must not render a redundant "· running" suffix for a v-only difference.
  assert.equal(env.context.flowDeployTitle(board.deployments["alpha/repo"][0], "v0.0.74"), "v0.0.74 → prod");
  assert.equal(env.context.flowDeployTitle({ version: "1.4.0" }, "v1.2.3"), "v1.2.3 · running 1.4.0");
  // The same summary against a matching release renders one deployed node
  // with the tag's representation and a LIVE pill.
  board.tags["alpha/repo"].push({ tag: "v0.0.74", name: "v0.0.74", published_at: "", html_url: "" });
  const d = flowDAG(env, board, "alpha/repo");
  const dep = flowNodesOf(d, "deployed").find((n) => n.id === "deployed:prod:v0.0.74");
  assert.ok(dep, "the record links to its v-prefixed release");
  assert.equal(flowEdgesOf(d, "release_to_deployed").some((e) => e.to === "deployed:prod:v0.0.74"), true);
  assert.equal(JSON.parse(JSON.stringify(flowNodesOf(d, "release").find((n) => n.label === "v0.0.74"))).live.running, "0.0.74");
});

// issue #549: a repo posting a deployment record per release (four verified
// records, v0.0.78…v0.0.81, env prod) with a live overlay on the newest
// record must paint exactly one LIVE pill — historical records neither pill
// nor render readiness badges / "· running" suffixes.
const flowHistoricalBoard = () => {
  const tags = ["v0.0.81", "v0.0.80", "v0.0.79", "v0.0.78"];
  const board = {
    cards: tags.map((t, i) => flowMerged(41 + i, `2025-01-0${i + 1}T00:00:00Z`, t)),
    tags: { "alpha/repo": tags.map((t) => ({ tag: t, name: t, published_at: "", html_url: "" })) },
    deployments: { "alpha/repo": tags.map((t, i) => flowDeploySummary({
      tag: t, version: t.slice(1), updated_at: `2025-01-2${5 - i}T00:00:00Z`,
    })) },
  };
  board.deployments["alpha/repo"][0] = flowDeploySummary({
    tag: "v0.0.81", version: "0.0.81", image_tag: "0.0.81",
    health: "healthy", ready_replicas: 2, desired_replicas: 2,
    namespace: "apps", kind: "deployment", name: "alpha-repo",
    observed_at: "2025-01-22T00:00:00Z", updated_at: "2025-01-22T00:00:00Z",
  });
  return board;
};

test("buildFlowDAG paints exactly one LIVE pill across four verified records (issue #549)", async () => {
  const env = await flowModelEnv();
  const board = flowHistoricalBoard();
  const d = flowDAG(env, board, "alpha/repo");
  const rels = flowNodesOf(d, "release");
  assert.equal(rels.length, 4, "four release bands");
  const pilled = rels.filter((n) => n.live);
  assert.equal(pilled.length, 1, "exactly one release node carries the pill");
  assert.equal(pilled[0].label, "v0.0.81", "the pill lands on the running release");
  const dep = flowNodesOf(d, "deployed");
  assert.equal(dep.length, 4, "four deployed nodes");
  for (const node of dep) {
    const tag = node.id.split(":").pop();
    if (tag === "v0.0.81") {
      assert.equal(node.badge, "2/2", "the live overlay keeps the readiness badge");
      assert.equal(node.title, "v0.0.81 → prod", "v-prefix-only difference drops the suffix");
      continue;
    }
    assert.equal(node.badge, "", "historical nodes carry no readiness badge");
    assert.equal(node.title, `${tag} → prod`, `historical node title has no "· running" suffix: ${node.title}`);
    assert.equal(node.live, undefined, "deployed nodes never carry pill state");
  }
  // Records-only fallback: strip the live overlay — the NEWEST record for
  // the environment pills, the older three stay unpilled.
  const recordsOnly = flowHistoricalBoard();
  recordsOnly.deployments["alpha/repo"][0] = flowDeploySummary({ tag: "v0.0.81", version: "0.0.81" });
  const d2 = flowDAG(env, recordsOnly, "alpha/repo");
  const pilled2 = flowNodesOf(d2, "release").filter((n) => n.live);
  assert.equal(pilled2.length, 1, "the newest records-only summary pills");
  assert.equal(pilled2[0].label, "v0.0.81", "the newest record for the environment is the pill");
});

// issue #552 review: the records-only fallback must claim the env pill slot
// only when a pill is actually painted. The newest record for an environment
// whose tag resolves to no release node in the window (e.g. a since-deleted
// release) must not consume the slot and suppress older in-window records.
test("buildFlowDAG pills the newest in-window records-only record when the newest record is out-of-window (#552 review)", async () => {
  const env = await flowModelEnv();
  const tags = ["v1.2.0", "v1.1.0"];
  const board = {
    cards: [
      flowMerged(31, "2025-01-02T00:00:00Z", "v1.2.0"),
      flowMerged(30, "2025-01-01T00:00:00Z", "v1.1.0"),
    ],
    tags: { "alpha/repo": tags.map((t) => ({ tag: t, name: t, published_at: "", html_url: "" })) },
    deployments: { "alpha/repo": [
      flowDeploySummary({ tag: "v-unreleased", version: "unreleased", updated_at: "2025-01-23T00:00:00Z" }),
      flowDeploySummary({ tag: "v1.2.0", version: "1.2.0", updated_at: "2025-01-22T00:00:00Z" }),
      flowDeploySummary({ tag: "v1.1.0", version: "1.1.0", updated_at: "2025-01-21T00:00:00Z" }),
    ] },
  };
  const d = flowDAG(env, board, "alpha/repo");
  const pilled = flowNodesOf(d, "release").filter((n) => n.live);
  assert.equal(pilled.length, 1, "exactly one pill painted despite the unresolvable newest record");
  assert.equal(pilled[0].label, "v1.2.0", "the pill lands on the newest in-window record for the environment");
});

// #552 review follow-up: two environments deployed on the same release. A
// live overlay must not lose its release node to another env's records-only
// summary sorted earlier (records interleave across envs by updated_at), and
// a records-only env whose newest record resolves to a taken node must show
// no pill rather than falling through to an older in-window release.
test("buildFlowDAG gives the live overlay pill priority over a same-release records-only pill (#552 review)", async () => {
  const env = await flowModelEnv();
  const tags = ["v1.1.0", "v1.0.0"];
  const board = {
    cards: [
      flowMerged(31, "2025-01-02T00:00:00Z", "v1.1.0"),
      flowMerged(30, "2025-01-01T00:00:00Z", "v1.0.0"),
    ],
    tags: { "alpha/repo": tags.map((t) => ({ tag: t, name: t, published_at: "", html_url: "" })) },
    // staging's records-only entry on the shared release sorts BEFORE prod's
    // live overlay; staging also has an older record that must stay unpilled.
    deployments: { "alpha/repo": [
      flowDeploySummary({ environment: "staging", tag: "v1.1.0", version: "1.1.0", updated_at: "2025-01-23T00:00:00Z" }),
      flowDeploySummary({ environment: "staging", tag: "v1.0.0", version: "1.0.0", updated_at: "2025-01-21T00:00:00Z" }),
      {
        environment: "prod", version: "1.1.0", image_tag: "v1.1.0",
        namespace: "apps", kind: "deployment", name: "alpha-repo",
        ready_replicas: 1, desired_replicas: 1, health: "healthy",
        observed_at: "2025-01-22T00:05:00Z",
      },
    ] },
  };
  const d = flowDAG(env, board, "alpha/repo");
  const pilled = flowNodesOf(d, "release").filter((n) => n.live);
  assert.equal(pilled.length, 1, "exactly one pill despite the same-release records-only entry");
  assert.equal(pilled[0].label, "v1.1.0", "the pill lands on the live overlay's release");
  assert.equal(JSON.parse(JSON.stringify(pilled[0].live)).environment, "prod", "the live overlay keeps the pill");
  const older = flowNodesOf(d, "release").find((n) => n.label === "v1.0.0");
  assert.equal(older.live, undefined, "staging does not fall through to its older in-window record");
});

test("buildFlowDAG shows no pill for a records-only env whose newest record's node is already taken (#552 review)", async () => {
  const env = await flowModelEnv();
  const tags = ["v1.1.0", "v1.0.0"];
  const board = {
    cards: [
      flowMerged(31, "2025-01-02T00:00:00Z", "v1.1.0"),
      flowMerged(30, "2025-01-01T00:00:00Z", "v1.0.0"),
    ],
    tags: { "alpha/repo": tags.map((t) => ({ tag: t, name: t, published_at: "", html_url: "" })) },
    // alpha pills v1.1.0 first; beta's newest record is the same node, so beta
    // must claim its slot and show no pill instead of pilling v1.0.0.
    deployments: { "alpha/repo": [
      flowDeploySummary({ environment: "alpha", tag: "v1.1.0", version: "1.1.0", updated_at: "2025-01-23T00:00:00Z" }),
      flowDeploySummary({ environment: "beta", tag: "v1.1.0", version: "1.1.0", updated_at: "2025-01-22T00:00:00Z" }),
      flowDeploySummary({ environment: "beta", tag: "v1.0.0", version: "1.0.0", updated_at: "2025-01-21T00:00:00Z" }),
    ] },
  };
  const d = flowDAG(env, board, "alpha/repo");
  const pilled = flowNodesOf(d, "release").filter((n) => n.live);
  assert.equal(pilled.length, 1, "exactly one pill painted");
  assert.equal(pilled[0].label, "v1.1.0", "the first env to reach the node paints the pill");
  const older = flowNodesOf(d, "release").find((n) => n.label === "v1.0.0");
  assert.equal(older.live, undefined, "the losing env shows no pill rather than an older-release pill");
});

test("flow board renders exactly one .flow-live-pill element for four verified records (issue #549)", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: flowHistoricalBoard() });
  await waitFor(() => flowNodeEls(env).filter((n) => n.getAttribute("data-node-kind") === "deployed").length === 4, { what: "flow nodes" });
  const pills = [];
  const walk = (n) => {
    if (n.getAttribute && n.classList && n.classList.contains("flow-live-pill")) pills.push(n);
    for (const c of n.children || []) if (c && c.tagName) walk(c);
  };
  walk(env.element("#flow-view"));
  assert.equal(pills.length, 1, "exactly one LIVE pill painted");
  const pillNode = pills[0].closest(".flow-node");
  assert.equal(pillNode.getAttribute("data-node-kind"), "release", "the pill sits on the running release node");
  assert.ok(pillNode.getAttribute("data-node-id").endsWith("v0.0.81"), "the pill names the running release");
});

test("buildFlowDAG emits zero deployed nodes/edges and byte-identical output without deployment data (issue #498)", async () => {
  const env = await flowModelEnv();
  const board = flowDeployBoard();
  const baseline = JSON.stringify(flowDAG(env, JSON.parse(JSON.stringify(board)), "alpha/repo"));
  board.deployments = {};
  assert.equal(JSON.stringify(flowDAG(env, board, "alpha/repo")), baseline, "empty deployments map: zero diff");
  board.deployments = { "alpha/repo": [] };
  assert.equal(JSON.stringify(flowDAG(env, board, "alpha/repo")), baseline, "empty deployments list: zero diff");
  const d = JSON.parse(baseline);
  assert.ok(!d.nodes.some((n) => n.kind === "deployed"), "no deployed nodes");
  assert.ok(!d.edges.some((e) => e.kind === "release_to_deployed"), "no release_to_deployed edges");
  // The deployed column must not consume width when empty: canvas width
  // equals the widest occupied column + gutters (release band ends at the
  // draft/release columns, unchanged from the pre-#498 layout).
  const maxRight = Math.max(...d.nodes.map((n) => n.x + n.w));
  assert.ok(d.width <= maxRight + 8, "no phantom deployed column inflates the canvas");
});

test("flowDeployTone maps live health and record status to pill tones (issue #498)", async () => {
  const env = await flowModelEnv();
  const tone = (o) => env.context.flowDeployTone(o);
  assert.equal(tone({ health: "healthy" }), "ok");
  assert.equal(tone({ health: "progressing" }), "warn");
  assert.equal(tone({ health: "degraded" }), "bad");
  assert.equal(tone({ status: "verified" }), "ok");
  assert.equal(tone({ status: "deploying" }), "warn");
  assert.equal(tone({ status: "failed" }), "bad");
  assert.equal(tone({ status: "rolled_back" }), "bad");
  assert.equal(tone({}), "dim");
  assert.equal(tone(null), "dim");
  // Live health wins over a stale record status.
  assert.equal(tone({ health: "healthy", status: "failed" }), "ok");
});

test("flowDagSignature flips on deployment updates and holds on unchanged payloads (issue #498)", async () => {
  const env = await flowModelEnv();
  const board = flowDeployBoard();
  board.deployments = { "alpha/repo": [flowDeploySummary()] };
  const sigOf = (b) => env.context.flowDagSignature("alpha/repo", "5", flowDAG(env, JSON.parse(JSON.stringify(b)), "alpha/repo"));
  const base = sigOf(board);
  assert.equal(sigOf(board), base, "unchanged payload keeps the same signature (no-op repaint)");
  // A checks-only append (status/version/geometry all identical) must still
  // flip the signature — the deployment overlay is part of the fingerprint.
  const checksAppended = flowDeployBoard();
  checksAppended.deployments = { "alpha/repo": [flowDeploySummary({
    checks: [
      { name: "smoke", ok: true, duration_ms: 812, message: "200 OK" },
      { name: "db-ping", ok: true, duration_ms: 15, message: "" },
    ],
  })] };
  assert.notEqual(sigOf(checksAppended), base, "check-history append flips the signature");
  // A live health flip flips it too.
  const healthFlipped = flowDeployBoard();
  healthFlipped.deployments = { "alpha/repo": [{ ...flowDeploySummary(), health: "degraded" }] };
  assert.notEqual(sigOf(healthFlipped), base, "live health update flips the signature");
  // Removing all deployment data also flips it (the deployed node vanishes).
  assert.notEqual(sigOf({ ...flowDeployBoard() }), base, "dropping deployment data flips the signature");
});

test("deployed node click opens the deployment drawer with checks, run link, and scoped events link (issue #498)", async () => {
  const board = flowDeployBoard();
  board.deployments = { "alpha/repo": [flowDeploySummary({
    health: "healthy", ready_replicas: 3, desired_replicas: 3,
    namespace: "apps", kind: "deployment", name: "alpha-repo",
    observed_at: "2025-01-21T00:05:00Z", message: "all replicas ready",
  })] };
  const env = await bootApp({ storedView: "flow", boardResponse: board, k8sEventsResponse: keEnabled() });
  await waitFor(() => env.element("#tb-events").hidden === false, { what: "events chip painted (surface enabled)" });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  // The release node carries the green LIVE pill.
  const relEl = flowNodeEls(env).find((n) => n.getAttribute("data-node-kind") === "release");
  assert.ok(relEl, "release node rendered");
  const pill = findChildrenByClass(relEl, "flow-live-pill")[0];
  assert.ok(pill, "LIVE pill on the running release");
  assert.ok(pill.classList.contains("flow-live-pill-ok"), "healthy → green pill");
  // Open the drawer from the deployed node.
  const depEl = flowNodeEls(env).find((n) => n.getAttribute("data-node-kind") === "deployed");
  assert.ok(depEl, "deployed node rendered");
  assert.ok(textTree(depEl).includes("prod"), "deployed node labels the environment");
  depEl.click();
  assert.equal(env.element("#deploy-modal").hidden, false, "drawer opened");
  assert.equal(vm.runInContext("MODAL_PANEL_IDS.includes('deploy-modal')", env.context), true, "panel registered in MODAL_PANEL_IDS");
  const body = env.element("#deploy-modal-body");
  const text = textTree(body);
  assert.ok(text.includes("prod"), "environment named");
  assert.ok(text.includes("v2.0.0"), "deployed tag shown");
  assert.ok(text.includes("rev 7"), "helm revision shown");
  assert.ok(text.includes("smoke"), "smoke check named");
  assert.ok(text.includes("200 OK"), "check message shown");
  assert.ok(text.includes("3/3 ready"), "live readiness shown");
  assert.ok(text.includes("all replicas ready"), "live health message shown");
  const run = findChildrenByClass(body, "deploy-detail-run")[0];
  assert.ok(run && run.href === "https://ci.example.com/run/9", "CI run link from run_url");
  // Quick-filter link opens the events modal scoped to the workload object.
  const link = findChildrenByClass(body, "deploy-detail-events")[0];
  assert.ok(link, "events quick-filter link when the surface is enabled");
  link.click();
  assert.equal(env.element("#deploy-modal").hidden, true, "drawer closed");
  assert.equal(env.element("#k8s-events-modal").hidden, false, "events modal opened");
  // Review on #503: "apps" is not in the k8s-event-namespaces dropdown (only
  // "agentrun"), so the fix injects a temporary option — otherwise a real
  // <select> refuses the value and the query silently loses the namespace.
  const nsSel = env.element("#ke-namespace");
  const nsVals = nsSel.children.filter((c) => c instanceof FakeElement).map((o) => o.value);
  assert.ok(nsVals.includes("apps"), "temporary option injected for the scoped namespace");
  assert.equal(nsSel.value, "apps", "dropdown scoped to the workload namespace");
  await waitFor(() => env.k8sEventsCalls().some((c) => c.url.includes("namespace=apps") && c.url.includes("object=alpha-repo")), { what: "scoped events query" });
  env.element("#k8s-events-modal-close").click();
  assert.equal(env.element("#k8s-events-modal").hidden, true, "events modal closed");
  // A plain (no-scope) reopen resets the namespace back to "All namespaces"
  // instead of keeping the drawer-scoped selection.
  env.element("#tb-events").click();
  assert.equal(env.element("#ke-namespace").value, "", "plain reopen resets the namespace scope");
});

test("deployment drawer omits the events link when the k8s-events surface is disabled (issue #498)", async () => {
  const board = flowDeployBoard();
  board.deployments = { "alpha/repo": [flowDeploySummary({ namespace: "apps", kind: "deployment", name: "alpha-repo", observed_at: "2025-01-21T00:05:00Z" })] };
  const env = await bootApp({ storedView: "flow", boardResponse: board });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  const depEl = flowNodeEls(env).find((n) => n.getAttribute("data-node-kind") === "deployed");
  assert.ok(depEl, "deployed node rendered");
  depEl.click();
  assert.equal(env.element("#deploy-modal").hidden, false, "drawer opened");
  const body = env.element("#deploy-modal-body");
  assert.equal(findChildrenByClass(body, "deploy-detail-events").length, 0, "no events link when disabled");
  assert.ok(textTree(body).includes("0/0 ready"), "observed record without replica counts still renders the readiness line");
  env.element("#deploy-modal-close").click();
  assert.equal(env.element("#deploy-modal").hidden, true, "drawer closed");
});

test("deploy drawer restricts the CI run link to http(s) run_url schemes (issue #498 review)", async () => {
  const env = await bootApp({ storedView: "flow", boardResponse: flowDeployBoard(), k8sEventsResponse: keEnabled() });
  await waitFor(() => flowNodeEls(env).length >= 1, { what: "flow nodes" });
  const body = env.element("#deploy-modal-body");
  const render = (over) => env.context.renderDeployModal(flowDeploySummary(over));
  const runLinks = () => findChildrenByClass(body, "deploy-detail-run");
  render({ run_url: "javascript:alert(1)" });
  assert.equal(runLinks().length, 0, "javascript: scheme dropped");
  render({ run_url: "data:text/html,<script>alert(1)</script>" });
  assert.equal(runLinks().length, 0, "data: scheme dropped");
  render({ run_url: "ftp://ci.example.com/run/9" });
  assert.equal(runLinks().length, 0, "non-http(s) scheme dropped");
  render({ run_url: " http://ci.example.com/run/9 " });
  assert.equal(runLinks().length, 1, "http scheme kept");
  assert.equal(runLinks()[0].href, "http://ci.example.com/run/9", "href trimmed");
  render({});
  assert.equal(runLinks().length, 1, "https fixture keeps its link");
  assert.equal(runLinks()[0].href, "https://ci.example.com/run/9", "https href unchanged");
  render({ run_url: "" });
  assert.equal(runLinks().length, 0, "empty run_url renders no link");
});

test("k8s events: a scoped modal open survives a still-in-flight boot check (issue #498 review)", async () => {
  let resolveBoot;
  const gate = new Promise((r) => { resolveBoot = r; });
  const env = await bootApp({ k8sEventsResponse: async () => { await gate; return keEnabled(); } });
  await waitFor(() => env.k8sEventsCalls().length >= 1, { what: "boot probe in flight" });
  // The drawer quick-filter scopes to "apps" — not in the dropdown (which is
  // still unpopulated while the boot probe pends) — while that probe is open.
  env.context.openK8sEventsModal({ namespace: "apps", object: "alpha-repo" });
  assert.equal(env.element("#ke-namespace").value, "apps", "scoped selection set synchronously at open");
  // The probe resolves now: k8sEventsBootCheck() completes and re-populates
  // the <select> (replaceChildren), which wipes the injected option. The
  // open's .then must re-apply the scope so the first query stays scoped.
  resolveBoot();
  await waitFor(() => env.k8sEventsCalls().some((c) => c.url.includes("namespace=apps") && c.url.includes("object=alpha-repo")), { what: "scoped query after boot completes" });
  assert.equal(env.element("#ke-namespace").value, "apps", "selection preserved across the boot re-populate");
  env.element("#k8s-events-modal-close").click();
  assert.equal(env.element("#k8s-events-modal").hidden, true, "modal closed");
});

// ---------------------------------------------------------------- issue #563: raw JSON verdict pre-pass

test("fenceRawJson wraps an unfenced multi-line JSON verdict in a pretty fenced json block (issue #563)", () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const fenceRawJson = env.context.fenceRawJson;
  const verdict = [
    "{",
    '  "summary": "two *issues* found",',
    '  "verdict": "changes_requested"',
    "}",
  ].join("\n");
  const compact = '{"summary": "two *issues* found", "verdict": "changes_requested"}';
  const wrapped = fenceRawJson(verdict);
  assert.ok(wrapped.startsWith("```json\n"), "verdict run fenced with a ```json opener");
  assert.ok(wrapped.endsWith("\n```"), "verdict run fenced with a closing ```");
  const body = wrapped.slice("```json\n".length, -"\n```".length);
  assert.deepEqual(JSON.parse(body), JSON.parse(compact), "fenced body parses to the same value");
  assert.equal(body, JSON.stringify(JSON.parse(compact), null, 2), "fenced body is canonically pretty-printed");
  // Compact (single-line) input is one non-blank line: NOT a verdict run.
  assert.equal(fenceRawJson(compact), compact, "single-line {...} is left verbatim");
});

test("fenceRawJson leaves prose and prose-embedded {...} mentions untouched (issue #563)", () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const fenceRawJson = env.context.fenceRawJson;
  const prose = "See the verdict field `{\"verdict\": \"ok\"}` in the config, and review it.";
  assert.equal(fenceRawJson(prose), prose, "inline {...} mention in prose passes through verbatim");
  const multiProse = "The reviewer found *issues*.\nOverall it looks fine to me.";
  assert.equal(fenceRawJson(multiProse), multiProse, "multi-line prose that is not JSON passes through verbatim");
  const broken = '{"summary": "oops",}\n"verdict": "ok",}';
  assert.equal(fenceRawJson(broken), broken, "failing JSON.parse fails open (no rewrite)");
  const blank = "before\n\n{\n  \"a\": 1\n}\n\nafter";
  const blankOut = fenceRawJson(blank);
  assert.ok(blankOut.includes("```\n\nafter") || blankOut.includes("```\nafter"), "blank lines still separate runs");
  assert.ok(blankOut.startsWith("before\n\n"), "text before the run untouched");
  assert.ok(blankOut.endsWith("\n\nafter"), "text after the run untouched");
});

test("fenceRawJson never touches already-fenced blocks (issue #563)", () => {
  const env = makeEnv();
  vm.runInContext(readUI("app.js"), env.context, { filename: "app.js" });
  const fenceRawJson = env.context.fenceRawJson;
  const fenced = ["```json", "{", '  "already": "fenced *as-is*"', "}", "```"].join("\n");
  assert.equal(fenceRawJson(fenced), fenced, "already-fenced json block passes through verbatim");
  const plain = ["Here is the code:", "```", "{", '  "raw": true', "}", "```", "Done."].join("\n");
  assert.equal(fenceRawJson(plain), plain, "unlabeled fenced block passes through verbatim");
  const tilde = ["~~~", "{", '  "a": 1', "}", "~~~"].join("\n");
  assert.equal(fenceRawJson(tilde), tilde, "~~~ fenced block passes through verbatim");
});

test("renderMarkdown paints a raw JSON verdict as a copyable json code block (issue #563)", async () => {
  const env = await bootApp();
  // Stub marked/DOMPurify: renderMarkdown gates on window.marked/window.DOMPurify
  // and calls bare marked.parse; capture what it hands to marked.
  let handedToMarked = null;
  env.context.window.marked = { use() {}, parse: (src) => { handedToMarked = src; return ""; } };
  env.context.window.DOMPurify = { sanitize: (h) => h };
  env.context.marked = env.context.window.marked;
  env.context.DOMPurify = env.context.window.DOMPurify;

  // Minimal stand-in for marked's DOM output: one <pre><code class="language-json">.
  const target = new FakeElement("div");
  const pre = new FakeElement("pre");
  const code = new FakeElement("code");
  code.className = "language-json";
  pre.querySelector = (sel) => (sel === "code" ? code : null);
  // Fake replaceWith: reinsert the wrapper where the <pre> lived (the fake
  // DOM does not parse innerHTML, so pre is not actually a child of target).
  pre.replaceWith = (node) => { target.append(node); };
  target.querySelectorAll = (sel) => (sel === "pre" ? [pre] : []);

  const raw = ['{', '  "summary": "two *issues* found",', '  "verdict": "changes_requested"', "}"].join("\n");
  env.context.renderMarkdown(target, raw);

  assert.ok(handedToMarked.includes("```json\n"), "raw verdict was fenced before marked.parse");
  const body = handedToMarked.slice(handedToMarked.indexOf("```json\n") + "```json\n".length);
  assert.equal(body.slice(0, body.indexOf("\n```")), JSON.stringify(JSON.parse(raw), null, 2),
    "fenced body is the canonical pretty-printed JSON (no markdown-emphasis mangling)");

  // renderMarkdown wrapped the pre in the .code shell with a language label + copy button.
  assert.equal(target.children.length, 1, "the <pre> was replaced by the .code wrapper");
  const wrap = target.children[0];
  assert.ok(wrap.classList.contains("code"), "wrapped in the .code block shell");
  const head = wrap.children[0];
  assert.equal(head.children[0].textContent, "json", "code header shows the json language label");
  const copyBtn = head.children[1];
  code.textContent = JSON.stringify(JSON.parse(raw), null, 2);
  copyBtn.click();
  await drainMicrotasks();
  assert.equal(env.clipboardWrites.length, 1, "copy button wrote to the clipboard");
  assert.equal(env.clipboardWrites[0], JSON.stringify(JSON.parse(raw), null, 2), "copied text is the clean JSON verdict");
  JSON.parse(env.clipboardWrites[0]); // must parse as JSON

  // Prose containing an inline {...} mention reaches marked unchanged.
  const prose = 'Set "verdict": {"ok": true} inline in the config.';
  env.context.renderMarkdown(target, prose);
  assert.equal(handedToMarked, prose, "prose with an inline {...} mention is untouched");
});

// ---------------------------------------------------------------- #settings view (issue #871, Phase 2 PR 2.1)

// Walk a FakeElement subtree (querySelectorAll is [] in the fake DOM) and
// collect nodes matching a predicate.
function settingsWalk(root, fn) {
  for (const c of root.children || []) {
    if (c && typeof c === "object" && c.children) {
      fn(c);
      settingsWalk(c, fn);
    }
  }
}
function settingsByClass(root, cls) {
  const out = [];
  settingsWalk(root, (n) => { if (n.classList.contains(cls)) out.push(n); });
  return out;
}
function settingsTexts(root) {
  const out = [];
  settingsWalk(root, (n) => { if (n._text) out.push(n._text); });
  return out;
}
function settingsButton(root, text) {
  let found = null;
  settingsWalk(root, (n) => { if (!found && n.tagName === "BUTTON" && n._text === text) found = n; });
  return found;
}

test("#settings hash boots the settings view with a whoami card from /api/me", async () => {
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", displayName: "Alice A", role: "admin", slackUserId: "U0ALICE" },
    adminUsersResponse: { success: true, users: [] },
  });
  const view = env.element("#settings-view");
  assert.equal(env.element("#view-bubble-label").textContent, "settings", "settings view is active (bubble label mirrors it)");
  assert.equal(view.hidden, false, "#settings-view is shown");
  assert.equal(env.element("#board").hidden, true, "board pane stays hidden in settings");
  assert.equal(env.element("#view-sessions").classList.contains("active"), false, "sessions pill is not active");
  const texts = settingsTexts(view);
  for (const want of ["alice", "Alice A", "U0ALICE", "admin"]) {
    assert.ok(texts.includes(want), `whoami card shows ${JSON.stringify(want)} (texts=${JSON.stringify(texts)})`);
  }
  // Admin role renders the Users card and reads the admin API.
  assert.ok(settingsTexts(view).includes("Users"), "admin sees the Users card");
  assert.ok(env.calls.some((c) => c.url === "/api/admin/users"), "GET /api/admin/users fired");
});

test("#settings hides the Users card from non-admins and unknown callers", async () => {
  for (const me of [
    { user: "bob", role: "member" },
    { authMode: "none", canWriteGitHub: false },
  ]) {
    const env = await bootApp({ hash: "#settings", meResponse: me });
    const view = env.element("#settings-view");
    assert.ok(!settingsTexts(view).includes("Users"), `no Users card for ${JSON.stringify(me)}`);
    assert.ok(!env.calls.some((c) => c.url === "/api/admin/users"), "no admin API call for non-admin");
    assert.ok(settingsTexts(view).includes("Profile & Display"), "Profile & Display card renders for everyone");
  }
});

test("#settings users card: inline Add, Edit Role, and Remove drive /api/admin/users", async () => {
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "admin" },
    adminUsersResponse: { success: true, users: [
      { id: "u1", github_login: "bob", display_name: "Bob", role: "member", added_at: "2025-01-01T00:00:00Z", last_login_at: null },
    ] },
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsByClass(view, "settings-users-table").length > 0, { what: "users table" });

  const mutations = [];
  let users = [
    { id: "u1", github_login: "bob", display_name: "Bob", role: "member", added_at: "2025-01-01T00:00:00Z" },
  ];
  env.context.fetch = async (url, opts = {}) => {
    const method = opts.method || "GET";
    const body = opts.body ? JSON.parse(opts.body) : null;
    mutations.push({ method, url, body, headers: opts.headers || {} });
    if (url === "/api/me") return { ok: true, json: async () => ({ user: "alice", role: "admin" }) };
    if (url === "/api/admin/users" && method === "GET") return { ok: true, json: async () => ({ success: true, users }) };
    if (url === "/api/admin/users" && method === "POST") {
      users.push({ id: "u2", github_login: body.github_login, display_name: body.display_name, role: body.role });
      return { ok: true, json: async () => ({ success: true }) };
    }
    const m = /^\/api\/admin\/users\/([^/]+)$/.exec(url);
    if (m && method === "PATCH") {
      const u = users.find((x) => x.id === m[1]);
      if (u && body.role) u.role = body.role;
      return { ok: true, json: async () => ({ success: true, user: u }) };
    }
    if (m && method === "DELETE") {
      users = users.filter((x) => x.id !== m[1]);
      return { ok: true, json: async () => ({ success: true }) };
    }
    return { ok: true, json: async () => ({}) };
  };

  // Re-render the card against the mutable store. #settings boot no longer
  // selects a session (issue #877 review), so leave-and-re-enter via
  // #view-sessions is off the table (that click now chains into
  // restoreInitialSession(), which this narrowed fetch cannot serve):
  // re-render in place instead.
  await env.context.renderSettings();
  await waitFor(() => settingsTexts(view).includes("Bob"), { what: "users re-render" });

  // Add: fill the inline form and submit.
  let loginInput = null;
  settingsWalk(view, (n) => { if (n.placeholder === "github login") loginInput = n; });
  assert.ok(loginInput, "add form has a github-login input");
  let nameInput = null;
  settingsWalk(view, (n) => { if (n.placeholder === "display name") nameInput = n; });
  loginInput.value = "erin";
  nameInput.value = "Erin";
  let roleSelect = null;
  settingsWalk(view, (n) => { if (n.tagName === "SELECT" && n.children.some((c) => c._text === "member")) roleSelect = n; });
  assert.ok(roleSelect, "role select renders");
  roleSelect.value = "member";
  const addBtn = settingsButton(view, "Add user");
  assert.ok(addBtn, "Add user button renders");
  addBtn.click();
  await waitFor(() => settingsTexts(view).includes("erin"), { what: "added user row" });
  const add = mutations.find((m) => m.method === "POST");
  assert.deepEqual(add && add.body, { github_login: "erin", display_name: "Erin", role: "member" });

  // Edit role via the row's prompt-driven control.
  env.context.window.prompt = () => "readonly";
  const editBtns = [];
  settingsWalk(view, (n) => { if (n.tagName === "BUTTON" && n._text === "Edit role") editBtns.push(n); });
  assert.equal(editBtns.length, 2, "each user row has an Edit role control");
  editBtns[0].click();
  await waitFor(() => mutations.some((m) => m.method === "PATCH"), { what: "role PATCH" });
  assert.deepEqual(mutations.find((m) => m.method === "PATCH").body, { role: "readonly" });

  // Remove (confirm stub defaults to true).
  const removeBtns = [];
  settingsWalk(view, (n) => { if (n.tagName === "BUTTON" && n._text === "Remove") removeBtns.push(n); });
  removeBtns[0].click();
  await waitFor(() => mutations.some((m) => m.method === "DELETE"), { what: "DELETE" });
  assert.equal(mutations.find((m) => m.method === "DELETE").url, "/api/admin/users/u1");

  // Every mutating call must send the JSON Content-Type the hub's transport
  // gate requires (415 otherwise) — including the bodyless DELETE; GETs stay
  // headerless (regression: bodyless Remove used to go out without headers).
  for (const m of mutations.filter((m) => m.method !== "GET")) {
    assert.equal(m.headers["Content-Type"], "application/json", `${m.method} ${m.url} sends application/json Content-Type`);
  }
  assert.ok(
    mutations.some((m) => m.method === "GET" && !m.headers["Content-Type"]),
    "GETs stay headerless",
  );
});

test("#settings users card: network-level failures fail soft with a status line", async () => {
  const usersSeed = [{ id: "u1", github_login: "bob", display_name: "Bob", role: "member" }];
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "admin" },
    adminUsersResponse: { success: true, users: usersSeed },
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsByClass(view, "settings-users-table").length > 0, { what: "users table" });

  // List fetch rejects at the network layer (hub blip): the status line
  // says "failed to load users" instead of staying silent.
  env.context.fetch = async (url) => {
    if (url === "/api/me") return { ok: true, json: async () => ({ user: "alice", role: "admin" }) };
    throw new Error("network down");
  };
  await env.context.renderSettings();
  await waitFor(() => settingsTexts(view).includes("failed to load users"), { what: "load-failure status line" });

  // GET works again but the mutation rejects: per-action error surfaces
  // inline, still no unhandled rejection.
  env.context.fetch = async (url, opts = {}) => {
    if (url === "/api/me") return { ok: true, json: async () => ({ user: "alice", role: "admin" }) };
    if ((opts.method || "GET") === "GET") return { ok: true, json: async () => ({ success: true, users: usersSeed }) };
    throw new Error("network down");
  };
  await env.context.renderSettings();
  await waitFor(() => settingsByClass(view, "settings-users-table").length > 0, { what: "users table re-render" });
  let removeBtn = null;
  settingsWalk(view, (n) => { if (!removeBtn && n.tagName === "BUTTON" && n._text === "Remove") removeBtn = n; });
  assert.ok(removeBtn, "Remove button renders");
  removeBtn.click();
  await waitFor(() => settingsTexts(view).some((x) => x.includes("hub unreachable")), { what: "action failure status line" });
});

test("#settings users card: overlapping reloads never stack duplicate DOM (regression #877)", async () => {
  const usersSeed = [
    { id: "u1", github_login: "bob", display_name: "Bob", role: "member" },
    { id: "u2", github_login: "carol", display_name: "Carol", role: "member" },
  ];
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "admin" },
    adminUsersResponse: { success: true, users: usersSeed },
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsByClass(view, "settings-users-table").length > 0, { what: "users table" });

  // Two Edit role clicks fire back-to-back; each PATCH resolution kicks off
  // its own reload(), and both reload GETs are parked in flight on separate
  // gates. Releasing them newer-first (reload B renders, then stale reload A
  // resolves) exercises the exact race: without the per-card sequence guard
  // in renderAdminUsersCard, the stale resolution blows away the fresh card
  // body and re-appends its own add form + user table — a stacked duplicate
  // DOM tree when resolutions interleave before an append.
  const deferred = () => { let resolve; const promise = new Promise((r) => { resolve = r; }); return { promise, resolve }; };
  const gateNew = deferred(); // holds the newer reload's GET (kicks off second)
  const gateOld = deferred(); // holds the stale reload's GET (kicks off first)
  let getN = 0;
  env.context.fetch = async (url, opts = {}) => {
    const method = opts.method || "GET";
    if (url === "/api/me") return { ok: true, json: async () => ({ user: "alice", role: "admin" }) };
    if (url === "/api/admin/users" && method === "GET") {
      getN++;
      await (getN === 1 ? gateOld.promise : gateNew.promise);
      return { ok: true, json: async () => ({ success: true, users: usersSeed }) };
    }
    if (/^\/api\/admin\/users\/[^/]+$/.test(url) && method === "PATCH") {
      return { ok: true, json: async () => ({ success: true }) };
    }
    return { ok: true, json: async () => ({}) };
  };
  const prompts = ["readonly", "admin"];
  env.context.window.prompt = () => prompts.shift();

  const editBtns = [];
  settingsWalk(view, (n) => { if (n.tagName === "BUTTON" && n._text === "Edit role") editBtns.push(n); });
  assert.equal(editBtns.length, 2, "both user rows render an Edit role control");
  editBtns[0].click(); // reload A (stale, seq 1)
  editBtns[1].click(); // reload B (fresh, seq 2)

  // Both reloads are in flight; let the fresh one render first and capture
  // the table node it produced.
  await waitFor(() => getN === 2, { what: "both overlapping reload GETs" });
  gateNew.resolve();
  await waitFor(() => settingsByClass(view, "settings-users-table").length >= 1, { what: "fresh users table" });
  const freshTable = settingsByClass(view, "settings-users-table")[0];
  assert.ok(freshTable, "fresh users table renders");

  // Now the stale reload resolves.
  gateOld.resolve();
  await new Promise((r) => setTimeout(r, 25)); // let the stale continuation drain

  // The stale reload must bail on its sequence check: no duplicate tree, no
  // cleared-and-rebuilt DOM — the fresh table node is untouched.
  assert.equal(settingsByClass(view, "settings-users-table").length, 1, "exactly one users table after overlapping reloads");
  assert.equal(settingsByClass(view, "settings-add-form").length, 1, "exactly one add form after overlapping reloads");
  assert.equal(settingsByClass(view, "settings-users-table")[0], freshTable, "stale reload left the fresh DOM untouched");
});

// Cost Estimation Rates card (issue #872, Phase 3): the hub_settings-backed
// rate table. Admins edit + Save/Reset via PUT; everyone reads.
test("#settings cost rates card: admins edit rates and PUT /api/settings/cost-rates", async () => {
  const rates = {
    success: true,
    cost_rates: {
      models: { default: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 } },
      compute: { cpuPerHour: 0.05, gbPerHour: 0.005 },
    },
    defaults: {
      models: { default: { input: 1, output: 2, cacheRead: 0.1, cacheWrite: 1 } },
      compute: { cpuPerHour: 0.1, gbPerHour: 0.01 },
    },
    updated_by: "alice",
    updated_at: "2025-01-01T00:00:00Z",
    is_default: false,
  };
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "admin" },
    adminUsersResponse: { success: true, users: [] },
    costRatesResponse: rates,
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsTexts(view).includes("Cost Estimation Rates"), { what: "cost rates card" });
  assert.ok(env.calls.some((c) => c.url === "/api/settings/cost-rates"), "GET /api/settings/cost-rates fired");
  assert.ok(settingsTexts(view).includes("last updated by alice"), "provenance line renders");

  // Admins get numeric inputs: 4 token-rate fields + 3 compute fields.
  const inputs = settingsByClass(view, "settings-cost-num");
  assert.equal(inputs.length, 7, "4 token-rate fields + 3 compute fields for the one model");

  // Column alignment (issue #940): every model-rates row aligns with the
  // header, including the reserved "default" row which stays locked against
  // Remove — the admin branch still emits the trailing empty cell.
  const adminTables = settingsByClass(view, "settings-users-table");
  const adminModelTable = adminTables.find((t) => settingsTexts(t).includes("Input $/1M"));
  assert.ok(adminModelTable, "model-rates table renders for admins");
  const adminRows = adminModelTable.children.filter((c) => c.tagName === "TR");
  assert.ok(adminRows.length >= 2, "model-rates table has a header + at least one row");
  assert.equal(adminRows[0].children.length, 6, "model-rates header carries the trailing action <th>");
  for (const row of adminRows.slice(1)) {
    assert.equal(row.children.length, 6, "admin row column count aligns with the header");
    if (settingsTexts(row).includes("default")) {
      assert.ok(
        !settingsButton(row, "Remove"),
        "reserved default model row stays locked against Remove"
      );
    }
  }

  // Edit the output rate, then Save PUTs { models, compute }.
  inputs[1].value = "20"; // fields order: input, output, cacheRead, cacheWrite
  inputs[1].oninput();
  const save = settingsButton(view, "Save rates");
  assert.ok(save, "admin gets a Save button");
  const puts = [];
  env.context.fetch = async (url, opts = {}) => {
    if (url === "/api/settings/cost-rates" && (opts.method || "GET") === "PUT") {
      puts.push(JSON.parse(opts.body));
      return { ok: true, json: async () => ({ success: true }) };
    }
    return { ok: true, json: async () => ({}) };
  };
  save.click();
  await waitFor(() => puts.length === 1, { what: "PUT cost rates" });
  assert.equal(puts[0].models.default.output, 20, "edited output rate rides along");
  assert.equal(puts[0].compute.cpuPerHour, 0.05, "untouched compute rate preserved");
  assert.equal(puts[0].compute.gbPerHour, 0.005);
  assert.equal(puts[0].compute.ephemeralGbPerHour, 0, "missing ephemeral rate defaults to 0");
  assert.ok(!("defaultPodRequests" in puts[0].compute), "empty pod-request map is omitted from the PUT body (issue #940)");

  // Reset re-submits the server-provided defaults.
  const reset = settingsButton(view, "Reset to defaults");
  assert.ok(reset, "admin gets a Reset button");
  reset.click();
  await waitFor(() => puts.length === 2, { what: "reset PUT" });
  assert.equal(puts[1].models.default.output, 2, "reset restores default output rate");
  assert.equal(puts[1].compute.cpuPerHour, 0.1, "reset restores default compute rate");
  assert.equal(puts[1].compute.ephemeralGbPerHour, 0, "reset restores the default ephemeral rate");
});

test("#settings cost rates card: edits the ephemeral rate and per-kind pod-request rows (issue #914)", async () => {
  const rates = {
    success: true,
    cost_rates: {
      models: { default: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 } },
      compute: {
        cpuPerHour: 0.05, gbPerHour: 0.005, ephemeralGbPerHour: 0.02,
        defaultPodRequests: {
          default: { cpu_millis: 1000, mem_bytes: 2147483648, ephemeral_bytes: 4294967296 },
        },
      },
    },
    defaults: { models: {}, compute: { cpuPerHour: 0.1, gbPerHour: 0.01 } },
    updated_by: "alice",
    is_default: false,
  };
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "admin" },
    adminUsersResponse: { success: true, users: [] },
    costRatesResponse: rates,
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsTexts(view).includes("Cost Estimation Rates"), { what: "cost rates card" });
  // The pod-request fallback table renders one row per kind (the reserved
  // "default" row here), editable in CPU cores / Mem GiB / Ephem GiB. It is
  // located by its own column header (the Users card also carries a
  // settings-users-table).
  const tables = settingsByClass(view, "settings-users-table");
  const podTable = tables.find((t) => settingsTexts(t).includes("CPU cores"));
  assert.ok(podTable, `pod-request fallback table renders, tables=${tables.length}`);
  assert.ok(settingsTexts(podTable).includes("default"), "the reserved default row renders");
  const podInputs = settingsByClass(podTable, "settings-cost-num");
  assert.equal(podInputs.length, 3, "3 request fields (cores, mem GiB, ephem GiB) for the one kind row");
  assert.equal(podInputs[0].value, "1", "cpu_millis 1000 renders as 1 core");
  assert.equal(podInputs[1].value, "2", "mem_bytes 2Gi renders as 2 GiB");

  // Bump the ephemeral rate + the kind row's CPU, then Save PUTs the
  // reservation fields nested under compute.defaultPodRequests.
  const ephemeral = settingsByClass(view, "settings-cost-num")[6];
  assert.equal(ephemeral.value, "0.02", "stored ephemeral rate renders");
  ephemeral.value = "0.04";
  ephemeral.oninput();
  podInputs[0].value = "2";
  podInputs[0].oninput();
  const puts = [];
  env.context.fetch = async (url, opts = {}) => {
    if (url === "/api/settings/cost-rates" && (opts.method || "GET") === "PUT") {
      puts.push(JSON.parse(opts.body));
      return { ok: true, json: async () => ({ success: true }) };
    }
    return { ok: true, json: async () => ({}) };
  };
  settingsButton(view, "Save rates").click();
  await waitFor(() => puts.length === 1, { what: "PUT cost rates" });
  assert.equal(puts[0].compute.ephemeralGbPerHour, 0.04, "edited ephemeral rate rides along");
  assert.equal(puts[0].compute.defaultPodRequests.default.cpu_millis, 2000, "edited kind row serializes as cpu_millis");
  assert.equal(puts[0].compute.defaultPodRequests.default.mem_bytes, 2147483648, "untouched fields preserved");
});

test("#settings cost rates card: per-row Remove drops one pod-request row, others + scalar rates intact (issue #924)", async () => {
  const rates = {
    success: true,
    cost_rates: {
      models: { default: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 } },
      compute: {
        cpuPerHour: 0.05, gbPerHour: 0.005, ephemeralGbPerHour: 0.02,
        defaultPodRequests: {
          default: { cpu_millis: 1000, mem_bytes: 2147483648, ephemeral_bytes: 4294967296 },
          "write-branch": { cpu_millis: 500, mem_bytes: 1073741824, ephemeral_bytes: 0 },
        },
      },
    },
    defaults: { models: {}, compute: { cpuPerHour: 0.1, gbPerHour: 0.01 } },
    updated_by: "alice",
    is_default: false,
  };
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "admin" },
    adminUsersResponse: { success: true, users: [] },
    costRatesResponse: rates,
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsTexts(view).includes("Cost Estimation Rates"), { what: "cost rates card" });
  const tables = settingsByClass(view, "settings-users-table");
  const podTable = tables.find((t) => settingsTexts(t).includes("CPU cores"));
  assert.ok(podTable, "pod-request fallback table renders");
  // Rows render reserved-first: ["default", "write-branch"] alphabetical.
  const removeBtns = [];
  settingsWalk(podTable, (n) => { if (n.tagName === "BUTTON" && n._text === "Remove") removeBtns.push(n); });
  assert.equal(removeBtns.length, 2, "every pod-request row gets a per-row Remove");

  const puts = [];
  env.context.fetch = async (url, opts = {}) => {
    if (url === "/api/settings/cost-rates" && (opts.method || "GET") === "PUT") {
      puts.push(JSON.parse(opts.body));
      return { ok: true, json: async () => ({ success: true }) };
    }
    return { ok: true, json: async () => ({}) };
  };
  // Remove the "write-branch" row; the re-render must keep the default row.
  removeBtns[1].click();
  await waitFor(() => !settingsTexts(view).includes("write-branch"), { what: "removed row disappears" });
  const save = settingsButton(view, "Save rates");
  assert.ok(save, "Save button still renders after the row removal");
  save.click();
  await waitFor(() => puts.length === 1, { what: "PUT cost rates" });
  assert.deepEqual(Object.keys(puts[0].compute.defaultPodRequests), ["default"], "PUT body omits the removed kind");
  assert.equal(puts[0].compute.defaultPodRequests.default.cpu_millis, 1000, "other rows untouched");
  assert.equal(puts[0].compute.defaultPodRequests.default.mem_bytes, 2147483648);
  assert.equal(puts[0].compute.cpuPerHour, 0.05, "scalar compute rates untouched");
  assert.equal(puts[0].compute.gbPerHour, 0.005);
  assert.equal(puts[0].compute.ephemeralGbPerHour, 0.02);
  assert.equal(puts[0].models.default.output, 15, "model rate rows untouched");
});

test("#settings cost rates card: per-row Remove drops one model row; reserved default stays locked (issue #924)", async () => {
  const rates = {
    success: true,
    cost_rates: {
      models: {
        default: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 },
        "claude-x": { input: 1, output: 5, cacheRead: 0.1, cacheWrite: 1.25 },
      },
      compute: { cpuPerHour: 0.05, gbPerHour: 0.005 },
    },
    defaults: { models: {}, compute: {} },
    updated_by: "alice",
    is_default: false,
  };
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "admin" },
    adminUsersResponse: { success: true, users: [] },
    costRatesResponse: rates,
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsTexts(view).includes("Cost Estimation Rates"), { what: "cost rates card" });
  const tables = settingsByClass(view, "settings-users-table");
  const modelTable = tables.find((t) => settingsTexts(t).includes("Input $/1M"));
  assert.ok(modelTable, "model rate table renders");
  // The reserved "default" row is locked (no Remove); only "claude-x" is
  // removable — keeps CostRates.Normalize's default-key guarantee intact.
  const removeBtns = [];
  settingsWalk(modelTable, (n) => { if (n.tagName === "BUTTON" && n._text === "Remove") removeBtns.push(n); });
  assert.equal(removeBtns.length, 1, "only the non-reserved model row is removable");

  const puts = [];
  env.context.fetch = async (url, opts = {}) => {
    if (url === "/api/settings/cost-rates" && (opts.method || "GET") === "PUT") {
      puts.push(JSON.parse(opts.body));
      return { ok: true, json: async () => ({ success: true }) };
    }
    return { ok: true, json: async () => ({}) };
  };
  removeBtns[0].click();
  await waitFor(() => !settingsTexts(view).includes("claude-x"), { what: "removed model row disappears" });
  assert.ok(settingsTexts(view).includes("default"), "reserved default row stays");
  settingsButton(view, "Save rates").click();
  await waitFor(() => puts.length === 1, { what: "PUT cost rates" });
  assert.deepEqual(Object.keys(puts[0].models), ["default"], "PUT body omits the removed model key");
  assert.equal(puts[0].models.default.output, 15, "reserved default rates intact");
  assert.equal(puts[0].compute.cpuPerHour, 0.05, "compute rates untouched");
});

test("#settings cost rates card: fractional CPU cores serialize to integer millicores (issue #922 review)", async () => {
  const rates = {
    success: true,
    cost_rates: {
      models: { default: { input: 3, output: 15 } },
      compute: {
        cpuPerHour: 0.05, gbPerHour: 0.005,
        defaultPodRequests: {
          default: { cpu_millis: 2010, mem_bytes: 2147483648, ephemeral_bytes: 4294967296 },
        },
      },
    },
    defaults: { models: {}, compute: {} },
    updated_by: "alice",
    is_default: false,
  };
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "admin" },
    adminUsersResponse: { success: true, users: [] },
    costRatesResponse: rates,
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsTexts(view).includes("Cost Estimation Rates"), { what: "cost rates card" });
  const tables = settingsByClass(view, "settings-users-table");
  const podTable = tables.find((t) => settingsTexts(t).includes("CPU cores"));
  assert.ok(podTable, "pod-request fallback table renders");
  const podInputs = settingsByClass(podTable, "settings-cost-num");
  assert.equal(podInputs[0].value, "2.01", "cpu_millis 2010 renders as 2.01 cores");
  // Fractional-core inputs (e.g. 2.01) must round to the nearest integer
  // millicore before PUT; a fractional cpu_millis literal is rejected by the
  // hub's int64 decoder with a misleading 400 "invalid JSON body".
  podInputs[0].value = "2.01";
  podInputs[0].oninput();
  const puts = [];
  env.context.fetch = async (url, opts = {}) => {
    if (url === "/api/settings/cost-rates" && (opts.method || "GET") === "PUT") {
      puts.push(opts.body);
      return { ok: true, json: async () => ({ success: true }) };
    }
    return { ok: true, json: async () => ({}) };
  };
  settingsButton(view, "Save rates").click();
  await waitFor(() => puts.length === 1, { what: "PUT cost rates" });
  assert.ok(!/cpu_millis":\d+\.\d/.test(puts[0]), "cpu_millis serializes without a fractional literal");
  const body = JSON.parse(puts[0]);
  assert.equal(body.compute.defaultPodRequests.default.cpu_millis, 2010, "2.01 cores rounds to 2010 millicores");
  assert.ok(Number.isInteger(body.compute.defaultPodRequests.default.cpu_millis), "cpu_millis is an integer");
});

test("#settings cost rates card: fractional GiB inputs serialize to integer bytes (issue #922 review)", async () => {
  const rates = {
    success: true,
    cost_rates: {
      models: { default: { input: 3, output: 15 } },
      compute: {
        cpuPerHour: 0.05, gbPerHour: 0.005,
        defaultPodRequests: {
          default: { cpu_millis: 1000, mem_bytes: 2147483648, ephemeral_bytes: 4294967296 },
        },
      },
    },
    defaults: { models: {}, compute: {} },
    updated_by: "alice",
    is_default: false,
  };
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "admin" },
    adminUsersResponse: { success: true, users: [] },
    costRatesResponse: rates,
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsTexts(view).includes("Cost Estimation Rates"), { what: "cost rates card" });
  const tables = settingsByClass(view, "settings-users-table");
  const podTable = tables.find((t) => settingsTexts(t).includes("Mem GiB"));
  assert.ok(podTable, "pod-request fallback table renders");
  const podInputs = settingsByClass(podTable, "settings-cost-num");
  // Non-power-of-two GiB inputs (e.g. 2.1) must round to the nearest integer
  // byte before PUT; a fractional mem_bytes/ephemeral_bytes literal is
  // rejected by the hub's int64 decoder with a misleading 400.
  podInputs[1].value = "2.1";
  podInputs[1].oninput();
  podInputs[2].value = "0.1";
  podInputs[2].oninput();
  const puts = [];
  env.context.fetch = async (url, opts = {}) => {
    if (url === "/api/settings/cost-rates" && (opts.method || "GET") === "PUT") {
      puts.push(opts.body);
      return { ok: true, json: async () => ({ success: true }) };
    }
    return { ok: true, json: async () => ({}) };
  };
  settingsButton(view, "Save rates").click();
  await waitFor(() => puts.length === 1, { what: "PUT cost rates" });
  assert.ok(!/"mem_bytes":\d+\.\d/.test(puts[0]), "mem_bytes serializes without a fractional literal");
  assert.ok(!/"ephemeral_bytes":\d+\.\d/.test(puts[0]), "ephemeral_bytes serializes without a fractional literal");
  const body = JSON.parse(puts[0]);
  assert.equal(body.compute.defaultPodRequests.default.mem_bytes, Math.round(2.1 * 1073741824), "2.1 GiB rounds to nearest byte");
  assert.ok(Number.isInteger(body.compute.defaultPodRequests.default.mem_bytes), "mem_bytes is an integer");
  assert.equal(body.compute.defaultPodRequests.default.ephemeral_bytes, Math.round(0.1 * 1073741824), "0.1 GiB rounds to nearest byte");
  assert.ok(Number.isInteger(body.compute.defaultPodRequests.default.ephemeral_bytes), "ephemeral_bytes is an integer");
});

test("#settings cost rates card: read-only for non-admins", async () => {
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "bob", role: "member" },
    costRatesResponse: {
      success: true,
      cost_rates: {
        models: { default: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 } },
        compute: {
          cpuPerHour: 0.05, gbPerHour: 0.005,
          defaultPodRequests: { default: { cpu_millis: 1000, mem_bytes: 2147483648, ephemeral_bytes: 4294967296 } },
        },
      },
    },
  });
  const view = env.element("#settings-view");
  await waitFor(() => settingsTexts(view).includes("Cost Estimation Rates"), { what: "cost rates card" });
  assert.ok(env.calls.some((c) => c.url === "/api/settings/cost-rates"), "GET fires for every authenticated user");
  assert.equal(settingsByClass(view, "settings-cost-num").length, 0, "no editable inputs for non-admins");
  assert.ok(!settingsButton(view, "Save rates"), "no Save button for non-admins");
  assert.ok(!settingsButton(view, "Reset to defaults"), "no Reset button for non-admins");
  // The rates still render as plain cells (table text nodes carry the values).
  assert.ok(settingsTexts(view).includes("15"), "output rate renders read-only");
  // Column alignment (issue #940): the header carries a trailing action <th>
  // for every row; non-admin rows must emit the matching trailing cell or
  // the read-only tables misalign by one column.
  const tables = settingsByClass(view, "settings-users-table");
  const modelTable = tables.find((t) => settingsTexts(t).includes("Input $/1M"));
  const podTable = tables.find((t) => settingsTexts(t).includes("CPU cores"));
  for (const [name, table] of [["model-rates", modelTable], ["pod-requests", podTable]]) {
    assert.ok(table, `${name} table renders read-only`);
    const rows = table.children.filter((c) => c.tagName === "TR");
    assert.ok(rows.length >= 2, `${name} table has a header + at least one row`);
    const headCells = rows[0].children.length;
    for (const row of rows.slice(1)) {
      assert.equal(row.children.length, headCells, `${name} row column count aligns with the header`);
    }
  }
});

test("#settings display prefs persist to localStorage (theme + transcript defaults)", async () => {
  const env = await bootApp({ hash: "#settings", meResponse: { user: "alice", role: "member" } });
  const view = env.element("#settings-view");
  await waitFor(() => settingsByClass(view, "settings-prefs").length > 0, { what: "prefs block" });

  // Theme select: pinning light stores the choice and sets data-theme.
  let themeSel = null;
  settingsWalk(view, (n) => { if (n.tagName === "SELECT" && themeSel == null) themeSel = n; });
  assert.ok(themeSel, "theme select renders");
  themeSel.value = "light";
  themeSel.onchange({ target: themeSel });
  assert.equal(env.storage.get("piworkbench.theme"), '"light"', "theme choice persisted");
  assert.equal(env.document.documentElement.getAttribute("data-theme"), "light", "data-theme pinned");
  // Back to auto: the stored choice and the attribute are both removed.
  themeSel.value = "auto";
  themeSel.onchange({ target: themeSel });
  assert.equal(env.storage.get("piworkbench.theme"), undefined, "auto clears the stored theme");
  assert.equal(env.document.documentElement.getAttribute("data-theme"), null, "auto unpins data-theme");

  // Transcript defaults: checkboxes mirror the footer store keys.
  const boxes = [];
  settingsWalk(view, (n) => { if (n.type === "checkbox") boxes.push(n); });
  assert.equal(boxes.length, 2, "show-thinking + expand-tools checkboxes render");
  boxes[0].checked = true;
  boxes[0].onchange({ target: boxes[0] });
  assert.equal(env.storage.get("piworkbench.show-thinking"), "true", "show-thinking persisted");
  assert.ok(env.document.body.classList.contains("show-thinking"), "body class follows the toggle");
  // The footer labels must stay in sync with the checkbox (the earlier
  // settings boot tests leave show-thinking flipped: undo it here so the
  // assertion below starts from a known body state).
  boxes[0].checked = false;
  boxes[0].onchange({ target: boxes[0] });
  assert.equal(env.element("#f-view-thinking").textContent, "thinking: hidden", "footer label follows the checkbox");
});

test("#settings boot with sessions present never restores a session (issue #877 review)", async () => {
  // The harness /api/sessions list carries one session by default, so this
  // exercises the with-sessions boot path that previously fell through to
  // restoreInitialSession() and rewrote the hash to "s/<id>".
  const env = await bootApp({
    hash: "#settings",
    meResponse: { user: "alice", role: "member" },
  });
  assert.equal(env.location.hash, "#settings", "booting on #settings keeps the #settings hash");
  // The readOnly applyView branch blanks the topbar title; selecting a
  // session would repaint it with the session name.
  assert.equal(env.element("#tb-title").textContent, "", "no session is selected on #settings boot");
  assert.ok(!env.calls.some((c) => c.url.includes("/transcript")), "no transcript fetch: selectSession never ran");

  // A real-browser hashchange must not eject from #settings (the bounce the
  // session-resume fall-through used to trigger via location.hash writes).
  env.fireHashChange();
  await drainMicrotasks();
  assert.equal(env.location.hash, "#settings", "hashchange keeps the #settings hash");
  assert.equal(env.element("#view-bubble-label").textContent, "settings", "settings view is still active");
  assert.equal(env.element("#settings-view").hidden, false, "#settings-view is still shown");

  // Switching to Settings while H.currentId is still null (here via metrics,
  // which also skips session restore) must land in #settings without the
  // !H.currentId restore fall-through reselecting a session.
  env.element("#view-metrics").click();
  await drainMicrotasks();
  env.element("#tb-menu-btn").click();
  env.element("#tb-settings").click();
  await drainMicrotasks();
  assert.equal(env.element("#tb-menu").hidden, true, "the settings menu item closes the dropdown");
  assert.equal(env.location.hash, "settings", "clicking Settings with no session selected keeps #settings");
  assert.equal(env.element("#tb-title").textContent, "", "Settings entry selects no session");
  assert.equal(env.element("#view-bubble-label").textContent, "settings", "settings view is active after the click");
});

// ── Issue #915: live SSE transcript streaming glitches (duplicated turns, orphaned blocks) ──

function countOccurrences(haystack, needle) {
  let n = 0, i = 0;
  while ((i = haystack.indexOf(needle, i)) !== -1) { n++; i += needle.length; }
  return n;
}

const liveSessionEs = (env) => env.eventSources.filter((e) => e.url.startsWith("/s/") && e.url.endsWith("/api/events"));

test("#915: repeated text_start/thinking_start on one contentIndex render exactly one cell (no orphan)", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "message_start", message: { role: "assistant" } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "thinking_start", contentIndex: 0 } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "thinking_delta", contentIndex: 0, delta: "plan" } });
  // Repeated thinking_start on the same index: reuse the live block, never
  // append a second node the blocks map would abandon.
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "thinking_start", contentIndex: 0 } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_start", contentIndex: 1 } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 1, delta: "hel" } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_start", contentIndex: 1 } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 1, delta: "hello" } });
  await new Promise((r) => setTimeout(r, 20)); // let the markDirty flush paint
  assert.equal(uniqueCells(env, "thinking").length, 1, "repeated thinking_start reuses the live thinking cell");
  assert.equal(uniqueCells(env, "md").length, 1, "repeated text_start reuses the live text cell");
  assert.equal(uniqueCells(env, "md").filter((c) => textTree(c).includes("hello")).length, 1, "the reset text cell streams the new text");
  // Finalize with the same content shape: still exactly one cell per block.
  env.fireSessionEvent({ type: "message_end", message: { role: "assistant", content: [{ type: "thinking", thinking: "plan" }, { type: "text", text: "hello" }] } });
  assert.equal(uniqueCells(env, "thinking").length, 1, "one thinking cell after finalization");
  assert.equal(uniqueCells(env, "md").length, 1, "one text cell after finalization");
  assert.ok(!textTree(env.element("#transcript")).includes("thinking…"), "no orphaned live thinking label survives");
});

test("#915: finalizeAssistant prunes live blocks the final content no longer includes", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "message_start", message: { role: "assistant" } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_start", contentIndex: 0 } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "answer" } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "thinking_start", contentIndex: 1 } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "thinking_delta", contentIndex: 1, delta: "scratch notes" } });
  // Final content drops the thinking block entirely (different shape): the
  // unmatched keep entry must be pruned from the DOM, not left orphaned.
  env.fireSessionEvent({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "answer" }] } });
  assert.equal(uniqueCells(env, "thinking").length, 0, "the unmatched thinking block is pruned from the DOM");
  const tree = textTree(env.element("#transcript"));
  assert.ok(!tree.includes("scratch notes"), "no orphaned thought text survives finalization");
  assert.ok(tree.includes("answer"), "the text block survives");
});

test("#915: finalizeAssistant keeps a tool view re-used at a shifted content index", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "message_start", message: { role: "assistant" } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "thinking_start", contentIndex: 0 } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "thinking_delta", contentIndex: 0, delta: "plan" } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "toolcall_start", contentIndex: 1, block: { id: "call_shift", name: "bash", arguments: { command: "ls" } } } });
  env.fireSessionEvent({ type: "tool_execution_end", toolCallId: "call_shift", result: "file.txt\n" });
  // Final content drops the leading thinking block, so the toolCall shifts
  // from contentIndex 1 down to 0. Tool identity is by id (same view), but
  // the index-keyed keep entry (1 → view) is never deleted: the prune must
  // still spare the view because the rebuilt v.blocks references it.
  env.fireSessionEvent({ type: "message_end", message: { role: "assistant", content: [{ type: "toolCall", id: "call_shift", name: "bash" }] } });
  assert.equal(uniqueCells(env, "tool").length, 1, "the re-used tool view survives finalization at its new index");
  assert.equal(findChildrenByClass(env.element("#transcript"), "assistant").length, 1, "the assistant entry survives once its last block child is spared");
  assert.ok(textTree(env.element("#transcript")).includes("file.txt"), "tool output stays visible after finalization");
});

test("#915: overlapping resyncActive calls replay exactly once and keep buffered events", async () => {
  const env = await bootApp({
    transcriptResponses: [{ messages: [userMsg("turn one"), { role: "assistant", content: [{ type: "text", text: "reply one" }] }] }],
  });
  env.holdResyncMessages();
  const es = env.eventSources[env.eventSources.length - 1];
  es.onopen(); // generation 1 — snapshot fetch held in flight
  es.onopen(); // generation 2 — supersedes generation 1, inherits its buffer
  // Buffered while both generations are in flight: lands in generation 2's
  // buffer and must survive (the superseded generation must not drop it).
  env.fireSessionEvent({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "buffered turn" }] } });
  env.releaseResyncMessages();
  await waitFor(() => textTree(env.element("#transcript")).includes("buffered turn"), { what: "buffered event applied after the losing generation bails" });
  // FakeElement.append() uses real-DOM move semantics (a re-appended node is
  // spliced out of its old parent), so count unique md cells per text to
  // detect duplicated *rendered cells* rather than raw textTree occurrences.
  const mdCells = uniqueCells(env, "md");
  assert.equal(mdCells.filter((c) => textTree(c).includes("reply one")).length, 1, "the assistant turn replays exactly once");
  assert.equal(mdCells.filter((c) => textTree(c).includes("buffered turn")).length, 1, "the buffered event applied exactly once");
  assert.equal(countOccurrences(textTree(env.element("#transcript")), "turn one"), 1, "the snapshot replays exactly once");
});

test("#915: mid-stream resync renders the finalized turn exactly once (no duplicated assistant turn)", async () => {
  const full = "Hello there — this message streamed to completion.";
  const env = await bootApp({
    // The snapshot captures the in-flight assistant message with PARTIAL text.
    transcriptResponses: [{ messages: [userMsg("kick off"), { role: "assistant", content: [{ type: "text", text: "Hello there" }] }] }],
  });
  const es = env.eventSources[env.eventSources.length - 1];
  es.onopen(); // resyncActive snapshots the partial text; deltas/end buffer
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: " — this message streamed to completion." } });
  env.fireSessionEvent({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: full }] } });
  await new Promise((r) => setTimeout(r, 60));
  // FakeElement.append() uses real-DOM move semantics (a re-appended node is
  // spliced out of its old parent), so count unique md cells instead of raw
  // textTree occurrences to detect duplicated *rendered cells*: the
  // finalized turn must be a single cell carrying the FULL text (the partial
  // snapshot copy upgraded in place, not duplicated alongside it).
  const mdCells = uniqueCells(env, "md").filter((c) => textTree(c).trim() !== "");
  assert.equal(mdCells.length, 1, "exactly one non-empty text cell after the mid-stream resync");
  assert.equal(textTree(mdCells[0]).trim(), full, "the cell carries the finalized full text");
  assert.ok(textTree(env.element("#transcript")).includes("kick off"), "the snapshot user turn still renders");
});

test("#915: message_start with an unfinalized in-flight entry does not orphan it", async () => {
  const env = await bootApp();
  env.fireSessionEvent({ type: "message_start", message: { role: "assistant" } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_start", contentIndex: 0 } });
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "orphan partial" } });
  // A second message_start arrives without the first message_end (e.g. a
  // reconnect that missed it): the in-flight entry must not stay orphaned.
  env.fireSessionEvent({ type: "message_start", message: { role: "assistant" } });
  const tree = textTree(env.element("#transcript"));
  assert.ok(!tree.includes("orphan partial"), "the superseded in-flight entry is discarded");
  assert.equal(findChildrenByClass(env.element("#transcript"), "assistant").length, 1, "exactly one assistant entry remains");
});

test("#915: post-replay deltas for the snapshot's in-flight turn upgrade it instead of duplicating", async () => {
  const full = "Hello there — streamed across the reconnect.";
  const env = await bootApp({
    // The snapshot captures the in-flight assistant message with PARTIAL text
    // and NO buffered message_end follows: the generation keeps streaming
    // after the replay completes.
    transcriptResponses: [{ messages: [userMsg("kick off"), { role: "assistant", content: [{ type: "text", text: "Hello there" }] }] }],
  });
  const es = env.eventSources[env.eventSources.length - 1];
  es.onopen();
  // Wait until the replay is fully applied (snapshot rendered, stash taken):
  // by the time the partial text is in the DOM the buffered replay and the
  // trailing-view stash have both completed synchronously.
  await waitFor(() => textTree(env.element("#transcript")).includes("Hello there"), { what: "resync replays the partial snapshot" });
  // Post-replay live delta (resyncing === null, `known` gone): must stream
  // into the snapshot's entry, not open a fresh one beside it.
  env.fireSessionEvent({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: " — streamed across the reconnect." } });
  env.fireSessionEvent({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: full }] } });
  const mdCells = uniqueCells(env, "md").filter((c) => textTree(c).trim() !== "");
  assert.equal(mdCells.length, 1, "exactly one non-empty text cell — no duplicated turn after the replay window");
  assert.equal(textTree(mdCells[0]).trim(), full, "the snapshot's entry carries the finalized full text");
});

test("#915: takeView upgrade re-attaches a snapshot entry finalizeAssistant had detached", async () => {
  const env = await bootApp({
    // The snapshot catches the in-flight message between message_start and
    // its first block: empty content, so finalizeAssistant detaches the
    // entry (childElementCount <= 1) while known.views still records it.
    transcriptResponses: [{ messages: [userMsg("kick off"), { role: "assistant", content: [] }] }],
  });
  const es = env.eventSources[env.eventSources.length - 1];
  es.onopen();
  // Buffered during the replay: the finalized turn must upgrade the
  // snapshot's (detached) entry AND re-attach it — not render into a
  // detached tree where the turn would drop from view.
  env.fireSessionEvent({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "recovered full text" }] } });
  await new Promise((r) => setTimeout(r, 60));
  const tree = textTree(env.element("#transcript"));
  assert.ok(tree.includes("recovered full text"), "the upgraded turn is visible in the transcript");
  const mdCells = uniqueCells(env, "md").filter((c) => textTree(c).trim() !== "");
  assert.equal(mdCells.length, 1, "exactly one non-empty text cell — the upgrade did not duplicate");
});

test("#915: selectSession racing the starting→live flip keeps at most one session EventSource", async () => {
  const env = await bootApp(startingOpts());
  const openEs = () => liveSessionEs(env).filter((e) => e.readyState !== 2);
  assert.equal(liveSessionEs(env).length, 0, "no session EventSource while starting");
  // Hold a re-selection fetch in flight, then deliver the starting→live flip:
  // the hub path attaches the session stream while selectSession still waits.
  // Detach H.currentMeta from the shared meta object first so the mutation
  // below (which the held fetch will serve) cannot flip wasStarting.
  env.holdSessionFetch("sess_1");
  void env.context.selectSession("sess_1", true);
  vm.runInContext("H.currentMeta = { ...H.currentMeta }", env.context);
  Object.assign(env.meta, { status: "active", running: true });
  env.fireHubEvent({ type: "session_updated", session: { ...env.meta, status: "active", running: true, updated_at: "2025-01-01T00:00:05Z" } });
  await waitFor(() => liveSessionEs(env).length === 1, { what: "session EventSource from the hub flip" });
  env.releaseSessionFetch("sess_1");
  await waitFor(() => liveSessionEs(env).length === 2, { what: "the racing second connect to run" });
  assert.equal(openEs().length, 1, "connectActiveSession closed the superseded connection");
});
