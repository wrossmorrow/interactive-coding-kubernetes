// session-ui — decoupled multi-session SPA talking to session-hub (/api/sessions/*)
// and live pi-sessiond instances proxied through /s/<id>/api/*.
"use strict";

const $ = (sel) => document.querySelector(sel);
const el = (tag, cls, text) => {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text != null) e.textContent = text;
  return e;
};
const store = {
  get(k, d) { try { const v = localStorage.getItem("piworkbench." + k); return v == null ? d : JSON.parse(v); } catch { return d; } },
  set(k, v) { try { localStorage.setItem("piworkbench." + k, JSON.stringify(v)); } catch {} },
};
const fmtNum = (n) => n == null ? "?" : n < 1000 ? String(n) : n < 1e6 ? (n / 1000).toFixed(n < 1e4 ? 1 : 0) + "k" : (n / 1e6).toFixed(1) + "M";
const fmtDur = (ms) => ms < 1000 ? ms + "ms" : ms < 60000 ? (ms / 1000).toFixed(1) + "s" : Math.floor(ms / 60000) + "m" + String(Math.round(ms / 1000) % 60).padStart(2, "0") + "s";
const oneLine = (s, n = 200) => { s = String(s ?? "").replace(/\s+/g, " ").trim(); return s.length > n ? s.slice(0, n - 1) + "…" : s; };
const textOf = (content) => typeof content === "string" ? content
  : Array.isArray(content) ? content.filter((c) => c && c.type === "text").map((c) => c.text).join("") : "";
const resultText = (r) => !r ? "" : typeof r === "string" ? r : Array.isArray(r) ? textOf(r) : textOf(r.content);
const lineCount = (s) => !s ? 0 : s.replace(/\n$/, "").split("\n").length;
const home = (p) => p ? p.replace(/^\/home\/[^/]+/, "~") : p;

// ---------------------------------------------------------------- modal exclusivity

// MODAL_PANEL_IDS names every panel that shares #modal-backdrop. All openers
// must go through showOnlyModal so exactly one panel is visible at a time: the
// backdrop is a flex row, so two unhidden panels render side-by-side (issue #317).
const MODAL_PANEL_IDS = ["fork-modal", "new-modal", "issue-modal", "cut-release-modal", "policy-modal", "release-modal"];

// modalOpenSeq is a monotonic generation counter bumped at the entry of every
// modal-opening path (mirroring cutReleaseSeq). Async openers capture it before
// their first await and abort the show step when it has moved on, so a late-
// resolving fetch can never paint a superseded modal over a newer one: last
// click wins.
let modalOpenSeq = 0;

// showOnlyModal hides every modal panel, reveals the shared backdrop, then
// reveals only the target panel.
function showOnlyModal(id) {
  for (const pid of MODAL_PANEL_IDS) {
    const p = $(`#${pid}`);
    if (p) p.hidden = true;
  }
  $("#modal-backdrop").hidden = false;
  const target = $(`#${id}`);
  if (target) target.hidden = false;
}

// dismissModal closes the shared backdrop and every modal panel and bumps
// modalOpenSeq, so an async opener whose fetch is still in flight aborts
// instead of repainting a modal the user just dismissed (#317).
function dismissModal() {
  $("#modal-backdrop").hidden = true;
  for (const pid of MODAL_PANEL_IDS) {
    const p = $(`#${pid}`);
    if (p) p.hidden = true;
  }
  modalOpenSeq++;
}

// ---------------------------------------------------------------- hub & session state

const H = {
  sessions: new Map(), // id -> Metadata
  currentId: null,
  currentMeta: null,
  models: [],
  defaultModel: "",
  es: null,            // EventSource for active session
  hubEs: null,         // EventSource for /api/hub/events
  // Issue #815: read-only issue-drafts panel state for the sessions view.
  drafts: [],          // the current session's drafts (TaskStore rows or transcript markers)
  draftId: "",         // draft id selected in the panel ("" = none selected)
  pendingDraftId: "",  // draft id staged from a "#s/<id>?draft=<task_id>" deep link
  pendingDraftSession: "",  // the session the staged draft id was staged for
  draftsReady: false,  // the current session's drafts have loaded (guards pending consumption)
  draftsKey: "",       // session updated_at the panel last loaded against (SSE repaint dedupe)
  tab: "transcript",   // issue #835: active sessions-view surface — "transcript" | "drafts"
};

const S = {
  state: null,
  stats: null,
  info: {},
  levels: ["off"],
  commands: [],
  streaming: false,
  runStart: 0,
  activity: "",
  retry: null,
  queue: { steering: [], followUp: [] },
  ext: { status: new Map(), widgets: new Map(), title: "" },
  dialogs: [],
  history: [],
  histIdx: -1,
  images: [],
  bell: store.get("bell", false),
  bashRunning: false,
  abortRequested: false,
};

const T = {
  root: $("#transcript"),
  entries: 0,
  cur: null,
  tools: new Map(),
  dirty: new Set(),
};
let bashSeq = 0;
let resyncing = null;
// Issue #915: a mid-stream resync snapshot captures a still-in-flight trailing
// assistant message with PARTIAL text. Once the replay completes, `known` is
// gone and the live deltas for that same message keep arriving: this stashes
// the snapshot's rendered view so apply() re-opens it as live (post-replay
// deltas, the eventual message_end) instead of opening a fresh entry beside
// the partial render — the duplicated turn #915 targets. Cleared on
// message_end, agent_end/agent_settled, and any transcript clear (session
// switch / resync restart).
let pendingTrailingView = null;
// Issue #770: transcript rebuilds (the per-flush automated session_updated
// refresh, resync) destroy the DOM and drop the .open class the user toggled
// on thought/tool cells. openCellKeys remembers open cells across rebuilds,
// keyed by stable ids (tool-call id; msgKey + content index for finalized
// thinking). The ids are only stable WITHIN a session (tool-call ids like
// "call_1" are sequential per provider), so selectSession() clears the set on
// a session switch — otherwise a cell expanded in one session would auto-expand
// its same-id twin in another, and the set would grow without bound.
const openCellKeys = new Set();
// Issue #771: session-scoped cache of the latest known tool-call output.
// The archived JSONL carries no partial tool output (and no
// tool_execution_start), so every archive-driven replay/rebuild
// (refreshAutomatedTranscript, resyncActive) recreates the latest tool cell
// as an empty pending cell, wiping partial output streamed live via
// tool_execution_update. This map remembers the newest output/status per
// tool-call id and re-seeds toolView() after such rebuilds. Like
// openCellKeys, the ids are only stable within a session, so it is cleared
// on a session switch.
const liveToolCache = new Map();
function rememberLiveTool(t) {
  if (!t || !t.id) return;
  liveToolCache.set(t.id, { output: t.output, status: t.status, started: t.started, ended: t.ended });
}
function syncOpenCell(node, key) {
  node.classList.toggle("open");
  if (!key) return;
  if (node.classList.contains("open")) openCellKeys.add(key);
  else openCellKeys.delete(key);
}

function sessionAPI(path) {
  return `/s/${encodeURIComponent(H.currentId)}${path}`;
}

// ARC-managed automated kinds: never interactively driven from the UI.
// Mirrors the hub's Kind.IsAutomated rule (default-true): anything that is
// not "", "interactive", "analyst" or "planner" is treated as automated, so
// unknown or case-variant kinds are also classified as automated.
function isAutomatedSession(meta) {
  if (!meta || !meta.session_kind) return false;
  return meta.session_kind !== "interactive" && meta.session_kind !== "analyst" && meta.session_kind !== "planner";
}

function isLiveSession(meta) {
  return !!(meta && !isAutomatedSession(meta) && meta.running && (meta.status === "active" || meta.status === "needs-attention"));
}

// Whether an automated CI session offers a "Cancel run" affordance (issue
// #294): hub-reported write access, an automated kind, not yet closed, a
// repo configured, and a numeric GitHub Actions run id. Shared by the
// topbar (paintTopbar) and the board card timeline (board.js renderCardSessionRun).
function canCancelAutomatedRun(s) {
  return !!(canWriteGitHub && isAutomatedSession(s) && s && s.status !== "closed" &&
    s.repo && /^\d+$/.test(String(s.run_id || "")));
}

async function cmd(type, params = {}) {
  if (!H.currentId || !isLiveSession(H.currentMeta)) {
    return { success: false, error: "session is not active" };
  }
  try {
    const r = await fetch(sessionAPI("/api/cmd"), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ type, ...params }),
    });
    const j = await r.json();
    if (!j.success) notice("error", `${type}: ${j.error || r.statusText}`);
    return j;
  } catch (e) {
    notice("error", `${type}: ${e.message}`);
    return { success: false, error: e.message };
  }
}

// ---------------------------------------------------------------- markdown

if (window.marked) {
  marked.use({ gfm: true, breaks: false });
}
if (window.DOMPurify) {
  DOMPurify.addHook("afterSanitizeAttributes", (n) => {
    if (n.tagName === "A") { n.setAttribute("target", "_blank"); n.setAttribute("rel", "noopener noreferrer"); }
  });
}

// Issue #563: CI sessions (review/suggest/release-draft/write-branch) often
// end with an unfenced JSON verdict blob in the final assistant message.
// Without fences, marked collapses its newlines and applies emphasis INSIDE
// the JSON (e.g. "two *issues* found" → <em>), corrupting both readability
// and the copy payload. This pre-pass scans the source line-by-line and
// wraps each run of ≥2 consecutive non-blank lines that parses via
// JSON.parse as an object/array (and has at least one clearly structural
// line) in a fenced ```json block, pretty-printed via JSON.stringify so the
// block is readable and the copy payload canonical. Pure function of the
// text: anything that fails JSON.parse, single-line {...} mentions in prose,
// or already-fenced content passes through verbatim (fail-open on any
// ambiguity).
function fenceRawJson(src) {
  if (!src) return src;
  const lines = src.split("\n");
  const out = [];
  let run = [];
  let inFence = false;
  const flushRun = () => {
    if (run.length >= 2) {
      const text = run.map((l) => l.trim()).join("\n");
      const structural = run.some((l) => /^[{[]/.test(l.trim()) || /^"[^"]*"\s*:/.test(l.trim()));
      let value = null;
      if (structural) {
        try {
          const parsed = JSON.parse(text);
          if (parsed !== null && typeof parsed === "object") value = parsed;
        } catch { /* not JSON: pass the run through verbatim */ }
      }
      if (value !== null) {
        out.push("```json", JSON.stringify(value, null, 2), "```");
        run = [];
        return;
      }
    }
    for (const l of run) out.push(l);
    run = [];
  };
  for (const line of lines) {
    if (/^\s*(```|~~~)/.test(line)) { flushRun(); inFence = !inFence; out.push(line); continue; }
    if (inFence || line.trim() === "") { flushRun(); out.push(line); continue; }
    run.push(line);
  }
  flushRun();
  return out.join("\n");
}

function renderMarkdown(target, src) {
  if (!window.marked || !window.DOMPurify) {
    target.textContent = src || "";
    return;
  }
  let html;
  try { html = marked.parse(fenceRawJson(src || "")); } catch { html = ""; }
  target.innerHTML = DOMPurify.sanitize(html, { FORBID_TAGS: ["style", "img", "form", "input"] });
  for (const pre of target.querySelectorAll("pre")) {
    const code = pre.querySelector("code");
    const lang = (code?.className.match(/language-(\S+)/) || [])[1] || "";
    const wrap = el("div", "code");
    const head = el("div", "code-head");
    head.append(el("span", "", lang || " "), copyButton(() => code ? code.textContent : pre.textContent));
    pre.replaceWith(wrap);
    wrap.append(head, pre);
  }
}

// Issue #476: clipboard write with a non-secure-context fallback. In any
// http:// origin that is not localhost navigator.clipboard is undefined, so
// the async clipboard API throws/absent and every copy button was dead. Fall
// back to the classic hidden-textarea + document.execCommand("copy") path;
// only when both fail does the caller report "failed".
async function writeClipboard(text) {
  if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
    try { await navigator.clipboard.writeText(text); return; } catch { /* fall through to execCommand */ }
  }
  const ta = document.createElement("textarea");
  ta.value = String(text ?? "");
  ta.style.position = "fixed";
  ta.style.opacity = "0";
  document.body.append(ta);
  if (typeof ta.select === "function") ta.select();
  let ok = false;
  try { ok = typeof document.execCommand === "function" && document.execCommand("copy"); } catch { ok = false; }
  ta.remove();
  if (!ok) throw new Error("clipboard write failed");
}

// Issue #564: the copy affordances are icon-only. Build the two-overlapping-
// rects copy glyph as inline SVG (zero-build: no asset files) with
// stroke="currentColor", so it inherits the .mini-btn color and both themes
// with no theme-specific rules.
function copyIcon() {
  const NS = "http://www.w3.org/2000/svg";
  const svgEl = (tag, attrs) => {
    const n = document.createElementNS(NS, tag);
    for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
    return n;
  };
  const svg = svgEl("svg", {
    viewBox: "0 0 24 24", fill: "none", stroke: "currentColor", "stroke-width": "2",
    "stroke-linecap": "round", "stroke-linejoin": "round", "aria-hidden": "true",
  });
  svg.append(
    svgEl("rect", { x: "9", y: "9", width: "11", height: "11", rx: "2" }),
    svgEl("rect", { x: "4", y: "4", width: "11", height: "11", rx: "2" }),
  );
  return svg;
}

function copyButton(get, label = "copy") {
  const b = el("button", "mini-btn icon-btn");
  b.type = "button";
  // Issue #564: state feedback lives in title/aria-label (no visible text),
  // which also serves as the accessible name of the icon-only button and
  // keeps the flash observable in tests without DOM snapshotting.
  const setState = (s) => { b.title = s; b.setAttribute("aria-label", s); };
  setState(label);
  b.append(copyIcon());
  b.addEventListener("click", async (e) => {
    e.stopPropagation();
    try { await writeClipboard(get()); setState("copied"); }
    catch { setState("copy failed"); }
    const timer = setTimeout(() => setState(label), 1200);
    // node:test env: never hold the test event loop open for the label reset.
    if (timer && typeof timer.unref === "function") timer.unref();
  });
  return b;
}

// ---------------------------------------------------------------- scrolling

const scroller = $("#scroll");
let stick = true;
scroller.addEventListener("scroll", () => {
  stick = scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight < 60;
  if (stick) $("#jump").hidden = true;
});
function afterContent() {
  if (isBoardFamilyView()) return;
  // Issue #835: while the Drafts tab is active the transcript is hidden — a
  // live flush must never auto-scroll it or surface the #jump pill.
  if (H.tab === "drafts") return;
  if (stick) scroller.scrollTop = scroller.scrollHeight;
  else $("#jump").hidden = false;
}
$("#jump").addEventListener("click", () => { stick = true; scroller.scrollTop = scroller.scrollHeight; $("#jump").hidden = true; });

let frame = 0, lastBig = 0;
function markDirty(block) { T.dirty.add(block); if (!frame) frame = requestAnimationFrame(flush); }
function flush() {
  frame = 0;
  const now = performance.now();
  for (const b of [...T.dirty]) {
    if (b.kind === "text" && b.text.length > 12000 && now - lastBig < 80) continue;
    if (b.kind === "text" && b.text.length > 12000) lastBig = now;
    T.dirty.delete(b);
    b.paint();
  }
  if (T.dirty.size && !frame) frame = requestAnimationFrame(flush);
  afterContent();
}

// ---------------------------------------------------------------- transcript

function append(node) {
  const e = T.root.querySelector(".empty");
  if (e) e.remove();
  T.root.append(node);
  T.entries++;
  afterContent();
  return node;
}

function clearTranscript() {
  T.root.textContent = "";
  T.entries = 0;
  T.cur = null;
  pendingTrailingView = null; // issue #915: the stash belongs to the old transcript
  T.tools.clear();
  T.dirty.clear();
}

function userEntry(msg) {
  const e = el("div", "entry user");
  const text = textOf(msg.content);
  e.textContent = text;
  const imgs = Array.isArray(msg.content) ? msg.content.filter((c) => c.type === "image").length : 0;
  if (imgs) e.append(el("div", "imgs", `[${imgs} image${imgs > 1 ? "s" : ""}]`));
  if (text && !text.startsWith("/")) { S.history.push(text); S.histIdx = -1; }
  return append(e);
}

function notice(level, text, cls = "") {
  return append(el("div", `entry notice ${level} ${cls}`, text));
}

// toast surfaces a transient notification OUTSIDE the transcript (issue #294
// review). notice() entries are destroyed by clearTranscript()/transcript
// re-renders (selectSession, refreshAutomatedTranscript), so status notices
// that fire right before such a repaint would never be seen; a toast lives in
// its own fixed container and auto-dismisses after `ms`.
function toast(text, level = "info", ms = 8000) {
  let stack = $("#toast-stack");
  if (!stack) {
    stack = el("div", "toast-stack");
    stack.id = "toast-stack";
    document.body.append(stack);
  }
  const t = el("div", `toast ${level}`, text);
  stack.append(t);
  const timer = setTimeout(() => t.remove(), ms);
  // node:test env: never hold the test event loop open for a pending toast.
  if (timer && typeof timer.unref === "function") timer.unref();
}

function assistantEntry() {
  const e = el("div", "entry assistant");
  const actions = el("div", "entry-actions");
  const view = { el: e, blocks: new Map(), msg: null };
  // Issue #476: hide the entry-level copy button until the message actually
  // carries text — a pure tool-call or pure thinking message would otherwise
  // copy "" while flashing "copied". syncCopy() is invoked whenever blocks
  // change (streaming deltas, finalizeAssistant).
  const copyBtn = copyButton(() => [...view.blocks.values()].filter((b) => b.kind === "text").map((b) => b.text).join("\n\n"));
  copyBtn.hidden = true;
  view.syncCopy = () => {
    copyBtn.hidden = ![...view.blocks.values()].some((b) => b.kind === "text" && b.text.trim() !== "");
  };
  actions.append(copyBtn);
  e.append(actions);
  append(e);
  return view;
}

function textBlock(parent) {
  const b = { kind: "text", text: "", el: el("div", "md") };
  b.paint = () => renderMarkdown(b.el, b.text);
  parent.append(b.el);
  return b;
}

function thinkingBlock(parent) {
  const b = { kind: "thinking", text: "", live: false, el: el("div", "thinking") };
  const head = el("div", "thinking-head");
  const body = el("div", "thinking-body");
  // Issue #476: the label lives in its own span so paint() never clobbers the
  // copy button; the button stays hidden while the block has no text and its
  // stopPropagation keeps it from toggling the head open/closed.
  const label = el("span", "thinking-label");
  const copy = copyButton(() => b.text);
  copy.hidden = true;
  head.append(label, copy);
  b.el.append(head, body);
  // Issue #770: finalizeAssistant assigns b.key (msgKey + content index) on
  // finalized cells, so the remembered open state survives transcript
  // rebuilds.
  head.addEventListener("click", () => syncOpenCell(b.el, b.key));
  b.paint = () => {
    const n = b.text.length;
    label.textContent = `∴ ${b.live ? "thinking…" : "thought"}  ${n ? fmtNum(n) + " chars" : ""}`;
    body.textContent = b.text;
    copy.hidden = !n;
  };
  parent.append(b.el);
  b.paint();
  return b;
}

function argSummary(name, a) {
  a = a || {};
  const s = (v) => typeof v === "string" ? v : JSON.stringify(v);
  switch (name) {
    case "bash": return "$ " + String(a.command ?? "").split("\n")[0];
    case "read": return home(a.path ?? a.file_path ?? "");
    case "write": return home(a.path ?? a.file_path ?? "");
    case "edit": return home(a.path ?? a.file_path ?? "");
    default: return Object.entries(a).map(([k, v]) => `${k}=${oneLine(s(v), 60)}`).join("  ");
  }
}

// Issue #772: the FULL call text shown when a tool cell is expanded — the raw
// multi-line command for bash/`!` cells, pretty JSON for everything else.
// The collapsed .tool-sum summary keeps its one-line argSummary() truncation.
function fullArgsText(t) {
  if ((t.name === "bash" || t.name === "!") && typeof t.args?.command === "string" && t.args.command)
    return t.args.command;
  return JSON.stringify(t.args || {}, null, 2);
}

// egressDenialIn mirrors pkg/hub/egressdetect (issue #362): best-effort
// client-side scan of tool output for the envoy DENY contract
// ("REASON: <EGRESS_* code>: <host>. <guidance>" bodies and the
// x-agentrunner-egress-* header suite) plus Squid proxy 403 markers.
// Observation-only highlighting; a plain 403 from an allowed origin must
// not match.
function egressDenialIn(text) {
  if (!text) return null;
  const low = String(text).toLowerCase();
  let host = "", reason = "";
  const body = /reason:\s*(EGRESS_[A-Z0-9_]+):\s*([a-z0-9][a-z0-9._-]*)\./i.exec(text);
  if (body) { reason = body[1]; host = body[2]; }
  if (!reason) {
    const h = /x-agentrunner-egress-reason:\s*"?([A-Z][A-Z0-9_]*)/i.exec(text);
    if (h) reason = h[1];
  }
  if (!host) {
    const h = /x-agentrunner-egress-host:\s*"?([a-z0-9][a-z0-9._-]*)/i.exec(text);
    if (h) host = h[1];
  }
  const squid = low.includes("tunnel connection failed") || low.includes("err_access_denied") ||
    (low.includes("access denied") && (low.includes("403") || low.includes("squid") || low.includes("proxy")));
  if (!reason && !host && !squid) return null;
  return { host, reason };
}

// Pi session JSONL stores message timestamps as epoch-millisecond numbers
// (Date.now()); keep Date.parse for ISO-string compatibility (legacy/foreign
// transcripts). Returns NaN for anything unusable.
function toEpochMs(ts) {
  if (typeof ts === "number") return ts;
  if (typeof ts === "string") return Date.parse(ts);
  return NaN;
}

function toolView(id, name, args, opts = {}) {
  const t = {
    kind: "tool", id, name, args: args || {}, status: "pending", output: "", details: null,
    started: 0, ended: 0, el: el("div", "tool" + (opts.bash ? " bashx" : "")),
  };
  // Issue #771: seed from the live partial-output cache so a cell rebuilt by
  // an archive replay keeps whatever output was streamed live during the
  // session's lifetime (still marked running when the tool has not finished).
  const remembered = liveToolCache.get(id);
  if (remembered) {
    t.output = remembered.output || "";
    if (remembered.status === "running") {
      t.status = "running";
      if (!t.started && remembered.started) t.started = remembered.started;
    } else if (remembered.status === "done" || remembered.status === "error") {
      t.status = remembered.status;
      if (remembered.ended) t.ended = remembered.ended;
    }
  }
  const head = el("div", "tool-head");
  const glyph = el("span", "tool-glyph", "·");
  const tname = el("span", "tool-name", name);
  const sum = el("span", "tool-sum");
  const meta = el("span", "tool-meta");
  const egNote = el("span", "egress-note");
  egNote.hidden = true;
  // Issue #476: per-tool copy of the full output. Hidden until output exists;
  // copyButton's stopPropagation keeps the click from toggling open/closed.
  const copy = copyButton(() => t.output);
  copy.hidden = true;
  head.append(glyph, tname, sum, meta, egNote, copy);
  const tail = el("div", "tool-tail");
  const body = el("div", "tool-body");
  // Issue #772: on expand, the full args/command render above the output in
  // their own block with a dedicated copy button (args are always available,
  // unlike output). It sits outside .tool-head, and copyButton already stops
  // propagation (#476), so clicking it never toggles the cell open/closed.
  const argsPre = el("pre");
  const argsCopy = copyButton(() => fullArgsText(t));
  const argsHead = el("div", "tool-args-head");
  argsHead.append(el("span", "tool-args-label", "args"), argsCopy);
  const argsBlock = el("div", "tool-args");
  argsBlock.append(argsHead, argsPre);
  t.body = body; // issue #770: scroll-offset preservation across rebuilds
  t.el.append(head, tail, argsBlock, body);
  t.paintArgs = () => { argsPre.textContent = fullArgsText(t); };
  // Issue #770: the tool-call id is a stable key, so an expanded cell stays
  // expanded across automated-transcript rebuilds.
  head.addEventListener("click", () => syncOpenCell(t.el, t.id));
  if (openCellKeys.has(id)) t.el.classList.add("open");
  // Issue #402: refresh only the meta span. The 500ms running tick uses this
  // instead of full paint(): rebuilding the body DOM twice a second would
  // reset .tool-body pre scrollTop and destroy text selection while a tool's
  // output is being read.
  t.paintMeta = () => {
    // While a tool is still running, tick its elapsed time as a "~"-prefixed
    // duration so a 5s and a 5min tool are distinguishable.
    const dur = t.started && t.ended ? fmtDur(t.ended - t.started)
      : t.status === "running" && t.started ? "~" + fmtDur(Date.now() - t.started)
      : "";
    const n = lineCount(t.output);
    meta.textContent = [n ? n + "L" : "", dur].filter(Boolean).join(" · ");
  };
  t.paint = () => {
    t.el.classList.toggle("ok", t.status === "done");
    t.el.classList.toggle("err", t.status === "error");
    t.el.classList.toggle("run", t.status === "running");
    glyph.textContent = t.status === "done" ? "✓" : t.status === "error" ? "✕" : t.status === "running" ? "●" : "·";
    sum.textContent = argSummary(t.name, t.args);
    t.paintArgs();
    t.paintMeta();
    copy.hidden = !t.output;
    const lines = t.output ? t.output.replace(/\n$/, "").split("\n") : [];
    tail.textContent = lines.length ? lines.slice(-2).join("\n") : "";
    tail.hidden = !tail.textContent;
    // Issue #362: highlight egress-denied tool output (observation only).
    const eg = egressDenialIn(t.output);
    t.el.classList.toggle("egress", !!eg);
    if (eg) {
      egNote.textContent = "⛔ egress denied" + (eg.host ? ": " + eg.host : "") + (eg.reason ? " (" + eg.reason + ")" : "");
      egNote.hidden = false;
    } else {
      egNote.hidden = true;
    }
    body.textContent = "";
    if (t.output) body.append(el("pre", "", t.output));
    else if (t.status === "running" || t.status === "pending")
      // Issue #771: an in-flight (or archive-lagging) tool with no known
      // output yet still renders an explicit body on expand, so toggling the
      // head never looks like a no-op. Placeholder text is never copied.
      body.append(el("pre", "tool-run-note", "running…"));
  };
  t.paint();
  if (t.status === "running" && t.started) ensureRunningTick();
  T.tools.set(id, t);
  return t;
}

function finalizeAssistant(v, m) {
  v.msg = m;
  const keep = new Map(v.blocks);
  v.blocks.clear();
  (m.content || []).forEach((c, i) => {
    let b;
    if (c.type === "text") {
      b = keep.get(i)?.kind === "text" ? keep.get(i) : textBlock(v.el);
      keep.delete(i);
      v.el.append(b.el);
      if (b.text !== c.text || T.dirty.has(b)) { b.text = c.text; b.paint(); }
    } else if (c.type === "thinking") {
      b = keep.get(i)?.kind === "thinking" ? keep.get(i) : thinkingBlock(v.el);
      keep.delete(i);
      v.el.append(b.el);
      b.text = c.thinking || ""; b.live = false; b.paint();
      // Issue #770: stable key (message key + content index) so the
      // remembered open state survives transcript rebuilds.
      b.key = msgKey(m) + "#" + i;
      if (openCellKeys.has(b.key)) b.el.classList.add("open");
      if (!b.text.trim()) b.el.remove();
    } else if (c.type === "toolCall") {
      b = T.tools.get(c.id) || toolView(c.id, c.name, c.arguments);
      if (keep.get(i) === b) keep.delete(i);
      b.args = c.arguments || b.args;
      // Issue #401: archived/CI transcripts have no tool_execution_start SSE
      // event, so anchor the duration start on the assistant message timestamp
      // (a live SSE-started tool keeps its own Date.now() anchor).
      if (!b.started) {
        const ts = toEpochMs(m.timestamp);
        if (!isNaN(ts)) b.started = ts;
      }
      v.el.append(b.el);
      b.paint();
    }
    if (b) { v.blocks.set(i, b); T.dirty.delete(b); }
  });
  // Issue #915: prune stale live blocks. Every keep entry not reused for a
  // content item would otherwise keep its DOM node inside v.el forever (its
  // map entry is gone, so nothing can ever remove it again) — the duplicated /
  // orphaned "∴ thought" cell and partial-text leftovers this fixes.
  // A tool view re-used at a *different* content index (identity is by tool
  // id, but keep is keyed by the live stream's index) is still live in
  // v.blocks; the index-keyed delete in the toolCall branch missed it, so
  // skip anything the rebuilt blocks still reference.
  const reused = new Set(v.blocks.values());
  for (const stale of keep.values()) {
    if (reused.has(stale)) continue;
    T.dirty.delete(stale);
    stale.el.remove();
  }
  v.syncCopy?.();
  if (m.stopReason === "error") v.el.append(el("div", "notice error", "error: " + (m.errorMessage || "model request failed")));
  if (v.el.childElementCount <= 1) v.el.remove();
  afterContent();
}

function finishTool(t, content, isError, details, endedAt) {
  t.output = resultText(content);
  t.details = details || t.details;
  t.status = isError ? "error" : "done";
  // Issue #401: archived/CI transcripts pass the toolResult message timestamp
  // (endedAt, an epoch-ms number from pi's JSONL); the live SSE path omits it
  // (undefined) and keeps Date.now(). An explicit null means archived with no
  // usable timestamp: leave ended unset rather than fabricating Date.now()
  // against the archived anchor (which would render a bogus duration).
  const endTs = toEpochMs(endedAt);
  if (!isNaN(endTs)) {
    t.ended = endTs;
  } else if (t.started) {
    if (endedAt === undefined) t.ended = Date.now();
  } else {
    // No usable timestamps at all: best-effort fallback for CI tool results
    // that embed a wall_time_seconds marker in their output.
    const wm = /wall_time_seconds:\s*([0-9]+(?:\.[0-9]+)?)/.exec(t.output);
    if (wm) {
      t.ended = Date.now();
      t.started = t.ended - Math.round(parseFloat(wm[1]) * 1000);
    }
    // else: leave started/ended unset so the duration stays hidden.
  }
  // Never render a negative duration (e.g. clock skew between anchors).
  if (t.started && t.ended < t.started) t.ended = 0;
  t.paint();
  rememberLiveTool(t); // issue #771: keep the newest output across replays
  stopRunningTickIfIdle();
  afterContent();
}

// Issue #402: shared elapsed-time tick for in-flight tool calls. Follows the
// busyTimer/provisionTimer pattern: a module-level interval repaints every
// running tool so its header shows ticking elapsed time; it arms when the
// first tool transitions to "running" and self-clears once none is running.
let runningTickTimer = 0;

function ensureRunningTick() {
  if (runningTickTimer) return;
  runningTickTimer = setInterval(() => {
    let any = false;
    for (const t of T.tools.values()) {
      if (t.status === "running" && t.started && !t.ended) { any = true; t.paintMeta(); }
    }
    if (!any) { clearInterval(runningTickTimer); runningTickTimer = 0; }
  }, 500);
  // node:test env: never hold the test event loop open for a pending tick.
  if (runningTickTimer && typeof runningTickTimer.unref === "function") runningTickTimer.unref();
}

function stopRunningTickIfIdle() {
  if (!runningTickTimer) return;
  for (const t of T.tools.values()) if (t.status === "running") return;
  clearInterval(runningTickTimer);
  runningTickTimer = 0;
}

function historyMessage(m) {
  switch (m.role) {
    case "user": userEntry(m); break;
    case "assistant": {
      // Issue #915: return the rendered view so a resync replay can upgrade
      // it in place when a buffered message_end carries fuller text.
      const v = assistantEntry();
      finalizeAssistant(v, m);
      return v;
    }
    case "toolResult": {
      const t = T.tools.get(m.toolCallId);
      // Pass null (not undefined) when the archived toolResult has no
      // timestamp: finishTool uses undefined to mean "live SSE".
      if (t) finishTool(t, m.content, m.isError, m.details, m.timestamp ?? null);
      break;
    }
    case "bashExecution": {
      const t = toolView("bash-" + m.timestamp, "!", { command: m.command }, { bash: true });
      append(el("div", "entry")).append(t.el);
      finishTool(t, m.output + (m.truncated ? "\n… (truncated)" : ""), m.exitCode !== 0 || m.cancelled);
      break;
    }
    case "compactionSummary":
    case "branchSummary": {
      const n = notice("info summary", `${m.role === "compactionSummary" ? "compacted" : "branch"} summary — click to expand`);
      n.style.cursor = "pointer";
      n.addEventListener("click", () => { n.textContent = m.summary || "(empty)"; n.style.cursor = ""; }, { once: true });
      break;
    }
    default: {
      const text = textOf(m.content) || m.summary || "";
      if (text) notice("", `[${m.role}] ${text}`);
    }
  }
}

function msgKey(m) {
  return m.role + ":" + (m.timestamp || "") + ":" + (m.toolCallId || textOf(m.content).slice(0, 40));
}

// Issue #915: buffered-replay dedupe that tolerates partial-vs-full text.
// A mid-stream resync snapshot may capture an in-flight assistant message
// with PARTIAL text while the buffered message_end carries the full text;
// the raw msgKey 40-char text slice misses on that growth and finalizes the
// turn a second time. Match on role + timestamp + toolCallId with a
// prefix-tolerant text compare, and upgrade the snapshot-rendered entry in
// place instead of appending a duplicate.
function makeResyncKnown(messages) {
  const keys = new Set(messages.map(msgKey));
  return {
    keys,
    // Snapshot message -> the transcript view rendered from it; consumed as
    // buffered message_end events finalize (upgrade) those messages.
    views: new Map(),
    hasKey(m) { return keys.has(msgKey(m)); },
    takeView(m) {
      const text = textOf(m.content) || "";
      for (const [sm, v] of this.views) {
        if (sm.role !== m.role) continue;
        if ((sm.timestamp || "") !== (m.timestamp || "")) continue;
        if ((sm.toolCallId || "") !== (m.toolCallId || "")) continue;
        // The snapshot copy's text must be a prefix of (or equal to) the
        // finalized text: a growing message upgrades, a different message
        // does not match.
        const st = textOf(sm.content) || "";
        if (!text.startsWith(st)) continue;
        this.views.delete(sm);
        return v;
      }
      return null;
    },
    // True while the snapshot's trailing message is an assistant turn — the
    // in-flight message a mid-stream resync would have captured partially.
    tailIsAssistant() {
      const last = messages[messages.length - 1];
      return !!(last && last.role === "assistant");
    },
  };
}

function handleEvent(ev) {
  if (resyncing) { resyncing.buffer.push(ev); return; }
  apply(ev);
}

function apply(ev, known) {
  switch (ev.type) {
    case "agent_start":
      setStreaming(true);
      // A new run supersedes any previous Pre-release Audit verdict (issue #288).
      auditLastAssistantText = "";
      if (auditVerdict) {
        auditVerdict = null;
        if (currentView() === VIEWS.SESSIONS && H.currentMeta) paintTopbar(H.currentMeta);
      }
      break;
    case "agent_end":
    case "agent_settled":
      setStreaming(false);
      pendingTrailingView = null; // issue #915: the run finished; no late deltas
      refreshStats();
      maybeRecordAuditVerdict();
      break;
    case "message_start": {
      const m = ev.message;
      if (!m || (known && known.hasKey(m))) break;
      if (m.role === "assistant") {
        // Issue #915: an unfinalized in-flight entry (e.g. after a reconnect
        // that missed the previous message_end) must not be orphaned in the
        // DOM by the new message's entry.
        if (T.cur) { T.cur.el.remove(); T.cur = null; }
        T.cur = assistantEntry();
      }
      break;
    }
    case "message_update": {
      // Issue #915: during a resync replay, buffered deltas for the
      // snapshot's in-flight trailing assistant message must not open a
      // fresh entry — the snapshot render already covers it and the
      // buffered message_end upgrades that entry in place.
      // Known limitation (issue #918): any delta emitted AFTER the
      // get_messages snapshot was taken has no per-delta absolute offset to
      // test completeness against, so dropping the buffered deltas for the
      // trailing message also discards those post-snapshot deltas (a prefix
      // check is not available here). The turn self-heals at the buffered or
      // eventual message_end, which finalizes with the authoritative full
      // content via takeView/finalizeAssistant — so the final rendered text
      // is correct, but mid-stream fidelity between replay and message_end
      // is briefly short of the dropped deltas. On a session that dies
      // before message_end the shortfall is permanent until the next resync
      // (symptom: "assistant text briefly goes backwards after reconnect").
      if (!T.cur && known && known.tailIsAssistant()) break;
      if (!T.cur && pendingTrailingView) {
        // Issue #915: post-replay live delta for the snapshot's trailing
        // in-flight message (replay done, `known` gone): re-open the
        // snapshot's entry and keep streaming into it.
        T.cur = pendingTrailingView;
        pendingTrailingView = null;
        if (!T.cur.el.isConnected) append(T.cur.el);
      }
      if (!T.cur) T.cur = assistantEntry();
      const ame = ev.assistantMessageEvent || {};
      const i = ame.contentIndex;
      // Issue #915: text_start/thinking_start are idempotent per
      // contentIndex — a repeated _start reuses (and resets) the live block
      // instead of appending a duplicate node the blocks map would abandon.
      if (ame.type === "text_start") {
        const prev = T.cur.blocks.get(i);
        if (prev && prev.kind === "text") {
          if (prev.text) { prev.text = ""; prev.paint(); }
          T.dirty.delete(prev);
        } else {
          if (prev) { T.dirty.delete(prev); prev.el.remove(); }
          T.cur.blocks.set(i, textBlock(T.cur.el));
        }
      } else if (ame.type === "text_delta") {
        let b = T.cur.blocks.get(i);
        if (!b) { b = textBlock(T.cur.el); T.cur.blocks.set(i, b); }
        b.text += ame.delta || "";
        markDirty(b);
      } else if (ame.type === "thinking_start") {
        const prev = T.cur.blocks.get(i);
        if (prev && prev.kind === "thinking") {
          if (prev.text) { prev.text = ""; prev.paint(); }
          prev.live = true;
        } else {
          if (prev) { T.dirty.delete(prev); prev.el.remove(); }
          const b = thinkingBlock(T.cur.el); b.live = true; T.cur.blocks.set(i, b);
        }
      } else if (ame.type === "thinking_delta") {
        let b = T.cur.blocks.get(i);
        if (!b) { b = thinkingBlock(T.cur.el); b.live = true; T.cur.blocks.set(i, b); }
        b.text += ame.delta || "";
        markDirty(b);
      } else if (ame.type === "toolcall_start" && ame.block) {
        const t = toolView(ame.block.id, ame.block.name, ame.block.arguments);
        T.cur.el.append(t.el);
        T.cur.blocks.set(i, t);
      }
      T.cur?.syncCopy?.(); // issue #476: keep the entry copy button's visibility in sync
      break;
    }
    case "message_end": {
      const m = ev.message;
      if (!m) break;
      if (known) {
        if (m.role === "assistant") {
          // Issue #915: mid-stream resync — upgrade the snapshot's partial
          // render in place with the full content instead of finalizing a
          // duplicate turn.
          const v = known.takeView(m);
          if (v) {
            if (T.cur) { T.cur.el.remove(); T.cur = null; }
            // Issue #915: finalizeAssistant detaches an entry whose content
            // is empty (the snapshot can catch the in-flight message between
            // message_start and its first block). Re-attach before upgrading
            // in place, or the finalized turn renders into a detached tree
            // and drops from view until the next full resync.
            if (!v.el.isConnected) append(v.el);
            finalizeAssistant(v, m);
            auditLastAssistantText = textOf(m.content);
            break;
          }
        }
        if (known.hasKey(m)) break;
      }
      if (m.role === "assistant") {
        // Issue #915: a post-replay message_end for the snapshot's trailing
        // in-flight message (no delta re-opened it) finalizes that view in
        // place rather than a fresh duplicate entry.
        const v = T.cur || pendingTrailingView || assistantEntry();
        pendingTrailingView = null;
        T.cur = null;
        if (!v.el.isConnected) append(v.el);
        finalizeAssistant(v, m);
        auditLastAssistantText = textOf(m.content);
      } else if (m.role === "user") {
        if (!auditFirstUserText) auditFirstUserText = textOf(m.content);
        userEntry(m);
      } else if (m.role === "toolResult") {
        const t = T.tools.get(m.toolCallId);
        if (t) finishTool(t, m.content, m.isError, m.details);
      }
      break;
    }
    case "tool_execution_start": {
      const t = T.tools.get(ev.toolCallId) || toolView(ev.toolCallId, ev.toolName, ev.args);
      if (!t.el.parentElement) append(el("div", "entry")).append(t.el);
      t.status = "running"; t.started = Date.now(); t.paint();
      rememberLiveTool(t); // issue #771: keep running state across replays
      ensureRunningTick();
      break;
    }
    case "tool_execution_update": {
      const t = T.tools.get(ev.toolCallId);
      if (t) { t.output = resultText(ev.partialResult); t.paint(); rememberLiveTool(t); afterContent(); }
      break;
    }
    case "tool_execution_end": {
      const t = T.tools.get(ev.toolCallId);
      if (t) finishTool(t, ev.result, ev.isError, ev.result?.details);
      break;
    }
    case "queue_update":
      S.queue = { steering: ev.steering || [], followUp: ev.followUp || [] };
      paintQueue();
      break;
    case "extension_ui_request":
      extensionUI(ev);
      break;
    case "web_dialog_closed":
      closeDialog(ev.id);
      break;
    case "session_paused":
    case "session_closed":
      disconnectSessionES();
      // In the read-only factory view the board owns the topbar/banner:
      // keep the sessions state fresh (sidebar) but skip the session-side
      // repaint (selectSession paints topbar/banner and connects an ES).
      if (isBoardFamilyView()) {
        void loadSessions();
        break;
      }
      loadSessions().then(() => { if (H.currentId) selectSession(H.currentId, true); });
      break;
  }
}

// ---------------------------------------------------------- view switch (pi factory <-> pi sessions)
const VIEWS = { FACTORY: "factory", SESSIONS: "sessions", METRICS: "metrics", FLOW: "flow", SETTINGS: "settings" };

// Canonical view-hash routing (issue #756) — pure helpers and the shared
// source of truth for bootView(), setView(), and the app-level hashchange
// router below.
//
// parseViewHash → { view, sessionId, task, params }:
//   - empty or unrecognized hash → view:null — no view intent: callers fall
//     back to the stored "piworkbench.view" preference / current view rather
//     than treating a truncated or stale fragment as a sessions deep link
//   - "#s/<id>"              → sessions view + sessionId deep link
//   - "#task/<...>"          → board-family Card Detail link (verbatim
//                              rest-of-hash); view stays null so the caller
//                              keeps its current board/factory view
//   - "factory"/"flow"/"metrics"/"sessions" (+ optional "?k=v&...")
//                             → that view, with params the parsed query
function parseViewHash(hash) {
  const h = String(hash || "").replace(/^#/, "");
  const qi = h.indexOf("?");
  const seg = qi >= 0 ? h.slice(0, qi) : h;
  const params = {};
  if (qi >= 0) {
    for (const part of h.slice(qi + 1).split("&")) {
      if (!part) continue;
      const eq = part.indexOf("=");
      const k = eq >= 0 ? part.slice(0, eq) : part;
      let v = eq >= 0 ? part.slice(eq + 1) : "";
      try { v = decodeURIComponent(v); } catch { /* keep the raw value */ }
      params[k] = v;
    }
  }
  if (seg.startsWith("s/")) return { view: VIEWS.SESSIONS, sessionId: seg.slice(2), task: null, params };
  if (seg.startsWith("task/")) return { view: null, sessionId: null, task: seg.slice(5), params };
  if (Object.values(VIEWS).includes(seg)) return { view: seg, sessionId: null, task: null, params };
  // Unrecognized (or empty) hash: no view intent. view:null keeps bootView()
  // and the hashchange router on the stored/current view instead of letting a
  // truncated or stale fragment (e.g. "#factoryx", or a bare "#") outrank the
  // stored preference with a default (issue #756 review).
  return { view: null, sessionId: null, task: null, params };
}

// The shareable params each canonical view hash may carry; formatViewHash
// omits default-valued (empty) params so "#factory" stays clean and
// "#factory?state=open&q=ci" carries only the non-defaults. Sessions' only
// param is the issue-drafts deep link (issue #815): "#s/<id>?draft=<task_id>"
// selects one draft row in the sessions view's drafts panel; a selected
// session otherwise lives in the "#s/<id>" deep-link form.
const VIEW_HASH_PARAMS = {
  [VIEWS.FACTORY]: ["repo", "state", "sort", "q"],
  [VIEWS.FLOW]: ["repo", "win", "sort"],
  [VIEWS.METRICS]: ["repo", "win"],
  [VIEWS.SESSIONS]: ["draft"],
};

// Per-view param defaults (issue #757): formatViewHash omits params whose
// value equals the view's default, so "#factory" stays bare until a filter
// deviates. Comparison is strict (no coercion), so a caller passing win:5
// (number) still serializes "win=5"; production filter state holds strings
// and matches these defaults exactly.
const VIEW_HASH_DEFAULTS = {
  [VIEWS.FACTORY]: { state: "all", repo: "all", sort: "default", q: "" },
  [VIEWS.FLOW]: { repo: "all", win: "5", sort: "asc" },
  [VIEWS.METRICS]: { repo: "all", win: "all" },
  [VIEWS.SESSIONS]: {},
};

function formatViewHash(view, params = {}) {
  const parts = [];
  const defaults = VIEW_HASH_DEFAULTS[view] || {};
  for (const k of VIEW_HASH_PARAMS[view] || []) {
    const v = params[k];
    if (v === undefined || v === null || v === "") continue; // default-valued: omit
    if (v === defaults[k]) continue; // view-specific default (issue #757): omit
    parts.push(`${k}=${encodeURIComponent(v)}`);
  }
  return parts.length ? `${view}?${parts.join("&")}` : view;
}

// syncViewHash (issue #757): re-serialize a view's canonical hash with its
// current filter params and REPLACE the URL entry via history.replaceState —
// filter churn (select changes, typing in the Factory search box) never adds
// Back-button spam. localStorage stays the persistence source of truth; the
// URL mirrors it for shareability. Skipped while a #task/ Card Detail owns
// the hash and for hashes naming another view or a #s/<id> session link (a
// deeper intent than this view's own filters is never clobbered).
function syncViewHash(view, params) {
  const cur = location.hash || "";
  if (cur.startsWith("#task/")) return;
  const parsed = parseViewHash(cur);
  if (parsed.view && parsed.view !== view) return;
  const h = formatViewHash(view, params);
  if (h === cur.replace(/^#/, "")) return; // already in sync: no rewrite
  history.replaceState(null, "", "#" + h);
}

// applyViewFilterParams (issue #757): dispatch a same-view hashchange's query
// params to the owning view's filter applier. The arrow wrappers resolve at
// call time, after all classic scripts (board.js/flow.js/metrics.js) have
// evaluated; sessions carries no filter applier — its "draft" param
// (issue #815) is consumed by the #s/<id> router path below, not a filter.
const VIEW_FILTER_APPLIERS = {
  [VIEWS.FACTORY]: (params) => applyFactoryHashParams(params),
  [VIEWS.FLOW]: (params) => applyFlowHashParams(params),
  [VIEWS.METRICS]: (params) => applyMetricsHashParams(params),
};
function applyViewFilterParams(view, params) {
  const fn = VIEW_FILTER_APPLIERS[view];
  if (fn) fn(params);
}

function currentView() {
  const v = store.get("view", VIEWS.SESSIONS);
  if (v === VIEWS.FACTORY) return VIEWS.FACTORY;
  if (v === VIEWS.METRICS) return VIEWS.METRICS;
  if (v === VIEWS.FLOW) return VIEWS.FLOW;
  if (v === VIEWS.SETTINGS) return VIEWS.SETTINGS;
  return VIEWS.SESSIONS;
}

// isBoardFamilyView: factory or flow is active — both share lastBoardData, loadBoard(), SSE refresh, #task/ detail.
function isBoardFamilyView() {
  return currentView() === VIEWS.FACTORY || currentView() === VIEWS.FLOW;
}

// bootView: the view to boot into — an explicit URL hash is a deep-link intent
// (issue #514) that outranks the per-browser "piworkbench.view" preference,
// but ONLY at boot:
//   - #task/ is honored by the board-family views (factory AND flow), so a
//     stored sessions/metrics view must fall back to factory; a stored flow
//     stays flow.
//   - #s/ is the sessions view's, so any other stored view must fall back to
//     sessions.
// Callers persist the override through the same path setView() uses
// (store.set + applyView) so isBoardFamilyView() — derived from the store via
// currentView() — always agrees with the rendered UI. currentView() itself
// must NOT become hash-aware: in-app setView(VIEWS.SESSIONS) calls (e.g.
// "Open transcript →") deliberately keep a #task/ hash in place.
function bootView() {
  const h = location.hash || "";
  const v = currentView();
  const parsed = parseViewHash(h);
  // #task/ is the board family's: a stored sessions/metrics view falls back
  // to factory; a stored flow stays flow (issue #514/#517).
  if (parsed.task) return isBoardFamilyView() ? v : VIEWS.FACTORY;
  // An explicit view deep link (#factory?repo=… / #flow?repo=…&win=5 /
  // #metrics / #s/<id>) outranks the stored "piworkbench.view" preference
  // (issue #756); omitted params fall back to localStorage/defaults as before
  // (applying factory/flow/metrics params to the filter state is a follow-up).
  if (h && parsed.view && parsed.view !== v) return parsed.view;
  return v;
}

function fmtTokens(tokens) {
  if (!tokens || typeof tokens !== "object") return "";
  const parts = [];
  for (const [k, v] of Object.entries(tokens)) {
    const n = Number(v) || 0;
    if (n) parts.push(`${k} ${fmtNum(n)}`);
  }
  return parts.join(" · ");
}

// ── Cost-estimation rollups (issue #872, Users & Settings Phase 3) ──────────
// Rates live in the hub's hub_settings "cost_rates" key and are edited in
// #settings by admins (GET/PUT /api/settings/cost-rates). The tokens-map
// shape these rollups consume is pinned in pkg/hub/costrates.go: a
// session's metadata.json `tokens` map is { input, output, cacheRead,
// cacheWrite, total } numeric token counts (pkg/sessions TokensFromStats /
// testdata/fake-pi.mjs), and a board card's stats.tokens is the
// map[string]float64 rollup of those per-session maps. Model-rate keys are
// pi model ids (piconfig ModelSpec.ID) with the reserved "default" fallback;
// rate fields are USD per 1M tokens. Compute $ is priced as the pod
// reservation bill (issue #914): the resolved pod resource requests (the
// hub-stamped pod_requests, else the #settings per-kind defaultPodRequests,
// else the size-preset fallback mirroring pkg/k8s sandboxResources) × the
// pod-running lifetime (active_sec + the open interval), with the
// telemetry-derived cpu_sec / peak_mem_bytes kept as the secondary
// utilization detail. Everything is derived at render time — nothing is ever
// written back to sessions/tasks/jobs rows.

// costRatesCache holds the resolved rate table (or null when unavailable);
// costRatesPromise is the shared in-flight/settled fetch so every view
// awaits the same request.
let costRatesCache = null;
let costRatesPromise = null;

// costRatesReady resolves the rate table (null on any failure — rollups
// fail closed by rendering no cost). force re-fetches (the settings editor
// calls it after a save so the Factory/Flow/Metrics chips pick up new rates).
// A failed fetch drops the cached promise so later calls retry (a transient
// boot failure must not hide cost chips for the page lifetime), and cache
// writes are guarded against supersession (a slower in-flight fetch — e.g. a
// boot fetch overtaken by a forced re-fetch — must not clobber fresher rates).
function costRatesReady(force = false) {
  if (force || !costRatesPromise) {
    costRatesCache = null;
    const p = fetch("/api/settings/cost-rates")
      // Throw on non-OK so 5xx/502 responses take the same drop-and-retry
      // path as network errors; settling to null would stick for the page
      // lifetime and hide cost chips after a transient hub/proxy blip.
      .then((r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json(); })
      .then((j) => {
        if (costRatesPromise !== p) return costRatesCache;
        costRatesCache = j && j.success && j.cost_rates ? j.cost_rates : null;
        return costRatesCache;
      })
      .catch(() => {
        if (costRatesPromise === p) { costRatesCache = null; costRatesPromise = null; }
        return null;
      });
    costRatesPromise = p;
  }
  return costRatesPromise;
}

// costRatesFor resolves one model's rate entry: exact model-id match,
// else the reserved "default" key. Null when rates are unavailable.
function costRatesFor(rates, modelId) {
  if (!rates || !rates.models) return null;
  return rates.models[modelId] || rates.models.default || null;
}

// sessionModelId reads the pi model id off a session's model_config
// (mirroring metricsModelKey's modelId usage).
function sessionModelId(s) {
  const mc = s && s.model_config;
  return (mc && (mc.modelId || mc.model)) || "";
}

// sizePresetPodRequests mirrors the pkg/k8s sandboxResources size-preset pod
// requests (small/medium/large): the last-resort fallback for a session with
// no pod_requests stamp, no compute.defaultPodRequests entry, and an
// empty/unknown size. The size resolution mirrors sandboxResources too:
// analyst/planner kinds default to small, otherwise the toolchain picks
// medium for the compiled-toolchain set (NormalizeToolchain-equivalent
// matching), everything else small.
const SIZE_PRESET_POD_REQUESTS = {
  small: { cpu_millis: 1000, mem_bytes: 2 * 1073741824, ephemeral_bytes: 4 * 1073741824 },
  medium: { cpu_millis: 2000, mem_bytes: 4 * 1073741824, ephemeral_bytes: 8 * 1073741824 },
  large: { cpu_millis: 4000, mem_bytes: 8 * 1073741824, ephemeral_bytes: 8 * 1073741824 },
};

function sizePresetPodRequests(meta) {
  let size = String((meta && meta.size) || "").toLowerCase().trim();
  const kind = String((meta && meta.session_kind) || "");
  if (!size) {
    if (kind === "analyst" || kind === "planner") {
      size = "small";
    } else {
      const tc = String((meta && meta.toolchain) || "").toLowerCase().trim();
      const go = tc === "go" || tc.startsWith("go-") || tc.startsWith("golang-");
      const java17 = tc === "java17" || tc === "java-17" || tc === "java:17" || tc.startsWith("java-17.");
      const java21 = tc === "java21" || tc === "java" || tc === "java-21" || tc === "java:21" || tc.startsWith("java-21.");
      size = (tc === "golang" || go || tc === "rust" || tc.startsWith("rust-") || java17 || java21) ? "medium" : "small";
    }
  }
  return SIZE_PRESET_POD_REQUESTS[size] || SIZE_PRESET_POD_REQUESTS.small;
}

// resolvePodRequests resolves the pod resource requests a session is billed
// on (issue #914): the exact hub-stamped pod_requests → the #settings
// per-kind default (compute.defaultPodRequests[kind], then the reserved
// "default" kind key) → the size-preset fallback mirroring pkg/k8s
// sandboxResources.
function resolvePodRequests(meta, rates) {
  const stamped = meta && meta.pod_requests;
  if (stamped && typeof stamped === "object") return stamped;
  const dpr = rates && rates.compute && rates.compute.defaultPodRequests;
  if (dpr && typeof dpr === "object") {
    const kind = String((meta && meta.session_kind) || "");
    const entry = dpr[kind] || dpr.default;
    if (entry && typeof entry === "object") return entry;
  }
  return sizePresetPodRequests(meta);
}

// sessionPodLifetimeSec is the pod-running lifetime (seconds) a session's
// reservation is billed on (issue #914): the settled active_sec plus the
// currently open active interval for running sessions (now - resumed_at,
// falling back to started_at), with a legacy closed-session fallback to the
// started_at → ended_at span when active_sec is absent.
function sessionPodLifetimeSec(meta, nowMs) {
  if (!meta) return 0;
  let sec = Number(meta.active_sec) || 0;
  if (meta.running) {
    const start = Date.parse(String(meta.resumed_at || meta.started_at || ""));
    if (isFinite(start)) sec += Math.max(0, (nowMs - start) / 1000);
  }
  if (sec <= 0) {
    const end = Date.parse(String(meta.ended_at || ""));
    const st = Date.parse(String(meta.started_at || ""));
    if (isFinite(end) && isFinite(st)) sec = Math.max(0, (end - st) / 1000);
  }
  return sec;
}

// estimateSessionCost derives one session's LLM $ and Compute $ from the
// session's metadata and the rate table. Compute $ is the pod reservation
// bill (issue #914): the resolved pod resource requests × the pod-running
// lifetime — cpu cores × $/CPU-hr + mem GiB × $/GB-hr + ephemeral GiB ×
// $/eph-GB-hr — mirroring how GKE Autopilot bills the sandbox across every
// pod container (sidecars included). The telemetry-derived usage
// (resource_summary cpu_sec / peak_mem_bytes) survives only as the
// secondary utilization detail in the returned `util` block. Returns
// { llm, compute, total, util } or null when rates are unavailable or the
// session carries no costable data at all — no tokens map, no
// resource_summary, no pod_requests stamp, and no reservation lifetime. A
// session with a real reservation bill (lifetime > 0) always prices, so
// historical sessions with only a start/end span still surface their
// compute $; otherwise telemetry-less sessions contribute no chip instead
// of an all-zero "cost ~$0.00" rollup (issue #878 review).
function estimateSessionCost(s, rates, nowMs) {
  if (!rates || !rates.compute) return null;
  const meta = s && typeof s === "object" ? s : null;
  const t = (meta && meta.tokens) || {};
  const rs = meta && meta.resource_summary;
  const stamped = meta && meta.pod_requests;
  const hasTelemetry = Object.keys(t).length > 0 || !!(rs && Object.keys(rs).length) || !!stamped;
  const mr = costRatesFor(rates, meta ? sessionModelId(meta) : "");
  let llm = 0;
  if (mr) {
    llm = ((Number(t.input) || 0) * (Number(mr.input) || 0)
      + (Number(t.output) || 0) * (Number(mr.output) || 0)
      + (Number(t.cacheRead) || 0) * (Number(mr.cacheRead) || 0)
      + (Number(t.cacheWrite) || 0) * (Number(mr.cacheWrite) || 0)) / 1e6;
  }
  const cr = rates.compute;
  const req = resolvePodRequests(meta, rates);
  const lifetimeSec = sessionPodLifetimeSec(meta, nowMs === undefined ? Date.now() : nowMs);
  const hrs = lifetimeSec / 3600;
  const cores = (Number(req.cpu_millis) || 0) / 1000;
  const memGiB = (Number(req.mem_bytes) || 0) / 1073741824;
  const ephGiB = (Number(req.ephemeral_bytes) || 0) / 1073741824;
  const compute = (cores * (Number(cr.cpuPerHour) || 0)
    + memGiB * (Number(cr.gbPerHour) || 0)
    + ephGiB * (Number(cr.ephemeralGbPerHour) || 0)) * hrs;
  if (!hasTelemetry && !llm && !compute) return null;
  // Secondary utilization detail: measured usage vs the reservation the $ is
  // priced on, so both the actual bill and the telemetry lower bound stay
  // visible (tooltip via costUtilTitle).
  let util = null;
  if (lifetimeSec > 0 && ((Number(rs && rs.cpu_sec) || 0) > 0 || (Number(rs && rs.peak_mem_bytes) || 0) > 0)) {
    util = {
      cpuUsedSec: Number(rs && rs.cpu_sec) || 0,
      cpuReservedSec: cores * lifetimeSec,
      memUsedBytes: Number(rs && rs.peak_mem_bytes) || 0,
      memReservedBytes: memGiB * 1073741824,
    };
  }
  return { llm, compute, total: llm + compute, util };
}

// addCostUtil sums two utilization blocks so per-session details aggregate
// into the card/band/metrics rollups.
function addCostUtil(a, b) {
  if (!b) return a;
  if (!a) return b;
  return {
    cpuUsedSec: a.cpuUsedSec + b.cpuUsedSec,
    cpuReservedSec: a.cpuReservedSec + b.cpuReservedSec,
    memUsedBytes: a.memUsedBytes + b.memUsedBytes,
    memReservedBytes: a.memReservedBytes + b.memReservedBytes,
  };
}

// costUtilTitle renders a cost result's utilization detail as a tooltip
// string (null when there is no utilization data), keeping the telemetry
// lower bound visible next to the reservation bill: e.g. "Compute $ priced
// on the pod reservation × lifetime; CPU util 42% · peak RAM util 61%".
function costUtilTitle(e) {
  const u = e && e.util;
  if (!u) return null;
  const pct = (used, reserved) => reserved > 0 ? `${Math.round((used / reserved) * 100)}%` : "—";
  const parts = [];
  if (u.cpuReservedSec > 0) parts.push(`CPU util ${pct(u.cpuUsedSec, u.cpuReservedSec)}`);
  if (u.memReservedBytes > 0) parts.push(`peak RAM util ${pct(u.memUsedBytes, u.memReservedBytes)}`);
  if (!parts.length) return null;
  return `Compute $ priced on the pod reservation × pod lifetime; ${parts.join(" · ")} of the reservation used`;
}

// cardCostEstimate aggregates a board card's (task/card) sessions into one
// LLM $ / Compute $ rollup. `sessions` optionally overrides card.sessions
// (the board passes its already-archived-filtered visible session list).
// Null when no session carries costable data.
function cardCostEstimate(card, rates, sessions) {
  if (!rates) return null;
  let llm = 0, compute = 0, any = false, util = null;
  const list = sessions || (card && Array.isArray(card.sessions) ? card.sessions : []);
  for (const s of list) {
    const e = estimateSessionCost(s, rates);
    if (e) { any = true; llm += e.llm; compute += e.compute; util = addCostUtil(util, e.util); }
  }
  if (!any) return null;
  return { llm, compute, total: llm + compute, util };
}

// fmtCost formats a USD estimate: two decimals under $10, one under $100.
function fmtCost(v) {
  const n = Number(v);
  if (!isFinite(n)) return "?";
  if (n >= 100) return "$" + n.toFixed(0);
  if (n >= 10) return "$" + n.toFixed(1);
  return "$" + n.toFixed(2);
}

function applyView(view) {
  const factory = view === VIEWS.FACTORY;
  const metrics = view === VIEWS.METRICS;
  const flow = view === VIEWS.FLOW;
  const settings = view === VIEWS.SETTINGS;
  const readOnly = factory || metrics || flow || settings;
  $("#view-factory").classList.toggle("active", factory);
  $("#view-metrics").classList.toggle("active", metrics);
  $("#view-flow").classList.toggle("active", flow);
  $("#view-sessions").classList.toggle("active", !readOnly);
  // The narrow-viewport bubble + dropdown (issue #333) mirror the pill row:
  // same view state, repainted on every applyView (boot, setView, SSE
  // repaints) so both switcher variants never drift apart.
  $("#view-bubble-label").textContent = view;
  for (const v of Object.values(VIEWS)) {
    const item = $("#view-menu-" + v);
    // Issue #879: #view-menu-settings is gone (settings now lives in the
    // top-right #tb-menu); skip menu items the markup no longer carries.
    if (!item) continue;
    const on = view === v;
    item.classList.toggle("active", on);
    if (on) item.setAttribute("aria-current", "page");
    else item.removeAttribute("aria-current");
  }
  $("#board").hidden = !factory;
  $("#flow-view").hidden = !flow;
  $("#metrics").hidden = !metrics;
  $("#settings-view").hidden = !settings;
  if (settings && typeof renderSettings === "function") renderSettings();
  $("#scroll").hidden = readOnly;
  $("#bottom").hidden = readOnly;
  // The session sidebar only exists in the sessions view, and there it
  // honors the persisted collapse state (default: expanded).
  $("#btn-toggle-sidebar").hidden = readOnly;
  // The session header (name/badge/meta/actions) lives in the sessions pane,
  // below the constant topbar; it only belongs to the sessions view.
  $("#session-header").hidden = readOnly;
  // Issue #835: the Transcript | Drafts tab bar belongs to the sessions view
  // (like #session-header) and paints only for sessions with drafts.
  if (readOnly) $("#session-tabs").hidden = true;
  else paintSessionTabBar();
  // The + new button lives inside the sidebar head, so its visibility
  // follows #sidebar (sessions view only, honoring the collapse state).
  $("#sidebar").hidden = readOnly || store.get("sidebarCollapsed", false);
  if (readOnly) {
    // The board owns the view: hide any session-side banner/pill that was
    // already visible in the sessions view so it cannot leak over the board.
    $("#jump").hidden = true;
    $("#conn").hidden = true;
    $("#archive-banner").hidden = true;
    $("#busy-banner").hidden = true;
    // hideProvisionBanner (not just hidden=true) so the 500ms elapsed
    // repaint interval and any failed-state class/actions are cleaned up
    // when leaving the sessions view while a session is still starting.
    hideProvisionBanner();
    // The active tab in the view switcher already labels the view; keep the
    // topbar title empty so no redundant text competes with it.
    $("#tb-title").textContent = "";
    $("#tb-badge").hidden = true;
    $("#tb-meta").textContent = "";
    $("#tb-actions").textContent = "";
    stopMetricsPolling();
    hideMetricsChip();
    hideMetricsPopover();
  } else {
    $("#busy-banner").hidden = !busyTimer;
    if (H.currentMeta) {
      paintTopbar(H.currentMeta);
      // Restore the archive banner for sessions that require it (paused,
      // closed, automated non-active, or needs-attention); keep it hidden
      // otherwise. A starting session shows the provisioning banner instead
      // (returning from factory/metrics must not lose it — issue #350).
      const meta = H.currentMeta;
      if (meta.status === "starting") {
        $("#archive-banner").hidden = true;
        // Mirror selectSession: a session that flipped live→starting while a
        // read-only view was open keeps the (now stale) composer visible,
        // since applyView's read-only branch never hides #editor. Hide it so
        // no send path targets a pod that has not provisioned yet.
        $("#editor").hidden = true;
        showProvisionBanner();
      } else {
        hideProvisionBanner();
        // Mirror selectSession for the composer too (issue #350): returning
        // from factory/metrics with a live current session must unhide the
        // editor and restore any staged prompt into the composer.
        if (isLiveSession(meta)) {
          $("#editor").hidden = false;
          stagePromptIntoInput(H.currentId);
          // Mirror selectSession's deferred attach too: a session that was
          // starting while this view was open never opened a session
          // EventSource (and session_updated skips the sessions-view repaint
          // in a read-only view), so reattach the live stream on return or
          // the transcript/working indicator stay dead until re-selection.
          if (!H.es) connectActiveSession(H.currentId);
        } else {
          $("#editor").hidden = true;
        }
        // Mirror selectSession: the banner is hidden only for a live,
        // interactive, active session; every other state shows it.
        const showBanner = !(meta.running && meta.status === "active" && !isAutomatedSession(meta));
        if (showBanner) showArchiveBanner(meta);
        else $("#archive-banner").hidden = true;
      }
    } else {
      $("#archive-banner").hidden = true;
      $("#tb-title").textContent = "Select or create a session";
    }
  }
}

function setView(view, opts = {}) {
  const next = [VIEWS.FACTORY, VIEWS.METRICS, VIEWS.FLOW, VIEWS.SETTINGS].includes(view) ? view : VIEWS.SESSIONS;
  if (next === currentView()) return;
  // Any view transition supersedes in-flight board fetches (loadBoard
  // refetches and Load-more appends): a round trip back to the starting view
  // would otherwise satisfy those writers' entry snapshots again (issue
  // #711 review). Same-URL concurrent loadBoard refetches never go through
  // setView, so their last-wins allowance is untouched.
  invalidateBoardFetches();
  store.set("view", next);
  applyView(next);
  // Every in-app switch writes the destination view's canonical hash
  // (issue #756) so Back/Forward navigates between the views and
  // leaving the sessions view never leaves a stale #s/<id> fragment behind.
  // hashchange-driven switches pass { pushHash: false }: the browser already
  // created the history entry, and rewriting here would duplicate it.
  if (opts.pushHash !== false) writeViewHash(next);
  if (next === VIEWS.FACTORY || next === VIEWS.FLOW) {
    stopMetricsPolling();
    hideMetricsChip();
    hideMetricsPopover();
    // A pending #task/ deep link (e.g. a Slack link toasted by
    // warnTaskHashUnsupported while another view was active) stays in the
    // URL: apply it once the board payload has loaded so switching to a
    // board-family view actually opens the card (issue #515). loadBoard()
    // catches its own fetch errors, so this never rejects.
    void loadBoard().then(() => {
      if ((location.hash || "").startsWith("#task/")) applyBoardTaskHash();
    });
  } else if (next === VIEWS.METRICS) {
    stopMetricsPolling();
    hideMetricsChip();
    hideMetricsPopover();
    loadMetrics();
  } else if (next === VIEWS.SETTINGS) {
    // Settings is a viewless pane (no transcript, no session chrome): like
    // metrics it must stop session polling — and, critically, it must NOT fall
    // through to the !H.currentId restore or the H.currentId metrics-resume
    // branches below, which would reselect a session and rewrite the hash out
    // from under #settings (issue #877 review).
    stopMetricsPolling();
    hideMetricsChip();
    hideMetricsPopover();
  } else if (!H.currentId && H.sessions.size > 0) {
    // Factory boot skips session restore; re-establish it on the way back to
    // the sessions view so the UI matches the URL. (With zero sessions the
    // root stays blank — there is nothing to select.)
    void restoreInitialSession();
  } else if (H.currentId) {
    // Resume live metrics polling / the archived summary chip for the
    // already-selected session.
    stopMetricsPolling();
    if (isLiveSession(H.currentMeta)) startMetricsPolling();
    else paintFooter();
  }
}

// writeViewHash: the destination canonical hash for a view switch. A pending
// #task/ deep link is owned by the board-family views (issue #515): moving
// into factory/flow keeps it in the URL so loadBoard's deferred
// applyBoardTaskHash still opens the card; every other switch replaces it
// (including a stale #s/<id> when leaving the sessions view).
function writeViewHash(view) {
  const cur = (location.hash || "").replace(/^#/, "");
  if (cur.startsWith("task/") && (view === VIEWS.FACTORY || view === VIEWS.FLOW)) return;
  if (view === VIEWS.SESSIONS && H.currentId) { location.hash = "s/" + H.currentId; return; }
  // Switching to sessions with no session selected chains into
  // restoreInitialSession() (see setView), which selects the first session
  // and writes its "#s/<id>" hash. A bare "sessions" entry written here
  // would be superseded immediately, leaving a no-op Back entry behind
  // (issue #756 review): skip the write so the "s/<id>" entry is the only
  // one. With zero sessions no restore happens, so the canonical hash is
  // still written.
  if (view === VIEWS.SESSIONS && H.sessions.size > 0) return;
  location.hash = view === VIEWS.SESSIONS ? "sessions" : formatViewHash(view);
}

// App-level hashchange router (issue #756): app.js owns the single
// window.onhashchange slot (board.js used to hold it). It parses the hash,
// drives setView when the view segment changed (Back/Forward between views),
// and chains into board.js's handleBoardHashChange for #task/ Card Detail
// sync and the unsupported-link toast.
function handleAppHashChange() {
  const h = location.hash || "";
  const parsed = parseViewHash(h);
  if (parsed.task) {
    handleBoardHashChange();
    return;
  }
  // An explicit view segment outranks the store (Back/Forward semantics).
  // An empty or unrecognized hash (view:null) keeps the current view: neither
  // "" nor a bare "#" must yank a board/metrics view out of itself.
  if (h && parsed.view && parsed.view !== currentView()) setView(parsed.view, { pushHash: false });
  // An "#s/<id>" entry must select the session its hash names (issue #756
  // review): Back/Forward between session deep links lands here with the
  // view already on sessions (the reconciliation above is a no-op) — without
  // this the transcript/composer keep targeting the stale session while the
  // URL names another. selectSession() with claim===null bumps restoreClaim,
  // so an in-flight restoreInitialSession() cannot overwrite the hash-named
  // session, and any later explicit click still supersedes this one.
  if (parsed.sessionId) {
    // Issue #815: stage the drafts deep-link param before any reselection —
    // selectSession rewrites the hash and consumes the staged id once the
    // panel's drafts have loaded; for the already-selected session the panel
    // consumes it right away (a no-op until draftsReady).
    const wantDraft = String(parsed.params.draft || "");
    H.pendingDraftId = wantDraft;
    H.pendingDraftSession = String(parsed.sessionId || "");
    if (parsed.sessionId !== H.currentId) void selectSession(parsed.sessionId);
    else if (wantDraft) applyDraftSelection();
    else {
      // A bare "#s/<id>" hashchange on the already-selected session — the
      // Back navigation away from "#s/<id>?draft=t2" — explicitly deselects
      // (issue #815 review): the background-repaint path in
      // applyDraftSelection() must preserve the selection, so an explicit
      // hash landing WITHOUT a ?draft= param clears it here and repaints
      // without scrolling.
      H.pendingDraftSession = "";
      H.draftId = "";
      // Issue #835: the bare-hash landing also restores the Transcript tab.
      setSessionTab("transcript");
      renderDraftsPanel(false);
    }
  }
  // A hashchange landing on this view with query params (Back/Forward between
  // filter states, an edited URL, or a cross-view deep link like
  // "#flow?win=10") re-applies the params to the view's filter state (issue
  // #757); omitted params fall back to localStorage/defaults. The gate is
  // evaluated AFTER the reconciliation above — setView() makes
  // currentView() === parsed.view — so a cross-view switch renders the
  // destination with the deep-linked params: the module-eval parse in
  // board.js/flow.js/metrics.js only runs at page boot, so nothing else would
  // apply them for an in-page navigation. The appliers are no-ops when the
  // params already match the current filter state.
  if (parsed.view && parsed.view === currentView()) applyViewFilterParams(parsed.view, parsed.params);
  handleBoardHashChange();
}
window.onhashchange = handleAppHashChange;

$("#view-factory").onclick = () => setView(VIEWS.FACTORY);
$("#view-sessions").onclick = () => setView(VIEWS.SESSIONS);
$("#view-metrics").onclick = () => setView(VIEWS.METRICS);
$("#view-flow").onclick = () => setView(VIEWS.FLOW);

// Narrow-viewport compact switcher (issue #333): the bubble opens/closes the
// dropdown; menu items call the same setView() as the wide pill row and close
// the menu on selection. No second persistence path — the "view" store key,
// location.hash restore, and restoreInitialSession all keep working untouched.
function closeViewMenu() {
  $("#view-menu").hidden = true;
  $("#view-bubble").setAttribute("aria-expanded", "false");
}
$("#view-bubble").onclick = () => {
  const open = $("#view-menu").hidden;
  $("#view-menu").hidden = !open;
  $("#view-bubble").setAttribute("aria-expanded", open ? "true" : "false");
};
for (const [id, view] of [["#view-menu-factory", VIEWS.FACTORY], ["#view-menu-sessions", VIEWS.SESSIONS], ["#view-menu-metrics", VIEWS.METRICS], ["#view-menu-flow", VIEWS.FLOW]]) {
  $(id).onclick = () => { setView(view); closeViewMenu(); };
}
// Outside click closes the dropdown. Class-based closest() guards (issue #280
// FakeElement pattern); the bubble is excluded so its own toggle decides
// open/close rather than racing the mousedown close.
document.addEventListener("mousedown", (e) => {
  if ($("#view-menu").hidden) return;
  if (e.target.closest(".view-bubble") || e.target.closest(".view-menu")) return;
  closeViewMenu();
});

// Top-right utility/account dropdown (issue #879): one trigger replaces the
// former .tb-right strip (#tb-egress/#tb-events/#tb-theme/#tb-auth). The
// chips keep their ids so egress.js/k8sevents.js paint hooks stay untouched;
// they render as menu items now. Open/close mirrors the #view-menu pattern
// above: aria-expanded toggle on the trigger, outside-mousedown close, and
// the global Escape handler closes it before the streaming-abort branch.
function closeTbMenu() {
  $("#tb-menu").hidden = true;
  $("#tb-menu-btn").setAttribute("aria-expanded", "false");
}
$("#tb-menu-btn").onclick = () => {
  const open = $("#tb-menu").hidden;
  $("#tb-menu").hidden = !open;
  $("#tb-menu-btn").setAttribute("aria-expanded", open ? "true" : "false");
};
$("#tb-settings").onclick = () => { setView(VIEWS.SETTINGS); closeTbMenu(); };
document.addEventListener("mousedown", (e) => {
  if ($("#tb-menu").hidden) return;
  if (e.target.closest(".tb-menu-btn") || e.target.closest(".tb-menu")) return;
  closeTbMenu();
});
// Activating the other items opens their panel/modal (#tb-egress/#tb-events)
// or toggles the theme (#tb-theme) via handlers owned by egress.js/
// k8sevents.js/app.js; close the dropdown after their handler runs so the
// menu never lingers open (hidden=false) behind #modal-backdrop (both
// z-index 30) and Escape does not need a second press (#880 review).
// #tb-settings already closes itself in its own onclick.
for (const id of ["#tb-egress", "#tb-events", "#tb-theme"]) {
  const item = $(id);
  if (item) item.addEventListener("click", () => closeTbMenu());
}

// The trigger dot mirrors the egress/K8s-warning signals without touching
// egress.js/k8sevents.js: boot() wraps their paint entry points so every
// repaint (boot fetch, SSE refresh, modal poll) recomputes the dot from the
// chips' own hidden/has-pending/has-warnings state. hookUtilityChipPaints()
// then repaints once immediately: k8sevents.js fires its boot check at its
// own eval time (script 3 of 12), so a fetch resolving before boot() installs
// the wrappers would otherwise leave the dot stale until some later wrapped
// paint happens — which may never come in a browser (#880 review).
function updateTbMenuDot() {
  const dot = $("#tb-menu-dot");
  const egress = $("#tb-egress");
  const events = $("#tb-events");
  dot.hidden = !((!egress.hidden && egress.classList.contains("has-pending")) ||
    (!events.hidden && events.classList.contains("has-warnings")));
}
function hookUtilityChipPaints() {
  for (const name of ["paintEgressHeader", "k8sEventsPaintChip"]) {
    const fn = globalThis[name];
    // Issue #885: the hook used to no-op silently if a paint function was
    // renamed, scoped (e.g. a module/const declaration), or the zero-build
    // scripts ever got wrapped in a scope — quietly killing the trigger dot
    // signal. Warn loudly so the regression surfaces in the console, and
    // ui/app.test.mjs asserts both functions are wrapped after boot so a
    // future rename fails CI instead.
    if (typeof fn !== "function") {
      console.warn(`hookUtilityChipPaints: globalThis.${name} is not a function; #tb-menu trigger dot will not track it`);
      continue;
    }
    if (fn.__tbMenuHooked) continue;
    try {
      const wrapped = function (...args) {
        const r = fn.apply(this, args);
        updateTbMenuDot();
        return r;
      };
      wrapped.__tbMenuHooked = true;
      globalThis[name] = wrapped;
    } catch (err) {
      // Reassignment throws in strict mode for a non-writable data property
      // or an accessor property without a setter — surface that instead of
      // silently shipping the dot dead. (const/let lexical scoping lands in
      // the earlier typeof check above, not this catch block.)
      console.warn(`hookUtilityChipPaints: failed to wrap globalThis.${name}: ${err}`);
    }
  }
  // Sync the dot with the chips' current state now, not only on the next
  // wrapped repaint, so the initial state is always reflected.
  updateTbMenuDot();
}

// Collapse/expand the session sidebar (sessions view only); the state
// persists across view switches and reloads via the store wrapper.
$("#btn-toggle-sidebar").onclick = () => {
  const collapsed = !store.get("sidebarCollapsed", false);
  store.set("sidebarCollapsed", collapsed);
  $("#sidebar").hidden = collapsed;
};

// ---------------------------------------------------------------- session switching & archive mode

function disconnectSessionES() {
  if (H.es) { H.es.close(); H.es = null; }
  $("#conn").hidden = true;
  stopMetricsPolling();
  hideMetricsChip();
  hideMetricsPopover();
}

async function selectSession(id, force = false, claim = null) {
  if (!id) return;
  // Any selection that is not itself a pending restore supersedes it: bump the
  // claim so the restore's async continuation is discarded when it resolves.
  if (claim === null) restoreClaim++;
  if (!force && H.currentId === id && H.es) return;
  disconnectSessionES();
  hideProvisionBanner();
  // A genuine session switch drops the open-cell memory (bare ids are only
  // unique per session); re-selecting the same session keeps it, so
  // same-session transcript rebuilds still preserve open state.
  if (H.currentId !== id) {
    openCellKeys.clear(); liveToolCache.clear(); // issue #771: same per-session scoping as openCellKeys
    // Issue #815: drafts belong to the previous session — drop the panel rows
    // so a late load can never paint them over the new selection, and repaint
    // now: otherwise the stale rows stay clickable under the new session
    // until refreshDraftsPanel() resolves (its GET can be a full round trip).
    H.drafts = []; H.draftId = ""; H.draftsReady = false;
    // Issue #835: a session switch resets to the Transcript tab; a staged
    // ?draft= deep link re-activates the Drafts tab once the rows load.
    setSessionTab("transcript");
    renderDraftsPanel();
  }
  H.currentId = id;
  // Issue #815: preserve a staged "#s/<id>?draft=<task_id>" deep-link param
  // across the hash rewrite so the URL stays shareable while the panel's
  // drafts load; the panel resolves/clears it via applyDraftSelection(). The
  // staged id names the session it was staged for (pendingDraftSession): a
  // switch to any other session makes the param meaningless — drop it here so
  // the rewrite below cannot leak it into the new session's hash.
  if (H.pendingDraftId && H.pendingDraftSession !== id) {
    H.pendingDraftId = "";
    H.pendingDraftSession = "";
  }
  location.hash = "s/" + id + (H.pendingDraftId ? "?draft=" + encodeURIComponent(H.pendingDraftId) : "");
  S.state = null; S.stats = null; S.info = {}; S.dialogs = []; S.ext.status.clear();
  auditVerdict = null; auditLastAssistantText = ""; auditFirstUserText = "";
  setStreaming(false);
  clearTranscript();
  paintSidebar();

  const r = await fetch(`/api/sessions/${encodeURIComponent(id)}`);
  if (!r.ok) {
    notice("error", "Session not found");
    // Issue #815: the deep link names a session we could not load — drop the
    // staged draft (no panel can resolve it) and hide any stale rows.
    H.pendingDraftId = ""; H.pendingDraftSession = "";
    H.drafts = []; H.draftId = "";
    setSessionTab("transcript");
    renderDraftsPanel();
    return;
  }
  const meta = await r.json();
  // A pending restore whose claim was superseded must not overwrite the
  // explicit session the user just selected.
  if (claim !== null && claim !== restoreClaim) return;
  // A stale selection (superseded by a newer, explicit selectSession) must
  // not paint the topbar/transcript or connect an EventSource for the wrong
  // session.
  if (H.currentId !== id) return;
  H.currentMeta = meta;
  H.sessions.set(id, meta);
  paintSidebar();
  paintTopbar(meta);

  if (meta.status === "starting") {
    // Detached provisioning (issue #350): the pod is not up yet. Never touch
    // /s/{id}/* while starting (the hub proxy 409s) — the provision banner
    // carries the state, and the hub session_updated event attaches the
    // session (connectActiveSession) when it flips to active.
    $("#editor").hidden = true;
    $("#archive-banner").hidden = true;
    showProvisionBanner();
  } else if (meta.running && (meta.status === "active" || meta.status === "needs-attention")) {
    if (meta.status === "needs-attention") showArchiveBanner(meta);
    else $("#archive-banner").hidden = true;
    $("#editor").hidden = false;
    stagePromptIntoInput(id);
    connectActiveSession(id);
  } else {
    $("#editor").hidden = true;
    showArchiveBanner(meta);
    await loadArchivedTranscript(id);
  }
  stopMetricsPolling();
  if (isLiveSession(meta) && currentView() === VIEWS.SESSIONS) startMetricsPolling();
  else paintMetricsChip();
  paintFooter();
  // Issue #815: load the drafts panel (TaskStore rows or transcript markers)
  // and consume any staged draft deep link once the rows have loaded.
  void refreshDraftsPanel();
}

// ---------------------------------------------------------------- issue drafts panel (issue #815)

// Issue #815: read-only issue-drafts panel for the sessions view. Drafts
// originate in planner sessions: TaskStore rows (create_draft / update_draft /
// list_drafts / abandon_draft MCP tools, issue #699) first, falling back to
// the transcript's marked <!-- BEGIN issue-draft --> blocks for zero-task
// (legacy) sessions. The panel is display-only — the edit/submit flows stay
// on their board-card and topbar paths — and every task-backed draft is
// deep-linkable via "#s/<session_id>?draft=<task_id>".

// panelDraftFromTask maps a GET /api/sessions/{id}/tasks row (state.Task
// JSON) onto the panel row shape, including the lifted external dependency
// lines that taskToDraft (the Submit modal's shape) does not carry.
function panelDraftFromTask(task) {
  const t = task || {};
  return {
    id: String(t.id || ""),
    taskId: String(t.id || ""),
    title: String(t.title || ""),
    body: String(t.body || ""),
    status: String(t.status || "draft"),
    externalRef: t.external_ref || null,
    dependsOnTaskIds: Array.isArray(t.depends_on_task_ids) ? t.depends_on_task_ids.map(String).filter(Boolean) : [],
    externalDependsOn: Array.isArray(t.external_depends_on) ? t.external_depends_on.map(String).filter(Boolean) : [],
  };
}

// loadSessionDrafts resolves the panel's draft list for one session: the
// planner's cached TaskStore rows (the same TTL-cached
// GET /api/sessions/{id}/tasks read the board chips use, issue #734) when
// non-empty, else the transcript marked-block fallback. Sessions of other
// kinds never originate drafts, so the panel skips the reads for them. [] on
// any failure (fail-closed, read-only surface).
async function loadSessionDrafts(sessionId) {
  const sid = String(sessionId || "");
  if (!sid) return [];
  const meta = H.sessions.get(sid);
  if (String((meta && meta.session_kind) || "") !== "planner") return [];
  try {
    let rows = null;
    if (typeof fetchTaskSummaries === "function") rows = await fetchTaskSummaries(sid);
    if (Array.isArray(rows) && rows.length) return rows.map(panelDraftFromTask);
    // Zero-task session: transcript draft-marker fallback (same parse the
    // Submit modal uses for legacy sessions).
    const r = await fetch(`/api/sessions/${encodeURIComponent(sid)}/transcript`);
    if (!r.ok) return [];
    const data = await r.json();
    const msgs = data && Array.isArray(data.messages) ? data.messages : [];
    return typeof extractIssueDrafts === "function" ? extractIssueDrafts(msgs) : [];
  } catch (_) { return []; }
}

// resolveDraftSelection (pure, issue #815): the draft id a deep link selects.
// A known id selects it; a stale/unknown id degrades to the first draft (no
// error toast); no requested id selects nothing.
function resolveDraftSelection(drafts, wantId) {
  const list = Array.isArray(drafts) ? drafts : [];
  if (!list.length) return "";
  const want = String(wantId || "");
  if (!want) return "";
  for (const d of list) if (String(d.id || "") === want) return want;
  return String(list[0].id || "");
}

// draftDependsLabels: a draft's "Depends on" targets — the hub-lifted
// external lines first, then native dependency task ids resolved to their
// panel titles (falling back to the raw id for out-of-panel tasks).
function draftDependsLabels(draft, byId) {
  const d = draft || {};
  const out = [];
  for (const dep of d.externalDependsOn || []) out.push(String(dep));
  for (const id of d.dependsOnTaskIds || []) {
    const dep = byId.get(String(id));
    out.push((dep && (dep.title || String(id))) || String(id));
  }
  return out;
}

// draftExternalRef maps a panel draft's external_ref onto the submitted
// link: { url, label } when it has a URL, else null (unsubmitted drafts and
// refs without a URL are not linkable). board.js's taskChipRefLabel supplies
// the "issue #N, PR #M" wording.
function draftExternalRef(draft) {
  const ref = draft && draft.externalRef;
  if (!ref || !ref.url) return null;
  const label = typeof taskChipRefLabel === "function" ? taskChipRefLabel({ external_ref: ref }) : "";
  return { url: String(ref.url), label: label || String(ref.url) };
}

// paintSessionTabBar / setSessionTab (issue #835): the sessions view switches
// between the transcript and the drafts panel with a compact Transcript |
// Drafts (N) tab bar under the session header. paintSessionTabBar repaints
// the bar from H.drafts — hidden entirely with zero drafts, so non-planner
// and zero-draft sessions see no tab bar — and setSessionTab flips the active
// surface: Drafts hides #transcript/#working/#jump and shows #drafts-panel in
// full view; Transcript restores the normal transcript layout.
function paintSessionTabBar() {
  const tabs = $("#session-tabs");
  if (!tabs) return;
  const n = (Array.isArray(H.drafts) ? H.drafts : []).filter((d) => d && (d.title || d.body)).length;
  // Zero drafts cannot hold the Drafts tab: route the downgrade through
  // setSessionTab so the transcript/#working surfaces flip back visible
  // (a bare H.tab rewrite would strand the view on an all-hidden pane).
  // No recursion: setSessionTab re-enters here with H.tab already "transcript".
  if (H.tab === "drafts" && !n) { setSessionTab("transcript"); return; }
  tabs.hidden = !n;
  const onDrafts = H.tab === "drafts";
  const d = $("#tab-drafts");
  if (d) d.textContent = "Drafts (" + n + ")";
  $("#tab-transcript").classList.toggle("active", !onDrafts);
  $("#tab-drafts").classList.toggle("active", onDrafts);
}

function setSessionTab(tab) {
  H.tab = tab === "drafts" ? "drafts" : "transcript";
  paintSessionTabBar();
  const onDrafts = H.tab === "drafts";
  // Issue #841: remember whether the transcript was hidden before this flip.
  // Only a flip that just made it visible re-evaluates auto-scroll — the
  // boot/session-switch path (setSessionTab("transcript") with the
  // transcript already shown) must not fight renderTranscript's own reset.
  const wasHidden = $("#transcript").hidden;
  $("#transcript").hidden = onDrafts;
  $("#working").hidden = onDrafts || !S.streaming;
  // The jump pill belongs to transcript auto-scroll (gated on the active tab
  // in afterContent()); hide it whenever the tab flips.
  $("#jump").hidden = true;
  const panel = $("#drafts-panel");
  if (panel) panel.hidden = !onDrafts;
  // Issue #841: content streamed while the Drafts tab was active left the
  // transcript at a stale scroll position with no #jump pill. Re-evaluate
  // once the transcript is visible again: H.tab is already updated and
  // afterContent() is tab-gated, so stick=true snaps back to the bottom and
  // stick=false surfaces the pill. The Drafts direction needs nothing —
  // scrollToSelected owns that scroll.
  if (!onDrafts && wasHidden) afterContent();
}

$("#tab-transcript").onclick = () => {
  setSessionTab("transcript");
  // Leaving the Drafts tab drops ?draft= from the URL without a history
  // entry (replaceState, the same mirror selectDraft uses) so the Back stack
  // is not spammed with tab churn.
  if (H.currentId) {
    try { history.replaceState(null, "", "#s/" + H.currentId); } catch (_) { /* URL mirroring is best-effort */ }
  }
};
$("#tab-drafts").onclick = () => setSessionTab("drafts");

// renderDraftsPanel repaints #drafts-panel from H.drafts: one row per draft
// (title, taskchip status, Depends-on line, full sanitized body via
// renderMarkdown). Abandoned rows render dimmed; the selected row (H.draftId)
// gets the accent edge; submitted rows link to the created issue/PR. With no
// drafts the panel hides, and with drafts the panel paints only on the Drafts
// tab (issue #835). scrollToSelected scrolls the selected row into
// view (deep-link/click paths only — SSE-driven repaints must not jump).
function renderDraftsPanel(scrollToSelected = false) {
  const panel = $("#drafts-panel");
  const list = $("#drafts-list");
  if (!panel || !list) return;
  list.textContent = "";
  const drafts = (Array.isArray(H.drafts) ? H.drafts : []).filter((d) => d && (d.title || d.body));
  // Issue #835: the tab bar paints from the same draft set as the panel.
  paintSessionTabBar();
  if (!drafts.length) { panel.hidden = true; return; }
  panel.hidden = H.tab !== "drafts";
  const byId = new Map();
  for (const d of drafts) if (d.id) byId.set(String(d.id), d);
  for (const d of drafts) {
    const abandoned = String(d.status || "") === "abandoned";
    const selected = !!d.id && d.id === H.draftId;
    const row = el("article", "draft-row" + (abandoned ? " abandoned" : "") + (selected ? " selected" : ""));
    if (d.id) row.setAttribute("data-draft-id", String(d.id));
    const head = el("div", "draft-row-head");
    head.append(el("span", "draft-title", d.title || "(untitled draft)"));
    // Task-backed rows reuse the board's taskchip status pill (issue #734).
    if (d.taskId && typeof makeTaskStatusChip === "function") {
      head.append(makeTaskStatusChip({ status: d.status, external_ref: d.externalRef }));
    }
    const ref = draftExternalRef(d);
    if (ref) {
      const a = el("a", "draft-ref", ref.label);
      a.href = ref.url;
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      head.append(a);
    }
    row.append(head);
    const deps = draftDependsLabels(d, byId);
    if (deps.length) row.append(el("div", "draft-deps", "Depends on: " + deps.join(", ")));
    const bodyEl = el("div", "draft-body");
    renderMarkdown(bodyEl, d.body || "");
    row.append(bodyEl);
    row.onclick = () => selectDraft(String(d.id || ""));
    list.append(row);
  }
  if (scrollToSelected && H.draftId) {
    for (const c of list.children || []) {
      if (c && typeof c.getAttribute === "function" && c.getAttribute("data-draft-id") === H.draftId) {
        // Fake-DOM harnesses (ui/app.test.mjs) have no scrollIntoView.
        if (typeof c.scrollIntoView === "function") c.scrollIntoView({ block: "start" });
        break;
      }
    }
  }
}

// selectDraft: an in-app panel selection — highlight the row and mirror the
// selection into the URL via replaceState (selection churn must not spam the
// Back stack), so the current draft is copy-shareable as
// "#s/<id>?draft=<task_id>".
function selectDraft(draftId) {
  const id = String(draftId || "");
  if (!id) return;
  const found = (Array.isArray(H.drafts) ? H.drafts : []).some((d) => String(d.id || "") === id);
  if (!found) return;
  H.pendingDraftId = ""; H.pendingDraftSession = "";
  H.draftId = id;
  renderDraftsPanel(true);
  if (H.currentId) {
    try {
      history.replaceState(null, "", "#s/" + H.currentId + "?draft=" + encodeURIComponent(id));
    } catch (_) { /* URL mirroring is best-effort */ }
  }
}

// applyDraftSelection reconciles the panel's selection with its loaded rows
// and repaints. A no-op until the session's drafts have loaded (draftsReady),
// so the staged id survives selectSession's own hash rewrite and any
// intermediate hashchange. Two modes (issue #815 review):
// - Explicit deep link (pendingDraftId staged): resolve the requested id
//   against the rows and repaint WITH scroll — the deep-link/click path may
//   jump the panel to the selected row.
// - Background repaint (no staged deep link — an SSE session_updated repaint
//   or a submit-invalidation refresh): preserve H.draftId while its row still
//   exists (clearing it only when the row vanished) and repaint WITHOUT scroll,
//   so background repaints never wipe the selection or jump the scroll.
function applyDraftSelection() {
  if (!H.draftsReady) return;
  const want = String(H.pendingDraftId || "");
  if (want) {
    H.pendingDraftId = ""; H.pendingDraftSession = "";
    H.draftId = resolveDraftSelection(H.drafts, want);
    // Issue #835: an explicit ?draft= deep link lands on the Drafts tab
    // (setSessionTab falls back to the transcript when there are no rows).
    setSessionTab("drafts");
    renderDraftsPanel(true);
    return;
  }
  if (H.draftId) {
    const rows = Array.isArray(H.drafts) ? H.drafts : [];
    if (!rows.some((d) => d && String(d.id || "") === H.draftId)) H.draftId = "";
  }
  renderDraftsPanel(false);
}

// refreshDraftsPanel loads the current session's drafts (planner sessions
// only — see loadSessionDrafts) and consumes any staged deep-link draft.
async function refreshDraftsPanel() {
  const id = H.currentId;
  if (!id) return;
  H.draftsReady = false;
  const drafts = await loadSessionDrafts(id);
  // The user may have switched sessions while the load was in flight; a
  // stale response must not paint the panel for the new selection.
  if (H.currentId !== id) return;
  H.drafts = Array.isArray(drafts) ? drafts : [];
  H.draftsReady = true;
  // Key the SSE repaint hook (maybeRefreshDraftsPanel) off the session meta
  // these rows were read against, so a session_updated event carrying the
  // same updated_at cannot trigger a redundant panel refetch.
  H.draftsKey = String(((H.sessions.get(id) || {}).updated_at) || "");
  applyDraftSelection();
}

// maybeRefreshDraftsPanel is the SSE hook for mid-run planner draft edits
// (issue #815 review): the planner's create_draft / update_draft / abandon_draft
// MCP tools change the panel's rows without going through selectSession or
// invalidateTaskSummaries, and the hub surfaces them only via the session
// flush's session_updated event. Keyed on the session's updated_at —
// mirroring board.js's plannerDraftCountCache — so repeated flush events
// with the same timestamp (and non-planner sessions, other views, or other
// selections) never refetch the panel.
function maybeRefreshDraftsPanel(session) {
  const s = session || {};
  if (String(s.session_id || "") !== String(H.currentId || "")) return;
  if (currentView() !== VIEWS.SESSIONS) return;
  if (String(s.session_kind || "") !== "planner") return;
  const key = String(s.updated_at || "");
  if (!key || key === H.draftsKey) return;
  H.draftsKey = key;
  void refreshDraftsPanel();
}

// terminalOutcome(s) renders a session's archive-reported terminal outcome
// (error reason + exit code) for display, or null when the session reports
// neither. `full` is the tooltip/popover text; `short` is a chip-safe
// 48-char truncation (never truncate `full` — it always goes into titles).
function terminalOutcome(s) {
  if (!s) return null;
  const reason = s.error ? String(s.error) : "";
  const code = Number(s.exit_code || 0);
  if (!reason && !code) return null;
  let full = "";
  if (reason) full = `error · ${reason}`;
  if (code) full += full ? ` (exit ${code})` : `exit ${code}`;
  const short = full.length > 48 ? full.slice(0, 48) + "…" : full;
  return { short, full };
}

// Issue #501 + #953: a review/suggest session that completed by requesting
// changes (verdict "REQUEST_CHANGES" — archived GitHub review-event spelling
// — or the board's derived "changes_requested") or by leaving comments
// (verdict "COMMENT", the normal GitHub review-event spelling) is an
// on-purpose, successful review outcome, not a failure. terminalVerdict(s)
// classifies those sessions: it returns "changes_requested" or "commented"
// only when terminalOutcome(s) is non-null AND the session kind is
// review/suggest AND the archive-reported verdict matches (case-insensitive;
// "-"/spaces normalized to "_"). Any other kind (the planner reuses
// `verdict` for READY/HOLD audits), an absent/unrecognized verdict, or a
// failure with no verdict stays null — real errors keep the red "error"
// badge.
function terminalVerdict(s) {
  if (!s || !terminalOutcome(s)) return null;
  const kind = String(s.session_kind || "");
  if (kind !== "review" && kind !== "suggest") return null;
  const v = String(s.verdict || "").trim().toLowerCase().replace(/[-\s]+/g, "_");
  // Accept both spellings: archives carry GitHub review-event
  // "REQUEST_CHANGES" (normalizes to "request_changes"); "changes_requested"
  // only exists for the board card's derived review_state. Issue #953:
  // comment-only reviews archive as "COMMENT" ("commented" tolerated).
  if (v === "changes_requested" || v === "request_changes") return "changes_requested";
  if (v === "comment" || v === "commented") return "commented";
  return null;
}

// Issue #953: shared badge label for recognized review verdicts so the
// topbar/sidebar/board-pill surfaces agree: changes-requested verdicts read
// "changes", comment verdicts read "commented".
function reviewVerdictLabel(v) {
  return v === "commented" ? "commented" : "changes";
}

function paintTopbar(meta) {
  $("#tb-title").textContent = meta.session_name || meta.session_id.slice(0, 8);
  const badge = $("#tb-badge");
  badge.hidden = false;
  const out = terminalOutcome(meta);
  const changes = out ? terminalVerdict(meta) : null;
  if (out) {
    // Issue #501 + #953: completed-with-findings reviews read "changes"
    // and comment-only reviews read "commented" (warn), not a red "error";
    // the tooltip keeps the full outcome text.
    badge.className = changes ? "badge warn" : "badge fail";
    badge.textContent = changes ? reviewVerdictLabel(changes) : "error";
    badge.title = out.full;
  } else {
    badge.className = "badge " + (meta.status || "paused");
    badge.textContent = meta.status || "paused";
    // #tb-badge is a singleton reused across sessions: clear the outcome
    // tooltip set on the terminal path so a healthy session shows no stale
    // failure text (mirrors the tbMeta.title reset below).
    badge.title = "";
  }
  const tbMeta = $("#tb-meta");
  const metaParts = [meta.repo, meta.branch, meta.toolchain].filter(Boolean);
  if (out) metaParts.push(out.short);
  tbMeta.textContent = metaParts.join(" · ");
  tbMeta.title = out ? out.full : "";
  // Issue #501 + #953: match the badge — review-outcome sessions get warn
  // styling in the meta line, not the red error color.
  tbMeta.className = out ? (changes ? "dim warn" : "dim err") : "dim";

  const acts = $("#tb-actions");
  acts.textContent = "";
  // Show the rescued WIP patch as a downloadable link whenever one was recorded.
  if (meta.has_wip_patch) {
    const patchLink = el("a", "badge wip-badge", "WIP Patch");
    patchLink.href = `/api/sessions/${encodeURIComponent(meta.session_id)}/patch`;
    patchLink.download = "wip.patch";
    patchLink.title = meta.wip_patch_base_sha
      ? `WIP patch recorded (base ${meta.wip_patch_base_sha.slice(0, 12)})`
      : "WIP patch";
    acts.append(patchLink);
  }
  const isInteractive = !meta.session_kind || meta.session_kind === "interactive";
  if (isInteractive && meta.status !== "closed") {
    const prBtn = el("button", "btn", meta.pr_number ? `PR #${meta.pr_number}` : "Link PR");
    prBtn.title = "Link a GitHub PR number for review wake-up polling";
    prBtn.onclick = async () => {
      const val = window.prompt("GitHub PR number (0 to unlink):", meta.pr_number ? String(meta.pr_number) : "");
      if (val === null) return;
      const trimmed = val.trim();
      if (!/^\d+$/.test(trimmed)) {
        notice("error", "PR number must be a non-negative integer (0 to unlink)");
        return;
      }
      await updateSessionSettings(meta.session_id, { pr_number: parseInt(trimmed, 10) });
    };
    const polSel = el("select", "btn");
    polSel.title = "PR review wake-up policy";
    for (const opt of ["evaluate-and-stage", "auto-push", "off"]) {
      const o = el("option", "", opt);
      o.value = opt;
      if ((meta.wake_policy || "evaluate-and-stage") === opt) o.selected = true;
      polSel.append(o);
    }
    polSel.onchange = () => updateSessionSettings(meta.session_id, { wake_policy: polSel.value });
    acts.append(prBtn, polSel);
  }
  if (canWriteGitHub && String(meta.session_kind || "") === "planner") {
    const submitBtn = el("button", "btn primary", "Submit as Issue");
    submitBtn.title = "Submit this plan as a GitHub issue and stitch it into the factory card";
    submitBtn.onclick = () => { void openSubmitIssueModal(meta.session_id, meta.repo); };
    acts.append(submitBtn);
    updatePlannerSubmitLabel(submitBtn, meta.session_id, meta.updated_at);
    // Pre-release Audit READY verdict (issue #288): offer to cut the release.
    if (auditVerdict === "READY") {
      const cutBtn = el("button", "btn primary", "Cut release");
      cutBtn.title = "Pre-release audit verdict is READY — create the GitHub release";
      cutBtn.onclick = () => { void openCutReleaseModal(meta.session_id, meta.repo); };
      acts.append(cutBtn);
    }
  }
  const isIssueLinkKind = !meta.session_kind || meta.session_kind === "interactive" || meta.session_kind === "planner";
  if (isIssueLinkKind) {
    const issueInput = el("input", "tb-issue-num-input");
    issueInput.type = "number";
    issueInput.min = "0";
    issueInput.step = "1";
    issueInput.placeholder = "Issue #";
    issueInput.title = "GitHub issue number to link this session to (0 to unlink)";
    issueInput.value = Number(meta.issue_number) > 0 ? String(meta.issue_number) : "";
    const linkIssueBtn = el("button", "btn", Number(meta.issue_number) > 0 ? `Issue #${meta.issue_number}` : "Link Issue");
    linkIssueBtn.title = "Link this session to a GitHub issue (0 to unlink)";
    const linkIssue = async () => {
      const trimmed = String(issueInput.value == null ? "" : issueInput.value).trim();
      if (!/^\d+$/.test(trimmed)) {
        notice("error", "Issue number must be a non-negative integer (0 to unlink)");
        return;
      }
      await updateSessionSettings(meta.session_id, { issue_number: parseInt(trimmed, 10) });
    };
    linkIssueBtn.onclick = () => { void linkIssue(); };
    issueInput.addEventListener("keydown", (e) => {
      if (e && e.key === "Enter") { e.preventDefault(); void linkIssue(); }
    });
    acts.append(issueInput, linkIssueBtn);
  }
  if (meta.running && (meta.status === "active" || meta.status === "needs-attention")) {
    const pauseBtn = el("button", "btn", "Pause");
    pauseBtn.onclick = () => pauseCurrentSession();
    const closeBtn = el("button", "btn danger", "Close");
    closeBtn.onclick = () => closeCurrentSession();
    acts.append(pauseBtn, closeBtn);
  } else if (!isAutomatedSession(meta) && (meta.status === "paused" || meta.status === "needs-attention")) {
    const rejoinBtn = el("button", "btn primary", "Rejoin");
    rejoinBtn.onclick = () => rejoinSession(meta.session_id);
    const closeBtn = el("button", "btn danger", "Close");
    closeBtn.onclick = () => closeSessionById(meta.session_id);
    acts.append(rejoinBtn, closeBtn);
  } else if (meta.status === "closed") {
    const forkBtn = el("button", "btn primary", "Fork");
    forkBtn.onclick = () => openForkModal(meta);
    acts.append(forkBtn);
  }
  // Cancel run for an active automated CI session (issue #294). The click
  // handler locks the button optimistically (disabled "Cancelling…" and a
  // cancellingSessions entry, synchronously before the await) so a double-
  // click cannot re-POST /cancel while the first request is in flight — the
  // same pattern the board card timeline uses. The lock persists until
  // session_updated flips the session to closed (the closed → Fork repaint
  // above replaces it), the lock timeout releases it, or a failed request
  // reverts it to a retryable "Cancel run".
  if (canCancelAutomatedRun(meta)) {
    const cancelling = cancellingSessions.has(meta.session_id);
    const cancelBtn = el("button", "btn danger", cancelling ? "Cancelling…" : "Cancel run");
    cancelBtn.disabled = cancelling;
    cancelBtn.title = `Cancel the GitHub Actions run #${meta.run_id} backing this session`;
    cancelBtn.onclick = async () => {
      if (!window.confirm(`Cancel GitHub Actions run #${meta.run_id} on ${meta.repo}?`)) return;
      cancellingSessions.add(meta.session_id);
      cancelBtn.disabled = true;
      cancelBtn.textContent = "Cancelling…";
      const ok = await cancelAutomatedSession(meta.session_id, meta.run_id);
      if (!ok) {
        // Rejected request: release the optimistic lock and restore the
        // retryable label (cancelAutomatedSession toasts the hub message).
        cancellingSessions.delete(meta.session_id);
        cancelBtn.disabled = false;
        cancelBtn.textContent = "Cancel run";
      }
    };
    acts.append(cancelBtn);
  }
}

async function updateSessionSettings(id, patch) {
  const r = await fetch(`/api/sessions/${encodeURIComponent(id)}/settings`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(patch),
  });
  if (!r.ok) { notice("error", "failed to update session settings"); return; }
  const updated = await r.json();
  H.sessions.set(id, updated);
  if (H.currentId === id) { H.currentMeta = updated; paintTopbar(updated); }
  paintSidebar();
  if (isBoardFamilyView()) void loadBoard();
}

// fmtEndedAt renders an ISO timestamp as a human-readable UTC date/time
// ("2026-01-02 15:04"); unparsable values fall back to the raw string.
function fmtEndedAt(iso) {
  const d = new Date(iso);
  if (isNaN(d.getTime())) return String(iso);
  return d.toISOString().slice(0, 16).replace("T", " ");
}

function showArchiveBanner(meta) {
  const banner = $("#archive-banner");
  banner.hidden = false;
  // Issue #501 + #953: review-outcome sessions (changes-requested or
  // comment-only) are not failures — keep the banner neutral and word it as
  // a review outcome (metrics.js chip/popover route through terminalVerdict
  // for the same reason).
  const changes = terminalVerdict(meta);
  if (meta.status === "closed" && terminalOutcome(meta) && !changes) banner.classList.add("failed");
  else banner.classList.remove("failed");
  const automated = isAutomatedSession(meta);
  if (automated && meta.status === "active") {
    $("#archive-msg").textContent = "Live CI session (read-only — updates automatically).";
  } else if (meta.status === "closed") {
    const out = terminalOutcome(meta);
    if (out) {
      const extras = [];
      if (meta.ended_at) extras.push(`ended ${fmtEndedAt(meta.ended_at)}`);
      if (meta.end_reason) extras.push(`reason: ${meta.end_reason}`);
      const tail = extras.length ? ` · ${extras.join(" · ")}` : "";
      const label = changes
        ? (changes === "commented" ? "Archived review completed with comments" : "Archived review requested changes")
        : "Archived session failed";
      $("#archive-msg").textContent = `${label}: ${out.full}${tail}. Fork to continue in a new session.`;
    } else {
      $("#archive-msg").textContent = "Read-only archived session (0 running daemons). Fork to continue in a new session.";
    }
  } else if (automated) {
    $("#archive-msg").textContent = `Automated CI session is ${meta.status} (0 running daemons). Fork to continue in a new session.`;
  } else if (meta.status === "needs-attention") {
    $("#archive-msg").textContent = meta.wake_summary || "PR review wake-up completed — review staged changes before pushing.";
  } else {
    $("#archive-msg").textContent = `Session is ${meta.status} (0 running daemons). Rejoin to restore workspace & continue.`;
  }
  const acts = $("#archive-actions");
  acts.textContent = "";
  if (meta.last_review_session_id && H.sessions.has(meta.last_review_session_id)) {
    const revBtn = el("button", "btn", "View CI Review");
    revBtn.onclick = () => selectSession(meta.last_review_session_id, true);
    acts.append(revBtn);
  }
  if (meta.status === "closed" || automated) {
    const b = el("button", "btn primary", "Fork Session");
    b.onclick = () => openForkModal(meta);
    acts.append(b);
  } else if (!meta.running && (!meta.session_kind || meta.session_kind === "interactive" || meta.session_kind === "analyst" || meta.session_kind === "planner")) {
    const b = el("button", "btn primary", "Rejoin Session");
    b.onclick = () => rejoinSession(meta.session_id);
    acts.append(b);
  }
}

// Issue #770: message count of the last full-snapshot render per session,
// recorded by renderTranscriptMessages. refreshAutomatedTranscript uses it
// to skip a rebuild whose archive snapshot is strictly SHORTER than the
// rendered view: the archived JSONL can lag the live render by a flush, and
// a staler shorter snapshot must not regress the transcript.
const renderedTranscriptCounts = new Map();

// firstPre returns the first <pre> child of a container (tool-body output).
function firstPre(container) {
  if (!container) return null;
  for (const c of container.children) if (c && c.tagName === "PRE") return c;
  return null;
}

// renderTranscriptMessages repaints the transcript from `msgs`. History push
// side effects (S.history) are rolled back so repeated refreshes of a live
// session do not accumulate duplicate entries.
function renderTranscriptMessages(msgs) {
  renderedTranscriptCounts.set(H.currentId, msgs.length);
  // Issue #770: preserve per-tool-body scroll offsets across the rebuild so
  // an open output pane does not jump back to the top on each refresh.
  const savedScroll = new Map();
  for (const [id, t] of T.tools) {
    const pre = firstPre(t.body);
    if (pre && pre.scrollTop) savedScroll.set(id, pre.scrollTop);
  }
  clearTranscript();
  const prevHistoryLen = S.history.length;
  for (const m of msgs) historyMessage(m);
  S.history.length = prevHistoryLen;
  for (const [id, t] of T.tools) {
    const top = savedScroll.get(id);
    if (top != null) {
      const pre = firstPre(t.body);
      if (pre) pre.scrollTop = top;
    }
  }
  if (!msgs.length) {
    T.root.append(el("div", "empty", "No messages recorded in this session yet."));
  }
}

// Monotonic per-session sequence guards: every transcript fetch for a
// session is stamped at issue time, and a response is rendered only if no
// newer fetch for the same session has been issued since. Together with the
// H.currentId re-check this covers both cross-session switches and
// out-of-order resolution of back-to-back fetches for the same session.
const transcriptFetchSeq = new Map();
function nextTranscriptSeq(id) {
  const seq = (transcriptFetchSeq.get(id) || 0) + 1;
  transcriptFetchSeq.set(id, seq);
  return seq;
}
function isLatestTranscriptSeq(id, seq) {
  return transcriptFetchSeq.get(id) === seq;
}

async function loadArchivedTranscript(id) {
  const seq = nextTranscriptSeq(id);
  const r = await fetch(`/api/sessions/${encodeURIComponent(id)}/transcript`);
  // The user may have switched sessions while the fetch was in flight;
  // a stale response must not render into the current session.
  if (H.currentId !== id) return;
  if (!isLatestTranscriptSeq(id, seq)) return;
  if (!r.ok) { notice("error", "Failed to load transcript"); return; }
  const data = await r.json();
  if (H.currentId !== id) return;
  if (!isLatestTranscriptSeq(id, seq)) return;
  const messages = data.messages || [];
  renderTranscriptMessages(messages);
  // Closed/paused sessions never connect an EventSource, so resyncActive
  // never runs for them; re-derive the audit verdict trackers from the
  // archived transcript here (same derivation as resyncActive) so reopening
  // a prior READY audit session still surfaces the "Cut release"
  // affordance (issue #314). The Cut release flow posts to board endpoints,
  // not session cmds, so it works on closed sessions too.
  auditVerdict = null; auditLastAssistantText = ""; auditFirstUserText = "";
  for (const m of messages) {
    if (m.role === "assistant") auditLastAssistantText = textOf(m.content);
    else if (m.role === "user" && !auditFirstUserText) auditFirstUserText = textOf(m.content);
  }
  maybeRecordAuditVerdict();
  stick = true;
  afterContent();
}

// hasTranscriptSelection reports whether the user has a non-collapsed text
// selection anchored (or focused) inside the transcript (issue #770). A
// rebuild would destroy it, so an active selection defers the next automated
// refresh (the following session_updated retries). The focus endpoint is
// checked too: a backward selection can start outside #transcript while the
// anchor sits inside it.
function hasTranscriptSelection() {
  if (typeof document.getSelection !== "function") return false;
  const sel = document.getSelection();
  if (!sel || !sel.rangeCount || sel.isCollapsed) return false;
  const inside = (node) => {
    let n = node;
    if (n && n.nodeType === 3) n = n.parentNode;
    while (n) {
      if (n === T.root) return true;
      n = n.parentNode;
    }
    return false;
  };
  return inside(sel.anchorNode) || inside(sel.focusNode);
}

// refreshAutomatedTranscript re-fetches and re-renders the transcript for a
// live ARC session, preserving scroll position (jump-to-bottom only when the
// user was already near the bottom). Issue #770: it defers while a text
// selection is active — checked both before the fetch and again after it
// resolves, since a selection may start mid-flight and the rebuild would
// destroy it — and skips a rebuild whose archive snapshot is strictly
// shorter than the rendered view — the archived JSONL can lag the live render
// by a flush, and a staler shorter snapshot must not regress the transcript.
async function refreshAutomatedTranscript() {
  const id = H.currentId;
  if (!id) return;
  if (hasTranscriptSelection()) return;
  const seq = nextTranscriptSeq(id);
  const wasStick = stick;
  try {
    const r = await fetch(`/api/sessions/${encodeURIComponent(id)}/transcript`);
    if (!r.ok) return;
    const data = await r.json();
    // The user may have switched sessions while the fetch was in flight;
    // a stale response must not render into the current session.
    if (H.currentId !== id) return;
    if (!isLatestTranscriptSeq(id, seq)) return;
    // Issue #770: re-check AFTER the fetch — a selection started while the
    // archive response was in flight would be destroyed by the rebuild below.
    if (hasTranscriptSelection()) return;
    const messages = data.messages || [];
    // Issue #770: archive-lag guard — a snapshot strictly shorter than the
    // last rendered one is staler, not newer; keep the current view.
    if (messages.length < (renderedTranscriptCounts.get(id) || 0)) return;
    renderTranscriptMessages(messages);
    stick = wasStick;
    afterContent();
  } catch {}
}

function connectActiveSession(id) {
  // Issue #915: guarantee at most one live session EventSource — close any
  // existing connection before overwriting H.es, so a racing second connect
  // (e.g. selectSession's fetch window vs the starting→live session_updated
  // path) cannot leak a listener that keeps feeding handleEvent.
  if (H.es) { H.es.close(); H.es = null; }
  const es = new EventSource(sessionAPI("/api/events"));
  H.es = es;
  es.onopen = () => { $("#conn").hidden = true; resyncActive(); };
  es.onmessage = (m) => { try { handleEvent(JSON.parse(m.data)); } catch (e) { console.error(e); } };
  es.onerror = () => {
    // The factory view is read-only: never surface the reconnecting pill on it.
    if (isBoardFamilyView()) { $("#conn").hidden = true; return; }
    if (H.currentId === id && isLiveSession(H.currentMeta)) $("#conn").hidden = false;
  };
}

// Issue #915: overlapping resyncActive() calls (es.onopen firing twice on a
// reconnect, /reload during a reconnect) must not double-replay or silently
// drop buffered events: every call takes a generation; only the newest
// generation replays, and a newer call steals whatever the older one
// buffered since its snapshot began (mirrors the transcriptFetchSeq guard).
let resyncGen = 0;

async function resyncActive() {
  const gen = ++resyncGen;
  const buffer = resyncing && resyncing.buffer ? resyncing.buffer : [];
  resyncing = { buffer };
  const [st, msgs, info] = await Promise.all([
    cmd("get_state"),
    cmd("get_messages"),
    fetch(sessionAPI("/api/info")).then((r) => r.json()).catch(() => ({})),
  ]);
  // Issue #915: a newer resync superseded this one — bail before touching
  // state, the DOM, or resyncing, so the newer generation owns the replay
  // (and the buffer it inherited) and two full replays never interleave.
  if (resyncGen !== gen) return;
  S.info = info || {};
  if (st.success) S.state = st.data;
  clearTranscript();
  S.history = [];
  // Resync replays history through historyMessage (not apply): reset the
  // audit verdict trackers per issue #288, then re-derive them from the
  // replayed transcript so a prior READY verdict still surfaces the "Cut
  // release" affordance after a reload/reconnect (issue #314). A buffered
  // agent_start (new run) still resets afterwards via apply().
  auditVerdict = null; auditLastAssistantText = ""; auditFirstUserText = "";
  const messages = msgs.success ? msgs.data.messages || [] : [];
  const known = makeResyncKnown(messages);
  for (const m of messages) {
    if (m.role === "assistant") {
      const v = historyMessage(m);
      if (v) known.views.set(m, v);
    } else {
      historyMessage(m);
    }
    if (m.role === "assistant") auditLastAssistantText = textOf(m.content);
    else if (m.role === "user" && !auditFirstUserText) auditFirstUserText = textOf(m.content);
  }
  maybeRecordAuditVerdict();
  if (!messages.length) {
    const wrap = el("div", "empty");
    wrap.append(el("div", "", `Session ready · ${S.state?.model?.name || "model"}`), el("div", "hints", "/ commands · ! bash · /pause · /close"));
    T.root.append(wrap);
  }
  const buffered = resyncing.buffer;
  resyncing = null;
  for (const ev of buffered) apply(ev, known);
  // Issue #915: if the snapshot's trailing assistant message is still in
  // flight after the buffered replay (its message_end has not arrived, so it
  // is still in known.views), stash its view so post-replay live deltas and
  // the eventual message_end upgrade it in place instead of duplicating the
  // turn beside the partial render. Note the issue #918 limitation: deltas
  // emitted after this snapshot that were dropped by the buffered-replay
  // message_update early-break are gone here too; message_end still
  // finalizes with the authoritative content.
  const tail = messages[messages.length - 1];
  const tv = tail && tail.role === "assistant" ? known.views.get(tail) : null;
  pendingTrailingView = tv && tv.el.isConnected ? tv : null;
  setStreaming(!!S.state?.isStreaming);
  refreshStats();
  loadMeta();
  stick = true;
  afterContent();
  $("#input").focus();
}

async function loadMeta() {
  const [lv, cs] = await Promise.all([cmd("get_available_thinking_levels"), cmd("get_commands")]);
  if (lv.success) S.levels = lv.data?.levels || ["off"];
  if (cs.success) S.commands = cs.data?.commands || [];
  paintFooter();
}

let statsTimer = 0;
function refreshStats() {
  clearTimeout(statsTimer);
  statsTimer = setTimeout(async () => {
    if (!H.currentMeta?.running) return;
    const [st, ss] = await Promise.all([cmd("get_state"), cmd("get_session_stats")]);
    if (st.success) S.state = st.data;
    if (ss.success) S.stats = ss.data;
    paintFooter();
  }, 150);
}

// ---------------------------------------------------------------- lifecycle actions

let busyTimer = 0;
function startBusy(message) {
  stopBusy();
  const banner = $("#busy-banner");
  const msgEl = $("#busy-msg");
  const elapsedEl = $("#busy-elapsed");
  const started = Date.now();
  msgEl.textContent = message;
  elapsedEl.textContent = "0s";
  banner.hidden = false;
  $("#btn-new").disabled = true;
  busyTimer = setInterval(() => {
    elapsedEl.textContent = Math.floor((Date.now() - started) / 1000) + "s";
  }, 500);
}

function stopBusy() {
  clearInterval(busyTimer);
  busyTimer = 0;
  $("#busy-banner").hidden = true;
  $("#btn-new").disabled = false;
}

// ---------------------------------------------------------------- provisioning banner (issue #350)

// Threshold after which the provisioning banner switches to the
// "taking longer than usual" message. Overridable via window.PROVISION_SLOW_MS
// so the UI test suite can run it fast; browsers never set it.
const PROVISION_SLOW_MS = (typeof window !== "undefined" && window.PROVISION_SLOW_MS > 0)
  ? window.PROVISION_SLOW_MS
  : 25000;

let provisionTimer = 0;
// Session id currently showing the failed provisioning banner (the
// starting→paused+error state, issue #350 review): a later 'starting'
// session_updated for the same session re-arms the provisioning banner so
// the stale 'failed' banner cannot linger while the hub re-provisions.
let provisionFailedFor = null;

// paintProvisionBanner recomputes the banner text/elapsed from the current
// session's meta.started_at (set at create time).
function paintProvisionBanner() {
  const meta = H.currentMeta || {};
  const started = meta.started_at ? Date.parse(meta.started_at) : NaN;
  const elapsedMs = isNaN(started) ? 0 : Date.now() - started;
  let slowMsg = "Taking longer than usual — likely pulling a new image or scaling a node…";
  // Issue #427: with live Kubernetes events, name the concrete last reason instead.
  if (typeof k8sEventsProvisionReason === "function") {
    const reason = k8sEventsProvisionReason();
    if (reason) slowMsg = "Taking longer than usual — " + reason + "…";
  }
  $("#provision-msg").textContent = elapsedMs > PROVISION_SLOW_MS ? slowMsg : "Provisioning sandbox pod…";
  $("#provision-elapsed").textContent = Math.max(0, Math.floor(elapsedMs / 1000)) + "s";
}

function showProvisionBanner() {
  hideProvisionBanner();
  const banner = $("#provision-banner");
  banner.hidden = false;
  paintProvisionBanner();
  provisionTimer = setInterval(paintProvisionBanner, 500);
  // node:test env: never hold the test event loop open for a pending tick.
  if (provisionTimer && typeof provisionTimer.unref === "function") provisionTimer.unref();
  // Issue #427: arm the inline Kubernetes event feed for this sandbox pod
  // (no-op when the hub's events surface is disabled — LocalSpawner/dev).
  if (typeof k8sEventsArmProvisionFeed === "function") k8sEventsArmProvisionFeed(H.currentId);
}

function hideProvisionBanner() {
  clearInterval(provisionTimer);
  provisionTimer = 0;
  provisionFailedFor = null;
  const banner = $("#provision-banner");
  banner.hidden = true;
  banner.classList.remove("failed");
  $("#provision-actions").textContent = "";
  // Issue #427: tear down the inline event feed (timer + rows) with the banner.
  if (typeof k8sEventsStopProvisionFeed === "function") k8sEventsStopProvisionFeed();
}

// ---------------------------------------------------------------- inbox sidebar & hub SSE

async function loadSessions() {
  const r = await fetch("/api/sessions");
  if (!r.ok) return;
  const data = await r.json();
  H.sessions.clear();
  for (const s of data.sessions || []) H.sessions.set(s.session_id, s);
  paintSidebar();
}

// client-side sidebar filtering (search + kind + status + archived); pure
// over H.sessions. Archived sessions are hidden by default (mirroring the
// hub-owned Archived flag's documented intent and the factory board default)
// and revealed + marked when #sb-show-archived is checked.
const SF = { q: "", kind: "all", status: "all", showArchived: false };

function sidebarFiltersActive() {
  return SF.q !== "" || SF.kind !== "all" || SF.status !== "all" || SF.showArchived;
}

function sessionMatches(s) {
  if (!SF.showArchived && s.archived) return false;
  if (SF.kind !== "all" && (s.session_kind || "interactive") !== SF.kind) return false;
  if (SF.status === "live") {
    if (s.status !== "active" && s.status !== "needs-attention") return false;
  } else if (SF.status !== "all" && s.status !== SF.status) return false;
  if (SF.q) {
    const hay = [
      s.session_name, s.session_id, s.repo, s.branch,
      s.model_config?.modelId,
      s.pr_number != null ? `#${s.pr_number}` : "",
      s.wake_summary,
    ].filter((v) => v != null && v !== "").join(" ").toLowerCase();
    if (!hay.includes(SF.q)) return false;
  }
  return true;
}

// paintSidebar() only rebuilds #session-list, so the search input keeps focus
// when live SSE session_updated events re-render the list.
$("#sb-search").addEventListener("input", () => {
  SF.q = $("#sb-search").value.trim().toLowerCase();
  paintSidebar();
});
$("#sb-kind").addEventListener("change", () => { SF.kind = $("#sb-kind").value; paintSidebar(); });
$("#sb-status").addEventListener("change", () => { SF.status = $("#sb-status").value; paintSidebar(); });
$("#sb-show-archived").addEventListener("change", () => { SF.showArchived = !!$("#sb-show-archived").checked; paintSidebar(); });
$("#sb-clear").addEventListener("click", () => {
  SF.q = ""; SF.kind = "all"; SF.status = "all"; SF.showArchived = false;
  $("#sb-search").value = "";
  $("#sb-kind").value = "all";
  $("#sb-status").value = "all";
  $("#sb-show-archived").checked = false;
  paintSidebar();
});

function paintSidebar() {
  const list = $("#session-list");
  list.textContent = "";
  // Issue #378: order by started_at desc so rows keep their position while
  // active sessions flush updated_at; deterministic tie-break on session_id.
  const all = [...H.sessions.values()].sort((a, b) => {
    const sa = a.started_at || a.updated_at || "";
    const sb = b.started_at || b.updated_at || "";
    const c = sb.localeCompare(sa);
    return c !== 0 ? c : a.session_id.localeCompare(b.session_id);
  });
  const active = sidebarFiltersActive();
  // Always run the filter: archived sessions are hidden even when no other
  // filter is active (sessionMatches short-circuits to true otherwise).
  const items = all.filter(sessionMatches);
  const metaRow = $("#sb-filter-meta");
  metaRow.hidden = !active;
  if (active) $("#sb-count").textContent = `${items.length} / ${all.length}`;
  else $("#sb-count").textContent = "";
  if (!items.length) {
    list.append(el("div", "dim", active ? "No sessions match the current filters." : "No sessions yet. Click + new."));
    return;
  }
  for (const s of items) {
    const out = terminalOutcome(s);
    const cls = "sb-item" + (s.archived ? " archived" : "") + (s.session_id === H.currentId ? " selected" : "");
    const btn = el("button", cls);
    btn.type = "button";
    const row = el("div", "sb-row");
    row.append(el("span", "sb-name", s.session_name || s.session_id.slice(0, 8)));
    if (out) {
      // Issue #501 + #953: review outcomes read "changes"/"commented" (warn).
      const changes = terminalVerdict(s);
      const badge = el("span", changes ? "badge warn" : "badge fail", changes ? reviewVerdictLabel(changes) : "error");
      badge.title = out.full;
      row.append(badge);
    } else row.append(el("span", "badge " + (s.status || "paused"), s.status || "paused"));
    // Issue #362: hub-flagged egress-denial observation badge (no action).
    if (s.egress_denied) row.append(el("span", "badge egress-denied", "egress denied"));
    // Issue #363 + #367: inline cross-link — either the transcript denial's
    // escalation header or reason-based correlation against /api/egress-grants
    // identified a pending EgressGrant ref; clicking opens the egress panel
    // scoped to that grant (approve action lives there, hub-auth attributed).
    const pendingGrantRef = s.egress_escalation_ref || (typeof pendingEgressGrantRefForSession === "function" ? pendingEgressGrantRefForSession(s.session_id) : "");
    if (pendingGrantRef) {
      const reqBadge = el("span", "badge egress-request", "egress request");
      reqBadge.title = "pending egress grant " + pendingGrantRef;
      reqBadge.onclick = (ev) => {
        if (ev && typeof ev.stopPropagation === "function") ev.stopPropagation();
        if (typeof openEgressPanel === "function") openEgressPanel(pendingGrantRef);
      };
      row.append(reqBadge);
    }
    const kindTag = s.session_kind && s.session_kind !== "interactive" ? `[${s.session_kind}]` : "";
    const subParts = [kindTag, s.repo || (s.session_kind === "analyst" ? "archive" : "local"), s.branch, s.verdict, s.model_config?.modelId].filter(Boolean);
    if (s.archived) subParts.unshift("archived");
    if (s.egress_denied) subParts.unshift(s.egress_denied_host ? "egress denied: " + s.egress_denied_host : "egress denied");
    if (pendingGrantRef) subParts.unshift("pending grant: " + pendingGrantRef);
    if (out) subParts.push(out.short);
    const sub = el("div", "sb-sub", subParts.join(" · "));
    btn.append(row, sub);
    btn.onclick = () => {
      if (currentView() !== VIEWS.SESSIONS) setView(VIEWS.SESSIONS);
      selectSession(s.session_id);
    };
    list.append(btn);
  }
}

function connectHubEvents() {
  const es = new EventSource("/api/hub/events");
  H.hubEs = es;
  es.onmessage = (m) => {
    try {
      const ev = JSON.parse(m.data);
      if (ev.type === "board_updated") {
        scheduleBoardUpdateRefresh();
        scheduleMetricsRefresh();
      } else if (ev.type === "deployment_updated") {
        // CI-deploy records (POST /internal/deployments, pkg/hub/deployments.go)
        // feed the flow DAG's deployed stage, the release-node LIVE pill, and
        // the deploy drawer, all sourced from the board payload. Refetch the
        // board family data (same debounced path as board_updated) so an idle
        // flow view never freezes on pre-deploy data.
        scheduleBoardUpdateRefresh();
      } else if (ev.type === "egress_denied") {
        if (typeof scheduleEgressSummaryRefresh === "function") scheduleEgressSummaryRefresh();
      } else if (ev.type === "session_updated" && ev.session) {
        scheduleBoardRefresh();
        scheduleMetricsRefresh();
        if (typeof scheduleEgressSummaryRefresh === "function") scheduleEgressSummaryRefresh();
        H.sessions.set(ev.session.session_id, ev.session);
        paintSidebar();
        // In the read-only factory/metrics views the session-side repaint is
        // skipped: the board or metrics view owns the topbar/banner state
        // there, so no topbar repaint, archive-banner swap, or transcript /
        // EventSource churn while those views are open.
        if (ev.session.session_id === H.currentId) {
          const prevMeta = H.currentMeta;
          const nowLive = isLiveSession(ev.session);
          H.currentMeta = ev.session;
          // The factory and metrics views are read-only: keep the live meta
          // in state, but skip the session-side repaint (topbar buttons,
          // archive banner, transcript refresh, banner/conn state) so the
          // board/metrics view owns the UI. Only the sessions view repaints.
          if (currentView() === VIEWS.SESSIONS) {
            paintTopbar(ev.session);
            // Issue #815 review: a live planner session that creates/updates/
            // abandons a draft mid-run through its own MCP tools surfaces the
            // change only via this flush event — repaint the read-only drafts
            // panel (updated_at-keyed inside, so repeat flush events and
            // non-planner sessions never refetch).
            maybeRefreshDraftsPanel(ev.session);
            if (isAutomatedSession(ev.session)) {
              const wasActive = prevMeta && prevMeta.status === "active";
              // Automated ARC sessions also pass through 'starting' (issue
              // #350): a session selected while provisioning shows the
              // provision banner, so drop it once the status settles into
              // anything else — refreshAutomatedTranscript above re-renders
              // the transcript for a now-active run, and the interactive
              // editor/banner handling never applies to automated kinds.
              if (prevMeta && prevMeta.status === "starting" && ev.session.status !== "starting") {
                hideProvisionBanner();
                // Settle into a non-active state (e.g. failed or externally
                // paused provisioning): same as active→non-active, re-show the
                // archive banner so the failure state (error string + Fork
                // affordance) is not lost — the interactive path re-selects
                // and does show it.
                if (ev.session.status !== "active") showArchiveBanner(ev.session);
              }
              refreshAutomatedTranscript();
              // Paint the summary-backed metrics chip from the new meta; the
              // 5s live poller never runs for automated sessions, so SSE-driven
              // repaint is the only path that refreshes it.
              paintMetricsChip();
              if (wasActive && ev.session.status !== "active") showArchiveBanner(ev.session);
            } else {
              const wasStarting = prevMeta && prevMeta.status === "starting";
              if (wasStarting && nowLive) {
                // Provisioning finished (issue #350): drop the banner, reveal
                // the editor, attach the deferred session EventSource (never
                // opened while starting), and restore any staged prompt into
                // the composer.
                hideProvisionBanner();
                $("#editor").hidden = false;
                // Issue #915: only attach when no session stream is open —
                // selectSession's in-flight fetch window may already have
                // connected, and a duplicate connect would needlessly resync.
                if (!H.es) connectActiveSession(ev.session.session_id);
                stagePromptIntoInput(H.currentId);
              } else if (wasStarting && ev.session.status === "paused" && ev.session.error) {
                // Provisioning failed: flip the banner to the failed state
                // with a Retry that runs the (blocking) rejoin flow.
                clearInterval(provisionTimer);
                provisionTimer = 0;
                provisionFailedFor = H.currentId;
                $("#provision-banner").hidden = false;
                $("#provision-banner").classList.add("failed");
                $("#provision-msg").textContent = "Provisioning failed: " + ev.session.error;
                const acts = $("#provision-actions");
                acts.textContent = "";
                const retry = el("button", "btn", "Retry");
                retry.onclick = () => rejoinSession(H.currentId);
                acts.append(retry);
                // Issue #427: stop the inline event poll but KEEP the last Warning
                // event(s) rendered so the cause stays legible without kubectl.
                if (typeof k8sEventsRetainProvisionFeed === "function") k8sEventsRetainProvisionFeed();
              } else if (wasStarting) {
                // Provisioning settled into some other state (e.g. paused or
                // closed by an external actor, or paused without an Error):
                // drop the banner and re-derive banner/editor/EventSource
                // state by re-selecting the session.
                hideProvisionBanner();
                selectSession(H.currentId, true);
              } else if (provisionFailedFor === H.currentId && ev.session.status === "starting") {
                // The hub is provisioning again after a failure (e.g. after
                // Retry): re-arm the provisioning banner and its elapsed
                // timer so the stale 'failed' banner does not linger while
                // the session is actively starting. (prevMeta.status is
                // 'paused', so the starting branches above do not apply.)
                showProvisionBanner();
              } else {
                const wasLive = isLiveSession(prevMeta);
                if (wasLive && !nowLive) {
                  selectSession(H.currentId, true);
                } else if (nowLive) {
                  if (ev.session.status === "needs-attention") showArchiveBanner(ev.session);
                  else $("#archive-banner").hidden = true;
                }
              }
            }
          }
        }
      }
    } catch {}
  };
}

// ---------------------------------------------------------------- auth identity

async function loadAuthInfo() {
  // Fail-open: a missing/unreachable /api/me never blocks the UI, and never
  // grants write controls by default — canWriteGitHub stays false unless the
  // hub explicitly reports true.
  canWriteGitHub = false;
  try {
    const r = await fetch("/api/me");
    if (r.ok) {
      const data = await r.json().catch(() => ({}));
      canWriteGitHub = !!(data && data.canWriteGitHub === true);
      const user = data && data.user ? String(data.user) : "";
      // Issue #879: identity lives in the #tb-menu dropdown; the trigger
      // label mirrors the signed-in user and falls back to "menu" unauthenticated.
      const label = $("#tb-menu-label");
      const userEl = $("#auth-user");
      const logout = $("#auth-logout");
      if (!user) {
        if (label) label.textContent = "menu";
        if (userEl) userEl.hidden = true;
        if (logout) logout.hidden = true;
      } else {
        if (label) label.textContent = user;
        if (userEl) {
          userEl.textContent = user;
          userEl.hidden = false;
          if (data.email) userEl.title = String(data.email);
        }
        if (logout) {
          if (data.logoutUrl) {
            logout.href = String(data.logoutUrl);
            logout.hidden = false;
          } else {
            logout.hidden = true;
          }
        }
      }
    }
  } catch {}
  // Auth resolution can flip write access after the topbar/board first
  // rendered — re-render so the controls appear (or are removed) without a
  // full reload.
  if (isBoardFamilyView()) void loadBoard();
  if (H.currentMeta) paintTopbar(H.currentMeta);
}

// ---------------------------------------------------------------- editor, dialogs & footer

function abortActiveRun() {
  // Leave a pending extension dialog alone — the agent is waiting on the
  // answer, so aborting behind it isn't meaningful.
  if (!$("#dialog").hidden) return;
  cmd("abort");
}

const stopBtn = $("#stop-btn");
stopBtn.onclick = () => abortActiveRun();

function setStreaming(v) {
  if (v && !S.streaming) S.runStart = Date.now();
  S.streaming = v;
  // Issue #835: the working row belongs to the transcript view — keep it
  // hidden while the Drafts tab is active.
  $("#working").hidden = !v || H.tab === "drafts";
  $("#spinner").textContent = v ? "● working…" : "";
  $("#editor").classList.toggle("busy", v);
  paintFooter();
}

function paintQueue() {
  const q = $("#queue");
  q.textContent = "";
  for (const s of S.queue.steering) q.append(el("div", "q", "↳ steer  " + oneLine(s)));
  for (const s of S.queue.followUp) q.append(el("div", "q", "↳ next   " + oneLine(s)));
}

function extensionUI(ev) {
  switch (ev.method) {
    case "select": case "confirm": case "input": case "editor":
      if (!S.dialogs.some((d) => d.id === ev.id)) S.dialogs.push({ ...ev, opened: Date.now() });
      if (S.dialogs.length === 1) showDialog();
      break;
    case "notify":
      notice(ev.notifyType === "error" ? "error" : ev.notifyType === "warning" ? "warn" : "info", ev.message || "");
      break;
    case "setStatus":
      if (ev.statusText == null) S.ext.status.delete(ev.statusKey); else S.ext.status.set(ev.statusKey, ev.statusText);
      paintFooter();
      break;
  }
}

function showDialog() {
  const d = S.dialogs[0];
  const box = $("#dialog");
  if (!d) { box.hidden = true; box.textContent = ""; $("#editor").hidden = !(H.currentMeta?.status === "active" && H.currentMeta?.running); return; }
  $("#editor").hidden = true;
  box.hidden = false;
  box.textContent = "";
  box.append(el("div", "d-title", d.title || "The agent needs input"));
  if (d.message) box.append(el("div", "d-msg", d.message));
  const row = el("div", "d-row");
  const answer = (r) => answerDialog(d.id, r);
  if (d.method === "confirm") {
    const yes = el("button", "btn primary", "Yes"); yes.type = "button"; yes.onclick = () => answer({ confirmed: true });
    const no = el("button", "btn", "No"); no.type = "button"; no.onclick = () => answer({ confirmed: false });
    row.append(yes, no);
  } else if (d.method === "select") {
    for (const opt of d.options || []) {
      const b = el("button", "btn", opt); b.type = "button"; b.onclick = () => answer({ value: opt });
      row.append(b);
    }
  } else {
    const f = el("input"); f.type = "text"; f.placeholder = d.placeholder || "";
    const ok = el("button", "btn primary", "Submit"); ok.type = "button"; ok.onclick = () => answer({ value: f.value });
    box.append(f);
    row.append(ok);
  }
  const cancel = el("button", "btn", "Cancel"); cancel.type = "button"; cancel.onclick = () => answer({ cancelled: true });
  row.append(cancel);
  box.append(row);
}

async function answerDialog(id, response) {
  closeDialog(id);
  await fetch(sessionAPI("/api/extension-ui/response"), {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ id, ...response }),
  }).catch(() => {});
}

function closeDialog(id) {
  const i = S.dialogs.findIndex((d) => d.id === id);
  if (i >= 0) { S.dialogs.splice(i, 1); if (i === 0) showDialog(); }
}

const input = $("#input");
function autoGrow() {
  input.style.height = "auto";
  input.style.height = Math.min(input.scrollHeight + 2, window.innerHeight * 0.4) + "px";
}

const BUILTINS = [
  { name: "abort", description: "abort current run", run: () => abortActiveRun() },
  { name: "pause", description: "pause session to zero (preserves workspace + offset)", run: () => pauseCurrentSession() },
  { name: "close", description: "close & compact session archive", run: () => closeCurrentSession() },
  { name: "compact", description: "compact context", run: (arg) => cmd("compact", arg ? { customInstructions: arg } : {}) },
  { name: "model", description: "choose a model", run: () => openModelMenu($("#f-model")) },
  { name: "name", description: "rename session", run: async (arg) => { if (arg) { await cmd("set_session_name", { name: arg }); refreshStats(); } } },
  { name: "reload", description: "re-render transcript", run: () => resyncActive() },
];

async function submit(mode) {
  const raw = input.value;
  const text = raw.trim();
  if (!text) return;
  const sm = /^\/(\S+)\s*([\s\S]*)$/.exec(text);
  if (sm) {
    const b = BUILTINS.find((x) => x.name === sm[1]);
    if (b) { input.value = ""; autoGrow(); await b.run(sm[2].trim()); return; }
  }
  if (text.startsWith("!") && !S.streaming) {
    const command = text.replace(/^!+/, "").trim();
    if (!command) return;
    input.value = ""; autoGrow();
    const t = toolView("bash-" + ++bashSeq, "!", { command }, { bash: true });
    append(el("div", "entry")).append(t.el);
    t.status = "running"; t.started = Date.now(); t.paint();
    ensureRunningTick();
    const r = await cmd("bash", { command });
    const d = r.data || {};
    finishTool(t, d.output ?? r.error ?? "", !r.success || d.exitCode !== 0);
    return;
  }
  const params = { message: text };
  let type = "prompt";
  if (S.streaming) type = mode === "followUp" ? "follow_up" : "steer";
  input.value = ""; autoGrow();
  stick = true;
  const r = await cmd(type, params);
  if (!r.success) { input.value = raw; autoGrow(); }
  else if (H.currentId) clearStagedPrompt(H.currentId);
}

input.addEventListener("input", autoGrow);
input.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey && !e.isComposing) {
    e.preventDefault();
    submit(e.altKey ? "followUp" : "steer");
  }
});

function openMenu(anchor, items, onPick) {
  const m = $("#menu");
  m.textContent = "";
  for (const it of items) {
    const o = el("div", "opt" + (it.current ? " cur" : ""));
    o.append(el("span", "k", it.label), el("span", "s", it.hint || ""));
    o.onclick = () => { m.hidden = true; onPick(it); };
    m.append(o);
  }
  m.hidden = false;
  const r = anchor.getBoundingClientRect();
  m.style.left = Math.max(8, Math.min(r.left, window.innerWidth - m.offsetWidth - 8)) + "px";
  m.style.top = Math.max(8, r.top - m.offsetHeight - 6) + "px";
}
document.addEventListener("mousedown", (e) => { if (!$("#menu").hidden && !e.target.closest("#menu")) $("#menu").hidden = true; });

async function openModelMenu(anchor) {
  const r = await cmd("get_available_models");
  const models = r.data?.models || [];
  const cur = S.state?.model;
  openMenu(anchor, models.map((m) => ({
    label: m.name || m.id,
    hint: `${m.provider}/${m.id}`,
    current: cur && m.id === cur.id && m.provider === cur.provider,
    m,
  })), async (it) => { await cmd("set_model", { provider: it.m.provider, modelId: it.m.id }); refreshStats(); loadMeta(); });
}

async function openThinkingMenu(anchor) {
  const r = await cmd("get_available_thinking_levels");
  const levels = r.data?.levels || ["off"];
  const cur = S.state?.thinkingLevel || "off";
  openMenu(anchor, levels.map((l) => ({ label: l, current: l === cur })),
    async (it) => { await cmd("set_thinking_level", { level: it.label }); refreshStats(); });
}


function paintFooter() {
  const st = S.state || {}, ss = S.stats || {};
  paintMetricsChip();
  $("#f-cwd").textContent = [home(S.info.cwd || ""), S.info.branch ? `(${S.info.branch})` : ""].filter(Boolean).join(" ");
  const tk = ss.tokens || {};
  $("#f-tokens").textContent = tk.input != null ? `↑${fmtNum(tk.input)} ↓${fmtNum(tk.output)}` : "";
  const m = st.model;
  $("#f-model").textContent = m ? (m.name || m.id) : "";
  const lvl = st.thinkingLevel || "off";
  $("#f-thinking").textContent = m?.reasoning === false ? "" : (m ? "◇ " + lvl : "");
  $("#f-status").textContent = [...S.ext.status.values()].join("  ");
  $("#f-view-thinking").textContent = document.body.classList.contains("show-thinking") ? "thinking: shown" : "thinking: hidden";
  $("#f-view-tools").textContent = document.body.classList.contains("expand-tools") ? "tools: expanded" : "tools: compact";
  $("#f-bell").textContent = S.bell ? "🔔" : "🔕";
}

function toggleView(cls) {
  document.body.classList.toggle(cls);
  store.set(cls, document.body.classList.contains(cls));
  paintFooter();
}
for (const cls of ["show-thinking", "expand-tools"]) if (store.get(cls, false)) document.body.classList.add(cls);

$("#f-model").onclick = (e) => openModelMenu(e.currentTarget);
$("#f-thinking").onclick = (e) => {
  // Blank chip (no model, or a non-reasoning model): nothing to pick.
  const m = S.state?.model;
  if (!m || m.reasoning === false) return;
  openThinkingMenu(e.currentTarget);
};
$("#f-view-thinking").onclick = () => toggleView("show-thinking");
$("#f-view-tools").onclick = () => toggleView("expand-tools");
$("#f-bell").onclick = () => { S.bell = !S.bell; store.set("bell", S.bell); paintFooter(); };
$("#f-metrics").onclick = () => metricsChipClick();

// ---------------------------------------------------------------- theme toggle
// #tb-theme flips an explicit palette via data-theme on <html>; with no
// stored choice the attribute stays absent and the CSS media query follows
// the OS prefers-color-scheme. document.documentElement and matchMedia are
// guarded so non-browser harnesses (ui/app.test.mjs) can boot safely.
function effectiveTheme() {
  const de = document.documentElement;
  const attr = de && typeof de.getAttribute === "function" ? de.getAttribute("data-theme") : null;
  if (attr === "light" || attr === "dark") return attr;
  if (typeof matchMedia === "function" && matchMedia("(prefers-color-scheme: light)").matches) return "light";
  return "dark";
}
function applyThemeChoice() {
  const de = document.documentElement;
  const t = store.get("theme", null);
  // Only pin the attribute when a choice is stored; absent attribute means
  // "follow the OS" and must stay absent otherwise.
  if (de && typeof de.setAttribute === "function" && (t === "light" || t === "dark")) de.setAttribute("data-theme", t);
  // Icon mirrors #f-bell: show the theme a click would switch TO.
  $("#tb-theme").textContent = effectiveTheme() === "dark" ? "☀" : "🌙";
}
applyThemeChoice();
// Keep the icon truthful when the OS scheme flips while the app is open with
// no stored choice: the media-query fallback repaints, so repaint the icon too.
if (typeof matchMedia === "function") {
  matchMedia("(prefers-color-scheme: light)").addEventListener("change", applyThemeChoice);
}
$("#tb-theme").onclick = () => {
  const next = effectiveTheme() === "dark" ? "light" : "dark";
  store.set("theme", next);
  applyThemeChoice();
};

$("#f-flush").onclick = async () => {
  if (!H.currentMeta?.running) return;
  const r = await fetch(sessionAPI("/api/flush"), { method: "POST", headers: { "Content-Type": "application/json" }, body: "{}" });
  const j = await r.json().catch(() => ({}));
  if (r.ok && j.success) notice("info", `flushed: ${j.partCount} parts, offset ${j.finalOffset}`);
  else notice("error", "flush failed");
};

document.addEventListener("keydown", (e) => {
  if (e.ctrlKey && !e.metaKey && !e.altKey) {
    if (e.key === "t") { e.preventDefault(); toggleView("show-thinking"); }
    if (e.key === "o") { e.preventDefault(); toggleView("expand-tools"); }
  }
});

// Shift+Tab cycles the thinking level — but never while typing in a form
// control (the composer relies on Shift+Enter, and plain Shift+Tab must keep
// working in inputs), never when focus sits on another interactive element
// (footer chips are <button>s — the cycle would trap keyboard focus), and not
// in read-only board-family views (factory or flow).
document.addEventListener("keydown", (e) => {
  if (e.key !== "Tab" || !e.shiftKey) return;
  const t = e.target;
  const tag = t && t.tagName ? t.tagName.toUpperCase() : "";
  const focusable = t && (t.isContentEditable || (typeof t.tabIndex === "number" && t.tabIndex >= 0));
  if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || tag === "BUTTON" || tag === "A" || focusable) return;
  if (isBoardFamilyView()) return;
  e.preventDefault();
  cmd("cycle_thinking_level").then(() => refreshStats());
});

// Escape: dismiss overlays, otherwise abort the active stream.
document.addEventListener("keydown", (e) => {
  if (e.key !== "Escape" || e.ctrlKey || e.metaKey || e.altKey) return;
  const modal = $("#modal-backdrop");
  if (!modal.hidden) {
    // dismissModal also hides every modal panel (they all reuse the shared
    // backdrop) and bumps modalOpenSeq so a late-resolving fetch aborts
    // instead of repainting the dismissed modal (#317).
    dismissModal();
    return;
  }
  const menu = $("#menu");
  if (!menu.hidden) { menu.hidden = true; return; }
  const viewMenu = $("#view-menu");
  if (!viewMenu.hidden) { closeViewMenu(); return; }
  const tbMenu = $("#tb-menu");
  if (!tbMenu.hidden) { closeTbMenu(); return; }
  const metricsPop = $("#metrics-popover");
  if (!metricsPop.hidden) { metricsPop.hidden = true; return; }
  // The factory view is read-only: Escape must never abort the active run.
  // The Card Detail sub-view (#task/…) closes with Escape instead (issue #280).
  if (isBoardFamilyView()) {
    if (boardDetailOpen) closeCardDetail();
    return;
  }
  if (S.streaming && isLiveSession(H.currentMeta)) abortActiveRun();
});

// Monotonic token identifying the live restore attempt. An explicit
// selectSession() call supersedes any pending restore by bumping it, so a
// slow restore that resolves later cannot overwrite the chosen session.
let restoreClaim = 0;

// restoreInitialSession re-establishes the session the URL names (hash) or
// the first-available session. Used at boot and, when the factory view was
// booted, on the first switch back to the sessions view.
async function restoreInitialSession() {
  if (H.currentId) return;
  const claim = ++restoreClaim;
  const parsed = parseViewHash(location.hash);
  const hashId = parsed.sessionId || "";
  if (hashId && H.sessions.has(hashId)) {
    // Issue #815: a "#s/<id>?draft=<task_id>" boot deep link stages the draft
    // so selectSession's hash rewrite preserves it and the panel selects it
    // once the rows have loaded.
    H.pendingDraftId = String(parsed.params.draft || "");
    H.pendingDraftSession = String(hashId || "");
    await selectSession(hashId, true, claim);
    return;
  }
  if (H.sessions.size > 0) {
    const first = [...H.sessions.values()][0];
    await selectSession(first.session_id, true, claim);
    return;
  }
  T.root.append(el("div", "empty", "Create a new session from the sidebar to begin."));
}

// ---------------------------------------------------------------- boot

async function boot() {
  // Issue #879: wrap the egress/k8s-events paint entry points before any
  // chip repaint so the #tb-menu trigger dot tracks their warning state.
  hookUtilityChipPaints();
  // Deep-link boot override (issue #514): persist + apply before any
  // isBoardFamilyView() branch below, so the board branch's applyBoardTaskHash()
  // and the sessions branch's restoreInitialSession() see the overridden view.
  const view = bootView();
  if (view !== currentView()) store.set("view", view);
  applyView(view);
  paintFooter();
  await Promise.all([loadModels(), loadSessions()]);
  // Fire-and-forget: a slow cold-cache /api/repos fetch must not block the
  // whole UI render — the autocomplete datalist fills in independently.
  void loadRepos();
  // Fire-and-forget: the signed-in user/sign-out link fills in independently.
  void loadAuthInfo();
  // Fire-and-forget: populate #tb-egress count + reason-based grant links.
  if (typeof refreshEgressSummary === "function") void refreshEgressSummary();
  connectHubEvents();
  if (isBoardFamilyView()) {
    await loadBoard();
    // Restore a #task/<repo>/<anchor> Card Detail deep link once the board
    // payload has rendered (no-op when the hash is absent or stale).
    applyBoardTaskHash();
    return;
  }
  if (currentView() === VIEWS.METRICS) {
    await loadMetrics();
    return;
  }
  // Settings boot never restores a session: with at least one session present
  // restoreInitialSession() would selectSession() the first one and rewrite
  // the hash to "s/<id>", whose hashchange would eject the user from #settings
  // (issue #877 review).
  if (currentView() === VIEWS.SETTINGS) return;
  await restoreInitialSession();
}
