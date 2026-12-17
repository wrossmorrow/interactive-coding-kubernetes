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
  head.addEventListener("click", () => b.el.classList.toggle("open"));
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
  t.el.append(head, tail, body);
  head.addEventListener("click", () => t.el.classList.toggle("open"));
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
  };
  t.paint();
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
      v.el.append(b.el);
      if (b.text !== c.text || T.dirty.has(b)) { b.text = c.text; b.paint(); }
    } else if (c.type === "thinking") {
      b = keep.get(i)?.kind === "thinking" ? keep.get(i) : thinkingBlock(v.el);
      v.el.append(b.el);
      b.text = c.thinking || ""; b.live = false; b.paint();
      if (!b.text.trim()) b.el.remove();
    } else if (c.type === "toolCall") {
      b = T.tools.get(c.id) || toolView(c.id, c.name, c.arguments);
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
    case "assistant": finalizeAssistant(assistantEntry(), m); break;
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
      refreshStats();
      maybeRecordAuditVerdict();
      break;
    case "message_start": {
      const m = ev.message;
      if (!m || (known && known.has(msgKey(m)))) break;
      if (m.role === "assistant") T.cur = assistantEntry();
      break;
    }
    case "message_update": {
      if (!T.cur) T.cur = assistantEntry();
      const ame = ev.assistantMessageEvent || {};
      const i = ame.contentIndex;
      if (ame.type === "text_start") T.cur.blocks.set(i, textBlock(T.cur.el));
      else if (ame.type === "text_delta") {
        let b = T.cur.blocks.get(i);
        if (!b) { b = textBlock(T.cur.el); T.cur.blocks.set(i, b); }
        b.text += ame.delta || "";
        markDirty(b);
      } else if (ame.type === "thinking_start") {
        const b = thinkingBlock(T.cur.el); b.live = true; T.cur.blocks.set(i, b);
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
      if (!m || (known && known.has(msgKey(m)))) break;
      if (m.role === "assistant") {
        const v = T.cur || assistantEntry();
        T.cur = null;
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
      ensureRunningTick();
      break;
    }
    case "tool_execution_update": {
      const t = T.tools.get(ev.toolCallId);
      if (t) { t.output = resultText(ev.partialResult); t.paint(); afterContent(); }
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
const VIEWS = { FACTORY: "factory", SESSIONS: "sessions", METRICS: "metrics", FLOW: "flow" };

function currentView() {
  const v = store.get("view", VIEWS.SESSIONS);
  if (v === VIEWS.FACTORY) return VIEWS.FACTORY;
  if (v === VIEWS.METRICS) return VIEWS.METRICS;
  if (v === VIEWS.FLOW) return VIEWS.FLOW;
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
  if (h.startsWith("#task/") && !isBoardFamilyView()) return VIEWS.FACTORY;
  if (h.startsWith("#s/") && v !== VIEWS.SESSIONS) return VIEWS.SESSIONS;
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

function applyView(view) {
  const factory = view === VIEWS.FACTORY;
  const metrics = view === VIEWS.METRICS;
  const flow = view === VIEWS.FLOW;
  const readOnly = factory || metrics || flow;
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
    const on = view === v;
    item.classList.toggle("active", on);
    if (on) item.setAttribute("aria-current", "page");
    else item.removeAttribute("aria-current");
  }
  $("#board").hidden = !factory;
  $("#flow-view").hidden = !flow;
  $("#metrics").hidden = !metrics;
  $("#scroll").hidden = readOnly;
  $("#bottom").hidden = readOnly;
  // The session sidebar only exists in the sessions view, and there it
  // honors the persisted collapse state (default: expanded).
  $("#btn-toggle-sidebar").hidden = readOnly;
  // The session header (name/badge/meta/actions) lives in the sessions pane,
  // below the constant topbar; it only belongs to the sessions view.
  $("#session-header").hidden = readOnly;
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

function setView(view) {
  const next = [VIEWS.FACTORY, VIEWS.METRICS, VIEWS.FLOW].includes(view) ? view : VIEWS.SESSIONS;
  if (next === currentView()) return;
  store.set("view", next);
  applyView(next);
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
  H.currentId = id;
  location.hash = "s/" + id;
  S.state = null; S.stats = null; S.info = {}; S.dialogs = []; S.ext.status.clear();
  auditVerdict = null; auditLastAssistantText = ""; auditFirstUserText = "";
  setStreaming(false);
  clearTranscript();
  paintSidebar();

  const r = await fetch(`/api/sessions/${encodeURIComponent(id)}`);
  if (!r.ok) {
    notice("error", "Session not found");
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

// Issue #501: a review/suggest session that completed by requesting changes
// (verdict "REQUEST_CHANGES" — archived GitHub review-event spelling — or
// the board's derived "changes_requested") is an on-purpose, successful review outcome,
// not a failure. terminalVerdict(s) classifies those sessions: it returns
// "changes_requested" only when terminalOutcome(s) is non-null AND the
// session kind is review/suggest AND the archive-reported verdict matches
// (case-insensitive; "-"/spaces normalized to "_"). Any other kind (the
// planner reuses `verdict` for READY/HOLD audits), an absent/unrecognized
// verdict, or a failure with no verdict stays null — real errors keep the
// red "error" badge.
function terminalVerdict(s) {
  if (!s || !terminalOutcome(s)) return null;
  const kind = String(s.session_kind || "");
  if (kind !== "review" && kind !== "suggest") return null;
  const v = String(s.verdict || "").trim().toLowerCase().replace(/[-\s]+/g, "_");
  // Accept both spellings: archives carry GitHub review-event
  // "REQUEST_CHANGES" (normalizes to "request_changes"); "changes_requested"
  // only exists for the board card's derived review_state.
  return (v === "changes_requested" || v === "request_changes") ? "changes_requested" : null;
}

function paintTopbar(meta) {
  $("#tb-title").textContent = meta.session_name || meta.session_id.slice(0, 8);
  const badge = $("#tb-badge");
  badge.hidden = false;
  const out = terminalOutcome(meta);
  const changes = out ? terminalVerdict(meta) : null;
  if (out) {
    // Issue #501: completed-with-findings reviews read "changes" (warn),
    // not a red "error"; the tooltip keeps the full outcome text.
    badge.className = changes ? "badge warn" : "badge fail";
    badge.textContent = changes ? "changes" : "error";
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
  // Issue #501: match the badge — completed-with-findings reviews get warn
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
  // Issue #501: completed-with-findings reviews are not failures — keep the
  // banner neutral and word it as a review outcome (metrics.js chip/popover
  // route through terminalVerdict for the same reason).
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
      const label = changes ? "Archived review requested changes" : "Archived session failed";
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

// renderTranscriptMessages repaints the transcript from `msgs`. History push
// side effects (S.history) are rolled back so repeated refreshes of a live
// session do not accumulate duplicate entries.
function renderTranscriptMessages(msgs) {
  clearTranscript();
  const prevHistoryLen = S.history.length;
  for (const m of msgs) historyMessage(m);
  S.history.length = prevHistoryLen;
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

// refreshAutomatedTranscript re-fetches and re-renders the transcript for a
// live ARC session, preserving scroll position (jump-to-bottom only when the
// user was already near the bottom).
async function refreshAutomatedTranscript() {
  const id = H.currentId;
  if (!id) return;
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
    renderTranscriptMessages(data.messages || []);
    stick = wasStick;
    afterContent();
  } catch {}
}

function connectActiveSession(id) {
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

async function resyncActive() {
  resyncing = { buffer: [] };
  const [st, msgs, info] = await Promise.all([
    cmd("get_state"),
    cmd("get_messages"),
    fetch(sessionAPI("/api/info")).then((r) => r.json()).catch(() => ({})),
  ]);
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
  for (const m of messages) {
    if (m.role === "assistant") auditLastAssistantText = textOf(m.content);
    else if (m.role === "user" && !auditFirstUserText) auditFirstUserText = textOf(m.content);
    historyMessage(m);
  }
  maybeRecordAuditVerdict();
  if (!messages.length) {
    const wrap = el("div", "empty");
    wrap.append(el("div", "", `Session ready · ${S.state?.model?.name || "model"}`), el("div", "hints", "/ commands · ! bash · /pause · /close"));
    T.root.append(wrap);
  }
  const known = new Set(messages.map(msgKey));
  const buffered = resyncing.buffer;
  resyncing = null;
  for (const ev of buffered) apply(ev, known);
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
      // Issue #501: completed-with-findings reviews read "changes" (warn).
      const changes = terminalVerdict(s);
      const badge = el("span", changes ? "badge warn" : "badge fail", changes ? "changes" : "error");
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
                connectActiveSession(ev.session.session_id);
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
      const box = $("#tb-auth");
      const user = data && data.user ? String(data.user) : "";
      if (!user) {
        if (box) box.hidden = true;
      } else {
        if (box) box.hidden = false;
        const userEl = $("#auth-user");
        if (userEl) {
          userEl.textContent = user;
          if (data.email) userEl.title = String(data.email);
        }
        const logout = $("#auth-logout");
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
$("#cut-release-modal").addEventListener("submit", async (e) => {
  e.preventDefault();
  const errBox = $("#cr-error");
  const showError = (msg) => {
    if (!errBox) return;
    errBox.hidden = false;
    errBox.textContent = msg;
  };
  if (errBox) { errBox.hidden = true; errBox.textContent = ""; }
  const repo = (cutReleaseRepo || $("#cr-repo").value || "").trim();
  const tagName = ($("#cr-tag").value || "").trim();
  if (!repo || !tagName) {
    showError("Repo and tag are required");
    return;
  }
  try {
    if (cutReleaseDispatchMode()) {
      const ref = ($("#cr-ref").value || "").trim() || "main";
      const dryRun = !!($("#cr-dry-run") && $("#cr-dry-run").checked);
      // dry_run is the string "true"/"false" per the GitHub dispatch contract.
      await postBoardAction("/api/board/workflow-dispatches", {
        repo,
        workflow: cutReleaseWorkflow.workflow,
        ref,
        inputs: { version: tagName, dry_run: dryRun ? "true" : "false" },
      });
      $("#cut-release-modal").hidden = true;
      $("#modal-backdrop").hidden = true;
      notice("info", `release workflow dispatched for ${repo} (${tagName})`);
      return;
    }
    const commitish = ($("#cr-commitish").value || "").trim();
    // Tag-first default: create only the lightweight tag (POST /api/board/tags),
    // so the tag push fires on: push: tags: workflows with no duplicate
    // release draft. Optionally follow with a GitHub Release on the existing
    // tag (no target_commitish — the tag already exists). Two sequential
    // user-token calls keep each failure individually visible; on a retry
    // after a partial failure the tag step is skipped (cutReleaseTagCreated)
    // so the release is re-attempted instead of hitting 422 "Reference
    // already exists" on the tag.
    if (!cutReleaseTagCreated) {
      await postBoardAction("/api/board/tags", { repo, tag_name: tagName, target_commitish: commitish });
      cutReleaseTagCreated = true;
    }
    const also = $("#cr-also-release");
    let releaseData = null;
    if (also && also.checked) {
      releaseData = await postBoardAction("/api/board/releases", { repo, tag_name: tagName });
    }
    cutReleaseTagCreated = false;
    $("#cut-release-modal").hidden = true;
    $("#modal-backdrop").hidden = true;
    const n = notice("info", releaseData ? `release ${tagName} created for ${repo}` : `tag ${tagName} created for ${repo}`);
    const url = releaseData && releaseData.html_url ? String(releaseData.html_url) : "";
    if (url) {
      const a = el("a", "", url);
      a.href = url;
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      n.append(a);
    }
  } catch (err) {
    const msg = err && err.message ? err.message : String(err);
    // Surface the already-created tag so the user knows the retry re-attempts
    // only the failed follow-up step, never the tag.
    showError(cutReleaseTagCreated ? `tag ${tagName} was created; the follow-up step failed: ${msg}` : msg);
  }
});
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
  $("#working").hidden = !v;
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
  const hashId = location.hash.startsWith("#s/") ? location.hash.slice(3) : "";
  if (hashId && H.sessions.has(hashId)) {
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
  await restoreInitialSession();
}
