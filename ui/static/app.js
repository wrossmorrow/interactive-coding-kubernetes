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

function renderMarkdown(target, src) {
  if (!window.marked || !window.DOMPurify) {
    target.textContent = src || "";
    return;
  }
  let html;
  try { html = marked.parse(src || ""); } catch { html = ""; }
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

function copyButton(get, label = "copy") {
  const b = el("button", "mini-btn", label);
  b.type = "button";
  b.addEventListener("click", async (e) => {
    e.stopPropagation();
    try { await navigator.clipboard.writeText(get()); b.textContent = "copied"; }
    catch { b.textContent = "failed"; }
    setTimeout(() => (b.textContent = label), 1200);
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
  if (currentView() === VIEWS.FACTORY) return;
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

function assistantEntry() {
  const e = el("div", "entry assistant");
  const actions = el("div", "entry-actions");
  const view = { el: e, blocks: new Map(), msg: null };
  actions.append(copyButton(() => [...view.blocks.values()].filter((b) => b.kind === "text").map((b) => b.text).join("\n\n")));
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
  b.el.append(head, body);
  head.addEventListener("click", () => b.el.classList.toggle("open"));
  b.paint = () => {
    const n = b.text.length;
    head.textContent = `∴ ${b.live ? "thinking…" : "thought"}  ${n ? fmtNum(n) + " chars" : ""}`;
    body.textContent = b.text;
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
  head.append(glyph, tname, sum, meta);
  const tail = el("div", "tool-tail");
  const body = el("div", "tool-body");
  t.el.append(head, tail, body);
  head.addEventListener("click", () => t.el.classList.toggle("open"));
  t.paint = () => {
    t.el.classList.toggle("ok", t.status === "done");
    t.el.classList.toggle("err", t.status === "error");
    t.el.classList.toggle("run", t.status === "running");
    glyph.textContent = t.status === "done" ? "✓" : t.status === "error" ? "✕" : t.status === "running" ? "●" : "·";
    sum.textContent = argSummary(t.name, t.args);
    const dur = t.started && t.ended ? fmtDur(t.ended - t.started) : "";
    const n = lineCount(t.output);
    meta.textContent = [n ? n + "L" : "", dur].filter(Boolean).join(" · ");
    const lines = t.output ? t.output.replace(/\n$/, "").split("\n") : [];
    tail.textContent = lines.length ? lines.slice(-2).join("\n") : "";
    tail.hidden = !tail.textContent;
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
      v.el.append(b.el);
      b.paint();
    }
    if (b) { v.blocks.set(i, b); T.dirty.delete(b); }
  });
  if (m.stopReason === "error") v.el.append(el("div", "notice error", "error: " + (m.errorMessage || "model request failed")));
  if (v.el.childElementCount <= 1) v.el.remove();
  afterContent();
}

function finishTool(t, content, isError, details) {
  t.output = resultText(content);
  t.details = details || t.details;
  t.status = isError ? "error" : "done";
  t.ended = Date.now();
  t.paint();
  afterContent();
}

function historyMessage(m) {
  switch (m.role) {
    case "user": userEntry(m); break;
    case "assistant": finalizeAssistant(assistantEntry(), m); break;
    case "toolResult": {
      const t = T.tools.get(m.toolCallId);
      if (t) finishTool(t, m.content, m.isError, m.details);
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
    case "agent_start": setStreaming(true); break;
    case "agent_end":
    case "agent_settled":
      setStreaming(false);
      refreshStats();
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
      break;
    }
    case "message_end": {
      const m = ev.message;
      if (!m || (known && known.has(msgKey(m)))) break;
      if (m.role === "assistant") {
        const v = T.cur || assistantEntry();
        T.cur = null;
        finalizeAssistant(v, m);
      } else if (m.role === "user") {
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
      if (currentView() === VIEWS.FACTORY) {
        void loadSessions();
        break;
      }
      loadSessions().then(() => { if (H.currentId) selectSession(H.currentId, true); });
      break;
  }
}

// ---------------------------------------------------------- view switch (pi factory <-> pi sessions)
const VIEWS = { FACTORY: "factory", SESSIONS: "sessions", METRICS: "metrics" };

function currentView() {
  const v = store.get("view", VIEWS.SESSIONS);
  if (v === VIEWS.FACTORY) return VIEWS.FACTORY;
  if (v === VIEWS.METRICS) return VIEWS.METRICS;
  return VIEWS.SESSIONS;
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

// Completed checks whose conclusion is hard-failing. Any other completed
// conclusion is non-red: cancelled renders as its own non-red chip, and
// action_required/queued/waiting/in_progress render as pending.
const FAILING_CHECK_CONCLUSIONS = new Set(["failure", "timed_out", "stale"]);
const PENDING_CHECK_CONCLUSIONS = new Set(["action_required", "queued", "waiting", "in_progress"]);
const CANCELLED_CHECK_CONCLUSION = "cancelled";
const NON_FAILING_CHECK_CONCLUSIONS = new Set(["success", "skipped", "neutral", "cancelled"]);

// Classify one check run: "fail" (red), "pending" (warn), "cancelled" (dim/warn,
// non-red) or "pass" (green).
function classifyCheckOutcome(c) {
  if (c.status !== "completed") return "pending";
  const conclusion = c.conclusion || "";
  if (FAILING_CHECK_CONCLUSIONS.has(conclusion)) return "fail";
  if (PENDING_CHECK_CONCLUSIONS.has(conclusion)) return "pending";
  if (conclusion === CANCELLED_CHECK_CONCLUSION) return "cancelled";
  if (NON_FAILING_CHECK_CONCLUSIONS.has(conclusion)) return "pass";
  return "pending";
}

// Classify the main-build run the same way: a completed failure/timed_out/stale
// run is red; pending states warn; cancelled is a distinct non-red chip.
function classifyMainBuildConclusion(status, conclusion) {
  if (status !== "completed") return "pending";
  if (FAILING_CHECK_CONCLUSIONS.has(conclusion)) return "fail";
  if (PENDING_CHECK_CONCLUSIONS.has(conclusion)) return "pending";
  if (conclusion === CANCELLED_CHECK_CONCLUSION) return "cancelled";
  if (NON_FAILING_CHECK_CONCLUSIONS.has(conclusion)) return "pass";
  return "pending";
}

function fallbackPrNumber(card) {
  return card && card.pr_number > 0 ? card.pr_number : null;
}

// A pipeline card is anchored to a tracked task: an issue and/or a PR, or a
// planner session. Everything else (standalone interactive sessions,
// release-draft and analyst cards) is "standalone".
function isPipelineCard(card) {
  if (!card) return false;
  const issueN = (card.issue && card.issue.number) || card.issue_number || 0;
  const prN = (card.pr && card.pr.number) || card.pr_number || 0;
  if (issueN > 0 || prN > 0) return true;
  return (card.sessions || []).some((s) => s && s.session_kind === "planner");
}

// True when every live (non-archived) session on the card is closed (or
// there are no live sessions). Archived sessions are hidden in the default
// view and must not affect the card's closed state.
function isClosedCard(card) {
  return !liveCardSessions(card).some((s) => s && s.status !== "closed");
}

function stageChips(card) {
  const isPipeline = isPipelineCard(card);
  const closed = isClosedCard(card);
  const chips = [];
  const issue = card.issue;
  if (issue) {
    chips.push(issue.state === "closed"
      ? { text: `issue #${issue.number} closed`, cls: "dim" }
      : { text: `issue #${issue.number} open`, cls: "active" });
  } else if (card.issue_number) {
    chips.push({ text: `issue #${card.issue_number}`, cls: "dim" });
  }
  const pr = card.pr;
  if (!pr) {
    const prN = fallbackPrNumber(card);
    if (prN) chips.push({ text: `PR #${prN}`, cls: "dim" });
    else if (isPipeline && !closed) chips.push({ text: "authoring", cls: "active" });
  } else if (pr.merged) chips.push({ text: "PR merged", cls: "pass" });
  else if (pr.state === "closed") chips.push({ text: "PR closed", cls: "dim" });
  else chips.push({ text: "PR open", cls: "active" });
  // Review-state chip (orthogonal to the auto-merge policy chips below):
  // only for open, unmerged PRs; an absent review_state renders as unreviewed.
  if (pr && !pr.merged && pr.state === "open") {
    const rs = pr.review_state || "unreviewed";
    if (rs === "approved") chips.push({ text: "approved ✓", cls: "pass" });
    else if (rs === "changes_requested") chips.push({ text: "changes requested", cls: "fail" });
    else if (rs === "commented") chips.push({ text: "commented", cls: "warn" });
    else chips.push({ text: "unreviewed", cls: "dim" });
  }
  const checks = Array.isArray(card.checks) ? card.checks : [];
  if (checks.length) {
    const outcomes = checks.map(classifyCheckOutcome);
    if (outcomes.some((o) => o === "fail")) chips.push({ text: "checks fail", cls: "fail" });
    else if (outcomes.some((o) => o === "pending")) chips.push({ text: "checks pending", cls: "warn" });
    else if (outcomes.some((o) => o === "cancelled")) chips.push({ text: "checks cancelled", cls: "warn" });
    else chips.push({ text: "checks pass", cls: "pass" });
  }
  const mb = card.main_build;
  if (mb) {
    const verdict = classifyMainBuildConclusion(mb.status, mb.conclusion || "");
    if (verdict === "fail") chips.push({ text: "main build ✗", cls: "fail" });
    else if (verdict === "cancelled") chips.push({ text: "main build cancelled", cls: "warn" });
    else if (verdict === "pending") chips.push({ text: "main build pending", cls: "warn" });
    else chips.push({ text: "main build ✓", cls: "pass" });
  }
  return chips;
}

function policyProblems(p) {
  const problems = [];
  if (p && p.max_changed_files && !p.within_files) problems.push(`exceeds maxChangedFiles (${p.max_changed_files})`);
  if (p && p.max_changed_lines && !p.within_lines) problems.push(`exceeds maxChangedLines (${p.max_changed_lines})`);
  const hits = p && Array.isArray(p.blocked_path_hits) ? p.blocked_path_hits : [];
  if (hits.length) problems.push(`blockedPaths: ${hits.join(", ")}`);
  return problems;
}

// How many closed sessions a card shows by default. All non-closed sessions
// (active / needs-attention / paused) are always shown; closed sessions are
// kept up to this cap, newest first, with the remainder behind a "+N more" pill.
const BOARD_CLOSED_VISIBLE = 4;

// Non-archived sessions on a card. Board-wide action/state logic (live
// accent, in-flight solve/fix, Resume WIP, planner submit/link) must ignore
// archived sessions so they cannot fire on sessions that are hidden in the
// default view.
function liveCardSessions(card) {
  return (card && Array.isArray(card.sessions) ? card.sessions : []).filter((s) => s && !s.archived);
}

// Cards with only non-active sessions (paused) are not "live": only active and
// needs-attention sessions earn the live accent border and top-tier priority.
function isActiveCard(card) {
  return liveCardSessions(card).some(
    (s) => s && (s.status === "active" || s.status === "needs-attention")
  );
}

function cardKey(card) {
  const pr = card ? (card.pr && card.pr.number) || card.pr_number : 0;
  const issue = card ? (card.issue && card.issue.number) || card.issue_number : 0;
  const repo = card ? card.repo || "" : "";
  if (pr) return `${repo}#pr:${pr}`;
  if (issue) return `${repo}#issue:${issue}`;
  return `${repo}#standalone:${(card.sessions || []).map((s) => s.session_id).join(",")}`;
}

function cardSessionsForView(card) {
  const viewArchived = boardFilters.state === "archived";
  return (card ? card.sessions || [] : []).filter((s) => viewArchived ? !!(s && s.archived) : !(s && s.archived));
}

function visibleSessionsFor(card) {
  const results = cardSessionsForView(card);
  const nonClosed = [];
  const closed = [];
  for (const s of results) {
    if (s && (s.status === "active" || s.status === "needs-attention" || s.status === "paused")) nonClosed.push(s);
    else closed.push(s);
  }
  const newestClosed = [...closed]
    .sort((a, b) => String(b.updated_at || "").localeCompare(String(a.updated_at || "")))
    .slice(0, BOARD_CLOSED_VISIBLE);
  const keep = new Set([...nonClosed, ...newestClosed]);
  return { shown: results.filter((s) => keep.has(s)), hiddenCount: results.length - keep.size };
}

// Keys of cards whose session list has been expanded via the "+N more" pill.
const expandedBoardKeys = new Set();

// Standalone toggle state and last board payload (for in-place re-renders).
let showStandaloneCards = false;
let lastBoardData = null;
// Set when the new-session modal is opened via "Pre-release Audit"; the submit
// handler seeds the composer with the audit prompt after creating the session.
let preReleaseAuditPending = false;
let preReleaseAuditPrompt = "";
let boardTitleEl = null;
let boardClearBtn = null;
let boardCardsContainer = null;

// ── factory board filters (issue #81) ─────────────
const BOARD_STATE_FILTERS = [
  { id: "all", label: "All" },
  { id: "active", label: "Open & Active" },
  { id: "backlog", label: "Backlog" },
  { id: "in-review", label: "In Review" },
  { id: "needs-human", label: "Needs Human" },
  { id: "closed", label: "Merged / Closed" },
  { id: "archived", label: "Archived" },
];
const BOARD_STATE_IDS = new Set(BOARD_STATE_FILTERS.map((f) => f.id));

// ── factory board sorting (issue #123) ─────────────
const BOARD_SORT_OPTIONS = [
  { id: "default", label: "Default" },
  { id: "created-asc", label: "Created: oldest first" },
  { id: "created-desc", label: "Created: newest first" },
  { id: "updated-asc", label: "Updated: oldest first" },
  { id: "updated-desc", label: "Updated: newest first" },
  { id: "completed-asc", label: "Completed: earliest first" },
  { id: "completed-desc", label: "Completed: latest first" },
  { id: "issue-asc", label: "Issue #: low → high" },
  { id: "issue-desc", label: "Issue #: high → low" },
  { id: "pr-asc", label: "PR #: low → high" },
  { id: "pr-desc", label: "PR #: high → low" },
];
const BOARD_SORT_IDS = new Set(BOARD_SORT_OPTIONS.map((f) => f.id));

function loadBoardFilters() {
  const raw = store.get("boardFilters", null) || {};
  return {
    state: raw && BOARD_STATE_IDS.has(raw.state) ? raw.state : "all",
    repo: raw && typeof raw.repo === "string" ? raw.repo : "all",
    search: raw && typeof raw.search === "string" ? raw.search : "",
    sort: raw && BOARD_SORT_IDS.has(raw.sort) ? raw.sort : "default",
  };
}

let boardFilters = loadBoardFilters();
function saveBoardFilters() { store.set("boardFilters", boardFilters); }
function boardFiltersActive() {
  return boardFilters.state !== "all" || boardFilters.repo !== "all" || boardFilters.search.trim() !== "" || boardFilters.sort !== "default";
}
function cardLabels(card) {
  const issue = card && card.issue;
  const pr = card && card.pr;
  const labels = [];
  const seen = new Set();
  for (const l of [...(issue && Array.isArray(issue.labels) ? issue.labels : []), ...(pr && Array.isArray(pr.labels) ? pr.labels : [])]) {
    const s = l == null ? "" : String(l).trim();
    if (!s) continue;
    const key = s.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    labels.push(s);
  }
  return labels;
}
function cardNeedsHuman(card) {
  if (liveCardSessions(card).some((s) => s && s.status === "needs-attention")) return true;
  return cardLabels(card).some((l) => l.toLowerCase() === "needs-human");
}
function boardCreatedAt(card) {
  // Card creation = min non-archived session started_at (GitHub-side
  // created_at is not sent on the board payload).
  let best = "";
  for (const s of liveCardSessions(card)) {
    const t = s ? String(s.started_at || "").trim() : "";
    if (t && (best === "" || t < best)) best = t;
  }
  return best || null;
}

function boardUpdatedAt(card) {
  // Mirrors boardCardUpdatedAt in pkg/hub/taskwatcher.go: max non-archived
  // session updated_at (fallback started_at), then the issue's updated_at.
  let best = "";
  for (const s of liveCardSessions(card)) {
    if (!s) continue;
    let t = String(s.updated_at || "").trim();
    if (t === "") t = String(s.started_at || "").trim();
    if (t && t > best) best = t;
  }
  if (best === "" && card && card.issue) {
    best = String(card.issue.updated_at || "").trim();
  }
  return best || null;
}

function boardCompletedAt(card) {
  // Completion signal priority: PR merged_at → issue closed_at → max session ended_at.
  const pr = card && card.pr;
  if (pr && String(pr.merged_at || "").trim()) return String(pr.merged_at).trim();
  const issue = card && card.issue;
  if (issue && String(issue.closed_at || "").trim()) return String(issue.closed_at).trim();
  let best = "";
  for (const s of liveCardSessions(card)) {
    if (!s) continue;
    const t = String(s.ended_at || "").trim();
    if (t && t > best) best = t;
  }
  return best || null;
}

function boardSortValue(sortId, card) {
  switch (sortId) {
    case "created-asc":
    case "created-desc":
      return boardCreatedAt(card);
    case "updated-asc":
    case "updated-desc":
      return boardUpdatedAt(card);
    case "completed-asc":
    case "completed-desc":
      return boardCompletedAt(card);
    case "issue-asc":
    case "issue-desc": {
      const n = boardIssueNumber(card);
      return n > 0 ? n : null;
    }
    case "pr-asc":
    case "pr-desc": {
      const n = boardPRNumber(card);
      return n > 0 ? n : null;
    }
    default:
      return null;
  }
}

function boardSortTieBreak(x, y) {
  const rc = String((x.card && x.card.repo) || "").localeCompare(String((y.card && y.card.repo) || ""));
  if (rc) return rc;
  return x.idx - y.idx; // current server order
}

// Sorts a copy of cards by the active sort; never mutates the input list.
// Cards with no value for the sort always sort last in both directions.
function sortBoardCardsList(cards, sortId) {
  if (!sortId || sortId === "default") return cards.slice();
  const dir = sortId.endsWith("-desc") ? -1 : 1;
  return cards
    .map((card, idx) => ({ card, idx, key: boardSortValue(sortId, card) }))
    .sort((x, y) => {
      const xMissing = x.key == null, yMissing = y.key == null;
      if (xMissing && yMissing) return boardSortTieBreak(x, y);
      if (xMissing) return 1;
      if (yMissing) return -1;
      let c;
      if (typeof x.key === "number") c = x.key - y.key;
      else c = String(x.key) < String(y.key) ? -1 : String(x.key) > String(y.key) ? 1 : 0;
      if (c !== 0) return c * dir;
      return boardSortTieBreak(x, y);
    })
    .map((w) => w.card);
}

function boardIssueN(card) { return boardIssueNumber(card) || 0; }
function boardPRN(card) { return boardPRNumber(card) || 0; }
function cardOpenActive(card) {
  return isActiveCard(card) || (boardIssueN(card) > 0 && boardIssueOpen(card)) || (boardPRN(card) > 0 && boardPROpen(card));
}
function cardSessionsList(card) {
  return card && Array.isArray(card.sessions) ? card.sessions : [];
}
function cardHasLiveSession(card) {
  return cardSessionsList(card).some((s) => s && !s.archived);
}
function cardHasArchivedSession(card) {
  return cardSessionsList(card).some((s) => s && s.archived);
}
function cardMatchesState(card, state) {
  if (state === "archived") return cardHasArchivedSession(card);
  // In every default view, cards composed entirely of archived sessions are
  // hidden client-side (the archived sessions stay in the payload so the
  // archived filter and Unarchive button can find them); archived sessions
  // are also stripped client-side in cardSessionsForView. Cards with no
  // sessions are unaffected.
  const sessions = cardSessionsList(card).some((s) => s);
  if (sessions && !cardHasLiveSession(card)) return false;
  switch (state) {
    case "all": return true;
    case "active": return cardOpenActive(card);
    case "backlog": return boardIssueN(card) > 0 && boardIssueOpen(card) && boardPRN(card) <= 0;
    case "in-review": return boardPRN(card) > 0 && boardPROpen(card);
    case "needs-human": return cardNeedsHuman(card);
    case "closed": return !cardOpenActive(card);
    default: return true;
  }
}
function cardSearchText(card) {
  const issue = card && card.issue;
  const pr = card && card.pr;
  const issueN = boardIssueN(card);
  const prN = boardPRN(card);
  const parts = [String((card && card.repo) || "")];
  if (issueN) parts.push(`#${issueN}`, `issue #${issueN}`, String(issueN));
  if (prN) parts.push(`#${prN}`, `pr #${prN}`, String(prN));
  if (issue && issue.title) parts.push(String(issue.title));
  if (pr && pr.title) parts.push(String(pr.title));
  for (const l of cardLabels(card)) parts.push(l);
  return parts.join(" ").toLowerCase();
}
function cardMatchesSearch(card, q) {
  const needle = String(q || "").trim().toLowerCase();
  if (!needle) return true;
  return cardSearchText(card).includes(needle);
}
function cardMatchesRepo(card, repo) {
  return repo === "all" || String((card && card.repo) || "") === repo;
}
function matchBoardFilters(card) {
  return cardMatchesState(card, boardFilters.state)
    && cardMatchesRepo(card, boardFilters.repo)
    && cardMatchesSearch(card, boardFilters.search);
}
function distinctBoardRepos(allCards) {
  const seen = new Set();
  for (const c of allCards) { const r = c && c.repo; if (r) seen.add(r); }
  return [...seen].sort();
}

function renderBoardSession(s) {
  const btn = el("button", "bsess" + (s && s.archived ? " archived" : ""));
  btn.type = "button";
  btn.title = s.session_id || "";
  const kind = s.session_kind && s.session_kind !== "interactive" ? `[${s.session_kind}] ` : "";
  const name = s.session_name || (s.session_id ? s.session_id.slice(0, 8) : "session");
  btn.append(el("span", "kind", kind), el("span", "bsess-name", name));
  if (s.status) btn.append(el("span", "badge " + s.status, s.status));
  btn.onclick = () => {
    setView(VIEWS.SESSIONS);
    selectSession(s.session_id, true);
  };
  return btn;
}

// ── factory board write controls (issue #62) ─────────────
// Written only when the hub authoritatively reports write access; anything
// else renders a strictly read-only board. Defaults to false (read-only).
let canWriteGitHub = false;

function boardIssueNumber(card) {
  const issue = card.issue;
  return issue ? issue.number : card.issue_number;
}

function boardPRNumber(card) {
  const pr = card.pr;
  if (pr && pr.number) return pr.number;
  return fallbackPrNumber(card) || 0;
}

// Issue is open/unknown when it has no recorded state or is explicitly open.
// When the issue object is missing entirely, only treat the card as open if
// the card is not closed (at least one non-closed session) — closed cards
// whose GitHub metadata hasn't loaded must classify as Merged / Closed.
function boardIssueOpen(card) {
  const issue = card.issue;
  if (issue) return issue.state !== "closed";
  return !isClosedCard(card);
}

// PR is open/unknown unless recorded merged-or-closed. When the PR object is
// missing entirely, only treat the card as open if the card is not closed.
function boardPROpen(card) {
  const pr = card.pr;
  if (!pr) return !isClosedCard(card);
  if (pr.merged) return false;
  return pr.state !== "closed";
}

function boardLatestWriteBranchWip(card) {
  const wip = liveCardSessions(card).filter((s) => s && s.session_kind === "write-branch" && s.has_wip_patch && String(s.run_id || "").trim());
  return wip.length ? wip[0] : null;
}

async function postBoardAction(url, payload) {
  const r = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error((data && data.error) || `HTTP ${r.status}`);
  return data;
}

function setCardFeedback(feedback, text, kind) {
  if (!feedback) return;
  feedback.hidden = false;
  feedback.textContent = text;
  feedback.className = "board-action-feedback " + kind;
}

function hideCardFeedback(feedback) {
  if (!feedback) return;
  feedback.hidden = true;
  feedback.textContent = "";
}

// ── board archive controls (issue #114) ─────────────
// Archive is a hub-local flag; it still renders only when the board write
// path is available (canWriteGitHub), consistent with addBoardActions.
function postArchiveVerdict(id, verb) {
  return fetch(`/api/sessions/${encodeURIComponent(id)}/${verb}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: "{}",
  }).then(async (r) => {
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error((data && data.error) || `HTTP ${r.status}`);
    return data;
  });
}

function addArchiveActions(wrap, card) {
  const viewArchived = boardFilters.state === "archived";
  const sessions = card && Array.isArray(card.sessions) ? card.sessions : [];
  // Default view: archive the closed sessions on the card (none archived).
  // Archived view: unarchive the archived sessions on the card.
  const targets = viewArchived
    ? sessions.filter((s) => s && s.archived)
    : sessions.filter((s) => s && !s.archived && s.status === "closed");
  if (!targets.length) return;
  const verb = viewArchived ? "unarchive" : "archive";
  const row = el("div", "board-actions");
  const feedback = el("div", "board-action-feedback");
  feedback.hidden = true;
  const b = el("button", "bact archive", viewArchived ? "Unarchive" : "Archive");
  b.type = "button";
  b.title = viewArchived
    ? "Unarchive every archived session on this card"
    : "Archive every closed session on this card";
  b.onclick = async () => {
    b.disabled = true;
    hideCardFeedback(feedback);
    const failures = [];
    for (const sess of targets) {
      try { await postArchiveVerdict(sess.session_id, verb); }
      catch (e) { failures.push(`${String(sess.session_id || "?").slice(0, 8)}: ${e && e.message ? e.message : "failed"}`); }
    }
    if (failures.length) {
      setCardFeedback(feedback, "partial failure — " + failures.join("; "), "err");
      b.disabled = false;
      return;
    }
    setCardFeedback(feedback, viewArchived ? "✓ unarchived" : "✓ archived", "ok");
    void loadBoard();
  };
  row.append(b);
  wrap.append(row, feedback);
}

function addBoardActions(wrap, card) {
  const issueN = boardIssueNumber(card);
  const prNum = boardPRNumber(card);
  const prMerged = !!(card.pr && card.pr.merged);
  const noPRYet = !prNum;
  const wip = boardLatestWriteBranchWip(card);

  const wantSolve = issueN > 0 && boardIssueOpen(card) && noPRYet;
  const wantFix = prNum > 0 && boardPROpen(card);
  const wantResume = !!wip && !prMerged && (prNum > 0 || issueN > 0);
  const plannerSession = liveCardSessions(card).find((s) => s && s.session_kind === "planner");
  // Remaining drafts must stay submittable even once the session carries an
  // issue number (and even once the card is linked to an issue). The only
  // exception: a closed session that is already linked to an issue — its
  // drafts were submitted, so re-offering "Submit as Issue" invites duplicates.
  const wantPlannerSubmit = !!plannerSession && !(plannerSession.status === "closed" && Number(plannerSession.issue_number) > 0);
  // Unlinked planner session + no card issue: allow linking the issue number.
  const wantLinkIssue = !!plannerSession && !issueN;
  // An in-flight write-branch run on this card must never be double-triggered.
  const inFlight = liveCardSessions(card).some((s) => s && s.session_kind === "write-branch" && (s.status === "active" || s.status === "needs-attention"));
  if (!wantPlannerSubmit && !wantLinkIssue && !wantSolve && !wantFix && !wantResume) return;

  const row = el("div", "board-actions");
  const guidance = el("div", "board-guidance");
  guidance.hidden = true;
  const feedback = el("div", "board-action-feedback");
  feedback.hidden = true;
  const buttons = [];
  const setBusy = (busy) => { for (const entry of buttons) entry.b.disabled = entry.disabledAlways || busy; };

  const showLinkIssueGuidance = () => {
    guidance.hidden = false;
    guidance.textContent = "";
    const label = el("span", "board-guidance-label", "Link issue #");
    const issueInput = el("input", "board-link-issue-input");
    issueInput.type = "number";
    issueInput.min = "0";
    issueInput.step = "1";
    issueInput.placeholder = "e.g. 74 (0 to unlink)";
    issueInput.title = "GitHub issue number to link this planner session to";
    const acts = el("div", "guidance-actions");
    const go = el("button", "bact primary", "Link");
    go.type = "button";
    const cancel = el("button", "bact", "Cancel");
    cancel.type = "button";
    const submit = async () => {
      const raw = String(issueInput.value == null ? "" : issueInput.value).trim();
      if (!/^\d+$/.test(raw)) {
        setCardFeedback(feedback, "issue number must be a non-negative integer", "err");
        return;
      }
      const n = parseInt(raw, 10);
      guidance.hidden = true;
      guidance.textContent = "";
      setBusy(true);
      hideCardFeedback(feedback);
      try {
        const r = await fetch(`/api/sessions/${encodeURIComponent(plannerSession.session_id)}/settings`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ issue_number: n }),
        });
        const data = await r.json().catch(() => ({}));
        if (!r.ok) throw new Error((data && data.error) || `HTTP ${r.status}`);
        setCardFeedback(feedback, n > 0 ? `✓ linked issue #${n}` : "✓ issue unlinked", "ok");
        void loadBoard();
      } catch (e) {
        setCardFeedback(feedback, e && e.message ? e.message : "link failed", "err");
      } finally {
        setBusy(false);
      }
    };
    go.onclick = () => { void submit(); };
    cancel.onclick = () => { guidance.hidden = true; guidance.textContent = ""; };
    acts.append(go, cancel);
    const inputRow = el("div", "guidance-link-row");
    inputRow.append(label, issueInput);
    guidance.append(inputRow, acts);
  };

  const showGuidance = (mode, prNumberArg) => {
    guidance.hidden = false;
    guidance.textContent = "";
    const ta = document.createElement("textarea");
    ta.rows = 2;
    ta.placeholder = mode === "solve" ? "Optional extra instructions for /solve…" : "Optional extra instructions for /fix…";
    const acts = el("div", "guidance-actions");
    const go = el("button", "bact primary", "Dispatch");
    go.type = "button";
    const cancel = el("button", "bact", "Cancel");
    cancel.type = "button";
    const dispatch = async () => {
      const instructions = ta.value.trim();
      guidance.hidden = true;
      guidance.textContent = "";
      setBusy(true);
      hideCardFeedback(feedback);
      try {
        if (mode === "solve") {
          await postBoardAction("/api/board/solve", { repo: card.repo, issue_number: issueN, extra_instructions: instructions });
        } else {
          await postBoardAction("/api/board/fix", { repo: card.repo, pr_number: prNumberArg, extra_instructions: instructions });
        }
        setCardFeedback(feedback, mode === "solve" ? "✓ /solve dispatched" : "✓ /fix dispatched", "ok");
        void loadBoard();
      } catch (e) {
        setCardFeedback(feedback, e && e.message ? e.message : "action failed", "err");
      } finally {
        setBusy(false);
      }
    };
    go.onclick = () => { void dispatch(); };
    cancel.onclick = () => { guidance.hidden = true; guidance.textContent = ""; };
    acts.append(go, cancel);
    guidance.append(ta, acts);
  };

  const wireButton = (label, onClick, disabledAlways = false) => {
    const b = el("button", "bact", label);
    b.type = "button";
    if (disabledAlways) b.disabled = true;
    b.onclick = () => { void onClick(); };
    buttons.push({ b, disabledAlways });
    row.append(b);
    return b;
  };

  if (wantPlannerSubmit) {
    wireButton("Submit as Issue", () => openSubmitIssueModal(plannerSession.session_id, card.repo));
  }
  if (wantLinkIssue) wireButton("Link Issue #", () => showLinkIssueGuidance());
  if (wantSolve) wireButton(inFlight ? "Solving…" : "Solve", () => showGuidance("solve"), inFlight);
  if (wantFix) wireButton(inFlight ? "Fixing…" : "Fix", () => showGuidance("fix", prNum), inFlight);
  if (wantResume) wireButton("Resume WIP", async () => {
    setBusy(true);
    hideCardFeedback(feedback);
    try {
      const runId = String(wip.run_id).trim();
      if (prNum > 0) {
        await postBoardAction("/api/board/fix", { repo: card.repo, pr_number: prNum, resume_run_id: runId });
      } else {
        await postBoardAction("/api/board/solve", { repo: card.repo, issue_number: issueN, resume_run_id: runId });
      }
      setCardFeedback(feedback, "✓ resume dispatched", "ok");
      void loadBoard();
    } catch (e) {
      setCardFeedback(feedback, e && e.message ? e.message : "resume failed", "err");
    } finally {
      setBusy(false);
    }
  });

  wrap.append(row, guidance, feedback);
}

// Compact per-card resource rollup (issue #141): sum cpu_sec/throttled_sec
// across the card's sessions and take the max peak_mem_bytes. All-zero
// summaries are treated as absent (ResourceSummary.IsZero semantics), and the
// segment is hidden entirely when nothing carries resource data.
function boardResourceRollup(sessions) {
  let cpuSec = 0, throttledSec = 0, peakMem = 0, hasData = false;
  for (const sess of sessions || []) {
    const rs = sess && sess.resource_summary;
    if (!rs) continue;
    if (!rs.cpu_sec && !rs.throttled_sec && !rs.peak_mem_bytes) continue;
    hasData = true;
    cpuSec += rs.cpu_sec || 0;
    throttledSec += rs.throttled_sec || 0;
    peakMem = Math.max(peakMem, rs.peak_mem_bytes || 0);
  }
  if (!hasData) return "";
  const parts = [];
  if (cpuSec > 0) {
    parts.push(`CPU ${cpuSec >= 60 ? (cpuSec / 60).toFixed(1) + "m" : cpuSec.toFixed(1) + "s"}`);
    if (throttledSec > 0) parts.push(`${Math.round((throttledSec / cpuSec) * 100)}% throttled`);
  }
  if (peakMem > 0) parts.push(`peak ${metricsFmtBytes(peakMem)}`);
  return parts.join(" · ");
}

function renderBoardCard(card) {
  const results = cardSessionsForView(card);
  const wrap = el("article", "board-card" + (isActiveCard(card) ? " live" : ""));
  const head = el("div", "board-card-head");
  head.append(el("span", "board-repo", card.repo || "(no repo)"));
  const issue = card.issue;
  const issueN = issue ? issue.number : card.issue_number;
  if (issueN) {
    if (issue && issue.html_url) {
      const a = el("a", "board-link", `issue #${issueN}`);
      a.href = issue.html_url; a.target = "_blank"; a.rel = "noopener noreferrer";
      head.append(a);
    } else {
      head.append(el("span", "dim", `issue #${issueN}`));
    }
  }
  const pr = card.pr;
  if (pr) {
    const a = el("a", "board-link", `PR #${pr.number}`);
    if (pr.html_url) { a.href = pr.html_url; a.target = "_blank"; a.rel = "noopener noreferrer"; }
    head.append(a);
    if (pr.title) head.append(el("span", "board-pr-title", pr.title));
  } else {
    const prN = fallbackPrNumber(card);
    if (prN) head.append(el("span", "dim", `PR #${prN}`));
    else if (isPipelineCard(card)) head.append(el("span", "dim", "no PR yet"));
    if (issue && issue.title) head.append(el("span", "board-issue-title", issue.title));
  }
  wrap.append(head);

  const labels = cardLabels(card);
  if (labels.length) {
    const labelsRow = el("div", "board-labels");
    for (const label of labels) {
      const warn = label.toLowerCase() === "needs-human";
      labelsRow.append(el("span", "blab" + (warn ? " warn" : ""), label));
    }
    wrap.append(labelsRow);
  }

  const chips = el("div", "board-chips");
  for (const c of stageChips(card)) chips.append(el("span", "bchip " + c.cls, c.text));
  if (card.release && card.release.tag) {
    const chip = el("button", "bchip release", card.release.tag);
    chip.type = "button";
    chip.classList.add("release-chip");
    chip.title = "Show what shipped in this release";
    chip.onclick = () => openReleaseModal(card);
    chips.append(chip);
  }
  wrap.append(chips);

  if (pr) {
    const diff = el("div", "board-line board-diff");
    const files = pr.changed_files || 0;
    diff.append(el("span", "", `${files} file${files === 1 ? "" : "s"}, +${fmtNum(pr.additions || 0)} −${fmtNum(pr.deletions || 0)}`));
    const policy = card.policy;
    if (policy) {
      const problems = policyProblems(policy);
      if (problems.length) {
        const chip = el("button", "bchip warn policy-chip", `⚠ no auto-merge${problems.length > 1 ? ` ·${problems.length}` : ""}`);
        chip.type = "button";
        chip.title = "Why is this PR blocked from auto-merge? Click to see details";
        chip.onclick = () => openPolicyModal(card);
        diff.append(chip);
      } else {
        diff.append(el("span", "bchip pass", "auto-merge ✓"));
      }
    }
    wrap.append(diff);
  }

  const s = card.stats || {};
  const statParts = [];
  const tokenText = fmtTokens(s.tokens);
  if (tokenText) statParts.push(`tokens ${tokenText}`);
  statParts.push(`${fmtNum(s.tool_calls || 0)} tools`);
  statParts.push(`review ×${s.review_sessions || 0}`);
  statParts.push(`fix ×${s.fix_sessions || 0}`);
  statParts.push(`wakeups ${s.wakeups || 0}`);
  const resourceRollup = boardResourceRollup(results);
  if (resourceRollup) statParts.push(resourceRollup);
  wrap.append(el("div", "board-line board-stats", statParts.join(" · ")));

  if (results.length) {
    const row = el("div", "board-sessions");
    const key = cardKey(card);
    const expanded = expandedBoardKeys.has(key);
    const { shown, hiddenCount } = visibleSessionsFor(card);
    const toRender = expanded ? results : shown;
    for (const sess of toRender) row.append(renderBoardSession(sess));
    if (hiddenCount > 0) {
      const pill = el("button", "bsess more", expanded ? "show less" : `+${hiddenCount} more`);
      pill.type = "button";
      pill.title = expanded ? "Collapse sessions" : `Show ${hiddenCount} more session${hiddenCount === 1 ? "" : "s"}`;
      pill.onclick = () => {
        if (expanded) expandedBoardKeys.delete(key);
        else expandedBoardKeys.add(key);
        renderBoard(lastBoardData);
      };
      row.append(pill);
    }
    wrap.append(row);
  }
  if (canWriteGitHub) {
    addBoardActions(wrap, card);
    addArchiveActions(wrap, card);
  }
  return wrap;
}

function renderBoardError(e) {
  const box = $("#board");
  box.textContent = "";
  const head = el("div", "board-head");
  head.append(el("span", "board-title", "factory"));
  box.append(head);
  box.append(el("div", "board-error", `Board unavailable — ${e && e.message ? e.message : "fetch failed"}. The sessions view is unaffected.`));
}

// ──────────────────────────────────────────────── planner draft → issue

// extractIssueDraft parses a planner draft's assistant message into
// { title, body }. The planner writes `Title: <title>` (or a leading `# Heading`)
// followed by a body that starts at `## Problem` (or the remaining markdown).
// Unstructured messages fall back to an empty title + the full message text.
function extractIssueDraft(text) {
  const raw = String(text ?? "").trim();
  const titleMatch = /^\s*Title\s*:\s*(.+?)\s*$/mi.exec(raw);
  const headingMatch = /^#\s+(.+?)\s*$/m.exec(raw);
  const title = titleMatch ? titleMatch[1].trim() : (headingMatch ? headingMatch[1].trim() : "");
  const problemMatch = /^##\s+Problem\s*$/m.exec(raw);
  if (problemMatch) {
    return { title, body: raw.slice(problemMatch.index).trim() };
  }
  let body = raw;
  if (titleMatch) {
    body = (raw.slice(0, titleMatch.index) + "\n" + raw.slice(titleMatch.index + titleMatch[0].length)).trim();
  }
  return { title, body };
}

// Marker comments that wrap a planner draft block. They are HTML comments,
// so DOMPurify.sanitize in renderMarkdown() strips them and they stay
// invisible in the rendered transcript.
const ISSUE_DRAFT_BEGIN = "<!-- BEGIN issue-draft -->";
const ISSUE_DRAFT_END = "<!-- END issue-draft -->";

// stripFencedCodeBlocks removes fenced code blocks (``` or ~~~, any length)
// so marked drafts written inside them are ignored. Inline code spans are kept.
function stripFencedCodeBlocks(text) {
  return String(text ?? "").replace(/^[ \t]*(`{3,}|~{3,})[^\n]*\r?\n[\s\S]*?^[ \t]*(`{3,}|~{3,})[ \t]*$/gm, "");
}

// extractMarkedDrafts scans one message's text for marked issue-draft blocks.
// Blocks with no usable content are skipped; an unterminated block is ignored.
function extractMarkedDrafts(text) {
  const stripped = stripFencedCodeBlocks(text);
  const drafts = [];
  let idx = 0;
  for (;;) {
    const begin = stripped.indexOf(ISSUE_DRAFT_BEGIN, idx);
    if (begin === -1) break;
    const end = stripped.indexOf(ISSUE_DRAFT_END, begin + ISSUE_DRAFT_BEGIN.length);
    if (end === -1) break;
    const block = stripped.slice(begin + ISSUE_DRAFT_BEGIN.length, end).trim();
    if (block) drafts.push(extractIssueDraft(block));
    idx = end + ISSUE_DRAFT_END.length;
  }
  return drafts;
}

// extractIssueDrafts takes the transcript's messages and returns an array of
// { title, body } drafts. It scans assistant messages for marked blocks,
// taking the LATEST message containing one or more; marked blocks inside
// fenced code blocks are ignored. When no message carries a marked block, it
// falls back to the single-draft extractIssueDraft behavior on the latest
// assistant message (back-compat). Returns [] when there is no assistant text.
function extractIssueDrafts(messages) {
  const list = Array.isArray(messages) ? messages : [];
  for (let i = list.length - 1; i >= 0; i--) {
    const m = list[i];
    if (!m || m.role !== "assistant") continue;
    const t = textOf(m.content);
    if (!t || !t.trim()) continue;
    const drafts = extractMarkedDrafts(t);
    if (drafts.length) return drafts;
  }
  for (let i = list.length - 1; i >= 0; i--) {
    const m = list[i];
    if (!m || m.role !== "assistant") continue;
    const t = textOf(m.content);
    if (t && t.trim()) return [extractIssueDraft(t)];
  }
  return [];
}

// loadLatestAssistantText fetches the session transcript and returns the text of
// the latest non-empty assistant message ("" when unavailable).
async function loadLatestAssistantText(sessionId) {
  try {
    // Best-effort flush so an active session's latest assistant message is
    // written to the store before we read the transcript. Fire-and-forget:
    // any failure (503, not running, network) falls through to the read.
    await fetch(`/s/${encodeURIComponent(sessionId)}/api/flush`, { method: "POST", headers: { "Content-Type": "application/json" }, body: "{}" }).catch(() => {});
    const r = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/transcript`);
    if (!r.ok) return "";
    const data = await r.json();
    const msgs = (data && Array.isArray(data.messages)) ? data.messages : [];
    for (let i = msgs.length - 1; i >= 0; i--) {
      const m = msgs[i];
      if (!m || m.role !== "assistant") continue;
      const t = textOf(m.content);
      if (t && t.trim()) return t;
    }
  } catch (_) { /* fail open — the modal opens with whatever is available */ }
  return "";
}

const plannerDraftCountCache = new Map();

// updatePlannerSubmitLabel refreshes a planner submit button's label once the
// draft count is known: "Issue drafts (N)" when a session carries N>1 drafts.
// Cached by (sessionId, updatedAt) and strictly read-only (never flushes) so
// session_updated SSE repaints cannot trigger a flush -> SSE feedback loop.
function updatePlannerSubmitLabel(btn, sessionId, updatedAt = "") {
  if (!btn || !sessionId) return;
  const apply = (count) => {
    if (count > 1) btn.textContent = `Issue drafts (${count})`;
  };
  const key = String(updatedAt || "");
  const cached = plannerDraftCountCache.get(sessionId);
  if (cached && cached.key === key) {
    if (cached.count != null) {
      apply(cached.count);
      return;
    }
    if (cached.promise) {
      cached.promise.then((drafts) => apply(drafts.length)).catch(() => {});
      return;
    }
  }
  const entry = { key, count: null, promise: null };
  const promise = loadIssueDrafts(sessionId, { flush: false }).then((drafts) => {
    if (plannerDraftCountCache.get(sessionId) === entry) {
      entry.count = drafts.length;
      entry.promise = null;
    }
    return drafts;
  });
  entry.promise = promise;
  plannerDraftCountCache.set(sessionId, entry);
  promise.then((drafts) => apply(drafts.length)).catch(() => {});
}

// loadIssueDrafts optionally flushes a live session best-effort, fetches the
// transcript, and returns extractIssueDrafts() over its messages ([] on failure).
async function loadIssueDrafts(sessionId, { flush = false } = {}) {
  try {
    // Only flush on explicit user actions (opening the modal) for live
    // sessions; passive topbar label probes must never flush or they trigger
    // a session_updated -> paintTopbar -> flush feedback loop.
    if (flush && isLiveSession(H.sessions.get(sessionId))) {
      await fetch(`/s/${encodeURIComponent(sessionId)}/api/flush`, { method: "POST", headers: { "Content-Type": "application/json" }, body: "{}" }).catch(() => {});
    }
    const r = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/transcript`);
    if (!r.ok) return [];
    const data = await r.json();
    const msgs = (data && Array.isArray(data.messages)) ? data.messages : [];
    return extractIssueDrafts(msgs);
  } catch (_) { return []; }
}

// openSubmitIssueModal extracts drafts from the session's latest assistant
// message and opens the issue modal pre-filled with the session's repo, the
// first extracted draft, kept solve checkbox, and the session_id attached.
// With N>1 drafts the modal shows a per-draft picker; submission is one issue
// per user action through the same POST /api/board/issues path.
async function openSubmitIssueModal(sessionId, fallbackRepo) {
  const meta = H.sessions.get(sessionId);
  const repo = (meta && meta.repo) || fallbackRepo || "";
  const drafts = sessionId ? await loadIssueDrafts(sessionId, { flush: true }) : [];
  if (sessionId) {
    plannerDraftCountCache.set(sessionId, {
      key: String((meta && meta.updated_at) || ""),
      count: drafts.length,
      promise: null,
    });
  }
  const draft = drafts[0] || { title: "", body: "" };
  showIssueModal({ repo, title: draft.title, body: draft.body, sessionId: sessionId || "", drafts });
}

function boardHeaderTitle() {
  const allCards = lastBoardData && Array.isArray(lastBoardData.cards) ? lastBoardData.cards : [];
  const pipelineCards = allCards.filter(isPipelineCard);
  const base = showStandaloneCards ? allCards : pipelineCards;
  const filtered = base.filter(matchBoardFilters);
  if (boardFiltersActive()) {
    return `factory — ${filtered.length} of ${base.length} task${base.length === 1 ? "" : "s"}`;
  }
  // Board header count: standalone-revealed view shows the pipeline split of
  // the total ("X of Y tasks"); otherwise the visible count ("X tasks").
  return showStandaloneCards
    ? `factory — ${pipelineCards.length} of ${allCards.length} task${allCards.length === 1 ? "" : "s"}`
    : `factory — ${base.length} task${base.length === 1 ? "" : "s"}`;
}

function boardEmptyMessage() {
  return boardFiltersActive() ? "No tasks match the active filters." : "No pipeline tasks yet.";
}

function populateBoardCards(container) {
  const allCards = lastBoardData && Array.isArray(lastBoardData.cards) ? lastBoardData.cards : [];
  const base = showStandaloneCards ? allCards : allCards.filter(isPipelineCard);
  const filtered = base.filter(matchBoardFilters);
  const sorted = sortBoardCardsList(filtered, boardFilters.sort);
  container.textContent = "";
  if (!sorted.length) {
    container.append(el("div", "board-empty dim", boardEmptyMessage()));
    return;
  }
  for (const card of sorted) container.append(renderBoardCard(card));
}

function applyBoardFilters() {
  if (boardTitleEl) boardTitleEl.textContent = boardHeaderTitle();
  if (boardClearBtn) boardClearBtn.hidden = !boardFiltersActive();
  if (boardCardsContainer) populateBoardCards(boardCardsContainer);
}

function renderBoard(data) {
  lastBoardData = data || null;
  const box = $("#board");
  box.textContent = "";
  const allCards = data && Array.isArray(data.cards) ? data.cards : [];
  const pipelineCards = allCards.filter(isPipelineCard);
  const standaloneCount = allCards.length - pipelineCards.length;
  // Drop a persisted repo filter that no longer exists in the payload.
  const repos = distinctBoardRepos(allCards);
  if (boardFilters.repo !== "all" && !repos.includes(boardFilters.repo)) {
    boardFilters.repo = "all";
    saveBoardFilters();
  }
  const head = el("div", "board-head");
  boardTitleEl = el("span", "board-title", boardHeaderTitle());
  head.append(boardTitleEl);
  if (standaloneCount > 0 || showStandaloneCards) {
    const toggle = el("button", "board-toggle", showStandaloneCards ? "Hide standalone" : "Show standalone");
    toggle.type = "button";
    toggle.title = showStandaloneCards ? "Hide standalone interactive / release-draft / analyst cards" : "Show standalone interactive / release-draft / analyst cards";
    toggle.onclick = () => { showStandaloneCards = !showStandaloneCards; renderBoard(lastBoardData); };
    head.append(toggle);
  }
  if (!data || !data.github_configured) {
    head.append(el("span", "board-hint", "GitHub not configured — issue/PR/checks shown from local meta only"));
  }
  if (canWriteGitHub) {
    const planTask = el("button", "btn primary board-plan-task", "+ Plan Task");
    planTask.type = "button";
    planTask.title = "Open the new-session dialog pre-selected to Plan Task (issue drafter)";
    planTask.onclick = () => openNewPlannerModal();
    const preReleaseAudit = el("button", "btn board-pre-release-audit", "Pre-release Audit");
    preReleaseAudit.type = "button";
    preReleaseAudit.title = "Open a planner session that audits everything merged since the last tag";
    preReleaseAudit.onclick = () => openPreReleaseAuditModal();
    const newIssue = el("button", "btn primary board-new-issue", "+ New Issue");
    newIssue.type = "button";
    newIssue.onclick = () => openIssueModal();
    head.append(planTask, preReleaseAudit, newIssue);
  }
  box.append(head);

  const filterBar = el("div", "board-filters");
  const stateWrap = el("label", "board-filter-item");
  stateWrap.append(el("span", "board-filter-label", "State"));
  const stateSel = el("select", "board-filter-state");
  for (const f of BOARD_STATE_FILTERS) {
    const o = el("option", null, f.label);
    o.value = f.id;
    stateSel.append(o);
  }
  stateSel.value = boardFilters.state;
  stateSel.addEventListener("change", () => {
    boardFilters.state = stateSel.value;
    saveBoardFilters();
    applyBoardFilters();
  });
  stateWrap.append(stateSel);
  const repoWrap = el("label", "board-filter-item");
  repoWrap.append(el("span", "board-filter-label", "Repo"));
  const repoSel = el("select", "board-filter-repo");
  const allOpt = el("option", null, "All repos");
  allOpt.value = "all";
  repoSel.append(allOpt);
  for (const r of repos) {
    const o = el("option", null, r);
    o.value = r;
    repoSel.append(o);
  }
  repoSel.value = boardFilters.repo;
  repoSel.addEventListener("change", () => {
    boardFilters.repo = repoSel.value;
    saveBoardFilters();
    applyBoardFilters();
  });
  repoWrap.append(repoSel);
  const sortWrap = el("label", "board-filter-item");
  sortWrap.append(el("span", "board-filter-label", "Sort"));
  const sortSel = el("select", "board-filter-sort");
  for (const f of BOARD_SORT_OPTIONS) {
    const o = el("option", null, f.label);
    o.value = f.id;
    sortSel.append(o);
  }
  sortSel.value = boardFilters.sort;
  sortSel.addEventListener("change", () => {
    boardFilters.sort = sortSel.value;
    saveBoardFilters();
    applyBoardFilters();
  });
  sortWrap.append(sortSel);
  const searchInput = el("input", "board-filter-search");
  searchInput.type = "search";
  searchInput.placeholder = "Search repo, issue, PR, title, labels…";
  searchInput.value = boardFilters.search;
  searchInput.addEventListener("input", () => {
    boardFilters.search = searchInput.value;
    saveBoardFilters();
    applyBoardFilters();
  });
  boardClearBtn = el("button", "board-filter-clear", "Clear");
  boardClearBtn.type = "button";
  boardClearBtn.hidden = !boardFiltersActive();
  boardClearBtn.onclick = () => {
    boardFilters.state = "all";
    boardFilters.repo = "all";
    boardFilters.search = "";
    boardFilters.sort = "default";
    saveBoardFilters();
    stateSel.value = "all";
    repoSel.value = "all";
    sortSel.value = "default";
    searchInput.value = "";
    applyBoardFilters();
  };
  filterBar.append(stateWrap, repoWrap, sortWrap, searchInput, boardClearBtn);
  box.append(filterBar);

  boardCardsContainer = el("div", "board-cards");
  populateBoardCards(boardCardsContainer);
  box.append(boardCardsContainer);
}

async function loadBoard() {
  if (currentView() !== VIEWS.FACTORY) return;
  try {
    const r = await fetch("/api/board");
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    renderBoard(await r.json());
  } catch (e) {
    renderBoardError(e);
  }
}

// Debounce (ms) for hub-event re-fetches of the board and metrics views.
// Overridable via window.REFRESH_DEBOUNCE_MS so the UI test suite can run
// fast; browsers never set it, so production keeps the 3s cadence.
const REFRESH_DEBOUNCE_MS = (typeof window !== "undefined" && window.REFRESH_DEBOUNCE_MS > 0)
  ? window.REFRESH_DEBOUNCE_MS
  : 3000;

let boardRefreshTimer = 0;
function scheduleBoardRefresh() {
  if (currentView() !== VIEWS.FACTORY) return;
  clearTimeout(boardRefreshTimer);
  boardRefreshTimer = setTimeout(() => loadBoard(), REFRESH_DEBOUNCE_MS);
}

function applyView(view) {
  const factory = view === VIEWS.FACTORY;
  const metrics = view === VIEWS.METRICS;
  $("#view-factory").classList.toggle("active", factory);
  $("#view-metrics").classList.toggle("active", metrics);
  $("#view-sessions").classList.toggle("active", !factory && !metrics);
  $("#board").hidden = !factory;
  $("#metrics").hidden = !metrics;
  $("#scroll").hidden = factory || metrics;
  $("#bottom").hidden = factory || metrics;
  if (factory || metrics) {
    // The board owns the view: hide any session-side banner/pill that was
    // already visible in the sessions view so it cannot leak over the board.
    $("#jump").hidden = true;
    $("#conn").hidden = true;
    $("#archive-banner").hidden = true;
    $("#busy-banner").hidden = true;
    $("#tb-title").textContent = factory ? "factory" : "metrics";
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
      // otherwise.
      const meta = H.currentMeta;
      // Mirror selectSession: the banner is hidden only for a live,
      // interactive, active session; every other state shows it.
      const showBanner = !(meta.running && meta.status === "active" && !isAutomatedSession(meta));
      if (showBanner) showArchiveBanner(meta);
      else $("#archive-banner").hidden = true;
    } else {
      $("#archive-banner").hidden = true;
      $("#tb-title").textContent = "Select or create a session";
    }
  }
}

function setView(view) {
  const next = view === VIEWS.FACTORY ? VIEWS.FACTORY : (view === VIEWS.METRICS ? VIEWS.METRICS : VIEWS.SESSIONS);
  if (next === currentView()) return;
  store.set("view", next);
  applyView(next);
  if (next === VIEWS.FACTORY) {
    stopMetricsPolling();
    hideMetricsChip();
    hideMetricsPopover();
    loadBoard();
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

// ── metrics view (issue #142) ─────────────────────────────
// Pure frontend roll-up over the existing /api/sessions and /api/board
// payloads: tokens & cache economy, compute right-sizing, and the factory
// funnel. No backend changes; hand-rolled aggregation only (zero-build).

const METRICS_WINDOWS = [
  { id: "24h", label: "24h", ms: 86400000 },
  { id: "7d", label: "7d", ms: 604800000 },
  { id: "30d", label: "30d", ms: 2592000000 },
  { id: "all", label: "All", ms: 0 },
];
const METRICS_WINDOW_IDS = new Set(METRICS_WINDOWS.map((w) => w.id));

function loadMetricsFilters() {
  const raw = store.get("metricsFilters", null) || {};
  return {
    window: raw && METRICS_WINDOW_IDS.has(raw.window) ? raw.window : "all",
    repo: raw && typeof raw.repo === "string" ? raw.repo : "all",
  };
}
let metricsFilters = loadMetricsFilters();
function saveMetricsFilters() { store.set("metricsFilters", metricsFilters); }

// Last payloads backing the view (re-aggregated in place on filter changes).
let lastMetricsSessions = null;
let lastMetricsBoard = null;

const fmtBytes = (n) => n == null ? "?" : n < 1024 ? n + "B" : n < 1048576 ? (n / 1024).toFixed(1) + "KiB" : n < 1073741824 ? (n / 1048576).toFixed(1) + "MiB" : (n / 1073741824).toFixed(1) + "GiB";
const fmtPct = (r) => r == null ? "—" : (r * 100).toFixed(0) + "%";
const fmtSecs = (n) => n == null ? "?" : String(Math.round(n * 10) / 10) + "s";

function metricsSessionTime(s) { return Date.parse((s && (s.updated_at || s.started_at)) || "") || 0; }

// Window (over updated_at/started_at) + repo filter over the raw session list.
function metricsFilteredSessions(sessions) {
  const win = METRICS_WINDOWS.find((w) => w.id === metricsFilters.window);
  const cutoff = win && win.ms ? Date.now() - win.ms : 0;
  return sessions.filter((s) => {
    if (metricsFilters.repo !== "all" && (s.repo || "") !== metricsFilters.repo) return false;
    if (cutoff && metricsSessionTime(s) < cutoff) return false;
    return true;
  });
}

function metricsDistinctRepos(sessions) {
  const set = new Set();
  for (const s of sessions) if (s.repo) set.add(s.repo);
  return [...set].sort();
}

// Token roll-up (camelCase token keys: input/output/cacheRead/cacheWrite) and
// the cache-hit ratio cacheRead / (input + cacheRead).
function metricsTokenTotals(sessions) {
  const t = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 };
  for (const s of sessions) {
    const tok = (s && s.tokens) || {};
    for (const k of Object.keys(t)) t[k] += Number(tok[k]) || 0;
  }
  const denom = t.input + t.cacheRead;
  return { ...t, total: denom + t.output + t.cacheWrite, cacheHit: denom > 0 ? t.cacheRead / denom : null };
}

function metricsTokenRows(sessions, keyFn) {
  const groups = new Map();
  for (const s of sessions) {
    const key = keyFn(s) || "(none)";
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(s);
  }
  return [...groups.entries()]
    .map(([key, list]) => ({ key, count: list.length, ...metricsTokenTotals(list) }))
    .sort((a, b) => b.total - a.total);
}

function metricsQuantile(sorted, q) {
  if (!sorted.length) return null;
  const pos = (sorted.length - 1) * q;
  const lo = Math.floor(pos);
  const hi = Math.ceil(pos);
  return sorted[lo] + (sorted[hi] - sorted[lo]) * (pos - lo);
}
const metricsMedian = (arr) => { const s = [...arr].sort((a, b) => a - b); return metricsQuantile(s, 0.5); };
const metricsP95 = (arr) => { const s = [...arr].sort((a, b) => a - b); return metricsQuantile(s, 0.95); };

// Per-kind compute profile: median/p95 of peak memory, cpu_sec, and the
// throttle ratio (throttled_sec / cpu_sec). Sessions without a resource
// roll-up (absent or all-zero summary) are skipped.
function metricsComputeRows(sessions) {
  const byKind = new Map();
  for (const s of sessions) {
    const rs = s && s.resource_summary;
    const cpu = Number(rs && rs.cpu_sec) || 0;
    const thr = Number(rs && rs.throttled_sec) || 0;
    const mem = Number(rs && rs.peak_mem_bytes) || 0;
    if (!cpu && !thr && !mem) continue;
    const kind = s.session_kind || "interactive";
    if (!byKind.has(kind)) byKind.set(kind, { mem: [], cpu: [], thr: [] });
    const g = byKind.get(kind);
    if (mem > 0) g.mem.push(mem);
    if (cpu > 0) { g.cpu.push(cpu); g.thr.push(thr / cpu); }
  }
  return [...byKind.entries()].map(([kind, g]) => ({
    kind,
    n: Math.max(g.mem.length, g.cpu.length),
    memMed: metricsMedian(g.mem), memP95: metricsP95(g.mem),
    cpuMed: metricsMedian(g.cpu), cpuP95: metricsP95(g.cpu),
    thrMed: metricsMedian(g.thr), thrP95: metricsP95(g.thr),
  })).sort((a, b) => a.kind.localeCompare(b.kind));
}

// Factory funnel: merged PRs and per-card review/fix medians from /api/board;
// end-reason grouping and WIP rescues from the (filtered) session list.
function metricsFunnel(sessions, board) {
  const cards = board && Array.isArray(board.cards) ? board.cards : [];
  const prNum = (c) => (c.pr && c.pr.number) || c.pr_number || 0;
  const prCards = cards.filter((c) => prNum(c) > 0);
  const merged = prCards.filter((c) => c.pr && c.pr.merged);
  const stat = (c, k) => Number((c.stats && c.stats[k]) || 0);
  const firstPass = merged.length
    ? merged.filter((c) => stat(c, "fix_sessions") === 0).length / merged.length
    : null;
  const reasons = new Map();
  for (const s of sessions) {
    const r = (s && s.end_reason) || "";
    reasons.set(r, (reasons.get(r) || 0) + 1);
  }
  return {
    prCards: prCards.length,
    merged: merged.length,
    medReview: metricsMedian(prCards.map((c) => stat(c, "review_sessions"))),
    medFix: metricsMedian(prCards.map((c) => stat(c, "fix_sessions"))),
    firstPass,
    reasons: [...reasons.entries()].sort((a, b) => b[1] - a[1]),
    wip: sessions.filter((s) => s && s.has_wip_patch).length,
  };
}

function metricsTable(headers, rows) {
  const table = el("table", "metrics-table");
  const hr = el("tr");
  for (const h of headers) hr.append(el("th", null, h));
  const thead = el("thead");
  thead.append(hr);
  table.append(thead);
  const tbody = el("tbody");
  for (const r of rows) {
    const tr = el("tr");
    for (const c of r) tr.append(el("td", null, c));
    tbody.append(tr);
  }
  table.append(tbody);
  return table;
}

function renderMetricsTokensPanel(sessions) {
  const panel = el("section", "metrics-panel");
  const t = metricsTokenTotals(sessions);
  panel.append(el("h3", "metrics-panel-title", "Tokens & cache"));
  panel.append(el("div", "metrics-line",
    `${sessions.length} sessions · ${fmtNum(t.total)} tokens (in ${fmtNum(t.input)} / out ${fmtNum(t.output)} / cache-read ${fmtNum(t.cacheRead)} / cache-write ${fmtNum(t.cacheWrite)}) · cache hit ${fmtPct(t.cacheHit)}`));
  const modelKey = (s) => {
    const mc = s && s.model_config;
    if (!mc || !(mc.provider || mc.modelId)) return "";
    return `${mc.provider || "?"}/${mc.modelId || "?"}`;
  };
  const grid = el("div", "metrics-groups");
  for (const [label, keyFn] of [
    ["By kind", (s) => s.session_kind || "interactive"],
    ["By repo", (s) => s.repo || ""],
    ["By model", modelKey],
  ]) {
    const wrap = el("div", "metrics-group");
    wrap.append(el("div", "metrics-group-label", label));
    wrap.append(metricsTable(["group", "n", "tokens", "in", "out", "cache hit"],
      metricsTokenRows(sessions, keyFn).map((r) => [r.key, r.count, fmtNum(r.total), fmtNum(r.input), fmtNum(r.output), fmtPct(r.cacheHit)])));
    grid.append(wrap);
  }
  panel.append(grid);
  return panel;
}

function renderMetricsComputePanel(sessions) {
  const panel = el("section", "metrics-panel");
  panel.append(el("h3", "metrics-panel-title", "Compute & right-sizing"));
  const rows = metricsComputeRows(sessions);
  if (!rows.length) {
    panel.append(el("div", "metrics-line dim", "No resource summaries in this window."));
    return panel;
  }
  panel.append(metricsTable(
    ["kind", "n", "peak mem med", "peak mem p95", "cpu med", "cpu p95", "throttle med", "throttle p95"],
    rows.map((r) => [r.kind, r.n, fmtBytes(r.memMed), fmtBytes(r.memP95), fmtSecs(r.cpuMed), fmtSecs(r.cpuP95), fmtPct(r.thrMed), fmtPct(r.thrP95)])));
  return panel;
}

function renderMetricsFunnelPanel(sessions, board) {
  const panel = el("section", "metrics-panel");
  panel.append(el("h3", "metrics-panel-title", "Factory funnel"));
  const f = metricsFunnel(sessions, board);
  panel.append(el("div", "metrics-line", `${f.merged} merged PR${f.merged === 1 ? "" : "s"} of ${f.prCards} card${f.prCards === 1 ? "" : "s"} with a PR`));
  panel.append(el("div", "metrics-line", `median review/fix sessions per PR card: ${f.medReview == null ? "?" : f.medReview} / ${f.medFix == null ? "?" : f.medFix}`));
  panel.append(el("div", "metrics-line", `first-pass approval: ${fmtPct(f.firstPass)} (merged cards with 0 fix sessions)`));
  panel.append(el("div", "metrics-line", `WIP-patch rescues: ${f.wip}`));
  panel.append(el("div", "metrics-group-label", "Sessions by end reason"));
  panel.append(metricsTable(["end reason", "n"], f.reasons.map(([r, n]) => [r || "(none)", n])));
  return panel;
}

function renderMetrics() {
  const box = $("#metrics");
  box.textContent = "";
  const all = lastMetricsSessions || [];
  const sessions = metricsFilteredSessions(all);
  const head = el("div", "board-head");
  head.append(el("span", "board-title", `metrics — ${sessions.length} of ${all.length} sessions`));
  box.append(head);

  // Filter bar mirroring the board filter bar: window + repo.
  const repos = metricsDistinctRepos(all);
  if (metricsFilters.repo !== "all" && !repos.includes(metricsFilters.repo)) {
    metricsFilters.repo = "all";
    saveMetricsFilters();
  }
  const bar = el("div", "board-filters");
  const winWrap = el("label", "board-filter-item");
  winWrap.append(el("span", "board-filter-label", "Window"));
  const winSel = el("select", "board-filter-window metrics-filter-window");
  for (const w of METRICS_WINDOWS) {
    const o = el("option", null, w.label);
    o.value = w.id;
    winSel.append(o);
  }
  winSel.value = metricsFilters.window;
  winSel.addEventListener("change", () => {
    metricsFilters.window = winSel.value;
    saveMetricsFilters();
    renderMetrics();
  });
  winWrap.append(winSel);
  const repoWrap = el("label", "board-filter-item");
  repoWrap.append(el("span", "board-filter-label", "Repo"));
  const repoSel = el("select", "board-filter-repo metrics-filter-repo");
  const allOpt = el("option", null, "All repos");
  allOpt.value = "all";
  repoSel.append(allOpt);
  for (const r of repos) {
    const o = el("option", null, r);
    o.value = r;
    repoSel.append(o);
  }
  repoSel.value = metricsFilters.repo;
  repoSel.addEventListener("change", () => {
    metricsFilters.repo = repoSel.value;
    saveMetricsFilters();
    renderMetrics();
  });
  repoWrap.append(repoSel);
  bar.append(winWrap, repoWrap);
  box.append(bar);

  if (!sessions.length) {
    box.append(el("div", "board-empty dim", all.length ? "No sessions in the selected window." : "No sessions yet."));
    return;
  }
  box.append(renderMetricsTokensPanel(sessions));
  box.append(renderMetricsComputePanel(sessions));
  box.append(renderMetricsFunnelPanel(sessions, lastMetricsBoard));
}

async function loadMetrics() {
  if (currentView() !== VIEWS.METRICS) return;
  try {
    const [sr, br] = await Promise.all([
      fetch("/api/sessions"),
      fetch("/api/board").catch(() => null),
    ]);
    if (!sr.ok) throw new Error(`HTTP ${sr.status}`);
    lastMetricsSessions = ((await sr.json()).sessions) || [];
    lastMetricsBoard = br && br.ok ? await br.json() : null;
    renderMetrics();
  } catch (e) {
    const box = $("#metrics");
    box.textContent = "";
    box.append(el("div", "board-error", `metrics failed: ${e.message}`));
  }
}

// Keep the metrics view live: hub events (board_updated / session_updated)
// debounce a re-fetch with the same 3s cadence the factory board uses, so
// token roll-ups, right-sizing medians and the funnel do not go stale while
// the view is open. No-op outside the metrics view (loadMetrics guards too).
let metricsRefreshTimer = 0;
function scheduleMetricsRefresh() {
  if (currentView() !== VIEWS.METRICS) return;
  clearTimeout(metricsRefreshTimer);
  metricsRefreshTimer = setTimeout(() => loadMetrics(), REFRESH_DEBOUNCE_MS);
}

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
  H.currentId = id;
  location.hash = "s/" + id;
  S.state = null; S.stats = null; S.info = {}; S.dialogs = []; S.ext.status.clear();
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

  if (meta.running && (meta.status === "active" || meta.status === "needs-attention")) {
    if (meta.status === "needs-attention") showArchiveBanner(meta);
    else $("#archive-banner").hidden = true;
    $("#editor").hidden = false;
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

function paintTopbar(meta) {
  $("#tb-title").textContent = meta.session_name || meta.session_id.slice(0, 8);
  const badge = $("#tb-badge");
  badge.hidden = false;
  badge.className = "badge " + (meta.status || "paused");
  badge.textContent = meta.status || "paused";
  $("#tb-meta").textContent = [meta.repo, meta.branch, meta.toolchain].filter(Boolean).join(" · ");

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
  if (currentView() === VIEWS.FACTORY) void loadBoard();
}

function showArchiveBanner(meta) {
  const banner = $("#archive-banner");
  banner.hidden = false;
  const automated = isAutomatedSession(meta);
  if (automated && meta.status === "active") {
    $("#archive-msg").textContent = "Live CI session (read-only — updates automatically).";
  } else if (meta.status === "closed") {
    $("#archive-msg").textContent = "Read-only archived session (0 running daemons). Fork to continue in a new session.";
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
  renderTranscriptMessages(data.messages || []);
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
    if (currentView() === VIEWS.FACTORY) { $("#conn").hidden = true; return; }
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
  const messages = msgs.success ? msgs.data.messages || [] : [];
  for (const m of messages) historyMessage(m);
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

  $("#new-modal").hidden = true;
  $("#policy-modal").hidden = true;
  $("#release-modal").hidden = true;
  $("#fork-modal").hidden = false;
  $("#modal-backdrop").hidden = false;
  $("#fm-name").focus();
}

$("#fm-cancel").onclick = () => { $("#modal-backdrop").hidden = true; };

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

// client-side sidebar filtering (search + kind + status); pure over H.sessions.
const SF = { q: "", kind: "all", status: "all" };

function sidebarFiltersActive() {
  return SF.q !== "" || SF.kind !== "all" || SF.status !== "all";
}

function sessionMatches(s) {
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
$("#sb-clear").addEventListener("click", () => {
  SF.q = ""; SF.kind = "all"; SF.status = "all";
  $("#sb-search").value = "";
  $("#sb-kind").value = "all";
  $("#sb-status").value = "all";
  paintSidebar();
});

function paintSidebar() {
  const list = $("#session-list");
  list.textContent = "";
  const all = [...H.sessions.values()].sort((a, b) => (b.updated_at || b.started_at || "").localeCompare(a.updated_at || a.started_at || ""));
  const active = sidebarFiltersActive();
  const items = active ? all.filter(sessionMatches) : all;
  const metaRow = $("#sb-filter-meta");
  metaRow.hidden = !active;
  if (active) $("#sb-count").textContent = `${items.length} / ${all.length}`;
  else $("#sb-count").textContent = "";
  if (!items.length) {
    list.append(el("div", "dim", active ? "No sessions match the current filters." : "No sessions yet. Click + new."));
    return;
  }
  for (const s of items) {
    const btn = el("button", "sb-item" + (s.session_id === H.currentId ? " selected" : ""));
    btn.type = "button";
    const row = el("div", "sb-row");
    row.append(el("span", "sb-name", s.session_name || s.session_id.slice(0, 8)));
    row.append(el("span", "badge " + (s.status || "paused"), s.status || "paused"));
    const kindTag = s.session_kind && s.session_kind !== "interactive" ? `[${s.session_kind}]` : "";
    const sub = el("div", "sb-sub", [kindTag, s.repo || (s.session_kind === "analyst" ? "archive" : "local"), s.branch, s.verdict, s.model_config?.modelId].filter(Boolean).join(" · "));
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
        loadBoard();
        scheduleMetricsRefresh();
      } else if (ev.type === "session_updated" && ev.session) {
        scheduleBoardRefresh();
        scheduleMetricsRefresh();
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
              refreshAutomatedTranscript();
              // Paint the summary-backed metrics chip from the new meta; the
              // 5s live poller never runs for automated sessions, so SSE-driven
              // repaint is the only path that refreshes it.
              paintMetricsChip();
              if (wasActive && ev.session.status !== "active") showArchiveBanner(ev.session);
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
  if (currentView() === VIEWS.FACTORY) void loadBoard();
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
  $("#fork-modal").hidden = true;
  $("#policy-modal").hidden = true;
  $("#release-modal").hidden = true;
  $("#new-modal").hidden = false;
  $("#modal-backdrop").hidden = false;
  $("#nm-name").focus();
};
$("#nm-cancel").onclick = () => { $("#modal-backdrop").hidden = true; };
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
  $("#fork-modal").hidden = true;
  $("#policy-modal").hidden = true;
  $("#release-modal").hidden = true;
  $("#new-modal").hidden = false;
  $("#modal-backdrop").hidden = false;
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
  $("#fork-modal").hidden = true;
  $("#policy-modal").hidden = true;
  $("#release-modal").hidden = true;
  $("#new-modal").hidden = false;
  $("#modal-backdrop").hidden = false;
  $("#nm-kind").value = "planner";
  applyNmKindDefaults();
  $("#nm-name").value = lastTag ? `Pre-release audit (${lastTag}..HEAD)` : "Pre-release audit (HEAD)";
  const repoEl = $("#nm-repo");
  if (repoEl) repoEl.value = repo;
  pinRepoFieldForAudit(repo);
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
  const label = payload.name ? ` (${payload.name})` : "";
  startBusy(`Provisioning sandbox pod${label}…`);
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
    await loadSessions();
    await selectSession(created.session_id, true);
    if (preReleaseAuditPending && kind === "planner") {
      // Stage the audit prompt in the composer; the user reviews and sends it.
      // A planner kind switched away inside the modal is not an audit session,
      // so the staged prompt is dropped.
      const auditInput = $("#input");
      if (auditInput) {
        auditInput.value = preReleaseAuditPrompt;
        autoGrow();
      }
    }
  } finally {
    preReleaseAuditPending = false;
    preReleaseAuditPrompt = "";
    stopBusy();
  }
});

// ────────────────────────────────────────────────---------------- new issue modal (board)

// showIssueModal opens the issue modal, optionally pre-filled with a session's
// repo, extracted title/body, and the session_id attached to the submission.
function showIssueModal({ repo = "", title = "", body = "", sessionId = "", drafts = [] } = {}) {
  $("#new-modal").hidden = true;
  $("#fork-modal").hidden = true;
  $("#policy-modal").hidden = true;
  $("#release-modal").hidden = true;
  const errBox = $("#im-error");
  if (errBox) { errBox.hidden = true; errBox.textContent = ""; }
  const repoEl = $("#im-repo"); if (repoEl) repoEl.value = repo || "";
  const titleEl = $("#im-title"); if (titleEl) titleEl.value = title || "";
  const bodyEl = $("#im-body"); if (bodyEl) bodyEl.value = body || "";
  const solveEl = $("#im-solve"); if (solveEl) solveEl.checked = false;
  const sidEl = $("#im-session-id"); if (sidEl) sidEl.value = sessionId || "";
  // Draft picker: one row per draft title. Clicking a row pre-fills the
  // title/body fields with that draft (the modal keeps the same session_id).
  const picker = $("#im-drafts");
  if (picker) {
    picker.hidden = true;
    picker.textContent = "";
    if (Array.isArray(drafts) && drafts.length > 1) {
      picker.hidden = false;
      const rows = [];
      drafts.forEach((d, i) => {
        const label = (d && String(d.title || "").trim()) || `Draft ${i + 1}`;
        const row = el("button", "im-draft-row" + (i === 0 ? " active" : ""), label);
        row.type = "button";
        row.title = "Use this draft";
        row.onclick = () => {
          if (titleEl) titleEl.value = (d && d.title) || "";
          if (bodyEl) bodyEl.value = (d && d.body) || "";
          rows.forEach((r, j) => r.classList.toggle("active", j === i));
        };
        rows.push(row);
        picker.append(row);
      });
    }
  }
  $("#issue-modal").hidden = false;
  $("#modal-backdrop").hidden = false;
  const focusEl = titleEl || $("#im-repo");
  if (focusEl && focusEl.focus) focusEl.focus();
}

function openIssueModal() {
  showIssueModal();
}

function closeIssueModal(reset) {
  if (reset) {
    const repo = $("#im-repo"); if (repo) repo.value = "";
    const title = $("#im-title"); if (title) title.value = "";
    const body = $("#im-body"); if (body) body.value = "";
    const solve = $("#im-solve"); if (solve) solve.checked = false;
    const sid = $("#im-session-id"); if (sid) sid.value = "";
  }
  const errBox = $("#im-error");
  if (errBox) { errBox.hidden = true; errBox.textContent = ""; }
  $("#issue-modal").hidden = true;
  $("#modal-backdrop").hidden = true;
}

$("#im-cancel").onclick = () => closeIssueModal(true);
$("#issue-modal").addEventListener("submit", async (e) => {
  e.preventDefault();
  const errBox = $("#im-error");
  const showError = (msg) => {
    if (!errBox) return;
    errBox.hidden = false;
    errBox.textContent = msg;
  };
  if (errBox) { errBox.hidden = true; errBox.textContent = ""; }
  const repo = ($("#im-repo").value || "").trim();
  const title = ($("#im-title").value || "").trim();
  const body = $("#im-body").value || "";
  const solve = !!$("#im-solve").checked;
  const sessionId = String(($("#im-session-id") && $("#im-session-id").value) || "").trim();
  if (!repo || !title) {
    showError("Repo and title are required");
    return;
  }
  const submitBtn = $("#im-submit");
  if (submitBtn) submitBtn.disabled = true;
  try {
    const payload = { repo, title, body, solve };
    if (sessionId) payload.session_id = sessionId;
    await postBoardAction("/api/board/issues", payload);
    closeIssueModal(true);
    if (currentView() === VIEWS.FACTORY) void loadBoard();
  } catch (err) {
    showError((err && err.message) || "issue creation failed");
  } finally {
    if (submitBtn) submitBtn.disabled = false;
  }
});

// ───────── policy modal (board) ─────────

// policyModalRows returns one row per automerge block, with actuals vs. limits.
function policyModalRows(card) {
  const policy = card.policy || {};
  const pr = card.pr || {};
  const rows = [];
  if (policy.max_changed_files && !policy.within_files) {
    rows.push({ kind: "text", text: `Exceeds maxChangedFiles: ${pr.changed_files || 0} files > limit ${policy.max_changed_files}` });
  }
  if (policy.max_changed_lines && !policy.within_lines) {
    const lines = (pr.additions || 0) + (pr.deletions || 0);
    rows.push({ kind: "text", text: `Exceeds maxChangedLines: ${lines} lines (+${pr.additions || 0}/−${pr.deletions || 0}) > limit ${policy.max_changed_lines}` });
  }
  const hits = Array.isArray(policy.blocked_path_hits) ? policy.blocked_path_hits : [];
  if (hits.length) rows.push({ kind: "list", text: "Blocked paths touched:", items: hits });
  return rows;
}

// openPolicyModal shows why a PR would not auto-merge, reusing the shared
// #modal-backdrop (Escape and the Close button dismiss it, as for the other modals).
function openPolicyModal(card) {
  if (!card || !card.policy) return;
  const pr = card.pr || {};
  const num = pr.number != null ? `#${pr.number}` : "PR";
  const titleEl = $("#policy-modal-title");
  if (titleEl) titleEl.textContent = `PR ${num} — no auto-merge · ${card.repo || "(no repo)"}`;
  const body = $("#policy-modal-body");
  if (body) {
    body.textContent = "";
    for (const row of policyModalRows(card)) {
      if (row.kind === "list") {
        body.append(el("div", "policy-modal-row", row.text));
        const ul = el("ul", "policy-modal-paths");
        for (const p of row.items) ul.append(el("li", "", p));
        body.append(ul);
      } else {
        body.append(el("div", "policy-modal-row", row.text));
      }
    }
  }
  $("#new-modal").hidden = true;
  $("#fork-modal").hidden = true;
  $("#issue-modal").hidden = true;
  $("#release-modal").hidden = true;
  $("#policy-modal").hidden = false;
  $("#modal-backdrop").hidden = false;
}

function closePolicyModal() {
  $("#policy-modal").hidden = true;
  $("#modal-backdrop").hidden = true;
}

$("#policy-modal-close").onclick = () => closePolicyModal();

// ───────── release modal (board) ─────────

// releaseModalLink returns the best clickable link for a matching card.
function releaseModalLink(card) {
  const pr = card.pr;
  if (pr && pr.html_url) return pr.html_url;
  const issue = card.issue;
  if (issue && issue.html_url) return issue.html_url;
  return "";
}

// releaseModalID names the issue/PR a card stitches to.
function releaseModalID(card) {
  const pr = card.pr;
  if (pr && pr.number) return `PR #${pr.number}`;
  const issue = card.issue;
  if (issue && issue.number) return `issue #${issue.number}`;
  const n = card.issue_number || card.pr_number;
  if (n && card.issue_number) return `issue #${card.issue_number}`;
  if (n) return `PR #${card.pr_number}`;
  return card.repo || "(no repo)";
}

// releaseModalRepoState returns the card's merge state label.
function releaseModalState(card) {
  const pr = card.pr;
  if (pr) return pr.merged ? "merged" : "unmerged";
  const issue = card.issue;
  if (issue && issue.state === "closed") return "closed";
  return "open";
}

// openReleaseModal lists every tracked card whose release tag matches the
// clicked card's, grouped by issue/PR, reusing the shared #modal-backdrop.
function openReleaseModal(card) {
  if (!card || !card.release || !card.release.tag) return;
  const tag = card.release.tag;
  const titleEl = $("#release-modal-title");
  if (titleEl) titleEl.textContent = `${tag} · ${card.repo || "(no repo)"}`;
  const body = $("#release-modal-body");
  if (body) {
    body.textContent = "";
    const all = lastBoardData && Array.isArray(lastBoardData.cards) ? lastBoardData.cards : [];
    const matching = all.filter((c) => c && c.release && c.release.tag === tag && c.repo === card.repo);
    if (!matching.length) {
      body.append(el("div", "dim", "No tracked cards reference this release yet."));
    } else {
      const groups = [];
      const byKey = new Map();
      for (const c of matching) {
        const pr = c.pr;
        const issue = c.issue;
        const key = pr && pr.number ? `p:${pr.number}` : (issue && issue.number ? `i:${issue.number}` : `r:${releaseModalID(c)}`);
        let entry = byKey.get(key);
        if (!entry) {
          entry = { key, prNumber: pr && pr.number ? pr.number : null, issueNumber: issue && issue.number ? issue.number : (c.issue_number || null), cards: [] };
          byKey.set(key, entry);
          groups.push(entry);
        }
        entry.cards.push(c);
      }
      for (const group of groups) {
        const headerBits = [];
        if (group.prNumber) headerBits.push(`PR #${group.prNumber}`);
        if (group.issueNumber) headerBits.push(`issue #${group.issueNumber}`);
        body.append(el("div", "release-modal-group-meta", headerBits.join(" · ") || "release"));
        for (const c of group.cards) {
          const row = el("div", "release-modal-row");
          const title = (c.pr && c.pr.title) || (c.issue && c.issue.title) || "";
          const link = releaseModalLink(c);
          if (title && link) {
            const a = el("a", "board-link", title);
            a.href = link; a.target = "_blank"; a.rel = "noopener noreferrer";
            row.append(a);
          } else if (title) {
            row.append(el("span", "", title));
          }
          const pr = c.pr;
          const meta = el("span", "dim", `${releaseModalID(c)} · ${releaseModalState(c)}`);
          row.append(meta);
          body.append(row);
        }
      }
    }
  }
  $("#new-modal").hidden = true;
  $("#fork-modal").hidden = true;
  $("#issue-modal").hidden = true;
  $("#policy-modal").hidden = true;
  $("#release-modal").hidden = false;
  $("#modal-backdrop").hidden = false;
}

function closeReleaseModal() {
  $("#release-modal").hidden = true;
  $("#modal-backdrop").hidden = true;
}

$("#release-modal-close").onclick = () => closeReleaseModal();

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


// ────────────────────────────────────────── resource metrics (#89)
// Live chips/popover for the /s/{id}/api/metrics ring buffer (interactive /
// planner / analyst sessions) and the /api/sessions/{id}/metrics archive.
// Fail-open: any fetch error hides the chip silently; a 404 stops polling.

const metricsFmtBytes = (n) => {
  n = Number(n) || 0;
  if (n >= 1 << 30) return (n / (1 << 30)).toFixed(1) + "Gi";
  if (n >= 1 << 20) return (n / (1 << 20)).toFixed(1) + "Mi";
  if (n >= 1 << 10) return (n / (1 << 10)).toFixed(1) + "Ki";
  return n + "B";
};

const metricsFmtCpu = (sec) => {
  const s = Number(sec) || 0;
  if (s >= 3600) return (s / 3600).toFixed(1) + "h";
  if (s >= 60) return Math.floor(s / 60) + "m" + String(Math.round(s % 60)).padStart(2, "0") + "s";
  return s.toFixed(1) + "s";
};

// Fold consecutive cumulative-counter samples into totals/peaks (mirrors the
// hub's SummarizeResourceSamples logic: CPU/throttle are delta-folded, peaks
// are maxima).
function foldMetricsSamples(samples) {
  const sum = { cpu_sec: 0, throttled_sec: 0, peak_mem_bytes: 0, peak_disk_bytes: 0, peak_pids: 0, peak_threads: 0 };
  for (let i = 0; i < samples.length; i++) {
    const s = samples[i] || {};
    const prev = i > 0 ? samples[i - 1] : null;
    const cpuDelta = prev ? (s.cpu_usec >= prev.cpu_usec ? s.cpu_usec - prev.cpu_usec : s.cpu_usec) : (s.cpu_usec || 0);
    const thrDelta = prev ? (s.throttled_usec >= prev.throttled_usec ? s.throttled_usec - prev.throttled_usec : s.throttled_usec) : (s.throttled_usec || 0);
    sum.cpu_sec += cpuDelta / 1e6;
    sum.throttled_sec += thrDelta / 1e6;
    const mem = Math.max(Number(s.mem_bytes) || 0, Number(s.mem_peak) || 0);
    if (mem > sum.peak_mem_bytes) sum.peak_mem_bytes = mem;
    if ((s.disk_used || 0) > sum.peak_disk_bytes) sum.peak_disk_bytes = s.disk_used;
    if ((s.pids || 0) > sum.peak_pids) sum.peak_pids = s.pids;
    if ((s.threads || 0) > sum.peak_threads) sum.peak_threads = s.threads;
  }
  return sum;
}

// Live CPU % from the last two records, computed as
// delta_cpu_usec / (dt_sec * 1e6) * 100 (fraction of one core * 100).
function liveCpuPercent(records) {
  if (!records || records.length < 2) return null;
  const cur = records[records.length - 1];
  const prev = records[records.length - 2];
  const dtSec = (Date.parse(cur.ts) - Date.parse(prev.ts)) / 1000;
  if (!isFinite(dtSec) || dtSec <= 0) return null;
  return Math.max(0, (cur.cpu_usec - prev.cpu_usec) / (dtSec * 1e6) * 100);
}

const metricsWarnLevel = (ratio) => ratio >= 0.9 ? "fail" : ratio >= 0.8 ? "warn" : "";

// Per-interval series for the popover sparklines (issue #140). CPU % and
// throttling % reuse the liveCpuPercent delta logic between consecutive
// samples; counter resets fall back to the current value, mirroring
// foldMetricsSamples. Samples with an unparseable ts are dropped; returns
// null when fewer than 2 usable points remain (sparklines skip silently).
function metricsSeries(samples) {
  const pts = [];
  for (const s of samples || []) {
    const t = Date.parse(s && s.ts);
    if (!isFinite(t)) continue;
    pts.push({ t, s });
  }
  if (pts.length < 2) return null;
  const out = [];
  for (let i = 1; i < pts.length; i++) {
    const dtSec = (pts[i].t - pts[i - 1].t) / 1000;
    if (!isFinite(dtSec) || dtSec <= 0) continue;
    const cur = pts[i].s, prev = pts[i - 1].s;
    const cpuDelta = cur.cpu_usec >= prev.cpu_usec ? cur.cpu_usec - prev.cpu_usec : (cur.cpu_usec || 0);
    const thrDelta = cur.throttled_usec >= prev.throttled_usec ? cur.throttled_usec - prev.throttled_usec : (cur.throttled_usec || 0);
    out.push({
      cpu: Math.max(0, cpuDelta / (dtSec * 1e6) * 100),
      thr: Math.max(0, thrDelta / (dtSec * 1e6) * 100),
      mem: Number(cur.mem_bytes) || 0,
    });
  }
  return out.length >= 2 ? out : null;
}

// Tiny inline SVG sparkline (~100x24, zero dependencies): a polyline of the
// values scaled between 0 and max(maxHint, max(values)). Returns null for
// fewer than 2 values.
const SVG_NS = "http://www.w3.org/2000/svg";
function metricsSparkline(values, maxHint) {
  if (!values || values.length < 2) return null;
  const W = 100, H = 24, pad = 2;
  const max = Math.max(maxHint || 0, ...values, 1e-9);
  const span = max || 1;
  const pts = values.map((v, i) => {
    const x = pad + (W - 2 * pad) * (i / (values.length - 1));
    const y = H - pad - (H - 2 * pad) * Math.min(1, Math.max(0, v / span));
    return x.toFixed(1) + "," + y.toFixed(1);
  }).join(" ");
  const svg = document.createElementNS(SVG_NS, "svg");
  svg.setAttribute("viewBox", `0 0 ${W} ${H}`);
  svg.setAttribute("class", "metrics-spark");
  const line = document.createElementNS(SVG_NS, "polyline");
  line.setAttribute("points", pts);
  svg.append(line);
  return svg;
}

function hideMetricsChip() {
  const chip = $("#f-metrics");
  chip.hidden = true;
  chip.textContent = "";
  chip.classList.remove("warn");
  chip.classList.remove("fail");
}

function showMetricsChip(text, level) {
  const chip = $("#f-metrics");
  chip.textContent = text;
  chip.classList.toggle("warn", level === "warn");
  chip.classList.toggle("fail", level === "fail");
  chip.hidden = false;
}

function hideMetricsPopover() {
  const pop = $("#metrics-popover");
  pop.hidden = true;
  pop.textContent = "";
}

function metricsRatio(samples) {
  // worst of current mem / disk vs limit on the latest sample
  const cur = samples[samples.length - 1] || {};
  let worst = 0;
  if (cur.mem_limit > 0) worst = Math.max(worst, (cur.mem_bytes || 0) / cur.mem_limit);
  if (cur.disk_limit > 0) worst = Math.max(worst, (cur.disk_used || 0) / cur.disk_limit);
  return worst;
}

let metricsTimer = 0;
let lastLiveRecords = null;

function stopMetricsPolling() {
  if (metricsTimer) { clearInterval(metricsTimer); metricsTimer = 0; }
}

async function pollMetrics() {
  const id = H.currentId;
  if (!id || !isLiveSession(H.currentMeta) || currentView() !== VIEWS.SESSIONS) {
    stopMetricsPolling();
    return;
  }
  let data;
  try {
    const r = await fetch(sessionAPI("/api/metrics"));
    // The user may have switched sessions (or left the sessions view) while
    // the fetch was in flight; a stale response must not touch the chip or
    // stop the polling of the session that is current now.
    if (H.currentId !== id || !isLiveSession(H.currentMeta) || currentView() !== VIEWS.SESSIONS) return;
    if (r.status === 404) { stopMetricsPolling(); hideMetricsChip(); return; }
    if (!r.ok) { hideMetricsChip(); return; }
    data = await r.json();
  } catch (e) {
    // Only hide the chip if the failing response belongs to the current session.
    if (H.currentId === id && currentView() === VIEWS.SESSIONS && isLiveSession(H.currentMeta)) hideMetricsChip();
    return;
  }
  // Re-check identity after the whole fetch finished (r.json() is awaited).
  if (H.currentId !== id || !isLiveSession(H.currentMeta) || currentView() !== VIEWS.SESSIONS) return;
  const records = data && Array.isArray(data.records) ? data.records : [];
  lastLiveRecords = records;
  if (!records.length) { hideMetricsChip(); return; }
  const cur = records[records.length - 1];
  const parts = [];
  const cpu = liveCpuPercent(records);
  if (cpu != null) parts.push(`CPU ${Math.round(cpu)}%`);
  if (cur.mem_limit > 0 || cur.mem_bytes) parts.push(`MEM ${metricsFmtBytes(cur.mem_bytes)}/${metricsFmtBytes(cur.mem_limit)}`);
  if (cur.disk_limit > 0 || cur.disk_used) parts.push(`DISK ${metricsFmtBytes(cur.disk_used)}/${metricsFmtBytes(cur.disk_limit)}`);
  if (cur.pids != null) parts.push(`${cur.pids}p`);
  if (!parts.length) { hideMetricsChip(); return; }
  showMetricsChip(parts.join(" · "), metricsWarnLevel(metricsRatio(records)));
}

function startMetricsPolling() {
  stopMetricsPolling();
  lastLiveRecords = null;
  if (!H.currentMeta || !isLiveSession(H.currentMeta) || currentView() !== VIEWS.SESSIONS) {
    hideMetricsChip();
    return;
  }
  void pollMetrics();
  metricsTimer = setInterval(() => void pollMetrics(), 5000);
  // Keep the timer from holding open a test/node process; in the browser it is a no-op.
  if (metricsTimer && typeof metricsTimer.unref === "function") metricsTimer.unref();
}

function paintMetricsChip() {
  if (currentView() !== VIEWS.SESSIONS) { hideMetricsChip(); return; }
  if (isLiveSession(H.currentMeta)) return; // chip is owned by the poller
  const rs = H.currentMeta && H.currentMeta.resource_summary;
  if (!rs) { hideMetricsChip(); return; }
  const parts = [];
  if (rs.peak_mem_bytes) parts.push(`peak ${metricsFmtBytes(rs.peak_mem_bytes)}`);
  if (rs.cpu_sec) parts.push(`${rs.cpu_sec.toFixed(1)}s CPU`);
  if (rs.peak_pids) parts.push(`${rs.peak_pids}p`);
  if (!parts.length) { hideMetricsChip(); return; }
  showMetricsChip(parts.join(" · "), "");
}

function metricsRow(parent, label, value, level) {
  const row = el("div", "metrics-row");
  row.append(el("span", "k", label));
  const v = el("span", "v" + (level ? " " + level : ""), value);
  row.append(v);
  parent.append(row);
}

function renderMetricsPopover({ samples, summary }) {
  if (!samples.length && !summary) return false;
  const pop = $("#metrics-popover");
  pop.textContent = "";
  const head = el("div", "metrics-pop-head");
  head.append(el("span", "metrics-pop-title", "Resource metrics"));
  const close = el("button", "metrics-pop-close", "✕");
  close.type = "button";
  close.onclick = () => hideMetricsPopover();
  head.append(close);
  pop.append(head);

  const sid = H.currentMeta && H.currentMeta.session_id ? H.currentMeta.session_id.slice(0, 8) : "";
  if (sid) pop.append(el("div", "dim", sid));

  const s = summary || foldMetricsSamples(samples);
  metricsRow(pop, "CPU", `${metricsFmtCpu(s.cpu_sec)}${s.throttled_sec ? " · throttled " + metricsFmtCpu(s.throttled_sec) : ""}`);
  metricsRow(pop, "Memory (peak)", metricsFmtBytes(s.peak_mem_bytes));
  metricsRow(pop, "Disk (peak)", metricsFmtBytes(s.peak_disk_bytes));
  metricsRow(pop, "PIDs / threads (peak)", `${s.peak_pids} / ${s.peak_threads}`);

  const cur = samples[samples.length - 1] || {};
  if (samples.length) {
    const memRatio = cur.mem_limit > 0 ? (cur.mem_bytes || 0) / cur.mem_limit : 0;
    const diskRatio = cur.disk_limit > 0 ? (cur.disk_used || 0) / cur.disk_limit : 0;
    metricsRow(pop, "Memory now", `${metricsFmtBytes(cur.mem_bytes)} / ${metricsFmtBytes(cur.mem_limit)} (${Math.round(memRatio * 100)}%)`, metricsWarnLevel(memRatio));
    metricsRow(pop, "Disk now", `${metricsFmtBytes(cur.disk_used)} / ${metricsFmtBytes(cur.disk_limit)} (${Math.round(diskRatio * 100)}%)`, metricsWarnLevel(diskRatio));
    const cpu = liveCpuPercent(samples);
    if (cpu != null) metricsRow(pop, "CPU now", `${Math.round(cpu)}%`);
    metricsRow(pop, "PIDs / threads", `${cur.pids || 0} / ${cur.threads || 0}`);
  }

  // Sparklines over the sample time-series (issue #140); skipped silently
  // when fewer than 2 samples have a parseable ts.
  const series = metricsSeries(samples);
  if (series) {
    const block = el("div", "metrics-sparks");
    const addSpark = (label, values, maxHint) => {
      const row = el("div", "metrics-spark-row");
      row.append(el("span", "k", label));
      row.append(metricsSparkline(values, maxHint));
      block.append(row);
    };
    addSpark("CPU %", series.map((p) => p.cpu));
    addSpark("Memory", series.map((p) => p.mem), cur.mem_limit || 0);
    addSpark("Throttling %", series.map((p) => p.thr));
    pop.append(block);
  }

  const procs = (cur.top_procs || []).slice(0, 5);
  if (procs.length) {
    pop.append(el("div", "metrics-procs-head", "Top processes (latest)"));
    for (const p of procs) {
      const row = el("div", "metrics-proc");
      row.append(el("span", "n", p.name), el("span", "m", metricsFmtBytes(p.mem_bytes)), el("span", "c", `${((p.cpu_usec || 0) / 1e6).toFixed(2)}s`));
      pop.append(row);
    }
  }
  pop.hidden = false;
  return true;
}

function metricsChipClick() {
  const pop = $("#metrics-popover");
  if (!pop.hidden) { pop.hidden = true; return; }
  if (isLiveSession(H.currentMeta)) {
    if (lastLiveRecords && lastLiveRecords.length) renderMetricsPopover({ samples: lastLiveRecords, summary: null });
    return;
  }
  void openArchivedMetricsPopover();
}

async function openArchivedMetricsPopover() {
  const id = H.currentId;
  if (!id) return;
  let data = null;
  try {
    const r = await fetch(`/api/sessions/${encodeURIComponent(id)}/metrics`);
    if (!r.ok) return; // fail open on 404 / network error
    data = await r.json();
  } catch (e) { return; }
  // The user may have switched sessions (or left the sessions view) while
  // the fetch was in flight; a stale response must not render the popover.
  if (H.currentId !== id || currentView() !== VIEWS.SESSIONS) return;
  const samples = data && Array.isArray(data.samples) ? data.samples : [];
  const summary = H.currentMeta && H.currentMeta.resource_summary ? H.currentMeta.resource_summary : null;
  if (!samples.length && !summary) return;
  renderMetricsPopover({ samples, summary });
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
// in the read-only factory view.
document.addEventListener("keydown", (e) => {
  if (e.key !== "Tab" || !e.shiftKey) return;
  const t = e.target;
  const tag = t && t.tagName ? t.tagName.toUpperCase() : "";
  const focusable = t && (t.isContentEditable || (typeof t.tabIndex === "number" && t.tabIndex >= 0));
  if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || tag === "BUTTON" || tag === "A" || focusable) return;
  if (currentView() === VIEWS.FACTORY) return;
  e.preventDefault();
  cmd("cycle_thinking_level").then(() => refreshStats());
});

// Escape: dismiss overlays, otherwise abort the active stream.
document.addEventListener("keydown", (e) => {
  if (e.key !== "Escape" || e.ctrlKey || e.metaKey || e.altKey) return;
  const modal = $("#modal-backdrop");
  if (!modal.hidden) {
    modal.hidden = true;
    // Hide the policy modal as well: it reuses the shared backdrop, and
    // leaving it visible would stack it on any later modal opened
    // over the backdrop.
    const policyModal = $("#policy-modal");
    if (policyModal) policyModal.hidden = true;
    const releaseModal = $("#release-modal");
    if (releaseModal) releaseModal.hidden = true;
    return;
  }
  const menu = $("#menu");
  if (!menu.hidden) { menu.hidden = true; return; }
  const metricsPop = $("#metrics-popover");
  if (!metricsPop.hidden) { metricsPop.hidden = true; return; }
  // The factory view is read-only: Escape must never abort the active run.
  if (currentView() === VIEWS.FACTORY) return;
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

(async function boot() {
  paintFooter();
  await Promise.all([loadModels(), loadSessions()]);
  // Fire-and-forget: a slow cold-cache /api/repos fetch must not block the
  // whole UI render — the autocomplete datalist fills in independently.
  void loadRepos();
  // Fire-and-forget: the signed-in user/sign-out link fills in independently.
  void loadAuthInfo();
  connectHubEvents();
  applyView(currentView());
  if (currentView() === VIEWS.FACTORY) {
    await loadBoard();
    return;
  }
  if (currentView() === VIEWS.METRICS) {
    await loadMetrics();
    return;
  }
  await restoreInitialSession();
})();
