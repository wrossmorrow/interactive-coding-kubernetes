// ui/static/metrics.js — metrics view + live resource metrics, moved verbatim from app.js (issue #217).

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
  const filters = {
    window: raw && METRICS_WINDOW_IDS.has(raw.window) ? raw.window : "all",
    repo: raw && typeof raw.repo === "string" ? raw.repo : "all",
  };
  // Issue #757: query params on a boot-time #metrics?… deep link override the
  // persisted filters; omitted or invalid params keep the localStorage/
  // default values above.
  const parsed = parseViewHash(location.hash || "");
  if (parsed.view === VIEWS.METRICS) {
    if (METRICS_WINDOW_IDS.has(parsed.params.win)) filters.window = parsed.params.win;
    if (typeof parsed.params.repo === "string" && parsed.params.repo !== "") filters.repo = parsed.params.repo;
  }
  return filters;
}
let metricsFilters = loadMetricsFilters();
// metricsFilterParams: this view's shareable URL params (issue #757) — the
// filter window maps to the "win" param.
function metricsFilterParams() {
  return { repo: metricsFilters.repo, win: metricsFilters.window };
}
function saveMetricsFilters() {
  store.set("metricsFilters", metricsFilters);
  // Issue #757: mirror the filters into #metrics?… via history.replaceState
  // (no Back-button spam); localStorage stays the persistence source.
  syncViewHash(VIEWS.METRICS, metricsFilterParams());
}

// applyMetricsHashParams (issue #757): re-apply a same-view hashchange's query
// params (Back/Forward between filter states, edited URL) to the metrics
// filters; omitted params fall back to localStorage/defaults.
function applyMetricsHashParams(params) {
  const next = loadMetricsFilters();
  if (METRICS_WINDOW_IDS.has(params.win)) next.window = params.win;
  if (typeof params.repo === "string" && params.repo !== "") next.repo = params.repo;
  if (next.window === metricsFilters.window && next.repo === metricsFilters.repo) return;
  metricsFilters = next;
  saveMetricsFilters();
  if (metricsWinSel) metricsWinSel.value = metricsFilters.window;
  if (metricsRepoSel) metricsRepoSel.value = metricsFilters.repo;
  renderMetrics();
}

// Last payloads backing the view (re-aggregated in place on filter changes).
let lastMetricsSessions = null;
let lastMetricsBoard = null;

const fmtBytes = (n) => n == null ? "?" : n < 1024 ? n + "B" : n < 1048576 ? (n / 1024).toFixed(1) + "KiB" : n < 1073741824 ? (n / 1048576).toFixed(1) + "MiB" : (n / 1073741824).toFixed(1) + "GiB";
const fmtPct = (r) => r == null ? "—" : (r * 100).toFixed(0) + "%";
const fmtSecs = (n) => n == null ? "?" : String(Math.round(n * 10) / 10) + "s";

// Session run time (issue #996): ended_at → started_at, with updated_at only
// as a last-resort fallback for legacy sessions that carry no run-time field.
// Previously preferred updated_at — hub-side backfills/archival touches
// stamp old sessions with the backfill timestamp, which shifted cost-trend
// points and window filters onto the backfill date (issue #996).
function metricsSessionTime(s) { return Date.parse((s && (s.ended_at || s.started_at || s.updated_at)) || "") || 0; }

// Window (over ended_at/started_at, updated_at fallback — metricsSessionTime) + repo filter over the raw session list.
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

// provider/modelId grouping key for the by-model token tables; "" when the
// session records no model config (grouped as "(none)"). Shared by the
// metrics view and the factory Card Detail (issue #280).
function metricsModelKey(s) {
  const mc = s && s.model_config;
  if (!mc || !(mc.provider || mc.modelId)) return "";
  return `${mc.provider || "?"}/${mc.modelId || "?"}`;
}

function renderMetricsTokensPanel(sessions) {
  const panel = el("section", "metrics-panel");
  const t = metricsTokenTotals(sessions);
  panel.append(el("h3", "metrics-panel-title", "Tokens & cache"));
  panel.append(el("div", "metrics-line",
    `${sessions.length} sessions · ${fmtNum(t.total)} tokens (in ${fmtNum(t.input)} / out ${fmtNum(t.output)} / cache-read ${fmtNum(t.cacheRead)} / cache-write ${fmtNum(t.cacheWrite)}) · cache hit ${fmtPct(t.cacheHit)}`));
  const grid = el("div", "metrics-groups");
  for (const [label, keyFn] of [
    ["By kind", (s) => s.session_kind || "interactive"],
    ["By repo", (s) => s.repo || ""],
    ["By model", metricsModelKey],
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

// ── Estimated-cost table view state (issue #980) ──
// The per-card cost table's sort column/direction, panel-local repo/model
// filters, and current page live in module-level state (not in the
// repainted panel DOM), so the 3s hub-event repaints of renderMetrics()
// preserve them — the issue #338 persistent-chrome pattern expressed as
// state. The table is paginated client-side; the page is clamped when the
// row set shrinks between repaints so it never renders blank.
const METRICS_COST_PAGE_SIZE = 25;
const METRICS_COST_SORTS = new Set(["llm", "compute", "total", "date"]);
let metricsCostState = { sort: "total", dir: -1, repo: "all", model: "all", page: 0 };

// Persistent cost panel (issue #985, issue #338/#271 chrome pattern applied
// panel-locally): the cost panel section, its Repo/Model filter bar, and two
// dynamic zones are mounted once and synced in place per repaint — renderMetrics()
// never removes this subtree from the document. That distinction matters: a
// focused <select> detached from the document resets document.activeElement to
// <body> and closes an open native dropdown, and synchronously re-attaching the
// same node restores neither. Only the zone contents, the option lists
// (rebuilt only when the distinct value set changes), and the selected values
// (from metricsCostState) are re-synced; the panel, the bar, and the selects
// themselves are never detached, so focus and an open dropdown survive the
// ~3s hub-event repaints.
let metricsCostPanelEl = null;
let metricsCostTitleEl = null; // panel heading (also the fallback focus anchor)
let metricsCostTopEl = null;  // trend chart + totals line (rebuilt per repaint)
let metricsCostBarEl = null;  // persistent Repo/Model filter bar
let metricsCostBodyEl = null; // cost table + pager, or the empty-state line
let metricsCostRepoSel = null;
let metricsCostModelSel = null;
const metricsCostOptionKeys = { repo: null, model: null };

// ensureMetricsCostPanel builds the persistent cost panel once (mirrors
// mountMetricsChrome, issue #338): title, top zone, filter bar with the
// Repo/Model selects (change handlers wired once), and the table/pager zone.
function ensureMetricsCostPanel() {
  if (metricsCostPanelEl) return;
  const panel = el("section", "metrics-panel");
  // The heading doubles as the fallback focus anchor for repaints that
  // transition the panel out of the table state (metricsCostTableExitFocus):
  // tabIndex=-1 keeps it out of the tab order while remaining focusable.
  metricsCostTitleEl = el("h3", "metrics-panel-title", "Estimated cost");
  metricsCostTitleEl.tabIndex = -1;
  panel.append(metricsCostTitleEl);
  metricsCostTopEl = el("div", "metrics-cost-zone");
  metricsCostBarEl = el("div", "board-filters");
  // Panel-local Repo/Model selects (not the global metrics Window/Repo
  // filters): /api/board cards are not scoped by those filters (issue #980).
  // Mounted once with their change handlers; only options/values are synced
  // per repaint.
  metricsCostRepoSel = el("select", "board-filter-repo metrics-cost-repo");
  metricsCostRepoSel.addEventListener("change", () => {
    metricsCostState.repo = metricsCostRepoSel.value;
    metricsCostState.page = 0;
    renderMetrics();
  });
  const repoWrap = el("label", "board-filter-item");
  repoWrap.append(el("span", "board-filter-label", "Repo"), metricsCostRepoSel);
  metricsCostModelSel = el("select", "board-filter-repo metrics-cost-model");
  metricsCostModelSel.addEventListener("change", () => {
    metricsCostState.model = metricsCostModelSel.value;
    metricsCostState.page = 0;
    renderMetrics();
  });
  const modelWrap = el("label", "board-filter-item");
  modelWrap.append(el("span", "board-filter-label", "Model"), metricsCostModelSel);
  metricsCostBarEl.append(repoWrap, modelWrap);
  metricsCostBodyEl = el("div", "metrics-cost-zone");
  panel.append(metricsCostTopEl, metricsCostBarEl, metricsCostBodyEl);
  metricsCostPanelEl = panel;
}

// metricsCostSortHeaderFocus re-focuses the rebuilt sort header carrying
// col's data-col after a repaint (issue #985 review, mirroring the
// cardDetailFocusRestore capture/restore pattern in board.js, issue #357):
// the thead rebuild replaces the focused <th> with a fresh node, so a
// keyboard user activating a header would otherwise be stranded on <body>.
// Children walk (not querySelector) — same lookup shape as
// cardDetailFocusRestore.
function metricsCostSortHeaderFocus(col) {
  if (!metricsCostPanelEl) return;
  const stack = [...metricsCostPanelEl.children];
  while (stack.length) {
    const n = stack.pop();
    if (!n || typeof n.getAttribute !== "function") continue;
    if (n.getAttribute("data-col") === col && String(n.className || "").split(/\s+/).includes("metrics-cost-sort")) {
      n.focus();
      return;
    }
    for (const c of n.children || []) stack.push(c);
  }
}

// metricsCostPagerFocus re-focuses the rebuilt Prev/Next pager button after
// a repaint (issue #985 review, same hadFocus/restore pattern as
// metricsCostSortHeaderFocus): the pager is rebuilt from scratch on every
// renderMetrics(), so a keyboard user activating ← Prev / Next → would
// otherwise be stranded on <body>. A disabled rebuilt counterpart cannot
// take focus in a real browser (a focused disabled button strands focus on
// <body>), so fall back to the enabled sibling — paging forward on the last
// page lands focus on Prev, and vice versa. When BOTH are disabled (a
// repaint shrank the row set from >1 page to <=25 rows, clamping page to 0),
// metricsCostTableExitFocus anchors onto the persistent Repo select (bar
// visible) or the panel heading instead of stranding focus on <body>.
function metricsCostPagerFocus(which) {
  if (!metricsCostPanelEl) return;
  const prevCls = "metrics-cost-prev";
  const nextCls = "metrics-cost-next";
  const stack = [...metricsCostPanelEl.children];
  const btns = {};
  while (stack.length) {
    const n = stack.pop();
    if (!n || typeof n.getAttribute !== "function") continue;
    const cls = String(n.className || "").split(/\s+/);
    if (cls.includes(prevCls)) btns.prev = n;
    else if (cls.includes(nextCls)) btns.next = n;
    for (const c of n.children || []) stack.push(c);
  }
  const other = which === "prev" ? btns.next : btns.prev;
  const target = btns[which] && !btns[which].disabled ? btns[which] : other;
  if (target && !target.disabled) {
    target.focus();
    return;
  }
  metricsCostTableExitFocus();
}

// metricsCostFocusSnapshot records what (if anything) currently holds focus
// inside the cost panel — a [data-col] sort <th>, a Prev/Next pager button,
// or one of the panel-local Repo/Model selects — BEFORE renderMetricsCostPanel
// clears and rebuilds those zones. The
// per-gesture hadFocus capture in the click handlers only covers
// activation-driven repaints; hub-event refreshes (scheduleMetricsRefresh on
// board_updated / session_updated) repaint on the same ~3s cadence, and a
// keyboard user parked on a sort <th> or pager button would otherwise have
// the focused node detached and document.activeElement reset to <body>.
// renderMetricsCostPanel re-asserts focus from this snapshot on every
// repaint, activation or not. The {filter: true} case covers the panel-local
// selects: a repaint that hides the filter bar (no rates / no costable cards)
// display:none's a focused select, which would strand focus on <body>, so the
// bar-hiding branches must run metricsCostTableExitFocus for it too — while
// the bar-visible paths leave a focused select alone (it stays visible and
// keeps focus).
function metricsCostFocusSnapshot() {
  if (typeof document === "undefined") return null;
  const a = document.activeElement;
  if (!a || typeof a.getAttribute !== "function") return null;
  if (a === metricsCostRepoSel || a === metricsCostModelSel) return { filter: true };
  const cls = String(a.className || "").split(/\s+/);
  if (cls.includes("metrics-cost-prev")) return { which: "prev" };
  if (cls.includes("metrics-cost-next")) return { which: "next" };
  const col = a.getAttribute("data-col");
  if (col && cls.includes("metrics-cost-sort")) return { col };
  return null;
}

// metricsCostPanelFocused gates the panel-unmount sites (the
// zero-sessions branch of renderMetrics and renderMetricsError): focus must
// be moved onto the view-level Window select BEFORE the persistent panel
// detaches, or document.activeElement resets to <body> with the subtree.
// This is a subtree check (the panel contains document.activeElement), not
// an enumeration of focusable controls: it covers the focusable panel
// heading (metricsCostTableExitFocus's fallback anchor, which
// metricsCostFocusSnapshot does not recognize) and any control the panel
// gains in the future in one shot.
function metricsCostPanelFocused() {
  if (typeof document === "undefined" || !metricsCostPanelEl) return false;
  const a = document.activeElement;
  if (!a || typeof metricsCostPanelEl.contains !== "function") return false;
  return metricsCostPanelEl.contains(a);
}

// metricsCostTableExitFocus is the fallback for a repaint that transitions
// the panel OUT of the table state — no rates, no costable cards, or zero
// rows under the current filters: the controls metricsCostFocusSnapshot
// records (sort <th> / pager buttons) are being torn down with no table
// counterpart to restore onto. Anchor focus within the panel instead of
// letting it strand on <body>: the persistent Repo select when the filter
// bar stays visible (zero-rows-under-filters case), otherwise the panel
// heading (tabIndex=-1) when the bar itself is hidden with the table.
function metricsCostTableExitFocus() {
  if (!metricsCostPanelEl) return;
  if (metricsCostBarEl && !metricsCostBarEl.hidden && metricsCostRepoSel) {
    metricsCostRepoSel.focus();
    return;
  }
  if (metricsCostTitleEl) metricsCostTitleEl.focus();
}

// syncCostFilterOptions rebuilds a select's options only when the distinct
// (value, label) list changes (mirrors syncMetricsRepoOptions, issue #271);
// the select DOM node itself always survives. The caller syncs the value
// from metricsCostState afterwards.
function syncCostFilterOptions(sel, options, keyName) {
  const key = options.map(([value, label]) => `${value}\u0000${label}`).join("\u0001");
  if (metricsCostOptionKeys[keyName] === key) return;
  metricsCostOptionKeys[keyName] = key;
  sel.textContent = "";
  for (const [value, label] of options) {
    const o = el("option", null, label);
    o.value = value;
    sel.append(o);
  }
}

// Card date for the sortable Date column: newest session time (over
// card.sessions), falling back to issue.updated_at then pr.merged_at; 0
// (rendered "—") when the card carries none.
function metricsCardDate(c) {
  let t = 0;
  for (const s of Array.isArray(c && c.sessions) ? c.sessions : []) t = Math.max(t, metricsSessionTime(s));
  if (!t) t = Date.parse((c && c.issue && c.issue.updated_at) || "") || 0;
  if (!t) t = Date.parse((c && c.pr && c.pr.merged_at) || "") || 0;
  return t;
}
const fmtCostDate = (t) => t ? new Date(t).toISOString().slice(0, 10) : "—";

// ── cost trend chart (issue #981) ──────────────────────────
//
// Aggregation choice: CUMULATIVE cost per repo over time — one polyline per
// repo, x = session datetime, y = the repo's running total $ at that session.
// Cumulative totals read best for spend trends (the slope shows the burn
// rate); the raw per-card table below keeps the per-task detail.
//
// metricsCostTrend groups the (Window/Repo-filtered) sessions by s.repo and
// accumulates each repo's estimateSessionCost total chronologically, plotting
// each session at its run time (metricsSessionTime: ended_at/started_at, not
// the hub-backfill-prone updated_at — issue #996). Sessions without a
// costable estimate or without a parseable session time (metricsSessionTime)
// are dropped; returns null when nothing costable is
// left so callers fail closed (issue #872 pattern — never render a
// misleading empty/zero chart).
function metricsCostTrend(sessions, rates) {
  if (!rates) return null;
  const byRepo = new Map();
  for (const s of sessions) {
    const t = metricsSessionTime(s);
    if (!t) continue;
    const e = estimateSessionCost(s, rates);
    if (!e) continue;
    const repo = s.repo || "(no repo)";
    if (!byRepo.has(repo)) byRepo.set(repo, []);
    byRepo.get(repo).push({ t, cost: Number(e.total) || 0 });
  }
  if (!byRepo.size) return null;
  return [...byRepo.entries()].map(([repo, pts]) => {
    pts.sort((a, b) => a.t - b.t);
    let cum = 0;
    return { repo, points: pts.map((p) => ({ t: p.t, cum: (cum += p.cost) })) };
  });
}

// Nice-number y-tick step (issue #990): rounds rawStep up to the nearest
// 1/2/2.5/5 × 10^n so axis labels land on round multiples instead of
// ragged 4-way divisions of the raw max.
function metricsNiceStep(rawStep) {
  const pow = Math.pow(10, Math.floor(Math.log10(rawStep)));
  const frac = rawStep / pow;
  const nice = frac <= 1 ? 1 : frac <= 2 ? 2 : frac <= 2.5 ? 2.5 : frac <= 5 ? 5 : 10;
  return nice * pow;
}

// Tick label formatter: precision is axis-uniform, derived from the STEP
// (issue #992), not from the individual value — a fractional step (2.5 × 10ⁿ)
// must not mix $0/$2.50/$5 down one axis. Whole-dollar step → all ticks
// $0/$5/$10; fractional step → every tick at a precision that actually fits
// the step (issue #994): a fixed 2 decimals collapses sub-0.05 nice steps
// (0.025 → $0.03, 0.0025 → $0.00), so derive the decimal count from the
// step's magnitude — a 2.5 mantissa needs one more decimal than a 1/5
// mantissa at the same power. toFixed masks any float drift from the
// v += step accumulation.
function metricsTickCost(v, step) {
  if (Number.isInteger(step)) return "$" + v;
  const pow = Math.floor(Math.log10(step));
  const mantissa = step / Math.pow(10, pow);
  const is25 = Math.abs(mantissa - 2.5) < 1e-9;
  const decimals = Math.max(2, -pow + (is25 ? 1 : 0));
  return "$" + v.toFixed(decimals);
}

// Line colors cycled per repo in the legend (Tableau-10 subset). Repos are
// sorted by final cumulative spend descending before colors are assigned
// (issue #990), so the biggest spender reliably gets the first color.
const METRICS_TREND_COLORS = ["#4e79a7", "#f28e2b", "#59a14f", "#e15759", "#b07aa1", "#76b7b2", "#edc948", "#9c755f"];

// renderMetricsCostTrend builds the inline-SVG chart (zero dependencies,
// in the spirit of metricsSparkline, issue #140): a fixed viewBox with
// preserveAspectRatio, nice-rounded $-labeled y ticks + gridlines,
// date-labeled x ticks, one polyline per repo (dots only on single-point
// series), and an HTML legend sorted by ending total. Returns null when no
// series can be drawn (no costable sessions or a degenerate all-zero span).
function renderMetricsCostTrend(sessions, rates) {
  const series = metricsCostTrend(sessions, rates);
  if (!series) return null;
  let minT = Infinity, maxT = -Infinity, maxY = 0;
  for (const s of series) {
    for (const p of s.points) {
      if (p.t < minT) minT = p.t;
      if (p.t > maxT) maxT = p.t;
      if (p.cum > maxY) maxY = p.cum;
    }
  }
  // Fail closed on a degenerate span (single or no costable points cannot
  // shape a trend line; an all-zero y-axis would be a misleading flat line).
  if (!isFinite(minT) || maxY <= 0) return null;
  // Nice y-tick scale (issue #990): a round step (1/2/2.5/5 × 10^n) with the
  // axis max rounded up to a multiple of it — labels land on $0/$5/$10/…
  // style multiples instead of raw-max fractions.
  const step = metricsNiceStep(maxY / 4);
  const axisMax = Math.ceil(maxY / step) * step;
  const W = 640, H = 260, padL = 56, padR = 16, padT = 12, padB = 30;
  const iw = W - padL - padR, ih = H - padT - padB;
  const x = (t) => padL + (maxT === minT ? iw / 2 : ((t - minT) / (maxT - minT)) * iw);
  const y = (v) => padT + ih - (Math.min(v, axisMax) / axisMax) * ih;
  const svgNode = (tag, attrs, text) => {
    const n = document.createElementNS(SVG_NS, tag);
    for (const k of Object.keys(attrs)) n.setAttribute(k, String(attrs[k]));
    if (text != null) n.textContent = text;
    return n;
  };
  const svg = svgNode("svg", { viewBox: `0 0 ${W} ${H}`, preserveAspectRatio: "xMidYMid meet", class: "metrics-cost-chart" });
  // Axes: y (left) and x (bottom).
  svg.append(svgNode("line", { x1: padL, y1: padT, x2: padL, y2: H - padB, class: "metrics-cost-axis" }));
  svg.append(svgNode("line", { x1: padL, y1: H - padB, x2: W - padR, y2: H - padB, class: "metrics-cost-axis" }));
  // y ticks at multiples of the nice step, with light horizontal gridlines
  // beneath the polylines (issue #990). The v=0 gridline is skipped — it
  // would double-draw the x axis.
  for (let v = 0; v <= axisMax + step * 1e-6; v += step) {
    if (v > 0) svg.append(svgNode("line", { x1: padL, y1: y(v).toFixed(1), x2: W - padR, y2: y(v).toFixed(1), class: "metrics-cost-grid" }));
    svg.append(svgNode("text", { x: padL - 6, y: y(v) + 3, "text-anchor": "end", class: "metrics-cost-tick" }, metricsTickCost(v, step)));
  }
  // x ticks: up to 5 date labels across the time span (exactly one centered
  // tick when all costable sessions share a timestamp). The rightmost tick
  // anchors at its end so the trailing date cannot clip the viewBox edge.
  const span = maxT - minT;
  const nTicks = span > 0 ? 4 : 0;
  for (let i = 0; i <= nTicks && i < 5; i++) {
    const t = span > 0 ? minT + (span * i) / nTicks : minT;
    const last = span > 0 && i === nTicks;
    svg.append(svgNode("text", { x: x(t), y: H - padB + 14, "text-anchor": last ? "end" : "middle", class: "metrics-cost-tick" }, new Date(t).toISOString().slice(0, 10)));
  }
  // Sort by final cumulative spend descending (issue #990) before assigning
  // colors: the biggest spender reliably gets the first palette color and
  // chart + legend render in the same order.
  const total = (s) => (s.points.length ? s.points[s.points.length - 1].cum : 0);
  const ordered = [...series].sort((a, b) => total(b) - total(a));
  // One polyline per repo. Dots only on single-point series: dense
  // multi-point stretches must read as clean lines (overlapping dots blob
  // together — issue #990), but a lone point would render nothing as a
  // polyline, so it keeps its dot.
  for (let i = 0; i < ordered.length; i++) {
    const s = ordered[i];
    const color = METRICS_TREND_COLORS[i % METRICS_TREND_COLORS.length];
    svg.append(svgNode("polyline", {
      class: "metrics-cost-line",
      stroke: color,
      points: s.points.map((p) => `${x(p.t).toFixed(1)},${y(p.cum).toFixed(1)}`).join(" "),
    }));
    if (s.points.length === 1) {
      const p = s.points[0];
      svg.append(svgNode("circle", { class: "metrics-cost-dot", cx: x(p.t).toFixed(1), cy: y(p.cum).toFixed(1), r: 2.5, fill: color }));
    }
  }
  const wrap = el("div", "metrics-cost-trend");
  wrap.append(svg);
  // Legend in the same sorted order, each entry labeled with the repo's
  // ending cumulative total (issue #990).
  const legend = el("div", "metrics-cost-legend");
  for (let i = 0; i < ordered.length; i++) {
    const item = el("span", "metrics-cost-legend-item");
    const swatch = el("span", "metrics-cost-swatch", "▬");
    swatch.style.color = METRICS_TREND_COLORS[i % METRICS_TREND_COLORS.length];
    item.append(swatch, `${ordered[i].repo} (${fmtCost(total(ordered[i]))})`);
    legend.append(item);
  }
  wrap.append(legend);
  return wrap;
}

// Estimated-cost panel (issue #872): derived LLM $ vs Compute $ rollups at
// the hub's settings rates — a per-session total line plus the per-card
// (task) rollups from the board payload. Purely render-time: nothing is
// written back to sessions/tasks/jobs rows. The per-card table gained
// sortable columns, panel-local Repo/Model filters, and 25/page pagination
// in issue #980. The panel is persistent (issue #985): this syncs the
// dynamic zones of the mounted-once structure and returns it — the filter
// bar and selects are never detached from the document.
function renderMetricsCostPanel(sessions, board) {
  ensureMetricsCostPanel();
  // Snapshot focus before the zones are cleared: the thead and pager are
  // rebuilt from scratch on every repaint (hub-event refreshes included),
  // so a focused sort <th> / pager button must be re-asserted after the
  // rebuild or focus strands on <body>.
  const focusSave = metricsCostFocusSnapshot();
  metricsCostTopEl.textContent = "";
  metricsCostBodyEl.textContent = "";
  const rates = costRatesCache;
  if (!rates) {
    metricsCostTopEl.append(el("div", "metrics-line dim", "Cost rates unavailable — cost rollups hidden."));
    metricsCostBarEl.hidden = true;
    if (focusSave) metricsCostTableExitFocus();
    return metricsCostPanelEl;
  }
  let llm = 0, compute = 0, any = false, util = null;
  for (const s of sessions) {
    const e = estimateSessionCost(s, rates);
    if (e) { any = true; llm += e.llm; compute += e.compute; util = addCostUtil(util, e.util); }
  }
  // Cost trend chart (issue #981): per-repo cumulative $ over time, above
  // the totals line and the raw per-card table (chart → totals → table).
  // Fails closed like the rest of the panel: null when no session in the
  // filtered set carries costable telemetry or a plottable timestamp.
  const trend = renderMetricsCostTrend(sessions, rates);
  if (trend) metricsCostTopEl.append(trend);
  // Skip the aggregate line when no session carries costable telemetry
  // (issue #891, consistency with #881): never render a misleading $0.00
  // total row.
  if (any) {
    const line = el("div", "metrics-line",
      `LLM ${fmtCost(llm)} · Compute ${fmtCost(compute)} · total ${fmtCost(llm + compute)} (estimated from #settings rates)`);
    const utilTitle = costUtilTitle({ util });
    if (utilTitle) line.title = utilTitle;
    metricsCostTopEl.append(line);
  } else {
    // Scope the wording to the window/repo-filtered session list: the
    // per-card rollups below come from the unfiltered /api/board payload,
    // so an unqualified claim could contradict visible costable card rows.
    metricsCostTopEl.append(el("div", "metrics-line dim", "No costable session telemetry in the selected view."));
  }
  // Per-card (task) rollups: one row per board card with costable sessions.
  // The model filter re-estimates each card through cardCostEstimate's
  // sessions override with card.sessions filtered by metricsModelKey.
  const cards = board && Array.isArray(board.cards) ? board.cards : [];
  const costable = cards.filter((c) => {
    const e = cardCostEstimate(c, rates);
    return e && (e.llm || e.compute);
  });
  if (!costable.length) {
    metricsCostBarEl.hidden = true;
    if (focusSave) metricsCostTableExitFocus();
    return metricsCostPanelEl;
  }

  // Distinct filter values derived from the costable rows; a selected value
  // that is no longer present falls back to "all" instead of stranding the
  // table on zero rows (repo-drop guard, issue #338 pattern).
  const repos = [...new Set(costable.map((c) => c.repo || ""))].sort();
  const models = [...new Set(costable.flatMap((c) => (Array.isArray(c.sessions) ? c.sessions : []).map(metricsModelKey).filter(Boolean)))].sort();
  if (metricsCostState.repo !== "all" && !repos.includes(metricsCostState.repo)) metricsCostState.repo = "all";
  if (metricsCostState.model !== "all" && !models.includes(metricsCostState.model)) metricsCostState.model = "all";

  let rows = [];
  for (const c of costable) {
    let modelSessions = null;
    if (metricsCostState.model !== "all") {
      modelSessions = (Array.isArray(c.sessions) ? c.sessions : []).filter((s) => metricsModelKey(s) === metricsCostState.model);
      if (!modelSessions.length) continue;
    }
    const e = cardCostEstimate(c, rates, modelSessions);
    if (!e || (!e.llm && !e.compute)) continue;
    const repo = c.repo || "";
    if (metricsCostState.repo !== "all" && repo !== metricsCostState.repo) continue;
    const num = (c.issue_number || c.pr_number) || "?";
    // Keep numeric totals in the rows and format only at render time: the
    // sort must be numeric on the totals, not lexicographic on "$9.50"-style
    // formatted text (digit-boundary inversions).
    rows.push({ label: `${repo || "(repo)"}#${num}`, repo, llm: e.llm, compute: e.compute, total: e.total, date: metricsCardDate(c) });
  }
  if (METRICS_COST_SORTS.has(metricsCostState.sort)) {
    const key = metricsCostState.sort;
    const dir = metricsCostState.dir;
    rows.sort((a, b) => (a[key] - b[key]) * dir);
  }

  // Pagination: clamp the page when the row count shrinks between hub-event
  // repaints so the table never renders blank (issue #980).
  const n = rows.length;
  const maxPage = Math.max(0, Math.ceil(n / METRICS_COST_PAGE_SIZE) - 1);
  if (metricsCostState.page > maxPage) metricsCostState.page = maxPage;
  if (metricsCostState.page < 0) metricsCostState.page = 0;
  const start = metricsCostState.page * METRICS_COST_PAGE_SIZE;
  const pageRows = rows.slice(start, start + METRICS_COST_PAGE_SIZE);

  // Panel-local Repo/Model filter bar (persistent since issue #985): the
  // bar and selects are never detached from the document — only the option
  // lists (rebuilt when the distinct value set changes, syncCostFilterOptions)
  // and the selected values (from metricsCostState) are synced. The page
  // lives in metricsCostState and survives regardless.
  metricsCostBarEl.hidden = false;
  syncCostFilterOptions(metricsCostRepoSel, [["all", "All repos"], ...repos.map((r) => [r, r || "(no repo)"])], "repo");
  metricsCostRepoSel.value = metricsCostState.repo;
  syncCostFilterOptions(metricsCostModelSel, [["all", "All models"], ...models.map((m) => [m, m])], "model");
  metricsCostModelSel.value = metricsCostState.model;

  if (!n) {
    metricsCostBodyEl.append(el("div", "metrics-line dim", "No costable cards match the selected filters."));
    // A focused panel-local select stays visible and keeps focus here (the
    // bar is still shown) — only sort/pager focus needs the repo-select
    // anchor on this path.
    if (focusSave && !focusSave.filter) metricsCostTableExitFocus();
    return metricsCostPanelEl;
  }

  // Sortable headers (issue #980; keyboard/ARIA semantics in issue #985):
  // clicking a column sorts by it descending, clicking the active column
  // again flips the direction; default Total desc. Headers are focusable
  // (tabindex=0) and Enter/Space activate the same toggle, with aria-sort
  // exposing the active column/direction to assistive tech.
  const table = el("table", "metrics-table metrics-cost-table");
  const hr = el("tr");
  for (const [label, col] of [["task/card", null], ["LLM $", "llm"], ["Compute $", "compute"], ["Total", "total"], ["Date", "date"]]) {
    const th = el("th", null, label);
    if (!col) { hr.append(th); continue; }
    th.className = "metrics-cost-sort";
    th.setAttribute("data-col", col);
    th.tabIndex = 0;
    th.setAttribute("aria-sort", metricsCostState.sort === col ? (metricsCostState.dir < 0 ? "descending" : "ascending") : "none");
    if (metricsCostState.sort === col) th.textContent = label + (metricsCostState.dir < 0 ? " ▾" : " ▴");
    const toggleSort = () => {
      if (metricsCostState.sort === col) metricsCostState.dir = -metricsCostState.dir;
      else { metricsCostState.sort = col; metricsCostState.dir = -1; }
      metricsCostState.page = 0;
      // The repaint rebuilds the thead, replacing the focused <th> with a
      // fresh node. renderMetricsCostPanel's focus snapshot re-focuses the
      // rebuilt header carrying the same data-col on every repaint
      // (issue #985 review, cardDetailFocusRestore pattern from #357).
      renderMetrics();
    };
    th.addEventListener("click", toggleSort);
    th.addEventListener("keydown", (e) => {
      // Enter/Space mirror the click toggle; Space also scrolls the page in
      // a real browser, so suppress the default.
      if (e.key === "Enter" || e.key === " " || e.key === "Spacebar") {
        e.preventDefault();
        toggleSort();
      }
    });
    hr.append(th);
  }
  const thead = el("thead");
  thead.append(hr);
  table.append(thead);
  const tbody = el("tbody");
  for (const r of pageRows) {
    const tr = el("tr");
    tr.append(el("td", null, r.label), el("td", null, fmtCost(r.llm)), el("td", null, fmtCost(r.compute)), el("td", null, fmtCost(r.total)), el("td", null, fmtCostDate(r.date)));
    tbody.append(tr);
  }
  table.append(tbody);
  metricsCostBodyEl.append(table);

  // Prev/Next + "x–y of n" pager (client-side, issue #980).
  const pager = el("div", "metrics-cost-pager");
  const prev = el("button", "metrics-cost-prev", "← Prev");
  prev.type = "button";
  if (metricsCostState.page <= 0) prev.disabled = true;
  prev.addEventListener("click", () => {
    // The repaint rebuilds the pager; the focus snapshot taken at the top
    // of renderMetricsCostPanel re-focuses the rebuilt Prev (falling back to
    // the enabled sibling at a page boundary) — no per-handler capture
    // needed (issue #985 review).
    metricsCostState.page = Math.max(0, metricsCostState.page - 1);
    renderMetrics();
  });
  const next = el("button", "metrics-cost-next", "Next →");
  next.type = "button";
  if (metricsCostState.page >= maxPage) next.disabled = true;
  next.addEventListener("click", () => {
    metricsCostState.page = Math.min(maxPage, metricsCostState.page + 1);
    renderMetrics();
  });
  const end = Math.min(start + METRICS_COST_PAGE_SIZE, n);
  pager.append(prev, el("span", "metrics-cost-indicator", `${start + 1}–${end} of ${n}`), next);
  metricsCostBodyEl.append(pager);
  // Re-assert focus onto the rebuilt sort <th> / pager button whenever the
  // repaint detached the focused node — including hub-event refreshes that
  // are unrelated to any activation gesture (issue #985 review).
  if (focusSave) {
    if (focusSave.col) metricsCostSortHeaderFocus(focusSave.col);
    // Guard the pager restore with focusSave.which: the {filter: true}
    // snapshot (a focused panel-local Repo/Model select) has no col and no
    // which, and the bar-visible repaint leaves the select alone — it stays
    // visible and keeps focus. Falling through to metricsCostPagerFocus
    // would yank focus onto the rebuilt Prev button on every repaint.
    else if (focusSave.which) metricsCostPagerFocus(focusSave.which);
  }
  return metricsCostPanelEl;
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

// Persistent metrics chrome refs (issue #338, mirroring the board's issue
// #271 pattern): the head, Window/Repo selects, and the panels container are
// mounted once on the first renderMetrics(); every later repaint only syncs
// chrome values and repopulates the panels region, so filter focus / open
// dropdowns and #metrics' scrollTop survive hub-event refreshes.
let metricsTitleEl = null;
let metricsWinSel = null;
let metricsRepoSel = null;
let metricsPanelsEl = null;
let metricsRepoOptionsKey = null;

// syncMetricsRepoOptions rebuilds the repo select's options only when the
// distinct repo set changes, then syncs the value to metricsFilters.repo
// (mirrors syncBoardRepoOptions, issue #271).
// syncMetricsRepoOptions mirrors syncBoardRepoOptions (issue #271): it only
// rebuilds the options when the option set changes, and keeps a disabled
// "(missing)" option for a persisted repo that is absent from the payload so
// the select value stays consistent while the filter is kept (not reset).
function syncMetricsRepoOptions(all) {
  const repos = metricsDistinctRepos(all);
  const missing = metricsFilters.repo !== "all" && !repos.includes(metricsFilters.repo);
  const key = repos.join("\u0000") + (missing ? `\u0000${metricsFilters.repo}` : "");
  if (key !== metricsRepoOptionsKey) {
    metricsRepoOptionsKey = key;
    metricsRepoSel.textContent = "";
    const allOpt = el("option", null, "All repos");
    allOpt.value = "all";
    metricsRepoSel.append(allOpt);
    for (const r of repos) {
      const o = el("option", null, r);
      o.value = r;
      metricsRepoSel.append(o);
    }
    if (missing) {
      const o = el("option", null, `${metricsFilters.repo} (missing)`);
      o.value = metricsFilters.repo;
      o.disabled = true;
      metricsRepoSel.append(o);
    }
  }
  if (metricsRepoSel.value !== metricsFilters.repo) metricsRepoSel.value = metricsFilters.repo;
}

// mountMetricsChrome builds the persistent metrics structure once (issue
// #338, mirroring mountBoardChrome, issue #271): the head (title), the filter
// bar (Window/Repo selects) with its change handlers wired once, and the
// panels container. The container carries the board-cards class so its
// existing `display: contents` rule keeps the panels laid out as direct
// flex children of #metrics.
function mountMetricsChrome(box) {
  box.textContent = "";
  const head = el("div", "board-head");
  metricsTitleEl = el("span", "board-title", "metrics");
  head.append(metricsTitleEl);
  box.append(head);

  const bar = el("div", "board-filters");
  const winWrap = el("label", "board-filter-item");
  winWrap.append(el("span", "board-filter-label", "Window"));
  metricsWinSel = el("select", "board-filter-window metrics-filter-window");
  for (const w of METRICS_WINDOWS) {
    const o = el("option", null, w.label);
    o.value = w.id;
    metricsWinSel.append(o);
  }
  metricsWinSel.value = metricsFilters.window;
  metricsWinSel.addEventListener("change", () => {
    metricsFilters.window = metricsWinSel.value;
    saveMetricsFilters();
    renderMetrics();
  });
  winWrap.append(metricsWinSel);
  const repoWrap = el("label", "board-filter-item");
  repoWrap.append(el("span", "board-filter-label", "Repo"));
  metricsRepoSel = el("select", "board-filter-repo metrics-filter-repo");
  metricsRepoSel.addEventListener("change", () => {
    metricsFilters.repo = metricsRepoSel.value;
    saveMetricsFilters();
    renderMetrics();
  });
  repoWrap.append(metricsRepoSel);
  bar.append(winWrap, repoWrap);
  box.append(bar);

  metricsPanelsEl = el("div", "board-cards");
  box.append(metricsPanelsEl);
  syncMetricsRepoOptions([]);
}

// renderMetrics is the in-place update path (issue #338, mirroring
// renderBoard, issue #271): it mounts the structure once, then every repaint
// (hub-event refetch, filter change) only syncs chrome values and
// repopulates the panels region — the filter select DOM instances and
// #metrics' scroll position survive.
function renderMetrics() {
  const box = $("#metrics");
  const all = lastMetricsSessions || [];
  const sessions = metricsFilteredSessions(all);
  if (!metricsPanelsEl) mountMetricsChrome(box);
  const scrollTop = box.scrollTop;
  metricsTitleEl.textContent = `metrics — ${sessions.length} of ${all.length} sessions`;

  // Filter bar mirroring the board filter bar: window + repo.
  // Repo-drop guard (issue #338, mirroring updateBoardChrome, issue #271):
  // drop a selected repo only when a NON-EMPTY session list arrives without
  // it. /api/sessions can transiently return an empty list while the hub
  // rebuilds; that must neither reset metricsFilters.repo nor persist a reset.
  if (metricsFilters.repo !== "all") {
    const repos = metricsDistinctRepos(all);
    if (repos.length && !repos.includes(metricsFilters.repo)) {
      metricsFilters.repo = "all";
      saveMetricsFilters();
    }
  }
  syncMetricsRepoOptions(all);
  if (metricsWinSel.value !== metricsFilters.window) metricsWinSel.value = metricsFilters.window;

  // Panels-region rebuild (issue #985): the tokens/compute/funnel panels are
  // replaced every repaint, but the persistent cost panel is synced in place
  // instead of being removed and re-attached — a focused <select> detached
  // from the document resets document.activeElement to <body> and closes an
  // open native dropdown, and synchronous re-attachment restores neither,
  // so the cost panel's subtree must never leave the tree. The cost panel
  // is persistent across NON-EMPTY repaints only: the zero-sessions and
  // fetch-error states intentionally unmount it (kept empty-state/error
  // contracts — the panel is meaningless without sessions/rates), while
  // renderMetricsCostPanel syncs it in place on every non-empty repaint.
  const panelKids = Array.from(metricsPanelsEl.children);
  const keptCost = sessions.length > 0 && !!metricsCostPanelEl && panelKids.includes(metricsCostPanelEl);
  // Unmounting a focused cost panel would reset document.activeElement to
  // <body> along with the subtree. The zero-sessions/error states keep the
  // empty-state contract (no .metrics-panel nodes) by unmounting anyway, so
  // anchor focus onto the persistent view-level Window select first — even
  // an empty-sessions transition never strands focus (renderMetricsError
  // applies the same anchor before it clears the panels region). The gate is
  // a subtree check (metricsCostPanelFocused), so focus parked on the
  // heading fallback anchor — invisible to metricsCostFocusSnapshot — is
  // covered too.
  if (!keptCost && metricsCostPanelEl && panelKids.includes(metricsCostPanelEl)
      && metricsCostPanelFocused() && metricsWinSel && typeof metricsWinSel.focus === "function") {
    metricsWinSel.focus();
  }
  for (const c of panelKids) {
    if (keptCost && c === metricsCostPanelEl) continue;
    if (c && typeof c.remove === "function") c.remove();
  }
  if (!sessions.length) {
    metricsPanelsEl.append(el("div", "board-empty dim", all.length ? "No sessions in the selected window." : "No sessions yet."));
  } else {
    const addPanel = (node) => {
      if (keptCost) metricsPanelsEl.insertBefore(node, metricsCostPanelEl);
      else metricsPanelsEl.append(node);
    };
    addPanel(renderMetricsTokensPanel(sessions));
    addPanel(renderMetricsComputePanel(sessions));
    addPanel(renderMetricsFunnelPanel(sessions, lastMetricsBoard));
    // Cost panel last (issue #980): the per-card table is the tallest panel;
    // keeping it below the funnel stops it pushing the other panels
    // off-screen. When kept, renderMetricsCostPanel synced the persistent
    // panel in place — it is already the last child, nothing to attach.
    const costPanel = renderMetricsCostPanel(sessions, lastMetricsBoard);
    if (!keptCost) metricsPanelsEl.append(costPanel);
  }
  box.scrollTop = scrollTop;
}

// renderMetricsError mirrors renderBoardError (issues #271/#280): a
// transient fetch failure keeps the mounted head + filter bar and paints the
// error in the panels region instead of replacing the whole view.
function renderMetricsError(e) {
  const box = $("#metrics");
  if (!metricsPanelsEl) mountMetricsChrome(box);
  // The error state unmounts the persistent cost panel like the
  // zero-sessions state (issue #985), so anchor focus onto the persistent
  // view-level Window select first when focus sits anywhere in the panel's
  // subtree (metricsCostPanelFocused — covers the heading fallback anchor
  // metricsCostFocusSnapshot misses) — a transient fetch failure must not
  // strand activeElement on <body>.
  if (metricsCostPanelEl && metricsCostPanelFocused()
      && metricsWinSel && typeof metricsWinSel.focus === "function") {
    metricsWinSel.focus();
  }
  metricsPanelsEl.textContent = "";
  metricsPanelsEl.append(el("div", "board-error", `metrics failed: ${e.message}`));
}

async function loadMetrics() {
  if (currentView() !== VIEWS.METRICS) return;
  try {
    const [sr, br] = await Promise.all([
      fetch("/api/sessions"),
      fetch("/api/board").catch(() => null),
      // Cost-rate prefetch (issue #872): the cost panel derives LLM $ /
      // Compute $ from the cached settings rates; fails closed to "hidden".
      costRatesReady(),
    ]);
    if (!sr.ok) throw new Error(`HTTP ${sr.status}`);
    lastMetricsSessions = ((await sr.json()).sessions) || [];
    lastMetricsBoard = br && br.ok ? await br.json() : null;
    renderMetrics();
  } catch (e) {
    renderMetricsError(e);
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
  stopUptimeTicker();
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

// ────────────────────────────────────────── session uptime (issue #228)
// Wall-clock run time for ARC CI (automated kinds) sessions, computed fully
// client-side from session metadata (no backend change). Live sessions count
// up from started_at (falling back to updated_at, since ARC ingest may stamp
// the first-observed update when the runner sends none); closed sessions show
// the static ended_at − started_at total. If metadata ever carries a
// deadline_at (RFC3339; nothing emits it today) it is paired as
// "uptime of budget" with warn/fail level as it approaches/passes the
// deadline. Interactive sessions are untouched: their chip is owned by the
// 5s poller.

const fmtUptime = (ms) => {
  const s = Math.max(0, Math.floor(ms / 1000));
  if (s < 60) return s + "s";
  const m = Math.floor(s / 60), h = Math.floor(m / 60);
  if (h > 0) return h + "h" + String(m % 60).padStart(2, "0") + "m";
  return m + "m" + String(s % 60).padStart(2, "0") + "s";
};

function automatedUptimeParts(meta) {
  if (!meta || !isAutomatedSession(meta)) return null;
  const live = meta.status === "active";
  const start = Date.parse(meta.started_at || "");
  const updated = Date.parse(meta.updated_at || "");
  const end = Date.parse(meta.ended_at || "");
  const deadline = Date.parse(meta.deadline_at || "");
  let elapsed = null;
  if (live) {
    const s = isFinite(start) ? start : updated;
    if (isFinite(s)) elapsed = Math.max(0, Date.now() - s);
  } else if (isFinite(start) && isFinite(end)) {
    elapsed = Math.max(0, end - start);
  }
  if (elapsed == null) return null;
  let text = fmtUptime(elapsed);
  let level = "";
  if (isFinite(deadline) && deadline > start) {
    const total = deadline - start;
    text += ` of ${fmtUptime(total)}`;
    level = metricsWarnLevel(elapsed / total);
  }
  return { text, level, live };
}

let uptimeTimer = 0;

function stopUptimeTicker() {
  if (uptimeTimer) { clearInterval(uptimeTimer); uptimeTimer = 0; }
}

// True only for a live automated session in the sessions view whose uptime
// is computable (a parseable started_at/updated_at); everything else stops
// the ticker.
function uptimeTicking(meta) {
  if (currentView() !== VIEWS.SESSIONS) return false;
  if (!meta || !isAutomatedSession(meta) || meta.status !== "active") return false;
  return automatedUptimeParts(meta) != null;
}

function tickUptime() {
  if (!H.currentId || !uptimeTicking(H.currentMeta)) { stopUptimeTicker(); return; }
  paintMetricsChipInner();
}

function startUptimeTicker() {
  stopUptimeTicker();
  if (!H.currentId || !uptimeTicking(H.currentMeta)) return;
  uptimeTimer = setInterval(tickUptime, 1000);
  // Keep the timer from holding open a test/node process; in the browser it is a no-op.
  if (uptimeTimer && typeof uptimeTimer.unref === "function") uptimeTimer.unref();
}

function paintMetricsChipInner() {
  if (currentView() !== VIEWS.SESSIONS) { hideMetricsChip(); return; }
  if (isLiveSession(H.currentMeta)) return; // chip is owned by the poller
  const meta = H.currentMeta;
  if (isAutomatedSession(meta)) {
    // Automated (CI) sessions: running-time indicator first (issue #228),
    // then the resource-summary roll-up when one is present. The uptime
    // segment renders even without a resource_summary.
    const parts = [];
    let level = "";
    const up = automatedUptimeParts(meta);
    if (up) { parts.push("⏱ " + up.text); level = up.level; }
    const rs = meta.resource_summary;
    if (rs) {
      if (rs.peak_mem_bytes) parts.push(`peak ${metricsFmtBytes(rs.peak_mem_bytes)}`);
      if (rs.cpu_sec) parts.push(`${rs.cpu_sec.toFixed(1)}s CPU`);
      if (rs.peak_pids) parts.push(`${rs.peak_pids}p`);
    }
    // A terminal failure keeps the chip visible (even with no uptime or
    // resource_summary) and forces the fail highlight. Issue #501 + #953:
    // review-outcome sessions (changes-requested or comment-only) render as
    // a warn "changes"/"commented" segment, not a red failure.
    const out = terminalOutcome(meta);
    if (out) {
      const changes = terminalVerdict(meta);
      parts.push(`${changes ? "⚠" : "✗"} ${out.short}`);
      level = changes ? "warn" : "fail";
    }
    if (!parts.length) hideMetricsChip();
    else showMetricsChip(parts.join(" · "), level);
    return;
  }
  // Interactive / planner / analyst sessions: unchanged summary chip, plus a
  // terminal-outcome segment when the session reports a failure.
  const out = terminalOutcome(meta);
  const rs = meta && meta.resource_summary;
  if (!rs && !out) { hideMetricsChip(); return; }
  const parts = [];
  if (rs) {
    if (rs.peak_mem_bytes) parts.push(`peak ${metricsFmtBytes(rs.peak_mem_bytes)}`);
    if (rs.cpu_sec) parts.push(`${rs.cpu_sec.toFixed(1)}s CPU`);
    if (rs.peak_pids) parts.push(`${rs.peak_pids}p`);
  }
  if (out) parts.push(`${terminalVerdict(meta) ? "⚠" : "✗"} ${out.short}`);
  if (!parts.length) { hideMetricsChip(); return; }
  showMetricsChip(parts.join(" · "), out ? (terminalVerdict(meta) ? "warn" : "fail") : "");
}

function paintMetricsChip() {
  paintMetricsChipInner();
  // Self-gating: starts the 1s ticker for a live automated session in the
  // sessions view, otherwise stops any ticker left over from a previous
  // session/view.
  startUptimeTicker();
}

function metricsRow(parent, label, value, level) {
  const row = el("div", "metrics-row");
  row.append(el("span", "k", label));
  const v = el("span", "v" + (level ? " " + level : ""), value);
  row.append(v);
  parent.append(row);
}

function renderMetricsPopover({ samples, summary }) {
  const up = automatedUptimeParts(H.currentMeta);
  const out = terminalOutcome(H.currentMeta);
  if (!samples.length && !summary && !up && !out) return false;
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

  // Running time for automated (CI) sessions (issue #228): live uptime or
  // static total, paired with the deadline budget when deadline_at exists.
  if (up) metricsRow(pop, "Running time", up.text, up.level);
  // Issue #501 + #953: review-outcome sessions are warn, not a failure.
  if (out) metricsRow(pop, "Terminal", out.full, terminalVerdict(H.currentMeta) ? "warn" : "fail");

  // Resource rows only when there is actual resource data to summarize; an
  // uptime-only automated session renders just the Running time row.
  if (samples.length || summary) {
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
    if (r.ok) {
      data = await r.json();
    } else if (!terminalOutcome(H.currentMeta)) {
      return; // fail open on 404 / network error; a failed session still opens the popover below (the Terminal row needs no metrics)
    }
  } catch (e) {
    if (!terminalOutcome(H.currentMeta)) return;
  }
  // The user may have switched sessions (or left the sessions view) while
  // the fetch was in flight; a stale response must not render the popover.
  if (H.currentId !== id || currentView() !== VIEWS.SESSIONS) return;
  const samples = data && Array.isArray(data.samples) ? data.samples : [];
  const summary = H.currentMeta && H.currentMeta.resource_summary ? H.currentMeta.resource_summary : null;
  const up = automatedUptimeParts(H.currentMeta);
  const out = terminalOutcome(H.currentMeta);
  if (!samples.length && !summary && !up && !out) return;
  renderMetricsPopover({ samples, summary });
}

// Invoking boot() at the end of the final classic <script> guarantees that
// app.js, board.js, and metrics.js have all downloaded and evaluated before
// boot runs, regardless of browser network latency.
void boot();
