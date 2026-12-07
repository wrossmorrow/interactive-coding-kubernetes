// ui/static/flow.js — read-only "flow" view: causal pipeline map (issue #321).
// One repo's pipeline laid left→right — [release gates] → [unreleased merged
// PRs] → [Next release rail] → [planned waves]: horizontal = causal order,
// vertical = tracks. Shares the board family's lastBoardData, loadBoard(),
// SSE refresh and #task/ Card Detail. No boot() here (metrics.js boots last).

// ── model (pure, no DOM — testable via the global) ──

const flowMaxMergedAt = (card) => String((card && card.pr && card.pr.merged_at) || "").trim();

const flowIssueNumber = (card) => Number((card.issue && card.issue.number) || card.issue_number || 0);

// The card's Pre-release Audit session (planner-kind; name set by openPreReleaseAuditModal), or null.
function flowAuditRefFromCard(card) {
  const sessions = card && Array.isArray(card.sessions) ? card.sessions : [];
  return sessions.find((s) => s && !s.archived && s.session_kind === "planner" && String(s.session_name || "").startsWith("Pre-release audit")) || null;
}

// Wave state: "active" with a non-closed live session or an open unmerged PR; "planned" otherwise.
function flowCardWaveState(card) {
  if (liveCardSessions(card).some((s) => s && s.status !== "closed")) return "active";
  const pr = card && card.pr;
  return (pr && pr.state === "open" && !pr.merged) ? "active" : "planned";
}

// True when a non-archived planner session on one card carries both cards' issue numbers in issue_numbers.
function flowSharePlanner(a, b) {
  if (a.issue <= 0 || b.issue <= 0) return false;
  for (const s of (a.card && Array.isArray(a.card.sessions) ? a.card.sessions : [])) {
    if (!s || s.archived || s.session_kind !== "planner") continue;
    const nums = Array.isArray(s.issue_numbers) ? s.issue_numbers : [];
    if (nums.includes(a.issue) && nums.includes(b.issue)) return true;
  }
  return false;
}

// buildFlowGraph maps one repo's /api/board cards into the causal model.
// Release gate order is authoritative when the hub exposes the per-repo tag
// list (boardData.tags[repo], newest-first BoardRelease[]): flip to
// oldest→newest, tags with no tracked cards become empty gates, and card-
// attributed tags missing from the list (e.g. deleted after resolution)
// append after it by max member pr.merged_at. Without the tag list (older
// hub or github_configured: false) order falls back to card-inference:
// sort by max member pr.merged_at. Wave depth = longest path from unblocked
// cards (Kahn peel); cycle members take (last peeled depth) + 1, flagged
// cyclic.
function buildFlowGraph(boardData, repo) {
  const recentReleases = 3;
  const cards = (boardData && Array.isArray(boardData.cards) ? boardData.cards : [])
    .filter((c) => c && String(c.repo || "") === String(repo || ""));
  const latestTag = boardData && boardData.latest_tags && typeof boardData.latest_tags === "object"
    ? String(boardData.latest_tags[repo] || "") : "";

  const byTag = new Map();
  const unreleasedCards = [];
  const pending = [];
  for (const c of cards) {
    const pr = c.pr;
    if (!pr || !pr.merged) { pending.push(c); continue; }
    const tag = c.release && c.release.tag ? String(c.release.tag) : "";
    if (tag) {
      if (!byTag.has(tag)) byTag.set(tag, []);
      byTag.get(tag).push(c);
    } else unreleasedCards.push(c);
  }

  // Release epochs oldest→newest; the last recentReleases expanded (v1
  // renders only those), older ones collapsed.
  const releaseOf = (tag, members) => ({
    tag, maxMergedAt: members.map(flowMaxMergedAt).sort().pop() || "", cards: members,
  });
  let releases;
  const exposed = boardData && boardData.tags && Array.isArray(boardData.tags[repo]) ? boardData.tags[repo] : null;
  if (exposed && exposed.length) {
    // Authoritative semver gate order from the hub (newest-first): flip to
    // oldest→newest. Tags with no tracked cards render as empty rails.
    const gates = [];
    const seen = new Set();
    for (let i = exposed.length - 1; i >= 0; i--) {
      const tag = String((exposed[i] && exposed[i].tag) || "").trim();
      if (!tag || seen.has(tag)) continue;
      seen.add(tag);
      gates.push(releaseOf(tag, byTag.get(tag) || []));
    }
    // Card-attributed tags not in the exposed list (e.g. deleted after
    // resolution) append after the gates in ascending max-member merged_at.
    const orphaned = [...byTag.entries()].filter(([tag]) => !seen.has(tag)).map(([tag, members]) => releaseOf(tag, members));
    orphaned.sort((a, b) => (a.maxMergedAt === b.maxMergedAt
      ? (a.tag < b.tag ? -1 : (a.tag > b.tag ? 1 : 0)) : (a.maxMergedAt < b.maxMergedAt ? -1 : 1)));
    releases = gates.concat(orphaned);
  } else {
    releases = [...byTag.entries()].map(([tag, members]) => releaseOf(tag, members));
    releases.sort((a, b) => (a.maxMergedAt === b.maxMergedAt
      ? (a.tag < b.tag ? -1 : (a.tag > b.tag ? 1 : 0)) : (a.maxMergedAt < b.maxMergedAt ? -1 : 1)));
  }
  releases.forEach((r, i) => { r.expanded = i >= releases.length - recentReleases; });

  // Unreleased merged PRs: newest merged first.
  unreleasedCards.sort((a, b) => {
    const at = flowMaxMergedAt(a), bt = flowMaxMergedAt(b);
    return at === bt ? flowIssueNumber(b) - flowIssueNumber(a) : (at > bt ? -1 : 1);
  });

  const nextRelease = { auditRef: cards.map(flowAuditRefFromCard).find(Boolean) || null };

  // Wave nodes + deps restricted to the non-merged set (an already-merged dep
  // is external and does not deepen the chain).
  const nodes = pending.map((c) => ({ card: c, issue: flowIssueNumber(c), deps: [], state: flowCardWaveState(c), track: null }));
  const nodeByIssue = new Map();
  for (const n of nodes) if (n.issue > 0 && !nodeByIssue.has(n.issue)) nodeByIssue.set(n.issue, n);
  for (const n of nodes) n.deps = boardBlockedByNumbers(n.card).map((d) => nodeByIssue.get(d)).filter((d) => d && d !== n);

  const waveOrder = (a, b) => ((a.state === "active" ? 0 : 1) - (b.state === "active" ? 0 : 1)) || (a.issue - b.issue);
  const inDegree = new Map(nodes.map((n) => [n, n.deps.length]));
  const dependents = new Map(nodes.map((n) => [n, []]));
  for (const n of nodes) for (const d of n.deps) dependents.get(d).push(n);
  let ready = nodes.filter((n) => inDegree.get(n) === 0).sort(waveOrder);
  let maxPeeled = -1;
  while (ready.length) {
    const next = [];
    for (const n of ready) {
      n.depth = n.deps.reduce((m, d) => Math.max(m, d.depth + 1), 0);
      if (n.depth > maxPeeled) maxPeeled = n.depth;
      for (const m of dependents.get(n)) {
        const left = inDegree.get(m) - 1;
        inDegree.set(m, left);
        if (!left) next.push(m);
      }
    }
    ready = next.sort(waveOrder);
  }
  for (const n of nodes) if (n.depth == null) { n.depth = maxPeeled + 1; n.cyclic = true; }

  // Tracks (rows), stable order: a card takes its first-placed upstream dep's
  // track when free in its column, else a track adjacent to an already-placed
  // planner-sharing card, else the smallest free track.
  const usedRows = new Map();
  for (const n of nodes.slice().sort((a, b) => a.depth - b.depth || waveOrder(a, b))) {
    if (!usedRows.has(n.depth)) usedRows.set(n.depth, new Set());
    const rows = usedRows.get(n.depth);
    let row = -1;
    // Cyclic deps have no track yet (undefined), so only copy a real dep track.
    const depTrack = n.deps[0] && n.deps[0].track;
    if (depTrack != null && !rows.has(depTrack)) row = depTrack;
    const mate = row < 0 ? nodes.find((m) => m !== n && m.depth === n.depth && m.track != null && flowSharePlanner(n, m)) : null;
    if (mate && !rows.has(mate.track + 1)) row = mate.track + 1;
    else if (mate && mate.track - 1 >= 0 && !rows.has(mate.track - 1)) row = mate.track - 1;
    if (row < 0) { while (rows.has(row + 1)) row++; row++; }
    n.track = row;
    rows.add(row);
  }

  const waves = [...new Set(nodes.map((n) => n.depth))].sort((a, b) => a - b).map((depth) => {
    const members = nodes.filter((n) => n.depth === depth).sort(waveOrder);
    return { depth, cyclic: members.some((m) => m.cyclic), nodes: members };
  });
  return { repo: String(repo || ""), latestTag, releases, unreleased: { count: unreleasedCards.length, cards: unreleasedCards }, nextRelease, waves };
}

// ── grid geometry + connectors (issue #322) ──
// Constants mirror .flow-col / .flow-row / .flow-rail / .flow-canvas in
// app.css. All edge endpoints derive from these fixed constants — never from
// getBoundingClientRect (the node:test fake DOM reports zero rects, and the
// layout is deterministic).
const FLOW_GAP = 10; // .flow-canvas gap
const FLOW_COL_W = 260; // .flow-col flex basis
const FLOW_RAIL_W = 170; // .flow-rail fixed width (matches CSS)
const FLOW_HEAD_H = 18; // column/rail header strip above row 0
const FLOW_ROW_H = 26; // .flow-row min-height
const FLOW_ROW_GAP = 4; // .flow-row gap

// flowRowY: vertical center of grid row `row`, in SVG coordinate space.
const flowRowY = (row) => FLOW_HEAD_H + row * (FLOW_ROW_H + FLOW_ROW_GAP) + FLOW_ROW_H / 2;

// flowLayout maps buildFlowGraph's output onto the canvas grid: one column
// entry per rendered rail/column (release rails → unreleased → next-release
// rail → wave columns) plus an issue-number → {col, row, card, key} placement
// map. Pure — no DOM. Wave pills sit at row = track; rail/unreleased pills at
// their stack index.
function flowLayout(graph) {
  const cols = [];
  const byIssue = new Map();
  const addCol = (kind, width) => { cols.push({ kind, width, entries: [] }); return cols.length - 1; };
  const place = (colIdx, card, row) => {
    cols[colIdx].entries.push({ card, row });
    const issue = flowIssueNumber(card);
    if (issue > 0 && !byIssue.has(issue)) byIssue.set(issue, { col: colIdx, row, card, key: cardKey(card) });
  };
  for (const rel of graph.releases) if (rel.expanded) {
    const ci = addCol("release", FLOW_RAIL_W);
    rel.cards.forEach((c, row) => place(ci, c, row));
  }
  if (graph.unreleased.count > 0) {
    const ci = addCol("unreleased", FLOW_COL_W);
    graph.unreleased.cards.forEach((c, row) => place(ci, c, row));
  }
  addCol("next", FLOW_RAIL_W); // the Next release rail is always rendered
  for (const w of graph.waves) {
    const ci = addCol("wave", FLOW_COL_W);
    for (const n of w.nodes) place(ci, n.card, n.track || 0);
  }
  const colLeft = [];
  let x = 0;
  for (const c of cols) { colLeft.push(x); x += c.width + FLOW_GAP; }
  const maxRow = cols.reduce((m, c) => c.entries.reduce((mm, e) => Math.max(mm, e.row), m), 0);
  return { cols, colLeft, byIssue, width: Math.max(x - FLOW_GAP, 0), height: FLOW_HEAD_H + (maxRow + 1) * (FLOW_ROW_H + FLOW_ROW_GAP) };
}

// flowEdges: the connector list in canvas grid space — one dep edge per
// blocked_by dep whose upstream card also has a placement in this graph
// (released, unreleased, or wave), plus one epic bracket per non-archived
// planner session whose issue cards cluster in a single wave column. Finite
// and cycle-safe by construction: one edge per declared dep.
function flowEdges(graph) {
  const layout = flowLayout(graph);
  const edges = [];
  for (const [issue, p] of layout.byIssue) {
    for (const dep of boardBlockedByNumbers(p.card)) {
      const up = layout.byIssue.get(dep);
      if (!up || up === p) continue;
      edges.push({ id: `dep:${dep}>${issue}`, from: { col: up.col, row: up.row }, to: { col: p.col, row: p.row }, kind: "dep", fromKey: up.key, toKey: p.key });
    }
  }
  const seen = new Set();
  for (const p of layout.byIssue.values()) {
    for (const s of Array.isArray(p.card.sessions) ? p.card.sessions : []) {
      if (!s || s.archived || s.session_kind !== "planner") continue;
      const nums = [...new Set((Array.isArray(s.issue_numbers) ? s.issue_numbers : []).filter((n) => typeof n === "number" && n > 0))].sort((a, b) => a - b);
      if (nums.length < 2) continue;
      const dedup = nums.join("+");
      if (seen.has(dedup)) continue;
      seen.add(dedup);
      const placed = nums.map((n) => layout.byIssue.get(n));
      if (placed.some((q) => !q || layout.cols[q.col].kind !== "wave")) continue; // needs every card in one wave column
      if (placed.some((q) => q.col !== placed[0].col)) continue;
      const rows = placed.map((q) => q.row);
      edges.push({ id: `epic:${placed[0].col}:${dedup}`, from: { col: placed[0].col, row: Math.min(...rows) }, to: { col: placed[0].col, row: Math.max(...rows) }, kind: "epic" });
    }
  }
  return edges;
}

// flowLineage(graph, key): the hovered card's full causal context, computed
// with explicit visited-set walks (terminates on cycles). upstream = strict
// ancestors; downstream = everything reachable in the undirected component
// that is not an acyclic ancestor — descendants plus siblings sharing an
// ancestor count downstream, and a card in a 2-cycle reports its partner in
// both lists. Released/unreleased cards participate as terminal upstream
// nodes because their placements exist in the graph.
function flowLineage(graph, key) {
  const edges = flowEdges(graph);
  const fwd = new Map(), rev = new Map(), both = new Map();
  const push = (m, k, v) => { if (!m.has(k)) m.set(k, []); m.get(k).push({ key: v, edgeId: null }); };
  for (const e of edges) {
    if (!e.fromKey || !e.toKey) continue;
    push(fwd, e.fromKey, e.toKey); push(rev, e.toKey, e.fromKey);
    push(both, e.fromKey, e.toKey); push(both, e.toKey, e.fromKey);
  }
  const edgeIdBetween = (a, b) => {
    const e = edges.find((x) => (x.fromKey === a && x.toKey === b) || (x.fromKey === b && x.toKey === a));
    return e ? e.id : null;
  };
  const edgeIds = new Set();
  const walk = (start, adj) => {
    const seen = new Set([start]);
    const order = [];
    let frontier = [start];
    while (frontier.length) {
      const next = [];
      for (const k of frontier) for (const step of adj.get(k) || []) {
        const id = edgeIdBetween(k, step.key);
        if (id != null) edgeIds.add(id);
        if (!seen.has(step.key)) { seen.add(step.key); order.push(step.key); next.push(step.key); }
      }
      frontier = next;
    }
    return order;
  };
  const up = walk(key, rev);
  const down = walk(key, fwd);
  const comp = walk(key, both);
  const acyclicUp = up.filter((k) => !down.includes(k));
  const downstream = comp.filter((k) => k !== key && !acyclicUp.includes(k));
  return { upstream: up, downstream, edgeIds: [...edgeIds] };
}

// Flow view state (store wrapper): { repo: "all" | "owner/repo" }.
const flowState = { repo: (() => {
  const raw = store.get("flowState", null) || {};
  return raw && typeof raw.repo === "string" ? raw.repo : "all";
})() };

// The effective repo: the selected one, or when "all", the most recently
// active (max boardUpdatedAt, repo name asc tie-break).
function flowResolveRepo(allCards, selected) {
  if (selected && selected !== "all") return selected;
  const byRepo = new Map();
  for (const c of allCards) {
    const r = c && c.repo;
    if (!r) continue;
    const t = String(boardUpdatedAt(c) || "");
    if (!byRepo.has(r) || t > byRepo.get(r)) byRepo.set(r, t);
  }
  let best = null;
  for (const [r, t] of byRepo) if (best == null || t > best.t || (t === best.t && r < best.r)) best = { r, t };
  return best ? best.r : "";
}

// Status dot: merged → pass, failing checks → fail, needs-human → warn, active → active, planned → dim.
function flowDotClass(card, state) {
  if (state === "released" || state === "unreleased") return "pass";
  const checks = Array.isArray(card && card.checks) ? card.checks : [];
  if (checks.some((c) => classifyCheckOutcome(c) === "fail")) return "fail";
  if (cardNeedsHuman(card)) return "warn";
  return state === "active" ? "active" : "dim";
}

// One capsule: #issue · PR #N · short title · status dot — no session lists, metrics, or action buttons. Click opens Card Detail.
function flowPill(card, state) {
  const pill = el("div", "flow-pill");
  pill.setAttribute("data-card-key", cardKey(card));
  pill.onclick = () => openCardDetail(card);
  const issue = card && card.issue;
  const issueN = (issue && issue.number) || card.issue_number || 0;
  const prN = boardPRNumber(card);
  const title = oneLine((issue && issue.title) || (card && card.pr && card.pr.title) || "", 40);
  const label = [issueN ? `#${issueN}` : "", prN ? `PR #${prN}` : "", title].filter(Boolean).join(" · ");
  pill.append(el("span", "flow-pill-label", label), el("span", "flow-dot " + flowDotClass(card, state), ""));
  return pill;
}

function flowReleaseRail(rel) {
  const rail = el("div", "flow-rail");
  rail.setAttribute("data-flow-gate", "release");
  rail.append(el("div", "flow-rail-tag", rel.tag));
  for (const c of rel.cards) rail.append(flowPill(c, "released"));
  return rail;
}

function flowWaveColumn(wave) {
  const col = el("div", "flow-col");
  col.setAttribute("data-flow-region", "wave");
  col.append(el("div", "flow-col-head", `Wave ${wave.depth}${wave.cyclic ? " ⚠" : ""}`));
  const maxTrack = wave.nodes.reduce((m, n) => Math.max(m, n.track || 0), 0);
  for (let t = 0; t <= maxTrack; t++) {
    const row = el("div", "flow-row");
    for (const n of wave.nodes) if ((n.track || 0) === t) row.append(flowPill(n.card, n.state));
    col.append(row);
  }
  return col;
}

// flowEdgePathD: SVG path data for one connector. Dep edges are smooth cubic
// béziers from the source column's right edge to the target column's left
// edge; epic brackets are simple polylines on the wave column's outer edge.
function flowEdgePathD(e, layout) {
  const x1 = layout.colLeft[e.from.col] + layout.cols[e.from.col].width;
  const y1 = flowRowY(e.from.row);
  if (e.kind === "epic") {
    const x = x1 + 2;
    const y2 = flowRowY(e.to.row);
    return `M ${x} ${y1} L ${x + 7} ${y1} L ${x + 7} ${y2} L ${x} ${y2}`;
  }
  const x2 = layout.colLeft[e.to.col];
  const y2 = flowRowY(e.to.row);
  const dx = Math.max(30, (x2 - x1) / 2);
  return `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;
}

// flowEdgesSvg: inline <svg class="flow-edges"> overlay sized to the grid —
// one <path data-edge-id> per flowEdges entry, pointer-events: none via CSS.
function flowEdgesSvg(graph) {
  const layout = flowLayout(graph);
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("class", "flow-edges");
  svg.setAttribute("width", layout.width);
  svg.setAttribute("height", layout.height);
  svg.setAttribute("viewBox", `0 0 ${Math.max(layout.width, 1)} ${Math.max(layout.height, 1)}`);
  for (const e of flowEdges(graph)) {
    const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
    path.setAttribute("data-edge-id", e.id);
    path.setAttribute("class", e.kind === "epic" ? "flow-epic" : "flow-dep");
    path.setAttribute("d", flowEdgePathD(e, layout));
    svg.append(path);
  }
  return svg;
}

// flowTreeWalk: depth-first walk over element children (skips text nodes in
// the node:test fake DOM).
function flowTreeWalk(node, fn) {
  fn(node);
  for (const c of Array.from(node.children || [])) if (c && c.tagName) flowTreeWalk(c, fn);
}

// flowWireHover: hover lineage as class toggles only — no state, no re-render.
// Pill mouseenter highlights its flowLineage pills + edge paths and adds
// flow-hover to #flow-view (CSS dims everything else); rail gates highlight
// the region they gate (release rail → unreleased column + Next release rail;
// Next release rail → wave columns). mouseleave clears everything, so cycles
// (visited-set walks) can never strand highlight classes.
function flowWireHover(box, graph, canvas) {
  const pills = new Map();
  const regions = new Map();
  flowTreeWalk(canvas, (n) => {
    if (!n.classList || !n.getAttribute) return;
    if (n.classList.contains("flow-pill")) {
      const key = n.getAttribute("data-card-key");
      if (key != null) pills.set(key, n);
    }
    const region = n.getAttribute("data-flow-region");
    if (region != null) {
      const list = [];
      flowTreeWalk(n, (m) => { if (m.classList && m.classList.contains("flow-pill")) list.push(m); });
      // Append, don't overwrite: several columns share a region name (every
      // wave column is "wave"), and a Map.set would keep only the last one.
      regions.set(region, (regions.get(region) || []).concat(list));
    }
  });
  const highlight = (keys, edgeIds) => {
    box.classList.add("flow-hover");
    for (const k of keys) { const p = pills.get(k); if (p) p.classList.add("flow-hl"); }
    if (edgeIds && edgeIds.length) flowTreeWalk(canvas, (n) => {
      const id = n.getAttribute && n.getAttribute("data-edge-id");
      if (id != null && edgeIds.includes(id)) n.classList.add("flow-hl");
    });
  };
  const clear = () => {
    box.classList.remove("flow-hover");
    flowTreeWalk(box, (n) => { if (n.classList && n.classList.contains("flow-hl")) n.classList.remove("flow-hl"); });
  };
  flowTreeWalk(canvas, (n) => {
    if (!n.classList || !n.getAttribute) return;
    if (n.classList.contains("flow-pill")) {
      n.addEventListener("mouseenter", () => {
        const key = n.getAttribute("data-card-key");
        const lin = flowLineage(graph, key);
        highlight([key, ...lin.upstream, ...lin.downstream], lin.edgeIds);
      });
      n.addEventListener("mouseleave", clear);
    } else if (n.classList.contains("flow-rail")) {
      const targets = n.getAttribute("data-flow-gate") === "next" ? ["wave"] : ["unreleased", "next"];
      n.addEventListener("mouseenter", () => {
        const keys = [];
        for (const [region, list] of regions) if (targets.includes(region)) {
          for (const p of list) keys.push(p.getAttribute("data-card-key"));
        }
        highlight(keys, []);
      });
      n.addEventListener("mouseleave", clear);
    }
  });
}

// renderFlow: single render entry for the flow view (called by the family
// loadBoard()). Mirrors renderBoard's Card Detail path; otherwise renders
// toolbar + causal canvas into #flow-view.
function renderFlow(data) {
  lastBoardData = data || null;
  const box = $("#flow-view");
  // Clear hover state on every rebuild: a loadBoard refresh (SSE/poll/auth)
  // can land mid-hover, destroying the hovered pill before mouseleave fires.
  // Leaving flow-hover on #flow-view would dim the whole view with no
  // recovery path (CSS: #flow-view.flow-hover dims non-.flow-hl pills).
  box.classList.remove("flow-hover");
  if (boardDetailOpen) {
    const card = findBoardCardByHash(boardDetailKey);
    if (!card) {
      // The open card no longer exists in the payload: fall back to canvas.
      boardDetailOpen = false; boardDetailKey = null;
      if ((location.hash || "").startsWith("#task/")) location.hash = "";
    } else {
      const scrollTop = box.scrollTop; renderCardDetail(card); box.scrollTop = scrollTop; return;
    }
  }
  box.textContent = "";
  const allCards = data && Array.isArray(data.cards) ? data.cards : [];

  // Toolbar: one repo select (board filter classes). "all" resolves to the
  // most recently active repo; changing it re-renders without a refetch.
  const head = el("div", "board-head");
  head.append(el("span", "board-title", "flow"));
  const filters = el("div", "board-filters");
  const repoWrap = el("label", "board-filter-item");
  repoWrap.append(el("span", "board-filter-label", "Repo"));
  const repoSel = el("select", "board-filter-repo");
  const repos = distinctBoardRepos(allCards);
  for (const [value, label] of [["all", "All repos"], ...repos.map((r) => [r, r])]) {
    const o = el("option", null, label); o.value = value; repoSel.append(o);
  }
  const repo = flowResolveRepo(allCards, flowState.repo);
  repoSel.value = repos.includes(repo) ? repo : (repos.length ? repos[0] : "all");
  repoSel.onchange = () => {
    flowState.repo = repoSel.value;
    store.set("flowState", { repo: flowState.repo });
    renderFlow(lastBoardData);
  };
  repoWrap.append(repoSel);
  filters.append(repoWrap);
  head.append(filters);
  box.append(head);

  if (!allCards.length) {
    box.append(el("div", "board-empty", "No board cards yet."));
    return;
  }
  const graph = buildFlowGraph(data, repo);
  if (!graph.releases.length && !graph.unreleased.count && !graph.waves.length) {
    box.append(el("div", "board-empty", `No flow cards for ${repo || "(repo unknown)"}.`));
    return;
  }

  const canvas = el("div", "flow-canvas");
  for (const rel of graph.releases) if (rel.expanded) canvas.append(flowReleaseRail(rel));
  if (graph.unreleased.count > 0) {
    const col = el("div", "flow-col");
    col.setAttribute("data-flow-region", "unreleased");
    col.append(el("div", "flow-col-head", graph.latestTag ? `Unreleased (since ${graph.latestTag})` : "Unreleased"));
    for (const c of graph.unreleased.cards) col.append(flowPill(c, "unreleased"));
    canvas.append(col);
  }
  const nextRail = el("div", "flow-rail");
  nextRail.setAttribute("data-flow-gate", "next");
  nextRail.setAttribute("data-flow-region", "next");
  nextRail.append(el("div", "flow-rail-tag", "Next release"), el("div", "flow-col-head", `${graph.unreleased.count} unreleased`));
  if (graph.nextRelease.auditRef) nextRail.append(el("div", "flow-badge", oneLine(graph.nextRelease.auditRef.session_name, 40)));
  canvas.append(nextRail);
  for (const w of graph.waves) canvas.append(flowWaveColumn(w));
  canvas.append(flowEdgesSvg(graph));
  box.append(canvas);
  flowWireHover(box, graph, canvas);
}

// Like renderBoardError: a transient /api/board failure must never clobber
// an open Card Detail.
function renderFlowError(e) {
  if (boardDetailOpen) return;
  const box = $("#flow-view");
  box.classList.remove("flow-hover");
  box.textContent = "";
  box.append(el("div", "board-error", `Board unavailable — ${e && e.message ? e.message : "fetch failed"}.`));
}