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
  rail.append(el("div", "flow-rail-tag", rel.tag));
  for (const c of rel.cards) rail.append(flowPill(c, "released"));
  return rail;
}

function flowWaveColumn(wave) {
  const col = el("div", "flow-col");
  col.append(el("div", "flow-col-head", `Wave ${wave.depth}${wave.cyclic ? " ⚠" : ""}`));
  const maxTrack = wave.nodes.reduce((m, n) => Math.max(m, n.track || 0), 0);
  for (let t = 0; t <= maxTrack; t++) {
    const row = el("div", "flow-row");
    for (const n of wave.nodes) if ((n.track || 0) === t) row.append(flowPill(n.card, n.state));
    col.append(row);
  }
  return col;
}

// renderFlow: single render entry for the flow view (called by the family
// loadBoard()). Mirrors renderBoard's Card Detail path; otherwise renders
// toolbar + causal canvas into #flow-view.
function renderFlow(data) {
  lastBoardData = data || null;
  const box = $("#flow-view");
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
    col.append(el("div", "flow-col-head", graph.latestTag ? `Unreleased (since ${graph.latestTag})` : "Unreleased"));
    for (const c of graph.unreleased.cards) col.append(flowPill(c, "unreleased"));
    canvas.append(col);
  }
  const nextRail = el("div", "flow-rail");
  nextRail.append(el("div", "flow-rail-tag", "Next release"), el("div", "flow-col-head", `${graph.unreleased.count} unreleased`));
  if (graph.nextRelease.auditRef) nextRail.append(el("div", "flow-badge", oneLine(graph.nextRelease.auditRef.session_name, 40)));
  canvas.append(nextRail);
  for (const w of graph.waves) canvas.append(flowWaveColumn(w));
  box.append(canvas);
}

// Like renderBoardError: a transient /api/board failure must never clobber
// an open Card Detail.
function renderFlowError(e) {
  if (boardDetailOpen) return;
  const box = $("#flow-view");
  box.textContent = "";
  box.append(el("div", "board-error", `Board unavailable — ${e && e.message ? e.message : "fetch failed"}.`));
}