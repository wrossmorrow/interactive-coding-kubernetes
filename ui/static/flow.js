// ui/static/flow.js — read-only "flow" view v2 (issue #329): the causal
// pipeline as a real layered DAG. buildFlowDAG is a pure function (no DOM)
// that maps one repo's /api/board payload — including archived cards and the
// hub-exposed tag list — onto { nodes, edges, width, height, epochs } with
// finite, non-overlapping coordinates. The render side draws one SVG cubic
// bézier connector per edge plus absolutely positioned 2-line HTML node
// cards. Horizontal = causal order (release epochs oldest→newest, then an
// Unreleased region for in-flight work); vertical = barycenter-ordered lanes.
// No blank/ghost nodes: every node wraps a real entity (issue, PR, planner
// session, audit session, release tag, release-draft session) with a readable
// label. Shares the board family's lastBoardData, loadBoard() and #task/
// Card Detail. Lineage hover (issue #330): mouseenter lights a node's full
// upstream + downstream closure (computeLineage) and dims the rest via
// .is-lineage/.is-dimmed classes (pure CSS transition, no re-render); the
// canvas auto-scrolls to the latest release on first render and after a
// release-window change. renderFlow() is the in-place update path (issue
// #337, mirroring renderBoard/mountBoardChrome from #271): the toolbar and
// .flow-canvas mount once, repaints sync chrome values and only rebuild the
// stage when the DAG signature changes, so the canvas scroll, toolbar
// focus/hover, and lineage hover survive SSE-driven refreshes. No boot() here
// (metrics.js boots last).

// ── model constants (pure layout; the renderer mirrors them via node x/y/w/h) ──

const FLOW_TOP = 26; // epoch header strip above rank 0
const FLOW_PAD = 8; // canvas padding around the placed nodes
const FLOW_RANK_GAP = 64; // horizontal gutter between rank columns (arrows live here)
const FLOW_LANE_GAP = 10; // vertical gap between nodes in one rank
const FLOW_DEFAULT_WINDOW = 5; // releaseWindow default: the newest 5 tags

const FLOW_DIMS = {
  issue: { w: 220, h: 44 },
  pr: { w: 220, h: 44 },
  planner: { w: 190, h: 34 },
  audit: { w: 210, h: 34 },
  release: { w: 150, h: 44 },
  release_draft: { w: 160, h: 34 },
};

const flowCardIssue = (card) => {
  const i = card && card.issue;
  if (i && Number(i.number) > 0) return i;
  const n = Number(card && card.issue_number) || 0;
  return n > 0 ? { number: n, title: "", state: "", closed_at: "", updated_at: "", html_url: "" } : null;
};

const flowCardPR = (card) => {
  const p = card && card.pr;
  if (p && Number(p.number) > 0) return p;
  const n = Number(card && card.pr_number) || 0;
  return n > 0 ? { number: n, title: "", state: "open", merged: false, merged_at: "", html_url: "" } : null;
};

// Tiny secondary badge for issue/PR nodes: session activity is a dot, never a
// separate untitled node. Automated sessions dominate; else "interactive".
function flowRunsBadge(card) {
  const list = (card && Array.isArray(card.sessions) ? card.sessions : []).filter(
    (s) => s && !s.archived && s.session_kind !== "planner");
  if (!list.length) return "";
  const automated = list.filter((s) => s.session_kind && s.session_kind !== "interactive" && s.session_kind !== "analyst").length;
  if (automated) return `${automated} run${automated > 1 ? "s" : ""}`;
  return "interactive";
}

// The Pre-release Audit session's source tag, parsed from its title
// "Pre-release audit (vX.Y.Z..HEAD)" — "" when the title carries no range.
function flowAuditPrevTag(session) {
  const m = /\(([^()]+?)\.\.HEAD\)/.exec(String((session && session.session_name) || ""));
  return m ? m[1].trim() : "";
}

// buildFlowDAG(boardData, repo, opts) — pure layered-DAG model for one repo.
// opts.releaseWindow is a count limit over the newest-first tag list (5, 10,
// Infinity); it defaults to the newest 5 releases. Nodes: planner / issue /
// pr / audit / release / release_draft, each { id, kind, rank, lane, x, y, w,
// h, label, title, status, timestamp, cardKey, sessionId, url, badge }.
// Edges: { id, from, to, kind, x1, y1, x2, y2 } with kinds planner_to_issue,
// issue_to_pr, depends_on, pr_to_audit, pr_to_release, audit_to_release,
// release_to_notes, release_spine. Every node wraps a real entity: closed
// standalone planner sessions with zero linked issues, and closed issues
// without a PR, are dropped so the canvas never renders ghost pills.
function buildFlowDAG(boardData, repo, opts) {
  const repoName = String(repo || "");
  const cards = (boardData && Array.isArray(boardData.cards) ? boardData.cards : [])
    .filter((c) => c && String(c.repo || "") === repoName);

  // ── release tags, newest-first: the hub-exposed list is authoritative;
  // without it (older hub) fall back to card-inferred order by max member
  // pr.merged_at (desc), tag asc tie-break. ──
  let tagOrder = [];
  const seenTag = new Set();
  const exposed = boardData && boardData.tags && Array.isArray(boardData.tags[repoName]) ? boardData.tags[repoName] : [];
  for (const t of exposed) {
    const tag = String((t && t.tag) || "").trim();
    if (!tag || seenTag.has(tag)) continue;
    seenTag.add(tag);
    tagOrder.push({ tag, publishedAt: String((t && t.published_at) || "").trim(), url: String((t && t.html_url) || "").trim() });
  }
  if (!tagOrder.length) {
    const byTag = new Map();
    for (const c of cards) {
      const tag = String((c.release && c.release.tag) || "").trim();
      if (!tag) continue;
      if (!byTag.has(tag)) byTag.set(tag, { tag, publishedAt: "", url: "", max: "" });
      const t = String((c.pr && c.pr.merged_at) || "").trim();
      if (t > byTag.get(tag).max) byTag.get(tag).max = t;
    }
    tagOrder = [...byTag.values()]
      .sort((a, b) => (a.max === b.max ? (a.tag < b.tag ? -1 : (a.tag > b.tag ? 1 : 0)) : (a.max < b.max ? 1 : -1)))
      .map((e) => ({ tag: e.tag, publishedAt: e.publishedAt, url: e.url }));
  }
  let win = opts && opts.releaseWindow !== undefined ? opts.releaseWindow : FLOW_DEFAULT_WINDOW;
  if (typeof win !== "number" || !(win > 0)) win = FLOW_DEFAULT_WINDOW;
  const shown = tagOrder.slice(0, win); // newest-first, windowed
  const epochList = [...shown].reverse(); // oldest→newest layout order
  const epochIdxByTag = new Map(epochList.map((e, i) => [e.tag, i]));
  const tagIdxNewestFirst = new Map(tagOrder.map((t, i) => [t.tag, i]));

  // ── nodes + edges ──
  const nodes = [];
  const nodeById = new Map();
  const addNode = (n) => {
    const dims = FLOW_DIMS[n.kind] || { w: 180, h: 34 };
    n.w = dims.w; n.h = dims.h;
    nodes.push(n); nodeById.set(n.id, n);
    return n;
  };
  const edges = [];
  const edgeSeen = new Set();
  const addEdge = (from, to, kind) => {
    if (!nodeById.has(from) || !nodeById.has(to) || from === to) return;
    const id = `${kind}:${from}->${to}`;
    if (edgeSeen.has(id)) return;
    edgeSeen.add(id);
    edges.push({ id, from, to, kind });
  };

  const issueNodes = new Map(); // "issue:N" → node
  const prNodes = new Map(); // "pr:N" → node

  // ── pass 1: issue + PR nodes from cards, epoch/unreleased placement ──
  for (const c of cards) {
    const issue = flowCardIssue(c);
    const pr = flowCardPR(c);
    const tag = String((c.release && c.release.tag) || "").trim();
    const merged = !!(pr && pr.merged);
    const prOpen = !!(pr && !merged && String(pr.state || "open") !== "closed");
    const issueOpen = !!(issue && !merged && String(issue.state || "open") !== "closed");
    const epoch = (merged && tag && epochIdxByTag.has(tag)) ? epochIdxByTag.get(tag) : -1;
    const outsideWindow = !!(merged && tag && !epochIdxByTag.has(tag));
    // Outside the selected window: history the user collapsed away — skip.
    if (outsideWindow) continue;
    if (!issue && !pr) continue;
    const where = epoch >= 0 ? { epoch, stage: "" } : { epoch: -1, stage: "" };
    let issueNode = null;
    if (issue && (merged || issueOpen)) {
      const id = `issue:${issue.number}`;
      issueNode = issueNodes.get(id) || null;
      if (!issueNode) {
        issueNode = addNode({
          id, kind: "issue", epoch: where.epoch, stage: "issues", depth: 0,
          label: `#${issue.number}`,
          title: String(issue.title || "").trim() || `Issue #${issue.number}`,
          status: merged ? "merged" : "open",
          timestamp: String(issue.updated_at || issue.closed_at || "").trim(),
          cardKey: cardKey(c), sessionId: null, url: String(issue.html_url || "").trim(),
          badge: flowRunsBadge(c), _num: Number(issue.number) || 0,
        });
        issueNodes.set(id, issueNode);
      }
    }
    if (pr && (merged || prOpen)) {
      const id = `pr:${pr.number}`;
      if (!prNodes.has(id)) {
        addNode({
          id, kind: "pr", epoch: where.epoch, stage: "prs", depth: 0,
          label: `PR #${pr.number}`,
          title: String(pr.title || "").trim() || `Pull request #${pr.number}`,
          status: merged ? "merged" : "open",
          timestamp: String(pr.merged_at || "").trim(),
          cardKey: cardKey(c), sessionId: null, url: String(pr.html_url || "").trim(),
          badge: flowRunsBadge(c), _num: Number(pr.number) || 0,
        });
        prNodes.set(id, true);
      }
    }
    if (issueNode && pr && (merged || prOpen)) addEdge(issueNode.id, `pr:${pr.number}`, "issue_to_pr");
  }

  // ── depends_on edges + topological depths for the Unreleased open wave
  // (Kahn peel; cycle members take lastPeeled + 1 — finite, never hangs). ──
  const depsByIssue = new Map(); // downstream issue id → [upstream issue ids]
  for (const c of cards) {
    const issue = flowCardIssue(c);
    if (!issue) continue;
    const down = issueNodes.get(`issue:${issue.number}`);
    if (!down || down.epoch !== -1) continue;
    const ups = [];
    for (const d of boardBlockedByNumbers(c)) {
      const up = issueNodes.get(`issue:${d}`);
      if (up && up.epoch === -1 && up.id !== down.id) {
        ups.push(up.id);
        addEdge(up.id, down.id, "depends_on");
      }
    }
    depsByIssue.set(down.id, ups);
  }
  {
    const ids = [...depsByIssue.keys()];
    const inDeg = new Map(ids.map((id) => [id, depsByIssue.get(id).length]));
    const dependents = new Map(ids.map((id) => [id, []]));
    for (const [id, ups] of depsByIssue) for (const u of ups) dependents.get(u).push(id);
    let ready = ids.filter((id) => inDeg.get(id) === 0).sort((a, b) => (Number(a.slice(6)) || 0) - (Number(b.slice(6)) || 0));
    let maxPeeled = -1;
    for (const id of ready) nodeById.get(id).depth = 0;
    while (ready.length) {
      const next = [];
      for (const id of ready) {
        const n = nodeById.get(id);
        let d = 0;
        for (const u of depsByIssue.get(id)) d = Math.max(d, nodeById.get(u).depth + 1);
        n.depth = d;
        if (d > maxPeeled) maxPeeled = d;
        for (const m of dependents.get(id)) {
          const left = inDeg.get(m) - 1;
          inDeg.set(m, left);
          if (!left) next.push(m);
        }
      }
      ready = next.sort((a, b) => (Number(a.slice(6)) || 0) - (Number(b.slice(6)) || 0));
    }
    for (const id of ids) if (nodeById.get(id).depth === 0 && inDeg.get(id) > 0) nodeById.get(id).depth = maxPeeled + 1;
  }

  // ── pass 2: planner sessions (spawned issues or active drafts), audit
  // sessions, release nodes, release-draft sessions. ──
  const auditSessions = [];
  const plannerSessions = [];
  const draftSessions = [];
  for (const c of cards) {
    for (const s of Array.isArray(c.sessions) ? c.sessions : []) {
      if (!s || s.session_kind !== "planner") continue;
      if (String(s.session_name || "").startsWith("Pre-release audit")) auditSessions.push({ s, c });
      else plannerSessions.push({ s, c });
    }
    for (const s of Array.isArray(c.sessions) ? c.sessions : []) {
      if (s && s.session_kind === "release-draft") draftSessions.push({ s, c });
    }
  }

  for (const { s, c } of plannerSessions) {
    const sid = String(s.session_id || "").trim();
    if (!sid || nodeById.has(`planner:${sid}`)) continue;
    const nums = new Set();
    for (const n of Array.isArray(s.issue_numbers) ? s.issue_numbers : []) if (Number(n) > 0) nums.add(Number(n));
    if (Number(s.issue_number) > 0) nums.add(Number(s.issue_number));
    const kept = [...nums].filter((n) => issueNodes.has(`issue:${n}`)).sort((a, b) => a - b);
    if (!kept.length) {
      // No linked issue in the graph: only a live (active/paused) session
      // with an unsubmitted draft earns an Unreleased node. Closed standalone
      // planner sessions are dropped — the ghost-pill fix.
      const st = String(s.status || "");
      if (st !== "active" && st !== "paused" && st !== "needs-attention") continue;
      addNode({
        id: `planner:${sid}`, kind: "planner", epoch: -1, stage: "drafts", depth: 0,
        label: "planner",
        title: String(s.session_name || "").trim() || "Planner session (unsubmitted draft)",
        status: st, timestamp: String(s.updated_at || s.started_at || "").trim(),
        cardKey: cardKey(c), sessionId: sid, url: "", badge: "", _num: 0,
      });
      continue;
    }
    // Place the planner at the earliest epoch its issues live in; Unreleased
    // issues (epoch -1) are ignored by the min so a merged + open mix does not
    // drag the planner into the far-right Unreleased region. Issues that are
    // all Unreleased put the planner on the open wave's far left.
    let epoch = Infinity;
    for (const n of kept) {
      const e = issueNodes.get(`issue:${n}`).epoch;
      if (e >= 0) epoch = Math.min(epoch, e);
    }
    if (epoch === Infinity) epoch = -1;
    const node = addNode({
      id: `planner:${sid}`, kind: "planner",
      epoch, stage: epoch === -1 ? "drafts" : "planner", depth: 0,
      label: "planner",
      title: String(s.session_name || "").trim() || "Planner session",
      status: String(s.status || ""), timestamp: String(s.updated_at || s.started_at || "").trim(),
      cardKey: cardKey(c), sessionId: sid, url: "", badge: "", _num: 0,
    });
    for (const n of kept) addEdge(node.id, `issue:${n}`, "planner_to_issue");
  }

  // Audits: match "Pre-release audit (prevTag..HEAD)" to the release whose
  // immediately preceding tag is prevTag; an audit whose target release
  // collapsed out of the window is dropped with it. Without a usable title
  // range, fall back to the audit timestamp falling between the tag
  // immediately preceding a shown release and that release (only when the
  // hub published dates for both); otherwise the audit is Unreleased.
  const addAuditNode = (s, c, epoch) => {
    const sid = String(s.session_id || "").trim();
    const name = String(s.session_name || "").trim();
    addNode({
      id: `audit:${sid}`, kind: "audit", epoch, stage: "audit", depth: 0,
      label: "audit",
      title: name || "Pre-release audit session",
      status: String(s.status || ""), timestamp: String(s.started_at || s.updated_at || "").trim(),
      cardKey: cardKey(c), sessionId: sid, url: "", badge: "", _num: 0,
    });
  };
  for (const { s, c } of auditSessions) {
    const sid = String(s.session_id || "").trim();
    if (!sid || nodeById.has(`audit:${sid}`)) continue;
    const prevTag = flowAuditPrevTag(s);
    if (prevTag && tagIdxNewestFirst.has(prevTag)) {
      const newerIdx = tagIdxNewestFirst.get(prevTag) - 1; // tag immediately newer than prevTag
      if (newerIdx >= 0) {
        const newer = tagOrder[newerIdx];
        if (epochIdxByTag.has(newer.tag)) addAuditNode(s, c, epochIdxByTag.get(newer.tag));
        continue; // windowed-out target: drop the audit with its release
      }
    }
    const ts = String(s.started_at || s.updated_at || "").trim();
    let epoch = -1;
    if (ts) {
      for (let k = 0; k < epochList.length; k++) {
        const fullIdx = tagIdxNewestFirst.get(epochList[k].tag);
        const prevFull = fullIdx + 1 < tagOrder.length ? tagOrder[fullIdx + 1] : null;
        if (epochList[k].publishedAt && prevFull && prevFull.publishedAt && ts >= prevFull.publishedAt && ts < epochList[k].publishedAt) {
          epoch = k;
          break;
        }
      }
    }
    addAuditNode(s, c, epoch);
  }

  // Release nodes: one per tag in the window (empty gates included — they are
  // the history spine), plus a compact release_draft node after each release
  // whose tag a release-draft session carries.
  const releaseNodeByTag = new Map();
  for (let k = 0; k < epochList.length; k++) {
    const rel = epochList[k];
    const node = addNode({
      id: `release:${rel.tag}`, kind: "release", epoch: k, stage: "release", depth: 0,
      label: rel.tag,
      title: `Release ${rel.tag}`,
      status: "released", timestamp: rel.publishedAt,
      cardKey: null, sessionId: null,
      url: rel.url || `https://github.com/${repoName}/releases/tag/${encodeURIComponent(rel.tag)}`,
      badge: "", _num: k,
    });
    releaseNodeByTag.set(rel.tag, node);
    addEdge(`release:${epochList[k - 1] ? epochList[k - 1].tag : ""}`, node.id, "release_spine");
  }
  const draftByTag = new Map();
  for (const { s, c } of draftSessions) {
    const tag = String(s.tag || "").trim();
    if (!tag || !releaseNodeByTag.has(tag)) continue;
    const ts = String(s.started_at || s.updated_at || "").trim();
    const prev = draftByTag.get(tag);
    if (prev && String(prev.s.started_at || prev.s.updated_at || "").trim() > ts) continue;
    draftByTag.set(tag, { s, c });
  }
  for (const [tag, { s, c }] of draftByTag) {
    const sid = String(s.session_id || "").trim();
    const k = epochIdxByTag.get(tag);
    const node = addNode({
      id: `release_draft:${sid || tag}`, kind: "release_draft", epoch: k, stage: "draft", depth: 0,
      label: "release notes",
      title: tag || String(s.session_name || "").trim(),
      status: String(s.status || ""), timestamp: String(s.started_at || s.updated_at || "").trim(),
      cardKey: cardKey(c), sessionId: sid || null, url: "", badge: "", _num: k,
    });
    addEdge(releaseNodeByTag.get(tag).id, node.id, "release_to_notes");
  }

  // Merged PRs fan into their epoch's audit node when one exists, else
  // straight into the release node; audits link to their release.
  for (const c of cards) {
    const pr = flowCardPR(c);
    if (!pr || !pr.merged) continue;
    const tag = String((c.release && c.release.tag) || "").trim();
    if (!tag || !epochIdxByTag.has(tag)) continue;
    const k = epochIdxByTag.get(tag);
    const audit = nodes.find((n) => n.kind === "audit" && n.epoch === k);
    addEdge(`pr:${pr.number}`, audit ? audit.id : `release:${tag}`, audit ? "pr_to_audit" : "pr_to_release");
  }
  for (const n of nodes) {
    if (n.kind !== "audit" || n.epoch < 0) continue;
    addEdge(n.id, `release:${epochList[n.epoch].tag}`, "audit_to_release");
  }

  // ── layered layout ──
  // One rank per non-empty stage: [planner] [issues] [PRs] [audit] [release]
  // [draft] per epoch, then the Unreleased region (drafts → open-issue topo
  // depths → PRs → audits).
  const ranks = [];
  const pushRank = (stageNodes, tag, unreleased) => {
    if (stageNodes.length) ranks.push({ nodes: stageNodes, tag, unreleased: !!unreleased });
  };
  const at = (epoch, stage) => nodes.filter((n) => n.epoch === epoch && n.stage === stage)
    .sort((a, b) => (a._num - b._num) || (a.timestamp < b.timestamp ? -1 : 1) || (a.id < b.id ? -1 : 1));
  epochList.forEach((_rel, k) => {
    pushRank(at(k, "planner"), _rel.tag, false);
    pushRank(at(k, "issues"), _rel.tag, false);
    pushRank(at(k, "prs"), _rel.tag, false);
    pushRank(at(k, "audit"), _rel.tag, false);
    pushRank(at(k, "release"), _rel.tag, false);
    pushRank(at(k, "draft"), _rel.tag, false);
  });
  pushRank(at(-1, "drafts"), "Unreleased", true);
  const unIssues = at(-1, "issues");
  const depths = [...new Set(unIssues.map((n) => n.depth || 0))].sort((a, b) => a - b);
  for (const d of depths) pushRank(unIssues.filter((n) => (n.depth || 0) === d), "Unreleased", true);
  pushRank(at(-1, "prs"), "Unreleased", true);
  pushRank(at(-1, "audit"), "Unreleased", true);

  // Horizontal: consecutive ranks, x accumulates by rank width + gutter.
  let x = FLOW_PAD;
  ranks.forEach((r, i) => {
    r.i = i;
    r.w = r.nodes.reduce((m, n) => Math.max(m, n.w), 0);
    r.x = x;
    x += r.w + FLOW_RANK_GAP;
  });
  ranks.forEach((r) => r.nodes.forEach((n, i) => { n._ord = i; n.rank = r.i; }));

  // Vertical: 2-pass barycenter sweep (average neighbor order index across
  // the adjacent rank) so planner→issue→PR rows align with minimal crossings.
  for (let pass = 0; pass < 2; pass++) {
    const order = pass === 0 ? ranks : [...ranks].reverse();
    for (const r of order) {
      const adj = pass === 0 ? ranks[r.i - 1] : ranks[r.i + 1];
      if (!adj) continue;
      const idx = new Map(adj.nodes.map((n, i) => [n.id, i]));
      for (const n of r.nodes) {
        let sum = 0, cnt = 0;
        for (const e of edges) {
          const other = e.from === n.id ? e.to : (e.to === n.id ? e.from : null);
          if (other != null && idx.has(other)) { sum += idx.get(other); cnt++; }
        }
        n._bary = cnt ? sum / cnt : null;
      }
      r.nodes.sort((a, b) => {
        if (a._bary != null && b._bary != null && a._bary !== b._bary) return a._bary - b._bary;
        if (a._bary != null && b._bary == null) return -1;
        if (a._bary == null && b._bary != null) return 1;
        return a._ord - b._ord;
      });
    }
  }

  // Y assignment, left→right: audit and release nodes center on the midpoint
  // of the PRs fanning into them; other nodes stack on a running cursor.
  // max(desired, cursor) keeps ranks ordered and overlap-free.
  for (const r of ranks) {
    let cursor = FLOW_TOP;
    for (const n of r.nodes) {
      let desired = cursor;
      if (n.kind === "audit" || n.kind === "release") {
        const centers = [];
        for (const e of edges) {
          if (e.to !== n.id || (e.kind !== "pr_to_audit" && e.kind !== "pr_to_release")) continue;
          const src = nodeById.get(e.from);
          if (src) centers.push(src.y + src.h / 2);
        }
        if (centers.length) desired = centers.reduce((a, b) => a + b, 0) / centers.length - n.h / 2;
      }
      n.y = Math.max(FLOW_TOP, desired, cursor);
      cursor = n.y + n.h + FLOW_LANE_GAP;
      n.x = r.x;
      n.lane = r.nodes.indexOf(n);
    }
  }

  // Edge geometry: right edge of source → left edge of target, horizontal
  // cubic bézier (the renderer builds the path from these endpoints).
  for (const e of edges) {
    const a = nodeById.get(e.from), b = nodeById.get(e.to);
    e.x1 = a.x + a.w; e.y1 = a.y + a.h / 2;
    e.x2 = b.x; e.y2 = b.y + b.h / 2;
  }

  // Epoch header labels along the top: one per contiguous rank group.
  const epochs = [];
  for (const r of ranks) {
    const label = r.unreleased ? "Unreleased" : r.tag;
    const last = epochs[epochs.length - 1];
    if (last && last.label === label && last.unreleased === r.unreleased) {
      last.w = r.x + r.w - last.x;
    } else {
      epochs.push({ label, unreleased: r.unreleased, x: r.x, w: r.w });
    }
  }

  let width = 0, height = 0;
  for (const n of nodes) {
    if (n.x + n.w > width) width = n.x + n.w;
    if (n.y + n.h > height) height = n.y + n.h;
  }
  if (nodes.length) { width += FLOW_PAD; height += FLOW_PAD; }
  for (const n of nodes) { delete n._num; delete n._ord; delete n._bary; }
  return { nodes, edges, width, height, epochs };
}

// computeLineage(nodes, edges, nodeId) — pure transitive closure of one
// node's full causal lineage: every upstream ancestor and downstream
// descendant (BFS in both directions over the edge list, cycle-safe),
// including the node itself. Returns { nodes: Set<id>, edges: Set<edgeId> }
// with the edges traversed. Empty-safe: unknown/empty ids yield empty sets.
function computeLineage(nodes, edges, nodeId) {
  const result = { nodes: new Set(), edges: new Set() };
  const id = String(nodeId || "");
  const valid = new Set((Array.isArray(nodes) ? nodes : []).map((n) => n && n.id));
  if (!id || !valid.has(id)) return result;
  const out = new Map(); // from → [edges]
  const inc = new Map(); // to → [edges]
  for (const e of (Array.isArray(edges) ? edges : [])) {
    if (!out.has(e.from)) out.set(e.from, []);
    out.get(e.from).push(e);
    if (!inc.has(e.to)) inc.set(e.to, []);
    inc.get(e.to).push(e);
  }
  const walk = (start, dir) => {
    const seen = new Set([start]);
    const stack = [start];
    while (stack.length) {
      const cur = stack.pop();
      for (const e of (dir === "down" ? out.get(cur) : inc.get(cur)) || []) {
        result.edges.add(e.id);
        const next = dir === "down" ? e.to : e.from;
        if (!seen.has(next)) { seen.add(next); stack.push(next); }
      }
    }
    return seen;
  };
  for (const n of walk(id, "up")) result.nodes.add(n);
  for (const n of walk(id, "down")) result.nodes.add(n);
  result.nodes.add(id);
  return result;
}

// ── render side ──

// Flow view state (store wrapper): { repo, win }. win: "5" | "10" | "All".
const flowState = { repo: "all", win: "5", ...( (() => {
  const raw = store.get("flowState", null) || {};
  return raw && typeof raw === "object" ? raw : {};
})() ) };
if (typeof flowState.win !== "string" || !["5", "10", "All"].includes(flowState.win)) flowState.win = "5";
if (typeof flowState.repo !== "string") flowState.repo = "all";

// Auto-scroll-to-latest flag (issue #330): true on first render and after a
// release-window change; consumed by the next renderFlow so SSE/board
// refreshes never yank the user's scroll position.
let flowScrollToLatest = true;

// flowScrollCanvasToLatest: pin the horizontal canvas to its right edge so
// the newest release (and the Unreleased region) are visible. Pure-ish DOM
// helper — returns the scrollLeft it applied.
function flowScrollCanvasToLatest(canvas) {
  const max = Math.max(0, (Number(canvas && canvas.scrollWidth) || 0) - (Number(canvas && canvas.clientWidth) || 0));
  canvas.scrollLeft = max;
  return max;
}

// ── in-place render state (issue #337, mirroring #271's mountBoardChrome) ──

// Mounted-once chrome refs: the toolbar selects and the persistent
// .flow-canvas scroll container. null = chrome not mounted (first render, or
// dropped while a Card Detail occupies the pane).
let flowRepoSel = null;
let flowWinSel = null;
let flowCanvasEl = null;
let flowRepoOptionsKey = null; // distinct-repo list the options were last built from
let flowDagSig = null; // signature of the DAG last painted into the canvas
let flowEmptyMsg = null; // empty-state message currently painted into the canvas
// cardKey → card for the latest payload; node click handlers read this at
// click time (survives skipped repaints whose closures would be stale).
let flowByKey = new Map();

const flowWinLimit = (win) => (win === "All" ? Infinity : Number(win) || FLOW_DEFAULT_WINDOW);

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

// Status dot class from a node's status string.
function flowDotClass(n) {
  if (n.status === "merged" || n.status === "released") return "pass";
  if (n.status === "open" || n.status === "active" || n.status === "needs-attention") return "active";
  if (n.status === "paused") return "warn";
  return "dim";
}

// One absolutely positioned node card: line 1 = ID/kind badge + status dot +
// optional run badge, line 2 = truncated title. Native title tooltip carries
// the full title + timestamp. Clicks: issue/pr → Card Detail; planner/audit/
// release_draft → the session in the sessions view; release → GitHub. Card
// lookups resolve through flowByKey at click time so a card node that
// survived a skipped (unchanged-signature) repaint never opens stale data.
function flowNodeEl(n) {
  const node = el("div", `flow-node flow-node-${n.kind}`);
  node.style.left = `${n.x}px`;
  node.style.top = `${n.y}px`;
  node.style.width = `${n.w}px`;
  node.setAttribute("data-node-id", n.id);
  node.setAttribute("data-node-kind", n.kind);
  if (n.cardKey) node.setAttribute("data-card-key", n.cardKey);
  const top = el("div", "flow-node-top");
  top.append(el("span", "flow-node-label", n.label), el("span", "flow-dot " + flowDotClass(n), ""));
  if (n.badge) top.append(el("span", "flow-node-badge", n.badge));
  node.append(top, el("div", "flow-node-title", n.title));
  node.title = `${n.title}${n.timestamp ? " · " + n.timestamp : ""}`;
  node.onclick = () => {
    if ((n.kind === "issue" || n.kind === "pr") && n.cardKey) {
      const card = flowByKey.get(n.cardKey);
      if (card) openCardDetail(card);
    } else if (n.kind === "release") {
      if (n.url && typeof window !== "undefined" && typeof window.open === "function") window.open(n.url, "_blank");
    } else if (n.sessionId) {
      setView(VIEWS.SESSIONS);
      selectSession(n.sessionId, true);
    }
  };
  return node;
}

// flowEdgePathD: horizontal cubic bézier from the source's right edge to the
// target's left edge (M x1 y1 C mx y1, mx y2, x2 y2), endpoints precomputed
// by buildFlowDAG — deterministic, never measured from the DOM.
function flowEdgePathD(e) {
  const mx = (e.x1 + e.x2) / 2;
  return `M ${e.x1} ${e.y1} C ${mx} ${e.y1}, ${mx} ${e.y2}, ${e.x2} ${e.y2}`;
}

// flowEdgesSvg: the connector layer — one <path data-edge-id> per edge plus
// a subtle arrowhead marker; pointer-events: none via CSS. Returns
// { svg, paths } where paths maps edge id → its <path> element so the hover
// lineage highlighting can restyle edges without re-querying the DOM.
function flowEdgesSvg(dag) {
  const paths = new Map();
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("class", "flow-edges");
  svg.setAttribute("width", Math.max(dag.width, 1));
  svg.setAttribute("height", Math.max(dag.height, 1));
  svg.setAttribute("viewBox", `0 0 ${Math.max(dag.width, 1)} ${Math.max(dag.height, 1)}`);
  const defs = document.createElementNS("http://www.w3.org/2000/svg", "defs");
  const marker = document.createElementNS("http://www.w3.org/2000/svg", "marker");
  marker.setAttribute("id", "flow-arrow");
  marker.setAttribute("viewBox", "0 0 10 10");
  marker.setAttribute("refX", "9");
  marker.setAttribute("refY", "5");
  marker.setAttribute("markerWidth", "6");
  marker.setAttribute("markerHeight", "6");
  marker.setAttribute("orient", "auto-start-reverse");
  const head = document.createElementNS("http://www.w3.org/2000/svg", "path");
  head.setAttribute("d", "M 0 0 L 10 5 L 0 10 z");
  head.setAttribute("class", "flow-arrow-head");
  marker.append(head);
  defs.append(marker);
  svg.append(defs);
  for (const e of dag.edges) {
    const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
    path.setAttribute("data-edge-id", e.id);
    path.setAttribute("class", `flow-edge flow-edge-${e.kind}`);
    path.setAttribute("d", flowEdgePathD(e));
    path.setAttribute("marker-end", "url(#flow-arrow)");
    svg.append(path);
    paths.set(e.id, path);
  }
  return { svg, paths };
}

// flowSetHoverClasses / flowClearHover: the purely visual lineage treatment
// (issue #330) — lineage members get .is-lineage, everything else
// .is-dimmed (CSS transition in app.css); clearing removes both. No
// positions or layout are touched, and the click handlers stay intact.
function flowSetHoverClasses(nodeEls, edgePaths, lineage) {
  for (const [id, elm] of nodeEls) {
    elm.classList.toggle("is-lineage", lineage.nodes.has(id));
    elm.classList.toggle("is-dimmed", !lineage.nodes.has(id));
  }
  for (const [id, p] of edgePaths) {
    p.classList.toggle("is-lineage", lineage.edges.has(id));
    p.classList.toggle("is-dimmed", !lineage.edges.has(id));
  }
}

function flowClearHoverClasses(nodeEls, edgePaths) {
  for (const [, elm] of nodeEls) { elm.classList.remove("is-lineage"); elm.classList.remove("is-dimmed"); }
  for (const [, p] of edgePaths) { p.classList.remove("is-lineage"); p.classList.remove("is-dimmed"); }
}

// mountFlowChrome builds the persistent flow-view structure once (issue
// #337, mirroring mountBoardChrome): the .board-head toolbar with the repo
// and release-window selects (change handlers wired once) and the
// .flow-canvas scroll container. Later repaints never replace these
// elements — they only sync select values and repopulate the stage, so
// focus/hover/open-dropdown state and the canvas scroll survive.
function mountFlowChrome(box) {
  box.textContent = "";
  const head = el("div", "board-head");
  head.append(el("span", "board-title", "flow"));
  const filters = el("div", "board-filters");
  const repoWrap = el("label", "board-filter-item");
  repoWrap.append(el("span", "board-filter-label", "Repo"));
  flowRepoSel = el("select", "board-filter-repo");
  // "all" resolves to the most recently active repo; changing either select
  // re-renders without a refetch.
  flowRepoSel.onchange = () => {
    flowState.repo = flowRepoSel.value;
    store.set("flowState", { repo: flowState.repo, win: flowState.win });
    renderFlow(lastBoardData);
  };
  repoWrap.append(flowRepoSel);
  const winWrap = el("label", "board-filter-item");
  winWrap.append(el("span", "board-filter-label", "Releases"));
  flowWinSel = el("select", "board-filter-window");
  for (const [value, label] of [["5", "Last 5"], ["10", "Last 10"], ["All", "All"]]) {
    const o = el("option", null, label); o.value = value; flowWinSel.append(o);
  }
  flowWinSel.value = flowState.win;
  flowWinSel.onchange = () => {
    flowState.win = flowWinSel.value;
    store.set("flowState", { repo: flowState.repo, win: flowState.win });
    flowScrollToLatest = true; // new window → guide the eye to the newest edge
    renderFlow(lastBoardData);
  };
  winWrap.append(flowWinSel);
  filters.append(repoWrap, winWrap);
  head.append(filters);
  box.append(head);
  flowCanvasEl = el("div", "flow-canvas");
  box.append(flowCanvasEl);
}

// dropFlowChrome forgets the mounted chrome so the next renderFlow remounts
// it cleanly (called when a Card Detail occupies the pane, mirroring
// renderBoard's boardCardsContainer = null on the detail path).
function dropFlowChrome() {
  flowRepoSel = null;
  flowWinSel = null;
  flowCanvasEl = null;
  flowRepoOptionsKey = null;
  flowDagSig = null;
  flowEmptyMsg = null;
}

// syncFlowChrome syncs the mounted toolbar to a fresh payload in place:
// rebuilds the repo <option> list only when the distinct repo set changes,
// restores the resolved repo value, and syncs the window select. Returns the
// RESOLVED repo (the one buildFlowDAG must render for), never the select's
// fallback-display value — the DAG and the select must both track
// flowState.repo. Never replaces the select DOM instances.
function syncFlowChrome(allCards) {
  const repos = distinctBoardRepos(allCards);
  // Repo-drop guard (issue #271/#280, mirrored from the board): drop a
  // selected repo only when a NON-EMPTY repo list arrives without it. A
  // transient empty payload (hub board cache rebuild) must not reset
  // flowState.repo nor persist a reset.
  if (flowState.repo !== "all" && repos.length && !repos.includes(flowState.repo)) {
    flowState.repo = "all";
    store.set("flowState", { repo: flowState.repo, win: flowState.win });
  }
  const repo = flowResolveRepo(allCards, flowState.repo);
  // A selected repo missing from the payload (transient empty set) stays as a
  // disabled "(missing)" option so the select never silently resets itself.
  const missing = flowState.repo !== "all" && !repos.includes(flowState.repo);
  const value = missing ? flowState.repo : (repos.includes(repo) ? repo : (repos.length ? repos[0] : "all"));
  const key = repos.join("\u0000") + (missing ? `\u0000${flowState.repo}` : "");
  if (key !== flowRepoOptionsKey) {
    flowRepoOptionsKey = key;
    flowRepoSel.textContent = "";
    for (const [v, label] of [["all", "All repos"], ...repos.map((r) => [r, r])]) {
      const o = el("option", null, label); o.value = v; flowRepoSel.append(o);
    }
    if (missing) {
      const o = el("option", null, `${flowState.repo} (missing)`);
      o.value = flowState.repo;
      o.disabled = true;
      flowRepoSel.append(o);
    }
  }
  if (flowRepoSel.value !== value) flowRepoSel.value = value;
  if (flowWinSel.value !== flowState.win) flowWinSel.value = flowState.win;
  return repo;
}

// flowDagSignature: a cheap content fingerprint of a built DAG (repo + window
// + sorted node id/kind/geometry/status/label/title/timestamp/badge/
// sessionId/url + sorted edge ids). When a
// repaint's signature matches the last rendered one, the canvas is left
// untouched — no DOM churn during webhook bursts, and a lineage hover under
// a stationary cursor (#330) keeps its mouseenter state.
function flowDagSignature(repo, win, dag) {
  const nodes = [...dag.nodes]
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
    .map((n) => `${n.id}|${n.kind}|${n.x},${n.y},${n.w},${n.h}|${n.status}|${n.label}|${n.title}|${n.timestamp}|${n.badge}|${n.sessionId}|${n.url}`)
    .join(";");
  const edges = dag.edges.map((e) => e.id).sort().join(";");
  return `${repo}|${win}|${dag.width}x${dag.height}|${nodes}|${edges}`;
}

// renderFlow: single render entry for the flow view (called by the family
// loadBoard()). In-place update path (issue #337, mirroring renderBoard):
// the chrome mounts once; each repaint only syncs select values and, when
// the DAG signature changed, repopulates the stage inside the persistent
// .flow-canvas — the canvas and #flow-view scroll positions survive every
// hub-event repaint, and unchanged repaints do nothing beyond chrome sync.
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
      // The detail replaces the whole pane: drop the mounted chrome so it
      // remounts cleanly when the detail closes (mirrors renderBoard).
      const scrollTop = box.scrollTop;
      dropFlowChrome();
      renderCardDetail(card);
      box.scrollTop = scrollTop;
      return;
    }
  }
  if (!flowCanvasEl) mountFlowChrome(box);
  const allCards = data && Array.isArray(data.cards) ? data.cards : [];
  flowByKey = new Map(allCards.map((c) => [cardKey(c), c]));
  const repo = syncFlowChrome(allCards);

  if (!allCards.length) {
    flowDagSig = null;
    if (flowEmptyMsg !== "No board cards yet.") {
      flowEmptyMsg = "No board cards yet.";
      flowCanvasEl.textContent = "";
      flowCanvasEl.append(el("div", "board-empty", flowEmptyMsg));
    }
    return;
  }
  const dag = buildFlowDAG(data, repo, { releaseWindow: flowWinLimit(flowState.win) });
  const sig = flowDagSignature(repo, flowState.win, dag);
  if (sig === flowDagSig && flowCanvasEl.children.length && !flowScrollToLatest) {
    return; // unchanged DAG: chrome sync only — no flicker, hover state kept
  }
  flowDagSig = sig;
  if (!dag.nodes.length) {
    const msg = `No flow cards for ${repo || "(repo unknown)"}.`;
    if (flowEmptyMsg !== msg) {
      flowEmptyMsg = msg;
      flowCanvasEl.textContent = "";
      flowCanvasEl.append(el("div", "board-empty", msg));
    }
    return;
  }
  // Rebuild the stage inside the persistent canvas: replacing the stage (not
  // the canvas) keeps .flow-canvas's scrollLeft/scrollTop untouched, except
  // when flowScrollToLatest pins it to the newest edge (issue #330).
  flowEmptyMsg = null; // a real stage replaced any empty-state message
  flowCanvasEl.textContent = "";
  const stage = el("div", "flow-stage");
  stage.style.width = `${dag.width}px`;
  stage.style.height = `${dag.height}px`;
  const { svg: edgeSvg, paths: edgePaths } = flowEdgesSvg(dag);
  stage.append(edgeSvg);
  for (const h of dag.epochs) {
    const s = el("span", "flow-epoch" + (h.unreleased ? " flow-epoch-unreleased" : ""), h.label);
    s.style.left = `${h.x}px`;
    s.style.width = `${Math.max(h.w, 24)}px`;
    stage.append(s);
  }
  const nodeEls = new Map(); // node id → element (lineage hover targets)
  for (const n of dag.nodes) {
    const nodeEl = flowNodeEl(n);
    nodeEls.set(n.id, nodeEl);
    // Lineage hover (issue #330): mouseenter lights the full upstream +
    // downstream connected lineage and dims the rest; mouseleave restores.
    // mouseenter/leave never touch the click-to-navigate handlers.
    nodeEl.addEventListener("mouseenter", () => flowSetHoverClasses(nodeEls, edgePaths, computeLineage(dag.nodes, dag.edges, n.id)));
    nodeEl.addEventListener("mouseleave", () => flowClearHoverClasses(nodeEls, edgePaths));
    stage.append(nodeEl);
  }
  flowCanvasEl.append(stage);
  // Auto-scroll to latest (issue #330): initial render and window changes
  // land the user on the newest release / Unreleased edge of the canvas.
  if (flowScrollToLatest) { flowScrollCanvasToLatest(flowCanvasEl); flowScrollToLatest = false; }
}

// Like renderBoardError (issue #271/#280): keep the mounted chrome on a
// transient /api/board failure and paint the error in the canvas region
// instead of replacing the whole #flow-view; never clobber an open Card
// Detail. The error clears flowDagSig so the next good payload rebuilds.
function renderFlowError(e) {
  if (boardDetailOpen) return;
  const box = $("#flow-view");
  if (!flowCanvasEl) {
    mountFlowChrome(box);
    // Mirror mountBoardChrome: chrome mounted on the error path still syncs
    // its repo options ("All repos" for an empty payload) instead of leaving
    // the select with zero <option>s.
    syncFlowChrome([]);
  }
  flowDagSig = null;
  flowEmptyMsg = null;
  flowCanvasEl.textContent = "";
  flowCanvasEl.append(el("div", "board-error", `Board unavailable — ${e && e.message ? e.message : "fetch failed"}.`));
}