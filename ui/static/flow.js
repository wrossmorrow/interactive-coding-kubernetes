// ui/static/flow.js — read-only "flow" view v2 (issue #329): the causal
// pipeline as a real layered DAG. buildFlowDAG is a pure function (no DOM)
// that maps one repo's /api/board payload — including archived cards and the
// hub-exposed tag list (archived *sessions* never become planner/audit/
// release-draft nodes, issue #351; the factory board is where they are
// inspected) — onto { nodes, edges, width, height, epochs } with
// finite, non-overlapping coordinates. The render side draws one SVG cubic
// bézier connector per edge plus absolutely positioned 2-line HTML node
// cards. Releases stack vertically — one horizontal band per release
// (planner → issues → PRs → audit → release → notes reads left→right), with
// the Unreleased band adjacent to the newest release; band order follows the
// "semver asc/desc" sort option (issue #339).
// No blank/ghost nodes: every node wraps a real entity (issue, PR, planner
// session, audit session, release tag, release-draft session) with a readable
// label. Shares the board family's lastBoardData, loadBoard() and #task/
// Card Detail. Lineage hover (issue #330): mouseenter lights a node's full
// upstream + downstream closure (computeLineage) and dims the rest via
// .is-lineage/.is-dimmed classes (pure CSS transition, no re-render); the
// canvas auto-scrolls to the newest end of the band stack on first render
// and after a release-window/sort change. renderFlow() is the in-place
// update path (issue #337, mirroring renderBoard/mountBoardChrome from
// #271): the toolbar and .flow-canvas mount once, repaints sync chrome
// values and only rebuild the stage when the DAG signature changes, so the
// canvas scroll, toolbar focus/hover, and lineage hover survive SSE-driven
// refreshes. No boot() here (metrics.js boots last).

// ── model constants (pure layout; the renderer mirrors them via node x/y/w/h) ──

const FLOW_PAD = 8; // canvas padding around the placed nodes
const FLOW_GUTTER_W = 132; // fixed-width left gutter: one band label row per release
const FLOW_BAND_GAP = 48; // vertical gutter between release bands
const FLOW_RANK_GAP = 64; // horizontal gutter between stage columns within a band
const FLOW_LANE_GAP = 10; // vertical gap between nodes in one stage column
const FLOW_DEFAULT_WINDOW = 5; // releaseWindow default: the newest 5 tags

const FLOW_DIMS = {
  issue: { w: 220, h: 44 },
  pr: { w: 220, h: 44 },
  planner: { w: 190, h: 34 },
  audit: { w: 210, h: 34 },
  release: { w: 150, h: 44 },
  release_draft: { w: 160, h: 34 },
  deployed: { w: 170, h: 34 },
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

// Issue #751: build-time task-chip gating. flowDagSignature fingerprints
// n.task.id:n.task.status, so the gate must decide at build time whether a
// pill will render — only set n.task when the chip actually paints, so no
// repaint is missed and no phantom diff remains when a pill is dropped.

// Issue node: the card's task chip unless it is a released-band `done` row —
// dropping the pill keeps `Issue #NNN` from truncating next to the run badge
// + done chip. The Unreleased band (epoch -1) always keeps it.
const flowIssueTaskChip = (card, epoch) => {
  const t = taskChipForCard(card);
  if (!t) return null;
  return String(t.status) === "done" && epoch !== -1 ? null : t;
};

// Planner node: the pill only while the planner still has an unsubmitted
// draft — once every draft is submitted/shipped the chip adds no signal.
// Scan the planner's rows directly for a draft: plannerTaskChipFor prefers
// the linked (already-submitted) task, which would hide the draft signal in
// the normal multi-draft flow (one draft submitted + another still draft).
const flowPlannerTaskChip = (session) => {
  const rows = taskSummaryTasks.get(String((session && session.session_id) || ""));
  if (!Array.isArray(rows)) return null;
  // Cross-repo guard matching plannerTaskChipFor: a task row from another
  // repo is never this planner's draft.
  const sessRepo = String((session && session.repo) || "").trim().toLowerCase();
  return rows.find((t) => {
    if (!t || String(t.status) !== "draft") return false;
    const tRepo = String(t.repo || "").trim().toLowerCase();
    return !(sessRepo && tRepo && tRepo !== sessRepo);
  }) || null;
};

// flowDeployTone: display tone ("ok" | "warn" | "bad" | "dim") for one
// deployment summary, color-coded by the live health when observed
// (healthy → ok, progressing → warn, degraded → bad), else by the stored
// record status (verified → ok, deploying → warn, failed/rolled_back →
// bad) — issue #498. Unknown/missing state is "dim".
function flowDeployTone(d) {
  const health = String((d && d.health) || "").trim();
  if (health === "healthy") return "ok";
  if (health === "progressing") return "warn";
  if (health === "degraded") return "bad";
  const status = String((d && d.status) || "").trim();
  if (status === "verified") return "ok";
  if (status === "deploying") return "warn";
  if (status === "failed" || status === "rolled_back") return "bad";
  return "dim";
}

// flowDeployIsLive: true when the summary carries the live workload
// overlay (a health value or an observation timestamp) rather than only a
// stored record — drives the LIVE pill and the readiness line.
function flowDeployIsLive(d) {
  return Boolean(String((d && d.health) || "").trim() || String((d && d.observed_at) || "").trim());
}

// flowStripV: drop one leading "v" so a GitHub release tag ("v0.0.74") and
// the v-less Kubernetes image tag / Helm app.kubernetes.io/version value
// ("0.0.74") compare equal (issue #508).
function flowStripV(v) {
  return String(v || "").trim().replace(/^v/, "");
}

// flowResolveTag: resolve a deployment summary's candidate tag strings
// against a release-tag-keyed Map, tolerating the v-prefix mismatch between
// release tags and Kubernetes image tags (issue #508). For each candidate
// (d.tag, d.version, d.image_tag — in the caller's order, empties skipped)
// try the string verbatim, then "v"+cand, then cand with its leading "v"
// stripped; return the matched Map key (the real release tag) or "". Exact
// matches always win, so payloads that already line up render unchanged.
function flowResolveTag(cands, index) {
  for (const raw of cands || []) {
    const cand = String(raw || "").trim();
    if (!cand) continue;
    for (const key of [cand, `v${cand}`, cand.replace(/^v/, "")]) {
      if (key && index.has(key)) return key;
    }
  }
  return "";
}

// flowDeployTitle: the deployed node's second line — "<tag> → <env>",
// naming the running version when it genuinely differs from the tag. The
// comparison ignores a leading "v" (issue #508) so a tag "v0.0.74" merged
// with the live running_version "0.0.74" renders as one version, never a
// redundant "v0.0.74 · running 0.0.74" mismatch.
function flowDeployTitle(d, tag) {
  const env = String((d && d.environment) || "").trim();
  const running = String((d && (d.version || d.image_tag)) || "").trim();
  const base = running && flowStripV(running) !== flowStripV(tag) ? `${tag} · running ${running}` : tag;
  return env ? `${base} → ${env}` : base;
}

// flowDeployBadge: live readiness "ready/desired" for observed workloads;
// records without live state carry no badge.
function flowDeployBadge(d) {
  if (!d || !flowDeployIsLive(d)) return "";
  const ready = Number(d.ready_replicas) || 0;
  const desired = Number(d.desired_replicas) || 0;
  if (!ready && !desired) return "";
  return `${ready}/${desired}`;
}

// Tiny secondary badge for issue/PR nodes: session activity is a dot, never a
// separate untitled node. Automated sessions dominate; else "interactive".
// Issue #796: when the JobStore ledger carries execution rows for the card's
// task, its run count wins over the session-derived estimate (sessions remain
// the telemetry source for everything else; JobStore only adds history).
function flowRunsBadge(card) {
  if (typeof cardTaskIds === "function" && typeof jobsByTask !== "undefined") {
    for (const tid of cardTaskIds(card)) {
      const rows = jobsByTask.get(tid);
      if (Array.isArray(rows) && rows.length) {
        return `${rows.length} run${rows.length > 1 ? "s" : ""}`;
      }
    }
  }
  const list = (card && Array.isArray(card.sessions) ? card.sessions : []).filter(
    (s) => s && !s.archived && s.session_kind !== "planner");
  if (!list.length) return "";
  const automated = list.filter((s) => s.session_kind && s.session_kind !== "interactive" && s.session_kind !== "analyst").length;
  if (automated) return `${automated} run${automated > 1 ? "s" : ""}`;
  return "interactive";
}

// ── semver ordering (issue #339): a pure-JS mirror of pkg/hub/
// board_releases.go (parseSemverTag + compareSemverPre) used to order the
// release bands by true version under the Sort select. ──

// flowParseSemver: matches full "vMAJOR.MINOR.PATCH" tags with an optional
// pre-release suffix (the hub's semverTagRe regex — floating aliases like
// "v0.1" and non-version tags do not match); null for anything else.
function flowParseSemver(tag) {
  const m = /^v(\d+)\.(\d+)\.(\d+)(-.+)?$/.exec(String(tag || ""));
  return m ? { major: Number(m[1]), minor: Number(m[2]), patch: Number(m[3]), pre: m[4] || "" } : null;
}

// flowSemverNumericIdent: an all-digits identifier with leading zeros
// stripped for integer comparison (compared by (length, lexicographic),
// mirroring the hub's overflow-free numeric compare); null when not numeric.
function flowSemverNumericIdent(id) {
  if (!id || !/^[0-9]+$/.test(id)) return null;
  return id.replace(/^0+/, "") || "0";
}

// flowCompareSemverPre: pre-release suffix comparison per semver §11 —
// numeric identifiers sort lower than alphanumeric ones, numeric identifiers
// compare numerically, and a shorter prefix identifier list is older.
// Returns -1, 0, or 1.
function flowCompareSemverPre(a, b) {
  const as = String(a).replace(/^-/, "").split(".");
  const bs = String(b).replace(/^-/, "").split(".");
  for (let i = 0; i < as.length && i < bs.length; i++) {
    const xn = flowSemverNumericIdent(as[i]);
    const yn = flowSemverNumericIdent(bs[i]);
    if (xn != null && yn != null) {
      if (xn.length !== yn.length) return xn.length < yn.length ? -1 : 1;
      if (xn !== yn) return xn < yn ? -1 : 1;
    } else if (xn != null) return -1; // numeric identifier sorts lower
    else if (yn != null) return 1;
    else if (as[i] !== bs[i]) return as[i] < bs[i] ? -1 : 1;
  }
  if (as.length !== bs.length) return as.length < bs.length ? -1 : 1;
  return 0;
}

// flowCompareSemverTag: orders two full-semver tags oldest→newest (major,
// minor, patch, then the pre-release; no pre-release is newer than a
// pre-release). Returns 0 for tags that fail to parse — callers keep hub
// order for those.
function flowCompareSemverTag(a, b) {
  const pa = flowParseSemver(a), pb = flowParseSemver(b);
  if (!pa || !pb) return 0;
  if (pa.major !== pb.major) return pa.major < pb.major ? -1 : 1;
  if (pa.minor !== pb.minor) return pa.minor < pb.minor ? -1 : 1;
  if (pa.patch !== pb.patch) return pa.patch < pb.patch ? -1 : 1;
  if (pa.pre === pb.pre) return 0;
  if (!pa.pre) return 1;
  if (!pb.pre) return -1;
  return flowCompareSemverPre(pa.pre, pb.pre);
}

// The Pre-release Audit session's source tag, parsed from its title
// "Pre-release audit (vX.Y.Z..HEAD)" — "" when the title carries no range.
function flowAuditPrevTag(session) {
  const m = /\(([^()]+?)\.\.HEAD\)/.exec(String((session && session.session_name) || ""));
  return m ? m[1].trim() : "";
}

// buildFlowDAG(boardData, repo, opts) — pure layered-DAG model for one repo.
// opts.releaseWindow is a count limit over the newest-first tag list (5, 10,
// Infinity); it defaults to the newest 5 releases. opts.sort is "asc"
// (default: oldest band top, Unreleased bottom) or "desc" (newest top,
// Unreleased top) — it only reorders the bands, never the window selection.
// Nodes: planner / issue / pr / audit / release / release_draft / deployed
// (issue #498), each
// { id, kind, rank (intra-band stage-column index), lane (index within the
// column), x, y, w, h, label, title, status, timestamp, cardKey, sessionId,
// url, badge }. Edges: { id, from, to, kind, x1, y1, x2, y2, vertical? } with
// kinds planner_to_issue, issue_to_pr, depends_on, pr_to_audit, pr_to_release,
// audit_to_release, release_to_notes, release_spine, release_to_deployed. Every node wraps a real entity: closed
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
  let tagsFromHub = false; // true only when tagOrder came from the hub-exposed list
  const seenTag = new Set();
  const exposed = boardData && boardData.tags && Array.isArray(boardData.tags[repoName]) ? boardData.tags[repoName] : [];
  for (const t of exposed) {
    const tag = String((t && t.tag) || "").trim();
    if (!tag || seenTag.has(tag)) continue;
    seenTag.add(tag);
    tagOrder.push({ tag, publishedAt: String((t && t.published_at) || "").trim(), url: String((t && t.html_url) || "").trim() });
  }
  tagsFromHub = tagOrder.length > 0;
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
  // Layout base order (issue #339): parseable semvers ordered by true version
  // oldest→newest (mirroring pkg/hub/board_releases.go); tags that fail to
  // parse keep their hub relative order at the end — the "desc" band sort
  // simply reverses this stack.
  const semverTags = [], looseTags = [];
  for (const t of shown) (flowParseSemver(t.tag) ? semverTags : looseTags).push(t);
  semverTags.sort((a, b) => flowCompareSemverTag(a.tag, b.tag));
  const epochList = [...semverTags, ...looseTags]; // oldest→newest layout base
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
  // cardKey → band epoch placement (issue #872): recorded for every
  // in-window card so the band labels can derive per-release cost rollups
  // without re-deriving placement (cards with neither issue nor PR still
  // carry costable sessions).
  const cardEpoch = new Map();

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
    cardEpoch.set(cardKey(c), epoch);
    if (!issue && !pr) continue;
    const where = epoch >= 0 ? { epoch, stage: "" } : { epoch: -1, stage: "" };
    let issueNode = null;
    if (issue && (merged || issueOpen)) {
      const id = `issue:${issue.number}`;
      issueNode = issueNodes.get(id) || null;
      if (!issueNode) {
        issueNode = addNode({
          id, kind: "issue", epoch: where.epoch, stage: "issues", depth: 0,
          label: `Issue #${issue.number}`,
          title: String(issue.title || "").trim() || `Issue #${issue.number}`,
          status: merged ? "merged" : "open",
          timestamp: String(issue.updated_at || issue.closed_at || "").trim(),
          cardKey: cardKey(c), sessionId: null, url: String(issue.html_url || "").trim(),
          badge: flowRunsBadge(c), _num: Number(issue.number) || 0,
          // Issue #734/#751: TaskStore lifecycle chip (resolved from the shared
          // task-summary cache; updates flow through the DAG signature) —
          // dropped on released `done` rows, kept on the Unreleased band.
          task: flowIssueTaskChip(c, where.epoch),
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
          // Issue #751: no task chip here — the PR's own dot + run badge
          // carry the state, and the linked Issue node shows the task chip.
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
      if (!s || s.archived || s.session_kind !== "planner") continue;
      if (String(s.session_name || "").startsWith("Pre-release audit")) auditSessions.push({ s, c });
      else plannerSessions.push({ s, c });
    }
    for (const s of Array.isArray(c.sessions) ? c.sessions : []) {
      if (s && !s.archived && s.session_kind === "release-draft") draftSessions.push({ s, c });
    }
  }

  for (const { s, c } of plannerSessions) {
    const sid = String(s.session_id || "").trim();
    if (!sid || nodeById.has(`planner:${sid}`)) continue;
    const nums = new Set();
    // Issue #399: prefer the repo-qualified issue_refs — a number that is a
    // *different* issue in the rendered repo must not be mis-linked via a
    // cross-repo ref. The legacy issue_numbers/issue_number list is unioned
    // in (matching the Go board's buildCards, which dedupes by repo+number),
    // but only when the session's own repo matches the rendered repo (a
    // missing repo field means pre-scoping data and is treated as a match).
    const refs = Array.isArray(s.issue_refs) ? s.issue_refs : null;
    const selRepo = repoName.toLowerCase();
    const sessRepo = String(s.repo || "").trim().toLowerCase();
    if (refs && refs.length) {
      for (const r of refs) {
        if (Number(r && r.number) > 0 && String((r && r.repo) || "").trim().toLowerCase() === selRepo) nums.add(Number(r.number));
      }
    }
    if (!sessRepo || sessRepo === selRepo) {
      for (const n of Array.isArray(s.issue_numbers) ? s.issue_numbers : []) if (Number(n) > 0) nums.add(Number(n));
      const bare = Number(s.issue_number);
      const bareConfirmed = !refs || !refs.length || refs.some((r) => Number(r && r.number) === bare && String((r && r.repo) || "").trim().toLowerCase() === selRepo);
      if (bare > 0 && bareConfirmed) nums.add(bare);
    }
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
        task: flowPlannerTaskChip(s), // issue #734/#751: draft chip while a draft is unsubmitted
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
      task: flowPlannerTaskChip(s), // issue #734/#751: draft chip while a draft is unsubmitted
    });
    for (const n of kept) addEdge(node.id, `issue:${n}`, "planner_to_issue");
  }

  // Audits: match "Pre-release audit (prevTag..HEAD)" to the release whose
  // immediately preceding tag is prevTag; an audit whose target release
  // collapsed out of the window is dropped with it. A prevTag missing from a
  // non-empty hub tag list (the base tag aged off) is likewise dropped as a
  // historical audit — never sunk into Unreleased; the card-inferred fallback
  // list is a partial heuristic and never authorizes the drop. Without a usable title
  // range, fall back to the audit timestamp falling between the tag
  // immediately preceding a shown release and that release (only when the
  // hub published dates for both); an audit older than the oldest shown
  // release's publish date is dropped instead; otherwise Unreleased.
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
    if (prevTag) {
      if (tagIdxNewestFirst.has(prevTag)) {
        const newerIdx = tagIdxNewestFirst.get(prevTag) - 1; // tag immediately newer than prevTag
        if (newerIdx >= 0) {
          const newer = tagOrder[newerIdx];
          if (epochIdxByTag.has(newer.tag)) addAuditNode(s, c, epochIdxByTag.get(newer.tag));
          continue; // windowed-out target: drop the audit with its release
        }
      } else if (tagsFromHub) {
        continue; // base tag aged off the hub tag list: drop the historical audit
      }
    }
    const ts = String(s.started_at || s.updated_at || "").trim();
    // Older than the oldest shown release's publish date: historical audit,
    // not part of the current open wave (only when that date is published).
    // epochList[0] is not necessarily the oldest release (non-semver tags
    // keep hub newest-first order), so compare against the min publishedAt.
    const oldestPublished = epochList.reduce((m, e) => (e.publishedAt && (!m || e.publishedAt < m) ? e.publishedAt : m), "");
    if (ts && oldestPublished && ts < oldestPublished) continue;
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

  // ── deployed stage (issue #498): one environment deployment node to the
  // right of release/release_draft, built from the hub's per-repo deployment
  // summaries (boardData.deployments — stored POST /internal/deployments
  // records merged with the live WorkloadStatus overlay). A live-only
  // summary with no tag links by its observed image tag when it matches a
  // release in the window. Repos with neither records nor live workloads
  // add no nodes, edges, or column — the DAG stays byte-identical to the
  // pre-#498 output. ──
  const depSummaries = boardData && boardData.deployments && Array.isArray(boardData.deployments[repoName])
    ? boardData.deployments[repoName] : [];
  const seenDeployed = new Set();
  for (const d of depSummaries) {
    if (!d || typeof d !== "object") continue;
    // The stored tag, live running_version and observed image tag are all
    // candidate release identities; the v-prefix of the release tag wins
    // (issue #508), so the node id and the release edge use the resolved tag.
    const tag = flowResolveTag([d.tag, d.version, d.image_tag], releaseNodeByTag);
    if (!tag) continue;
    const env = String(d.environment || "").trim();
    if (!env) continue;
    const id = `deployed:${env}:${tag}`;
    if (seenDeployed.has(id)) continue;
    seenDeployed.add(id);
    addNode({
      id, kind: "deployed", epoch: epochIdxByTag.get(tag), stage: "deployed", depth: 0,
      label: env,
      title: flowDeployTitle(d, tag),
      status: String(d.health || d.status || "").trim(),
      timestamp: String(d.updated_at || d.observed_at || "").trim(),
      cardKey: null, sessionId: null,
      url: String(d.run_url || "").trim(),
      badge: flowDeployBadge(d), _num: epochIdxByTag.get(tag),
      deployment: d,
    });
    addEdge(`release:${tag}`, id, "release_to_deployed");
  }

  // LIVE pill (issues #498/#549): at most one pill per environment. A
  // summary carrying the live workload overlay (flowDeployIsLive) may pill
  // its release node; a records-only summary may pill only when the payload
  // carries no live summary for that (repo, environment) and it is the
  // newest record for that environment (summaries arrive newest-first from
  // listDeploymentRecords) — historical records never pill. The tone maps
  // the live health, falling back to the record status (flowDeployTone).
  const liveEnvs = new Set();
  for (const d of depSummaries) {
    if (d && typeof d === "object" && flowDeployIsLive(d)) liveEnvs.add(String(d.environment || "").trim());
  }
  const pilledEnvs = new Set();
  // Two-pass ordering (#552 review): live overlays first. A live summary is
  // authoritative for the release currently running, so pill pass runs before
  // records-only pass — otherwise another env's records-only summary on the
  // same release (records interleave across envs by updated_at) could pill
  // the node first and silently drop the live pill. An occupied node then
  // claims the env slot: an env whose newest summary resolves to a taken node
  // shows no pill rather than falling through to older in-window records and
  // painting a wrong-release pill. Only an unresolvable node (no release in
  // the window) falls through without burning the slot.
  const pillSummary = (d, isLive) => {
    const env = String(d.environment || "").trim();
    if (!env) return;
    if (!isLive && (liveEnvs.has(env) || pilledEnvs.has(env))) return;
    const running = String(d.version || "").trim();
    const image = String(d.image_tag || "").trim();
    const tag = flowResolveTag([d.tag, running, image], releaseNodeByTag);
    const node = tag ? releaseNodeByTag.get(tag) : null;
    if (!node) return;
    if (!isLive) pilledEnvs.add(env);
    if (node.live) return;
    node.live = {
      tone: flowDeployTone(d),
      running: running || image,
      environment: env,
      live: isLive,
    };
  };
  for (const d of depSummaries) {
    if (d && typeof d === "object" && flowDeployIsLive(d)) pillSummary(d, true);
  }
  for (const d of depSummaries) {
    if (d && typeof d === "object" && !flowDeployIsLive(d)) pillSummary(d, false);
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

  // ── band layout (issue #339) ──
  // One horizontal band per displayed release: stage columns left→right
  // planner → issues → PRs → audit → release → release_draft → deployed, same-stage
  // nodes stacking vertically inside their column. The Unreleased band
  // (drafts → open issues by depends_on topological depth → PRs → audit)
  // sits adjacent to the newest release band. Bands stack vertically:
  // sort "asc" puts the oldest band on top and Unreleased at the very bottom,
  // "desc" flips the stack. Stage columns are global slots across bands, so
  // the columns align and release_spine connectors run vertically between
  // consecutive release bands.
  const slotOf = { planner: 0, drafts: 0, issues: 1, prs: 2, audit: 3, release: 4, draft: 5, deployed: 6 };
  const at = (epoch, stage) => nodes.filter((n) => n.epoch === epoch && n.stage === stage)
    .sort((a, b) => (a._num - b._num) || (a.timestamp < b.timestamp ? -1 : 1) || (a.id < b.id ? -1 : 1));
  const bands = [];
  epochList.forEach((rel, k) => {
    const stages = [
      { slot: 0, nodes: at(k, "planner") },
      { slot: 1, nodes: at(k, "issues") },
      { slot: 2, nodes: at(k, "prs") },
      { slot: 3, nodes: at(k, "audit") },
      { slot: 4, nodes: at(k, "release") },
      { slot: 5, nodes: at(k, "draft") },
      { slot: 6, nodes: at(k, "deployed") },
    ].filter((st) => st.nodes.length);
    if (stages.length) bands.push({ epoch: k, label: rel.tag, unreleased: false, stages });
  });
  // The Unreleased issues column is topologically ordered (upstream issues
  // above their dependents) and fixed — barycenter reordering must not
  // scramble the depends_on depth order.
  const unIssues = at(-1, "issues").sort((a, b) => (a.depth || 0) - (b.depth || 0) || (a._num - b._num) || (a.id < b.id ? -1 : 1));
  const unBand = {
    epoch: -1, label: "Unreleased", unreleased: true,
    stages: [
      { slot: 0, nodes: at(-1, "drafts") },
      { slot: 1, nodes: unIssues, fixed: true },
      { slot: 2, nodes: at(-1, "prs") },
      { slot: 3, nodes: at(-1, "audit") },
    ].filter((st) => st.nodes.length),
  };
  const sort = opts && opts.sort === "desc" ? "desc" : "asc";
  const ordered = sort === "desc" ? [...bands].reverse() : bands;
  const display = unBand.stages.length
    ? (sort === "desc" ? [unBand, ...ordered] : [...ordered, unBand])
    : ordered;
  display.forEach((band, i) => { band.pos = i; });

  // Global column widths: one width per slot — the max node width in that
  // column across all bands — so stage columns align across bands. x
  // accumulates left→right over the occupied slots after the left gutter.
  const colW = new Array(7).fill(0);
  for (const n of nodes) {
    const s = slotOf[n.stage];
    if (s != null && n.w > colW[s]) colW[s] = n.w;
  }
  const colX = new Map();
  let cx = FLOW_PAD + FLOW_GUTTER_W;
  for (let s = 0; s < 7; s++) {
    if (!colW[s]) continue;
    colX.set(s, cx);
    cx += colW[s] + FLOW_RANK_GAP;
  }

  // Per-band barycenter sweep (2 passes, forward/backward): neighbors are the
  // adjacent stage columns within the same band, so planner→issue→PR rows
  // align with minimal crossings without dragging across bands.
  for (const band of display) {
    for (let pass = 0; pass < 2; pass++) {
      const order = pass === 0 ? band.stages : [...band.stages].reverse();
      for (let si = 0; si < order.length; si++) {
        const st = order[si];
        if (st.fixed) continue;
        // Index off the forward stage list: pass 1 iterates a reversed copy,
        // so `si` no longer maps to band.stages positions.
        const stIdx = band.stages.indexOf(st);
        const adj = pass === 0 ? band.stages[stIdx - 1] : band.stages[stIdx + 1];
        if (!adj) continue;
        const idx = new Map(adj.nodes.map((n, i) => [n.id, i]));
        for (const n of st.nodes) {
          let sum = 0, cnt = 0;
          for (const e of edges) {
            const other = e.from === n.id ? e.to : (e.to === n.id ? e.from : null);
            if (other != null && idx.has(other)) { sum += idx.get(other); cnt++; }
          }
          n._bary = cnt ? sum / cnt : null;
        }
        st.nodes.forEach((n, i) => { n._ord = i; });
        st.nodes.sort((a, b) => {
          if (a._bary != null && b._bary != null && a._bary !== b._bary) return a._bary - b._bary;
          if (a._bary != null && b._bary == null) return -1;
          if (a._bary == null && b._bary != null) return 1;
          return a._ord - b._ord;
        });
      }
    }
  }

  // Per-band Y assignment, columns left→right: audit and release nodes center
  // on the midpoint of the PRs fanning into them; other nodes stack on a
  // running cursor. max(bandTop, desired, cursor) keeps bands overlap-free.
  // Bands stack vertically with FLOW_BAND_GAP between them.
  let bandY = FLOW_PAD;
  for (const band of display) {
    let bottom = bandY;
    for (const st of band.stages) {
      let cursor = bandY;
      for (const n of st.nodes) {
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
        n.y = Math.max(bandY, desired, cursor);
        cursor = n.y + n.h + FLOW_LANE_GAP;
        n.x = colX.get(st.slot);
        n.rank = st.slot;
        n.lane = st.nodes.indexOf(n);
        n.pos = band.pos;
        if (n.y + n.h > bottom) bottom = n.y + n.h;
      }
    }
    band.y = bandY;
    band.h = Math.max(bottom - bandY, 0);
    bandY += band.h + FLOW_BAND_GAP;
  }

  // Edge geometry. Same-band edges keep the horizontal right-center→
  // left-center cubic bézier (flowEdgePathD). Cross-band edges (release_spine,
  // and planner_to_issue where the planner's earliest epoch precedes a
  // linked issue's later epoch) draw as vertical béziers between the lower
  // node's top edge and the upper node's bottom edge — the direction flips
  // under desc sort.
  for (const e of edges) {
    const a = nodeById.get(e.from), b = nodeById.get(e.to);
    if (a.pos !== b.pos) {
      e.vertical = true;
      if (a.pos < b.pos) {
        e.x1 = a.x + a.w / 2; e.y1 = a.y + a.h;
        e.x2 = b.x + b.w / 2; e.y2 = b.y;
      } else {
        e.x1 = a.x + a.w / 2; e.y1 = a.y;
        e.x2 = b.x + b.w / 2; e.y2 = b.y + b.h;
      }
    } else {
      e.x1 = a.x + a.w; e.y1 = a.y + a.h / 2;
      e.x2 = b.x; e.y2 = b.y + b.h / 2;
    }
  }

  // One left-gutter band label per band (issue #339): { label, unreleased,
  // y, h } — y/h span the band vertically. Each band also carries its derived
  // cost rollup (issue #872): LLM $ + Compute $ over the cards placed in it
  // at the hub's settings rates (null when rates are unavailable — the label
  // renders as before).
  const epochs = display.map((band) => {
    const e = { label: band.label, unreleased: band.unreleased, y: band.y, h: band.h, cost: null };
    let llm = 0, compute = 0, any = false, util = null;
    for (const c of cards) {
      if (cardEpoch.get(cardKey(c)) !== band.epoch) continue;
      const est = cardCostEstimate(c, costRatesCache);
      if (!est) continue;
      any = true; llm += est.llm; compute += est.compute; util = addCostUtil(util, est.util);
    }
    if (any) e.cost = { llm, compute, total: llm + compute, util };
    return e;
  });

  let width = 0, height = 0;
  for (const n of nodes) {
    if (n.x + n.w > width) width = n.x + n.w;
    if (n.y + n.h > height) height = n.y + n.h;
  }
  if (nodes.length) { width += FLOW_PAD; height += FLOW_PAD; }
  for (const n of nodes) { delete n._num; delete n._ord; delete n._bary; delete n.pos; }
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

// Flow view state (store wrapper): { repo, win, sort }. win: "5" | "10" |
// "All"; sort: "asc" | "desc" (issue #339 semver band ordering).
const flowState = { repo: "all", win: "5", sort: "asc", ...( (() => {
  const raw = store.get("flowState", null) || {};
  return raw && typeof raw === "object" ? raw : {};
})() ) };
if (typeof flowState.win !== "string" || !["5", "10", "All"].includes(flowState.win)) flowState.win = "5";
if (typeof flowState.sort !== "string" || !["asc", "desc"].includes(flowState.sort)) flowState.sort = "asc";
if (typeof flowState.repo !== "string") flowState.repo = "all";
// Issue #757: query params on a boot-time #flow?… deep link override the
// persisted state; omitted or invalid params keep the localStorage/defaults.
{
  const parsed = parseViewHash(location.hash || "");
  if (parsed.view === VIEWS.FLOW) {
    if (typeof parsed.params.repo === "string" && parsed.params.repo !== "") flowState.repo = parsed.params.repo;
    if (["5", "10", "All"].includes(parsed.params.win)) flowState.win = parsed.params.win;
    if (["asc", "desc"].includes(parsed.params.sort)) flowState.sort = parsed.params.sort;
  }
}

// flowFilterParams / saveFlowState (issue #757): one persistence + URL-sync
// path for the Flow filter state — every mutation goes through saveFlowState,
// so #flow?… mirrors the current filters via history.replaceState (no
// Back-button spam) while localStorage stays the persistence source.
function flowFilterParams() {
  return { repo: flowState.repo, win: flowState.win, sort: flowState.sort };
}
function saveFlowState() {
  store.set("flowState", flowFilterParams());
  syncViewHash(VIEWS.FLOW, flowFilterParams());
}

// applyFlowHashParams (issue #757): re-apply a same-view hashchange's query
// params (Back/Forward between filter states, edited URL) to the flow state;
// omitted params fall back to localStorage/defaults. A repo change re-fetches
// (server-side, issue #711) with the same fail-open revert as the mounted
// repo select (issue #716 review pattern); window/sort only re-render.
function applyFlowHashParams(params) {
  const raw = store.get("flowState", null) || {};
  const next = {
    repo: typeof raw.repo === "string" ? raw.repo : "all",
    win: ["5", "10", "All"].includes(raw.win) ? raw.win : "5",
    sort: ["asc", "desc"].includes(raw.sort) ? raw.sort : "asc",
  };
  if (typeof params.repo === "string" && params.repo !== "") next.repo = params.repo;
  if (["5", "10", "All"].includes(params.win)) next.win = params.win;
  if (["asc", "desc"].includes(params.sort)) next.sort = params.sort;
  if (next.repo === flowState.repo && next.win === flowState.win && next.sort === flowState.sort) return;
  const prevRepo = flowState.repo;
  const repoChanged = next.repo !== flowState.repo;
  flowState.repo = next.repo;
  flowState.win = next.win;
  flowState.sort = next.sort;
  saveFlowState();
  if (flowRepoSel) flowRepoSel.value = next.repo;
  if (flowWinSel) flowWinSel.value = next.win;
  if (flowSortSel) flowSortSel.value = next.sort;
  flowScrollToLatest = true;
  if (repoChanged) {
    void loadBoard({
      onFailOpen: () => {
        // The hash-driven repo switch failed open on the mounted Flow view,
        // so the canvas still shows the PREVIOUS repo's DAG (issue #716
        // review pattern): revert flowState/URL/select back to it (unless a
        // newer switch superseded this one) and surface the error instead of
        // leaving state/canvas diverged.
        if (flowState.repo !== next.repo) return;
        flowState.repo = prevRepo;
        saveFlowState();
        if (flowRepoSel) flowRepoSel.value = prevRepo;
        toast(`Repo switch failed — staying on the previous repo (not "${next.repo}").`, "error");
      },
    });
  } else {
    renderFlow(lastBoardData);
  }
}

// Auto-scroll-to-latest flag (issue #330): true on first render and after a
// release-window or sort change; consumed by the next renderFlow so SSE/board
// refreshes never yank the user's scroll position.
let flowScrollToLatest = true;

// flowScrollBoxToLatest: pin the flow view vertically to the newest end of
// the release stack (issue #339) — the bottom (newest release / Unreleased)
// under asc sort, the top under desc. The vertical scroller is the outer
// #flow-view box (overflow-y: auto; .flow-canvas has no height constraint,
// so it only ever scrolls horizontally). Pure-ish DOM helper; returns the
// scrollTop it applied.
function flowScrollBoxToLatest(box, sort) {
  const max = Math.max(0, (Number(box && box.scrollHeight) || 0) - (Number(box && box.clientHeight) || 0));
  const top = sort === "desc" ? 0 : max;
  box.scrollTop = top;
  return top;
}

// ── in-place render state (issue #337, mirroring #271's mountBoardChrome) ──

// Mounted-once chrome refs: the toolbar selects and the persistent
// .flow-canvas scroll container. null = chrome not mounted (first render, or
// dropped while a Card Detail occupies the pane).
let flowRepoSel = null;
let flowWinSel = null;
let flowSortSel = null;
let flowCanvasEl = null;
// Issue #722: this view's rate-limit stale-data banner (mounted by
// mountFlowChrome, toggled by board.js's syncRateLimitBanners on every
// payload). null while a Card Detail occupies the pane.
let flowRateLimitBannerEl = null;
let flowRepoOptionsKey = null; // distinct-repo list the options were last built from
// Union of repos seen across payloads while the repo= server-side filter is
// active (issue #711 review): a repo-filtered payload only carries the
// selected repo, so rebuilding the options from it alone would collapse the
// list and strand direct repo switching. Null while the repo is "all".
let flowRepoUnion = null;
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

// Status dot class from a node's status string. Deployment statuses
// (issue #498) map through the live-health vocabulary as well: healthy/
// verified pass, deploying/progressing active, degraded/failed/rolled_back
// fail.
function flowDotClass(n) {
  if (n.status === "merged" || n.status === "released") return "pass";
  if (n.status === "open" || n.status === "active" || n.status === "needs-attention") return "active";
  if (n.status === "paused") return "warn";
  if (n.status === "verified" || n.status === "healthy") return "pass";
  if (n.status === "deploying" || n.status === "progressing") return "active";
  if (n.status === "failed" || n.status === "degraded" || n.status === "rolled_back") return "fail";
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
  // LIVE pill (issues #498/#549): release nodes carrying the pill state —
  // set at most once per environment in buildFlowDAG; tone maps live
  // health, else the record status.
  if (n.live) {
    top.append(el("span", `flow-live-pill flow-live-pill-${n.live.tone}`, "LIVE"));
  }
  if (n.badge) top.append(el("span", "flow-node-badge", n.badge));
  // Issue #734: TaskStore lifecycle chip when task data is available.
  if (n.task) top.append(makeTaskStatusChip(n.task));
  node.append(top, el("div", "flow-node-title", n.title));
  node.title = `${n.title}${n.timestamp ? " · " + n.timestamp : ""}`;
  if (n.live) node.title += ` · running ${n.live.running}${n.live.environment ? " in " + n.live.environment : ""}`;
  node.onclick = () => {
    if ((n.kind === "issue" || n.kind === "pr") && n.cardKey) {
      const card = flowByKey.get(n.cardKey);
      if (card) openCardDetail(card);
    } else if (n.kind === "deployed") {
      openDeployModal(n.deployment);
    } else if (n.kind === "release") {
      if (n.url && typeof window !== "undefined" && typeof window.open === "function") window.open(n.url, "_blank");
    } else if (n.sessionId) {
      setView(VIEWS.SESSIONS);
      selectSession(n.sessionId, true);
    }
  };
  return node;
}

// flowSteppedPathD: stepped bus route for cross-column downward edges in the
// card-flow view (issue #962) — descend from the source bottom, run
// horizontally inside the vertical gap between the two rows (midpoint of the
// span), then descend into the target top, with rounded corners (quadratic
// béziers). Only edges flagged e.stepped take this route; same-column drops
// fall through to the plain vertical bézier.
function flowSteppedPathD(e) {
  const my = (e.y1 + e.y2) / 2;
  const dir = e.x2 > e.x1 ? 1 : -1;
  const r = Math.min(10, Math.abs(e.x2 - e.x1) / 2, (e.y2 - e.y1) / 2);
  return `M ${e.x1} ${e.y1} L ${e.x1} ${my - r} Q ${e.x1} ${my} ${e.x1 + dir * r} ${my}`
    + ` L ${e.x2 - dir * r} ${my} Q ${e.x2} ${my} ${e.x2} ${my + r} L ${e.x2} ${e.y2}`;
}

// flowEdgePathD: cubic bézier built from the endpoints precomputed by
// buildFlowDAG — deterministic, never measured from the DOM. Same-band edges
// run source right-center → target left-center (M x1 y1 C mx y1, mx y2,
// x2 y2); cross-band edges (e.vertical, issue #339) run between the lower
// node's top edge and the upper node's bottom edge with vertical control
// handles. Card-flow cross-column round edges (e.stepped, issue #962) route
// as a stepped bus through the row gap instead; repo-wide flow edges never
// carry the flag, so buildFlowDAG rendering is unchanged.
function flowEdgePathD(e) {
  if (e.stepped && e.y2 > e.y1 && Math.abs(e.x2 - e.x1) >= 1) return flowSteppedPathD(e);
  if (e.vertical) {
    const my = (e.y1 + e.y2) / 2;
    return `M ${e.x1} ${e.y1} C ${e.x1} ${my}, ${e.x2} ${my}, ${e.x2} ${e.y2}`;
  }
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
// #337, mirroring mountBoardChrome): the .board-head toolbar with the repo,
// release-window, and semver-sort selects (change handlers wired once) and the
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
  // "all" resolves to the most recently active repo. Changing the repo
  // re-fetches (repo= is a server-side filter, issue #711); changing the
  // window/sort selects re-renders without a refetch.
  flowRepoSel.onchange = () => {
    const prevRepo = flowState.repo;
    const nextRepo = flowRepoSel.value;
    flowState.repo = nextRepo;
    saveFlowState();
    void loadBoard({
      onFailOpen: () => {
        // Issue #716 review: the repo-switch fetch failed open on a mounted
        // Flow view, so the canvas still shows the PREVIOUS repo's DAG.
        // Revert the select and flowState back to it (unless a newer switch
        // superseded this one) and surface the error instead of leaving
        // select/state/canvas diverged.
        if (flowState.repo !== nextRepo) return;
        flowState.repo = prevRepo;
        saveFlowState();
        if (flowRepoSel) flowRepoSel.value = prevRepo;
        toast(`Repo switch failed — staying on the previous repo (not "${nextRepo}").`, "error");
      },
    });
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
    saveFlowState();
    flowScrollToLatest = true; // new window → guide the eye to the newest edge
    renderFlow(lastBoardData);
  };
  winWrap.append(flowWinSel);
  const sortWrap = el("label", "board-filter-item");
  sortWrap.append(el("span", "board-filter-label", "Sort"));
  flowSortSel = el("select", "board-filter-sort");
  for (const [value, label] of [["asc", "Semver (old → new)"], ["desc", "Semver (new → old)"]]) {
    const o = el("option", null, label); o.value = value; flowSortSel.append(o);
  }
  flowSortSel.value = flowState.sort;
  flowSortSel.onchange = () => {
    flowState.sort = flowSortSel.value;
    saveFlowState();
    flowScrollToLatest = true; // new stack order → land on the newest end
    renderFlow(lastBoardData);
  };
  sortWrap.append(flowSortSel);
  filters.append(repoWrap, winWrap, sortWrap);
  head.append(filters);
  box.append(head);
  // Issue #722: persistent rate-limit stale-data banner between the toolbar
  // and the canvas (hidden until the latest payload carries a future
  // rate_limited_until; board.js's syncRateLimitBanners toggles it).
  flowRateLimitBannerEl = el("div", "board-ratelimit-banner");
  flowRateLimitBannerEl.hidden = true;
  box.append(flowRateLimitBannerEl);
  flowCanvasEl = el("div", "flow-canvas");
  box.append(flowCanvasEl);
}

// dropFlowChrome forgets the mounted chrome so the next renderFlow remounts
// it cleanly (called when a Card Detail occupies the pane, mirroring
// renderBoard's boardCardsContainer = null on the detail path).
function dropFlowChrome() {
  flowRepoSel = null;
  flowWinSel = null;
  flowSortSel = null;
  flowCanvasEl = null;
  flowRateLimitBannerEl = null;
  flowRepoOptionsKey = null;
  flowDagSig = null;
  flowEmptyMsg = null;
}

// syncFlowChrome syncs the mounted toolbar to a fresh payload in place:
// rebuilds the repo <option> list only when the distinct repo set changes,
// restores the resolved repo value, and syncs the window/sort selects. Returns the
// RESOLVED repo (the one buildFlowDAG must render for), never the select's
// fallback-display value — the DAG and the select must both track
// flowState.repo. Never replaces the select DOM instances. Issue #750:
// when the payload carries the hub's authoritative data.repos list, the
// options come straight from it; older hubs keep the card-derived +
// flowRepoUnion fallback.
function syncFlowChrome(allCards, data) {
  const payloadRepos = distinctBoardRepos(allCards);
  const listedRepos = boardPayloadRepos(data);
  let repos = listedRepos || payloadRepos;
  // Repo-drop guard (issue #271/#280, mirrored from the board): drop a
  // selected repo only when a NON-EMPTY repo list arrives without it. A
  // transient empty payload (hub board cache rebuild) must not reset
  // flowState.repo nor persist a reset. With data.repos present (issue
  // #750) the list is the hub's complete one, so a repo-filtered page
  // cannot trip the guard.
  if (flowState.repo !== "all" && repos.length && !repos.includes(flowState.repo)) {
    flowState.repo = "all";
    saveFlowState();
  }
  // Issue #711 review (older-hub fallback): repo= is server-side, so a
  // payload without data.repos only carries the selected repo — rebuild the
  // options from the union of repos seen across payloads so the user can jump
  // directly between repos instead of routing through "All repos" (mirrored
  // from the board's repo select).
  if (!listedRepos) {
    if (flowState.repo !== "all") {
      if (!flowRepoUnion) flowRepoUnion = new Set();
      for (const r of repos) flowRepoUnion.add(r);
      flowRepoUnion.add(flowState.repo);
      repos = [...flowRepoUnion].sort();
    } else {
      flowRepoUnion = new Set(repos);
    }
  }
  const repo = flowResolveRepo(allCards, flowState.repo);
  // A selected repo missing from the payload (transient empty set) stays as a
  // disabled "(missing)" option so the select never silently resets itself.
  // The union above always retains the selection, so its option carries the
  // "(missing)" marker and is disabled (issue #271/#343).
  const missing = flowState.repo !== "all" && !(listedRepos || payloadRepos).includes(flowState.repo);
  const value = missing ? flowState.repo : (repos.includes(repo) ? repo : (repos.length ? repos[0] : "all"));
  const key = repos.join("\u0000") + (missing ? `\u0000${flowState.repo}` : "");
  if (key !== flowRepoOptionsKey) {
    flowRepoOptionsKey = key;
    flowRepoSel.textContent = "";
    for (const v of ["all", ...repos]) {
      const isMissing = missing && v === flowState.repo;
      const o = el("option", null, v === "all" ? "All repos" : (isMissing ? `${v} (missing)` : v));
      o.value = v;
      if (isMissing) o.disabled = true;
      flowRepoSel.append(o);
    }
  }
  if (flowRepoSel.value !== value) flowRepoSel.value = value;
  if (flowWinSel.value !== flowState.win) flowWinSel.value = flowState.win;
  if (flowSortSel.value !== flowState.sort) flowSortSel.value = flowState.sort;
  return repo;
}

// flowDeploySig: the deployment-overlay part of a node's DAG-signature
// entry (issue #498): the LIVE pill state and the full deployment summary
// identity — a record edit or a live health/replicas/version update flips
// the signature and repaints in place, while an unchanged payload keeps the
// no-op repaint contract (issue #337).
function flowDeploySig(n) {
  if (n.live) return `live:${n.live.tone}:${n.live.running}:${n.live.environment}:${n.live.live ? 1 : 0}`;
  const d = n.deployment;
  if (!d) return "";
  const checks = Array.isArray(d.checks) ? d.checks.length : 0;
  return `dep:${d.status || ""}:${d.version || ""}:${d.health || ""}:${d.ready_replicas || 0}/${d.desired_replicas || 0}:${checks}:${d.run_url || ""}:${d.helm_revision || 0}:${d.observed_at || ""}:${d.updated_at || ""}`;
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
    .map((n) => `${n.id}|${n.kind}|${n.x},${n.y},${n.w},${n.h}|${n.status}|${n.label}|${n.title}|${n.timestamp}|${n.badge}|${n.sessionId}|${n.url}|${flowDeploySig(n)}|${n.task ? `${n.task.id}:${n.task.status}` : ""}`)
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
    const cards = data && Array.isArray(data.cards) ? data.cards : [];
    // Issue #357 transient-empty guard (mirrors renderBoard): an empty card
    // set is the hub board cache rebuilding, not the card vanishing — keep
    // the detail open and repaint it from the remembered card. Only a
    // non-empty payload lacking the open card falls back to the canvas.
    const card = findBoardCardByHash(boardDetailKey) || (cards.length === 0 ? boardDetailCard : null);
    if (!card) {
      // The open card no longer exists in the payload: fall back to canvas.
      boardDetailOpen = false; boardDetailKey = null; boardDetailCard = null;
      if ((location.hash || "").startsWith("#task/")) location.hash = "";
    } else {
      // The detail replaces the whole pane: drop the mounted chrome so it
      // remounts cleanly when the detail closes (mirrors renderBoard).
      boardDetailCard = card;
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
  const repo = syncFlowChrome(allCards, data);
  // Issue #722: sync the rate-limit stale-data banner before any early
  // return below — a skipped (unchanged) DAG repaint must still hide the
  // banner once a later payload clears rate_limited_until.
  syncRateLimitBanners(data);

  if (!allCards.length) {
    flowDagSig = null;
    if (flowEmptyMsg !== "No board cards yet.") {
      flowEmptyMsg = "No board cards yet.";
      flowCanvasEl.textContent = "";
      flowCanvasEl.append(el("div", "board-empty", flowEmptyMsg));
    }
    return;
  }
  const dag = buildFlowDAG(data, repo, { releaseWindow: flowWinLimit(flowState.win), sort: flowState.sort });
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
  // Thin grey divider in the gutter between each pair of adjacent bands
  // (issue #359): centered in the FLOW_BAND_GAP between consecutive epochs.
  // Appended before the edge SVG so release_spine connectors and node cards
  // stay painted above the line.
  for (let i = 0; i + 1 < dag.epochs.length; i++) {
    const a = dag.epochs[i], b = dag.epochs[i + 1];
    const divider = el("div", "flow-band-divider");
    divider.style.top = `${a.y + a.h + (b.y - (a.y + a.h)) / 2}px`;
    stage.append(divider);
  }
  const { svg: edgeSvg, paths: edgePaths } = flowEdgesSvg(dag);
  stage.append(edgeSvg);
  for (const h of dag.epochs) {
    const s = el("span", "flow-epoch" + (h.unreleased ? " flow-epoch-unreleased" : ""), h.label);
    // Derived per-release cost rollup (issue #872): a second line under the
    // band label (LLM $ / Compute $ at the #settings rates), plus a tooltip.
    if (h.cost) {
      s.textContent = "";
      s.append(el("span", "flow-epoch-label", h.label), el("span", "flow-epoch-cost", `~${fmtCost(h.cost.total)} · LLM ${fmtCost(h.cost.llm)} / C ${fmtCost(h.cost.compute)}`));
      s.title = `Estimated cost — LLM ${fmtCost(h.cost.llm)} · Compute ${fmtCost(h.cost.compute)} (rates from #settings)`
        + (costUtilTitle(h.cost) ? `; ${costUtilTitle(h.cost)}` : "");
    }
    s.style.top = `${h.y}px`;
    s.style.height = `${Math.max(h.h, 18)}px`;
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
  // Auto-scroll to latest (issue #330/#339): initial render and window/sort
  // changes land the user on the newest release / Unreleased end of the band
  // stack (bottom for asc, top for desc).
  if (flowScrollToLatest) { flowScrollBoxToLatest(box, flowState.sort); flowScrollToLatest = false; }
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
// ── deployment detail drawer (issue #498) ──
// Clicking a deployed-stage node opens the shared #deploy-modal: the
// environment, running version vs the deployed tag, helm revision, the CI
// run link, the smoke-check breakdown, the live readiness, and — when the
// k8s-events surface is enabled — a quick-filter link into the events modal
// scoped to the workload's namespace/object. All data comes from the board
// payload's deployment summary; no extra fetch.

if (typeof MODAL_PANEL_IDS !== "undefined" && !MODAL_PANEL_IDS.includes("deploy-modal")) {
  MODAL_PANEL_IDS.push("deploy-modal");
}

// renderDeployModal(d): fill #deploy-modal-title/-body from one deployment
// summary (a boardData.deployments entry). textContent throughout — no HTML
// interpolation; the run link and events link are the only anchors.
function renderDeployModal(d) {
  const body = $("#deploy-modal-body");
  if (!body || !d || typeof d !== "object") return;
  body.replaceChildren();
  const tag = String(d.tag || "").trim();
  const env = String(d.environment || "").trim();
  const running = String(d.version || d.image_tag || "").trim();
  const title = $("#deploy-modal-title");
  if (title) title.textContent = `deployment · ${tag || running || env || "—"}`;
  const head = el("div", "deploy-detail-head");
  head.append(el("span", "deploy-detail-env", env || "(unknown environment)"));
  head.append(el("span", `flow-live-pill flow-live-pill-${flowDeployTone(d)}`, String(d.health || d.status || "unknown")));
  body.append(head);
  const grid = el("div", "deploy-detail-grid");
  const row = (k, v) => { grid.append(el("span", "deploy-detail-key", k), el("span", "deploy-detail-val", v)); };
  row("tag", tag || "—");
  row("running", running || "—");
  if (Number(d.helm_revision) > 0) row("helm revision", `rev ${d.helm_revision}`);
  body.append(grid);
  // run_url is CI-supplied (POST /internal/deployments) and only validated
  // for presence; restrict the anchor to http(s) so a javascript:/data: URL
  // can never become a clickable script-execution link in the drawer.
  const ciRunURL = String(d.run_url || "").trim();
  if (/^https?:\/\//i.test(ciRunURL)) {
    const run = el("a", "deploy-detail-run", "CI run ↗");
    run.href = ciRunURL;
    run.target = "_blank";
    run.rel = "noopener";
    body.append(run);
  }
  const checks = Array.isArray(d.checks) ? d.checks.filter((c) => c && typeof c === "object") : [];
  if (checks.length) {
    const box = el("div", "deploy-detail-checks");
    box.append(el("div", "deploy-detail-sub", "smoke checks"));
    // Newest-first summaries keep the checks oldest-first in the payload;
    // the drawer shows the most recent 10 so a long history stays legible.
    for (const chk of checks.slice(-10)) {
      const line = el("div", "deploy-check" + (chk.ok ? " ok" : " bad"));
      line.append(el("span", "deploy-check-mark", chk.ok ? "✓" : "✗"), el("span", "deploy-check-name", String(chk.name || "")));
      if (Number(chk.duration_ms) > 0) line.append(el("span", "deploy-check-dur", fmtDur(Number(chk.duration_ms))));
      if (chk.message) line.append(el("span", "deploy-check-msg", oneLine(chk.message, 120)));
      box.append(line);
    }
    body.append(box);
  }
  if (flowDeployIsLive(d)) {
    const ready = Number(d.ready_replicas) || 0;
    const desired = Number(d.desired_replicas) || 0;
    const obj = [d.namespace, d.kind && d.name ? `${d.kind}/${d.name}` : ""].filter(Boolean).join(" ");
    const bits = [obj, `${ready}/${desired} ready`, String(d.health || "")].filter(Boolean);
    if (d.message) bits.push(oneLine(String(d.message), 120));
    body.append(el("div", "deploy-detail-live", bits.join(" · ")));
  }
  // Quick-filter into the events modal, scoped to the workload — only when
  // the surface is enabled and the summary carries the live object identity.
  // The backend object filter is family-aware ("<name>" plus "<name>-<hash>"
  // Pods/ReplicaSets), so this view does cover rollout-failure events. If the
  // deploy namespace isn't in --k8s-event-namespaces the surface simply has
  // no events for it.
  if (typeof k8sEvents !== "undefined" && k8sEvents.enabled && d.namespace && d.name) {
    const link = el("a", "deploy-detail-events", `Kubernetes events for ${d.namespace}/${d.kind || "workload"}/${d.name}`);
    link.onclick = () => {
      dismissModal();
      openK8sEventsModal({ namespace: String(d.namespace), object: String(d.name) });
    };
    body.append(link);
  }
}

function openDeployModal(d) {
  renderDeployModal(d);
  showOnlyModal("deploy-modal");
}

const flowDeployCloseBtn = $("#deploy-modal-close");
if (flowDeployCloseBtn) flowDeployCloseBtn.onclick = () => dismissModal();

// ──────────────────────────────────────────────── Card Detail: Flow tab (issue #956)

// buildCardFlowDAG(card, jobs, boardData) — pure, DOM-free stacked-rounds
// execution DAG for ONE card: the Plan → Issue → Solve → CI/Review rounds →
// Merge → Release journey with the review ↔ fix iteration loop and
// escalation signals made visible (the card-level sibling of buildFlowDAG's
// repo-wide layered DAG). Jobs are JobStore ledger rows (GET
// /api/tasks/{id}/jobs, cached in jobsByTask); rounds group ci/review/fix
// rows and review/suggest sessions by external_ref.head_sha (fixes whose
// recorded produced sha differs from their trigger round's sha re-bucket
// onto that trigger round — issue #962), falling back cleanly to
// card.sessions (started_at ordering) for pre-JobStore cards — an
// empty/absent jobs list must never crash the builder. One shared
// 3-column grid (planner/Issue/Solve, CI/Review/Fix, PR/Main Build/Release)
// keeps origin, round, and exit rows aligned; a row extends into a 4th
// column only for the Deploy chain. Nodes:
// blocked_by / planner / issue / solve / ci / review / fix / pr /
// main_build / release / deploy; edge kinds: depends_on, fork_lineage,
// planner_to_issue, solve_dispatch, round_fanout, review_to_fix, ci_to_fix,
// loop_back (the stepped wrap from a round's Fix into the next round's
// CI + Review row), exit. Returns { nodes, edges, rounds, width, height }
// with finite, non-overlapping coordinates (the renderer draws one SVG
// connector per edge via flowEdgesSvg and positions node cards at x/y).
const CF_NODE_W = 180;
const CF_NODE_H = 40;
const CF_GAP_X = 56;
const CF_GAP_Y = 42;
const CF_PAD = 10;

// cfModelOf: the session's pi model id with any provider prefix stripped
// (model_config.modelId can arrive as "provider/model") — subtitles show the
// short name (issue #962).
const cfModelOf = (s) => {
  const mc = s && typeof s.model_config === "object" && s.model_config ? s.model_config : null;
  const id = mc ? String(mc.modelId || "").trim() : "";
  const i = id.lastIndexOf("/");
  return i >= 0 ? id.slice(i + 1).trim() : id;
};

// cfShortSha: git-style 7-char abbreviation; empty stays empty.
const cfShortSha = (sha) => String(sha || "").trim().slice(0, 7);

// cfTimeShort: compact UTC "MM-DD HH:MM" for subtitle timestamps.
const cfTimeShort = (iso) => {
  const t = Date.parse(String(iso || ""));
  return Number.isFinite(t) ? new Date(t).toISOString().slice(5, 16).replace("T", " ") : "";
};

// cfRangeDuration: human duration between two ISO timestamps; "" when either
// end is missing or non-ascending (graceful degradation for pre-JobStore /
// running records).
const cfRangeDuration = (aRaw, bRaw) => {
  const a = Date.parse(String(aRaw || ""));
  const b = Date.parse(String(bRaw || ""));
  if (!Number.isFinite(a) || !Number.isFinite(b) || b <= a) return "";
  const secs = Math.round((b - a) / 1000);
  const m = Math.floor(secs / 60);
  return m > 0 ? `${m}m ${secs % 60}s` : `${secs}s`;
};

const cfSessionDuration = (s) => cfRangeDuration(s && s.started_at, s && s.ended_at);
const cfJobDuration = (j) => cfRangeDuration(j && j.started_at, j && j.ended_at);

// cfExecBits: the execution-metadata subtitle shared by Solve/Fix nodes —
// short head SHA · duration · short model name (· job conclusion for Fix).
// Every bit drops when its source field is missing, so pre-JobStore / no
// -model records degrade to fewer (or no) chips rather than junk.
const cfExecBits = (s, j, withConclusion) => {
  const ref = (j && j.external_ref) || {};
  const bits = [
    cfShortSha((s && s.head_sha) || ref.head_sha),
    cfSessionDuration(s) || cfJobDuration(j),
    cfModelOf(s),
  ];
  if (withConclusion) bits.push(String((j && j.conclusion) || ""));
  return bits.filter(Boolean);
};

// Escalation annotations from a session's hub metadata (needs-attention,
// egress denial / escalation grant refs) — appended to the node's callouts.
function cfSessionEscalations(s) {
  const out = [];
  if (!s) return out;
  if (String(s.status || "") === "needs-attention") out.push("needs-attention");
  const ref = String(s.last_egress_escalation_ref || "").trim();
  if (ref) out.push(`egress escalation: ${ref}`);
  else if (s.egress_denied) out.push(`egress denied: ${String(s.egress_denied_host || "").trim() || "host"}`);
  return out;
}

function buildCardFlowDAG(card, jobs, boardData) {
  const sessions = (card && Array.isArray(card.sessions) ? card.sessions : []).filter((s) => s && !s.archived);
  const jobRows = (Array.isArray(jobs) ? jobs : []).filter((j) => j && typeof j === "object");
  const nodes = [];
  const nodeById = new Map();
  const placed = []; // { node, col, row } — coordinates assigned at the end
  const addNode = (n) => {
    if (!n || nodeById.has(n.id)) return null;
    n.w = CF_NODE_W;
    n.h = CF_NODE_H;
    n.escalations = Array.isArray(n.escalations) ? n.escalations : [];
    nodes.push(n);
    nodeById.set(n.id, n);
    return n;
  };
  const put = (node, col, row) => {
    if (node) placed.push({ node, col, row });
    return node;
  };
  const edges = [];
  const edgeSeen = new Set();
  const addEdge = (from, to, kind) => {
    if (!from || !to || !nodeById.has(from) || !nodeById.has(to) || from === to) return;
    const id = `${kind}:${from}->${to}`;
    if (edgeSeen.has(id)) return;
    edgeSeen.add(id);
    edges.push({ id, from, to, kind });
  };

  // ── origin lane: upstream blocked_by deps + planner sessions (forked_from
  // lineage preserved) → Issue #N → Solve (write-branch session / solve job). ──
  const blocked = (typeof boardBlockedByNumbers === "function" ? boardBlockedByNumbers(card) : []) || [];
  const planners = (typeof plannerSessionsOfCard === "function" ? plannerSessionsOfCard(card) : [])
    .slice()
    .sort((a, b) => String(a.started_at || "").localeCompare(String(b.started_at || "")));
  const issueN = (typeof boardIssueNumber === "function" ? boardIssueNumber(card) : 0) || 0;
  const issueId = issueN > 0 ? `issue:${issueN}` : "";
  // One shared 3-column grid (issue #962): planner | Issue | Solve on the
  // origin row, cols 0–2 — the same columns every round (CI | Review | Fix)
  // and the exit lane (PR | Main Build | Release) use. One row per blocked_by
  // and per planner (re-planned cards carry several), all in col 0 without
  // widening the grid; the origin row is simply the last of those rows — so a
  // card with zero planner sessions shares the origin row with its final
  // blocked_by node instead of leaving it a row of its own.
  const originRows = Math.max(blocked.length + planners.length, 1);
  const originRow = originRows - 1;
  blocked.forEach((n, i) => {
    put(addNode({
      id: `blocked:${n}`, kind: "blocked_by", label: `Issue #${n}`,
      title: `Upstream dependency #${n}`, status: "open", timestamp: "", sessionId: null,
      url: `https://github.com/${String((card && card.repo) || "")}/issues/${n}`,
    }), 0, i);
  });
  planners.forEach((s, i) => {
    const sid = String(s.session_id || "").trim();
    if (!sid) return;
    put(addNode({
      id: `planner:${sid}`, kind: "planner", label: "planner",
      title: String(s.session_name || "").trim() || "Planner session",
      status: String(s.status || ""), timestamp: String(s.started_at || "").trim(),
      sessionId: sid, url: "", escalations: cfSessionEscalations(s),
    }), 0, originRows - planners.length + i);
  });
  for (const s of planners) {
    const sid = String(s.session_id || "").trim();
    const ff = String(s.forked_from || "").trim();
    if (sid && ff && ff !== sid) addEdge(`planner:${ff}`, `planner:${sid}`, "fork_lineage");
  }
  if (issueId) {
    const issue = (card.issue && Number(card.issue.number) > 0) ? card.issue : { number: issueN, title: "" };
    put(addNode({
      id: issueId, kind: "issue", label: `Issue #${issueN}`,
      title: String(issue.title || "").trim() || `Issue #${issueN}`,
      status: String(issue.state || "open"), timestamp: String(issue.updated_at || issue.closed_at || "").trim(),
      sessionId: null, url: String(issue.html_url || "").trim(),
    }), 1, originRow);
    for (const b of blocked) addEdge(`blocked:${b}`, issueId, "depends_on");
    for (const s of planners) {
      const sid = String(s.session_id || "").trim();
      if (sid) addEdge(`planner:${sid}`, issueId, "planner_to_issue");
    }
  }
  // The Solve node targets the LATEST write-branch session + solve job, but
  // neither input is reliably ascending: the hub sorts card.sessions by
  // updated_at DESC (board_cards.go, like handleListSessions) and the
  // repo-window jobs fill is newest-first while the exact per-task read is
  // created_at ASC. Sort both ascending before the [length - 1] pick so a
  // re-solved card never renders its oldest round (review finding).
  const solveSessions = sessions.filter((s) => String(s.session_kind || "") === "write-branch")
    .sort((a, b) => String((a && a.started_at) || "").localeCompare(String((b && b.started_at) || "")));
  const solveJobs = jobRows.filter((j) => String(j.kind || "") === "solve")
    .sort((a, b) => String((a && a.created_at) || "").localeCompare(String((b && b.created_at) || "")));
  let solveNode = null;
  if (solveSessions.length || solveJobs.length) {
    const s = solveSessions[solveSessions.length - 1];
    const j = solveJobs[solveJobs.length - 1];
    const ref = (j && j.external_ref) || {};
    // Subtitle = execution metadata, not the (title-restating) session name
    // (issue #962): short head SHA · duration · short model name.
    const bits = cfExecBits(s, j, false);
    solveNode = addNode({
      id: "solve", kind: "solve", label: "Solve",
      title: bits.join(" · ") || "Solve run",
      status: String((j && j.status) || (s && s.status) || ""),
      timestamp: String((j && j.created_at) || (s && s.started_at) || ""),
      sessionId: String((s && s.session_id) || (j && j.session_id) || "") || null,
      url: String(ref.url || "").trim(),
      escalations: cfSessionEscalations(s),
    });
    put(solveNode, 2, originRow);
  }
  const originEntry = solveNode ? solveNode.id : (issueId || (planners.length ? `planner:${planners[planners.length - 1].session_id}` : ""));
  if (solveNode && !issueId) for (const s of planners) addEdge(`planner:${String(s.session_id || "").trim()}`, "solve", "solve_dispatch");
  if (solveNode && issueId) addEdge(issueId, "solve", "solve_dispatch");

  // ── iteration rounds: ci/review/fix jobs + review/suggest sessions grouped
  // by head_sha (missing sha: each item its own round), ordered by first
  // timestamp. Within a round, CI + Review fan out in parallel from the
  // round's commit; Fix follows a non-approving review or failed CI; between
  // rounds a loop-back edge wraps from the round's tail into the next
  // round's CI + Review row. ──
  const roundItems = [];
  for (const j of jobRows) {
    const k = String(j.kind || "");
    if (k !== "ci" && k !== "review" && k !== "fix") continue;
    const ref = j.external_ref || {};
    roundItems.push({
      src: "job", kind: k, ts: String(j.created_at || j.updated_at || ""),
      sha: String(ref.head_sha || "").trim(), job: j,
    });
  }
  for (const s of sessions) {
    const k = String(s.session_kind || "");
    if (k !== "review" && k !== "suggest") continue;
    roundItems.push({
      src: "session", kind: k === "suggest" ? "fix" : "review",
      ts: String(s.started_at || s.updated_at || ""),
      sha: String(s.head_sha || "").trim(), session: s,
    });
  }
  roundItems.sort((a, b) => (a.ts === b.ts ? 0 : (a.ts < b.ts ? -1 : 1)));
  const groups = [];
  const groupByKey = new Map();
  for (const it of roundItems) {
    const key = it.sha || `nosha:${it.src}:${it.src === "job" ? String(it.job.id || "") : String(it.session.session_id || "")}`;
    if (!groupByKey.has(key)) {
      groupByKey.set(key, { items: [], sha: it.sha, ts: it.ts });
      groups.push(groupByKey.get(key));
    }
    groupByKey.get(key).items.push(it);
  }
  // Re-bucket fixes onto the round they responded to (issue #962, seen on
  // PR #957): a fix records the head_sha it PRODUCED (its head advances when
  // it pushes), so pure sha grouping lands a trailing fix beside the review
  // of that produced sha — an approving round rendering a phantom Fix. Walk
  // the chronological groups tracking the last round whose review verdict is
  // non-APPROVE (or whose CI failed) — the trigger round — and move a fix
  // whose recorded sha differs from the trigger's sha into the trigger
  // round. A fix that already records the responded-to sha (equal to the
  // trigger's) keeps bucketing as before.
  const groupFailed = (g) => g.items.some((it) => {
    if (it.kind === "review" && it.src === "session") {
      const v = String((it.session && it.session.verdict) || "").trim();
      return v !== "" && v !== "APPROVE";
    }
    if (it.kind === "ci" && it.src === "job") {
      const status = String((it.job && it.job.status) || "");
      const concl = String((it.job && it.job.conclusion) || "");
      return status === "failed" || FAILING_CHECK_CONCLUSIONS.has(concl);
    }
    return false;
  });
  let triggerGroup = null;
  for (const g of groups) {
    // Update the trigger from this group's own verdicts first: a fix sitting
    // in the same sha group as its triggering review stays put.
    if (groupFailed(g)) triggerGroup = g;
    if (triggerGroup && g !== triggerGroup) {
      const moved = g.items.filter((it) => it.kind === "fix" && it.sha && it.sha !== triggerGroup.sha);
      if (moved.length) {
        const movedSet = new Set(moved);
        g.items = g.items.filter((it) => !movedSet.has(it));
        triggerGroup.items.push(...moved);
      }
    }
  }
  const keptGroups = groups.filter((g) => g.items.length);
  // Fix-job run ids first: a review session sharing one is fix-triggered.
  const fixRunIds = new Set();
  for (const it of roundItems) {
    if (it.kind === "fix" && it.src === "job") {
      const rid = String(((it.job || {}).external_ref || {}).run_id || "").trim();
      if (rid) fixRunIds.add(rid);
    }
  }
  let firstReviewModel = ""; // the baseline review model across rounds
  const rounds = [];
  const roundTails = []; // last node of each round — feeds loop-back/exit edges
  keptGroups.forEach((g, gi) => {
    const label = `R${gi + 1}`;
    const row = originRow + 1 + gi;
    const byKind = { ci: [], review: [], fix: [] };
    for (const it of g.items) byKind[it.kind].push(it);
    const rn = { ci: null, review: null, fix: null };
    if (byKind.ci.length) {
      const latest = byKind.ci[byKind.ci.length - 1];
      const ref = (latest.job && latest.job.external_ref) || {};
      let attempt = 0;
      for (const it of byKind.ci) attempt = Math.max(attempt, Number(((it.job || {}).external_ref || {}).attempt) || 1);
      rn.ci = addNode({
        id: `ci:${label}`, kind: "ci", round: label, label: "CI",
        title: String(latest.job.conclusion || latest.job.status || "run"),
        status: String(latest.job.status || ""), conclusion: String(latest.job.conclusion || ""),
        timestamp: String(latest.job.created_at || ""),
        sessionId: String(latest.job.session_id || "") || null,
        url: String(ref.url || "").trim(),
        badge: attempt > 1 ? `attempt ${attempt}` : (byKind.ci.length > 1 ? `×${byKind.ci.length}` : ""),
      });
      put(rn.ci, 0, row);
    }
    const revSessions = byKind.review.filter((it) => it.src === "session").map((it) => it.session);
    const revJobs = byKind.review.filter((it) => it.src === "job").map((it) => it.job);
    const revJob = revJobs.length ? revJobs[revJobs.length - 1] : null;
    if (revSessions.length || revJob) {
      const s = revSessions[revSessions.length - 1] || null;
      const verdict = String((s && s.verdict) || "").trim();
      const model = cfModelOf(s);
      const dur = cfSessionDuration(s);
      const bits = [];
      if (model) bits.push(model);
      if (dur) bits.push(dur);
      if (revJob && revJob.conclusion) bits.push(String(revJob.conclusion));
      const escalations = cfSessionEscalations(s);
      let escalated = false;
      if (model) {
        if (!firstReviewModel) firstReviewModel = model;
        else if (model !== firstReviewModel) { escalated = true; escalations.push(`escalated → ${model}`); }
      }
      if (s && fixRunIds.has(String(s.run_id || "").trim())) escalations.push("fix-triggered review");
      rn.review = addNode({
        id: `review:${label}`, kind: "review", round: label, label: "Review",
        title: `${verdict || "reviewed"}${bits.length ? " · " + bits.join(" · ") : ""}`,
        status: verdict || String((s && s.status) || (revJob && revJob.status) || ""),
        timestamp: String((s && s.started_at) || (revJob && revJob.created_at) || ""),
        sessionId: String((s && s.session_id) || "") || null,
        url: String(((revJob && revJob.external_ref) || {}).url || "").trim(),
        verdict, model, escalated, escalations,
      });
      put(rn.review, 1, row);
    }
    const fixJobs = byKind.fix.filter((it) => it.src === "job").map((it) => it.job);
    const fixSessions = byKind.fix.filter((it) => it.src === "session").map((it) => it.session);
    if (fixJobs.length || fixSessions.length) {
      const s = fixSessions[fixSessions.length - 1] || null;
      const j = fixJobs[fixJobs.length - 1] || null;
      const model = cfModelOf(s);
      const escalations = cfSessionEscalations(s);
      let escalated = false;
      if (model && firstReviewModel && model !== firstReviewModel) { escalated = true; escalations.push(`escalated → ${model}`); }
      // Subtitle = execution metadata (issue #962): short head SHA ·
      // duration · short model · job conclusion.
      const bits = cfExecBits(s, j, true);
      rn.fix = addNode({
        id: `fix:${label}`, kind: "fix", round: label, label: "Fix",
        title: bits.join(" · ") || "fix run",
        status: String((s && s.status) || (j && j.status) || ""),
        conclusion: String((j && j.conclusion) || ""),
        timestamp: String((j && j.created_at) || (s && s.started_at) || ""),
        sessionId: String((s && s.session_id) || (j && j.session_id) || "") || null,
        url: String(((j && j.external_ref) || {}).url || "").trim(),
        model, escalated, escalations,
      });
      put(rn.fix, 2, row);
    }
    // Round edges: fan out from Solve (round 1) or loop back from the
    // previous round's tail; a non-approving review or failed CI pulls in
    // the round's Fix.
    const roundSrc = gi === 0 ? originEntry : roundTails[gi - 1];
    const kind = gi === 0 ? "round_fanout" : "loop_back";
    if (roundSrc) {
      if (rn.ci) addEdge(roundSrc, rn.ci.id, kind);
      if (rn.review) addEdge(roundSrc, rn.review.id, kind);
    }
    if (rn.review && rn.fix && rn.review.verdict && rn.review.verdict !== "APPROVE") {
      addEdge(rn.review.id, rn.fix.id, "review_to_fix");
    }
    if (rn.ci && rn.fix) {
      const concl = String(rn.ci.conclusion || "");
      if (rn.ci.status === "failed" || FAILING_CHECK_CONCLUSIONS.has(concl)) addEdge(rn.ci.id, rn.fix.id, "ci_to_fix");
    }
    // An approving round's tail is never a Fix (issue #962): loop-back and
    // exit edges must leave the round's CI/Review, not a fix beside the
    // approving review.
    const approving = rn.review && rn.review.verdict === "APPROVE";
    const tail = approving ? (rn.review || rn.ci) : (rn.fix || rn.review || rn.ci);
    if (tail) roundTails.push(tail.id);
    rounds.push({ label, row, y: 0, h: CF_NODE_H });
  });

  // ── exit lane: PR Merged (or the current open/policy state) → Main Build
  // → Release → Deploy (matched from boardData.deployments[repo]). ──
  const exitRow = originRow + 1 + rounds.length;
  let exitPrev = roundTails.length ? roundTails[roundTails.length - 1] : originEntry;
  const prN = (typeof boardPRNumber === "function" ? boardPRNumber(card) : 0) || 0;
  if (prN > 0) {
    const pr = (card.pr && Number(card.pr.number) > 0) ? card.pr : { number: prN, merged: false, state: "open" };
    const merged = !!pr.merged;
    const needsHuman = (typeof cardLabels === "function" ? cardLabels(card) : []).some((l) => String(l).toLowerCase() === "needs-human");
    // Subtitle = merge time + diff stats from card.pr (issue #962) instead of
    // restating the PR title; every bit degrades when the field is absent.
    const prBits = [merged ? cfTimeShort(pr.merged_at) : ""];
    const prFiles = Number(pr.changed_files) || 0;
    const prAdd = Number(pr.additions) || 0;
    const prDel = Number(pr.deletions) || 0;
    if (prFiles > 0) prBits.push(`${prFiles} file${prFiles === 1 ? "" : "s"}`);
    if (prAdd || prDel) prBits.push(`+${prAdd}/−${prDel}`);
    const prNode = addNode({
      id: "pr", kind: "pr", label: merged ? "PR Merged" : (String(pr.state || "open") === "closed" ? "PR Closed" : "PR Open"),
      title: prBits.filter(Boolean).join(" · ") || String(pr.title || "").trim() || `Pull request #${prN}`,
      status: merged ? "merged" : String(pr.state || "open"),
      timestamp: String(pr.merged_at || ""),
      sessionId: null, url: String(pr.html_url || "").trim(),
      escalations: needsHuman ? ["needs-human"] : [],
    });
    put(prNode, 0, exitRow);
    addEdge(exitPrev, "pr", "exit");
    exitPrev = "pr";
  }
  const mb = card && card.main_build;
  if (mb && typeof classifyMainBuildConclusion === "function") {
    const verdict = classifyMainBuildConclusion(String(mb.status || ""), String(mb.conclusion || ""));
    const node = addNode({
      id: "main_build", kind: "main_build", label: "Main Build",
      title: `Main build ${verdict === "pass" ? "✓" : verdict === "fail" ? "✗" : "…"}`,
      status: verdict, timestamp: "", sessionId: null,
      url: String(mb.html_url || mb.url || "").trim(),
    });
    put(node, 1, exitRow);
    addEdge(exitPrev, node.id, "exit");
    exitPrev = node.id;
  }
  const rel = card && card.release && String(card.release.tag || "").trim();
  if (rel) {
    const node = addNode({
      id: "release", kind: "release", label: rel, title: `Release ${rel}`,
      status: "released", timestamp: String(card.release.published_at || ""), sessionId: null,
      url: String(card.release.html_url || "").trim() || `https://github.com/${String((card && card.repo) || "")}/releases/tag/${encodeURIComponent(rel)}`,
    });
    put(node, 2, exitRow);
    addEdge(exitPrev, node.id, "exit");
    exitPrev = node.id;
    // Deployment lookup mirrors buildFlowDAG's repoName key: compute the
    // repo key ONCE and use it for both the guard and the read, and skip
    // the deploy lane entirely for a falsy repo (a card-less repo can't
    // match a deployment record — issue #958).
    const deployKey = String((card && card.repo) || "").trim();
    const deploys = deployKey && boardData && boardData.deployments && Array.isArray(boardData.deployments[deployKey])
      ? boardData.deployments[deployKey] : [];
    const tagIndex = new Set([rel]);
    let col = 3; // the exit lane's 4th column — only the Deploy chain extends here
    for (const d of deploys) {
      if (!d || typeof d !== "object") continue;
      const tag = flowResolveTag([d.tag, d.version, d.image_tag], tagIndex);
      if (!tag) continue; // only deploys of this card's release join its exit lane
      const env = String(d.environment || "").trim() || "deploy";
      if (nodeById.has(`deploy:${env}`)) continue;
      const node = addNode({
        id: `deploy:${env}`, kind: "deploy", label: env,
        title: `Deployed ${String(d.version || d.image_tag || tag).trim()}`,
        status: String(d.health || d.status || ""), timestamp: String(d.updated_at || d.observed_at || ""),
        sessionId: null, url: String(d.run_url || "").trim(),
      });
      put(node, col++, exitRow);
      addEdge(exitPrev, node.id, "exit");
    }
  }

  // ── placement: row/col grid → finite coordinates; edges get their
  // endpoints (downward edges run bottom-center → top-center, else
  // right-center → left-center — flowEdgePathD mirrors this). ──
  for (const p of placed) {
    p.node.x = CF_PAD + p.col * (CF_NODE_W + CF_GAP_X);
    p.node.y = CF_PAD + p.row * (CF_NODE_H + CF_GAP_Y);
  }
  for (const r of rounds) r.y = CF_PAD + r.row * (CF_NODE_H + CF_GAP_Y);
  for (const e of edges) {
    const a = nodeById.get(e.from);
    const b = nodeById.get(e.to);
    e.vertical = b.y > a.y;
    // Cross-column round edges (Solve → next round CI/Review fan-out, and
    // the Fix-tail loop-back) route as stepped buses through the row gap
    // (issue #962); flowEdgePathD honors the flag, buildFlowDAG edges never
    // carry it.
    if (e.vertical && (e.kind === "round_fanout" || e.kind === "loop_back")) e.stepped = true;
    if (e.vertical) {
      e.x1 = a.x + a.w / 2; e.y1 = a.y + a.h;
      e.x2 = b.x + b.w / 2; e.y2 = b.y;
    } else {
      e.x1 = a.x + a.w; e.y1 = a.y + a.h / 2;
      e.x2 = b.x; e.y2 = b.y + b.h / 2;
    }
  }
  let width = 0, height = 0;
  for (const n of nodes) {
    if (n.x + n.w > width) width = n.x + n.w;
    if (n.y + n.h > height) height = n.y + n.h;
  }
  if (nodes.length) { width += CF_PAD; height += CF_PAD; }
  return { nodes, edges, rounds, width, height };
}

// ── Card Flow render side (inside Card Detail's Flow tab) ──

// cardFlowDotClass: status dot for card-flow nodes — the JobStore lifecycle,
// review-verdict, and main-build (classifyMainBuildConclusion: pass/fail/
// pending/cancelled) vocabulary on top of the pipeline view's map.
function cardFlowDotClass(n) {
  const s = String((n && n.status) || "");
  if (s === "succeeded" || s === "success" || s === "APPROVE" || s === "pass") return "pass";
  if (s === "failed" || s === "REQUEST_CHANGES" || s === "fail") return "fail";
  if (s === "COMMENT" || s === "pending" || s === "cancelled") return "warn";
  if (s === "running" || s === "queued" || s === "in_progress") return "active";
  return flowDotClass(n);
}

// cardFlowNodeEl: one absolutely positioned node card, styled with the
// flow.js conventions (flow-node family + flow-dot status) plus the
// escalation callout chips. Clicks: url (CI/job/issue/PR/release/deploy) →
// GitHub, restricted to http(s) so a CI-supplied string (e.g. the deploy
// record's run_url, validated only for presence — same gate as
// renderDeployModal) can never become a script-execution link; otherwise a
// session node navigates to its #s/<id> transcript.
function cardFlowNodeEl(n) {
  const node = el("div", `flow-node card-flow-node card-flow-node-${n.kind}`);
  node.style.left = `${n.x}px`;
  node.style.top = `${n.y}px`;
  node.style.width = `${n.w}px`;
  node.setAttribute("data-node-id", n.id);
  node.setAttribute("data-node-kind", n.kind);
  if (n.round) node.setAttribute("data-round", n.round);
  if (n.escalated) node.setAttribute("data-escalated", "1");
  const top = el("div", "flow-node-top");
  top.append(el("span", "flow-node-label", n.label), el("span", "flow-dot " + cardFlowDotClass(n), ""));
  if (n.badge) top.append(el("span", "flow-node-badge", n.badge));
  for (const esc of n.escalations || []) top.append(el("span", "bchip warn card-flow-esc", esc));
  node.append(top, el("div", "flow-node-title", n.title || ""));
  node.title = `${n.title || n.label}${n.timestamp ? " · " + n.timestamp : ""}`;
  node.onclick = () => {
    if (n.url && /^https?:\/\//i.test(n.url) && typeof window !== "undefined" && typeof window.open === "function") window.open(n.url, "_blank", "noopener");
    else if (n.sessionId) {
      setView(VIEWS.SESSIONS);
      selectSession(n.sessionId, true);
    }
  };
  return node;
}

// renderCardFlowTab: the Card Detail Flow pane (issue #956). Job rows come
// from the jobsByTask cache (same source as renderCardJobs); an uncached
// task fires the exact per-task read and repaints the detail once it
// settles. Renders even before JobStore rows land — the builder falls back
// to session timestamps.
function renderCardFlowTab(card) {
  const wrap = el("div", "card-flow-tab");
  const jobs = [];
  const seenJob = new Set();
  for (const tid of cardTaskIds(card)) {
    const rows = jobsByTask.get(tid);
    if (Array.isArray(rows)) {
      for (const j of rows) {
        const jid = String((j && j.id) || "") || JSON.stringify(j);
        if (j && !seenJob.has(jid)) { seenJob.add(jid); jobs.push(j); }
      }
      // The cache may hold only the capped repo-window subset (newest-first)
      // without an exact per-task read: fire the exact read and repaint so a
      // partial window never masquerades as the complete history — the same
      // hardening renderCardJobs carries for issue #804.
      if (jobsNeedsFetch(tid)) {
        fetchJobsForTask(tid).then(() => {
          // Repaint only while this card's Flow tab is still the open pane.
          if (boardDetailCard === card && cardDetailTab === "flow") renderCardDetail(card);
        });
      }
    } else if (jobsNeedsFetch(tid)) {
      fetchJobsForTask(tid).then(() => {
        // Repaint only while this card's Flow tab is the one open.
        if (boardDetailCard === card && cardDetailTab === "flow") renderCardDetail(card);
      });
    }
  }
  const dag = buildCardFlowDAG(card, jobs, lastBoardData);
  if (!dag.nodes.length) {
    wrap.append(el("div", "board-empty", "No flow data for this card yet."));
    return wrap;
  }
  const stage = el("div", "flow-stage card-flow-stage");
  stage.style.width = `${dag.width}px`;
  stage.style.height = `${dag.height}px`;
  const { svg: edgeSvg, paths: edgePaths } = flowEdgesSvg(dag);
  stage.append(edgeSvg);
  for (const r of dag.rounds) {
    const s = el("span", "card-flow-round", r.label);
    s.style.top = `${r.y}px`;
    s.style.height = `${r.h}px`;
    stage.append(s);
  }
  const nodeEls = new Map();
  for (const n of dag.nodes) {
    const nodeEl = cardFlowNodeEl(n);
    nodeEls.set(n.id, nodeEl);
    // Lineage hover (issue #330 conventions): light the node's full upstream
    // + downstream closure, dim the rest.
    nodeEl.addEventListener("mouseenter", () => flowSetHoverClasses(nodeEls, edgePaths, computeLineage(dag.nodes, dag.edges, n.id)));
    nodeEl.addEventListener("mouseleave", () => flowClearHoverClasses(nodeEls, edgePaths));
    stage.append(nodeEl);
  }
  wrap.append(stage);
  return wrap;
}
