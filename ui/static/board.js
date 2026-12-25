// ui/static/board.js — factory board view, moved verbatim from app.js (issue #217).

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

// boardBlockedByNumbers returns the still-open dependency issue numbers the
// hub computed for a card (card.blocked_by), dropping any malformed/<=0
// entries. Pure helper for the "blocked by #N" chips and the Solve guard.
function boardBlockedByNumbers(card) {
  const raw = card && Array.isArray(card.blocked_by) ? card.blocked_by : [];
  return raw.filter((n) => typeof n === "number" && n > 0);
}

// boardHasQueuedSolveLabel reports whether the card's issue carries the
// queued-solve label (case-insensitive).
function boardHasQueuedSolveLabel(card) {
  const issue = card && card.issue;
  const labels = issue && Array.isArray(issue.labels) ? issue.labels : [];
  return labels.some((l) => l != null && String(l).trim().toLowerCase() === "queued-solve");
}

// solveBlockedTooltip is the Solve button's title while the card is blocked
// by open dependencies.
function solveBlockedTooltip(blockedBy, card) {
  let tip = `Blocked by open dependencies ${blockedBy.map((n) => "#" + n).join(", ")} — /solve is held until they close`;
  if (boardHasQueuedSolveLabel(card)) tip += "; queued-solve run dispatches once the deps close";
  return tip;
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
  // Dependency visibility: one chip per still-open dep, plus the
  // queued-solve marker when the issue is waiting to be auto-dispatched.
  for (const n of boardBlockedByNumbers(card)) chips.push({ text: `blocked by #${n}`, cls: "warn" });
  if (boardHasQueuedSolveLabel(card)) chips.push({ text: "queued-solve", cls: "active" });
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
  // The gar automergeOnMaintainerApproval fast path (issue #898) bypasses
  // the caps/blocked-path gates, so a maintainer-approved PR has no policy
  // problems to report — the chip agrees with the hub's automergeVerdict.
  if (p && p.maintainer_approved) return [];
  const problems = [];
  // Issue #904: a policy block label (gar blockLabels) blocks automerge
  // outright — the hub stamps the first hit (blocked_labels) from the same
  // policyBlockLabelHit predicate the Slack automergeVerdict uses, so the
  // chip agrees with the lifecycle verdict's "block label: <name>" reason.
  const blockLabels = p && Array.isArray(p.blocked_labels) ? p.blocked_labels : [];
  if (blockLabels.length) problems.push(`block label: ${blockLabels.join(", ")}`);
  // An explicit zero cap ("max_changed_files": 0) is a real cap any change
  // violates: gate on the hub-computed within_* flags (which already apply
  // the zero-cap comparison) rather than a truthy cap value (issue #967).
  if (p && p.within_files === false) problems.push(`exceeds maxChangedFiles (${p.max_changed_files})`);
  if (p && p.within_lines === false) problems.push(`exceeds maxChangedLines (${p.max_changed_lines})`);
  const hits = p && Array.isArray(p.blocked_path_hits) ? p.blocked_path_hits : [];
  if (hits.length) problems.push(`blockedPaths: ${hits.join(", ")}`);
  if (p && p.blocked_paths_truncated) problems.push("blockedPaths check incomplete (file list truncated)");
  return problems;
}

// policyOptInLabelReason matches the verdict's opt-in-label reason ("missing
// <label> label", any policy optInLabel): it is an opt-in INPUT state, not a
// policy-compliance violation, so the badge does not treat it as one.
const POLICY_OPT_IN_LABEL_REASON = /^missing .+ label$/;

// policyChipModel resolves the card's automerge badge from its stamped
// verdict (issue #967): the hub stamps policy.automerge_state ("eligible" /
// "blocked" / "unknown") plus policy.automerge_reasons on every card with a
// policy, and the badge consumes them so it can never disagree with the
// Slack chip. Returns:
//   - null when no chip should render: a merged/closed PR (or any unknown
//     verdict) never earns "auto-merge ✓" or "⚠ no auto-merge" (#967), and
//     so no policy at all renders nothing;
//   - {kind: "warn", count, reasons} for policy-compliance violations;
//   - {kind: "approved"} for the maintainer-approval fast path;
//   - {kind: "pass"} otherwise (within policy, including a blocked verdict
//     whose only reason is the missing opt-in label — the board badge has
//     never blocked on the opt-in label, so consuming automerge_reasons
//     verbatim would flip every unlabeled within-policy PR from
//     "auto-merge ✓" to "⚠ no auto-merge" #967 review).
// Cards without a stamped verdict (legacy payloads) keep the
// policyProblems() derivation.
function policyChipModel(card) {
  const p = card && card.policy;
  if (!p) return null;
  if (p.automerge_state === "blocked") {
    const reasons = Array.isArray(p.automerge_reasons) && p.automerge_reasons.length
      ? p.automerge_reasons
      : policyProblems(p);
    const violations = reasons.filter((r) => !POLICY_OPT_IN_LABEL_REASON.test(r));
    if (violations.length) return { kind: "warn", count: violations.length, reasons };
    return { kind: "pass" };
  }
  if (p.automerge_state === "eligible") {
    return p.maintainer_approved ? { kind: "approved" } : { kind: "pass" };
  }
  // The hub stamped "unknown": no verdict is derivable (merged/closed PRs,
  // never-cached file lists), so no chip renders in exact parity with
  // publishPREvent omitting the Slack field — including an open card whose
  // truncated blocked-path check has no data to run.
  if (p.automerge_state === "unknown") return null;
  // Legacy / unknown: no stamped verdict. A merged or closed PR keeps the
  // no-chip shape — the pre-merge gates say nothing about how a PR landed
  // (#967) — rather than a stale "auto-merge ✓".
  const pr = card.pr || {};
  if (pr.merged || pr.state === "closed") return null;
  const problems = policyProblems(p);
  if (problems.length) return { kind: "warn", count: problems.length };
  if (p.maintainer_approved) return { kind: "approved" };
  return { kind: "pass" };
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

// Keys of cards whose per-card stats line has been expanded via the
// "≡ stats" chip (narrow viewports hide the stats line by default, issue #243).
const statsExpandedKeys = new Set();

// Open guidance panels (Solve / Fix / Link Issue #) keyed by cardKey(card) so
// they survive SSE-driven board repaints (issue #377): every hub event
// rebuilds the whole card region, so the open mode, PR number and typed
// instructions live here and addBoardActions() re-opens the matching panel
// with its text. Entries are deleted on Cancel and replaced when a new panel
// opens. A successful dispatch/link persists an `ok` marker (see
// persistGuidanceSuccessAfterRepaint) that the re-apply block repaints on the
// live card — the marker outlives repaints queued around the POST so the ✓
// confirmation is never silently wiped.
const openGuidanceByKey = new Map();

// Repaint-safe failure restore for the guidance panels (PR #380 review): if
// an SSE repaint lands while a dispatch/link POST is in flight, the captured
// guidance/feedback elements are detached and re-opening them would mutate an
// off-DOM subtree the user never sees. In that case persist the failure on
// the openGuidanceByKey entry (keeping the typed text, clearing pending) and
// refetch the board, so addBoardActions' re-apply block re-opens the panel
// with the error visible on the live card.
function restoreGuidanceAfterRepaint(key, entry, errText) {
  const cur = openGuidanceByKey.get(key) || entry;
  openGuidanceByKey.set(key, { ...cur, pending: false, err: errText });
  void loadBoard();
}

// Repaint-safe success persist for the guidance panels (PR #380 review):
// symmetric to restoreGuidanceAfterRepaint but for the ✓ confirmation. The
// marker is persisted on the openGuidanceByKey entry rather than only painted
// on the captured feedback element, because an already-queued repaint can
// render right after the POST resolved (ordering-B — exactly the interleaving
// the catch path guards against) and detach the card, wiping a confirmation
// painted only on the old card. addBoardActions' re-apply block repaints the
// marker on the live card (the panel itself stays closed); the loadBoard()
// refetch here guarantees a repaint that consumes it. The card's session ids
// are snapshotted on the marker so populateBoardCards can re-home it onto the
// same card after a re-key (linking a planner session to an issue moves the
// card from its standalone key to issue:N).
function persistGuidanceSuccessAfterRepaint(key, entry, okText, card) {
  const cur = openGuidanceByKey.get(key) || entry;
  const sessIds = card
    ? liveCardSessions(card).map((s) => s && s.session_id).filter(Boolean)
    : [];
  const next = { ...cur, pending: false, ok: okText, sessions: sessIds };
  delete next.err;
  openGuidanceByKey.set(key, next);
  void loadBoard();
}

// Standalone toggle state and last board payload (for in-place re-renders).
let showStandaloneCards = false;
let lastBoardData = null;
// Set when the new-session modal is opened via "Pre-release Audit"; the submit
// handler seeds the composer with the audit prompt after creating the session.
let preReleaseAuditPending = false;
let preReleaseAuditPrompt = "";
// Persistent board chrome refs (issue #271): the head, filter bar, and cards
// container are mounted once on the first renderBoard() and updated in place
// by every later repaint, so the filter controls keep focus/caret and open
// dropdowns and #board keeps its scroll position. See mountBoardChrome().
let boardHeadEl = null;
let boardTitleEl = null;
let boardStandaloneToggleEl = null;
let boardHintEl = null;
// Issue #722: stale-data banner state. Each board-family view mounts its own
// persistent .board-ratelimit-banner element (Factory in mountBoardChrome,
// Flow in mountFlowChrome); syncRateLimitBanners toggles both from the latest
// /api/board payload's rate_limited_until field. rateLimitBannerTimer re-checks
// the deadline so the banner disappears on its own once the window passes.
let boardRateLimitBannerEl = null;
let rateLimitBannerTimer = null;
let boardPlanTaskBtn = null;
let boardPreReleaseAuditBtn = null;
let boardNewIssueBtn = null;
let boardActionsCanWrite = false;
let boardStateSel = null;
let boardRepoSel = null;
let boardSortSel = null;
let boardSearchInput = null;
let boardClearBtn = null;
let boardCardsContainer = null;
let boardRepoOptionsKey = null;
// Union of repos seen across payloads while the repo= server-side filter is
// active (issue #711 review): a repo-filtered payload only carries the
// selected repo, so rebuilding the options from it alone would collapse the
// list and strand direct repo switching. Null while the repo is "all".
let boardRepoUnion = null;

// boardPayloadRepos (issue #750): the hub reports the authoritative
// full repo list as data.repos — computed before the repo=/state=/
// pagination narrowing — so a filtered or single-page payload no longer
// collapses the repo dropdowns. Returns null when the key is absent
// (older hub) or empty, so callers can fall back to card-derived repos.
function boardPayloadRepos(data) {
  const repos = data && Array.isArray(data.repos) ? data.repos : null;
  return repos && repos.length ? repos : null;
}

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

function boardFiltersFromStore() {
  const raw = store.get("boardFilters", null) || {};
  return {
    state: raw && BOARD_STATE_IDS.has(raw.state) ? raw.state : "all",
    repo: raw && typeof raw.repo === "string" ? raw.repo : "all",
    search: raw && typeof raw.search === "string" ? raw.search : "",
    sort: raw && BOARD_SORT_IDS.has(raw.sort) ? raw.sort : "default",
  };
}

function loadBoardFilters() {
  const filters = boardFiltersFromStore();
  // Issue #757: query params on a boot-time #factory?… deep link override the
  // persisted filters; omitted or invalid params keep the localStorage/
  // default values above.
  const parsed = parseViewHash(location.hash || "");
  if (parsed.view === VIEWS.FACTORY) {
    if (BOARD_STATE_IDS.has(parsed.params.state)) filters.state = parsed.params.state;
    if (typeof parsed.params.repo === "string" && parsed.params.repo !== "") filters.repo = parsed.params.repo;
    if (typeof parsed.params.q === "string") filters.search = parsed.params.q;
    if (BOARD_SORT_IDS.has(parsed.params.sort)) filters.sort = parsed.params.sort;
  }
  return filters;
}

let boardFilters = loadBoardFilters();
// factoryFilterParams: this view's shareable URL params (issue #757) — the
// filter search maps to the "q" param.
function factoryFilterParams() {
  return { repo: boardFilters.repo, state: boardFilters.state, sort: boardFilters.sort, q: boardFilters.search };
}
function saveBoardFilters() {
  store.set("boardFilters", boardFilters);
  // Issue #757: mirror the filters into #factory?… via history.replaceState
  // (no Back-button spam); localStorage stays the persistence source.
  syncViewHash(VIEWS.FACTORY, factoryFilterParams());
}

// applyFactoryHashParams (issue #757): re-apply a same-view hashchange's query
// params (Back/Forward between filter states, edited URL) to the board
// filters; omitted params fall back to localStorage/defaults. A state/repo
// (server-side) change resets pagination and re-fetches page 1, mirroring the
// selects' change handlers — including the fail-open revert (issue #716
// review pattern), so a failed refetch rolls the filters/selects/URL back to
// the ones the mounted payload actually carries; sort/search re-render
// client-side only.
function applyFactoryHashParams(params) {
  const next = loadBoardFilters();
  if (BOARD_STATE_IDS.has(params.state)) next.state = params.state;
  if (typeof params.repo === "string" && params.repo !== "") next.repo = params.repo;
  if (typeof params.q === "string") next.search = params.q;
  if (BOARD_SORT_IDS.has(params.sort)) next.sort = params.sort;
  if (next.state === boardFilters.state && next.repo === boardFilters.repo && next.search === boardFilters.search && next.sort === boardFilters.sort) return;
  // Snapshot BEFORE the mutation: if the server-side re-fetch below fails
  // open, the revert must restore the filters (and the pre-reset
  // pagination) that the still-mounted payload represents.
  const prev = boardFilterSnapshot();
  const serverChanged = next.state !== boardFilters.state || next.repo !== boardFilters.repo;
  boardFilters = next;
  saveBoardFilters();
  // Reflect the applied filters in the mounted chrome; when the chrome is not
  // mounted yet, mount reads boardFilters directly.
  if (boardStateSel) boardStateSel.value = next.state;
  if (boardRepoSel) boardRepoSel.value = next.repo;
  if (boardSortSel) boardSortSel.value = next.sort;
  if (boardSearchInput) boardSearchInput.value = next.search;
  if (serverChanged) {
    const applied = boardFilterSnapshot();
    resetBoardPagination();
    applyBoardFilters();
    void loadBoard({
      onFailOpen: () => {
        // The hash-driven refetch failed open with this re-apply still
        // current (a later switch supersedes it, and stale fetches never
        // reach here): revert to the previous filters so the toolbar,
        // localStorage and the URL cannot claim a filter the mounted board
        // is not showing.
        if (!boardFiltersMatch(boardFilterSnapshot(), applied)) return;
        revertBoardFilterChange(prev);
        toast("Board filter change failed — reverted to the previous board filter.", "error");
      },
    });
  } else {
    applyBoardFilters();
  }
}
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

// Issue #693: display-only pill title cleanup. The stored session_name (and
// its API/JSON shape) is unchanged — hub-side guards (e.g. planner-origin
// checks on "Slack /plan: ") keep working. Only the pill text is cleaned:
// strip the Slack /plan prefix on planner sessions and the card's own
// "owner/repo#" anchor on automated sessions named after that anchor.
function boardSessionDisplayName(s, card) {
  let name = s.session_name || (s.session_id ? s.session_id.slice(0, 8) : "session");
  if (s.session_kind === "planner") {
    name = name.replace(/^Slack \/plan: /, "");
  }
  if (isAutomatedSession(s) && card && card.repo) {
    const prefix = card.repo + "#";
    if (name.startsWith(prefix)) {
      // Drop only the <card.repo> part; keep the "#688" anchor itself.
      const stripped = name.slice(card.repo.length);
      if (stripped) name = stripped;
    }
  }
  return name;
}

// ── task status chips (issue #734) ─────────────────────────
// The hub's TaskStore rows back the compact lifecycle chips on the Factory
// card headers and Flow nodes, plus the planner tasks list on the Card
// Detail. Issue #747 moved the chip from the per-session pills to one pill
// per card: rows resolve card-based via GET /api/tasks/resolve (task_id +
// issue/PR numbers, covering backfilled planner_session_id="" rows) while
// the per-planner GET /api/sessions/{planner}/tasks list still feeds the
// Card Detail task list and the planner-node draft chips. Fetches are
// deduped and cached (per planner session / per repo). Cache lifetime
// (issue #734 review):
//   - Resolved rows revalidate after TASK_SUMMARY_TTL_MS on the next board
//     repaint, so a lifecycle chip (draft → solving → in_review → done)
//     advances with the ~3s board refresh cadence, no page reload needed.
//   - A transient (network/5xx) failure is NOT cached: it backs off for
//     TASK_SUMMARY_RETRY_MS, keeps the last known rows painted, and a later
//     repaint retries.
//   - A refused (404) read (viewer gate / session not found) caches the
//     empty list permanently — task data the API refuses never renders.
//   - The in-app task submit path invalidates the planner's cache so a
//     submitted draft's chip flips off "draft" immediately. If a fetch is
//     already in flight when the invalidation lands, the planner is marked
//     dirty and its cache re-dropped + refetched once the batch settles, so
//     a pre-invalidation batch can never clobber the invalidation.

const TASK_SUMMARY_TTL_MS = 3000;   // revalidation window (≈ board refresh cadence)
const TASK_SUMMARY_RETRY_MS = 3000; // transient-failure retry backoff

const taskSummaryTasks = new Map();     // planner session id → tasks[] (last resolved rows)
const taskSummaryInflight = new Map();  // planner session id → in-flight fetch promise
const taskSummaryFetchedAt = new Map(); // planner session id → ms of the last resolved read
const taskSummaryRefused = new Set();   // planner sessions whose read was permanently refused (404)
const taskSummaryRetryAt = new Map();   // planner session id → earliest ms for the next retry
const taskSummaryDirty = new Set();     // planner session ids invalidated while a fetch was in flight
const taskRowById = new Map();          // task id → row (filled from resolved planner lists)

function taskStatusLabel(status) {
  return String(status || "").replace(/_/g, " ");
}

// taskChipRefLabel: the task's external_ref issue/PR numbers as a tooltip
// fragment ("issue #12, PR #34"); "" when the task has no external ref.
function taskChipRefLabel(task) {
  const ref = task && task.external_ref;
  if (!ref) return "";
  const parts = [];
  if (Number(ref.number) > 0) parts.push(`issue #${ref.number}`);
  if (Number(ref.pr_number) > 0) parts.push(`PR #${ref.pr_number}`);
  return parts.join(", ");
}

// makeTaskStatusChip: the compact lifecycle chip — status text with the
// external_ref issue/PR numbers on the title tooltip + aria-label.
function makeTaskStatusChip(task) {
  const status = String((task && task.status) || "");
  const label = taskStatusLabel(status);
  const chip = el("span", "taskchip" + (status ? " taskchip-" + status : ""), label);
  const ref = taskChipRefLabel(task);
  const aria = `task: ${label}${ref ? " — " + ref : ""}`;
  chip.title = aria;
  chip.setAttribute("aria-label", aria);
  return chip;
}

// taskSummaryNeedsFetch: the planner's cached rows are missing, stale past
// the TTL, or a transient-failure backoff has elapsed (never for a
// permanently refused read or an in-flight fetch).
function taskSummaryNeedsFetch(plannerSessionId) {
  if (taskSummaryRefused.has(plannerSessionId)) return false;
  if (taskSummaryInflight.has(plannerSessionId)) return false;
  const retryAt = taskSummaryRetryAt.get(plannerSessionId);
  if (retryAt != null && Date.now() < retryAt) return false;
  const at = taskSummaryFetchedAt.get(plannerSessionId);
  return at == null || Date.now() - at >= TASK_SUMMARY_TTL_MS;
}

function fetchTaskSummaries(plannerSessionId) {
  if (taskSummaryInflight.has(plannerSessionId)) return taskSummaryInflight.get(plannerSessionId);
  const p = fetch(`/api/sessions/${encodeURIComponent(plannerSessionId)}/tasks`)
    .then((r) => {
      if (r.ok) return r.json();
      // Only the repo-scope 404 refusal is permanent; every other non-ok
      // status is a transient server-side failure and retries.
      if (r.status === 404) return "refused";
      throw new Error(`tasks read failed (HTTP ${r.status})`);
    })
    .then((data) => {
      if (data === "refused") {
        taskSummaryRefused.add(plannerSessionId);
        taskSummaryRetryAt.delete(plannerSessionId);
        taskSummaryFetchedAt.set(plannerSessionId, Date.now());
        return [];
      }
      const tasks = data && Array.isArray(data.tasks) ? data.tasks.filter((t) => t && t.id) : [];
      taskSummaryTasks.set(plannerSessionId, tasks);
      taskSummaryFetchedAt.set(plannerSessionId, Date.now());
      taskSummaryRetryAt.delete(plannerSessionId);
      for (const t of tasks) taskRowById.set(String(t.id), t);
      return tasks;
    })
    .catch(() => {
      // Transient/network failure: do NOT cache an empty list. Back off for
      // TASK_SUMMARY_RETRY_MS, keep any last known rows painted, and let the
      // next repaint past the backoff retry (chips stay hidden only while
      // no rows have ever resolved — no error is rendered).
      taskSummaryRetryAt.set(plannerSessionId, Date.now() + TASK_SUMMARY_RETRY_MS);
      return taskSummaryTasks.get(plannerSessionId) || [];
    })
    .finally(() => taskSummaryInflight.delete(plannerSessionId));
  taskSummaryInflight.set(plannerSessionId, p);
  return p;
}

// invalidateTaskSummaries drops a planner's cached rows and the refusal/
// backoff bookkeeping and immediately refetches from the live board payload.
// The task submit path calls it so a submitted draft's chip flips off
// "draft" now, instead of after the TTL revalidation or a page reload.
function dropTaskSummaryCache(plannerSessionId) {
  const sid = String(plannerSessionId || "");
  const known = taskSummaryTasks.get(sid);
  if (Array.isArray(known)) for (const t of known) taskRowById.delete(String(t.id));
  taskSummaryTasks.delete(sid);
  taskSummaryFetchedAt.delete(sid);
  taskSummaryRefused.delete(sid);
  taskSummaryRetryAt.delete(sid);
}

function invalidateTaskSummaries(plannerSessionId) {
  const sid = String(plannerSessionId || "");
  if (!sid) return;
  // Issue #747: the card-level resolve cache (taskRowById rows sourced via
  // /api/tasks/resolve) can carry the same stale draft row, so drop it too —
  // a just-submitted draft's card pill must flip off "draft" immediately.
  invalidateTaskResolves();
  if (taskSummaryInflight.has(sid)) {
    // A fetch is in flight: its rows may predate the invalidating write
    // (e.g. the hub-side task submit). Dropping the cache now would be
    // overwritten when the batch resolves — mark the planner dirty instead,
    // and hydrateTaskChips re-drops + refetches once the batch settles.
    taskSummaryDirty.add(sid);
    // Issue #815 review: the sessions-view drafts panel has no board render
    // to trigger hydrateTaskChips's dirty branch (the sessions view never
    // triggers board renders), so without a hook here a submit landing while
    // a tasks fetch is in flight can leave the panel painted with the
    // in-flight (possibly pre-submit) rows and no repaint trigger until the
    // session is re-selected. Chain off the in-flight fetch: once it settles,
    // drop its (possibly stale) rows so any later read is post-write and
    // repaint the panel from them — the same "invalidation always wins over
    // the stale batch" guarantee the board batch path has. The dirty entry
    // above is left for the board path to consume.
    const inflight = taskSummaryInflight.get(sid);
    if (inflight && typeof inflight.then === "function") {
      inflight.then(() => {
        dropTaskSummaryCache(sid);
        // Issue #815 review: only the panel for the CURRENT selection needs
        // refreshing — submitting another planner's drafts (e.g. from the
        // factory view) must not trigger a redundant panel fetch/repaint.
        if (typeof refreshDraftsPanel === "function" && sid === H.currentId) void refreshDraftsPanel();
      }).catch(() => {});
    }
    return;
  }
  dropTaskSummaryCache(sid);
  if (lastBoardData) {
    hydrateTaskChips(lastBoardData);
    hydrateTaskResolves(lastBoardData);
  }
  // Issue #815 review: the sessions view's read-only drafts panel (app.js)
  // holds its own copy of these rows, and the topbar "Issue drafts" modal
  // submits from within that view — re-run the panel load so the just-
  // invalidated rows flip status chip and gain the issue link without a
  // re-select/reload. Guarded so loads outside app.js are unaffected, and
  // (issue #815 review) to the current selection only — submitting another
  // planner's drafts never repaints a panel that is not being viewed.
  if (typeof refreshDraftsPanel === "function" && sid === H.currentId) void refreshDraftsPanel();
}

// ── card-level task resolution (issue #747) ────────────────
// Backfilled Task rows (pkg/hub/taskbackfill.go, issue #742) carry
// planner_session_id="", so they never appear in the per-planner
// /api/sessions/{id}/tasks lists. The resolve route
// (GET /api/tasks/resolve?repo=&task_ids=&numbers=, issue #748) fetches
// rows keyed by the sessions' task_id stamps and the cards' issue/PR
// numbers, covering planner-authored and backfilled tasks alike. Same
// cache semantics as the planner summary cache: TTL revalidation, one
// in-flight fetch per repo, a permanent 404 refusal, transient-failure
// backoff, and dirty tracking so an in-flight batch cannot clobber an
// invalidation.

const taskResolveInflight = new Map();   // repo → in-flight fetch promise
const taskResolveFetchedAt = new Map();  // repo → ms of the last resolved read
const taskResolveRefused = new Set();    // repos whose read was permanently refused (404)
const taskResolveRetryAt = new Map();    // repo → earliest ms for the next retry
const taskResolveDirty = new Set();      // repos invalidated while a fetch was in flight

function taskResolveNeedsFetch(repo) {
  if (taskResolveRefused.has(repo)) return false;
  if (taskResolveInflight.has(repo)) return false;
  const retryAt = taskResolveRetryAt.get(repo);
  if (retryAt != null && Date.now() < retryAt) return false;
  const at = taskResolveFetchedAt.get(repo);
  return at == null || Date.now() - at >= TASK_SUMMARY_TTL_MS;
}

function fetchTaskResolves(repo, taskIds, numbers) {
  if (taskResolveInflight.has(repo)) return taskResolveInflight.get(repo);
  const qs = "repo=" + encodeURIComponent(repo) +
    "&task_ids=" + encodeURIComponent(taskIds.join(",")) +
    "&numbers=" + encodeURIComponent(numbers.join(","));
  const p = fetch(`/api/tasks/resolve?${qs}`)
    .then((r) => {
      if (r.ok) return r.json();
      // Only the repo-scope 404 refusal is permanent; every other non-ok
      // status is a transient server-side failure and retries.
      if (r.status === 404) return "refused";
      throw new Error(`tasks resolve failed (HTTP ${r.status})`);
    })
    .then((data) => {
      if (data === "refused") {
        taskResolveRefused.add(repo);
        taskResolveRetryAt.delete(repo);
        taskResolveFetchedAt.set(repo, Date.now());
        return [];
      }
      const tasks = data && Array.isArray(data.tasks) ? data.tasks.filter((t) => t && t.id) : [];
      for (const t of tasks) taskRowById.set(String(t.id), t);
      taskResolveFetchedAt.set(repo, Date.now());
      taskResolveRetryAt.delete(repo);
      return tasks;
    })
    .catch(() => {
      // Transient/network failure: do NOT cache an empty result. Back off
      // for TASK_SUMMARY_RETRY_MS and let the next repaint retry (chips stay
      // hidden only while no rows have ever resolved).
      taskResolveRetryAt.set(repo, Date.now() + TASK_SUMMARY_RETRY_MS);
      return [];
    })
    .finally(() => taskResolveInflight.delete(repo));
  taskResolveInflight.set(repo, p);
  return p;
}

// invalidateTaskResolves clears the resolved repos' cache markers (and marks
// any in-flight repo dirty) so the next hydrateTaskResolves refetches — the
// task submit path calls it via invalidateTaskSummaries.
function invalidateTaskResolves() {
  for (const repo of taskResolveInflight.keys()) taskResolveDirty.add(repo);
  taskResolveFetchedAt.clear();
  taskResolveRefused.clear();
  taskResolveRetryAt.clear();
}

// hydrateTaskResolves: one /api/tasks/resolve call per rendered repo, keyed
// by every session task_id stamp plus the cards' issue/PR numbers on the
// board page. The returned summary rows feed taskRowById (taskChipForCard
// matches them), and the active view repaints once on settle so backfilled
// (planner-less) tasks surface on the card pills and Flow nodes. Boards with
// nothing to resolve never fetch.
let taskResolveHydrating = false;
function hydrateTaskResolves(data) {
  if (taskResolveHydrating) return;
  const cards = data && Array.isArray(data.cards) ? data.cards : [];
  const byRepo = new Map();
  const entryFor = (repo) => {
    let e = byRepo.get(repo);
    if (!e) { e = { taskIds: new Set(), numbers: new Set() }; byRepo.set(repo, e); }
    return e;
  };
  for (const c of cards) {
    if (!c) continue;
    const e = entryFor(String(c.repo || "").trim());
    for (const s of Array.isArray(c.sessions) ? c.sessions : []) {
      const tid = String((s && s.task_id) || "").trim();
      if (tid) e.taskIds.add(tid);
    }
    const issueN = Number(boardIssueNumber(c) || 0);
    if (issueN > 0) e.numbers.add(issueN);
    const prN = Number((c.pr && c.pr.number) || fallbackPrNumber(c) || 0);
    if (prN > 0) e.numbers.add(prN);
  }
  const pending = [];
  for (const [repo, e] of byRepo) {
    // The resolve API is repo-scoped and answers 400 for an empty repo — not
    // the 404 refusal — so a repo-less card would re-fire a doomed request on
    // every repaint. Repo-less cards are unresolvable by design; skip them.
    if (!repo) continue;
    if (!e.taskIds.size && !e.numbers.size) continue;
    if (!taskResolveNeedsFetch(repo)) continue;
    pending.push(fetchTaskResolves(repo, [...e.taskIds], [...e.numbers]));
  }
  if (!pending.length) return;
  taskResolveHydrating = true;
  Promise.all(pending).then(() => {
    taskResolveHydrating = false;
    // invalidateTaskResolves ran while this batch was in flight: its rows
    // may predate the invalidating mutation. Drop the caches and refetch so
    // the invalidation always wins over the stale batch.
    if (taskResolveDirty.size) {
      for (const repo of taskResolveDirty) {
        taskResolveFetchedAt.delete(repo);
        taskResolveRefused.delete(repo);
        taskResolveRetryAt.delete(repo);
      }
      taskResolveDirty.clear();
      if (lastBoardData) {
        renderActiveBoardView(lastBoardData);
        hydrateTaskResolves(lastBoardData); // refetch the dropped rows; repaints on settle
      }
      return;
    }
    if (lastBoardData) renderActiveBoardView(lastBoardData);
  });
}

function plannerSessionsOfCard(card) {
  return (card && Array.isArray(card.sessions) ? card.sessions : [])
    .filter((o) => o && o.session_kind === "planner" && String(o.session_id || "").trim());
}

// ──────────────────────────────────────────── JobStore execution history

// Issue #796 (Phase 2.2): the hub's JobStore ledger — fed by GitHub webhook
// job ingest — is the run-history surface for the Factory card detail and
// the Flow run counts. Read-only views over the Phase 2.1 endpoints
// (GET /api/tasks/{id}/jobs and GET /api/jobs?repo=), cached with the same
// TTL/backoff rules as the task-resolve surfaces. sessions remain the
// telemetry source; JobStore rows only add execution history.
const jobsByTask = new Map();     // task id → jobs[] (last rows for the task)
const jobsRepoRows = new Map();   // repo → jobs[] (last /api/jobs payload)
const jobsInflight = new Map();   // task id → in-flight fetch promise
const jobsFetchedAt = new Map();  // task id → ms of last successful read
const jobsRetryAt = new Map();    // task id → ms before a failed read retries
const jobsRepoInflight = new Map();
const jobsRepoFetchedAt = new Map();
const jobsRepoRetryAt = new Map();

function jobsNeedsFetch(taskId) {
  const retryAt = jobsRetryAt.get(taskId);
  if (retryAt != null && Date.now() < retryAt) return false;
  const at = jobsFetchedAt.get(taskId);
  return at == null || Date.now() - at >= TASK_SUMMARY_TTL_MS;
}

// fetchJobsForTask: the exact per-task history for the card detail. Failure
// is silent-by-design (transient backoff): the detail section falls back to
// its "loading" state rather than erroring.
function fetchJobsForTask(taskId) {
  const tid = String(taskId || "").trim();
  if (!tid) return Promise.resolve([]);
  if (jobsInflight.has(tid)) return jobsInflight.get(tid);
  const p = fetch(`/api/tasks/${encodeURIComponent(tid)}/jobs`)
    .then((r) => {
      if (r.ok) return r.json();
      throw new Error(`job history failed (HTTP ${r.status})`);
    })
    .then((data) => {
      const jobs = data && Array.isArray(data.jobs) ? data.jobs : [];
      jobsByTask.set(tid, jobs);
      jobsFetchedAt.set(tid, Date.now());
      jobsRetryAt.delete(tid);
      return jobs;
    })
    .catch(() => {
      jobsRetryAt.set(tid, Date.now() + TASK_SUMMARY_RETRY_MS);
      return [];
    })
    .finally(() => jobsInflight.delete(tid));
  jobsInflight.set(tid, p);
  return p;
}

function jobsRepoNeedsFetch(repo) {
  const retryAt = jobsRepoRetryAt.get(repo);
  if (retryAt != null && Date.now() < retryAt) return false;
  const at = jobsRepoFetchedAt.get(repo);
  return at == null || Date.now() - at >= TASK_SUMMARY_TTL_MS;
}

// fetchRepoJobs: the repo-wide ledger window (GET /api/jobs?repo=) used by
// the Flow run-count badges. The 404 repo-scope refusal is permanent (the
// viewer gate); everything else is a transient failure that backs off.
function fetchRepoJobs(repo) {
  if (jobsRepoInflight.has(repo)) return jobsRepoInflight.get(repo);
  const p = fetch(`/api/jobs?repo=${encodeURIComponent(repo)}&limit=200`)
    .then((r) => {
      if (r.ok) return r.json();
      if (r.status === 404) return "refused";
      throw new Error(`job listing failed (HTTP ${r.status})`);
    })
    .then((data) => {
      if (data === "refused") {
        jobsRepoRows.delete(repo);
        // Permanent (the viewer gate does not change under the board TTL):
        // back off indefinitely instead of re-polling a 404 on every paint.
        jobsRepoRetryAt.set(repo, Number.POSITIVE_INFINITY);
        return;
      }
      const jobs = data && Array.isArray(data.jobs) ? data.jobs : [];
      jobsRepoRows.set(repo, jobs);
      // Group by task_id so the card/Flow surfaces can key off a task. The
      // repo window is a capped, newest-first SUBSET of the ledger: it must
      // never clobber the complete per-task history a fetchJobsForTask read
      // already cached (issue #804 review — otherwise the Flow run badge and
      // card detail would undercount a task's runs). Fill only when the task
      // has no cached rows yet, or the window is strictly larger than what is
      // already cached.
      const byTask = new Map();
      for (const j of jobs) {
        const tid = String((j && j.task_id) || "").trim();
        if (!tid) continue;
        if (!byTask.has(tid)) byTask.set(tid, []);
        byTask.get(tid).push(j);
      }
      for (const [tid, rows] of byTask) {
        const existing = jobsByTask.get(tid);
        if (!Array.isArray(existing) || rows.length > existing.length) {
          jobsByTask.set(tid, rows);
        }
      }
      jobsRepoFetchedAt.set(repo, Date.now());
      jobsRepoRetryAt.delete(repo);
    })
    .catch(() => {
      jobsRepoRetryAt.set(repo, Date.now() + TASK_SUMMARY_RETRY_MS);
    })
    .finally(() => jobsRepoInflight.delete(repo));
  jobsRepoInflight.set(repo, p);
  return p;
}

// hydrateJobs: one /api/jobs call per rendered repo (TTL-gated like the
// resolve passes), then a single repaint so the Flow run-count badges land
// when the rows arrive. Boards with no repos never fetch.
let jobsHydrating = false;
function hydrateJobs(data) {
  if (jobsHydrating) return;
  const cards = data && Array.isArray(data.cards) ? data.cards : [];
  const repos = new Set();
  for (const c of cards) {
    const repo = String((c && c.repo) || "").trim();
    if (repo && jobsRepoNeedsFetch(repo)) repos.add(repo);
  }
  if (!repos.size) return;
  jobsHydrating = true;
  const pending = [...repos].map((repo) => fetchRepoJobs(repo));
  Promise.all(pending).then(() => {
    jobsHydrating = false;
    if (lastBoardData) renderActiveBoardView(lastBoardData);
  });
}

// cardTaskIds: the task ids a card's sessions stamp, in first-seen order.
// The resolved task row (taskChipForCard) leads when present — its id is the
// TaskStore row the sessions' task_id stamps agree with anyway.
function cardTaskIds(card) {
  const ids = [];
  const seen = new Set();
  const add = (id) => {
    const tid = String(id || "").trim();
    if (tid && !seen.has(tid)) { seen.add(tid); ids.push(tid); }
  };
  const chip = taskChipForCard(card);
  if (chip) add(chip.id);
  for (const s of (card && Array.isArray(card.sessions) ? card.sessions : [])) {
    add(s && s.task_id);
  }
  return ids;
}

// jobRowStatusClass: tone class for a ledger row's lifecycle status (mirrors
// the taskchip status tones).
function jobRowStatusClass(status) {
  switch (String(status || "")) {
    case "succeeded": return "jobstatus-done";
    case "failed": case "cancelled": return "jobstatus-bad";
    case "running": case "queued": return "jobstatus-active";
    default: return "jobstatus-unknown";
  }
}

// renderJobRow: one execution-history row — status tone, kind, conclusion,
// workflow (basename), summary (falling back to the failure reason when the
// run recorded no summary — issue #825 splits Job.Error out of Job.Summary),
// timestamp, and the run link when the ledger captured one.
function renderJobRow(j) {
  const row = el("div", "card-detail-jobs-row");
  const status = String((j && j.status) || "");
  row.append(el("span", "jobstatus " + jobRowStatusClass(status), status || "unknown"));
  const kind = String((j && j.kind) || "");
  if (kind) row.append(el("span", "jobkind", kind));
  const conclusion = String((j && j.conclusion) || "");
  if (conclusion) row.append(el("span", "jobconclusion", conclusion));
  const ref = (j && j.external_ref) || {};
  const workflow = String(ref.workflow || "");
  if (workflow) row.append(el("span", "jobworkflow", workflow.replace(/^.*\//, "")));
  const summary = String((j && j.summary) || "") || String((j && j.error) || "");
  if (summary) row.append(el("span", "jobsummary", summary));
  const when = String((j && (j.updated_at || j.created_at)) || "");
  if (when) row.append(el("span", "jobtime", when));
  const url = String(ref.url || "");
  if (url) {
    const a = el("a", "board-link", "run");
    a.href = url;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    row.append(a);
  }
  return row;
}

// renderCardJobs: the card detail's JobStore execution-history section
// (issue #796). Nothing renders while the card carries no task ids; task
// ids whose rows are still in flight render a loading placeholder and
// repaint the detail once the read settles (only while the detail is open).
function renderCardJobs(card) {
  const ids = cardTaskIds(card);
  if (!ids.length) return null;
  const box = el("div", "card-detail-jobs");
  box.append(el("div", "card-detail-jobs-head", "execution history"));
  let appended = false;
  for (const tid of ids) {
    const rows = jobsByTask.get(tid);
    const list = el("div", "card-detail-jobs-list");
    if (Array.isArray(rows)) {
      if (!rows.length) list.append(el("div", "card-detail-jobs-empty", "no recorded runs"));
      // Normalize the order at render: GET /api/tasks/{id}/jobs is created_at
      // ASC while the repo-window fill (GET /api/jobs?repo=) is newest-first
      // DESC — the winning cache fill must not flip the display. RFC3339 UTC
      // strings sort lexicographically (issue #804 review).
      for (const j of [...rows].sort((a, b) =>
        String((a && a.created_at) || "").localeCompare(String((b && b.created_at) || "")))) {
        list.append(renderJobRow(j));
      }
      // The cached rows may be the capped repo-window subset, not the exact
      // per-task read: the window hydration can land before the detail is
      // ever opened, and jobsFetchedAt stays unset until a per-task read
      // settles. When no fresh per-task read is cached, fire the exact read
      // and repaint on settle so a window-filled subset never masquerades as
      // the complete history (issue #804 review).
      if (jobsNeedsFetch(tid)) {
        fetchJobsForTask(tid).then(() => {
          if (boardDetailCard === card) renderCardDetail(card);
        });
      }
    } else if (jobsNeedsFetch(tid)) {
      list.append(el("div", "card-detail-jobs-empty", "loading\u2026"));
      fetchJobsForTask(tid).then(() => {
        // Repaint only if this detail pane is still the one open — closing
        // the detail must not resurrect it from a late settle.
        if (boardDetailCard === card) renderCardDetail(card);
      });
    } else {
      continue; // in backoff with no rows: skip this task's list
    }
    box.append(list);
    appended = true;
  }
  if (!appended) box.remove();
  return appended ? box : null;
}

// plannerTaskChipFor: the single task a planner pill/node represents — the
// task already submitted as one of the planner's linked issues, else the
// earliest unsubmitted draft (the "still unsubmitted" signal). null while
// the planner's rows have not loaded (or the load was refused).
function plannerTaskChipFor(session) {
  const tasks = taskSummaryTasks.get(String((session && session.session_id) || ""));
  if (!tasks || !tasks.length) return null;
  // Issue #399: issue_refs are repo-qualified — a number that is a
  // *different* issue in another repo must not match a task. Refs from other
  // repos are skipped, and a task row whose repo differs from the session's
  // repo is never matched by number (tasks are created in the planner
  // session's repo). A missing repo field means pre-qualification data and
  // is treated as a match (matching flow.js).
  const sessRepo = String(session.repo || "").trim().toLowerCase();
  const nums = new Set();
  if (Number(session.issue_number) > 0) nums.add(Number(session.issue_number));
  for (const n of Array.isArray(session.issue_numbers) ? session.issue_numbers : []) if (Number(n) > 0) nums.add(Number(n));
  for (const r of Array.isArray(session.issue_refs) ? session.issue_refs : []) {
    if (!r || Number(r.number) <= 0) continue;
    const refRepo = String(r.repo || "").trim().toLowerCase();
    if (sessRepo && refRepo && refRepo !== sessRepo) continue; // cross-repo ref: not this planner's task
    nums.add(Number(r.number));
  }
  for (const t of tasks) {
    const tRepo = String((t && t.repo) || "").trim().toLowerCase();
    if (sessRepo && tRepo && tRepo !== sessRepo) continue; // task row from another repo
    const n = Number(t.external_ref && t.external_ref.number);
    if (n > 0 && nums.has(n)) return t;
  }
  for (const t of tasks) if (String(t.status) === "draft") return t;
  return null;
}

// taskChipForCard: the single task a card (Factory header pill / Flow
// issue/PR node) shows (issue #747) — the first linked session's task_id
// row, else a task matched by the card's issue/PR numbers via external_ref
// (repo-qualified, issue #399 — this is what surfaces backfilled,
// planner_session_id="" rows), else the card planner's chosen task.
// opts.allowPlannerFallback (issue #751): the planner fallback is reserved
// for unsubmitted, planner-only cards by default — a card that already
// carries an issue/PR number must not inherit a sibling task's status from
// a shared planner summary (a planner session's task summary is shared by
// every draft it produced, so a queued sibling issue would otherwise bleed
// its sibling task's in_review/done status even though its own task has no
// solve session). The Factory header pill opts in: its single card-level
// pill may show the planner's chosen task.
function taskChipForCard(card, opts) {
  if (!card) return null;
  const sessions = Array.isArray(card.sessions) ? card.sessions : [];
  for (const s of sessions) {
    const tid = String((s && s.task_id) || "").trim();
    if (tid && taskRowById.has(tid)) return taskRowById.get(tid);
  }
  const cardRepo = String(card.repo || "").trim().toLowerCase();
  const issueN = Number(boardIssueNumber(card) || 0);
  const prN = Number((card.pr && card.pr.number) || fallbackPrNumber(card) || 0);
  if (issueN > 0 || prN > 0) {
    for (const t of taskRowById.values()) {
      // Issue #399: task rows are repo-qualified — a same-number task from
      // another repo must not match this card. A missing repo field means
      // pre-qualification data and is treated as a match.
      const tRepo = String((t && t.repo) || "").trim().toLowerCase();
      if (cardRepo && tRepo && tRepo !== cardRepo) continue;
      const ref = t && t.external_ref;
      if (!ref) continue;
      if (issueN > 0 && Number(ref.number) === issueN) return t;
      if (prN > 0 && (Number(ref.pr_number) === prN || Number(ref.number) === prN)) return t;
    }
    // Issue #751: without the opt-in, the planner fallback is reserved for
    // unsubmitted, planner-only cards — a card that already carries an
    // issue/PR number must not inherit a sibling task's status from a shared
    // planner summary. The Factory header pill passes allowPlannerFallback.
    if (!(opts && opts.allowPlannerFallback)) return null;
  }
  for (const p of plannerSessionsOfCard(card)) {
    const t = plannerTaskChipFor(p);
    if (t) return t;
  }
  return null;
}

// hydrateTaskChips: fetch the TaskStore rows for every planner session in
// the board payload (deduped + cached), then repaint the active view once
// so chips land when the rows arrive. Boards without planner sessions never
// fetch — taskless sessions render exactly as before.
let taskChipHydrating = false;
function hydrateTaskChips(data) {
  if (taskChipHydrating) return;
  const cards = data && Array.isArray(data.cards) ? data.cards : [];
  const pending = [];
  for (const c of cards) {
    for (const p of plannerSessionsOfCard(c)) {
      const sid = String(p.session_id || "").trim();
      if (sid && taskSummaryNeedsFetch(sid)) pending.push(fetchTaskSummaries(sid));
    }
  }
  if (!pending.length) return;
  taskChipHydrating = true;
  Promise.all(pending).then(() => {
    taskChipHydrating = false;
    // invalidateTaskSummaries ran while this batch was in flight: the rows
    // it just wrote may predate the invalidating mutation. Drop their
    // caches and refetch so the invalidation always wins over the stale
    // batch (issue #734 review: bounded, self-healing race).
    if (taskSummaryDirty.size) {
      for (const sid of taskSummaryDirty) dropTaskSummaryCache(sid);
      taskSummaryDirty.clear();
      if (lastBoardData) {
        renderActiveBoardView(lastBoardData);
        hydrateTaskChips(lastBoardData); // refetch the dropped rows; repaints on settle
      }
      return;
    }
    if (lastBoardData) renderActiveBoardView(lastBoardData);
  });
}

function renderBoardSession(s, card) {
  const out = terminalOutcome(s);
  const btn = el("button", "bsess" + (s && s.archived ? " archived" : ""));
  btn.type = "button";
  // The pill clamps to one line (app.css .bsess-name), so the tooltip keeps
  // the full stored session_name alongside the id and terminal outcome.
  btn.title = [s.session_id, s.session_name, out && out.full].filter(Boolean).join(" · ");
  const kind = s.session_kind && s.session_kind !== "interactive" ? `[${s.session_kind}] ` : "";
  const name = boardSessionDisplayName(s, card);
  btn.append(el("span", "kind", kind), el("span", "bsess-name", name));
  // Issue #747: no per-session task chip — the card header's .board-chips
  // row carries the single task pill (issue #734 repeated it once per
  // session pill on cards with many sessions).
  if (out) {
    // Issue #501 + #953: review outcomes read "changes"/"commented" (warn),
    // not a red "error"; btn.title keeps the full outcome text.
    const changes = terminalVerdict(s);
    btn.append(el("span", changes ? "badge warn" : "badge fail", changes ? reviewVerdictLabel(changes) : "error"));
  } else if (s.status) btn.append(el("span", "badge " + s.status, s.status));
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

// A rescued WIP patch is "consumed" in two ways (issue #227):
//   1. the session that captured it was forked: the fork rehydrates the
//      patch at startup, so resuming the source again would re-fork already-
//      consumed work. Scan the full card session list (archived included) —
//      consumption is a fact, not a display state.
//   2. the session IS a fork whose patch was inherited from its source at
//      startup rather than captured by its own run (legacy forks stamped
//      has_wip_patch at fork time). Its base SHA still equals the source's;
//      a re-failed resumed run rescues a fresh patch with a new base SHA.
function boardWipPatchConsumed(card, s) {
  const all = card && Array.isArray(card.sessions) ? card.sessions : [];
  const sid = String(s.session_id || "");
  if (all.some((o) => o && o !== s && String(o.forked_from || "") === sid)) return true;
  const parent = String(s.forked_from || "");
  if (parent) {
    const src = all.find((o) => o && String(o.session_id || "") === parent);
    if (src && String(src.wip_patch_base_sha || "") === String(s.wip_patch_base_sha || "")) return true;
  }
  return false;
}

function boardLatestWriteBranchWip(card) {
  const wip = liveCardSessions(card).filter((s) => s && s.session_kind === "write-branch" && s.has_wip_patch && String(s.run_id || "").trim() && !boardWipPatchConsumed(card, s));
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
  // A persisted ✓ guidance marker (persistGuidanceSuccessAfterRepaint) is
  // re-painted on every repaint of its card, so it would otherwise overwrite
  // any newer feedback painted on the same card (issue #380 review): e.g.
  // dispatch /solve succeeds, the user then clicks Resume WIP and its
  // "✓ resume dispatched" is replaced by the stale /solve confirmation on the
  // next session_updated repaint. Card feedback elements are tagged with the
  // card key (tagCardFeedback); retire the marker here whenever feedback with
  // different content is painted on that card, so the fresh confirmation is
  // the last one standing.
  const markerKey = feedback._guidanceMarkerKey;
  if (markerKey) {
    const e = openGuidanceByKey.get(markerKey);
    if (e && e.ok && e.ok !== text) {
      openGuidanceByKey.delete(markerKey);
    }
  }
  feedback.hidden = false;
  feedback.textContent = text;
  feedback.className = "board-action-feedback " + kind;
}

function hideCardFeedback(feedback) {
  if (!feedback) return;
  feedback.hidden = true;
  feedback.textContent = "";
}

// Tag a card's feedback element with the card key so setCardFeedback can
// retire a persisted ✓ guidance marker when newer feedback is painted on the
// same card (issue #380 review). Elements without the tag behave as before.
function tagCardFeedback(feedback, card) {
  feedback._guidanceMarkerKey = cardKey(card);
  return feedback;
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
  tagCardFeedback(feedback, card);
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
  // Dependencies still open on this issue hold /solve back: the button
  // renders dimmed/disabled with a tooltip (no server-side rejection; the
  // hub stays execution-agnostic).
  const blockedBy = boardBlockedByNumbers(card);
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
  if (!wantPlannerSubmit && !wantLinkIssue && !wantSolve && !wantFix && !wantResume) {
    // No action area to hang feedback on. A ✓ marker persisted across a
    // repaint must not be silently swallowed here (e.g. a linked card whose
    // planner session is already closed with the issue), so paint it on a
    // bare feedback element. The marker stays on the entry — same lifetime
    // as the re-apply path's repaint-safe confirmation — and is dropped when
    // the card leaves the payload.
    const e = openGuidanceByKey.get(cardKey(card));
    if (e && e.ok) {
      const fb = el("div", "board-action-feedback");
      tagCardFeedback(fb, card);
      setCardFeedback(fb, e.ok, "ok");
      wrap.append(fb);
    }
    return;
  }

  const row = el("div", "board-actions");
  const guidance = el("div", "board-guidance");
  guidance.hidden = true;
  const feedback = el("div", "board-action-feedback");
  feedback.hidden = true;
  tagCardFeedback(feedback, card);
  const buttons = [];
  const setBusy = (busy) => { for (const entry of buttons) entry.b.disabled = entry.disabledAlways || busy; };

  const showLinkIssueGuidance = () => {
    const key = cardKey(card);
    const prev = openGuidanceByKey.get(key);
    // Carry a failure persisted by the repaint-detached catch path across
    // the entry replacement so it can be surfaced below.
    const carriedErr = prev && prev.err;
    openGuidanceByKey.set(key, { mode: "link", prNumber: 0, text: prev && prev.mode === "link" ? prev.text : "" });
    const open = openGuidanceByKey.get(key);
    guidance.hidden = false;
    guidance.textContent = "";
    const label = el("span", "board-guidance-label", "Link issue #");
    const issueInput = el("input", "board-link-issue-input");
    issueInput.type = "number";
    issueInput.min = "0";
    issueInput.step = "1";
    issueInput.placeholder = "e.g. 74 (0 to unlink)";
    issueInput.title = "GitHub issue number to link this planner session to";
    if (open.text) issueInput.value = open.text;
    issueInput.addEventListener("input", () => { open.text = String(issueInput.value == null ? "" : issueInput.value); });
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
      // Mark the persisted entry pending while the POST is in flight so an
      // SSE repaint cannot re-apply (and re-enable) the panel mid-dispatch.
      openGuidanceByKey.set(key, { ...open, pending: true });
      try {
        const r = await fetch(`/api/sessions/${encodeURIComponent(plannerSession.session_id)}/settings`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ issue_number: n }),
        });
        const data = await r.json().catch(() => ({}));
        if (!r.ok) throw new Error((data && data.error) || `HTTP ${r.status}`);
        const okText = n > 0 ? `✓ linked issue #${n}` : "✓ issue unlinked";
        // Persist the ✓ marker on the entry and refetch (symmetric to the
        // catch path): a repaint queued just before this point can render
        // right after it and detach the card (ordering-B), wiping a
        // confirmation painted only on the old card. The re-apply block
        // repaints the marker on the live card. Also paint it immediately
        // when the card is still connected so the confirmation is visible
        // in the meantime.
        persistGuidanceSuccessAfterRepaint(key, open, okText, card);
        if (feedback.isConnected) setCardFeedback(feedback, okText, "ok");
      } catch (e) {
        const errText = e && e.message ? e.message : "link failed";
        if (guidance.isConnected) {
          // Re-open the panel with the typed text intact so a failure never
          // strands the user in an idle UI with no visible form.
          showLinkIssueGuidance();
          // Also persist the failure on the entry: an already-queued repaint
          // can render right after this point (detaching these elements), and
          // the re-apply path then carries the error across instead of
          // silently dropping it. showLinkIssueGuidance consumes cur.err.
          const cur = openGuidanceByKey.get(key);
          if (cur) cur.err = errText;
          setCardFeedback(feedback, errText, "err");
        } else {
          // A repaint detached this card mid-POST: surface the failure on
          // the fresh card instead of the off-DOM subtree below.
          restoreGuidanceAfterRepaint(key, open, errText);
        }
      } finally {
        setBusy(false);
      }
    };
    go.onclick = () => { void submit(); };
    cancel.onclick = () => { openGuidanceByKey.delete(key); guidance.hidden = true; guidance.textContent = ""; };
    acts.append(go, cancel);
    const inputRow = el("div", "guidance-link-row");
    inputRow.append(label, issueInput);
    guidance.append(inputRow, acts);
    // Surface a failure persisted by the repaint-detached catch path, if any.
    if (carriedErr) {
      const cur = openGuidanceByKey.get(key);
      if (cur) delete cur.err;
      setCardFeedback(feedback, carriedErr, "err");
    }
  };

  const showGuidance = (mode, prNumberArg) => {
    const key = cardKey(card);
    const prev = openGuidanceByKey.get(key);
    // Carry a failure persisted by the repaint-detached catch path across
    // the entry replacement so it can be surfaced below.
    const carriedErr = prev && prev.err;
    openGuidanceByKey.set(key, { mode, prNumber: prNumberArg || 0, text: prev && prev.mode === mode ? prev.text : "" });
    const open = openGuidanceByKey.get(key);
    guidance.hidden = false;
    guidance.textContent = "";
    const ta = document.createElement("textarea");
    ta.rows = 2;
    ta.placeholder = mode === "solve" ? "Optional extra instructions for /solve…" : "Optional extra instructions for /fix…";
    if (open.text) ta.value = open.text;
    ta.addEventListener("input", () => { open.text = ta.value; });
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
      // Mark the persisted entry pending while the POST is in flight so an
      // SSE repaint cannot re-apply (and re-enable) the panel mid-dispatch.
      openGuidanceByKey.set(key, { ...open, pending: true });
      try {
        if (mode === "solve") {
          await postBoardAction("/api/board/solve", { repo: card.repo, issue_number: issueN, extra_instructions: instructions });
        } else {
          await postBoardAction("/api/board/fix", { repo: card.repo, pr_number: prNumberArg, extra_instructions: instructions });
        }
        const okText = mode === "solve" ? "✓ /solve dispatched" : "✓ /fix dispatched";
        // Persist the ✓ marker on the entry and refetch (symmetric to the
        // catch path): a repaint queued just before this point can render
        // right after it and detach the card (ordering-B), wiping a
        // confirmation painted only on the old card. The re-apply block
        // repaints the marker on the live card. Also paint it immediately
        // when the card is still connected so the confirmation is visible
        // in the meantime.
        persistGuidanceSuccessAfterRepaint(key, open, okText, card);
        if (feedback.isConnected) setCardFeedback(feedback, okText, "ok");
      } catch (e) {
        const errText = e && e.message ? e.message : "action failed";
        if (guidance.isConnected) {
          // Re-open the panel with the typed instructions intact so a
          // failure never strands the user in an idle UI with no visible form.
          showGuidance(mode, prNumberArg);
          // Also persist the failure on the entry: an already-queued repaint
          // can render right after this point (detaching these elements), and
          // the re-apply path then carries the error across instead of
          // silently dropping it. showGuidance consumes cur.err.
          const cur = openGuidanceByKey.get(key);
          if (cur) cur.err = errText;
          setCardFeedback(feedback, errText, "err");
        } else {
          // A repaint detached this card mid-POST: surface the failure on
          // the fresh card instead of the off-DOM subtree below.
          restoreGuidanceAfterRepaint(key, open, errText);
        }
      } finally {
        setBusy(false);
      }
    };
    go.onclick = () => { void dispatch(); };
    cancel.onclick = () => { openGuidanceByKey.delete(key); guidance.hidden = true; guidance.textContent = ""; };
    acts.append(go, cancel);
    guidance.append(ta, acts);
    // Surface a failure persisted by the repaint-detached catch path, if any.
    if (carriedErr) {
      const cur = openGuidanceByKey.get(key);
      if (cur) delete cur.err;
      setCardFeedback(feedback, carriedErr, "err");
    }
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

  // A board POST (solve/fix/link) in flight for this card: when an SSE
  // repaint detaches the original card mid-dispatch, the repainted card must
  // not offer a fresh entry point into the same action — clicking Solve and
  // re-dispatching would overwrite the pending entry and post a duplicate.
  // Treat the persisted pending entry like inFlight for the matching button.
  const pendingPostEntry = openGuidanceByKey.get(cardKey(card));
  const pendingPostMode = pendingPostEntry && pendingPostEntry.pending ? pendingPostEntry.mode : null;

  if (wantPlannerSubmit) {
    wireButton("Submit as Issue", () => openSubmitIssueModal(plannerSession.session_id, card.repo));
  }
  if (wantLinkIssue) wireButton("Link Issue #", () => showLinkIssueGuidance(), pendingPostMode === "link");
  if (wantSolve) {
    const solveBlocked = blockedBy.length > 0;
    const solveBtn = wireButton(inFlight ? "Solving…" : "Solve", () => showGuidance("solve"), inFlight || solveBlocked || pendingPostMode === "solve");
    if (solveBlocked) {
      solveBtn.disabled = true;
      solveBtn.onclick = null; // clicks while blocked never post /api/board/solve
      solveBtn.title = solveBlockedTooltip(blockedBy, card);
    }
  }
  if (wantFix) wireButton(inFlight ? "Fixing…" : "Fix", () => showGuidance("fix", prNum), inFlight || pendingPostMode === "fix");
  if (wantResume) wireButton(inFlight ? "Resuming…" : "Resume WIP", async () => {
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
  }, inFlight);

  // Re-apply an open guidance panel across repaints (issue #377): hub SSE
  // events rebuild the card region, so re-open whatever the user had open
  // (with its typed text) instead of collapsing the panel to hidden.
  const openEntry = openGuidanceByKey.get(cardKey(card));
  if (openEntry && openEntry.ok) {
    // A dispatch/link succeeded around a repaint (possibly while this card
    // was detached): paint the persisted ✓ marker here. The marker stays on
    // the entry so a repaint queued right after the POST resolved re-paints
    // it instead of silently wiping the confirmation (ordering-B); it is
    // dropped when the user next opens or cancels a panel on this card, when
    // newer feedback is painted on the card (setCardFeedback retires it via
    // the element's card-key tag), or when the card leaves the payload. The
    // panel itself stays closed — the action already completed.
    setCardFeedback(feedback, openEntry.ok, "ok");
  } else if (openEntry && !openEntry.pending) {
    // Skip re-opening while a dispatch/link POST is in flight: re-opening
    // the panel now would hand the user freshly enabled buttons for an
    // action that is already being submitted.
    if (openEntry.mode === "link" && wantLinkIssue) {
      showLinkIssueGuidance();
    } else if ((openEntry.mode === "solve" && wantSolve) || (openEntry.mode === "fix" && wantFix)) {
      showGuidance(openEntry.mode, openEntry.prNumber);
    } else {
      openGuidanceByKey.delete(cardKey(card));
    }
  }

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
  if (statsExpandedKeys.has(cardKey(card))) wrap.classList.add("stats-open");
  // Card click opens the Card Detail sub-view (issue #280) — unless the click
  // landed on interactive content inside the card (buttons, links, session
  // chips, release/policy chips, guidance inputs).
  wrap.onclick = (e) => {
    const t = e && e.target;
    if (t && typeof t.closest === "function" && t.closest("button, a, input, select, textarea")) return;
    openCardDetail(card);
  };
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
  const statsToggle = el("button", "bchip board-stats-toggle", "≡ stats");
  statsToggle.type = "button";
  statsToggle.title = "Show or hide the stats line";
  statsToggle.onclick = () => {
    const key = cardKey(card);
    if (statsExpandedKeys.has(key)) statsExpandedKeys.delete(key);
    else statsExpandedKeys.add(key);
    renderBoard(lastBoardData);
  };
  head.append(statsToggle);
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
  // Issue #747: one TaskStore status pill per card, after the stage chips
  // and the release-tag chip; session pills carry no task chip. The header
  // opts into the planner fallback (issue #751 gates it for Flow nodes).
  const taskChip = taskChipForCard(card, { allowPlannerFallback: true });
  if (taskChip) chips.append(makeTaskStatusChip(taskChip));
  wrap.append(chips);

  if (pr) {
    const diff = el("div", "board-line board-diff");
    const files = pr.changed_files || 0;
    diff.append(el("span", "", `${files} file${files === 1 ? "" : "s"}, +${fmtNum(pr.additions || 0)} −${fmtNum(pr.deletions || 0)}`));
    const policy = card.policy;
    if (policy) {
      // Issue #967: the badge consumes the hub's stamped verdict so it
      // agrees with the Slack chip on automerge_state / automerge_reasons,
      // allowedBranchPrefixes, and explicit zero caps; a null model is a
      // merged/closed (unknown-verdict) or policy-less card — no chip.
      const model = policyChipModel(card);
      if (model && model.kind === "warn") {
        const chip = el("button", "bchip warn policy-chip", `⚠ no auto-merge${model.count > 1 ? ` ·${model.count}` : ""}`);
        chip.type = "button";
        chip.title = "Why is this PR blocked from auto-merge? Click to see details";
        chip.onclick = () => openPolicyModal(card);
        diff.append(chip);
      } else if (model && model.kind === "approved") {
        // Issue #899: distinguish the gar automergeOnMaintainerApproval fast
        // path from a within-caps pass, both on the chip label and tooltip.
        // The chip is clickable (issue #902 review) so the modal's fast-path
        // pass row is reachable: policyProblems() is [] for approved cards,
        // so the warn-chip path above never opens the modal for them.
        const approved = el("button", "bchip pass policy-chip", "auto-merge ✓ (maintainer approved)");
        approved.type = "button";
        approved.title = "Maintainer approval on the current head — fast path: bypasses diff caps and blockedPaths. Click to see details";
        approved.onclick = () => openPolicyModal(card);
        diff.append(approved);
      } else if (model && model.kind === "pass") {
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
  // Derived cost rollup (issue #872, reservation-priced since #914): LLM $ +
  // Compute $ over the card's sessions at the hub's settings rates; skipped
  // when rates are unavailable. The utilization tooltip keeps the telemetry
  // lower bound visible next to the reservation bill.
  const cardCost = cardCostEstimate(card, costRatesCache, results);
  if (cardCost) statParts.push(`cost ~${fmtCost(cardCost.total)} (${fmtCost(cardCost.llm)} LLM · ${fmtCost(cardCost.compute)} compute)`);
  const statsEl = el("div", "board-line board-stats", statParts.join(" · "));
  if (cardCost) {
    const utilTitle = costUtilTitle(cardCost);
    if (utilTitle) statsEl.title = utilTitle;
  }
  wrap.append(statsEl);

  if (results.length) {
    const row = el("div", "board-sessions");
    const key = cardKey(card);
    const expanded = expandedBoardKeys.has(key);
    const { shown, hiddenCount } = visibleSessionsFor(card);
    const toRender = expanded ? results : shown;
    for (const sess of toRender) row.append(renderBoardSession(sess, card));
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
  // Keep the last-rendered Card Detail: a transient /api/board failure must
  // not flicker the sub-view into the error state (issue #280).
  if (boardDetailOpen) return;
  const box = $("#board");
  // Keep the mounted head + filter bar on transient failures (issue #271):
  // the error renders in the cards region instead of replacing the whole
  // board. If nothing is mounted yet (the very first load failed), mount the
  // chrome so the filter tools are present too.
  if (!boardCardsContainer) mountBoardChrome(box);
  boardCardsContainer.textContent = "";
  boardCardsContainer.append(el("div", "board-error", `Board unavailable — ${e && e.message ? e.message : "fetch failed"}. The sessions view is unaffected.`));
}

// ──────────────────────────────────────────────── Card Detail sub-view (issue #280)
// A hash-routed (#task/<repo>/<anchor>) full-pane sub-view of the factory
// view: NOT a new VIEWS entry, so currentView() keeps returning FACTORY and
// the loadBoard()/scheduleBoard*Refresh() guards keep firing. The anchor
// reuses the cardKey() format (issue:<N> | pr:<N> | standalone:<ids>) so
// standalone cards are nameable too. All DOM via el(); data-only, no markdown.

let boardDetailOpen = false;
let boardDetailKey = null; // the #task/<repo>/<anchor> hash currently shown
let boardDetailScroll = 0; // #board scrollTop captured when the detail opened
// The last successfully rendered open card (issue #357): renderBoard/
// renderFlow overwrite lastBoardData BEFORE looking the open card up, so the
// transient-empty guard in both detail branches needs its own memory — an
// empty /api/board card set (hub board-cache rebuild) repaints the detail
// from this card instead of closing it. Cleared whenever the detail closes.
let boardDetailCard = null;

// boardDetailBox / renderActiveBoardView: active board-family view's container + list renderer (#321).
function boardDetailBox() {
  return currentView() === VIEWS.FLOW ? $("#flow-view") : $("#board");
}

function renderActiveBoardView(data) {
  // Issue #734: kick the TaskStore hydration for the payload's planner
  // sessions before painting (chips arrive via the post-fetch repaint).
  // Issue #747: the card-level resolve pass covers backfilled (planner-less)
  // task rows the same way.
  hydrateTaskChips(data);
  hydrateTaskResolves(data);
  // Issue #796: JobStore execution history for the Flow run-count badges
  // (settle-driven repaint, same as the resolve passes).
  hydrateJobs(data);
  return currentView() === VIEWS.FLOW ? renderFlow(data) : renderBoard(data);
}

// The #task/ hash naming a card: repo + the cardKey anchor (final path
// segment), e.g. "#task/owner/repo/pr:42" or "#task//standalone:sess_1,sess_2".
function taskHashForCard(card) {
  const key = cardKey(card);
  const i = key.indexOf("#");
  return `#task/${(card && card.repo) || ""}/${i >= 0 ? key.slice(i + 1) : key}`;
}

// Every anchor by which a #task/ hash can name a card. cardKey() prefers
// pr over issue, but a hash anchored on the other field must still resolve:
// a Slack notification anchors at the SESSION level (e.g. a needs-attention
// session with only issue 42 emits #task/<repo>/issue:42) while the card
// itself may be keyed pr:<M> from a different session's PR. So match pr:M
// against the card's PR and issue:N against the card's issue, regardless of
// which one cardKey() picked as canonical.
function cardHashAnchors(card) {
  const pr = (card && card.pr && card.pr.number) || (card && card.pr_number) || 0;
  const issue = (card && card.issue && card.issue.number) || (card && card.issue_number) || 0;
  const anchors = [];
  if (pr) anchors.push(`pr:${pr}`);
  if (issue) anchors.push(`issue:${issue}`);
  if (!anchors.length) {
    anchors.push(`standalone:${((card && card.sessions) || []).map((s) => s.session_id).join(",")}`);
  }
  return anchors;
}

// The card matching a #task/ hash (repo + anchor against lastBoardData), or
// null when nothing matches. See cardHashAnchors() for the anchor rules.
function findBoardCardByHash(h) {
  if (!h || !h.startsWith("#task/")) return null;
  const rest = h.slice("#task/".length);
  const i = rest.lastIndexOf("/");
  if (i < 0) return null;
  const repo = rest.slice(0, i);
  const anchor = rest.slice(i + 1);
  const cards = lastBoardData && Array.isArray(lastBoardData.cards) ? lastBoardData.cards : [];
  for (const c of cards) {
    if (!c) continue;
    if ((c.repo || "") === repo && cardHashAnchors(c).includes(anchor)) return c;
  }
  return null;
}

function openCardDetail(card) {
  if (!card) return;
  const h = taskHashForCard(card);
  if (boardDetailOpen && boardDetailKey === h) return;
  location.hash = h;
  applyBoardTaskHash();
}

// Back to the board list: restore the current view's canonical hash (issue
// #757 — with its current filter params, never a bare "#" or a stale
// "#s/<id>" fragment), re-render the list, and restore the captured #board
// scrollTop. boardFilters is untouched.
function closeCardDetail() {
  if (!boardDetailOpen) return;
  const scrollTop = boardDetailScroll;
  boardDetailOpen = false;
  boardDetailKey = null;
  boardDetailCard = null;
  if ((location.hash || "").startsWith("#task/")) {
    const v = currentView() === VIEWS.FLOW ? VIEWS.FLOW : VIEWS.FACTORY;
    location.hash = formatViewHash(v, v === VIEWS.FLOW ? flowFilterParams() : factoryFilterParams());
  }
  renderActiveBoardView(lastBoardData);
  const box = boardDetailBox();
  if (box) box.scrollTop = scrollTop;
}

// Single entry point for both the hashchange listener and programmatic
// opens/backs: syncs the open detail to location.hash.
function applyBoardTaskHash() {
  if (!isBoardFamilyView()) return;
  const h = location.hash || "";
  if (!h.startsWith("#task/")) {
    if (!boardDetailOpen) return;
    boardDetailOpen = false;
    boardDetailKey = null;
    boardDetailCard = null;
    renderActiveBoardView(lastBoardData);
    const box = boardDetailBox();
    if (box) box.scrollTop = boardDetailScroll;
    return;
  }
  const card = findBoardCardByHash(h);
  if (!card) {
    if (boardDetailOpen) {
      boardDetailOpen = false;
      boardDetailKey = null;
      boardDetailCard = null;
      renderActiveBoardView(lastBoardData);
    }
    return;
  }
  if (boardDetailOpen && boardDetailKey === h) return; // already showing this card
  const box = boardDetailBox();
  if (!boardDetailOpen && box) boardDetailScroll = box.scrollTop || 0;
  cardDetailTab = "overview"; // fresh open resets the tab/view state (issue #286)
  cardDiffView = "unified";
  cardDiffExpanded.clear(); // fresh open also resets expanded diff files (issue #302)
  boardDetailKey = h;
  boardDetailCard = card;
  boardDetailOpen = true;
  renderActiveBoardView(lastBoardData);
}

// #task/ deep links (e.g. the Slack "Open task" notification link) are only
// honored on the factory/flow views: bootView() (#517) routes a boot-time
// hash there, but a hashchange while another view is active lands off-board.
// Surface a toast instead of silently dropping the link; setView() then
// applies the pending hash after the board payload loads, so switching to
// the Factory or Flow view actually opens the card.
function warnTaskHashUnsupported() {
  if (isBoardFamilyView()) return;
  if (!(location.hash || "").startsWith("#task/")) return;
  toast("Task deep link ignored: task cards open in the Factory or Flow view — switch view to open it.");
}

// The factory view honors only #task/ hashes; #s/<id> is the sessions view's
// and is ignored here (issue #280).
function handleBoardHashChange() {
  if (!isBoardFamilyView()) {
    warnTaskHashUnsupported();
    return;
  }
  applyBoardTaskHash();
}
// window.onhashchange is owned by app.js's handleAppHashChange (issue #756),
// which routes the view segment and chains here for #task/ detail sync.

// Chronological run order: sessions arrive server-sorted by updated_at desc;
// the timeline re-sorts by started_at (falling back to updated_at).
function cardTimelineSessions(card) {
  const sessions = (card && Array.isArray(card.sessions) ? card.sessions : []).filter(Boolean);
  return [...sessions].sort((a, b) => String(a.started_at || a.updated_at || "").localeCompare(String(b.started_at || b.updated_at || "")));
}

// One run card in the session timeline: timestamps + duration, kind badge +
// model, outcome (status/verdict/findings/exit_code, red end_reason/error,
// WIP patch link), per-session stats (turns, tools, tokens + cache hit, CPU /
// throttle / peak RAM), and an Open transcript button.
function renderCardSessionRun(s) {
  const out = terminalOutcome(s);
  // Issue #501 + #953: review-outcome sessions (changes-requested or
  // comment-only) are not failures — no red `failed` class or ✗ block; a
  // warn-styled marker stands in instead.
  const changes = out ? terminalVerdict(s) : null;
  const run = el("div", "card-run" + (s.archived ? " archived" : "") + (out && !changes ? " failed" : ""));
  const started = String((s && s.started_at) || (s && s.updated_at) || "");
  const startMs = Date.parse(started);
  const endMs = Date.parse(String((s && s.ended_at) || ""));
  const dur = isFinite(startMs) && isFinite(endMs) ? fmtDur(Math.max(0, endMs - startMs)) : "active";
  run.append(el("div", "card-run-head", `${started ? fmtEndedAt(started) : "(no timestamp)"} · ${dur}`));
  const kindTxt = s.session_kind && s.session_kind !== "interactive" ? `[${s.session_kind}]` : "";
  const nameTxt = s.session_name || (s.session_id ? s.session_id.slice(0, 8) : "session");
  run.append(el("div", "card-run-meta",
    [kindTxt, nameTxt, metricsModelKey(s), s.archived ? "archived" : ""].filter(Boolean).join(" · ")));
  const outBits = [s.status, s.verdict, s.findings != null ? `${s.findings} findings` : "", s.exit_code ? `exit ${s.exit_code}` : ""].filter(Boolean);
  if (outBits.length) run.append(el("div", "card-run-out", outBits.join(" · ")));
  if (out) {
    if (changes) {
      run.append(el("div", "card-run-warn", `⚠ ${out.full}`));
    } else {
      const fail = el("div", "card-run-fail", `✗ ${out.full}`);
      const reason = String((s && s.end_reason) || "").trim();
      const err = String((s && s.error) || "").trim();
      if (reason) fail.append(el("div", "dim", `end_reason: ${reason}`));
      if (err) fail.append(el("div", "dim", err));
      run.append(fail);
    }
  }
  if (s.has_wip_patch) {
    const a = el("a", "badge wip-badge", "WIP patch");
    a.href = `/api/sessions/${encodeURIComponent(s.session_id || "")}/patch`;
    a.download = "wip.patch";
    a.title = s.wip_patch_base_sha ? `WIP patch recorded (base ${String(s.wip_patch_base_sha).slice(0, 12)})` : "WIP patch";
    run.append(a);
  }
  const statBits = [];
  if (s.turns != null) statBits.push(`${s.turns} turns`);
  if (s.tool_calls != null) statBits.push(`${s.tool_calls} tools`);
  const tokText = fmtTokens(s.tokens);
  if (tokText) {
    const tt = metricsTokenTotals([s]);
    statBits.push(`tokens ${tokText}${tt.cacheHit != null ? ` · ${fmtPct(tt.cacheHit)} cache hit` : ""}`);
  }
  const rs = s && s.resource_summary;
  if (rs && (rs.cpu_sec || rs.throttled_sec || rs.peak_mem_bytes || rs.peak_disk_bytes || rs.peak_pids || rs.peak_threads)) {
    const cpu = Number(rs.cpu_sec) || 0;
    const thr = Number(rs.throttled_sec) || 0;
    statBits.push(`CPU ${metricsFmtCpu(cpu)}${cpu > 0 && thr > 0 ? ` · ${fmtPct(thr / cpu)} throttled` : ""}`);
    if (rs.peak_mem_bytes) statBits.push(`peak RAM ${metricsFmtBytes(rs.peak_mem_bytes)}`);
  }
  // Derived per-session cost (issue #872, reservation-priced since #914):
  // LLM $ vs Compute $ at the hub's settings rates, priced on the session's
  // pod reservation × pod lifetime.
  const sessCost = estimateSessionCost(s, costRatesCache);
  if (sessCost) statBits.push(`cost ~${fmtCost(sessCost.total)} (${fmtCost(sessCost.llm)} LLM · ${fmtCost(sessCost.compute)} compute)`);
  if (statBits.length) {
    const runStatsEl = el("div", "card-run-stats", statBits.join(" · "));
    if (sessCost) {
      const utilTitle = costUtilTitle(sessCost);
      if (utilTitle) runStatsEl.title = utilTitle;
    }
    run.append(runStatsEl);
  }
  const open = el("button", "bact", "Open transcript →");
  open.type = "button";
  open.title = "Open this session in the sessions view";
  open.onclick = () => {
    setView(VIEWS.SESSIONS);
    selectSession(s.session_id, true);
  };
  run.append(open);
  // Cancel the GitHub Actions run for an active automated session (issue
  // #294). cancelAutomatedSession lives in sessionactions.js (same global
  // scope); the shared canCancelAutomatedRun gate applies the same rules as
  // the sessions-view topbar. Once a cancel is accepted (202) this button
  // locks into a disabled "Cancelling…" state (and renders that way on any
  // board repaint while the id is in cancellingSessions) so a second click
  // cannot re-POST; on a rejected request it returns to the retryable label.
  if (canCancelAutomatedRun(s)) {
    const cancelling = cancellingSessions.has(s.session_id);
    const cancel = el("button", "bact", cancelling ? "Cancelling…" : "Cancel run");
    cancel.type = "button";
    cancel.title = `Cancel the GitHub Actions run #${s.run_id} backing this session`;
    cancel.disabled = cancelling;
    cancel.onclick = async () => {
      if (!confirm(`Cancel GitHub Actions run #${s.run_id} on ${s.repo}?`)) return;
      // Lock synchronously (before the await), like paintTopbar does: the
      // cancellingSessions entry makes any in-flight repaint rebuild this
      // button as a disabled "Cancelling…", so a board re-render cannot
      // re-enable it and allow a duplicate POST /cancel (review #295).
      cancellingSessions.add(s.session_id);
      cancel.disabled = true;
      cancel.textContent = "Cancelling…";
      const ok = await cancelAutomatedSession(s.session_id, s.run_id);
      if (!ok) {
        // Rejected request: release the optimistic lock and restore the
        // retryable label (cancelAutomatedSession toasts the hub message).
        cancellingSessions.delete(s.session_id);
        cancel.disabled = false;
        cancel.textContent = "Cancel run";
      }
    };
    run.append(cancel);
  }
  return run;
}

function renderCardTimeline(card) {
  const col = el("div", "card-detail-col");
  col.append(el("h3", "metrics-panel-title", "Session timeline"));
  const sessions = cardTimelineSessions(card);
  if (!sessions.length) {
    col.append(el("div", "metrics-line dim", "No sessions recorded for this task."));
    return col;
  }
  for (const s of sessions) col.append(renderCardSessionRun(s));
  return col;
}

// Task rollup & telemetry (right column): wall time (boardCompletedAt
// precedence), Σ active session time, review/fix counts, Σ turns (BoardStats
// has no turns rollup), by-model tokens, compute rollup, diff & dependencies.
// Rollup inputs cover non-archived sessions only (board card convention).
function renderCardTelemetry(card) {
  const col = el("div", "card-detail-col");
  col.append(el("h3", "metrics-panel-title", "Task rollup & telemetry"));
  const sessions = liveCardSessions(card);
  const st = (card && card.stats) || {};

  const created = boardCreatedAt(card);
  const completed = boardCompletedAt(card);
  const cMs = Date.parse(String(created || ""));
  const fMs = Date.parse(String(completed || ""));
  metricsRow(col, "Wall time", isFinite(cMs) && isFinite(fMs) ? fmtDur(Math.max(0, fMs - cMs)) : "—");

  let activeMs = 0;
  let hasActive = false;
  for (const s of sessions) {
    const a = Date.parse(String((s && s.started_at) || ""));
    const b = Date.parse(String((s && s.ended_at) || ""));
    if (isFinite(a) && isFinite(b)) { activeMs += Math.max(0, b - a); hasActive = true; }
  }
  metricsRow(col, "Active session time", hasActive ? fmtDur(activeMs) : "—");
  metricsRow(col, "Turns", String(sessions.reduce((n, s) => n + (Number(s && s.turns) || 0), 0)));
  metricsRow(col, "Tool calls", String(st.tool_calls || 0));
  metricsRow(col, "Review sessions", String(st.review_sessions || 0));
  metricsRow(col, "Fix sessions", String(st.fix_sessions || 0));

  col.append(el("div", "metrics-group-label", "Tokens by model"));
  const tokenRows = metricsTokenRows(sessions, metricsModelKey);
  if (tokenRows.length) {
    col.append(metricsTable(["model", "n", "input", "output", "cacheRead", "total", "cache hit"],
      tokenRows.map((r) => [r.key, r.count, fmtNum(r.input), fmtNum(r.output), fmtNum(r.cacheRead), fmtNum(r.total), fmtPct(r.cacheHit)])));
  } else {
    col.append(el("div", "metrics-line dim", "No token data."));
  }

  col.append(el("div", "metrics-group-label", "Compute rollup"));
  let cpu = 0, thr = 0, mem = 0, disk = 0, pids = 0, hasCompute = false;
  for (const s of sessions) {
    const rs = s && s.resource_summary;
    // Same all-zero-means-absent semantics as boardResourceRollup /
    // ResourceSummary.IsZero.
    if (!rs) continue;
    if (!rs.cpu_sec && !rs.throttled_sec && !rs.peak_mem_bytes && !rs.peak_disk_bytes && !rs.peak_pids && !rs.peak_threads) continue;
    hasCompute = true;
    cpu += Number(rs.cpu_sec) || 0;
    thr += Number(rs.throttled_sec) || 0;
    mem = Math.max(mem, Number(rs.peak_mem_bytes) || 0);
    disk = Math.max(disk, Number(rs.peak_disk_bytes) || 0);
    pids = Math.max(pids, Number(rs.peak_pids) || 0);
  }
  if (hasCompute) {
    metricsRow(col, "CPU", `${metricsFmtCpu(cpu)}${cpu > 0 ? ` · ${fmtPct(thr / cpu)} throttled` : ""}`);
    metricsRow(col, "Peak RAM", metricsFmtBytes(mem));
    metricsRow(col, "Peak disk", metricsFmtBytes(disk));
    metricsRow(col, "Peak PIDs", String(pids));
  } else {
    col.append(el("div", "metrics-line dim", "No resource summaries."));
  }

  const pr = card && card.pr;
  if (pr) {
    const files = pr.changed_files || 0;
    metricsRow(col, "Diff", `+${fmtNum(pr.additions || 0)} / −${fmtNum(pr.deletions || 0)} across ${files} file${files === 1 ? "" : "s"}`);
  }
  const deps = boardBlockedByNumbers(card);
  if (deps.length) {
    const row = el("div", "metrics-row");
    row.append(el("span", "k", "Depends on"));
    const v = el("span", "v");
    deps.forEach((n, i) => {
      if (i > 0) v.append(el("span", null, " · "));
      const a = el("a", "board-link", `#${n}`);
      a.href = `https://github.com/${(card && card.repo) || ""}/issues/${n}`;
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      v.append(a);
    });
    row.append(v);
    col.append(row);
  }
  return col;
}

// ── Review / Diff tabs (issue #286; split in issue #419) ──────────
// Module-level tab/view state for the Card Detail sub-view: it survives the
// SSE-driven in-place re-render (renderBoard → renderCardDetail) and resets
// to "overview" whenever a card is (re)opened (applyBoardTaskHash).
let cardDetailTab = "overview"; // "overview" | "review" | "diff" | "flow"
let cardDiffView = "unified";   // "unified" | "split"

// Which diff file rows are expanded (diffFileKey per row). Module-level like
// the tab/view state above so expansions survive the Unified/Split toggle and
// SSE-driven in-place re-renders; applyBoardTaskHash clears it whenever the
// detail is (re)opened, so a fresh open starts collapsed (issue #302).
const cardDiffExpanded = new Set();

// "repo|pr" → Promise resolving to the /api/board/pr-diff outcome. Caching
// the promise (not the data) dedupes concurrent opens and makes SSE-driven
// detail re-renders reuse the in-flight/fetched result instead of refetching;
// the Refresh button busts the entry.
const prDiffCache = new Map();

// prDiffKey ("repo|pr") → the SETTLED /api/board/pr-diff result (issue
// #357). Caching the settled outcome next to the promise cache lets the
// detail re-render paint the file list synchronously: a hub-event repaint
// never clears the rows to "Loading diff…", so the pane's content height —
// and the detail branches' synchronous scrollTop restore — stay stable.
// Busts (Refresh/Retry) clear both entries; an in-flight fetch settles into
// the map only if it is still the cache's current promise.
const prDiffSettled = new Map();

function prDiffKey(repo, pr) { return `${repo}|${pr}`; }

// Fetches /api/board/pr-diff for a card's PR, memoized in prDiffCache. Never
// rejects: failures resolve to {error} and a 503 / configured:false response
// to {notConfigured} so the panel can render the GitHub-not-configured state.
function fetchPrDiff(repo, pr) {
  const key = prDiffKey(repo, pr);
  const cached = prDiffCache.get(key);
  if (cached) return cached;
  const promise = (async () => {
    try {
      const r = await fetch(`/api/board/pr-diff?repo=${encodeURIComponent(repo)}&pr=${encodeURIComponent(pr)}`);
      const data = await r.json().catch(() => ({}));
      if (r.status === 503 || (data && data.configured === false)) {
        return { notConfigured: true, error: (data && data.error) || "" };
      }
      if (!r.ok) return { error: (data && data.error) || `HTTP ${r.status}` };
      return { data: data || {} };
    } catch (e) {
      return { error: (e && e.message) || "fetch failed" };
    }
  })();
  prDiffCache.set(key, promise);
  void promise.then((res) => {
    if (prDiffCache.get(key) === promise) prDiffSettled.set(key, res);
  });
  return promise;
}

// Unified-diff hunk header: "@@ -oldStart[,oldCount] +newStart[,newCount] @@"
// (counts default to 1 when omitted, per the unified-diff format).
const UNIFIED_HUNK_RE = /^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@/;

// parseUnifiedPatch walks a unified diff's hunks and returns an ordered list
// of line records {type: "ctx"|"add"|"del", old, new, text} with resolved
// line numbers. Hunk headers reset both counters (so numbering is correct
// across hunks); the "\ No newline" marker and out-of-hunk lines (diff/
// index/---/+++ headers) are ignored.
function parseUnifiedPatch(patch) {
  const out = [];
  let oldNo = 0, newNo = 0, left = 0, right = 0; // current hunk + remaining counts
  for (const line of String(patch == null ? "" : patch).split("\n")) {
    const m = UNIFIED_HUNK_RE.exec(line);
    if (m) {
      oldNo = parseInt(m[1], 10);
      newNo = parseInt(m[3], 10);
      left = m[2] === undefined ? 1 : parseInt(m[2], 10);
      right = m[4] === undefined ? 1 : parseInt(m[4], 10);
      continue;
    }
    if (left <= 0 && right <= 0) continue; // outside any hunk
    if (line.startsWith(" ")) {
      out.push({ type: "ctx", old: oldNo++, new: newNo++, text: line.slice(1) });
      left--; right--;
    } else if (line.startsWith("+")) {
      out.push({ type: "add", old: 0, new: newNo++, text: line.slice(1) });
      right--;
    } else if (line.startsWith("-")) {
      out.push({ type: "del", old: oldNo++, new: 0, text: line.slice(1) });
      left--;
    }
  }
  return out;
}

// splitUnifiedPatch pairs unified-diff hunks into side-by-side rows for the
// GitHub-like split view: within each hunk, removed/added runs are paired
// positionally (pairs never span context lines or hunk boundaries); leftover
// removals render as old-side-only rows and leftover additions as
// new-side-only rows. Line numbering carries across hunks via the hunk
// headers. Row shapes:
//   {kind:"ctx",  old, new, textOld, textNew}
//   {kind:"pair", old, textOld, new, textNew}
//   {kind:"del",  old, text}
//   {kind:"add",  new, text}
function splitUnifiedPatch(patch) {
  const rows = [];
  let dels = [], adds = [];
  const flush = () => {
    const n = Math.min(dels.length, adds.length);
    for (let i = 0; i < n; i++) {
      rows.push({ kind: "pair", old: dels[i].old, textOld: dels[i].text, new: adds[i].new, textNew: adds[i].text });
    }
    for (let i = n; i < dels.length; i++) rows.push({ kind: "del", old: dels[i].old, text: dels[i].text });
    for (let i = n; i < adds.length; i++) rows.push({ kind: "add", new: adds[i].new, text: adds[i].text });
    dels = []; adds = [];
  };
  let oldNo = 0, newNo = 0, left = 0, right = 0;
  for (const line of String(patch == null ? "" : patch).split("\n")) {
    const m = UNIFIED_HUNK_RE.exec(line);
    if (m) {
      flush();
      oldNo = parseInt(m[1], 10);
      newNo = parseInt(m[3], 10);
      left = m[2] === undefined ? 1 : parseInt(m[2], 10);
      right = m[4] === undefined ? 1 : parseInt(m[4], 10);
      continue;
    }
    if (left <= 0 && right <= 0) continue; // outside any hunk
    if (line.startsWith(" ")) {
      flush();
      rows.push({ kind: "ctx", old: oldNo, new: newNo, textOld: line.slice(1), textNew: line.slice(1) });
      oldNo++; newNo++; left--; right--;
    } else if (line.startsWith("+")) {
      adds.push({ new: newNo, text: line.slice(1) });
      newNo++; right--;
    } else if (line.startsWith("-")) {
      dels.push({ old: oldNo, text: line.slice(1) });
      oldNo++; left--;
    }
  }
  flush();
  return rows;
}

// Status → chip mapping for the compacted file-list expanders (unknown
// GitHub statuses fall back to a dim chip carrying the raw status).
const DIFF_STATUS_CHIP = {
  added: { text: "added", cls: "pass" },
  modified: { text: "modified", cls: "active" },
  changed: { text: "modified", cls: "active" },
  removed: { text: "removed", cls: "fail" },
  deleted: { text: "removed", cls: "fail" },
  renamed: { text: "renamed", cls: "warn" },
  copied: { text: "copied", cls: "active" },
};

// Stable per-PR identity for a diff file row (issue #302): "pr:filename",
// with previous_filename included for renames so renamed paths don't collide
// with same-named rows.
function diffFileKey(prN, f) {
  const prev = f && f.previous_filename ? `${f.previous_filename} → ` : "";
  return `${prN}:${prev}${(f && f.filename) || ""}`;
}

// One file row in the compacted diff list: header with
// filename (previous → new on rename), status chip and +A/−D counts; the
// body renders the unified or split view of `patch`, or a "no inline diff"
// notice + raw link when GitHub withheld the patch (binary / >3000 lines).
// `key` (diffFileKey) records the row in cardDiffExpanded so expansion
// survives re-renders; the row starts open iff the key is in that Set.
function renderDiffFile(f, key) {
  const file = el("div", "card-diff-file");
  const status = DIFF_STATUS_CHIP[f && f.status] || { text: String((f && f.status) || "changed"), cls: "dim" };
  const header = el("button", "card-diff-file-head");
  header.type = "button";
  header.setAttribute("data-cd-focus", `diff-file:${key}`); // stable focus identity (issue #357)
  const name = f && f.previous_filename ? `${f.previous_filename} → ${f.filename}` : (f && f.filename) || "(unknown file)";
  header.append(el("span", "card-diff-file-name", name));
  header.append(el("span", "bchip " + status.cls, status.text));
  header.append(el("span", "card-diff-file-counts", `+${Number(f && f.additions) || 0} −${Number(f && f.deletions) || 0}`));
  const body = el("div", "card-diff-file-body");
  body.hidden = !cardDiffExpanded.has(key);
  header.onclick = () => {
    body.hidden = !body.hidden;
    if (body.hidden) cardDiffExpanded.delete(key);
    else cardDiffExpanded.add(key);
    header.classList.toggle("open", !body.hidden);
  };
  if (f && f.patch == null) {
    const notice = el("div", "card-diff-nopatch", "no inline diff");
    if (f.raw_url) {
      const a = el("a", "board-link", "raw");
      a.href = f.raw_url;
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      notice.append(" — ", a);
    }
    body.append(notice);
  } else {
    body.append(cardDiffView === "split" ? renderDiffSplit(f.patch) : renderDiffUnified(f.patch));
  }
  file.append(header, body);
  return file;
}

// Unified view: the patch as a <pre> with per-line add/remove/context spans.
function renderDiffUnified(patch) {
  const pre = el("pre", "card-diff-pre card-diff-unified");
  for (const l of parseUnifiedPatch(patch)) {
    const mark = l.type === "add" ? "+" : l.type === "del" ? "-" : " ";
    pre.append(el("span", "diff-line " + l.type, mark + l.text + "\n"));
  }
  return pre;
}

// Split view: 4-column table (old #, old code, new #, new code) built from
// splitUnifiedPatch; context rows fill both sides, pairs color old-side del
// and new-side add, one-sided rows leave the other side blank.
function renderDiffSplit(patch) {
  const table = el("table", "card-diff-split");
  const tbody = el("tbody");
  for (const row of splitUnifiedPatch(patch)) {
    const tr = el("tr");
    if (row.kind === "add") {
      tr.append(el("td", "ln"), el("td", ""), el("td", "ln", String(row.new)), el("td", "add", row.text));
    } else if (row.kind === "del") {
      tr.append(el("td", "ln", String(row.old)), el("td", "del", row.text), el("td", "ln"), el("td", ""));
    } else {
      const oldCls = row.kind === "ctx" ? "ctx" : "del";
      const newCls = row.kind === "ctx" ? "ctx" : "add";
      tr.append(
        el("td", "ln", String(row.old)), el("td", oldCls, row.textOld),
        el("td", "ln", String(row.new)), el("td", newCls, row.textNew));
    }
    tbody.append(tr);
  }
  table.append(tbody);
  return table;
}

// The diff panel: header with the Unified|Split toggle and a cache-busting
// Refresh button, then the file list. Fills from fetchPrDiff (cached across
// re-renders) with a loading state; 503/configured:false renders the
// "GitHub not configured" state with a link to the PR on github.com; other
// failures render an error line + Retry.
function renderPrDiffPanel(card, prN) {
  const panel = el("div", "card-diff-panel");
  const head = el("div", "card-diff-head");
  head.append(el("span", "metrics-panel-title", "Changed files"));
  const toggle = el("button", "bact card-diff-viewtoggle", cardDiffView === "split" ? "Unified view" : "Split view");
  toggle.type = "button";
  toggle.title = "Toggle the GitHub-like side-by-side (split) view";
  toggle.setAttribute("data-cd-focus", "diff-viewtoggle"); // stable focus identity (issue #357)
  const refresh = el("button", "bact card-diff-refresh", "Refresh");
  refresh.type = "button";
  refresh.title = "Refetch the diff from GitHub";
  refresh.setAttribute("data-cd-focus", "diff-refresh"); // stable focus identity (issue #357)
  head.append(toggle, refresh);
  const files = el("div", "card-diff-files");
  panel.append(head, files);

  let result = null;
  const fill = (res) => {
    result = res;
    files.textContent = "";
    if (res.notConfigured) {
      const line = el("div", "card-diff-error", "GitHub not configured");
      const a = el("a", "board-link", `PR #${prN} on github.com`);
      a.href = (card.pr && card.pr.html_url) || `https://github.com/${card.repo || ""}/pull/${prN}`;
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      line.append(a);
      files.append(line);
      return;
    }
    if (res.error) {
      files.append(el("div", "card-diff-error", `Diff unavailable — ${res.error}`));
      const retry = el("button", "bact card-diff-retry", "Retry");
      retry.type = "button";
      retry.onclick = () => loadDiff(true);
      files.append(retry);
      return;
    }
    const fileList = res.data && Array.isArray(res.data.files) ? res.data.files : [];
    if (!fileList.length) {
      files.append(el("div", "metrics-line dim", "No file changes reported."));
      return;
    }
    for (const f of fileList) files.append(renderDiffFile(f, diffFileKey(prN, f)));
  };
  const loadDiff = (bust) => {
    if (bust) {
      prDiffCache.delete(prDiffKey(card.repo, prN));
      prDiffSettled.delete(prDiffKey(card.repo, prN));
    }
    files.textContent = "";
    files.append(el("div", "card-diff-loading", "Loading diff…"));
    toggle.disabled = true;
    refresh.disabled = true;
    fetchPrDiff(card.repo, prN).then((res) => {
      toggle.disabled = false;
      refresh.disabled = false;
      fill(res);
    });
  };
  toggle.onclick = () => {
    cardDiffView = cardDiffView === "split" ? "unified" : "split";
    toggle.textContent = cardDiffView === "split" ? "Unified view" : "Split view";
    if (result && !result.error && !result.notConfigured) fill(result);
  };
  refresh.onclick = () => loadDiff(true);
  // A settled result renders synchronously (issue #357): SSE-driven repaints
  // keep the file list — and the pane height the scrollTop restore clamps
  // against — without a loading frame or an extra fetch. Only a fresh open
  // (or after a Refresh/Retry bust) shows "Loading diff…" and fetches.
  const settled = prDiffSettled.get(prDiffKey(card.repo, prN));
  if (settled) fill(settled);
  else loadDiff(false);
  return panel;
}

// State → chip mapping for PR reviews.
const REVIEW_STATE_CHIP = {
  approved: { text: "approved", cls: "pass" },
  changes_requested: { text: "changes requested", cls: "fail" },
  commented: { text: "commented", cls: "warn" },
  dismissed: { text: "dismissed", cls: "dim" },
};

// Bot/human reviews section (card.pr.reviews, PullReview shape), newest
// first: reviewer login (emphasized for [bot] logins), state chip,
// submitted_at, and the body via renderMarkdown.
function renderPrReviews(card) {
  const sec = el("div", "card-pr-reviews");
  sec.append(el("h3", "metrics-panel-title", "Reviews"));
  const raw = card && card.pr && Array.isArray(card.pr.reviews) ? card.pr.reviews : [];
  if (!raw.length) {
    sec.append(el("div", "metrics-line dim", "No reviews yet."));
    return sec;
  }
  const reviews = [...raw].sort((a, b) => String((b && b.submitted_at) || "").localeCompare(String((a && a.submitted_at) || "")));
  for (const r of reviews) {
    if (!r) continue;
    const entry = el("div", "card-review");
    const rhead = el("div", "card-review-head");
    const login = String((r.user && r.user.login) || "unknown");
    rhead.append(el("span", "card-review-user" + (login.endsWith("[bot]") ? " bot" : ""), login));
    const chip = REVIEW_STATE_CHIP[r.state] || { text: String(r.state || "commented"), cls: "dim" };
    rhead.append(el("span", "bchip " + chip.cls, chip.text));
    if (r.submitted_at) rhead.append(el("span", null, String(r.submitted_at)));
    if (r.html_url) {
      const a = el("a", "board-link", "view");
      a.href = r.html_url;
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      rhead.append(a);
    }
    entry.append(rhead);
    const body = el("div", "card-review-body");
    renderMarkdown(body, r.body || "");
    entry.append(body);
    sec.append(entry);
  }
  return sec;
}

// Write access + an open, unmerged, non-draft PR gates the action buttons
// (consistent with addBoardActions, which only offers Fix for open PRs).
function cardPrActionsAllowed(card) {
  if (!canWriteGitHub || boardPRNumber(card) <= 0) return false;
  const pr = card.pr;
  if (pr && (pr.merged || pr.draft)) return false;
  return boardPROpen(card);
}

// PR action buttons for the Review tab: Approve (also triggers the
// policy-gated automerge workflow), Enable/Disable auto-merge (label derived
// from the card's automerge label), and Squash & Merge (confirm() first;
// upstream 405 merge-conflict messages surface in the feedback line). Every
// action posts as the proxied user, shows a busy state, and refreshes the
// board on success.
function renderPrActions(card, prN) {
  const wrap = el("div", "card-pr-actions");
  const row = el("div", "card-pr-actions-row");
  const feedback = el("div", "board-action-feedback");
  feedback.hidden = true;
  tagCardFeedback(feedback, card);
  const buttons = [];
  const setBusy = (busy) => { for (const b of buttons) b.disabled = busy; };

  const wireButton = (label, title, onClick) => {
    const b = el("button", "bact", label);
    b.type = "button";
    b.setAttribute("data-cd-focus", `pr-action:${label}`); // stable focus identity (issue #357)
    if (title) b.title = title;
    b.onclick = () => { void onClick(); };
    buttons.push(b);
    row.append(b);
    return b;
  };

  const runAction = async (url, payload, okText) => {
    setBusy(true);
    hideCardFeedback(feedback);
    try {
      await postBoardAction(url, payload);
      setCardFeedback(feedback, okText, "ok");
      // Always re-enable the buttons: if the post-action refresh fails the
      // card detail stays open and the user must keep a retry path.
      setBusy(false);
      void loadBoard();
    } catch (e) {
      setCardFeedback(feedback, (e && e.message) || "action failed", "err");
      setBusy(false);
    }
  };

  wireButton("Approve",
    "Approve this PR as the signed-in user — approval also triggers the policy-gated automerge workflow",
    () => runAction("/api/board/pr/review", { repo: card.repo, pr_number: prN }, "✓ review submitted"));
  const hasAutoMerge = !!(card.pr && Array.isArray(card.pr.labels) &&
    card.pr.labels.some((l) => l != null && String(l).toLowerCase() === "automerge"));
  wireButton(hasAutoMerge ? "Disable auto-merge" : "Enable auto-merge",
    hasAutoMerge ? "Remove the automerge label from this PR" : "Arm the policy-gated automerge workflow for this PR",
    () => runAction("/api/board/pr/automerge", { repo: card.repo, pr_number: prN, enabled: !hasAutoMerge },
      hasAutoMerge ? "✓ auto-merge disabled" : "✓ auto-merge enabled"));
  wireButton("Squash & Merge",
    "Squash-merge this PR now (bypasses the automerge policy)",
    async () => {
      if (!confirm(`Squash-merge PR #${prN} in ${(card && card.repo) || ""}?`)) return;
      await runAction("/api/board/pr/merge", { repo: card.repo, pr_number: prN, merge_method: "squash" }, "✓ merge dispatched");
    });

  wrap.append(row, feedback);
  return wrap;
}

// The no-PR empty state shared by the Review and Diff panes (issue #419):
// one line + the issue link. Both panes render it, so the combined pane's
// old behavior (no pr-diff fetch without a PR) holds for each.
function renderNoPrPane(card) {
  const wrap = el("div", "card-diff-tab");
  wrap.append(el("div", "card-diff-empty", "No PR on this card yet."));
  const issueN = boardIssueN(card);
  if (issueN > 0) {
    const a = el("a", "board-link", `issue #${issueN}`);
    a.href = (card.issue && card.issue.html_url) || `https://github.com/${card.repo || ""}/issues/${issueN}`;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    wrap.append(a);
  }
  return wrap;
}

// The "Review" pane (issue #419 split): gated PR actions + review threads.
function renderReviewTab(card) {
  const prN = boardPRNumber(card);
  if (!prN) return renderNoPrPane(card);
  const wrap = el("div", "card-diff-tab");
  if (cardPrActionsAllowed(card)) wrap.append(renderPrActions(card, prN));
  wrap.append(renderPrReviews(card));
  return wrap;
}

// The "Diff" pane (issue #419 split): the changed-files diff panel only.
function renderDiffTab(card) {
  const prN = boardPRNumber(card);
  if (!prN) return renderNoPrPane(card);
  const wrap = el("div", "card-diff-tab");
  wrap.append(renderPrDiffPanel(card, prN));
  return wrap;
}

// Focus preservation across pane rebuilds (issue #357): every focusable
// control the pane builds carries a stable data-cd-focus identity. Before a
// rebuild tears the pane down, capture the focused control's identity (when
// document.activeElement is inside the pane); after the rebuild, re-focus the
// rebuilt element carrying the same identity — a hub-event repaint never
// strands focus on <body>.
function cardDetailFocusIdWithin(root) {
  const active = typeof document !== "undefined" && document.activeElement ? document.activeElement : null;
  if (!active || !active.parentNode) return null; // <body> or a detached node
  let inside = false;
  for (let n = active; n; n = n.parentNode) {
    if (n === root) { inside = true; break; }
  }
  if (!inside) return null;
  for (let n = active; n && n !== root; n = n.parentNode) {
    const id = n.getAttribute ? n.getAttribute("data-cd-focus") : null;
    if (id) return id;
  }
  const rootId = root.getAttribute ? root.getAttribute("data-cd-focus") : null;
  return rootId || null;
}

function cardDetailFocusRestore(box, id) {
  if (!id || !box) return;
  const stack = [...(box.children || [])];
  while (stack.length) {
    const n = stack.pop();
    if (!n || typeof n.getAttribute !== "function") continue;
    if (n.getAttribute("data-cd-focus") === id) { n.focus(); return; }
    for (const c of n.children || []) stack.push(c);
  }
}

// renderCardDetail paints the full-pane detail into #board (the board chrome
// is unmounted while it is open; renderBoard remounts it on close).
// renderCardPlannerTasks: planner session detail (issue #734) — the hub's
// TaskStore rows for the card's planner sessions (title, lifecycle chip,
// external_ref issue/PR) via the same cached GET /api/sessions/{id}/tasks
// reads the chips use. A card can carry multiple planner sessions (re-plans):
// their rows are merged (deduped by task id) so every planner's tasks are
// visible. Rows that have not loaded, or were refused by the repo-scope read
// gate (404), render nothing; abandoned tasks render dimmed.
function renderCardPlannerTasks(card) {
  const planners = plannerSessionsOfCard(card);
  if (!planners.length) return null;
  const seen = new Set();
  const tasks = [];
  for (const p of planners) {
    const rows = taskSummaryTasks.get(String(p.session_id || ""));
    if (!Array.isArray(rows)) continue;
    for (const t of rows) {
      const id = String((t && t.id) || "");
      if (!id || seen.has(id)) continue;
      seen.add(id);
      tasks.push(t);
    }
  }
  if (!tasks.length) return null;
  const box = el("div", "card-detail-tasks");
  box.append(el("div", "card-detail-tasks-head", "planner tasks"));
  for (const t of tasks) {
    const status = String(t.status || "");
    const row = el("div", "card-task-row" + (status === "abandoned" ? " abandoned" : ""));
    row.append(makeTaskStatusChip(t));
    row.append(el("span", "card-task-title", String(t.title || t.id || "")));
    const ref = taskChipRefLabel(t);
    if (ref) row.append(el("span", "card-task-ref", ref));
    box.append(row);
  }
  return box;
}

function renderCardDetail(card) {
  const box = boardDetailBox();
  const focusId = cardDetailFocusIdWithin(box);
  box.textContent = "";
  const detail = el("div", "card-detail");

  const head = el("div", "card-detail-head");
  const back = el("button", "bact card-detail-back", currentView() === VIEWS.FLOW ? "← Back to flow" : "← Back to factory");
  back.type = "button";
  back.setAttribute("data-cd-focus", "back"); // stable focus identity (issue #357)
  back.onclick = () => closeCardDetail();
  head.append(back);

  const meta = el("div", "card-detail-meta");
  meta.append(el("span", "board-repo", card.repo || "(no repo)"));
  const issueN = boardIssueNumber(card);
  if (issueN) {
    const a = el("a", "board-link", `issue #${issueN}`);
    a.href = (card.issue && card.issue.html_url) || `https://github.com/${card.repo || ""}/issues/${issueN}`;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    meta.append(a);
  }
  const prN = boardPRNumber(card);
  if (prN) {
    const a = el("a", "board-link", `PR #${prN}`);
    a.href = (card.pr && card.pr.html_url) || `https://github.com/${card.repo || ""}/pull/${prN}`;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    meta.append(a);
  }
  const title = (card.issue && card.issue.title) || (card.pr && card.pr.title) || "";
  if (title) meta.append(el("span", "card-detail-title", title));
  head.append(meta);

  const chips = el("div", "board-chips");
  for (const c of stageChips(card)) chips.append(el("span", "bchip " + c.cls, c.text));
  if (card.release && card.release.tag) chips.append(el("span", "bchip release release-chip", card.release.tag));
  head.append(chips);

  // Policy problems render inline (display-only chip; no modal click needed).
  // The maintainer-approved fast path (issue #899) renders here too, so the
  // pass row stays reachable; the badge reads the same stamped verdict as
  // the card chip (issue #967), so a merged/closed (unknown-verdict) card
  // renders no policy block at all.
  const detailPolicyModel = card.policy ? policyChipModel(card) : null;
  if (detailPolicyModel && (detailPolicyModel.kind === "warn" || detailPolicyModel.kind === "approved")) {
    const pol = el("div", "card-detail-policy");
    pol.append(
      detailPolicyModel.kind === "warn"
        ? el("div", "bchip warn", "⚠ no auto-merge")
        : el("div", "bchip pass", "auto-merge ✓ (maintainer approved)"),
    );
    for (const row of policyModalRows(card)) {
      pol.append(el("div", row.kind === "pass" ? "policy-modal-row pass" : "policy-modal-row", row.text));
      if (row.kind === "list") {
        const ul = el("ul", "policy-modal-paths");
        for (const p of row.items) ul.append(el("li", "", p));
        pol.append(ul);
      }
    }
    head.append(pol);
  }

  const actions = el("div", "card-detail-actions");
  if (canWriteGitHub) {
    addBoardActions(actions, card);
    addArchiveActions(actions, card);
  }
  head.append(actions);
  detail.append(head);

  // Tab bar (issues #286/#419/#956): Overview keeps the two-column layout;
  // Review, Diff, and Flow each own one pane. Tab switches re-render the
  // detail in place; the module-level cardDetailTab survives SSE-driven
  // re-renders.
  const tabbar = el("div", "card-detail-tabs");
  const mkTab = (id, label) => {
    const t = el("button", "card-detail-tab" + (cardDetailTab === id ? " active" : ""), label);
    t.type = "button";
    t.setAttribute("data-cd-focus", `tab:${id}`); // stable focus identity (issue #357)
    t.onclick = () => {
      if (cardDetailTab === id) return;
      cardDetailTab = id;
      renderCardDetail(card);
    };
    return t;
  };
  tabbar.append(mkTab("overview", "Overview"), mkTab("review", "Review"), mkTab("diff", "Diff"), mkTab("flow", "Flow"));
  detail.append(tabbar);

  if (cardDetailTab === "diff") {
    const pane = el("div", "card-detail-diff");
    pane.append(renderDiffTab(card));
    detail.append(pane);
  } else if (cardDetailTab === "flow") {
    const pane = el("div", "card-detail-flow");
    pane.append(renderCardFlowTab(card));
    detail.append(pane);
  } else if (cardDetailTab === "review") {
    const pane = el("div", "card-detail-review");
    pane.append(renderReviewTab(card));
    detail.append(pane);
  } else {
    const body = el("div", "card-detail-body");
    body.append(renderCardTimeline(card));
    body.append(renderCardTelemetry(card));
    const tasksBox = renderCardPlannerTasks(card);
    if (tasksBox) body.append(tasksBox);
    // Issue #796: JobStore execution history for the card's tasks.
    const jobsBox = renderCardJobs(card);
    if (jobsBox) body.append(jobsBox);
    detail.append(body);
  }
  box.append(detail);
  if (focusId) cardDetailFocusRestore(box, focusId);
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
    // Keep draft-level metadata between the Title line and ## Problem (e.g.
    // "Depends on: <earlier draft title>") so dependency resolution at submit
    // time still sees it (issue #375).
    let head = "";
    const titleLine = titleMatch || headingMatch;
    if (titleLine) {
      const afterTitle = titleLine.index + titleLine[0].length;
      if (afterTitle < problemMatch.index) head = raw.slice(afterTitle, problemMatch.index).trim();
    }
    const problemBody = raw.slice(problemMatch.index).trim();
    return { title, body: head ? head + "\n" + problemBody : problemBody };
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

// resolvedDraftIssues maps <session_id> → Map(lowercased draft title →
// issue number) for planner submissions. Each successful POST
// /api/board/issues populates an entry so a later draft in the same batch
// can resolve a "Depends on: <earlier draft title>" line into "Depends on #N".
const resolvedDraftIssues = new Map();

// draftSubmitModes maps <session_id> → Map(lowercased draft title → "solve" |
// "queued" | "") recording HOW each draft was submitted (with /solve, queued,
// or plain), so the picker rows can show a suffix next to the submitted chip
// (issue #269). resolvedDraftIssues keeps the plain title → issue-number map
// that resolveDraftDependencies consumes.
const draftSubmitModes = new Map();

// issueModalBatch is the multi-draft batch the issue modal currently shows:
// { sessionId, drafts, rows, statusEls, depsEls, hintEl, submitted, activeIndex }
// where submitted maps draft index → { n, mode } for drafts already created as
// issues. null whenever the modal has no draft picker (fresh issue, single
// draft), keeping today's close-on-success behavior for those flows.
let issueModalBatch = null;

// DEP_LINE_RE matches a "Depends on:" / "Blocked by:" dependency line: group
// 1 is the label prefix (including any trailing spaces), group 2 the rest of
// the line (the raw target title, possibly empty or already carrying #N).
const DEP_LINE_RE = /^([ \t]*(?:[-*][ \t]+)?(?:Depends[ \t]+on|Blocked[ \t]+by)[ \t]*:?[ \t]*)(.*)$/i;

// parseDependencyLines scans a draft body for "Depends on:" / "Blocked by:"
// lines (case-insensitive; lines inside fenced code blocks are skipped) and
// returns one { line, prefix, target } per match, in document order. Shared
// by resolveDraftDependencies (body rewrite) and draftDependencyTargets
// (picker subtitle) so display and rewrite cannot diverge (issue #269).
function parseDependencyLines(body) {
  const text = String(body ?? "");
  if (!text) return [];
  const out = [];
  let inFence = false;
  text.split("\n").forEach((line, i) => {
    if (/^[ \t]*(`{3,}|~{3,})/.test(line)) { inFence = !inFence; return; }
    if (inFence) return;
    const m = DEP_LINE_RE.exec(line);
    if (m) out.push({ line: i, prefix: m[1], target: m[2].trim() });
  });
  return out;
}

// resolveDraftDependencies rewrites "Depends on: <title>" lines in a draft
// body to "Depends on #<n>" using resolvedByTitle (a Map of lowercased
// title → issue number; matching is case-insensitive and exact). Lines that
// already carry a #N reference, lines whose title is not in the map (e.g. a
// draft not yet submitted — the user can edit before submitting that one),
// and lines inside fenced code blocks are left untouched. Pure; applying it
// twice is a no-op the second time.
function resolveDraftDependencies(body, resolvedByTitle) {
  const text = String(body ?? "");
  if (!text || !resolvedByTitle) return text;
  const out = text.split("\n");
  for (const dep of parseDependencyLines(text)) {
    if (!dep.target || dep.target.includes("#")) continue;
    const n = resolvedByTitle.get(dep.target.toLowerCase());
    if (n == null) continue;
    out[dep.line] = dep.prefix.trimEnd().replace(/:$/, "") + " #" + n;
  }
  return out.join("\n");
}

// draftDependencyTargets returns the distinct dependency target titles a draft
// body references ("Depends on:" / "Blocked by:" lines, fences skipped,
// lines already carrying a #N reference excluded), in first-seen order.
function draftDependencyTargets(body) {
  const targets = [];
  for (const dep of parseDependencyLines(body)) {
    if (!dep.target || dep.target.includes("#")) continue;
    if (!targets.some((t) => t.toLowerCase() === dep.target.toLowerCase())) targets.push(dep.target);
  }
  return targets;
}

// draftDependencyLabels returns the display labels for a draft's dependencies:
// native task-backed dependsOnTaskIds (resolved to #N once submitted, else the
// upstream draft title/id) followed by any legacy "Depends on:" / "Blocked by:"
// body targets (deduped case-insensitively).
function draftDependencyLabels(draft, batch, resolved) {
  const labels = [];
  const seen = new Set();
  const push = (label) => {
    const s = String(label || "").trim();
    if (!s) return;
    const key = s.toLowerCase();
    if (seen.has(key)) return;
    seen.add(key);
    labels.push(s);
  };
  const depIds = draft && Array.isArray(draft.dependsOnTaskIds) ? draft.dependsOnTaskIds : [];
  const drafts = batch && Array.isArray(batch.drafts) ? batch.drafts : [];
  for (const depId of depIds) {
    const idx = drafts.findIndex((cand) => cand && cand.taskId === depId);
    if (idx >= 0 && batch.submitted && batch.submitted.has(idx)) {
      push(`#${batch.submitted.get(idx).n}`);
    } else if (idx >= 0 && drafts[idx].externalRef && drafts[idx].externalRef.number != null) {
      push(`#${drafts[idx].externalRef.number}`);
    } else {
      push((idx >= 0 && drafts[idx].title) || depId);
    }
  }
  for (const t of draftDependencyTargets(draft && draft.body)) {
    const n = resolved ? resolved.get(t.toLowerCase()) : null;
    push(n != null ? `#${n}` : t);
  }
  return labels;
}

// refreshDraftBatchState repaints the picker rows from the batch state: the
// submitted chip (✓ #N, with a "· /solve" / "· queued" suffix), the resolved
// dependency subtitles, and the "X of Y submitted" progress hint.
function refreshDraftBatchState() {
  const b = issueModalBatch;
  if (!b) return;
  const resolved = b.sessionId ? resolvedDraftIssues.get(b.sessionId) : null;
  let done = 0;
  b.rows.forEach((row, i) => {
    const sub = b.submitted.get(i);
    if (sub) {
      done += 1;
      row.classList.add("submitted");
      const suffix = sub.mode === "solve" ? " · /solve" : sub.mode === "queued" ? " · queued" : sub.mode === "blocked" ? " · ⚠ /solve blocked" : "";
      // A blocked chip drops the ✓: /solve was not dispatched (issue #732) —
      // either a refused re-dispatch (sub.reused) or a create-branch block on
      // a freshly created, queued issue.
      b.statusEls[i].textContent = `${sub.mode === "blocked" ? "⚠" : "✓"} #${sub.n}${suffix}`;
      if (sub.blocked) {
        // Gate the "queued" claim on sub.queued: a create-branch block with a
        // failed queued-solve label (sub.queued=false) must report the issue
        // was created but NOT queued (#737 review).
        b.statusEls[i].title = sub.reused
          ? `/solve re-dispatch refused — task deps not done (${sub.blocked}); re-submit after they close`
          : sub.queued
            ? `/solve held — new issue created and queued for solve, but task deps not done (${sub.blocked}); it runs once they close`
            : `/solve held — new issue created, but task deps not done (${sub.blocked}); the queued-solve label did not land, so it was NOT queued — add the label or re-submit`;
      } else {
        b.statusEls[i].title = "";
      }
    }
    if (b.depsEls[i]) {
      const labels = draftDependencyLabels(b.drafts[i], b, resolved);
      b.depsEls[i].textContent = labels.length ? "↳ " + labels.join(", ") : "";
    }
  });
  if (b.hintEl) b.hintEl.textContent = `${done} of ${b.drafts.length} submitted`;
}

// selectDraftRow makes draft i the active picker row and pre-fills the
// title/body fields with it (checkboxes are form-level and keep their values,
// matching the original row-click behavior). Submitted rows keep their chip.
function selectDraftRow(i) {
  const b = issueModalBatch;
  if (!b || !b.rows[i]) return;
  const d = b.drafts[i];
  const titleEl = $("#im-title"); if (titleEl) titleEl.value = (d && d.title) || "";
  const bodyEl = $("#im-body"); if (bodyEl) bodyEl.value = (d && d.body) || "";
  b.activeIndex = i;
  b.rows.forEach((r, j) => r.classList.toggle("active", j === i));
}

// markBatchSubmitted records the draft at the batch's active index (the row
// active at submit time) as submitted as issue #n with the given mode.
function markBatchSubmitted(batch, n, mode) {
  if (n == null || !batch.rows[batch.activeIndex]) return;
  batch.submitted.set(batch.activeIndex, { n, mode });
}

// submitTaskBatch submits one task-backed draft through the hub's task
// submit route (issue #699): first the active row's inline edit is saved
// (POST /api/sessions/{id}/tasks/{task_id}) when the title/body fields
// drifted from the stored task row, then the task is submitted via
// POST /api/sessions/{id}/tasks/submit with {mode, task_ids}. The hub's
// task pipeline owns the dependency rewrite/ordering, so no transcript
// rewrite runs here. Throws with the server error message on failure.
async function submitTaskBatch(batch, i, { solve, queueSolve }) {
  const d = batch.drafts[i];
  if (!d || !d.taskId) throw new Error("task draft is missing its task id");
  const titleEl = $("#im-title"); const bodyEl = $("#im-body");
  const newTitle = titleEl ? String(titleEl.value || "").trim() : d.title;
  const newBody = bodyEl ? String(bodyEl.value || "") : d.body;
  const base = `/api/sessions/${encodeURIComponent(batch.sessionId)}`;
  if (newTitle !== d.title || newBody !== d.body) {
    const r = await fetch(`${base}/tasks/${encodeURIComponent(d.taskId)}`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ title: newTitle, body: newBody }),
    });
    const data = await r.json().catch(() => null);
    if (!r.ok) throw new Error((data && data.error) || `task edit failed (HTTP ${r.status})`);
    d.title = newTitle; d.body = newBody;
  }
  const mode = solve ? "solve" : queueSolve ? "queue" : "";
  const r2 = await fetch(`${base}/tasks/submit`, {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ mode, task_ids: [d.taskId] }),
  });
  const data = await r2.json().catch(() => null);
  if (!r2.ok || !data || !data.success) {
    throw new Error((data && data.error) || `task submission failed (HTTP ${r2.status})`);
  }
  const sub = Array.isArray(data.submissions) ? data.submissions[0] : null;
  if (!sub || sub.issue_number == null) throw new Error("task submission returned no issue");
  // Blocked solve dispatch (issue #732): the hub refused the /solve — chip it
  // distinctly. sub.reused tells a reuse-branch re-dispatch block from a
  // create-branch block on a freshly created issue.
  const blocked = sub.blocked_by ? String(sub.blocked_by) : "";
  // Mark the row actually submitted (i), not the batch's live activeIndex:
  // the user can click another picker row while the edit/submit POSTs are
  // in flight, and the chip must key to the submitted row (issue #713
  // review). refreshDraftBatchState repaints from the batch maps, so it is
  // safe against the moved selection.
  // blocked wins the ternary over queued/solve: a blocked re-dispatch can
  // carry queued=true from the prior dispatch (sub.Queued initialized from
  // prior.QueuedDispatched), and must still chip as blocked (#737 review).
  batch.submitted.set(i, { n: sub.issue_number, mode: blocked ? "blocked" : sub.solve ? "solve" : sub.queued ? "queued" : "", blocked, reused: !!sub.reused, queued: !!sub.queued });
  // Issue #734 review: the hub-side submit moved this planner's task row
  // (draft → submitted), so drop the cached rows and refetch — otherwise the
  // board chips and the card-detail task list keep the stale "draft" chip
  // until a full page reload.
  invalidateTaskSummaries(batch.sessionId);
  refreshDraftBatchState();
  // Blocked re-dispatch (issue #732): keep the modal open so the inline blocker message is seen.
  if (blocked) return sub;
  // Staleness guard (mirrors the transcript path): if the modal was
  // cancelled and reopened (issueModalBatch reassigned) or the active row
  // moved mid-POST, skip the auto-advance against the moved activeIndex so
  // the modal does not yank the user off the row they just selected.
  if (issueModalBatch !== batch || batch.activeIndex !== i) return sub;
  const next = nextUnsubmittedDraft(batch);
  if (next == null) {
    closeIssueModal(true);
    if (isBoardFamilyView()) void loadBoard();
  } else {
    selectDraftRow(next);
  }
  return sub;
}

// nextUnsubmittedDraft returns the first unsubmitted draft below the active
// row (falling back to the first unsubmitted row overall), or null when every
// draft in the batch is submitted.
function nextUnsubmittedDraft(batch) {
  for (let i = batch.activeIndex + 1; i < batch.drafts.length; i++) {
    if (!batch.submitted.has(i)) return i;
  }
  for (let i = 0; i < batch.drafts.length; i++) {
    if (!batch.submitted.has(i)) return i;
  }
  return null;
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

// loadPlannerTasks fetches the session's hub-owned TaskStore tasks
// (GET /api/sessions/{id}/tasks, issue #699; same auth as the transcript
// read). Returns the task array — possibly empty — or null when the route
// is unavailable (older hub, 404, network), in which case callers fall
// back to transcript draft-marker parsing.
async function loadPlannerTasks(sessionId) {
  try {
    const r = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/tasks`);
    if (!r.ok) return null;
    const data = await r.json();
    return (data && Array.isArray(data.tasks)) ? data.tasks : [];
  } catch (_) { return null; }
}

// taskToDraft maps a TaskStore row (JSON: id, title, body, status,
// external_ref) onto the issue-modal draft shape, carrying the task id and
// submission state so the picker can render submitted chips from
// task.status + task.external_ref and submit through the task route
// (issue #699). taskId != null marks a task-backed draft.
function taskToDraft(task) {
  const t = task || {};
  return {
    taskId: String(t.id || ""),
    title: String(t.title || ""),
    body: String(t.body || ""),
    status: String(t.status || "draft"),
    externalRef: t.external_ref || null,
    dependsOnTaskIds: Array.isArray(t.depends_on_task_ids) ? t.depends_on_task_ids.map(String).filter(Boolean) : [],
  };
}

// loadIssueDrafts optionally flushes a live session best-effort, then
// returns the session's drafts: the hub-owned TaskStore tasks when the
// session has any (task-backed drafts, issue #699), else extractIssueDrafts()
// over the transcript messages ([] on failure).
async function loadIssueDrafts(sessionId, { flush = false } = {}) {
  try {
    // Only flush on explicit user actions (opening the modal) for live
    // sessions; passive topbar label probes must never flush or they trigger
    // a session_updated -> paintTopbar -> flush feedback loop.
    if (flush && isLiveSession(H.sessions.get(sessionId))) {
      await fetch(`/s/${encodeURIComponent(sessionId)}/api/flush`, { method: "POST", headers: { "Content-Type": "application/json" }, body: "{}" }).catch(() => {});
    }
    const tasks = await loadPlannerTasks(sessionId);
    if (tasks && tasks.length) return tasks.map(taskToDraft);
    const r = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/transcript`);
    if (!r.ok) return [];
    const data = await r.json();
    const msgs = (data && Array.isArray(data.messages)) ? data.messages : [];
    return extractIssueDrafts(msgs);
  } catch (_) { return []; }
}

// openSubmitIssueModal extracts the session's drafts — TaskStore tasks
// when it has any (issue #699), else the latest assistant message's marked
// blocks — and opens the issue modal pre-filled with the session's repo,
// the first draft, kept solve checkbox, and the session_id attached.
// Repo resolution falls back to the fallback repo (board card) and then the
// currently selected session's meta (#487), but only when this modal is for
// that session — board cards can open it for another planner session, and
// prefilling a stranger session's repo risks filing the issue in the wrong
// repo.
// With N>1 drafts the modal shows a per-draft picker; submission is one issue
// per user action through the same POST /api/board/issues path.
async function openSubmitIssueModal(sessionId, fallbackRepo) {
  const modalSeq = ++modalOpenSeq;
  const meta = H.sessions.get(sessionId);
  const repo = (meta && meta.repo) || fallbackRepo || (sessionId === H.currentId && H.currentMeta && H.currentMeta.repo) || "";
  const drafts = sessionId ? await loadIssueDrafts(sessionId, { flush: true }) : [];
  // Last click wins: if another modal opened while the draft fetch was in
  // flight, abort so this late-resolving fetch cannot paint a superseded
  // modal over it (#317).
  if (modalSeq !== modalOpenSeq) return;
  if (sessionId) {
    plannerDraftCountCache.set(sessionId, {
      key: String((meta && meta.updated_at) || ""),
      count: drafts.length,
      promise: null,
    });
  }
  const draft = drafts[0] || { title: "", body: "" };
  showIssueModal({ repo, title: draft.title, body: draft.body, sessionId: sessionId || "", drafts, tasks: !!draft.taskId });
}

function boardHeaderTitle() {
  const allCards = lastBoardData && Array.isArray(lastBoardData.cards) ? lastBoardData.cards : [];
  // Issue #711: while a server-side filter (repo=/state=open|closed) is in
  // effect the payload is one page of the match set, so total_cards — not
  // the page length — carries the counts.
  const serverTotal = (boardServerFilterActive() && lastBoardData && typeof lastBoardData.total_cards === "number")
    ? lastBoardData.total_cards
    : null;
  const pipelineCards = allCards.filter(isPipelineCard);
  const base = showStandaloneCards ? allCards : pipelineCards;
  const filtered = base.filter(matchBoardFilters);
  if (boardFiltersActive()) {
    if (serverTotal == null && boardPageState.hasMore && currentView() === VIEWS.FACTORY) {
      // Issue #716 review: client-only filters (search, backlog/in-review/
      // needs-human/archived buckets) stay client-side by design, so they
      // only scan the LOADED pages. A plain "X of Y tasks" would read as
      // definitive even though unloaded pages may hold matches — qualify the
      // denominator (no auto-fetching: that would defeat #711's payload cap).
      const partialTotal = (lastBoardData && typeof lastBoardData.total_cards === "number")
        ? lastBoardData.total_cards
        : null;
      if (!showStandaloneCards && partialTotal != null && partialTotal > allCards.length) {
        return `factory — ${filtered.length} of ${base.length} loaded (${partialTotal} total)`;
      }
      return `factory — ${filtered.length} of ${base.length} loaded`;
    }
    const total = serverTotal != null ? serverTotal : base.length;
    const matched = serverTotal != null ? Math.min(filtered.length, serverTotal) : filtered.length;
    return `factory — ${matched} of ${total} task${total === 1 ? "" : "s"}`;
  }
  // Issue #711 review: the default (unfiltered) Factory view paginates too —
  // limit=50&offset=0 is always sent — so a truncated first page must not
  // read as the whole board. When the server reports more cards than the
  // loaded page covers, the header acknowledges pagination ("X of Y tasks")
  // instead of silently undercounting.
  const anyServerTotal = (lastBoardData && typeof lastBoardData.total_cards === "number")
    ? lastBoardData.total_cards
    : null;
  if (!showStandaloneCards && anyServerTotal != null && anyServerTotal > allCards.length) {
    return `factory — ${base.length} of ${anyServerTotal} task${anyServerTotal === 1 ? "" : "s"}`;
  }
  // Board header count: standalone-revealed view shows the pipeline split of
  // the total ("X of Y tasks"); otherwise the visible count ("X tasks").
  return showStandaloneCards
    ? `factory — ${pipelineCards.length} of ${allCards.length} task${allCards.length === 1 ? "" : "s"}`
    : `factory — ${base.length} task${base.length === 1 ? "" : "s"}`;
}

function boardEmptyMessage() {
  if (!boardFiltersActive()) return "No pipeline tasks yet.";
  // Issue #716 review: client-only filters over a partial page set — an
  // empty result only means "nothing among the loaded pages", so point at
  // Load more instead of reading as a definitive zero (keep the base prefix
  // so existing empty-state assertions stay compatible).
  if (boardPageState.hasMore && currentView() === VIEWS.FACTORY) {
    return "No tasks match the active filters. Only loaded pages were checked — click Load more for remaining cards.";
  }
  return "No tasks match the active filters.";
}

function populateBoardCards(container) {
  const allCards = lastBoardData && Array.isArray(lastBoardData.cards) ? lastBoardData.cards : [];
  // Drop open-guidance state for cards that vanished from the latest payload
  // (issue #377) so stale keys never leak.
  const presentKeys = new Set(allCards.map((c) => cardKey(c)));
  for (const key of Array.from(openGuidanceByKey.keys())) {
    if (presentKeys.has(key)) continue;
    const e = openGuidanceByKey.get(key);
    openGuidanceByKey.delete(key);
    // A ✓ success marker can outlive the card key it was persisted under:
    // linking a planner session to an issue re-keys the card (standalone →
    // issue:N), so drop-in deletion would orphan the confirmation. Re-home
    // it onto the present card carrying the same sessions so the re-apply
    // block still paints it there — but only when the host card has no entry
    // of its own: clobbering an entry the host already holds (e.g. an open
    // panel's typed text or a pending dispatch marker) would silently
    // discard it and re-enable a duplicate-submit button, while a pending
    // dispatch persists its own ok marker when it resolves.
    if (e && e.ok && Array.isArray(e.sessions) && e.sessions.length) {
      const host = allCards.find((c) => {
        const ids = new Set(liveCardSessions(c).map((s) => s && s.session_id));
        return e.sessions.some((id) => ids.has(id));
      });
      if (host && !openGuidanceByKey.has(cardKey(host))) openGuidanceByKey.set(cardKey(host), { ...e });
    }
  }
  const base = showStandaloneCards ? allCards : allCards.filter(isPipelineCard);
  const filtered = base.filter(matchBoardFilters);
  const sorted = sortBoardCardsList(filtered, boardFilters.sort);
  container.textContent = "";
  if (!sorted.length) {
    container.append(el("div", "board-empty dim", boardEmptyMessage()));
  } else {
    for (const card of sorted) container.append(renderBoardCard(card));
  }
  // "Load more" (issue #711): appended below the cards whenever the
  // accumulated Factory pages do not cover the full server-side match set.
  if (boardPageState.hasMore && currentView() === VIEWS.FACTORY) {
    const more = el("button", "btn board-load-more", "Load more");
    more.type = "button";
    more.onclick = () => { void loadMoreBoardCards(); };
    container.append(more);
  }
}

function applyBoardFilters() {
  if (boardTitleEl) boardTitleEl.textContent = boardHeaderTitle();
  if (boardClearBtn) boardClearBtn.hidden = !boardFiltersActive();
  if (boardCardsContainer) populateBoardCards(boardCardsContainer);
}

// appendBoardHeadActions adds the write-mode head buttons (+ Plan Task,
// Pre-release Audit, + New Issue) to the mounted head. Only created when the
// hub authoritatively reports write access, so a read-only board renders zero
// write controls in the DOM (not merely hidden).
function appendBoardHeadActions(head) {
  boardPlanTaskBtn = el("button", "btn primary board-plan-task", "+ Plan Task");
  boardPlanTaskBtn.type = "button";
  boardPlanTaskBtn.title = "Open the new-session dialog pre-selected to Plan Task (issue drafter)";
  boardPlanTaskBtn.onclick = () => openNewPlannerModal();
  boardPreReleaseAuditBtn = el("button", "btn board-pre-release-audit", "Pre-release Audit");
  boardPreReleaseAuditBtn.type = "button";
  boardPreReleaseAuditBtn.title = "Open a planner session that audits everything merged since the last tag";
  boardPreReleaseAuditBtn.onclick = () => openPreReleaseAuditModal();
  boardNewIssueBtn = el("button", "btn primary board-new-issue", "+ New Issue");
  boardNewIssueBtn.type = "button";
  boardNewIssueBtn.onclick = () => openIssueModal();
  head.append(boardPlanTaskBtn, boardPreReleaseAuditBtn, boardNewIssueBtn);
}

// ── fail-open revert for user-initiated server-filter switches (issue #716
// review): a filter switch that fails open leaves the mounted payload on the
// PREVIOUS filter, so the select, the persisted filters and the pagination
// state must revert back to match what is actually on screen — and the user
// must see an error toast instead of a silent state divergence.
function boardFilterSnapshot() {
  return {
    state: boardFilters.state,
    repo: boardFilters.repo,
    search: boardFilters.search,
    sort: boardFilters.sort,
    // Shallow copy of the pagination state BEFORE a filter switch resets
    // it, so a fail-open revert can restore the pagination that matches
    // the still-mounted lastBoardData instead of dropping it to page 1
    // (which would hide Load more and shrink the board on the next SSE
    // refetch).
    pageState: { nextOffset: boardPageState.nextOffset, pagesLoaded: boardPageState.pagesLoaded, hasMore: boardPageState.hasMore },
  };
}
function boardFiltersMatch(a, b) {
  return a.state === b.state && a.repo === b.repo && a.search === b.search && a.sort === b.sort;
}
function revertBoardFilterChange(prev) {
  boardFilters = { state: prev.state, repo: prev.repo, search: prev.search, sort: prev.sort };
  saveBoardFilters();
  if (boardStateSel) boardStateSel.value = prev.state;
  if (boardRepoSel) boardRepoSel.value = prev.repo;
  if (boardSortSel) boardSortSel.value = prev.sort;
  if (boardSearchInput) boardSearchInput.value = prev.search;
  // Restore the pre-switch pagination (a FRESH object, so any straggler
  // from the failed fetch stays invalidated by the identity change) and
  // bump boardFetchSeq so neither pre-switch writers nor a concurrent
  // same-URL SSE fetch for the failed filter can overwrite the reverted
  // state. nextOffset/pagesLoaded/hasMore stay aligned with the kept-
  // mounted lastBoardData before applyBoardFilters() runs.
  boardPageState = { nextOffset: prev.pageState.nextOffset, pagesLoaded: prev.pageState.pagesLoaded, hasMore: prev.pageState.hasMore };
  invalidateBoardFetches();
  applyBoardFilters();
}

// ── rate-limit stale-data banner (issue #722) ──
//
// While the hub is GitHub API rate-limited, board sweeps pause and both
// board-family views show cached data. The hub reports the active window as
// rate_limited_until (RFC3339) on GET /api/board; these helpers render a
// persistent, non-blocking banner in the Factory and Flow views until the
// deadline passes, a later payload omits the field, or the user dismisses
// the banner for this session.

// sessionStorage key remembering the deadline the user dismissed; a later
// (extended) deadline shows the banner again.
const RATELIMIT_BANNER_DISMISS_KEY = "piworkbench.rateLimitBannerDismissed";

// rateLimitDeadlineMs parses a payload's rate_limited_until into epoch ms,
// returning 0 when absent, unparseable, or already in the past (an expired
// window is no longer "active", so the banner hides without a refetch).
function rateLimitDeadlineMs(data) {
  const raw = data && typeof data.rate_limited_until === "string" ? data.rate_limited_until : null;
  if (!raw) return 0;
  const t = Date.parse(raw);
  return Number.isFinite(t) && t > Date.now() ? t : 0;
}

function hideRateLimitBanners() {
  if (rateLimitBannerTimer) { clearTimeout(rateLimitBannerTimer); rateLimitBannerTimer = null; }
  for (const bannerEl of [boardRateLimitBannerEl, flowRateLimitBannerEl]) {
    if (!bannerEl) continue;
    bannerEl.hidden = true;
    bannerEl.setAttribute("data-deadline", "");
    bannerEl.textContent = "";
  }
}

// syncRateLimitBanners is the single show/hide driver for both views' banners
// (issue #722): called on every Factory/Flow repaint with the latest payload.
// A future rate_limited_until renders the "showing cached board state"
// banner (deadline in the viewer's local time, dismissible for this session);
// anything else — field omitted, past deadline, dismissed — hides it. The
// armed timer re-syncs when the deadline lapses so the banner clears itself
// even without a new payload.
function syncRateLimitBanners(data) {
  if (rateLimitBannerTimer) { clearTimeout(rateLimitBannerTimer); rateLimitBannerTimer = null; }
  const deadline = rateLimitDeadlineMs(data);
  if (!deadline) { hideRateLimitBanners(); return; }
  let dismissed = null;
  try { dismissed = sessionStorage.getItem(RATELIMIT_BANNER_DISMISS_KEY); } catch (_) { /* private mode: no persistence */ }
  if (dismissed === String(deadline)) { hideRateLimitBanners(); return; }
  const when = new Date(deadline).toLocaleString();
  const deadlineKey = String(deadline);
  for (const bannerEl of [boardRateLimitBannerEl, flowRateLimitBannerEl]) {
    if (!bannerEl) continue;
    // Skip the rebuild while this banner already shows the same deadline:
    // re-creating the dismiss button on every SSE-driven repaint can
    // swallow an in-flight click (mousedown, repaint detaches the button,
    // mouseup lands on the new node so click never fires).
    if (!bannerEl.hidden && bannerEl.getAttribute("data-deadline") === deadlineKey) continue;
    bannerEl.hidden = false;
    bannerEl.setAttribute("data-deadline", deadlineKey);
    bannerEl.textContent = "";
    bannerEl.append(el("span", "board-ratelimit-text", `GitHub API rate-limited until ${when} — showing cached board state`));
    const dismiss = el("button", "board-ratelimit-dismiss", "\u00d7");
    dismiss.type = "button";
    dismiss.title = "Dismiss for this session";
    dismiss.onclick = () => {
      try { sessionStorage.setItem(RATELIMIT_BANNER_DISMISS_KEY, String(deadline)); } catch (_) { /* non-persistent session */ }
      hideRateLimitBanners();
    };
    bannerEl.append(dismiss);
  }
  // Re-sync when the deadline lapses (the +50ms margin keeps the re-check
  // just past the boundary). unref() keeps node-based UI tests from waiting
  // on the timer at process end; browsers ignore it.
  const timer = setTimeout(() => {
    rateLimitBannerTimer = null;
    syncRateLimitBanners(lastBoardData);
  }, Math.max(deadline - Date.now(), 0) + 50);
  if (timer && typeof timer.unref === "function") timer.unref();
  rateLimitBannerTimer = timer;
}

// mountBoardChrome builds the persistent board structure once (issue #271):
// the head (title, standalone toggle, GitHub hint, write controls), the
// filter bar (State/Repo/Sort selects, search input, Clear button) with its
// change handlers wired once, and the .board-cards container. Later renders
// never replace these elements — they only sync values and repopulate the
// cards, so focus/caret, open dropdowns, and #board's scrollTop survive.
function mountBoardChrome(box) {
  box.textContent = "";
  const head = el("div", "board-head");
  boardHeadEl = head;
  boardTitleEl = el("span", "board-title", "factory");
  boardStandaloneToggleEl = el("button", "board-toggle", "Show standalone");
  boardStandaloneToggleEl.type = "button";
  boardStandaloneToggleEl.hidden = true;
  boardStandaloneToggleEl.onclick = () => { showStandaloneCards = !showStandaloneCards; renderBoard(lastBoardData); };
  boardHintEl = el("span", "board-hint", "GitHub not configured — issue/PR/checks shown from local meta only");
  boardHintEl.hidden = true;
  head.append(boardTitleEl, boardStandaloneToggleEl, boardHintEl);
  // Issue #722: persistent rate-limit stale-data banner (hidden until the
  // latest payload carries a future rate_limited_until; syncRateLimitBanners).
  boardRateLimitBannerEl = el("div", "board-ratelimit-banner");
  boardRateLimitBannerEl.hidden = true;
  box.append(head, boardRateLimitBannerEl);
  boardActionsCanWrite = canWriteGitHub;
  if (canWriteGitHub) appendBoardHeadActions(head);

  const filterBar = el("div", "board-filters");
  const stateWrap = el("label", "board-filter-item");
  stateWrap.append(el("span", "board-filter-label", "State"));
  boardStateSel = el("select", "board-filter-state");
  for (const f of BOARD_STATE_FILTERS) {
    const o = el("option", null, f.label);
    o.value = f.id;
    boardStateSel.append(o);
  }
  boardStateSel.value = boardFilters.state;
  boardStateSel.addEventListener("change", () => {
    const prev = boardFilterSnapshot();
    boardFilters.state = boardStateSel.value;
    saveBoardFilters();
    const applied = boardFilterSnapshot();
    // Issue #711: the state partition and pagination reset together —
    // repaint from the current payload immediately, then re-fetch page 1
    // to replace the accumulated list under the new server-side filter.
    resetBoardPagination();
    applyBoardFilters();
    void loadBoard({
      onFailOpen: () => {
        // The refetch failed open with this switch still current (a later
        // switch supersedes it, and stale fetches never reach here): revert
        // to the previous filter so the toolbar cannot claim a filter the
        // on-screen payload does not carry.
        if (!boardFiltersMatch(boardFilterSnapshot(), applied)) return;
        revertBoardFilterChange(prev);
        toast("Board filter change failed — reverted to the previous board filter.", "error");
      },
    });
  });
  stateWrap.append(boardStateSel);
  const repoWrap = el("label", "board-filter-item");
  repoWrap.append(el("span", "board-filter-label", "Repo"));
  boardRepoSel = el("select", "board-filter-repo");
  boardRepoSel.addEventListener("change", () => {
    const prev = boardFilterSnapshot();
    boardFilters.repo = boardRepoSel.value;
    saveBoardFilters();
    const applied = boardFilterSnapshot();
    // Issue #711: repo= is a server-side filter; repaint from the current
    // payload, then reset pagination and re-fetch page 1.
    resetBoardPagination();
    applyBoardFilters();
    void loadBoard({
      onFailOpen: () => {
        if (!boardFiltersMatch(boardFilterSnapshot(), applied)) return;
        revertBoardFilterChange(prev);
        toast("Board filter change failed — reverted to the previous board filter.", "error");
      },
    });
  });
  repoWrap.append(boardRepoSel);
  const sortWrap = el("label", "board-filter-item");
  sortWrap.append(el("span", "board-filter-label", "Sort"));
  boardSortSel = el("select", "board-filter-sort");
  for (const f of BOARD_SORT_OPTIONS) {
    const o = el("option", null, f.label);
    o.value = f.id;
    boardSortSel.append(o);
  }
  boardSortSel.value = boardFilters.sort;
  boardSortSel.addEventListener("change", () => {
    boardFilters.sort = boardSortSel.value;
    saveBoardFilters();
    applyBoardFilters();
  });
  sortWrap.append(boardSortSel);
  boardSearchInput = el("input", "board-filter-search");
  boardSearchInput.type = "search";
  boardSearchInput.placeholder = "Search repo, issue, PR, title, labels…";
  boardSearchInput.value = boardFilters.search;
  boardSearchInput.addEventListener("input", () => {
    boardFilters.search = boardSearchInput.value;
    saveBoardFilters();
    applyBoardFilters();
  });
  boardClearBtn = el("button", "board-filter-clear", "Clear");
  boardClearBtn.type = "button";
  boardClearBtn.hidden = !boardFiltersActive();
  boardClearBtn.onclick = () => {
    const prev = boardFilterSnapshot();
    boardFilters.state = "all";
    boardFilters.repo = "all";
    boardFilters.search = "";
    boardFilters.sort = "default";
    saveBoardFilters();
    const applied = boardFilterSnapshot();
    boardStateSel.value = "all";
    boardRepoSel.value = "all";
    boardSortSel.value = "default";
    boardSearchInput.value = "";
    // Issue #711: resetting the filters may drop server-side params —
    // repaint from the current payload, then reset pagination and re-fetch.
    resetBoardPagination();
    applyBoardFilters();
    void loadBoard({
      onFailOpen: () => {
        if (!boardFiltersMatch(boardFilterSnapshot(), applied)) return;
        revertBoardFilterChange(prev);
        toast("Clear failed — restored the previous board filters.", "error");
      },
    });
  };
  filterBar.append(stateWrap, repoWrap, sortWrap, boardSearchInput, boardClearBtn);
  box.append(filterBar);

  boardCardsContainer = el("div", "board-cards");
  box.append(boardCardsContainer);
  syncBoardRepoOptions([]);
}

// syncBoardRepoOptions rebuilds the repo select's options only when the
// distinct repo set changes, then syncs the value to boardFilters.repo. A
// selected repo missing from the payload's repo list is kept as a disabled
// "(missing)" option so the select never silently resets itself (issue #271).
// Issue #750: when the payload carries the hub's authoritative data.repos
// list, the options come straight from it — a repo-filtered or paginated
// page no longer collapses the list. Older hubs without data.repos keep
// the card-derived + boardRepoUnion fallback (issue #711 review).
function syncBoardRepoOptions(allCards, data) {
  const payloadRepos = distinctBoardRepos(allCards);
  const listedRepos = boardPayloadRepos(data);
  let repos;
  if (listedRepos) {
    repos = listedRepos;
  } else {
    repos = payloadRepos;
    if (boardFilters.repo !== "all") {
      if (!boardRepoUnion) boardRepoUnion = new Set();
      for (const r of repos) boardRepoUnion.add(r);
      boardRepoUnion.add(boardFilters.repo);
      repos = [...boardRepoUnion].sort();
    } else {
      boardRepoUnion = new Set(repos);
    }
  }
  const missing = boardFilters.repo !== "all" && !(listedRepos || payloadRepos).includes(boardFilters.repo);
  const key = repos.join("\u0000") + (missing ? `\u0000${boardFilters.repo}` : "");
  if (key !== boardRepoOptionsKey) {
    boardRepoOptionsKey = key;
    boardRepoSel.textContent = "";
    const allOpt = el("option", null, "All repos");
    allOpt.value = "all";
    boardRepoSel.append(allOpt);
    for (const r of repos) {
      // The union always retains the selected repo; when the current payload
      // omits it, its option carries the issue-#271 "(missing)" marker and
      // is disabled so the select never silently resets itself.
      const isMissing = missing && r === boardFilters.repo;
      const o = el("option", null, isMissing ? `${r} (missing)` : r);
      o.value = r;
      if (isMissing) o.disabled = true;
      boardRepoSel.append(o);
    }
  }
  if (boardRepoSel.value !== boardFilters.repo) boardRepoSel.value = boardFilters.repo;
}

// updateBoardChrome syncs the mounted chrome to a fresh payload in place:
// title count, Clear visibility, standalone toggle, GitHub hint, repo
// options, and drifted filter values (issue #271). It never replaces the
// filter control elements.
function updateBoardChrome(data) {
  const allCards = data && Array.isArray(data.cards) ? data.cards : [];
  const pipelineCards = allCards.filter(isPipelineCard);
  const standaloneCount = allCards.length - pipelineCards.length;
  // Repo-drop guard (issue #271): drop a selected repo only when a NON-EMPTY
  // repo list arrives without it. /api/board can transiently return an empty
  // card set while the hub board cache rebuilds; that must neither reset
  // boardFilters.repo nor persist a reset. Issue #750: prefer the hub's
  // authoritative data.repos list — a repo-filtered page still carries every
  // visible repo there, so it must not trip the guard.
  if (boardFilters.repo !== "all") {
    const repos = boardPayloadRepos(data) || distinctBoardRepos(allCards);
    if (repos.length && !repos.includes(boardFilters.repo)) {
      boardFilters.repo = "all";
      saveBoardFilters();
    }
  }
  syncBoardRepoOptions(allCards, data);
  if (boardStateSel.value !== boardFilters.state) boardStateSel.value = boardFilters.state;
  if (boardSortSel.value !== boardFilters.sort) boardSortSel.value = boardFilters.sort;
  if (boardSearchInput.value !== boardFilters.search) boardSearchInput.value = boardFilters.search;
  boardStandaloneToggleEl.hidden = !(standaloneCount > 0 || showStandaloneCards);
  boardStandaloneToggleEl.textContent = showStandaloneCards ? "Hide standalone" : "Show standalone";
  boardStandaloneToggleEl.title = showStandaloneCards
    ? "Hide standalone interactive / release-draft / analyst cards"
    : "Show standalone interactive / release-draft / analyst cards";
  boardHintEl.hidden = !!(data && data.github_configured);
  // Issue #722: keep the rate-limit stale-data banner in sync with the
  // latest payload (hidden automatically once the deadline passes).
  syncRateLimitBanners(data);
  // Auth resolution can flip write access after the first mount; rebuild the
  // head's write controls in place when it does (issue #271).
  if (canWriteGitHub !== boardActionsCanWrite) {
    for (const b of [boardPlanTaskBtn, boardPreReleaseAuditBtn, boardNewIssueBtn]) {
      if (b && b.parentNode) b.parentNode.removeChild(b);
    }
    boardPlanTaskBtn = boardPreReleaseAuditBtn = boardNewIssueBtn = null;
    boardActionsCanWrite = canWriteGitHub;
    if (canWriteGitHub) appendBoardHeadActions(boardHeadEl);
  }
}

// renderBoard is the in-place update path (issue #271): it mounts the board
// structure once, then every repaint (board_updated, session_updated, view
// switch, card action) only syncs the chrome values and repopulates the cards
// region — the filter bar DOM instances and #board's scroll position survive.
function renderBoard(data) {
  lastBoardData = data || null;
  const box = $("#board");
  if (boardDetailOpen) {
    const cards = data && Array.isArray(data.cards) ? data.cards : [];
    // Issue #357 transient-empty guard (mirrors the repo-drop guards in
    // updateBoardChrome/syncFlowChrome): /api/board can transiently return an
    // empty card set while the hub board cache rebuilds — closing the open
    // detail on that would flash the list and clear the #task/ hash. Only a
    // NON-EMPTY payload lacking the open card is a real vanish; an empty
    // payload repaints from the remembered card.
    const card = findBoardCardByHash(boardDetailKey) || (cards.length === 0 ? boardDetailCard : null);
    if (!card) {
      // The open card no longer exists in the payload: fall back to the list.
      boardDetailOpen = false;
      boardDetailKey = null;
      boardDetailCard = null;
      if ((location.hash || "").startsWith("#task/")) location.hash = "";
    } else {
      // In-place detail re-render (SSE-driven refresh): keep the scroll
      // position and drop the mounted chrome refs so the board list remounts
      // cleanly when the detail closes.
      boardDetailCard = card;
      const scrollTop = box.scrollTop;
      boardCardsContainer = null;
      boardRepoOptionsKey = null;
      renderCardDetail(card);
      box.scrollTop = scrollTop;
      return;
    }
  }
  if (!boardCardsContainer) mountBoardChrome(box);
  updateBoardChrome(data);
  applyBoardFilters();
}

// ── server-side pagination / filtering (issue #711) ──────────────────────
// The Factory board fetches GET /api/board in pages: repo=/state= filters
// narrow the match set server-side, limit/offset page it (BOARD_PAGE_LIMIT),
// and total_cards/has_more drive the header counts and the "Load more"
// button. The Flow view only narrows by its selected repo — it renders the
// full historical set for that repo, so it passes no state/limit.

const BOARD_PAGE_LIMIT = 50;

// Pagination state for the accumulated Factory board payload: nextOffset is
// the offset of the next un-fetched page (== accumulated card count),
// pagesLoaded is how many pages are accumulated (SSE-driven refreshes
// re-fetch all of them so the list stays complete), hasMore mirrors the
// server's has_more.
let boardPageState = { nextOffset: 0, pagesLoaded: 1, hasMore: false };
let boardLoadMoreInFlight = false;
// Issue #711 review (concurrency): every writer to the accumulated board
// state — filter reset, multi-page refetch apply, Load-more append —
// assigns a FRESH boardPageState object, and every async page operation
// captures the state before its await and bails when it moved on. Without
// that, a Load-more page resolving after a filter reset concatenates the
// old filter's page into the new list with a de-aligned offset, and an SSE
// refetch that started before an append silently drops the appended page.
// Serialization is by state identity/counter, not fetch completion order.
// Both async board writers go through the shared boardWriteSnapshot() /
// boardWriteStale() pair below, which also snapshots the monotonic fetch
// token and the active view — a numeric/state comparison alone cannot see a
// reset back to the initial values, cannot tie a result to the view that
// started it, and cannot detect A→B→A view round trips.

function appendUniqueCards(target, cards) {
  const seen = new Set(target.map((c) => cardKey(c)));
  for (const c of cards) {
    const k = cardKey(c);
    if (seen.has(k)) continue;
    seen.add(k);
    target.push(c);
  }
}

// boardServerFilterActive reports whether the current Factory filters push a
// repo=/state= param into GET /api/board. The finer state buckets
// (backlog/in-review/needs-human/archived) and search stay client-side in
// matchBoardFilters, so they never activate the server-side filter.
function boardServerFilterActive() {
  return boardFilters.repo !== "all"
    || boardFilters.state === "active"
    || boardFilters.state === "closed";
}

function resetBoardPagination() {
  boardPageState = { nextOffset: 0, pagesLoaded: 1, hasMore: false };
}

// boardFetchUrl builds the GET /api/board URL for the active board-family
// view: repo (+ open/closed partition + limit/offset page) for Factory,
// repo only for Flow.
function boardFetchUrl(offset) {
  const parts = [];
  if (currentView() === VIEWS.FLOW) {
    if (flowState.repo !== "all") parts.push(`repo=${encodeURIComponent(flowState.repo)}`);
  } else {
    if (boardFilters.repo !== "all") parts.push(`repo=${encodeURIComponent(boardFilters.repo)}`);
    if (boardFilters.state === "active") parts.push("state=open");
    else if (boardFilters.state === "closed") parts.push("state=closed");
    parts.push(`limit=${BOARD_PAGE_LIMIT}`, `offset=${offset || 0}`);
  }
  return parts.length ? `/api/board?${parts.join("&")}` : "/api/board";
}

async function fetchBoardPage(offset) {
  const r = await fetch(boardFetchUrl(offset));
  if (!r.ok) throw new Error(`HTTP ${r.status}`);
  return await r.json();
}

// applyBoardPages merges fetched pages into one payload and syncs the
// pagination state, then renders the active view. The server pages by
// offset, so the pages are disjoint by contract and are concatenated as-is.
function applyBoardPages(pages) {
  const base = pages[0] && typeof pages[0] === "object" ? pages[0] : {};
  const cards = [];
  let hasMore = false;
  let total = null;
  for (const page of pages) {
    if (!page || typeof page !== "object") continue;
    // Dedupe each page against the already-merged ones (issue #711 review):
    // pages fetched at different times can overlap when the sort order
    // mutates between fetches. Cards within one page are the server's own
    // data and are kept as-is.
    if (Array.isArray(page.cards)) {
      if (cards.length) appendUniqueCards(cards, page.cards);
      else cards.push(...page.cards);
    }
    if (typeof page.total_cards === "number") total = page.total_cards;
    hasMore = !!page.has_more;
  }
  boardPageState = { nextOffset: cards.length, pagesLoaded: pages.length, hasMore };
  renderActiveBoardView({ ...base, cards, total_cards: total != null ? total : cards.length, has_more: hasMore });
}

// Supersession tracking for board fetches. boardFetchSeq is the token every
// loadBoard() call checks against before applying/rendering; it bumps only
// when a loadBoard starts with a DIFFERENT fetch URL than the current one,
// so a repo/view/filter switch supersedes in-flight fetches. A concurrent
// loadBoard with the SAME URL (e.g. boot's await racing the post-auth
// repaint) is a refetch of identical data: it shares the token and applies
// last-wins, as before.
let boardFetchSeq = 0;
let boardFetchUrlStarted = null;

// Shared board-write snapshot (issue #711 review, round 3): one definition
// of "stale" for every async board writer — loadBoard's refetch and
// loadMoreBoardCards's append — so the two cannot drift apart in what they
// check. A snapshot goes stale when any writer moved on while its fetch was
// in flight: a superseding loadBoard or view transition bumped
// boardFetchSeq, a filter reset / apply / append replaced boardPageState,
// or the active view changed. View transitions bump boardFetchSeq via
// invalidateBoardFetches() (called from setView) so even a round trip back
// to the starting view (Factory→Flow→Factory, Factory→Sessions→Factory)
// invalidates an in-flight write.
function boardWriteSnapshot() {
  return {
    fetchSeq: boardFetchSeq,
    pagesState: boardPageState,
    pagesWanted: boardPageState.pagesLoaded,
    viewAtStart: currentView(),
  };
}

function boardWriteStale(snap) {
  return boardFetchSeq !== snap.fetchSeq
    || boardPageState !== snap.pagesState
    || currentView() !== snap.viewAtStart;
}

// invalidateBoardFetches supersedes every in-flight board write. Called on
// view transitions (setView) so a Load-more append or refetch that started
// in one view can never apply after the user has navigated away — even
// when the round trip lands back on the same view, where the fetch-token
// and view snapshots alone would otherwise match again.
function invalidateBoardFetches() {
  boardFetchSeq++;
}

// loadBoard(opts): the optional opts.onFailOpen(err) callback fires only in
// the non-stale fail-open catch branches — the exact paths where the fetch
// failed but the mounted view (and its lastBoardData) stayed as-is. Callers
// that switch server-side state from a user action (the Flow repo select,
// the Factory filter bar) pass it to revert that state back to what the
// still-mounted payload actually represents; background/SSE loadBoard()
// calls stay silent.
async function loadBoard(opts) {
  if (!isBoardFamilyView()) return;
  // Cost-rate prefetch (issue #872): Factory/Flow render derived cost
  // chips from costRatesCache; resolve the (cached) settings fetch before
  // the first paint so chips don't pop in on a later SSE repaint. Never
  // fails the board load — costRatesReady resolves null on any error.
  await costRatesReady();
  if (!isBoardFamilyView()) return;
  // Entry snapshot (issue #711 review): the fetch token, the pagination
  // state object identity, its page count, and the view. Anything that
  // lands while these fetches are in flight — a superseding loadBoard, a
  // filter reset, a Load-more append, an apply, or a view switch —
  // invalidates this fetch: stale() makes it bail instead of applying an
  // older page set to the wrong state or view (including a flow repo A→B→A
  // flip, which the state identity alone cannot see).
  const fetchUrlAtStart = boardFetchUrl(0);
  if (boardFetchUrlStarted !== fetchUrlAtStart) {
    boardFetchSeq++;
    boardFetchUrlStarted = fetchUrlAtStart;
  }
  const snap = boardWriteSnapshot();
  const pagesWanted = snap.pagesWanted;
  const stale = () => boardWriteStale(snap);
  try {
    if (currentView() === VIEWS.FLOW) {
      // Flow renders the full historical set for its repo: no state/limit.
      const r = await fetch(boardFetchUrl(0));
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const payload = await r.json();
      if (stale()) return;
      renderActiveBoardView(payload);
      return;
    }
    // Factory: fetch page 1 plus enough further pages to cover the
    // previously accumulated pages, so an SSE-driven repaint keeps the
    // whole loaded set without duplicating cards.
    const pages = [await fetchBoardPage(0)];
    for (let p = 1; p < pagesWanted; p++) {
      pages.push(await fetchBoardPage(p * BOARD_PAGE_LIMIT));
    }
    // An append, reset, superseding refetch, or view switch moved on while
    // these were in flight: drop these stale pages instead of overwriting
    // newer state or rendering into another view.
    if (stale()) return;
    applyBoardPages(pages);
  } catch (e) {
    if (stale()) return;
    // A failed fetch must not leave its URL token behind: a retry of the
    // same (e.g. reverted) filter/switch always bumps boardFetchSeq
    // cleanly instead of being mistaken for a refresh of the current URL.
    boardFetchUrlStarted = null;
    // Fail-open (issue #711 review, round 3): a transient refetch failure
    // must not replace an already-mounted board with the error state. But
    // lastBoardData is shared across the Factory and Flow views, so the
    // fail-open gate must check that THIS view's DOM is actually mounted:
    // after switching from the other view, a failed initial load has no
    // mounted view to keep and must still render the error state instead
    // of silently leaving the pane blank.
    const failOpen = () => {
      if (opts && typeof opts.onFailOpen === "function") opts.onFailOpen(e);
    };
    if (currentView() === VIEWS.FLOW) {
      if (flowCanvasEl && lastBoardData) {
        failOpen();
        return;
      }
      renderFlowError(e);
      return;
    }
    if (boardCardsContainer && lastBoardData) {
      failOpen();
      return;
    }
    renderBoardError(e);
  }
}

// loadMoreBoardCards appends the next server page (offset == accumulated
// card count). A failed page fetch keeps the existing list mounted (the
// fail-open pattern of renderBoardError) — only a successful page re-renders.
async function loadMoreBoardCards() {
  if (boardLoadMoreInFlight || !boardPageState.hasMore) return;
  boardLoadMoreInFlight = true;
  // Issue #711 review: capture the accumulated state; a filter reset, an
  // SSE refetch apply, or anything else that replaced boardPageState while
  // this page was in flight invalidates it — applying would concatenate a
  // stale page under the new filter with a de-aligned offset.
  // Issue #711 review (round 2/3): share loadBoard's snapshot so the fetch
  // token is part of the staleness check too. View switches never replace
  // boardPageState and a flow fetch never touches it, so a Factory→Flow→
  // Factory round trip while this page was held would otherwise satisfy
  // both the state-identity and view checks and append the stale page onto
  // the flow payload before the factory reload applies.
  const snap = boardWriteSnapshot();
  try {
    const page = await fetchBoardPage(snap.pagesState.nextOffset);
    if (boardWriteStale(snap)) return;
    const current = lastBoardData && Array.isArray(lastBoardData.cards) ? lastBoardData.cards : [];
    const appended = page && Array.isArray(page.cards) ? page.cards : [];
    const cards = current.slice();
    // Dedupe by cardKey (issue #711 review): pages fetched at different times
    // can overlap when the sort order mutates between fetches.
    appendUniqueCards(cards, appended);
    const total = page && typeof page.total_cards === "number"
      ? page.total_cards
      : (lastBoardData && typeof lastBoardData.total_cards === "number" ? lastBoardData.total_cards : null);
    lastBoardData = {
      ...(lastBoardData || {}),
      cards,
      total_cards: total != null ? total : cards.length,
      has_more: !!(page && page.has_more),
    };
    boardPageState = {
      nextOffset: lastBoardData.cards.length,
      pagesLoaded: boardPageState.pagesLoaded + 1,
      hasMore: !!(page && page.has_more),
    };
    // Full render (issue #711 review), not just applyBoardFilters: the
    // appended page can introduce repos the <select> has never seen and the
    // first standalone cards (which drive the standalone toggle's
    // visibility), so the chrome must sync on the append too.
    renderBoard(lastBoardData);
  } catch (_) {
    // Fail open (issue #711): keep the accumulated list mounted.
  } finally {
    boardLoadMoreInFlight = false;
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
  if (!isBoardFamilyView()) return;
  clearTimeout(boardRefreshTimer);
  boardRefreshTimer = setTimeout(() => loadBoard(), REFRESH_DEBOUNCE_MS);
}

// Shorter trailing debounce for board_updated hub events. Webhook bursts can
// deliver notifications close together (the hub coalesces webhook broadcasts
// too, but a poller sweep and a webhook can still land back-to-back); this
// collapses a burst into one /api/board refetch while keeping webhook-driven
// updates near-immediate — unlike the 3s session_updated cadence above.
// Overridable via window.BOARD_UPDATE_DEBOUNCE_MS for the UI test suite.
const BOARD_UPDATE_DEBOUNCE_MS = (typeof window !== "undefined" && window.BOARD_UPDATE_DEBOUNCE_MS > 0)
  ? window.BOARD_UPDATE_DEBOUNCE_MS
  : 300;

let boardUpdateTimer = 0;
function scheduleBoardUpdateRefresh() {
  if (!isBoardFamilyView()) return;
  clearTimeout(boardUpdateTimer);
  boardUpdateTimer = setTimeout(() => loadBoard(), BOARD_UPDATE_DEBOUNCE_MS);
}

// ────────────────────────────────────────────────---------------- new issue modal (board)

// showIssueModal opens the issue modal, optionally pre-filled with a session's
// repo, extracted title/body, and the session_id attached to the submission.
function showIssueModal({ repo = "", title = "", body = "", sessionId = "", drafts = [], tasks = false } = {}) {
  const errBox = $("#im-error");
  if (errBox) { errBox.hidden = true; errBox.textContent = ""; }
  const repoEl = $("#im-repo"); if (repoEl) repoEl.value = repo || "";
  const titleEl = $("#im-title"); if (titleEl) titleEl.value = title || "";
  const bodyEl = $("#im-body"); if (bodyEl) bodyEl.value = body || "";
  const solveEl = $("#im-solve"); if (solveEl) solveEl.checked = false;
  const queueEl = $("#im-queue-solve"); if (queueEl) queueEl.checked = false;
  const sidEl = $("#im-session-id"); if (sidEl) sidEl.value = sessionId || "";
  // Draft picker: one row per draft title, with dependency and submitted
  // state (issue #269). Task-backed drafts (issue #699) always show the
  // picker — every row is an editable task with a status chip — while
  // transcript drafts show it only for N>1. Clicking a row pre-fills the
  // title/body fields with that draft (the modal keeps the same session_id);
  // submitted rows keep their ✓ #N chip. The initial selection is the first
  // draft not already submitted as an issue in this session, seeded from
  // resolvedDraftIssues (transcript) or the task rows' own status +
  // external_ref (tasks).
  const picker = $("#im-drafts");
  issueModalBatch = null;
  if (picker) {
    picker.hidden = true;
    picker.textContent = "";
    if ((Array.isArray(drafts) && drafts.length > 1) || tasks) {
      picker.hidden = false;
      const batch = {
        sessionId: sessionId || "", drafts, rows: [], statusEls: [], depsEls: [],
        hintEl: null, submitted: new Map(), activeIndex: 0, tasks: !!tasks,
      };
      issueModalBatch = batch;
      drafts.forEach((d, i) => {
        const label = (d && String(d.title || "").trim()) || `Draft ${i + 1}`;
        const row = el("button", "im-draft-row");
        row.type = "button";
        row.title = "Use this draft";
        row.append(el("span", "im-draft-title", label));
        let depsEl = null;
        if ((d && Array.isArray(d.dependsOnTaskIds) && d.dependsOnTaskIds.length) || draftDependencyTargets(d && d.body).length) {
          depsEl = el("span", "im-draft-deps", "");
          row.append(depsEl);
        }
        const statusEl = el("span", "im-draft-status", "");
        row.append(statusEl);
        row.onclick = () => selectDraftRow(i);
        batch.rows.push(row);
        batch.statusEls.push(statusEl);
        batch.depsEls.push(depsEl);
        picker.append(row);
      });
      batch.hintEl = el("div", "im-drafts-hint", "");
      picker.append(batch.hintEl);
      // Seed submitted chips: task-backed rows from their own status +
      // external_ref (issue #699); transcript rows from this session's
      // earlier resolvedDraftIssues entries.
      if (tasks) {
        drafts.forEach((d, i) => {
          const ref = d && d.externalRef;
          if (ref && ref.number != null) {
            batch.submitted.set(i, { n: ref.number, mode: d.status === "queued" ? "queued" : "" });
          }
        });
      } else {
        const resolved = sessionId ? resolvedDraftIssues.get(sessionId) : null;
        const modes = sessionId ? draftSubmitModes.get(sessionId) : null;
        if (resolved) {
          drafts.forEach((d, i) => {
            const t = String((d && d.title) || "").trim().toLowerCase();
            const n = t ? resolved.get(t) : null;
            if (n != null) batch.submitted.set(i, { n, mode: (modes && modes.get(t)) || "" });
          });
        }
      }
      refreshDraftBatchState();
      let initial = 0;
      for (let i = 0; i < drafts.length; i++) {
        if (!batch.submitted.has(i)) { initial = i; break; }
      }
      selectDraftRow(initial);
    }
  }
  showOnlyModal("issue-modal");
  const focusEl = titleEl || $("#im-repo");
  if (focusEl && focusEl.focus) focusEl.focus();
  // A prior queued-solve warning keeps submit disabled while the modal is
  // open; make sure it is fresh for this open.
  const submitBtn = $("#im-submit");
  if (submitBtn) submitBtn.disabled = false;
}

function openIssueModal() {
  modalOpenSeq++;
  showIssueModal();
}

function closeIssueModal(reset) {
  if (reset) {
    const repo = $("#im-repo"); if (repo) repo.value = "";
    const title = $("#im-title"); if (title) title.value = "";
    const body = $("#im-body"); if (body) body.value = "";
    const solve = $("#im-solve"); if (solve) solve.checked = false;
    const queue = $("#im-queue-solve"); if (queue) queue.checked = false;
    const sid = $("#im-session-id"); if (sid) sid.value = "";
  }
  const errBox = $("#im-error");
  if (errBox) { errBox.hidden = true; errBox.textContent = ""; }
  issueModalBatch = null;
  dismissModal();
}

$("#im-cancel").onclick = () => closeIssueModal(true);
// The two execution options are mutually exclusive: checking one unchecks
// the other (an issue is either solved now or queued until its dependencies
// close, never both).
$("#im-solve").addEventListener("change", () => {
  if ($("#im-solve").checked) {
    const queue = $("#im-queue-solve"); if (queue) queue.checked = false;
  }
});
$("#im-queue-solve").addEventListener("change", () => {
  if ($("#im-queue-solve").checked) {
    const solve = $("#im-solve"); if (solve) solve.checked = false;
  }
});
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
  const queueSolve = !!$("#im-queue-solve").checked;
  const sessionId = String(($("#im-session-id") && $("#im-session-id").value) || "").trim();
  if (!repo || !title) {
    showError("Repo and title are required");
    return;
  }
  // Multi-draft planner batch (N>1 transcript drafts, or any task-backed
  // batch — issue #699) + session_id: the modal stays open after each
  // successful POST, marks the submitted row with its issue number, and
  // auto-advances to the next unsubmitted draft; it closes only when the
  // whole batch is submitted (issue #269).
  const batch = (issueModalBatch && issueModalBatch.sessionId && (issueModalBatch.drafts.length > 1 || issueModalBatch.tasks))
    ? issueModalBatch : null;
  // Row active at submit time: selectDraftRow mutates the shared batch (and
  // the form fields) if another picker row is clicked while the POST is in
  // flight, so the success path must run against this snapshot, not the
  // possibly-mutated batch (issue #269 review).
  const batchSubmitIndex = batch ? batch.activeIndex : -1;
  // Resolve intra-batch planner dependencies: rewrite "Depends on: <title>"
  // lines to "Depends on #N" for drafts already submitted from this session.
  const resolved = sessionId ? resolvedDraftIssues.get(sessionId) : null;
  // Duplicate guard: this session already submitted an issue with this exact
  // title. Blocks silent duplicates (including resubmits after a queued-solve
  // label failure), replacing the old submit-disabled lock.
  const dup = resolved ? resolved.get(title.toLowerCase()) : null;
  if (dup != null) {
    showError(`already submitted as #${dup} — edit the title to create a different issue`);
    return;
  }
  const submitBtn = $("#im-submit");
  if (submitBtn) submitBtn.disabled = true;
  try {
    // Task-backed batch (issue #699): save the active row's inline edit and
    // submit through the hub's task submit route — the hub's task pipeline
    // owns dependency ordering/rewrite, so the transcript body rewrite and
    // resolvedDraftIssues ledger do not apply here.
    if (batch && batch.tasks) {
      const sub = await submitTaskBatch(batch, batchSubmitIndex, { solve, queueSolve });
      // Blocked solve dispatch (issue #732): surface the blockers inline, not
      // a silent no-op. sub.reused=false means this batch newly created the
      // issue (create-branch gate), not a refused re-dispatch of an existing one.
      if (sub && sub.blocked_by) {
        // The queued claim is gated on sub.queued: a create-branch block whose
        // queued-solve label failed (hub sends blocked_by with queued=false)
        // must report the issue was created but NOT queued (#737 review).
        showError(sub.reused
          ? `Issue #${sub.issue_number} exists, but the /solve re-dispatch was refused — task deps not done (${sub.blocked_by}). Re-submit after they close.`
          : sub.queued
            ? `Issue #${sub.issue_number} was created, but /solve was held — task deps not done (${sub.blocked_by}). It is queued for solve and runs once they close.`
            : `Issue #${sub.issue_number} was created, but /solve was held — task deps not done (${sub.blocked_by}). The queued-solve label did not land, so it was NOT queued — add the label or re-submit.`);
      }
      return;
    }
    const submitBody = (resolved && resolved.size) ? resolveDraftDependencies(body, resolved) : body;
    const payload = { repo, title, body: submitBody, solve, queue_solve: queueSolve };
    if (sessionId) payload.session_id = sessionId;
    const data = await postBoardAction("/api/board/issues", payload);
    const mode = solve ? "solve" : queueSolve ? "queued" : "";
    if (sessionId && data && data.issue_number != null) {
      let byTitle = resolvedDraftIssues.get(sessionId);
      if (!byTitle) { byTitle = new Map(); resolvedDraftIssues.set(sessionId, byTitle); }
      byTitle.set(title.toLowerCase(), data.issue_number);
      let modes = draftSubmitModes.get(sessionId);
      if (!modes) { modes = new Map(); draftSubmitModes.set(sessionId, modes); }
      modes.set(title.toLowerCase(), mode);
    }
    // Staleness guard: the captured batch is stale if the modal was
    // cancelled and reopened (issueModalBatch reassigned) or the user clicked
    // another picker row mid-POST (activeIndex moved). The issue WAS created
    // and is recorded above (session-level state), but the batch-specific UI
    // work below must not run against the new modal state.
    if (batch && (issueModalBatch !== batch || batch.activeIndex !== batchSubmitIndex)) return;
    if (queueSolve && data && data.queued_solve_warning) {
      // The issue exists but the queued-solve label POST failed (e.g. 422
      // label-does-not-exist): the issue was NOT queued. Surface the warning
      // inline and keep the modal open; the duplicate guard above blocks a
      // same-title resubmit, so submit stays available for the remaining
      // drafts of the batch.
      console.warn("issue created without queued-solve label:", data.queued_solve_warning);
      if (batch) {
        markBatchSubmitted(batch, data.issue_number, "queued");
        refreshDraftBatchState();
        const next = nextUnsubmittedDraft(batch);
        if (next != null) selectDraftRow(next);
      }
      showError(`Issue #${data.issue_number} was created, but the queued-solve label failed — the issue was NOT queued. Add the "queued-solve" label (or solve it now) manually; resubmitting the same title is blocked. (${data.queued_solve_warning})`);
      return;
    }
    if (batch) {
      markBatchSubmitted(batch, data.issue_number, mode);
      refreshDraftBatchState();
      const next = nextUnsubmittedDraft(batch);
      if (next == null) {
        closeIssueModal(true);
        if (isBoardFamilyView()) void loadBoard();
      } else {
        selectDraftRow(next);
      }
      return;
    }
    closeIssueModal(true);
    if (isBoardFamilyView()) void loadBoard();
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
  if (policy.maintainer_approved) {
    // Issue #899: the automergeOnMaintainerApproval fast path passes even
    // when raw caps are exceeded, so surface the reason it is eligible.
    // The fast path bypasses the caps and blocked paths, so the violation
    // rows below are not rendered for approved cards.
    rows.push({ kind: "pass", text: "Maintainer approval on current head — fast path (bypasses caps and blocked paths)" });
    return rows;
  }
  // Issue #967: when the hub stamped a blocked verdict, the modal lists the
  // verdict's full ordered gate trail (the same reasons the Slack chip
  // renders — block label, opt-in label, branch prefixes, caps with actuals
  // vs. limits, blocked paths), so the modal agrees with the badge.
  if (policy.automerge_state === "blocked" && Array.isArray(policy.automerge_reasons) && policy.automerge_reasons.length) {
    for (const reason of policy.automerge_reasons) {
      rows.push({ kind: "text", text: reason });
    }
    return rows;
  }
  // Issue #904: block-label hits mirror the Slack automergeVerdict's
  // "block label: <name>" reason (gar blockLabels block automerge
  // outright). Legacy policies without the key render unchanged.
  const blockLabels = Array.isArray(policy.blocked_labels) ? policy.blocked_labels : [];
  if (blockLabels.length) {
    rows.push({ kind: "list", text: "Block labels present (block automerge outright):", items: blockLabels });
  }
  if (policy.within_files === false) {
    rows.push({ kind: "text", text: `Exceeds maxChangedFiles: ${pr.changed_files || 0} files > limit ${policy.max_changed_files}` });
  }
  if (policy.within_lines === false) {
    // Issue #899: counted_lines is the effective line total after
    // test/comment exclusions (gar v0.15.0 policy keys). When present, show
    // counted vs. limit and keep the raw sum as secondary context only;
    // legacy policies without the key keep the raw-sum rendering.
    const counted = typeof policy.counted_lines === "number" && policy.counted_lines > 0 ? policy.counted_lines : null;
    if (counted != null) {
      rows.push({ kind: "text", text: `Exceeds maxChangedLines: ${counted} counted lines > limit ${policy.max_changed_lines} (raw +${pr.additions || 0}/−${pr.deletions || 0} before test/comment exclusions)` });
    } else {
      const lines = (pr.additions || 0) + (pr.deletions || 0);
      rows.push({ kind: "text", text: `Exceeds maxChangedLines: ${lines} lines (+${pr.additions || 0}/−${pr.deletions || 0}) > limit ${policy.max_changed_lines}` });
    }
  }
  const hits = Array.isArray(policy.blocked_path_hits) ? policy.blocked_path_hits : [];
  if (hits.length) rows.push({ kind: "list", text: "Blocked paths touched:", items: hits });
  if (policy.blocked_paths_truncated) rows.push({ kind: "text", text: "Blocked-path check incomplete: file list truncated at GitHub's 100-record page cap" });
  return rows;
}

// openPolicyModal shows why a PR would not auto-merge, reusing the shared
// #modal-backdrop (Escape and the Close button dismiss it, as for the other modals).
function openPolicyModal(card) {
  if (!card || !card.policy) return;
  const pr = card.pr || {};
  const num = pr.number != null ? `#${pr.number}` : "PR";
  const titleEl = $("#policy-modal-title");
  if (titleEl) {
    // A maintainer-approved card reaches the modal through the fast-path
    // pass chip (no warn chip), so the verdict must reflect that instead of
    // the blocked default; a stamped verdict decides the title (issue #967).
    const model = policyChipModel(card);
    const verdict = model && model.kind === "warn"
      ? "no auto-merge"
      : card.policy.maintainer_approved
        ? "auto-merge (maintainer approved)"
        : "auto-merge";
    titleEl.textContent = `PR ${num} — ${verdict} · ${card.repo || "(no repo)"}`;
  }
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
        body.append(el("div", row.kind === "pass" ? "policy-modal-row pass" : "policy-modal-row", row.text));
      }
    }
  }
  modalOpenSeq++;
  showOnlyModal("policy-modal");
}

function closePolicyModal() {
  dismissModal();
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
  modalOpenSeq++;
  showOnlyModal("release-modal");
}

function closeReleaseModal() {
  dismissModal();
}

$("#release-modal-close").onclick = () => closeReleaseModal();
