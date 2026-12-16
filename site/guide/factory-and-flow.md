# Factory board and Flow DAG

The hub's UI has two flagship surfaces that turn raw session metadata into
an operational picture: the **factory board** (issue → session → PR cards)
and the **Flow DAG** (the same sessions as a release-banded layered graph).
Both are built on the same board payload (`GET /api/board`), rendered by
vanilla JS in `ui/static/` (zero-build, no bundler), and enriched by
hub-side watchers that stitch in live GitHub and Kubernetes state.

## Factory board cards

`pkg/hub/board_cards.go` builds one mutable `taskCard` per issue: repo,
issue number, PR number, the sessions stitched to the card, plus cached
GitHub state merged in by the task watcher — PR info and changed files,
reviews, issue state, check runs, the main-build run, the automerge policy,
and the release band. Still-open same-repo dependencies (the issue's
`Depends on #<n>` footers intersected with the cached open-issue list)
land in `taskCard.blockedBy`.

`ui/static/board.js` renders the cards and classifies CI state per check
run — hard-failing conclusions (`failure`, `timed_out`, `stale`) render red,
pending states warn, `cancelled` is its own non-red chip, everything else
is green — so a card's health chip never lies about partial green checks.

<img src="/images/factory-board.png" alt="Factory board showing live issue and PR cards" class="ick-frame" />

### Board actions

All board mutations go through the `/api/board/*` routes registered in
`pkg/hub/server.go`: `POST /api/board/issues`, `/solve`, `/fix`,
`/pr/review`, `/pr/automerge`, `/pr/merge`, `/releases`, and `/tags`.

Two of them matter most in the agent factory loop:

- **`/solve resume <id>`** — `POST /api/board/solve`
  (`handleBoardSolve`, `pkg/hub/board_actions.go`) posts a `/solve` (or
  `/fix`) comment on the issue on behalf of the logged-in user; supplying
  a resume run id rewrites the comment to `/solve resume <id>` (with any
  extra instructions appended), which routes the agentrunner back onto a
  prior run instead of starting cold.
- **Planner Issue submission** — the same `POST /api/board/issues` path
  accepts a planner session's drafted issues (see below), creating them in
  GitHub and stitching the resulting issue onto the planner's card
  immediately.

## Repo-qualified IssueRefs (#399)

Planners draft issues for *other* repositories, so a flat, repo-less issue
number on session metadata is ambiguous. `sessions.IssueRef`
(`pkg/sessions/types.go`) is the authoritative, repo-qualified link:
`{Repo, Number}`, appended (deduped by repo+number) on every submission.

`linkIssueToSession` (`pkg/hub/board_actions.go`) records every submitted
issue on the referenced session's metadata two ways:

1. **`IssueRefs`** — the authoritative list; cross-repo drafts never pollute
   the flat `IssueNumbers` list.
2. **`IssueNumber`/`IssueNumbers`** — legacy flat bookkeeping for pre-IssueRef
   consumers, appended only for same-repo (or repo-less) submissions.

Two invariants protect the board from losing planner cards:

- The session's home `Repo` is stamped on its **first** link only (healing
  a stale or typo'd seed repo, issue #97); once any issue is linked the
  repo is sticky, so a later cross-repo submission never re-keys the session.
- A planner carrying a bare, pre-#399 `IssueNumber` still gets its home-repo
  ref minted on link, because once *any* ref exists, the board's
  refs-confirmation gate zeroes unconfirmed issue numbers.

The same invariants hold on the archive path: the hub's merge logic
(`pkg/hub/archive.go`) preserves `IssueRefs` across planner archives (the
agentrunner metadata shape carries no `issue_refs`) and mints the home-repo
ref for a bare planner `IssueNumber`, so an archiving planner never loses
its cross-repo draft cards or flow edges. `agents/planner.md` codifies the
planner side: draft `/solve`-ready issues inside `<!-- BEGIN issue-draft -->`
blocks, let the user submit each as a separate issue from the hub UI
(the submit dialog lists one row per draft through the same
`POST /api/board/issues` path), and never create issues from the session
itself — planners get no GitHub write token.

## Flow DAG v2 (`ui/static/flow.js`)

The Flow view renders the repo's pipeline as a real layered DAG:

- **`buildFlowDAG(boardData, repo, opts)`** is a *pure function* — a
  deterministic model with no DOM reads; layout is never measured from the
  rendered page. Same-band edges are simple paths; cross-band edges run
  vertically between release bands.
- **Release bands** — parseable semver tags (plus release drafts; issue
  #351 keeps release-draft nodes out of the *card* board and puts them here)
  form horizontal bands; the Unreleased band always sits adjacent to the
  newest release band, and bands stack vertically.
- **Semver band sort (#339)** — a pure-JS mirror of the hub's version
  ordering lets the Sort select order bands by true semver asc/desc;
  parseable semvers order by true version, not lexicographically.
- **Lineage hover (#330)** — hovering a node lights its full causal lineage
  (every upstream ancestor and downstream descendant) via `.is-lineage` /
  `.is-dimmed` classes: a pure CSS transition with no re-render, so a hover
  under a stationary cursor during SSE bursts keeps its mouseenter state.
  An auto-scroll-to-latest flag scrolls to the newest band on first render.
- **In-place updates (#337)** — `renderFlow` follows the in-place update
  path (mirroring `renderBoard`/`mountBoardChrome` from #271): SSE-driven
  refreshes never rebuild the DOM, so canvas scroll position, toolbar focus,
  and lineage hover all survive webhook bursts with no flicker.
- **#351 rule** — sessions attach to the board by their issue/PR identity,
  not by free-floating state; release drafts live on the Flow DAG only.

<img src="/images/flow-highlight.png" alt="Flow DAG with lineage hover highlighting upstream and downstream nodes" class="ick-frame" />

## Wake-up watcher (`pkg/hub/wakeup.go`)

The `WakeWatcher` polls GitHub PR reviews using conditional ETag
(`If-None-Match`) requests against the REST API — zero inbound webhooks,
near-zero rate cost on quiet PRs — and wakes linked interactive sessions
when review activity lands:

- **`wake_policy`** — per session: `evaluate-and-stage` (default: apply
  valid fixes locally, verify tests, write a summary for human sign-off,
  **do not push**), `auto-push` (commit and push accepted fixes, reply to
  threads), or `off`.
- **`max_wakeups_per_human_turn`** (default `1`) — guardrail against
  author-vs-reviewer ping-pong loops; reset with each human prompt.
- **`FindOpenPR` auto-discovery** — the watcher resolves the open PR whose
  head branch matches the session's live branch; auto-linked PRs are
  re-validated every tick and unlinked when the branch no longer has one,
  while explicitly user-linked PRs are never touched.
- **Topology note** — wake-up polling runs only in the single-process
  `--role=all` hub: with the `--role=ingestor` topology (issue #521) the
  ingestor owns the board sweep, but no split-mode replica builds a
  Spawner, so PR-review wake-ups are unavailable there (the hub logs a
  loud startup warning); wake-driven sessions need a `--role=all` hub.

Session metadata itself (repo, branch, HEAD SHA) is re-read on every daemon
flush, so a wake always evaluates against current state.

## Live Kubernetes events modal (`ui/static/k8sevents.js`)

On the k8s backend the hub runs a bounded informer over the configured
namespaces and exposes it as a read-only surface (issue #426):
`GET /api/k8s-events?namespace=…&object=…&type=…`. The hub never leaks raw
`corev1.Event` objects across the boundary — the endpoint returns projected
`K8sEvent` records only.

The UI (issue #427) adds the events chip + modal and an inline feed in the
provisioning banner. Two properties keep it cheap and honest:

- **Open-only polling** — the ~3s interval runs *only while the modal is
  open*; closed, there are no background requests.
- **Clean latch on disabled** — with no configured source (local spawner,
  or `--k8s-event-namespaces` empty), the endpoint answers `200` with
  `enabled: false` — never 502 — so the provisioning banner latches its
  detail closed instead of retrying against a persistent failure.

<img src="/images/session-launch-events.png" alt="Live Kubernetes events streamed in the provisioning banner while a sandbox pod starts" class="ick-frame" />

## See also

- [MCP and telemetry](/guide/mcp-and-telemetry) — how the same archive that
  feeds these surfaces is exposed programmatically.
- [00 — Local dev in 60s](/tutorials/00-local-dev) — run the whole loop
  locally with the fake pi.