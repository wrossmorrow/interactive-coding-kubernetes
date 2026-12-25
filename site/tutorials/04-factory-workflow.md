# Tutorial 04 — Factory workflow: the autonomous loop

This tutorial walks the full autonomous factory loop end to end — from a rough
idea in a **planner session** to a **cut release** — using the hub UI on a
[Tutorial 01](/tutorials/01-first-k8s-deploy) / [Tutorial 02](/tutorials/02-ha-and-oauth)
install. For the internals of the board payload, the Flow DAG layout, and the
wake-up watcher, see the
[Factory board and Flow DAG guide](/guide/factory-and-flow).

The loop has five stages:

1. **Planner** session — draft `/solve`-ready issues (no write token).
2. **Solve / Fix** sessions — the issues become PRs.
3. **Review** — wake-up polling turns PR review activity into session wake-ups.
4. **Pre-release Audit** — a planner session gates the release.
5. **Release cut** — tag (and optional GitHub Release / workflow dispatch).

Prerequisites: a hub install from [Tutorial 01](/tutorials/01-first-k8s-deploy)
with GitHub write access wired through the board identity (the same token the
Tutorial 02 OAuth posture front-ends), and a target repo the hub can clone and
push. Everything below runs from the hub UI — no `kubectl` required.

## 1. Planner — draft issues without write access

Open the new-session dialog and pick kind **planner (issue drafter)** (or the
board's **+ Plan Task** button). A planner session runs the
`agents/planner.md` prompt: it inspects the repo statically, asks at most a
couple of clarifying questions, and emits one `<!-- BEGIN issue-draft -->`
block per draft with the exact `## Problem` / `## Requested Changes` /
`## Verification` layout.

Planner sessions are **token-level read-only** — the `github-auth` sidecar is
omitted, so the session cannot create issues, push branches, or comment. That
is deliberate: the human is the submission gate. Review each draft and click
**Submit as Issue** — the submit dialog lists one row per draft and creates
the issues via `POST /api/board/issues`, stitching each resulting issue onto
the planner's card immediately. Submission does **not** dispatch an agent by
itself: check **solve** to have the board post a `/solve` comment on the new
issue, or **queue_solve** to apply the `queued-solve` label (the queued-solve
workflow dispatches a solve run once the issue's open dependencies close).
The two checkboxes are mutually exclusive; with neither checked the issue is
created inert, awaiting an explicit `/solve` later.

Repo-qualified links matter here: planners commonly draft for *other*
repositories, and each submission is recorded as a `{Repo, Number}`
`IssueRef` on the session, so cross-repo drafts never pollute the flat issue
list (see the guide for the `linkIssueToSession` invariants).

Two guardrails worth internalizing before you rely on the loop:

- The planner never comments `/solve` on a freshly created issue unless you
  explicitly ask — submission and dispatch are two separate human decisions.
- The verifier list in each draft's `## Verification` section (e.g.
  `just check`, `node --test ui/app.test.mjs`) is what the solve session runs
  before finishing, so a good draft is the cheapest quality gate in the loop.

<img src="/images/chained-issues.png" alt="Planner session drafting a dependency chain of GitHub issues" class="ick-frame" />

## 2. Solve / Fix — issues become PRs

On the factory board, each issue card carries **Solve** (and, for PR cards
with review feedback, **Fix**) buttons. Both post the corresponding slash
comment on the issue on your behalf:

- **Solve** posts `/solve`; **Fix** posts `/fix` — the comment routes the
  agent runner onto a solve or fix run for that issue/PR.
- When a prior run exists, the action can target it with
  `/solve resume <run-id>` plus extra instructions, so a retry continues a
  run instead of starting cold (`POST /api/board/solve`,
  `pkg/hub/board_actions.go`).
- Checking **queue_solve** at submission time applies the `queued-solve`
  label, so a solve run is dispatched automatically once the issue's open
  dependencies close — no further manual action needed.

Each solve/fix session opens a PR; the board stitches PR state in (changed
files, checks, reviews, automerge policy) so the card's health chip reflects
live CI — hard-failing check conclusions render red, pending states warn, and
`cancelled` is its own chip, never red.

Agents never merge their own PRs. Two board actions gate the merge on your
behalf:

- **Approve** (`POST /api/board/pr/review`) submits the PR's `APPROVE` event
  on your behalf.
- **Automerge** (`POST /api/board/pr/automerge`) adds or removes the fixed
  `automerge` opt-in label — a constant, never user input. The label is
  only one of the tracks the repo's `.github/automerge-policy.json`
  recognizes: the hub's verdict (`pkg/hub/board_webhooks.go`) compares each
  PR against the policy's allowed branch prefixes, file/line caps, and
  `blockedPaths` list, and with `automergeOnMaintainerApproval` a verified
  human maintainer approval on the head SHA fast-paths automerge without
  the label at all. A policy's `requireAgentAudit` key stays advisory for
  the badge — gar's runtime pre-merge audit runs at automerge time, so it
  never changes the eligibility verdict. The `blockedPaths` list keeps
  authz-sensitive files off the automerge track: a PR touching them cannot
  automerge and needs a human.

<img src="/images/sessions.png" alt="Live transcript streamed from an autonomous CI runner solve session" class="ick-frame" />

## 3. Review — the wake-up loop

Review is where humans stay in the loop without babysitting sessions. The
hub's `WakeWatcher` (`pkg/hub/wakeup.go`) polls GitHub PR reviews with
conditional ETag requests (near-zero rate cost on quiet PRs) and wakes the
linked session when review activity lands:

- Link the session's open PR on the card (the board auto-discovers it from
  the session's head branch via `FindOpenPR`, and re-validates every tick).
- Per-session `wake_policy` controls what a wake may do:
  - `evaluate-and-stage` (default) — apply valid fixes locally, verify
    tests, write a summary for sign-off, **do not push**;
  - `auto-push` — commit, push accepted fixes, and reply to threads;
  - `off` — the watcher never wakes this session.
- `max_wakeups_per_human_turn` (default `1`) guards against author-vs-reviewer
  ping-pong loops and resets with each human prompt.

A staged wake flips the session to `needs-attention`; the archive banner says
"PR review wake-up completed — review staged changes before pushing," and when
the review work produced a CI/review session, the banner offers a
**View CI Review** button that jumps straight to it
(`last_review_session_id` on the session metadata).

## 4. Pre-release Audit — gate the release

When the merged work should ship, start a **Pre-release Audit**: the board
offers a pre-selected planner session (named `Pre-release audit (<tag>..HEAD)`)
with a staged audit prompt for the repo's latest tag. The audit session runs
read-only and ends with a verdict line — `READY` or `HOLD`.

The UI parses the verdict (`auditVerdictFromText`, issue #288): a `READY`
verdict surfaces a **Cut release** button in the session topbar. A new run
supersedes any previous verdict, and `HOLD` is recorded but inert.

## 5. Release cut — tags, drafts, and bands

**Cut release** opens the cut-release modal:

- **Tag mode (default)** — creates a lightweight git tag via
  `POST /api/board/tags`, pre-filled with the next patch version from the
  repo's latest full-semver tag. With the Advanced **"Also create GitHub
  Release"** toggle checked (for repos without a release-notes workflow), the
  modal additionally POSTs `/api/board/releases` with the same `tag_name`
  afterwards — tag first, so each failure is individually visible.
- **Dispatch mode** — if the repo has a release workflow
  (`.github/workflows/release.yml|yaml`, detected via
  `/api/board/workflow-dispatch-target`), the modal submits
  `POST /api/board/workflow-dispatches` with `{ref, inputs: {version,
  dry_run}}` instead; the "Create release + tag instead" escape hatch forces
  the tag path back.

The new tag becomes a **release band**: `pkg/hub/board_releases.go` parses
full `vMAJOR.MINOR.PATCH` tags (with semver §11 pre-release ordering), sorts
bands newest-first by true numeric semver, and resolves which merged PRs
landed in which release. Release drafts (issue #351) live on the
[Flow DAG](/guide/factory-and-flow) as band-adjacent nodes rather than on the
card board.

## Slack-native workflow — the same loop without opening the UI

Every stage above has a Slack twin. With the hub's inbound Slack command
listener enabled — `SLACK_APP_TOKEN` (a Socket Mode `xapp-…` token, no
Ingress needed) plus `SLACK_CHANNEL`, and `SESSION_SLACK_BOT_TOKEN` for
in-thread replies — the same planner → solve → review loop runs from
Slack (`pkg/hub/slackbot`):

- **Slash commands** (any channel the app is in): `/plan`, `/solve`,
  `/fix`, `/create`, and `/audit <owner/repo>` — the Slack twins of the
  board's Plan Task, Solve, Fix, and Pre-release Audit actions. `/plan`
  roots a thread whose replies forward to the planner session, and the
  planner's issue drafts post back into that thread.
- **In-thread `!` commands** (Slack never delivers slash commands typed
  inside a thread): `!solve`, `!fix`, `!create`, `!submit [solve|queue]`,
  and `!close`. `!submit` inside a `/plan` thread submits the drafted
  issue chain — `!submit solve` dispatches a solve run, `!submit queue`
  applies the `queued-solve` label — and `!close` closes the planner
  session.
- **Reaction-based submission** on planner draft messages (needs the
  Slack app's `reactions:read` scope): the default map
  `+1=create-issue, white_check_mark=create-and-solve,
  x=request-feedback, -1=request-feedback` (override with `SLACK_REACTION_ACTIONS`, bare
  shortcodes, fixed action enum) means a 👍 on a draft creates that
  issue, a ✅ creates it **and** starts solving it, and ✖/👎 ask the
  planner session to request details. Reaction users are authorized the
  same fail-closed way as commands (Slack member-ID allowlist via
  `SLACK_ALLOWED_USERS`, GitHub permission via `SLACK_USER_MAP` when
  repo-scope RBAC is on — see [Tutorial 02](/tutorials/02-ha-and-oauth)).
- **Optional Slackifier LLM features**: with `SLACK_LLM_ENDPOINT` +
  `SLACK_LLM_MODEL` (OpenAI-compatible, e.g. an in-cluster AI gateway),
  long planner replies are condensed into a short Slack digest and
  natural-language submit intent ("submit them all and start solving")
  routes to the deterministic `!submit` primitive. Both fail open to the
  plain behavior on any LLM error, and the hub is the only component that
  calls the LLM.

One repo-side wiring detail ties Slack-initiated dispatch to the
guardrail in stage 1: the board's **solve**/queue and Slack `/solve`/
`/fix` triggers post comments as the hub's bot identity, and the
`.github/workflows/agent-solve-issue.yml` / `agent-fix-pr.yml` comment
triggers only accept that identity when the repo defines a
**`SESSION_HUB_BOT` repository variable** set to the bot's GitHub login —
otherwise a bot comment fails the trigger's author-association gate and
no agent run dispatches. The planner prompt itself lives in
`agents/planner.md` regardless of which surface starts the session.

## Verify

Verify the loop closed:

```bash
# the cut tag exists and the board re-banded:
git ls-remote --tags https://github.com/<owner>/<repo> | tail -3
```

…and in the UI, the **Flow** view shows the new release band with the merged
PRs resolved into it, while the factory board's Unreleased band is empty
again.

## Next

- [Factory board and Flow DAG](/guide/factory-and-flow) — board payload, Flow
  DAG v2 internals, and wake-watcher details.
- [MCP and telemetry](/guide/mcp-and-telemetry) — programmatic access to the
  same archive that feeds these surfaces.
- [Tutorial 03 — Sandbox security](/tutorials/03-sandbox-security) — harden
  the egress posture the factory's sandboxes run behind.
- [Tutorial 02 — HA + OAuth](/tutorials/02-ha-and-oauth) — the
  proxy-headers auth and repo-scope RBAC that gate who may run this loop
  from the browser or Slack.