# JobStore — Hub-Owned Execution Ledger

**Status:** Implemented through Phase 3.1 (PRs #798, #800, #803, #801, #804, #799); see "Deferred" below for the remaining scope.

## Motivation

`JobStore` completes the hub's three-entity core:

- **`Task` (`TaskStore`)** — *what* work is requested (`draft` → `done` / `abandoned`, dependencies, optional external issue/PR reference).
- **`Job` (`JobStore`)** — *an execution unit* (`solve`, `review`, `fix`, `ci`, `audit`, `release`, `deploy`) with a provider-agnostic lifecycle and outcome.
- **`Session` (`SessionStore`)** — an interactive or automated `pi` transcript plus resource/token telemetry.

### Goals

1. **Eliminate GitHub Actions REST polling (`FetchActionsRuns`).** Persist execution state from `workflow_run` webhooks and `/internal/archive` ingests in Postgres so the board, `auto-rerun`, and progress queries do not burn the shared 5,000 req/hr installation quota.
2. **Unify execution observability.** Give agent runs, CI checks (including `test-proof` `tree_sha`), releases, and deploys one queryable row shape attached to `Task`.
3. **Create a provider-agnostic execution seam.** Keep GitHub Actions quirks (`run_id` + `run_attempt`) behind `ExternalRef` so non-GitHub executors (Tekton `PipelineRun`, K8s `Job`, local runners) can plug in later without changing `TaskStore`, Slack, or the UI.

---

## Data Model (`pkg/hub/state/jobs.go`)

```go
// JobStatus is a monotonic execution lifecycle stage.
// Terminal states are succeeded, failed, and cancelled.
type JobStatus string

const (
	JobStatusQueued    JobStatus = "queued"
	JobStatusRunning   JobStatus = "running"
	JobStatusSucceeded JobStatus = "succeeded"
	JobStatusFailed    JobStatus = "failed"
	JobStatusCancelled JobStatus = "cancelled"
)

// JobKind classifies what the execution did.
type JobKind string

const (
	JobKindSolve   JobKind = "solve"
	JobKindReview  JobKind = "review"
	JobKindFix     JobKind = "fix"
	JobKindCI      JobKind = "ci"
	JobKindAudit   JobKind = "audit"
	JobKindRelease JobKind = "release"
	JobKindDeploy  JobKind = "deploy"
	JobKindOther   JobKind = "other"
)

// JobProvider identifies the execution backend.
type JobProvider string

const (
	JobProviderGitHubActions JobProvider = "github_actions"
	JobProviderTekton        JobProvider = "tekton"
	JobProviderK8s           JobProvider = "k8s"
	JobProviderLocal         JobProvider = "local"
)

// JobExternalRef holds provider-specific execution coordinates (stored as JSONB,
// mirroring Task.ExternalRef).
type JobExternalRef struct {
	Provider string `json:"provider"`            // e.g. "github_actions"
	RunID    string `json:"run_id"`              // numeric GitHub run ID or Tekton/K8s UID
	Attempt  int    `json:"attempt"`             // 1-based attempt (always >= 1)
	Workflow string `json:"workflow,omitempty"`  // workflow path/name or Pipeline name
	URL      string `json:"url,omitempty"`
	HeadSHA  string `json:"head_sha,omitempty"`
	Ref      string `json:"ref,omitempty"`       // git ref the run executes on: tag on tag-push rows, dispatch ref on Dispatch ledger rows
	Tag      string `json:"tag,omitempty"`       // release tag the dispatch cuts (CutRelease dispatch mode); issue #933
	TreeSHA  string `json:"tree_sha,omitempty"`  // reserved; no writer today (see below)
}

// Job is one hub-owned immutable-per-attempt execution record.
type Job struct {
	ID          string          `json:"id"`                     // UUIDv7
	Repo        string          `json:"repo"`                   // owner/name
	TaskID      string          `json:"task_id,omitempty"`      // optional link to TaskStore
	SessionID   string          `json:"session_id,omitempty"`   // optional link to sessions.Metadata
	Kind        JobKind         `json:"kind"`
	Status      JobStatus       `json:"status"`
	Conclusion  string          `json:"conclusion,omitempty"`   // bottom-line verdict/outcome
	Summary     string          `json:"summary,omitempty"`      // short human-readable summary / failure reason
	ExternalRef *JobExternalRef `json:"external_ref,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	EndedAt     *time.Time      `json:"ended_at,omitempty"`
	UpdatedAt   time.Time       `json:"updated_at"`
}
```

### Field Design Notes & Downstream Impacts

- **`TaskID` on `Job` (denormalized alongside `SessionID`).** Avoids three-table joins (`jobs → sessions → tasks`) for `ListJobsByTask`, and supports non-session jobs (`ci`, `release`, `deploy`) that have no `SessionID`.
- **`Conclusion` & `Summary`.** Carry the bottom-line verdicts the hub already produces (`APPROVE`, `REQUEST_CHANGES`, `COMMENT`, `READY`, `HOLD`, `success`, `failure`, `cancelled`, etc.) plus a concise reason/summary string. Consumers can render execution history without opening session transcripts.
- **`ExternalRef` (JSONB).** Keeps provider-specific metadata extensible without schema churn across providers (`github_actions`, `tekton`, `k8s`, `local`). `Ref` carries the run's git ref — the tag name on tag-triggered runs (workflow_run `head_branch`), the dispatched ref on runner-dispatched rows — the per-tag attribution the release watch uses to pin ledger evidence to a cut (issue #927). `Tag` (issue #933) carries the release tag a dispatch cut was dispatched to cut — `CutRelease`'s dispatch mode stamps `req.TagName` there while `Ref` keeps the dispatch ref (`TargetCommitish` or the default branch) — so dispatch-cut releases are tag-attributable without overloading `Ref`; the webhook's fill-if-empty merge carries it like the other metadata fields and the release watch's tag correlation reads `Tag` with `Ref` as the fallback for rows written before the field existed. `TreeSHA` is **reserved but unwritten**: no code populates it today. It is deliberately held for a future test-proof-attested enrichment — CI runs have no archive session, so `tree_sha` will arrive from test-proof attestations when attested badges land in the UI, not from webhook/archive ingestion.
- **Telemetry excluded.** Token counts, CPU, throttling, and peak memory remain exclusively on `sessions` — `Job.SessionID` links directly to that record, avoiding dual-write drift and inflated `jobs` rows.

---

## Identity & Re-run Semantics

**Natural key:** `(provider, repo, run_id, attempt)`

- **Immutable row per attempt.** GitHub Actions reusing the same `run_id` across re-runs (while incrementing `run_attempt` `1 → 2`) is a GitHub-specific quirk. In Tekton and Kubernetes, every retry is a distinct `PipelineRun` / `Job` UID. Keying by `(provider, repo, run_id, attempt)` gives every backend the same model:
  - Attempt 1's failure and session stay intact alongside attempt 2's success and session.
  - Status transitions remain strictly monotonic (`queued` → `running` → `succeeded` | `failed` | `cancelled`).
  - Flake and retry rates become a straightforward SQL query over `jobs`.
- **Session linkage.** `sessions.Metadata.RunID` currently stores `run_id` without `run_attempt`. On `/internal/archive` ingest, the hub matches the `(github_actions, repo, run_id, attempt)` row (falling back to the latest attempt when `run_attempt` is absent). Adding an optional `run_attempt` field to `sessions.Metadata` later will tighten exact per-attempt matching without breaking existing sessions.

---

## Postgres Schema (`pkg/hub/state/migrations/013_jobs.sql`)

```sql
CREATE TABLE IF NOT EXISTS jobs (
    id           TEXT PRIMARY KEY,
    repo         TEXT NOT NULL,
    task_id      TEXT NOT NULL DEFAULT '',
    session_id   TEXT NOT NULL DEFAULT '',
    kind         TEXT NOT NULL,
    status       TEXT NOT NULL,
    conclusion   TEXT NOT NULL DEFAULT '',
    summary      TEXT NOT NULL DEFAULT '',
    provider     TEXT NOT NULL DEFAULT '',
    external_id  TEXT NOT NULL DEFAULT '',
    attempt      INT  NOT NULL DEFAULT 1,
    external_ref JSONB,
    created_at   TIMESTAMPTZ NOT NULL,
    started_at   TIMESTAMPTZ,
    ended_at     TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_external_ref
    ON jobs (provider, repo, external_id, attempt)
    WHERE provider <> '' AND external_id <> '';

CREATE INDEX IF NOT EXISTS idx_jobs_task_created
    ON jobs (task_id, created_at)
    WHERE task_id <> '';

CREATE INDEX IF NOT EXISTS idx_jobs_repo_created
    ON jobs (repo, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_jobs_session
    ON jobs (session_id)
    WHERE session_id <> '';
```

`provider`, `external_id`, and `attempt` are promoted columns mirroring `ExternalRef` so the unique partial index enforces O(1) idempotent upserts across concurrent webhook deliveries and archive ingests.

### `JobStore` Interface

Implemented with full parity by `MemoryJobStore` and `PostgresJobStore` (following `TaskStore`'s convention):

- `CreateJob(ctx, *Job) (*Job, error)` — assigns UUIDv7 if empty.
- `UpsertByExternalRef(ctx, *Job, mergeFn) (*Job, error)` — atomic insert-or-merge keyed on `(provider, repo, external_id, attempt)`; on the create path `mergeFn` runs with a `nil` existing job and may veto the insert by returning `ErrJobCreateVetoed` (no row written), so gated-no-op deliveries are dropped atomically with the upsert.
- `GetJob(ctx, id) (*Job, error)` — returns `ErrJobNotFound` when absent.
- `LookupByExternalRef(ctx, provider, repo, runID, attempt) (*Job, error)` — exact attempt lookup (and helper for latest attempt when `attempt <= 0`).
- `ListJobsByTask(ctx, taskID) ([]Job, error)` — ordered by `created_at ASC`.
- `ListJobsByRun(ctx, provider, repo, runID) ([]Job, error)` — every attempt of one run, ordered by `created_at ASC` (window-free, run-scoped).
- `ListJobsByRepo(ctx, repo, opts) ([]Job, error)` — ordered by `created_at DESC`, bounded limit.
- `ListJobsQueuedOlderThan(ctx, cutoff, limit) ([]Job, error)` — queued rows with `updated_at < cutoff`, ordered `updated_at ASC` (stalest first), bounded limit; the scan the stale-queued reaper uses (see below).
- `UpdateJob(ctx, id, fn) (*Job, error)` — CAS / advisory-locked mutation.

---

## Stale Queued Rows — Out-of-Order Webhook Window (issue #831)

The gated-no-op create-path veto (issue #822, `mergeWorkflowRunJob`) is atomic with the upsert: a `completed/skipped` delivery either finds an existing row (cancelling it) or vetoes the insert with no row to lose. One residual window remains, accepted as low-risk:

- If GitHub delivers the run's `completed/skipped` delivery **before** its `requested`/`queued` delivery (out-of-order webhook delivery), the skipped completion is vetoed with no row to lose — and the later `requested` delivery then inserts a fresh `queued` row that **no future delivery will ever terminate**, because the run's terminal observation was already consumed by the vetoed delivery.

Nothing in the webhook path reaps such a phantom row on its own, so the hub runs a bounded reconciliation instead (`ReapStaleQueuedJobs` / `StartJobReaper` in `pkg/hub/jobs.go`):

- **Detection:** `JobStore.ListJobsQueuedOlderThan` (both stores, full parity) lists rows still `queued` whose `updated_at` is older than the grace window (`jobStaleQueuedGrace`, 30m — comfortably longer than any legitimate Actions queue delay).
- **Cancellation:** each row ends `cancelled` (never `failed` — the run may have completed with its outcome simply never delivered), stamped with the distinguishing `stale_queued` conclusion and an end time, with a log line per row. A provisional conclusion already on the row is handled by kind: empty and session-derived `success`/`failure` fills (from archive enrichment) are retired to the marker; an authoritative verdict conclusion (`meta.Verdict`) is preserved as-is. The jobs read surfaces (`GET /api/tasks/{id}/jobs`, `GET /api/jobs`) and `get_session_progress` therefore stop surfacing an execution that is "running" forever.
- **Race safety:** each cancellation re-checks status and `updated_at` inside the store's `UpdateJob` critical section — a lifecycle delivery or archive enrichment landing between listing and update drops the cancellation. Concurrent replicas are idempotent (one update wins, the rest no-op).
- **Re-open (provisional close):** a marker cancellation is *not* a terminal observation — a run queued >30m (hosted-runner backlog, org concurrency limits, environment approval gates) may still complete with its real outcome. Any row carrying the explicit `stale_queued` marker (what `state.JobIsStaleReaped` keys on — the marker is the sole provenance of provisionalness) can be re-opened by a later lifecycle delivery: `mergeWorkflowRunJob` follows the delivery's status, tracks `ended_at` with the delivery, and retires the marker in favour of the delivery's conclusion. The stores' upsert guard (`checkJobUpsertStatusTransition`) lifts the monotonic-status rule for marker rows only. The real success/failure conclusion is therefore never lost, while verdict-preserved cancellations and rows cancelled from a genuine webhook terminal observation (e.g. `neutral`/`skipped`) stay immutable as before — a stamped verdict is indistinguishable from a genuine webhook terminal delivery on a verdict-bearing row (enrichment stamps the verdict on a non-terminal row and the merge keeps it over the delivery's `cancelled` conclusion), so inferring provisionalness from conclusion vocabulary could re-open (or refuse to re-open) a row the reaper never stamped.
- **Fail-open:** a nil `JobStore` (local DirStore / dev mode) is a no-op; listing and per-row errors are logged, never fatal.

The reaper is pure database work (no Spawner, no egress), so it runs wherever a JobStore is configured — including every split role and replica.

---

## Ingestion Scope (Phased & Extensible)

Workflow classification lives in a single table/function mapping workflow path (or name) → `JobKind`, keeping scope decisions easy to extend later (including via optional repo/hub config) with zero schema changes.

### Initial Scope (Phase 1)

Focus on executions that already have deep hub integrations today:

- **Agent runs (`solve`, `review`, `fix`, `audit`):** created/updated from `workflow_run` webhooks and enriched on `/internal/archive` ingest (`session_id`, `task_id`, `conclusion` / verdict).
- **CI checks (`ci`):** created/updated from `workflow_run` webhooks. `test-proof` `tree_sha` enrichment is **deferred** (reserved `ExternalRef.TreeSHA`, no writer today — it will come from test-proof attestations, see Data Model notes).
- **Releases & deploys (`release`, `deploy`):** created/updated from `workflow_run` webhooks and `CutRelease` dispatch.

### Explicitly Excluded Initially

- **Housekeeping/orchestrator glue workflows** (`agent-sync-prs`, `agent-chain-issues`, `agent-automerge`). Their *effects* — synced PRs, triggered solve jobs, and merged PRs — are already captured as first-class `Job` rows, `Task` transitions, and `hub_events`.

### Postponed / Extensible

- Capturing additional repo workflows (e.g. lint-only workflows) or attaching repo-level workflow → `JobKind` overrides can be added later once Phase 1 proves out in production. Exception (issues #849, #925, #926): in **release-tag context only** (a `release` trigger, a push or `workflow_dispatch` run whose ref is a version-style tag — for dispatches, directly from the payload's ref or, when it carries none, by correlating with a hub-dispatched ledger row recorded with the release tag (`ExternalRef.Tag`, issue #933, falling back to a version-style recorded `Ref`), resolved at the webhook call site since the classifier stays pure; the correlation requires an explicit workflow match — both sides normalized, neither empty — so a name-only or path-less delivery can never pin an unrelated queued row), anything a tag fired that is not housekeeping glue (`agent-sync-prs`, `agent-chain-issues`, `agent-automerge` — their effects are already first-class `Job`/`Task` rows) is a catch-all `release` classification, whatever the repo names its workflows (`containers.yml`, `publish-sdk.yml`, `maven.yml`, `pages.yml`, …); `containers.yml`/`pages.yml` on non-tag pushes stay untracked. **Residual gap (issue #926, narrowed by #933):** since dispatch-cut releases now record the cut tag on the queued ledger row (`ExternalRef.Tag`), a hub-dispatched cut's runs are tag-attributable through the correlation above; the residual gap is only a dispatch whose payload carries no tag ref and whose ledger row was never written (a JobStore-unconfigured hub or a lost ledger write) — the classifier never guesses from timing or the workflow name — and generically detecting a repo's release workflow (beyond the `release.yml`/`release.yaml` probe `findReleaseWorkflow` makes) is out of scope (a cut-path concern, not a classification one). Watch-side effect: the release/deploy observation set (`releaseWatchKinds`, bounded by the quiet window and `releaseWatchJobLimit = 50`) now includes every non-housekeeping workflow a tag fired — the artifact half of a release cut (site publishing included) leaves Job rows. The widened population would have amplified the release watch's at-most-once FAILED fast-fail (pkg/hub/releasewatch.go): every cancelled row counted as failure evidence, so a routine cancellation (concurrency supersession, operator re-push) **or** an `if:`-gated skipped run (#822 — skipped maps onto `cancelled`) of a non-artifact workflow in tag context (lint, scorecard, pages) could have delivered a misleading `FAILED` hint before the release pipeline finished. **Decision (issue #934, landed):** the non-failure terminal conclusion is now weighted per row on the observation, not the classification — a cancelled row carrying the gated no-op conclusion vocabulary (`skipped`/`neutral`) is recorded as a no-op observation that is *not* fast-fail evidence (it stays terminal and still counts toward the quiet window), while a cancelled row carrying any other conclusion (a genuinely cancelled run, e.g. concurrency supersession) still fast-fails. To keep the false-SETTLED guard, SETTLED additionally requires at least one positive observation — a succeeded job or a non-failed terminal deployment record — on top of the existing tag-scoped corroboration (#927): a watch whose only observations are no-ops never settles as verified and lands TIMEOUT instead. The audit session's own verdict line — whose prompt requires calling out cancelled work explicitly — stays authoritative. **Residuals closed (issue #946):** the #941 review left two observation-weighting residuals, both closed in `pkg/hub/releasewatch.go`: (1) *cross-cut corroboration* — the #927 tag-scoped gate counted any tag-matched scan row, including a tagged `skipped`/`neutral` no-op that produced no artifacts, while the #934 positive-observation requirement was not tag-scoped, so a tagged no-op plus an untagged post-cut *succeeded* row could settle a deploy-tracking repo on evidence from two different cuts; SETTLED now requires the positive observation (succeeded job / non-failed terminal deployment record) to be itself tag-attributable (`jobRowTag` == the watched tag for ledger rows; a deployment record for the tag) when the repo posts deployment records, and the tag-scoped ledger count (`releaseWatchScope.TagJobRows`) excludes non-observation rows so a skipped row can never supply the corroboration on its own — repos posting no deployment records keep the ledger-only fallback; (2) *`stale_queued` fast-fail* — the stale-queued reaper's provisional cancellation (issue #831 above; "not an observation of the run") landed as a cancelled row outside the #934 no-op vocabulary, so a phantom queued row the reaper reclaimed delivered `FAILED` as if a release artifact had been cancelled; `stale_queued` rows now weight as non-observations (`jobRowIsNonObservation`): never fast-fail evidence, never the positive observation, excluded from the tag-scoped count — while staying terminal, aging out toward the quiet window like any no-op. Genuinely failed and genuinely cancelled artifact rows (any other cancelled conclusion) keep the FAILED fast-fail.

---

## Phased Rollout — What Landed

All three phases below have shipped. This section is a landed-changes record;
remaining scope lives in "Deferred".

### Phase 1 — Storage & Ingestion (landed)

- **PR 1.1 (merged as #798):** `pkg/hub/state/jobs.go` + `pkg/hub/state/migrations/013_jobs.sql`
  - `Job`, `JobStatus`, `JobKind`, `JobProvider`, `JobExternalRef`, `JobStore`
  - `MemoryJobStore` and `PostgresJobStore` with full parity tests
- **PR 1.2 (merged as #800, plus webhook-supersedes fix #803):** Webhook + archive ingestion
  - Parse `run_attempt` on `GitHubWebhookWorkflowRun` in `pkg/hub/webhooks.go`
  - Add workflow → `JobKind` classifier and `UpsertByExternalRef` handler
  - Resolve `TaskID` via `TaskStore.LookupByIssueRef` / PR stitch
  - Enrich matching `Job` row during `/internal/archive` ingest (`session_id`, `task_id`, `conclusion`/verdict)

### Phase 2 — Read, Control & MCP Surfaces (landed)

- **PR 2.1 (merged as #801):** Read API + MCP
  - `GET /api/tasks/{id}/jobs` and repo-scoped `GET /api/jobs` (gated by `policyRepoRead`)
  - Enrich `get_session_progress` in `pkg/hub/mcp.go` *(automerge-blocked — human review)*
- **PR 2.2 (merged as #804):** UI & control paths
  - Render `JobStore` execution history in Factory Card Detail and Flow run counts
  - Read `JobStore` in `auto-rerun` and cancel flows to cut `FetchActionsRuns` polling

### Phase 3 — Provider-Agnostic `JobRunner` Seam (landed)

- **PR 3.1 (merged as #799):** Executor abstraction
  - Define `JobRunner` (`Dispatch`, `Cancel`) with GitHub Actions as provider #1
  - Clean seam for adding Tekton `PipelineRun` / K8s `Job` executors without touching `TaskStore`, Slack, or UI
  - Issue #933: the run-id-less dispatch placeholder lifecycle closed — a `workflow_run` delivery that matches exactly one outstanding queued, run-id-less placeholder for the same repo+workflow within the correlation window adopts it (`adoptDispatchPlaceholder` stamps its run id onto the placeholder), so later deliveries upsert that one row through the natural key instead of creating a separate webhook row beside a phantom the stale-queued reaper reclaims. The adoption also closes the cross-attribution edge (re-review of #933): when the delivery carries a non-empty head ref, `dispatchLedgerCandidates` excludes placeholders recorded on a *different* ref, so an unrelated manual dispatch of the same workflow delivered on another ref can never bind an outstanding cut placeholder to the wrong run (hub dispatches always deliver on their recorded dispatch ref). Dispatch rows also record the cut tag (`ExternalRef.Tag`; `CutRelease` stamps `req.TagName`), which is what makes dispatch-cut releases tag-attributable to the release watch (`jobRowTag`: `Tag`, falling back to `Ref`).
- Issue #945 (hardening of #933's adoption): adoption requires evidence that actually identifies the run, not just a lone candidate. `dispatchAdoptionCandidate` refuses the adoption — logged, placeholder stays unadopted — when two or more outstanding candidates remain (like `dispatchRecordedTagRef`'s ambiguity path), when the recorded and delivered head-shas contradict each other, or when the placeholder was committed more than `dispatchCorrelationSkew` *before* the run's creation time (an earlier dispatch of the same workflow+ref, e.g. a manual re-cut of a cut tag). When both sides carry a head-sha it must match — the signal that cannot collide between two dispatches of the same workflow+ref. The adopted row records the delivery timestamp (`ExternalRef.AdoptedAt`, RFC3339, the delivery's run creation time or the wall clock) alongside the run id, so a mis-attribution is diagnosable. Residual window (accepted): sha evidence is unavailable on the candidate side in the ordinary hub-dispatch shape (no `Dispatch` call site sets `JobSpec.HeadSHA`, so hub-dispatched cut placeholders always record an empty `ExternalRef.HeadSHA` and the sha gate can refuse nothing there), and a same-workflow+ref re-dispatch delivered within `dispatchCorrelationSkew` of the placeholder's commit is indistinguishable and still adopts; `created_at` (which GitHub always sends on `workflow_run`) refuses only re-dispatches further from the placeholder's commit time than the skew.

### Deferred

Not yet implemented — this is the remaining JobStore roadmap:

- **Historical backfill.** Optional Postgres-only backfill from `sessions` + `board_cache` (mirroring `--backfill-tasks`). Phase 1.1/1.2 shipped forward-only.
- **Ingestion-scope expansion.** Additional repo workflows (e.g. `pages`, `containers`, lint-only) and repo-level workflow → `JobKind` overrides.
- **Non-GitHub executors.** Tekton `PipelineRun` / K8s `Job` / local runners behind the `JobRunner` seam (PR 3.1 landed the seam with GitHub Actions as provider #1 only).
- **`TreeSHA` enrichment.** `JobExternalRef.TreeSHA` has no writer today; it is reserved for future test-proof-attestation enrichment when attested badges land in the UI.

---

## Invariants & Non-Goals

- **Hub owns `JobStore`.** Sandboxes hold no database or cloud credentials and never write `jobs` directly; all writes happen in the hub from webhooks, dispatch calls, or `/internal/archive`.
- **Fail-open when unconfigured.** When `JobStore` is nil (e.g. local `DirStore` / dev mode), webhook and archive paths proceed unchanged with zero regressions.
- **No telemetry duplication.** Tokens, CPU, throttling, and memory stay solely in `sessions`.
- **No backfill (yet).** Storage and ingestion shipped forward-only. An optional Postgres-only backfill from `sessions` + `board_cache` (mirroring `--backfill-tasks`) can follow if historical job queries are needed (see "Deferred").
- **GitHub API independence.** Routine `JobStore` reads and UI rendering never call GitHub REST APIs.
